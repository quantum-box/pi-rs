//! Durable session statistics shared by frontends and embedded clients.
use crate::{Event, Session};
use serde::Serialize;

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionStats {
    pub session_id: uuid::Uuid,
    pub session_name: Option<String>,
    pub user_messages: u64,
    pub assistant_messages: u64,
    pub tool_calls: u64,
    pub tool_results: u64,
    pub total_messages: u64,
    pub tokens: TokenTotals,
    pub cost: Option<f64>,
}
/// Add a reported charge without turning a presentable subtotal into infinity.
#[doc(hidden)]
pub fn add_reported_cost(total: f64, charge: f64) -> f64 {
    if charge >= 0.0 {
        (total + charge).min(f64::MAX)
    } else {
        total
    }
}

/// One journal record that contributed to session billing.
#[doc(hidden)]
pub struct BilledUsage<'a> {
    pub record: &'a crate::Record,
    pub tokens: u64,
    pub cost: Option<f64>,
}

struct Accounting<'a> {
    stats: SessionStats,
    reported_cost: f64,
    billed: Option<Vec<BilledUsage<'a>>>,
}

impl<'a> Accounting<'a> {
    fn add_usage(
        &mut self,
        record: &'a crate::Record,
        usage: crate::Usage,
        metadata: Option<&crate::ModelMetadata>,
        recovered_cost: Option<f64>,
    ) {
        let tokens = self.stats.tokens.add(usage, metadata);
        let cost = metadata
            .and_then(|metadata| metadata.cost_usd.as_ref())
            .and_then(serde_json::Number::as_f64)
            .or(recovered_cost)
            .filter(|cost| cost.is_finite() && *cost >= 0.0);
        self.record_billing(record, tokens, cost);
    }

    fn record_billing(&mut self, record: &'a crate::Record, tokens: u64, cost: Option<f64>) {
        if let Some(billed) = &mut self.billed {
            billed.push(BilledUsage {
                record,
                tokens,
                cost,
            });
        }
        if let Some(cost) = cost {
            self.reported_cost = add_reported_cost(self.reported_cost, cost);
        }
        self.stats.cost = self
            .stats
            .cost
            .zip(cost)
            .map(|(total, cost)| total + cost)
            .filter(|cost| cost.is_finite());
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenTotals {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub total: u64,
}
impl TokenTotals {
    fn add(&mut self, usage: crate::Usage, metadata: Option<&crate::ModelMetadata>) -> u64 {
        let cache_read = metadata
            .and_then(|value| value.cached_input_tokens)
            .unwrap_or(0);
        let cache_write = metadata
            .and_then(|value| value.cache_creation_input_tokens)
            .unwrap_or(0);
        self.add_counts(
            usage
                .input_tokens
                .saturating_sub(cache_read.saturating_add(cache_write)),
            usage.output_tokens,
            cache_read,
            cache_write,
        )
    }

    fn add_counts(&mut self, input: u64, output: u64, cache_read: u64, cache_write: u64) -> u64 {
        self.input = self.input.saturating_add(input);
        self.output = self.output.saturating_add(output);
        self.cache_read = self.cache_read.saturating_add(cache_read);
        self.cache_write = self.cache_write.saturating_add(cache_write);
        self.total = self
            .input
            .saturating_add(self.output)
            .saturating_add(self.cache_read)
            .saturating_add(self.cache_write);
        input
            .saturating_add(output)
            .saturating_add(cache_read)
            .saturating_add(cache_write)
    }
}

fn statistics<'a>(
    session: &Session,
    records: impl Iterator<Item = &'a crate::Record> + Clone,
    selected_branch: bool,
    collect_billing: bool,
) -> Accounting<'a> {
    let duplicates =
        crate::pi_import::duplicate_imported_tool_usage(session.records(), records.clone());
    let records = records.filter(|record| !duplicates.contains_key(&record.id));
    let measured: std::collections::BTreeMap<_, _> = records
        .clone()
        .filter_map(|record| match &record.event {
            Event::ModelFinished {
                request_id,
                usage: crate::UsageReport::Measured { usage },
                metadata,
                ..
            } => Some((*request_id, (*usage, metadata, record))),
            _ => None,
        })
        .collect();
    let nested: std::collections::BTreeSet<_> = records
        .clone()
        .filter_map(|record| match &record.event {
            Event::ToolPlanned { invocation, .. } => Some(invocation.operation_id),
            _ => None,
        })
        .collect();
    let mut accounting = Accounting {
        stats: SessionStats {
            session_id: session.session_id(),
            session_name: session.name().map(str::to_owned),
            cost: Some(0.0),
            ..SessionStats::default()
        },
        reported_cost: 0.0,
        billed: collect_billing.then(Vec::new),
    };
    let legacy_costs: std::collections::BTreeMap<_, _> = measured
        .iter()
        .filter(|(_, (_, metadata, _))| metadata.cost_usd.is_none())
        .filter_map(|(id, (_, _, record))| {
            crate::pi_import::legacy_imported_completion_cost(session, record)
                .map(|cost| (id, cost))
        })
        .collect();
    let legacy_sources = legacy_costs.values().map(|(source, _)| *source).collect();
    let verified = (!legacy_costs.is_empty())
        .then(|| {
            crate::pi_import::validate_conversions_for_cost_recovery(
                session,
                &legacy_sources,
                &duplicates,
            )
            .ok()
        })
        .flatten();
    for (id, (usage, metadata, record)) in &measured {
        let recovered_cost = legacy_costs.get(id).and_then(|(source, cost)| {
            (verified.as_ref()?.get(source).copied()? > 0).then_some(*cost)
        });
        accounting.add_usage(record, *usage, Some(metadata), recovered_cost);
    }
    let mut pending_summary = None;
    for record in records {
        match &record.event {
            Event::User { .. } | Event::UserWithImages { .. } => {
                accounting.stats.user_messages += 1;
                accounting.stats.total_messages += 1;
            }
            Event::Assistant {
                invocations,
                usage,
                request_id,
                ..
            } => {
                accounting.stats.assistant_messages += 1;
                accounting.stats.total_messages += 1;
                accounting.stats.tool_calls = accounting
                    .stats
                    .tool_calls
                    .saturating_add(invocations.len() as u64);
                if let Some(usage) = usage
                    && request_id.is_none_or(|id| !measured.contains_key(&id))
                {
                    accounting.add_usage(record, *usage, None, None);
                }
                pending_summary = None;
            }
            Event::ToolFinished { operation_id, .. } if !nested.contains(operation_id) => {
                accounting.stats.tool_results += 1;
                accounting.stats.total_messages += 1;
            }
            Event::BashExecution { .. } => {
                accounting.stats.total_messages += 1;
            }
            Event::ModelRequested { request_id, .. } => {
                pending_summary = None;
                if request_id.is_none_or(|id| !measured.contains_key(&id)) {
                    accounting.stats.cost = None;
                }
            }
            Event::ModelFinished { usage, reply, .. } => {
                pending_summary = match (usage, reply) {
                    (crate::UsageReport::Measured { usage }, None) => Some(*usage),
                    _ => None,
                };
                if !matches!(usage, crate::UsageReport::Measured { .. }) {
                    accounting.stats.cost = None;
                }
            }
            Event::UsageRecorded {
                record: usage_record,
            } => {
                let usage = &usage_record.usage;
                let tokens = accounting.stats.tokens.add_counts(
                    usage.input,
                    usage.output,
                    usage.cache_read,
                    usage.cache_write,
                );
                accounting.record_billing(record, tokens, usage.cost.reported_total());
            }
            Event::CacheWarm {
                usage, metadata, ..
            } => {
                accounting.add_usage(record, *usage, Some(metadata), None);
            }
            Event::Compacted { .. } | Event::BranchSummary { .. } => {
                // An unlinked, physically adjacent completion can be from an
                // unrelated branch. Explicit summary metadata still works
                // when the actual summary request ran on the abandoned branch.
                let lookup = if selected_branch && record.parent != record.id.checked_sub(1) {
                    &[][..]
                } else {
                    session.records()
                };
                if let Some((usage, details)) = record.summary_usage(lookup) {
                    let counted = details
                        .as_ref()
                        .map_or(Some(usage) == pending_summary, |details| {
                            measured.contains_key(&details.request_id)
                        });
                    if !counted {
                        accounting.add_usage(
                            record,
                            usage,
                            details.as_ref().map(|details| &details.metadata),
                            None,
                        );
                    }
                }
                pending_summary = None;
            }
            _ => {}
        }
    }
    accounting
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextUsage {
    pub tokens: Option<u64>,
    pub context_window: u32,
    pub percent: Option<f64>,
}

impl Session {
    /// Durable totals across all branches and compacted history, as in Pi.
    pub fn statistics(&self) -> SessionStats {
        statistics(self, self.records().iter(), false, false).stats
    }

    /// Session statistics and the subtotal of recorded costs, even if other costs are unknown.
    pub fn statistics_with_reported_cost(&self) -> (SessionStats, f64) {
        let accounting = statistics(self, self.records().iter(), false, false);
        (accounting.stats, accounting.reported_cost)
    }

    /// Usage behind the session totals, in journal order for presentation.
    #[doc(hidden)]
    pub fn billed_usage(&self) -> Vec<BilledUsage<'_>> {
        let mut billed = statistics(self, self.records().iter(), false, true)
            .billed
            .expect("requested billing records");
        billed.sort_unstable_by_key(|usage| usage.record.id);
        billed
    }

    /// Totals for the selected branch, including its compacted history.
    pub fn branch_statistics(&self) -> SessionStats {
        statistics(self, self.branch().into_iter(), true, false).stats
    }

    /// Current branch usage for a known context window. Zero means unknown.
    pub fn context_usage(&self, context_window: u32) -> Option<ContextUsage> {
        if context_window == 0 {
            return None;
        }
        let estimate = self.context_usage_estimate();
        let branch = self.branch();
        let last_compaction = branch
            .iter()
            .rposition(|record| matches!(record.event, Event::Compacted { .. }));
        // An edit can invalidate a usage-based estimate without removing the
        // post-compaction assistant that makes a fresh estimate meaningful.
        let has_post_compaction_usage = last_compaction.is_none_or(|index| {
            let projected: std::collections::HashSet<_> =
                crate::journal::conversation_entries_unrepaired(&branch, self.operations())
                    .into_iter()
                    .filter_map(|(id, message)| {
                        matches!(message, crate::Message::Assistant { .. }).then_some(id)
                    })
                    .collect();
            let completions: std::collections::HashMap<_, _> = branch
                .iter()
                .filter_map(|record| match &record.event {
                    Event::ModelFinished {
                        request_id,
                        metadata,
                        failure,
                        ..
                    } => Some((*request_id, (metadata, failure))),
                    _ => None,
                })
                .collect();
            branch[index + 1..].iter().any(|record| {
                let Event::Assistant {
                    usage: Some(usage),
                    request_id,
                    ..
                } = &record.event
                else {
                    return false;
                };
                if !projected.contains(&record.id) {
                    return false;
                }
                let completion = request_id.and_then(|id| completions.get(&id).copied());
                if completion.is_some_and(|(metadata, failure)| {
                    failure.is_some()
                        || matches!(
                            metadata.finish_reason.as_deref(),
                            Some("error" | "aborted" | "cancelled")
                        )
                }) {
                    return false;
                }
                let input = completion
                    .and_then(|(metadata, _)| metadata.provider_prompt_tokens)
                    .filter(|n| *n > 0)
                    .unwrap_or(usage.input_tokens);
                self.imported_context_total(record.id)
                    .unwrap_or_else(|| input.saturating_add(usage.output_tokens))
                    > 0
            })
        });
        let tokens = if !has_post_compaction_usage {
            None
        } else {
            Some(estimate.tokens)
        };
        Some(ContextUsage {
            tokens,
            context_window,
            percent: tokens.map(|tokens| tokens as f64 / f64::from(context_window) * 100.0),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ContextContent, MemoryStore, Usage};

    #[test]
    fn branch_totals_only_reuse_a_sibling_completion_with_summary_metadata() {
        for has_summary_metadata in [false, true] {
            let mut session = Session::with_store(MemoryStore::default()).unwrap();
            let target = session.head();
            session
                .append_user_with_images("sibling".into(), vec![], None)
                .unwrap();
            let from = session.head();
            let request_id = uuid::Uuid::new_v4();
            let usage = Usage {
                input_tokens: 10,
                output_tokens: 4,
            };
            let metadata = crate::ModelMetadata {
                cost_usd: serde_json::Number::from_f64(0.5),
                cached_input_tokens: Some(3),
                ..Default::default()
            };
            session
                .append(Event::ModelFinished {
                    request_id,
                    metadata: metadata.clone(),
                    usage: crate::UsageReport::Measured { usage },
                    failure: None,
                    partial: String::new(),
                    reply: None,
                })
                .unwrap();
            session
                .append(Event::BranchSummary {
                    summary: "Summary".into(),
                    fallback_model: None,
                    extension_summary: None,
                    from: Some(from),
                    target: Some(target),
                    usage: Some(usage),
                    usage_metadata: has_summary_metadata.then(|| {
                        Box::new(crate::SummaryUsageMetadata {
                            request_id,
                            metadata,
                        })
                    }),
                    read_files: vec![],
                    modified_files: vec![],
                })
                .unwrap();
            let branch = session.branch_statistics();
            assert_eq!(branch.tokens.total, 14);
            assert_eq!(
                branch.tokens.cache_read,
                if has_summary_metadata { 3 } else { 0 }
            );
            assert_eq!(branch.cost, has_summary_metadata.then_some(0.5));
            assert_eq!(session.statistics().cost, Some(0.5));
        }
    }

    fn assistant(
        session: &mut Session,
        content: &str,
        reasoning: Option<&str>,
        usage: Usage,
    ) -> u64 {
        let request_id = uuid::Uuid::new_v4();
        session
            .append(Event::ModelFinished {
                request_id,
                metadata: crate::ModelMetadata {
                    reasoning: reasoning.map(str::to_owned),
                    ..Default::default()
                },
                usage: crate::UsageReport::Measured { usage },
                failure: None,
                partial: String::new(),
                reply: None,
            })
            .unwrap();
        session
            .append(Event::Assistant {
                content: content.into(),
                invocations: vec![],
                usage: Some(usage),
                request_id: Some(request_id),
            })
            .unwrap();
        session.head()
    }

    #[test]
    fn estimation_counts_current_system_and_thinking_after_edit() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session
            .append(Event::SystemCheckpoint {
                content: "abcdefgh".into(),
                sections: vec![("rules".into(), Some("1234".into()))],
                tools_added: vec![],
                tools_removed: vec![],
            })
            .unwrap();
        session
            .append(Event::User {
                content: "abcd".into(),
                input_id: None,
            })
            .unwrap();
        let user = session.head();
        assistant(
            &mut session,
            "text",
            Some("thinking"),
            Usage {
                input_tokens: 100,
                output_tokens: 5,
            },
        );
        session
            .edit_context(user, Some(ContextContent::Text("abcd".into())))
            .unwrap();
        // System: 12 chars = 3 tokens; user: 1; assistant text+thinking: 3.
        assert_eq!(session.context_usage_estimate().tokens, 7);
    }

    #[test]
    fn assistant_edit_estimates_latest_replacement_thinking_blocks() {
        use crate::ContentBlock;
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let target = assistant(
            &mut session,
            "old",
            Some("old reasoning"),
            Usage {
                input_tokens: 100,
                output_tokens: 5,
            },
        );
        session
            .edit_context(
                target,
                Some(ContextContent::Blocks(vec![
                    ContentBlock::Text {
                        text: "a".into(),
                        text_signature: None,
                    },
                    ContentBlock::Thinking {
                        thinking: "🦀".into(),
                        thinking_signature: None,
                        redacted: false,
                    },
                    ContentBlock::Thinking {
                        thinking: "bc".into(),
                        thinking_signature: None,
                        redacted: false,
                    },
                ])),
            )
            .unwrap();
        // One text unit plus four UTF-16 thinking units, rounded together.
        assert_eq!(session.context_usage_estimate().tokens, 2);
        session
            .edit_context(target, Some(ContextContent::Text("x".into())))
            .unwrap();
        assert_eq!(session.context_usage_estimate().tokens, 1);
        session
            .edit_context(
                target,
                Some(ContextContent::Blocks(vec![ContentBlock::Thinking {
                    thinking: "123456789".into(),
                    thinking_signature: None,
                    redacted: false,
                }])),
            )
            .unwrap();
        assert_eq!(session.context_usage_estimate().tokens, 3);
    }

    #[test]
    fn model_selection_does_not_invalidate_measured_usage() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        assistant(
            &mut session,
            "answer",
            None,
            Usage {
                input_tokens: 100,
                output_tokens: 5,
            },
        );
        session
            .append(Event::ModelSelected {
                model: "other".into(),
                thinking: None,
                provider: None,
            })
            .unwrap();
        assert_eq!(session.context_usage_estimate().tokens, 105);
        assert_eq!(session.context_budget_estimate().last_usage_record, None);
        session
            .append(Event::SystemCheckpoint {
                content: "extra".into(),
                sections: vec![],
                tools_added: vec![],
                tools_removed: vec![],
            })
            .unwrap();
        assert_eq!(session.context_usage_estimate().tokens, 107);
    }

    #[test]
    fn native_system_replacements_invalidate_and_snapshotless_compaction_preserves_system() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let checkpoint = |value: Option<&str>| Event::SystemCheckpoint {
            content: String::new(),
            sections: vec![("rules".into(), value.map(str::to_owned))],
            tools_added: vec![],
            tools_removed: vec![],
        };
        session.append(checkpoint(Some("12345678"))).unwrap();
        assistant(
            &mut session,
            "ok",
            None,
            Usage {
                input_tokens: 100,
                output_tokens: 5,
            },
        );
        session.append(checkpoint(Some("abcd"))).unwrap();
        let estimate = session.context_usage_estimate();
        assert_eq!(estimate.last_usage_record, None);
        assert_eq!(estimate.tokens, 2); // one system token and one assistant token
        session.append(checkpoint(None)).unwrap();
        assert_eq!(session.context_usage_estimate().tokens, 1);
        session.append(checkpoint(Some("12345678"))).unwrap();
        let before = session.head();
        session
            .append(Event::Compacted {
                summary: "abcd".into(),
                system_prompt: None,
                retain_from: Some(before + 1),
                tokens_before: None,
                states: Default::default(),
                usage: None,
                usage_metadata: None,
            })
            .unwrap();
        assert_eq!(session.context_usage_estimate().tokens, 3); // preserved system plus summary
    }

    #[test]
    fn edited_away_assistant_does_not_leave_its_tool_result_in_estimate() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let op = uuid::Uuid::new_v4();
        session
            .append(Event::Assistant {
                content: String::new(),
                invocations: vec![crate::Invocation {
                    operation_id: op,
                    call: crate::ToolCall {
                        id: "call".into(),
                        name: "read".into(),
                        arguments: "{}".into(),
                    },
                }],
                usage: None,
                request_id: None,
            })
            .unwrap();
        let assistant = session.head();
        session
            .append(Event::ToolFinished {
                operation_id: op,
                outcome: crate::Outcome::Succeeded("x".repeat(4000)),
                states: Default::default(),
            })
            .unwrap();
        session.edit_context(assistant, None).unwrap();
        assert_eq!(session.context_usage_estimate().tokens, 0);
        assert!(session.current_messages().is_empty());
    }

    #[test]
    fn omitted_tool_result_removes_only_its_call_from_estimate() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let request_id = uuid::Uuid::new_v4();
        session
            .append(Event::ModelFinished {
                request_id,
                metadata: crate::ModelMetadata {
                    reasoning: Some("abcd".into()),
                    ..Default::default()
                },
                usage: crate::UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: None,
            })
            .unwrap();
        let omitted = uuid::Uuid::new_v4();
        let retained = uuid::Uuid::new_v4();
        let call = |operation_id, id: &str, name: &str, arguments: String| crate::Invocation {
            operation_id,
            call: crate::ToolCall {
                id: id.into(),
                name: name.into(),
                arguments,
            },
        };
        session
            .append(Event::Assistant {
                content: "ok".into(),
                request_id: Some(request_id),
                usage: None,
                invocations: vec![
                    call(
                        omitted,
                        "drop",
                        "large",
                        format!("{{\"x\":\"{}\"}}", "x".repeat(4000)),
                    ),
                    call(retained, "keep", "read", "{}".into()),
                ],
            })
            .unwrap();
        session
            .append(Event::ToolFinished {
                operation_id: omitted,
                outcome: crate::Outcome::Succeeded("discard".into()),
                states: Default::default(),
            })
            .unwrap();
        let omitted_result = session.head();
        session
            .append(Event::ToolFinished {
                operation_id: retained,
                outcome: crate::Outcome::Succeeded("yes".into()),
                states: Default::default(),
            })
            .unwrap();
        session.edit_context(omitted_result, None).unwrap();
        let messages = session.current_messages();
        assert!(
            matches!(&messages[0], crate::Message::Assistant { calls, .. } if calls.len() == 1 && calls[0].id == "keep")
        );
        assert_eq!(messages.len(), 2);
        // Assistant text + thinking + retained call = 3; retained result = 1.
        assert_eq!(session.context_usage_estimate().tokens, 4);
    }

    #[test]
    fn omitted_only_tool_result_keeps_assistant_thinking_for_estimation() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let request_id = uuid::Uuid::new_v4();
        session
            .append(Event::ModelFinished {
                request_id,
                metadata: crate::ModelMetadata {
                    reasoning: Some("thinking".into()),
                    ..Default::default()
                },
                usage: crate::UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: None,
            })
            .unwrap();
        let operation_id = uuid::Uuid::new_v4();
        session
            .append(Event::Assistant {
                content: String::new(),
                request_id: Some(request_id),
                usage: None,
                invocations: vec![crate::Invocation {
                    operation_id,
                    call: crate::ToolCall {
                        id: "call".into(),
                        name: "read".into(),
                        arguments: "{}".into(),
                    },
                }],
            })
            .unwrap();
        session
            .append(Event::ToolFinished {
                operation_id,
                outcome: crate::Outcome::Succeeded("result".into()),
                states: Default::default(),
            })
            .unwrap();
        let result = session.head();
        session.edit_context(result, None).unwrap();
        assert!(session.current_messages().is_empty());
        assert_eq!(session.context_usage_estimate().tokens, 2);
    }

    #[test]
    fn replacement_tool_calls_follow_repair_without_losing_thinking() {
        use crate::ContentBlock;
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let operation_id = uuid::Uuid::new_v4();
        session
            .append(Event::Assistant {
                content: "original".into(),
                request_id: None,
                usage: None,
                invocations: vec![crate::Invocation {
                    operation_id,
                    call: crate::ToolCall {
                        id: "keep".into(),
                        name: "read".into(),
                        arguments: "{}".into(),
                    },
                }],
            })
            .unwrap();
        let assistant = session.head();
        session
            .append(Event::ToolFinished {
                operation_id,
                outcome: crate::Outcome::Succeeded("yes".into()),
                states: Default::default(),
            })
            .unwrap();
        let keep = ContentBlock::ToolCall {
            id: "keep".into(),
            name: "read".into(),
            arguments: serde_json::json!({}),
            thought_signature: None,
        };
        let unmatched = ContentBlock::ToolCall {
            id: "missing".into(),
            name: "large".into(),
            arguments: serde_json::json!({"data":"x".repeat(4000)}),
            thought_signature: None,
        };
        let thinking = ContentBlock::Thinking {
            thinking: "abcd".into(),
            thinking_signature: None,
            redacted: false,
        };
        session
            .edit_context(
                assistant,
                Some(ContextContent::Blocks(vec![
                    ContentBlock::Text {
                        text: "ok".into(),
                        text_signature: None,
                    },
                    thinking.clone(),
                    keep,
                    unmatched.clone(),
                ])),
            )
            .unwrap();
        let messages = session.current_messages();
        assert!(
            matches!(&messages[0], crate::Message::Assistant { calls, .. } if calls.len() == 1 && calls[0].id == "keep")
        );
        assert_eq!(session.context_usage_estimate().tokens, 4);
        session
            .edit_context(
                assistant,
                Some(ContextContent::Blocks(vec![thinking, unmatched])),
            )
            .unwrap();
        assert!(session.current_messages().is_empty());
        assert_eq!(session.context_usage_estimate().tokens, 1);
    }

    #[test]
    fn removing_a_native_system_tool_invalidates_old_usage() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session
            .append(Event::SystemCheckpoint {
                content: String::new(),
                sections: vec![],
                tools_added: vec![crate::ToolSpec {
                    name: "read".into(),
                    description: "a long schema".into(),
                    parameters: serde_json::json!({"type":"object"}),
                }],
                tools_removed: vec![],
            })
            .unwrap();
        assistant(
            &mut session,
            "ok",
            None,
            Usage {
                input_tokens: 100,
                output_tokens: 5,
            },
        );
        session
            .append(Event::SystemCheckpoint {
                content: String::new(),
                sections: vec![],
                tools_added: vec![],
                tools_removed: vec!["read".into()],
            })
            .unwrap();
        let estimate = session.context_usage_estimate();
        assert_eq!(estimate.last_usage_record, None);
        assert_eq!(estimate.tokens, 1);
    }

    #[test]
    fn post_compaction_thinking_only_assistant_survives_unrelated_edit_for_usage() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session
            .append(Event::User {
                content: "old".into(),
                input_id: None,
            })
            .unwrap();
        let before = session.head();
        session
            .append(Event::Compacted {
                summary: "summary".into(),
                system_prompt: None,
                retain_from: Some(before),
                tokens_before: None,
                states: Default::default(),
                usage: None,
                usage_metadata: None,
            })
            .unwrap();
        session
            .append(Event::User {
                content: "question".into(),
                input_id: None,
            })
            .unwrap();
        let question = session.head();
        assistant(
            &mut session,
            "",
            Some("thinking"),
            Usage {
                input_tokens: 100,
                output_tokens: 5,
            },
        );
        session
            .edit_context(question, Some(ContextContent::Text("changed".into())))
            .unwrap();
        assert!(session.context_usage(1000).unwrap().tokens.is_some());
        assert!(session.context_usage_estimate().tokens >= 2);
    }

    #[test]
    fn context_usage_after_compaction_and_later_edit_uses_fresh_estimate() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session
            .append(Event::User {
                content: "before".into(),
                input_id: None,
            })
            .unwrap();
        let before = session.head();
        session
            .append(Event::Compacted {
                summary: "summary".into(),
                system_prompt: None,
                retain_from: Some(before),
                tokens_before: None,
                states: Default::default(),
                usage: None,
                usage_metadata: None,
            })
            .unwrap();
        assert_eq!(session.context_usage(1000).unwrap().tokens, None);
        session
            .append(Event::User {
                content: "question".into(),
                input_id: None,
            })
            .unwrap();
        let question = session.head();
        session
            .append(Event::Assistant {
                content: "no usage".into(),
                invocations: vec![],
                usage: Some(Usage {
                    input_tokens: 0,
                    output_tokens: 0,
                }),
                request_id: None,
            })
            .unwrap();
        assert_eq!(session.context_usage(1000).unwrap().tokens, None);
        session
            .append(Event::Assistant {
                content: "answer".into(),
                invocations: vec![],
                usage: Some(Usage {
                    input_tokens: 100,
                    output_tokens: 10,
                }),
                request_id: None,
            })
            .unwrap();
        let assistant = session.head();
        assert_eq!(session.context_usage(1000).unwrap().tokens, Some(110));
        session
            .edit_context(
                question,
                Some(ContextContent::Text("changed question".into())),
            )
            .unwrap();
        let estimate = session.context_usage_estimate();
        assert_eq!(estimate.last_usage_record, None);
        assert_eq!(
            session.context_usage(1000).unwrap().tokens,
            Some(estimate.tokens)
        );
        session.edit_context(assistant, None).unwrap();
        assert_eq!(session.context_usage(1000).unwrap().tokens, None);
    }
}
