//! Native RPC message projection backed by the Pi session codec.
pub(super) use pi_rs::pi_session::messages::{
    MetadataSource, Projection, compaction_tokens, count, pending_request, snapshot,
};

#[cfg(test)]
mod tests {
    use super::*;
    use pi_rs::{Event, Invocation, Message, ModelMetadata, Record, Session, Usage, UsageReport};
    use serde_json::{Value, json};
    use std::collections::BTreeMap;
    use std::io::Write;
    use uuid::Uuid;

    #[test]
    fn portable_projection_uses_the_legacy_native_provider_apis() {
        use super::super::{Provider, builtin_chat};
        use pi_rs::pi_session::messages::legacy_provider_api;

        for provider in Provider::ALL
            .into_iter()
            .chain(builtin_chat::PROVIDERS.iter().map(|entry| entry.provider()))
            .chain(Provider::named("openai-chatgpt"))
        {
            assert_eq!(legacy_provider_api(provider.id()), Some(provider.api()));
        }
        assert_eq!(legacy_provider_api("Anthropic"), Some("anthropic-messages"));
        assert_eq!(legacy_provider_api("host-defined"), None);
    }

    #[test]
    fn imported_shell_save_error_is_only_projected_on_its_verified_conversion() {
        let mut fixture = tempfile::NamedTempFile::new().unwrap();
        for entry in [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"a","parentId":null,"message":{
                "role":"bashExecution","command":"fixture","output":"tail","exitCode":19,
                "truncated":true,"fullOutputError":"disk full"
            }}),
        ] {
            writeln!(fixture, "{entry}").unwrap();
        }
        let mut session = super::super::session_import::read(fixture.path()).unwrap();
        let imported = session.head();
        let source = session.records().last().unwrap().parent.unwrap();
        let (messages, _) = snapshot(&session);
        let result = messages
            .iter()
            .find(|message| message["role"] == "bashExecution")
            .unwrap();
        assert_eq!(result["output"], "tail");
        assert_eq!(result["exitCode"], 19);
        assert_eq!(result["fullOutputError"], "disk full");
        assert!(result["fullOutputPath"].is_null());

        session.checkout(source).unwrap();
        for exclude_from_context in [false, true] {
            session
                .append_local_bash_result(pi_rs::BashExecution {
                    command: "native fixture".into(),
                    output: "native tail".into(),
                    exit_code: Some(23),
                    cancelled: false,
                    truncated: true,
                    full_output_path: None,
                    exclude_from_context,
                })
                .unwrap();
            assert_eq!(session.records().last().unwrap().parent, Some(source));
            let (messages, _) = snapshot(&session);
            let [message] = messages.as_slice() else {
                panic!("expected only the native shell result, got {messages:?}");
            };
            assert_eq!(message["command"], "native fixture");
            assert_eq!(message["output"], "native tail");
            assert!(message.get("fullOutputError").is_none());
            session.checkout(source).unwrap();
        }

        session.checkout(imported).unwrap();
        let (messages, _) = snapshot(&session);
        assert_eq!(messages[0]["fullOutputError"], "disk full");
    }

    #[test]
    fn copilot_opaque_replay_is_absent_from_rendered_messages() {
        for reasoning in [None, Some("Plan.".to_owned())] {
            let initial = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
            let mut records = initial.records().to_vec();
            let request_id = Uuid::new_v4();
            for event in [
                Event::ModelFinished {
                    request_id,
                    metadata: ModelMetadata {
                        finish_reason: Some("stop".into()),
                        reasoning: reasoning.clone(),
                        provider_api: Some(pi_rs::ModelApi::OpenaiCompletions),
                        replay: Some(Box::new(pi_rs::ProviderReplay {
                            identity: pi_rs::ResolvedModelIdentity {
                                provider: "github-copilot".into(),
                                model: "fixture".into(),
                            },
                            blocks: vec![json!({
                                "type":"reasoning.copilot",
                                "field":reasoning.as_ref().map(|_| "reasoning_text"),
                                "text":reasoning,
                                "opaque":"private-replay-value",
                            })],
                        })),
                        ..Default::default()
                    },
                    usage: UsageReport::Unconfirmed,
                    failure: None,
                    partial: String::new(),
                    reply: None,
                },
                Event::Assistant {
                    content: "Answer.".into(),
                    invocations: vec![],
                    usage: None,
                    request_id: Some(request_id),
                },
            ] {
                let parent = records.last().unwrap();
                records.push(Record {
                    id: parent.id + 1,
                    parent: Some(parent.id),
                    version: parent.version,
                    timestamp: None,
                    run_id: None,
                    event,
                });
            }
            let session = Session::from_records(records).unwrap();
            let (messages, _) = snapshot(&session);
            let mut expected = Vec::new();
            if let Some(reasoning) = reasoning {
                expected.push(json!({"type":"thinking","thinking":reasoning}));
            }
            expected.push(json!({"type":"text","text":"Answer."}));
            assert_eq!(messages[0]["content"], json!(expected));
            assert!(!messages[0].to_string().contains("private-replay-value"));
        }
    }

    #[test]
    fn native_assistant_stop_is_preserved_when_an_edit_empties_the_reply() {
        for (has_calls, stop, selected) in [(false, "stop", None), (true, "toolUse", Some("older"))]
        {
            let initial = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
            let mut records = initial.records().to_vec();
            let mut append = |event| {
                let parent = records.last().unwrap();
                let id = parent.id + 1;
                records.push(Record {
                    id,
                    parent: Some(parent.id),
                    version: parent.version,
                    timestamp: None,
                    run_id: None,
                    event,
                });
                id
            };
            append(Event::Assistant {
                content: "older".into(),
                invocations: vec![],
                usage: None,
                request_id: None,
            });
            let request_id = Uuid::new_v4();
            let operation_id = Uuid::new_v4();
            append(Event::ModelFinished {
                request_id,
                metadata: ModelMetadata {
                    finish_reason: Some("vendor-complete".into()),
                    ..Default::default()
                },
                usage: UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: None,
            });
            let target = append(Event::Assistant {
                content: if has_calls { "" } else { "newer" }.into(),
                invocations: has_calls
                    .then(|| Invocation {
                        operation_id,
                        call: pi_rs::ToolCall {
                            id: "call".into(),
                            name: "fixture".into(),
                            arguments: "{}".into(),
                        },
                    })
                    .into_iter()
                    .collect(),
                usage: None,
                request_id: Some(request_id),
            });
            if has_calls {
                append(Event::ToolStarted {
                    operation_id,
                    tool_execution: None,
                });
                append(Event::ToolFinished {
                    operation_id,
                    outcome: pi_rs::Outcome::Succeeded("result".into()),
                    states: Default::default(),
                });
            }
            let mut session = Session::from_records(records).unwrap();
            let (before, _) = snapshot(&session);
            assert_eq!(before[1]["stopReason"], stop);
            if has_calls {
                assert_eq!(before[1]["content"][0]["type"], "toolCall");
                assert_eq!(session.last_assistant_text().as_deref(), selected);
            }
            session
                .edit_context(target, Some(pi_rs::ContextContent::Text(" ".into())))
                .unwrap();
            assert_eq!(snapshot(&session).0[1]["stopReason"], stop);
            assert_eq!(session.last_assistant_text().as_deref(), selected);
            session
                .edit_context(target, Some(pi_rs::ContextContent::Blocks(vec![])))
                .unwrap();
            let (visible, native) = snapshot(&session);
            assert_eq!(native.len(), 1);
            assert_eq!(visible.len(), 2);
            assert_eq!(count(&session), visible.len());
            assert_eq!(visible[1]["stopReason"], stop);
            assert_eq!(visible[1]["content"], json!([]));
            assert_eq!(session.last_assistant_text().as_deref(), selected);
        }
    }

    #[test]
    fn imported_assistant_stop_remains_verbatim_after_an_edit() {
        let mut fixture = tempfile::NamedTempFile::new().unwrap();
        for entry in [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"a","parentId":null,"message":{
                "role":"assistant","stopReason":"stop","content":[{"type":"text","text":"older"}]
            }}),
            json!({"type":"message","id":"b","parentId":"a","message":{
                "role":"assistant","stopReason":"vendor-complete","content":[{"type":"text","text":"newer"}]
            }}),
            json!({"type":"context_edit","id":"c","parentId":"b","targetId":"b","replacement":{"content":[]}}),
        ] {
            writeln!(fixture, "{entry}").unwrap();
        }
        let session = super::super::session_import::read(fixture.path()).unwrap();
        let (visible, native) = snapshot(&session);
        assert_eq!(native.len(), 1);
        assert_eq!(visible.len(), 2);
        assert_eq!(visible[1]["stopReason"], "vendor-complete");
        assert_eq!(visible[1]["content"], json!([]));
        assert_eq!(session.last_assistant_text().as_deref(), Some("older"));
    }

    #[test]
    fn imported_empty_stop_keeps_repaired_content_in_rpc() {
        let call = json!({"type":"toolCall","id":"call","name":"fixture","arguments":{}});
        let thinking = json!({"type":"thinking","thinking":"original","thinkingSignature":"fixture-signature"});
        for (content, expected) in [
            (Value::Null, json!([])),
            (json!([thinking, call]), json!([thinking])),
        ] {
            let mut fixture = tempfile::NamedTempFile::new().unwrap();
            let mut entries = vec![
                json!({"type":"session","version":3}),
                json!({"type":"message","id":"a","parentId":null,"message":{
                    "role":"assistant","stopReason":"stop","content":[{"type":"text","text":"older"}]
                }}),
                json!({"type":"message","id":"u","parentId":"a","message":{
                    "role":"user","content":"question"
                }}),
                json!({"type":"message","id":"b","parentId":"u","message":{
                    "role":"assistant","stopReason":"stop","content":content
                }}),
            ];
            if content.is_null() {
                entries.push(json!({"type":"context_edit","id":"e","parentId":"b","targetId":"u","replacement":null}));
            } else {
                entries.push(json!({"type":"message","id":"r","parentId":"b","message":{
                    "role":"toolResult","toolCallId":"call","toolName":"fixture","isError":false,
                    "content":[{"type":"text","text":"result"}]
                }}));
                entries.push(json!({"type":"context_edit","id":"e","parentId":"r","targetId":"r","replacement":null}));
            }
            for entry in &entries {
                writeln!(fixture, "{entry}").unwrap();
            }
            let session = super::super::session_import::read(fixture.path()).unwrap();
            let (visible, native) = snapshot(&session);
            assert_eq!(visible.len(), if content.is_null() { 2 } else { 3 });
            assert_eq!(count(&session), visible.len());
            assert_eq!(native.len() + 1, visible.len());
            assert_eq!(visible.last().unwrap()["stopReason"], "stop");
            assert_eq!(visible.last().unwrap()["content"], expected);
            assert_eq!(session.last_assistant_text(), None);
            assert!(session.records().iter().any(|record| matches!(
                &record.event, Event::SourceEntry { entry, .. } if entry == &entries[3]
            )));
        }
    }

    #[test]
    fn last_assistant_text_skips_nonfinal_messages_without_visible_text() {
        for (reason, content, expected) in [
            (
                "error",
                json!([{"type":"thinking","thinking":"diagnostic"},{"type":"text","text":" \n"}]),
                Some("Previous answer"),
            ),
            (
                "aborted",
                json!([{"type":"thinking","thinking":"diagnostic"}]),
                Some("Previous answer"),
            ),
            (
                "toolUse",
                json!([{"type":"toolCall","id":"one","name":"read","arguments":{"path":"example.txt"}}]),
                Some("Previous answer"),
            ),
            (
                "length",
                json!([{"type":"text","text":"\u{feff}\u{a0}"}]),
                Some("Previous answer"),
            ),
            (
                "aborted",
                json!([{"type":"text","text":" New "},{"type":"text","text":"partial "}]),
                Some("New partial"),
            ),
            ("stop", json!([]), None),
        ] {
            let mut fixture = tempfile::NamedTempFile::new().unwrap();
            writeln!(fixture, "{}", json!({"type":"session","version":3})).unwrap();
            for (id, parent, reason, blocks) in [
                (
                    "first",
                    None,
                    "stop",
                    json!([{"type":"text","text":"Previous answer"}]),
                ),
                ("latest", Some("first"), reason, content),
            ] {
                writeln!(
                    fixture,
                    "{}",
                    json!({
                        "type":"message","id":id,"parentId":parent,
                        "message":{"role":"assistant","content":blocks,"stopReason":reason}
                    })
                )
                .unwrap();
            }
            let session = super::super::session_import::read(fixture.path()).unwrap();
            assert_eq!(
                session.last_assistant_text().as_deref(),
                expected,
                "{reason}"
            );
        }
    }

    #[test]
    fn failed_and_cancelled_turn_partials_are_display_only_and_not_duplicated() {
        assert_turn_partial(
            pi_rs::ModelFailure::Cancelled,
            "pi-rs:aborted-turn-partial",
            "aborted",
        );
        assert_turn_partial(
            pi_rs::ModelFailure::Failed,
            "pi-rs:failed-turn-partial",
            "error",
        );
        assert_turn_partial(
            pi_rs::ModelFailure::Retryable,
            "pi-rs:failed-turn-partial",
            "error",
        );
    }

    #[test]
    fn superseded_partial_round_trips_without_changing_model_context() {
        use super::super::rpc_entries::Entries;

        let mut initial = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        initial
            .append_user_with_images("first".into(), vec![], None)
            .unwrap();
        let mut records = initial.records().to_vec();
        let mut append = |event| {
            let parent = records.last().unwrap();
            records.push(Record {
                id: parent.id + 1,
                parent: Some(parent.id),
                version: parent.version,
                timestamp: None,
                run_id: None,
                event,
            });
        };
        append(Event::Assistant {
            content: String::new(),
            invocations: vec![],
            usage: None,
            request_id: None,
        });
        let operation_id = Uuid::new_v4();
        append(Event::Assistant {
            content: String::new(),
            invocations: vec![Invocation {
                operation_id,
                call: pi_rs::ToolCall {
                    id: "fixture-call".into(),
                    name: "fixture".into(),
                    arguments: "{}".into(),
                },
            }],
            usage: None,
            request_id: None,
        });
        append(Event::ToolStarted {
            operation_id,
            tool_execution: None,
        });
        append(Event::ToolFinished {
            operation_id,
            outcome: pi_rs::Outcome::Succeeded("fixture result".into()),
            states: Default::default(),
        });
        append(Event::Assistant {
            content: "measured answer".into(),
            invocations: vec![],
            usage: Some(Usage {
                input_tokens: 83,
                output_tokens: 7,
            }),
            request_id: None,
        });
        append(Event::User {
            content: "second".into(),
            input_id: None,
        });
        let request_id = Uuid::new_v4();
        append(Event::SourceEntry {
            format: "pi-rs:failed-turn-partial".into(),
            entry: json!({"requestId":request_id}),
        });
        append(Event::ModelFinished {
            request_id,
            metadata: ModelMetadata::default(),
            usage: UsageReport::Unconfirmed,
            failure: Some(pi_rs::ModelFailure::Retryable),
            partial: "partial answer".into(),
            reply: None,
        });
        let mut explicit = Session::from_records(records.clone()).unwrap();
        let partial = explicit.head();
        explicit.edit_context(partial, None).unwrap();
        records.push(Record {
            id: partial + 1,
            parent: Some(partial),
            version: records.last().unwrap().version,
            timestamp: None,
            run_id: None,
            event: Event::SourceEntry {
                format: "pi-rs:retry-scheduled".into(),
                entry: json!({"requestId":request_id}),
            },
        });
        let mut other_run = records.last().unwrap().clone();
        other_run.run_id = Some(Uuid::nil());
        assert_eq!(pi_rs::superseded_turn_partial(&records, &other_run), None);
        let scheduled = Session::from_records(records).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let round_trip = |session: &Session, superseded: bool| {
            let path = directory.path().join("share.jsonl");
            let body = Entries::new(session)
                .write_share_branch(session, directory.path())
                .unwrap();
            let edit: Value = serde_json::from_slice(
                body.trim_ascii_end()
                    .rsplit(|byte| *byte == b'\n')
                    .next()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(edit["type"], "context_edit");
            assert!(edit["replacement"].is_null());
            assert_eq!(
                edit.get(pi_rs::pi_import::SUPERSEDED_PARTIAL_FIELD),
                superseded.then_some(&Value::Bool(true))
            );
            std::fs::write(&path, body).unwrap();
            super::super::session_import::read(&path).unwrap()
        };

        let expected = snapshot(&scheduled).1;
        let mut imported = round_trip(&scheduled, true);
        for _ in 0..2 {
            let (visible, native) = snapshot(&imported);
            assert_eq!(native, expected);
            assert_eq!(native.len(), 6);
            assert!(
                matches!(&native[1], Message::Assistant { content, calls, .. } if content.is_empty() && calls.is_empty())
            );
            assert!(
                matches!(&native[3], Message::Tool { call_id, .. } if call_id == "fixture-call")
            );
            assert!(
                !visible
                    .iter()
                    .any(|message| message["stopReason"] == "error")
            );
            assert_eq!(
                imported.last_assistant_text().as_deref(),
                Some("measured answer")
            );
            let estimate = imported.context_usage_estimate();
            assert_eq!(estimate.usage_tokens, 90);
            assert!(estimate.last_usage_record.is_some());
            imported = round_trip(&imported, true);
        }

        let imported = round_trip(&explicit, false);
        assert_eq!(
            imported.last_assistant_text().as_deref(),
            Some("measured answer")
        );
        assert_eq!(imported.context_usage_estimate().last_usage_record, None);
        assert_eq!(snapshot(&imported).1.len(), 5);

        let bytes = Entries::new(&scheduled)
            .write_share_branch(&scheduled, directory.path())
            .unwrap();
        let mut entries: Vec<Value> = bytes
            .trim_ascii_end()
            .split(|byte| *byte == b'\n')
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        let measured = entries
            .iter()
            .find(|entry| entry["message"]["usage"]["input"] == 83)
            .unwrap()["id"]
            .clone();
        entries.last_mut().unwrap()["targetId"] = measured;
        let path = directory.path().join("flagged-edit-to-success.jsonl");
        let mut file = std::fs::File::create(&path).unwrap();
        for entry in entries {
            writeln!(file, "{entry}").unwrap();
        }
        let imported = super::super::session_import::read(&path).unwrap();
        assert_eq!(imported.context_usage_estimate().last_usage_record, None);
        assert_eq!(
            imported.last_assistant_text().as_deref(),
            Some("partial answer")
        );
    }

    #[test]
    fn superseded_partial_import_requires_nearest_completion_on_its_branch() {
        let reply = |id, parent, stop, text| {
            json!({"type":"message","id":id,"parentId":parent,"message":{
                "role":"assistant","stopReason":stop,"content":[{"type":"text","text":text}]
            }})
        };
        let mut measured = reply("measured", "early", "stop", "measured answer");
        measured["message"]["usage"] = json!({"input":83,"output":7});
        let history = [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"prompt","parentId":null,"message":{
                "role":"user","content":"question"
            }}),
            reply("early", "prompt", "error", "older partial"),
            measured,
            reply("retry", "measured", "error", "retry partial"),
            json!({"type":"label","id":"label","parentId":"retry","targetId":"retry","label":"note"}),
            reply("sibling", "measured", "error", "sibling partial"),
        ];
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("history.jsonl");
        for (parent, target, replacement, expected) in [
            (
                "label",
                "retry",
                Some(Value::Null),
                Some((90, &["older partial", "measured answer"][..])),
            ),
            (
                "measured",
                "early",
                Some(Value::Null),
                Some((0, &["measured answer"][..])),
            ),
            ("label", "sibling", Some(Value::Null), None),
            (
                "label",
                "missing",
                Some(Value::Null),
                Some((
                    90,
                    &["older partial", "measured answer", "retry partial"][..],
                )),
            ),
            (
                "label",
                "retry",
                None,
                Some((0, &["older partial", "measured answer"][..])),
            ),
        ] {
            let mut edit = json!({"type":"context_edit","id":"edit","parentId":parent,"targetId":target,
                (pi_rs::pi_import::SUPERSEDED_PARTIAL_FIELD):true});
            if let Some(replacement) = replacement {
                edit["replacement"] = replacement;
            }
            let mut file = std::fs::File::create(&path).unwrap();
            for entry in history.iter().chain(std::iter::once(&edit)) {
                writeln!(file, "{entry}").unwrap();
            }
            let imported = super::super::session_import::read(&path);
            let Some((expected_usage, expected_assistants)) = expected else {
                let error = imported.err().expect("known sibling edit must be rejected");
                assert!(error.to_string().contains("outside its branch"), "{edit}");
                continue;
            };
            let imported = imported.unwrap();
            let estimate = imported.context_usage_estimate();
            assert_eq!(estimate.usage_tokens, expected_usage, "{edit}");
            assert_eq!(
                estimate.last_usage_record.is_some(),
                expected_usage > 0,
                "{edit}"
            );
            let assistants: Vec<_> = imported
                .current_messages()
                .into_iter()
                .filter_map(|message| match message {
                    Message::Assistant { content, .. } => Some(content),
                    _ => None,
                })
                .collect();
            assert_eq!(assistants, expected_assistants, "{edit}");
        }
    }

    #[test]
    fn repeated_superseded_partial_edits_preserve_the_measured_anchor() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("repeated-edits.jsonl");
        let mut file = std::fs::File::create(&path).unwrap();
        for entry in [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"prompt","parentId":null,
                "message":{"role":"user","content":"question"}}),
            json!({"type":"message","id":"measured","parentId":"prompt","message":{
                "role":"assistant","stopReason":"stop","usage":{"input":83,"output":7},
                "content":[{"type":"text","text":"measured answer"}]
            }}),
            json!({"type":"message","id":"partial","parentId":"measured","message":{
                "role":"assistant","stopReason":"error",
                "content":[{"type":"text","text":"retry partial"}]
            }}),
        ] {
            writeln!(file, "{entry}").unwrap();
        }
        let mut parent = "partial".to_owned();
        for index in 0..4_000 {
            let id = format!("edit{index}");
            let edit = json!({"type":"context_edit","id":id,"parentId":parent,
                "targetId":"partial","replacement":null,
                (pi_rs::pi_import::SUPERSEDED_PARTIAL_FIELD):true});
            writeln!(file, "{edit}").unwrap();
            parent = id;
        }
        drop(file);
        let imported = super::super::session_import::read(&path).unwrap();
        let estimate = imported.context_usage_estimate();
        assert_eq!(estimate.usage_tokens, 90);
        assert!(estimate.last_usage_record.is_some());
        assert_eq!(
            imported.last_assistant_text().as_deref(),
            Some("measured answer")
        );
        assert_eq!(imported.current_messages().len(), 2);
    }

    #[test]
    fn repeated_native_omissions_follow_the_parent_branch_and_run() {
        use super::super::rpc_entries::Entries;

        let initial = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let mut records = initial.records().to_vec();
        let run = Uuid::from_u128(1);
        let other_run = Uuid::from_u128(2);
        let request = Uuid::from_u128(3);
        let newer_request = Uuid::from_u128(4);
        let mut append = |run_id, event| {
            let last = records.last().unwrap();
            let id = last.id + 1;
            let parent = match last.event {
                Event::Checkout { target } => target,
                _ => last.id,
            };
            records.push(Record {
                id,
                parent: Some(parent),
                version: last.version,
                timestamp: None,
                run_id: Some(run_id),
                event,
            });
            id
        };
        let marker = |format: &str, request_id| Event::SourceEntry {
            format: format.into(),
            entry: json!({"requestId":request_id}),
        };
        let failed = |request_id, text: &str| Event::ModelFinished {
            request_id,
            metadata: ModelMetadata::default(),
            usage: UsageReport::Unconfirmed,
            failure: Some(pi_rs::ModelFailure::Retryable),
            partial: text.into(),
            reply: None,
        };
        append(run, marker("pi-rs:failed-turn-partial", request));
        let partial = append(run, failed(request, "original partial"));
        let valid: Vec<_> = (0..2_048)
            .map(|index| {
                let format = if index % 2 == 0 {
                    "pi-rs:retry-scheduled"
                } else {
                    "pi-rs:overflow-recovery"
                };
                append(run, marker(format, request))
            })
            .collect();

        append(run, Event::Checkout { target: partial });
        append(run, marker("pi-rs:failed-turn-partial", newer_request));
        append(run, failed(newer_request, "newer partial"));
        let stale = append(run, marker("pi-rs:retry-scheduled", request));

        append(run, Event::Checkout { target: partial });
        append(other_run, marker("fixture:run-boundary", request));
        let fenced = append(run, marker("pi-rs:retry-scheduled", request));

        append(run, Event::Checkout { target: partial });
        let resumed = append(run, marker("pi-rs:retry-scheduled", request));
        let mut session = Session::from_records(records).unwrap();
        assert_eq!(session.last_assistant_text(), None);
        assert!(snapshot(&session).0.is_empty());

        let entries = Entries::new(&session).after(None).unwrap();
        let edits: Vec<_> = entries["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["type"] == "context_edit")
            .collect();
        assert_eq!(edits.len(), valid.len() + 1);
        for (edit, id) in edits.iter().zip(valid.iter().copied().chain([resumed])) {
            assert_eq!(edit["id"], id.to_string());
            assert_eq!(edit["targetId"], partial.to_string());
            assert_eq!(edit[pi_rs::pi_import::SUPERSEDED_PARTIAL_FIELD], true);
        }

        let directory = tempfile::tempdir().unwrap();
        let share = Entries::new(&session)
            .write_share_branch(&session, directory.path())
            .unwrap();
        let entry: Value = serde_json::from_slice(
            share
                .trim_ascii_end()
                .rsplit(|byte| *byte == b'\n')
                .next()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(entry["id"], resumed.to_string());
        assert_eq!(entry["targetId"], partial.to_string());

        session.checkout(*valid.last().unwrap()).unwrap();
        assert_eq!(session.last_assistant_text(), None);
        assert!(snapshot(&session).0.is_empty());
        for (head, expected) in [(stale, "newer partial"), (fenced, "original partial")] {
            session.checkout(head).unwrap();
            assert_eq!(session.last_assistant_text().as_deref(), Some(expected));
            assert_eq!(
                snapshot(&session).0.last().unwrap()["content"][0]["text"],
                expected
            );
        }
    }

    fn assert_turn_partial(failure: pi_rs::ModelFailure, marker: &str, stop: &str) {
        let mut initial = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        initial
            .append_user_with_images("question".into(), vec![], None)
            .unwrap();
        let request_id = Uuid::new_v4();
        let mut records = initial.records().to_vec();
        let mut append = |event| {
            let parent = records.last().unwrap();
            records.push(Record {
                id: parent.id + 1,
                parent: Some(parent.id),
                version: parent.version,
                timestamp: None,
                run_id: None,
                event,
            });
        };
        append(Event::ModelRequested {
            model: "fixture".into(),
            messages: 1,
            tools: 0,
            max_output_tokens: 64,
            request_id: Some(request_id),
            context_head: None,
            context_sha256: None,
            context_transformed: None,
            context_configuration_sha256: None,
            tool_decision: None,
        });
        append(Event::SourceEntry {
            format: marker.into(),
            entry: json!({"requestId":request_id}),
        });
        append(Event::ModelFinished {
            request_id,
            metadata: ModelMetadata::default(),
            usage: UsageReport::Unconfirmed,
            failure: Some(failure),
            partial: "partial answer".into(),
            reply: None,
        });
        let session = Session::from_records(records.clone()).unwrap();
        let (visible, native) = snapshot(&session);
        assert_eq!(visible.len(), 2);
        assert_eq!(count(&session), visible.len());
        assert_eq!(
            visible[1]["content"],
            json!([{"type":"text","text":"partial answer"}])
        );
        assert_eq!(visible[1]["stopReason"], stop);
        assert_eq!(
            session.last_assistant_text().as_deref(),
            Some("partial answer")
        );
        assert_eq!(native.len(), 1);
        if failure == pi_rs::ModelFailure::Retryable {
            let mut scheduled_records = records.clone();
            let target = session.head();
            scheduled_records.push(Record {
                id: target + 1,
                parent: Some(target),
                version: records.last().unwrap().version,
                timestamp: None,
                run_id: None,
                event: Event::SourceEntry {
                    format: "pi-rs:retry-scheduled".into(),
                    entry: json!({"requestId": request_id}),
                },
            });
            let scheduled = Session::from_records(scheduled_records).unwrap();
            assert_eq!(snapshot(&scheduled).0.len(), 1);
            let wire = super::super::rpc_entries::Entries::new(&scheduled)
                .after(None)
                .unwrap();
            let entries = wire["entries"].as_array().unwrap();
            assert_eq!(entries[entries.len() - 2]["message"], visible[1]);
            assert_eq!(entries.last().unwrap()["type"], "context_edit");
            assert_eq!(entries.last().unwrap()["targetId"], target.to_string());
        }
        let mut reopened = Session::from_records(session.records().to_vec()).unwrap();
        assert_eq!(snapshot(&reopened).0, visible);
        let target = reopened.head();
        reopened
            .edit_context(target, Some(pi_rs::ContextContent::Text("changed".into())))
            .unwrap();
        assert_eq!(snapshot(&reopened).0[1]["content"][0]["text"], "changed");
        assert_eq!(reopened.last_assistant_text().as_deref(), Some("changed"));
        assert_eq!(reopened.current_messages().len(), 1);
        let mut reopened = Session::from_records(reopened.records().to_vec()).unwrap();
        assert_eq!(snapshot(&reopened).0[1]["content"][0]["text"], "changed");
        reopened.edit_context(target, None).unwrap();
        assert_eq!(snapshot(&reopened).0.len(), 1);
        assert_eq!(reopened.last_assistant_text(), None);
        assert_eq!(count(&reopened), 1);
        let reopened = Session::from_records(reopened.records().to_vec()).unwrap();
        assert_eq!(snapshot(&reopened).0.len(), 1);
        let parent = records.last().unwrap();
        records.push(Record {
            id: parent.id + 1,
            parent: Some(parent.id),
            version: parent.version,
            timestamp: None,
            run_id: None,
            event: Event::Assistant {
                content: "partial answer".into(),
                invocations: vec![],
                usage: None,
                request_id: Some(request_id),
            },
        });
        let session = Session::from_records(records).unwrap();
        let (visible, _) = snapshot(&session);
        assert_eq!(visible.len(), 2);
        assert_eq!(count(&session), visible.len());
    }

    #[test]
    fn unmarked_cancelled_summary_is_not_visible() {
        let mut initial = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        initial
            .append_user_with_images("question".into(), vec![], None)
            .unwrap();
        let mut records = initial.records().to_vec();
        let parent = records.last().unwrap();
        records.push(Record {
            id: parent.id + 1,
            parent: Some(parent.id),
            version: parent.version,
            timestamp: None,
            run_id: None,
            event: Event::ModelFinished {
                request_id: Uuid::new_v4(),
                metadata: ModelMetadata::default(),
                usage: UsageReport::Unconfirmed,
                failure: Some(pi_rs::ModelFailure::Cancelled),
                partial: "private summary".into(),
                reply: None,
            },
        });
        let mut session = Session::from_records(records).unwrap();
        let (visible, _) = snapshot(&session);
        assert_eq!(visible.len(), 1);
        assert_eq!(count(&session), 1);
        assert_eq!(session.last_assistant_text(), None);
        let target = session.head();
        assert!(session.edit_context(target, None).is_err());
        assert!(
            session
                .edit_context(target, Some(pi_rs::ContextContent::Text("exposed".into())))
                .is_err()
        );
    }

    #[test]
    fn native_user_history_uses_blocks_and_pi_imports_keep_original_content() {
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .append_user_with_images("hello".into(), vec![], None)
            .unwrap();
        session
            .append_user_with_images(
                "".into(),
                vec![pi_rs::ImageContent {
                    data: "aW1hZ2U=".into(),
                    mime_type: "image/png".into(),
                }],
                None,
            )
            .unwrap();
        let (visible, native) = snapshot(&session);
        assert_eq!(
            visible[0]["content"],
            json!([{ "type":"text", "text":"hello" }])
        );
        assert_eq!(
            visible[1]["content"],
            json!([{ "type":"text", "text":"" }, { "type":"image", "data":"aW1hZ2U=", "mimeType":"image/png" }])
        );
        assert!(matches!(&native[0], Message::User { content } if content == "hello"));

        let mut fixture = tempfile::NamedTempFile::new().unwrap();
        let imported = [
            json!({"role":"user", "content":"original string", "timestamp":1}),
            json!({"role":"user", "content":[{"type":"image", "data":"aW1hZ2U=", "mimeType":"image/png"}, {"type":"text", "text":"after"}], "timestamp":2}),
        ];
        writeln!(fixture, "{}", json!({"type":"session", "version":3})).unwrap();
        for (index, message) in imported.iter().enumerate() {
            writeln!(fixture, "{}", json!({"type":"message", "id":format!("u{index}"), "parentId": if index == 0 { None } else { Some("u0") }, "message":message})).unwrap();
        }
        let imported_session = super::super::session_import::read(fixture.path()).unwrap();
        let (visible, _) = snapshot(&imported_session);
        assert_eq!(visible, imported);
    }

    #[test]
    fn reconstructed_native_tool_message_preserves_multimodal_order() {
        let blocks = json!([
            {"type":"text","text":"before"},
            {"type":"image","mimeType":"image/png","data":"aW1hZ2U="},
            {"type":"text","text":"after"}
        ]);
        let outcome = pi_rs::Outcome::StructuredWithDetails {
            data: json!({"content":blocks,"structuredContent":{"answer":42},"duration":3}),
            attachments: vec![],
            details: json!({"source":"fixture"}),
        };
        let record = Record {
            timestamp: None,
            run_id: None,
            version: 1,
            id: 1,
            parent: None,
            event: Event::ToolFinished {
                operation_id: Uuid::new_v4(),
                outcome: outcome.clone(),
                states: Default::default(),
            },
        };
        let message = Message::Tool {
            call_id: "call".into(),
            content: outcome.tool_content(),
            is_error: false,
            is_structured: Some(true),
        };
        let value = Projection::default().message(
            std::slice::from_ref(&record),
            &record,
            &message,
            false,
            None,
        );
        assert_eq!(value["content"], blocks);
        assert_eq!(value["nativeData"]["duration"], 3);
        assert_eq!(value["structuredContent"], json!({"answer":42}));
        assert_eq!(value["details"]["source"], "fixture");
        assert!(value.get("durationMs").is_none());

        let metadata = BTreeMap::from([
            (record.id, json!({"durationMs":0})),
            (record.id + 1, json!({"durationMs":500})),
        ]);
        let value = Projection::default().message(
            std::slice::from_ref(&record),
            &record,
            &message,
            false,
            Some(MetadataSource::Snapshot(&metadata)),
        );
        assert_eq!(value["durationMs"], 0);
    }

    #[test]
    fn markerless_custom_provider_keeps_logical_identity() {
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .select_provider_model(Some("relay"), "selected-model", None)
            .unwrap();
        let mut records = session.records().to_vec();
        let request_id = Uuid::new_v4();
        for event in [
            Event::ModelRequested {
                model: "selected-model".into(),
                messages: 0,
                tools: 0,
                max_output_tokens: 128,
                request_id: Some(request_id),
                context_head: None,
                context_sha256: None,
                context_transformed: None,
                context_configuration_sha256: None,
                tool_decision: None,
            },
            Event::ModelFinished {
                request_id,
                metadata: ModelMetadata {
                    resolved_model: Some(pi_rs::ResolvedModelIdentity {
                        provider: "anthropic".into(),
                        model: "physical-model".into(),
                    }),
                    ..Default::default()
                },
                usage: UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: None,
            },
            Event::Assistant {
                content: "answer".into(),
                invocations: Vec::new(),
                usage: None,
                request_id: Some(request_id),
            },
        ] {
            let parent = records.last().unwrap().id;
            let version = records.last().unwrap().version;
            records.push(Record {
                id: parent + 1,
                parent: Some(parent),
                version,
                timestamp: None,
                run_id: None,
                event,
            });
        }
        let session = Session::from_records(records).unwrap();
        let messages = snapshot(&session).0;
        let assistant = messages
            .iter()
            .find(|message| message["role"] == "assistant")
            .unwrap();
        assert_eq!(assistant["provider"], "relay");
        assert_eq!(assistant["model"], "selected-model");
        assert_eq!(assistant["responseModel"], "physical-model");
    }

    #[test]
    fn rpc_projects_system_updates_and_the_active_compaction_snapshot() {
        let mut fixture = tempfile::NamedTempFile::new().unwrap();
        for entry in [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"u","parentId":null,"message":{"role":"user","content":"kept"}}),
            json!({"type":"message","id":"s","parentId":"u","message":{"role":"system","content":"earlier","timestamp":7}}),
            json!({"type":"compaction","id":"c","parentId":"s","firstKeptEntryId":"u","summary":"summary","systemMessage":{
                "role":"system","content":[{"type":"text","text":"saved"}],"timestamp":42,
                "toolsAdded":[{"name":"read","description":"Read","parameters":{}}]
            }}),
            json!({"type":"message","id":"update","parentId":"c","message":{"role":"system","content":null,"sections":{"rules":"updated"}}}),
            json!({"type":"message","id":"next","parentId":"update","message":{"role":"user","content":"next"}}),
        ] {
            writeln!(fixture, "{entry}").unwrap();
        }
        let mut session = super::super::session_import::read(fixture.path()).unwrap();
        let (visible, native) = snapshot(&session);
        let roles = |messages: &[Value]| {
            messages
                .iter()
                .map(|value| value["role"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            roles(&visible),
            ["system", "compactionSummary", "user", "system", "user"]
        );
        assert_eq!(visible[0]["content"][0]["text"], "saved");
        assert_eq!(visible[0]["timestamp"], 42);
        assert_eq!(visible[0]["toolsAdded"][0]["name"], "read");
        assert_eq!(visible[3]["content"], "");
        assert_eq!(visible[3]["sections"]["rules"], "updated");
        assert_eq!(native.len(), 3);
        assert_eq!(count(&session), visible.len());

        let previous = session
            .records()
            .iter()
            .find(|record| matches!(record.event, Event::SystemCheckpoint { .. }))
            .unwrap()
            .id;
        session.checkout(previous).unwrap();
        let (visible, _) = snapshot(&session);
        assert_eq!(roles(&visible), ["user", "system"]);
        assert_eq!(visible[1]["content"], "earlier");
        assert_eq!(count(&session), visible.len());
    }
}
