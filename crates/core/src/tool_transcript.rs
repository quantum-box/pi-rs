//! Replay model-facing tool loadouts without changing the public message shape.
use crate::{
    Event, ModelRequest, Record, Registry, ToolDeclaration, ToolSpec, ToolTranscriptChange,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const LOADOUT: &str = "pi-rs:tool-loadout-v1";

#[derive(Serialize, Deserialize, PartialEq)]
struct SavedToolDeclaration {
    #[serde(flatten)]
    declaration: ToolDeclaration,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mcp: Option<bool>,
}

fn registered_mcp_origin(registry: &Registry, spec: &ToolSpec) -> Option<bool> {
    registry
        .tool(&spec.name)
        .filter(|registered| registered.spec == *spec)
        .map(|registered| registered.tool.is_mcp_tool())
}

pub(crate) fn changed_loadout(
    branch: &[&Record],
    active: &[ToolDeclaration],
    registry: &Registry,
) -> Option<Event> {
    let prior = branch
        .iter()
        .rev()
        .take_while(|record| {
            !matches!(
                record.event,
                Event::Compacted {
                    system_prompt: Some(_),
                    ..
                }
            )
        })
        .find_map(|record| {
            if let Event::SourceEntry { format, entry } = &record.event
                && format == LOADOUT
            {
                return Vec::<SavedToolDeclaration>::deserialize(entry).ok();
            }
            None
        });
    let active: Vec<_> = active
        .iter()
        .map(|declaration| SavedToolDeclaration {
            mcp: registered_mcp_origin(registry, &declaration.spec),
            declaration: declaration.clone(),
        })
        .collect();
    (prior.as_ref() != Some(&active)).then(|| Event::SourceEntry {
        format: LOADOUT.into(),
        entry: serde_json::json!(active),
    })
}

/// Reconstruct the model-facing loadout after each recorded change. Numbers in
/// `message_sources` correspond to a retained request's conversation items,
/// excluding the leading system message and optional compaction summary.
pub(crate) fn replay(
    branch: &[&Record],
    message_sources: &[u64],
    first_conversation_index: usize,
    registry: &Registry,
    active: &[ToolDeclaration],
) -> Vec<ToolTranscriptChange> {
    let retained_sources: BTreeSet<_> = message_sources.iter().copied().collect();
    // Allow an imported declaration to explain a retained call even when the
    // current registry no longer has that tool. Execution uses the live loadout.
    let tools = registry.tool_snapshot();
    let mut permitted: BTreeSet<&str> = tools.keys().map(String::as_str).collect();
    for record in branch {
        if let Event::Assistant { invocations, .. } = &record.event
            && retained_sources.contains(&record.id)
        {
            permitted.extend(
                invocations
                    .iter()
                    .map(|invocation| invocation.call.name.as_str()),
            );
        }
    }
    let mut loadout = Vec::<SavedToolDeclaration>::new();
    let mut snapshots = BTreeMap::new();
    let mut history = branch;
    let snapshot_index = branch.iter().rposition(|record| {
        matches!(
            record.event,
            Event::Compacted {
                system_prompt: Some(_),
                ..
            }
        )
    });
    if let Some(index) = snapshot_index {
        let compacted = branch[index];
        let Event::Compacted {
            system_prompt: Some(snapshot),
            ..
        } = &compacted.event
        else {
            unreachable!("selected compaction contains its system prompt")
        };
        let before = &branch[..index];
        let parent = |id| before.iter().find(|record| record.id == id).copied();
        let source = compacted.parent.and_then(parent).and_then(|record| {
            if matches!(record.event, Event::ModelFinished { .. }) {
                record.parent.and_then(parent)
            } else {
                Some(record)
            }
        });
        let original = source.and_then(|source| {
            let Event::SourceEntry { format, entry } = &source.event else {
                return None;
            };
            (format == "pi"
                && entry["type"] == "compaction"
                && source.timestamp == compacted.timestamp)
                .then_some(entry)
        });
        let declarations = imported_declarations(original, "/systemMessage/toolsAdded");
        loadout = snapshot
            .tools
            .iter()
            .filter(|tool| permitted.contains(tool.name.as_str()))
            .map(|tool| imported_declaration(tool, &declarations))
            .collect();
        // Pi uses the last compaction's snapshot as the leading declaration,
        // including for messages retained from before the compaction record.
        snapshots.insert(0, replayable_loadout(&loadout, registry));
        history = &branch[index + 1..];
    }

    let mut pi_source = None;
    for record in history {
        let first_native_loadout = snapshots.is_empty()
            && matches!(&record.event, Event::SourceEntry { format, .. } if format == LOADOUT);
        match &record.event {
            Event::SourceEntry { format, entry } if format == "pi" => {
                pi_source = Some((record.id, entry));
                continue;
            }
            Event::SystemCheckpoint {
                tools_added,
                tools_removed,
                ..
            } if !tools_added.is_empty() || !tools_removed.is_empty() => {
                loadout.retain(|tool| !tools_removed.contains(&tool.declaration.spec.name));
                // Imported checkpoints retain plain ToolSpecs in the prepared
                // journal. Read optional constraints from their paired Pi entry.
                let source = pi_source
                    .filter(|(id, _)| Some(*id) == record.parent)
                    .map(|(_, source)| source);
                let original = imported_declarations(source, "/message/toolsAdded");
                for tool in tools_added
                    .iter()
                    .filter(|tool| permitted.contains(tool.name.as_str()))
                {
                    let declaration = imported_declaration(tool, &original);
                    if let Some(existing) = loadout
                        .iter_mut()
                        .find(|existing| existing.declaration.spec.name == tool.name)
                    {
                        *existing = declaration;
                    } else {
                        loadout.push(declaration);
                    }
                }
            }
            Event::SourceEntry { format, entry } if format == LOADOUT => {
                let Ok(tools) = Vec::<SavedToolDeclaration>::deserialize(entry) else {
                    continue;
                };
                loadout = tools;
            }
            _ => continue,
        }
        let index = if first_native_loadout {
            0
        } else {
            message_sources
                .iter()
                .rposition(|source| *source <= record.id)
                .map_or_else(
                    || snapshot_index.map_or(0, |_| first_conversation_index),
                    |index| first_conversation_index + index + 1,
                )
        };
        // Changes with no model-visible item between them share one boundary.
        snapshots.insert(index, replayable_loadout(&loadout, registry));
    }
    let final_index = if snapshots.is_empty() {
        0
    } else {
        first_conversation_index + message_sources.len()
    };
    if snapshots
        .last_key_value()
        .is_none_or(|(_, last)| last != active)
    {
        snapshots.insert(final_index, active.to_vec());
    }

    let mut previous = Vec::<ToolDeclaration>::new();
    snapshots
        .into_iter()
        .filter_map(|(message_index, next)| {
            let names: BTreeSet<_> = next.iter().map(|tool| tool.spec.name.as_str()).collect();
            let removed: Vec<_> = previous
                .iter()
                .filter(|tool| !names.contains(tool.spec.name.as_str()))
                .map(|tool| tool.spec.name.clone())
                .collect();
            let by_name: BTreeMap<_, _> = previous
                .iter()
                .map(|tool| (tool.spec.name.as_str(), tool))
                .collect();
            let added: Vec<_> = next
                .iter()
                .filter(|tool| by_name.get(tool.spec.name.as_str()).copied() != Some(*tool))
                .cloned()
                .collect();
            previous = next;
            (!added.is_empty() || !removed.is_empty()).then_some(ToolTranscriptChange {
                message_index,
                added,
                removed,
            })
        })
        .collect()
}

fn replayable_loadout(
    loadout: &[SavedToolDeclaration],
    registry: &Registry,
) -> Vec<ToolDeclaration> {
    loadout
        .iter()
        .filter_map(|saved| {
            let spec = &saved.declaration.spec;
            // Older native and imported Pi declarations omit ownership.
            // An exact live definition supplies evidence when no origin was saved.
            let mcp = saved.mcp.or_else(|| registered_mcp_origin(registry, spec));
            (mcp != Some(true) || crate::is_mcp_input_schema_declarable(&spec.parameters))
                .then(|| saved.declaration.clone())
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolTranscriptMode {
    TopLevel,
    Additions,
    Changes,
}

impl ToolTranscriptMode {
    pub fn from_capabilities(
        mid_conversation_system: bool,
        additional_tools: bool,
        tool_search: bool,
    ) -> Self {
        if mid_conversation_system && additional_tools {
            Self::Changes
        } else if tool_search {
            Self::Additions
        } else {
            Self::TopLevel
        }
    }
}

pub struct ToolTranscriptPlan<'a> {
    pub top_level: Vec<&'a ToolDeclaration>,
    pub anchored: &'a [ToolTranscriptChange],
}

/// The tool declarations reflected in top-level tools can precede the active
/// loadout only if every remaining historical change is append-only.
pub fn plan_tool_transcript<'a>(
    mode: ToolTranscriptMode,
    checkpoints: &'a [ToolTranscriptChange],
    active: &'a [ToolDeclaration],
) -> ToolTranscriptPlan<'a> {
    if checkpoints.is_empty() || mode == ToolTranscriptMode::TopLevel {
        return ToolTranscriptPlan {
            top_level: active.iter().collect(),
            anchored: &[],
        };
    }

    let folded = if mode == ToolTranscriptMode::Changes {
        0
    } else {
        folded_addition_checkpoints(checkpoints)
    };

    let mut top_level: Vec<&ToolDeclaration> = Vec::new();
    for checkpoint in &checkpoints[..folded] {
        top_level.retain(|tool| !checkpoint.removed.contains(&tool.spec.name));
        for tool in &checkpoint.added {
            if let Some(existing) = top_level
                .iter_mut()
                .find(|item| item.spec.name == tool.spec.name)
            {
                *existing = tool;
            } else {
                top_level.push(tool);
            }
        }
    }

    ToolTranscriptPlan {
        top_level,
        anchored: &checkpoints[folded..],
    }
}

fn folded_addition_checkpoints(checkpoints: &[ToolTranscriptChange]) -> usize {
    let mut declared = BTreeSet::new();
    let mut folded = usize::from(checkpoints[0].message_index == 0);
    for (index, checkpoint) in checkpoints.iter().enumerate() {
        if !checkpoint.removed.is_empty() {
            folded = index + 1;
        }
        for tool in &checkpoint.added {
            if !declared.insert(tool.spec.name.as_str()) {
                folded = index + 1;
            }
        }
    }
    folded
}

/// A model transcript bound to the messages and tool names of one prepared request.
#[derive(Clone)]
pub struct BoundToolTranscript {
    request: String,
    changes: Vec<ToolTranscriptChange>,
}

fn tool_transcript_request_identity(request: &ModelRequest) -> Option<String> {
    let tool_names: Vec<&str> = request
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect();
    crate::protected_model_fingerprint(&(
        "tool-transcript-request-v1",
        &request.model,
        &request.messages,
        tool_names,
    ))
}

impl BoundToolTranscript {
    pub fn bind(request: &ModelRequest, changes: &[ToolTranscriptChange]) -> Option<Self> {
        Some(Self {
            request: tool_transcript_request_identity(request)?,
            changes: changes.to_vec(),
        })
    }

    pub fn changes_for(&self, request: &ModelRequest) -> Option<&[ToolTranscriptChange]> {
        (tool_transcript_request_identity(request).as_deref() == Some(&self.request))
            .then_some(self.changes.as_slice())
    }
}

fn imported_declarations(source: Option<&serde_json::Value>, path: &str) -> Vec<ToolDeclaration> {
    source
        .and_then(|entry| entry.pointer(path)?.as_array())
        .into_iter()
        .flatten()
        .filter_map(|tool| serde_json::from_value(tool.clone()).ok())
        .collect()
}

fn imported_declaration(tool: &ToolSpec, declarations: &[ToolDeclaration]) -> SavedToolDeclaration {
    let declaration = declarations
        .iter()
        .find(|declaration| declaration.spec == *tool)
        .cloned()
        .unwrap_or_else(|| ToolDeclaration {
            spec: tool.clone(),
            constrained_sampling: None,
        });
    SavedToolDeclaration {
        declaration,
        mcp: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Extension, MemoryStore, Outcome, Session, Tool, ToolContext};
    use std::sync::Arc;

    // Emitted by upstream Pi for a 54-character server named entirely with 's'
    // and a remote tool named "lookup".
    const SHORTENED_MCP_NAME: &str =
        "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssss_5a07568f";

    struct ReplayTool(ToolSpec, bool);

    #[async_trait::async_trait]
    impl Tool for ReplayTool {
        fn spec(&self) -> ToolSpec {
            self.0.clone()
        }

        fn is_mcp_tool(&self) -> bool {
            self.1
        }

        fn is_model_declarable(&self) -> bool {
            !self.1 || crate::is_mcp_input_schema_declarable(&self.0.parameters)
        }

        async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
            unreachable!("tool transcript tests do not invoke tools")
        }
    }

    fn registry(tools: &[(&ToolDeclaration, bool)]) -> Registry {
        struct ReplayTools(Vec<Arc<dyn Tool>>);
        impl Extension for ReplayTools {
            fn id(&self) -> &str {
                "replay-fixture"
            }

            fn tools(&self) -> Vec<Arc<dyn Tool>> {
                self.0.clone()
            }
        }

        let mut registry = Registry::default();
        registry
            .register(Arc::new(ReplayTools(
                tools
                    .iter()
                    .map(|(declaration, mcp)| {
                        Arc::new(ReplayTool(declaration.spec.clone(), *mcp)) as Arc<dyn Tool>
                    })
                    .collect(),
            )))
            .unwrap();
        registry
    }

    fn tool(name: &str, description: &str) -> ToolDeclaration {
        ToolDeclaration {
            spec: ToolSpec {
                name: name.into(),
                description: description.into(),
                parameters: serde_json::json!({"type":"object"}),
            },
            constrained_sampling: None,
        }
    }

    #[test]
    fn initial_native_catalog_stays_at_the_head_after_the_first_request() {
        let read = tool("read", "read a file");
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let user = session
            .append(Event::User {
                content: "first".into(),
                input_id: None,
            })
            .unwrap()
            .id;
        let active = [read];
        let registry = registry(&[(&active[0], false)]);
        let before = replay(&session.branch(), &[user], 1, &registry, &active);
        let persisted = changed_loadout(&session.branch(), &active, &registry).unwrap();
        session.append(persisted).unwrap();
        let after = replay(&session.branch(), &[user], 1, &registry, &active);
        assert_eq!(after, before);
        assert_eq!(after[0].message_index, 0);
    }

    #[test]
    fn replay_filters_recorded_mcp_schemas_and_keeps_eligible_replacements() {
        let invalid_parameters = serde_json::json!({
            "type": "object",
            "properties": {"query": {"properties": {"$field": {"type": "string"}}}}
        });
        let mut obsolete = tool(SHORTENED_MCP_NAME, "old MCP schema");
        obsolete.spec.parameters = invalid_parameters.clone();

        let mut historical = tool("mcp__docs__read", "historical description");
        historical.spec.parameters = serde_json::json!({
            "type": "object",
            "properties": {"query": {"type": "object", "default": {"properties": {"$field": 1}}}}
        });
        historical.constrained_sampling = Some(crate::ToolConstraint::JsonSchema {
            strict: crate::StrictToolPolicy::Prefer,
        });

        let mut ordinary = tool("mcp__docs__custom", "ordinary extension");
        ordinary.spec.parameters = invalid_parameters;
        let replacement = tool(SHORTENED_MCP_NAME, "replacement MCP schema");
        let saved_registry =
            registry(&[(&obsolete, true), (&historical, true), (&ordinary, false)]);
        let saved = [obsolete, historical.clone(), ordinary.clone()];
        let live_registry = registry(&[(&ordinary, false), (&replacement, true)]);
        let active = [ordinary.clone(), replacement.clone()];

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tool-transcript.jsonl");
        let mut session = Session::open(&path).unwrap();
        let loadout = changed_loadout(&session.branch(), &saved, &saved_registry).unwrap();
        let Event::SourceEntry { entry, .. } = &loadout else {
            panic!("expected a native loadout");
        };
        assert_eq!(entry[0]["mcp"], true);
        assert_eq!(entry[2]["mcp"], false);
        assert_eq!(Vec::<ToolDeclaration>::deserialize(entry).unwrap(), saved);
        let saved_entry = entry.clone();
        let loadout_id = session.append(loadout).unwrap().id;
        let user = session
            .append(Event::User {
                content: "use a tool".into(),
                input_id: None,
            })
            .unwrap()
            .id;
        drop(session);
        let session = Session::open(path).unwrap();
        let changes = replay(&session.branch(), &[user], 1, &live_registry, &active);
        let branch = session.branch();
        let record = branch
            .iter()
            .find(|record| record.id == loadout_id)
            .unwrap();
        assert!(matches!(&record.event, Event::SourceEntry { format, entry }
            if format == LOADOUT && *entry == saved_entry));

        assert_eq!(changes.len(), 2);
        assert_eq!(changes[0].message_index, 0);
        assert_eq!(changes[0].added, [historical.clone(), ordinary]);
        assert_eq!(changes[1].message_index, 2);
        assert_eq!(changes[1].added, [replacement]);
        assert_eq!(changes[1].removed, [historical.spec.name]);
    }

    #[test]
    fn replay_preserves_recorded_custom_origin_across_an_identical_mcp_replacement() {
        let mut custom = tool("mcp__docs__lookup", "custom tool");
        custom.spec.parameters = serde_json::json!({
            "type": "object", "properties": {"$field": {"type": "string"}}
        });
        let saved_registry = registry(&[(&custom, false)]);
        let live_registry = registry(&[(&custom, true)]);
        assert!(live_registry.active_tool_specs().is_empty());

        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let loadout = changed_loadout(
            &session.branch(),
            std::slice::from_ref(&custom),
            &saved_registry,
        )
        .unwrap();
        session.append(loadout).unwrap();
        let user = session
            .append(Event::User {
                content: "first".into(),
                input_id: None,
            })
            .unwrap()
            .id;
        let changes = replay(&session.branch(), &[user], 1, &live_registry, &[]);
        assert_eq!(changes[0].message_index, 0);
        assert_eq!(changes[0].added, [custom]);
        assert_eq!(changes[1].message_index, 2);
        assert_eq!(changes[1].removed, ["mcp__docs__lookup"]);
    }

    #[test]
    fn legacy_native_replay_only_filters_an_exact_live_mcp_definition() {
        let mut known_mcp = tool(SHORTENED_MCP_NAME, "known MCP tool");
        known_mcp.spec.parameters = serde_json::json!({
            "type": "object", "properties": {"$field": {"type": "string"}}
        });
        let mut ambiguous = tool("mcp__docs__lookup", "old definition");
        ambiguous.spec.parameters = known_mcp.spec.parameters.clone();
        let current = tool("mcp__docs__lookup", "current MCP definition");
        let registry = registry(&[(&known_mcp, true), (&current, true)]);
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session
            .append(Event::SourceEntry {
                format: LOADOUT.into(),
                entry: serde_json::json!([known_mcp.spec, ambiguous.spec]),
            })
            .unwrap();
        let user = session
            .append(Event::User {
                content: "first".into(),
                input_id: None,
            })
            .unwrap()
            .id;
        let active = std::slice::from_ref(&current);
        let changes = replay(&session.branch(), &[user], 1, &registry, active);

        assert_eq!(changes[0].message_index, 0);
        assert_eq!(changes[0].added, [ambiguous]);
        assert_eq!(changes[1].message_index, 2);
        assert_eq!(changes[1].added, active);
    }

    #[test]
    fn imported_tool_constraint_comes_from_the_paired_source_entry() {
        let mut declaration = tool("read", "read a file");
        declaration.constrained_sampling = Some(crate::ToolConstraint::JsonSchema {
            strict: crate::StrictToolPolicy::Prefer,
        });
        let mut ineligible = tool(SHORTENED_MCP_NAME, "imported MCP schema");
        ineligible.spec.parameters = serde_json::json!({
            "type": "object",
            "properties": {"StartTime<": {"type": "integer"}}
        });
        let entry = serde_json::json!({
            "type":"message", "message":{"role":"system","toolsAdded":[declaration.clone(), ineligible.clone()]}
        });
        let mut events = crate::pi_import::convert(
            &entry,
            &mut crate::pi_import::Branch::default(),
            &BTreeMap::new(),
        )
        .unwrap();
        let source = Record {
            timestamp: None,
            run_id: None,
            version: 1,
            id: 1,
            parent: None,
            event: Event::SourceEntry {
                format: "pi".into(),
                entry,
            },
        };
        let checkpoint = Record {
            id: 2,
            parent: Some(1),
            event: events.remove(0),
            ..source.clone()
        };
        let changes = replay(
            &[&source, &checkpoint],
            &[],
            1,
            &registry(&[(&declaration, false), (&ineligible, true)]),
            std::slice::from_ref(&declaration),
        );
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].added, [declaration]);
    }

    #[test]
    fn imported_compaction_tools_replace_the_head_before_retained_messages() {
        let old = tool("read", "before compaction");
        let mut replacement = tool("read", "after compaction");
        replacement.constrained_sampling = Some(crate::ToolConstraint::JsonSchema {
            strict: crate::StrictToolPolicy::Require,
        });
        let mut ineligible = tool(SHORTENED_MCP_NAME, "compacted MCP schema");
        ineligible.spec.parameters = serde_json::json!({
            "type": "object", "properties": {"$field": {"type": "string"}}
        });
        let entry = serde_json::json!({
            "type":"compaction", "id":"compact", "firstKeptEntryId":"compact", "summary":"prior",
            "systemMessage":{"content":"snapshot","toolsAdded":[replacement.clone(), ineligible.clone()]}
        });
        let mut events = crate::pi_import::convert(
            &entry,
            &mut crate::pi_import::Branch::default(),
            &BTreeMap::new(),
        )
        .unwrap();
        let old_loadout = Record {
            timestamp: None,
            run_id: None,
            version: 1,
            id: 1,
            parent: None,
            event: Event::SourceEntry {
                format: LOADOUT.into(),
                entry: serde_json::json!([old]),
            },
        };
        let retained = Record {
            id: 2,
            parent: Some(1),
            event: Event::User {
                content: "retained".into(),
                input_id: None,
            },
            ..old_loadout.clone()
        };
        let source = Record {
            id: 3,
            parent: Some(2),
            event: Event::SourceEntry {
                format: "pi".into(),
                entry,
            },
            ..old_loadout.clone()
        };
        let compacted = Record {
            id: 4,
            parent: Some(3),
            event: events.remove(0),
            ..old_loadout.clone()
        };
        let branch = [&old_loadout, &retained, &source, &compacted];
        let active = std::slice::from_ref(&replacement);
        let current = registry(&[(&replacement, false), (&ineligible, true)]);
        let replayed = replay(&branch, &[retained.id], 2, &current, active);
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].message_index, 0);
        assert_eq!(replayed[0].added, active);
        assert!(replayed[0].removed.is_empty());
        assert!(changed_loadout(&branch, active, &current).is_some());

        let later = tool("write", "after the compaction summary");
        let update = Record {
            id: 5,
            parent: Some(4),
            event: Event::SourceEntry {
                format: LOADOUT.into(),
                entry: serde_json::json!([later.clone()]),
            },
            ..old_loadout.clone()
        };
        let replayed = replay(
            &[&old_loadout, &retained, &source, &compacted, &update],
            &[],
            2,
            &registry(&[(&replacement, false), (&later, false), (&ineligible, true)]),
            std::slice::from_ref(&later),
        );
        assert_eq!(replayed.len(), 2);
        assert_eq!(replayed[0].message_index, 0);
        assert_eq!(replayed[0].added, active);
        assert_eq!(replayed[1].message_index, 2);
        assert_eq!(replayed[1].added, [later]);
    }

    #[test]
    fn restored_loadouts_keep_constraints_without_requiring_them_in_legacy_entries() {
        let plain = tool("read", "read a file");
        let mut strict = plain.clone();
        strict.constrained_sampling = Some(crate::ToolConstraint::JsonSchema {
            strict: crate::StrictToolPolicy::Require,
        });
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session
            .append(Event::SourceEntry {
                format: LOADOUT.into(),
                entry: serde_json::json!([plain.spec.clone()]),
            })
            .unwrap();
        let user = session
            .append(Event::User {
                content: "first".into(),
                input_id: None,
            })
            .unwrap()
            .id;
        let current = registry(&[(&strict, false)]);
        session
            .append(
                changed_loadout(&session.branch(), std::slice::from_ref(&strict), &current)
                    .unwrap(),
            )
            .unwrap();
        let active = [strict];
        let changes = replay(&session.branch(), &[user], 1, &current, &active);
        assert_eq!(changes[0].added, [plain]);
        assert_eq!(changes[1].message_index, 2);
        assert_eq!(changes[1].added, active);
        assert!(changed_loadout(&session.branch(), &active, &current).is_none());
    }

    #[test]
    fn native_history_keeps_tools_removed_from_the_current_registry() {
        let old = tool("old", "original extension tool");
        let active = tool("read", "current tool");
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let loadout = changed_loadout(
            &session.branch(),
            std::slice::from_ref(&old),
            &registry(&[(&old, false)]),
        )
        .unwrap();
        session.append(loadout).unwrap();
        let user = session
            .append(Event::User {
                content: "first".into(),
                input_id: None,
            })
            .unwrap()
            .id;
        let assistant = session
            .append(Event::Assistant {
                content: "done".into(),
                invocations: Vec::new(),
                usage: None,
                request_id: None,
            })
            .unwrap()
            .id;
        let active = [active];
        let current = registry(&[(&active[0], false)]);
        let changes = replay(&session.branch(), &[user, assistant], 1, &current, &active);
        assert_eq!(changes[0].message_index, 0);
        assert_eq!(changes[0].added, [old]);
        assert_eq!(changes[1].message_index, 3);
        assert_eq!(changes[1].removed, ["old"]);
        assert_eq!(changes[1].added, active);
    }

    #[test]
    fn imported_tool_history_keeps_unregistered_tools_used_by_retained_calls() {
        let mut old = tool(SHORTENED_MCP_NAME, "unidentified historical tool");
        old.spec.parameters = serde_json::json!({
            "type": "object", "properties": {"$field": {"type": "string"}}
        });
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session
            .append(Event::SystemCheckpoint {
                content: String::new(),
                sections: Vec::new(),
                tools_added: vec![old.spec.clone(), tool("unused", "unused tool").spec],
                tools_removed: Vec::new(),
            })
            .unwrap();
        let assistant = session
            .append(Event::Assistant {
                content: String::new(),
                invocations: vec![crate::Invocation {
                    operation_id: uuid::Uuid::new_v4(),
                    call: crate::ToolCall {
                        id: "call-old".into(),
                        name: old.spec.name.clone(),
                        arguments: "{}".into(),
                    },
                }],
                usage: None,
                request_id: None,
            })
            .unwrap()
            .id;
        let current = Registry::default();
        let changes = replay(&session.branch(), &[assistant], 1, &current, &[]);
        assert_eq!(changes[0].added, [old]);
        assert_eq!(changes[1].removed, [SHORTENED_MCP_NAME]);
        assert!(changes[1].added.is_empty());
        assert!(replay(&session.branch(), &[], 1, &current, &[]).is_empty());
    }

    #[test]
    fn reopened_session_replays_tool_changes_without_unregistered_tools() {
        let initial = tool("read", "read a file");
        let discovered = tool("search", "search files");
        let denied = tool("private", "hidden");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tool-transcript.jsonl");
        let mut session = Session::open(&path).unwrap();
        session
            .append(Event::SystemCheckpoint {
                content: "initial".into(),
                sections: Vec::new(),
                tools_added: vec![initial.spec.clone(), denied.spec],
                tools_removed: Vec::new(),
            })
            .unwrap();
        let user = session
            .append(Event::User {
                content: "first".into(),
                input_id: None,
            })
            .unwrap()
            .id;
        let current = registry(&[(&initial, false), (&discovered, false)]);
        let loadout = changed_loadout(
            &session.branch(),
            std::slice::from_ref(&discovered),
            &current,
        )
        .unwrap();
        session.append(loadout).unwrap();
        let next = session
            .append(Event::User {
                content: "second".into(),
                input_id: None,
            })
            .unwrap()
            .id;

        drop(session);
        let session = Session::open(&path).unwrap();
        let changes = replay(
            &session.branch(),
            &[user, next],
            1,
            &current,
            std::slice::from_ref(&discovered),
        );
        assert_eq!(changes[0].message_index, 0);
        assert_eq!(changes[0].added, [initial]);
        assert_eq!(changes[1].message_index, 2);
        assert_eq!(changes[1].removed, ["read"]);
        assert_eq!(
            changes[1].added.as_slice(),
            std::slice::from_ref(&discovered)
        );
        assert!(changed_loadout(&session.branch(), &[discovered], &current).is_none());
    }
}
