//! Pi session entries omit the native journal's execution bookkeeping.
use std::collections::{HashMap, HashSet};

use pi_rs::{Error, Result, Session};
#[cfg(test)]
use pi_rs::{Event, Record};
use serde_json::{Value, json};

pub(super) use pi_rs::pi_session::entries::{Cursor, add_summary_usage, changes, editable_record};
use pi_rs::pi_session::{
    UNKNOWN_TIMESTAMP, entries::project_entries, projected_branch, session_header_at,
};

pub(super) fn session_header(session: &Session, cwd: &std::path::Path) -> Value {
    let timestamp = session
        .records()
        .first()
        .and_then(|record| record.timestamp.as_deref())
        .unwrap_or(UNKNOWN_TIMESTAMP);
    let fallback = cwd.to_string_lossy();
    session_header_at(
        session,
        session.working_directory().unwrap_or(&fallback),
        timestamp,
    )
}

pub(super) struct Entries {
    values: Vec<Value>,
    leaf: Option<String>,
    validation_error: Option<String>,
}

impl Entries {
    pub(super) fn apply_message_counts(&self, stats: &mut pi_rs::SessionStats) {
        stats.total_messages = 0;
        stats.user_messages = 0;
        stats.assistant_messages = 0;
        stats.tool_results = 0;
        stats.tool_calls = 0;
        for entry in self
            .values
            .iter()
            .filter(|entry| entry["type"] == "message")
        {
            stats.total_messages += 1;
            let message = &entry["message"];
            match message["role"].as_str() {
                Some("user") => stats.user_messages += 1,
                Some("toolResult") => stats.tool_results += 1,
                Some("assistant") => {
                    stats.assistant_messages += 1;
                    if let Some(blocks) = message["content"].as_array() {
                        stats.tool_calls += blocks
                            .iter()
                            .filter(|block| block["type"] == "toolCall")
                            .count() as u64;
                    }
                }
                _ => {}
            }
        }
    }

    pub(super) fn is_user_message(&self, id: u64) -> bool {
        let id = id.to_string();
        self.values.iter().any(|entry| {
            entry["id"] == id && entry["type"] == "message" && entry["message"]["role"] == "user"
        })
    }

    pub(super) fn has_leaf(&self) -> bool {
        self.leaf.is_some()
    }

    /// Whether Pi's compaction-aware, un-repaired projection has messages.
    pub(super) fn has_session_context(&self) -> Result<bool> {
        self.ensure_valid()?;
        let by_id: HashMap<_, _> = self
            .values
            .iter()
            .filter_map(|entry| entry["id"].as_str().map(|id| (id, entry)))
            .collect();
        let mut branch = Vec::new();
        let mut id = self.leaf.as_deref();
        while let Some(entry) = id.and_then(|id| by_id.get(id)) {
            branch.push(*entry);
            id = entry["parentId"].as_str();
        }
        branch.reverse();
        let context = if let Some(index) = branch
            .iter()
            .rposition(|entry| entry["type"] == "compaction")
        {
            let compacted = branch[index];
            let mut entries = vec![compacted];
            if let Some(first) = compacted["firstKeptEntryId"].as_str().and_then(|first| {
                branch[..index]
                    .iter()
                    .position(|entry| entry["id"] == first)
            }) {
                entries.extend(branch[first..index].iter().copied().filter(|entry| {
                    !(entry["type"] == "message" && entry["message"]["role"] == "system")
                }));
            }
            entries.extend_from_slice(&branch[index + 1..]);
            entries
        } else {
            branch
        };
        let edits: HashMap<_, _> = context
            .iter()
            .filter_map(|entry| {
                (entry["type"] == "context_edit")
                    .then(|| {
                        entry["targetId"]
                            .as_str()
                            .map(|id| (id, entry["replacement"].is_null()))
                    })
                    .flatten()
            })
            .collect();
        Ok(context.iter().any(|entry| {
            let contributes = match entry["type"].as_str() {
                Some("message" | "custom_message" | "compaction") => true,
                Some("branch_summary") => entry["summary"]
                    .as_str()
                    .is_some_and(|summary| !summary.is_empty()),
                _ => false,
            };
            contributes
                && !entry["id"]
                    .as_str()
                    .and_then(|id| edits.get(id))
                    .copied()
                    .unwrap_or(false)
        }))
    }

    pub(super) fn new(session: &Session) -> Self {
        match project_entries(session) {
            Ok((values, leaf)) => Self {
                values,
                leaf,
                validation_error: None,
            },
            Err(error) => Self {
                values: Vec::new(),
                leaf: None,
                validation_error: Some(error.to_string()),
            },
        }
    }

    pub(super) fn ensure_valid(&self) -> Result<()> {
        match &self.validation_error {
            Some(error) => Err(Error::Session(error.clone())),
            None => Ok(()),
        }
    }

    pub(super) fn after(self, since: Option<&Value>) -> Result<Value> {
        self.ensure_valid()?;
        let start = if let Some(since) = since {
            let id = since
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| since.to_string());
            self.values
                .iter()
                .position(|entry| entry["id"] == id)
                .ok_or_else(|| Error::Config(format!("Entry not found: {id}")))?
                + 1
        } else {
            0
        };
        let mut result = json!({"leafId":self.leaf});
        result["entries"] = Value::Array(self.values.into_iter().skip(start).collect());
        Ok(result)
    }

    #[cfg(test)]
    pub(super) fn write_share_branch(
        self,
        session: &Session,
        cwd: &std::path::Path,
    ) -> Result<Vec<u8>> {
        self.write_share_branch_with_context(session, cwd, None)
    }

    pub(super) fn write_share_branch_with_context(
        self,
        session: &Session,
        cwd: &std::path::Path,
        context: Option<&super::sessions::ShareContext>,
    ) -> Result<Vec<u8>> {
        self.write_share_branch_bounded(session, cwd, context, 128 * 1024 * 1024)
    }

    fn write_share_branch_bounded(
        self,
        session: &Session,
        cwd: &std::path::Path,
        context: Option<&super::sessions::ShareContext>,
        limit: usize,
    ) -> Result<Vec<u8>> {
        self.ensure_valid()?;
        let branch = projected_branch(&self.values, self.leaf.as_deref())?;
        let header = session_header(session, cwd);
        let mut body = serde_json::to_vec(&header)?;
        body.push(b'\n');
        if body.len() > limit {
            return Err(Error::Config("session share exceeds 128 MiB".into()));
        }
        let mut parent = Value::Null;
        for entry in branch {
            let mut entry = entry.clone();
            entry["parentId"] = parent;
            serde_json::to_writer(&mut body, &entry)?;
            body.push(b'\n');
            if body.len() > limit {
                return Err(Error::Config("session share exceeds 128 MiB".into()));
            }
            parent = entry["id"].clone();
        }
        if let Some(context) = context {
            let id = loop {
                let id = uuid::Uuid::new_v4().to_string()[..8].to_owned();
                if self.values.iter().all(|entry| entry["id"] != id) {
                    break id;
                }
            };
            let entry = json!({"type":"custom", "customType":"pi.share", "id":id,
                "parentId":parent, "timestamp":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                "data":context});
            serde_json::to_writer(&mut body, &entry)?;
            body.push(b'\n');
            if body.len() > limit {
                return Err(Error::Config("session share exceeds 128 MiB".into()));
            }
        }
        Ok(body)
    }

    pub(super) fn tree(self) -> Value {
        let mut labels = HashMap::new();
        for entry in &self.values {
            if entry["type"] == "label"
                && let Some(target) = entry["targetId"].as_str()
            {
                if let Some(label) = entry["label"].as_str().filter(|label| !label.is_empty()) {
                    labels.insert(
                        target.to_owned(),
                        (label.to_owned(), entry["timestamp"].clone()),
                    );
                } else {
                    labels.remove(target);
                }
            }
        }
        let mut remaining: HashSet<_> = self
            .values
            .iter()
            .filter_map(|entry| entry["id"].as_str().map(str::to_owned))
            .collect();
        let mut children = HashMap::<String, Vec<Value>>::new();
        let mut roots = Vec::new();
        for entry in self.values.into_iter().rev() {
            let id = entry["id"].as_str().expect("entry has id");
            remaining.remove(id);
            let parent = entry["parentId"]
                .as_str()
                .filter(|parent| remaining.contains(*parent))
                .map(str::to_owned);
            let mut descendants = children.remove(id).unwrap_or_default();
            descendants.reverse();
            sort_tree_children(&mut descendants);
            let mut node = json!({"entry":entry});
            node["children"] = Value::Array(descendants);
            if let Some((label, timestamp)) = labels.remove(id) {
                node["label"] = json!(label);
                node["labelTimestamp"] = timestamp;
            }
            if let Some(parent) = parent {
                children.entry(parent).or_default().push(node);
            } else {
                roots.push(node);
            }
        }
        roots.reverse();
        let mut result = json!({"leafId":self.leaf});
        result["tree"] = Value::Array(roots);
        result
    }
}

pub(super) fn fork_messages(session: &Session) -> Result<Value> {
    let messages: Vec<_> = session
        .fork_messages()
        .map_err(|error| Error::Session(error.to_string()))?
        .into_iter()
        .map(|message| json!({"entryId":message.entry_id.to_string(),"text":message.text}))
        .collect();
    Ok(json!({"messages":messages}))
}

// V8's Date comparator treats a comparison involving an invalid date as
// equal. That relation is not transitive, so passing it to Rust's general
// stable sort is invalid. Reproduce V8's natural-run and binary-insertion
// sequence, run-stack and galloping merges used by Node 22 and 24.
fn sort_tree_children(children: &mut [Value]) {
    let mut entries: Vec<_> = children
        .iter()
        .enumerate()
        .map(|(index, node)| {
            (
                node["entry"]["timestamp"].as_str().and_then(tree_timestamp),
                index,
            )
        })
        .collect();
    if entries.iter().all(|(timestamp, _)| timestamp.is_some()) {
        entries.sort_by_key(|(timestamp, _)| *timestamp);
    } else {
        sort_tree_mixed(&mut entries);
    }
    let mut original: Vec<_> = children.iter_mut().map(std::mem::take).collect();
    for (destination, (_, index)) in children.iter_mut().zip(entries) {
        *destination = std::mem::take(&mut original[index]);
    }
}

#[path = "rpc_tree_sort.rs"]
mod rpc_tree_sort;
use rpc_tree_sort::sort_tree_mixed;

// JavaScript Date treats valid ISO date-only forms as UTC midnight, whereas
// chrono's RFC 3339 parser requires a time and offset.
fn tree_timestamp(value: &str) -> Option<i64> {
    if let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(value) {
        return Some(timestamp.timestamp_millis());
    }
    let bytes = value.as_bytes();
    if !matches!(bytes.len(), 4 | 7 | 10)
        || !bytes[..4].iter().all(u8::is_ascii_digit)
        || (bytes.len() >= 7 && (bytes[4] != b'-' || !bytes[5..7].iter().all(u8::is_ascii_digit)))
        || (bytes.len() == 10 && (bytes[7] != b'-' || !bytes[8..10].iter().all(u8::is_ascii_digit)))
    {
        return None;
    }
    let year = value[..4].parse().ok()?;
    let month = if bytes.len() >= 7 {
        value[5..7].parse().ok()?
    } else {
        1
    };
    let day: u32 = if bytes.len() == 10 {
        value[8..10].parse().ok()?
    } else {
        1
    };
    // V8 accepts days 1 through 31 and rolls a day past the end of a
    // month into the next month. Zero and values above 31 are invalid.
    if !(1..=31).contains(&day) {
        return None;
    }
    chrono::NaiveDate::from_ymd_opt(year, month, 1)?
        .checked_add_signed(chrono::Duration::days(i64::from(day - 1)))?
        .and_hms_opt(0, 0, 0)
        .map(|timestamp| timestamp.and_utc().timestamp_millis())
}

#[cfg(test)]
mod tests {
    #[test]
    fn sdk_thinking_selection_projects_without_a_synthetic_model_change() {
        use super::*;

        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .select_provider_model(Some("fixture"), "shared", Some("high"))
            .unwrap();
        let selected = session.head();
        session
            .append_user_with_images("next".into(), vec![], None)
            .unwrap();
        let metadata = std::collections::BTreeMap::from([(
            selected,
            json!({"sdkThinkingOnly":true, "sdkCycleThinking":"high", "sdkCycleBinding":uuid::Uuid::new_v4()}),
        )]);
        let session =
            Session::from_records_with_metadata(session.records().to_vec(), metadata.clone())
                .unwrap();
        let entries = Entries::new(&session);
        let [thinking, message] = entries.values.as_slice() else {
            panic!("expected only a thinking change and a user message");
        };
        assert_eq!(thinking["type"], "thinking_level_change");
        assert_eq!(thinking["thinkingLevel"], "high");
        assert_eq!(message["parentId"], thinking["id"]);
        assert_eq!(
            Cursor::default().appended(
                session.records(),
                selected as usize - 1,
                metadata.get(&selected),
                &Default::default(),
            ),
            vec![thinking.clone()]
        );
        assert_eq!(
            changes(&session, selected as usize).unwrap(),
            vec![message.clone()]
        );
        let mut cursor = Cursor::default();
        assert_eq!(
            cursor.appended(
                session.records(),
                session.records().len() - 1,
                None,
                &metadata,
            ),
            vec![message.clone()]
        );
    }

    #[test]
    fn malformed_sdk_thinking_marker_preserves_the_ordinary_model_projection() {
        use super::*;

        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .select_provider_model(Some("fixture"), "shared", Some("high"))
            .unwrap();
        let selected = session.head();
        let directory = tempfile::tempdir().unwrap();
        let entries = Entries::new(&session);
        let expected = entries.values.clone();
        let expected_export = entries
            .write_share_branch(&session, directory.path())
            .unwrap();
        assert_eq!(expected[0]["type"], "model_change");
        let binding = uuid::Uuid::new_v4();
        for metadata in [
            json!({"sdkThinkingOnly":true}),
            json!({"sdkThinkingOnly":true, "sdkCycleThinking":"high", "sdkCycleBinding":"invalid"}),
            json!({"sdkThinkingOnly":true, "sdkCycleThinking":"high", "sdkCycleBinding":uuid::Uuid::nil()}),
            json!({"sdkThinkingOnly":true, "sdkCycleBinding":binding}),
            json!({"sdkThinkingOnly":true, "sdkCycleThinking":"low", "sdkCycleBinding":binding}),
            json!({"sdkThinkingOnly":"true", "sdkCycleThinking":"high", "sdkCycleBinding":binding}),
        ] {
            let restored = Session::from_records_with_metadata(
                session.records().to_vec(),
                [(selected, metadata.clone())].into_iter().collect(),
            )
            .unwrap();
            let entries = Entries::new(&restored);
            assert_eq!(entries.values, expected);
            assert_eq!(
                entries
                    .write_share_branch(&restored, directory.path())
                    .unwrap(),
                expected_export
            );
            assert_eq!(
                Cursor::default().appended(
                    restored.records(),
                    selected as usize - 1,
                    Some(&metadata),
                    &Default::default(),
                ),
                expected
            );
        }
    }

    #[test]
    fn sdk_thinking_only_change_round_trips_through_pi_export() {
        use super::*;
        use crate::session_import::{BranchSelection, branch_selection, read};

        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .select_provider_model(Some("fixture"), "shared", Some("off"))
            .unwrap();
        session
            .select_provider_model(Some("fixture"), "shared", Some("high"))
            .unwrap();
        let selected = session.head();
        let metadata = [(
            selected,
            json!({
                "sdkCycleBinding": uuid::Uuid::new_v4(),
                "sdkCycleThinking": "high",
                "sdkThinkingOnly": true,
            }),
        )]
        .into_iter()
        .collect();
        let session =
            Session::from_records_with_metadata(session.records().to_vec(), metadata).unwrap();
        let entries = Entries::new(&session);
        assert_eq!(
            entries
                .values
                .iter()
                .filter(|entry| entry["type"] == "model_change")
                .count(),
            1
        );
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("thinking.jsonl");
        std::fs::write(
            &path,
            entries
                .write_share_branch(&session, directory.path())
                .unwrap(),
        )
        .unwrap();
        let imported = read(&path).unwrap();
        assert_eq!(
            branch_selection(&imported, |_, _| None),
            BranchSelection::Selected {
                provider: "fixture".into(),
                model: "shared".into(),
                thinking: Some("high".into()),
            }
        );
    }

    #[tokio::test]
    async fn unsigned_anthropic_entries_and_share_preserve_layout_and_context() {
        use super::*;
        use pi_rs::{EnrichedModelEvent as E, ModelEvent};

        struct Fixture;
        #[async_trait::async_trait]
        impl pi_rs::Model for Fixture {
            async fn stream(&self, _: pi_rs::ModelRequest) -> pi_rs::Result<pi_rs::ModelStream> {
                unreachable!()
            }

            async fn stream_enriched_in_session_with_identity(
                &self,
                _: uuid::Uuid,
                _: uuid::Uuid,
                _: &str,
                _: pi_rs::ModelRequest,
            ) -> pi_rs::Result<pi_rs::EnrichedModelStream> {
                let events = vec![
                    E::Legacy(ModelEvent::Metadata(pi_rs::ModelMetadata {
                        provider_api: Some(pi_rs::ModelApi::AnthropicMessages),
                        ..Default::default()
                    })),
                    E::TextStart { index: 0 },
                    E::TextDelta {
                        index: 0,
                        delta: "first".into(),
                    },
                    E::TextEnd {
                        index: 0,
                        content: "first".into(),
                    },
                    E::TextStart { index: 1 },
                    E::TextDelta {
                        index: 1,
                        delta: "second".into(),
                    },
                    E::TextEnd {
                        index: 1,
                        content: "second".into(),
                    },
                    E::Legacy(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ];
                Ok(Box::pin(futures_util::stream::iter(
                    events.into_iter().map(Ok),
                )))
            }
        }

        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let registry = pi_rs::Registry::default();
        let agent = pi_rs::Agent {
            model: &Fixture,
            model_name: "fixture",
            registry: &registry,
            system_prompt: "",
            limits: pi_rs::Limits::default(),
        };
        let (_sender, mut inputs) = tokio::sync::mpsc::channel(1);
        agent
            .run_with_events(
                &mut session,
                Some("hello".into()),
                &mut inputs,
                &pi_rs::CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        let finished = session
            .records()
            .iter()
            .find(|record| matches!(record.event, Event::ModelFinished { .. }))
            .unwrap()
            .id;
        let metadata = session.record_metadata(finished).unwrap().clone();
        let before = session.conversation_at(session.head()).unwrap();
        let entries = Entries::new(&session);
        let projected = Entries::new(&session).after(None).unwrap();
        let assistant = projected["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["message"]["role"] == "assistant")
            .unwrap();
        let expected = json!([{"type":"text","text":"first"},{"type":"text","text":"second"}]);
        assert_eq!(assistant["message"]["content"], expected);
        let mut cursor = Cursor::default();
        let mut completion_metadata = std::collections::BTreeMap::new();
        let mut live_assistant = None;
        for record in session.records() {
            if let Some(metadata) = session.record_metadata(record.id) {
                completion_metadata.insert(record.id, metadata.clone());
            }
            for entry in cursor.appended(
                &session.records()[..record.id as usize],
                record.id as usize - 1,
                session.record_metadata(record.id),
                &completion_metadata,
            ) {
                if entry["message"]["role"] == "assistant" {
                    live_assistant = Some(entry);
                }
            }
        }
        assert_eq!(live_assistant.as_ref(), Some(assistant));
        let share = entries
            .write_share_branch(&session, std::path::Path::new("."))
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("share.jsonl");
        std::fs::write(&path, &share).unwrap();
        let exported: Vec<Value> = share
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        let shared = exported
            .iter()
            .find(|entry| entry["message"]["role"] == "assistant")
            .unwrap();
        assert_eq!(shared["message"], assistant["message"]);
        let imported = super::super::session_import::read(&path).unwrap();
        let (messages, _) = super::super::rpc_messages::snapshot(&imported);
        let restored = messages
            .iter()
            .find(|message| message["role"] == "assistant")
            .unwrap();
        assert_eq!(restored["content"], expected);
        assert_eq!(imported.conversation_at(imported.head()).unwrap(), before);
        assert_eq!(session.record_metadata(finished), Some(&metadata));
        assert_eq!(session.conversation_at(session.head()).unwrap(), before);
        let sdk = pi_rs::SessionBuilder::new(std::sync::Arc::new(Fixture), "fixture")
            .build(session)
            .unwrap();
        let sdk_entries: Vec<Value> = sdk
            .export_branch_jsonl()
            .unwrap()
            .lines()
            .skip(1)
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(sdk_entries, exported[1..]);
    }

    #[tokio::test]
    async fn sdk_branch_export_round_trips_selected_native_and_imported_records() {
        use super::*;
        use crate::session_import::read;
        use std::{io::Write, sync::Arc};

        struct UnusedModel;
        #[async_trait::async_trait]
        impl pi_rs::Model for UnusedModel {
            async fn stream(&self, _: pi_rs::ModelRequest) -> Result<pi_rs::ModelStream> {
                unreachable!("export never invokes a model");
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("original-pi.jsonl");
        let mut file = std::fs::File::create(&input).unwrap();
        for entry in [
            json!({"type":"session","version":3,"id":"fixture-session","cwd":"/fixture"}),
            json!({"type":"message","id":"7","parentId":null,"message":{"role":"user","content":"shared early history"}}),
            json!({"type":"message","id":"retain","parentId":"7","message":{"role":"user","content":"retained context"}}),
            json!({"type":"compaction","id":"compact","parentId":"retain","firstKeptEntryId":"retain","summary":"branch recap","tokensBefore":22}),
            json!({"type":"label","id":"bookmark","parentId":"compact","targetId":"7","label":"common root"}),
            json!({"type":"custom_message","id":"note","parentId":"bookmark","customType":"host","content":"selected note","display":false}),
            json!({"type":"message","id":"other","parentId":"7","message":{"role":"user","content":"inactive private user text"}}),
            json!({"type":"custom","id":"sibling-data","parentId":"other","customType":"fixture","data":{"secret":"inactive private data"}}),
        ] {
            writeln!(file, "{entry}").unwrap();
        }
        drop(file);

        let builder = || pi_rs::SessionBuilder::new(Arc::new(UnusedModel), "fixture");
        let mut sdk = builder().build(read(&input).unwrap()).unwrap();
        let sibling_cwd = directory.path().join("inactive-private-directory");
        std::fs::create_dir(&sibling_cwd).unwrap();
        sdk.journal()
            .unwrap()
            .set_working_directory(&sibling_cwd)
            .unwrap();
        let other = sdk.journal().unwrap().head();
        let note = sdk.journal().unwrap().records().iter()
            .find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "note"))
            .unwrap().id;
        sdk.journal().unwrap().checkout(note + 1).unwrap();
        sdk.append_custom_entry(pi_rs::CustomEntry {
            custom_type: "native-entry".into(),
            data: Some(json!({"name":"native projection"})),
        })
        .unwrap();
        sdk.queue_custom_message_next_turn(pi_rs::CustomMessage {
            custom_type: "host".into(),
            content: pi_rs::ContextContent::Text("pending private input".into()),
            display: false,
            details: None,
        })
        .unwrap();

        let backup = directory.path().join("backup.jsonl");
        sdk.export_jsonl(&backup).unwrap();
        let backup_bytes = std::fs::read(&backup).unwrap();
        let backup_text = std::str::from_utf8(&backup_bytes).unwrap();
        assert!(backup_text.contains("inactive private data"));
        assert!(backup_text.contains("pending private input"));

        let path = directory.path().join("selected.jsonl");
        let selected = builder().open(&backup).unwrap();
        let exported = selected.export_branch_jsonl().unwrap();
        assert!(exported.ends_with('\n'));
        assert!(!exported.contains("inactive private"));
        assert!(!exported.contains("inactive-private-directory"));
        assert!(!exported.contains("pending private input"));
        assert!(!exported.contains("pi.share"));
        assert_eq!(std::fs::read(&backup).unwrap(), backup_bytes);
        let entries: Vec<Value> = exported
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(entries[0]["id"], "fixture-session");
        assert_eq!(entries[0]["cwd"], "/fixture");
        assert_eq!(entries[1]["id"], "7");
        assert!(entries[1]["parentId"].is_null());
        for pair in entries[1..].windows(2) {
            assert_eq!(pair[1]["parentId"], pair[0]["id"]);
        }
        assert_eq!(entries[3]["firstKeptEntryId"], "retain");
        assert_eq!(entries[4]["targetId"], "7");
        assert_eq!(entries[5]["id"], "note");
        assert_eq!(entries[6]["customType"], "native-entry");
        std::fs::write(&path, exported).unwrap();
        let reimported = read(&path).unwrap();
        assert_eq!(reimported.external_session_id(), "fixture-session");
        assert_eq!(reimported.labels().values().next().unwrap(), "common root");
        assert_eq!(selected.messages().unwrap(), reimported.current_messages());
        let repeated = builder()
            .build(reimported)
            .unwrap()
            .export_branch_jsonl()
            .unwrap();
        let history: Vec<Value> = repeated
            .lines()
            .skip(1)
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(history, entries[1..]);

        sdk.journal().unwrap().checkout(other).unwrap();
        let sibling = sdk.export_branch_jsonl().unwrap();
        assert!(sibling.contains("inactive private user text"));
        assert!(sibling.contains("inactive private data"));
        assert!(sibling.contains("inactive-private-directory"));
        assert!(!sibling.contains("selected note"));
        assert!(!sibling.contains("native projection"));
    }

    struct BranchExportModel;

    #[async_trait::async_trait]
    impl pi_rs::Model for BranchExportModel {
        async fn stream(&self, _: pi_rs::ModelRequest) -> pi_rs::Result<pi_rs::ModelStream> {
            unreachable!("export never invokes a model");
        }
    }

    fn branch_export_session(
        events: impl IntoIterator<Item = (u64, pi_rs::Event)>,
    ) -> pi_rs::AgentSession {
        let base = pi_rs::Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let mut records = base.records().to_vec();
        let version = records[0].version;
        for (parent, event) in events {
            records.push(pi_rs::Record {
                id: records.len() as u64 + 1,
                parent: Some(parent),
                version,
                event,
                run_id: None,
                timestamp: None,
            });
        }
        pi_rs::SessionBuilder::new(std::sync::Arc::new(BranchExportModel), "fixture")
            .build(pi_rs::Session::from_records(records).unwrap())
            .unwrap()
    }

    fn export_entries(sdk: &pi_rs::AgentSession) -> (String, Vec<serde_json::Value>) {
        let output = sdk.export_branch_jsonl().unwrap();
        let entries = output
            .lines()
            .skip(1)
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        (output, entries)
    }

    fn export_user(content: &str) -> pi_rs::Event {
        pi_rs::Event::User {
            content: content.into(),
            input_id: None,
        }
    }

    #[test]
    fn sdk_branch_export_keeps_summary_billing_with_its_own_completion() {
        use super::*;
        use pi_rs::{
            ExtensionTreeSummary, ModelMetadata, SummaryUsageMetadata, Usage, UsageReport,
        };

        let usage = Usage {
            input_tokens: 40,
            output_tokens: 5,
        };
        let completion = |cache, cost| Event::ModelFinished {
            request_id: uuid::Uuid::new_v4(),
            metadata: ModelMetadata {
                cached_input_tokens: Some(cache),
                cost_usd: serde_json::Number::from_f64(cost),
                ..Default::default()
            },
            usage: UsageReport::Measured { usage },
            failure: None,
            partial: String::new(),
            reply: None,
        };
        let extension_summary =
            |summary: &str, from, target, usage_metadata| Event::BranchSummary {
                summary: summary.into(),
                fallback_model: None,
                extension_summary: Some(ExtensionTreeSummary { details: None }),
                from: Some(from),
                target,
                usage: Some(usage),
                usage_metadata,
                read_files: Vec::new(),
                modified_files: Vec::new(),
            };
        let sdk = branch_export_session([
            (1, export_user("selected branch")),
            (2, completion(9, 0.125)),
            (
                3,
                Event::BranchSummary {
                    summary: "selected model summary".into(),
                    fallback_model: None,
                    extension_summary: None,
                    from: Some(2),
                    target: None,
                    usage: Some(usage),
                    usage_metadata: None,
                    read_files: Vec::new(),
                    modified_files: Vec::new(),
                },
            ),
            (4, Event::Checkout { target: 2 }),
            (2, export_user("sibling private prompt")),
            (6, completion(27, 0.875)),
            (
                4,
                extension_summary("selected extension summary", 6, Some(4), None),
            ),
            (8, completion(13, 0.5)),
            (
                9,
                extension_summary("same-branch extension summary", 8, None, None),
            ),
            (
                10,
                extension_summary(
                    "explicit extension billing",
                    10,
                    None,
                    Some(Box::new(SummaryUsageMetadata {
                        request_id: uuid::Uuid::new_v4(),
                        metadata: ModelMetadata {
                            cached_input_tokens: Some(17),
                            cost_usd: serde_json::Number::from_f64(0.25),
                            ..Default::default()
                        },
                    })),
                ),
            ),
        ]);

        let (rpc_entries, _) = project_entries(&sdk.journal().unwrap()).unwrap();
        let rpc = rpc_entries
            .iter()
            .find(|entry| entry["summary"] == "selected extension summary")
            .unwrap();
        assert_eq!(rpc["usage"]["cacheRead"], 27);
        assert_eq!(rpc["usage"]["cost"]["total"], 0.875);

        let (output, entries) = export_entries(&sdk);
        assert_eq!(entries[1]["usage"]["cacheRead"], 9);
        assert_eq!(entries[1]["usage"]["cost"]["total"], 0.125);
        assert_eq!(entries[2]["fromHook"], true);
        assert_eq!(entries[2]["usage"]["input"], 40);
        assert_eq!(entries[2]["usage"]["output"], 5);
        assert_eq!(entries[2]["usage"]["cacheRead"], 0);
        assert_eq!(entries[2]["usage"]["cost"]["total"], 0.0);
        assert_eq!(entries[3]["summary"], "same-branch extension summary");
        assert_eq!(entries[3]["usage"]["cacheRead"], 0);
        assert_eq!(entries[3]["usage"]["cost"]["total"], 0.0);
        assert_eq!(entries[4]["summary"], "explicit extension billing");
        assert_eq!(entries[4]["usage"]["cacheRead"], 17);
        assert_eq!(entries[4]["usage"]["cost"]["total"], 0.25);
        assert!(!output.contains("sibling private prompt"));
    }

    #[test]
    fn sdk_branch_export_advances_compaction_across_private_checkpoints() {
        use super::*;
        use pi_rs::{ExtensionState, Message};

        for retained in [Some("kept before compaction"), None] {
            let checkpoint = |index| Event::ExtensionStates {
                states: [(
                    "fixture".into(),
                    ExtensionState {
                        version: 1,
                        data: json!({"private-checkpoint": index}),
                    },
                )]
                .into(),
            };
            let mut events = vec![
                (1, export_user("summarized prefix")),
                (2, checkpoint(0)),
                (3, export_user("inactive sibling")),
                (4, Event::Checkout { target: 3 }),
                (3, checkpoint(1)),
            ];
            let mut head = 6;
            if let Some(text) = retained {
                events.push((head, export_user(text)));
                events.push((head + 1, export_user("also kept before compaction")));
                head += 2;
            }
            events.push((
                head,
                Event::Compacted {
                    summary: "prefix summary".into(),
                    system_prompt: None,
                    retain_from: Some(3),
                    tokens_before: Some(18),
                    states: Default::default(),
                    usage: None,
                    usage_metadata: None,
                },
            ));
            events.push((head + 1, export_user("appended after compaction")));
            let sdk = branch_export_session(events);

            let (output, entries) = export_entries(&sdk);
            assert!(!output.contains("private-checkpoint"));
            assert!(!output.contains("inactive sibling"));
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("selected.jsonl");
            std::fs::write(&path, output).unwrap();
            let reimported = crate::session_import::read(&path).unwrap();
            let messages = reimported.current_messages();
            assert_eq!(messages, sdk.messages().unwrap());
            let text: Vec<_> = messages
                .iter()
                .map(|message| match message {
                    Message::User { content } => content.as_str(),
                    _ => panic!("unexpected message {message:?}"),
                })
                .collect();
            assert!(text[0].contains("prefix summary"));
            assert_eq!(
                &text[1..],
                if retained.is_some() {
                    &[
                        "kept before compaction",
                        "also kept before compaction",
                        "appended after compaction",
                    ][..]
                } else {
                    &["appended after compaction"][..]
                }
            );
            let compaction = &entries[entries.len() - 2];
            assert_eq!(compaction["type"], "compaction");
            assert_eq!(compaction["firstKeptEntryId"], entries[1]["id"]);
            assert_eq!(entries[1]["parentId"], entries[0]["id"]);
            let reexported =
                pi_rs::SessionBuilder::new(std::sync::Arc::new(BranchExportModel), "fixture")
                    .build(reimported)
                    .unwrap();
            assert_eq!(export_entries(&reexported).1, entries);
        }
    }

    #[test]
    fn sdk_branch_export_resolves_numeric_compaction_ids_in_the_pi_namespace() {
        use super::*;

        for (sibling, checkpoint, expected) in
            [("9", "checkpoint", "compact"), ("sibling", "9", "kept")]
        {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("original.jsonl");
            let input = [
                json!({"type":"session","version":3,"id":uuid::Uuid::nil()}),
                json!({"type":"message","id":"root","parentId":null,"message":{"role":"user","content":"root"}}),
                json!({"type":"message","id":sibling,"parentId":"root","message":{"role":"user","content":"inactive sibling"}}),
                json!({"type":"custom","id":checkpoint,"parentId":"root","customType":"pi-rs:extension-states","data":{"private-checkpoint":true}}),
                json!({"type":"message","id":"kept","parentId":checkpoint,"message":{"role":"user","content":"maybe retained"}}),
                json!({"type":"compaction","id":"compact","parentId":"kept","firstKeptEntryId":"9","summary":"summary","tokensBefore":2}),
            ];
            std::fs::write(
                &path,
                input
                    .iter()
                    .map(|entry| format!("{entry}\n"))
                    .collect::<String>(),
            )
            .unwrap();
            let session = crate::session_import::read(&path).unwrap();
            let (projected, _) = project_entries(&session).unwrap();
            let private_checkpoint = projected
                .iter()
                .find(|entry| entry["customType"] == "pi-rs:extension-states")
                .unwrap();
            // The raw target "9" means either the sibling or this selected
            // checkpoint, even though the checkpoint projects as "9" in both.
            assert_eq!(private_checkpoint["id"], "9");
            let sdk = pi_rs::SessionBuilder::new(std::sync::Arc::new(BranchExportModel), "fixture")
                .build(session)
                .unwrap();
            let (output, entries) = export_entries(&sdk);
            assert_eq!(entries.last().unwrap()["firstKeptEntryId"], expected);
            assert!(!output.contains("inactive sibling"));
            assert!(!output.contains("private-checkpoint"));
            std::fs::write(&path, output).unwrap();
            let reimported = crate::session_import::read(&path).unwrap();
            assert_eq!(reimported.current_messages(), sdk.messages().unwrap());
        }
    }

    #[test]
    fn sdk_branch_export_attaches_legacy_images_from_the_selected_path() {
        use super::*;
        use pi_rs::ImageContent;

        let sdk = branch_export_session([
            (1, export_user("image question")),
            (
                2,
                Event::SourceEntry {
                    format: "fixture:metadata".into(),
                    entry: Value::Null,
                },
            ),
            (
                3,
                Event::UserImages {
                    images: vec![
                        ImageContent {
                            mime_type: "image/png".into(),
                            data: "aQ==".into(),
                        },
                        ImageContent {
                            mime_type: "image/jpeg".into(),
                            data: "ag==".into(),
                        },
                    ],
                },
            ),
            (4, Event::Checkout { target: 2 }),
            (
                2,
                Event::UserImages {
                    images: vec![ImageContent {
                        mime_type: "image/gif".into(),
                        data: "aw==".into(),
                    }],
                },
            ),
        ]);
        // RPC's entry codec still reports the original native user entry.
        let (rpc_entries, _) = project_entries(&sdk.journal().unwrap()).unwrap();
        assert_eq!(rpc_entries.len(), 1);
        assert_eq!(
            rpc_entries[0]["message"]["content"],
            json!([{"type":"text","text":"image question"}])
        );

        sdk.journal().unwrap().checkout(4).unwrap();
        let (output, entries) = export_entries(&sdk);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["id"], "2");
        assert_eq!(
            entries[0]["message"]["content"],
            json!([
                {"type":"text","text":"image question"},
                {"type":"image","mimeType":"image/png","data":"aQ=="},
                {"type":"image","mimeType":"image/jpeg","data":"ag=="}
            ])
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("selected.jsonl");
        std::fs::write(&path, output).unwrap();
        let reimported = crate::session_import::read(&path).unwrap();
        assert_eq!(reimported.current_messages(), sdk.messages().unwrap());
        let reexported =
            pi_rs::SessionBuilder::new(std::sync::Arc::new(BranchExportModel), "fixture")
                .build(reimported)
                .unwrap();
        assert_eq!(export_entries(&reexported).1, entries);

        sdk.journal().unwrap().checkout(6).unwrap();
        assert_eq!(
            export_entries(&sdk).1[0]["message"]["content"],
            json!([{"type":"text","text":"image question"},{"type":"image","mimeType":"image/gif","data":"aw=="}])
        );
        sdk.journal().unwrap().checkout(2).unwrap();
        assert_eq!(export_entries(&sdk).1, rpc_entries);
    }

    #[test]
    fn sdk_branch_export_appends_native_legacy_images_to_imported_users() {
        use super::*;
        use pi_rs::{ImageContent, Message};

        let png = json!({"type":"image","mimeType":"image/png","data":"aQ=="});
        let gif = json!({"type":"image","mimeType":"image/gif","data":"aw=="});
        let text = json!({"type":"text","text":"original"});
        let annotated = json!({"type":"text","text":"original","annotation":{"source":"keep"}});
        let extra = json!({"type":"text","text":" blocks","annotation":"keep too"});
        let original_media = json!({"type":"image","mimeType":"image/webp","data":"aA=="});
        for (content, selected, sibling) in [
            (json!("original"), json!([text, png]), json!([text, gif])),
            (
                json!([annotated, extra]),
                json!([annotated, extra, png]),
                json!([annotated, extra, gif]),
            ),
            (
                json!([annotated, original_media]),
                json!([annotated, original_media]),
                json!([annotated, original_media]),
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("session.jsonl");
            let header = json!({"type":"session","version":3,"id":uuid::Uuid::nil()});
            let original =
                json!({"role":"user","content":content,"timestamp":123,"extra":{"key":"keep"}});
            let input =
                json!({"type":"message","id":"imported","parentId":null,"message":original});
            std::fs::write(&path, format!("{header}\n{input}\n")).unwrap();
            let imported = crate::session_import::read(&path).unwrap();
            let parent = imported.head();
            let mut records = imported.records().to_vec();
            let metadata = records
                .iter()
                .filter_map(|record| {
                    imported
                        .record_metadata(record.id)
                        .map(|metadata| (record.id, metadata.clone()))
                })
                .collect();
            let mut append = |parent, event| {
                let id = records.len() as u64 + 1;
                records.push(Record {
                    id,
                    parent: Some(parent),
                    version: records[0].version,
                    event,
                    run_id: None,
                    timestamp: None,
                });
                id
            };
            let sidecar = |mime: &str, data: &str| Event::UserImages {
                images: vec![ImageContent {
                    mime_type: mime.into(),
                    data: data.into(),
                }],
            };
            let marker = append(
                parent,
                Event::SourceEntry {
                    format: "fixture:metadata".into(),
                    entry: Value::Null,
                },
            );
            let attachment = append(marker, sidecar("image/png", "aQ=="));
            let selected_leaf = append(attachment, sidecar("image/jpeg", "ag=="));
            append(selected_leaf, Event::Checkout { target: parent });
            let sibling_leaf = append(parent, sidecar("image/gif", "aw=="));
            let session = Session::from_records_with_metadata(records, metadata).unwrap();
            let (rpc_entries, _) = project_entries(&session).unwrap();
            assert_eq!(rpc_entries.len(), 1);
            assert_eq!(rpc_entries[0]["message"], original);
            let sdk = pi_rs::SessionBuilder::new(std::sync::Arc::new(BranchExportModel), "fixture")
                .build(session)
                .unwrap();

            for (leaf, expected) in [(selected_leaf, selected), (sibling_leaf, sibling)] {
                sdk.journal().unwrap().checkout(leaf).unwrap();
                let messages = sdk.messages().unwrap();
                let [Message::UserWithImages { images, .. }] = messages.as_slice() else {
                    panic!("legacy sidecar should be present in the projected conversation");
                };
                assert_eq!(images.len(), 1);
                assert_eq!(
                    images[0].data,
                    expected.as_array().unwrap().last().unwrap()["data"]
                        .as_str()
                        .unwrap()
                );
                let (output, entries) = export_entries(&sdk);
                assert_eq!(entries.len(), 1);
                assert_eq!(entries[0]["id"], "imported");
                let mut expected_message = original.clone();
                expected_message["content"] = expected;
                assert_eq!(entries[0]["message"], expected_message);
                std::fs::write(&path, output).unwrap();
                let reimported = crate::session_import::read(&path).unwrap();
                assert_eq!(reimported.current_messages(), messages);
                let reexported =
                    pi_rs::SessionBuilder::new(std::sync::Arc::new(BranchExportModel), "fixture")
                        .build(reimported)
                        .unwrap();
                assert_eq!(export_entries(&reexported).1, entries);
            }
            sdk.journal().unwrap().checkout(parent).unwrap();
            assert_eq!(export_entries(&sdk).1[0]["message"], original);
        }
    }

    #[test]
    fn native_compaction_system_prompt_survives_pi_projection_and_import() {
        use super::*;
        let base = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let prompt = pi_rs::CompactedSystemPrompt {
            content: "saved instructions".into(),
            sections: vec![
                ("first".into(), Some("old".into())),
                ("rules".into(), Some("saved rules".into())),
                ("first".into(), None),
                ("first".into(), Some("new".into())),
            ],
            tools: vec![pi_rs::ToolSpec {
                name: "read".into(),
                description: "Read a file".into(),
                parameters: json!({"type":"object"}),
            }],
        };
        let mut records = base.records().to_vec();
        let id = records.len() as u64 + 1;
        records.push(Record {
            timestamp: None,
            run_id: None,
            version: records[0].version,
            id,
            parent: Some(id - 1),
            event: Event::Compacted {
                summary: "summary".into(),
                system_prompt: Some(Box::new(prompt.clone())),
                retain_from: None,
                tokens_before: Some(42),
                states: Default::default(),
                usage: None,
                usage_metadata: None,
            },
        });
        let session = Session::from_records(records).unwrap();
        let entries = Entries::new(&session).after(None).unwrap();
        let projected = &entries["entries"][0]["systemMessage"];
        assert_eq!(projected["role"], "system");
        assert_eq!(
            projected["sections"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            ["rules", "first"]
        );
        assert_eq!(projected["toolsAdded"][0]["name"], "read");
        let share = Entries::new(&session)
            .write_share_branch(&session, std::path::Path::new("."))
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("share.jsonl");
        std::fs::write(&path, share).unwrap();
        let imported = super::super::session_import::read(&path).unwrap();
        let restored = imported
            .records()
            .iter()
            .find_map(|record| match &record.event {
                Event::Compacted {
                    system_prompt: Some(value),
                    ..
                } => Some(value.as_ref()),
                _ => None,
            })
            .unwrap();
        assert_eq!(restored.content, prompt.content);
        assert_eq!(restored.tools, prompt.tools);
        assert_eq!(
            restored.sections,
            [
                ("rules".into(), Some("saved rules".into())),
                ("first".into(), Some("new".into()))
            ]
        );
        assert_eq!(
            imported.effective_system_context("fallback", prompt.tools.clone()),
            session.effective_system_context("fallback", prompt.tools.clone())
        );
    }

    #[test]
    fn live_compaction_entry_projects_supplied_metadata() {
        use super::*;
        let session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let mut records = session.records().to_vec();
        let id = records.len() as u64 + 1;
        records.push(Record {
            timestamp: None,
            run_id: None,
            version: records[0].version,
            id,
            parent: Some(id - 1),
            event: Event::Compacted {
                summary: "summary".into(),
                system_prompt: None,
                retain_from: None,
                tokens_before: Some(42),
                states: Default::default(),
                usage: None,
                usage_metadata: None,
            },
        });
        let mut cursor = Cursor::default();
        let entries = cursor.appended(
            &records,
            records.len() - 1,
            Some(&json!({"fromExtension":true,"details":{"origin":"hook"}})),
            &Default::default(),
        );
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["fromHook"], true);
        assert_eq!(entries[0]["details"]["origin"], "hook");
        for metadata in [
            json!({"fromExtension":true}),
            json!({"fromExtension":true,"details":null}),
        ] {
            let entries = Cursor::default().appended(
                &records,
                records.len() - 1,
                Some(&metadata),
                &Default::default(),
            );
            assert_eq!(entries[0].get("details"), metadata.get("details"));
        }
    }

    #[tokio::test]
    async fn shared_aborted_partial_stays_out_of_next_model_request_after_import() {
        use super::*;
        use std::sync::{Arc, Mutex};
        struct Capture(Arc<Mutex<Vec<pi_rs::ModelRequest>>>);
        #[async_trait::async_trait]
        impl pi_rs::Model for Capture {
            async fn stream(
                &self,
                request: pi_rs::ModelRequest,
            ) -> pi_rs::Result<pi_rs::ModelStream> {
                self.0.lock().unwrap().push(request);
                Ok(Box::pin(futures_util::stream::iter(vec![
                    Ok(pi_rs::ModelEvent::Text("answer".into())),
                    Ok(pi_rs::ModelEvent::Complete {
                        calls: vec![],
                        usage: Some(pi_rs::Usage {
                            input_tokens: 1,
                            output_tokens: 1,
                        }),
                    }),
                ])))
            }
        }
        for edit in ["unchanged", "replace", "delete"] {
            let mut original = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
            original
                .append_user_with_images("question".into(), vec![], None)
                .unwrap();
            let request_id = uuid::Uuid::new_v4();
            let mut records = original.records().to_vec();
            for event in [
                Event::Assistant {
                    content: "retained answer".into(),
                    invocations: vec![],
                    usage: None,
                    request_id: None,
                },
                Event::User {
                    content: "pending question".into(),
                    input_id: None,
                },
                Event::ModelRequested {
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
                },
                Event::SourceEntry {
                    format: "pi-rs:aborted-turn-partial".into(),
                    entry: json!({"requestId":request_id}),
                },
                Event::ModelFinished {
                    request_id,
                    metadata: pi_rs::ModelMetadata::default(),
                    usage: pi_rs::UsageReport::Unconfirmed,
                    failure: Some(pi_rs::ModelFailure::Cancelled),
                    partial: "partial sentinel".into(),
                    reply: None,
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
            let mut original = Session::from_records(records).unwrap();
            if edit != "unchanged" {
                let target = original.head();
                let replacement = (edit == "replace")
                    .then(|| pi_rs::ContextContent::Text("edited sentinel".into()));
                original.edit_context(target, replacement).unwrap();
            }
            let directory = tempfile::tempdir().unwrap();
            let body = Entries::new(&original)
                .write_share_branch(&original, directory.path())
                .unwrap();
            let shared = directory.path().join("shared.jsonl");
            std::fs::write(&shared, body).unwrap();
            let mut imported = super::super::session_import::read(&shared).unwrap();
            let visible = super::super::rpc_messages::snapshot(&imported).0;
            let assistant = visible.iter().find(|message| {
                message["role"] == "assistant" && message["stopReason"] == "aborted"
            });
            if edit == "delete" {
                assert!(assistant.is_none());
            } else {
                let assistant = assistant.unwrap();
                assert_eq!(assistant["stopReason"], "aborted");
                assert_eq!(
                    assistant["content"][0]["text"],
                    if edit == "replace" {
                        "edited sentinel"
                    } else {
                        "partial sentinel"
                    }
                );
            }
            let captured = Arc::new(Mutex::new(Vec::new()));
            let model = Capture(captured.clone());
            let mut registry = pi_rs::Registry::default();
            registry
                .register(Arc::new(pi_rs_review::ReviewContext))
                .unwrap();
            let agent = pi_rs::Agent {
                model: &model,
                model_name: "fixture",
                registry: &registry,
                system_prompt: "",
                limits: pi_rs::Limits::default(),
            };
            let mut summary_session = Session::from_records(imported.records().to_vec()).unwrap();
            agent
                .summarize_branch(
                    &mut summary_session,
                    1,
                    None,
                    0,
                    &pi_rs::CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
            let summary_request = serde_json::to_string(&captured.lock().unwrap()[0]).unwrap();
            assert!(summary_request.contains("question"));
            assert!(summary_request.contains("retained answer"));
            assert!(!summary_request.contains("partial sentinel"));
            assert!(!summary_request.contains("edited sentinel"));
            let mut review_parent = Session::from_records(imported.records().to_vec()).unwrap();
            let mut review_child = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
            let review = pi_rs_review::Review {
                task: "inspect",
                from_record: None,
                allowed_tools: Default::default(),
                output_budget: 64,
                timeout: std::time::Duration::from_secs(10),
                resume: false,
            };
            review
                .run(
                    &agent,
                    &mut review_parent,
                    &mut review_child,
                    &pi_rs::CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
            let review_request = serde_json::to_string(&captured.lock().unwrap()[1]).unwrap();
            assert!(review_request.contains("question"));
            assert!(review_request.contains("retained answer"));
            assert!(!review_request.contains("partial sentinel"));
            assert!(!review_request.contains("edited sentinel"));
            let mut resume_session = Session::from_records(imported.records().to_vec()).unwrap();
            let (_sender, mut inputs) = tokio::sync::mpsc::channel(1);
            let resumed = agent
                .run(
                    &mut resume_session,
                    None,
                    &mut inputs,
                    &pi_rs::CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
            assert_eq!(resumed, "answer");
            let resume_request = serde_json::to_string(&captured.lock().unwrap()[2]).unwrap();
            assert!(resume_request.contains("pending question"));
            assert!(!resume_request.contains("partial sentinel"));
            assert!(!resume_request.contains("edited sentinel"));
            let (_sender, mut inputs) = tokio::sync::mpsc::channel(1);
            agent
                .run(
                    &mut imported,
                    Some("next".into()),
                    &mut inputs,
                    &pi_rs::CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
            let request = serde_json::to_string(&captured.lock().unwrap()[3]).unwrap();
            assert!(!request.contains("partial sentinel"));
            assert!(!request.contains("edited sentinel"));
        }
    }

    #[test]
    fn share_header_preserves_imported_external_id_and_fork_identity() {
        use super::*;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pi.jsonl");
        let identity = "ID / 日本語\r\nlegacy";
        std::fs::write(
            &path,
            format!(
                "{}\n",
                json!({"type":"session", "version":3, "id":identity})
            ),
        )
        .unwrap();
        let session = super::super::session_import::read(&path).unwrap();
        let body = Entries::new(&session)
            .write_share_branch(&session, dir.path())
            .unwrap();
        let first = body.split(|byte| *byte == b'\n').next().unwrap();
        let header: Value = serde_json::from_slice(first).unwrap();
        assert_eq!(header["id"], identity);
        let fork = Session::from_records(session.fork_records(session.head()).unwrap()).unwrap();
        let body = Entries::new(&fork)
            .write_share_branch(&fork, dir.path())
            .unwrap();
        let header: Value =
            serde_json::from_slice(body.split(|byte| *byte == b'\n').next().unwrap()).unwrap();
        assert_eq!(header["id"], fork.session_id().to_string());
    }

    #[tokio::test]
    async fn sdk_cycle_branch_transitions_preserve_thinking_in_journal_and_pi_export() {
        use super::*;
        use crate::session_import::{BranchSelection, branch_selection, read};
        use std::sync::Arc;

        struct Fixture;
        #[async_trait::async_trait]
        impl pi_rs::Model for Fixture {
            async fn stream(&self, _: pi_rs::ModelRequest) -> pi_rs::Result<pi_rs::ModelStream> {
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(pi_rs::ModelEvent::Text("fixture response".into())),
                    Ok(pi_rs::ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ])))
            }
        }

        for summarize in [false, true] {
            let mut sdk = pi_rs::SessionBuilder::new(Arc::new(Fixture), "initial")
                .provider("fixture")
                .unwrap()
                .in_memory()
                .unwrap();
            sdk.cycle_model(
                pi_rs::ModelCycleDirection::Forward,
                &[pi_rs::ModelCycleEntry {
                    provider: "fixture",
                    model: "reasoning",
                    thinking: Some("high"),
                }],
                &[],
                None,
                |_, _, level| Ok((Arc::new(Fixture), level.into())),
            )
            .await
            .unwrap()
            .unwrap();
            if summarize {
                sdk.prompt("summarize this branch").await.unwrap();
                sdk.navigate_tree(
                    1,
                    pi_rs::TreeNavigationOptions {
                        summary: Some(pi_rs::BranchSummaryOptions {
                            instructions: None,
                            reserve_tokens: 1024,
                        }),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            } else {
                sdk.checkout(1).unwrap();
            }

            let journal = sdk.journal().unwrap();
            let transition = journal.branch().last().copied().unwrap();
            if summarize {
                assert!(matches!(
                    transition.event,
                    Event::BranchSummary {
                        fallback_model: Some(_),
                        ..
                    }
                ));
            } else {
                assert!(matches!(
                    transition.event,
                    Event::BranchModelSelected { target: 1, .. }
                ));
            }
            let id = transition.id;
            let marker = journal.record_metadata(id).unwrap();
            assert_eq!(marker["sdkCycleThinking"], "high");
            let expected = BranchSelection::Selected {
                provider: "fixture".into(),
                model: "reasoning".into(),
                thinking: Some("high".into()),
            };
            assert_eq!(branch_selection(&journal, |_, _| None), expected);

            let directory = tempfile::tempdir().unwrap();
            let exact_path = directory.path().join("exact.jsonl");
            journal.export_jsonl(&exact_path).unwrap();
            let exact = read(&exact_path).unwrap();
            assert_eq!(
                serde_json::to_value(exact.records()).unwrap(),
                serde_json::to_value(journal.records()).unwrap(),
            );
            assert_eq!(exact.record_metadata(id), Some(marker));
            assert_eq!(branch_selection(&exact, |_, _| None), expected);

            let entries = Entries::new(&exact);
            let projected = entries.values.last().unwrap();
            assert_eq!(projected["id"], id.to_string());
            assert_eq!(projected["parentId"], format!("{id}-model"));
            assert_eq!(projected["type"], "thinking_level_change");
            assert_eq!(projected["thinkingLevel"], "high");
            assert_eq!(
                changes(&exact, id as usize - 1).unwrap().last(),
                Some(projected)
            );
            assert_eq!(
                Cursor::default()
                    .appended(
                        exact.records(),
                        id as usize - 1,
                        Some(marker),
                        &Default::default(),
                    )
                    .last(),
                Some(projected)
            );
            let metadata = [(id, marker.clone())].into_iter().collect();
            let mut cursor = Cursor::default();
            assert_eq!(
                cursor
                    .appended(exact.records(), id as usize - 1, Some(marker), &metadata)
                    .last(),
                Some(projected)
            );

            let pi_path = directory.path().join("pi.jsonl");
            let bytes = entries
                .write_share_branch(&exact, directory.path())
                .unwrap();
            std::fs::write(&pi_path, bytes).unwrap();
            let imported = read(&pi_path).unwrap();
            assert_eq!(branch_selection(&imported, |_, _| None), expected);

            let start = exact.records().len();
            let mut records = exact.records().to_vec();
            records.push(Record {
                id: id + 1,
                parent: Some(id),
                version: transition.version,
                timestamp: None,
                run_id: None,
                event: Event::ModelSelected {
                    provider: Some("fixture".into()),
                    model: "reasoning".into(),
                    thinking: Some("high".into()),
                },
            });
            let mut repeated =
                Session::from_records_with_metadata(records, metadata.clone()).unwrap();
            assert!(changes(&repeated, start).unwrap().is_empty());
            assert!(
                cursor
                    .appended(
                        repeated.records(),
                        repeated.records().len() - 1,
                        None,
                        &metadata
                    )
                    .is_empty()
            );

            repeated
                .select_provider_model(Some("fixture"), "reasoning", Some("off"))
                .unwrap();
            let delta = changes(&repeated, start).unwrap();
            assert_eq!(
                delta,
                cursor.appended(
                    repeated.records(),
                    repeated.records().len() - 1,
                    None,
                    &metadata
                )
            );
            assert_eq!(delta.len(), 1);
            assert_eq!(delta[0]["parentId"], id.to_string());
            assert_eq!(delta[0]["type"], "thinking_level_change");
            assert_eq!(delta[0]["thinkingLevel"], "off");
        }
    }

    #[test]
    fn branch_fallback_projects_selection_and_summary() {
        use super::*;
        use crate::session_import::{BranchSelection, branch_selection, read};

        let directory = tempfile::tempdir().unwrap();
        let pi_path = directory.path().join("pi.jsonl");
        for summary in [false, true] {
            let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
            session
                .select_provider_model(Some("old"), "shared", Some("high"))
                .unwrap();
            let mut records = session.records().to_vec();
            let event = if summary {
                Event::BranchSummary {
                    summary: "summary".into(),
                    fallback_model: Some(pi_rs::BranchFallbackModel {
                        provider: "new".into(),
                        model: "shared".into(),
                    }),
                    extension_summary: None,
                    from: Some(2),
                    target: Some(2),
                    usage: None,
                    usage_metadata: None,
                    read_files: vec![],
                    modified_files: vec![],
                }
            } else {
                Event::BranchModelSelected {
                    target: 2,
                    provider: "new".into(),
                    model: "shared".into(),
                }
            };
            records.push(Record {
                version: 4,
                id: 3,
                parent: Some(2),
                run_id: None,
                timestamp: None,
                event,
            });
            let restored = Session::from_records(records).unwrap();
            assert_eq!(
                branch_selection(&restored, |_, _| None),
                BranchSelection::Selected {
                    provider: "new".into(),
                    model: "shared".into(),
                    thinking: None
                }
            );
            let binding = uuid::Uuid::new_v4();
            for (marker, thinking) in [
                (
                    json!({"sdkCycleBinding":binding,"sdkCycleThinking":"high","sdkThinkingOnly":"true"}),
                    None,
                ),
                (
                    json!({"sdkCycleBinding":binding,"sdkCycleThinking":"high","sdkThinkingOnly":false}),
                    None,
                ),
                (
                    json!({"sdkCycleBinding":binding,"sdkCycleThinking":"high","sdkThinkingOnly":null}),
                    None,
                ),
                (json!({"sdkCycleThinking":"high"}), None),
                (
                    json!({"sdkCycleBinding":"invalid","sdkCycleThinking":"high"}),
                    None,
                ),
                (
                    json!({"sdkCycleBinding":uuid::Uuid::nil(),"sdkCycleThinking":"high"}),
                    None,
                ),
                (json!({"sdkCycleBinding":binding}), None),
                (
                    json!({"sdkCycleBinding":binding,"sdkCycleThinking":42}),
                    None,
                ),
                (
                    json!({"sdkCycleBinding":binding,"sdkCycleThinking":" "}),
                    None,
                ),
                (
                    json!({"sdkCycleBinding":binding,"sdkCycleThinking":"high","sdkThinkingOnly":true}),
                    Some("high"),
                ),
            ] {
                let metadata = std::collections::BTreeMap::from([(3, marker.clone())]);
                let session = Session::from_records_with_metadata(
                    restored.records().to_vec(),
                    metadata.clone(),
                )
                .unwrap();
                let projected_level = thinking.unwrap_or("off");
                assert_eq!(
                    branch_selection(&session, |_, _| None),
                    BranchSelection::Selected {
                        provider: "new".into(),
                        model: "shared".into(),
                        thinking: thinking.map(str::to_owned),
                    },
                    "summary={summary}, metadata={marker}"
                );
                let entries = Entries::new(&session);
                let projected =
                    &entries.values[entries.values.len() - if summary { 3 } else { 2 }..];
                assert_eq!(projected.last().unwrap()["thinkingLevel"], projected_level);
                assert_eq!(changes(&session, 2).unwrap(), projected);
                let mut cursor = Cursor::default();
                assert_eq!(
                    cursor.appended(session.records(), 2, Some(&marker), &metadata),
                    projected
                );
                assert_eq!(
                    Cursor::default().appended(
                        session.records(),
                        2,
                        Some(&marker),
                        &Default::default()
                    ),
                    projected
                );
                assert_eq!(session.model_selection().unwrap().1.as_deref(), thinking);

                let bytes = entries
                    .write_share_branch(&session, directory.path())
                    .unwrap();
                std::fs::write(&pi_path, bytes).unwrap();
                let imported = read(&pi_path).unwrap();
                assert_eq!(
                    branch_selection(&imported, |_, _| None),
                    BranchSelection::Selected {
                        provider: "new".into(),
                        model: "shared".into(),
                        thinking: Some(projected_level.into()),
                    }
                );

                let mut records = session.records().to_vec();
                records.push(Record {
                    id: 4,
                    parent: Some(3),
                    version: records[2].version,
                    run_id: None,
                    timestamp: None,
                    event: Event::ModelSelected {
                        provider: Some("new".into()),
                        model: "shared".into(),
                        thinking: Some("high".into()),
                    },
                });
                let repeated =
                    Session::from_records_with_metadata(records, metadata.clone()).unwrap();
                let delta = changes(&repeated, 3).unwrap();
                assert_eq!(
                    cursor.appended(repeated.records(), 3, None, &metadata),
                    delta
                );
                if thinking.is_some() {
                    assert!(delta.is_empty());
                } else {
                    let [entry] = delta.as_slice() else {
                        panic!("expected one thinking change, got {delta:?}");
                    };
                    assert_eq!(entry["type"], "thinking_level_change");
                    assert_eq!(entry["thinkingLevel"], "high");
                }
            }
            let entries = Entries::new(&restored);
            let last = &entries.values[entries.values.len() - 1];
            let model = &entries.values[entries.values.len() - 2];
            assert_eq!(model["type"], "model_change");
            assert_eq!(model["provider"], "new");
            assert_eq!(last["type"], "thinking_level_change");
            assert_eq!(last["thinkingLevel"], "off");
            assert_eq!(last["parentId"], model["id"]);
            if summary {
                let branch = &entries.values[entries.values.len() - 3];
                assert_eq!(branch["type"], "branch_summary");
                assert_eq!(model["parentId"], branch["id"]);
                let mut labeled = restored.records().to_vec();
                labeled.push(Record {
                    version: 4,
                    id: 4,
                    parent: Some(3),
                    run_id: None,
                    timestamp: None,
                    event: Event::Label {
                        target: 3,
                        label: Some("saved".into()),
                    },
                });
                let labeled = Entries::new(&Session::from_records(labeled).unwrap());
                assert_eq!(labeled.values.last().unwrap()["targetId"], "3-summary");
            }
        }
    }
    #[test]
    fn share_context_is_trailing_bounded_and_not_journaled() {
        let mut session = pi_rs::Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .append_user_with_images("hello".into(), vec![], None)
            .unwrap();
        let before = session.records().len();
        let context = super::super::sessions::ShareContext {
            system_prompt: "actual prompt".into(),
            tools: vec![pi_rs::ToolSpec {
                name: "read".into(),
                description: "description".into(),
                parameters: serde_json::json!({"type":"object"}),
            }],
        };
        let body = super::Entries::new(&session)
            .write_share_branch_with_context(&session, std::path::Path::new("."), Some(&context))
            .unwrap();
        let entries: Vec<serde_json::Value> = body
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        let trailing = entries.last().unwrap();
        assert_eq!(trailing["customType"], "pi.share");
        assert_eq!(trailing["parentId"], entries[entries.len() - 2]["id"]);
        assert_eq!(trailing["data"]["systemPrompt"], "actual prompt");
        assert_eq!(session.records().len(), before);
        let error = super::Entries::new(&session)
            .write_share_branch_bounded(
                &session,
                std::path::Path::new("."),
                Some(&context),
                body.len() - 1,
            )
            .unwrap_err();
        assert!(error.to_string().contains("128 MiB"));
    }
    use super::*;
    use std::io::Write;

    #[test]
    fn imported_source_followed_by_distinct_native_selection_projects_both() {
        let session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        let mut records = session.records().to_vec();
        let version = records[0].version;
        records.push(Record {
            version, id: 2, parent: Some(1), run_id: None,
            timestamp: Some("2026-01-01T00:00:00.000Z".into()),
            event: Event::SourceEntry { format: "pi".into(), entry: json!({"type":"model_change", "id":"old", "provider":"old", "modelId":"shared"}) },
        });
        records.push(Record {
            version,
            id: 3,
            parent: Some(2),
            run_id: None,
            timestamp: Some("2026-01-01T00:00:00.000000Z".into()),
            event: Event::ModelSelected {
                provider: Some("new".into()),
                model: "shared".into(),
                thinking: None,
            },
        });
        let restored = Session::from_records(records).unwrap();
        let entries = Entries::new(&restored);
        let models: Vec<_> = entries
            .values
            .iter()
            .filter(|entry| entry["type"] == "model_change")
            .collect();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0]["provider"], "old");
        assert_eq!(models[1]["provider"], "new");
    }

    #[test]
    fn extension_usage_projects_and_groups_across_branches() {
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .append_user_with_images("question".into(), vec![], None)
            .unwrap();
        let parent = session.head();
        let payload = json!({
            "kind":"subagent","provider":"fixture","model":"child","note":"",
            "usage":{"input":10,"output":20,"cacheRead":30,"cacheWrite":40,"totalTokens":123,
                     "cacheWrite1h":9,"imageOutput":4,"reasoning":3,
                     "cost":{"input":0.1,"output":0.2,"cacheRead":0.3,"cacheWrite":0.4,"total":1,"totalFromProvider":true}}
        });
        let record: pi_rs::UsageRecord = serde_json::from_value(payload.clone()).unwrap();
        let before = session.records().len();
        session.append_usage(record.clone()).unwrap();
        let changes = changes(&session, before).unwrap();
        assert_eq!(changes.len(), 1);
        let entry = &changes[0];
        assert_eq!(entry["type"], "usage");
        assert_eq!(entry["parentId"], parent.to_string());
        assert_eq!(entry["usage"], payload["usage"]);
        assert!(entry.get("note").is_none());
        session.checkout(parent).unwrap();
        session
            .append_usage(pi_rs::UsageRecord {
                kind: "other".into(),
                ..record
            })
            .unwrap();
        assert_eq!(session.current_messages().len(), 1);
        assert_eq!(session.statistics().tokens.total, 200);
        let summary = super::super::sessions::summary(std::path::Path::new("usage.jsonl"), &session);
        let breakdown = super::super::sessions::usage_breakdown(&session, &summary);
        assert_eq!(
            serde_json::to_value(breakdown).unwrap(),
            json!([
                {"key":"fixture/child","tokens":200,"cost":2.0}
            ])
        );
    }

    #[test]
    fn native_custom_entries_are_visible_without_entering_messages() {
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .append_user_with_images("question".into(), Vec::new(), None)
            .unwrap();
        let before = session.current_messages().len();
        session
            .append_custom_entry(pi_rs::CustomEntry {
                custom_type: "bookmark".into(),
                data: Some(json!({"note":"remember"})),
            })
            .unwrap();
        let entries = Entries::new(&session);
        let entry = entries
            .values
            .iter()
            .find(|entry| entry["type"] == "custom" && entry["customType"] == "bookmark")
            .unwrap();
        assert_eq!(entry["data"]["note"], "remember");
        assert!(entry["id"].is_string());
        assert!(entry["parentId"].is_string());
        assert_eq!(session.current_messages().len(), before);
    }

    #[test]
    fn native_custom_messages_preserve_rpc_metadata_and_context_edits() {
        let mut session = Session::with_store(pi_rs::MemoryStore::default()).unwrap();
        session
            .append_custom_message(pi_rs::CustomMessage {
                custom_type: "hint".into(),
                content: pi_rs::ContextContent::Text("original".into()),
                display: false,
                details: Some(json!({"private":true})),
            })
            .unwrap();
        let target = session.head();
        let entries = Entries::new(&session);
        let entry = entries
            .values
            .iter()
            .find(|entry| entry["type"] == "custom_message")
            .unwrap();
        assert_eq!(entry["customType"], "hint");
        assert_eq!(entry["content"], "original");
        assert_eq!(entry["display"], false);
        assert_eq!(entry["details"]["private"], true);
        let (messages, _) = super::super::rpc_messages::snapshot(&session);
        assert_eq!(messages[0]["role"], "custom");
        assert_eq!(messages[0]["content"], "original");
        assert_eq!(messages[0]["details"]["private"], true);
        session
            .edit_context(target, Some(pi_rs::ContextContent::Text("edited".into())))
            .unwrap();
        let (messages, native) = super::super::rpc_messages::snapshot(&session);
        assert_eq!(messages[0]["role"], "custom");
        assert_eq!(messages[0]["content"], "edited");
        assert_eq!(messages[0]["details"]["private"], true);
        assert!(matches!(&native[0], pi_rs::Message::User { content } if content == "edited"));
    }

    #[test]
    fn forking_accepts_only_visible_user_message_entries() {
        let entries = Entries {
            values: vec![
                json!({"id":"1","type":"custom_message","content":"text"}),
                json!({"id":"2","type":"message","message":{"role":"user","content":[]}}),
                json!({"id":"3","type":"message","message":{"role":"assistant","content":[]}}),
            ],
            leaf: Some("3".into()),
            validation_error: None,
        };
        assert!(!entries.is_user_message(1));
        assert!(entries.is_user_message(2));
        assert!(!entries.is_user_message(3));
        assert!(!entries.is_user_message(4));
    }

    #[test]
    fn statistics_count_original_message_roles_after_import() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        for entry in [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"u","parentId":null,"message":{"role":"user","content":"question"}}),
            json!({"type":"custom_message","id":"c","parentId":"u","customType":"fixture","content":"extension context","display":true}),
            json!({"type":"message","id":"h","parentId":"c","message":{"role":"hookMessage","content":"hook context"}}),
            json!({"type":"message","id":"s","parentId":"h","message":{"role":"system","content":"system context"}}),
            json!({"type":"message","id":"a","parentId":"s","message":{"role":"assistant","content":[{"type":"text","text":"answer"}]}}),
        ] {
            writeln!(file, "{entry}").unwrap();
        }
        let session = super::super::session_import::read(file.path()).unwrap();
        let mut stats = session.statistics();
        Entries::new(&session).apply_message_counts(&mut stats);
        assert_eq!(stats.total_messages, 4);
        assert_eq!(stats.user_messages, 1);
        assert_eq!(stats.assistant_messages, 1);
    }

    #[test]
    fn tree_orders_children_by_instant_and_keeps_equal_times_in_append_order() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "{}", json!({"type":"session","version":3})).unwrap();
        for (id, parent, timestamp) in [
            ("root", None, "2025-01-01T08:00:00Z"),
            ("later", Some("root"), "2025-01-01T09:30:00Z"),
            ("earlier", Some("root"), "2025-01-01T10:00:00+02:00"),
            ("equal", Some("root"), "2025-01-01T08:00:00.000Z"),
        ] {
            let entry = json!({"type":"message","id":id,"parentId":parent,"timestamp":timestamp,
                "message":{"role":"user","content":id}});
            writeln!(file, "{entry}").unwrap();
        }
        let session = super::super::session_import::read(file.path()).unwrap();
        let tree = Entries::new(&session).tree();
        let children = tree["tree"][0]["children"].as_array().unwrap();
        let names: Vec<_> = children
            .iter()
            .map(|node| node["entry"]["message"]["content"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["earlier", "equal", "later"]);
        assert_eq!(tree["leafId"], children[1]["entry"]["id"]);
    }

    #[test]
    fn imported_tree_orders_iso_date_only_timestamps_at_utc_midnight() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "{}", json!({"type":"session","version":3})).unwrap();
        for (id, parent, timestamp) in [
            ("root", None, "2024-01-01T00:00:00Z"),
            ("february", Some("root"), "2025-02"),
            ("january2", Some("root"), "2025-01-02"),
            ("offset-equal", Some("root"), "2025-01-01T20:00:00-04:00"),
            ("year", Some("root"), "2025"),
        ] {
            writeln!(file, "{}", json!({"type":"message","id":id,"parentId":parent,"timestamp":timestamp,"message":{"role":"user","content":id}})).unwrap();
        }
        let session = super::super::session_import::read(file.path()).unwrap();
        let tree = Entries::new(&session).tree();
        let children = tree["tree"][0]["children"].as_array().unwrap();
        let names: Vec<_> = children
            .iter()
            .map(|node| node["entry"]["message"]["content"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["year", "january2", "offset-equal", "february"]);
        assert_eq!(children[0]["entry"]["timestamp"], "2025");
        assert_eq!(children[1]["entry"]["timestamp"], "2025-01-02");
    }

    #[test]
    fn tree_normalizes_date_only_overflow_with_stable_equal_instants() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "{}", json!({"type":"session","version":3})).unwrap();
        for (id, parent, timestamp) in [
            ("root", None, "2024-01-01T00:00:00Z"),
            ("later", Some("root"), "2024-03-02"),
            ("overflow", Some("root"), "2024-02-30"),
            ("equal", Some("root"), "2024-03-01T00:00:00Z"),
            ("earlier", Some("root"), "2024-02-29"),
        ] {
            writeln!(file, "{}", json!({"type":"message","id":id,"parentId":parent,"timestamp":timestamp,"message":{"role":"user","content":id}})).unwrap();
        }
        let session = super::super::session_import::read(file.path()).unwrap();
        let tree = Entries::new(&session).tree();
        let children = tree["tree"][0]["children"].as_array().unwrap();
        let names: Vec<_> = children
            .iter()
            .map(|node| node["entry"]["message"]["content"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["earlier", "overflow", "equal", "later"]);
        assert_eq!(children[1]["entry"]["timestamp"], "2024-02-30");
        for (overflow, normalized) in [("2023-02-29", "2023-03-01"), ("2024-04-31", "2024-05-01")] {
            assert_eq!(tree_timestamp(overflow), tree_timestamp(normalized));
        }
        for invalid in ["2024-02-00", "2024-02-32", "2024-00-01", "2024-13-01"] {
            assert_eq!(tree_timestamp(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn tree_invalid_timestamp_matches_v8_stable_sort() {
        for (timestamps, expected) in [
            (
                vec!["2025-03-01", "bad", "2025-01-01"],
                vec!["2025-03-01", "bad", "2025-01-01"],
            ),
            (
                vec!["2025-03-01", "2025-01-01", "bad", "2025-02-01"],
                vec!["2025-01-01", "2025-02-01", "2025-03-01", "bad"],
            ),
        ] {
            let mut values = vec![json!({"id":"root","parentId":null,"timestamp":"2020-01-01"})];
            for (index, timestamp) in timestamps.iter().enumerate() {
                values
                    .push(json!({"id":index.to_string(),"parentId":"root","timestamp":timestamp}));
            }
            let tree = Entries {
                values,
                leaf: None,
                validation_error: None,
            }
            .tree();
            let actual: Vec<_> = tree["tree"][0]["children"]
                .as_array()
                .unwrap()
                .iter()
                .map(|node| node["entry"]["timestamp"].as_str().unwrap())
                .collect();
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn large_tree_with_invalid_timestamp_keeps_v8_natural_run() {
        // Node 22.23 and 24.22 both keep this 80-entry run in append order.
        let mut values = vec![json!({"id":"root","parentId":null,"timestamp":"2020-01-01"})];
        for index in 0..80 {
            let timestamp = if index == 30 {
                "bad"
            } else if index < 30 {
                "2025-03-01"
            } else {
                "2025-01-01"
            };
            values.push(json!({"id":index.to_string(),"parentId":"root","timestamp":timestamp}));
        }
        let tree = Entries {
            values,
            leaf: None,
            validation_error: None,
        }
        .tree();
        let ids: Vec<_> = tree["tree"][0]["children"]
            .as_array()
            .unwrap()
            .iter()
            .map(|node| {
                node["entry"]["id"]
                    .as_str()
                    .unwrap()
                    .parse::<usize>()
                    .unwrap()
            })
            .collect();
        assert_eq!(ids, (0..80).collect::<Vec<_>>());
    }

    #[test]
    fn large_mixed_tree_sort_is_deterministic_and_keeps_every_entry() {
        let original: Vec<_> = (0..128)
            .map(|index| {
                (
                    if index % 11 == 0 {
                        None
                    } else {
                        Some(((index * 7) % 28 + 1) as i64)
                    },
                    index,
                )
            })
            .collect();
        let mut first = original.clone();
        let mut second = original;
        sort_tree_mixed(&mut first);
        sort_tree_mixed(&mut second);
        assert_eq!(first, second);
        let mut indices: Vec<_> = first.iter().map(|(_, index)| *index).collect();
        indices.sort_unstable();
        assert_eq!(indices, (0..128).collect::<Vec<_>>());
        assert!(
            first
                .windows(2)
                .any(|pair| pair[0].0.is_some() && pair[1].0.is_none())
        );
    }

    #[test]
    fn tree_exposes_orphan_and_self_parented_entries_as_roots() {
        let entries = Entries {
            values: vec![
                json!({"id":"root","parentId":null}),
                json!({"id":"orphan","parentId":"missing"}),
                json!({"id":"self","parentId":"self"}),
                json!({"id":"child","parentId":"orphan"}),
            ],
            leaf: Some("child".into()),
            validation_error: None,
        };
        let tree = entries.tree();
        let roots = tree["tree"].as_array().unwrap();
        let ids: Vec<_> = roots
            .iter()
            .map(|node| node["entry"]["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["root", "orphan", "self"]);
        assert_eq!(roots[1]["children"][0]["entry"]["id"], "child");
    }

    #[test]
    fn imported_entries_keep_branch_parents_and_remap_references() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        for entry in [
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"one","parentId":null,"message":{"role":"user","content":"root"}}),
            json!({"type":"message","id":"two","parentId":"one","message":{"role":"user","content":"first branch"}}),
            json!({"type":"message","id":"three","parentId":"one","message":{"role":"user","content":[{"type":"text","text":"second "},{"type":"image","mimeType":"image/png","data":"AA=="},{"type":"text","text":"branch"}]}}),
            json!({"type":"label","id":"four","parentId":"three","targetId":"two","label":"bookmark"}),
            json!({"type":"context_edit","id":"five","parentId":"four","targetId":"three","replacement":{"content":"edited"}}),
        ] {
            writeln!(file, "{entry}").unwrap();
        }
        let session = super::super::session_import::read(file.path()).unwrap();
        let result = Entries::new(&session).after(None).unwrap();
        let entries = result["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 5);
        assert_eq!(entries[2]["parentId"], entries[0]["id"]);
        assert_eq!(entries[3]["targetId"], entries[1]["id"]);
        assert_eq!(entries[4]["targetId"], entries[2]["id"]);
        assert_eq!(entries[2]["message"]["content"][0]["text"], "second ");
        assert_eq!(entries[2]["message"]["content"][1]["type"], "image");
        assert_eq!(result["leafId"], entries[4]["id"]);
        assert_eq!(
            fork_messages(&session).unwrap(),
            json!({"messages":[
                {"entryId":entries[0]["id"],"text":"root"},
                {"entryId":entries[1]["id"],"text":"first branch"},
                {"entryId":entries[2]["id"],"text":"second branch"},
            ]})
        );
        let tree = Entries::new(&session).tree();
        assert_eq!(tree["tree"][0]["children"][0]["label"], "bookmark");
        let target = entries[2]["id"].as_str().unwrap().parse().unwrap();
        assert!(matches!(
            &session.records()[editable_record(&session, target).unwrap() as usize - 1].event,
            Event::User { content, .. } if content == "second branch"
        ));
        let share = Entries::new(&session)
            .write_share_branch(&session, std::path::Path::new("."))
            .unwrap();
        let share: Vec<Value> = share
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        assert_eq!(share[0]["type"], "session");
        assert_eq!(share[0]["version"], 3);
        assert_eq!(share[1], entries[0]);
        assert_eq!(share[2..], entries[2..]);
    }
}
