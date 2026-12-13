//! File operations from the projected context being compacted.
use crate::{Event, Message, Record, Result, Session};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Default)]
pub(crate) struct FileOperations {
    read: HashSet<String>,
    modified: HashSet<String>,
    truncated: bool,
}

impl FileOperations {
    fn add_call(&mut self, name: &str, path: impl FnOnce() -> Option<String>) {
        let target = match name {
            "read" => &mut self.read,
            "write" | "edit" => &mut self.modified,
            _ => return,
        };
        if let Some(path) = path() {
            target.insert(path);
        }
    }

    fn add_native_call(&mut self, call: &crate::ToolCall) {
        self.add_call(&call.name, || {
            let arguments = crate::parse_tool_arguments(&call.arguments).ok()?;
            file_path(&arguments).map(str::to_owned)
        });
    }

    pub(crate) fn collect(session: &Session, boundary: Option<u64>) -> Result<Self> {
        let branch = session.branch();
        let mut files = Self::default();
        let previous = branch
            .iter()
            .rev()
            .find(|record| matches!(record.event, Event::Compacted { .. }));
        if let Some(previous) = previous
            && let Some(metadata) = session.record_metadata(previous.id)
            && (metadata["fromExtension"] != true || metadata["nativeGeneratedFileDetails"] == true)
        {
            files.truncated = metadata["nativeFileDetailsTruncated"] == true;
            for (key, target) in [
                ("readFiles", &mut files.read),
                ("modifiedFiles", &mut files.modified),
            ] {
                if let Some(paths) = metadata["details"][key].as_array() {
                    target.extend(
                        paths
                            .iter()
                            .filter_map(|value| value.as_str())
                            .map(str::to_owned),
                    );
                }
            }
        }
        let messages = session.current_message_entries();
        // A standalone Pi source beside a native result is only metadata.
        // In an imported history, inconsistencies in candidate conversions are errors.
        let import_header = branch.iter().find(|record| {
            matches!(&record.event, Event::SourceEntry { format, entry }
                if format == "pi" && entry["type"] == "session")
        });
        let mut stack = Vec::new();
        for (source, message) in messages
            .iter()
            .filter(|(id, _)| boundary.is_none_or(|cut| *id < cut))
        {
            let record = &session.records()[(*source - 1) as usize];
            match (&record.event, message) {
                (_, Message::Assistant { calls, .. }) => {
                    calls.iter().for_each(|call| files.add_native_call(call))
                }
                (
                    Event::ToolFinished { operation_id, .. }
                    | Event::ToolReconciled { operation_id, .. },
                    Message::Tool { .. },
                ) => stack.push(*operation_id),
                _ => {}
            }
        }
        if let Some(header) = import_header {
            // Pi retains nested calls on the result entry even when the prior
            // compaction dropped its assistant. Use the edited retained tail
            // before provider tool pairing when the checkpoint has a retained tail.
            let entries = if previous.is_some_and(|record| {
                matches!(
                    record.event,
                    Event::Compacted {
                        retain_from: Some(_),
                        ..
                    }
                )
            }) {
                crate::journal::conversation_entries_unrepaired(&branch, session.operations())
            } else {
                messages
            };
            let imported_results: Vec<_> = entries
                .iter()
                .filter(|(id, _)| header.id < *id && boundary.is_none_or(|cut| *id < cut))
                .filter_map(|(id, _)| {
                    let record = &session.records()[(*id - 1) as usize];
                    let (source, calls) = imported_nested_calls(session, record)?;
                    Some((source, *id, calls))
                })
                .collect();
            files.add_imported_results(session, imported_results)?;
        }
        let mut children: HashMap<Uuid, Vec<&crate::Invocation>> = HashMap::new();
        for record in &branch {
            if boundary.is_some_and(|cut| record.id >= cut) {
                continue;
            }
            if let Event::ToolPlanned {
                invocation,
                parent_operation,
            } = &record.event
            {
                children
                    .entry(*parent_operation)
                    .or_default()
                    .push(invocation);
            }
        }
        let mut visited = HashSet::new();
        while let Some(parent) = stack.pop() {
            if !visited.insert(parent) {
                continue;
            }
            if let Some(nested) = children.get(&parent) {
                for invocation in nested {
                    files.add_native_call(&invocation.call);
                    stack.push(invocation.operation_id);
                }
            }
        }
        files.read.retain(|path| !files.modified.contains(path));
        Ok(files)
    }

    fn add_imported_results(
        &mut self,
        session: &Session,
        results: Vec<(u64, u64, &[Value])>,
    ) -> Result<()> {
        if results.is_empty() {
            return Ok(());
        }
        let sources = results.iter().map(|(id, _, _)| *id).collect();
        let counts = crate::pi_import::validate_conversions(session, &sources)?;
        for (source_id, result_id, calls) in results {
            // The tool result is the last record in its source conversion.
            if counts.get(&source_id) != Some(&(result_id - source_id)) {
                continue;
            }
            for call in calls {
                if let Some(name) = call["name"].as_str() {
                    self.add_call(name, || file_path(&call["arguments"]).map(str::to_owned));
                }
            }
        }
        Ok(())
    }

    fn sorted(values: &HashSet<String>) -> Vec<&str> {
        let mut result: Vec<_> = values.iter().map(String::as_str).collect();
        result.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
        result
    }
    #[cfg(test)]
    pub(crate) fn details(&self) -> serde_json::Value {
        serde_json::json!({"readFiles":Self::sorted(&self.read), "modifiedFiles":Self::sorted(&self.modified)})
    }
    // Bound the encoded JSON, not the unescaped path length: controls may
    // expand sixfold on the journal wire. Keep modified files first.
    pub(crate) fn bounded_details(&self, limit: usize) -> (serde_json::Value, bool) {
        let empty = serde_json::json!({"readFiles":[], "modifiedFiles":[]});
        let mut remaining = limit.saturating_sub(
            serde_json::to_vec(&empty)
                .expect("details serialization")
                .len(),
        );
        let mut truncated = self.truncated;
        let mut collect = |paths: &HashSet<String>| {
            let mut kept = Vec::new();
            for path in Self::sorted(paths) {
                let encoded = serde_json::to_string(&path)
                    .expect("string serialization")
                    .len()
                    .saturating_add(usize::from(!kept.is_empty()));
                if encoded <= remaining {
                    remaining -= encoded;
                    kept.push(path.to_owned());
                } else {
                    truncated = true;
                }
            }
            kept
        };
        let modified = collect(&self.modified);
        let read = collect(&self.read);
        (
            serde_json::json!({"readFiles":read,"modifiedFiles":modified}),
            truncated,
        )
    }
    pub(crate) fn suffix(&self, limit: usize) -> Option<String> {
        let mut size = 0usize;
        for (name, values) in [
            ("read-files", &self.read),
            ("modified-files", &self.modified),
        ] {
            if values.is_empty() {
                continue;
            }
            size = size
                .saturating_add(format!("\n\n<{name}>\n").len())
                .saturating_add(format!("\n</{name}>").len())
                .saturating_add(values.len().saturating_sub(1));
            for value in values {
                size = size.saturating_add(value.len());
            }
            if size > limit {
                return None;
            }
        }
        let mut sections = Vec::new();
        for (name, values) in [
            ("read-files", &self.read),
            ("modified-files", &self.modified),
        ] {
            let values = Self::sorted(values);
            if !values.is_empty() {
                sections.push(format!("<{name}>\n{}\n</{name}>", values.join("\n")));
            }
        }
        if sections.is_empty() {
            Some(String::new())
        } else {
            Some(format!("\n\n{}", sections.join("\n\n")))
        }
    }
}

fn file_path(arguments: &Value) -> Option<&str> {
    arguments["path"].as_str().filter(|path| !path.is_empty())
}

fn imported_nested_calls<'a>(session: &'a Session, result: &Record) -> Option<(u64, &'a [Value])> {
    if !matches!(
        result.event,
        Event::ToolFinished { .. } | Event::ImportedUnattributedToolResult { .. }
    ) {
        return None;
    }
    // A valid source can be separated from the result by a usage event.
    // Its type and count are precisely what replay must check. Find the
    // preceding Pi source on this branch without crossing another result.
    let mut parent = result.parent?;
    loop {
        let record = session.records().get(parent.checked_sub(1)? as usize)?;
        match &record.event {
            Event::SourceEntry { format, entry } if format == "pi" => {
                if entry["type"] != "message" || entry["message"]["role"] != "toolResult" {
                    return None;
                }
                let calls = entry["message"]["nestedCalls"]["calls"].as_array()?;
                return (!calls.is_empty()).then_some((record.id, calls.as_slice()));
            }
            Event::ToolFinished { .. }
            | Event::ToolReconciled { .. }
            | Event::ImportedUnattributedToolResult { .. } => return None,
            _ => parent = record.parent.filter(|id| *id < parent)?,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Invocation, MemoryStore, Outcome, ToolCall};

    fn call(name: &str, id: &str, path: &str) -> Invocation {
        Invocation {
            operation_id: Uuid::new_v4(),
            call: ToolCall {
                id: id.into(),
                name: name.into(),
                arguments: serde_json::json!({"path":path}).to_string(),
            },
        }
    }

    #[test]
    fn collects_projected_prefix_and_nested_calls_without_retained_files() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        session
            .append(Event::User {
                content: "old".into(),
                input_id: None,
            })
            .unwrap();
        let calls = vec![
            call("read", "r1", "b"),
            call("read", "r2", "a"),
            call("write", "w", "b"),
            call("edit", "e", "z"),
        ];
        let assistant_id = session
            .append(Event::Assistant {
                content: String::new(),
                invocations: calls.clone(),
                usage: None,
                request_id: None,
            })
            .unwrap()
            .id;
        let nested = call("edit", "nested", "nested");
        session
            .append(Event::ToolPlanned {
                invocation: nested.clone(),
                parent_operation: calls[0].operation_id,
            })
            .unwrap();
        session
            .append(Event::ToolFinished {
                operation_id: nested.operation_id,
                outcome: Outcome::Succeeded("ok".into()),
                states: Default::default(),
            })
            .unwrap();
        for call in calls {
            session
                .append(Event::ToolFinished {
                    operation_id: call.operation_id,
                    outcome: Outcome::Succeeded("ok".into()),
                    states: Default::default(),
                })
                .unwrap();
        }
        let boundary = session
            .append(Event::User {
                content: "retained".into(),
                input_id: None,
            })
            .unwrap()
            .id;
        let retained = call("read", "r1", "retained-file");
        session
            .append(Event::Assistant {
                content: String::new(),
                invocations: vec![retained.clone()],
                usage: None,
                request_id: None,
            })
            .unwrap();
        let retained_nested = call("write", "retained-nested", "retained-nested-file");
        session
            .append(Event::ToolPlanned {
                invocation: retained_nested.clone(),
                parent_operation: retained.operation_id,
            })
            .unwrap();
        session
            .append(Event::ToolFinished {
                operation_id: retained_nested.operation_id,
                outcome: Outcome::Succeeded("ok".into()),
                states: Default::default(),
            })
            .unwrap();
        session
            .append(Event::ToolFinished {
                operation_id: retained.operation_id,
                outcome: Outcome::Succeeded("ok".into()),
                states: Default::default(),
            })
            .unwrap();
        let files = FileOperations::collect(&session, Some(boundary)).unwrap();
        assert_eq!(
            files.details(),
            serde_json::json!({"readFiles":["a"],"modifiedFiles":["b","nested","z"]})
        );
        assert_eq!(
            files.suffix(usize::MAX).unwrap(),
            "\n\n<read-files>\na\n</read-files>\n\n<modified-files>\nb\nnested\nz\n</modified-files>"
        );
        let suffix = files.suffix(usize::MAX).unwrap();
        assert_eq!(files.suffix(suffix.len()), Some(suffix.clone()));
        assert_eq!(files.suffix(suffix.len() - 1), None);
        session
            .append(Event::ContextEdited {
                target: assistant_id,
                replacement: None,
            })
            .unwrap();
        assert_eq!(
            FileOperations::collect(&session, Some(boundary))
                .unwrap()
                .details(),
            serde_json::json!({"readFiles":[],"modifiedFiles":[]})
        );
    }

    #[test]
    fn ignores_unverified_nested_metadata_beside_visible_native_result() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let invocation = call("read", "call", "native.txt");
        session
            .append(Event::Assistant {
                content: String::new(),
                invocations: vec![invocation.clone()],
                usage: None,
                request_id: None,
            })
            .unwrap();
        session
            .append_with_record_metadata(
                Event::SourceEntry {
                    format: "pi".into(),
                    entry: serde_json::json!({
                        "type":"message", "id":"source", "parentId":null,
                        "message":{
                            "role":"toolResult","toolName":"read","toolCallId":"call","content":"ok",
                            "nestedCalls":{"complete":true,"calls":[
                                {"name":"edit","arguments":{"path":"unverified.txt"}}
                            ]}
                        }
                    }),
                },
                serde_json::json!({"pi_rs_import_conversion_count_v1":1}),
            )
            .unwrap();
        let result_id = session
            .append(Event::ToolFinished {
                operation_id: invocation.operation_id,
                outcome: Outcome::Succeeded("ok".into()),
                states: Default::default(),
            })
            .unwrap()
            .id;
        assert!(
            session
                .current_message_entries()
                .iter()
                .any(|(id, message)| *id == result_id && matches!(message, Message::Tool { .. }))
        );
        assert_eq!(
            FileOperations::collect(&session, None).unwrap().details(),
            serde_json::json!({"readFiles":["native.txt"],"modifiedFiles":[]})
        );
    }

    #[test]
    fn carries_prior_generated_details_but_not_hook_details() {
        for from_hook in [false, true] {
            let mut session = Session::with_store(MemoryStore::default()).unwrap();
            session
                .append(Event::User {
                    content: "old".into(),
                    input_id: None,
                })
                .unwrap();
            session.append_with_record_metadata(Event::Compacted { summary:"previous".into(), system_prompt:None, retain_from:None, tokens_before:None, states:Default::default(), usage:None, usage_metadata:None }, serde_json::json!({"fromExtension":from_hook,"details":{"readFiles":["before"],"modifiedFiles":["changed"]}})).unwrap();
            session
                .append(Event::User {
                    content: "new".into(),
                    input_id: None,
                })
                .unwrap();
            let files = FileOperations::collect(&session, Some(session.head())).unwrap();
            let expected = if from_hook {
                serde_json::json!({"readFiles":[],"modifiedFiles":[]})
            } else {
                serde_json::json!({"readFiles":["before"],"modifiedFiles":["changed"]})
            };
            assert_eq!(files.details(), expected);
        }
    }

    #[test]
    fn file_lists_sort_like_javascript_utf16() {
        let mut files = FileOperations::default();
        files
            .read
            .extend(["\u{e000}".into(), "😀".into(), "a".into()]);
        assert_eq!(
            files.details()["readFiles"],
            serde_json::json!(["a", "😀", "\u{e000}"])
        );
    }

    #[test]
    fn bounded_details_counts_escaped_bytes_and_prioritizes_modified_files() {
        let mut files = FileOperations::default();
        files.modified.insert("modified".into());
        files.read.insert("\0".repeat(50));
        let (details, truncated) = files.bounded_details(128);
        assert!(truncated);
        assert_eq!(details["modifiedFiles"], serde_json::json!(["modified"]));
        assert_eq!(details["readFiles"], serde_json::json!([]));
        assert!(serde_json::to_vec(&details).unwrap().len() <= 128);
    }
}
