//! Pi session JSONL projection shared by the SDK and native RPC.
use crate::{Error, Event, Result, Session};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

pub mod entries;
pub mod messages;
pub mod wire;

pub const UNKNOWN_TIMESTAMP: &str = "1970-01-01T00:00:00.000Z";

pub fn session_header_at(session: &Session, cwd: &str, timestamp: &str) -> Value {
    json!({
        "type": "session",
        "version": 3,
        "id": session.external_session_id(),
        "timestamp": timestamp,
        "cwd": cwd,
    })
}

/// Walk the selected projection and omit private extension-state checkpoints.
pub fn projected_branch<'a>(values: &'a [Value], leaf: Option<&str>) -> Result<Vec<&'a Value>> {
    let mut branch = projected_path(values, leaf)?;
    branch.retain(|entry| !private_checkpoint(entry));
    Ok(branch)
}

fn private_checkpoint(entry: &Value) -> bool {
    entry["customType"] == "pi-rs:extension-states"
}

fn projected_path<'a>(values: &'a [Value], leaf: Option<&str>) -> Result<Vec<&'a Value>> {
    let by_id: HashMap<_, _> = values
        .iter()
        .map(|entry| (entry["id"].as_str().expect("projected entry ID"), entry))
        .collect();
    let mut branch = Vec::new();
    let mut visited = HashSet::new();
    let mut next = leaf;
    while let Some(id) = next {
        let entry = by_id
            .get(id)
            .filter(|_| visited.insert(id))
            .ok_or_else(|| Error::Session("invalid projected session branch".into()))?;
        branch.push(*entry);
        next = entry["parentId"].as_str();
    }
    branch.reverse();
    Ok(branch)
}

pub(crate) fn export_branch_jsonl(session: &Session) -> Result<String> {
    if session.host_binding().is_some() {
        return Err(Error::Session(
            "managed sessions must be exported by their host".into(),
        ));
    }
    let native_branch = session.branch();
    let cwd = native_branch
        .iter()
        .rev()
        .find_map(|record| match &record.event {
            Event::SessionInfo { cwd: Some(cwd), .. } => Some(cwd.as_str()),
            _ => None,
        })
        .unwrap_or(".");
    let conversion_counts = session.validated_pi_conversion_counts()?;
    let (entries, leaf) =
        entries::project_selected_entries(session, &native_branch, &conversion_counts);
    let mut branch = projected_path(&entries, leaf.as_deref())?;
    let mut checkpoint_successors = HashMap::new();
    let mut next_emitted = None;
    for entry in branch.iter().rev() {
        let id = entry["id"].as_str().expect("projected entry ID");
        if private_checkpoint(entry) {
            if let Some(next) = next_emitted {
                checkpoint_successors.insert(id, next);
            }
        } else {
            next_emitted = Some(id);
        }
    }
    branch.retain(|entry| !private_checkpoint(entry));
    let ids = export_ids(session, &branch);
    let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let mut jsonl = serde_json::to_string(&session_header_at(session, cwd, &timestamp))?;
    jsonl.push('\n');
    let mut parent = None;
    for entry in branch {
        let mut entry = entry.clone();
        let projected_id = entry["id"].as_str().expect("projected entry ID");
        let id = &ids[projected_id];
        let original = original_entry(session, projected_id);
        if let Some(field) = entry_reference(&entry)
            && let Some(reference) = entry[field].as_str()
        {
            if field == "firstKeptEntryId" {
                // A verified imported compaction projects its native boundary
                // (or itself for no retention), even if the raw ID is numeric.
                if original.is_some()
                    && projected_id
                        .parse::<u64>()
                        .ok()
                        .and_then(|id| conversion_counts.get(&id))
                        .is_none_or(|&count| count == 0)
                {
                    return Err(Error::Session(
                        "unverified imported Pi compaction boundary".into(),
                    ));
                }
                // The boundary is inclusive. Advance past omitted checkpoints,
                // using the compaction itself when it retained no earlier entries.
                let target = checkpoint_successors
                    .get(reference)
                    .copied()
                    .unwrap_or(reference);
                let mapped = ids.get(target).ok_or_else(|| {
                    Error::Session("compaction boundary is outside the projected branch".into())
                })?;
                entry[field] = json!(mapped);
            } else if original.and_then(|entry| entry[field].as_str()) != Some(reference)
                && let Some(mapped) = ids.get(reference)
            {
                // A raw reference outside the selected branch can look like a
                // native numeric ID. Only rebind references the codec resolved.
                entry[field] = json!(mapped);
            }
        }
        entry["id"] = json!(id);
        entry["parentId"] = json!(parent);
        jsonl.push_str(&serde_json::to_string(&entry)?);
        jsonl.push('\n');
        parent = Some(id);
    }
    Ok(jsonl)
}

fn entry_reference(entry: &Value) -> Option<&'static str> {
    match entry["type"].as_str()? {
        "label" | "context_edit" => Some("targetId"),
        "branch_summary" => Some("fromId"),
        "compaction" => Some("firstKeptEntryId"),
        _ => None,
    }
}

fn original_entry<'a>(session: &'a Session, projected_id: &str) -> Option<&'a Value> {
    let id = projected_id.parse::<usize>().ok()?.checked_sub(1)?;
    match &session.records().get(id)?.event {
        Event::SourceEntry { format, entry } if format == "pi" => Some(entry),
        _ => None,
    }
}

// Imported Pi IDs are stable across repeated exports. Reserve them first so
// that native IDs can be disambiguated when an imported ID is also numeric.
fn export_ids<'a>(session: &Session, branch: &[&'a Value]) -> HashMap<&'a str, String> {
    let mut ids = HashMap::new();
    let mut used = HashSet::new();
    for entry in branch {
        let id = entry["id"].as_str().expect("projected entry ID");
        if let Some(source) = original_entry(session, id).and_then(|entry| entry["id"].as_str())
            && !source.is_empty()
            && used.insert(source.to_owned())
        {
            ids.insert(id, source.to_owned());
        }
    }
    for entry in branch {
        let id = entry["id"].as_str().expect("projected entry ID");
        if let Some(field @ ("targetId" | "fromId")) = entry_reference(entry)
            && let Some(reference) =
                original_entry(session, id).and_then(|entry| entry[field].as_str())
        {
            used.insert(reference.to_owned());
        }
    }
    for entry in branch {
        let id = entry["id"].as_str().expect("projected entry ID");
        ids.entry(id).or_insert_with(|| {
            let mut candidate = id.to_owned();
            while !used.insert(candidate.clone()) {
                candidate.insert_str(0, "pi-rs:");
            }
            candidate
        });
    }
    ids
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AgentSession, Model, ModelRequest, ModelStream, SessionBuilder};
    use std::sync::Arc;

    struct UnusedModel;

    #[async_trait::async_trait]
    impl Model for UnusedModel {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            unreachable!("export is read-only");
        }
    }

    fn session() -> AgentSession {
        SessionBuilder::new(Arc::new(UnusedModel), "fixture")
            .in_memory()
            .unwrap()
    }

    #[tokio::test]
    async fn sdk_branch_export_reports_empty_busy_and_closed() {
        let mut session = session();
        let id = session.session_id().unwrap();
        let before = session.journal().unwrap().records().len();
        let output = session.export_branch_jsonl().unwrap();
        let lines: Vec<Value> = output
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(output.ends_with('\n'));
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["type"], "session");
        assert_eq!(lines[0]["version"], 3);
        assert_eq!(lines[0]["id"], id);
        assert_eq!(lines[0]["cwd"], ".");
        assert!(
            chrono::DateTime::parse_from_rfc3339(lines[0]["timestamp"].as_str().unwrap()).is_ok()
        );
        assert_eq!(session.journal().unwrap().records().len(), before);
        let guard = session.journal().unwrap();
        assert!(
            session
                .export_branch_jsonl()
                .unwrap_err()
                .to_string()
                .contains("in use")
        );
        drop(guard);
        session.close().await.unwrap();
        assert!(
            session
                .export_branch_jsonl()
                .unwrap_err()
                .to_string()
                .contains("closed")
        );
    }

    #[test]
    fn sdk_branch_export_skips_private_extension_state_and_relinks_entries() {
        let session = session();
        let mut journal = session.journal().unwrap();
        journal
            .append(Event::ExtensionStates {
                states: [(
                    "fixture".into(),
                    crate::ExtensionState {
                        version: 1,
                        data: json!("private extension state"),
                    },
                )]
                .into(),
            })
            .unwrap();
        journal
            .append(Event::User {
                content: "visible message".into(),
                input_id: None,
            })
            .unwrap();
        drop(journal);
        let output = session.export_branch_jsonl().unwrap();
        assert!(!output.contains("private extension state"));
        let entries: Vec<Value> = output
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries[1]["message"]["content"][0]["text"],
            "visible message"
        );
        assert!(entries[1]["parentId"].is_null());
    }

    #[test]
    fn sdk_branch_export_preserves_only_the_selected_usage_records() {
        let session = session();
        let mut journal = session.journal().unwrap();
        journal
            .append_user_with_images("shared prompt".into(), vec![], None)
            .unwrap();
        let parent = journal.head();
        let usage = json!({
            "input": 1, "output": 2, "cacheRead": 3, "cacheWrite": 4,
            "cacheWrite1h": 2, "reasoning": 1, "imageOutput": 1, "totalTokens": 10,
            "cost": {"input": 0, "output": 0.25, "cacheRead": 0, "cacheWrite": 0,
                     "total": 0.25, "totalFromProvider": true}
        });
        let mut leaves = Vec::new();
        for note in ["first branch", "second branch"] {
            journal.checkout(parent).unwrap();
            let record = serde_json::from_value(json!({
                "kind": "delegate", "provider": "fixture", "model": "child",
                "note": note, "usage": usage
            }))
            .unwrap();
            leaves.push((journal.append_usage(record).unwrap().id, note));
        }
        assert_eq!(journal.statistics().tokens.total, 20);
        drop(journal);

        for (leaf, note) in leaves {
            session.journal().unwrap().checkout(leaf).unwrap();
            let export = session.export_branch_jsonl().unwrap();
            let entries: Vec<Value> = export
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(entries.len(), 3, "{export}");
            assert_eq!(entries[1]["message"]["role"], "user");
            assert_eq!(entries[2]["type"], "usage");
            assert_eq!(entries[2]["parentId"], entries[1]["id"]);
            assert_eq!(entries[2]["kind"], "delegate");
            assert_eq!(entries[2]["provider"], "fixture");
            assert_eq!(entries[2]["model"], "child");
            assert_eq!(entries[2]["note"], note);
            assert_eq!(entries[2]["usage"], usage);
        }
    }

    #[test]
    fn sdk_branch_export_denies_managed_journals() {
        let session = session();
        session
            .journal()
            .unwrap()
            .bind_host("managed-fixture")
            .unwrap();
        assert!(
            session
                .export_branch_jsonl()
                .unwrap_err()
                .to_string()
                .contains("managed sessions")
        );
    }
}
