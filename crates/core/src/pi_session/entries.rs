//! Pi entries projected from native journal records.
use crate::{Event, Record, Result, Session};
use serde_json::{Value, json};
use std::collections::HashMap;

use super::{
    UNKNOWN_TIMESTAMP,
    messages::{MetadataSource, Projection},
};

#[derive(Clone, Copy, Default)]
struct Position {
    visible: Option<u64>,
    imported: Option<u64>,
    model: Option<u64>,
    response_model: Option<u64>,
    explicit_model_seen: bool,
    nearest_completion: Option<u64>,
}

pub fn project_entries(session: &Session) -> Result<(Vec<Value>, Option<String>)> {
    let mut cursor = Cursor::default();
    cursor.set_verified_counts(&session.validated_pi_conversion_counts()?);
    let values = session
        .records()
        .iter()
        .flat_map(|record| {
            cursor.append(
                session.records(),
                record,
                Some(MetadataSource::Session(session)),
                None,
            )
        })
        .collect();
    Ok((
        values,
        wire_id(cursor.positions[session.head() as usize].visible),
    ))
}

pub(super) fn project_selected_entries(
    session: &Session,
    branch: &[&Record],
    conversion_counts: &std::collections::BTreeMap<u64, u64>,
) -> (Vec<Value>, Option<String>) {
    let mut cursor = Cursor {
        selected_only: true,
        ..Cursor::default()
    };
    cursor.set_verified_counts(conversion_counts);
    let legacy_images = crate::journal::legacy_user_images(branch);
    let mut entries: Vec<Value> = Vec::new();
    // Keep native record IDs for the wire projection while preventing sibling
    // requests, tool results and source IDs from entering its lookup tables.
    for record in branch {
        cursor
            .positions
            .resize(record.id as usize, Position::default());
        let mut projected = cursor.append(
            session.records(),
            record,
            Some(MetadataSource::Session(session)),
            None,
        );
        if let Some(images) = legacy_images.get(&record.id)
            && !images.is_empty()
            && let Event::User { content, .. } = &record.event
        {
            if let Some(entry) = projected.first_mut() {
                entry["message"]["content"] = super::wire::user_content(content, images);
            } else if let Some(source) = record.parent
                && record.id == source + 1
                && conversion_counts.get(&source) == Some(&1)
                && let Some(entry) = entries.last_mut()
                && entry["type"] == "message"
                && entry["message"]["role"] == "user"
            {
                // A verified text-only Pi user converts to one native User.
                // The selected sidecar belongs to that user, outside its conversion.
                super::wire::append_user_images(&mut entry["message"]["content"], images);
            }
        }
        entries.extend(projected);
    }
    (
        entries,
        wire_id(cursor.positions[session.head() as usize].visible),
    )
}

pub struct Cursor {
    positions: Vec<Position>,
    source_ids: HashMap<String, u64>,
    messages: Projection,
    conversion_counts: HashMap<u64, u64>,
    invalid: bool,
    selected_only: bool,
}

impl Default for Cursor {
    fn default() -> Self {
        Self {
            positions: vec![Position::default()],
            source_ids: HashMap::new(),
            messages: Projection::default(),
            conversion_counts: HashMap::new(),
            invalid: false,
            selected_only: false,
        }
    }
}

impl Cursor {
    pub fn set_verified_counts(&mut self, counts: &std::collections::BTreeMap<u64, u64>) {
        self.conversion_counts = counts.iter().map(|(id, count)| (*id, *count)).collect();
        self.invalid = false;
    }
    pub fn set_verified_count(&mut self, id: u64, count: u64) {
        self.conversion_counts.insert(id, count);
        self.invalid = false;
    }
    pub fn invalidate(&mut self) {
        self.invalid = true;
    }
    pub fn is_invalid(&self) -> bool {
        self.invalid
    }
    pub fn processed(&self) -> usize {
        self.positions.len() - 1
    }
    pub fn advance(&mut self, records: &[Record], metadata: Option<MetadataSource<'_>>) {
        if self.invalid {
            return;
        }
        for record in records.iter().skip(self.positions.len() - 1) {
            self.append(records, record, metadata, None);
        }
    }

    pub fn appended(
        &mut self,
        records: &[Record],
        index: usize,
        live_metadata: Option<&Value>,
        record_metadata: &std::collections::BTreeMap<u64, Value>,
    ) -> Vec<Value> {
        if self.invalid {
            return Vec::new();
        }
        let Some(record) = records.get(index) else {
            return Vec::new();
        };
        let metadata = Some(MetadataSource::Snapshot(record_metadata));
        for prior in records.iter().take(index).skip(self.processed()) {
            self.append(records, prior, metadata, None);
        }
        if record.id as usize != self.positions.len() {
            return Vec::new();
        }
        self.append(records, record, metadata, live_metadata)
    }

    pub fn committed_in_session(&mut self, session: &Session, record: &Record) -> Vec<Value> {
        let records = session.records();
        let metadata = Some(MetadataSource::Session(session));
        self.advance(&records[..record.id as usize - 1], metadata);
        self.append(records, record, metadata, None)
    }

    fn append(
        &mut self,
        records: &[Record],
        record: &Record,
        metadata: Option<MetadataSource<'_>>,
        live_metadata: Option<&Value>,
    ) -> Vec<Value> {
        let record_metadata = |id| metadata.and_then(|source| source.get(id));
        let current_metadata = live_metadata.or_else(|| record_metadata(record.id));
        let current_branch_thinking = || {
            current_metadata
                .and_then(|metadata| record.sdk_model_binding_thinking(metadata))
                .unwrap_or("off")
        };
        let branch_thinking = |id: u64| {
            let record = records.get(id.checked_sub(1)? as usize)?;
            record.sdk_model_binding_thinking(record_metadata(id)?)
        };
        let mut entries = Vec::new();
        // Only model summaries can infer billing in a branch export, and
        // only from a parent completion. Explicit billing is already bound.
        let billing_records = if self.selected_only
            && (record.parent != record.id.checked_sub(1)
                || matches!(
                    &record.event,
                    Event::BranchSummary {
                        extension_summary: Some(_),
                        ..
                    }
                )) {
            &[][..]
        } else {
            records
        };
        self.messages.record(record);
        let parent = record
            .parent
            .map_or_else(Position::default, |id| self.positions[id as usize]);
        let mut position = parent;
        position.nearest_completion = crate::nearest_completion_before(
            record,
            record.parent.map(|id| &records[id as usize - 1]),
            parent.nearest_completion,
        );
        let entry = match &record.event {
            Event::SourceEntry { format, entry } if format == "pi" => {
                if entry["type"] == "model_change" {
                    position.response_model = None;
                    position.explicit_model_seen = true;
                } else if entry["type"] == "message"
                    && entry["message"]["role"] == "assistant"
                    && entry["message"]["api"] != "pi-virtual"
                {
                    position.response_model = Some(record.id);
                }
                position.imported = (entry["type"] != "session").then_some(record.id);
                if position.imported.is_some() {
                    if let Some(source_id) = entry["id"].as_str() {
                        self.source_ids.insert(source_id.to_owned(), record.id);
                    }
                    let mut entry = entry.clone();
                    for reference in ["targetId", "fromId", "firstKeptEntryId"] {
                        if let Some(id) = entry[reference]
                            .as_str()
                            .and_then(|id| self.source_ids.get(id))
                        {
                            entry[reference] = json!(id.to_string());
                        }
                    }
                    if matches!(entry["type"].as_str(), Some("label" | "context_edit"))
                        && self.conversion_counts.get(&record.id) == Some(&0)
                    {
                        // Raw Pi IDs and the projected numeric IDs are different
                        // namespaces. Leave this target unbound in the projection.
                        entry["targetId"] = json!(format!("pi-rs:unresolved:{}", record.id));
                    }
                    if entry["type"] == "compaction"
                        && let Some(count) = self
                            .conversion_counts
                            .get(&record.id)
                            .filter(|&&count| count > 0)
                        && let Some(compaction) = records.get((record.id + count - 1) as usize)
                        && let Event::Compacted { retain_from, .. } = &compaction.event
                    {
                        // The verified boundary is a native record, even when
                        // the original Pi entry used a positional v1 index.
                        let first = retain_from
                            .and_then(|id| self.positions.get(id as usize)?.visible)
                            .unwrap_or(record.id);
                        entry["firstKeptEntryId"] = json!(first.to_string());
                    }
                    Some(entry)
                } else {
                    None
                }
            }
            Event::SourceEntry { format, .. } if format == "pi-rs:native-model-selection" => {
                position.imported = None;
                None
            }
            Event::SourceEntry { format, .. }
                if matches!(
                    format.as_str(),
                    "pi-rs:thinking-selection" | "pi-rs:request-identity"
                ) =>
            {
                position.imported = None;
                None
            }
            Event::SourceEntry { .. } => crate::superseded_turn_partial_with_completion(
                records,
                record,
                position.nearest_completion,
            )
            .and_then(|target| self.positions[target as usize].visible)
            .map(|target| {
                json!({"type":"context_edit","targetId":target.to_string(),"replacement":null,
                    (crate::pi_import::SUPERSEDED_PARTIAL_FIELD):true})
            }),
            Event::ModelFinished { .. }
                if crate::turn_partial_failure(records, record).is_some() =>
            {
                self.messages
                    .turn_partial(records, record)
                    .map(|message| json!({"type":"message", "message":message}))
            }
            Event::UsageRecorded { record } => {
                let mut entry = serde_json::to_value(record).expect("serializable usage record");
                entry["type"] = json!("usage");
                Some(entry)
            }
            Event::CacheWarm {
                metadata,
                usage,
                note,
            } => {
                let identity = metadata.resolved_model.as_ref();
                let mut entry = json!({
                    "type":"usage",
                    "kind":"cache_warm",
                    "provider":identity.map(|id| id.provider.as_str()).unwrap_or_default(),
                    "model":identity.map(|id| id.model.as_str()).unwrap_or_default(),
                    "usage":super::wire::usage_value(*usage, metadata)
                });
                if let Some(note) = note {
                    entry["note"] = json!(note);
                }
                Some(entry)
            }
            // An imported source entry already includes the visible representation.
            _ if parent.imported.is_some_and(|id| {
                let within_conversion = self
                    .conversion_counts
                    .get(&id)
                    .copied()
                    .is_none_or(|count| record.id > id && record.id - id <= count);
                within_conversion && imported_conversion(records, id, record)
            }) =>
            {
                // A codemode source entry converts into both its original
                // custom entry and a derived extension-state snapshot.
                if !matches!(&record.event, Event::CustomEntry { entry } if entry.custom_type == "codemode-store")
                {
                    position.imported = None;
                }
                if matches!(record.event, Event::ModelSelected { .. }) {
                    position.model = Some(record.id);
                }
                None
            }
            Event::BranchModelSelected {
                provider, model, ..
            } => {
                let model_id = format!("{}-model", record.id);
                entries.push(with_identity(
                    json!({"type":"model_change","provider":provider,"modelId":model}),
                    &model_id,
                    wire_id(parent.visible),
                    record,
                ));
                entries.push(with_identity(
                    json!({"type":"thinking_level_change","thinkingLevel":current_branch_thinking()}),
                    &record.id.to_string(),
                    Some(model_id),
                    record,
                ));
                position.visible = Some(record.id);
                position.model = Some(record.id);
                position.response_model = None;
                position.explicit_model_seen = true;
                position.imported = None;
                self.positions.push(position);
                return entries;
            }
            Event::ModelSelected {
                model,
                provider,
                thinking,
            } => {
                let current = selection(model, provider.as_deref(), thinking.as_deref());
                position.model = Some(record.id);
                let sdk_thinking_only = current_metadata
                    .is_some_and(|metadata| record.is_sdk_thinking_selection(metadata));
                let legacy_thinking_only = record
                    .parent
                    .and_then(|id| records.get(id as usize - 1))
                    .is_some_and(|parent| {
                        matches!(&parent.event, Event::SourceEntry { format, .. } if format == "pi-rs:thinking-selection")
                    });
                if sdk_thinking_only || legacy_thinking_only {
                    let entry = json!({"type":"thinking_level_change","thinkingLevel":current.2});
                    entries.push(with_identity(
                        entry,
                        &record.id.to_string(),
                        wire_id(parent.visible),
                        record,
                    ));
                    position.visible = Some(record.id);
                    self.positions.push(position);
                    return entries;
                }
                position.response_model = None;
                position.explicit_model_seen = true;
                let previous = parent
                    .model
                    .and_then(|id| match &records[id as usize - 1].event {
                        Event::ModelSelected {
                            model,
                            provider,
                            thinking,
                        } => Some(selection(model, provider.as_deref(), thinking.as_deref())),
                        Event::BranchModelSelected {
                            model, provider, ..
                        } => Some(selection(model, Some(provider), branch_thinking(id))),
                        Event::BranchSummary {
                            fallback_model: Some(model),
                            ..
                        } => Some(selection(
                            &model.model,
                            Some(&model.provider),
                            branch_thinking(id),
                        )),
                        _ => None,
                    });
                // A response may have been routed by a virtual selection. An
                // explicit native selection must override that selection even
                // when it names the same physical model as the response.
                let model_changed = !parent.explicit_model_seen
                    || parent.response_model.is_some()
                    || previous.is_none_or(|old| (old.0, old.1) != (current.0, current.1));
                let thinking_changed = previous.is_none_or(|old| old.2 != current.2);
                let model_entry =
                    || json!({"type":"model_change","provider":current.0,"modelId":current.1});
                if model_changed && thinking_changed {
                    let id = format!("{}-model", record.id);
                    entries.push(with_identity(
                        model_entry(),
                        &id,
                        wire_id(parent.visible),
                        record,
                    ));
                    let thinking =
                        json!({"type":"thinking_level_change","thinkingLevel":current.2});
                    entries.push(with_identity(
                        thinking,
                        &record.id.to_string(),
                        Some(id),
                        record,
                    ));
                    position.visible = Some(record.id);
                    self.positions.push(position);
                    return entries;
                }
                if model_changed {
                    Some(model_entry())
                } else if thinking_changed {
                    Some(json!({"type":"thinking_level_change","thinkingLevel":current.2}))
                } else {
                    None
                }
            }
            Event::Label { target, label } => {
                let target = if matches!(
                    records
                        .get(target.saturating_sub(1) as usize)
                        .map(|record| &record.event),
                    Some(Event::BranchSummary {
                        fallback_model: Some(_),
                        ..
                    })
                ) {
                    Some(format!("{target}-summary"))
                } else {
                    self.positions
                        .get(*target as usize)
                        .and_then(|target| target.visible)
                        .map(|id| id.to_string())
                };
                target.map(|target| {
                    let mut entry = json!({"type":"label","targetId":target});
                    if let Some(label) = label {
                        entry["label"] = json!(label);
                    }
                    entry
                })
            }
            Event::SessionInfo {
                name: Some(name), ..
            } => Some(json!({"type":"session_info","name":name})),
            Event::ContextEdited {
                target,
                replacement,
            } => Some(json!({
                "type":"context_edit","targetId":wire_id(self.positions.get(*target as usize).and_then(|target| target.visible)),
                "replacement":replacement.as_ref().map(|content| json!({"content":content}))
            })),
            Event::Compacted {
                summary,
                retain_from,
                system_prompt,
                ..
            } => {
                let first = retain_from
                    .and_then(|id| self.positions.get(id as usize)?.visible)
                    .unwrap_or(record.id);
                let mut entry = json!({
                    "type":"compaction","summary":summary,"firstKeptEntryId":first.to_string(),
                    "tokensBefore":compaction_tokens(records, record, metadata)
                });
                if let Some(system) = system_prompt {
                    let mut sections: Vec<Option<(String, Option<String>)>> = Vec::new();
                    let mut section_indices = HashMap::new();
                    for (name, value) in &system.sections {
                        match (section_indices.get(name).copied(), value) {
                            (Some(index), Some(value)) => {
                                sections[index] = Some((name.clone(), Some(value.clone())))
                            }
                            (Some(index), None) => {
                                sections[index] = None;
                                section_indices.remove(name);
                            }
                            (None, Some(value)) => {
                                section_indices.insert(name.clone(), sections.len());
                                sections.push(Some((name.clone(), Some(value.clone()))));
                            }
                            (None, None) => {}
                        }
                    }
                    let sections: Vec<_> = sections.into_iter().flatten().collect();
                    entry["systemMessage"] = super::messages::system_value(
                        record,
                        &system.content,
                        &sections,
                        &system.tools,
                        &[],
                    );
                }
                if let Some(metadata) = current_metadata {
                    if let Some(details) = metadata.get("details") {
                        entry["details"] = details.clone();
                    }
                    if metadata["fromExtension"] == true {
                        entry["fromHook"] = json!(true);
                    }
                }
                add_summary_usage(&mut entry, billing_records, record);
                Some(entry)
            }
            Event::BranchSummary {
                summary,
                from,
                extension_summary,
                read_files,
                modified_files,
                fallback_model,
                ..
            } => {
                let from = from.and_then(|id| self.positions.get(id as usize)?.visible);
                let mut entry = json!({
                    "type":"branch_summary","summary":summary,"fromId":wire_id(from),
                    "details":{"readFiles":read_files,"modifiedFiles":modified_files}
                });
                if let Some(extension) = extension_summary {
                    entry["fromHook"] = json!(true);
                    if let Some(details) = &extension.details {
                        entry["details"] = details.clone();
                    } else {
                        entry
                            .as_object_mut()
                            .expect("branch entry")
                            .remove("details");
                    }
                }
                add_summary_usage(&mut entry, billing_records, record);
                if let Some(model) = fallback_model {
                    let summary_id = format!("{}-summary", record.id);
                    let model_id = format!("{}-model", record.id);
                    entries.push(with_identity(
                        entry,
                        &summary_id,
                        wire_id(parent.visible),
                        record,
                    ));
                    entries.push(with_identity(json!({"type":"model_change","provider":model.provider,"modelId":model.model}), &model_id, Some(summary_id), record));
                    entries.push(with_identity(
                        json!({"type":"thinking_level_change","thinkingLevel":current_branch_thinking()}),
                        &record.id.to_string(),
                        Some(model_id),
                        record,
                    ));
                    position.visible = Some(record.id);
                    position.model = Some(record.id);
                    position.response_model = None;
                    position.explicit_model_seen = true;
                    position.imported = None;
                    self.positions.push(position);
                    return entries;
                }
                Some(entry)
            }
            Event::ExtensionStates { states } => Some(json!({
                "type":"custom","customType":"pi-rs:extension-states","data":states
            })),
            Event::CustomEntry { entry } => {
                let mut value = json!({"type":"custom", "customType":entry.custom_type});
                if let Some(data) = &entry.data {
                    value["data"] = data.clone();
                }
                Some(value)
            }
            Event::CustomMessage { message } | Event::CustomMessageDelivered { message, .. } => {
                let mut value = json!({"type":"custom_message", "customType":message.custom_type, "content":message.content, "display":message.display});
                if let Some(details) = &message.details {
                    value["details"] = details.clone();
                }
                Some(value)
            }
            _ => self
                .messages
                .raw_message(records, record, metadata)
                .map(|message| json!({"type":"message","message":message})),
        };
        if let Some(entry) = entry {
            entries.push(with_identity(
                entry,
                &record.id.to_string(),
                wire_id(parent.visible),
                record,
            ));
            position.visible = Some(record.id);
            if !matches!(record.event, Event::SourceEntry { .. }) {
                position.imported = None;
            }
        }
        self.positions.push(position);
        entries
    }
}

fn compaction_tokens(
    records: &[Record],
    record: &Record,
    metadata: Option<MetadataSource<'_>>,
) -> u64 {
    if let Event::Compacted {
        tokens_before: Some(tokens),
        ..
    } = &record.event
    {
        return *tokens;
    }
    if let Some(MetadataSource::Session(session)) = metadata {
        return super::messages::compaction_tokens(session, record);
    }
    Session::from_records(records[..record.id as usize].to_vec()).map_or(0, |session| {
        super::messages::compaction_tokens(&session, record)
    })
}

fn imported_conversion(records: &[Record], source: u64, record: &Record) -> bool {
    let source = &records[source as usize - 1];
    let Event::SourceEntry { entry, .. } = &source.event else {
        return false;
    };
    if record.timestamp != source.timestamp || record.run_id.is_some() {
        return false;
    }
    matches!(
        (entry["type"].as_str(), &record.event),
        (
            Some("message"),
            Event::User { .. }
                | Event::UserWithImages { .. }
                | Event::CustomMessage { .. }
                | Event::CustomMessageDelivered { .. }
                | Event::Assistant { .. }
                | Event::BranchSummary { .. }
                | Event::CompactionSummaryMessage { .. }
                | Event::ToolFinished { .. }
                | Event::ImportedUnattributedToolResult { .. }
                | Event::SystemCheckpoint { .. }
                | Event::BashExecution { .. }
        ) | (
            Some("custom_message"),
            Event::User { .. }
                | Event::UserWithImages { .. }
                | Event::CustomMessage { .. }
                | Event::CustomMessageDelivered { .. }
        ) | (
            Some("model_change" | "thinking_level_change"),
            Event::ModelSelected { .. }
        ) | (Some("session_info"), Event::SessionInfo { .. })
            | (Some("label"), Event::Label { .. })
            | (Some("context_edit"), Event::ContextEdited { .. })
            | (Some("compaction"), Event::Compacted { .. })
            | (Some("branch_summary"), Event::BranchSummary { .. })
            | (
                Some("custom"),
                Event::ExtensionStates { .. } | Event::CustomEntry { .. }
            )
    )
}

pub fn editable_record(session: &Session, id: u64) -> Result<u64> {
    let counts = session.validated_pi_conversion_counts()?;
    let Some(source) = session.records().get(id.saturating_sub(1) as usize) else {
        return Ok(id);
    };
    let Event::SourceEntry { format, .. } = &source.event else {
        return Ok(id);
    };
    if format != "pi" {
        return Ok(id);
    }
    let count = counts.get(&id).copied();
    Ok(session
        .records()
        .iter()
        .skip(id as usize)
        .take_while(|record| {
            !matches!(
                record.event,
                Event::SourceEntry { .. } | Event::Checkout { .. }
            ) && record.timestamp == source.timestamp
                && record.run_id.is_none()
                && count.is_none_or(|count| record.id - id <= count)
        })
        .find(|record| imported_conversion(session.records(), id, record))
        .map_or(id, |record| record.id))
}

pub fn changes(session: &Session, previous: usize) -> Result<Vec<Value>> {
    let records = session.records();
    let Some((prefix, appended)) = records.split_at_checked(previous) else {
        return Ok(Vec::new());
    };
    if appended.is_empty() {
        return Ok(Vec::new());
    }
    let mut cursor = Cursor::default();
    cursor.set_verified_counts(&session.validated_pi_conversion_counts()?);
    cursor.advance(prefix, Some(MetadataSource::Session(session)));
    Ok(appended
        .iter()
        .flat_map(|record| {
            cursor.append(
                records,
                record,
                Some(MetadataSource::Session(session)),
                None,
            )
        })
        .collect())
}

fn with_identity(mut entry: Value, id: &str, parent: Option<String>, record: &Record) -> Value {
    entry["id"] = json!(id);
    entry["parentId"] = json!(parent);
    entry["timestamp"] = json!(record.timestamp.as_deref().unwrap_or(UNKNOWN_TIMESTAMP));
    entry
}

fn wire_id(id: Option<u64>) -> Option<String> {
    id.map(|id| id.to_string())
}

fn selection<'a>(
    model: &'a str,
    provider: Option<&'a str>,
    thinking: Option<&'a str>,
) -> (&'a str, &'a str, &'a str) {
    (
        provider.unwrap_or("ollama"),
        model,
        thinking.unwrap_or("off"),
    )
}

pub fn add_summary_usage(entry: &mut Value, records: &[Record], record: &Record) {
    if let Some((usage, metadata)) = record.summary_usage(records) {
        let metadata = metadata.map(|details| details.metadata).unwrap_or_default();
        entry["usage"] = super::wire::usage_value(usage, &metadata);
    }
}
