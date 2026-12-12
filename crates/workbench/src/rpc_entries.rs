//! Pi session entries omit the native journal's execution bookkeeping.
use std::collections::{HashMap, HashSet};

use pi_rs::{Error, Event, Record, Result, Session};
use serde_json::{Value, json};

use super::rpc_messages::{MetadataSource, Projection};

const UNKNOWN_TIMESTAMP: &str = "1970-01-01T00:00:00.000Z";

pub(super) fn session_header(session: &Session, cwd: &std::path::Path) -> Value {
    json!({
        "type":"session", "version":3, "id":session.external_session_id(),
        "timestamp":session.records().first().and_then(|record| record.timestamp.as_deref()).unwrap_or(UNKNOWN_TIMESTAMP),
        "cwd":session.working_directory().map_or_else(|| cwd.to_string_lossy().into_owned(), str::to_owned)
    })
}

#[derive(Clone, Copy, Default)]
struct Position {
    visible: Option<u64>,
    imported: Option<u64>,
    model: Option<u64>,
    response_model: Option<u64>,
    explicit_model_seen: bool,
    nearest_completion: Option<u64>,
}

pub(super) struct Entries {
    values: Vec<Value>,
    native_codemode_results: HashSet<usize>,
    leaf: Option<String>,
    validation_error: Option<String>,
}

#[derive(serde::Serialize)]
pub(super) struct ModelUsageTotal {
    key: String,
    cost: f64,
    tokens: u64,
}

fn attributed_usage(entry: &Value) -> Option<(String, &Value)> {
    let (key, usage) = match entry["type"].as_str() {
        Some("usage") => (
            format!(
                "{}/{}",
                entry["provider"].as_str().unwrap_or_default(),
                entry["model"].as_str().unwrap_or_default()
            ),
            &entry["usage"],
        ),
        Some("message") if entry["message"]["role"] == "assistant" => {
            let message = &entry["message"];
            (
                format!(
                    "{}/{}",
                    message["provider"].as_str().unwrap_or_default(),
                    message["responseModel"]
                        .as_str()
                        .or_else(|| message["model"].as_str())
                        .unwrap_or_default()
                ),
                &message["usage"],
            )
        }
        Some("message") if entry["message"]["role"] == "toolResult" => {
            ("Tools/summaries".into(), &entry["message"]["usage"])
        }
        Some("compaction" | "branch_summary") => ("Tools/summaries".into(), &entry["usage"]),
        _ => return None,
    };
    usage.is_object().then_some((key, usage))
}

impl Entries {
    pub(super) fn usage_breakdown(&self, summary: &super::sessions::SessionSummary) -> Vec<ModelUsageTotal> {
        let mut indices = HashMap::new();
        let mut totals: Vec<ModelUsageTotal> = Vec::new();
        for (entry_index, entry) in self.values.iter().enumerate() {
            let Some((key, usage)) = attributed_usage(entry) else {
                continue;
            };
            let index = *indices.entry(key.clone()).or_insert_with(|| {
                totals.push(ModelUsageTotal {
                    key,
                    tokens: 0,
                    cost: 0.0,
                });
                totals.len() - 1
            });
            let total = &mut totals[index];
            let components = || {
                ["input", "output", "cacheRead", "cacheWrite"].into_iter().fold(0u64, |sum, field| {
                    sum.saturating_add(usage[field].as_u64().unwrap_or_default())
                })
            };
            let tokens = if self.native_codemode_results.contains(&entry_index) {
                usage["totalTokens"].as_u64().unwrap_or_else(components)
            } else {
                components()
            };
            total.tokens = total.tokens.saturating_add(tokens);
            let cost = usage["cost"]["total"].as_f64().or_else(|| {
                self.validation_error.is_none().then(|| pi_rs::pi_import::legacy_usage_cost(usage)).flatten()
            });
            total.cost += cost.unwrap_or_default();
        }
        let other_tokens = summary.total_tokens.saturating_sub(
            totals.iter().fold(0_u64, |sum, entry| sum.saturating_add(entry.tokens)),
        );
        let other_cost = summary.cost - totals.iter().map(|entry| entry.cost).sum::<f64>();
        // A billed attempt can be journaled without a corresponding Pi session entry.
        let other_cost = if other_cost > f64::EPSILON * summary.cost.abs().max(1.0) { other_cost } else { 0.0 };
        if other_tokens > 0 || other_cost > 0.0 {
            totals.push(ModelUsageTotal { key: "Other recorded usage".into(), cost: other_cost, tokens: other_tokens });
        }
        totals.retain(|total| total.cost > 0.0 || total.tokens > 0);
        totals.sort_by(|a, b| b.cost.total_cmp(&a.cost));
        totals
    }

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
        let mut cursor = Cursor::default();
        let counts = match session.validated_pi_conversion_counts() {
            Ok(counts) => counts,
            Err(error) => {
                return Self {
                    values: Vec::new(),
                    native_codemode_results: HashSet::new(),
                    leaf: None,
                    validation_error: Some(error.to_string()),
                };
            }
        };
        cursor.set_verified_counts(&counts);
        let mut values = Vec::new();
        let mut native_codemode_results = HashSet::new();
        for record in session.records() {
            for entry in cursor.append(
                session.records(),
                record,
                Some(MetadataSource::Session(session)),
                None,
            ) {
                if matches!(record.event, Event::ToolFinished { .. } | Event::ToolReconciled { .. })
                    && entry["message"]["toolName"] == "codemode"
                {
                    native_codemode_results.insert(values.len());
                }
                values.push(entry);
            }
        }
        Self {
            values,
            native_codemode_results,
            leaf: wire_id(cursor.positions[session.head() as usize].visible),
            validation_error: None,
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
        let by_id: HashMap<_, _> = self
            .values
            .iter()
            .map(|entry| (entry["id"].as_str().expect("entry has id"), entry))
            .collect();
        let mut branch = Vec::new();
        let mut id = self.leaf.as_deref();
        while let Some(entry) = id.and_then(|id| by_id.get(id)) {
            if entry["customType"] != "pi-rs:extension-states" {
                branch.push(*entry);
            }
            id = entry["parentId"].as_str();
        }
        let header = session_header(session, cwd);
        let mut body = serde_json::to_vec(&header)?;
        body.push(b'\n');
        if body.len() > limit {
            return Err(Error::Config("session share exceeds 128 MiB".into()));
        }
        let mut parent = Value::Null;
        for entry in branch.into_iter().rev() {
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
                if !by_id.contains_key(id.as_str()) {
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

pub(super) struct Cursor {
    positions: Vec<Position>,
    source_ids: HashMap<String, u64>,
    messages: Projection,
    conversion_counts: HashMap<u64, u64>,
    invalid: bool,
}

impl Default for Cursor {
    fn default() -> Self {
        Self {
            positions: vec![Position::default()],
            source_ids: HashMap::new(),
            messages: Projection::default(),
            conversion_counts: HashMap::new(),
            invalid: false,
        }
    }
}

impl Cursor {
    pub(super) fn set_verified_counts(&mut self, counts: &std::collections::BTreeMap<u64, u64>) {
        self.conversion_counts = counts.iter().map(|(id, count)| (*id, *count)).collect();
        self.invalid = false;
    }
    pub(super) fn set_verified_count(&mut self, id: u64, count: u64) {
        self.conversion_counts.insert(id, count);
        self.invalid = false;
    }
    pub(super) fn invalidate(&mut self) {
        self.invalid = true;
    }
    pub(super) fn is_invalid(&self) -> bool {
        self.invalid
    }
    pub(super) fn processed(&self) -> usize {
        self.positions.len() - 1
    }
    pub(super) fn advance(&mut self, records: &[Record], metadata: Option<MetadataSource<'_>>) {
        if self.invalid {
            return;
        }
        for record in records.iter().skip(self.positions.len() - 1) {
            self.append(records, record, metadata, None);
        }
    }

    pub(super) fn appended(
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

    pub(super) fn committed_in_session(
        &mut self,
        session: &Session,
        record: &Record,
    ) -> Vec<Value> {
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
        self.messages.record(record);
        let parent = record
            .parent
            .map_or_else(Position::default, |id| self.positions[id as usize]);
        let mut position = parent;
        position.nearest_completion = pi_rs::nearest_completion_before(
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
            Event::SourceEntry { .. } => pi_rs::superseded_turn_partial_with_completion(
                records,
                record,
                position.nearest_completion,
            )
            .and_then(|target| self.positions[target as usize].visible)
            .map(|target| {
                json!({"type":"context_edit","targetId":target.to_string(),"replacement":null,
                    (pi_rs::pi_import::SUPERSEDED_PARTIAL_FIELD):true})
            }),
            Event::ModelFinished { .. }
                if pi_rs::turn_partial_failure(records, record).is_some() =>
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
                    "usage":super::rpc_events::usage_value(*usage, metadata)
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
                    entry["systemMessage"] = super::rpc_messages::system_value(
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
                add_summary_usage(&mut entry, records, record);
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
                add_summary_usage(&mut entry, records, record);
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
        return super::rpc_messages::compaction_tokens(session, record);
    }
    Session::from_records(records[..record.id as usize].to_vec()).map_or(0, |session| {
        super::rpc_messages::compaction_tokens(&session, record)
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

pub(super) fn editable_record(session: &Session, id: u64) -> Result<u64> {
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

pub(super) fn changes(session: &Session, previous: usize) -> Result<Vec<Value>> {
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

pub(super) fn add_summary_usage(entry: &mut Value, records: &[Record], record: &Record) {
    if let Some((usage, metadata)) = record.summary_usage(records) {
        let metadata = metadata.map(|details| details.metadata).unwrap_or_default();
        entry["usage"] = super::rpc_events::usage_value(usage, &metadata);
    }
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
        let breakdown = Entries::new(&session).usage_breakdown(&summary);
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
            native_codemode_results: HashSet::new(),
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
                native_codemode_results: HashSet::new(),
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
            native_codemode_results: HashSet::new(),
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
            native_codemode_results: HashSet::new(),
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
