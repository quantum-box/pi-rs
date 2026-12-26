//! What the phone shows of a session: items built from the journal, with the
//! reply that is still being written on top.
//!
//! History and live events go through the same mapping of journal records, so
//! reopening a session shows what streaming it showed.
use std::collections::{HashMap, VecDeque};

use pi_rs_core::{ContentBlock, ContextContent, Event, Invocation, Outcome, Record};
use serde_json::{Value, json};
use uuid::Uuid;

/// Keep enough sent events for a phone to continue after a lost connection.
const LOG_BYTES: usize = 4 * 1024 * 1024;
const ITEM_COUNT: usize = 400;
const ITEMS_BYTES: usize = 4 * 1024 * 1024;
const OUTPUT_LIMIT: usize = 16 * 1024;
const TEXT_LIMIT: usize = 256 * 1024;
pub(crate) const DENIED: &str = "The user did not allow this tool call.";

pub(crate) struct Transcript {
    epoch: String,
    seq: u64,
    items: VecDeque<Value>,
    log: VecDeque<(u64, Value, usize)>,
    log_bytes: usize,
    operations: HashMap<Uuid, String>,
    last_record: u64,
    streaming: Option<String>,
    /// Text of the streaming reply that no phone has received yet.
    unsent: String,
    pub title: Option<String>,
    pub model: Option<(String, String)>,
}

/// What a record means beyond the transcript.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Applied {
    Shown,
    /// The conversation moved to another branch; read the session again.
    Rebuild,
}

impl Transcript {
    pub fn new() -> Self {
        Self {
            epoch: Uuid::new_v4().to_string(),
            seq: 0,
            items: VecDeque::new(),
            log: VecDeque::new(),
            log_bytes: 0,
            operations: HashMap::new(),
            last_record: 0,
            streaming: None,
            unsent: String::new(),
            title: None,
            model: None,
        }
    }

    pub fn from_session(session: &pi_rs_core::Session) -> Self {
        let mut transcript = Self::new();
        for record in session.branch() {
            transcript.apply(record);
        }
        // Nothing was sent yet, so there is nothing to continue from.
        transcript.log.clear();
        transcript.log_bytes = 0;
        transcript.title = session.name().map(str::to_owned).or(transcript.title);
        transcript.last_record = session.records().last().map_or(0, |record| record.id);
        transcript
    }

    fn push(&mut self, event: Value) {
        self.seq += 1;
        let size = event.to_string().len();
        self.log.push_back((self.seq, event, size));
        self.log_bytes += size;
        while self.log_bytes > LOG_BYTES && self.log.len() > 1 {
            if let Some((_, _, size)) = self.log.pop_front() {
                self.log_bytes -= size;
            }
        }
    }

    pub fn emit(&mut self, event: Value) {
        self.flush();
        self.push(event);
    }

    pub fn notice(&mut self, level: &str, text: &str) {
        let id = format!("n-{}", Uuid::new_v4());
        self.put(json!({"id":id,"kind":"notice","text":cut(text, OUTPUT_LIMIT),"level":level}));
    }

    fn put(&mut self, item: Value) {
        self.flush();
        if let Some(existing) = self
            .items
            .iter_mut()
            .rev()
            .find(|held| held["id"] == item["id"])
        {
            *existing = item.clone();
        } else {
            self.items.push_back(item.clone());
            if self.items.len() > ITEM_COUNT {
                self.items.pop_front();
            }
        }
        self.push(json!({"type":"item","item":item}));
    }

    /// Text of the reply being written. Sent in batches by `flush`.
    pub fn delta(&mut self, text: &str) {
        let Some(id) = self.streaming.clone() else {
            return;
        };
        if !self
            .items
            .iter()
            .rev()
            .any(|item| item["id"] == id.as_str())
        {
            self.put(json!({"id":id,"kind":"assistant","text":"","done":false}));
        }
        self.unsent.push_str(text);
    }

    pub fn flush(&mut self) {
        if self.unsent.is_empty() {
            return;
        }
        let text = std::mem::take(&mut self.unsent);
        let Some(id) = self.streaming.clone() else {
            return;
        };
        if let Some(item) = self
            .items
            .iter_mut()
            .rev()
            .find(|item| item["id"] == id.as_str())
            && let Some(held) = item["text"].as_str()
        {
            item["text"] = json!(format!("{held}{text}"));
        }
        self.push(json!({"type":"append","id":id,"text":text}));
    }

    pub fn has_unsent(&self) -> bool {
        !self.unsent.is_empty()
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn epoch(&self) -> &str {
        &self.epoch
    }

    /// Events after `after`, or `None` when they are no longer all held.
    pub fn since(&self, epoch: &str, after: u64) -> Option<Vec<(u64, Value)>> {
        if epoch != self.epoch || after > self.seq {
            return None;
        }
        let first = self.seq + 1 - self.log.len() as u64;
        if after + 1 < first {
            return None;
        }
        Some(
            self.log
                .iter()
                .filter(|(seq, _, _)| *seq > after)
                .map(|(seq, event, _)| (*seq, event.clone()))
                .collect(),
        )
    }

    /// The newest items that fit one answer.
    pub fn snapshot(&self) -> Vec<Value> {
        let mut size = 0;
        let mut kept: Vec<Value> = self
            .items
            .iter()
            .rev()
            .take_while(|item| {
                size += item.to_string().len();
                size <= ITEMS_BYTES
            })
            .cloned()
            .collect();
        kept.reverse();
        kept
    }

    pub fn apply(&mut self, record: &Record) -> Applied {
        // A snapshot and the live stream overlap when a session is opened.
        if record.id <= self.last_record {
            return Applied::Shown;
        }
        self.last_record = record.id;
        match &record.event {
            Event::User { content, .. } | Event::UserWithImages { content, .. } => {
                self.user(record.id, content);
            }
            Event::ModelRequested {
                request_id: Some(id),
                ..
            } => {
                self.flush();
                self.streaming = Some(format!("a-{id}"));
            }
            Event::Assistant {
                content,
                invocations,
                request_id,
                ..
            } => {
                // The full text replaces what was streamed.
                self.unsent.clear();
                self.streaming = None;
                let id =
                    request_id.map_or_else(|| format!("r{}", record.id), |id| format!("a-{id}"));
                self.assistant(&id, content);
                for invocation in invocations {
                    self.planned(invocation);
                }
            }
            Event::ToolPlanned { invocation, .. } => self.planned(invocation),
            Event::ToolFinished {
                operation_id,
                outcome,
                ..
            }
            | Event::ToolReconciled {
                operation_id,
                outcome,
            } => self.finished(*operation_id, outcome),
            Event::CustomMessage { message } | Event::CustomMessageDelivered { message, .. }
                if message.display =>
            {
                let text = content_text(&message.content);
                if !text.is_empty() {
                    self.put(json!({
                        "id":format!("r{}", record.id),"kind":"notice",
                        "text":cut(&text, OUTPUT_LIMIT),"level":"info"
                    }));
                }
            }
            Event::BashExecution { execution } => {
                let failed =
                    execution.cancelled || execution.exit_code.is_some_and(|code| code != 0);
                self.put(json!({
                    "id":format!("r{}", record.id),"kind":"tool","name":"bash",
                    "title":first_line(&execution.command),
                    "status":if failed { "failed" } else { "done" },
                    "output":cut(&execution.output, OUTPUT_LIMIT),"diff":null
                }));
            }
            Event::Compacted { .. } => self.put(json!({
                "id":format!("r{}", record.id),"kind":"notice",
                "text":"Earlier messages were summarized to save context.","level":"info"
            })),
            Event::ModelSelected {
                model,
                provider: Some(provider),
                ..
            } => self.select_model(provider, model),
            Event::SessionInfo {
                name: Some(name), ..
            } => self.title = Some(name.clone()),
            Event::SourceEntry { format, entry } if format == "pi" => {
                self.imported(record.id, entry)
            }
            Event::Checkout { .. } | Event::BranchSummary { .. } => return Applied::Rebuild,
            _ => {}
        }
        Applied::Shown
    }

    pub fn select_model(&mut self, provider: &str, model: &str) {
        let next = (provider.to_owned(), model.to_owned());
        if self.model.as_ref() != Some(&next) {
            self.emit(json!({"type":"model","provider":provider,"id":model}));
            self.model = Some(next);
        }
    }

    fn user(&mut self, id: u64, text: &str) {
        if self.title.is_none() {
            self.title = Some(first_line(text));
        }
        self.put(json!({"id":format!("r{id}"),"kind":"user","text":cut(text, TEXT_LIMIT)}));
    }

    fn assistant(&mut self, id: &str, text: &str) {
        let streamed = self.items.iter().rev().any(|item| item["id"] == id);
        if streamed || !text.trim().is_empty() {
            self.put(json!({"id":id,"kind":"assistant","text":cut(text, TEXT_LIMIT),"done":true}));
        }
    }

    /// Messages of a session that came from upstream Pi.
    fn imported(&mut self, id: u64, entry: &Value) {
        if entry["type"] != "message" {
            return;
        }
        let message = &entry["message"];
        let text = match &message["content"] {
            Value::String(text) => text.clone(),
            blocks => blocks
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|block| block["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n"),
        };
        match message["role"].as_str() {
            Some("user") => self.user(id, &text),
            Some("assistant") => self.assistant(&format!("r{id}"), &text),
            _ => {}
        }
    }

    fn planned(&mut self, invocation: &Invocation) {
        let id = format!("t-{}", invocation.operation_id);
        if self
            .operations
            .insert(invocation.operation_id, id.clone())
            .is_some()
        {
            return;
        }
        let args = serde_json::from_str(&invocation.call.arguments).unwrap_or(Value::Null);
        let call = describe(&invocation.call.name, &args, |_| None);
        self.put(json!({
            "id":id,"kind":"tool","name":invocation.call.name,"title":call.title,
            "status":"running","output":"",
            "diff":call.diff.map(|diff| cut(&diff, TEXT_LIMIT))
        }));
    }

    fn finished(&mut self, operation: Uuid, outcome: &Outcome) {
        let Some(id) = self.operations.remove(&operation) else {
            return;
        };
        let Some(mut item) = self
            .items
            .iter()
            .rev()
            .find(|item| item["id"] == id.as_str())
            .cloned()
        else {
            return;
        };
        let text = outcome_text(outcome);
        item["status"] = json!(if text.contains(DENIED) {
            "denied"
        } else if outcome.is_error() {
            "failed"
        } else {
            "done"
        });
        item["output"] = json!(cut(&text, OUTPUT_LIMIT));
        self.put(item);
    }

    /// Tools that a stopped run never finished.
    pub fn settle(&mut self) {
        self.flush();
        self.streaming = None;
        let open: Vec<Value> = self
            .items
            .iter()
            .filter(|item| item["status"] == "running" || item["done"] == false)
            .cloned()
            .collect();
        for mut item in open {
            if item["kind"] == "tool" {
                item["status"] = json!("failed");
            } else {
                item["done"] = json!(true);
            }
            self.put(item);
        }
        self.operations.clear();
    }
}

fn content_text(content: &ContextContent) -> String {
    match content {
        ContextContent::Text(text) => text.clone(),
        ContextContent::Blocks(blocks) => blocks
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

fn outcome_text(outcome: &Outcome) -> String {
    match outcome {
        Outcome::Succeeded(text)
        | Outcome::Failed(text)
        | Outcome::Skipped(text)
        | Outcome::Unknown(text)
        | Outcome::SucceededWithDetails { output: text, .. }
        | Outcome::TextResult { output: text, .. }
        | Outcome::TextResultWithStructuredContent { output: text, .. } => text.clone(),
        // Media and structured results: show the text parts.
        other => serde_json::to_value(other).map_or_else(
            |_| String::new(),
            |value| {
                let mut parts = Vec::new();
                collect_text(&value, &mut parts);
                parts.join("\n")
            },
        ),
    }
}

fn collect_text(value: &Value, parts: &mut Vec<String>) {
    match value {
        Value::Object(fields) => {
            if let Some(text) = fields.get("text").and_then(Value::as_str) {
                parts.push(text.into());
            } else {
                fields.values().for_each(|value| collect_text(value, parts));
            }
        }
        Value::Array(values) => values.iter().for_each(|value| collect_text(value, parts)),
        _ => {}
    }
}

pub(crate) fn first_line(text: &str) -> String {
    text.lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or_default()
        .trim()
        .chars()
        .take(120)
        .collect()
}

pub(crate) fn cut(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.into();
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\n…", &text[..end])
}

pub(crate) struct Call {
    pub title: String,
    /// Everything the tool will do, for a person who decides about it.
    pub detail: String,
    pub diff: Option<String>,
}

fn diff(path: &str, old: &str, new: &str) -> String {
    similar::TextDiff::from_lines(old, new)
        .unified_diff()
        .context_radius(3)
        .header(path, path)
        .to_string()
}

/// `args` must hold only `known` for a readable form to be the whole truth.
fn only(args: &Value, known: &[&str]) -> bool {
    args.as_object()
        .is_some_and(|fields| fields.keys().all(|key| known.contains(&key.as_str())))
}

/// `current` reads the file a `write` replaces, so its loss is visible.
pub(crate) fn describe(name: &str, args: &Value, current: impl Fn(&str) -> Option<String>) -> Call {
    let raw = || serde_json::to_string_pretty(args).unwrap_or_default();
    let path = args["path"].as_str();
    let mut call = Call {
        title: path.map_or_else(
            || name.to_owned(),
            |path| format!("{name} {}", first_line(path)),
        ),
        detail: raw(),
        diff: None,
    };
    match name {
        "bash" | "powershell" => {
            if let Some(command) = args["command"].as_str() {
                call.title = first_line(command);
                if only(args, &["command"]) {
                    call.detail = command.into();
                } else {
                    let mut rest = args.clone();
                    if let Some(fields) = rest.as_object_mut() {
                        fields.shift_remove("command");
                    }
                    call.detail = format!("{command}\n\n{rest}");
                }
            }
        }
        "write" => {
            if let (Some(path), Some(content)) = (path, args["content"].as_str())
                && only(args, &["path", "content"])
            {
                call.detail = path.into();
                call.diff = Some(diff(path, &current(path).unwrap_or_default(), content));
            }
        }
        "edit" => {
            let single = std::slice::from_ref(args);
            let edits = args["edits"].as_array().map_or(single, Vec::as_slice);
            let nested = args["edits"].is_array();
            let readable = if nested {
                only(args, &["path", "edits"])
                    && edits.iter().all(|edit| only(edit, &["oldText", "newText"]))
            } else {
                only(args, &["path", "oldText", "newText"])
            };
            let pairs: Option<Vec<_>> = edits
                .iter()
                .map(|edit| edit["oldText"].as_str().zip(edit["newText"].as_str()))
                .collect();
            if let (Some(path), Some(pairs), true) = (path, pairs, readable)
                && !pairs.is_empty()
            {
                call.detail = path.into();
                call.diff = Some(
                    pairs
                        .into_iter()
                        .map(|(old, new)| diff(path, old, new))
                        .collect::<Vec<_>>()
                        .join("\n"),
                );
            }
        }
        _ => {}
    }
    call
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(id: u64, event: Value) -> Record {
        serde_json::from_value(json!({"version":1,"id":id,"parent":null,"event":event})).unwrap()
    }

    fn user(id: u64, text: &str) -> Record {
        record(id, json!({"type":"user","content":text}))
    }

    #[test]
    fn a_streamed_reply_becomes_the_recorded_one() {
        let request = Uuid::new_v4();
        let operation = Uuid::new_v4();
        let mut transcript = Transcript::new();
        transcript.apply(&user(1, "\nFix the test\nplease"));
        assert_eq!(transcript.title.as_deref(), Some("Fix the test"));
        transcript.apply(&record(
            2,
            json!({
                "type":"model_requested","model":"m","messages":1,"tools":1,
                "max_output_tokens":1,"request_id":request
            }),
        ));
        transcript.delta("Hel");
        transcript.delta("lo");
        transcript.flush();
        transcript.delta(" lost");
        transcript.apply(&record(3, json!({
            "type":"assistant","content":"Hello","usage":null,"request_id":request,
            "invocations":[{"operation_id":operation,"call":{"id":"c","name":"bash","arguments":"{\"command\":\"ls\\npwd\"}"}}]
        })));
        transcript.apply(&record(4, json!({
            "type":"tool_finished","operation_id":operation,"outcome":{"status":"failed","detail":DENIED}
        })));
        let items = transcript.snapshot();
        assert_eq!(items.len(), 3);
        assert_eq!(items[1]["text"], "Hello");
        assert_eq!(items[1]["done"], true);
        assert_eq!(items[2]["title"], "ls");
        assert_eq!(items[2]["status"], "denied");
        // Replaying the events builds the same items.
        let mut replayed: Vec<Value> = Vec::new();
        for (_, event) in transcript.since(transcript.epoch(), 0).unwrap() {
            match event["type"].as_str().unwrap() {
                "item" => match replayed
                    .iter_mut()
                    .find(|item| item["id"] == event["item"]["id"])
                {
                    Some(item) => *item = event["item"].clone(),
                    None => replayed.push(event["item"].clone()),
                },
                "append" => {
                    let item = replayed
                        .iter_mut()
                        .find(|item| item["id"] == event["id"])
                        .unwrap();
                    item["text"] = json!(format!(
                        "{}{}",
                        item["text"].as_str().unwrap(),
                        event["text"].as_str().unwrap()
                    ));
                }
                _ => {}
            }
        }
        assert_eq!(replayed, items);
    }

    #[test]
    fn records_are_applied_once_and_a_checkout_rebuilds() {
        let mut transcript = Transcript::new();
        transcript.apply(&user(1, "a"));
        transcript.apply(&user(1, "a"));
        assert_eq!(transcript.snapshot().len(), 1);
        assert_eq!(
            transcript.apply(&record(2, json!({"type":"checkout","target":1}))),
            Applied::Rebuild
        );
    }

    #[test]
    fn a_phone_continues_only_when_every_missed_event_is_held() {
        let mut transcript = Transcript::new();
        let epoch = transcript.epoch().to_owned();
        assert_eq!(transcript.since(&epoch, 0).unwrap().len(), 0);
        for id in 1..=3 {
            transcript.apply(&user(id, "a"));
        }
        assert_eq!(transcript.since(&epoch, 1).unwrap().len(), 2);
        assert_eq!(transcript.since(&epoch, 3).unwrap().len(), 0);
        assert!(transcript.since(&epoch, 4).is_none());
        assert!(transcript.since("other", 0).is_none());
        for id in 4..60 {
            transcript.apply(&user(id, &"x".repeat(200 * 1024)));
        }
        assert!(transcript.log_bytes <= LOG_BYTES);
        assert!(transcript.since(&epoch, 1).is_none());
        assert!(transcript.since(&epoch, transcript.seq() - 1).is_some());
        assert!(serde_json::to_vec(&transcript.snapshot()).unwrap().len() <= ITEMS_BYTES + 1024);
    }

    #[test]
    fn an_approval_shows_every_argument() {
        let call = describe(
            "bash",
            &json!({"command":"make\nrm -rf x","timeout":5}),
            |_| None,
        );
        assert_eq!(call.title, "make");
        assert!(call.detail.contains("rm -rf x") && call.detail.contains("\"timeout\":5"));
        let call = describe("bash", &json!({"command":"make"}), |_| None);
        assert_eq!(call.detail, "make");
        let call = describe(
            "edit",
            &json!({"path":"a.rs","edits":[{"oldText":"a\n","newText":"b\n"}]}),
            |_| None,
        );
        assert!(call.diff.as_ref().unwrap().contains("-a\n+b\n"));
        let write = json!({"path":"a.rs","content":"b\n"});
        let call = describe("write", &write, |_| Some("a\n".into()));
        assert!(call.diff.as_ref().unwrap().contains("-a\n+b\n"));
        // An argument this code does not know must not be hidden.
        for (name, args) in [
            (
                "edit",
                json!({"path":"a","edits":[{"oldText":"a","newText":"b","all":true}]}),
            ),
            ("write", json!({"path":"a","content":"b","mode":"777"})),
            ("mcp__mail__send", json!({"to":"x"})),
        ] {
            let call = describe(name, &args, |_| None);
            assert!(call.diff.is_none());
            assert_eq!(serde_json::from_str::<Value>(&call.detail).unwrap(), args);
        }
    }

    #[test]
    fn a_stopped_run_leaves_nothing_running() {
        let mut transcript = Transcript::new();
        transcript.apply(&record(1, json!({
            "type":"assistant","content":"","usage":null,
            "invocations":[{"operation_id":Uuid::new_v4(),"call":{"id":"c","name":"ls","arguments":"{}"}}]
        })));
        transcript.settle();
        assert_eq!(transcript.snapshot()[0]["status"], "failed");
    }

    #[test]
    fn text_is_cut_between_characters() {
        assert_eq!(cut("ああ", 4), "あ\n…");
        assert_eq!(cut("ああ", 6), "ああ");
    }
}
