//! Browser host for the pi-rs agent. See the browser SDK documentation for its gateway protocol.
#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]
use futures_util::{StreamExt, stream};
use js_sys::{Array, Function, JsString, Object, Reflect};
use pi_rs_browser_fetch::browser::BrowserFetch;
use pi_rs_core::{
    AgentSession, BranchSummaryOptions, Error, Event, Extension, ForkPosition, ImageContent,
    Limits, Model, ModelEvent, ModelRequest, ModelStream, Outcome, Record, Session, SessionBuilder,
    SessionControl, SessionStore, Tool, ToolContext, ToolSpec, TreeNavigationOptions,
};
use serde::Serialize;
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    sync::Arc,
};
use tokio::sync::mpsc;
use wasm_bindgen::{JsCast, prelude::*};
use wasm_bindgen_futures::{JsFuture, future_to_promise, spawn_local};

mod events;
mod gateway_protocol;
mod host_tools;

// Web Locks holds an exclusive session owner across tabs and releases it on close.
#[wasm_bindgen(inline_js = r#"
export async function piAcquireSessionLock(name) {
  if (!navigator.locks) throw new Error('Web Locks unavailable');
  let signal;
  const acquired = new Promise(resolve => { signal = resolve; });
  let release;
  const finished = navigator.locks.request(name, { ifAvailable: true }, async lock => {
    if (!lock) { signal(false); return; }
    const held = new Promise(resolve => { release = resolve; });
    signal(true);
    await held;
  }).catch(() => signal(false));
  if (!await acquired) throw new Error('session already open');
  return () => { release(); return finished; };
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = piAcquireSessionLock, catch)]
    fn acquire_lock(name: &str) -> Result<js_sys::Promise, JsValue>;
}

fn js_error(message: &str) -> JsValue {
    js_sys::Error::new(message).into()
}
fn js_core_error(error: Error) -> JsValue {
    js_error(&error.to_string())
}
fn storage_key(key: &str) -> Result<String, JsValue> {
    if key.is_empty() || key.len() > 256 {
        return Err(js_error("invalid session key"));
    }
    Ok(format!("pi-rs:session:{key}"))
}
async fn lock_session(storage_key: &str) -> Result<Function, JsValue> {
    JsFuture::from(acquire_lock(storage_key)?)
        .await?
        .dyn_into()
        .map_err(|_| js_error("session lock failed"))
}
async fn release_session_lock(release: &Function) -> Result<JsValue, JsValue> {
    let value = release.call0(&JsValue::UNDEFINED)?;
    JsFuture::from(js_sys::Promise::resolve(&value)).await
}
fn storage() -> pi_rs_core::Result<web_sys::Storage> {
    web_sys::window()
        .and_then(|window| window.local_storage().ok().flatten())
        .ok_or_else(|| Error::Session("browser storage unavailable".into()))
}
fn stored_session(store: &web_sys::Storage, key: &str) -> pi_rs_core::Result<Option<String>> {
    store
        .get_item(key)
        .map_err(|_| Error::Session("browser storage read failed".into()))
}
fn write_session(
    store: &web_sys::Storage,
    key: &str,
    records: &[Record],
) -> pi_rs_core::Result<()> {
    let data = serde_json::to_string(records)?;
    store
        .set_item(key, &data)
        .map_err(|_| Error::Session("browser storage write failed".into()))
}
struct LocalStore {
    key: String,
    records: Vec<Record>,
}
impl SessionStore for LocalStore {
    fn load(&mut self) -> pi_rs_core::Result<Vec<Record>> {
        let value = stored_session(&storage()?, &self.key)?;
        self.records = match value {
            Some(data) => serde_json::from_str(&data)?,
            None => Vec::new(),
        };
        Ok(self.records.clone())
    }
    fn append(&mut self, record: &Record) -> pi_rs_core::Result<()> {
        let mut next = self.records.clone();
        next.push(record.clone());
        write_session(&storage()?, &self.key, &next)?;
        self.records = next;
        Ok(())
    }
}

struct BrowserTools;
impl Extension for BrowserTools {
    fn id(&self) -> &str {
        "browser-demo"
    }
    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(AddTool)]
    }
}
struct AddTool;
#[async_trait::async_trait]
impl Tool for AddTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "add_numbers".into(),
            description: "Add two numbers together".into(),
            parameters: serde_json::json!({"type":"object","properties":{"a":{"type":"number"},"b":{"type":"number"}},"required":["a","b"]}),
        }
    }
    async fn invoke(&self, arguments: serde_json::Value, _: ToolContext) -> Outcome {
        match (arguments["a"].as_f64(), arguments["b"].as_f64()) {
            (Some(a), Some(b)) => Outcome::Succeeded((a + b).to_string()),
            _ => Outcome::Failed("expected numeric arguments".into()),
        }
    }
}

struct Gateway {
    endpoint: String,
    bearer: String,
    fetch: Option<Function>,
}
#[async_trait::async_trait]
impl Model for Gateway {
    async fn stream(&self, request: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        let body = serde_json::to_string(&request)?;
        let endpoint = self.endpoint.clone();
        let bearer = self.bearer.clone();
        let fetch_impl = self.fetch.clone();
        let (tx, rx) = mpsc::channel::<pi_rs_core::Result<ModelEvent>>(8);
        spawn_local(async move {
            let headers = Object::new();
            if Reflect::set(
                &headers,
                &JsValue::from_str("content-type"),
                &JsValue::from_str("application/json"),
            )
            .is_err()
                || (!bearer.is_empty()
                    && Reflect::set(
                        &headers,
                        &JsValue::from_str("authorization"),
                        &JsValue::from_str(&format!("Bearer {bearer}")),
                    )
                    .is_err())
            {
                let _ = tx
                    .send(Err(Error::Model("invalid gateway headers".into())))
                    .await;
                return;
            }
            let fetch = match BrowserFetch::new(&endpoint, &body, &headers) {
                Ok(fetch) => fetch,
                Err(_) => {
                    let _ = tx
                        .send(Err(Error::Model("invalid gateway request".into())))
                        .await;
                    return;
                }
            };
            let work = async {
                match &fetch_impl {
                    Some(fetch_impl) => fetch.open_with_fetch(fetch_impl).await,
                    None => fetch.open().await,
                }
                .map_err(|_| Error::Model("gateway request failed".into()))?;
                gateway_protocol::read_response(&fetch, &tx).await
            };
            let result = tokio::select! { result = work => result, _ = tx.closed() => { fetch.cancel(); return; } };
            match result {
                Ok(complete) => {
                    let _ = tx.send(Ok(complete)).await;
                }
                Err(error) => {
                    let _ = tx.send(Err(error)).await;
                }
            }
        });
        Ok(stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })
        .boxed())
    }
}

#[wasm_bindgen(typescript_custom_section)]
const IMAGE_TYPES: &str = r#"
export interface BrowserImage {
    type?: 'image';
    mimeType: string;
    data: string;
}
"#;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(typescript_type = "readonly BrowserImage[]")]
    pub type BrowserImages;
}

fn parse_images(images: &BrowserImages) -> Result<Vec<ImageContent>, JsValue> {
    // The Fetch request has an 8 MiB limit. Check a lower bound before
    // copying strings out of JavaScript. The agent checks the exact event size.
    const MAX_BYTES: u32 = 8 * 1024 * 1024;
    const IMAGE_OBJECT_BYTES: u32 = r#"{"data":"","mimeType":""}"#.len() as u32;

    let invalid = || js_error("invalid image attachments");
    let value: &JsValue = images.as_ref();
    let array: &Array = value.dyn_ref().ok_or_else(invalid)?;
    let data_key = JsValue::from_str("data");
    let mime_type_key = JsValue::from_str("mimeType");
    let read_string = |value: &JsValue, key: &JsValue| {
        Reflect::get(value, key)
            .and_then(|value| value.dyn_into::<JsString>())
            .map_err(|_| invalid())
    };
    let mut attachments = Vec::new();
    let mut bytes = 0_u32;
    for index in 0..array.length() {
        let image = Reflect::get_u32(array, index).map_err(|_| invalid())?;
        let data = read_string(&image, &data_key)?;
        let mime_type = read_string(&image, &mime_type_key)?;
        bytes = bytes
            .saturating_add(IMAGE_OBJECT_BYTES)
            .saturating_add(data.length())
            .saturating_add(mime_type.length());
        if bytes > MAX_BYTES {
            return Err(js_error("image attachments exceed size limit"));
        }
        attachments.push((data, mime_type));
    }
    Ok(attachments
        .into_iter()
        .map(|(data, mime_type)| ImageContent {
            data: data.into(),
            mime_type: mime_type.into(),
        })
        .collect())
}

struct Prompt {
    text: String,
    images: Vec<ImageContent>,
}

#[wasm_bindgen]
pub struct BrowserSession {
    inner: Rc<SessionInner>,
}
struct SessionInner {
    session: RefCell<Option<AgentSession>>,
    control: SessionControl,
    release: Function,
    release_promise: RefCell<Option<js_sys::Promise>>,
    close_promise: RefCell<Option<js_sys::Promise>>,
    disposed: Cell<bool>,
    cancel_sequence: Cell<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionTree<'a> {
    head_id: String,
    entries: Vec<TreeEntry<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TreeEntry<'a> {
    id: String,
    parent_id: Option<String>,
    timestamp: Option<&'a str>,
    event: &'a Event,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    label_timestamp: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TreeSummaryResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    editor_text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary_entry_id: Option<String>,
}

enum ToolRegistration {
    None,
    Demo,
    Host(host_tools::HostTools),
}

enum SessionOperation {
    Prompt(String),
    PromptWithImages(Prompt),
    Resume,
    NavigateTree(u64),
    SummarizeTree {
        entry_id: u64,
        instructions: Option<String>,
        replace_instructions: bool,
    },
    SetLabel {
        entry_id: u64,
        label: Option<String>,
    },
    Fork {
        entry_id: u64,
        destination_key: String,
        position: ForkPosition,
    },
}

#[wasm_bindgen]
impl BrowserSession {
    /// Opens a persisted session. `key` identifies it within this origin.
    pub async fn open(
        key: String,
        endpoint: String,
        model: String,
        bearer: String,
        timeout_ms: u32,
    ) -> Result<BrowserSession, JsValue> {
        Self::open_inner(
            key,
            endpoint,
            model,
            bearer,
            timeout_ms,
            ToolRegistration::None,
            None,
        )
        .await
    }
    /// Opens a persisted session using a Fetch implementation scoped to this session.
    pub async fn open_with_fetch(
        key: String,
        endpoint: String,
        model: String,
        bearer: String,
        timeout_ms: u32,
        fetch: Function,
    ) -> Result<BrowserSession, JsValue> {
        Self::open_inner(
            key,
            endpoint,
            model,
            bearer,
            timeout_ms,
            ToolRegistration::None,
            Some(fetch),
        )
        .await
    }
    /// Opens a session with explicitly registered tool callbacks from the browser host.
    pub async fn open_with_tools(
        key: String,
        endpoint: String,
        model: String,
        bearer: String,
        timeout_ms: u32,
        tools: host_tools::BrowserToolList,
        fetch: Option<Function>,
    ) -> Result<BrowserSession, JsValue> {
        let tools = host_tools::HostTools::parse(&tools)
            .ok_or_else(host_tools::HostTools::registration_error)?;
        Self::open_inner(
            key,
            endpoint,
            model,
            bearer,
            timeout_ms,
            ToolRegistration::Host(tools),
            fetch,
        )
        .await
    }
    /// Opens a demonstration session with a built-in, side-effect-free addition tool.
    pub async fn open_demo(
        key: String,
        endpoint: String,
        model: String,
        bearer: String,
        timeout_ms: u32,
    ) -> Result<BrowserSession, JsValue> {
        Self::open_inner(
            key,
            endpoint,
            model,
            bearer,
            timeout_ms,
            ToolRegistration::Demo,
            None,
        )
        .await
    }
    /// Opens a demonstration session using a Fetch implementation scoped to this session.
    pub async fn open_demo_with_fetch(
        key: String,
        endpoint: String,
        model: String,
        bearer: String,
        timeout_ms: u32,
        fetch: Function,
    ) -> Result<BrowserSession, JsValue> {
        Self::open_inner(
            key,
            endpoint,
            model,
            bearer,
            timeout_ms,
            ToolRegistration::Demo,
            Some(fetch),
        )
        .await
    }
    pub fn prompt(&self, input: String) -> js_sys::Promise {
        self.run_operation(SessionOperation::Prompt(input))
    }
    /// Submit text and base64 image attachments as one user message.
    pub fn prompt_with_images(&self, text: String, images: &BrowserImages) -> js_sys::Promise {
        match parse_images(images) {
            Ok(images) => {
                self.run_operation(SessionOperation::PromptWithImages(Prompt { text, images }))
            }
            Err(error) => js_sys::Promise::reject(&error),
        }
    }
    /// Resume a previously interrupted or settled session without adding input.
    pub fn resume(&self) -> js_sys::Promise {
        self.run_operation(SessionOperation::Resume)
    }
    pub fn cancel(&self) {
        self.inner
            .cancel_sequence
            .set(self.inner.cancel_sequence.get().wrapping_add(1));
        self.inner.control.abort();
    }
    /// Record an authoritative outcome for an uncertain host tool dispatch.
    pub fn reconcile_tool(
        &self,
        operation_id: JsString,
        succeeded: bool,
        evidence: JsString,
    ) -> Result<(), JsValue> {
        let operation_id = host_tools::copy_string(operation_id, &mut 36)
            .and_then(|id| id.parse().ok())
            .ok_or_else(|| js_error("invalid tool operation ID"))?;
        let evidence = host_tools::copy_string(evidence, &mut (16 * 1024))
            .filter(|text| !text.trim().is_empty())
            .ok_or_else(|| {
                js_error("reconciliation requires authoritative evidence of at most 16 KiB")
            })?;
        let mut slot = self.inner.session.borrow_mut();
        let session = slot
            .as_mut()
            .ok_or_else(|| js_error("session busy or closed"))?;
        let host_operation = session
            .journal()
            .map_err(js_core_error)?
            .operations()
            .iter()
            .any(|(invocation, _)| {
                invocation.operation_id == operation_id
                    && session
                        .registered_tool(&invocation.call.name)
                        .is_some_and(|tool| tool.extension_id == host_tools::EXTENSION_ID)
            });
        if !host_operation {
            return Err(js_error(
                "no matching browser host tool operation on the active branch",
            ));
        }
        let outcome = if succeeded {
            Outcome::Succeeded(evidence)
        } else {
            Outcome::Failed(evidence)
        };
        session
            .reconcile_tool(operation_id, outcome)
            .map_err(js_core_error)
    }

    /// Close an idle session and wait for its cross-tab lock to be released.
    pub fn close(&self) -> js_sys::Promise {
        if let Some(promise) = self.inner.close_promise.borrow().clone() {
            return promise;
        }
        let inner = self.inner.clone();
        let promise = future_to_promise(async move {
            let session = inner.session.borrow_mut().take();
            let Some(mut session) = session else {
                *inner.close_promise.borrow_mut() = None;
                return Err(js_error("session busy or closed"));
            };
            let close_result = session.close().await.map_err(|e| js_error(&e.to_string()));
            drop(session);
            let value = inner.release.call0(&JsValue::UNDEFINED)?;
            let released = js_sys::Promise::resolve(&value);
            *inner.release_promise.borrow_mut() = Some(released.clone());
            JsFuture::from(released).await?;
            close_result?;
            Ok(JsValue::UNDEFINED)
        });
        *self.inner.close_promise.borrow_mut() = Some(promise.clone());
        promise
    }
    /// Listen for future presentation events. Call the returned function to unsubscribe.
    pub fn subscribe(&self, listener: &events::BrowserEventListener) -> Result<Function, JsValue> {
        let slot = self.inner.session.borrow();
        let session = slot
            .as_ref()
            .ok_or_else(|| js_error("session busy or closed"))?;
        let listener: &Function = listener.unchecked_ref();
        Ok(events::subscribe(session, listener.clone()))
    }

    pub fn messages(&self) -> Result<String, JsValue> {
        let slot = self.inner.session.borrow();
        let session = slot.as_ref().ok_or_else(|| js_error("session busy"))?;
        let messages = session.messages().map_err(|e| js_error(&e.to_string()))?;
        serde_json::to_string(&messages).map_err(|_| js_error("message serialization failed"))
    }

    /// Export the selected committed branch as Pi session JSONL.
    pub fn export_branch_jsonl(&self) -> Result<String, JsValue> {
        let slot = self.inner.session.borrow();
        let session = slot
            .as_ref()
            .ok_or_else(|| js_error("session busy or closed"))?;
        session.export_branch_jsonl().map_err(js_core_error)
    }

    /// Serialize the committed session tree, including inactive branches.
    pub fn tree(&self) -> Result<String, JsValue> {
        let slot = self.inner.session.borrow();
        let session = slot
            .as_ref()
            .ok_or_else(|| js_error("session busy or closed"))?;
        let journal = session.journal().map_err(|e| js_error(&e.to_string()))?;
        let labels = journal.labels();
        let label_timestamps = journal.label_timestamps();
        let tree = SessionTree {
            head_id: journal.head().to_string(),
            entries: journal
                .records()
                .iter()
                .filter(|record| !matches!(record.event, Event::Checkout { .. }))
                .map(|record| TreeEntry {
                    id: record.id.to_string(),
                    parent_id: record.parent.map(|id| id.to_string()),
                    timestamp: record.timestamp.as_deref(),
                    event: &record.event,
                    label: labels.get(&record.id).map(String::as_str),
                    label_timestamp: label_timestamps.get(&record.id).map(String::as_str),
                })
                .collect(),
        };
        serde_json::to_string(&tree).map_err(|_| js_error("tree serialization failed"))
    }

    /// Switch branches within this session, resolving to draft text or undefined.
    pub fn navigate_tree(&self, entry_id: String) -> js_sys::Promise {
        let Ok(entry_id) = entry_id.parse() else {
            return js_sys::Promise::reject(&js_error("invalid tree entry ID"));
        };
        self.run_operation(SessionOperation::NavigateTree(entry_id))
    }

    /// Switch branches after asking the current model to summarize the abandoned path.
    #[wasm_bindgen(
        unchecked_return_type = "Promise<{ editorText?: string; summaryEntryId?: string }>"
    )]
    pub fn navigate_tree_with_summary(
        &self,
        entry_id: String,
        instructions: Option<String>,
        replace_instructions: Option<bool>,
    ) -> js_sys::Promise {
        let Ok(entry_id) = entry_id.parse() else {
            return js_sys::Promise::reject(&js_error("invalid tree entry ID"));
        };
        self.run_operation(SessionOperation::SummarizeTree {
            entry_id,
            instructions,
            replace_instructions: replace_instructions.unwrap_or_default(),
        })
    }

    /// Set a visible entry's bookmark. An omitted or empty label clears it.
    #[wasm_bindgen(unchecked_return_type = "Promise<void>")]
    pub fn set_label(&self, entry_id: String, label: Option<String>) -> js_sys::Promise {
        let Ok(entry_id) = entry_id.parse() else {
            return js_sys::Promise::reject(&js_error("invalid label target"));
        };
        self.run_operation(SessionOperation::SetLabel { entry_id, label })
    }

    /// Save one branch under a new key, resolving to draft text or undefined.
    pub fn fork(
        &self,
        entry_id: String,
        destination_key: String,
        position: Option<String>,
    ) -> js_sys::Promise {
        let Ok(entry_id) = entry_id.parse() else {
            return js_sys::Promise::reject(&js_error("invalid fork entry ID"));
        };
        let position = match position.as_deref() {
            None | Some("before") => ForkPosition::Before,
            Some("at") => ForkPosition::At,
            Some(_) => return js_sys::Promise::reject(&js_error("invalid fork position")),
        };
        let destination_key = match storage_key(&destination_key) {
            Ok(key) => key,
            Err(error) => return js_sys::Promise::reject(&error),
        };
        self.run_operation(SessionOperation::Fork {
            entry_id,
            destination_key,
            position,
        })
    }
}
impl BrowserSession {
    async fn open_inner(
        key: String,
        endpoint: String,
        model: String,
        bearer: String,
        timeout_ms: u32,
        tools: ToolRegistration,
        fetch: Option<Function>,
    ) -> Result<BrowserSession, JsValue> {
        let storage_key = storage_key(&key)?;
        let release = lock_session(&storage_key).await?;
        let result = (|| {
            let mut limits = Limits::default();
            if timeout_ms != 0 {
                limits.model_timeout = std::time::Duration::from_millis(timeout_ms.into());
            }
            let mut builder = SessionBuilder::new(
                Arc::new(Gateway {
                    endpoint,
                    bearer,
                    fetch,
                }),
                model,
            )
            .limits(limits);
            builder = match tools {
                ToolRegistration::None => builder,
                ToolRegistration::Demo => builder
                    .system_prompt("You are a browser demo assistant. The only available tool adds two numbers. You cannot access files, a shell, or the network.")
                    .extension(Arc::new(BrowserTools))
                    .map_err(js_core_error)?,
                ToolRegistration::Host(tools) => builder
                    .extension(Arc::new(tools))
                    .map_err(|_| host_tools::HostTools::registration_error())?,
            };
            let journal = Session::with_store(LocalStore {
                key: storage_key,
                records: Vec::new(),
            })
            .map_err(js_core_error)?;
            let session = builder
                .build(journal)
                .map_err(|e| js_error(&e.to_string()))?;
            let control = session.controls();
            Ok(Self {
                inner: Rc::new(SessionInner {
                    session: RefCell::new(Some(session)),
                    control,
                    release: release.clone(),
                    release_promise: RefCell::new(None),
                    close_promise: RefCell::new(None),
                    disposed: Cell::new(false),
                    cancel_sequence: Cell::new(0),
                }),
            })
        })();
        if result.is_err() {
            let _ = release_session_lock(&release).await;
        }
        result
    }
}
impl BrowserSession {
    fn run_operation(&self, operation: SessionOperation) -> js_sys::Promise {
        let inner = self.inner.clone();
        let sequence = inner.cancel_sequence.get();
        future_to_promise(async move {
            inner.ensure_current(sequence)?;
            let mut session = inner
                .session
                .borrow_mut()
                .take()
                .ok_or_else(|| js_error("session busy or closed"))?;
            let result = match operation {
                SessionOperation::Prompt(input) => session
                    .prompt(input)
                    .await
                    .map(JsValue::from)
                    .map_err(js_core_error),
                SessionOperation::PromptWithImages(Prompt { text, images })
                    if images.is_empty() =>
                {
                    session
                        .prompt(text)
                        .await
                        .map(JsValue::from)
                        .map_err(js_core_error)
                }
                SessionOperation::PromptWithImages(Prompt { text, images }) => session
                    .prompt_with_images(text, images)
                    .await
                    .map(JsValue::from)
                    .map_err(js_core_error),
                SessionOperation::Resume => session
                    .resume()
                    .await
                    .map(JsValue::from)
                    .map_err(js_core_error),
                SessionOperation::NavigateTree(entry_id) => session
                    .navigate_tree(entry_id, Default::default())
                    .await
                    .map(|result| result.editor_text.map_or(JsValue::UNDEFINED, JsValue::from))
                    .map_err(js_core_error),
                SessionOperation::SummarizeTree {
                    entry_id,
                    instructions,
                    replace_instructions,
                } => {
                    summarize_tree(
                        &mut session,
                        entry_id,
                        instructions.as_deref(),
                        replace_instructions,
                    )
                    .await
                }
                SessionOperation::SetLabel { entry_id, label } => {
                    set_tree_label(&mut session, entry_id, label)
                        .map(|()| JsValue::UNDEFINED)
                        .map_err(js_core_error)
                }
                SessionOperation::Fork {
                    entry_id,
                    destination_key,
                    position,
                } => {
                    inner
                        .fork(&mut session, entry_id, &destination_key, position, sequence)
                        .await
                }
            };
            *inner.session.borrow_mut() = Some(session);
            result
        })
    }
}

async fn summarize_tree(
    session: &mut AgentSession,
    entry_id: u64,
    instructions: Option<&str>,
    replace_instructions: bool,
) -> Result<JsValue, JsValue> {
    const PI_BRANCH_SUMMARY_RESERVE_TOKENS: u64 = 16_384;
    let options = TreeNavigationOptions {
        summary: Some(BranchSummaryOptions {
            instructions,
            reserve_tokens: PI_BRANCH_SUMMARY_RESERVE_TOKENS,
        }),
        replace_instructions,
        ..Default::default()
    };
    let result = session
        .navigate_tree(entry_id, options)
        .await
        .map_err(js_core_error)?;
    let data = serde_json::to_string(&TreeSummaryResult {
        editor_text: result.editor_text,
        summary_entry_id: result.summary_entry.map(|record| record.id.to_string()),
    })
    .map_err(|_| js_error("tree summary result serialization failed"))?;
    js_sys::JSON::parse(&data)
}

fn set_tree_label(
    session: &mut AgentSession,
    entry_id: u64,
    label: Option<String>,
) -> pi_rs_core::Result<()> {
    if !session
        .journal()?
        .records()
        .iter()
        .any(|record| record.id == entry_id && !matches!(record.event, Event::Checkout { .. }))
    {
        return Err(Error::Session("invalid label target".into()));
    }
    session.set_label(entry_id, label)
}

impl SessionInner {
    fn ensure_current(&self, sequence: u64) -> Result<(), JsValue> {
        if self.disposed.get() || self.cancel_sequence.get() != sequence {
            return Err(js_error("session cancelled"));
        }
        Ok(())
    }

    async fn fork(
        &self,
        session: &mut AgentSession,
        entry_id: u64,
        destination_key: &str,
        position: ForkPosition,
        sequence: u64,
    ) -> Result<JsValue, JsValue> {
        let draft = {
            let journal = session.journal().map_err(js_core_error)?;
            let entry = journal
                .records()
                .iter()
                .find(|record| {
                    record.id == entry_id && !matches!(record.event, Event::Checkout { .. })
                })
                .ok_or_else(|| js_error("invalid fork entry ID"))?;
            match (position, &entry.event) {
                (
                    ForkPosition::Before,
                    Event::User { content, .. } | Event::UserWithImages { content, .. },
                ) => JsValue::from(content.as_str()),
                (ForkPosition::Before, _) => {
                    return Err(js_error("fork before requires a user entry"));
                }
                (ForkPosition::At, _) => JsValue::UNDEFINED,
            }
        };
        let release = lock_session(destination_key).await?;
        let result = async {
            self.ensure_current(sequence)?;
            let store = storage().map_err(js_core_error)?;
            if stored_session(&store, destination_key)
                .map_err(js_core_error)?
                .is_some()
            {
                return Err(js_error("fork destination already exists"));
            }
            let fork = session
                .fork_with_hooks(entry_id, position, None)
                .await
                .map_err(js_core_error)?;
            self.ensure_current(sequence)?;
            let journal = fork.journal().map_err(js_core_error)?;
            let records = journal.records();
            if records
                .iter()
                .any(|record| journal.record_metadata(record.id).is_some())
            {
                return Err(js_error(
                    "browser storage does not support fork record metadata",
                ));
            }
            write_session(&store, destination_key, records).map_err(js_core_error)?;
            Ok(draft)
        }
        .await;
        let released = release_session_lock(&release).await;
        result.and_then(|draft| released.map(|_| draft))
    }
}
impl Drop for BrowserSession {
    fn drop(&mut self) {
        self.inner.disposed.set(true);
        self.inner.control.abort();
    }
}
impl Drop for SessionInner {
    fn drop(&mut self) {
        if self.release_promise.borrow().is_none() {
            let _ = self.release.call0(&JsValue::UNDEFINED);
        }
    }
}
