use std::sync::Arc;

use js_sys::{Array, Function, JSON, JsString, Promise, Reflect};
use pi_rs_core::{Extension, ImageContent, Outcome, Tool, ToolContext, ToolSpec};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use wasm_bindgen::{JsCast, JsValue, prelude::wasm_bindgen};
use wasm_bindgen_futures::{JsFuture, spawn_local};
use web_sys::AbortController;

pub(crate) const EXTENSION_ID: &str = "browser-host";
const MAX_TOOLS: u32 = 32;
const MAX_REGISTRATION_BYTES: usize = 64 * 1024;
const MAX_RESULT_BYTES: usize = 1024 * 1024;
const INVALID_REGISTRATION: &str = "invalid browser host tool registration";
const INVALID_RESULT: &str = "invalid browser host tool result";
const OVERSIZED_RESULT: &str = "browser host tool result exceeds size limit";

#[wasm_bindgen(typescript_custom_section)]
const TOOL_TYPES: &str = r#"
export interface BrowserTool {
    name: string;
    description: string;
    /** A serialized JSON Schema for the tool's argument object. */
    parameters: string;
    execute(args: unknown, signal: AbortSignal, operationId: string): BrowserToolResult | Promise<BrowserToolResult>;
}

export interface BrowserToolResult {
    content: readonly ({ type: 'text'; text: string } | (BrowserImage & { type: 'image' }))[];
    isError?: boolean;
}
"#;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(typescript_type = "readonly BrowserTool[]")]
    pub type BrowserToolList;
}

pub(crate) struct HostTools(Vec<Arc<dyn Tool>>);

impl HostTools {
    pub(crate) fn parse(tools: &BrowserToolList) -> Option<Self> {
        let value: &JsValue = tools.as_ref();
        let tools: &Array = value.dyn_ref()?;
        let count = tools.length();
        if count == 0 || count > MAX_TOOLS {
            return None;
        }
        let mut budget = MAX_REGISTRATION_BYTES;
        let mut registered = Vec::<Arc<dyn Tool>>::new();
        for index in 0..count {
            let tool = Reflect::get_u32(tools, index).ok()?;
            let name = copy_string(string_property(&tool, "name")?, &mut budget)?;
            let description = copy_string(string_property(&tool, "description")?, &mut budget)?;
            let schema = copy_string(string_property(&tool, "parameters")?, &mut budget)?;
            let parameters = serde_json::from_str(&schema).ok()?;
            let execute = property(&tool, "execute")?.dyn_into().ok()?;
            registered.push(Arc::new(HostTool {
                spec: ToolSpec {
                    name,
                    description,
                    parameters,
                },
                execute,
            }));
        }
        Some(Self(registered))
    }

    pub(crate) fn registration_error() -> JsValue {
        super::js_error(INVALID_REGISTRATION)
    }
}

impl Extension for HostTools {
    fn id(&self) -> &str {
        EXTENSION_ID
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        self.0.clone()
    }
}

struct HostTool {
    spec: ToolSpec,
    execute: Function,
}

#[async_trait::async_trait]
impl Tool for HostTool {
    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }

    fn output_limit(&self) -> usize {
        MAX_RESULT_BYTES
    }

    async fn invoke(&self, arguments: Value, context: ToolContext) -> Outcome {
        let arguments = arguments.to_string();
        let execute = self.execute.clone();
        let (mut done, result) = oneshot::channel();
        // JavaScript futures stay local. The host may ignore the signal, so
        // cancellation also drops the result instead of waiting for the host.
        spawn_local(async move {
            let Ok(controller) = AbortController::new() else {
                let _ = done.send(Outcome::Failed("browser tool signal unavailable".into()));
                return;
            };
            let Ok(args) = JSON::parse(&arguments) else {
                let _ = done.send(Outcome::Failed("invalid browser tool arguments".into()));
                return;
            };
            let work = async {
                let operation_id = JsValue::from_str(&context.operation_id.to_string());
                let returned = execute
                    .call3(
                        &JsValue::UNDEFINED,
                        &args,
                        &controller.signal(),
                        &operation_id,
                    )
                    .map_err(|_| "browser host tool callback failed")?;
                let returned = JsFuture::from(Promise::resolve(&returned))
                    .await
                    .map_err(|_| "browser host tool callback failed")?;
                parse_result(&returned)
            };
            tokio::select! {
                biased;
                _ = context.cancellation.cancelled() => controller.abort(),
                _ = done.closed() => controller.abort(),
                outcome = work => {
                    // A callback may have performed an effect before losing its result.
                    let outcome = outcome.unwrap_or_else(|message| Outcome::Unknown(message.into()));
                    let _ = done.send(outcome);
                }
            }
        });
        result.await.unwrap_or_else(|_| {
            Outcome::Unknown("browser host tool did not report an outcome".into())
        })
    }
}

fn property(value: &JsValue, key: &str) -> Option<JsValue> {
    Reflect::get(value, &JsValue::from_str(key)).ok()
}

fn string_property(value: &JsValue, key: &str) -> Option<JsString> {
    property(value, key)?.dyn_into().ok()
}

pub(crate) fn copy_string(value: JsString, budget: &mut usize) -> Option<String> {
    let js: &JsValue = value.as_ref();
    if !js.is_string() || value.length() as usize > *budget {
        return None;
    }
    let text: String = value.into();
    *budget = budget.checked_sub(text.len())?;
    Some(text)
}

fn parse_result(value: &JsValue) -> Result<Outcome, &'static str> {
    let is_error = property(value, "isError").ok_or(INVALID_RESULT)?;
    let is_error = if is_error.is_undefined() {
        false
    } else {
        is_error.as_bool().ok_or(INVALID_RESULT)?
    };
    let content: Array = property(value, "content")
        .and_then(|value| value.dyn_into().ok())
        .ok_or(INVALID_RESULT)?;
    let mut budget = MAX_RESULT_BYTES;
    let mut blocks = Vec::new();
    let count = content.length();
    let text_type = JsValue::from_str("text");
    let image_type = JsValue::from_str("image");
    for index in 0..count {
        let block = Reflect::get_u32(&content, index).map_err(|_| INVALID_RESULT)?;
        let block_type = property(&block, "type").ok_or(INVALID_RESULT)?;
        let mut copy = |key| {
            let value = string_property(&block, key).ok_or(INVALID_RESULT)?;
            copy_string(value, &mut budget).ok_or(OVERSIZED_RESULT)
        };
        let output = if block_type == text_type {
            json!({ "type": "text", "text": copy("text")? })
        } else if block_type == image_type {
            let image = ImageContent {
                mime_type: copy("mimeType")?,
                data: copy("data")?,
            };
            image.validate().map_err(|_| INVALID_RESULT)?;
            json!({ "type": "image", "data": image.data, "mimeType": image.mime_type })
        } else {
            return Err(INVALID_RESULT);
        };
        // Reserve space for the block's keys, punctuation and delimiters.
        budget = budget.checked_sub(24).ok_or(OVERSIZED_RESULT)?;
        blocks.push(output);
    }
    let outcome = Outcome::Structured {
        data: json!({ "content": blocks, "isError": is_error }),
        attachments: Vec::new(),
    };
    if serde_json::to_vec(&outcome)
        .map_err(|_| INVALID_RESULT)?
        .len()
        > MAX_RESULT_BYTES
    {
        return Err(OVERSIZED_RESULT);
    }
    Ok(outcome)
}
