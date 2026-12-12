use js_sys::Uint8Array;
use pi_rs_browser_fetch::browser::BrowserFetch;
use pi_rs_core::{Error, ModelEvent, Result, ToolCall, ToolCallDelta, Usage};
use serde::Deserialize;
use tokio::sync::mpsc;

type Sender = mpsc::Sender<Result<ModelEvent>>;

pub(crate) async fn read_response(fetch: &BrowserFetch, tx: &Sender) -> Result<ModelEvent> {
    if fetch.response_content_type().is_some_and(|value| {
        value
            .split(';')
            .next()
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/x-ndjson"))
    }) {
        read_stream(fetch, tx).await
    } else {
        read_json(fetch, tx).await
    }
}

async fn read_chunk(fetch: &BrowserFetch) -> Result<Option<Vec<u8>>> {
    let chunk = fetch
        .read()
        .await
        .map_err(|_| Error::Model("gateway stream failed".into()))?;
    Ok((!chunk.is_undefined()).then(|| Uint8Array::new(&chunk).to_vec()))
}

async fn read_json(fetch: &BrowserFetch, tx: &Sender) -> Result<ModelEvent> {
    let mut bytes = Vec::new();
    while let Some(chunk) = read_chunk(fetch).await? {
        bytes.extend(chunk);
    }
    let response: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|_| Error::Model("invalid gateway response".into()))?;
    let text = response.get("text").and_then(|value| value.as_str());
    let calls: Vec<ToolCall> = match response.get("calls") {
        Some(calls) => serde_json::from_value(calls.clone())
            .map_err(|_| Error::Model("invalid gateway tool calls".into()))?,
        None => Vec::new(),
    };
    if text.is_none() && calls.is_empty() {
        return Err(Error::Model(
            "gateway response has no text or tool calls".into(),
        ));
    }
    let _ = tx
        .send(Ok(ModelEvent::Text(text.unwrap_or_default().to_owned())))
        .await;
    Ok(ModelEvent::Complete { calls, usage: None })
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Frame {
    Text {
        delta: String,
    },
    Reasoning {
        delta: String,
    },
    ToolCallDelta {
        #[serde(flatten)]
        delta: ToolCallDelta,
    },
    Complete {
        #[serde(default)]
        calls: Vec<ToolCall>,
        usage: Option<Usage>,
    },
}

async fn read_stream(fetch: &BrowserFetch, tx: &Sender) -> Result<ModelEvent> {
    let mut pending = Vec::new();
    let mut complete = None;
    while let Some(chunk) = read_chunk(fetch).await? {
        for segment in chunk.split_inclusive(|&byte| byte == b'\n') {
            pending.extend_from_slice(segment);
            if segment.ends_with(b"\n") {
                dispatch(&pending, tx, &mut complete).await?;
                pending.clear();
            }
        }
    }
    if !pending.is_empty() {
        return Err(Error::Model("gateway stream ended within a frame".into()));
    }
    complete.ok_or_else(|| Error::Model("gateway stream ended without completion".into()))
}

async fn dispatch(line: &[u8], tx: &Sender, complete: &mut Option<ModelEvent>) -> Result<()> {
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(());
    }
    if complete.is_some() {
        return Err(Error::Model(
            "gateway stream has data after completion".into(),
        ));
    }
    let frame = serde_json::from_slice(line)
        .map_err(|_| Error::Model("invalid gateway stream frame".into()))?;
    let update = match frame {
        Frame::Text { delta } => ModelEvent::Text(delta),
        Frame::Reasoning { delta } => ModelEvent::Reasoning(delta),
        Frame::ToolCallDelta { delta } => ModelEvent::ToolCallDelta(delta),
        Frame::Complete { calls, usage } => {
            *complete = Some(ModelEvent::Complete { calls, usage });
            return Ok(());
        }
    };
    let _ = tx.send(Ok(update)).await;
    Ok(())
}
