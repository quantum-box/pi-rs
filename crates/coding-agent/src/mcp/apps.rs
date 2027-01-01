//! MCP Apps (`io.modelcontextprotocol/ui`): pages a server offers for the
//! results of its tools. The terminal shows none. A program that does, such
//! as an extension for a phone, sets `PI_RS_MCP_APPS=1` for the runs it
//! starts, and answers a page through `pi mcp app`.
use base64::Engine as _;
use rmcp::model::{CallToolResponse, ReadResourceResponse, Tool};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::{CallError, McpExtension, call_error, tool_enabled};
use pi_rs::{Error, Outcome, Result};

pub(super) const EXTENSION_ID: &str = "io.modelcontextprotocol/ui";
const MIME_TYPE: &str = "text/html;profile=mcp-app";
/// The key in a tool result's details that names its page.
const DETAILS_KEY: &str = "piRsMcpApp";
const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;
const MAX_ANSWER_BYTES: usize = 4 * 1024 * 1024;
/// It is stored with the session.
const MAX_META_BYTES: usize = 512 * 1024;
const MAX_DOMAINS: usize = 32;

/// Whether what started this process shows pages.
pub(super) fn shown() -> bool {
    std::env::var_os("PI_RS_MCP_APPS").is_some_and(|value| value == "1")
}

pub(super) fn client_settings() -> Map<String, Value> {
    Map::from_iter([("mimeTypes".to_owned(), json!([MIME_TYPE]))])
}

fn meta(tool: &Tool) -> Value {
    serde_json::to_value(&tool.meta).unwrap_or(Value::Null)
}

/// The `ui://` page of the tool. Older servers name it in a flat key.
pub(super) fn resource_uri(tool: &Tool) -> Option<String> {
    let meta = meta(tool);
    meta["ui"]["resourceUri"]
        .as_str()
        .or_else(|| meta["ui/resourceUri"].as_str())
        .filter(|uri| uri.starts_with("ui://"))
        .map(str::to_owned)
}

/// Names the page of a result in its details, which no model reads, beside the
/// `_meta` that the server wrote for the page alone. A failed call has none.
pub(super) fn named(
    outcome: Outcome,
    server: &str,
    tool: &str,
    uri: &str,
    meta: Option<Value>,
) -> Outcome {
    let (data, attachments, mut details) = match outcome {
        Outcome::Structured { data, attachments } if data["isError"] != true => {
            (data, attachments, json!({}))
        }
        Outcome::StructuredWithDetails {
            data,
            attachments,
            details,
        } if data["isError"] != true => (data, attachments, details),
        outcome => return outcome,
    };
    details[DETAILS_KEY] = json!({"server":server,"tool":tool,"resourceUri":uri});
    if let Some(meta) = meta.filter(|meta| meta.to_string().len() <= MAX_META_BYTES) {
        details[DETAILS_KEY]["resultMeta"] = meta;
    }
    Outcome::StructuredWithDetails {
        data,
        attachments,
        details,
    }
}

fn is_for(tool: &Tool, who: &str) -> bool {
    meta(tool)["ui"]["visibility"]
        .as_array()
        .is_none_or(|all| all.iter().any(|one| one == who))
}

pub(super) fn is_for_model(tool: &Tool) -> bool {
    is_for(tool, "model")
}

/// Without the server's word that it only reads, a call may change something.
fn only_reads(tool: &Tool) -> bool {
    tool.annotations.as_ref().is_some_and(|hints| {
        hints.read_only_hint == Some(true) && hints.destructive_hint != Some(true)
    })
}

/// What a shown page asks of the server it came from.
#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum AppRequest {
    /// The page itself.
    Open {
        uri: String,
    },
    Call {
        tool_name: String,
        #[serde(default)]
        arguments: Option<Map<String, Value>>,
        /// The person agreed after `confirmation_required`.
        #[serde(default)]
        confirmed: bool,
    },
    Read {
        uri: String,
    },
}

impl McpExtension {
    /// Answers a page. The caller shows it apart from everything else and
    /// asks the person when the answer is `confirmation_required`.
    pub async fn answer_app(&self, request: AppRequest) -> Result<Value> {
        let answer = match request {
            AppRequest::Open { uri } => {
                let read = self.read_for_app(&uri).await?;
                page(&uri, &read)
                    .ok_or_else(|| Error::Config("the MCP server gave no app page".into()))?
            }
            AppRequest::Read { uri } => {
                json!({"status":"result","result":self.read_for_app(&uri).await?})
            }
            AppRequest::Call {
                tool_name,
                arguments,
                confirmed,
            } => {
                let tool = self
                    .catalog
                    .definitions
                    .iter()
                    .find(|tool| tool.name == tool_name)
                    .filter(|tool| {
                        is_for(tool, "app") && tool_enabled(&self.connection.config, &tool.name)
                    })
                    .ok_or_else(|| Error::Config("the tool is not for the app's page".into()))?;
                if !only_reads(tool) && !confirmed {
                    return Ok(json!({"status":"confirmation_required","tool_name":tool_name}));
                }
                let params = serde_json::from_value(
                    json!({"name":tool_name,"arguments":arguments.unwrap_or_default()}),
                )?;
                let service = self.connection.active_service().await?;
                match self.in_time(service.call_tool_once(params)).await? {
                    Ok(CallToolResponse::Complete(result)) => {
                        json!({"status":"result","result":result})
                    }
                    Ok(_) => {
                        return Err(Error::Config(
                            "the MCP tool needs more than a page can give".into(),
                        ));
                    }
                    Err(error) => return Err(failed(error)),
                }
            }
        };
        if answer.to_string().len() > MAX_ANSWER_BYTES + MAX_PAGE_BYTES {
            return Err(Error::Config("the MCP server's answer is too large".into()));
        }
        Ok(answer)
    }

    /// The server's own limit for a request holds for its page too.
    async fn in_time<T>(&self, request: impl Future<Output = T>) -> Result<T> {
        tokio::time::timeout(self.connection.timeout, request)
            .await
            .map_err(|_| Error::Config("the MCP server did not answer in time".into()))
    }

    async fn read_for_app(&self, uri: &str) -> Result<Value> {
        let params = serde_json::from_value(json!({"uri":uri}))?;
        let service = self.connection.active_service().await?;
        match self.in_time(service.read_resource_once(params)).await? {
            Ok(ReadResourceResponse::Complete(result)) => Ok(serde_json::to_value(result)?),
            Ok(_) => Err(Error::Config(
                "the MCP resource needs more than a page can give".into(),
            )),
            Err(error) => Err(failed(error)),
        }
    }
}

fn failed(error: rmcp::ServiceError) -> Error {
    Error::Config(match call_error(error) {
        CallError::Scope(_) => "the MCP server asks for more access".into(),
        CallError::Other(text) | CallError::Rejected(text) | CallError::TransientHttp(text) => text,
    })
}

fn page(uri: &str, read: &Value) -> Option<Value> {
    let content = read["contents"].as_array()?.iter().find(|content| {
        content["uri"] == uri
            && content["mimeType"]
                .as_str()
                .is_some_and(|mime| mime.replace(' ', "").eq_ignore_ascii_case(MIME_TYPE))
    })?;
    let html = match content["text"].as_str() {
        Some(text) => text.to_owned(),
        None => String::from_utf8(
            base64::engine::general_purpose::STANDARD
                .decode(content["blob"].as_str()?)
                .ok()?,
        )
        .ok()?,
    };
    if html.len() > MAX_PAGE_BYTES {
        return None;
    }
    let ui = &content["_meta"]["ui"];
    let domains = |name: &str| -> Vec<&str> {
        ui["csp"][name]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter(|domain| is_origin(domain))
            .take(MAX_DOMAINS)
            .collect()
    };
    Some(json!({
        "status":"page",
        "html":html,
        "csp":{
            "connect_domains":domains("connectDomains"),
            "resource_domains":domains("resourceDomains"),
            "frame_domains":domains("frameDomains"),
            "base_uri_domains":domains("baseUriDomains"),
        },
        "prefers_border":ui["prefersBorder"].as_bool(),
    }))
}

/// `https://host` or `wss://host`, with an optional leading `*.` label and a
/// port. Anything else could change the policy the page is shown under.
fn is_origin(domain: &str) -> bool {
    let Some(host) = domain
        .strip_prefix("https://")
        .or_else(|| domain.strip_prefix("wss://"))
    else {
        return false;
    };
    let host = host.strip_prefix("*.").unwrap_or(host);
    let (host, port) = match host.split_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (host, None),
    };
    host.len() <= 253
        && host.contains('.')
        && host.split('.').all(|label| {
            !label.is_empty() && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        })
        && port.is_none_or(|port| port.parse::<u16>().is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool(extra: Value) -> Tool {
        let mut tool = json!({"name":"show","inputSchema":{"type":"object"}});
        tool.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(tool).unwrap()
    }

    #[test]
    fn a_tool_names_its_page_and_who_may_call_it() {
        let both = tool(json!({"_meta":{"ui":{"resourceUri":"ui://a/b"}}}));
        assert_eq!(resource_uri(&both).as_deref(), Some("ui://a/b"));
        assert!(is_for(&both, "model") && is_for(&both, "app"));
        let own = tool(json!({"_meta":{"ui":{"visibility":["app"]}}}));
        assert!(!is_for_model(&own) && is_for(&own, "app"));
        let older = tool(json!({"_meta":{"ui/resourceUri":"ui://a/b"}}));
        assert_eq!(resource_uri(&older).as_deref(), Some("ui://a/b"));
        let other = tool(json!({"_meta":{"ui":{"resourceUri":"https://a.b"}}}));
        assert_eq!(resource_uri(&other), None);
        assert!(is_for_model(&tool(json!({}))));
    }

    #[test]
    fn a_result_names_its_page_beside_what_the_model_reads() {
        let name = |data: Value| {
            let meta = data.get("_meta").cloned();
            let outcome = super::super::mcp_tool_outcome(data, "stock", "show");
            named(outcome, "stock", "show", "ui://stock/view", meta)
        };
        let app = json!({"server":"stock","tool":"show","resourceUri":"ui://stock/view"});
        let plain = json!({"content":[{"type":"text","text":"3 left"}]});
        let Outcome::StructuredWithDetails { data, details, .. } = name(plain.clone()) else {
            panic!("no details");
        };
        assert_eq!(
            (data, &details),
            (plain.clone(), &json!({"piRsMcpApp":app.clone()}))
        );
        // What the server wrote for the page alone is not in the data.
        let mut hidden = plain.clone();
        hidden["_meta"] = json!({"rows":[1]});
        let Outcome::StructuredWithDetails { data, details, .. } = name(hidden) else {
            panic!("no details");
        };
        assert_eq!(data, plain);
        assert_eq!(details["piRsMcpApp"]["resultMeta"], json!({"rows":[1]}));
        // A note for the model's links stays.
        let linked = json!({"content":[{"type":"resource_link","uri":"a://b","name":"b"}]});
        let Outcome::StructuredWithDetails { details, .. } = name(linked) else {
            panic!("no details");
        };
        assert_eq!(details["piRsMcpApp"], app);
        assert_eq!(details["piRsMcpProjection"], "piRsLinkSource");
        assert!(matches!(
            name(json!({"content":[],"isError":true})),
            Outcome::Structured { .. }
        ));
    }

    #[test]
    fn only_a_plain_promise_to_read_needs_no_answer() {
        for (hints, reads) in [
            (json!({}), false),
            (json!({"annotations":{}}), false),
            (json!({"annotations":{"readOnlyHint":false}}), false),
            (json!({"annotations":{"readOnlyHint":true}}), true),
            (
                json!({"annotations":{"readOnlyHint":true,"destructiveHint":true}}),
                false,
            ),
        ] {
            assert_eq!(only_reads(&tool(hints.clone())), reads, "{hints}");
        }
    }

    #[test]
    fn a_page_keeps_only_plain_origins() {
        let read = |mime: &str| {
            json!({"contents":[{"uri":"ui://a/b","mimeType":mime,"text":"<p>hi</p>",
                "_meta":{"ui":{"csp":{"connectDomains":[
                    "https://api.example.com","wss://*.example.com:8443","*","https:",
                    "http://example.com","https://a.b; script-src *","https://a.b/path",
                    "https://*","https://localhost"]}}}}]})
        };
        let shown = page("ui://a/b", &read("text/html; profile=mcp-app")).unwrap();
        assert_eq!(shown["html"], "<p>hi</p>");
        assert_eq!(
            shown["csp"]["connect_domains"],
            json!(["https://api.example.com", "wss://*.example.com:8443"])
        );
        assert!(page("ui://a/b", &read("text/html")).is_none());
        assert!(page("ui://a/c", &read(MIME_TYPE)).is_none());
    }
}
