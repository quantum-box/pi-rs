//! Project MCP call results into the provider request without changing the journal.
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    path::PathBuf,
    sync::{Mutex, OnceLock},
};

use base64::{
    Engine,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};
use pi_rs::{ImageContent, Message, ModelRequest, ModelResourceReaderOrigin, Outcome};
use pi_rs_coding_agent::mcp::McpToolNameOwners;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

// MCP tools use the core tool output limit. A projected payload must fit it too.
const MAX_MODEL_CONTENT_BYTES: usize = 1024 * 1024;
const TEXT_PREVIEW_BYTES: usize = 20 * 1024;

#[derive(Default)]
struct ResourceOutputs {
    directory: Option<tempfile::TempDir>,
    files: BTreeMap<([u8; 32], String), PathBuf>,
}

impl ResourceOutputs {
    fn save(&mut self, data: &[u8], extension: &str) -> io::Result<PathBuf> {
        if data.len() > MAX_MODEL_CONTENT_BYTES {
            return Err(io::Error::other("native MCP tool output limit reached"));
        }
        let key = (Sha256::digest(data).into(), extension.to_owned());
        if let Some(path) = self.files.get(&key) {
            if unchanged(path, data) {
                return Ok(path.clone());
            }
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        let directory = match &self.directory {
            Some(directory) => directory,
            None => self
                .directory
                .insert(tempfile::Builder::new().prefix("pi-mcp-").tempdir()?),
        };
        let mut file = tempfile::Builder::new()
            .prefix("resource-")
            .suffix(extension)
            .tempfile_in(directory.path())?;
        file.write_all(data)?;
        let (_, path) = file.keep().map_err(|error| error.error)?;
        self.files.insert(key, path.clone());
        Ok(path)
    }
}

fn unchanged(path: &std::path::Path, data: &[u8]) -> bool {
    let mut saved = Vec::new();
    path.symlink_metadata()
        .is_ok_and(|metadata| metadata.is_file())
        && std::fs::File::open(path)
            .and_then(|file| file.take(data.len() as u64 + 1).read_to_end(&mut saved))
            .is_ok()
        && saved == data
}

// Estimation and dispatch can project the same history repeatedly.
static RESOURCE_OUTPUTS: OnceLock<Mutex<ResourceOutputs>> = OnceLock::new();

pub(super) fn cleanup_output_files() {
    if let Some(outputs) = RESOURCE_OUTPUTS.get() {
        let mut outputs = outputs.lock().unwrap_or_else(|error| error.into_inner());
        *outputs = ResourceOutputs::default();
    }
}

fn save_output_file(data: &[u8], extension: &str) -> io::Result<PathBuf> {
    RESOURCE_OUTPUTS
        .get_or_init(Mutex::default)
        .lock()
        .map_err(|_| io::Error::other("MCP output file store unavailable"))?
        .save(data, extension)
}

#[derive(Clone, Copy)]
struct FileReaders {
    read: bool,
    shell: bool,
}

impl FileReaders {
    fn from_request(request: &ModelRequest) -> Self {
        // CodingTools' remote adapters use the strict integer read offsets
        // and bounded shell schema. Neither can read files on this host.
        Self {
            read: request.tools.iter().any(|tool| {
                tool.name == "read" && tool.parameters["properties"]["offset"]["type"] == "number"
            }),
            shell: request.tools.iter().any(|tool| {
                matches!(tool.name.as_str(), "bash" | "powershell")
                    && tool.parameters["properties"]["timeout"] == json!({"type":"number"})
            }),
        }
    }
}

#[derive(Clone, Copy)]
struct ToolOrigin<'a> {
    server: &'a str,
    member: &'a str,
    resource_read: bool,
}

pub(super) fn project_tool_results<'a>(
    request: &mut ModelRequest,
    registered: impl IntoIterator<Item = (&'a str, &'a str, &'a str, bool)>,
    assigned: &McpToolNameOwners,
) {
    let files = FileReaders::from_request(request);
    let owners: BTreeMap<_, _> = registered
        .into_iter()
        .map(|(name, server, member, resource_read)| {
            (
                name,
                ToolOrigin {
                    server,
                    member,
                    resource_read,
                },
            )
        })
        .collect();
    let readable: BTreeMap<_, _> = request
        .tools
        .iter()
        .filter_map(|spec| {
            let owner = owners.get(spec.name.as_str())?;
            owner
                .resource_read
                .then_some((owner.server, spec.name.as_str()))
        })
        .collect();
    let mut calls = BTreeMap::new();
    let mut occurrences = BTreeMap::new();
    for message in &mut request.messages {
        match message {
            Message::Assistant { calls: items, .. } => {
                calls.clear();
                calls.extend(items.iter().map(|call| (call.id.as_str(), call)));
            }
            Message::Tool {
                call_id,
                content,
                is_structured,
                ..
            } => {
                let next = occurrences.entry(call_id.as_str()).or_insert(0);
                let occurrence = *next;
                *next += 1;
                let Some(call) = calls.remove(call_id.as_str()) else {
                    continue;
                };
                if *is_structured == Some(false) || !call.name.starts_with("mcp__") {
                    continue;
                }
                let origin = pi_rs::model_resource_reader_origin(call_id, occurrence, content);
                if origin == Some(ModelResourceReaderOrigin::Application) {
                    continue;
                }
                let Ok(value) = serde_json::from_str::<Value>(content) else {
                    continue;
                };
                let Some(response) = value.get("data") else {
                    continue;
                };
                let name = call.name.as_str();
                // A current catalog can reuse a name. Treat native structured
                // reads as MCP only when the original execution recorded it.
                let recorded_read = match origin {
                    Some(ModelResourceReaderOrigin::Adapter(reader)) => {
                        if reader != name || !recorded_resource_read(response) {
                            continue;
                        }
                        true
                    }
                    _ => {
                        is_structured.is_none()
                            && is_legacy_resource_read(name)
                            && recorded_resource_read(response)
                    }
                };
                if !recorded_read && !recorded_tool_result(response) {
                    continue;
                }
                let known = if let Some(&origin) = owners.get(name) {
                    Some(origin)
                } else {
                    assigned
                        .model_content_owner(name)
                        .map(|(server, member, resource_read)| ToolOrigin {
                            server,
                            member,
                            resource_read,
                        })
                };
                let Some(mut owner) = known.or_else(|| historical_tool_origin(name, recorded_read))
                else {
                    continue;
                };
                owner.resource_read = recorded_read;
                // A restored catalog can reuse a public name. The recorded
                // origin can confirm an assignment, never select a reader.
                let read_tool = known
                    .filter(|origin| {
                        *is_structured == Some(true)
                            && !origin.resource_read
                            && Outcome::mcp_projection_origin_in(response)
                                .filter(|(field, _)| *field == "piRsLinkSource")
                                .and_then(|(_, source)| source.as_array())
                                .is_some_and(|source| {
                                    source.len() == 2
                                        && source[0] == origin.server
                                        && source[1] == origin.member
                                })
                    })
                    .and_then(|origin| readable.get(origin.server))
                    .copied();
                if let Some((text, structured)) =
                    project_result_with_files(response, owner, read_tool, files)
                {
                    *content = text;
                    *is_structured = Some(structured);
                } else if is_structured.is_none()
                    && owner.resource_read
                    && response["contents"].is_array()
                {
                    // Historical resource reads predate the structured provenance flag.
                    *is_structured = Some(true);
                }
            }
            _ => {}
        }
    }
}

fn split_alias(name: &str) -> Option<&str> {
    let (stem, hash) = name.rsplit_once('_')?;
    (hash.len() == 8 && hash.bytes().all(|c| c.is_ascii_hexdigit())).then_some(stem)
}

fn recorded_tool_result(response: &Value) -> bool {
    response["content"].is_array()
        && response.as_object().is_some_and(|fields| {
            fields.keys().all(|field| {
                matches!(
                    field.as_str(),
                    "content" | "structuredContent" | "isError" | "_meta" | "piRsLinkSource"
                )
            })
        })
}

fn recorded_resource_read(response: &Value) -> bool {
    response.as_object().is_some_and(|object| {
        object
            .keys()
            .all(|field| matches!(field.as_str(), "contents" | "_meta"))
    }) && response["contents"].as_array().is_some_and(|items| {
        items.iter().all(|item| {
            item["uri"].is_string() && (item["text"].is_string() || item["blob"].is_string())
        })
    })
}

fn historical_tool_origin(name: &str, recorded_read: bool) -> Option<ToolOrigin<'_>> {
    let name = name.strip_prefix("mcp__")?;
    let qualified = name.rsplit_once("__");
    // Native journals retain the resources/read response as data.contents.
    // A tools/call response uses data.content and may have structuredContent.
    if recorded_read {
        let (server, member) = qualified.unwrap_or((name, "read_resource"));
        return Some(ToolOrigin {
            server,
            member,
            resource_read: true,
        });
    }
    // Shortening can remove the separator. Still project the recorded
    // content, but use these names only as display labels.
    let (server, member) = name.split_once("__").or_else(|| {
        (name.len() + "mcp__".len() == 64 && split_alias(name).is_some()).then_some((name, "tool"))
    })?;
    Some(ToolOrigin {
        server,
        member,
        resource_read: false,
    })
}

fn is_legacy_resource_read(name: &str) -> bool {
    let Some(mut suffix) = name
        .strip_prefix("mcp__")
        .and_then(|name| name.rsplit_once("__"))
        .and_then(|(_, member)| member.strip_prefix("read_resource"))
    else {
        return false;
    };
    while let Some(rest) = suffix.strip_prefix("_resource") {
        suffix = rest;
    }
    suffix.is_empty()
}

#[cfg(test)]
fn project_result(
    content: &str,
    server: &str,
    tool: &str,
    read_tool: Option<&str>,
) -> Option<(String, bool)> {
    let value: Value = serde_json::from_str(content).ok()?;
    project_result_with_files(
        value.get("data")?,
        ToolOrigin {
            server,
            member: tool,
            resource_read: tool == "read_resource",
        },
        read_tool,
        FileReaders {
            read: true,
            shell: true,
        },
    )
}

fn project_result_with_files(
    response: &Value,
    owner: ToolOrigin<'_>,
    read_tool: Option<&str>,
    files: FileReaders,
) -> Option<(String, bool)> {
    let mut projected = if owner.resource_read
        && let Some(resources) = response["contents"].as_array()
    {
        resources
            .iter()
            .map(|resource| project_resource(resource, resources.len() > 1, files.shell))
            .collect::<Vec<_>>()
    } else {
        let blocks = response["content"].as_array()?;
        let multiple_resources = blocks
            .iter()
            .filter(|block| block["type"] == "resource")
            .take(2)
            .count()
            > 1;
        blocks
            .iter()
            .map(|block| {
                project_block(
                    block,
                    owner.server,
                    read_tool,
                    multiple_resources,
                    files.shell,
                )
            })
            .collect()
    };
    if response["isError"] == true {
        // Some provider tool-result formats have no separate error field.
        projected.insert(
            0,
            text(format!(
                "MCP tool {}/{} returned an error",
                owner.server, owner.member
            )),
        );
    }
    let distinct_data = response.get("structuredContent").filter(|data| {
        !projected.iter().any(|block| {
            block["text"]
                .as_str()
                .and_then(|body| serde_json::from_str::<Value>(body).ok())
                .as_ref()
                == Some(*data)
        })
    });
    if let Some(data) = distinct_data {
        let pretty = serde_json::to_string_pretty(data).ok()?;
        let other_bytes: usize = projected
            .iter()
            .filter_map(|block| block["text"].as_str())
            .map(|body| body.len() + 1)
            .sum();
        projected.push(text(
            if other_bytes + pretty.len() <= MAX_MODEL_CONTENT_BYTES {
                pretty
            } else {
                data.to_string()
            },
        ));
    }
    let location = limit_text_preview(&mut projected, files);
    if let Some(location) = &location {
        projected.push(text(location));
    }
    let (mut output, mut structured) = encode_blocks(&projected);
    if output.len() > MAX_MODEL_CONTENT_BYTES
        && location.is_none()
        && let Some(data) = distinct_data
    {
        *projected.last_mut().expect("structured content added") = text(data.to_string());
        (output, structured) = encode_blocks(&projected);
    }
    Some(if output.len() <= MAX_MODEL_CONTENT_BYTES {
        (output, structured)
    } else {
        if location.is_some() {
            projected.pop();
        }
        encode_limited_blocks(&projected, location.as_deref())
    })
}

fn limit_text_preview(projected: &mut Vec<Value>, files: FileReaders) -> Option<String> {
    let full = joined_text(projected);
    if full.len() <= TEXT_PREVIEW_BYTES {
        return None;
    }
    // The local reader drops LF but counts CR as part of a line.
    let page_by_line = files.read
        && full
            .split('\n')
            .all(|line| line.len() <= pi_rs_coding_agent::coding::READ_PAGE_BYTES);
    let hint = if page_by_line {
        "read it with offset/limit"
    } else if files.shell {
        "read byte ranges with the local shell"
    } else {
        return None;
    };
    // Keep the inline form if there is no usable copy on disk.
    let Ok(path) = save_output_file(full.as_bytes(), ".txt") else {
        return None;
    };
    let mut head = TEXT_PREVIEW_BYTES / 2;
    let mut tail = full.len() - TEXT_PREVIEW_BYTES / 2;
    while !full.is_char_boundary(head) {
        head -= 1;
    }
    while !full.is_char_boundary(tail) {
        tail += 1;
    }
    let tokens = full.len().div_ceil(4);
    let total_lines = full.lines().count();
    let removed = full[head..tail].chars().count();
    let mut offset = 0;
    let mut notice = Some(format!("…{removed} chars truncated…"));
    let mut header = Some(format!(
        "Warning: truncated output (original token count: {tokens})\nTotal output lines: {total_lines}\n"
    ));
    projected.retain_mut(|block| {
        let Some(body) = block["text"].as_str() else {
            return true;
        };
        let end = offset + body.len();
        let mut preview = header.take().unwrap_or_default();
        if offset < head {
            preview.push_str(&body[..head.min(end) - offset]);
        }
        if end >= head
            && let Some(notice) = notice.take()
        {
            preview.push_str(&notice);
        }
        if end > tail {
            preview.push_str(&body[tail.max(offset) - offset..]);
        }
        offset = end + 1;
        if preview.is_empty() {
            return false;
        }
        *block = text(preview);
        true
    });
    Some(format!("\n[Full output: {} ({hint})]", path.display()))
}

fn encode_limited_blocks(projected: &[Value], location: Option<&str>) -> (String, bool) {
    // Text may expand when escaped in an image-bearing JSON envelope. Leave
    // room for the envelope and notice, and reserve the complete media first.
    let location = location.map(text);
    let location_bytes = location
        .as_ref()
        .map_or(0, |block| block.to_string().len() + 1);
    let mut available = (MAX_MODEL_CONTENT_BYTES - 512).saturating_sub(location_bytes);
    let mut blocks = Vec::new();
    let mut omitted_media = false;
    for block in projected.iter().filter(|block| block["type"] != "text") {
        let bytes = block.to_string().len() + 1;
        if bytes <= available {
            available -= bytes;
            blocks.push(block.clone());
        } else {
            omitted_media = true;
        }
    }
    let mut preview = joined_text(projected);
    let text_limit = if blocks.is_empty() {
        available
    } else {
        available / 6
    };
    let truncated_text = preview.len() > text_limit;
    if truncated_text {
        let mut boundary = text_limit;
        while !preview.is_char_boundary(boundary) {
            boundary -= 1;
        }
        preview.truncate(boundary);
    }
    if truncated_text {
        preview.push_str("\n[MCP text truncated at the native output limit]");
    }
    if omitted_media {
        preview.push_str("\n[MCP resource content omitted at the native output limit]");
    }
    blocks.insert(0, text(preview));
    blocks.extend(location);
    encode_blocks(&blocks)
}

fn encode_blocks(projected: &[Value]) -> (String, bool) {
    if projected.iter().any(|block| block["type"] != "text") {
        // Provider adapters recognize images in the native structured tool envelope.
        (
            json!({"data":{"content":projected},"attachments":[]}).to_string(),
            true,
        )
    } else {
        (joined_text(projected), false)
    }
}

fn project_block(
    block: &Value,
    server: &str,
    read_tool: Option<&str>,
    multiple_resources: bool,
    binary_file: bool,
) -> Value {
    match block["type"].as_str() {
        Some("text") => block.clone(),
        Some("image") => block["data"]
            .as_str()
            .zip(block["mimeType"].as_str())
            .and_then(|(data, mime)| provider_image(data, mime))
            .unwrap_or_else(|| block.clone()),
        Some("audio") => {
            let mime = block["mimeType"].as_str().unwrap_or("unknown type");
            text(format!("[audio {mime} omitted]"))
        }
        Some("resource") => project_resource(&block["resource"], multiple_resources, binary_file),
        Some("resource_link") => {
            resource_link(block, server, read_tool).unwrap_or_else(|| block.clone())
        }
        kind => text(format!(
            "[unsupported MCP content {}]",
            kind.unwrap_or("unknown")
        )),
    }
}

fn project_resource(resource: &Value, identify: bool, binary_file: bool) -> Value {
    let content_text = |content: &str| {
        if identify && let Some(uri) = resource["uri"].as_str() {
            text(format!("[Resource {uri}]\n{content}"))
        } else {
            text(content)
        }
    };
    if let Some(content) = resource["text"].as_str() {
        return content_text(content);
    }
    let mime = resource["mimeType"].as_str().unwrap_or_default();
    if let Some(blob) = resource["blob"].as_str() {
        if mime.starts_with("image/")
            && let Some(image) = provider_image(blob, mime)
        {
            return image;
        }
        let media = mime
            .split_once(';')
            .map_or(mime, |(media, _)| media)
            .trim()
            .to_ascii_lowercase();
        let textual = media.starts_with("text/")
            || media == "application/json"
            || media.ends_with("+json")
            || media.ends_with("+xml");
        if textual && let Ok(decoded) = decode_blob(blob) {
            return content_text(&String::from_utf8_lossy(&decoded));
        }
        // Keep unsupported image formats subject to the native image policy.
        if binary_file && !media.starts_with("image/") {
            let uri = resource["uri"].as_str().unwrap_or("unknown URI");
            if let Some(output) = binary_resource(uri, mime, blob) {
                return output;
            }
        }
    }
    json!({"type":"resource","resource":resource})
}

fn decode_blob(blob: &str) -> std::result::Result<Vec<u8>, base64::DecodeError> {
    STANDARD
        .decode(blob)
        .or_else(|_| STANDARD_NO_PAD.decode(blob))
}

fn binary_resource(uri: &str, mime: &str, blob: &str) -> Option<Value> {
    if blob.len() > MAX_MODEL_CONTENT_BYTES {
        return None;
    }
    let mime = if mime.is_empty() {
        "unknown type"
    } else {
        mime
    };
    let data = decode_blob(blob).ok()?;
    let size = format_size(data.len() as u64);
    let extension = resource_extension(uri);
    let path = save_output_file(&data, &extension).ok()?;
    Some(text(format!(
        "[Binary resource {uri} ({mime}, {size}) saved to {}]",
        path.display()
    )))
}

fn resource_extension(uri: &str) -> String {
    let url = reqwest::Url::parse(uri).ok();
    let path = url.as_ref().map_or(uri, |url| url.path());
    path.rsplit_once('.')
        .map(|(_, extension)| extension)
        .filter(|extension| {
            (1..=8).contains(&extension.len())
                && extension.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
        .map_or_else(|| ".bin".into(), |extension| format!(".{extension}"))
}

fn resource_link(block: &Value, server: &str, read_tool: Option<&str>) -> Option<Value> {
    let uri = block["uri"].as_str()?;
    let title = block["title"].as_str().or_else(|| block["name"].as_str())?;
    let mut details = Vec::new();
    if let Some(mime) = block["mimeType"].as_str().filter(|mime| !mime.is_empty()) {
        details.push(mime.to_owned());
    }
    if let Some(size) = block["size"].as_u64() {
        details.push(format_size(size));
    }
    let details = if details.is_empty() {
        String::new()
    } else {
        format!(" ({})", details.join(", "))
    };
    let description = block["description"]
        .as_str()
        .filter(|description| !description.is_empty())
        .map_or_else(String::new, |description| format!(": {description}"));
    let read = read_tool.map_or_else(String::new, |tool| {
        format!(r#". Read it with {tool} (server "{server}")"#)
    });
    Some(text(format!(
        r#"[Resource {uri} "{title}"{details}{description}{read}]"#
    )))
}

fn text(content: impl AsRef<str>) -> Value {
    json!({"type":"text","text":content.as_ref()})
}

fn joined_text(blocks: &[Value]) -> String {
    blocks
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn provider_image(data: &str, mime_type: &str) -> Option<Value> {
    let image = ImageContent {
        data: data.into(),
        mime_type: mime_type.into(),
    };
    image.validate().ok()?;
    Some(json!({"type":"image","data":image.data,"mimeType":image.mime_type}))
}

fn format_size(bytes: u64) -> String {
    match bytes {
        0..1024 => format!("{bytes}B"),
        1024..1_048_576 => format!("{:.1}KB", bytes as f64 / 1024.0),
        _ => format!("{:.1}MB", bytes as f64 / 1_048_576.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_rs::{ToolCall, ToolResultPatchV2, ToolSpec};

    fn patch_mcp_details(data: Value, field: &str) -> Outcome {
        ToolResultPatchV2 {
            details: Some(json!(["review"])),
            ..Default::default()
        }
        .apply(&Outcome::StructuredWithDetails {
            data,
            attachments: vec![],
            details: json!({"piRsMcpProjection":field}),
        })
        .unwrap()
    }

    fn tool_content(data: Value) -> String {
        json!({"data":data,"attachments":[]}).to_string()
    }

    #[test]
    fn mcp_model_content_projects_resources_only_for_mcp_calls() {
        let content = tool_content(json!({
            "content":[
                {"type":"resource","resource":{"uri":"mock://readme","mimeType":"Text/Plain; charset=utf-8","blob":"aGVsbG8"}},
                {"type":"resource_link","uri":"mock://notes","title":"Notes","name":"notes","size":2048,"mimeType":"text/plain","description":"Read me"},
                {"type":"audio","mimeType":"audio/wav","data":"YQ=="}
            ],
            "piRsLinkSource":["fixture","fetch__notes"],
            "structuredContent":{"internal":"raw result retained"}
        }));
        let mut request = ModelRequest {
            model: "fixture".into(),
            max_output_tokens: 1,
            tools: vec![ToolSpec {
                name: "mcp__fixture__read_resource_resource".into(),
                description: pi_rs_coding_agent::mcp::READ_RESOURCE_DESCRIPTION.into(),
                parameters: json!({"type":"object"}),
            }],
            messages: vec![Message::Assistant {
                content: "".into(),
                replay: None,
                calls: [("mcp", "mcp__fixture__fetch__notes"), ("native", "run")]
                    .into_iter()
                    .map(|(id, name)| ToolCall {
                        id: id.into(),
                        name: name.into(),
                        arguments: "{}".into(),
                    })
                    .collect(),
            }],
        };
        for call_id in ["mcp", "native"] {
            request.messages.push(Message::Tool {
                call_id: call_id.into(),
                content: content.clone(),
                is_error: false,
                is_structured: Some(true),
            });
        }
        let original = request.clone();
        let registered = [
            (
                "mcp__fixture__read_resource_resource",
                "fixture",
                "read_resource",
                true,
            ),
            (
                "mcp__fixture__fetch__notes",
                "fixture",
                "fetch__notes",
                false,
            ),
        ];
        project_tool_results(&mut request, registered, &McpToolNameOwners::default());
        assert_eq!(request.messages[2], original.messages[2]);
        assert_eq!(request.messages[1], Message::Tool {
            call_id: "mcp".into(),
            content: "hello\n[Resource mock://notes \"Notes\" (text/plain, 2.0KB): Read me. Read it with mcp__fixture__read_resource_resource (server \"fixture\")]\n[audio audio/wav omitted]\n{\n  \"internal\": \"raw result retained\"\n}".into(),
            is_error: false,
            is_structured: Some(false),
        });
        let once = request.messages.clone();
        project_tool_results(&mut request, registered, &McpToolNameOwners::default());
        assert_eq!(once, request.messages);
    }

    #[test]
    fn mcp_model_content_omits_reader_when_historical_assignment_is_missing() {
        let lookup = "mcp__docs__v2__lookup";
        let short = "mcp__docs__read_resource";
        let long = "mcp__docs__v2__read_resource";
        let mut original = ModelRequest {
            model: "fixture".into(),
            max_output_tokens: 1,
            tools: [short, long]
                .into_iter()
                .map(|name| ToolSpec {
                    name: name.into(),
                    description: pi_rs_coding_agent::mcp::READ_RESOURCE_DESCRIPTION.into(),
                    parameters: json!({"type":"object"}),
                })
                .collect(),
            messages: vec![
                Message::Assistant {
                    content: String::new(),
                    replay: None,
                    calls: vec![ToolCall {
                        id: "link".into(),
                        name: lookup.into(),
                        arguments: "{}".into(),
                    }],
                },
                Message::Tool {
                    call_id: "link".into(),
                    content: tool_content(json!({
                        "content":[{"type":"resource_link","uri":"mock://notes","name":"Notes"}]
                    })),
                    is_error: false,
                    is_structured: None,
                },
            ],
        };
        let readers = [
            (short, "docs", "read_resource", true),
            (long, "docs__v2", "read_resource", true),
        ];
        let project = |mut request: ModelRequest, registered: Vec<(&str, &str, &str, bool)>| {
            project_tool_results(&mut request, registered, &McpToolNameOwners::default());
            let Message::Tool { content, .. } = &request.messages[1] else {
                unreachable!()
            };
            assert!(content.contains("mock://notes"));
            content.clone()
        };
        let link = r#"[Resource mock://notes "Notes"]"#;
        assert_eq!(project(original.clone(), readers.to_vec()), link);
        assert_eq!(project(original.clone(), vec![readers[0]]), link);

        let mut exact = readers.to_vec();
        exact.push((lookup, "docs", "v2__lookup", false));
        // Older journals did not record the owner. Even an exact current
        // name could have belonged to a different server in that session.
        assert_eq!(project(original.clone(), exact.clone()), link);
        let set_source = |request: &mut ModelRequest, server: &str, member: &str| {
            let Message::Tool {
                content,
                is_structured,
                ..
            } = &mut request.messages[1]
            else {
                unreachable!()
            };
            let mut body: Value = serde_json::from_str(content).unwrap();
            body["data"]["piRsLinkSource"] = json!([server, member]);
            *content = patch_mcp_details(body["data"].take(), "piRsLinkSource").tool_content();
            *is_structured = Some(true);
        };
        set_source(&mut original, "docs", "v2__lookup");
        assert!(
            project(original.clone(), exact.clone())
                .contains(r#"Read it with mcp__docs__read_resource (server "docs")"#)
        );
        let mut rebound = readers.to_vec();
        rebound.push((lookup, "docs__v2", "lookup", false));
        assert_eq!(project(original.clone(), rebound.clone()), link);
        set_source(&mut original, "docs__v2", "lookup");
        assert_eq!(project(original.clone(), exact), link);
        assert!(project(original.clone(), rebound).contains(r#"(server "docs__v2")"#));

        let normalized = vec![
            readers[0],
            (long, "docs--v2", "read_resource", true),
            (lookup, "docs--v2", "lookup", false),
        ];
        assert_eq!(project(original.clone(), normalized.clone()), link);
        set_source(&mut original, "docs--v2", "lookup");
        assert!(project(original.clone(), normalized.clone()).contains(r#"(server "docs--v2")"#));

        // Losing the exact reader must leave the URI visible without a hint.
        original.tools.pop();
        assert_eq!(project(original, normalized), link);
    }

    #[test]
    fn remote_tool_cannot_pass_as_the_synthetic_resource_read() {
        let name = "mcp__fixture__read_resource";
        let content = tool_content(json!({
            "contents":[{"uri":"mock://image","mimeType":"image/png","blob":"YQ=="}]
        }));
        let mut request = ModelRequest {
            model: "fixture".into(),
            max_output_tokens: 1,
            tools: vec![ToolSpec {
                name: name.into(),
                description: pi_rs_coding_agent::mcp::READ_RESOURCE_DESCRIPTION.into(),
                parameters: json!({"type":"object"}),
            }],
            messages: vec![
                Message::Assistant {
                    content: String::new(),
                    replay: None,
                    calls: vec![ToolCall {
                        id: "read".into(),
                        name: name.into(),
                        arguments: "{}".into(),
                    }],
                },
                Message::Tool {
                    call_id: "read".into(),
                    content,
                    is_error: false,
                    is_structured: Some(true),
                },
            ],
        };
        let original = request.messages.clone();
        project_tool_results(
            &mut request,
            [(name, "fixture", "read_resource", false)],
            &McpToolNameOwners::default(),
        );
        assert_eq!(request.messages, original);

        // A local extension may use an MCP-style name without a registered
        // server. Its structured fields must remain intact.
        request.tools.clear();
        let Message::Assistant { calls, .. } = &mut request.messages[0] else {
            unreachable!();
        };
        calls[0].name = "mcp__archive__catalog".into();
        let Message::Tool { content, .. } = &mut request.messages[1] else {
            unreachable!();
        };
        *content = tool_content(json!({
            "contents":[{"text":"entry","id":42}], "nextCursor":"page2"
        }));
        for arguments in ["{}", r#"{"uri":"mock://archive"}"#] {
            let Message::Assistant { calls, .. } = &mut request.messages[0] else {
                unreachable!();
            };
            calls[0].arguments = arguments.into();
            let original = request.messages.clone();
            project_tool_results(&mut request, [], &McpToolNameOwners::default());
            assert_eq!(request.messages, original);
        }
        for (tool, data) in [
            (
                "mcp__archive".to_owned(),
                json!({
                    "content":[{"type":"text","text":"page"}],
                    "structuredContent":{"count":1}, "nextCursor":"next"
                }),
            ),
            (
                "mcp__archive__lookup".to_owned(),
                json!({
                    "content":[{"type":"text","text":"entry"}], "nextCursor":"next"
                }),
            ),
            (
                format!("mcp__{}_0123abcd", "s".repeat(50)),
                json!({"content":[{"type":"text","text":"first"}], "nextCursor":"next"}),
            ),
            (
                "mcp__docs__read_resource_deadbeef".to_owned(),
                json!({"contents":[{"uri":"mock://entry","text":"entry"}]}),
            ),
            (
                format!("mcp__{}_1234abcd", "s".repeat(50)),
                json!({"contents":[{"uri":"mock://entry","text":"entry"}]}),
            ),
        ] {
            let Message::Assistant { calls, .. } = &mut request.messages[0] else {
                unreachable!();
            };
            calls[0].name = tool.clone();
            let Message::Tool { content, .. } = &mut request.messages[1] else {
                unreachable!();
            };
            *content = tool_content(data);
            let reader = Some((tool.as_str(), "restored", "read_resource", true));
            for arguments in ["{}", r#"{"uri":"mock://entry"}"#] {
                let Message::Assistant { calls, .. } = &mut request.messages[0] else {
                    unreachable!();
                };
                calls[0].arguments = arguments.into();
                let original = request.messages.clone();
                for registered in [None, reader] {
                    project_tool_results(&mut request, registered, &McpToolNameOwners::default());
                    assert_eq!(request.messages, original, "{tool} {arguments}");
                }
            }
        }
    }

    #[test]
    fn mcp_model_content_keeps_embedded_images_available_to_providers() {
        let content = tool_content(json!({"content":[
            {"type":"resource","resource":{"uri":"mock://image","mimeType":"image/png","blob":"YQ=="}},
            {"type":"text","text":"caption"},
            {"type":"resource","resource":{"uri":"mock://binary","mimeType":"application/octet-stream","blob":"dGVzdA=="}},
        ]}));
        let (projected, structured) =
            project_result(&content, "fixture", "get_image", None).unwrap();
        assert!(structured);
        let (caption, images) = pi_rs::extract_tool_images(projected);
        assert_eq!(
            images,
            vec![ImageContent {
                data: "YQ==".into(),
                mime_type: "image/png".into()
            }]
        );
        assert!(caption.contains("caption"));
        assert!(!caption.contains("YQ=="));
        assert!(
            caption.contains(
                "[Binary resource mock://binary (application/octet-stream, 4B) saved to "
            )
        );
        assert!(!caption.contains("dGVzdA=="));
    }

    #[test]
    fn mcp_model_content_projects_legacy_structured_resource_reads() {
        let mut request = ModelRequest {
            model: "fixture".into(),
            max_output_tokens: 1,
            tools: vec![],
            messages: vec![
                Message::Assistant {
                    content: "".into(),
                    replay: None,
                    calls: vec![ToolCall {
                        id: "read".into(),
                        name: "mcp__foo__bar__read_resource".into(),
                        arguments: "{}".into(),
                    }],
                },
                Message::Tool {
                    call_id: "read".into(),
                    content: tool_content(
                        json!({"contents":[{"uri":"mock://notes","text":"notes"}]}),
                    ),
                    is_error: false,
                    is_structured: None,
                },
            ],
        };
        project_tool_results(&mut request, [], &McpToolNameOwners::default());
        assert_eq!(
            request.messages[1],
            Message::Tool {
                call_id: "read".into(),
                content: "notes".into(),
                is_error: false,
                is_structured: Some(false),
            }
        );
    }

    #[tokio::test]
    async fn mcp_model_content_restores_proven_reads_and_preserves_ambiguous_history() {
        use pi_rs::{Event, Invocation, Model, ModelEvent, ModelStream, Record, Result, Session};
        use std::sync::Arc;

        struct ProjectionModel<'a> {
            current: Option<(&'a str, &'a str, &'a str, bool)>,
            legacy: bool,
            content: Mutex<Vec<Vec<String>>>,
        }
        #[async_trait::async_trait]
        impl Model for ProjectionModel<'_> {
            async fn stream(&self, mut request: ModelRequest) -> Result<ModelStream> {
                if self.legacy {
                    for message in &mut request.messages {
                        if let Message::Tool { is_structured, .. } = message {
                            // Simulate a tool message recorded before this flag existed.
                            *is_structured = None;
                        }
                    }
                }
                project_tool_results(&mut request, self.current, &McpToolNameOwners::default());
                let results = request
                    .messages
                    .into_iter()
                    .filter_map(|message| match message {
                        Message::Tool {
                            content,
                            is_structured: Some(true),
                            ..
                        } => Some(content),
                        Message::Tool { .. } => panic!("expected a structured result"),
                        _ => None,
                    })
                    .collect();
                self.content.lock().unwrap().push(results);
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ])))
            }
        }

        let short = "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssss_5ef8d296";
        for (name, embedded, reused, legacy, application_field) in [
            ("mcp__docs__read_resource", false, false, false, false),
            ("mcp__docs__read_resource", false, true, false, false),
            ("mcp__docs__read_resource", false, true, true, false),
            (
                "mcp__docs__read_resource_05b6ccda",
                false,
                false,
                false,
                false,
            ),
            (
                "mcp__docs__read_resource_05b6ccda",
                false,
                true,
                false,
                false,
            ),
            (short, false, false, false, false),
            (short, false, true, false, false),
            (short, true, false, false, false),
            (short, true, true, false, false),
            (short, false, false, false, true),
            (short, false, true, false, true),
        ] {
            let image = json!({"uri":"mock://image","mimeType":"image/png","blob":"YQ=="});
            let data = if embedded {
                json!({"content":[{"type":"resource","resource":image}]})
            } else if name == short || name == "mcp__docs__read_resource_05b6ccda" {
                json!({"contents":[image],"piRsResourceReader":name})
            } else {
                json!({"contents":[image]})
            };
            let wrapped = name == short && !embedded && !reused && !application_field;
            let marked_legacy = name == "mcp__docs__read_resource_05b6ccda" && !reused;
            let outcome = if application_field {
                Outcome::StructuredWithDetails {
                    data,
                    attachments: vec![],
                    details: json!({"piRsMcpProjection":"piRsResourceReader","note":"application"}),
                }
            } else if wrapped {
                let mut data = data;
                data["piRsResourceReader"] = json!({"piRsMcpProjectionOrigin": name});
                Outcome::Structured {
                    data,
                    attachments: vec![],
                }
            } else if marked_legacy {
                Outcome::StructuredWithDetails {
                    data,
                    attachments: vec![],
                    details: json!({"piRsMcpProjection":"piRsResourceReader"}),
                }
            } else if name == short && !embedded {
                Outcome::StructuredWithDetails {
                    data,
                    attachments: vec![],
                    details: json!(["legacy hook"]),
                }
            } else if name == "mcp__docs__read_resource_05b6ccda" && reused {
                // Older hooks could replace details before the wrapper was introduced.
                Outcome::StructuredWithDetails {
                    data,
                    attachments: vec![],
                    details: json!(["legacy hook"]),
                }
            } else {
                Outcome::Structured {
                    data,
                    attachments: vec![],
                }
            };
            let raw = outcome.tool_content();
            let mut events = vec![Event::Created {
                session_id: uuid::Uuid::new_v4(),
            }];
            let outcomes = if application_field {
                // An old result can have identical content and a reused call ID.
                vec![outcome.clone(), outcome]
            } else {
                vec![outcome]
            };
            for outcome in outcomes {
                let operation_id = uuid::Uuid::new_v4();
                events.extend([
                    Event::Assistant {
                        content: String::new(),
                        invocations: vec![Invocation {
                            operation_id,
                            call: ToolCall {
                                id: "read".into(),
                                name: name.into(),
                                arguments: if embedded || legacy {
                                    "{}".into()
                                } else {
                                    r#"{"uri":"mock://image"}"#.into()
                                },
                            },
                        }],
                        usage: None,
                        request_id: None,
                    },
                    Event::ToolStarted {
                        operation_id,
                        tool_execution: None,
                    },
                    Event::ToolFinished {
                        operation_id,
                        outcome,
                        states: Default::default(),
                    },
                ]);
            }
            let mut records: Vec<_> = (0_u64..)
                .zip(events)
                .map(|(index, event)| Record {
                    timestamp: None,
                    run_id: None,
                    version: 3,
                    id: index + 1,
                    parent: (index > 0).then_some(index),
                    event,
                })
                .collect();
            let result_id = records.last().unwrap().id;
            let metadata = if application_field {
                [(result_id, json!({"piRsResourceReader":false}))].into()
            } else if name == short && reused && !embedded {
                // The result fit after moving the adapter's alias to record metadata.
                let Event::ToolFinished {
                    outcome: Outcome::StructuredWithDetails { data, .. },
                    ..
                } = &mut records.last_mut().unwrap().event
                else {
                    unreachable!();
                };
                data.as_object_mut()
                    .unwrap()
                    .shift_remove("piRsResourceReader")
                    .unwrap();
                [(result_id, json!({"piRsResourceReader":name}))].into()
            } else {
                Default::default()
            };
            let session = Session::from_records_with_metadata(records, metadata).unwrap();
            let directory = tempfile::tempdir().unwrap();
            let file = directory.path().join("mcp-reader.jsonl");
            session.export_jsonl(&file).unwrap();
            let reopened = Session::open_existing(&file).unwrap();
            let public_messages = session.current_messages();
            assert_eq!(reopened.current_messages(), public_messages);
            let Some(Message::Tool { content, .. }) = public_messages.last() else {
                panic!("expected a public tool message");
            };
            let mut expected: Value = serde_json::from_str(&raw).unwrap();
            let moved_to_metadata = name == short && reused && !embedded && !application_field;
            if moved_to_metadata {
                expected["data"]
                    .as_object_mut()
                    .unwrap()
                    .shift_remove("piRsResourceReader");
            }
            assert_eq!(content, &expected.to_string());
            let model = Arc::new(ProjectionModel {
                // A newly registered tool may own an old public name.
                current: reused.then_some((name, "docs", "read_resource", embedded)),
                legacy,
                content: Mutex::new(Vec::new()),
            });
            for journal in [session, reopened] {
                let mut sdk = pi_rs::SessionBuilder::new(model.clone(), "fixture")
                    .build(journal)
                    .unwrap();
                assert_eq!(sdk.prompt("Review the result").await.unwrap(), "done");
            }
            let results = model.content.lock().unwrap();
            assert_eq!(results.len(), 2);
            for contents in results.iter() {
                assert_eq!(contents.len(), 1 + usize::from(application_field), "{name}");
                if embedded || legacy || moved_to_metadata {
                    assert_eq!(
                        pi_rs::extract_tool_images(contents[0].clone()).1,
                        [ImageContent {
                            data: "YQ==".into(),
                            mime_type: "image/png".into(),
                        }],
                        "{name}"
                    );
                } else {
                    assert_eq!(&contents[0], &raw, "{name}");
                }
                if application_field {
                    assert_eq!(&contents[1], &raw);
                }
            }
        }
    }

    #[tokio::test]
    async fn mcp_reader_projection_after_context_hook_handles_reused_call_ids() {
        use pi_rs::{
            ContextChange, ContextRequest, Event, Extension, ExtensionResult, ExtensionState,
            Invocation, Model, ModelEvent, ModelStream, Record, Result, Session,
        };
        use std::sync::Arc;
        use uuid::Uuid;

        const READER: &str = "mcp__ssssssssssssssssssssssssssssssssssssssssssssssssss_5ef8d296";

        struct TrimAndReserialize {
            changed_uri: bool,
        }

        #[async_trait::async_trait]
        impl Extension for TrimAndReserialize {
            fn id(&self) -> &str {
                "trim-and-reserialize"
            }

            fn context(
                &self,
                request: &mut ContextRequest<'_>,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<ContextChange> {
                let start = request
                    .messages
                    .iter()
                    .position(|message| matches!(message, Message::Assistant { .. }))
                    .unwrap();
                assert!(matches!(request.messages[start + 1], Message::Tool { .. }));
                drop(request.messages.drain(start..start + 2));
                let Message::Assistant { calls, .. } = &mut request.messages[start] else {
                    panic!("expected the remaining reader call");
                };
                let uri = if self.changed_uri {
                    "mock://other"
                } else {
                    "mock://image"
                };
                calls[0].arguments =
                    format!(r#"{{ "uri": "{uri}", "options": {{ "a": 1, "b": 2 }} }}"#);
                Ok(ContextChange::Changed)
            }
        }

        struct CheckProjection {
            body: String,
            application: bool,
        }

        #[async_trait::async_trait]
        impl Model for CheckProjection {
            async fn stream(&self, mut request: ModelRequest) -> Result<ModelStream> {
                let tools = |messages: &[Message]| {
                    messages
                        .iter()
                        .find_map(|message| match message {
                            Message::Tool {
                                call_id, content, ..
                            } => Some((call_id.clone(), content.clone())),
                            _ => None,
                        })
                        .unwrap()
                };
                let (call_id, raw) = tools(&request.messages);
                let expected = if self.application {
                    ModelResourceReaderOrigin::Application
                } else {
                    ModelResourceReaderOrigin::Adapter(READER.into())
                };
                assert_eq!(
                    pi_rs::model_resource_reader_origin(&call_id, 0, &raw),
                    Some(expected)
                );

                project_tool_results(&mut request, [], &McpToolNameOwners::default());
                let (_, content) = tools(&request.messages);
                if self.application {
                    assert_eq!(content, self.body);
                } else {
                    assert_eq!(
                        pi_rs::extract_tool_images(content).1,
                        [ImageContent {
                            data: "YQ==".into(),
                            mime_type: "image/png".into(),
                        }]
                    );
                }
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ])))
            }
        }

        let payload =
            json!({"contents":[{"uri":"mock://image","mimeType":"image/png","blob":"YQ=="}]});
        for (ambiguous, changed_uri, keep_application) in [
            (false, false, false),
            (true, false, true),
            (false, false, true),
            (false, true, false),
        ] {
            let mut events = vec![Event::Created {
                session_id: Uuid::new_v4(),
            }];
            let mut application_payload = payload.clone();
            if keep_application && !ambiguous {
                application_payload["piRsResourceReader"] = json!(READER);
            }
            let first_uri = if ambiguous {
                "mock://image"
            } else {
                "mock://previous"
            };
            for (arguments, data) in [
                (first_uri, &payload),
                ("mock://image", &application_payload),
            ] {
                let operation_id = Uuid::new_v4();
                events.extend([
                    Event::Assistant {
                        content: String::new(),
                        invocations: vec![Invocation {
                            operation_id,
                            call: ToolCall {
                                id: "read".into(),
                                name: READER.into(),
                                arguments: format!(
                                    r#"{{"options":{{"b":2,"a":1}},"uri":"{arguments}"}}"#
                                ),
                            },
                        }],
                        request_id: None,
                        usage: None,
                    },
                    Event::ToolStarted {
                        operation_id,
                        tool_execution: None,
                    },
                    Event::ToolFinished {
                        operation_id,
                        outcome: Outcome::Structured {
                            data: data.clone(),
                            attachments: vec![],
                        },
                        states: Default::default(),
                    },
                ]);
            }
            let records = events
                .into_iter()
                .enumerate()
                .map(|(index, event)| Record {
                    timestamp: None,
                    run_id: None,
                    version: 3,
                    id: index as u64 + 1,
                    parent: (index > 0).then_some(index as u64),
                    event,
                })
                .collect::<Vec<_>>();
            let result_id = records.last().unwrap().id;
            let mut metadata = std::collections::BTreeMap::new();
            metadata.insert(result_id - 3, json!({"piRsResourceReader":READER}));
            metadata.insert(
                result_id,
                json!({"piRsResourceReader": if keep_application { json!(false) } else { json!(READER) }}),
            );
            let journal = Session::from_records_with_metadata(records, metadata).unwrap();
            let mut sdk = pi_rs::SessionBuilder::new(
                Arc::new(CheckProjection {
                    body: tool_content(application_payload),
                    application: keep_application || changed_uri,
                }),
                "fixture",
            )
            .extension(Arc::new(TrimAndReserialize { changed_uri }))
            .unwrap()
            .build(journal)
            .unwrap();
            assert_eq!(sdk.prompt("Review the result").await.unwrap(), "done");
            assert_eq!(
                sdk.messages()
                    .unwrap()
                    .iter()
                    .filter(|message| matches!(message, Message::Tool { .. }))
                    .count(),
                2
            );
        }
    }

    #[test]
    fn mcp_model_content_compacts_large_structured_data_and_recognizes_historical_reads() {
        let owner = historical_tool_origin("mcp__foo__bar__read_resource_resource", true).unwrap();
        assert_eq!(owner.server, "foo__bar");
        assert_eq!(owner.member, "read_resource_resource");
        assert!(owner.resource_read);
        let data =
            json!({"large":("a".repeat(MAX_MODEL_CONTENT_BYTES - 4096)), "array": vec![0; 1000]});
        let original = tool_content(json!({
            "content":[{"type":"resource","resource":{"uri":"mock://notes","text":"notes"}}],
            "structuredContent":data
        }));
        let (output, structured) = project_result(&original, "fixture", "get", None).unwrap();
        assert!(!structured);
        assert!(output.contains("notes\n"));
        assert!(output.contains("Warning: truncated output"));
        assert!(output.len() < TEXT_PREVIEW_BYTES + 1024);
        let path = output
            .split_once("[Full output: ")
            .unwrap()
            .1
            .strip_suffix(" (read byte ranges with the local shell)]")
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            format!("notes\n{data}")
        );
    }

    #[test]
    fn mcp_model_content_preserves_unsupported_image_resources() {
        let original = tool_content(json!({"content":[
            {"type":"resource","resource":{"uri":"mock://vector","mimeType":"image/svg+xml","blob":"PHN2Zy8+"}},
            {"type":"resource","resource":{"uri":"mock://scan","mimeType":"image/tiff","blob":"dGlmZg=="}}
        ]}));
        let (output, structured) = project_result(&original, "fixture", "get", None).unwrap();
        assert!(structured);
        let value: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(
            value["data"]["content"][0]["text"],
            "[Resource mock://vector]\n<svg/>"
        );
        assert_eq!(value["data"]["content"][1]["resource"]["blob"], "dGlmZg==");
    }

    #[test]
    fn mcp_model_content_keeps_images_when_text_expands_past_the_output_limit() {
        let original = tool_content(json!({"content":[
            {"type":"resource","resource":{"uri":"mock://image","mimeType":"image/png","blob":"YQ=="}},
            {"type":"resource","resource":{"uri":"mock://text","mimeType":"text/plain",
                "blob":STANDARD.encode(vec![0; 270_000])}},
        ]}));
        assert!(original.len() < MAX_MODEL_CONTENT_BYTES);
        let (projected, structured) = project_result(&original, "fixture", "get", None).unwrap();
        assert!(structured);
        assert!(projected.len() <= MAX_MODEL_CONTENT_BYTES);
        let (text, images) = pi_rs::extract_tool_images(projected);
        assert!(text.contains("Warning: truncated output"));
        assert_eq!(images.len(), 1);
        assert_eq!(images[0].data, "YQ==");
    }

    #[test]
    fn mcp_model_content_keeps_the_saved_path_with_large_media() {
        let original = tool_content(json!({"content":[
            {"type":"resource","resource":{"uri":"mock://image",
              "mimeType":"image/png","blob":STANDARD.encode(vec![0; 735_000])}},
            {"type":"resource","resource":{"uri":"mock://text",
              "mimeType":"text/plain","blob":STANDARD.encode(vec![0; 23_000])}},
        ]}));
        assert!(original.len() < MAX_MODEL_CONTENT_BYTES);
        let (output, structured) = project_result(&original, "fixture", "get", None).unwrap();
        assert!(structured);
        assert!(output.len() <= MAX_MODEL_CONTENT_BYTES);
        let value: Value = serde_json::from_str(&output).unwrap();
        let content = value["data"]["content"].as_array().unwrap();
        assert!(content.iter().any(|block| block["type"] == "image"));
        let location = content.last().unwrap()["text"].as_str().unwrap();
        let path = location
            .strip_prefix("\n[Full output: ")
            .unwrap()
            .strip_suffix(" (read it with offset/limit)]")
            .unwrap();
        let saved = std::fs::read(path).unwrap();
        let body = saved.strip_prefix(b"[Resource mock://text]\n").unwrap();
        assert_eq!(body.len(), 23_000);
        assert!(body.iter().all(|byte| *byte == 0));
    }

    #[test]
    fn mcp_model_content_truncates_text_in_place_between_images() {
        let original = tool_content(json!({"content":[
            {"type":"text","text":"first ".repeat(2000)},
            {"type":"image","data":"YQ==","mimeType":"image/png"},
            {"type":"text","text":"middle ".repeat(2000)},
            {"type":"image","data":"Yg==","mimeType":"image/png"},
            {"type":"text","text":"last caption"},
        ]}));
        let (output, structured) = project_result(&original, "fixture", "get", None).unwrap();
        assert!(structured);
        let value: Value = serde_json::from_str(&output).unwrap();
        let blocks = &value["data"]["content"];
        assert!(blocks[0]["text"].as_str().unwrap().contains("truncated"));
        assert_eq!(blocks[1]["data"], "YQ==");
        assert!(blocks[2]["text"].as_str().unwrap().contains("middle"));
        assert_eq!(blocks[3]["data"], "Yg==");
        assert_eq!(blocks[4]["text"], "last caption");
    }

    #[test]
    fn mcp_model_content_detects_the_local_cli_file_tools() {
        use pi_rs::Extension;
        let workspace = tempfile::tempdir().unwrap();
        let tools = pi_rs_coding_agent::coding::CodingTools::local(workspace.path()).unwrap();
        let mut request = ModelRequest {
            model: "fixture".into(),
            messages: vec![],
            max_output_tokens: 1,
            tools: tools.tools().iter().map(|tool| tool.spec()).collect(),
        };
        let local = FileReaders::from_request(&request);
        assert!(local.read && local.shell);
        let wrapper = pi_rs_coding_agent::coding::CodingTools::local(workspace.path())
            .unwrap()
            .with_read_operations(std::sync::Arc::new(
                pi_rs_coding_agent::coding::LocalReadOperations,
            ))
            .unwrap()
            .with_bash_operations(pi_rs_coding_agent::coding::create_local_bash_operations(None))
            .unwrap();
        // These are the same adapters used with remote operations. On Windows
        // a separate PowerShell tool stays local, even when bash is wrapped.
        request.tools = wrapper
            .tools()
            .iter()
            .map(|tool| tool.spec())
            .filter(|spec| spec.name == "read" || spec.name == "bash")
            .collect();
        let remote = FileReaders::from_request(&request);
        assert!(!remote.read && !remote.shell);
    }

    #[test]
    fn mcp_model_content_keeps_inline_output_without_usable_file_tools() {
        let long = "x".repeat(TEXT_PREVIEW_BYTES * 3);
        let original = json!({"content":[{"type":"text","text":long}]});
        for read in [false, true] {
            let output = project_result_with_files(
                &original,
                ToolOrigin {
                    server: "fixture",
                    member: "get",
                    resource_read: false,
                },
                None,
                FileReaders { read, shell: false },
            );
            assert_eq!(output, Some((long.clone(), false)));
        }
        let short_lines = "line\n".repeat(TEXT_PREVIEW_BYTES);
        let original = json!({"content":[{"type":"text","text":short_lines}]});
        let (output, _) = project_result_with_files(
            &original,
            ToolOrigin {
                server: "fixture",
                member: "get",
                resource_read: false,
            },
            None,
            FileReaders {
                read: true,
                shell: false,
            },
        )
        .unwrap();
        assert!(output.ends_with(" (read it with offset/limit)]"));
    }

    #[test]
    fn mcp_model_content_counts_crlf_in_the_read_page_budget() {
        let limit = pi_rs_coding_agent::coding::READ_PAGE_BYTES;
        let body = format!("{}\r\nlast line", "x".repeat(limit));
        let original = json!({"content":[{"type":"text","text":body}]});
        let owner = ToolOrigin {
            server: "fixture",
            member: "get",
            resource_read: false,
        };
        let project = |readers| project_result_with_files(&original, owner, None, readers);
        assert_eq!(
            project(FileReaders {
                read: true,
                shell: false
            }),
            Some((body, false))
        );
        let (preview, _) = project(FileReaders {
            read: true,
            shell: true,
        })
        .unwrap();
        assert!(preview.ends_with(" (read byte ranges with the local shell)]"));
    }

    #[test]
    fn mcp_model_content_uses_private_files_and_replaces_modified_copies() {
        assert_eq!(
            resource_extension("mock://example/a.pdf?param=value"),
            ".pdf"
        );
        assert_eq!(
            resource_extension("mock://example/../../a.unusual-extension"),
            ".bin"
        );
        let mut outputs = ResourceOutputs::default();
        assert!(
            outputs
                .save(&vec![0; MAX_MODEL_CONTENT_BYTES + 1], ".bin")
                .is_err()
        );
        let file = outputs.save(b"hello", ".pdf").unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), b"hello");
        assert_eq!(outputs.save(b"hello", ".pdf").unwrap(), file);
        std::fs::write(&file, b"changed").unwrap();
        let restored = outputs.save(b"hello", ".pdf").unwrap();
        assert_ne!(file, restored);
        assert_eq!(std::fs::read(&restored).unwrap(), b"hello");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(restored.metadata().unwrap().permissions().mode() & 0o077, 0);
        }
        drop(outputs);
        assert!(!restored.exists());
    }

    #[test]
    fn mcp_model_content_preserves_binary_and_projects_structured_fallback_and_errors() {
        let binary = tool_content(json!({"content":[{"type":"resource","resource":{
            "uri":"mock://binary","mimeType":"application/octet-stream","blob":"YQ==",
        }}]}));
        let (output, structured) = project_result(&binary, "fixture", "get", None).unwrap();
        let path = output
            .strip_prefix("[Binary resource mock://binary (application/octet-stream, 1B) saved to ")
            .and_then(|output| output.strip_suffix(']'))
            .unwrap();
        assert!(!structured);
        let workspace = tempfile::tempdir().unwrap();
        let tools = pi_rs_coding_agent::coding::CodingTools::local(workspace.path()).unwrap();
        let readable = tools.resolve_read_path(std::path::Path::new(path)).unwrap();
        assert_eq!(std::fs::read(readable).unwrap(), b"a");
        assert_eq!(
            project_result(&binary, "fixture", "get", None),
            Some((output, false))
        );
        let read = tool_content(json!({"contents":[{"uri":"mock://notes","text":"contents"}]}));
        assert_eq!(
            project_result(&read, "fixture", "read_resource", None),
            Some(("contents".into(), false))
        );
        assert_eq!(project_result(&read, "fixture", "other", None), None);
        let data_only = tool_content(json!({"content":[],"structuredContent":{"a":1}}));
        assert_eq!(
            project_result(&data_only, "fixture", "get", None),
            Some(("{\n  \"a\": 1\n}".into(), false))
        );
        let with_error_text = tool_content(json!({
            "content":[{"type":"text","text":"try again later"}],"isError":true
        }));
        assert_eq!(
            project_result(&with_error_text, "fixture", "get", None),
            Some((
                "MCP tool fixture/get returned an error\ntry again later".into(),
                false
            ))
        );
        let error_only = tool_content(json!({"content":[],"isError":true}));
        assert_eq!(
            project_result(&error_only, "fixture", "get", None),
            Some(("MCP tool fixture/get returned an error".into(), false))
        );
    }
}
