//! Provider-specific replay for content-only edits, built after tool-pair repair.
use crate::{ContentBlock, ContextContent, ModelApi, ModelMetadata, ProviderReplay, ToolCall};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// Stable, non-secret endpoint binding for edited replay.
pub fn endpoint_replay_scope(scope: &str, endpoint: &str) -> String {
    format!(
        "{scope}+endpoint-sha256:{:x}",
        Sha256::digest(endpoint.as_bytes())
    )
}

/// Replace provider-visible text while retaining the native reasoning and tool payloads.
pub(crate) fn replace_assistant_replay_text(
    metadata: &ModelMetadata,
    text: &str,
) -> Option<Box<ProviderReplay>> {
    let api = metadata.provider_api?;
    let mut replay = metadata.replay.clone()?;
    if !replay.supports_api(api) {
        return None;
    }
    if api == ModelApi::OpenaiCompletions && !replay.is_context_edit() {
        // Native chat-completions replay only carries reasoning. Its adapter
        // always reads the visible text from the assistant message separately.
        return Some(replay);
    }
    if matches!(
        api,
        ModelApi::OpenaiResponses | ModelApi::OpenaiCodexResponses
    ) && replay.openai_effort().is_some()
        && replay.blocks.iter().all(|block| {
            block.get("_pi_openai_effort").is_some() || block.get("_pi_context_edit_api").is_some()
        })
    {
        // Effort-only replay uses the assistant message's text and tool calls.
        return Some(replay);
    }
    if api == ModelApi::MistralConversations
        && let Some(parts) = replay
            .blocks
            .iter_mut()
            .find_map(|block| block.get_mut("mistral_content")?.as_array_mut())
    {
        let first_text = parts.iter().position(|part| part["type"] == "text");
        parts.retain(|part| part["type"] != "text");
        if !text.is_empty() {
            parts.insert(
                first_text.unwrap_or(parts.len()),
                json!({"type":"text","text":text}),
            );
        }
        return Some(replay);
    }
    let visible = |block: &Value| match api {
        ModelApi::AnthropicMessages => block["type"] == "text" && block["_pi_thinking"] != true,
        ModelApi::BedrockConverseStream => block["type"] == "text",
        ModelApi::PiMessages => {
            block["type"] == "text" && !(block["text"] == "" && block["textSignature"].is_string())
        }
        ModelApi::GoogleGenerativeAi | ModelApi::GoogleVertex => {
            block["text"].is_string()
                && block["thought"] != true
                && !(block["text"] == "" && block["thoughtSignature"].is_string())
        }
        ModelApi::GoogleInteractions => block["type"] == "model_output",
        ModelApi::OpenaiResponses | ModelApi::OpenaiCodexResponses => {
            block["type"] == "message" || block["role"] == "assistant"
        }
        ModelApi::OpenaiCompletions | ModelApi::MistralConversations => {
            block["type"] == "context_edit_text"
        }
    };
    let first_text = replay.blocks.iter().position(visible);
    replay.blocks.retain(|block| !visible(block));
    if !text.is_empty() {
        let position = first_text.unwrap_or_else(|| {
            replay
                .blocks
                .iter()
                .position(|block| {
                    block["type"] == "tool_use"
                        || block["type"] == "toolCall"
                        || block["type"] == "function_call"
                        || block["type"] == "custom_tool_call"
                        || block.get("functionCall").is_some()
                        || block.get("_pi_context_edit_api").is_some()
                })
                .unwrap_or(replay.blocks.len())
        });
        let block = match api {
            ModelApi::GoogleGenerativeAi | ModelApi::GoogleVertex => json!({"text":text}),
            ModelApi::GoogleInteractions => {
                json!({"type":"model_output","content":[{"type":"text","text":text}]})
            }

            ModelApi::OpenaiResponses | ModelApi::OpenaiCodexResponses => {
                json!({"role":"assistant","content":text})
            }
            ModelApi::OpenaiCompletions | ModelApi::MistralConversations => {
                json!({"type":"context_edit_text","text":text})
            }
            _ => json!({"type":"text","text":text}),
        };
        replay.blocks.insert(position, block);
    }
    (!replay.blocks.is_empty()).then_some(replay)
}

pub(crate) fn replacement_replay(
    replacement: &ContextContent,
    metadata: &ModelMetadata,
    calls: &[ToolCall],
) -> Option<Box<ProviderReplay>> {
    let ContextContent::Blocks(blocks) = replacement else {
        return None;
    };
    let api = metadata.provider_api?;
    if api == ModelApi::GoogleInteractions {
        return None;
    }
    let identity = if matches!(
        api,
        ModelApi::AnthropicMessages
            | ModelApi::GoogleGenerativeAi
            | ModelApi::GoogleVertex
            | ModelApi::OpenaiResponses
            | ModelApi::OpenaiCodexResponses
            | ModelApi::OpenaiCompletions
    ) {
        let identity = metadata.replay_identity.clone()?;
        if !identity.provider.contains("+endpoint-sha256:") {
            return None;
        }
        identity
    } else {
        metadata
            .replay_identity
            .clone()
            .or_else(|| metadata.replay.as_ref().map(|r| r.identity.clone()))
            .or_else(|| metadata.resolved_model.clone())?
    };
    let copilot = api == ModelApi::OpenaiCompletions
        && identity
            .provider
            .strip_prefix("github-copilot+endpoint-sha256:")
            .is_some_and(|digest| {
                digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())
            });
    let mut result = Vec::new();
    if api == ModelApi::PiMessages {
        // The gateway binds replay to its endpoint as well as provider and model.
        result.push(metadata.replay.as_ref()?.blocks.first()?.clone());
    }
    for block in blocks {
        let unsigned;
        let block = if let ContentBlock::Thinking {
            thinking,
            thinking_signature: Some(signature),
            redacted,
        } = block
            && signature.trim_start().starts_with('{')
            && let Ok(signature) = serde_json::from_str::<Value>(signature)
            && let Some(opaque) = signature.get("reasoning_opaque")
        {
            let field = signature.get("field");
            if copilot
                && let Some(opaque) = opaque.as_str().filter(|opaque| !opaque.is_empty())
                && field.is_none_or(|field| {
                    matches!(
                        field.as_str(),
                        Some("reasoning_content" | "reasoning" | "reasoning_text")
                    )
                })
            {
                result.push(json!({
                    "type":"context_edit_reasoning",
                    "text":thinking,
                    "field":field,
                    "opaque":opaque,
                }));
                continue;
            }
            // An opaque Copilot signature cannot serve as another provider's signature.
            unsigned = ContentBlock::Thinking {
                thinking: thinking.clone(),
                thinking_signature: None,
                redacted: *redacted,
            };
            &unsigned
        } else {
            block
        };
        let value = match (api, block) {
            (ModelApi::PiMessages, ContentBlock::ToolCall { id, .. })
                if !calls.iter().any(|call| call.id == *id) =>
            {
                None
            }
            (ModelApi::PiMessages, _) => serde_json::to_value(block).ok(),
            (ModelApi::AnthropicMessages, ContentBlock::Text { text, .. }) => {
                (!text.is_empty()).then(|| json!({"type":"text","text":text}))
            }
            (
                ModelApi::AnthropicMessages,
                ContentBlock::Thinking {
                    thinking,
                    thinking_signature,
                    redacted,
                },
            ) => {
                let signature = thinking_signature
                    .as_deref()
                    .filter(|s| !s.trim().is_empty());
                if *redacted {
                    signature.map(|s| json!({"type":"redacted_thinking","data":s}))
                } else if let Some(signature) = signature {
                    Some(json!({"type":"thinking","thinking":thinking,"signature":signature}))
                } else if !thinking.trim().is_empty() {
                    Some(json!({"type":"text","text":thinking,"_pi_thinking":true}))
                } else {
                    None
                }
            }
            (
                ModelApi::GoogleGenerativeAi | ModelApi::GoogleVertex,
                ContentBlock::Text {
                    text,
                    text_signature,
                },
            ) => {
                let mut part = json!({"text":text});
                if let Some(signature) = text_signature.as_deref().filter(|s| !s.is_empty()) {
                    part["thoughtSignature"] = json!(signature);
                }
                Some(part)
            }
            (
                ModelApi::GoogleGenerativeAi | ModelApi::GoogleVertex,
                ContentBlock::Thinking {
                    thinking,
                    thinking_signature,
                    redacted: _,
                },
            ) => {
                if thinking.trim().is_empty()
                    && thinking_signature.as_deref().unwrap_or("").is_empty()
                {
                    None
                } else {
                    let mut part = json!({"thought":true,"text":thinking});
                    if let Some(s) = thinking_signature.as_deref().filter(|s| !s.is_empty()) {
                        part["thoughtSignature"] = json!(s);
                    }
                    Some(part)
                }
            }
            (ModelApi::BedrockConverseStream, ContentBlock::Text { text, .. }) => {
                Some(json!({"type":"text","text":text}))
            }
            (
                ModelApi::BedrockConverseStream,
                ContentBlock::Thinking {
                    thinking,
                    thinking_signature,
                    redacted,
                },
            ) => {
                if *redacted {
                    thinking_signature
                        .as_ref()
                        .map(|s| json!({"type":"reasoning","redacted":s}))
                } else if !thinking.is_empty()
                    || thinking_signature
                        .as_deref()
                        .is_some_and(|signature| !signature.is_empty())
                {
                    Some(json!({"type":"reasoning","text":thinking,"signature":thinking_signature}))
                } else {
                    None
                }
            }
            (
                ModelApi::OpenaiResponses | ModelApi::OpenaiCodexResponses,
                ContentBlock::Text { text, .. },
            ) => Some(json!({"role":"assistant","content":text})),
            (
                ModelApi::OpenaiResponses | ModelApi::OpenaiCodexResponses,
                ContentBlock::Thinking {
                    thinking_signature, ..
                },
            ) => thinking_signature
                .as_deref()
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
                .filter(|v| v["type"] == "reasoning"),
            (
                ModelApi::OpenaiCompletions | ModelApi::MistralConversations,
                ContentBlock::Text { text, .. },
            ) => Some(json!({"type":"context_edit_text","text":text})),
            (
                ModelApi::OpenaiCompletions | ModelApi::MistralConversations,
                ContentBlock::Thinking {
                    thinking,
                    thinking_signature,
                    ..
                },
            ) => {
                let details = thinking_signature
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok())
                    .filter(Value::is_array);
                if !thinking.is_empty() || details.is_some() {
                    Some(
                        json!({"type":"context_edit_reasoning","text":thinking,"field":if details.is_some() { None } else { thinking_signature.as_deref() },"details":details}),
                    )
                } else {
                    None
                }
            }
            (
                _,
                ContentBlock::ToolCall {
                    id,
                    name,
                    arguments,
                    thought_signature,
                },
            ) if calls.iter().any(|call| call.id == *id) => match api {
                ModelApi::AnthropicMessages | ModelApi::BedrockConverseStream => {
                    Some(json!({"type":"tool_use","id":id,"name":name,"input":arguments}))
                }
                ModelApi::GoogleGenerativeAi | ModelApi::GoogleVertex => {
                    let mut part = json!({"functionCall":{"id":id,"name":name,"args":arguments}});
                    if let Some(signature) = thought_signature.as_deref().filter(|s| !s.is_empty())
                    {
                        part["thoughtSignature"] = json!(signature);
                    }
                    Some(part)
                }
                ModelApi::OpenaiResponses | ModelApi::OpenaiCodexResponses => Some(
                    json!({"type":"function_call","call_id":id,"name":name,"arguments":arguments.to_string()}),
                ),
                _ => None,
            },
            _ => None,
        };
        if let Some(value) = value {
            if api == ModelApi::AnthropicMessages
                && value["type"] == "text"
                && value.get("_pi_thinking").is_none()
                && let Some(previous) = result.last_mut()
                && previous["type"] == "text"
                && previous.get("_pi_thinking").is_none()
                && let (Some(before), Some(after)) =
                    (previous["text"].as_str(), value["text"].as_str())
                && (before.trim().is_empty() || after.trim().is_empty())
            {
                previous["text"] = json!(format!("{before}{after}"));
            } else {
                result.push(value);
            }
        }
    }
    // The chat-completions adapter constructs visible text and calls itself.
    if result.is_empty() || (api == ModelApi::PiMessages && result.len() == 1) {
        return None;
    }
    result.push(json!({"_pi_context_edit_api": api.as_str()}));
    Some(Box::new(ProviderReplay {
        identity,
        blocks: result,
    }))
}

#[cfg(test)]
mod tests {
    #[test]
    fn legacy_provider_blocks_stay_on_compatible_transports() {
        use crate::ModelApi::*;

        let replay = |blocks| crate::ProviderReplay {
            identity: crate::ResolvedModelIdentity {
                provider: "reused-provider".into(),
                model: "reused-model".into(),
            },
            blocks,
        };
        let anthropic =
            serde_json::json!({"type":"thinking","thinking":"private","signature":"sig"});
        let bedrock = serde_json::json!({"type":"reasoning","text":"private","signature":"sig"});
        let shared = serde_json::json!({"type":"tool_use","name":"read","input":{}});
        let mistral = serde_json::json!({"mistral_content":[{"type":"thinking","thinking":[]}]});
        let responses =
            serde_json::json!({"type":"reasoning","summary":[],"encrypted_content":"opaque"});

        assert!(replay(vec![anthropic.clone(), shared.clone()]).supports_api(AnthropicMessages));
        assert!(replay(vec![bedrock.clone(), shared]).supports_api(BedrockConverseStream));
        assert!(
            replay(vec![
                serde_json::json!({"type":"pi-rs:pi-messages-origin"}),
                anthropic.clone()
            ])
            .supports_api(PiMessages)
        );
        let chat = serde_json::json!({"type":"reasoning_content","text":"private"});
        assert!(replay(vec![mistral.clone(), chat.clone()]).supports_api(MistralConversations));
        assert!(replay(vec![chat.clone()]).supports_api(OpenaiCompletions));
        assert!(!replay(vec![chat]).supports_api(OpenaiResponses));
        assert!(
            !replay(vec![
                serde_json::json!({"type":"reasoning.encrypted","data":"private"})
            ])
            .supports_api(GoogleGenerativeAi)
        );
        assert!(
            !replay(vec![
                serde_json::json!({"type":"message","role":"assistant","content":[]})
            ])
            .supports_api(GoogleGenerativeAi)
        );
        assert!(replay(vec![responses.clone()]).supports_api(OpenaiResponses));
        for foreign in [anthropic, bedrock, mistral, responses] {
            assert!(!replay(vec![foreign]).supports_api(GoogleGenerativeAi));
        }
        let gemini = replay(vec![serde_json::json!({"thought":true,"text":"gemini"})]);
        assert!(gemini.supports_api(GoogleGenerativeAi));
        assert!(!gemini.supports_api(OpenaiResponses));
    }

    use super::*;
    use crate::{Event, MemoryStore, Message, ResolvedModelIdentity, Session, UsageReport};
    use uuid::Uuid;

    #[test]
    fn native_message_edit_keeps_responses_tool_fallback_for_effort_only_replay() {
        for api in [ModelApi::OpenaiResponses, ModelApi::OpenaiCodexResponses] {
            let replay = ProviderReplay {
                identity: ResolvedModelIdentity {
                    provider: "fixture".into(),
                    model: "fixture".into(),
                },
                blocks: vec![json!({"_pi_openai_effort":"high"})],
            };
            let metadata = ModelMetadata {
                provider_api: Some(api),
                replay: Some(Box::new(replay.clone())),
                ..ModelMetadata::default()
            };

            let edited = replace_assistant_replay_text(&metadata, "edited").unwrap();
            assert_eq!(edited.blocks, replay.blocks);
        }
    }

    #[test]
    fn native_message_edit_replaces_mistral_text_inside_replay_envelope() {
        let thinking = json!({"type":"thinking","thinking":[{"type":"text","text":"thought"}]});
        let metadata = ModelMetadata {
            provider_api: Some(ModelApi::MistralConversations),
            replay: Some(Box::new(ProviderReplay {
                identity: ResolvedModelIdentity {
                    provider: "fixture".into(),
                    model: "fixture".into(),
                },
                blocks: vec![json!({"mistral_content":[
                    {"type":"text","text":"first"},
                    thinking,
                    {"type":"text","text":"second"}
                ]})],
            })),
            ..ModelMetadata::default()
        };

        let replay = replace_assistant_replay_text(&metadata, "edited").unwrap();
        assert_eq!(
            replay.blocks,
            vec![json!({"mistral_content":[{"type":"text","text":"edited"},thinking]})],
        );
        let replay = replace_assistant_replay_text(&metadata, "").unwrap();
        assert_eq!(replay.blocks, vec![json!({"mistral_content":[thinking]})]);
    }

    #[test]
    fn native_message_edit_preserves_signed_provider_blocks() {
        for (api, visible, empty_signed, call, edited) in [
            (
                ModelApi::OpenaiCodexResponses,
                json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"old"}]}),
                json!({"type":"reasoning","encrypted_content":"opaque"}),
                json!({"type":"custom_tool_call","call_id":"call","name":"write","input":"payload"}),
                json!({"role":"assistant","content":"edited"}),
            ),
            (
                ModelApi::GoogleVertex,
                json!({"text":"old"}),
                json!({"text":"","thoughtSignature":"signed-empty"}),
                json!({"functionCall":{"id":"call","name":"read","args":{}},"thoughtSignature":"signed-call"}),
                json!({"text":"edited"}),
            ),
            (
                ModelApi::GoogleGenerativeAi,
                json!({"text":"old"}),
                json!({"text":"","thoughtSignature":"signed-empty"}),
                json!({"functionCall":{"id":"call","name":"read","args":{}},"thoughtSignature":"signed-call"}),
                json!({"text":"edited"}),
            ),
            (
                ModelApi::PiMessages,
                json!({"type":"text","text":"old"}),
                json!({"type":"text","text":"","textSignature":"signed-empty"}),
                json!({"type":"toolCall","id":"call","name":"read","arguments":{},"thoughtSignature":"signed-call"}),
                json!({"type":"text","text":"edited"}),
            ),
        ] {
            let mut blocks = vec![visible, empty_signed.clone(), call.clone()];
            let mut expected = vec![edited, empty_signed, call];
            if api == ModelApi::PiMessages {
                let origin = json!({"type":"pi-rs:pi-messages-origin"});
                blocks.insert(0, origin.clone());
                expected.insert(0, origin);
            }
            let metadata = ModelMetadata {
                provider_api: Some(api),
                replay: Some(Box::new(ProviderReplay {
                    identity: ResolvedModelIdentity {
                        provider: "fixture".into(),
                        model: "fixture".into(),
                    },
                    blocks,
                })),
                ..Default::default()
            };
            assert_eq!(
                replace_assistant_replay_text(&metadata, "edited")
                    .unwrap()
                    .blocks,
                expected
            );
        }
    }

    #[test]
    fn native_message_edit_preserves_signed_reasoning_and_tool_replay() {
        let reasoning = json!({"type":"thinking","thinking":"hidden","signature":"sealed"});
        let call = json!({"type":"tool_use","id":"call","name":"read","input":{"path":"file"}});
        let original = ModelMetadata {
            provider_api: Some(ModelApi::AnthropicMessages),
            replay: Some(Box::new(ProviderReplay {
                identity: ResolvedModelIdentity {
                    provider: "anthropic".into(),
                    model: "fixture".into(),
                },
                blocks: vec![
                    reasoning.clone(),
                    json!({"type":"text","text":"old"}),
                    call.clone(),
                    json!({"type":"text","text":"suffix"}),
                ],
            })),
            ..Default::default()
        };
        let replay = replace_assistant_replay_text(&original, "edited").unwrap();
        assert_eq!(
            replay.blocks,
            [reasoning, json!({"type":"text","text":"edited"}), call]
        );
        assert_eq!(original.replay.unwrap().identity, replay.identity);
    }

    #[test]
    fn bedrock_edited_empty_thinking_signature_survives_reopen() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let request_id = Uuid::new_v4();
        session
            .append(Event::ModelFinished {
                request_id,
                metadata: ModelMetadata {
                    provider_api: Some(ModelApi::BedrockConverseStream),
                    replay_identity: Some(ResolvedModelIdentity {
                        provider: "amazon-bedrock".into(),
                        model: "anthropic.claude-opus-5-5".into(),
                    }),
                    ..Default::default()
                },
                usage: UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: None,
            })
            .unwrap();
        let target = session
            .append(Event::Assistant {
                content: "old".into(),
                invocations: vec![],
                usage: None,
                request_id: Some(request_id),
            })
            .unwrap()
            .id;
        let replacement = serde_json::from_value(json!([
            {"type":"thinking","thinking":"","thinkingSignature":"sig"},
            {"type":"text","text":"edited"}
        ]))
        .unwrap();
        session.edit_context(target, Some(replacement)).unwrap();
        let reopened =
            Session::from_records(session.fork_records(session.head()).unwrap()).unwrap();
        for current in [&session, &reopened] {
            let messages = current.current_messages();
            let Message::Assistant {
                content,
                replay: Some(replay),
                ..
            } = &messages[0]
            else {
                panic!("missing replay")
            };
            assert_eq!(content, "edited");
            assert_eq!(
                replay.blocks[0],
                json!({"type":"reasoning","text":"","signature":"sig"})
            );
            assert_eq!(replay.blocks[1], json!({"type":"text","text":"edited"}));
        }
    }

    #[test]
    fn edited_thinking_survives_projection_and_reopen_with_order_and_signatures() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let request_id = Uuid::new_v4();
        session
            .append(Event::ModelFinished {
                request_id,
                metadata: ModelMetadata {
                    replay_identity: Some(ResolvedModelIdentity {
                        provider: endpoint_replay_scope(
                            "anthropic",
                            "https://api.example/messages",
                        ),
                        model: "claude".into(),
                    }),
                    provider_api: Some(ModelApi::AnthropicMessages),
                    ..Default::default()
                },
                usage: UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: None,
            })
            .unwrap();
        let target = session
            .append(Event::Assistant {
                content: "old".into(),
                invocations: vec![],
                usage: None,
                request_id: Some(request_id),
            })
            .unwrap()
            .id;
        let replacement: ContextContent = serde_json::from_value(json!([
            {"type":"thinking","thinking":"private","thinkingSignature":"sig"},
            {"type":"text","text":"visible"},
            {"type":"thinking","thinking":"","thinkingSignature":"opaque","redacted":true}
        ]))
        .unwrap();
        session.edit_context(target, Some(replacement)).unwrap();
        let fork = Session::from_records(session.fork_records(session.head()).unwrap()).unwrap();
        for session in [&session, &fork] {
            let messages = session.current_messages();
            let Message::Assistant {
                content,
                replay: Some(replay),
                ..
            } = &messages[0]
            else {
                panic!("missing replay")
            };
            assert_eq!(content, "visible");
            assert_eq!(
                replay.blocks,
                vec![
                    json!({"type":"thinking","thinking":"private","signature":"sig"}),
                    json!({"type":"text","text":"visible"}),
                    json!({"type":"redacted_thinking","data":"opaque"}),
                    json!({"_pi_context_edit_api":"anthropic-messages"})
                ]
            );
            assert_eq!(
                replay.identity.provider,
                endpoint_replay_scope("anthropic", "https://api.example/messages")
            );
        }
        session.checkout(target).unwrap();
        assert!(
            matches!(&session.current_messages()[0], Message::Assistant { content, replay: None, .. } if content == "old")
        );
    }

    #[test]
    fn deleting_tool_result_keeps_thinking_without_replaying_orphaned_call() {
        let mut session = Session::with_store(MemoryStore::default()).unwrap();
        let request_id = Uuid::new_v4();
        let operation_id = Uuid::new_v4();
        session
            .append(Event::ModelFinished {
                request_id,
                metadata: ModelMetadata {
                    provider_api: Some(ModelApi::AnthropicMessages),
                    replay_identity: Some(ResolvedModelIdentity {
                        provider: endpoint_replay_scope(
                            "anthropic",
                            "https://api.example/messages",
                        ),
                        model: "claude".into(),
                    }),
                    ..Default::default()
                },
                usage: UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: None,
            })
            .unwrap();
        let target = session
            .append(Event::Assistant {
                content: String::new(),
                usage: None,
                request_id: Some(request_id),
                invocations: vec![crate::Invocation {
                    operation_id,
                    call: ToolCall {
                        id: "call".into(),
                        name: "read".into(),
                        arguments: "{}".into(),
                    },
                }],
            })
            .unwrap()
            .id;
        let result = session
            .append(Event::ToolFinished {
                operation_id,
                outcome: crate::Outcome::Succeeded("ok".into()),
                states: Default::default(),
            })
            .unwrap()
            .id;
        let replacement = serde_json::from_value(json!([{"type":"thinking","thinking":"secret","thinkingSignature":"sig"},{"type":"toolCall","id":"call","name":"read","arguments":{}}])).unwrap();
        session.edit_context(target, Some(replacement)).unwrap();
        session.edit_context(result, None).unwrap();
        let messages = session.current_messages();
        let [
            Message::Assistant {
                calls,
                replay: Some(replay),
                ..
            },
        ] = messages.as_slice()
        else {
            panic!("missing thinking-only message")
        };
        assert!(calls.is_empty());
        assert_eq!(
            replay.blocks,
            vec![
                json!({"type":"thinking","thinking":"secret","signature":"sig"}),
                json!({"_pi_context_edit_api":"anthropic-messages"})
            ]
        );
    }

    #[test]
    fn replacement_replay_obeys_provider_formats_and_repaired_calls() {
        let replacement: ContextContent = serde_json::from_value(json!([
            {"type":"text","text":"before"},
            {"type":"thinking","thinking":"reason","thinkingSignature":"signature"},
            {"type":"toolCall","id":"missing","name":"read","arguments":{}},
            {"type":"text","text":"after"}
        ]))
        .unwrap();
        let metadata = |api| ModelMetadata {
            provider_api: Some(api),
            replay_identity: Some(ResolvedModelIdentity {
                provider: endpoint_replay_scope("scope", "https://example.com"),
                model: "model".into(),
            }),
            ..Default::default()
        };
        let google =
            replacement_replay(&replacement, &metadata(ModelApi::GoogleGenerativeAi), &[]).unwrap();
        assert_eq!(
            google.blocks,
            vec![
                json!({"text":"before"}),
                json!({"thought":true,"text":"reason","thoughtSignature":"signature"}),
                json!({"text":"after"}),
                json!({"_pi_context_edit_api":"google-generative-ai"})
            ]
        );
        assert!(google.supports_api(ModelApi::GoogleGenerativeAi));
        assert!(!google.supports_api(ModelApi::AnthropicMessages));
        let bedrock = replacement_replay(
            &replacement,
            &metadata(ModelApi::BedrockConverseStream),
            &[],
        )
        .unwrap();
        assert_eq!(
            bedrock.blocks[1],
            json!({"type":"reasoning","text":"reason","signature":"signature"})
        );
        assert!(bedrock.blocks.iter().all(|b| b["type"] != "tool_use"));
    }

    #[test]
    fn codex_replacement_keeps_text_around_signed_reasoning() {
        let reasoning = json!({"type":"reasoning","encrypted_content":"fixture"});
        let replacement: ContextContent = serde_json::from_value(json!([
            {"type":"text","text":"before"},
            {"type":"thinking","thinking":"reason","thinkingSignature":reasoning.to_string()},
            {"type":"text","text":"after"}
        ]))
        .unwrap();
        let metadata = ModelMetadata {
            provider_api: Some(ModelApi::OpenaiCodexResponses),
            replay_identity: Some(ResolvedModelIdentity {
                provider: endpoint_replay_scope(
                    "openai-codex",
                    "https://chatgpt.com/backend-api/codex/responses",
                ),
                model: "model".into(),
            }),
            ..Default::default()
        };
        let replay = replacement_replay(&replacement, &metadata, &[]).unwrap();
        assert_eq!(
            replay.blocks,
            [
                json!({"role":"assistant","content":"before"}),
                reasoning,
                json!({"role":"assistant","content":"after"}),
                json!({"_pi_context_edit_api":"openai-codex-responses"})
            ]
        );
    }

    #[test]
    fn chat_replacement_keeps_text_thinking_and_details_in_order() {
        let replacement: ContextContent = serde_json::from_value(json!([
            {"type":"text","text":"before"},
            {"type":"thinking","thinking":"signed","thinkingSignature":"[{\"type\":\"reasoning.text\",\"text\":\"signed\"}]"},
            {"type":"text","text":"middle"},
            {"type":"thinking","thinking":"ordinary"},
            {"type":"text","text":"after"}
        ])).unwrap();
        let metadata = ModelMetadata {
            provider_api: Some(ModelApi::OpenaiCompletions),
            replay_identity: Some(ResolvedModelIdentity {
                provider: endpoint_replay_scope("provider", "https://gateway/v1"),
                model: "model".into(),
            }),
            ..Default::default()
        };
        let replay = replacement_replay(&replacement, &metadata, &[]).unwrap();
        assert_eq!(
            replay
                .blocks
                .iter()
                .map(|b| b["type"].as_str().unwrap_or("marker"))
                .collect::<Vec<_>>(),
            [
                "context_edit_text",
                "context_edit_reasoning",
                "context_edit_text",
                "context_edit_reasoning",
                "context_edit_text",
                "marker"
            ]
        );
        assert_eq!(replay.blocks[1]["details"][0]["text"], "signed");
        assert_eq!(replay.blocks[3]["text"], "ordinary");
    }

    #[test]
    fn replacement_decodes_only_valid_copilot_signatures_with_endpoint_provenance() {
        let endpoint = "https://api.individual.githubcopilot.com/chat/completions";
        let scope = endpoint_replay_scope("github-copilot", endpoint);
        let replacement: ContextContent = serde_json::from_value(json!([
            {"type":"thinking","thinking":"Plan.","thinkingSignature":r#"{"field":"reasoning_text","reasoning_opaque":"first"}"#},
            {"type":"thinking","thinking":"","thinkingSignature":r#"{"reasoning_opaque":"latest"}"#},
            {"type":"thinking","thinking":"Keep text.","thinkingSignature":r#"{"field":null,"reasoning_opaque":"invalid-field"}"#},
            {"type":"thinking","thinking":"","thinkingSignature":r#"{"reasoning_opaque":""}"#},
            {"type":"thinking","thinking":"","thinkingSignature":r#"{"reasoning_opaque":42}"#},
            {"type":"text","text":"answer"}
        ])).unwrap();
        let metadata = |api, provider: String| ModelMetadata {
            provider_api: Some(api),
            replay_identity: Some(ResolvedModelIdentity {
                provider,
                model: "fixture".into(),
            }),
            ..Default::default()
        };
        let chat = ModelApi::OpenaiCompletions;
        let replay = replacement_replay(&replacement, &metadata(chat, scope.clone()), &[]).unwrap();
        assert_eq!(
            replay.blocks[..2],
            [
                json!({"type":"context_edit_reasoning","text":"Plan.","field":"reasoning_text","opaque":"first"}),
                json!({"type":"context_edit_reasoning","text":"","field":null,"opaque":"latest"}),
            ]
        );
        assert_eq!(replay.blocks.len(), 5);
        assert_eq!(replay.blocks[2]["text"], "Keep text.");
        assert!(replay.blocks[2].get("opaque").is_none());

        for (api, provider) in [
            (chat, endpoint_replay_scope("other", endpoint)),
            (chat, "github-copilot+endpoint-sha256:invalid".into()),
            (ModelApi::AnthropicMessages, scope),
        ] {
            let replay = replacement_replay(&replacement, &metadata(api, provider), &[]).unwrap();
            assert!(
                !serde_json::to_string(&replay.blocks)
                    .unwrap()
                    .contains("opaque")
            );
        }
        assert!(
            replacement_replay(&replacement, &metadata(chat, "github-copilot".into()), &[],)
                .is_none()
        );
    }

    #[test]
    fn anthropic_replacement_merges_whitespace_and_skips_empty() {
        let replacement: ContextContent = serde_json::from_value(json!([{"type":"text","text":""},{"type":"text","text":"first"},{"type":"text","text":" \n"},{"type":"text","text":"second"}])).unwrap();
        let metadata = ModelMetadata {
            provider_api: Some(ModelApi::AnthropicMessages),
            replay_identity: Some(ResolvedModelIdentity {
                provider: endpoint_replay_scope("anthropic", "https://one"),
                model: "m".into(),
            }),
            ..Default::default()
        };
        let replay = replacement_replay(&replacement, &metadata, &[]).unwrap();
        assert_eq!(replay.blocks[0], json!({"type":"text","text":"first \n"}));
        assert_eq!(replay.blocks[1], json!({"type":"text","text":"second"}));
    }

    #[test]
    fn google_replacement_keeps_text_and_tool_signatures_at_their_positions() {
        let replacement: ContextContent = serde_json::from_value(json!([
            {"type":"text","text":"a","textSignature":"text-sig"},
            {"type":"thinking","thinking":"hidden","thinkingSignature":"think-sig"},
            {"type":"toolCall","id":"c","name":"read","arguments":{},"thoughtSignature":"tool-sig"}
        ]))
        .unwrap();
        let metadata = ModelMetadata {
            provider_api: Some(ModelApi::GoogleGenerativeAi),
            replay_identity: Some(ResolvedModelIdentity {
                provider: endpoint_replay_scope("google", "https://one.example"),
                model: "gemini".into(),
            }),
            ..Default::default()
        };
        let call = ToolCall {
            id: "c".into(),
            name: "read".into(),
            arguments: "{}".into(),
        };
        let replay = replacement_replay(&replacement, &metadata, &[call]).unwrap();
        assert_eq!(
            replay.blocks[..3],
            [
                json!({"text":"a","thoughtSignature":"text-sig"}),
                json!({"thought":true,"text":"hidden","thoughtSignature":"think-sig"}),
                json!({"functionCall":{"id":"c","name":"read","args":{}},"thoughtSignature":"tool-sig"})
            ]
        );
        let mut old = metadata.clone();
        old.replay_identity.as_mut().unwrap().provider = "google".into();
        assert!(replacement_replay(&replacement, &old, &[]).is_none());
    }

    #[test]
    fn thinking_only_replacement_is_retained_and_old_json_defaults_work() {
        let old: ContentBlock =
            serde_json::from_value(json!({"type":"thinking","thinking":"x"})).unwrap();
        assert!(matches!(
            old,
            ContentBlock::Thinking {
                thinking_signature: None,
                redacted: false,
                ..
            }
        ));
        let replacement: ContextContent = serde_json::from_value(
            json!([{"type":"thinking","thinking":"","thinkingSignature":"opaque","redacted":true}]),
        )
        .unwrap();
        let metadata = ModelMetadata {
            provider_api: Some(ModelApi::AnthropicMessages),
            replay_identity: Some(ResolvedModelIdentity {
                provider: endpoint_replay_scope("anthropic", "https://api.example/messages"),
                model: "claude".into(),
            }),
            ..Default::default()
        };
        assert_eq!(
            replacement_replay(&replacement, &metadata, &[])
                .unwrap()
                .blocks,
            vec![
                json!({"type":"redacted_thinking","data":"opaque"}),
                json!({"_pi_context_edit_api":"anthropic-messages"})
            ]
        );
    }
}
