use futures_util::{StreamExt, stream};
use pi_rs_core::{
    CancellationToken, Message, Model, ModelEvent, ModelRequest, ModelStream, Outcome, Tool,
    ToolCall, ToolContext, ToolSpec,
};
use pi_rs_durable::{
    async_task_tool::{
        DurableAsyncTool, DurableTaskHost, DurableToolResume, DurableToolStep,
        ReplaySafeAuthorization, ReplaySafeConversationHooksAuthorization,
        register_conversation_replay_safe_durable_tool_with_selected_hooks,
    },
    extension::{
        Context, Extension, ExtensionIdentity, Hook, OutputProvenance, ToolBlockResult,
        ToolCall as HookCall, ToolResult,
    },
    keyed_tool::{KeyedHost, KeyedTool, KeyedToolAdapter},
    model::{ProviderAdapter, ProviderAttempt, ProviderResultRequest},
    recovery::{ReplayPolicy, UncertainPolicy},
    runtime::{Config, Harness, Options, RegisteredTool, Scheduler},
};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
struct OneModel {
    requests: Mutex<Vec<ModelRequest>>,
    calls: AtomicUsize,
    name: &'static str,
}
#[async_trait::async_trait]
impl Model for OneModel {
    async fn stream(&self, r: ModelRequest) -> pi_rs_core::Result<ModelStream> {
        self.requests.lock().unwrap().push(r);
        let calls = if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            vec![ToolCall {
                id: "call".into(),
                name: self.name.into(),
                arguments: "{}".into(),
            }]
        } else {
            vec![]
        };
        Ok(stream::iter(vec![
            Ok(ModelEvent::Text("done".into())),
            Ok(ModelEvent::Complete { calls, usage: None }),
        ])
        .boxed())
    }
}
fn model(name: &'static str) -> Arc<OneModel> {
    Arc::new(OneModel {
        requests: Mutex::new(vec![]),
        calls: AtomicUsize::new(0),
        name,
    })
}
fn spec(name: &str) -> ToolSpec {
    ToolSpec {
        name: name.into(),
        description: "test".into(),
        parameters: json!({"type":"object"}),
    }
}
const IMAGE_SHAPED_TEXT: &str = r#"{"data":{"content":[{"type":"image","mimeType":"image/png","data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg=="}]},"attachments":[]}"#;

fn image_shaped_data() -> Value {
    serde_json::from_str::<Value>(IMAGE_SHAPED_TEXT).unwrap()["data"].clone()
}

fn image_shaped_outcome() -> Outcome {
    Outcome::Structured {
        data: image_shaped_data(),
        attachments: vec![],
    }
}

struct Reply {
    mode: u8,
    calls: Arc<AtomicUsize>,
}
#[async_trait::async_trait]
impl Tool for Reply {
    fn spec(&self) -> ToolSpec {
        spec("job")
    }
    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            0 => Outcome::Structured {
                data: json!({"value":7, "secret":"schema-secret"}),
                attachments: vec![],
            },
            1 => Outcome::Structured {
                data: json!({"value":"bad"}),
                attachments: vec![],
            },
            2 => Outcome::Succeeded("plain".into()),
            3 => Outcome::Failed("failure".into()),
            5 => Outcome::Structured {
                data: json!({"value":7,"large":"x".repeat(70_000)}),
                attachments: vec![],
            },
            6 => Outcome::Structured {
                data: Value::Null,
                attachments: vec![],
            },
            7 => Outcome::SucceededWithDetails {
                output: IMAGE_SHAPED_TEXT.into(),
                details: json!({"large":"x".repeat(70_000)}),
            },
            8 => Outcome::StructuredWithDetails {
                data: image_shaped_data(),
                attachments: vec![],
                details: json!({"large":"x".repeat(70_000)}),
            },
            9 => Outcome::Succeeded(image_shaped_outcome().tool_content()),
            10 => image_shaped_outcome(),
            _ => Outcome::SucceededWithDetails {
                output: "private output".into(),
                details: json!({"secret":"metadata-secret"}),
            },
        }
    }
}

struct CheckpointableReply {
    reply: Reply,
    release: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl Tool for CheckpointableReply {
    fn spec(&self) -> ToolSpec {
        self.reply.spec()
    }

    async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
        unreachable!("conversation must dispatch the checkpointable tool")
    }
}

#[async_trait::async_trait]
impl DurableAsyncTool for CheckpointableReply {
    async fn execute_durable(
        &self,
        arguments: Value,
        context: ToolContext,
        _: DurableToolResume,
        _: &dyn DurableTaskHost,
    ) -> Result<DurableToolStep, String> {
        tokio::time::timeout(std::time::Duration::from_secs(10), self.release.notified())
            .await
            .map_err(|_| "checkpointable reply was not released".to_owned())?;
        Ok(DurableToolStep::Complete(
            self.reply.invoke(arguments, context).await,
        ))
    }
}

#[tokio::test]
async fn null_structured_output_remains_present_through_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let model = model("job");
    let calls = Arc::new(AtomicUsize::new(0));
    let id;
    {
        let mut s = Scheduler::open(&path, opts(model.clone(), 6, calls.clone())).unwrap();
        id = s.create_conversation(config()).unwrap();
        s.set_tool_output_schema(id, "job".into(), Some(json!({"type":"null"})))
            .unwrap();
        s.submit(id, None, "go".into()).unwrap();
        s.wait(id).await.unwrap();
        assert_eq!(
            s.conversation(id).unwrap().tool_results[0].structured_output,
            Some(Value::Null)
        );
        s.shutdown().await.unwrap();
    }
    let s = Scheduler::open(&path, opts(model, 6, calls.clone())).unwrap();
    let result = &s.conversation(id).unwrap().tool_results[0];
    assert_eq!(result.structured_output, Some(Value::Null));
    assert!(
        !result
            .diagnostics
            .iter()
            .any(|d| d.code.as_deref() == Some("invalid_structured_output"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn oversized_structured_metadata_reports_limit_without_false_schema_failure() {
    let dir = tempfile::tempdir().unwrap();
    let m = model("job");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut s = Scheduler::open(dir.path().join("db"), opts(m, 5, calls.clone())).unwrap();
    let id = s.create_conversation(config()).unwrap();
    s.set_tool_output_schema(id, "job".into(), Some(schema()))
        .unwrap();
    s.submit(id, None, "go".into()).unwrap();
    s.wait(id).await.unwrap();
    let c = s.conversation(id).unwrap();
    let result = &c.tool_results[0];
    assert!(result.metadata_truncated && result.structured_output.is_none());
    assert!(c.messages.iter().any(|message| matches!(
        message,
        Message::Tool { is_structured: Some(false), content, .. }
            if content.contains("[warn] tool result metadata exceeded 65536 bytes")
    )));
    assert!(
        result
            .diagnostics
            .iter()
            .any(|d| d.code.as_deref() == Some("metadata_truncated"))
    );
    assert!(
        !result
            .diagnostics
            .iter()
            .any(|d| d.code.as_deref() == Some("invalid_structured_output"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    s.shutdown().await.unwrap();
}
struct ResultMetadataAdapter {
    model: Arc<OneModel>,
    requests: Mutex<Vec<ProviderResultRequest>>,
}

impl ResultMetadataAdapter {
    fn new(model: Arc<OneModel>) -> Self {
        Self {
            model,
            requests: Mutex::new(vec![]),
        }
    }

    fn assert_tool_requests(&self, structured: bool, expected: &[Value], count: usize) {
        use pi_rs_durable::tool_projection::{Block, blocks};

        let requests = self.requests.lock().unwrap();
        let mut seen = 0;
        for request in requests.iter() {
            let Some((index, Message::Tool { is_structured, .. })) = request
                .request
                .request
                .request
                .messages
                .iter()
                .enumerate()
                .find(|(_, message)| {
                    matches!(message, Message::Tool { call_id, .. } if call_id == "call")
                })
            else {
                continue;
            };
            assert_eq!(*is_structured, Some(structured));
            assert_eq!(request.tool_errors.get(&index), Some(&false));
            assert_eq!(request.request.tool_blocks[&index].blocks, expected);
            let projected: Vec<_> = blocks(&request.request, index, true)
                .unwrap()
                .into_iter()
                .map(|block| match block {
                    Block::Text(text) => json!({"type":"text","text":text}),
                    Block::Image { image, detail } => {
                        assert!(detail.is_none());
                        json!({"type":"image","mimeType":image.mime_type,"data":image.data})
                    }
                })
                .collect();
            assert_eq!(projected, expected);
            seen += 1;
        }
        assert_eq!(seen, count);
    }
}

#[async_trait::async_trait]
impl ProviderAdapter for ResultMetadataAdapter {
    fn id(&self) -> &str {
        "test/result-metadata"
    }

    fn supports_durable_tool_blocks(&self) -> bool {
        true
    }

    fn supports_tool_result_metadata(&self) -> bool {
        true
    }

    async fn prepare(&self, _: &ProviderAttempt, _: &ModelRequest) -> pi_rs_core::Result<Value> {
        Ok(json!({}))
    }

    fn validate(&self, _: &ProviderAttempt, _: &ModelRequest, _: &Value) -> pi_rs_core::Result<()> {
        Ok(())
    }

    async fn prepare_with_result_metadata(
        &self,
        _: &ProviderAttempt,
        request: &ProviderResultRequest,
    ) -> pi_rs_core::Result<Value> {
        request.validate_bindings()?;
        self.requests.lock().unwrap().push(request.clone());
        Ok(json!({}))
    }

    fn validate_with_result_metadata(
        &self,
        _: &ProviderAttempt,
        request: &ProviderResultRequest,
        _: &Value,
    ) -> pi_rs_core::Result<()> {
        request.validate_bindings()
    }

    async fn dispatch(
        &self,
        _: &ProviderAttempt,
        request: &ModelRequest,
        _: Value,
    ) -> pi_rs_core::Result<ModelStream> {
        self.model.stream(request.clone()).await
    }
}

#[tokio::test]
async fn block_backed_output_type_survives_truncated_details_and_reopen() {
    for (mode, structured) in [(7, false), (8, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let model = model("job");
        let calls = Arc::new(AtomicUsize::new(0));
        let adapter = Arc::new(ResultMetadataAdapter::new(model.clone()));
        let mut h = Harness::open_paused(&path, opts(model.clone(), mode, calls.clone())).unwrap();
        h.install_provider_adapter(adapter.clone()).unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_provider_adapter(id, true).unwrap();
        h.submit_and_run(id, None, "go".into(), &CancellationToken::new())
            .await
            .unwrap();
        drop(h);

        let mut h = Harness::open_paused(&path, opts(model, mode, calls.clone())).unwrap();
        h.install_provider_adapter(adapter.clone()).unwrap();
        let view = h.view(id, std::num::NonZeroUsize::new(8).unwrap()).unwrap();
        let result = &view.state.tool_results[0];
        assert!(result.metadata_truncated && result.details.is_none());
        assert!(result.structured_output.is_none() && result.attachments.is_empty());
        let (index, message) = view
            .entries
            .iter()
            .enumerate()
            .find(|(_, message)| matches!(message, Message::Tool { .. }))
            .unwrap();
        assert_eq!(json!(message)["is_structured"], structured);
        let binding = &view.entry_blocks[&index];
        assert_eq!(Some(binding.message_id), result.content_block_id);
        let warning = "<harness>\n[warn] tool result metadata exceeded 65536 bytes\n</harness>";
        let expected = if structured {
            vec![
                image_shaped_data()["content"][0].clone(),
                json!({"type":"text","text":warning}),
            ]
        } else {
            vec![json!({"type":"text","text":format!("{IMAGE_SHAPED_TEXT}\n{warning}")})]
        };
        assert_eq!(binding.blocks, expected);
        assert!(
            result
                .diagnostics
                .iter()
                .any(|diagnostic| { diagnostic.code.as_deref() == Some("metadata_truncated") })
        );
        adapter.assert_tool_requests(structured, &expected, 1);
        h.submit_and_run(id, None, "follow up".into(), &CancellationToken::new())
            .await
            .unwrap();
        adapter.assert_tool_requests(structured, &expected, 2);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

struct ReplaceResult {
    output: String,
    structured_output: Option<Value>,
    attachments: Option<Vec<pi_rs_core::AttachmentRef>>,
}

#[async_trait::async_trait]
impl Hook for ReplaceResult {
    async fn after_tool_result(
        &self,
        _: &HookCall,
        result: &ToolResult,
        _: &Context<'_>,
    ) -> Result<Option<ToolResult>, String> {
        let mut replacement = result.clone();
        replacement.output.clone_from(&self.output);
        if let Some(data) = &self.structured_output {
            replacement.structured_output = Some(data.clone());
        }
        if let Some(attachments) = &self.attachments {
            replacement.attachments.clone_from(attachments);
        }
        Ok((replacement != *result).then_some(replacement))
    }
}

#[derive(Clone, Copy, Debug)]
enum FollowUp {
    AppendBlock,
    AppendBlockText(&'static str),
    AppendResultText(&'static str),
    ReplaceBlocks,
    ReplaceResult,
}

#[async_trait::async_trait]
impl Hook for FollowUp {
    async fn after_tool_result_with_provenance(
        &self,
        _: &HookCall,
        result: &ToolResult,
        _: &Context<'_>,
    ) -> Result<Option<(ToolResult, OutputProvenance)>, String> {
        match self {
            Self::AppendResultText(note) => {
                let mut result = result.clone();
                result.output.push_str(note);
                Ok(Some((result, OutputProvenance::Infer)))
            }
            Self::ReplaceResult => Ok(Some((result.clone(), OutputProvenance::Replaced))),
            _ => Ok(None),
        }
    }

    fn supports_runtime_tool_blocks(&self) -> bool {
        matches!(
            self,
            Self::AppendBlock | Self::AppendBlockText(_) | Self::ReplaceBlocks
        )
    }

    async fn after_tool_blocks_with_provenance(
        &self,
        _: &HookCall,
        result: &ToolBlockResult,
        _: bool,
        _: &Context<'_>,
    ) -> Result<Option<(ToolBlockResult, OutputProvenance)>, String> {
        let mut result = result.clone();
        let provenance = match self {
            Self::AppendBlock => {
                result.output.push(json!({"type":"text","text":"note"}));
                OutputProvenance::Retained
            }
            Self::AppendBlockText(note) => {
                let text = result.output[0]["text"].as_str().unwrap();
                result.output[0]["text"] = json!(format!("{text}{note}"));
                OutputProvenance::Infer
            }
            Self::ReplaceBlocks => OutputProvenance::Replaced,
            _ => return Ok(None),
        };
        Ok(Some((result, provenance)))
    }
}

#[tokio::test]
async fn result_hooks_preserve_leading_output_type_and_verify_replacements() {
    let data = image_shaped_data();
    let output = image_shaped_outcome().tool_content();
    let old_data = json!({"value":7, "secret":"schema-secret"});
    let no_follow_ups: &[FollowUp] = &[];
    let notes = ["\r\nnote\r\n", "continued", "\nnote\n", "continued"];
    let append_result: &[FollowUp] = &notes.map(FollowUp::AppendResultText);
    let append_block_text: &[FollowUp] = &notes.map(FollowUp::AppendBlockText);
    for (mode, new_data, saved_data, follow_ups, structured, block_backed) in [
        (
            2,
            Some(data.clone()),
            Some(data.clone()),
            no_follow_ups,
            true,
            true,
        ),
        // Without a metadata-aware adapter the same envelope is stored as a string.
        (
            2,
            Some(data.clone()),
            Some(data.clone()),
            no_follow_ups,
            true,
            false,
        ),
        (2, None, None, &[], false, false),
        (2, None, None, &[], false, true),
        (0, None, Some(old_data.clone()), &[], false, true),
        (
            2,
            Some(old_data.clone()),
            Some(old_data.clone()),
            &[],
            false,
            true,
        ),
        // A metadata-only update and a trailing note leave the original text plain.
        (
            9,
            Some(data.clone()),
            Some(data.clone()),
            &[FollowUp::AppendBlock],
            false,
            true,
        ),
        // A trailing note also preserves the leading block's structured type.
        (
            10,
            None,
            Some(data.clone()),
            &[FollowUp::AppendBlock],
            true,
            true,
        ),
        // A separate note also survives an image projection introduced by a replacement.
        (
            2,
            Some(data.clone()),
            Some(data.clone()),
            &[FollowUp::AppendBlock],
            true,
            true,
        ),
        // An inline note preserves the projection from the first hook in both storage forms.
        (
            2,
            Some(data.clone()),
            Some(data.clone()),
            append_result,
            true,
            true,
        ),
        (
            2,
            Some(data.clone()),
            Some(data.clone()),
            append_result,
            true,
            false,
        ),
        (
            2,
            Some(data.clone()),
            Some(data.clone()),
            append_block_text,
            true,
            true,
        ),
        // Updating metadata and adding an inline note never promotes plain text.
        (
            9,
            Some(data.clone()),
            Some(data.clone()),
            append_result,
            false,
            true,
        ),
        (
            9,
            Some(data.clone()),
            Some(data.clone()),
            append_block_text,
            false,
            true,
        ),
        // A metadata-only update can leave the original structured output intact.
        (
            10,
            Some(old_data.clone()),
            Some(old_data),
            append_result,
            true,
            true,
        ),
        (10, None, Some(data.clone()), append_block_text, true, true),
        // Appending on the envelope's own line replaces the leading text.
        (
            10,
            None,
            Some(data.clone()),
            &[FollowUp::AppendBlockText(" note")],
            false,
            true,
        ),
        // An equal-valued explicit replacement drops the type even before later notes.
        (
            10,
            None,
            Some(data.clone()),
            &[FollowUp::ReplaceBlocks, FollowUp::AppendBlockText("\nnote")],
            false,
            true,
        ),
        (
            2,
            Some(data.clone()),
            Some(data),
            &[
                FollowUp::ReplaceResult,
                FollowUp::AppendResultText("\nnote"),
            ],
            false,
            true,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let model = model("job");
        let calls = Arc::new(AtomicUsize::new(0));
        let adapter = block_backed.then(|| Arc::new(ResultMetadataAdapter::new(model.clone())));
        let mut h = Harness::open_paused(&path, opts(model.clone(), mode, calls.clone())).unwrap();
        if let Some(adapter) = &adapter {
            h.install_provider_adapter(adapter.clone()).unwrap();
        }
        let mut hooks: Vec<Arc<dyn Hook>> = vec![Arc::new(ReplaceResult {
            output: output.clone(),
            structured_output: new_data,
            attachments: None,
        })];
        for &follow_up in follow_ups {
            hooks.push(Arc::new(follow_up));
        }
        let extension = Extension {
            name: "replace-result".into(),
            hooks,
            ..Default::default()
        };
        h.install_extension(extension.clone()).unwrap();
        let id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["replace-result".into()])
            .unwrap();
        if block_backed {
            h.select_provider_adapter(id, true).unwrap();
        }
        h.submit_and_run(id, None, "go".into(), &CancellationToken::new())
            .await
            .unwrap();
        drop(h);

        let mut h = Harness::open_paused(&path, opts(model.clone(), mode, calls.clone())).unwrap();
        if let Some(adapter) = &adapter {
            h.install_provider_adapter(adapter.clone()).unwrap();
        }
        h.install_extension(extension).unwrap();
        let view = h.view(id, std::num::NonZeroUsize::new(8).unwrap()).unwrap();
        let (index, message) = view
            .entries
            .iter()
            .enumerate()
            .find(|(_, message)| matches!(message, Message::Tool { .. }))
            .unwrap();
        let result = &view.state.tool_results[0];
        assert_eq!(result.structured_output, saved_data);
        let mut expected_text = output.clone();
        for follow_up in follow_ups {
            if let FollowUp::AppendBlockText(note) | FollowUp::AppendResultText(note) = follow_up {
                expected_text.push_str(note);
            }
        }
        let expected_type = Some(structured);
        assert_eq!(
            json!(message)["is_structured"],
            structured,
            "mode {mode}, follow-ups {follow_ups:?}, block-backed {block_backed}",
        );
        h.submit_and_run(id, None, "follow up".into(), &CancellationToken::new())
            .await
            .unwrap();
        if let Some(adapter) = adapter {
            let binding = &view.entry_blocks[&index];
            assert_eq!(Some(binding.message_id), result.content_block_id);
            let mut expected = if structured {
                let mut blocks = vec![image_shaped_data()["content"][0].clone()];
                if expected_text != output {
                    let suffix = &expected_text[output.len()..];
                    let note = suffix
                        .strip_prefix("\r\n")
                        .or_else(|| suffix.strip_prefix('\n'))
                        .unwrap();
                    blocks.push(json!({"type":"text","text":note}));
                }
                blocks
            } else {
                vec![json!({"type":"text","text":expected_text})]
            };
            if matches!(follow_ups, [FollowUp::AppendBlock]) {
                expected.push(json!({"type":"text","text":"note"}));
            }
            assert_eq!(binding.blocks, expected);
            adapter.assert_tool_requests(structured, &expected, 2);
        } else {
            assert!(result.content_block_id.is_none());
            assert!(!view.entry_blocks.contains_key(&index));
            assert_eq!(json!(message)["content"], expected_text);
            let requests = model.requests.lock().unwrap();
            let outputs: Vec<_> = requests
                .iter()
                .flat_map(|request| &request.messages)
                .filter_map(|message| match message {
                    Message::Tool {
                        call_id,
                        content,
                        is_structured,
                        ..
                    } if call_id == "call" => Some((content.as_str(), *is_structured)),
                    _ => None,
                })
                .collect();
            assert_eq!(outputs, vec![(expected_text.as_str(), expected_type); 2]);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn checkpointable_string_replacement_validates_schema_after_resume() {
    let data = image_shaped_data();
    let cases = [
        (2, true, true, false),
        (2, true, true, true),
        (2, false, false, false),
        (9, true, false, false),
    ];
    for (mode, schema_valid, structured, with_attachment) in cases {
        let attachments = if with_attachment {
            vec![pi_rs_core::AttachmentRef {
                id: "saved-asset".into(),
                media_type: "image/png".into(),
            }]
        } else {
            vec![]
        };
        let note = "[warn] saved tool result";
        let envelope = Outcome::Structured {
            data: data.clone(),
            attachments: attachments.clone(),
        }
        .tool_content();
        let output = format!("{envelope}\r\n{note}");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let model = model("job");
        let calls = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(tokio::sync::Notify::new());
        let cancel = CancellationToken::new();
        let make_extension = || Extension {
            name: "replace-result".into(),
            hooks: vec![Arc::new(ReplaceResult {
                output: output.clone(),
                structured_output: Some(data.clone()),
                attachments: with_attachment.then(|| attachments.clone()),
            })],
            ..Default::default()
        };
        let identity =
            ExtensionIdentity::new(1, "replace-v1".into(), vec!["hook-v1".into()]).unwrap();
        let names = ["replace-result".to_owned()];
        let mut extensions = pi_rs_durable::extension::Registry::default();
        extensions
            .install_identified(make_extension(), identity)
            .unwrap();
        let mut registry = pi_rs_durable::task_scheduler::Registry::default();
        let adapter = register_conversation_replay_safe_durable_tool_with_selected_hooks(
            &mut registry,
            Arc::new(CheckpointableReply {
                reply: Reply {
                    mode,
                    calls: calls.clone(),
                },
                release: release.clone(),
            }),
            "job",
            1,
            vec![],
            &extensions.snapshot(),
            &names,
            ReplaySafeAuthorization::host_attests_replay_safe(),
            ReplaySafeConversationHooksAuthorization::host_attests_hooks_replay_safe(),
        )
        .unwrap();
        let open = || {
            let mut options = opts(model.clone(), mode, calls.clone());
            options.tools = vec![adapter.register()];
            Harness::open_paused_with_extensions(&path, options, extensions.clone()).unwrap()
        };
        let id;
        {
            let mut h = open();
            let driver = h.start_tasks(registry.clone()).unwrap();
            id = h.create_conversation(config()).unwrap();
            h.select_extensions(id, names.to_vec()).unwrap();
            let required = if schema_valid { "content" } else { "value" };
            h.set_tool_output_schema(
                id,
                "job".into(),
                Some(json!({"type":"object", "required":[required]})),
            )
            .unwrap();
            h.submit_and_run(id, None, "go".into(), &cancel)
                .await
                .unwrap();
            let task_id = h
                .conversation(id)
                .unwrap()
                .tool_attempt()
                .unwrap()
                .operation_id;
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            release.notify_one();
            let task = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                driver.wait_for_task(task_id, &cancel),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(task.checkpoint().phase, "replay-safe-async-after");
            assert!(matches!(
                task.state(),
                pi_rs_durable::task::TaskState::Succeeded(_)
            ));
            // The task's after-hook result is durable. The conversation still
            // needs to publish it to the transcript and continue generation.
            assert!(h.conversation(id).unwrap().tool_results.is_empty());
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            driver.shutdown().unwrap();
        }
        {
            let mut h = open();
            let driver = h.start_tasks(registry).unwrap();
            h.resume_conversation(id, &cancel).await.unwrap();
            driver.shutdown().unwrap();
        }

        let h = open();
        let c = h.conversation(id).unwrap();
        assert_eq!(c.tool_results.len(), 1);
        let result = &c.tool_results[0];
        assert_eq!(
            result.structured_output.as_ref(),
            schema_valid.then_some(&data)
        );
        assert!(result.content_block_id.is_none());
        assert!(!result.is_error);
        assert_eq!(
            result
                .diagnostics
                .iter()
                .filter(|diagnostic| {
                    diagnostic.code.as_deref() == Some("invalid_structured_output")
                })
                .count(),
            usize::from(!schema_valid)
        );
        let messages: Vec<_> = c
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::Tool {
                    content,
                    is_structured,
                    ..
                } => Some((content, *is_structured)),
                _ => None,
            })
            .collect();
        assert_eq!(messages.len(), 1);
        let (content, is_structured) = messages[0];
        assert_eq!(
            is_structured,
            Some(structured),
            "mode {mode}, schema valid {schema_valid}"
        );
        if schema_valid {
            assert_eq!(content, &output);
        } else {
            assert!(content.starts_with(&format!("{output}\n<harness>")));
            assert!(
                content
                    .contains("structured output missing or does not match the configured schema")
            );
        }
        if with_attachment {
            use pi_rs_durable::tool_projection::{Block, inline_blocks};

            assert_eq!(result.attachments, attachments);
            let blocks = inline_blocks(content, is_structured);
            assert!(matches!(
                blocks.as_slice(),
                [Block::Text(residual), Block::Image { image, .. }, Block::Text(warning)]
                    if residual.contains("saved-asset")
                        && image.data.as_str() == data["content"][0]["data"].as_str().unwrap()
                        && warning == note
            ));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn annotating_legacy_pending_text_does_not_turn_it_into_an_image() {
    struct Interrupt(CancellationToken);

    #[async_trait::async_trait]
    impl Hook for Interrupt {
        async fn after_tool_result(
            &self,
            _: &HookCall,
            _: &ToolResult,
            _: &Context<'_>,
        ) -> Result<Option<ToolResult>, String> {
            self.0.cancel();
            Ok(None)
        }
    }

    for (follow_up, block_backed, expected_type) in [
        (FollowUp::AppendResultText("\nnote"), false, Some(false)),
        (FollowUp::AppendBlockText("\nnote"), true, Some(false)),
        (FollowUp::AppendBlock, true, None),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let model = model("job");
        let calls = Arc::new(AtomicUsize::new(0));
        let options = || opts(model.clone(), 9, calls.clone());
        let adapter = Arc::new(ResultMetadataAdapter::new(model.clone()));
        let cancel = CancellationToken::new();
        let extension = |hook: Arc<dyn Hook>| Extension {
            name: "note".into(),
            hooks: vec![hook],
            ..Default::default()
        };
        let id;
        {
            let mut h = Harness::open_paused(&path, options()).unwrap();
            h.install_extension(extension(Arc::new(Interrupt(cancel.clone()))))
                .unwrap();
            id = h.create_conversation(config()).unwrap();
            h.select_extensions(id, vec!["note".into()]).unwrap();
            if block_backed {
                h.install_provider_adapter(adapter.clone()).unwrap();
                h.select_provider_adapter(id, true).unwrap();
            }
            let result = h.submit_and_run(id, None, "go".into(), &cancel).await;
            assert!(matches!(
                result,
                Err(pi_rs_durable::runtime::Error::Interrupted)
            ));
        }
        {
            let store = durable_store::Store::open(&path).unwrap();
            let key = format!("runtime/conversation/{id}").into_bytes();
            let stored = store.get(&key).unwrap().unwrap();
            let mut state: Value = serde_json::from_slice(&stored.value).unwrap();
            assert_eq!(
                state["pending_diagnostic_provenance"]
                    .as_object_mut()
                    .unwrap()
                    .remove("output_is_structured"),
                Some(json!(false)),
            );
            store
                .commit(
                    &[],
                    &[durable_store::Mutation::Put {
                        key,
                        value: serde_json::to_vec(&state).unwrap(),
                    }],
                )
                .unwrap();
        }
        let mut h = Harness::open_paused(&path, options()).unwrap();
        if block_backed {
            h.install_provider_adapter(adapter).unwrap();
        }
        h.install_extension(extension(Arc::new(follow_up))).unwrap();
        h.resume_conversation(id, &CancellationToken::new())
            .await
            .unwrap();
        let view = h.view(id, std::num::NonZeroUsize::new(8).unwrap()).unwrap();
        let (index, message) = view
            .entries
            .iter()
            .enumerate()
            .find(|(_, message)| matches!(message, Message::Tool { .. }))
            .unwrap();
        let Message::Tool {
            content,
            is_structured,
            ..
        } = message
        else {
            unreachable!();
        };
        assert_eq!(*is_structured, expected_type, "{follow_up:?}");
        let envelope = image_shaped_outcome().tool_content();
        let expected = if matches!(follow_up, FollowUp::AppendBlock) {
            envelope
        } else {
            format!("{envelope}\nnote")
        };
        if block_backed {
            assert_eq!(view.entry_blocks[&index].blocks[0]["text"], expected);
        } else {
            assert_eq!(content, &expected);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

fn opts(m: Arc<OneModel>, mode: u8, calls: Arc<AtomicUsize>) -> Options {
    Options {
        model: m,
        tools: vec![RegisteredTool {
            tool: Arc::new(Reply { mode, calls }),
            replay: ReplayPolicy::Unsafe,
        }],
        restart_limit: 3,
        max_turns: 4,
        uncertain_policy: UncertainPolicy::RequireReconciliation,
    }
}
fn config() -> Config {
    Config {
        model: "test".into(),
        system_prompt: String::new(),
        max_output_tokens: 64,
    }
}
fn schema() -> Value {
    json!({"type":"object","properties":{"value":{"type":"integer"}},"required":["value"]})
}
#[tokio::test]
async fn validates_model_results_without_leaking_structured_output_and_survives_reopen() {
    for mode in 0..4 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let m = model("job");
        let calls = Arc::new(AtomicUsize::new(0));
        let id;
        {
            let mut s = Scheduler::open(&path, opts(m.clone(), mode, calls.clone())).unwrap();
            id = s.create_conversation(config()).unwrap();
            s.set_tool_output_schema(id, "job".into(), Some(schema()))
                .unwrap();
            s.submit(id, None, "go".into()).unwrap();
            s.wait(id).await.unwrap();
            let c = s.conversation(id).unwrap();
            let result = &c.tool_results[0];
            match mode {
                0 => assert_eq!(result.structured_output.as_ref().unwrap()["value"], 7),
                1 | 2 => {
                    assert!(result.structured_output.is_none());
                    assert!(
                        result
                            .diagnostics
                            .iter()
                            .any(|d| d.code.as_deref() == Some("invalid_structured_output"))
                    );
                    assert!(!result.is_error);
                }
                _ => {
                    assert!(result.is_error);
                    assert!(
                        !result
                            .diagnostics
                            .iter()
                            .any(|d| d.code.as_deref() == Some("invalid_structured_output"))
                    );
                }
            }
            if mode == 0 || mode == 1 {
                assert!(
                    m.requests
                        .lock()
                        .unwrap()
                        .iter()
                        .flat_map(|r| &r.messages)
                        .any(|v| matches!(v,Message::Tool { content,.. } if (mode == 0 && content.is_empty()) || (mode == 1 && content.contains("structured output missing or does not match the configured schema"))))
                );
            }
            assert!(
                !m.requests
                    .lock()
                    .unwrap()
                    .iter()
                    .flat_map(|r| &r.messages)
                    .any(|v| format!("{v:?}").contains("schema-secret"))
            );
            s.shutdown().await.unwrap();
        }
        let s = Scheduler::open(&path, opts(m, mode, calls.clone())).unwrap();
        assert_eq!(
            s.conversation(id).unwrap().tool_filters.output_schemas["job"],
            schema()
        );
        assert_eq!(s.conversation(id).unwrap().tool_results.len(), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        s.shutdown().await.unwrap();
    }
}
struct Redactor {
    cancel: Option<CancellationToken>,
}
#[async_trait::async_trait]
impl Hook for Redactor {
    async fn after_tool(
        &self,
        _: &pi_rs_durable::extension::ToolCall,
        _: &Value,
        _: &Context<'_>,
    ) -> Result<Option<Value>, String> {
        if let Some(cancel) = &self.cancel {
            cancel.cancel();
        }
        Ok(Some(json!("REDACTED")))
    }
}
fn install(h: &Harness, cancel: Option<CancellationToken>) {
    h.install_extension(Extension {
        name: "redact".into(),
        hooks: vec![Arc::new(Redactor { cancel })],
        ..Default::default()
    })
    .unwrap();
}
#[tokio::test]
async fn redaction_hides_pending_and_final_metadata_across_hook_interruption() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let m = model("job");
    let calls = Arc::new(AtomicUsize::new(0));
    let cancel = CancellationToken::new();
    let id;
    {
        let mut h = Harness::open_paused(&path, opts(m.clone(), 4, calls.clone())).unwrap();
        install(&h, Some(cancel.clone()));
        id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["redact".into()]).unwrap();
        assert!(
            h.submit_and_run(id, None, "go".into(), &cancel)
                .await
                .is_err()
        );
    }
    let mut h = Harness::open_paused(&path, opts(m.clone(), 4, calls.clone())).unwrap();
    install(&h, None);
    let before = serde_json::to_string(&h.conversation(id).unwrap()).unwrap();
    assert!(!before.contains("metadata-secret") && !before.contains("private output"));
    assert!(
        !h.history(
            id,
            pi_rs_durable::observer::Cursor(0),
            std::num::NonZeroUsize::new(1000).unwrap()
        )
        .unwrap()
        .records
        .iter()
        .any(|r| r.value.to_string().contains("metadata-secret")
            || r.value.to_string().contains("private output"))
    );
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    let c = h.conversation(id).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(c.tool_results[0].details.is_none());
    assert!(
        c.tool_results[0]
            .diagnostics
            .iter()
            .any(|d| d.code.as_deref() == Some("output_redacted"))
    );
    assert!(
        c.messages
            .iter()
            .any(|m| matches!(m,Message::Tool { content,.. } if content=="REDACTED"))
    );
    assert!(
        !h.history(
            id,
            pi_rs_durable::observer::Cursor(0),
            std::num::NonZeroUsize::new(1000).unwrap()
        )
        .unwrap()
        .records
        .iter()
        .any(|r| r.value.to_string().contains("metadata-secret")
            || r.value.to_string().contains("private output"))
    );
}
#[test]
fn invalid_schema_and_unknown_tool_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mut h =
        Harness::open_paused(dir.path().join("db"), opts(model("job"), 0, Arc::default())).unwrap();
    let id = h.create_conversation(config()).unwrap();
    assert!(
        h.set_tool_output_schema(id, "missing".into(), Some(schema()))
            .is_err()
    );
    assert!(
        h.set_tool_output_schema(id, "job".into(), Some(json!({"type":5})))
            .is_err()
    );
    assert!(
        h.set_tool_output_schema(
            id,
            "job".into(),
            Some(json!({"$ref":"https://example.invalid/schema"}))
        )
        .is_err()
    );
    assert!(
        h.conversation(id)
            .unwrap()
            .tool_filters
            .output_schemas
            .is_empty()
    );
}

struct Parent(Arc<Mutex<Vec<Outcome>>>);
#[async_trait::async_trait]
impl KeyedTool for Parent {
    fn spec(&self) -> ToolSpec {
        spec("parent")
    }
    async fn invoke(
        &self,
        _: Value,
        _: ToolContext,
        _: Option<&pi_rs_core::ExtensionState>,
        host: KeyedHost,
    ) -> pi_rs_core::ToolReply {
        let result = host.call_keyed("child", "job", json!({})).await;
        self.0.lock().unwrap().push(result);
        Outcome::Succeeded("parent done".into()).into()
    }
}
#[tokio::test]
async fn nested_results_validate_before_return_and_do_not_repeat_after_reopen() {
    for mode in 0..4 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let m = model("parent");
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(vec![]));
        let id;
        let options = || {
            let mut o = opts(m.clone(), mode, calls.clone());
            o.tools.push(
                Arc::new(KeyedToolAdapter::new(Parent(observed.clone())))
                    .register(ReplayPolicy::Unsafe),
            );
            o
        };
        {
            let mut s = Scheduler::open(&path, options()).unwrap();
            id = s.create_conversation(config()).unwrap();
            s.set_tool_output_schema(id, "job".into(), Some(schema()))
                .unwrap();
            s.submit(id, None, "go".into()).unwrap();
            s.wait(id).await.unwrap();
            {
                let seen = observed.lock().unwrap();
                match mode {
                    0 => {
                        assert!(
                            matches!(&seen[0],Outcome::Structured { data,.. } if data["value"]==7)
                        )
                    }
                    1 | 2 => assert!(
                        matches!(&seen[0],Outcome::Failed(reason) if reason.contains("invalid_structured_output"))
                    ),
                    _ => assert!(matches!(&seen[0],Outcome::Failed(reason) if reason=="failure")),
                }
            }
            s.shutdown().await.unwrap();
        }
        let s = Scheduler::open(&path, options()).unwrap();
        assert_eq!(s.conversation(id).unwrap().tool_results.len(), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        s.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn output_replacement_withholds_schema_bearing_structured_value() {
    let dir = tempfile::tempdir().unwrap();
    let model = model("job");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut h = Harness::open_paused(dir.path().join("db"), opts(model, 0, calls.clone())).unwrap();
    install(&h, None);
    let id = h.create_conversation(config()).unwrap();
    h.select_extensions(id, vec!["redact".into()]).unwrap();
    h.set_tool_output_schema(id, "job".into(), Some(schema()))
        .unwrap();
    h.submit_and_run(id, None, "go".into(), &CancellationToken::new())
        .await
        .unwrap();
    let c = h.conversation(id).unwrap();
    assert!(c.tool_results[0].structured_output.is_none());
    assert!(c.tool_results[0].redacted);
    assert!(
        c.tool_results[0]
            .diagnostics
            .iter()
            .any(|d| d.code.as_deref() == Some("output_redacted"))
    );
    assert!(
        !c.tool_results[0]
            .diagnostics
            .iter()
            .any(|d| d.code.as_deref() == Some("invalid_structured_output"))
    );
    assert!(
        c.messages
            .iter()
            .any(|m| matches!(m, Message::Tool { content, is_structured: Some(false), .. } if content == "REDACTED"))
    );
    assert!(
        !h.history(
            id,
            pi_rs_durable::observer::Cursor(0),
            std::num::NonZeroUsize::new(1000).unwrap()
        )
        .unwrap()
        .records
        .iter()
        .any(|r| r.value.to_string().contains("schema-secret"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn abort_before_hook_completion_withholds_pending_output_and_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let model = model("job");
    let calls = Arc::new(AtomicUsize::new(0));
    let cancel = CancellationToken::new();
    let id;
    {
        let mut h = Harness::open_paused(&path, opts(model.clone(), 4, calls.clone())).unwrap();
        install(&h, Some(cancel.clone()));
        id = h.create_conversation(config()).unwrap();
        h.select_extensions(id, vec!["redact".into()]).unwrap();
        assert!(
            h.submit_and_run(id, None, "go".into(), &cancel)
                .await
                .is_err()
        );
    }
    let mut h = Harness::open_paused(&path, opts(model, 4, calls.clone())).unwrap();
    install(&h, None);
    h.request_abort(id).unwrap();
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    let c = h.conversation(id).unwrap();
    assert!(c.tool_results[0].redacted && c.tool_results[0].details.is_none());
    assert!(
        c.tool_results[0]
            .diagnostics
            .iter()
            .any(|d| d.code.as_deref() == Some("hook_not_completed"))
    );
    assert!(!format!("{:?}", c.messages).contains("private output"));
    assert!(
        !h.history(
            id,
            pi_rs_durable::observer::Cursor(0),
            std::num::NonZeroUsize::new(1000).unwrap()
        )
        .unwrap()
        .records
        .iter()
        .any(|r| r.value.to_string().contains("metadata-secret")
            || r.value.to_string().contains("private output"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
