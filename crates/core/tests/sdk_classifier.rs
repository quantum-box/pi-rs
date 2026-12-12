use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use futures_util::stream;
use pi_rs_core::{
    BoolCriteria, CancellationToken, Classifier, ClassifierAnswer, ClassifierContext,
    ClassifierOptions, ClassifierQuestion, ClassifierRequest, ClassifierResult,
    ClassifierStopReason, Error, Event, Extension, ExtensionResult, ExtensionState, ImageContent,
    LifecycleEvent, Model, ModelEvent, ModelRequest, ModelStream, Outcome, Registry, Result,
    SessionBuilder, Tool, ToolCall, ToolContext, ToolHost, ToolSpec, UsageRecord,
};
use serde_json::json;

fn request() -> ClassifierRequest {
    ClassifierRequest {
        provider: "fixture".into(),
        model: "judge".into(),
        context: ClassifierContext {
            state: serde_json::from_value(json!({"subject": "sample"})).unwrap(),
            images: vec![ImageContent {
                data: "YQ==".into(),
                mime_type: "image/png".into(),
            }],
            questions: BTreeMap::from([(
                "question".into(),
                ClassifierQuestion::Bool {
                    instructions: "Does it match?".into(),
                    criteria: BoolCriteria {
                        when_true: "match".into(),
                        when_false: "different".into(),
                    },
                },
            )]),
        },
        options: ClassifierOptions {
            session_id: Some("fixture-session".into()),
            ..Default::default()
        },
    }
}

struct Fixture {
    calls: Mutex<Vec<CancellationToken>>,
    began: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl Classifier for Fixture {
    async fn classify(
        &self,
        request: &ClassifierRequest,
        cancellation: &CancellationToken,
    ) -> Result<ClassifierResult> {
        self.calls.lock().unwrap().push(cancellation.clone());
        if request.provider != "fixture" {
            return Err(Error::Config("unknown classifier provider".into()));
        }
        if request.model == "pending" {
            self.began.notify_one();
            return std::future::pending().await;
        }
        let input = serde_json::to_value(&request.context).unwrap();
        assert_eq!(input["images"][0]["type"], "image");
        assert_eq!(input["questions"]["question"]["criteria"]["true"], "match");
        assert_eq!(
            request.options.session_id.as_deref(),
            Some("fixture-session")
        );
        Ok(ClassifierResult {
            api: Some("fixture-classify".into()),
            provider: request.provider.clone(),
            model: request.model.clone(),
            answers: BTreeMap::from([(
                "question".into(),
                ClassifierAnswer::Bool { probability: 0.8 },
            )]),
            usage: None,
            response_id: Some("result".into()),
            stop_reason: ClassifierStopReason::Stop,
            error_message: None,
            timestamp: 1,
        })
    }
}

struct Chat;
#[async_trait::async_trait]
impl Model for Chat {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        let events = if request
            .messages
            .iter()
            .any(|message| matches!(message, pi_rs_core::Message::Tool { .. }))
        {
            vec![
                ModelEvent::Text("done".into()),
                ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                },
            ]
        } else {
            vec![ModelEvent::Complete {
                calls: vec![ToolCall {
                    id: "call".into(),
                    name: "judge".into(),
                    arguments: "{}".into(),
                }],
                usage: None,
            }]
        };
        Ok(Box::pin(stream::iter(events.into_iter().map(Ok))))
    }
}

#[derive(Default)]
struct NativeExtension {
    seen: Mutex<Vec<ClassifierResult>>,
}

#[async_trait::async_trait]
impl Extension for NativeExtension {
    fn id(&self) -> &str {
        "native-classifier-test"
    }
    fn handles_lifecycle(&self) -> bool {
        true
    }
    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(Judge)]
    }

    async fn lifecycle_with_host(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ExtensionResult<()> {
        if matches!(event, LifecycleEvent::AgentStart { .. }) {
            let result = host.classify(&request(), &CancellationToken::new()).await;
            assert!(host.supports_usage_records());
            let usage: UsageRecord = serde_json::from_value(json!({
                "kind":"classifier", "provider":result.provider, "model":result.model,
                "usage":{"input":2,"output":1,"cacheRead":0,"cacheWrite":0,"totalTokens":3,
                         "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}}
            }))
            .unwrap();
            let mut oversized = usage.clone();
            oversized.note = Some("\0".repeat(3 * 1024 * 1024));
            let error = host.append_usage(oversized).await.unwrap_err();
            assert!(
                error.contains("journal record exceeds size limit"),
                "{error}"
            );
            host.append_usage(usage).await?;
            self.seen.lock().unwrap().push(result);
        }
        Ok(())
    }
}

struct Judge;

#[async_trait::async_trait]
impl Tool for Judge {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "judge".into(),
            description: "Use the classifier".into(),
            parameters: json!({"type":"object"}),
        }
    }

    async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
        panic!("native tool requires its host")
    }

    async fn invoke_with_host(
        &self,
        _: serde_json::Value,
        context: ToolContext,
        _: Option<&ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        let result = host.classify(&request(), &context.cancellation).await;
        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        Outcome::Succeeded(result.response_id.unwrap())
    }
}

#[tokio::test]
async fn sdk_and_native_extension_share_the_host_classifier() {
    let backend = Arc::new(Fixture {
        calls: Mutex::default(),
        began: tokio::sync::Notify::new(),
    });
    let extension = Arc::new(NativeExtension::default());
    let directory = tempfile::tempdir().unwrap();
    let mut session = SessionBuilder::new(Arc::new(Chat), "chat")
        .classifier(backend.clone())
        .extension(extension.clone())
        .unwrap()
        .open(directory.path().join("classifier.jsonl"))
        .unwrap();
    let initial_records = session.journal().unwrap().records().len();
    let result = session
        .classify(&request(), &CancellationToken::new())
        .await;
    assert_eq!(
        result.answers["question"],
        ClassifierAnswer::Bool { probability: 0.8 }
    );
    assert_eq!(session.journal().unwrap().records().len(), initial_records);
    assert_eq!(backend.calls.lock().unwrap().len(), 1);

    assert_eq!(session.prompt("go").await.unwrap(), "done");
    assert_eq!(extension.seen.lock().unwrap().as_slice(), &[result]);
    assert_eq!(backend.calls.lock().unwrap().len(), 3);
    let journal = session.journal().unwrap();
    let usages: Vec<_> = journal
        .records()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::UsageRecorded { record } => Some(record),
            _ => None,
        })
        .collect();
    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].kind, "classifier");
    assert_eq!(usages[0].model, "judge");
    assert_eq!(journal.statistics().tokens.total, 3);
}

#[tokio::test]
async fn classification_fails_closed_and_cancels_an_in_flight_backend() {
    let cancellation = CancellationToken::new();
    let request = request();
    let result = Registry::default().classify(&request, &cancellation).await;
    assert_eq!(result.stop_reason, ClassifierStopReason::Error);
    assert!(result.answers.is_empty());

    let backend = Arc::new(Fixture {
        calls: Mutex::default(),
        began: tokio::sync::Notify::new(),
    });
    let mut registry = Registry::default();
    registry.set_classifier(backend.clone());
    let read_only = registry.read_only_subset(&Default::default()).unwrap();
    assert_eq!(
        read_only
            .classify(&request, &cancellation)
            .await
            .stop_reason,
        ClassifierStopReason::Error
    );
    assert!(backend.calls.lock().unwrap().is_empty());

    let mut pending_request = request;
    pending_request.model = "pending".into();
    let stop = async {
        backend.began.notified().await;
        cancellation.cancel();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        tokio::join!(registry.classify(&pending_request, &cancellation), stop)
    })
    .await
    .unwrap();
    assert_eq!(result.stop_reason, ClassifierStopReason::Aborted);
    assert!(backend.calls.lock().unwrap()[0].is_cancelled());

    let result = registry.classify(&pending_request, &cancellation).await;
    assert_eq!(result.stop_reason, ClassifierStopReason::Aborted);
    assert_eq!(backend.calls.lock().unwrap().len(), 1);
}
