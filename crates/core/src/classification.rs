//! Non-streaming, host-authorized classifier calls.
use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{CancellationToken, Error, ImageContent, Result};

/// Pi classifier input. Question names are retained in the result's answers.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ClassifierContext {
    pub state: Map<String, Value>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "serialize_images"
    )]
    pub images: Vec<ImageContent>,
    pub questions: BTreeMap<String, ClassifierQuestion>,
}

fn serialize_images<S: serde::Serializer>(
    images: &[ImageContent],
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    use serde::ser::SerializeSeq;
    #[derive(Serialize)]
    struct Image<'a> {
        r#type: &'static str,
        #[serde(flatten)]
        content: &'a ImageContent,
    }

    let mut sequence = serializer.serialize_seq(Some(images.len()))?;
    for content in images {
        sequence.serialize_element(&Image {
            r#type: "image",
            content,
        })?;
    }
    sequence.end()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ClassifierQuestion {
    Choice {
        instructions: String,
        criteria: BTreeMap<String, String>,
    },
    Score {
        instructions: String,
        criteria: Vec<String>,
    },
    Bool {
        instructions: String,
        criteria: BoolCriteria,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BoolCriteria {
    #[serde(rename = "true")]
    pub when_true: String,
    #[serde(rename = "false")]
    pub when_false: String,
}

/// An exact provider/model identity and the input to classify.
#[derive(Clone, Debug)]
pub struct ClassifierRequest {
    pub provider: String,
    pub model: String,
    pub context: ClassifierContext,
    pub options: ClassifierOptions,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassifierOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ClassifierAnswer {
    Choice {
        choice: String,
        probabilities: BTreeMap<String, f64>,
        confidence: f64,
    },
    Score {
        score: f64,
        confidence: f64,
    },
    Bool {
        probability: f64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClassifierStopReason {
    Stop,
    Error,
    Aborted,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassifierResult {
    /// Present after the host resolves a classifier binding.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<String>,
    pub provider: String,
    pub model: String,
    pub answers: BTreeMap<String, ClassifierAnswer>,
    /// Provider-reported Pi usage and cost, when available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_id: Option<String>,
    pub stop_reason: ClassifierStopReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    pub timestamp: u64,
}

/// Backend installed by a trusted host. It owns model lookup, credentials and
/// transport policy. The request supplies no endpoint or credential override.
#[async_trait::async_trait]
pub trait Classifier: Send + Sync {
    async fn classify(
        &self,
        request: &ClassifierRequest,
        cancellation: &CancellationToken,
    ) -> Result<ClassifierResult>;
}

impl ClassifierResult {
    pub(crate) fn failure(request: &ClassifierRequest, error: Error) -> Self {
        Self {
            api: None,
            provider: request.provider.clone(),
            model: request.model.clone(),
            answers: BTreeMap::new(),
            usage: None,
            response_id: None,
            stop_reason: if matches!(error, Error::Cancelled) {
                ClassifierStopReason::Aborted
            } else {
                ClassifierStopReason::Error
            },
            error_message: Some(error.to_string()),
            timestamp: crate::lifecycle::now(),
        }
    }
}

pub(crate) async fn classify(
    backend: Option<&Arc<dyn Classifier>>,
    request: &ClassifierRequest,
    cancellation: &CancellationToken,
    owner: Option<&CancellationToken>,
) -> ClassifierResult {
    let operation = async {
        if request.provider.trim().is_empty() || request.model.trim().is_empty() {
            return Err(Error::Config(
                "classifier provider or model is empty".into(),
            ));
        }
        let backend =
            backend.ok_or_else(|| Error::Config("classification is unavailable".into()))?;
        let token = cancellation.child_token();
        let _lifetime = token.clone().drop_guard();
        backend.classify(request, &token).await
    };
    let result = tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(Error::Cancelled),
        _ = async {
            if let Some(owner) = owner {
                owner.cancelled().await;
            } else {
                std::future::pending::<()>().await;
            }
        } => Err(Error::Cancelled),
        result = operation => result,
    };
    result.unwrap_or_else(|error| ClassifierResult::failure(request, error))
}
