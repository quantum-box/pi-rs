use std::{collections::BTreeMap, sync::Arc};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    Error, Event, Limits, Message, Model, ModelCatalog, ModelFailure, ModelRequest, ModelStream,
    Record, ResolvedModelIdentity, Result, Session, SystemPromptIdentity,
};

const STATE_ENTRY: &str = "pi.virtual-model-state";
const ROUTE_ENTRY: &str = "pi-rs:virtual-model-route-v1";

/// A selectable model supplied by a native extension. Physical clients belong to the host.
#[derive(Clone, Debug)]
pub struct VirtualModelInfo {
    pub provider: String,
    pub id: String,
    pub name: String,
    /// An empty list offers only `off`.
    pub thinking_levels: Vec<String>,
    /// Initial context limit, before a physical model has answered.
    pub context_window: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelRouteReason {
    /// The first request after a prompt, steering message, or follow-up from the user.
    User,
    /// A further request in the loop, including after tools or extension messages.
    Continuation,
    /// A retry after provider failure or overflow compaction.
    Retry,
    /// A request outside the turn loop, such as a summary.
    Direct,
}

/// The physical catalog identity and requested effort used for an attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelRouteTarget {
    pub model: ResolvedModelIdentity,
    /// None uses the host client's configured default.
    pub thinking_level: Option<String>,
}

#[derive(Debug)]
pub struct FailedModelRoute {
    pub target: ModelRouteTarget,
    /// The durable classification, including for retries after reopening.
    pub failure: Option<ModelFailure>,
    /// Available for failures seen by the current run.
    pub error: Option<String>,
}

pub struct ModelRouteRequest<'a> {
    pub selected: &'a VirtualModelInfo,
    pub thinking_level: &'a str,
    pub reason: ModelRouteReason,
    pub previous: Option<ModelRouteTarget>,
    pub failed: Option<FailedModelRoute>,
    /// Direct requests receive no branch state.
    pub state: Option<Value>,
    /// Model-visible messages as prepared by the session, before provider adaptation.
    pub messages: &'a [Message],
    pub cancellation: &'a CancellationToken,
}

#[derive(Debug)]
pub struct ModelRoute {
    pub target: ModelRouteTarget,
    /// None retains the current state. JSON null is a stored value.
    /// The session ignores changes from direct requests.
    pub state: Option<Value>,
}

#[async_trait::async_trait]
pub trait VirtualModelRouter: Send + Sync {
    async fn route(&self, request: ModelRouteRequest<'_>) -> Result<ModelRoute>;
}

#[derive(Clone)]
pub struct VirtualModel {
    pub info: VirtualModelInfo,
    pub router: Arc<dyn VirtualModelRouter>,
}

pub(crate) type ThinkingResolver =
    dyn Fn(&str, &str, &str) -> Result<Option<Arc<dyn Model>>> + Send + Sync;

#[derive(Clone, Default)]
pub(crate) struct VirtualModels {
    entries: BTreeMap<(String, String), (String, Arc<VirtualModel>)>,
    pub(crate) catalog: Option<ModelCatalog>,
    pub(crate) thinking: Option<Arc<ThinkingResolver>>,
}

impl VirtualModels {
    pub(crate) fn register(&mut self, owner: &str, model: VirtualModel) -> Result<()> {
        let info = &model.info;
        if [&info.provider, &info.id, &info.name]
            .into_iter()
            .any(|value| value.trim().is_empty())
            || info.context_window == Some(0)
        {
            return Err(Error::Config(format!(
                "invalid virtual model from {owner:?}"
            )));
        }
        let mut levels = std::collections::BTreeSet::new();
        if info.thinking_levels.iter().any(|level| {
            !matches!(
                level.as_str(),
                "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
            ) || !levels.insert(level)
        }) {
            return Err(Error::Config(format!(
                "invalid thinking levels for {}/{}",
                info.provider, info.id
            )));
        }
        let identity = (info.provider.clone(), info.id.clone());
        if self.entries.contains_key(&identity)
            || self
                .catalog
                .as_ref()
                .is_some_and(|catalog| catalog.find(&identity.0, &identity.1).is_some())
        {
            return Err(Error::Config(format!(
                "duplicate model {}/{}",
                identity.0, identity.1
            )));
        }
        self.entries
            .insert(identity, (owner.to_owned(), Arc::new(model)));
        Ok(())
    }

    pub(crate) fn remove(&mut self, owner: &str) {
        self.entries
            .retain(|_, (registered, _)| registered != owner);
    }

    pub(crate) fn validate_catalog(&self) -> Result<()> {
        if let Some(catalog) = &self.catalog
            && let Some((provider, model)) =
                catalog.identities().find(|(p, m)| self.get(p, m).is_some())
        {
            return Err(Error::Config(format!("duplicate model {provider}/{model}")));
        }
        Ok(())
    }

    pub(crate) fn get(&self, provider: &str, model: &str) -> Option<&Arc<VirtualModel>> {
        self.entries
            .get(&(provider.to_owned(), model.to_owned()))
            .map(|(_, model)| model)
    }

    pub(crate) fn has_owner(&self, id: &str) -> bool {
        self.entries.values().any(|(owner, _)| owner == id)
    }

    pub(crate) fn for_client(&self, client: &dyn Model) -> Option<&VirtualModel> {
        self.entries.values().find_map(|(_, model)| {
            std::ptr::addr_eq(client, model.as_ref() as &dyn Model).then_some(model.as_ref())
        })
    }

    pub(crate) fn list(&self) -> impl Iterator<Item = &VirtualModelInfo> {
        self.entries.values().map(|(_, model)| &model.info)
    }

    pub(crate) fn resolve(&self, target: &ModelRouteTarget) -> Result<Arc<dyn Model>> {
        let ResolvedModelIdentity { provider, model } = &target.model;
        let client = self
            .catalog
            .as_ref()
            .and_then(|catalog| catalog.get(provider, model))
            .ok_or_else(|| {
                Error::Config(format!(
                    "virtual route requires a host catalog client for {provider}/{model}"
                ))
            })?;
        match (&target.thinking_level, &self.thinking) {
            (None, _) => Ok(client),
            (Some(level), Some(bind)) => bind(provider, model, level)?.ok_or_else(|| {
                Error::Config(format!(
                    "host cannot bind {provider}/{model} at thinking level {level}"
                ))
            }),
            (Some(_), None) => Err(Error::Config(
                "virtual route thinking requires a host thinking resolver".into(),
            )),
        }
    }

    pub(crate) fn apply_limits(&self, target: &ModelRouteTarget, limits: &mut Limits) {
        if let Some(info) = self
            .catalog
            .as_ref()
            .and_then(|c| c.info(&target.model.provider, &target.model.model))
        {
            if let Some(window) = info.context_window.filter(|w| *w > 0) {
                limits.context_window =
                    Some(limits.context_window.map_or(window, |cap| cap.min(window)));
            }
            if let Some(output) = info.max_output_tokens.filter(|n| *n > 0) {
                limits.output_tokens_per_request = limits.output_tokens_per_request.min(output);
            }
        }
    }
}

#[async_trait::async_trait]
impl Model for VirtualModel {
    fn system_prompt_identity(&self, _: &str) -> Option<SystemPromptIdentity> {
        Some(SystemPromptIdentity {
            name: self.info.name.clone(),
            provider: self.info.provider.clone(),
        })
    }

    async fn context_window(&self, _: &str) -> Option<u32> {
        self.info.context_window
    }

    async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
        Err(Error::Config(
            "a virtual model requires session routing".into(),
        ))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RouteState {
    provider: String,
    model_id: String,
    state: Value,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct RouteDispatch {
    pub(crate) selected: ResolvedModelIdentity,
    pub(crate) target: ModelRouteTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) output_ceiling: Option<u32>,
}

#[derive(Clone)]
pub(crate) struct RoutePlan {
    pub(crate) model: Arc<dyn Model>,
    pub(crate) dispatch: RouteDispatch,
    pub(crate) state: Option<RouteState>,
    pub(crate) limits: Limits,
}

impl RoutePlan {
    pub(crate) fn matches(&self, model: &VirtualModel) -> bool {
        self.dispatch.selected.provider == model.info.provider
            && self.dispatch.selected.model == model.info.id
    }

    pub(crate) fn failed(&self, message: &str, failure: ModelFailure) -> FailedModelRoute {
        FailedModelRoute {
            target: self.dispatch.target.clone(),
            failure: Some(failure),
            error: Some(message.to_owned()),
        }
    }
    pub(crate) fn apply(&self, request: &mut ModelRequest) {
        request.model.clone_from(&self.dispatch.target.model.model);
        request.max_output_tokens = request
            .max_output_tokens
            .min(self.limits.output_tokens_per_request);
    }
}

pub(crate) fn route_record(id: Uuid, route: &RouteDispatch) -> Result<Event> {
    Ok(Event::SourceEntry {
        format: ROUTE_ENTRY.into(),
        entry: serde_json::to_value((id, route))?,
    })
}

pub(crate) fn state_record(state: RouteState) -> Result<Event> {
    let entry = crate::CustomEntry {
        custom_type: STATE_ENTRY.into(),
        data: Some(serde_json::to_value(state)?),
    };
    crate::journal::validate_custom_entry(&entry)?;
    Ok(Event::CustomEntry { entry })
}

fn state(branch: &[&Record], model: &VirtualModelInfo) -> Option<Value> {
    branch.iter().rev().find_map(|record| {
        let Event::CustomEntry { entry } = &record.event else {
            return None;
        };
        let data = entry.data.as_ref()?;
        if entry.custom_type != STATE_ENTRY
            || data["provider"].as_str() != Some(&model.provider)
            || data["modelId"].as_str() != Some(&model.id)
        {
            return None;
        }
        data.get("state").cloned()
    })
}

pub(crate) fn recorded_route(branch: &[&Record], id: Uuid) -> Option<RouteDispatch> {
    branch.iter().rev().find_map(|record| {
        let Event::SourceEntry { format, entry } = &record.event else {
            return None;
        };
        if format != ROUTE_ENTRY {
            return None;
        }
        let (request_id, target): (Uuid, RouteDispatch) =
            serde_json::from_value(entry.clone()).ok()?;
        (request_id == id).then_some(target)
    })
}

pub(crate) fn route_for_request(session: &Session, id: Uuid) -> Option<ModelRouteTarget> {
    recorded_route(&session.branch(), id).map(|route| route.target)
}

pub(crate) fn latest_response(session: &Session, branch: &[&Record]) -> Option<ModelRouteTarget> {
    let mut remaining = branch;
    while let Some(index) = remaining.iter().rposition(|record| {
        matches!(
            record.event,
            Event::Assistant {
                request_id: Some(_),
                ..
            }
        )
    }) {
        let Event::Assistant {
            request_id: Some(id),
            ..
        } = remaining[index].event
        else {
            unreachable!()
        };
        remaining = &remaining[..index];
        let Some((failure, identity)) =
            remaining
                .iter()
                .rev()
                .find_map(|record| match &record.event {
                    Event::ModelFinished {
                        request_id,
                        metadata,
                        failure,
                        ..
                    } if *request_id == id => Some((failure, metadata.resolved_model.as_ref())),
                    _ => None,
                })
        else {
            continue;
        };
        if failure.is_none() {
            return recorded_route(remaining, id)
                .map(|route| route.target)
                .or_else(|| physical_response(session, remaining, id, identity));
        }
    }
    None
}

fn physical_response(
    session: &Session,
    branch: &[&Record],
    id: Uuid,
    reported: Option<&ResolvedModelIdentity>,
) -> Option<ModelRouteTarget> {
    let selected = branch.iter().rev().find_map(|record| match &record.event {
        Event::ModelRequested {
            request_id: Some(request),
            model,
            context_head: Some(head),
            ..
        } if *request == id => session
            .model_identity_at(*head)
            .filter(|(_, selected, _)| selected == model),
        _ => None,
    });
    if let Some((Some(provider), model, thinking_level)) = selected {
        return Some(ModelRouteTarget {
            model: ResolvedModelIdentity { provider, model },
            thinking_level,
        });
    }
    reported.cloned().map(|model| ModelRouteTarget {
        model,
        thinking_level: None,
    })
}

pub(crate) fn retry_target(session: &Session, id: Uuid) -> Option<FailedModelRoute> {
    let branch = session.branch();
    let target = recorded_route(&branch, id)?.target;
    let failure = branch.iter().rev().find_map(|record| match &record.event {
        Event::ModelFinished {
            request_id,
            failure,
            ..
        } if *request_id == id => *failure,
        _ => None,
    });
    Some(FailedModelRoute {
        target,
        failure,
        error: None,
    })
}

pub(crate) fn turn_reason(session: &Session) -> ModelRouteReason {
    session
        .branch()
        .into_iter()
        .rev()
        .find_map(|record| match record.event {
            Event::User { .. } | Event::UserWithImages { .. } => Some(ModelRouteReason::User),
            Event::Assistant { .. } => Some(ModelRouteReason::Continuation),
            _ => None,
        })
        .unwrap_or(ModelRouteReason::Continuation)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn route(
    models: &VirtualModels,
    virtual_model: &VirtualModel,
    session: &mut Session,
    messages: &[Message],
    reason: ModelRouteReason,
    failed: Option<FailedModelRoute>,
    limits: &Limits,
    cancellation: &CancellationToken,
) -> Result<RoutePlan> {
    let branch = session.branch();
    let selected = &virtual_model.info;
    let mut thinking = branch
        .iter()
        .rev()
        .find_map(|record| match &record.event {
            Event::ModelSelected { thinking, .. } => Some(thinking.as_deref().unwrap_or("off")),
            Event::BranchModelSelected { .. } => Some("off"),
            _ => None,
        })
        .unwrap_or("off");
    if !selected.thinking_levels.is_empty()
        && !selected
            .thinking_levels
            .iter()
            .any(|level| level == thinking)
    {
        thinking = &selected.thinking_levels[0];
    }
    let prior_state = (reason != ModelRouteReason::Direct)
        .then(|| state(&branch, selected))
        .flatten();
    let request = ModelRouteRequest {
        selected,
        thinking_level: thinking,
        reason,
        state: prior_state.clone(),
        previous: latest_response(session, &branch).filter(|target| {
            models.catalog.as_ref().is_some_and(|catalog| {
                catalog
                    .find(&target.model.provider, &target.model.model)
                    .is_some()
            })
        }),
        failed,
        messages,
        cancellation,
    };
    let result = tokio::select! {
        biased;
        _ = cancellation.cancelled() => return Err(Error::Cancelled),
        result = crate::runtime::time::timeout(limits.model_timeout, virtual_model.router.route(request)) =>
            result.map_err(|_| Error::Model("virtual model routing timed out".into()))??,
    };
    let model = models.resolve(&result.target)?;
    let mut limits = limits.clone();
    models.apply_limits(&result.target, &mut limits);
    let state = result
        .state
        .filter(|next| reason != ModelRouteReason::Direct && Some(next) != prior_state.as_ref())
        .map(|state| RouteState {
            provider: selected.provider.clone(),
            model_id: selected.id.clone(),
            state,
        });
    Ok(RoutePlan {
        model,
        dispatch: RouteDispatch {
            selected: ResolvedModelIdentity {
                provider: selected.provider.clone(),
                model: selected.id.clone(),
            },
            target: result.target,
            output_ceiling: Some(limits.output_tokens_per_request),
        },
        state,
        limits,
    })
}
