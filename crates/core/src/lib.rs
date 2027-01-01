//! Model, session, and tool execution primitives for an embeddable agent.
mod agent;
mod autocomplete;
mod before_agent_start;
mod classification;
mod client_identity;
mod compaction_files;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
mod context;
mod context_fingerprint;
mod context_replay;
mod extension;
mod extension_boundary;
mod extension_provider;
mod extension_user_input;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
mod host_auth;
mod journal;
mod lifecycle;
mod live_model;
mod mcp_registration;
mod message_hooks;
mod model_catalog;
mod model_price;
mod persistent_map;
#[doc(hidden)]
pub mod pi_import;
#[doc(hidden)]
pub mod pi_session;
mod provider_hooks;
mod provider_retry;
mod request_digest;
mod resource;
mod retry;
mod runtime;
mod sdk;
mod statistics;
mod strict_tool_schema;
mod tokens;
mod tool_execution_snapshot;
mod tool_render;
mod tool_transcript;
mod types;
mod ui;
mod ui_prompt;
mod virtual_model;

pub use agent::*;
pub use autocomplete::*;
pub use classification::*;
pub use client_identity::{ClientIdentity, ProviderHeaders, UserAgentMode, merge_headers};
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub use context::*;
pub use context_fingerprint::protected_model_fingerprint;
pub use context_replay::endpoint_replay_scope;
pub use extension::*;
pub use extension_boundary::{
    AgentActivityOutcome, AgentBeforeSettle, BoundaryContext, BoundaryDecision, BoundaryDraft,
    TurnEndBoundary,
};
pub use extension_provider::{
    ExtensionModel, ExtensionProvider, ExtensionProviderConnectOptions, ExtensionProviderModel,
    ExtensionStreamNotice, ExtensionStreamObserver,
};
pub use extension_user_input::{
    ExtensionCommandSubmission, ExtensionUserMessage, UserMessageDelivery,
};
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub use host_auth::*;
pub use journal::*;
pub use lifecycle::{
    BeforeSessionTransition, CompactionReason, ExtensionTreeSummary, ForkPosition, LifecycleEvent,
    LifecycleMessage, LifecycleNotificationOutcome, ModelSelectSource, SessionShutdownReason,
    SessionStartReason, SessionSwitchReason, TreeDecision, TreePreparation, TreeSummary,
    notify as notify_extension_lifecycle, notify_filtered as notify_extension_lifecycle_filtered,
    notify_filtered_with_ui as notify_extension_lifecycle_filtered_with_ui,
    notify_in_session as notify_extension_lifecycle_in_session, notify_session_start_with_entries,
    notify_with_outcome as notify_extension_lifecycle_with_outcome,
    notify_with_usage as notify_extension_lifecycle_with_usage, notify_worker_session_start,
};
pub use live_model::{
    CatalogUsageRoute, LiveModelControl, LiveModelSelection, ObservedLiveModel,
    observed_live_model, observed_request_thinking,
};
pub use mcp_registration::{
    McpRegistryHost, McpServerDeclaration, RegisteredMcpServer, is_mcp_input_schema_declarable,
};
pub use message_hooks::{
    AssistantMessageUpdate, CustomMessageLifecycleEvent, MessageLifecycleEvent, MessageStatus,
};
pub use model_catalog::*;
pub use model_price::ChatPrice;
pub use pi_rs_tool_arguments::{
    JSON_DIAGNOSTIC_RETRY_LIMIT, StreamingJson, json_syntax_diagnostic, parse_tool_arguments,
};
pub use provider_hooks::{
    BeforeProviderHeaders, ProviderResponseEvent, ProviderStreamEvent, observe_provider_response,
    observe_provider_stream, observes_provider_response, observes_provider_stream,
    prepare_provider_headers, provider_header_session_id,
};
pub use provider_retry::ProviderRetry;
pub use resource::Resource;
pub use retry::*;
pub use sdk::*;
#[doc(hidden)]
pub use statistics::{BilledUsage, add_reported_cost};
pub use statistics::{ContextUsage, SessionStats, TokenTotals};
pub use strict_tool_schema::{
    EffectiveToolDeclaration, EffectiveToolSampling, STRICT_TOOL_NORMALIZATION_VERSION,
    StrictSchemaError, StrictToolPolicy, ToolConstraint, ToolDecisionSnapshot, ToolDeclaration,
    ToolGrammarSyntax, ToolGrammarVariants, ValidatedToolDecisionSnapshot,
    lossless_openai_grammar_input, normalize_strict_tool_arguments, resolve_openai_tool_grammar,
    resolve_strict_tool_schema, strict_tool_schema, validate_effective_tool_declarations,
};
pub use tokens::{
    ContextUsageEstimate, estimate_assistant_output_tokens, estimate_message_tokens,
    estimate_replay_tokens, estimate_request_tokens, fingerprint_model_context,
};
pub use tokio_util::sync::CancellationToken;
pub use tool_execution_snapshot::{ToolExecutionSnapshot, ValidatedToolExecutionSnapshot};
pub use tool_render::*;
pub use tool_transcript::{
    BoundToolTranscript, ToolTranscriptMode, ToolTranscriptPlan, plan_tool_transcript,
};
pub use types::*;
pub use ui::*;
pub use ui_prompt::{UiPromptKind, UiPromptReason};
pub use virtual_model::{
    FailedModelRoute, ModelRoute, ModelRouteReason, ModelRouteRequest, ModelRouteTarget,
    VirtualModel, VirtualModelInfo, VirtualModelRouter,
};
