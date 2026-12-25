use super::*;
use crate::runtime::time as platform_time;
use futures_util::{
    FutureExt,
    stream::{FuturesOrdered, FuturesUnordered},
};

pub(super) enum TurnPreparation {
    Ready {
        tool: Arc<RegisteredTool>,
        args: serde_json::Value,
        context: ToolContext,
        state: Option<crate::ExtensionState>,
        guard: tokio_util::sync::DropGuard,
    },
    Skipped(String),
    ArgumentRejected(String),
}

const TOOL_UNAVAILABLE: &str = "tool is not registered or advertised";

enum TurnNormalized {
    Ready {
        tool: Arc<RegisteredTool>,
        args: serde_json::Value,
    },
    Unavailable,
    Skipped(String),
    ArgumentRejected(String),
}

impl TurnPreparation {
    fn with_refreshed_tool(
        self,
        registry: &Registry,
        decision: Option<&crate::ToolDecisionSnapshot>,
    ) -> Result<Self> {
        let Self::Ready {
            tool,
            args,
            context,
            state,
            guard,
        } = self
        else {
            return Ok(self);
        };
        // Preserve the prepared and authorized arguments when swapping the catalog.
        let Some(replacement) = registry.tool(&tool.spec.name).filter(|replacement| {
            replacement.owner == tool.owner
                && replacement.spec == tool.spec
                && replacement.tool.is_model_declarable()
        }) else {
            return Ok(Self::Skipped(
                "tool changed during catalog discovery".into(),
            ));
        };
        if let Some(decision) = decision
            && turn_is_strict(decision, &tool.spec.name)?
            && turn_recovery_identity(&replacement)? != turn_recovery_identity(&tool)?
        {
            return Err(Error::Session(
                "constrained tool recovery identity changed during catalog discovery".into(),
            ));
        }
        Ok(Self::Ready {
            tool: replacement,
            args,
            context,
            state,
            guard,
        })
    }
}

const TOOL_TIMEOUT_SETTLEMENT_WINDOW: Duration = Duration::from_millis(250);
const TOOL_PROGRESS_HOOK_BUDGET: Duration = Duration::from_millis(250);
const MAX_TOOL_PROGRESS_ARGUMENT_BYTES: usize = 16 * 1024;

fn progress_arguments(arguments: &str) -> serde_json::Value {
    if arguments.len() > MAX_TOOL_PROGRESS_ARGUMENT_BYTES {
        return serde_json::Value::Null;
    }
    crate::parse_tool_arguments(arguments).unwrap_or(serde_json::Value::Null)
}

const MAX_PI_ARGUMENT_ISSUES: usize = 32;
const MAX_PI_ARGUMENT_PREVIEW_BYTES: usize = 64 * 1024;

fn bounded_pi_parse_error(mut error: String, raw: &str) -> String {
    if raw.len() > MAX_PI_ARGUMENT_PREVIEW_BYTES && error.ends_with(raw) {
        let mut end = MAX_PI_ARGUMENT_PREVIEW_BYTES;
        while !raw.is_char_boundary(end) {
            end -= 1;
        }
        error.truncate(error.len() - raw.len() + end);
        error.push_str("\n[Received arguments truncated]");
    }
    error
}

fn pi_argument_diagnostic(
    name: &str,
    validator: &jsonschema::Validator,
    input: &serde_json::Value,
    prepared: &serde_json::Value,
) -> String {
    use jsonschema::error::{TypeKind, ValidationErrorKind as Kind};
    use std::fmt::Write as _;

    let mut output = format!("Validation failed for tool \"{name}\":");
    let mut errors: Vec<_> = validator
        .iter_errors(prepared)
        .take(MAX_PI_ARGUMENT_ISSUES + 1)
        .collect();
    let mut omitted = errors.len() > MAX_PI_ARGUMENT_ISSUES;
    errors.truncate(MAX_PI_ARGUMENT_ISSUES);
    let mut remaining = MAX_PI_ARGUMENT_ISSUES;
    errors.sort_by_key(|error| match error.kind {
        Kind::Required { .. } => 0,
        Kind::AdditionalProperties { .. } => 2,
        _ => 1,
    });
    'errors: for error in errors {
        let pointer = error.instance_path.to_string();
        let path = pointer.strip_prefix('/').map(|pointer| {
            pointer
                .split('/')
                .map(|part| part.replace("~1", "/").replace("~0", "~"))
                .collect::<Vec<_>>()
                .join(".")
        });
        let child_path = |key: &str| match &path {
            Some(path) => format!("{path}.{key}"),
            None => key.to_owned(),
        };
        let diagnostic = match &error.kind {
            Kind::Required { property } => {
                if let Some(property) = property.as_str()
                    && !append_pi_argument_issue(
                        &mut output,
                        &mut remaining,
                        &child_path(property),
                        "missing",
                    )
                {
                    omitted = true;
                    break;
                }
                continue;
            }
            Kind::AdditionalProperties { unexpected } => {
                for property in unexpected {
                    if !append_pi_argument_issue(
                        &mut output,
                        &mut remaining,
                        &child_path(property),
                        "unknown field",
                    ) {
                        omitted = true;
                        break 'errors;
                    }
                }
                continue;
            }
            Kind::Type {
                kind: TypeKind::Single(kind),
            } => {
                let actual = match error.instance.as_ref() {
                    serde_json::Value::Null => "null",
                    serde_json::Value::Bool(_) => "boolean",
                    serde_json::Value::Number(_) => "number",
                    serde_json::Value::String(_) => "string",
                    serde_json::Value::Array(_) => "array",
                    serde_json::Value::Object(_) => "object",
                };
                format!("expected {kind}, got {actual}")
            }
            Kind::Minimum { limit } => format!("expected >= {limit}"),
            Kind::Maximum { limit } => format!("expected <= {limit}"),
            Kind::ExclusiveMinimum { limit } => format!("expected > {limit}"),
            Kind::ExclusiveMaximum { limit } => format!("expected < {limit}"),
            Kind::MinLength { limit } => format!("expected at least {limit} characters"),
            Kind::MinItems { limit } => format!("expected at least {limit} items"),
            _ => error.masked().to_string(),
        };
        if !append_pi_argument_issue(
            &mut output,
            &mut remaining,
            path.as_deref().unwrap_or("root"),
            &diagnostic,
        ) {
            omitted = true;
            break;
        }
    }
    if omitted {
        output.push_str("\n  [Additional validation issues omitted]");
    }
    let mut preview = ArgumentPreview::default();
    let truncated = serde_json::to_writer_pretty(&mut preview, input).is_err();
    let input = String::from_utf8_lossy(&preview.0);
    let _ = write!(output, "\n\nReceived arguments:\n{input}");
    if truncated {
        output.push_str("\n[Received arguments truncated]");
    }
    output
}

fn append_pi_argument_issue(
    output: &mut String,
    remaining: &mut usize,
    path: &str,
    message: &str,
) -> bool {
    use std::fmt::Write as _;
    if *remaining == 0
        || output.len() + path.len() + message.len() + 6 > MAX_PI_ARGUMENT_PREVIEW_BYTES
    {
        return false;
    }
    let _ = write!(output, "\n  - {path}: {message}");
    *remaining -= 1;
    true
}

#[derive(Default)]
struct ArgumentPreview(Vec<u8>);

impl std::io::Write for ArgumentPreview {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let count = bytes
            .len()
            .min(MAX_PI_ARGUMENT_PREVIEW_BYTES - self.0.len());
        self.0.extend_from_slice(&bytes[..count]);
        Ok(count)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// A validated decision alone is not sufficient authorization: callers must
// first bind the invocation to the successful active-branch model reply.
fn turn_model_arguments(
    invocation: &Invocation,
    decision: Option<&crate::ValidatedToolDecisionSnapshot<'_>>,
) -> std::result::Result<serde_json::Value, String> {
    match decision {
        None => crate::parse_tool_arguments(&invocation.call.arguments)
            .map_err(|error| error.to_string()),
        Some(decision) => decision
            .normalized_arguments(&invocation.call)
            .map_err(|error| error.to_string()),
    }
}

// Reserved identity namespace for tools which cannot be polled. Pollable tool
// identities may never use this prefix, including across a restart.
const NON_POLLABLE_IDENTITY: &str = "pi-rs:non-pollable:v1";

pub(super) fn turn_recovery_identity(tool: &RegisteredTool) -> Result<String> {
    if !tool.tool.can_poll() {
        return Ok(NON_POLLABLE_IDENTITY.into());
    }
    match tool.tool.recovery_identity() {
        Some(identity) if !identity.is_empty() && !identity.starts_with("pi-rs:non-pollable:") => {
            Ok(identity)
        }
        _ => Err(Error::Session(
            "pollable constrained tool has no stable recovery identity".into(),
        )),
    }
}

// Preflight the same durable reply provenance that the journal checks again at
// start. This must run before argument preparation and extension hooks.
fn turn_active_decision(
    session: &Session,
    invocations: &[Invocation],
) -> Result<Option<crate::ToolDecisionSnapshot>> {
    turn_active_decision_inner(session, invocations, false)
}

fn turn_active_decision_inner(
    session: &Session,
    invocations: &[Invocation],
    allow_started: bool,
) -> Result<Option<crate::ToolDecisionSnapshot>> {
    if invocations.is_empty() {
        return Ok(None);
    }
    let branch = session.branch();
    let latest_request = branch
        .iter()
        .rev()
        .find(|record| matches!(record.event, Event::ModelRequested { .. }));
    let assistant = branch
        .iter()
        .rev()
        .find(|record| matches!(record.event, Event::Assistant { .. }));
    let latest_marked = match latest_request {
        Some(record) => !matches!(
            session.recorded_tool_decision(record.id)?,
            crate::RecordedToolDecision::Legacy
        ),
        None => false,
    };
    let Some(assistant) = assistant else {
        return if latest_marked {
            Err(Error::Session(
                "missing assistant reply for tool decision".into(),
            ))
        } else {
            Ok(None)
        };
    };
    let Event::Assistant {
        content,
        invocations: recorded,
        request_id,
        ..
    } = &assistant.event
    else {
        unreachable!()
    };
    if recorded != invocations
        && branch.iter().any(|record| {
            matches!(
                &record.event,
                Event::ModelRequested {
                    tool_decision: Some(_),
                    ..
                }
            )
        })
    {
        return Err(Error::Session(
            "tool invocations do not match the active assistant reply".into(),
        ));
    }
    let Some(request_id) = *request_id else {
        return if latest_marked {
            Err(Error::Session(
                "missing tool decision request identity".into(),
            ))
        } else {
            Ok(None)
        };
    };
    let Some(request) = branch.iter().find(|record| matches!(&record.event, Event::ModelRequested { request_id: Some(id), .. } if *id == request_id)) else {
        return if latest_marked { Err(Error::Session("missing tool decision request".into())) } else { Ok(None) };
    };
    let decision = match session.active_tool_decision(request_id)? {
        crate::RecordedToolDecision::Legacy if !latest_marked => return Ok(None),
        crate::RecordedToolDecision::Current(decision) => decision,
        _ => return Err(Error::Session("tool decision is not current".into())),
    };
    if decision.context().summary
        || decision.context().session_id != session.session_id()
        || recorded != invocations
        || request.run_id != session.current_run_id()
        || assistant.run_id != request.run_id
        || latest_request.map(|r| r.id) != Some(request.id)
    {
        return Err(Error::Session(
            "tool decision does not match active turn".into(),
        ));
    }
    let Event::ModelRequested {
        max_output_tokens, ..
    } = &request.event
    else {
        unreachable!()
    };
    let validated = decision
        .validate_recorded(
            decision.context(),
            decision.request_sha256(),
            decision.dispatch_sha256(),
            decision.binding_sha256(),
        )
        .map_err(|_| Error::Session("invalid active tool decision".into()))?;
    let mut completions = branch.iter().filter(|record| matches!(&record.event, Event::ModelFinished { request_id: id, .. } if *id == request_id));
    let completion = completions
        .next()
        .ok_or_else(|| Error::Session("missing model completion".into()))?;
    let Event::ModelFinished {
        metadata,
        failure: None,
        partial,
        reply: Some(reply),
        ..
    } = &completion.event
    else {
        return Err(Error::Session(
            "model completion has no successful reply".into(),
        ));
    };
    let advertised: Vec<_> = validated
        .effective_tools()
        .iter()
        .map(|tool| tool.spec.name.as_str())
        .collect();
    if completions.next().is_some() || request.id >= completion.id || completion.id >= assistant.id
        || completion.run_id != request.run_id || metadata.finish_reason.as_deref() == Some("length")
        || !partial.is_empty() || reply.max_output_tokens != *max_output_tokens
        || reply.advertised_tools.iter().map(String::as_str).collect::<Vec<_>>() != advertised
        || &reply.content != content || reply.invocations != *recorded
        || branch.iter().filter(|record| matches!(&record.event, Event::Assistant { request_id: Some(id), .. } if *id == request_id)).count() != 1
        || branch.iter().any(|record| record.id > request.id && record.id != assistant.id && matches!(&record.event, Event::Assistant { .. }))
    {
        return Err(Error::Session("tool decision reply provenance mismatch".into()));
    }
    let mut ids = HashSet::new();
    for invocation in invocations {
        if !ids.insert(invocation.operation_id)
            || branch.iter().any(|record| match &record.event {
                Event::Assistant { invocations, .. } if record.id != assistant.id => invocations
                    .iter()
                    .any(|other| other.operation_id == invocation.operation_id),
                Event::ToolPlanned {
                    invocation: other, ..
                } => other.operation_id == invocation.operation_id,
                Event::ToolStarted { operation_id, .. }
                | Event::ToolFinished { operation_id, .. }
                | Event::ToolReconciled { operation_id, .. } => {
                    !allow_started && *operation_id == invocation.operation_id
                }
                _ => false,
            })
        {
            return Err(Error::Session(
                "ambiguous tool invocation provenance".into(),
            ));
        }
    }
    Ok(Some(decision))
}

fn turn_is_strict(decision: &crate::ToolDecisionSnapshot, name: &str) -> Result<bool> {
    let validated = decision
        .validate_recorded(
            decision.context(),
            decision.request_sha256(),
            decision.dispatch_sha256(),
            decision.binding_sha256(),
        )
        .map_err(|_| Error::Session("invalid tool decision".into()))?;
    let effective = validated
        .effective_tools()
        .iter()
        .find(|entry| entry.spec.name == name)
        .ok_or_else(|| Error::Session("tool does not match request decision".into()))?;
    Ok(matches!(
        effective.sampling,
        crate::EffectiveToolSampling::StrictJsonSchema { .. }
    ))
}

fn turn_strict_tool_preflight(tool: &RegisteredTool) -> Result<()> {
    turn_recovery_identity(tool)?;
    Ok(())
}

// Preflight the complete direct-call batch before any lifecycle callback: a
// later invalid call must not let earlier callbacks perform effects either.
fn turn_preflight_decision_calls(
    registry: &Registry,
    advertised: &HashSet<String>,
    invocations: &[Invocation],
    decision: &crate::ToolDecisionSnapshot,
) -> Result<()> {
    let validated = decision
        .validate_recorded(
            decision.context(),
            decision.request_sha256(),
            decision.dispatch_sha256(),
            decision.binding_sha256(),
        )
        .map_err(|_| Error::Session("invalid tool decision".into()))?;
    for invocation in invocations {
        let Some(effective) = validated
            .effective_tools()
            .iter()
            .find(|entry| entry.spec.name == invocation.call.name)
        else {
            continue;
        };
        let Some(tool) = registry
            .tool(&invocation.call.name)
            .filter(|_| advertised.contains(&invocation.call.name))
        else {
            continue;
        };
        if !decision
            .matches_registered_tool(&tool.owner, &tool.spec)
            .map_err(|_| Error::Session("invalid tool registration binding".into()))?
        {
            return Err(Error::Session(
                "tool does not match request decision".into(),
            ));
        }
        if matches!(
            effective.sampling,
            crate::EffectiveToolSampling::StrictJsonSchema { .. }
        ) {
            turn_strict_tool_preflight(&tool)?;
        }
    }
    Ok(())
}

// Resolve marked pending calls from their durable authorized arguments. None
// means a genuinely unmarked legacy start; corruption never falls back.
fn turn_poll_snapshot(
    session: &Session,
    registry: &Registry,
    invocation: &Invocation,
) -> Result<Option<(Arc<RegisteredTool>, serde_json::Value)>> {
    let pending = || Error::PendingOperation(invocation.operation_id);
    let tool = registry
        .tool(&invocation.call.name)
        .filter(|tool| tool.tool.can_poll())
        .ok_or_else(pending)?;
    if !session
        .operations()
        .iter()
        .any(|(recorded, _)| recorded == invocation)
    {
        return Err(pending());
    }
    let branch = session.branch();
    let mut starts = branch.iter().filter(|record| matches!(&record.event, Event::ToolStarted { operation_id, .. } if *operation_id == invocation.operation_id));
    let start = starts.next().ok_or_else(pending)?;
    if starts.next().is_some() {
        return Err(pending());
    }
    let Event::ToolStarted { tool_execution, .. } = &start.event else {
        unreachable!()
    };
    // Classify direct model calls from their active request, not from the
    // start marker: both the marker and its metadata may have been stripped.
    let mut assistants = branch.iter().filter_map(|record| match &record.event {
        Event::Assistant { invocations, .. }
            if invocations
                .iter()
                .any(|call| call.operation_id == invocation.operation_id) =>
        {
            Some(invocations)
        }
        _ => None,
    });
    let decision = if let Some(invocations) = assistants.next() {
        if assistants.next().is_some() {
            return Err(pending());
        }
        turn_active_decision_inner(session, invocations, true).map_err(|_| pending())?
    } else {
        None
    };
    let strict = decision
        .as_ref()
        .map(|decision| turn_is_strict(decision, &tool.spec.name))
        .transpose()
        .map_err(|_| pending())?
        .unwrap_or(false);
    if strict && tool_execution.is_none() {
        return Err(pending());
    }
    let identity = if tool_execution.is_some() {
        turn_recovery_identity(&tool).map_err(|_| pending())?
    } else {
        String::new()
    };
    let args = session
        .recorded_tool_execution(start.id, &tool.owner, &tool.spec, &identity)
        .map_err(|_| pending())?;
    if strict && args.is_none() {
        return Err(pending());
    }
    Ok(args.map(|args| (tool, args)))
}

#[cfg(test)]
mod strict_argument_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pi_argument_diagnostics_bound_issue_count_and_preview() {
        let schema = jsonschema::validator_for(&json!({
            "type":"object",
            "properties":{"edits":{"type":"array","items":{
                "type":"object","required":["oldText","newText"]
            }}},
            "additionalProperties":false
        }))
        .unwrap();
        let many_edits = json!({"edits":vec![json!({}); 1000]});
        let output = pi_argument_diagnostic("edit", &schema, &many_edits, &many_edits);
        assert_eq!(
            output
                .lines()
                .filter(|line| line.starts_with("  - "))
                .count(),
            MAX_PI_ARGUMENT_ISSUES
        );
        assert!(output.contains("[Additional validation issues omitted]"));
        assert!(!output.contains("[Received arguments truncated]"));

        let many_unknown_fields = serde_json::Value::Object(
            (0..1000)
                .map(|i| (format!("field{i:04}"), json!(null)))
                .collect(),
        );
        let output =
            pi_argument_diagnostic("edit", &schema, &many_unknown_fields, &many_unknown_fields);
        assert_eq!(
            output
                .lines()
                .filter(|line| line.ends_with(": unknown field"))
                .count(),
            MAX_PI_ARGUMENT_ISSUES
        );
        assert!(output.contains("[Additional validation issues omitted]"));

        let large_input = json!({"subject":"界".repeat(MAX_PI_ARGUMENT_PREVIEW_BYTES)});
        let output = pi_argument_diagnostic("edit", &schema, &large_input, &large_input);
        assert!(output.contains("subject: unknown field"));
        assert!(output.ends_with("[Received arguments truncated]"));
        assert!(output.len() < MAX_PI_ARGUMENT_PREVIEW_BYTES + 256);
    }

    struct FixtureTool {
        pollable: bool,
        pending: bool,
        identity: Option<&'static str>,
        seen: Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
        callbacks: Arc<std::sync::Mutex<Vec<(String, serde_json::Value)>>>,
    }

    #[async_trait::async_trait]
    impl crate::Tool for FixtureTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "read".into(),
                description: String::new(),
                parameters: json!({"type":"object", "properties":{"path":{"type":"string"},"limit":{"type":"integer"}}, "required":["path"]}),
            }
        }
        fn can_poll(&self) -> bool {
            self.pollable
        }
        fn recovery_identity(&self) -> Option<String> {
            self.identity.map(str::to_owned)
        }
        async fn prepare_arguments(
            &self,
            args: serde_json::Value,
        ) -> crate::ExtensionResult<serde_json::Value> {
            self.seen.lock().unwrap().push(args.clone());
            Ok(args)
        }
        async fn invoke(&self, args: serde_json::Value, _: ToolContext) -> Outcome {
            self.seen.lock().unwrap().push(args);
            if self.pending {
                Outcome::Pending {
                    reference: "job".into(),
                }
            } else {
                Outcome::Succeeded("ok".into())
            }
        }
        async fn poll(&self, reference: &str, _: ToolContext) -> Option<Outcome> {
            self.seen.lock().unwrap().push(json!({"polled":reference}));
            Some(Outcome::Succeeded("complete".into()))
        }
    }

    struct FixtureExtension(Arc<FixtureTool>);
    #[async_trait::async_trait]
    impl crate::Extension for FixtureExtension {
        fn id(&self) -> &str {
            "fixture"
        }
        fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
            vec![self.0.clone()]
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_tool_execution_lifecycle(&self) -> bool {
            true
        }
        async fn lifecycle(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<()> {
            if let crate::LifecycleEvent::ToolExecutionStart { args, .. } = event {
                self.0
                    .callbacks
                    .lock()
                    .unwrap()
                    .push(("start".into(), args.clone()));
            }
            Ok(())
        }
        async fn tool_call(
            &self,
            _: &str,
            args: &mut serde_json::Value,
            _: &ToolContext,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<Decision> {
            self.0
                .callbacks
                .lock()
                .unwrap()
                .push(("authorize".into(), args.clone()));
            args["path"] = json!("authorized");
            Ok(Decision::Allow)
        }
        async fn before_tool(
            &self,
            _: &str,
            args: &serde_json::Value,
            _: &ToolContext,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<Decision> {
            self.0
                .callbacks
                .lock()
                .unwrap()
                .push(("poll_authorize".into(), args.clone()));
            Ok(Decision::Allow)
        }
    }
    struct DelayedAuthorization {
        deny: bool,
    }

    #[async_trait::async_trait]
    impl crate::Extension for DelayedAuthorization {
        fn id(&self) -> &str {
            "delay-policy"
        }

        async fn tool_call(
            &self,
            _: &str,
            _: &mut serde_json::Value,
            _: &ToolContext,
            _: Option<&crate::ExtensionState>,
        ) -> crate::ExtensionResult<Decision> {
            tokio::time::sleep(Duration::from_millis(200)).await;
            Ok(if self.deny {
                Decision::Deny("read-only plan".into())
            } else {
                Decision::Allow
            })
        }
    }

    struct DelayedPreview(Arc<std::sync::atomic::AtomicUsize>);

    #[async_trait::async_trait]
    impl crate::AuthorizedToolPreview for DelayedPreview {
        async fn preview(&self, _: &str, _: &str, args: &serde_json::Value, _: &ToolContext) {
            assert_eq!(args["path"], "authorized");
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(1200)).await;
        }
    }

    #[tokio::test]
    async fn authorized_preview_has_a_separate_deadline_and_respects_policy() {
        for deny in [false, true] {
            let tool = Arc::new(FixtureTool {
                pollable: false,
                pending: false,
                identity: None,
                seen: Arc::default(),
                callbacks: Arc::default(),
            });
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let mut registry = Registry::default();
            registry.register(Arc::new(FixtureExtension(tool))).unwrap();
            registry
                .register(Arc::new(DelayedAuthorization { deny }))
                .unwrap();
            registry.set_authorized_tool_preview(Arc::new(DelayedPreview(calls.clone())));
            let invocation = Invocation {
                operation_id: Uuid::new_v4(),
                call: crate::ToolCall {
                    id: "call".into(),
                    name: "read".into(),
                    arguments: r#"{"path":"file"}"#.into(),
                },
            };
            let result = Agent::turn_prepare(
                &registry,
                Duration::from_secs(1),
                &invocation,
                &HashSet::from(["read".into()]),
                &ExtensionStates::new(),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
            match result {
                TurnPreparation::Ready {
                    tool,
                    args,
                    context,
                    guard: _guard,
                    ..
                } => {
                    assert!(!deny);
                    assert!(!context.cancellation.is_cancelled());
                    assert!(matches!(
                        tool.tool.invoke(args, context).await,
                        Outcome::Succeeded(_)
                    ));
                }
                TurnPreparation::Skipped(_) => assert!(deny),
                TurnPreparation::ArgumentRejected(reason) => panic!("arguments rejected: {reason}"),
            }
            assert_eq!(
                calls.load(std::sync::atomic::Ordering::SeqCst),
                usize::from(!deny)
            );
        }
    }

    struct FixtureModel;
    #[async_trait::async_trait]
    impl Model for FixtureModel {
        async fn stream(&self, _: ModelRequest) -> Result<crate::ModelStream> {
            unreachable!()
        }
    }

    fn recorded_turn(session: &mut Session, spec: ToolSpec, strict: bool) -> Invocation {
        let request = ModelRequest {
            model: "model".into(),
            messages: vec![],
            tools: vec![spec.clone()],
            max_output_tokens: 10,
        };
        let context = crate::ToolDispatchContext {
            request_id: Uuid::new_v4(),
            session_id: session.session_id(),
            external_id: session.external_session_id(),
            summary: false,
        };
        let declaration = crate::ToolDeclaration {
            spec: spec.clone(),
            constrained_sampling: Some(crate::ToolConstraint::JsonSchema {
                strict: crate::StrictToolPolicy::Prefer,
            }),
        };
        let sampling = if strict {
            crate::EffectiveToolSampling::StrictJsonSchema {
                original_schema: spec.parameters.clone(),
                normalization_version: crate::STRICT_TOOL_NORMALIZATION_VERSION,
            }
        } else {
            crate::EffectiveToolSampling::Unconstrained
        };
        let decision = crate::ToolDecisionSnapshot::capture(
            &context,
            &request,
            std::slice::from_ref(&declaration),
            &[crate::EffectiveToolDeclaration {
                spec: spec.clone(),
                sampling,
            }],
        )
        .unwrap();
        let event = Event::ModelRequested {
            model: request.model.clone(),
            messages: 0,
            tools: 1,
            max_output_tokens: 10,
            request_id: Some(context.request_id),
            context_head: Some(session.head()),
            context_sha256: Some(decision.request_sha256().into()),
            context_transformed: Some(false),
            context_configuration_sha256: None,
            tool_decision: None,
        };
        session
            .append_tool_decision_request(event, &decision, &request, &request, &[declaration])
            .unwrap();
        let invocation = Invocation {
            operation_id: Uuid::new_v4(),
            call: crate::ToolCall {
                id: "call".into(),
                name: spec.name.clone(),
                arguments: r#"{"path":"file","limit":null}"#.into(),
            },
        };
        session
            .append(Event::ModelFinished {
                request_id: context.request_id,
                metadata: ModelMetadata::default(),
                usage: UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: Some(RecordedReply {
                    content: String::new(),
                    invocations: vec![invocation.clone()],
                    advertised_tools: vec![spec.name],
                    request_tool_inputs: Default::default(),
                    max_output_tokens: 10,
                }),
            })
            .unwrap();
        session
            .append(Event::Assistant {
                content: String::new(),
                invocations: vec![invocation.clone()],
                usage: None,
                request_id: Some(context.request_id),
            })
            .unwrap();
        invocation
    }

    async fn run_fixture(
        pollable: bool,
        identity: Option<&'static str>,
        strict: bool,
        pending: bool,
    ) -> (Result<()>, Session, Invocation, Arc<FixtureTool>) {
        run_fixture_with(pollable, identity, strict, pending, false, false).await
    }

    async fn run_fixture_with(
        pollable: bool,
        identity: Option<&'static str>,
        strict: bool,
        pending: bool,
        mismatched_spec: bool,
        forged: bool,
    ) -> (Result<()>, Session, Invocation, Arc<FixtureTool>) {
        let tool = Arc::new(FixtureTool {
            pollable,
            pending,
            identity,
            seen: Arc::new(std::sync::Mutex::new(Vec::new())),
            callbacks: Arc::default(),
        });
        let mut registry = Registry::default();
        registry
            .register(Arc::new(FixtureExtension(tool.clone())))
            .unwrap();
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let mut spec = crate::Tool::spec(tool.as_ref());
        if mismatched_spec {
            spec.description = "different registered tool".into();
        }
        let mut invocation = recorded_turn(&mut session, spec, strict);
        if forged {
            invocation.call.arguments = "{}".into();
        }
        let agent = Agent {
            model: &FixtureModel,
            model_name: "model",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let cancellation = CancellationToken::new();
        let advertised = HashSet::from(["read".to_owned()]);
        let scope = DispatchScope {
            cancellation: &cancellation,
            advertised: &advertised,
            request_tool_inputs: &RequestToolInputs::new(),
            depth: 0,
            call_count: Arc::new(AtomicUsize::new(0)),
        };
        let mut observer = |_: Notification<'_>| {};
        let result = agent
            .dispatch_turn::<String>(
                &mut session,
                std::slice::from_ref(&invocation),
                &scope,
                &mut ExtensionStates::new(),
                &mut observer,
                None,
            )
            .await
            .map(|update| {
                assert!(
                    update.is_none(),
                    "static fixtures must not refresh the catalog"
                );
            });
        (result, session, invocation, tool)
    }

    #[tokio::test]
    async fn nested_mcp_dispatch_rechecks_withdrawal_after_authorization() {
        const TARGET: &str = "mcp__docs__shared_01234567";
        const PEER: &str = "mcp__other__read";
        const COMPETITOR: &str = "mcp__docs__v2__info";
        const OWNER: &str = "mcp-docs";
        const DENIAL: &str = "denied by fixture policy";

        type Calls = Arc<Mutex<Vec<&'static str>>>;

        #[derive(Clone)]
        struct RecordingTool {
            owner: &'static str,
            name: &'static str,
            calls: Calls,
        }

        impl crate::Extension for RecordingTool {
            fn id(&self) -> &str {
                self.owner
            }

            fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
                vec![Arc::new(self.clone())]
            }
        }

        #[async_trait::async_trait]
        impl crate::Tool for RecordingTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: self.name.into(),
                    description: "Records each invocation".into(),
                    parameters: json!({"type": "object"}),
                }
            }

            async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
                self.calls.lock().unwrap().push(self.name);
                Outcome::Succeeded(self.name.into())
            }
        }

        #[derive(Clone)]
        struct ScriptFixture {
            source: PendingToolNamespace,
            competitor: PendingToolNamespace,
            authorizing: CancellationToken,
            published: CancellationToken,
            late_tool: bool,
            deny: bool,
            calls: Calls,
        }

        #[async_trait::async_trait]
        impl crate::RegistryRefresher for ScriptFixture {
            async fn refresh(&self, _: &Registry) -> Result<Option<crate::RegistryUpdate>> {
                Ok(None)
            }

            fn pending_tool_namespaces(
                &self,
                _: &Registry,
                caller: &str,
            ) -> Vec<PendingToolNamespace> {
                if caller == "codemode" {
                    vec![self.source.clone(), self.competitor.clone()]
                } else {
                    Vec::new()
                }
            }

            fn withdrawn_script_mcp_tools(&self, current: &Registry) -> BTreeSet<String> {
                // As in the live catalog, a withdrawal belongs to the registered owner.
                if self.published.is_cancelled()
                    && current
                        .registered_tool(TARGET)
                        .is_none_or(|tool| tool.extension_id == OWNER)
                {
                    BTreeSet::from([TARGET.into()])
                } else {
                    BTreeSet::new()
                }
            }

            async fn wait_for_tool_namespace(
                &self,
                current: &Registry,
                namespace: &PendingToolNamespace,
            ) -> crate::ExtensionResult<ResolvedToolNamespace> {
                let (owner, name) = if namespace == &self.competitor {
                    self.authorizing.cancelled().await;
                    ("mcp-docs__v2", COMPETITOR)
                } else {
                    assert_eq!(namespace, &self.source);
                    (OWNER, TARGET)
                };
                let mut registry = current.clone();
                registry
                    .register(Arc::new(RecordingTool {
                        owner,
                        name,
                        calls: self.calls.clone(),
                    }))
                    .map_err(|error| error.to_string())?;
                if namespace == &self.competitor {
                    self.published.cancel();
                }
                Ok(ResolvedToolNamespace {
                    registry,
                    extension_id: owner.into(),
                })
            }
        }

        #[async_trait::async_trait]
        impl crate::Extension for ScriptFixture {
            fn id(&self) -> &str {
                "codemode"
            }

            fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
                vec![Arc::new(self.clone())]
            }

            async fn tool_call(
                &self,
                name: &str,
                _: &mut serde_json::Value,
                _: &ToolContext,
                _: Option<&crate::ExtensionState>,
            ) -> crate::ExtensionResult<Decision> {
                if name == TARGET {
                    self.authorizing.cancel();
                    self.published.cancelled().await;
                    if self.deny {
                        return Ok(Decision::Deny(DENIAL.into()));
                    }
                }
                Ok(Decision::Allow)
            }
        }

        #[async_trait::async_trait]
        impl crate::Tool for ScriptFixture {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "codemode".into(),
                    description: "Runs a nested call alongside namespace discovery".into(),
                    parameters: json!({"type": "object"}),
                }
            }

            async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
                unreachable!("fixture requires a tool host")
            }

            async fn invoke_with_host(
                &self,
                _: serde_json::Value,
                context: ToolContext,
                _: Option<&crate::ExtensionState>,
                host: Arc<dyn ToolHost>,
            ) -> Outcome {
                // The live script runs discovery independently of the nested dispatch lane.
                let (result, catalog) = tokio::join!(
                    async {
                        if self.late_tool {
                            host.call_pending_tool_exact(
                                &self.source,
                                TARGET,
                                json!({}),
                                context.cancellation.clone(),
                            )
                            .await
                        } else {
                            host.call(TARGET, json!({})).await
                        }
                    },
                    host.wait_for_tool_namespace(&self.competitor, context.cancellation.clone()),
                );
                assert_eq!(catalog.unwrap().tools[0].name, COMPETITOR);
                assert_eq!(
                    host.call(PEER, json!({})).await,
                    Outcome::Succeeded(PEER.into()),
                );
                result
            }
        }

        for (late_tool, owner, deny) in [
            (false, OWNER, false),
            (true, OWNER, false),
            (false, "other-extension", false),
            (false, OWNER, true),
        ] {
            let fixture = Arc::new(ScriptFixture {
                source: PendingToolNamespace::new("mcp__docs".into(), vec![]),
                competitor: PendingToolNamespace::new("mcp__docs__v2".into(), vec![]),
                authorizing: CancellationToken::new(),
                published: CancellationToken::new(),
                late_tool,
                deny,
                calls: Arc::default(),
            });
            let mut registry = Registry::default();
            registry.register(fixture.clone()).unwrap();
            registry
                .register(Arc::new(RecordingTool {
                    owner: "mcp-other",
                    name: PEER,
                    calls: fixture.calls.clone(),
                }))
                .unwrap();
            if !late_tool {
                registry
                    .register(Arc::new(RecordingTool {
                        owner,
                        name: TARGET,
                        calls: fixture.calls.clone(),
                    }))
                    .unwrap();
            }
            registry.set_refresher(fixture.clone());

            let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
            let invocation =
                recorded_turn(&mut session, crate::Tool::spec(fixture.as_ref()), false);
            let agent = Agent {
                model: &FixtureModel,
                model_name: "model",
                registry: &registry,
                system_prompt: "",
                limits: Limits::default(),
            };
            let scope = DispatchScope {
                cancellation: &CancellationToken::new(),
                advertised: &HashSet::from(["codemode".into()]),
                request_tool_inputs: &RequestToolInputs::new(),
                depth: 0,
                call_count: Arc::new(AtomicUsize::new(0)),
            };
            tokio::time::timeout(
                Duration::from_secs(5),
                agent.dispatch_turn::<String>(
                    &mut session,
                    &[invocation],
                    &scope,
                    &mut ExtensionStates::new(),
                    &mut |_| {},
                    None,
                ),
            )
            .await
            .expect("the nested call and discovery must settle")
            .unwrap();

            let expected = if deny {
                Outcome::Skipped(DENIAL.into())
            } else if owner == OWNER {
                Outcome::Skipped(format!("no callable tool named {TARGET}"))
            } else {
                Outcome::Succeeded(TARGET.into())
            };
            let nested = session
                .operations()
                .into_iter()
                .find(|(invocation, _)| invocation.call.name == TARGET)
                .expect("the scheduler must record the nested call");
            assert!(matches!(nested.1, OperationState::Finished(outcome) if outcome == expected));
            let expected_calls = if deny || owner == OWNER {
                vec![PEER]
            } else {
                vec![TARGET, PEER]
            };
            assert_eq!(*fixture.calls.lock().unwrap(), expected_calls);
        }
    }

    #[tokio::test]
    async fn active_tool_records_usage_without_adding_context() {
        struct UsageTool;
        #[async_trait::async_trait]
        impl crate::Tool for UsageTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "usage_tool".into(),
                    description: "Fixture".into(),
                    parameters: json!({"type":"object"}),
                }
            }
            async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
                unreachable!("fixture needs a host")
            }
            async fn invoke_with_host(
                &self,
                _: serde_json::Value,
                _: ToolContext,
                _: Option<&crate::ExtensionState>,
                host: Arc<dyn ToolHost>,
            ) -> Outcome {
                assert!(host.supports_usage_records());
                host.append_usage(serde_json::from_value(json!({
                    "kind":"subagent","provider":"fixture","model":"child","note":"delegated",
                    "usage":{"input":10,"output":20,"cacheRead":30,"cacheWrite":40,"totalTokens":100,
                             "cost":{"input":0.1,"output":0.2,"cacheRead":0.3,"cacheWrite":0.4,"total":1}}
                })).unwrap()).await.unwrap();
                host.report_progress(
                    json!({"content":[{"type":"text","text":"transient-progress"}]}),
                )
                .await
                .unwrap();
                Outcome::Succeeded("done".into())
            }
        }
        struct UsageExtension;
        impl crate::Extension for UsageExtension {
            fn id(&self) -> &str {
                "usage-owner"
            }
            fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
                vec![Arc::new(UsageTool)]
            }
        }

        let mut registry = Registry::default();
        registry.register(Arc::new(UsageExtension)).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("usage.jsonl");
        let mut session = Session::open(&path).unwrap();
        let invocation = recorded_turn(&mut session, crate::Tool::spec(&UsageTool), false);
        let agent = Agent {
            model: &FixtureModel,
            model_name: "model",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let scope = DispatchScope {
            cancellation: &CancellationToken::new(),
            advertised: &HashSet::from(["usage_tool".into()]),
            request_tool_inputs: &RequestToolInputs::new(),
            depth: 0,
            call_count: Arc::new(AtomicUsize::new(0)),
        };
        let mut committed = Vec::new();
        let mut progress_ids = Vec::new();
        let operation_id = invocation.operation_id;
        agent
            .dispatch_turn::<String>(
                &mut session,
                &[invocation],
                &scope,
                &mut ExtensionStates::new(),
                &mut |event| {
                    if let Notification::Committed(record) = event
                        && let Event::UsageRecorded { record } = &record.event
                    {
                        committed.push(record.clone());
                    }
                    if let Notification::ToolProgress(_) = event {
                        progress_ids.push(TOOL_PROGRESS_OPERATION_ID.with(|id| *id));
                    }
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(progress_ids, [operation_id]);
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].note.as_deref(), Some("delegated"));
        drop(session);
        let session = Session::open_existing(&path).unwrap();
        assert_eq!(session.current_messages().len(), 2);
        assert!(!format!("{:?}", session.current_messages()).contains("delegated"));
        let stats = session.statistics();
        assert_eq!(
            (
                stats.tokens.input,
                stats.tokens.output,
                stats.tokens.cache_read,
                stats.tokens.cache_write
            ),
            (10, 20, 30, 40)
        );
    }

    #[tokio::test]
    async fn strict_execution_persists_exact_authorized_arguments() {
        let (result, session, invocation, tool) = run_fixture(false, None, true, false).await;
        result.unwrap();
        assert_eq!(
            *tool.seen.lock().unwrap(),
            vec![json!({"path":"file"}), json!({"path":"authorized"})]
        );
        assert!(invocation.call.arguments.contains("null"));
        assert_eq!(
            *tool.callbacks.lock().unwrap(),
            vec![
                ("start".into(), json!({"path":"file","limit":null})),
                ("authorize".into(), json!({"path":"file"}))
            ]
        );
        let start = session.records().iter().find(|record| matches!(&record.event, Event::ToolStarted { operation_id, .. } if *operation_id == invocation.operation_id)).unwrap();
        assert_eq!(
            session
                .recorded_tool_execution(
                    start.id,
                    "fixture",
                    &crate::Tool::spec(tool.as_ref()),
                    NON_POLLABLE_IDENTITY
                )
                .unwrap(),
            Some(json!({"path":"authorized"}))
        );
    }

    #[tokio::test]
    async fn pollable_without_identity_fails_before_preparation() {
        for identity in [None, Some("pi-rs:non-pollable:v1")] {
            let (result, session, _, tool) = run_fixture(true, identity, true, false).await;
            assert!(result.is_err());
            assert!(tool.seen.lock().unwrap().is_empty());
            assert!(tool.callbacks.lock().unwrap().is_empty());
            assert!(
                !session
                    .records()
                    .iter()
                    .any(|record| matches!(record.event, Event::ToolStarted { .. }))
            );
        }
    }

    #[tokio::test]
    async fn prefer_fallback_preserves_raw_arguments() {
        let (result, session, _, tool) = run_fixture(false, None, false, false).await;
        result.unwrap();
        assert_eq!(
            *tool.seen.lock().unwrap(),
            vec![json!({"path":"file","limit":null})]
        );
        assert!(
            !session
                .records()
                .iter()
                .any(|record| matches!(record.event, Event::ToolStarted { .. }))
        );
    }

    #[tokio::test]
    async fn prefer_fallback_does_not_require_recovery_identity() {
        let (result, _, _, tool) = run_fixture(true, None, false, false).await;
        result.unwrap();
        assert_eq!(
            *tool.seen.lock().unwrap(),
            vec![json!({"path":"file","limit":null})]
        );
        assert_eq!(
            tool.callbacks.lock().unwrap()[0],
            ("start".into(), json!({"path":"file","limit":null}))
        );
    }

    #[tokio::test]
    async fn pollable_tool_with_identity_records_start() {
        let (result, session, invocation, tool) =
            run_fixture(true, Some("backend:v1"), true, false).await;
        result.unwrap();
        assert!(!tool.seen.lock().unwrap().is_empty());
        assert!(session.records().iter().any(|record| matches!(&record.event, Event::ToolStarted { operation_id, tool_execution: Some(_) } if *operation_id == invocation.operation_id)));
    }

    #[tokio::test]
    async fn poll_authorization_usage_host_expires_between_hooks() {
        type RetainedHost = Arc<std::sync::Mutex<Option<Arc<dyn ToolHost>>>>;

        struct PollUsageHook(&'static str, RetainedHost);
        #[async_trait::async_trait]
        impl crate::Extension for PollUsageHook {
            fn id(&self) -> &str {
                self.0
            }

            async fn before_tool_with_host(
                &self,
                _: &str,
                _: &serde_json::Value,
                _: &ToolContext,
                _: Option<&crate::ExtensionState>,
                host: Arc<dyn ToolHost>,
            ) -> crate::ExtensionResult<Decision> {
                assert!(host.supports_usage_records());
                let previous = self.1.lock().unwrap().replace(host);
                if let Some(previous) = previous {
                    assert!(!previous.supports_usage_records());
                }
                Ok(Decision::Allow)
            }
        }

        let tool = Arc::new(FixtureTool {
            pollable: true,
            pending: true,
            identity: Some("backend:v1"),
            seen: Arc::default(),
            callbacks: Arc::default(),
        });
        let retained = RetainedHost::default();
        let mut registry = Registry::default();
        registry
            .register(Arc::new(FixtureExtension(tool.clone())))
            .unwrap();
        for id in ["poll-usage-first", "poll-usage-second"] {
            registry
                .register(Arc::new(PollUsageHook(id, retained.clone())))
                .unwrap();
        }
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let mut invocation = recorded_turn(&mut session, crate::Tool::spec(tool.as_ref()), false);
        invocation.call.arguments = r#"{"path":"file"}"#.into();
        let cancel = CancellationToken::new();
        let timeout = Duration::from_secs(10);
        let prepared = Agent::turn_poll_normalize(&registry, timeout, &invocation, &cancel)
            .await
            .unwrap();
        let (sender, _incoming) = mpsc::channel(1);
        let host = Arc::new(LifecycleMessageHost {
            usage_scope: None,
            classifier: None,
            sender,
            idle: false,
            ui: None,
        });
        let outcome = Agent::turn_poll_authorize_and_run(
            &registry,
            timeout,
            &invocation,
            "job",
            prepared,
            &ExtensionStates::new(),
            &cancel,
            Some(host),
        )
        .await
        .unwrap();
        assert_eq!(outcome, Outcome::Succeeded("complete".into()));
        assert!(
            !retained
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .supports_usage_records()
        );
    }

    #[tokio::test]
    async fn unexpected_pending_requires_reconciliation() {
        let (result, session, invocation, _) = run_fixture(false, None, true, true).await;
        assert!(result.is_err());
        assert!(
            session
                .operations()
                .iter()
                .any(|(call, state)| call.operation_id == invocation.operation_id
                    && matches!(state, OperationState::Finished(Outcome::Unknown(_))))
        );
    }

    #[tokio::test]
    async fn invalid_strict_provenance_or_spec_rejects_before_callbacks() {
        for (mismatched_spec, forged) in [(true, false), (false, true)] {
            let (result, session, _, tool) =
                run_fixture_with(false, None, true, false, mismatched_spec, forged).await;
            assert!(result.is_err());
            assert!(tool.callbacks.lock().unwrap().is_empty());
            assert!(tool.seen.lock().unwrap().is_empty());
            assert!(
                !session
                    .records()
                    .iter()
                    .any(|record| matches!(record.event, Event::ToolStarted { .. }))
            );
        }
    }

    #[tokio::test]
    async fn mixed_batch_rejects_changed_fallback_spec_before_any_callback() {
        struct FallbackTool;
        #[async_trait::async_trait]
        impl crate::Tool for FallbackTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "fallback".into(),
                    description: "registered version".into(),
                    parameters: json!({"type":"object"}),
                }
            }
            async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
                panic!("fallback must not run")
            }
        }
        struct FallbackExtension;
        #[async_trait::async_trait]
        impl crate::Extension for FallbackExtension {
            fn id(&self) -> &str {
                "fallback-owner"
            }
            fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
                vec![Arc::new(FallbackTool)]
            }
        }

        let strict_tool = Arc::new(FixtureTool {
            pollable: false,
            pending: false,
            identity: None,
            seen: Arc::default(),
            callbacks: Arc::default(),
        });
        let strict_spec = crate::Tool::spec(strict_tool.as_ref());
        let mut fallback_spec = crate::Tool::spec(&FallbackTool);
        fallback_spec.description = "request version".into();
        let mut registry = Registry::default();
        registry
            .register(Arc::new(FixtureExtension(strict_tool.clone())))
            .unwrap();
        registry.register(Arc::new(FallbackExtension)).unwrap();
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let request = ModelRequest {
            model: "model".into(),
            messages: vec![],
            tools: vec![strict_spec.clone(), fallback_spec.clone()],
            max_output_tokens: 10,
        };
        let context = crate::ToolDispatchContext {
            request_id: Uuid::new_v4(),
            session_id: session.session_id(),
            external_id: session.external_session_id(),
            summary: false,
        };
        let declaration = |spec: &ToolSpec| crate::ToolDeclaration {
            spec: spec.clone(),
            constrained_sampling: Some(crate::ToolConstraint::JsonSchema {
                strict: crate::StrictToolPolicy::Prefer,
            }),
        };
        let declarations = vec![declaration(&strict_spec), declaration(&fallback_spec)];
        let effective = vec![
            crate::EffectiveToolDeclaration {
                spec: strict_spec.clone(),
                sampling: crate::EffectiveToolSampling::StrictJsonSchema {
                    original_schema: strict_spec.parameters.clone(),
                    normalization_version: crate::STRICT_TOOL_NORMALIZATION_VERSION,
                },
            },
            crate::EffectiveToolDeclaration {
                spec: fallback_spec,
                sampling: crate::EffectiveToolSampling::Unconstrained,
            },
        ];
        let decision =
            crate::ToolDecisionSnapshot::capture(&context, &request, &declarations, &effective)
                .unwrap();
        let event = Event::ModelRequested {
            model: request.model.clone(),
            messages: 0,
            tools: 2,
            max_output_tokens: 10,
            request_id: Some(context.request_id),
            context_head: Some(session.head()),
            context_sha256: Some(decision.request_sha256().into()),
            context_transformed: Some(false),
            context_configuration_sha256: None,
            tool_decision: None,
        };
        session
            .append_tool_decision_request(event, &decision, &request, &request, &declarations)
            .unwrap();
        let calls: Vec<_> = ["read", "fallback"]
            .into_iter()
            .map(|name| Invocation {
                operation_id: Uuid::new_v4(),
                call: crate::ToolCall {
                    id: name.into(),
                    name: name.into(),
                    arguments: if name == "read" {
                        r#"{"path":"file","limit":null}"#
                    } else {
                        "{}"
                    }
                    .into(),
                },
            })
            .collect();
        session
            .append(Event::ModelFinished {
                request_id: context.request_id,
                metadata: ModelMetadata::default(),
                usage: UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: Some(RecordedReply {
                    content: String::new(),
                    invocations: calls.clone(),
                    advertised_tools: vec!["read".into(), "fallback".into()],
                    request_tool_inputs: Default::default(),
                    max_output_tokens: 10,
                }),
            })
            .unwrap();
        session
            .append(Event::Assistant {
                content: String::new(),
                invocations: calls.clone(),
                usage: None,
                request_id: Some(context.request_id),
            })
            .unwrap();
        let agent = Agent {
            model: &FixtureModel,
            model_name: "model",
            registry: &registry,
            system_prompt: "",
            limits: Limits::default(),
        };
        let cancel = CancellationToken::new();
        let advertised = HashSet::from(["read".into(), "fallback".into()]);
        let scope = DispatchScope {
            cancellation: &cancel,
            advertised: &advertised,
            request_tool_inputs: &RequestToolInputs::new(),
            depth: 0,
            call_count: Arc::new(AtomicUsize::new(0)),
        };
        let mut observer = |_: Notification<'_>| {};
        let result = agent
            .dispatch_turn::<String>(
                &mut session,
                &calls,
                &scope,
                &mut ExtensionStates::new(),
                &mut observer,
                None,
            )
            .await;
        assert!(result.is_err());
        assert!(strict_tool.callbacks.lock().unwrap().is_empty());
        assert!(strict_tool.seen.lock().unwrap().is_empty());
        assert!(
            !session
                .records()
                .iter()
                .any(|record| matches!(record.event, Event::ToolStarted { .. }))
        );
    }

    #[tokio::test]
    async fn mixed_batch_skips_unknown_or_removed_tool_and_runs_valid_call() {
        for removed in [false, true] {
            let tool = Arc::new(FixtureTool {
                pollable: false,
                pending: false,
                identity: None,
                seen: Arc::default(),
                callbacks: Arc::default(),
            });
            let mut registry = Registry::default();
            registry
                .register(Arc::new(FixtureExtension(tool.clone())))
                .unwrap();
            let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
            let strict_spec = crate::Tool::spec(tool.as_ref());
            let missing_spec = ToolSpec {
                name: "missing".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            };
            let mut specs = vec![strict_spec.clone()];
            if removed {
                specs.push(missing_spec);
            }
            let request = ModelRequest {
                model: "model".into(),
                messages: vec![],
                tools: specs.clone(),
                max_output_tokens: 10,
            };
            let context = crate::ToolDispatchContext {
                request_id: Uuid::new_v4(),
                session_id: session.session_id(),
                external_id: session.external_session_id(),
                summary: false,
            };
            let declarations: Vec<_> = specs
                .iter()
                .map(|spec| crate::ToolDeclaration {
                    spec: spec.clone(),
                    constrained_sampling: Some(crate::ToolConstraint::JsonSchema {
                        strict: crate::StrictToolPolicy::Prefer,
                    }),
                })
                .collect();
            let effective: Vec<_> = specs
                .iter()
                .map(|spec| crate::EffectiveToolDeclaration {
                    spec: spec.clone(),
                    sampling: if spec.name == "read" {
                        crate::EffectiveToolSampling::StrictJsonSchema {
                            original_schema: spec.parameters.clone(),
                            normalization_version: crate::STRICT_TOOL_NORMALIZATION_VERSION,
                        }
                    } else {
                        crate::EffectiveToolSampling::Unconstrained
                    },
                })
                .collect();
            let decision =
                crate::ToolDecisionSnapshot::capture(&context, &request, &declarations, &effective)
                    .unwrap();
            session
                .append_tool_decision_request(
                    Event::ModelRequested {
                        model: request.model.clone(),
                        messages: 0,
                        tools: specs.len(),
                        max_output_tokens: 10,
                        request_id: Some(context.request_id),
                        context_head: Some(session.head()),
                        context_sha256: Some(decision.request_sha256().into()),
                        context_transformed: Some(false),
                        context_configuration_sha256: None,
                        tool_decision: None,
                    },
                    &decision,
                    &request,
                    &request,
                    &declarations,
                )
                .unwrap();
            let calls: Vec<_> = ["read", "missing"]
                .into_iter()
                .map(|name| Invocation {
                    operation_id: Uuid::new_v4(),
                    call: crate::ToolCall {
                        id: name.into(),
                        name: name.into(),
                        arguments: if name == "read" {
                            r#"{"path":"file","limit":null}"#
                        } else {
                            "{}"
                        }
                        .into(),
                    },
                })
                .collect();
            let advertised: HashSet<String> = specs.iter().map(|spec| spec.name.clone()).collect();
            session
                .append(Event::ModelFinished {
                    request_id: context.request_id,
                    metadata: ModelMetadata::default(),
                    usage: UsageReport::Unconfirmed,
                    failure: None,
                    partial: String::new(),
                    reply: Some(RecordedReply {
                        content: String::new(),
                        invocations: calls.clone(),
                        advertised_tools: specs.iter().map(|spec| spec.name.clone()).collect(),
                        request_tool_inputs: Default::default(),
                        max_output_tokens: 10,
                    }),
                })
                .unwrap();
            session
                .append(Event::Assistant {
                    content: String::new(),
                    invocations: calls.clone(),
                    usage: None,
                    request_id: Some(context.request_id),
                })
                .unwrap();
            let agent = Agent {
                model: &FixtureModel,
                model_name: "model",
                registry: &registry,
                system_prompt: "",
                limits: Limits::default(),
            };
            let cancel = CancellationToken::new();
            let scope = DispatchScope {
                cancellation: &cancel,
                advertised: &advertised,
                request_tool_inputs: &RequestToolInputs::new(),
                depth: 0,
                call_count: Arc::new(AtomicUsize::new(0)),
            };
            let mut observer = |_: Notification<'_>| {};
            agent
                .dispatch_turn::<String>(
                    &mut session,
                    &calls,
                    &scope,
                    &mut ExtensionStates::new(),
                    &mut observer,
                    None,
                )
                .await
                .unwrap();
            let operations = session.operations();
            assert!(operations.iter().any(|(call, state)| call == &calls[0]
                && matches!(state, OperationState::Finished(Outcome::Succeeded(_)))));
            assert!(operations.iter().any(|(call, state)| call == &calls[1]
                && matches!(state, OperationState::Finished(Outcome::Skipped(_)))));
            assert_eq!(
                *tool.seen.lock().unwrap(),
                vec![json!({"path":"file"}), json!({"path":"authorized"})]
            );
        }
    }

    #[tokio::test]
    async fn marked_poll_uses_authorized_arguments_and_rejects_backend_changes() {
        let tool = Arc::new(FixtureTool {
            pollable: true,
            pending: false,
            identity: Some("backend:v1"),
            seen: Arc::default(),
            callbacks: Arc::default(),
        });
        let mut registry = Registry::default();
        registry
            .register(Arc::new(FixtureExtension(tool.clone())))
            .unwrap();
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let invocation = recorded_turn(&mut session, crate::Tool::spec(tool.as_ref()), true);
        let request_id = session
            .branch()
            .iter()
            .find_map(|record| match &record.event {
                Event::Assistant {
                    request_id: Some(id),
                    ..
                } => Some(*id),
                _ => None,
            })
            .unwrap();
        let crate::RecordedToolDecision::Current(decision) =
            session.active_tool_decision(request_id).unwrap()
        else {
            panic!("expected decision")
        };
        let spec = crate::Tool::spec(tool.as_ref());
        let snapshot = crate::ToolExecutionSnapshot::capture(
            request_id,
            &invocation,
            "fixture",
            &spec,
            "backend:v1",
            decision.binding_sha256(),
            json!({"path":"authorized"}),
        )
        .unwrap();
        session
            .append_tool_execution_started(
                request_id,
                invocation.operation_id,
                &snapshot,
                "fixture",
                &spec,
                "backend:v1",
            )
            .unwrap();
        session
            .append(Event::ToolFinished {
                operation_id: invocation.operation_id,
                outcome: Outcome::Pending {
                    reference: "job".into(),
                },
                states: ExtensionStates::new(),
            })
            .unwrap();
        let start_id = session
            .branch()
            .iter()
            .find_map(|record| match &record.event {
                Event::ToolStarted { operation_id, .. }
                    if *operation_id == invocation.operation_id =>
                {
                    Some(record.id)
                }
                _ => None,
            })
            .unwrap();
        let records = session.records().to_vec();
        let metadata: std::collections::BTreeMap<_, _> = records
            .iter()
            .filter_map(|record| {
                session
                    .record_metadata(record.id)
                    .cloned()
                    .map(|value| (record.id, value))
            })
            .collect();
        let mut stripped_records = records.clone();
        let Event::ToolStarted { tool_execution, .. } =
            &mut stripped_records[(start_id - 1) as usize].event
        else {
            unreachable!()
        };
        *tool_execution = None;
        let mut stripped_metadata = metadata.clone();
        stripped_metadata.remove(&start_id);
        let stripped =
            Session::from_records_with_metadata(stripped_records, stripped_metadata).unwrap();
        assert!(turn_poll_snapshot(&stripped, &registry, &invocation).is_err());
        let mut duplicate = Session::from_records_with_metadata(records, metadata).unwrap();
        duplicate
            .append(Event::ToolStarted {
                operation_id: invocation.operation_id,
                tool_execution: None,
            })
            .unwrap();
        assert!(turn_poll_snapshot(&duplicate, &registry, &invocation).is_err());
        let prepared = turn_poll_snapshot(&session, &registry, &invocation)
            .unwrap()
            .unwrap();
        assert_eq!(prepared.1, json!({"path":"authorized"}));
        let outcome = Agent::turn_poll_authorize_and_run(
            &registry,
            Duration::from_secs(1),
            &invocation,
            "job",
            prepared,
            &ExtensionStates::new(),
            &CancellationToken::new(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(outcome, Outcome::Succeeded("complete".into()));
        assert_eq!(
            *tool.callbacks.lock().unwrap(),
            vec![("poll_authorize".into(), json!({"path":"authorized"}))]
        );
        assert_eq!(*tool.seen.lock().unwrap(), vec![json!({"polled":"job"})]);
        assert!(invocation.call.arguments.contains("null"));
        for (pollable, identity) in [(true, Some("backend:v2")), (false, None), (true, None)] {
            let changed = Arc::new(FixtureTool {
                pollable,
                pending: false,
                identity,
                seen: Arc::default(),
                callbacks: Arc::default(),
            });
            let mut changed_registry = Registry::default();
            changed_registry
                .register(Arc::new(FixtureExtension(changed.clone())))
                .unwrap();
            assert!(turn_poll_snapshot(&session, &changed_registry, &invocation).is_err());
            assert!(changed.seen.lock().unwrap().is_empty());
            assert!(changed.callbacks.lock().unwrap().is_empty());
        }
        let mut forged = invocation.clone();
        forged.call.arguments = "{}".into();
        assert!(turn_poll_snapshot(&session, &registry, &forged).is_err());
    }

    #[test]
    fn unconstrained_fallback_keeps_legacy_poll_preparation() {
        let tool = Arc::new(FixtureTool {
            pollable: true,
            pending: false,
            identity: None,
            seen: Arc::default(),
            callbacks: Arc::default(),
        });
        let mut registry = Registry::default();
        registry
            .register(Arc::new(FixtureExtension(tool.clone())))
            .unwrap();
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let invocation = recorded_turn(&mut session, crate::Tool::spec(tool.as_ref()), false);
        session
            .append(Event::ToolStarted {
                operation_id: invocation.operation_id,
                tool_execution: None,
            })
            .unwrap();
        session
            .append(Event::ToolFinished {
                operation_id: invocation.operation_id,
                outcome: Outcome::Pending {
                    reference: "job".into(),
                },
                states: ExtensionStates::new(),
            })
            .unwrap();
        assert!(
            turn_poll_snapshot(&session, &registry, &invocation)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn mixed_parallel_starts_keep_per_call_decisions() {
        struct FallbackTool;
        #[async_trait::async_trait]
        impl crate::Tool for FallbackTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "fallback".into(),
                    description: String::new(),
                    parameters: json!({"type":"object"}),
                }
            }
            fn can_poll(&self) -> bool {
                true
            }
            async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
                unreachable!()
            }
        }
        struct FallbackExtension;
        #[async_trait::async_trait]
        impl crate::Extension for FallbackExtension {
            fn id(&self) -> &str {
                "fallback-owner"
            }
            fn tools(&self) -> Vec<Arc<dyn crate::Tool>> {
                vec![Arc::new(FallbackTool)]
            }
        }
        let tool = Arc::new(FixtureTool {
            pollable: true,
            pending: false,
            identity: Some("backend:v1"),
            seen: Arc::default(),
            callbacks: Arc::default(),
        });
        let mut registry = Registry::default();
        registry
            .register(Arc::new(FixtureExtension(tool.clone())))
            .unwrap();
        registry.register(Arc::new(FallbackExtension)).unwrap();
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let specs = vec![
            crate::Tool::spec(tool.as_ref()),
            crate::Tool::spec(&FallbackTool),
        ];
        let request = ModelRequest {
            model: "model".into(),
            messages: vec![],
            tools: specs.clone(),
            max_output_tokens: 10,
        };
        let context = crate::ToolDispatchContext {
            request_id: Uuid::new_v4(),
            session_id: session.session_id(),
            external_id: session.external_session_id(),
            summary: false,
        };
        let declarations: Vec<_> = specs
            .iter()
            .map(|spec| crate::ToolDeclaration {
                spec: spec.clone(),
                constrained_sampling: Some(crate::ToolConstraint::JsonSchema {
                    strict: crate::StrictToolPolicy::Prefer,
                }),
            })
            .collect();
        let effective: Vec<_> = specs
            .iter()
            .map(|spec| crate::EffectiveToolDeclaration {
                spec: spec.clone(),
                sampling: if spec.name == "read" {
                    crate::EffectiveToolSampling::StrictJsonSchema {
                        original_schema: spec.parameters.clone(),
                        normalization_version: crate::STRICT_TOOL_NORMALIZATION_VERSION,
                    }
                } else {
                    crate::EffectiveToolSampling::Unconstrained
                },
            })
            .collect();
        let decision =
            crate::ToolDecisionSnapshot::capture(&context, &request, &declarations, &effective)
                .unwrap();
        session
            .append_tool_decision_request(
                Event::ModelRequested {
                    model: request.model.clone(),
                    messages: 0,
                    tools: 2,
                    max_output_tokens: 10,
                    request_id: Some(context.request_id),
                    context_head: Some(session.head()),
                    context_sha256: Some(decision.request_sha256().into()),
                    context_transformed: Some(false),
                    context_configuration_sha256: None,
                    tool_decision: None,
                },
                &decision,
                &request,
                &request,
                &declarations,
            )
            .unwrap();
        let calls: Vec<_> = ["read", "fallback"]
            .into_iter()
            .map(|name| Invocation {
                operation_id: Uuid::new_v4(),
                call: crate::ToolCall {
                    id: name.into(),
                    name: name.into(),
                    arguments: if name == "read" {
                        r#"{"path":"file","limit":null}"#
                    } else {
                        "{}"
                    }
                    .into(),
                },
            })
            .collect();
        session
            .append(Event::ModelFinished {
                request_id: context.request_id,
                metadata: ModelMetadata::default(),
                usage: UsageReport::Unconfirmed,
                failure: None,
                partial: String::new(),
                reply: Some(RecordedReply {
                    content: String::new(),
                    invocations: calls.clone(),
                    advertised_tools: vec!["read".into(), "fallback".into()],
                    request_tool_inputs: Default::default(),
                    max_output_tokens: 10,
                }),
            })
            .unwrap();
        session
            .append(Event::Assistant {
                content: String::new(),
                invocations: calls.clone(),
                usage: None,
                request_id: Some(context.request_id),
            })
            .unwrap();
        let snapshot = crate::ToolExecutionSnapshot::capture(
            context.request_id,
            &calls[0],
            "fixture",
            &specs[0],
            "backend:v1",
            decision.binding_sha256(),
            json!({"path":"authorized"}),
        )
        .unwrap();
        session
            .append_tool_execution_started(
                context.request_id,
                calls[0].operation_id,
                &snapshot,
                "fixture",
                &specs[0],
                "backend:v1",
            )
            .unwrap();
        session
            .append(Event::ToolStarted {
                operation_id: calls[1].operation_id,
                tool_execution: None,
            })
            .unwrap();
        for call in &calls {
            session
                .append(Event::ToolFinished {
                    operation_id: call.operation_id,
                    outcome: Outcome::Pending {
                        reference: "job".into(),
                    },
                    states: ExtensionStates::new(),
                })
                .unwrap();
        }
        assert_eq!(
            turn_poll_snapshot(&session, &registry, &calls[0])
                .unwrap()
                .unwrap()
                .1,
            json!({"path":"authorized"})
        );
        assert!(
            turn_poll_snapshot(&session, &registry, &calls[1])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn rejects_forged_invocation_and_superseded_turn_before_hooks() {
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let tool = FixtureTool {
            pollable: false,
            pending: false,
            identity: None,
            seen: Arc::default(),
            callbacks: Arc::default(),
        };
        let invocation = recorded_turn(&mut session, crate::Tool::spec(&tool), true);
        assert!(
            turn_active_decision(&session, std::slice::from_ref(&invocation))
                .unwrap()
                .is_some()
        );
        let mut forged = invocation.clone();
        forged.call.arguments = "{}".into();
        assert!(turn_active_decision(&session, &[forged]).is_err());
        session
            .append(Event::Assistant {
                content: "later".into(),
                invocations: vec![],
                usage: None,
                request_id: None,
            })
            .unwrap();
        assert!(turn_active_decision(&session, &[invocation]).is_err());
    }

    #[test]
    fn uses_actual_sampling_and_rejects_changed_tool_specs() {
        let spec = ToolSpec {
            name: "read".into(),
            description: String::new(),
            parameters: json!({"type":"object", "properties":{"path":{"type":"string"},"limit":{"type":"integer"}}, "required":["path"]}),
        };
        let request = crate::ModelRequest {
            model: "model".into(),
            messages: vec![],
            tools: vec![spec.clone()],
            max_output_tokens: 10,
        };
        let context = crate::ToolDispatchContext {
            request_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            external_id: "test".into(),
            summary: false,
        };
        let declaration = crate::ToolDeclaration {
            spec: spec.clone(),
            constrained_sampling: Some(crate::ToolConstraint::JsonSchema {
                strict: crate::StrictToolPolicy::Prefer,
            }),
        };
        let invocation = Invocation {
            operation_id: Uuid::new_v4(),
            call: crate::ToolCall {
                id: "call".into(),
                name: "read".into(),
                arguments: r#"{"path":"file","limit":null}"#.into(),
            },
        };
        for (sampling, expected) in [
            (
                crate::EffectiveToolSampling::StrictJsonSchema {
                    original_schema: spec.parameters.clone(),
                    normalization_version: crate::STRICT_TOOL_NORMALIZATION_VERSION,
                },
                json!({"path":"file"}),
            ),
            (
                crate::EffectiveToolSampling::Unconstrained,
                json!({"path":"file","limit":null}),
            ),
        ] {
            let snapshot = crate::ToolDecisionSnapshot::capture(
                &context,
                &request,
                std::slice::from_ref(&declaration),
                &[crate::EffectiveToolDeclaration {
                    spec: spec.clone(),
                    sampling,
                }],
            )
            .unwrap();
            let decision = snapshot
                .validate(
                    &context,
                    &request,
                    &request,
                    std::slice::from_ref(&declaration),
                )
                .unwrap();
            assert_eq!(
                turn_model_arguments(&invocation, Some(&decision)).unwrap(),
                expected
            );
            let mut changed = spec.clone();
            changed.description = "changed".into();
            assert!(
                !snapshot
                    .matches_registered_tool("fixture", &changed)
                    .unwrap()
            );
        }
        assert_eq!(
            turn_model_arguments(&invocation, None).unwrap(),
            json!({"path":"file","limit":null})
        );
        assert!(invocation.call.arguments.contains("null"));
    }
}

impl Agent<'_> {
    pub(super) async fn turn_poll_normalize(
        registry: &Registry,
        timeout: Duration,
        invocation: &Invocation,
        cancel: &CancellationToken,
    ) -> Result<(Arc<RegisteredTool>, serde_json::Value)> {
        let pending = || Error::PendingOperation(invocation.operation_id);
        let tool = registry
            .tool(&invocation.call.name)
            .filter(|tool| tool.tool.can_poll())
            .ok_or_else(pending)?;
        let args =
            crate::parse_tool_arguments(&invocation.call.arguments).map_err(|_| pending())?;
        let args = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = platform_time::timeout(timeout, tool.tool.prepare_arguments(args)) => result.ok().and_then(std::result::Result::ok).ok_or_else(pending)?,
        };
        if args.to_string().len() > 16 * 1024 * 1024 || !tool.validator.is_valid(&args) {
            return Err(pending());
        }
        Ok((tool, args))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn turn_poll_authorize_and_run(
        registry: &Registry,
        timeout: Duration,
        invocation: &Invocation,
        reference: &str,
        prepared: (Arc<RegisteredTool>, serde_json::Value),
        states: &ExtensionStates,
        cancel: &CancellationToken,
        host: Option<Arc<dyn ToolHost>>,
    ) -> Result<Outcome> {
        let (tool, args) = prepared;
        let pending = || Error::PendingOperation(invocation.operation_id);
        let cancellation = cancel.child_token();
        let _guard = cancellation.clone().drop_guard();
        let context = ToolContext {
            operation_id: invocation.operation_id,
            cancellation,
        };
        let authorize = async {
            for extension in &registry.extensions {
                let decision = hook(
                    extension.as_ref(),
                    match &host {
                        Some(host) => {
                            let lifetime = context.cancellation.child_token();
                            let _revoke = lifetime.clone().drop_guard();
                            let scoped = host
                                .with_callback_lifetime(lifetime)
                                .unwrap_or_else(|| host.clone());
                            extension
                                .before_tool_with_host(
                                    &invocation.call.name,
                                    &args,
                                    &context,
                                    states.get(extension.id()),
                                    scoped,
                                )
                                .await
                        }
                        None => {
                            extension
                                .before_tool(
                                    &invocation.call.name,
                                    &args,
                                    &context,
                                    states.get(extension.id()),
                                )
                                .await
                        }
                    },
                )?;
                if decision != Decision::Allow {
                    return Err(pending());
                }
            }
            Ok(())
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = platform_time::timeout(timeout, authorize) => result.map_err(|_| pending())??,
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = platform_time::timeout(timeout, tool.tool.poll(reference, context)) => result.ok().flatten().ok_or_else(pending),
        }
    }

    async fn turn_normalize(
        registry: &Registry,
        tool_timeout: Duration,
        invocation: &Invocation,
        advertised: &HashSet<String>,
        cancel: &CancellationToken,
        decision: Option<&crate::ToolDecisionSnapshot>,
    ) -> Result<TurnNormalized> {
        let call = &invocation.call;
        let Some(tool) = registry
            .tool(&call.name)
            .filter(|_| advertised.contains(&call.name))
        else {
            return Ok(TurnNormalized::Unavailable);
        };
        let validated = decision
            .map(|decision| {
                decision.validate_recorded(
                    decision.context(),
                    decision.request_sha256(),
                    decision.dispatch_sha256(),
                    decision.binding_sha256(),
                )
            })
            .transpose()
            .map_err(|_| Error::Session("invalid tool decision".into()))?;
        let args = match turn_model_arguments(invocation, validated.as_ref()) {
            Ok(arguments) => arguments,
            Err(error) => {
                if tool.tool.pi_argument_diagnostics() {
                    let parse_error = if validated.is_some() {
                        crate::parse_tool_arguments(&call.arguments).err()
                    } else {
                        Some(error.clone())
                    };
                    if let Some(parse_error) = parse_error {
                        let parse_error = bounded_pi_parse_error(parse_error, &call.arguments);
                        return Ok(TurnNormalized::ArgumentRejected(format!(
                            "Invalid arguments for tool \"{}\": {parse_error}",
                            call.name
                        )));
                    }
                }
                return Ok(TurnNormalized::Skipped(format!(
                    "Invalid arguments for tool \"{}\": {error}",
                    call.name
                )));
            }
        };
        if let Some(decision) = decision
            && turn_is_strict(decision, &tool.spec.name)?
        {
            turn_strict_tool_preflight(&tool)?;
        }
        let args = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = platform_time::timeout(tool_timeout, tool.tool.prepare_arguments(args)) => match result {
                Ok(Ok(arguments)) if arguments.to_string().len() <= 16 * 1024 * 1024 => arguments,
                Ok(Ok(_)) => return Ok(TurnNormalized::Skipped("prepared arguments exceed size limit".into())),
                Ok(Err(error)) if tool.tool.pi_argument_diagnostics() => {
                    return Ok(TurnNormalized::ArgumentRejected(error));
                }
                Ok(Err(error)) => return Ok(TurnNormalized::Skipped(format!("argument preparation failed: {error}"))),
                Err(_) => return Ok(TurnNormalized::Skipped("argument preparation timed out".into())),
            },
        };
        if !tool.validator.is_valid(&args) {
            if tool.tool.pi_argument_diagnostics()
                && let Ok(input) = turn_model_arguments(invocation, None)
            {
                return Ok(TurnNormalized::ArgumentRejected(pi_argument_diagnostic(
                    &tool.spec.name,
                    &tool.validator,
                    &input,
                    &args,
                )));
            }
            return Ok(TurnNormalized::Skipped(
                "arguments do not match the tool's JSON Schema".into(),
            ));
        }
        Ok(TurnNormalized::Ready { tool, args })
    }

    #[allow(clippy::too_many_arguments)]
    async fn turn_finish_preparation(
        registry: &Registry,
        tool_timeout: Duration,
        invocation: &Invocation,
        normalized: TurnNormalized,
        states: &ExtensionStates,
        cancel: &CancellationToken,
        host: Option<Arc<dyn ToolHost>>,
        nested: bool,
    ) -> Result<TurnPreparation> {
        let (tool, mut args) = match normalized {
            TurnNormalized::Ready { tool, args } => (tool, args),
            TurnNormalized::Unavailable => {
                return Ok(TurnPreparation::Skipped(TOOL_UNAVAILABLE.into()));
            }
            TurnNormalized::Skipped(reason) => return Ok(TurnPreparation::Skipped(reason)),
            TurnNormalized::ArgumentRejected(output) => {
                return Ok(TurnPreparation::ArgumentRejected(output));
            }
        };
        let call = &invocation.call;
        if !nested && registry.script_mcp_tool_is_withdrawn(&call.name) {
            return Ok(TurnPreparation::Skipped(format!(
                "no callable tool named {}",
                call.name
            )));
        }
        let cancellation = cancel.child_token();
        let guard = cancellation.clone().drop_guard();
        let context = ToolContext {
            operation_id: invocation.operation_id,
            cancellation,
        };
        let decision = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            decision = platform_time::timeout(tool_timeout, Self::turn_authorize(registry, &call.name, &mut args, &context, states, host)) =>
                decision.map_err(|_| Error::Config("pre-tool hooks timed out".into()))??,
        };
        if decision == Decision::Allow
            && let Some(preview) = &registry.authorized_tool_preview
        {
            let presentation = if nested {
                preview.preview_nested(&tool.owner, &call.name, &args, &context)
            } else {
                preview.preview(&tool.owner, &call.name, &args, &context)
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(Error::Cancelled),
                _ = presentation => {}
            }
        }
        Ok(match decision {
            Decision::Allow => TurnPreparation::Ready {
                state: states.get(&tool.owner).cloned(),
                tool,
                args,
                context,
                guard,
            },
            Decision::Deny(reason) => TurnPreparation::Skipped(reason),
        })
    }

    #[cfg(test)]
    pub(super) async fn turn_prepare(
        registry: &Registry,
        tool_timeout: Duration,
        invocation: &Invocation,
        advertised: &HashSet<String>,
        states: &ExtensionStates,
        cancel: &CancellationToken,
    ) -> Result<TurnPreparation> {
        let normalized =
            Self::turn_normalize(registry, tool_timeout, invocation, advertised, cancel, None)
                .await?;
        Self::turn_finish_preparation(
            registry,
            tool_timeout,
            invocation,
            normalized,
            states,
            cancel,
            None,
            false,
        )
        .await
    }

    async fn turn_authorize(
        registry: &Registry,
        name: &str,
        args: &mut serde_json::Value,
        context: &ToolContext,
        states: &ExtensionStates,
        host: Option<Arc<dyn ToolHost>>,
    ) -> Result<Decision> {
        for extension in &registry.extensions {
            let decision = hook(
                extension.as_ref(),
                match &host {
                    Some(host) => {
                        let lifetime = context.cancellation.child_token();
                        let _revoke = lifetime.clone().drop_guard();
                        let scoped = host
                            .with_callback_lifetime(lifetime)
                            .unwrap_or_else(|| host.clone());
                        extension
                            .tool_call_with_host(
                                name,
                                args,
                                context,
                                states.get(extension.id()),
                                scoped,
                            )
                            .await
                    }
                    None => {
                        extension
                            .tool_call(name, args, context, states.get(extension.id()))
                            .await
                    }
                },
            )?;
            if decision != Decision::Allow {
                return Ok(decision);
            }
            if args.to_string().len() > 16 * 1024 * 1024 {
                return Ok(Decision::Deny("tool arguments exceed size limit".into()));
            }
        }
        Ok(Decision::Allow)
    }

    async fn turn_invoke(
        preparation: TurnPreparation,
        cancel: &CancellationToken,
        host: Arc<dyn ToolHost>,
        programmatic: bool,
        omit_default_tool_timeout: bool,
        tool_timeout: Duration,
    ) -> ToolReply {
        let (tool, args, context, state, _guard) = match preparation {
            TurnPreparation::Ready {
                tool,
                args,
                context,
                state,
                guard,
            } => (tool, args, context, state, guard),
            TurnPreparation::Skipped(reason) => return Outcome::Skipped(reason).into(),
            TurnPreparation::ArgumentRejected(output) => {
                return Outcome::TextResult {
                    output,
                    details: Some(serde_json::json!({})),
                    is_error: true,
                }
                .into();
            }
        };
        let timeout = if omit_default_tool_timeout && !tool.tool.use_default_timeout() {
            None
        } else {
            Some(tool_timeout)
        };
        // Opted-in direct tools still receive the original execution budget.
        // Give their reply a bounded window for shutdown and formatting.
        let reply_timeout = if !programmatic && tool.tool.settles_host_timeout() {
            timeout.map(|budget| {
                budget
                    .checked_add(TOOL_TIMEOUT_SETTLEMENT_WINDOW)
                    .unwrap_or(budget)
            })
        } else {
            timeout
        };
        let invocation = async {
            if programmatic {
                tool.tool
                    .invoke_programmatic(args, context, state.as_ref(), host)
                    .await
            } else {
                tool.tool
                    .invoke_transaction_with_timeout(args, context, state.as_ref(), host, timeout)
                    .await
            }
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Outcome::Unknown("cancelled after dispatch was committed".into()).into(),
            result = async {
                match reply_timeout {
                    Some(timeout) => platform_time::timeout(timeout, invocation).await
                        .unwrap_or_else(|_| Outcome::Unknown("tool timed out".into()).into()),
                    None => invocation.await,
                }
            } => result,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn turn_transform(
        registry: &Registry,
        tool_timeout: Duration,
        invocation: &Invocation,
        reply: &mut ToolReply,
        states: &ExtensionStates,
        cancel: &CancellationToken,
        observer: &mut Observer<'_>,
        host: Option<Arc<dyn ToolHost>>,
    ) -> bool {
        let mut replaced = false;
        if matches!(
            reply.outcome,
            Outcome::Skipped(_) | Outcome::Unknown(_) | Outcome::Pending { .. }
        ) {
            return false;
        }
        for extension in registry
            .extensions
            .iter()
            .filter(|item| item.handles_tool_result())
        {
            let context = ToolContext {
                operation_id: invocation.operation_id,
                cancellation: cancel.child_token(),
            };
            let _cancel_on_drop = context.cancellation.clone().drop_guard();
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                result = platform_time::timeout(tool_timeout, async {
                    let scoped_host = host.as_ref().map(|host| {
                        let host = host.for_extension(extension.id()).unwrap_or_else(|| host.clone());
                        host.with_callback_lifetime(context.cancellation.clone()).unwrap_or(host)
                    });
                    crate::track_tool_result_presence(extension.as_ref(), &invocation.call, &reply.outcome, &context, states.get(extension.id()), scoped_host).await
                }) => result,
            };
            let error = match result {
                Ok(Ok((Some(outcome), preservation)))
                    if !matches!(
                        outcome,
                        Outcome::Skipped(_) | Outcome::Unknown(_) | Outcome::Pending { .. }
                    ) =>
                {
                    if preservation != Some(true) {
                        replaced = true;
                    }
                    reply.outcome = outcome;
                    continue;
                }
                Ok(Ok((None, _))) => continue,
                Ok(Ok((Some(_), _))) => "invalid replacement outcome".to_owned(),
                Ok(Err(error)) => error,
                Err(_) => "tool result hook timed out".to_owned(),
            };
            observer(Notification::ExtensionLifecycleError {
                extension: extension.id(),
                event: "tool_result",
                message: &error,
            });
        }
        replaced
    }
}

// The scheduler owns all operation metadata for one model tool turn. Tool futures
// send events back; only this loop is allowed to mutate the journal or state.
struct TurnCall {
    registry: Option<Arc<Registry>>,
    invocation: Invocation,
    parent: Option<String>,
    lane: Option<Uuid>,
    cancellation: CancellationToken,
    depth: usize,
    call_count: Arc<AtomicUsize>,
    reply: Option<oneshot::Sender<Outcome>>,
    parallel: bool,
    polled: bool,
    argument_rejected: bool,
    origin: ToolResultOrigin,
    phase: TurnPhase,
}
enum TurnPhase {
    Queued,
    Preparing,
    Prepared(TurnPreparation),
    Starting,
    Running,
    Polling,
    NotStarted(String),
    Done(Box<ToolReply>, Option<u64>),
    Transforming,
    Notifying,
    Finished,
}
#[derive(Default)]
struct TurnLane {
    calls: VecDeque<usize>,
    parallel: bool,
    active: usize,
}
enum TurnEvent {
    Normalized(
        usize,
        Result<TurnNormalized>,
        Vec<(String, &'static str, String)>,
    ),
    Prepared(
        usize,
        Result<TurnPreparation>,
        Option<Box<crate::RegistryUpdate>>,
    ),
    Begin(usize, TurnPreparation),
    Ran(
        usize,
        ToolReply,
        Option<u64>,
        Vec<(String, &'static str, String)>,
    ),
    Transformed(
        usize,
        Result<BoundedToolReply>,
        Option<u64>,
        Vec<(String, &'static str, String)>,
        bool,
    ),
    Notified(usize, Outcome, Vec<(String, &'static str, String)>),
    PollPrepared(
        usize,
        Result<(Arc<RegisteredTool>, serde_json::Value)>,
        String,
        Option<u64>,
        Vec<(String, &'static str, String)>,
    ),
    Polled(
        usize,
        Result<Outcome>,
        String,
        Option<u64>,
        Vec<(String, &'static str, String)>,
    ),
}
type TurnFuture = futures_util::future::BoxFuture<'static, TurnEvent>;

async fn start_turn_future(mut future: TurnFuture) -> TurnFuture {
    match futures_util::poll!(future.as_mut()) {
        std::task::Poll::Ready(event) => futures_util::future::ready(event).boxed(),
        std::task::Poll::Pending => future,
    }
}

fn turn_poll_unsettled(call: &TurnCall) -> bool {
    call.polled
        && matches!(
            call.phase,
            TurnPhase::Polling | TurnPhase::Done(..) | TurnPhase::Transforming
        )
}

fn turn_write_barrier(
    calls: &[TurnCall],
    positions: &HashMap<Uuid, usize>,
    writes: &HashSet<usize>,
    index: usize,
) -> bool {
    writes.iter().any(|&write_index| {
        let write = &calls[write_index];
        let mut parent = calls[index].lane;
        while let Some(operation) = parent {
            if operation == write.invocation.operation_id {
                return false;
            }
            parent = positions
                .get(&operation)
                .and_then(|&index| calls[index].lane);
        }
        // Mutations on unrelated branches must not overlap. Descendants of
        // the active write were handled above and may run on its behalf.
        if !calls[index].parallel {
            return true;
        }
        let Some(candidate_parent) = calls[index].lane else {
            return true;
        };
        let mut parent = write.lane;
        while let Some(operation) = parent {
            if operation == candidate_parent {
                return true;
            }
            parent = positions
                .get(&operation)
                .and_then(|&index| calls[index].lane);
        }
        false
    })
}

fn turn_is_started_peer_descendant(
    calls: &[TurnCall],
    positions: &HashMap<Uuid, usize>,
    origin: usize,
    index: usize,
) -> bool {
    let mut failed_branch = vec![origin];
    let mut parent = calls[origin].lane;
    while let Some(operation) = parent {
        let Some(&ancestor_index) = positions.get(&operation) else {
            break;
        };
        failed_branch.push(ancestor_index);
        parent = calls[ancestor_index].lane;
    }
    let mut parent = calls[index].lane;
    while let Some(operation) = parent {
        let Some(&ancestor_index) = positions.get(&operation) else {
            return false;
        };
        let ancestor = &calls[ancestor_index];
        if !matches!(ancestor.phase, TurnPhase::Queued | TurnPhase::Finished)
            && failed_branch
                .iter()
                .any(|&failed| failed != ancestor_index && calls[failed].lane == ancestor.lane)
        {
            return true;
        }
        parent = ancestor.lane;
    }
    false
}

fn record_turn_error(
    first: &mut Option<Error>,
    origin: &mut Option<usize>,
    index: usize,
    error: Error,
) {
    if first.is_none()
        || (matches!(first, Some(Error::PendingOperation(_)))
            && !matches!(error, Error::PendingOperation(_)))
        || (matches!(error, Error::Reconciliation(_))
            && !matches!(first, Some(Error::Reconciliation(_))))
    {
        *first = Some(error);
        *origin = Some(index);
    }
}

impl Agent<'_> {
    pub(super) async fn dispatch_turn<T: Into<AgentInput> + Send>(
        &self,
        session: &mut Session,
        invocations: &[Invocation],
        scope: &DispatchScope<'_>,
        states: &mut ExtensionStates,
        observer: &mut Observer<'_>,
        mut inputs: Option<&mut mpsc::Receiver<T>>,
    ) -> Result<Option<crate::RegistryUpdate>> {
        let turn_decision = if scope.depth == 0 {
            turn_active_decision(session, invocations)?.map(Arc::new)
        } else {
            None
        };
        let mut advertised = scope.advertised.clone();
        if scope.depth == 0 {
            // The current registry may have demoted a tool since the model saw it.
            advertised.retain(|name| self.registry.tool_is_model_declarable(name));
        }
        if let Some(decision) = turn_decision.as_deref() {
            turn_preflight_decision_calls(self.registry, &advertised, invocations, decision)?;
        }
        let observe_tools = self.registry.extensions.iter().any(|extension| {
            extension.handles_lifecycle() && extension.handles_tool_execution_lifecycle()
        });
        let ui = (!invocations.is_empty())
            .then(|| crate::ui_prompt::for_turn(self.registry, states, self.limits.tool_timeout))
            .flatten();
        let (requests, mut incoming) = mpsc::channel::<Vec<NestedRequest>>(32);
        let observe_progress = self.registry.extensions.iter().any(|extension| {
            extension.handles_lifecycle()
                && extension.handles_tool_execution_lifecycle()
                && extension.handles_tool_execution_updates()
        });
        let (progress_output, mut progress) = mpsc::channel::<TurnProgress>(32);
        let (user_messages, mut user_inputs) =
            mpsc::channel::<crate::extension_user_input::UserMessageRequest>(32);
        let mut user_preparation = FuturesOrdered::new();
        let (lifecycle_sender, mut lifecycle_messages) = mpsc::channel(32);
        let lifecycle_host = Arc::new(LifecycleMessageHost {
            usage_scope: None,
            classifier: self.registry.classifier.clone(),
            sender: lifecycle_sender.clone(),
            idle: false,
            ui: ui.clone(),
        });
        let live_model = session.live_model.clone();
        let mut futures = FuturesUnordered::<TurnFuture>::new();
        let mut calls = Vec::<TurnCall>::new();
        let mut positions = HashMap::<Uuid, usize>::new();
        let mut writes = HashSet::<usize>::new();
        let mut lanes = HashMap::<Option<Uuid>, TurnLane>::new();
        let mut snapshots = HashMap::<Uuid, ReplySnapshot>::new();
        let mut nested_groups = HashMap::<usize, (Vec<usize>, bool)>::new();
        let mut dispatch_registry = Arc::new(self.registry.clone());
        let call_registry = |call: &TurnCall, dispatch_registry: &Arc<Registry>| {
            call.registry.as_ref().unwrap_or(dispatch_registry).clone()
        };
        let mut all_tools: HashSet<String> =
            self.registry.tool_snapshot().keys().cloned().collect();
        let mut specs = Arc::new(self.registry.tool_specs());
        let mut script_output_schemas = Arc::new(self.registry.script_output_schemas());
        let mut script_tool_namespaces = Arc::new(self.registry.script_tool_namespaces());
        let mut script_tool_original_names = Arc::new(self.registry.script_tool_original_names());
        let mut script_tool_pre_registration_names =
            Arc::new(self.registry.script_tool_pre_registration_names());
        let mut catalog_update: Option<crate::RegistryUpdate> = None;
        let mut first_error = None;
        let mut error_origin = None;
        for invocation in invocations {
            let index = calls.len();
            positions.insert(invocation.operation_id, index);
            calls.push(TurnCall {
                registry: None,
                invocation: invocation.clone(),
                parent: None,
                lane: None,
                cancellation: scope.cancellation.child_token(),
                depth: scope.depth,
                call_count: scope.call_count.clone(),
                reply: None,
                parallel: self
                    .registry
                    .tool(&invocation.call.name)
                    .is_some_and(|tool| tool.tool.execution() == ToolExecution::ParallelRead),
                polled: false,
                argument_rejected: false,
                origin: ToolResultOrigin::default(),
                phase: TurnPhase::Queued,
            });
            lanes.entry(None).or_default().calls.push_back(index);
        }
        // Root calls are a fixed model-provided list. Match the original
        // dispatch contract by preparing each fixed group before starting any
        // member; dynamically arriving nested calls are never batched here.
        let refreshes_catalog = |index: usize| {
            let name = &invocations[index].call.name;
            scope.depth == 0
                && advertised.contains(name)
                && self.registry.refreshes_before_call(name)
        };
        let mut root_groups = VecDeque::<(Vec<usize>, bool)>::new();
        let mut start = 0;
        while start < invocations.len() {
            let mut end = start + 1;
            let refresh = refreshes_catalog(start);
            if calls[start].parallel && !refresh {
                while end < invocations.len()
                    && end - start < 8
                    && calls[end].parallel
                    && !refreshes_catalog(end)
                {
                    end += 1;
                }
            }
            root_groups.push_back(((start..end).collect(), refresh));
            start = end;
        }
        loop {
            while root_groups.front().is_some_and(|(group, _)| {
                group
                    .iter()
                    .all(|&index| matches!(calls[index].phase, TurnPhase::Finished))
            }) {
                root_groups.pop_front();
            }
            let fatal = first_error.is_some();
            if fatal {
                for index in 0..calls.len() {
                    let peer_read = calls[index].parallel
                        && error_origin.is_some_and(|origin| {
                            turn_is_started_peer_descendant(&calls, &positions, origin, index)
                        });
                    if matches!(calls[index].phase, TurnPhase::Prepared(_)) && !peer_read {
                        calls[index].phase =
                            TurnPhase::NotStarted("group preparation failed".into());
                    }
                }
            }
            if fatal {
                let failed_lane = error_origin.map(|index: usize| calls[index].lane);
                if failed_lane
                    .is_some_and(|lane| lanes.get(&lane).is_none_or(|lane| lane.active == 0))
                {
                    let mut parent = error_origin.and_then(|index: usize| calls[index].lane);
                    while let Some(operation) = parent {
                        let Some(call) = calls
                            .iter()
                            .find(|call| call.invocation.operation_id == operation)
                        else {
                            break;
                        };
                        call.cancellation.cancel();
                        parent = call.lane;
                    }
                }
                if lanes.values().all(|lane| lane.active == 0) {
                    break;
                }
            }
            let polling = calls.iter().any(turn_poll_unsettled);
            // A lane admits at most eight consecutive reads. A write closes the
            // current lane epoch until all earlier calls have settled.
            for (lane_id, lane) in &mut lanes {
                if lane
                    .calls
                    .iter()
                    .any(|&index| matches!(calls[index].phase, TurnPhase::Polling))
                {
                    continue;
                }
                let mut preparing = lane
                    .calls
                    .iter()
                    .any(|&index| matches!(calls[index].phase, TurnPhase::Preparing));
                for &index in &lane.calls {
                    if !matches!(calls[index].phase, TurnPhase::Queued) {
                        continue;
                    }
                    if preparing {
                        break;
                    }
                    if lane_id.is_none()
                        && !root_groups
                            .front()
                            .is_some_and(|(group, _)| group.contains(&index))
                    {
                        break;
                    }
                    if fatal && !calls[index].parallel {
                        lane.active += 1;
                        calls[index].phase =
                            TurnPhase::NotStarted("turn requires reconciliation".into());
                        continue;
                    }
                    if fatal
                        && !error_origin.is_some_and(|origin| {
                            turn_is_started_peer_descendant(&calls, &positions, origin, index)
                        })
                    {
                        break;
                    }
                    let parallel = calls[index].parallel;
                    if polling && !parallel {
                        break;
                    }
                    if turn_write_barrier(&calls, &positions, &writes, index) {
                        break;
                    }
                    if lane.active == 0 {
                        lane.parallel = parallel;
                    }
                    if lane.active != 0 && (!lane.parallel || !parallel) {
                        break;
                    }
                    let preparing_count = lane
                        .calls
                        .iter()
                        .filter(|&&item| {
                            matches!(
                                calls[item].phase,
                                TurnPhase::Preparing | TurnPhase::Prepared(_)
                            )
                        })
                        .count();
                    if (lane_id.is_none() && lane.active >= 8)
                        || (lane_id.is_some() && preparing_count >= 8)
                    {
                        break;
                    }
                    lane.active += 1;
                    calls[index].phase = TurnPhase::Preparing;
                    preparing = true;
                    if !parallel {
                        writes.insert(index);
                    }
                    let registry = call_registry(&calls[index], &dispatch_registry);
                    let state_snapshot = states.clone();
                    let advertised = if calls[index].depth == 0 {
                        advertised.clone()
                    } else if calls[index].registry.is_some() {
                        HashSet::from([calls[index].invocation.call.name.clone()])
                    } else {
                        all_tools.clone()
                    };
                    let invocation = calls[index].invocation.clone();
                    let parent = calls[index].parent.clone();
                    let cancel = calls[index].cancellation.clone();
                    let model_timeout = self.limits.model_timeout;
                    let tool_timeout = self.limits.tool_timeout;
                    let hook_host = lifecycle_host.clone();
                    let decision = if calls[index].lane.is_none() {
                        turn_decision.clone()
                    } else {
                        None
                    };
                    // Pi exposes an attempt before preparation or authorization.
                    // The durable ToolStarted record still marks actual dispatch.
                    let start = (observe_tools || registry.publish_tool_attempts).then(|| {
                        crate::LifecycleEvent::ToolExecutionStart {
                            tool_call_id: invocation.call.id.clone(),
                            tool_name: invocation.call.name.clone(),
                            args: crate::parse_tool_arguments(&invocation.call.arguments)
                                .unwrap_or(serde_json::Value::Null),
                            parent_tool_call_id: parent,
                        }
                    });
                    if registry.publish_tool_attempts
                        && let Some(event) = &start
                    {
                        with_tool_attempt(invocation.operation_id, || {
                            observer(Notification::ToolProgress(event));
                        });
                    }
                    futures.push(async move {
                        let mut errors = Vec::new();
                        if observe_tools && let Some(event) = start {
                            let mut collect = |event: Notification<'_>| if let Notification::ExtensionLifecycleError { extension, event, message } = event { errors.push((extension.to_owned(), event, message.to_owned())); };
                            tokio::select! { biased; _ = cancel.cancelled() => {}, _ = crate::lifecycle::notify_with_host(&registry, event, &state_snapshot, model_timeout, &mut collect, hook_host) => {} }
                        }
                        let result = Self::turn_normalize(
                            &registry, tool_timeout, &invocation, &advertised, &cancel,
                            decision.as_deref(),
                        ).await;
                        TurnEvent::Normalized(index, result, errors)
                    }.boxed());
                    if !parallel {
                        break;
                    }
                }
            }
            if !fatal
                && let Some((group, _)) = root_groups.front()
                && group.iter().all(|&index| {
                    matches!(calls[index].phase, TurnPhase::Prepared(_))
                        && (!polling || calls[index].parallel)
                })
            {
                for &index in group {
                    let TurnPhase::Prepared(prepared) =
                        std::mem::replace(&mut calls[index].phase, TurnPhase::Starting)
                    else {
                        unreachable!()
                    };
                    futures.push(
                        futures_util::future::ready(TurnEvent::Begin(index, prepared)).boxed(),
                    );
                }
            }
            // A submitted batch is authorized together, but available read
            // slots may be filled gradually while other reads are active.
            let group_ids: Vec<usize> = nested_groups.keys().copied().collect();
            for id in group_ids {
                let (group, ready) = nested_groups.get_mut(&id).expect("nested group");
                // A scoped cancellation can arrive after one member prepared
                // but before its peers finish preparation. Retire prepared
                // members and detach skipped members from the batch gate; the
                // lane still journals their skipped outcomes in order.
                for &index in group.iter() {
                    if !scope.cancellation.is_cancelled()
                        && calls[index].cancellation.is_cancelled()
                        && matches!(calls[index].phase, TurnPhase::Prepared(_))
                    {
                        calls[index].phase =
                            TurnPhase::NotStarted("cancelled before dispatch".into());
                    }
                }
                group.retain(|&index| {
                    !matches!(
                        calls[index].phase,
                        TurnPhase::NotStarted(_) | TurnPhase::Finished
                    )
                });
                if group.is_empty() {
                    nested_groups.remove(&id);
                    continue;
                }
                if !*ready
                    && group
                        .iter()
                        .all(|&index| matches!(calls[index].phase, TurnPhase::Prepared(_)))
                {
                    *ready = true;
                }
                if !*ready {
                    continue;
                }
                while let Some(&index) = group.first() {
                    let peer_read = calls[index].parallel
                        && error_origin.is_some_and(|origin| {
                            turn_is_started_peer_descendant(&calls, &positions, origin, index)
                        });
                    if (fatal && !peer_read) || (polling && !calls[index].parallel) {
                        break;
                    }
                    let lane = lanes.get(&calls[index].lane).expect("turn lane");
                    if lane
                        .calls
                        .iter()
                        .take_while(|&&item| item != index)
                        .any(|&item| {
                            matches!(
                                calls[item].phase,
                                TurnPhase::Queued | TurnPhase::Preparing | TurnPhase::Prepared(_)
                            )
                        })
                    {
                        break;
                    }
                    let running = lane
                        .calls
                        .iter()
                        .filter(|&&item| {
                            matches!(
                                calls[item].phase,
                                TurnPhase::Starting
                                    | TurnPhase::Running
                                    | TurnPhase::Done(..)
                                    | TurnPhase::Transforming
                                    | TurnPhase::Notifying
                                    | TurnPhase::Polling
                            )
                        })
                        .count();
                    if running >= 8 {
                        break;
                    }
                    group.remove(0);
                    let TurnPhase::Prepared(prepared) =
                        std::mem::replace(&mut calls[index].phase, TurnPhase::Starting)
                    else {
                        unreachable!()
                    };
                    futures.push(
                        futures_util::future::ready(TurnEvent::Begin(index, prepared)).boxed(),
                    );
                }
                if group.is_empty() {
                    nested_groups.remove(&id);
                }
            }
            let skipped = lanes
                .values()
                .filter_map(|lane| lane.calls.front().copied())
                .filter(|&index| matches!(calls[index].phase, TurnPhase::NotStarted(_)))
                .collect::<Vec<_>>();
            let skipped_any = !skipped.is_empty();
            for index in skipped {
                let TurnPhase::NotStarted(reason) =
                    std::mem::replace(&mut calls[index].phase, TurnPhase::Finished)
                else {
                    unreachable!()
                };
                let outcome = Outcome::Skipped(reason);
                commit_with_reply(
                    session,
                    Event::ToolFinished {
                        operation_id: calls[index].invocation.operation_id,
                        outcome: outcome.clone(),
                        states: ExtensionStates::new(),
                    },
                    observer,
                    Some(&snapshots),
                    None,
                )?;
                if let Some(reply) = calls[index].reply.take() {
                    let _ = reply.send(outcome);
                }
                snapshots.remove(&calls[index].invocation.operation_id);
                writes.remove(&index);
                let lane = lanes.get_mut(&calls[index].lane).expect("turn lane");
                assert_eq!(lane.calls.pop_front(), Some(index));
                lane.active -= 1;
            }
            if fatal && lanes.values().all(|lane| lane.active == 0) {
                break;
            }
            if skipped_any {
                continue;
            }
            // The lane head alone transforms against the state committed at
            // hook start. Other lanes can commit while this hook is suspended;
            // its snapshot remains unchanged and the hook is never replayed.
            for lane in lanes.values() {
                let Some(&index) = lane.calls.front() else {
                    continue;
                };
                let phase = std::mem::replace(&mut calls[index].phase, TurnPhase::Transforming);
                let TurnPhase::Done(reply, duration) = phase else {
                    calls[index].phase = phase;
                    continue;
                };
                let mut reply = *reply;
                let argument_rejected = calls[index].argument_rejected;
                let registry = call_registry(&calls[index], &dispatch_registry);
                let snapshot = states.clone();
                let invocation = calls[index].invocation.clone();
                let cancel = calls[index].cancellation.clone();
                let timeout = self.limits.tool_timeout;
                let hook_host = callback_root_host(
                    None,
                    lifecycle_sender.clone(),
                    invocation.operation_id,
                    "recovered_tool_result",
                );
                let output_limit = self.tool_output_limit(session, &invocation);
                let origin = calls[index].origin;
                let message_hooks = if calls[index].lane.is_none() && !cancel.is_cancelled() {
                    crate::message_hooks::MessageHooks::for_states(
                        &registry,
                        &snapshot,
                        self.limits.model_timeout,
                    )
                } else {
                    None
                };
                let future = async move {
                    let mut errors = Vec::new();
                    let mut collect = |event: Notification<'_>| {
                        if let Notification::ExtensionLifecycleError {
                            extension,
                            event,
                            message,
                        } = event
                        {
                            errors.push((extension.to_owned(), event, message.to_owned()));
                        }
                    };
                    let replaced = !argument_rejected
                        && Self::turn_transform(
                            &registry,
                            timeout,
                            &invocation,
                            &mut reply,
                            &snapshot,
                            &cancel,
                            &mut collect,
                            Some(hook_host),
                        )
                        .await;
                    let result = match BoundedToolReply::new(reply, output_limit, origin) {
                        Ok(mut bounded) => {
                            if let Some(mut hooks) = message_hooks
                                && !cancel.is_cancelled()
                            {
                                bounded.reply.outcome = hooks
                                    .tool(&invocation.call.id, bounded.reply.outcome, output_limit)
                                    .await;
                                hooks.report_errors(&mut collect);
                            }
                            Ok(bounded)
                        }
                        Err(error) => Err(error),
                    };
                    TurnEvent::Transformed(index, result, duration, errors, replaced)
                }
                .boxed();
                let started = start_turn_future(future).await;
                futures.push(started);
            }
            if lanes.values().all(|lane| lane.calls.is_empty()) {
                break;
            }
            tokio::select! {
                Some(batch) = incoming.recv() => {
                    let mut group_indices = Vec::new();
                    for request in batch {
                        let operation_id = Uuid::new_v4();
                        let invocation = Invocation { operation_id, call: crate::ToolCall { id: operation_id.to_string(), name: request.name, arguments: request.arguments.to_string() } };
                        commit(session, Event::ToolPlanned { invocation: invocation.clone(), parent_operation: request.parent_operation }, observer)?;
                        let parent = tool_parent_call_id(session, invocation.operation_id);
                        let lane = Some(request.parent_operation);
                        let index = calls.len();
                        positions.insert(invocation.operation_id, index);
                        snapshots.insert(invocation.operation_id, request.snapshot);
                        let registry = request.registry;
                        let registered = registry.as_deref().unwrap_or(&dispatch_registry);
                        let parallel = registered.tool(&invocation.call.name).is_some_and(|tool| tool.tool.execution() == ToolExecution::ParallelRead);
                        calls.push(TurnCall { registry, parallel, polled: false, argument_rejected: false, origin: ToolResultOrigin::default(), invocation, parent, lane, cancellation: request.cancellation, depth: request.depth, call_count: request.call_count, reply: Some(request.reply), phase: TurnPhase::Queued });
                        lanes.entry(lane).or_default().calls.push_back(index);
                        group_indices.push(index);
                    }
                    let mut start = 0;
                    while start < group_indices.len() {
                        let mut end = start + 1;
                        if calls[group_indices[start]].parallel {
                            while end < group_indices.len() && end - start < 8 && calls[group_indices[end]].parallel { end += 1; }
                        }
                        let group = group_indices[start..end].to_vec();
                        nested_groups.insert(group[0], (group, false));
                        start = end;
                    }
                },
                Some(event) = futures.next() => match event {
                    TurnEvent::Normalized(index, normalized, errors) => {
                        for (extension,event,message) in &errors { observer(Notification::ExtensionLifecycleError { extension, event, message }); }
                        match normalized {
                            Err(error) => { let reason = error.to_string(); if !(matches!(error, Error::Cancelled) && calls[index].lane.is_some() && calls[index].cancellation.is_cancelled() && !scope.cancellation.is_cancelled()) { record_turn_error(&mut first_error, &mut error_origin, index, error); } calls[index].phase = TurnPhase::NotStarted(reason); }
                            Ok(TurnNormalized::Unavailable) => {
                                let call = &calls[index];
                                let name = &call.invocation.call.name;
                                // Dispatch uses the request's declarations. Advice uses the refreshed
                                // catalog and loadout changes committed by earlier calls in this reply.
                                let advice = if call.depth == 0
                                    && !scope.advertised.contains(name)
                                    && !call.cancellation.is_cancelled()
                                {
                                    dispatch_registry.missing_tool_error(
                                        name,
                                        scope.advertised,
                                        specs.as_slice(),
                                        states,
                                        scope.request_tool_inputs,
                                        observer,
                                    )
                                } else {
                                    None
                                };
                                calls[index].phase = TurnPhase::Prepared(TurnPreparation::Skipped(
                                    advice.unwrap_or_else(|| TOOL_UNAVAILABLE.into()),
                                ));
                            }
                            Ok(normalized) => {
                                let registry = call_registry(&calls[index], &dispatch_registry); let snapshot = states.clone();
                                let invocation = calls[index].invocation.clone(); let cancel = calls[index].cancellation.clone(); let timeout = self.limits.tool_timeout;
                                let hook_host = lifecycle_host.clone();
                                let nested = calls[index].lane.is_some();
                                let refresh = !nested
                                    && root_groups.front().is_some_and(|(_, refresh)| *refresh);
                                let model_timeout = self.limits.model_timeout;
                                let decision = turn_decision.clone();
                                let future = async move {
                                    let mut result = Self::turn_finish_preparation(&registry, timeout, &invocation, normalized, &snapshot, &cancel, Some(hook_host), nested).await;
                                    let mut catalog = None;
                                    if refresh && let Ok(TurnPreparation::Ready { args, .. }) = &result {
                                        match tokio::select! {
                                            biased;
                                            _ = cancel.cancelled() => Err(Error::Cancelled),
                                            update = registry.refreshed_before_call(&invocation.call.name, args, model_timeout) => update,
                                        } {
                                            Ok(Some(mut update)) => {
                                                update.registry.isolate_tool_runtime();
                                                result = result.and_then(|prepared| {
                                                    prepared.with_refreshed_tool(&update.registry, decision.as_deref())
                                                });
                                                catalog = Some(Box::new(update));
                                            }
                                            Ok(None) => {}
                                            Err(error) => result = Err(error),
                                        }
                                    }
                                    TurnEvent::Prepared(index, result, catalog)
                                }.boxed();
                                let started = start_turn_future(future).await;
                                futures.push(started);
                            }
                        }
                    }
                    TurnEvent::Prepared(index, prepared, update) => {
                        if let Some(update) = update {
                            all_tools = update.registry.tool_snapshot().keys().cloned().collect();
                            specs = Arc::new(update.registry.tool_specs());
                            script_output_schemas = Arc::new(update.registry.script_output_schemas());
                            script_tool_namespaces = Arc::new(update.registry.script_tool_namespaces());
                            script_tool_original_names = Arc::new(update.registry.script_tool_original_names());
                            script_tool_pre_registration_names = Arc::new(update.registry.script_tool_pre_registration_names());
                            dispatch_registry = Arc::new(update.registry.clone());
                            catalog_update = Some(*update);
                        }
                        match prepared {
                            Err(error) => { let reason = error.to_string(); if !(matches!(error, Error::Cancelled) && calls[index].lane.is_some() && calls[index].cancellation.is_cancelled() && !scope.cancellation.is_cancelled()) { record_turn_error(&mut first_error, &mut error_origin, index, error); } calls[index].phase = TurnPhase::NotStarted(reason); }
                            Ok(prepared) => { calls[index].phase = TurnPhase::Prepared(prepared); }
                        }
                    }
                    TurnEvent::Begin(index, prepared) => {
                                if !calls[index].parallel && calls.iter().any(turn_poll_unsettled) {
                                    calls[index].phase = TurnPhase::Prepared(prepared);
                                    if calls[index].lane.is_some() { nested_groups.insert(index, (vec![index], true)); }
                                    continue;
                                }
                                if calls[index].cancellation.is_cancelled() {
                                    if calls[index].lane.is_none() || scope.cancellation.is_cancelled() {
                                        record_turn_error(&mut first_error, &mut error_origin, index, Error::Cancelled);
                                    }
                                    calls[index].phase = TurnPhase::NotStarted("cancelled before dispatch".into());
                                    continue;
                                }
                                if first_error.is_some() && (!calls[index].parallel || !error_origin.is_some_and(|origin| turn_is_started_peer_descendant(&calls, &positions, origin, index))) {
                                    calls[index].phase = TurnPhase::NotStarted("turn stopped before dispatch".into());
                                    continue;
                                }
                                let registry = call_registry(&calls[index], &dispatch_registry);
                                // The live selection can change while authorization is pending.
                                let name = &calls[index].invocation.call.name;
                                let prepared = if matches!(&prepared, TurnPreparation::Ready { .. })
                                    && registry.script_mcp_tool_is_withdrawn(name)
                                {
                                    TurnPreparation::Skipped(format!("no callable tool named {name}"))
                                } else {
                                    prepared
                                };
                                let ran = matches!(&prepared, TurnPreparation::Ready { .. });
                                calls[index].argument_rejected = matches!(&prepared, TurnPreparation::ArgumentRejected(_));
                                if let TurnPreparation::Ready { tool, args, .. } = &prepared {
                                    calls[index].origin = ToolResultOrigin::for_tool(tool.tool.as_ref());
                                    let strict_decision = if calls[index].lane.is_none() {
                                        match turn_decision.as_ref() {
                                            Some(decision) if turn_is_strict(decision, &tool.spec.name)? => Some(decision),
                                            _ => None,
                                        }
                                    } else { None };
                                    if let Some(decision) = strict_decision {
                                        let identity = turn_recovery_identity(tool)?;
                                        let invocation = &calls[index].invocation;
                                        let request_id = decision.context().request_id;
                                        let snapshot = crate::ToolExecutionSnapshot::capture(request_id, invocation, &tool.owner, &tool.spec, &identity, decision.binding_sha256(), args.clone())?;
                                        let record = session.append_tool_execution_started(request_id, invocation.operation_id, &snapshot, &tool.owner, &tool.spec, &identity)?;
                                        observer(Notification::Committed(record));
                                    } else {
                                        commit(session, Event::ToolStarted { operation_id: calls[index].invocation.operation_id, tool_execution: None }, observer)?;
                                    }
                                }
                                let cancellation = match &prepared { TurnPreparation::Ready { context, .. } => context.cancellation.clone(), TurnPreparation::Skipped(_) | TurnPreparation::ArgumentRejected(_) => calls[index].cancellation.child_token() };
                                let (updates, mut progress_input) = mpsc::channel::<TurnProgress>(32);
                                let (finish_progress, mut finish_signal) = oneshot::channel();
                                let progress_output = progress_output.clone();
                                let progress_registry = call_registry(&calls[index], &dispatch_registry);
                                let progress_states = states.clone();
                                let bounded_progress_hooks = matches!(&prepared, TurnPreparation::Ready { tool, .. } if tool.tool.bounds_progress_hooks());
                                let progress_timeout = self.limits.model_timeout;
                                let mut hook_budget = bounded_progress_hooks.then(|| progress_timeout.min(TOOL_PROGRESS_HOOK_BUDGET));
                                let stop_progress_hooks = calls[index].cancellation.child_token();
                                let hook_cancel = stop_progress_hooks.clone();
                                let hook_host = lifecycle_host.clone();
                                let progress_worker = async move {
                                    let mut errors = Vec::new();
                                    let mut closing = false;
                                    loop {
                                        let message = tokio::select! {
                                            _ = &mut finish_signal, if !closing => { closing = true; progress_input.close(); continue; },
                                            message = progress_input.recv() => match message { Some(message) => message, None => break },
                                        };
                                        match message {
                                            TurnProgress::Event(operation_id, event) => {
                                                let _ = progress_output.send(TurnProgress::Event(operation_id, event.clone())).await;
                                                if observe_progress && !hook_cancel.is_cancelled() && hook_budget.is_none_or(|remaining| !remaining.is_zero()) {
                                                    let began = platform_time::Instant::now();
                                                    let mut collect = |notification: Notification<'_>| {
                                                        if let Notification::ExtensionLifecycleError { extension, event, message } = notification {
                                                            errors.push((extension.to_owned(), event, message.to_owned()));
                                                        }
                                                    };
                                                    let notify = crate::lifecycle::notify_with_host(
                                                        &progress_registry, *event, &progress_states, hook_budget.unwrap_or(progress_timeout), &mut collect, hook_host.clone()
                                                    );
                                                    tokio::select! {
                                                        biased;
                                                        _ = hook_cancel.cancelled() => {},
                                                        _ = async {
                                                            if let Some(remaining) = hook_budget {
                                                                let _ = platform_time::timeout(remaining, notify).await;
                                                            } else {
                                                                notify.await;
                                                            }
                                                        } => {}
                                                    }
                                                    if let Some(remaining) = &mut hook_budget {
                                                        *remaining = remaining.saturating_sub(began.elapsed());
                                                    }
                                                }
                                            }
                                            TurnProgress::Write(request) => { let _ = progress_output.send(TurnProgress::Write(request)).await; }
                                            TurnProgress::Flush(reply) => { let _ = progress_output.send(TurnProgress::Flush(reply)).await; }
                                        }
                                    }
                                    errors
                                };
                                #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
                                let progress_worker = tokio::spawn(crate::sdk::inherit_activity(progress_worker));
                                #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
                                let progress_worker = async move { progress_worker.await.unwrap_or_else(|error| vec![("tool-progress".into(), "tool_execution_update", error.to_string())]) };
                                let reporter = ProgressReporter {
                                    operation_id: calls[index].invocation.operation_id,
                                    sender: ProgressSink::Turn(updates.clone()),
                                    tool_call_id: calls[index].invocation.call.id.clone(),
                                    tool_name: calls[index].invocation.call.name.clone(),
                                    args: progress_arguments(&calls[index].invocation.call.arguments),
                                    parent_tool_call_id: calls[index].parent.clone(),
                                    settlement: Arc::default(),
                                };
                                let (specs, script_output_schemas, script_tool_namespaces, script_tool_original_names, script_tool_pre_registration_names) = if calls[index].registry.is_some() {
                                    (
                                        Arc::new(registry.tool_specs()),
                                        Arc::new(registry.script_output_schemas()),
                                        Arc::new(registry.script_tool_namespaces()),
                                        Arc::new(registry.script_tool_original_names()),
                                        Arc::new(registry.script_tool_pre_registration_names()),
                                    )
                                } else {
                                    (
                                        specs.clone(),
                                        script_output_schemas.clone(),
                                        script_tool_namespaces.clone(),
                                        script_tool_original_names.clone(),
                                        script_tool_pre_registration_names.clone(),
                                    )
                                };
                                let classifier = registry.classifier.clone();
                                let omit = registry.omit_default_tool_timeout;
                                let pending_tools = PendingToolScope::for_caller(registry, &calls[index].invocation.call.name);
                                let host = Arc::new(NestedHost {
                                    user_messages: user_messages.clone(),
                                    classifier,
                                    ui: ui.clone(),
                                    requests: requests.clone(),
                                    pending_tools,
                                    specs,
                                    script_output_schemas,
                                    script_tool_namespaces,
                                    script_tool_original_names,
                                    script_tool_pre_registration_names,
                                    parent_operation: calls[index].invocation.operation_id,
                                    cancellation,
                                    depth: calls[index].depth,
                                    call_count: calls[index].call_count.clone(),
                                    progress: Some(reporter.clone()),
                                });
                                let cancel = calls[index].cancellation.clone(); let programmatic = calls[index].depth > 0;
                                let timeout = self.limits.tool_timeout;
                                calls[index].phase = TurnPhase::Running;
                                futures.push(async move {
                                    let invoke = async move {
                                        let start = crate::runtime::Monotonic::now();
                                        let reply = Self::turn_invoke(prepared, &cancel, host, programmatic, omit, timeout).await;
                                        let duration = ran.then(|| start.elapsed().as_millis().min(u64::MAX as u128) as u64);
                                        // Forward queued events and settlement without waiting for
                                        // extension observers once the tool has returned.
                                        if bounded_progress_hooks {
                                            stop_progress_hooks.cancel();
                                        }
                                        if let Some(settlement) = reporter.close() {
                                            let _ = updates.send(settlement).await;
                                        }
                                        let (send, receive) = oneshot::channel();
                                        if updates.send(TurnProgress::Flush(send)).await.is_ok() { let _ = receive.await; }
                                        let _ = finish_progress.send(());
                                        (reply, duration)
                                    };
                                    let ((reply, duration), errors) = futures_util::future::join(invoke, progress_worker).await;
                                    TurnEvent::Ran(index, reply, duration, errors)
                                }.boxed());
                    }
                    TurnEvent::Ran(index, mut reply, duration, errors) => {
                        for (extension,event,message) in &errors { observer(Notification::ExtensionLifecycleError { extension, event, message }); }
                        // A supposedly non-pollable strict tool may still return
                        // Pending. Do not create a pending record that the old
                        // recovery path might later poll using raw arguments.
                        if let Outcome::Pending { reference } = &reply.outcome
                            && calls[index].lane.is_none()
                            && let Some(decision) = turn_decision.as_ref()
                            && let Some(tool) = dispatch_registry.tool(&calls[index].invocation.call.name)
                            && !tool.tool.can_poll()
                            && turn_is_strict(decision, &tool.spec.name)?
                        {
                            reply.outcome = Outcome::Unknown(format!("non-pollable strict tool returned pending ({reference}); reconciliation required"));
                            reply.state = None;
                        }
                        calls[index].phase = TurnPhase::Done(Box::new(reply), duration);
                    }
                    TurnEvent::Transformed(index, reply, duration, errors, replaced) => {
                        for (extension,event,message) in &errors { observer(Notification::ExtensionLifecycleError { extension, event, message }); }
                        let allow_event_metadata = !calls[index].argument_rejected && !replaced;
                        let registry = call_registry(&calls[index], &dispatch_registry);
                        let dispatcher = Agent {
                            registry: &registry,
                            model: self.model,
                            model_name: self.model_name,
                            system_prompt: self.system_prompt,
                            limits: self.limits.clone(),
                        };
                        let finished = reply.and_then(|reply| dispatcher.finish_tool(session, &calls[index].invocation, reply, states, observer, Some(&snapshots), allow_event_metadata, duration));
                        let outcome = session.operations().into_iter().find_map(|(invocation,state)| if invocation.operation_id == calls[index].invocation.operation_id { if let OperationState::Finished(outcome) = state { Some(outcome) } else { None } } else { None }).unwrap_or_else(|| Outcome::Unknown("tool produced no durable result".into()));
                        if matches!(&finished, Err(Error::PendingOperation(_)))
                            && let Outcome::Pending { reference } = &outcome
                            && !calls[index].polled
                            && registry.tool(&calls[index].invocation.call.name).is_some_and(|tool| tool.tool.can_poll())
                        {
                            let snapshot = states.clone();
                            let invocation = calls[index].invocation.clone(); let cancel = calls[index].cancellation.clone();
                            let timeout = self.limits.tool_timeout; let model_timeout = self.limits.model_timeout; let reference = reference.clone();
                            let parent = calls[index].parent.clone();
                            let pending_outcome = outcome.clone();
                            let hook_host = lifecycle_host.clone();
                            let recorded = turn_poll_snapshot(session, &registry, &invocation);
                            calls[index].phase = TurnPhase::Polling;
                            calls[index].polled = true;
                            let future = async move {
                                let mut errors = Vec::new();
                                if observe_tools {
                                    let event = crate::LifecycleEvent::ToolExecutionEnd { tool_call_id: invocation.call.id.clone(), tool_name: invocation.call.name.clone(), result: pending_outcome, is_error: false, duration_ms: duration, parent_tool_call_id: parent };
                                    let mut collect = |event: Notification<'_>| if let Notification::ExtensionLifecycleError { extension, event, message } = event { errors.push((extension.to_owned(), event, message.to_owned())); };
                                    tokio::select! { biased; _ = cancel.cancelled() => {}, _ = crate::lifecycle::notify_with_host(&registry, event, &snapshot, model_timeout, &mut collect, hook_host) => {} }
                                }
                                let result = match recorded {
                                    Ok(Some(prepared)) => Ok(prepared),
                                    Ok(None) => Self::turn_poll_normalize(&registry, timeout, &invocation, &cancel).await,
                                    Err(error) => Err(error),
                                };
                                TurnEvent::PollPrepared(index, result, reference, duration, errors)
                            }.boxed();
                            let started = start_turn_future(future).await;
                            futures.push(started);
                            continue;
                        }
                        if let Err(error) = finished { record_turn_error(&mut first_error, &mut error_origin, index, error); }
                        calls[index].phase = TurnPhase::Notifying;
                        let snapshot = states.clone(); let timeout = self.limits.model_timeout;
                        let invocation = calls[index].invocation.clone(); let parent = calls[index].parent.clone();
                        let notify_end = observe_tools && !calls[index].polled;
                        let hook_host = lifecycle_host.clone();
                        futures.push(async move {
                            let mut errors = Vec::new();
                            if notify_end {
                                let is_error = outcome.is_error();
                                let event = crate::LifecycleEvent::ToolExecutionEnd { tool_call_id: invocation.call.id, tool_name: invocation.call.name, result: outcome.clone(), is_error, duration_ms: duration, parent_tool_call_id: parent };
                                let mut collect = |event: Notification<'_>| if let Notification::ExtensionLifecycleError { extension, event, message } = event { errors.push((extension.to_owned(),event,message.to_owned())); };
                                crate::lifecycle::notify_with_host(&registry,event,&snapshot,timeout,&mut collect,hook_host).await;
                            }
                            TurnEvent::Notified(index,outcome,errors)
                        }.boxed());
                    }
                    TurnEvent::Notified(index, outcome, errors) => {
                        for (extension,event,message) in &errors { observer(Notification::ExtensionLifecycleError { extension, event, message }); }
                        if let Some(reply) = calls[index].reply.take() { let _ = reply.send(outcome); }
                        snapshots.remove(&calls[index].invocation.operation_id);
                        calls[index].phase = TurnPhase::Finished;
                        writes.remove(&index);
                        let lane = lanes.get_mut(&calls[index].lane).expect("turn lane");
                        assert_eq!(lane.calls.pop_front(), Some(index)); lane.active -= 1;
                    }
                    TurnEvent::PollPrepared(index, result, reference, duration, errors) => {
                        for (extension,event,message) in &errors { observer(Notification::ExtensionLifecycleError { extension,event,message }); }
                        match result {
                            Ok((tool, args)) => {
                                calls[index].origin = ToolResultOrigin::for_tool(tool.tool.as_ref());
                                let registry = call_registry(&calls[index], &dispatch_registry); let snapshot = states.clone();
                                let invocation = calls[index].invocation.clone(); let cancel = calls[index].cancellation.clone(); let timeout = self.limits.tool_timeout;
                                let hook_host = lifecycle_host.clone();
                                let future = async move {
                                    let result = Self::turn_poll_authorize_and_run(&registry, timeout, &invocation, &reference, (tool, args), &snapshot, &cancel, Some(hook_host)).await;
                                    TurnEvent::Polled(index, result, reference, duration, Vec::new())
                                }.boxed();
                                let started = start_turn_future(future).await;
                                futures.push(started);
                            }
                            Err(error) => { futures.push(futures_util::future::ready(TurnEvent::Polled(index, Err(error), reference, duration, Vec::new())).boxed()); }
                        }
                    }
                    TurnEvent::Polled(index, result, reference, duration, errors) => {
                        for (extension,event,message) in &errors { observer(Notification::ExtensionLifecycleError { extension,event,message }); }
                        match result {
                        Ok(outcome) => calls[index].phase = TurnPhase::Done(Box::new(outcome.into()), duration),
                        Err(error) => {
                            record_turn_error(&mut first_error, &mut error_origin, index, error);
                            calls[index].phase = TurnPhase::Notifying;
                            futures.push(async move { TurnEvent::Notified(index, Outcome::Pending { reference }, Vec::new()) }.boxed());
                        }
                        }
                    },
                },
                Some(request) = user_inputs.recv(), if user_preparation.len() < 32 => {
                    user_preparation.push_back(request.prepare(
                        self.registry.clone(),
                        session.extension_states(),
                        self.limits.model_timeout,
                        lifecycle_host.clone(),
                    ));
                },
                Some(prepared) = user_preparation.next(), if !user_preparation.is_empty() => {
                    if let Some(prepared) = prepared {
                        prepared.commit(session, observer);
                    }
                },
                Some(message) = progress.recv() => match message {
                    TurnProgress::Event(id, event) => notify_tool_update(observer, id, &event),
                    TurnProgress::Write((input, reply)) => { let _ = input.acknowledge(session, observer, false, reply); },
                    TurnProgress::Flush(reply) => { let _ = reply.send(()); },
                },
                Some((message, reply)) = lifecycle_messages.recv() => {
                    let _ = message.acknowledge(session, observer, false, reply);
                },
                control = crate::LiveModelControl::ready(live_model.as_ref()) => {
                    control.commit_pending(session, observer);
                }
                Some(input) = receive_input(&mut inputs) => queue_input(session,input.into(),observer)?,
                else => return Err(Error::Config("turn scheduler lost its active work".into())),
            }
        }
        drop(progress_output);
        while let Some(message) = progress.recv().await {
            match message {
                TurnProgress::Event(id, event) => notify_tool_update(observer, id, &event),
                TurnProgress::Write((input, reply)) => {
                    let _ = input.acknowledge(session, observer, false, reply);
                }
                TurnProgress::Flush(reply) => {
                    let _ = reply.send(());
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(catalog_update),
        }
    }
}

#[cfg(test)]
mod start_tests {
    use super::*;
    use crate::Tool;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn progress_reporter(sender: mpsc::Sender<TurnProgress>) -> ProgressReporter {
        ProgressReporter {
            operation_id: Uuid::new_v4(),
            sender: ProgressSink::Turn(sender),
            tool_call_id: "parent".into(),
            tool_name: "codemode".into(),
            args: serde_json::json!({"code":"fixture"}),
            parent_tool_call_id: None,
            settlement: Arc::default(),
        }
    }

    #[test]
    fn progress_bounds_the_complete_event_and_the_parent_source() {
        use serde_json::json;
        let (sender, mut receiver) = mpsc::channel(1);
        let mut reporter = progress_reporter(sender);
        let source = json!({"code":"x".repeat(MAX_TOOL_PROGRESS_ARGUMENT_BYTES)}).to_string();
        assert!(progress_arguments(&source).is_null());
        assert_eq!(
            progress_arguments(r#"{"code":"echo"}"#),
            json!({"code":"echo"})
        );
        // Escaping makes the parent source and each update fit individually,
        // while the complete event exceeds the queue's byte bound.
        reporter.args = json!({"code":"\"".repeat(320 * 1024)});
        let token = CancellationToken::new();
        let small = json!({"content":[]});
        let large = json!({"content":"x".repeat(512 * 1024)});
        assert!(reporter.report(large.clone(), None, true, &token).is_err());
        assert!(
            reporter
                .report(small.clone(), Some(large), true, &token)
                .is_err()
        );
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert!(reporter.close().is_none());
    }

    #[test]
    fn saturated_progress_keeps_the_latest_final_omission_count() {
        use serde_json::json;
        let (sender, mut receiver) = mpsc::channel(1);
        let reporter = progress_reporter(sender);
        let token = CancellationToken::new();
        let snapshot = |omitted| json!({"content":[],"details":{"omittedCalls":omitted}});
        // The last queued live update cleared the previous fallback. Final
        // snapshots must survive a full channel even with no calls running.
        reporter.report(snapshot(0), None, true, &token).unwrap();
        assert!(reporter.report(snapshot(1), None, true, &token).is_err());
        assert!(reporter.report(snapshot(12), None, true, &token).is_err());
        let omitted = |event| {
            let TurnProgress::Event(id, event) = event else {
                panic!("expected progress")
            };
            assert_eq!(id, reporter.operation_id);
            let crate::LifecycleEvent::ToolExecutionUpdate { partial_result, .. } = *event else {
                panic!("expected progress update")
            };
            partial_result["details"]["omittedCalls"].as_u64().unwrap()
        };
        assert_eq!(omitted(receiver.try_recv().unwrap()), 0);
        assert_eq!(omitted(reporter.close().unwrap()), 12);
        assert!(reporter.close().is_none());
    }

    #[derive(Default)]
    struct ProgressProbe {
        bounded_hooks: bool,
        finish_on_first_hook: bool,
        entered: tokio::sync::Notify,
        starts: AtomicUsize,
        completions: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Tool for ProgressProbe {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "progress_probe".into(),
                description: "Reports fixture updates".into(),
                parameters: serde_json::json!({"type":"object"}),
            }
        }

        fn bounds_progress_hooks(&self) -> bool {
            self.bounded_hooks
        }

        async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
            unreachable!("fixture needs a host")
        }

        async fn invoke_with_host(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&crate::ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> Outcome {
            for index in 0..5 {
                host.report_progress(serde_json::json!({"content":[],"details":index}))
                    .await
                    .unwrap();
            }
            if self.finish_on_first_hook {
                self.entered.notified().await;
            } else {
                platform_time::sleep(Duration::from_millis(400)).await;
            }
            Outcome::Succeeded("done".into())
        }
    }

    struct ProgressExtension(Arc<ProgressProbe>);
    #[async_trait::async_trait]
    impl crate::Extension for ProgressExtension {
        fn id(&self) -> &str {
            "progress-test"
        }
        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            vec![self.0.clone()]
        }
        fn handles_lifecycle(&self) -> bool {
            true
        }
        fn handles_tool_execution_lifecycle(&self) -> bool {
            true
        }
        fn handles_tool_execution_updates(&self) -> bool {
            true
        }
        async fn lifecycle_with_host(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn ToolHost>,
        ) -> crate::ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::ToolExecutionUpdate { .. }) {
                self.0.starts.fetch_add(1, Ordering::SeqCst);
                self.0.entered.notify_one();
                platform_time::sleep(Duration::from_millis(100)).await;
                self.0.completions.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }
    }

    struct ProgressModel;
    #[async_trait::async_trait]
    impl crate::Model for ProgressModel {
        async fn stream(&self, request: crate::ModelRequest) -> Result<crate::ModelStream> {
            let called = request
                .messages
                .iter()
                .any(|message| matches!(message, Message::Tool { .. }));
            let mut events = Vec::new();
            let calls = if called {
                events.push(Ok(crate::ModelEvent::Text("answer".into())));
                vec![]
            } else {
                vec![crate::ToolCall {
                    id: "progress".into(),
                    name: "progress_probe".into(),
                    arguments: "{}".into(),
                }]
            };
            events.push(Ok(crate::ModelEvent::Complete { calls, usage: None }));
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn progress_hooks_only_cut_off_for_tools_that_opt_in() {
        for (bounded_hooks, finish_on_first_hook) in
            [(true, false), (true, true), (false, false), (false, true)]
        {
            let probe = Arc::new(ProgressProbe {
                bounded_hooks,
                finish_on_first_hook,
                ..Default::default()
            });
            let mut session = crate::SessionBuilder::new(Arc::new(ProgressModel), "fixture")
                .extension(Arc::new(ProgressExtension(probe.clone())))
                .unwrap()
                .in_memory()
                .unwrap();
            let started = platform_time::Instant::now();
            let mut updates = Vec::new();
            let answer = session
                .prompt_with_observer("fixture", &mut |event| {
                    if let Notification::ToolProgress(
                        crate::LifecycleEvent::ToolExecutionUpdate { partial_result, .. },
                    ) = event
                    {
                        assert!(tool_attempt_operation_id().is_none());
                        assert!(
                            TOOL_PROGRESS_OPERATION_ID
                                .try_with(|id| !id.is_nil())
                                .unwrap()
                        );
                        updates.push(partial_result["details"].as_u64().unwrap());
                    }
                })
                .await
                .unwrap();
            assert_eq!(answer, "answer");
            assert_eq!(updates, [0, 1, 2, 3, 4]);
            assert!(TOOL_PROGRESS_OPERATION_ID.try_with(|_| ()).is_err());
            if !bounded_hooks {
                assert_eq!(probe.starts.load(Ordering::SeqCst), 5);
                assert_eq!(probe.completions.load(Ordering::SeqCst), 5);
                assert!(started.elapsed() >= Duration::from_millis(500));
            } else if finish_on_first_hook {
                assert_eq!(probe.starts.load(Ordering::SeqCst), 1);
                assert_eq!(probe.completions.load(Ordering::SeqCst), 0);
                assert!(started.elapsed() < Duration::from_millis(100));
            } else {
                assert_eq!(probe.starts.load(Ordering::SeqCst), 3);
                assert_eq!(probe.completions.load(Ordering::SeqCst), 2);
            }
        }
    }

    const PROBE_TIMEOUT: Duration = Duration::from_millis(20);

    struct DeadlineProbe(bool);

    #[async_trait::async_trait]
    impl Tool for DeadlineProbe {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "deadline_probe".into(),
                description: "A tool that never settles".into(),
                parameters: serde_json::json!({"type":"object"}),
            }
        }

        fn settles_host_timeout(&self) -> bool {
            self.0
        }

        async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
            std::future::pending().await
        }

        async fn invoke_transaction_with_timeout(
            &self,
            args: serde_json::Value,
            context: ToolContext,
            _: Option<&crate::ExtensionState>,
            _: Arc<dyn ToolHost>,
            timeout: Option<Duration>,
        ) -> ToolReply {
            assert_eq!(timeout, Some(PROBE_TIMEOUT));
            self.invoke(args, context).await.into()
        }
    }

    struct NoNestedCalls;

    #[async_trait::async_trait]
    impl ToolHost for NoNestedCalls {
        fn tools(&self) -> Vec<ToolSpec> {
            Vec::new()
        }

        async fn call(&self, _: &str, _: serde_json::Value) -> Outcome {
            unreachable!("the deadline probe does not call tools")
        }
    }

    async fn invoke_deadline_probe(
        settles_host_timeout: bool,
        programmatic: bool,
        cancel: &CancellationToken,
    ) -> ToolReply {
        let tool = RegisteredTool::new(
            "timeout-test",
            Arc::new(DeadlineProbe(settles_host_timeout)),
            false,
        )
        .unwrap();
        let cancellation = cancel.child_token();
        let preparation = TurnPreparation::Ready {
            tool: Arc::new(tool),
            args: serde_json::json!({}),
            guard: cancellation.clone().drop_guard(),
            context: ToolContext {
                operation_id: Uuid::new_v4(),
                cancellation: cancellation.clone(),
            },
            state: None,
        };
        let reply = Agent::turn_invoke(
            preparation,
            cancel,
            Arc::new(NoNestedCalls),
            programmatic,
            false,
            PROBE_TIMEOUT,
        )
        .await;
        assert!(cancellation.is_cancelled());
        assert!(reply.state.is_none());
        reply
    }

    #[tokio::test(start_paused = true)]
    async fn scheduler_bounds_timeout_settlement_for_opted_in_direct_tools() {
        for (settles, programmatic, expected) in [
            (false, false, PROBE_TIMEOUT),
            (true, true, PROBE_TIMEOUT),
            (true, false, PROBE_TIMEOUT + TOOL_TIMEOUT_SETTLEMENT_WINDOW),
        ] {
            let started = platform_time::Instant::now();
            let reply =
                invoke_deadline_probe(settles, programmatic, &CancellationToken::new()).await;
            assert_eq!(reply.outcome, Outcome::Unknown("tool timed out".into()));
            let elapsed = started.elapsed();
            assert!(
                elapsed >= expected && elapsed < expected + Duration::from_millis(5),
                "settles={settles}, programmatic={programmatic}: {elapsed:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn caller_cancellation_preempts_tool_timeout_settlement() {
        let cancel = CancellationToken::new();
        let started = platform_time::Instant::now();
        let after = PROBE_TIMEOUT + Duration::from_millis(25);
        let (reply, ()) = tokio::join!(invoke_deadline_probe(true, false, &cancel), async {
            platform_time::sleep(after).await;
            cancel.cancel();
        });
        assert_eq!(
            reply.outcome,
            Outcome::Unknown("cancelled after dispatch was committed".into())
        );
        let elapsed = started.elapsed();
        assert!(elapsed >= after && elapsed < after + Duration::from_millis(5));
    }

    #[tokio::test]
    async fn first_poll_happens_before_a_foreign_commit() {
        let state = Arc::new(AtomicUsize::new(0));
        let observed = state.clone();
        let (release, wait) = oneshot::channel::<()>();
        let future = async move {
            let at_start = observed.load(Ordering::SeqCst);
            let _ = wait.await;
            TurnEvent::Notified(0, Outcome::Succeeded(at_start.to_string()), Vec::new())
        }
        .boxed();
        let future = start_turn_future(future).await;
        state.store(1, Ordering::SeqCst);
        let _ = release.send(());
        assert!(
            matches!(future.await, TurnEvent::Notified(_, Outcome::Succeeded(value), _) if value == "0")
        );
    }
}
