//! Persist the preflight results so a resumed run does not repeat completed callbacks.
use std::time::Duration;

use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::{
    Agent, AgentInput, AgentStartTrigger, BeforeAgentStartEvent, BeforeAgentStartPromptOptions,
    BeforeAgentStartPromptResult, CancellationToken, CustomMessage, CustomMessageDelivery, Error,
    Event, Notification, Observer, Record, Result, RunState, Session,
};

const INITIAL_IMAGES_FORMAT: &str = "pi-rs:initial-images-v1";
pub(crate) const FINALIZED_INITIAL_IMAGES_FORMAT: &str = "pi-rs:initial-images-v2";
pub(crate) const COMPACTION_FORMAT: &str = "pi-rs:prestart-compaction-v1";
pub(crate) const PLAN_FORMAT: &str = "pi-rs:before-agent-start-v1";
const IMAGE_PROMPT_FORMAT: &str = "pi-rs:prestart-image-prompt-v1";
const ORIGINAL_IMAGE_PROMPT_METADATA: &str = "prestartImagePrompt";
const ORIGINAL_IMAGE_PROMPT_FORMAT: &str = "pi-rs:original-image-prompt-v1";
type PromptSectionEdits = Vec<(String, Option<String>)>;

#[derive(Serialize, Deserialize)]
pub(crate) struct ImagePrompt {
    pub(crate) text: String,
    pub(crate) images: Vec<crate::ImageContent>,
}

pub(crate) enum ImagePromptSource<'a> {
    Original {
        prompt: ImagePrompt,
        edit_unless_cancelled: Option<&'a CancellationToken>,
    },
    Prepared {
        record: u64,
        cancel: &'a CancellationToken,
    },
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Plan {
    system_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    system_prompt_sections: PromptSectionEdits,
    pub(crate) messages: Vec<(Uuid, CustomMessage)>,
    #[serde(default)]
    pub(crate) captures_next_turn: bool,
    // Image plans commit the hook results before preparing the separate image record.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    prepares_image_prompt: bool,
    // Older plans point back to the image record. New plans resolve it on the branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) image_prompt_record: Option<u64>,
}

pub(crate) fn append_image_run(
    session: &mut Session,
    text: String,
    images: Vec<crate::ImageContent>,
    observer: &mut Observer<'_>,
) -> Result<()> {
    let prompt = serde_json::to_value(Session::user_input_event(text, images, None)?)?;
    let event = Event::Run {
        state: RunState::Running,
        initial: None,
    };
    if session.supports_record_metadata() {
        // Commit the original input atomically with the marker, outside the transcript.
        let record = session.append_with_record_metadata(
            event,
            Value::Object(
                [(ORIGINAL_IMAGE_PROMPT_METADATA.to_owned(), prompt)]
                    .into_iter()
                    .collect(),
            ),
        )?;
        observer(Notification::Committed(record));
    } else {
        // The original input is itself resumable if the Running write never happens.
        observer(Notification::Committed(session.append(
            Event::SourceEntry {
                format: ORIGINAL_IMAGE_PROMPT_FORMAT.into(),
                entry: prompt,
            },
        )?));
        observer(Notification::Committed(session.append(event)?));
    }
    Ok(())
}

fn recorded_original_image_prompt<'a>(
    session: &'a Session,
    branch: &[&'a Record],
    run_id: Uuid,
) -> Option<(u64, &'a Value)> {
    branch.iter().find_map(|record| {
        if record.run_id != Some(run_id) {
            return None;
        }
        let entry = match &record.event {
            Event::Run {
                state: RunState::Running,
                ..
            } => session
                .record_metadata(record.id)?
                .get(ORIGINAL_IMAGE_PROMPT_METADATA)?,
            Event::SourceEntry { format, entry } if format == ORIGINAL_IMAGE_PROMPT_FORMAT => entry,
            _ => return None,
        };
        Some((record.id, entry))
    })
}

pub(crate) fn original_image_prompt(
    session: &Session,
    branch: &[&Record],
    run_id: Uuid,
) -> Result<Option<ImagePrompt>> {
    let Some((_, entry)) = recorded_original_image_prompt(session, branch, run_id) else {
        return Ok(None);
    };
    let Event::UserWithImages {
        content, images, ..
    } = Event::deserialize(entry)?
    else {
        return Err(Error::Session(
            "invalid original preflight image prompt".into(),
        ));
    };
    Ok(Some(ImagePrompt {
        text: content,
        images,
    }))
}

fn recorded_plan<'a>(branch: &[&'a Record], run_id: Uuid) -> Option<(u64, &'a Value)> {
    branch.iter().rev().find_map(|record| match &record.event {
        Event::SourceEntry { format, entry }
            if record.run_id == Some(run_id) && format == PLAN_FORMAT =>
        {
            Some((record.id, entry))
        }
        _ => None,
    })
}

fn is_compaction_start(record: &Record, run_id: Uuid) -> bool {
    record.run_id == Some(run_id)
        && matches!(&record.event, Event::SourceEntry { format, .. } if format == COMPACTION_FORMAT)
}

pub(crate) fn compaction_start(branch: &[&Record], run_id: Uuid) -> Option<u64> {
    branch
        .iter()
        .find(|record| is_compaction_start(record, run_id))
        .map(|record| record.id)
}

pub(crate) fn compaction_on_another_branch(
    session: &Session,
    branch: &[&Record],
    run_id: Uuid,
) -> bool {
    let mut records = session.records().iter();
    let Some(start) = records.find(|record| is_compaction_start(record, run_id)) else {
        return false;
    };
    if compaction_start(branch, run_id) != Some(start.id) {
        return true;
    }
    // A checkout may keep the marker but leave its request or result on a
    // different branch. Check the preflight records through the saved plan.
    for record in records.filter(|record| record.run_id == Some(run_id)) {
        let plan =
            matches!(&record.event, Event::SourceEntry { format, .. } if format == PLAN_FORMAT);
        if (plan
            || matches!(
                record.event,
                Event::ModelRequested { .. }
                    | Event::ModelFinished { .. }
                    | Event::Compacted { .. }
            ))
            && branch
                .binary_search_by_key(&record.id, |entry| entry.id)
                .is_err()
        {
            return true;
        }
        if plan {
            break;
        }
    }
    false
}

pub(crate) fn interrupted_compaction(branch: &[&Record], run_id: Uuid) -> Option<u64> {
    if recorded_plan(branch, run_id).is_some() {
        return None;
    }
    compaction_start(branch, run_id)
}

pub(crate) fn prompt_override(branch: &[&Record], run_id: Uuid) -> Option<String> {
    recorded_plan(branch, run_id)?
        .1
        .get("systemPrompt")?
        .as_str()
        .map(str::to_owned)
}

pub(crate) fn prompt_section_edits(
    branch: &[&Record],
    run_id: Uuid,
) -> Result<Option<(u64, PromptSectionEdits)>> {
    let Some((source, edits)) = recorded_plan(branch, run_id).and_then(|(source, plan)| {
        plan.get("systemPromptSections")
            .map(|edits| (source, edits))
    }) else {
        return Ok(None);
    };
    let edits: PromptSectionEdits = serde_json::from_value(edits.clone())?;
    // An image-bearing or already accepted prompt can precede its preflight plan.
    let source = branch
        .iter()
        .take_while(|record| record.id < source)
        .find(|record| match &record.event {
            Event::User { input_id, .. } | Event::UserWithImages { input_id, .. } => {
                *input_id == Some(run_id)
            }
            Event::CustomMessageDelivered { id, .. } => *id == run_id,
            _ => false,
        })
        .map_or(source, |record| record.id);
    Ok((!edits.is_empty()).then_some((source, edits)))
}

fn image_prompt_after(branch: &[&Record], run_id: Uuid, plan_id: u64) -> Option<u64> {
    branch
        .iter()
        .find(|record| {
            record.id > plan_id
                && record.run_id == Some(run_id)
                && matches!(&record.event, Event::SourceEntry { format, .. } if format == IMAGE_PROMPT_FORMAT)
        })
        .map(|record| record.id)
}

pub(crate) fn plan(session: &Session, run_id: Uuid) -> Result<Option<(u64, Plan)>> {
    let branch = session.branch();
    let Some((id, entry)) = recorded_plan(&branch, run_id) else {
        return Ok(None);
    };
    let mut plan: Plan = serde_json::from_value(entry.clone())?;
    let cutoff = if plan.prepares_image_prompt {
        plan.image_prompt_record = image_prompt_after(&branch, run_id, id);
        // The image record follows the inputs drained during image preparation.
        plan.image_prompt_record.unwrap_or(id)
    } else {
        id
    };
    Ok(Some((cutoff, plan)))
}

pub(crate) fn prepared_image_prompt(session: &Session, run_id: Uuid, source: u64) -> Result<Event> {
    for record in session.branch() {
        if record.id == source
            && record.run_id == Some(run_id)
            && let Event::SourceEntry { format, entry } = &record.event
            && format == IMAGE_PROMPT_FORMAT
        {
            let (content, images) = match serde_json::from_value::<Event>(entry.clone())? {
                Event::UserWithImages {
                    content, images, ..
                } => (content, images),
                Event::User { content, .. } => (content, Vec::new()),
                _ => break,
            };
            return Session::user_input_event(content, images, Some(run_id));
        }
    }
    Err(Error::Session("missing prepared image prompt".into()))
}

pub(crate) fn pending_run(session: &Session) -> Option<Uuid> {
    let branch = session.branch();
    // A legacy store can stop after admitting the original input, before Running.
    let run = branch.iter().rev().find(|record| match &record.event {
        Event::Run { .. } => true,
        Event::SourceEntry { format, .. } => format == ORIGINAL_IMAGE_PROMPT_FORMAT,
        _ => false,
    })?;
    let run_id = run.run_id?;
    if !matches!(
        run.event,
        Event::Run {
            state: RunState::Running
                | RunState::WaitingForOperation
                | RunState::WaitingForReconciliation,
            ..
        } | Event::SourceEntry { .. }
    ) {
        return None;
    }
    let plan = recorded_plan(&branch, run_id);
    let compaction = compaction_start(&branch, run_id);
    let original = recorded_original_image_prompt(session, &branch, run_id);
    let preflight_id = plan
        .map(|(id, _)| id)
        .or(compaction)
        .or(original.map(|(id, _)| id))
        .or_else(|| {
            let (checkpoint, _, finalized) = initial_image_checkpoint(&branch, run_id)?;
            (finalized
                && branch.iter().any(|record| {
                    record.id > checkpoint
                        && record.run_id == Some(run_id)
                        && matches!(
                            record.event,
                            Event::Run {
                                initial: Some(_),
                                ..
                            }
                        )
                }))
            .then_some(checkpoint)
        })?;
    // A compaction without a plan can already have requested a summary.
    let stop_at_model_request = plan.is_some() || compaction.is_none();
    // A custom trigger already has its own recovery protocol, including branch
    // handoff. Provider dispatch and tool recovery likewise have their own rules.
    let user_run = original.is_some()
        || plan.is_some_and(|(_, entry)| entry["imagePromptRecord"].is_u64())
        || compaction.is_some_and(|id| {
            matches!(&session.records()[(id - 1) as usize].event,
                Event::SourceEntry { entry, .. } if !entry.is_null())
        })
        || branch.iter().any(|record| match &record.event {
            Event::Run {
                initial: Some(_), ..
            } => record.run_id == Some(run_id),
            Event::User { input_id, .. } | Event::UserWithImages { input_id, .. } => {
                *input_id == Some(run_id)
            }
            _ => false,
        });
    let advanced = session.records()[preflight_id as usize..]
        .iter()
        .any(|record| {
            record.run_id == Some(run_id)
                && (stop_at_model_request && matches!(record.event, Event::ModelRequested { .. })
                    || matches!(
                        record.event,
                        Event::Run {
                            state: RunState::Completed | RunState::Failed | RunState::Cancelled,
                            ..
                        }
                    ))
        });
    (user_run && !advanced).then_some(run_id)
}

fn initial_image_checkpoint<'a>(
    branch: &[&'a Record],
    run_id: Uuid,
) -> Option<(u64, &'a Value, bool)> {
    for record in branch.iter().filter(|record| record.run_id == Some(run_id)) {
        if let Event::SourceEntry { format, entry } = &record.event
            && matches!(
                format.as_str(),
                INITIAL_IMAGES_FORMAT | FINALIZED_INITIAL_IMAGES_FORMAT
            )
        {
            return Some((record.id, entry, format == FINALIZED_INITIAL_IMAGES_FORMAT));
        }
    }
    None
}

// Version one checkpoints still need the delivery-time message hooks.
pub(crate) fn initial_images(
    branch: &[&Record],
    run_id: Uuid,
) -> Result<(Vec<crate::ImageContent>, bool)> {
    let Some((_, entry, finalized)) = initial_image_checkpoint(branch, run_id) else {
        return Ok((Vec::new(), false));
    };
    Ok((serde_json::from_value(entry.clone())?, finalized))
}

fn starting_input(
    session: &Session,
    branch: &[&Record],
    run_id: Uuid,
    effective_input: Option<(&str, &[crate::ImageContent])>,
) -> Option<AgentStartTrigger> {
    if let Some((prompt, images)) = effective_input {
        return Some(AgentStartTrigger::User {
            prompt: prompt.into(),
            images: images.to_vec(),
        });
    }
    branch
        .iter()
        .find_map(|record| match &record.event {
            Event::User {
                content,
                input_id: Some(id),
            } if *id == run_id => Some(AgentStartTrigger::User {
                prompt: content.clone(),
                images: Vec::new(),
            }),
            Event::UserWithImages {
                content,
                input_id: Some(id),
                images,
            } if *id == run_id => Some(AgentStartTrigger::User {
                prompt: content.clone(),
                images: images.clone(),
            }),
            Event::CustomMessageQueued { input } | Event::TreeMessageQueued { input }
                if input.id == run_id && input.delivery == CustomMessageDelivery::TriggerTurn =>
            {
                Some(AgentStartTrigger::Custom {
                    message: input.message.clone(),
                })
            }
            Event::CustomMessageDelivered { id, message } if *id == run_id => {
                Some(AgentStartTrigger::Custom {
                    message: message.clone(),
                })
            }
            _ => None,
        })
        .or_else(|| {
            session
                .queued_custom_messages()
                .into_iter()
                .find_map(|(_, input)| {
                    (input.id == run_id && input.delivery == CustomMessageDelivery::TriggerTurn)
                        .then_some(AgentStartTrigger::Custom {
                            message: input.message,
                        })
                })
        })
}

pub(crate) async fn prepare<T: Into<AgentInput> + Send>(
    agent: &Agent<'_>,
    session: &mut Session,
    run_id: Uuid,
    effective_input: Option<(&str, &[crate::ImageContent])>,
    inputs: &mut mpsc::Receiver<T>,
    cancel: &CancellationToken,
    observer: &mut Observer<'_>,
) -> Result<()> {
    let has_handlers = agent
        .registry
        .extensions
        .iter()
        .any(|extension| extension.handles_before_agent_start());
    let branch = session.branch();
    let compaction_start = compaction_start(&branch, run_id);
    let resume_image_preparation = if let Some((id, entry)) = recorded_plan(&branch, run_id) {
        if entry["preparesImagePrompt"].as_bool() != Some(true)
            || image_prompt_after(&branch, run_id, id).is_some()
        {
            return Ok(());
        }
        true
    } else {
        if compaction_start.is_none()
            && branch.iter().any(|record| {
                record.run_id == Some(run_id)
                    && matches!(record.event, Event::ModelRequested { .. })
            })
        {
            return Ok(());
        }
        false
    };
    let mut image_prompt = original_image_prompt(session, &branch, run_id)?;
    if image_prompt.is_none()
        && let Some(id) = compaction_start
        && let Event::SourceEntry { entry, .. } = &session.records()[(id - 1) as usize].event
    {
        // Older journals kept the original input in the compaction marker.
        image_prompt = serde_json::from_value(entry.clone())?;
    }
    if resume_image_preparation {
        let prompt = image_prompt
            .ok_or_else(|| Error::Session("missing original preflight image prompt".into()))?;
        return prepare_image_prompt(session, run_id, prompt, inputs, observer).await;
    }
    let trigger = image_prompt.as_ref().map(|prompt| AgentStartTrigger::User {
        prompt: prompt.text.clone(),
        images: prompt.images.clone(),
    });
    let Some(trigger) =
        trigger.or_else(|| starting_input(session, &branch, run_id, effective_input))
    else {
        return Ok(());
    };
    let attempted_compaction = if compaction_start.is_none() && cfg!(not(target_family = "wasm")) {
        match Box::pin(agent.compact_before_start(session, run_id, cancel, observer, inputs)).await
        {
            // A hard summary budget error can take precedence over a run-wide abort.
            Err(error)
                if matches!(error, Error::Cancelled)
                    || (matches!(error, Error::Budget) && cancel.is_cancelled()) =>
            {
                preserve_interrupted_image_prompt(agent, session, run_id, image_prompt, observer)
                    .await?;
                return Err(error);
            }
            result => result?,
        }
    } else {
        compaction_start.is_some()
    };
    if !has_handlers && !attempted_compaction && image_prompt.is_none() {
        return Ok(());
    }
    let (mut base_prompt, _) = crate::journal::resolve_system_context(
        &session.branch(),
        agent.system_prompt,
        Vec::new(),
        agent.registry.host_system_prompt.as_deref(),
    );
    if let Some(text) = agent.model_prompt_section(agent.model_name) {
        base_prompt.set_model_section(text);
    }
    let mut event = BeforeAgentStartEvent {
        trigger,
        system_prompt: base_prompt.render(),
    };
    let mut options = prompt_options(&base_prompt);
    let states = session.extension_states();
    let mut edits = indexmap::IndexMap::new();
    let mut plan = Plan {
        captures_next_turn: has_handlers,
        ..Plan::default()
    };
    let deadline = crate::runtime::time::Instant::now()
        + agent.limits.model_timeout.min(Duration::from_secs(10));
    'handlers: for extension in &agent.registry.extensions {
        if !extension.handles_before_agent_start() {
            continue;
        }
        let result = {
            let callback = std::panic::AssertUnwindSafe(async {
                extension
                    .before_agent_start_with_prompt_options(
                        &event,
                        &options,
                        states.get(extension.id()),
                    )
                    .await
            })
            .catch_unwind();
            let callback = crate::runtime::time::timeout_at(deadline, callback);
            tokio::pin!(callback);
            let live_model = session.live_model.clone();
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break 'handlers,
                    result = &mut callback => match result {
                        Ok(Ok(result)) => break result,
                        Ok(Err(_)) => break Err("handler panicked".into()),
                        Err(_) => {
                            report(extension.id(), "handler deadline expired", observer);
                            break 'handlers;
                        }
                    },
                    control = crate::LiveModelControl::ready(live_model.as_ref()) => {
                        control.commit_pending(session, observer);
                    }
                    Some(input) = inputs.recv() => {
                        crate::agent::queue_input(session, input.into(), observer)?;
                    }
                }
            }
        };
        match result {
            Ok(BeforeAgentStartPromptResult {
                result,
                system_prompt_options,
            }) => {
                if let Some(message) = result.message {
                    match crate::journal::validate_custom_message(&message) {
                        Ok(()) => plan.messages.push((Uuid::new_v4(), message)),
                        Err(error) => report(extension.id(), &error.to_string(), observer),
                    }
                }
                if let Some(prompt) = result.system_prompt {
                    event.system_prompt.clone_from(&prompt);
                    plan.system_prompt = Some(prompt);
                }
                let changes = system_prompt_options.sections;
                if !changes.is_empty() {
                    if let Some(name) = changes.keys().find(|name| !valid_section_name(name)) {
                        report(
                            extension.id(),
                            &format!("invalid system prompt section name: {name:?}"),
                            observer,
                        );
                        continue;
                    }
                    for (name, value) in changes {
                        if value.as_ref().is_some_and(String::is_empty) {
                            edits.shift_remove(&name);
                            continue;
                        }
                        let original = base_prompt
                            .sections
                            .iter()
                            .find_map(|(key, text)| (key == &name).then_some(text));
                        let value = value
                            .map(|body| crate::journal::wrap_system_prompt_section(&name, &body));
                        if value.as_ref() == original {
                            edits.shift_remove(&name);
                        } else {
                            edits.insert(name, value);
                        }
                    }
                    let mut prompt = base_prompt.clone();
                    let applied = edits
                        .iter()
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect::<Vec<_>>();
                    prompt.apply_sections(&applied);
                    options = prompt_options(&prompt);
                    if plan.system_prompt.is_none() {
                        event.system_prompt = prompt.render();
                    }
                }
            }
            Err(error) => report(extension.id(), &error, observer),
        }
    }
    if image_prompt.is_none() && !cancel.is_cancelled() {
        crate::agent::queue_inputs(session, inputs, observer)?;
    }
    if cancel.is_cancelled() {
        preserve_interrupted_image_prompt(agent, session, run_id, image_prompt, observer).await?;
        return Err(Error::Cancelled);
    }
    plan.system_prompt_sections = edits.into_iter().collect();
    plan.prepares_image_prompt = image_prompt.is_some();
    let record = session.append(Event::SourceEntry {
        format: PLAN_FORMAT.into(),
        entry: serde_json::to_value(plan)?,
    })?;
    observer(Notification::Committed(record));
    if let Some(prompt) = image_prompt {
        prepare_image_prompt(session, run_id, prompt, inputs, observer).await?;
    }
    Ok(())
}

async fn preserve_interrupted_image_prompt(
    agent: &Agent<'_>,
    session: &mut Session,
    run_id: Uuid,
    image_prompt: Option<ImagePrompt>,
    observer: &mut Observer<'_>,
) -> Result<()> {
    if let Some(prompt) = image_prompt {
        Box::pin(agent.commit_starting_image_prompt(
            session,
            run_id,
            Some(ImagePromptSource::Original {
                prompt,
                edit_unless_cancelled: None,
            }),
            observer,
        ))
        .await?;
    }
    Ok(())
}

async fn prepare_image_prompt<T: Into<AgentInput>>(
    session: &mut Session,
    run_id: Uuid,
    prompt: ImagePrompt,
    inputs: &mut mpsc::Receiver<T>,
    observer: &mut Observer<'_>,
) -> Result<()> {
    // Finish preparing the admitted input before the run handles an abort.
    let prompt = crate::agent::prepare_starting_images(session, prompt, observer).await?;
    let event = Session::user_input_event(prompt.text, prompt.images, Some(run_id))?;
    crate::agent::queue_inputs(session, inputs, observer)?;
    // Keep image bytes outside the plan so each record has its own size budget.
    let record = session.append(Event::SourceEntry {
        format: IMAGE_PROMPT_FORMAT.into(),
        entry: serde_json::to_value(event)?,
    })?;
    observer(Notification::Committed(record));
    Ok(())
}

fn valid_section_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name != "preamble"
        && bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
        && bytes.all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
        })
}

fn prompt_options(state: &crate::journal::SystemPromptState) -> BeforeAgentStartPromptOptions {
    BeforeAgentStartPromptOptions {
        sections: state
            .sections
            .iter()
            .filter(|(name, _)| valid_section_name(name))
            .map(|(name, text)| {
                let body = text
                    .strip_prefix(&format!("<{name}>\n"))
                    .and_then(|text| text.strip_suffix(&format!("\n</{name}>")))
                    .unwrap_or(text);
                (name.clone(), body.to_owned())
            })
            .collect(),
    }
}

fn report(extension: &str, message: &str, observer: &mut Observer<'_>) {
    observer(Notification::ExtensionLifecycleError {
        extension,
        event: "before_agent_start",
        message,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ContextContent, Extension, ExtensionResult, ExtensionState, Message, Model, ModelEvent,
        ModelRequest, ModelStream, Registry, SessionBuilder,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    struct Capture(Arc<Mutex<Vec<Vec<Message>>>>);

    #[async_trait::async_trait]
    impl Model for Capture {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            self.0.lock().unwrap().push(request.messages);
            Ok(Box::pin(futures_util::stream::iter([Ok(
                ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                },
            )])))
        }
    }

    fn seed_finalized_image_start(
        session: &mut Session,
        run_id: Uuid,
        content: &str,
        images: &[crate::ImageContent],
    ) -> u64 {
        session.set_run_id(Some(run_id));
        session
            .append(Event::SourceEntry {
                format: FINALIZED_INITIAL_IMAGES_FORMAT.into(),
                entry: serde_json::to_value(images).unwrap(),
            })
            .unwrap();
        session
            .append(Event::Run {
                state: RunState::Running,
                initial: Some(content.into()),
            })
            .unwrap()
            .id
    }

    #[tokio::test]
    async fn resumes_finalized_image_start_without_a_plan_or_compaction() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let run_id = Uuid::new_v4();
        let content = "edited image prompt";
        let images = vec![crate::ImageContent {
            data: "AA==".into(),
            mime_type: "image/png".into(),
        }];
        {
            // Journal prefix when the worker stops after `started`, during migration.
            let mut session = Session::open(&path).unwrap();
            seed_finalized_image_start(&mut session, run_id, content, &images);
        }

        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut sdk = SessionBuilder::new(Arc::new(Capture(requests.clone())), "fixture")
            .open(&path)
            .unwrap();
        assert_eq!(
            sdk.journal().unwrap().pending_before_agent_start_run(),
            Some(run_id)
        );
        sdk.resume().await.unwrap();

        let journal = sdk.journal().unwrap();
        assert_eq!(journal.pending_before_agent_start_run(), None);
        assert_eq!(
            journal
                .records()
                .iter()
                .filter(|record| matches!(&record.event,
                    Event::UserWithImages { input_id: Some(id), .. } if *id == run_id))
                .count(),
            1
        );
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].last(),
            Some(&Message::UserWithImages {
                content: content.into(),
                images,
            })
        );
    }

    #[test]
    fn finalized_image_start_excludes_advanced_finished_and_unrelated_runs() {
        let run_id = Uuid::new_v4();
        let mut session = Session::from_records(Vec::new()).unwrap();
        let running = seed_finalized_image_start(
            &mut session,
            run_id,
            "",
            &[crate::ImageContent {
                data: "AA==".into(),
                mime_type: "image/png".into(),
            }],
        );
        assert_eq!(pending_run(&session), Some(run_id));
        let prefix = session.records().to_vec();

        session
            .append(Event::ModelRequested {
                model: "fixture".into(),
                messages: 1,
                tools: 0,
                max_output_tokens: 32,
                request_id: Some(Uuid::new_v4()),
                context_head: None,
                context_sha256: None,
                context_transformed: None,
                context_configuration_sha256: None,
                tool_decision: None,
            })
            .unwrap();
        assert_eq!(pending_run(&session), None);
        session.checkout(running).unwrap();
        assert_eq!(pending_run(&session), None);

        for state in [RunState::Failed, RunState::Cancelled] {
            let mut session = Session::from_records(prefix.clone()).unwrap();
            session.set_run_id(Some(run_id));
            session
                .append(Event::Run {
                    state,
                    initial: None,
                })
                .unwrap();
            assert_eq!(pending_run(&session), None);
            session.checkout(running).unwrap();
            assert_eq!(pending_run(&session), None);
        }

        let mut session = Session::from_records(prefix).unwrap();
        session.set_run_id(Some(Uuid::new_v4()));
        session
            .append(Event::Run {
                state: RunState::Running,
                initial: Some("another prompt".into()),
            })
            .unwrap();
        assert_eq!(pending_run(&session), None);
    }

    struct ImagePromptHook {
        replacement: &'static str,
        edits: Mutex<Vec<String>>,
        triggers: Mutex<Vec<(String, Vec<crate::ImageContent>)>>,
        pause_start: AtomicBool,
        start_entered: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl Extension for ImagePromptHook {
        fn id(&self) -> &str {
            "image-prompt-fixture"
        }

        fn handles_message_lifecycle(&self) -> bool {
            true
        }

        async fn message_lifecycle(
            &self,
            event: &crate::MessageLifecycleEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<Option<Message>> {
            if let crate::MessageLifecycleEvent::End {
                message: Message::UserWithImages { content, images },
                ..
            } = event
            {
                self.edits.lock().unwrap().push(content.clone());
                return Ok(Some(Message::UserWithImages {
                    content: self.replacement.into(),
                    images: images.clone(),
                }));
            }
            Ok(None)
        }

        fn handles_before_agent_start(&self) -> bool {
            true
        }

        async fn before_agent_start(
            &self,
            event: &BeforeAgentStartEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<crate::BeforeAgentStartResult> {
            let AgentStartTrigger::User { prompt, images } = &event.trigger else {
                panic!("expected an image prompt");
            };
            self.triggers
                .lock()
                .unwrap()
                .push((prompt.clone(), images.clone()));
            Ok(Default::default())
        }

        fn handles_lifecycle(&self) -> bool {
            true
        }

        async fn lifecycle(
            &self,
            event: &crate::LifecycleEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<()> {
            if matches!(event, crate::LifecycleEvent::AgentStart { .. })
                && self.pause_start.swap(false, Ordering::Relaxed)
            {
                self.start_entered.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn image_prompt_checkpoint_uses_edited_input_for_preflight_and_recovery() {
        enum Finish {
            Complete,
            Recover,
            Abort,
        }

        for (original, edited, finish) in [
            ("RAW", "REDACTED", Finish::Complete),
            ("", "image caption", Finish::Complete),
            ("RAW", "REDACTED", Finish::Recover),
            ("", "", Finish::Recover),
            ("RAW", "REDACTED", Finish::Abort),
        ] {
            let images = vec![crate::ImageContent {
                data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jV1sAAAAASUVORK5CYII=".into(),
                mime_type: "image/png".into(),
            }];
            let model = Capture(Arc::default());
            let hook = Arc::new(ImagePromptHook {
                replacement: edited,
                edits: Mutex::default(),
                triggers: Mutex::default(),
                pause_start: AtomicBool::new(!matches!(finish, Finish::Complete)),
                start_entered: tokio::sync::Notify::new(),
            });
            let mut registry = Registry::default();
            registry.register(hook.clone()).unwrap();
            let agent = Agent {
                model: &model,
                model_name: "fixture",
                registry: &registry,
                system_prompt: "",
                limits: crate::Limits::default(),
            };
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let run_id = Uuid::new_v4();
            let cancel = CancellationToken::new();
            let (_sender, mut inputs) = mpsc::channel::<String>(1);
            let mut session = Session::open(&path).unwrap();
            let mut starts = 0;
            {
                let mut on_started = |_| {
                    starts += 1;
                    Ok(())
                };
                let mut observe = |_: crate::AgentEvent<'_>| {};
                let run = agent.run_correlated_with_prompt_start(
                    &mut session,
                    run_id,
                    Some((original.into(), images.clone())),
                    &mut inputs,
                    &cancel,
                    &mut on_started,
                    &mut observe,
                );
                tokio::pin!(run);
                if matches!(finish, Finish::Complete) {
                    run.await.unwrap();
                } else {
                    tokio::select! {
                        () = hook.start_entered.notified() => {},
                        result = &mut run => panic!("run finished before admission: {result:?}"),
                        () = tokio::time::sleep(Duration::from_secs(5)) => {
                            panic!("agent_start was not reached");
                        }
                    }
                    if matches!(finish, Finish::Abort) {
                        cancel.cancel();
                        assert!(matches!(run.await, Err(Error::Cancelled)));
                    }
                }
            }
            assert_eq!(starts, 1);
            if !matches!(finish, Finish::Complete) {
                assert!(model.0.lock().unwrap().is_empty());
            }
            if matches!(finish, Finish::Recover) {
                assert!(session.current_messages().is_empty());
            }
            drop(session);

            let mut session = Session::open(&path).unwrap();
            if matches!(finish, Finish::Recover) {
                assert_eq!(pending_run(&session), Some(run_id));
                agent
                    .run_correlated_with_prompt_start(
                        &mut session,
                        run_id,
                        None,
                        &mut inputs,
                        &cancel,
                        &mut |_| Ok(()),
                        &mut |_| {},
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(pending_run(&session), None);
            let initial = session
                .records()
                .iter()
                .filter_map(|record| match &record.event {
                    Event::Run { initial, .. } if record.run_id == Some(run_id) => {
                        initial.as_deref()
                    }
                    _ => None,
                });
            assert_eq!(initial.collect::<Vec<_>>(), [edited]);
            assert!(!std::fs::read_to_string(path).unwrap().contains("RAW"));
            assert_eq!(*hook.edits.lock().unwrap(), [original]);
            assert_eq!(
                *hook.triggers.lock().unwrap(),
                [(edited.to_owned(), images.clone())]
            );

            let expected = Message::UserWithImages {
                content: edited.into(),
                images,
            };
            assert_eq!(
                session
                    .records()
                    .iter()
                    .filter(|record| {
                        matches!(&record.event, Event::UserWithImages { input_id, .. }
                            if *input_id == Some(run_id))
                    })
                    .count(),
                1
            );
            if matches!(finish, Finish::Abort) {
                assert_eq!(session.current_messages(), [expected]);
                assert!(matches!(
                    session.records().last().unwrap().event,
                    Event::Run {
                        state: RunState::Cancelled,
                        ..
                    }
                ));
            } else {
                let requests = model.0.lock().unwrap();
                assert_eq!(requests.len(), 1);
                assert_eq!(requests[0].last(), Some(&expected));
            }
        }
    }

    fn message(text: &str) -> CustomMessage {
        CustomMessage {
            custom_type: "preflight".into(),
            content: ContextContent::Text(text.into()),
            display: false,
            details: None,
        }
    }

    struct Hook {
        id: &'static str,
        observations: Arc<Mutex<Vec<(&'static str, BeforeAgentStartEvent)>>>,
    }

    #[async_trait::async_trait]
    impl Extension for Hook {
        fn id(&self) -> &str {
            self.id
        }

        fn handles_before_agent_start(&self) -> bool {
            true
        }

        async fn before_agent_start(
            &self,
            event: &BeforeAgentStartEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<crate::BeforeAgentStartResult> {
            self.observations
                .lock()
                .unwrap()
                .push((self.id, event.clone()));
            if self.id == "broken" {
                return Err("expected test error".into());
            }
            if matches!(event.trigger, AgentStartTrigger::Custom { .. }) {
                return Ok(Default::default());
            }
            Ok(crate::BeforeAgentStartResult {
                message: Some(message(self.id)),
                system_prompt: Some(if self.id == "clear" { "" } else { self.id }.into()),
            })
        }
    }

    #[tokio::test]
    async fn before_agent_start_orders_results_and_keeps_overrides_run_local() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let observations = Arc::new(Mutex::new(Vec::new()));
        let mut builder = SessionBuilder::new(Arc::new(Capture(requests.clone())), "fixture")
            .system_prompt("host prompt");
        for id in ["first", "broken", "last"] {
            builder = builder
                .extension(Arc::new(Hook {
                    id,
                    observations: observations.clone(),
                }))
                .unwrap();
        }
        let mut session = builder.in_memory().unwrap();
        session
            .queue_custom_message_next_turn(message("queued"))
            .unwrap();
        session.prompt("starting input").await.unwrap();
        session
            .send_custom_message(message("custom trigger"), true)
            .await
            .unwrap();

        let observations = observations.lock().unwrap();
        assert_eq!(
            observations
                .iter()
                .map(|(id, event)| (*id, event.system_prompt.as_str()))
                .collect::<Vec<_>>(),
            [
                ("first", "host prompt"),
                ("broken", "first"),
                ("last", "first"),
                ("first", "host prompt"),
                ("broken", "host prompt"),
                ("last", "host prompt"),
            ]
        );
        assert!(matches!(&observations[0].1.trigger,
            AgentStartTrigger::User { prompt, images } if prompt == "starting input" && images.is_empty()));
        assert!(matches!(&observations[3].1.trigger,
            AgentStartTrigger::Custom { message } if matches!(&message.content, ContextContent::Text(text) if text == "custom trigger")));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(matches!(&requests[0][0], Message::System { content } if content == "last"));
        assert!(matches!(&requests[1][0], Message::System { content } if content == "host prompt"));
        let first_request: Vec<_> = requests[0]
            .iter()
            .filter_map(|message| match message {
                Message::User { content } => Some(content.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(first_request, ["starting input", "queued", "first", "last"]);
    }

    #[derive(Clone, Copy, Default)]
    enum SummaryOutcome {
        #[default]
        Success,
        PreparationBudget,
        PreparationCancelled,
        PreparationUnavailable,
        ProviderCancelled,
        StreamCancelled,
        ProviderFailure,
        ProviderIo,
        ProviderJson,
        SettlementIo,
        AllowanceOverrun,
        BudgetUnavailable,
        RecoveredSummary {
            id: Uuid,
            output_tokens: u64,
        },
        Veto,
    }

    #[derive(Default)]
    struct CompactionTrace(Mutex<Vec<&'static str>>, SummaryOutcome);

    const PARTIAL_SUMMARY: &str = "unfinished summary";

    fn is_summary_request(request: &ModelRequest) -> bool {
        matches!(request.messages.last(), Some(Message::User { content })
            if content.starts_with("Summarize only this older conversation."))
    }

    #[async_trait::async_trait]
    impl Model for CompactionTrace {
        fn minimum_output_tokens(&self) -> u32 {
            if matches!(self.1, SummaryOutcome::BudgetUnavailable) {
                17
            } else {
                1
            }
        }

        async fn prepare_context<'a>(
            &'a self,
            request: &ModelRequest,
        ) -> Result<Option<Arc<dyn Model + 'a>>> {
            if is_summary_request(request) {
                let error = match self.1 {
                    SummaryOutcome::PreparationBudget => Error::Budget,
                    SummaryOutcome::PreparationCancelled => Error::Cancelled,
                    SummaryOutcome::PreparationUnavailable => {
                        std::io::Error::other("summary adapter unavailable").into()
                    }
                    _ => return Ok(None),
                };
                self.0.lock().unwrap().push("prepare summary");
                return Err(error);
            }
            Ok(None)
        }

        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            let summary = is_summary_request(&request);
            let text = if summary {
                assert_eq!(user_texts(&request.messages)[0], "oldest question");
                assert!(!user_texts(&request.messages).contains(&"new question"));
                assert!(
                    !request
                        .messages
                        .iter()
                        .any(|message| matches!(message, Message::UserWithImages { .. }))
                );
                assert!(
                    matches!(&request.messages[0], Message::System { content } if content == "base prompt")
                );
                self.0.lock().unwrap().push("summary request");
                match self.1 {
                    SummaryOutcome::ProviderCancelled => return Err(Error::Cancelled),
                    SummaryOutcome::StreamCancelled => {
                        return Ok(Box::pin(futures_util::stream::iter([
                            Ok(ModelEvent::Text(PARTIAL_SUMMARY.into())),
                            Err(Error::Cancelled),
                        ])));
                    }
                    SummaryOutcome::ProviderFailure | SummaryOutcome::SettlementIo => {
                        return Err(Error::RetryableModel("summary provider unavailable".into()));
                    }
                    SummaryOutcome::ProviderIo => {
                        return Err(
                            std::io::Error::from(std::io::ErrorKind::ConnectionReset).into()
                        );
                    }
                    SummaryOutcome::ProviderJson => {
                        return Err(serde_json::from_str::<Value>("").unwrap_err().into());
                    }
                    _ => {}
                }
                "old conversation summary"
            } else {
                let mut trace = self.0.lock().unwrap();
                let prompt = if trace.contains(&"before_agent_start") {
                    "run prompt"
                } else {
                    "base prompt"
                };
                assert!(
                    matches!(&request.messages[0], Message::System { content } if content == prompt)
                );
                trace.push("turn request");
                "answer"
            };
            Ok(Box::pin(futures_util::stream::iter([
                Ok(ModelEvent::Text(text.into())),
                Ok(ModelEvent::Complete {
                    calls: vec![],
                    usage: Some(crate::Usage {
                        input_tokens: 24,
                        output_tokens: if summary
                            && matches!(self.1, SummaryOutcome::AllowanceOverrun)
                        {
                            u64::from(request.max_output_tokens) + 1
                        } else {
                            3
                        },
                    }),
                }),
            ])))
        }

        async fn record_usage_with_metadata(
            &self,
            request_id: Uuid,
            usage: &crate::UsageReport,
            _: &crate::ModelMetadata,
        ) -> Result<()> {
            if let SummaryOutcome::RecoveredSummary { id, output_tokens } = self.1
                && request_id == id
            {
                assert_eq!(
                    *usage,
                    crate::UsageReport::Measured {
                        usage: crate::Usage {
                            input_tokens: 24,
                            output_tokens
                        },
                    }
                );
                self.0.lock().unwrap().push("settle measured summary");
            }
            if matches!(self.1, SummaryOutcome::AllowanceOverrun)
                && matches!(usage, crate::UsageReport::Measured { usage } if usage.output_tokens == 17)
            {
                self.0.lock().unwrap().push("settle summary overrun");
            }
            if *usage == crate::UsageReport::Unconfirmed {
                self.0.lock().unwrap().push("settle unconfirmed summary");
                if matches!(self.1, SummaryOutcome::SettlementIo) {
                    return Err(std::io::Error::other("summary settlement unavailable").into());
                }
            }
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl Extension for CompactionTrace {
        fn id(&self) -> &str {
            "compaction trace"
        }

        fn handles_before_agent_start(&self) -> bool {
            true
        }

        async fn before_agent_start(
            &self,
            _: &BeforeAgentStartEvent,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<crate::BeforeAgentStartResult> {
            self.0.lock().unwrap().push("before_agent_start");
            Ok(crate::BeforeAgentStartResult {
                system_prompt: Some("run prompt".into()),
                message: Some(message("hook context")),
            })
        }

        fn handles_before_summary_compaction(&self) -> bool {
            true
        }

        async fn before_summary_compaction(
            &self,
            preparation: &crate::CompactionPreparation,
            _: Option<&ExtensionState>,
            _: Arc<dyn crate::ToolHost>,
        ) -> ExtensionResult<Option<crate::BeforeSummaryCompactionResult>> {
            assert!(matches!(
                preparation.reason,
                crate::CompactionTrigger::Threshold
            ));
            assert!(!preparation.will_retry);
            assert_eq!(preparation.tokens_before, 3955);
            assert!(
                !preparation
                    .branch_entries
                    .iter()
                    .any(|record| matches!(&record.event,
                        Event::User { content, .. } | Event::UserWithImages { content, .. }
                            if content == "new question"
                    ))
            );
            self.0.lock().unwrap().push("before compaction");
            Ok(matches!(self.1, SummaryOutcome::Veto).then_some(
                crate::BeforeSummaryCompactionResult {
                    cancel: true,
                    compaction: None,
                },
            ))
        }
    }

    fn seed_compaction_history(session: &mut Session, stale: bool) {
        for content in ["oldest question", "recent question"] {
            session
                .append(Event::User {
                    content: content.into(),
                    input_id: None,
                })
                .unwrap();
            session
                .append(Event::Assistant {
                    content: "previous answer".into(),
                    invocations: vec![],
                    request_id: None,
                    usage: Some(crate::Usage {
                        input_tokens: 3950,
                        output_tokens: 5,
                    }),
                })
                .unwrap();
        }
        if stale {
            session
                .append(Event::Compacted {
                    summary: "already compacted".into(),
                    system_prompt: None,
                    retain_from: Some(3),
                    tokens_before: Some(3955),
                    states: Default::default(),
                    usage: None,
                    usage_metadata: None,
                })
                .unwrap();
        }
    }

    fn compaction_builder(trace: &Arc<CompactionTrace>) -> SessionBuilder {
        SessionBuilder::new(trace.clone(), "fixture")
            .system_prompt("base prompt")
            .limits(compaction_limits())
    }

    fn compaction_limits() -> crate::Limits {
        crate::Limits {
            context_window: Some(4096),
            output_tokens_per_request: 32,
            compaction_tokens: Some(crate::CompactionTokens {
                reserve_tokens: Some(256),
                keep_recent_tokens: Some(1),
            }),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn before_agent_start_threshold_compacts_prior_context_for_new_triggers() {
        for (trigger, enabled, stale) in [
            ("text", true, false),
            ("image", true, false),
            ("custom", true, false),
            ("text", false, false),
            ("text", true, true),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            seed_compaction_history(&mut Session::open(&path).unwrap(), stale);
            let trace = Arc::new(CompactionTrace::default());
            let mut sdk = compaction_builder(&trace)
                .extension(trace.clone())
                .unwrap()
                .open(path)
                .unwrap();
            sdk.controls().set_auto_compaction_enabled(enabled).unwrap();
            let answer = match trigger {
                "custom" => sdk
                    .send_custom_message(message("new question"), true)
                    .await
                    .unwrap()
                    .unwrap(),
                "image" => sdk
                    .prompt_with_images(
                        "new question",
                        vec![crate::ImageContent {
                            data: "AA==".into(),
                            mime_type: "image/png".into(),
                        }],
                    )
                    .await
                    .unwrap(),
                _ => sdk.prompt("new question").await.unwrap(),
            };
            assert_eq!(answer, "answer");
            let expected: &[_] = if enabled && !stale {
                &[
                    "before compaction",
                    "summary request",
                    "before_agent_start",
                    "turn request",
                ]
            } else {
                &["before_agent_start", "turn request"]
            };
            assert_eq!(*trace.0.lock().unwrap(), expected, "{trigger}");
            let journal = sdk.journal().unwrap();
            let branch = journal.branch();
            let plan = branch
                .iter()
                .position(|record| {
                    matches!(&record.event, Event::SourceEntry {
                format, ..
            } if format == PLAN_FORMAT)
                })
                .unwrap();
            if enabled && !stale {
                let compacted = branch
                    .iter()
                    .position(|record| {
                        matches!(&record.event, Event::Compacted {
                    summary, tokens_before: Some(3955), ..
                } if summary.starts_with("old conversation summary"))
                    })
                    .unwrap();
                assert!(compacted < plan);
            }
            assert!(
                journal
                    .current_messages()
                    .iter()
                    .any(|message| match message {
                        Message::User { content } | Message::UserWithImages { content, .. } =>
                            content == "new question",
                        _ => false,
                    })
            );
        }
    }

    #[tokio::test]
    async fn prestart_compaction_preserves_structured_prompt_edits() {
        struct SectionHook;
        #[async_trait::async_trait]
        impl Extension for SectionHook {
            fn id(&self) -> &str {
                "section-hook"
            }
            fn handles_before_agent_start(&self) -> bool {
                true
            }
            async fn before_agent_start_with_prompt_options(
                &self,
                _: &BeforeAgentStartEvent,
                options: &BeforeAgentStartPromptOptions,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<BeforeAgentStartPromptResult> {
                assert_eq!(options.sections["rules"], "original rules");
                Ok(BeforeAgentStartPromptResult {
                    system_prompt_options: crate::BeforeAgentStartPromptChanges {
                        sections: [("rules".into(), Some("edited rules".into()))]
                            .into_iter()
                            .collect(),
                    },
                    ..Default::default()
                })
            }
        }
        struct SummaryCapture(Arc<Mutex<Vec<Vec<Message>>>>);
        #[async_trait::async_trait]
        impl Model for SummaryCapture {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                let summary = is_summary_request(&request);
                self.0.lock().unwrap().push(request.messages);
                let text = if summary { "summary" } else { "answer" };
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text(text.into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ])))
            }
        }
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        seed_compaction_history(&mut Session::open(&path).unwrap(), false);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let model = SummaryCapture(requests.clone());
        let mut registry = Registry::default();
        let prompt = registry.compose_system_prompt(
            "host prompt".into(),
            vec![("rules".into(), "original rules".into())],
        );
        registry.register(Arc::new(SectionHook)).unwrap();
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: &prompt,
            limits: compaction_limits(),
        };
        let mut session = Session::open(&path).unwrap();
        let (_sender, mut followups) = mpsc::channel::<String>(1);
        agent
            .run(
                &mut session,
                Some("new question".into()),
                &mut followups,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert!(
            session
                .branch()
                .iter()
                .any(|record| matches!(record.event, Event::Compacted { .. }))
        );
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            matches!(&requests[0][0], Message::System { content } if content.contains("original rules") && !content.contains("edited rules"))
        );
        assert!(
            matches!(&requests[1][0], Message::System { content } if content.contains("edited rules"))
        );
    }

    #[tokio::test]
    async fn before_agent_start_continues_after_optional_summary_failure_or_veto() {
        for (summary, with_extension, expected) in [
            (
                SummaryOutcome::ProviderFailure,
                true,
                &[
                    "before compaction",
                    "summary request",
                    "settle unconfirmed summary",
                    "before_agent_start",
                    "turn request",
                ][..],
            ),
            (
                SummaryOutcome::ProviderFailure,
                false,
                &[
                    "summary request",
                    "settle unconfirmed summary",
                    "turn request",
                ][..],
            ),
            (
                SummaryOutcome::Veto,
                true,
                &["before compaction", "before_agent_start", "turn request"][..],
            ),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            seed_compaction_history(&mut Session::open(&path).unwrap(), false);
            let trace = Arc::new(CompactionTrace(Mutex::default(), summary));
            let mut builder = compaction_builder(&trace);
            if with_extension {
                builder = builder.extension(trace.clone()).unwrap();
            }
            let mut sdk = builder.open(path).unwrap();

            assert_eq!(sdk.prompt("new question").await.unwrap(), "answer");
            assert_eq!(*trace.0.lock().unwrap(), expected);
            let journal = sdk.journal().unwrap();
            assert_eq!(journal.pending_before_agent_start_run(), None);
            assert!(
                !journal
                    .records()
                    .iter()
                    .any(|record| matches!(record.event, Event::Compacted { .. }))
            );
        }
    }

    #[tokio::test]
    async fn before_agent_start_preserves_model_budget_errors_during_summary_preparation() {
        for summary in [
            SummaryOutcome::PreparationBudget,
            SummaryOutcome::PreparationUnavailable,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            seed_compaction_history(&mut Session::open(&path).unwrap(), false);
            let trace = Arc::new(CompactionTrace(Mutex::default(), summary));
            let mut sdk = compaction_builder(&trace)
                .extension(trace.clone())
                .unwrap()
                .open(path)
                .unwrap();

            let result = sdk.prompt("new question").await;
            let seen = trace.0.lock().unwrap();
            if matches!(summary, SummaryOutcome::PreparationBudget) {
                assert!(matches!(result, Err(Error::Budget)), "{result:?}");
                assert_eq!(*seen, ["before compaction", "prepare summary"]);
                let journal = sdk.journal().unwrap();
                assert!(!journal.records().iter().any(|record| matches!(
                    record.event,
                    Event::ModelRequested { .. } | Event::Compacted { .. }
                )));
                assert!(matches!(
                    journal.records().last().unwrap().event,
                    Event::Run {
                        state: RunState::Failed,
                        ..
                    }
                ));
            } else {
                assert_eq!(result.unwrap(), "answer");
                assert_eq!(
                    *seen,
                    [
                        "before compaction",
                        "prepare summary",
                        "before_agent_start",
                        "turn request"
                    ]
                );
            }
        }
    }

    #[tokio::test]
    async fn before_agent_start_distinguishes_provider_errors_from_settlement_errors() {
        for summary in [
            SummaryOutcome::ProviderIo,
            SummaryOutcome::ProviderJson,
            SummaryOutcome::SettlementIo,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            seed_compaction_history(&mut Session::open(&path).unwrap(), false);
            let trace = Arc::new(CompactionTrace(Mutex::default(), summary));
            let mut sdk = compaction_builder(&trace)
                .extension(trace.clone())
                .unwrap()
                .open(path)
                .unwrap();
            let result = sdk.prompt("new question").await;
            let trace = trace.0.lock().unwrap();
            if matches!(summary, SummaryOutcome::SettlementIo) {
                assert!(
                    matches!(result, Err(Error::Io(error)) if error.to_string() == "summary settlement unavailable")
                );
                assert_eq!(
                    *trace,
                    [
                        "before compaction",
                        "summary request",
                        "settle unconfirmed summary"
                    ]
                );
            } else {
                assert_eq!(result.unwrap(), "answer");
                assert_eq!(
                    *trace,
                    [
                        "before compaction",
                        "summary request",
                        "settle unconfirmed summary",
                        "before_agent_start",
                        "turn request",
                    ]
                );
            }
        }
    }

    #[tokio::test]
    async fn before_agent_start_distinguishes_unavailable_budget_from_dispatched_overrun() {
        for (summary, cancel_on_finish) in [
            (SummaryOutcome::BudgetUnavailable, false),
            (SummaryOutcome::AllowanceOverrun, false),
            (SummaryOutcome::AllowanceOverrun, true),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Session::open(&path).unwrap();
            seed_compaction_history(&mut journal, false);
            let trace = Arc::new(CompactionTrace(Mutex::default(), summary));
            let mut registry = Registry::default();
            registry.register(trace.clone()).unwrap();
            let agent = Agent {
                registry: &registry,
                model: trace.as_ref(),
                model_name: "fixture",
                system_prompt: "base prompt",
                limits: crate::Limits {
                    output_tokens_per_run: 32,
                    ..compaction_limits()
                },
            };
            let run_id = Uuid::new_v4();
            let image = crate::ImageContent {
                data: "AA==".into(),
                mime_type: "image/png".into(),
            };
            let cancel = CancellationToken::new();
            let (_sender, mut inputs) = mpsc::channel::<AgentInput>(1);
            let result = agent
                .run_correlated_with_start_and_images(
                    &mut journal,
                    run_id,
                    Some("new question".into()),
                    vec![image.clone()],
                    &mut inputs,
                    &cancel,
                    &mut |_| {},
                    &mut |event| {
                        if cancel_on_finish
                            && matches!(
                                event,
                                crate::AgentEvent::Notification(Notification::Committed(record))
                                    if matches!(
                                        record.event,
                                        Event::ModelFinished {
                                            usage: crate::UsageReport::Measured { usage },
                                            ..
                                        } if usage.output_tokens == 17
                                    )
                            )
                        {
                            cancel.cancel();
                        }
                    },
                )
                .await;
            assert_eq!(cancel.is_cancelled(), cancel_on_finish);
            drop(journal);

            let journal = Session::open(&path).unwrap();
            assert_eq!(journal.pending_before_agent_start_run(), None);
            let seen = trace.0.lock().unwrap();
            let overrun = matches!(summary, SummaryOutcome::AllowanceOverrun);
            if overrun {
                assert!(matches!(result, Err(Error::Budget)), "{result:?}");
                assert_eq!(
                    *seen,
                    [
                        "before compaction",
                        "summary request",
                        "settle summary overrun"
                    ]
                );
                let requests: Vec<_> = journal
                    .records()
                    .iter()
                    .filter_map(|record| match record.event {
                        Event::ModelRequested {
                            max_output_tokens, ..
                        } => Some(max_output_tokens),
                        _ => None,
                    })
                    .collect();
                assert_eq!(requests, [16]);
                let settled = journal.records().iter().filter(|record| {
                    matches!(
                        record.event,
                        Event::ModelFinished { usage: crate::UsageReport::Measured { usage }, .. }
                            if usage.output_tokens == 17
                    )
                });
                assert_eq!(settled.count(), 1);
                assert!(
                    !journal
                        .records()
                        .iter()
                        .any(|record| matches!(record.event, Event::Compacted { .. }))
                );
                assert!(matches!(
                    journal.records().last().unwrap().event,
                    Event::Run {
                        state: RunState::Failed,
                        ..
                    }
                ));
            } else {
                assert_eq!(result.unwrap(), "answer");
                assert_eq!(
                    *seen,
                    ["before compaction", "before_agent_start", "turn request"]
                );
            }
            let accepted: Vec<_> = journal
                .records()
                .iter()
                .filter_map(|record| match &record.event {
                    Event::UserWithImages {
                        content,
                        images,
                        input_id: Some(id),
                    } if *id == run_id => Some((content.as_str(), images.as_slice())),
                    Event::User {
                        content,
                        input_id: Some(id),
                    } if *id == run_id => Some((content.as_str(), &[][..])),
                    _ => None,
                })
                .collect();
            if !overrun || cancel_on_finish {
                assert_eq!(accepted, [("new question", std::slice::from_ref(&image))]);
            } else {
                assert!(accepted.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn before_agent_start_surfaces_journal_failure_from_failed_compaction_hook() {
        struct FailingStore {
            inner: crate::MemoryStore,
            cancel_on_failure: Option<CancellationToken>,
        }
        impl crate::SessionStore for FailingStore {
            fn load(&mut self) -> Result<Vec<Record>> {
                self.inner.load()
            }
            fn append(&mut self, record: &Record) -> Result<()> {
                if matches!(&record.event, Event::CustomMessageQueued { input }
                    if input.delivery == CustomMessageDelivery::NextTurn)
                {
                    if let Some(cancel) = &self.cancel_on_failure {
                        cancel.cancel();
                    }
                    return Err(std::io::Error::other("compaction callback journal failure").into());
                }
                self.inner.append(record)
            }
        }

        struct FailureHook;
        #[async_trait::async_trait]
        impl Extension for FailureHook {
            fn id(&self) -> &str {
                "compaction failure fixture"
            }
            fn handles_lifecycle(&self) -> bool {
                true
            }
            fn handles_session_lifecycle(&self) -> bool {
                true
            }
            async fn lifecycle_with_host(
                &self,
                event: &crate::LifecycleEvent,
                _: Option<&ExtensionState>,
                host: Arc<dyn crate::ToolHost>,
            ) -> ExtensionResult<()> {
                if matches!(event, crate::LifecycleEvent::SessionCompactFailed { .. }) {
                    host.send_message(message("failed summary"), CustomMessageDelivery::NextTurn)
                        .await?;
                }
                Ok(())
            }
        }

        for (cancel_during_write, queued_after_turn) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let trace = Arc::new(CompactionTrace(
                Mutex::default(),
                SummaryOutcome::ProviderIo,
            ));
            let mut registry = Registry::default();
            registry.register(trace.clone()).unwrap();
            registry.register(Arc::new(FailureHook)).unwrap();
            let cancel = CancellationToken::new();
            let mut session = Session::with_store(FailingStore {
                inner: crate::MemoryStore::default(),
                cancel_on_failure: cancel_during_write.then(|| cancel.clone()),
            })
            .unwrap();
            seed_compaction_history(&mut session, false);
            let queued_id = Uuid::new_v4();
            if queued_after_turn {
                crate::agent::queue_custom_message(
                    &mut session,
                    crate::QueuedCustomMessage {
                        id: queued_id,
                        delivery: CustomMessageDelivery::AfterTurn,
                        message: message("pending after-turn message"),
                    },
                    &mut |_| {},
                )
                .unwrap();
            }
            let agent = Agent {
                model: trace.as_ref(),
                model_name: "fixture",
                registry: &registry,
                system_prompt: "base prompt",
                limits: compaction_limits(),
            };
            let (_sender, mut inputs) = mpsc::channel::<AgentInput>(1);
            let run_id = Uuid::new_v4();
            let result = agent
                .run_correlated_with_start_and_images(
                    &mut session,
                    run_id,
                    Some("new question".into()),
                    vec![crate::ImageContent {
                        data: "AA==".into(),
                        mime_type: "image/png".into(),
                    }],
                    &mut inputs,
                    &cancel,
                    &mut |_| panic!("preflight journal failure started a turn"),
                    &mut |_| {},
                )
                .await;
            assert_eq!(cancel.is_cancelled(), cancel_during_write);
            assert!(
                original_image_prompt(&session, &session.branch(), run_id)
                    .unwrap()
                    .is_some()
            );
            assert!(!session.records().iter().any(|record| matches!(
                record.event,
                Event::User { input_id: Some(id), .. } | Event::UserWithImages { input_id: Some(id), .. }
                    if id == run_id
            )));
            assert!(
                matches!(&result, Err(Error::Io(error)) if error.to_string() == "compaction callback journal failure"),
                "cancel={cancel_during_write}, after-turn queue={queued_after_turn}: {result:?}"
            );
            assert_eq!(
                *trace.0.lock().unwrap(),
                [
                    "before compaction",
                    "summary request",
                    "settle unconfirmed summary"
                ]
            );
            assert_eq!(
                session
                    .queued_custom_messages()
                    .iter()
                    .any(|(_, input)| input.id == queued_id),
                queued_after_turn
            );
        }
    }

    #[tokio::test]
    async fn before_agent_start_adapter_cancellation_stops_preflight_and_settles_dispatch() {
        for (summary, expected_trace, expected_partial) in [
            (
                SummaryOutcome::PreparationCancelled,
                &["before compaction", "prepare summary"][..],
                None,
            ),
            (
                SummaryOutcome::ProviderCancelled,
                &[
                    "before compaction",
                    "summary request",
                    "settle unconfirmed summary",
                ][..],
                Some(""),
            ),
            (
                SummaryOutcome::StreamCancelled,
                &[
                    "before compaction",
                    "summary request",
                    "settle unconfirmed summary",
                ][..],
                Some(PARTIAL_SUMMARY),
            ),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            seed_compaction_history(&mut Session::open(&path).unwrap(), false);
            let trace = Arc::new(CompactionTrace(Mutex::default(), summary));
            let mut sdk = compaction_builder(&trace)
                .extension(trace.clone())
                .unwrap()
                .open(path)
                .unwrap();

            let result = sdk.prompt("new question").await;
            assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
            assert_eq!(*trace.0.lock().unwrap(), expected_trace);
            let journal = sdk.journal().unwrap();
            assert_eq!(journal.pending_before_agent_start_run(), None);
            assert!(matches!(
                journal.records().last().unwrap().event,
                Event::Run {
                    state: RunState::Cancelled,
                    ..
                }
            ));
            assert!(!journal.records().iter().any(|record| matches!(
                &record.event,
                Event::SourceEntry { format, .. } if format == PLAN_FORMAT
            ) || matches!(
                record.event,
                Event::Compacted { .. }
            )));
            let requests: Vec<_> = journal
                .records()
                .iter()
                .filter_map(|record| match record.event {
                    Event::ModelRequested { request_id, .. } => Some(request_id),
                    _ => None,
                })
                .collect();
            let finished: Vec<_> = journal
                .records()
                .iter()
                .filter_map(|record| match record.event {
                    Event::ModelFinished {
                        request_id,
                        usage: crate::UsageReport::Unconfirmed,
                        failure: Some(crate::ModelFailure::Cancelled),
                        ref partial,
                        ..
                    } => Some((Some(request_id), partial.as_str())),
                    _ => None,
                })
                .collect();
            assert_eq!(requests.len(), usize::from(expected_partial.is_some()));
            let expected: Vec<_> = requests.into_iter().zip(expected_partial).collect();
            assert_eq!(finished, expected);
            assert!(!journal.current_messages().iter().any(|message| matches!(
                message,
                Message::Assistant { content, .. } if content == PARTIAL_SUMMARY
            )));
        }
    }

    #[tokio::test]
    async fn before_agent_start_full_cancellation_stops_preflight() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        seed_compaction_history(&mut Session::open(&path).unwrap(), false);
        let trace = Arc::new(CompactionTrace::default());
        let mut sdk = compaction_builder(&trace)
            .extension(trace.clone())
            .unwrap()
            .open(path)
            .unwrap();
        let control = sdk.controls();
        let result = sdk
            .run_with_events(Some("new question".into()), Uuid::new_v4(), &mut |event| {
                if matches!(
                    event,
                    crate::AgentEvent::Notification(Notification::SummaryRequest)
                ) {
                    control.abort();
                }
            })
            .await;

        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(
            *trace.0.lock().unwrap(),
            ["before compaction", "settle unconfirmed summary"]
        );
        let journal = sdk.journal().unwrap();
        assert_eq!(journal.pending_before_agent_start_run(), None);
        assert!(matches!(
            journal.records().last().unwrap().event,
            Event::Run {
                state: RunState::Cancelled,
                ..
            }
        ));
        assert!(
            !journal
                .records()
                .iter()
                .any(|record| matches!(record.event, Event::Compacted { .. }))
        );
    }

    fn seed_interrupted_summary(
        journal: &mut Session,
        run_id: Uuid,
        summary_id: Uuid,
        max_output_tokens: u32,
    ) -> (u64, u64, u64) {
        seed_compaction_history(journal, false);
        journal.set_run_id(Some(run_id));
        let running = journal
            .append(Event::Run {
                state: RunState::Running,
                initial: Some("new question".into()),
            })
            .unwrap()
            .id;
        let marker = journal
            .append(Event::SourceEntry {
                format: COMPACTION_FORMAT.into(),
                entry: Value::Null,
            })
            .unwrap()
            .id;
        let requested = journal
            .append(Event::ModelRequested {
                model: "fixture".into(),
                messages: 2,
                tools: 0,
                max_output_tokens,
                request_id: Some(summary_id),
                context_head: None,
                context_sha256: None,
                context_transformed: None,
                context_configuration_sha256: None,
                tool_decision: None,
            })
            .unwrap()
            .id;
        (running, marker, requested)
    }

    #[tokio::test]
    async fn before_agent_start_resume_skips_interrupted_summary_and_starts_original_turn() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let run_id = Uuid::new_v4();
        let summary_id = Uuid::new_v4();
        let (running, marker, requested) = {
            let mut journal = Session::open(&path).unwrap();
            seed_interrupted_summary(&mut journal, run_id, summary_id, 32)
        };
        let trace = Arc::new(CompactionTrace::default());
        let mut sdk = compaction_builder(&trace)
            .extension(trace.clone())
            .unwrap()
            .open(path)
            .unwrap();
        assert_eq!(
            sdk.journal().unwrap().pending_before_agent_start_run(),
            Some(run_id)
        );
        assert!(matches!(
            sdk.prompt("different question").await,
            Err(Error::Session(_))
        ));
        for target in [running, marker] {
            sdk.checkout(target).unwrap();
            assert!(matches!(
                sdk.run(None, run_id, &mut |_| {}).await,
                Err(Error::Session(message)) if message.contains("branch that recorded its attempt")
            ));
            assert!(trace.0.lock().unwrap().is_empty());
        }
        sdk.checkout(requested).unwrap();
        assert_eq!(sdk.resume().await.unwrap(), "answer");
        assert_eq!(
            *trace.0.lock().unwrap(),
            [
                "settle unconfirmed summary",
                "before_agent_start",
                "turn request",
            ]
        );
        let journal = sdk.journal().unwrap();
        assert_eq!(journal.pending_before_agent_start_run(), None);
        assert_eq!(
            journal
                .records()
                .iter()
                .filter(|record| {
                    record.run_id == Some(run_id)
                        && matches!(record.event, Event::ModelRequested { .. })
                })
                .count(),
            2
        );
        assert!(
            journal
                .records()
                .iter()
                .any(|record| matches!(&record.event, Event::User {
            content, input_id: Some(id),
        } if *id == run_id && content == "new question"))
        );
    }

    #[tokio::test]
    async fn before_agent_start_resumes_once_after_interrupted_stream_cancellation_settlement() {
        struct PausedSettlement {
            trace: Arc<CompactionTrace>,
            entered: tokio::sync::Notify,
        }

        #[async_trait::async_trait]
        impl Model for PausedSettlement {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                self.trace.stream(request).await
            }

            async fn record_usage_with_metadata(
                &self,
                _: Uuid,
                usage: &crate::UsageReport,
                _: &crate::ModelMetadata,
            ) -> Result<()> {
                assert_eq!(*usage, crate::UsageReport::Unconfirmed);
                self.entered.notify_one();
                std::future::pending().await
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        seed_compaction_history(&mut Session::open(&path).unwrap(), false);
        let trace = Arc::new(CompactionTrace(
            Mutex::default(),
            SummaryOutcome::StreamCancelled,
        ));
        let model = Arc::new(PausedSettlement {
            trace: trace.clone(),
            entered: tokio::sync::Notify::new(),
        });
        let run_id = Uuid::new_v4();
        let mut sdk = SessionBuilder::new(model.clone(), "fixture")
            .system_prompt("base prompt")
            .limits(compaction_limits())
            .extension(trace.clone())
            .unwrap()
            .open(&path)
            .unwrap();
        let mut observe = |_: Notification<'_>| {};
        let mut run = Box::pin(sdk.run(Some("new question".into()), run_id, &mut observe));
        tokio::select! {
            _ = model.entered.notified() => {}
            result = &mut run => panic!("run finished before settlement paused: {result:?}"),
        }
        drop(run);
        assert_eq!(
            *trace.0.lock().unwrap(),
            ["before compaction", "summary request"]
        );
        drop(sdk);

        let mut sdk = compaction_builder(&trace)
            .extension(trace.clone())
            .unwrap()
            .open(path)
            .unwrap();
        {
            let journal = sdk.journal().unwrap();
            assert_eq!(journal.pending_before_agent_start_run(), Some(run_id));
            assert!(matches!(
                &journal.records().last().unwrap().event,
                Event::ModelFinished {
                    usage: crate::UsageReport::Unconfirmed,
                    failure: Some(crate::ModelFailure::Cancelled),
                    partial,
                    ..
                } if partial == PARTIAL_SUMMARY
            ));
        }
        assert_eq!(sdk.resume().await.unwrap(), "answer");
        assert_eq!(sdk.run(None, run_id, &mut |_| {}).await.unwrap(), "answer");
        assert_eq!(
            *trace.0.lock().unwrap(),
            [
                "before compaction",
                "summary request",
                "settle unconfirmed summary",
                "before_agent_start",
                "turn request",
            ]
        );
        let journal = sdk.journal().unwrap();
        assert_eq!(journal.pending_before_agent_start_run(), None);
        assert_eq!(
            journal
                .records()
                .iter()
                .filter(|record| {
                    record.run_id == Some(run_id)
                        && matches!(record.event, Event::ModelRequested { .. })
                })
                .count(),
            2
        );
        assert_eq!(
            journal.records().iter().filter(|record| matches!(
                &record.event,
                Event::User { content, input_id: Some(id) } if *id == run_id && content == "new question"
            )).count(),
            1
        );
    }

    #[tokio::test(start_paused = true)]
    async fn before_agent_start_resume_settles_latest_interrupted_summary_retry() {
        use crate::{
            CompactionEvent, CompactionTrigger, ModelMetadata, RetrySettings, Usage, UsageReport,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct RetriedSummary {
            attempt: AtomicUsize,
            output_tokens: u64,
            measured_settlements: AtomicUsize,
            summary_entered: tokio::sync::Notify,
            settled: Mutex<Vec<(Uuid, UsageReport, Option<String>)>>,
        }

        #[async_trait::async_trait]
        impl Model for RetriedSummary {
            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                let summary = is_summary_request(&request);
                if summary && self.attempt.fetch_add(1, Ordering::SeqCst) == 0 {
                    assert_eq!(request.max_output_tokens, 32);
                    return Err(Error::RetryableModel("temporary summary failure".into()));
                }
                if summary {
                    assert_eq!(request.max_output_tokens, 16);
                }
                Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Metadata(ModelMetadata {
                        provider_request_id: Some(
                            if summary { "retried summary" } else { "turn" }.into(),
                        ),
                        ..Default::default()
                    })),
                    Ok(ModelEvent::Text(
                        if summary { "summary" } else { "answer" }.into(),
                    )),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: Some(Usage {
                            input_tokens: 24,
                            output_tokens: if summary { self.output_tokens } else { 3 },
                        }),
                    }),
                ])))
            }

            async fn record_usage_with_metadata(
                &self,
                id: Uuid,
                usage: &UsageReport,
                metadata: &ModelMetadata,
            ) -> Result<()> {
                if metadata.provider_request_id.as_deref() == Some("retried summary")
                    && self.measured_settlements.fetch_add(1, Ordering::SeqCst) == 0
                {
                    self.summary_entered.notify_one();
                    std::future::pending::<()>().await;
                }
                self.settled.lock().unwrap().push((
                    id,
                    usage.clone(),
                    metadata.provider_request_id.clone(),
                ));
                Ok(())
            }
        }

        for output_tokens in [16, 17] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            seed_compaction_history(&mut Session::open(&path).unwrap(), false);
            let run_id = Uuid::new_v4();
            let model = Arc::new(RetriedSummary {
                attempt: AtomicUsize::new(0),
                output_tokens,
                measured_settlements: AtomicUsize::new(0),
                summary_entered: tokio::sync::Notify::new(),
                settled: Mutex::default(),
            });
            let reopen = || {
                SessionBuilder::new(model.clone(), "fixture")
                    .system_prompt("base prompt")
                    .limits(crate::Limits {
                        output_tokens_per_run: 96,
                        ..compaction_limits()
                    })
                    .open(&path)
                    .unwrap()
            };
            let mut sdk = reopen();
            sdk.controls()
                .set_retry_settings(RetrySettings {
                    enabled: true,
                    max_retries: 1,
                    base_delay_ms: 0,
                    max_agent_delay_ms: 0,
                })
                .unwrap();
            let mut events = sdk.subscribe_compaction();
            {
                let mut observe = |_: Notification<'_>| {};
                let run = sdk.run(Some("new question".into()), run_id, &mut observe);
                tokio::pin!(run);
                tokio::select! {
                    _ = model.summary_entered.notified() => {}
                    result = &mut run => panic!("run completed before summary settlement: {result:?}"),
                }
            }
            let updates: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
            let updates: Vec<_> = updates.iter().map(Arc::as_ref).collect();
            assert!(matches!(
                updates.as_slice(),
                [
                    CompactionEvent::Started {
                        reason: CompactionTrigger::Threshold
                    },
                    CompactionEvent::RetryScheduled { attempt: 1, .. },
                    CompactionEvent::RetryAttemptStarted { .. },
                    CompactionEvent::RetryFinished { .. },
                    CompactionEvent::Ended {
                        aborted: true,
                        result: None,
                        ..
                    },
                ]
            ));
            drop(sdk);

            let mut sdk = reopen();
            let (first, second) = {
                let journal = sdk.journal().unwrap();
                assert_eq!(journal.pending_before_agent_start_run(), Some(run_id));
                let attempts: Vec<_> = journal
                    .records()
                    .iter()
                    .filter_map(|record| match record.event {
                        Event::ModelRequested {
                            request_id: Some(id),
                            max_output_tokens,
                            ..
                        } if record.run_id == Some(run_id) => Some((id, max_output_tokens)),
                        _ => None,
                    })
                    .collect();
                assert_eq!(attempts.len(), 2);
                assert_eq!((attempts[0].1, attempts[1].1), (32, 16));
                assert!(matches!(&journal.records().last().unwrap().event,
                    Event::ModelFinished { request_id, failure: None, .. } if *request_id == attempts[1].0));
                (attempts[0].0, attempts[1].0)
            };
            assert_eq!(
                *model.settled.lock().unwrap(),
                [(first, UsageReport::Unconfirmed, None)]
            );

            let mut events = sdk.subscribe_compaction();
            let result = sdk.resume().await;
            let settled = model.settled.lock().unwrap();
            let expected = (
                second,
                UsageReport::Measured {
                    usage: Usage {
                        input_tokens: 24,
                        output_tokens,
                    },
                },
                Some("retried summary".into()),
            );
            assert_eq!(settled.get(1), Some(&expected));
            assert_eq!(settled.iter().filter(|entry| entry.0 == first).count(), 1);
            assert_eq!(settled.iter().filter(|entry| entry.0 == second).count(), 1);
            assert_eq!(model.attempt.load(Ordering::SeqCst), 2);
            assert!(matches!(
                events.try_recv(),
                Err(tokio::sync::broadcast::error::TryRecvError::Empty)
            ));
            if output_tokens > 16 {
                assert!(matches!(result, Err(Error::Budget)), "{result:?}");
                assert_eq!(settled.len(), 2);
            } else {
                assert_eq!(result.unwrap(), "answer");
                assert_eq!(settled.len(), 3);
                assert_eq!(settled[2].2.as_deref(), Some("turn"));
            }
        }
    }

    #[tokio::test]
    async fn before_agent_start_resume_settles_then_enforces_the_recorded_summary_allowance() {
        for output_tokens in [8, 9] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let run_id = Uuid::new_v4();
            let summary_id = Uuid::new_v4();
            {
                let mut journal = Session::open(&path).unwrap();
                seed_interrupted_summary(&mut journal, run_id, summary_id, 8);
                journal
                    .append(Event::ModelFinished {
                        request_id: summary_id,
                        metadata: Default::default(),
                        usage: crate::UsageReport::Measured {
                            usage: crate::Usage {
                                input_tokens: 24,
                                output_tokens,
                            },
                        },
                        failure: None,
                        partial: String::new(),
                        reply: None,
                    })
                    .unwrap();
            }
            let trace = Arc::new(CompactionTrace(
                Mutex::default(),
                SummaryOutcome::RecoveredSummary {
                    id: summary_id,
                    output_tokens,
                },
            ));
            let mut sdk = compaction_builder(&trace)
                .extension(trace.clone())
                .unwrap()
                .open(path)
                .unwrap();
            assert_eq!(
                sdk.journal().unwrap().pending_before_agent_start_run(),
                Some(run_id)
            );
            let result = sdk.resume().await;
            let journal = sdk.journal().unwrap();
            assert_eq!(journal.pending_before_agent_start_run(), None);
            let seen = trace.0.lock().unwrap();
            if output_tokens > 8 {
                assert!(matches!(result, Err(Error::Budget)), "{result:?}");
                assert_eq!(*seen, ["settle measured summary"]);
                assert!(matches!(
                    journal.records().last().unwrap().event,
                    Event::Run {
                        state: RunState::Failed,
                        ..
                    }
                ));
            } else {
                assert_eq!(result.unwrap(), "answer");
                assert_eq!(
                    *seen,
                    [
                        "settle measured summary",
                        "before_agent_start",
                        "turn request"
                    ]
                );
            }
        }
    }

    #[tokio::test]
    async fn before_agent_start_edits_named_sections_in_order_and_only_for_the_run() {
        struct EditSections {
            id: &'static str,
            observations: Arc<Mutex<Vec<(String, BeforeAgentStartPromptOptions)>>>,
        }

        #[async_trait::async_trait]
        impl Extension for EditSections {
            fn id(&self) -> &str {
                self.id
            }

            fn handles_before_agent_start(&self) -> bool {
                true
            }

            async fn before_agent_start_with_prompt_options(
                &self,
                event: &BeforeAgentStartEvent,
                options: &BeforeAgentStartPromptOptions,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<BeforeAgentStartPromptResult> {
                if !matches!(&event.trigger, AgentStartTrigger::User { prompt, .. } if prompt == "edit")
                {
                    return Ok(Default::default());
                }
                self.observations
                    .lock()
                    .unwrap()
                    .push((event.system_prompt.clone(), options.clone()));
                let sections = match self.id {
                    "first" => {
                        serde_json::json!({"rules":"first rules","retired":null,"cwd":"first cwd","z-added":"Z"})
                    }
                    "invalid" => serde_json::json!({"never_added":"ignored","preamble":"invalid"}),
                    "last" => serde_json::json!({"rules":"final rules","cwd":"","a_added":"A"}),
                    _ => unreachable!(),
                };
                Ok(BeforeAgentStartPromptResult {
                    system_prompt_options: crate::BeforeAgentStartPromptChanges {
                        sections: serde_json::from_value(sections).unwrap(),
                    },
                    ..Default::default()
                })
            }
        }

        let requests = Arc::new(Mutex::new(Vec::new()));
        let observations = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::default();
        let prompt = registry.compose_system_prompt(
            "host prompt".into(),
            vec![
                ("rules".into(), "host rules".into()),
                ("retired".into(), "remove this".into()),
                ("cwd".into(), "work".into()),
            ],
        );
        for id in ["first", "invalid", "last"] {
            registry
                .register(Arc::new(EditSections {
                    id,
                    observations: observations.clone(),
                }))
                .unwrap();
        }
        let model = Capture(requests.clone());
        let agent = Agent {
            model: &model,
            model_name: "fixture",
            registry: &registry,
            system_prompt: &prompt,
            limits: crate::Limits::default(),
        };
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        let mut errors = Vec::new();
        for input in ["edit", "next"] {
            let (_sender, mut followups) = mpsc::channel::<String>(1);
            agent
                .run(
                    &mut session,
                    Some(input.into()),
                    &mut followups,
                    &CancellationToken::new(),
                    &mut |notification| {
                        if let Notification::ExtensionLifecycleError {
                            extension, message, ..
                        } = notification
                        {
                            errors.push((extension.to_owned(), message.to_owned()));
                        }
                    },
                )
                .await
                .unwrap();
        }
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].0, "invalid");
        assert!(errors[0].1.contains("preamble"));
        let observations = observations.lock().unwrap();
        assert_eq!(observations.len(), 3);
        assert_eq!(observations[0].0, prompt);
        let (last_prompt, options) = &observations[2];
        let sections = &options.sections;
        assert_eq!(
            sections.keys().map(String::as_str).collect::<Vec<_>>(),
            ["rules", "cwd", "z-added"]
        );
        assert_eq!(sections["rules"], "first rules");
        assert_eq!(sections["cwd"], "first cwd");
        assert!(last_prompt.contains("<z-added>\nZ\n</z-added>"));
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests[0][0],
            Message::System {
                content: "host prompt\n\n<rules>\nfinal rules\n</rules>\n\n<cwd>\nwork\n</cwd>\n\n<z-added>\nZ\n</z-added>\n\n<a_added>\nA\n</a_added>".into(),
            }
        );
        assert_eq!(requests[1][0], Message::System { content: prompt });
    }

    struct Identified(Capture, bool);

    #[async_trait::async_trait]
    impl Model for Identified {
        fn system_prompt_identity(&self, model: &str) -> Option<crate::SystemPromptIdentity> {
            Some(crate::SystemPromptIdentity {
                name: if model == "selected" {
                    model
                } else {
                    "Name </model> & more"
                }
                .into(),
                provider: "provider<&".into(),
            })
        }

        fn supports_mid_conversation_system_messages(&self, _: &str) -> bool {
            self.1
        }

        async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
            self.0.stream(request).await
        }
    }

    #[tokio::test]
    async fn native_model_prompt_leaves_opaque_sdk_system_prompt_verbatim() {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let host_prompt = "host instructions\n\n<model>host text</model>";
        let mut session = SessionBuilder::new(
            Arc::new(Identified(Capture(captured.clone()), false)),
            "fixture",
        )
        .system_prompt(host_prompt)
        .in_memory()
        .unwrap();
        session.prompt("question").await.unwrap();

        assert_eq!(
            captured.lock().unwrap()[0][0],
            Message::System {
                content: host_prompt.into(),
            }
        );
    }

    fn tools_only_import() -> Session {
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        session
            .append(Event::SystemCheckpoint {
                content: String::new(),
                sections: Vec::new(),
                tools_added: vec![crate::ToolSpec {
                    name: "read".into(),
                    description: "Read a file".into(),
                    parameters: serde_json::json!({"type": "object"}),
                }],
                tools_removed: Vec::new(),
            })
            .unwrap();
        session
    }

    #[tokio::test]
    async fn native_model_prompt_distinguishes_append_and_replacement_on_empty_import() {
        const TEXT: &str = "\n\nGuide the next request.\n ";

        struct EmptySystemEdit {
            append: bool,
        }

        #[async_trait::async_trait]
        impl Extension for EmptySystemEdit {
            fn id(&self) -> &str {
                "empty-system-edit"
            }

            async fn before_request(
                &self,
                request: &mut crate::ContextRequest<'_>,
                _: crate::RequestPurpose,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<crate::ContextChange> {
                if self.append {
                    assert!(request.append_system_content(TEXT));
                } else {
                    *request.system_content_mut().unwrap() = TEXT.to_owned();
                }
                Ok(crate::ContextChange::Changed)
            }
        }

        for append in [true, false] {
            let captured = Arc::new(Mutex::new(Vec::new()));
            let model = Identified(Capture(captured.clone()), false);
            let mut registry = Registry::default();
            let prompt = registry.compose_system_prompt("native fallback".into(), Vec::new());
            registry
                .register(Arc::new(EmptySystemEdit { append }))
                .unwrap();
            let agent = Agent {
                model: &model,
                model_name: "selected",
                registry: &registry,
                system_prompt: &prompt,
                limits: crate::Limits::default(),
            };
            let mut session = tools_only_import();
            let (_sender, mut followups) = mpsc::channel::<String>(1);
            agent
                .run(
                    &mut session,
                    Some("question".into()),
                    &mut followups,
                    &CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
            let expected = if append {
                format!(
                    "<model>\nYou are powered by the model selected (provider: provider&lt;&amp;).\n</model>{TEXT}"
                )
            } else {
                TEXT.to_owned()
            };
            let requests = captured.lock().unwrap();
            assert_eq!(
                crate::journal::system_messages(&requests[0]).collect::<Vec<_>>(),
                [expected]
            );
            assert_eq!(
                crate::journal::model_prompt_checkpoints(&session.branch()).count(),
                usize::from(append)
            );
        }
    }

    #[tokio::test]
    async fn native_model_prompt_replays_late_append_on_empty_import() {
        const GUIDANCE: &str = "\n\nLate guidance.\n ";
        const PRUNED: &str = "Earlier user note to prune.";
        const REPLACEMENT: &str = "Replacement instructions.";
        const MODEL: &str = "<model>\nYou are powered by the model selected (provider: provider&lt;&amp;).\n</model>";

        struct LateSystemEdit;

        #[async_trait::async_trait]
        impl Extension for LateSystemEdit {
            fn id(&self) -> &str {
                "late-system-edit"
            }

            fn handles_context_with_system(&self) -> bool {
                true
            }

            async fn context_with_system(
                &self,
                messages: &mut crate::ContextMessages<'_>,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<crate::ContextChange> {
                let input = messages.iter().rev().find_map(|message| match message {
                    Message::User { content } => Some(content.as_str()),
                    _ => None,
                });
                match input {
                    Some("append") => {
                        messages.retain(|message| {
                            !matches!(message, Message::User { content } if content == PRUNED)
                        });
                        assert!(messages.append_system_content(GUIDANCE));
                    }
                    Some("replace") => {
                        *messages.system_content_mut().unwrap() = REPLACEMENT.to_owned();
                        assert!(messages.append_system_content(GUIDANCE));
                    }
                    _ => return Ok(crate::ContextChange::Unchanged),
                }
                Ok(crate::ContextChange::Changed)
            }
        }

        let update = format!("Updated system prompt section \"model\":\n\n{MODEL}");
        for inline in [false, true] {
            let captured = Arc::new(Mutex::new(Vec::new()));
            let model = Identified(Capture(captured.clone()), inline);
            let mut registry = Registry::default();
            let prompt = registry.compose_system_prompt("native fallback".into(), Vec::new());
            registry.register(Arc::new(LateSystemEdit)).unwrap();
            let agent = Agent {
                model: &model,
                model_name: "selected",
                registry: &registry,
                system_prompt: &prompt,
                limits: crate::Limits::default(),
            };
            let mut session = tools_only_import();
            session
                .append(Event::User {
                    content: PRUNED.to_owned(),
                    input_id: None,
                })
                .unwrap();
            let (_sender, mut followups) = mpsc::channel::<String>(1);
            let cancel = CancellationToken::new();
            agent
                .run(
                    &mut session,
                    Some("append".to_owned()),
                    &mut followups,
                    &cancel,
                    &mut |_| {},
                )
                .await
                .unwrap();
            let mut reopened = Session::from_records(session.records().to_vec()).unwrap();
            assert_eq!(
                crate::journal::model_prompt_checkpoints(&reopened.branch())
                    .map(|(_, text)| text)
                    .collect::<Vec<_>>(),
                [MODEL]
            );
            agent
                .run(
                    &mut reopened,
                    Some("reopen".to_owned()),
                    &mut followups,
                    &cancel,
                    &mut |_| {},
                )
                .await
                .unwrap();

            let mut replaced = tools_only_import();
            agent
                .run(
                    &mut replaced,
                    Some("replace".to_owned()),
                    &mut followups,
                    &cancel,
                    &mut |_| {},
                )
                .await
                .unwrap();
            assert_eq!(
                crate::journal::model_prompt_checkpoints(&replaced.branch()).count(),
                0
            );

            let requests = captured.lock().unwrap();
            let systems = |index: usize| {
                crate::journal::system_messages(&requests[index]).collect::<Vec<_>>()
            };
            assert!(
                requests[0].iter().all(
                    |message| !matches!(message, Message::User { content } if content == PRUNED)
                )
            );
            let replacement = format!("{REPLACEMENT}{GUIDANCE}");
            if inline {
                assert_eq!(systems(0), [GUIDANCE, update.as_str()]);
                assert_eq!(systems(1), ["", update.as_str()]);
                let replay = &requests[1];
                assert!(matches!(&replay[1], Message::User { content } if content == PRUNED));
                assert!(matches!(&replay[2], Message::User { content } if content == "append"));
                assert!(matches!(&replay[3], Message::System { content } if content == &update));
                assert!(
                    matches!(replay.last(), Some(Message::User { content }) if content == "reopen")
                );
                assert_eq!(systems(2), [replacement.as_str(), update.as_str()]);
            } else {
                assert_eq!(systems(0), [format!("{MODEL}{GUIDANCE}")]);
                assert_eq!(systems(1), [MODEL]);
                assert_eq!(systems(2), [format!("{replacement}\n\n{update}")]);
            }
        }
    }

    #[tokio::test]
    async fn native_model_prompt_follows_request_rewrites_and_preserves_extension_overrides() {
        struct Rewrite;
        #[async_trait::async_trait]
        impl Extension for Rewrite {
            fn id(&self) -> &str {
                "rewrite"
            }

            fn handles_before_agent_start(&self) -> bool {
                true
            }

            async fn before_agent_start_with_prompt_options(
                &self,
                event: &BeforeAgentStartEvent,
                options: &BeforeAgentStartPromptOptions,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<BeforeAgentStartPromptResult> {
                assert_eq!(
                    options.sections["model"],
                    "You are powered by the model selected (provider: provider&lt;&amp;)."
                );
                let AgentStartTrigger::User { prompt, .. } = &event.trigger else {
                    unreachable!();
                };
                let mut result = BeforeAgentStartPromptResult::default();
                match prompt.as_str() {
                    "force" => result.result.system_prompt = Some("<model>verbatim</model>".into()),
                    "section" => {
                        result
                            .system_prompt_options
                            .sections
                            .insert("model".into(), Some("extension supplied identity".into()));
                    }
                    _ => {}
                }
                Ok(result)
            }

            async fn before_request(
                &self,
                request: &mut crate::ContextRequest<'_>,
                _: crate::RequestPurpose,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<crate::ContextChange> {
                const MCP_INSTRUCTIONS: &str =
                    "\n\nMCP server example: Use the configured repository.";
                match request.messages.last() {
                    Some(Message::User { content }) if content == "replace" => {
                        request
                            .messages
                            .retain(|message| !matches!(message, Message::System { .. }));
                        request.messages.insert(
                            0,
                            Message::System {
                                content: "explicit request prompt".into(),
                            },
                        );
                    }
                    _ => request
                        .system_content_mut()
                        .unwrap()
                        .push_str(MCP_INSTRUCTIONS),
                }
                request.model = if matches!(
                    request.messages.last(),
                    Some(Message::User { content }) if content == "switch"
                ) {
                    "new-id"
                } else {
                    "id<'"
                }
                .into();
                Ok(crate::ContextChange::Changed)
            }

            fn handles_context_with_system(&self) -> bool {
                true
            }

            async fn context_with_system(
                &self,
                messages: &mut crate::ContextMessages<'_>,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<crate::ContextChange> {
                if crate::journal::system_messages(messages)
                    .any(|content| content.contains("id: new-id"))
                {
                    messages
                        .system_content_mut()
                        .unwrap()
                        .push_str("\n\nLate guidance.");
                    return Ok(crate::ContextChange::Changed);
                }
                Ok(crate::ContextChange::Unchanged)
            }
        }

        let captured = Arc::new(Mutex::new(Vec::new()));
        let model = Identified(Capture(captured.clone()), false);
        let mut registry = Registry::default();
        let prompt = registry
            .compose_system_prompt("native".into(), vec![("cwd".into(), "/fixture".into())]);
        registry.register(Arc::new(Rewrite)).unwrap();
        let agent = Agent {
            model: &model,
            model_name: "selected",
            registry: &registry,
            system_prompt: &prompt,
            limits: crate::Limits::default(),
        };
        let mut session = Session::with_store(crate::MemoryStore::default()).unwrap();
        for input in [
            "rewrite", "section", "force", "rewrite", "switch", "replace",
        ] {
            let (_sender, mut followups) = mpsc::channel::<String>(1);
            agent
                .run(
                    &mut session,
                    Some(input.into()),
                    &mut followups,
                    &CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
        }
        let requests = captured.lock().unwrap();
        let leading_prompt = |index: usize| match &requests[index][0] {
            Message::System { content } => content.as_str(),
            _ => panic!("missing system prompt"),
        };
        let escaped = "native\n\n<model>\nYou are powered by the model Name &lt;/model&gt; &amp; more (id: id&lt;&apos;, provider: provider&lt;&amp;).\n</model>\n\n<cwd>\n/fixture\n</cwd>";
        let appended = format!("{escaped}\n\nMCP server example: Use the configured repository.");
        assert_eq!(leading_prompt(0), appended);
        assert!(leading_prompt(1).contains("<model>\nextension supplied identity\n</model>"));
        assert_eq!(leading_prompt(1).matches("<model>").count(), 1);
        assert_eq!(leading_prompt(2), "<model>verbatim</model>");
        assert_eq!(leading_prompt(3), appended);
        assert_eq!(
            leading_prompt(4),
            appended.replace("id&lt;&apos;", "new-id") + "\n\nLate guidance."
        );
        assert_eq!(crate::journal::system_messages(&requests[4]).count(), 1);
        assert_eq!(leading_prompt(5), "explicit request prompt");
        assert_eq!(crate::journal::system_messages(&requests[5]).count(), 1);
        let branch = session.branch();
        let checkpoints: Vec<_> = crate::journal::model_prompt_checkpoints(&branch)
            .map(|(_, text)| text)
            .collect();
        assert_eq!(checkpoints.len(), 2);
        assert!(checkpoints[1].contains("id: new-id"));
        assert!(!checkpoints[1].contains("guidance"));
    }

    #[tokio::test]
    async fn before_agent_start_resumes_structured_edits_with_the_imported_transcript() {
        struct TranscriptCapture(Capture);

        #[async_trait::async_trait]
        impl Model for TranscriptCapture {
            fn supports_mid_conversation_system_messages(&self, _: &str) -> bool {
                true
            }

            async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
                self.0.stream(request).await
            }
        }

        for mid_conversation in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let run_id = Uuid::new_v4();
            let mut journal = Session::open(&path).unwrap();
            journal
                .append(Event::SystemCheckpoint {
                    content: "imported base".into(),
                    sections: vec![("rules".into(), Some("<rules>\nold\n</rules>".into()))],
                    tools_added: vec![],
                    tools_removed: vec![],
                })
                .unwrap();
            journal
                .append(Event::User {
                    content: "earlier".into(),
                    input_id: None,
                })
                .unwrap();
            journal.set_run_id(Some(run_id));
            journal
                .append(Event::Run {
                    state: RunState::Running,
                    initial: (!mid_conversation).then(|| "question".into()),
                })
                .unwrap();
            if mid_conversation {
                journal
                    .append(Event::User {
                        content: "question".into(),
                        input_id: Some(run_id),
                    })
                    .unwrap();
            }
            journal
                .append(Event::SourceEntry {
                    format: PLAN_FORMAT.into(),
                    entry: serde_json::to_value(Plan {
                        system_prompt_sections: vec![(
                            "rules".into(),
                            Some("<rules>\nnew\n</rules>".into()),
                        )],
                        captures_next_turn: true,
                        ..Default::default()
                    })
                    .unwrap(),
                })
                .unwrap();
            drop(journal);
            let requests = Arc::new(Mutex::new(Vec::new()));
            let model: Arc<dyn Model> = if mid_conversation {
                Arc::new(TranscriptCapture(Capture(requests.clone())))
            } else {
                Arc::new(Capture(requests.clone()))
            };
            let observations = Arc::new(Mutex::new(Vec::new()));
            let mut sdk = SessionBuilder::new(model, "fixture")
                .extension(Arc::new(Hook {
                    id: "unexpected",
                    observations: observations.clone(),
                }))
                .unwrap()
                .open(&path)
                .unwrap();
            sdk.resume().await.unwrap();
            assert!(observations.lock().unwrap().is_empty());
            let requests = requests.lock().unwrap();
            let sections: Vec<_> = requests[0]
                .iter()
                .filter_map(|message| match message {
                    Message::System { content } => Some(content.as_str()),
                    _ => None,
                })
                .collect();
            if mid_conversation {
                assert_eq!(
                    sections,
                    [
                        "imported base\n\n<rules>\nold\n</rules>",
                        "Updated system prompt section \"rules\":\n\n<rules>\nnew\n</rules>",
                    ]
                );
                assert!(
                    matches!(&requests[0][1], Message::User { content } if content == "earlier")
                );
                assert!(matches!(&requests[0][2], Message::System { .. }));
            } else {
                assert_eq!(sections, ["imported base\n\n<rules>\nnew\n</rules>"]);
            }
            assert_eq!(user_texts(&requests[0]), ["earlier", "question"]);
        }
    }

    #[tokio::test]
    async fn before_agent_start_resumes_legacy_images_before_running_marker() {
        struct Legacy(Vec<Record>);
        impl crate::SessionStore for Legacy {
            fn load(&mut self) -> Result<Vec<Record>> {
                Ok(self.0.clone())
            }
            fn append(&mut self, record: &Record) -> Result<()> {
                self.0.push(record.clone());
                Ok(())
            }
        }
        let mut journal = Session::with_store(Legacy(Vec::new())).unwrap();
        journal.set_run_id(Some(Uuid::new_v4()));
        journal
            .append(Event::Run {
                state: RunState::Completed,
                initial: None,
            })
            .unwrap();
        let run_id = Uuid::new_v4();
        journal.set_run_id(Some(run_id));
        let images = vec![crate::ImageContent {
            data: "AA==".into(),
            mime_type: "image/png".into(),
        }];
        append_image_run(&mut journal, "legacy".into(), images.clone(), &mut |_| {}).unwrap();
        let (last, before_running) = journal.records().split_last().unwrap();
        assert!(matches!(
            last.event,
            Event::Run {
                state: RunState::Running,
                ..
            }
        ));
        assert_eq!(last.run_id, Some(run_id));
        let mut reopened = Session::with_store(Legacy(before_running.to_vec())).unwrap();
        assert_eq!(pending_run(&reopened), Some(run_id));
        assert!(reopened.current_messages().is_empty());

        let requests = Arc::new(Mutex::new(Vec::new()));
        let observations = Arc::new(Mutex::new(Vec::new()));
        let model = Capture(requests.clone());
        let mut registry = Registry::default();
        registry
            .register(Arc::new(Hook {
                id: "legacy-image-hook",
                observations: observations.clone(),
            }))
            .unwrap();
        let agent = Agent {
            registry: &registry,
            model: &model,
            model_name: "fixture",
            system_prompt: "host prompt",
            limits: crate::Limits::default(),
        };
        let (_sender, mut inputs) = mpsc::channel::<AgentInput>(1);
        agent
            .run_correlated(
                &mut reopened,
                run_id,
                None,
                &mut inputs,
                &CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();

        assert!(matches!(
            observations.lock().unwrap().as_slice(),
            [(_, BeforeAgentStartEvent { trigger: AgentStartTrigger::User { prompt, images: original }, .. })]
                if prompt == "legacy" && original == &images
        ));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0]
                .iter()
                .filter(
                    |message| matches!(message, Message::UserWithImages { content, images: saved }
                    if content == "legacy" && saved == &images)
                )
                .count(),
            1
        );
        assert_eq!(pending_run(&reopened), None);
    }

    #[tokio::test]
    async fn before_agent_start_resumes_image_prompt_interrupted_in_first_hook() {
        struct PausedHook {
            entered: tokio::sync::Notify,
            original: crate::ImageContent,
        }

        #[async_trait::async_trait]
        impl Extension for PausedHook {
            fn id(&self) -> &str {
                "paused-image-hook"
            }

            fn handles_before_agent_start(&self) -> bool {
                true
            }

            async fn before_agent_start(
                &self,
                event: &BeforeAgentStartEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<crate::BeforeAgentStartResult> {
                assert!(matches!(
                    &event.trigger,
                    AgentStartTrigger::User { prompt, images }
                        if prompt == "image question" && images.as_slice() == std::slice::from_ref(&self.original)
                ));
                self.entered.notify_one();
                std::future::pending().await
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let run_id = Uuid::new_v4();
        let original = crate::ImageContent {
            data: "AA==".into(),
            mime_type: "image/png".into(),
        };
        let hook = Arc::new(PausedHook {
            entered: tokio::sync::Notify::new(),
            original: original.clone(),
        });
        let requests = Arc::new(Mutex::new(Vec::new()));
        let model = Arc::new(Capture(requests.clone()));
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let agent = Agent {
            registry: &registry,
            model: model.as_ref(),
            model_name: "fixture",
            system_prompt: "host prompt",
            limits: crate::Limits::default(),
        };
        let mut journal = Session::open(&path).unwrap();
        let (_sender, mut followups) = mpsc::channel::<AgentInput>(1);
        let cancel = CancellationToken::new();
        let mut started = |_| panic!("run started before preflight completed");
        let mut observe = |_: crate::AgentEvent<'_>| {};
        let mut run = Box::pin(agent.run_correlated_with_start_and_images(
            &mut journal,
            run_id,
            Some("image question".into()),
            vec![original.clone()],
            &mut followups,
            &cancel,
            &mut started,
            &mut observe,
        ));
        tokio::select! {
            _ = hook.entered.notified() => {}
            result = &mut run => panic!("run finished before the hook paused: {result:?}"),
        }
        // Drop the pending future without cancellation or a terminal run record.
        drop(run);
        drop(journal);
        assert!(requests.lock().unwrap().is_empty());

        let observations = Arc::new(Mutex::new(Vec::new()));
        let mut sdk = SessionBuilder::new(model, "fixture")
            .extension(Arc::new(Hook {
                id: "resumed-image-hook",
                observations: observations.clone(),
            }))
            .unwrap()
            .open(&path)
            .unwrap();
        {
            let journal = sdk.journal().unwrap();
            assert_eq!(journal.pending_before_agent_start_run(), Some(run_id));
            assert!(journal.current_messages().is_empty());
            assert!(interrupted_compaction(&journal.branch(), run_id).is_none());
            assert!(plan(&journal, run_id).unwrap().is_none());
        }
        crate::with_user_image_preparer(
            |text, mut images, delivery| async move {
                assert!(matches!(delivery, crate::UserImagePreparation::Initial(_)));
                assert_eq!(images.len(), 1);
                images[0].data = "AQ==".into();
                Ok((format!("{text} (prepared)"), images))
            },
            sdk.resume(),
        )
        .await
        .unwrap();

        assert!(matches!(
            observations.lock().unwrap().as_slice(),
            [(_, BeforeAgentStartEvent { trigger: AgentStartTrigger::User { prompt, images }, .. })]
                if prompt == "image question" && images.as_slice() == std::slice::from_ref(&original)
        ));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let prepared = crate::ImageContent {
            data: "AQ==".into(),
            ..original
        };
        let input: Vec<_> = requests[0]
            .iter()
            .filter_map(|message| match message {
                Message::UserWithImages { content, images } => {
                    Some((content.as_str(), images.as_slice()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            input,
            [("image question (prepared)", std::slice::from_ref(&prepared))]
        );

        let journal = sdk.journal().unwrap();
        assert_eq!(journal.pending_before_agent_start_run(), None);
        let committed: Vec<_> = journal
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                Event::UserWithImages {
                    content,
                    images,
                    input_id: Some(id),
                } if *id == run_id => Some((content.as_str(), images.as_slice())),
                Event::User {
                    content,
                    input_id: Some(id),
                } if *id == run_id => Some((content.as_str(), &[][..])),
                _ => None,
            })
            .collect();
        assert_eq!(committed, input);
    }

    struct InputUsage(Option<&'static str>);

    #[async_trait::async_trait]
    impl Extension for InputUsage {
        fn id(&self) -> &str {
            "image-input-usage"
        }

        fn handles_input(&self) -> bool {
            true
        }

        async fn input_with_host(
            &self,
            event: &crate::InputEvent,
            _: Option<&ExtensionState>,
            host: Arc<dyn crate::ToolHost>,
        ) -> ExtensionResult<crate::InputAction> {
            assert_eq!(event.source, crate::InputSource::Extension);
            assert_eq!(event.images.len(), 1);
            host.append_usage(
                serde_json::from_value(serde_json::json!({
                    "kind": "classifier",
                    "provider": "fixture",
                    "model": "input-check",
                    "note": &event.text,
                    "usage": {
                        "input": 2, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 2,
                        "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0}
                    }
                }))
                .unwrap(),
            )
            .await
            .unwrap();
            Ok(match self.0 {
                Some(text) => crate::InputAction::Transform {
                    text: text.into(),
                    images: None,
                },
                None => crate::InputAction::Continue,
            })
        }
    }

    #[tokio::test]
    async fn migration_failure_preserves_admitted_images_and_completed_preflight() {
        use std::sync::atomic::AtomicUsize;

        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum AbortOrder {
            None,
            BeforeFailure,
            AfterFailure,
        }

        struct Migration {
            attempts: AtomicUsize,
            continued: AtomicBool,
            retry_succeeds: bool,
            abort_order: AbortOrder,
            cancel: CancellationToken,
            custom_hook_calls: AtomicUsize,
        }

        fn delivered_inputs(session: &Session, run_id: Uuid) -> Vec<&str> {
            session
                .records()
                .iter()
                .filter(|record| record.run_id == Some(run_id))
                .filter_map(|record| match &record.event {
                    Event::UserWithImages { content, .. } => Some(content.as_str()),
                    Event::CustomMessageDelivered { message, .. } => match &message.content {
                        crate::ContextContent::Text(text) => Some(text.as_str()),
                        _ => None,
                    },
                    _ => None,
                })
                .collect()
        }

        #[async_trait::async_trait]
        impl Extension for Migration {
            fn id(&self) -> &str {
                "migration"
            }

            fn migrate(
                &self,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<ExtensionState>> {
                if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 || !self.retry_succeeds {
                    if self.abort_order == AbortOrder::BeforeFailure {
                        self.cancel.cancel();
                    }
                    return Err("migration failed".into());
                }
                Ok(None)
            }

            fn handles_before_agent_start(&self) -> bool {
                true
            }

            async fn before_agent_start(
                &self,
                _: &BeforeAgentStartEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<crate::BeforeAgentStartResult> {
                Ok(crate::BeforeAgentStartResult {
                    message: Some(message("startup supplement")),
                    ..Default::default()
                })
            }

            fn handles_custom_message_lifecycle(&self) -> bool {
                self.abort_order != AbortOrder::None
            }

            async fn custom_message_lifecycle(
                &self,
                event: &crate::CustomMessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<CustomMessage>> {
                self.custom_hook_calls.fetch_add(1, Ordering::SeqCst);
                if self.abort_order == AbortOrder::AfterFailure
                    && let crate::CustomMessageLifecycleEvent::End { message } = event
                    && matches!(&message.content, crate::ContextContent::Text(text) if text == "startup supplement")
                {
                    // The queued supplement was already committed. Abort during
                    // delivery of the saved hook message and discard this edit.
                    self.cancel.cancel();
                    let mut edited = message.clone();
                    edited.content = crate::ContextContent::Text("edit after abort".into());
                    return Ok(Some(edited));
                }
                Ok(None)
            }

            fn handles_agent_before_settle(&self) -> bool {
                true
            }

            async fn agent_before_settle(
                &self,
                _: &crate::AgentBeforeSettle,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<crate::BoundaryDecision> {
                Ok(crate::BoundaryDecision {
                    should_continue: Some(!self.continued.swap(true, Ordering::SeqCst)),
                    ..Default::default()
                })
            }
        }

        for (compact, retry_succeeds, direct, abort_order) in [
            (false, true, false, AbortOrder::None),
            (false, false, false, AbortOrder::None),
            (true, false, false, AbortOrder::None),
            (false, true, true, AbortOrder::None),
            (false, false, true, AbortOrder::None),
            (false, false, false, AbortOrder::BeforeFailure),
            (false, false, true, AbortOrder::BeforeFailure),
            (false, false, false, AbortOrder::AfterFailure),
            (false, false, true, AbortOrder::AfterFailure),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Session::open(&path).unwrap();
            if compact {
                seed_compaction_history(&mut journal, false);
            }
            let next_turn = Uuid::new_v4();
            crate::agent::queue_custom_message(
                &mut journal,
                crate::QueuedCustomMessage {
                    id: next_turn,
                    delivery: CustomMessageDelivery::NextTurn,
                    message: message("queued supplement"),
                },
                &mut |_| {},
            )
            .unwrap();

            let cancel = CancellationToken::new();
            let migration = Arc::new(Migration {
                attempts: AtomicUsize::new(0),
                continued: AtomicBool::new(false),
                retry_succeeds,
                abort_order,
                cancel: cancel.clone(),
                custom_hook_calls: AtomicUsize::new(0),
            });
            let mut registry = Registry::default();
            registry.register(migration.clone()).unwrap();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let model = Capture(requests.clone());
            let agent = Agent {
                registry: &registry,
                model: &model,
                model_name: "fixture",
                system_prompt: "base prompt",
                limits: compaction_limits(),
            };
            let run_id = Uuid::new_v4();
            let (_sender, mut inputs) = mpsc::channel::<AgentInput>(1);
            let mut committed_count = 0;
            let mut observe = |event: crate::AgentEvent<'_>| {
                if let crate::AgentEvent::Notification(Notification::Committed(record)) = event
                    && matches!(&record.event, Event::UserWithImages { input_id, .. } if *input_id == Some(run_id))
                {
                    committed_count += 1;
                }
            };
            let text = "admitted image".to_owned();
            let images = vec![crate::ImageContent {
                data: "AA==".into(),
                mime_type: "image/png".into(),
            }];
            let result = crate::with_user_image_preparer(
                |text, mut images, _| async move {
                    assert_eq!(images[0].data, "AA==");
                    images[0].data = "AQ==".into();
                    Ok((format!("{text} prepared"), images))
                },
                async {
                    if direct {
                        Box::pin(agent.run_correlated_with_prompt_start(
                            &mut journal,
                            run_id,
                            Some((text, images)),
                            &mut inputs,
                            &cancel,
                            &mut |_| Ok(()),
                            &mut observe,
                        ))
                        .await
                    } else {
                        Box::pin(agent.run_correlated_with_start_and_images(
                            &mut journal,
                            run_id,
                            Some(text),
                            images,
                            &mut inputs,
                            &cancel,
                            &mut |_| assert!(!compact, "compaction failure started a turn"),
                            &mut observe,
                        ))
                        .await
                    }
                },
            )
            .await;
            if retry_succeeds {
                result.unwrap();
            } else {
                assert!(
                    matches!(result, Err(Error::Extension { ref message, .. })
                    if message == "migration failed"),
                    "{result:?}"
                );
            }
            assert_eq!(committed_count, 1);
            assert_eq!(
                migration.attempts.load(Ordering::SeqCst),
                if compact || abort_order != AbortOrder::None {
                    1
                } else {
                    2
                }
            );
            let initial_request_count = usize::from(retry_succeeds);
            assert_eq!(requests.lock().unwrap().len(), initial_request_count);
            let expected_image_text = if direct {
                "admitted image"
            } else {
                "admitted image prepared"
            };
            if abort_order != AbortOrder::None {
                assert!(cancel.is_cancelled(), "{abort_order:?}");
                assert!(!migration.continued.load(Ordering::SeqCst));
                assert_eq!(
                    migration.custom_hook_calls.load(Ordering::SeqCst),
                    if abort_order == AbortOrder::BeforeFailure {
                        0
                    } else {
                        4
                    },
                    "{abort_order:?}"
                );
                let expected = [
                    expected_image_text,
                    "queued supplement",
                    "startup supplement",
                ];
                assert_eq!(
                    delivered_inputs(&journal, run_id),
                    expected,
                    "{abort_order:?}"
                );

                if abort_order == AbortOrder::AfterFailure {
                    // Reopen an interrupted checkpoint before the second
                    // supplement reached the journal, then fail migration again.
                    let delivered = journal
                        .records()
                        .iter()
                        .position(|record| {
                            matches!(record.event, Event::CustomMessageDelivered { id, .. } if id == next_turn)
                        })
                        .unwrap();
                    let mut interrupted =
                        Session::from_records(journal.records()[..=delivered].to_vec()).unwrap();
                    assert_eq!(interrupted.pending_before_agent_start_run(), Some(run_id));
                    let resume_cancel = CancellationToken::new();
                    let mut registry = Registry::default();
                    registry
                        .register(Arc::new(Migration {
                            attempts: AtomicUsize::new(0),
                            continued: AtomicBool::new(true),
                            retry_succeeds: false,
                            abort_order: AbortOrder::BeforeFailure,
                            cancel: resume_cancel.clone(),
                            custom_hook_calls: AtomicUsize::new(0),
                        }))
                        .unwrap();
                    let resume = Agent {
                        registry: &registry,
                        limits: agent.limits.clone(),
                        ..agent
                    };
                    let resumed = Box::pin(resume.run_correlated_with_prompt_start(
                        &mut interrupted,
                        run_id,
                        None,
                        &mut inputs,
                        &resume_cancel,
                        &mut |_| Ok(()),
                        &mut |_| {},
                    ))
                    .await;
                    assert!(
                        matches!(resumed, Err(Error::Extension { .. })),
                        "{resumed:?}"
                    );
                    assert_eq!(delivered_inputs(&interrupted, run_id), expected);
                    assert_eq!(interrupted.pending_before_agent_start_run(), None);
                    assert!(requests.lock().unwrap().is_empty());
                }
            }
            drop(journal);

            let mut reopened = Session::open(&path).unwrap();
            assert_eq!(reopened.pending_before_agent_start_run(), None);
            assert_eq!(
                reopened.queued_custom_messages().len(),
                usize::from(compact)
            );
            reopened.auto_compaction_control().set_enabled(false);
            let registry = Registry::default();
            let agent = Agent {
                registry: &registry,
                ..agent
            };
            Box::pin(agent.run(
                &mut reopened,
                Some("next request".into()),
                &mut mpsc::channel::<String>(1).1,
                &CancellationToken::new(),
                &mut |_| {},
            ))
            .await
            .unwrap();

            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), initial_request_count + 1);
            for request in requests.iter() {
                let mut retained = request.iter().filter_map(|message| match message {
                    Message::UserWithImages { content, images } => {
                        assert_eq!(images.len(), 1);
                        assert_eq!(images[0].data, if direct { "AA==" } else { "AQ==" });
                        Some(content.as_str())
                    }
                    Message::User { content }
                        if matches!(
                            content.as_str(),
                            "queued supplement" | "startup supplement" | "next request"
                        ) =>
                    {
                        Some(content.as_str())
                    }
                    _ => None,
                });
                assert_eq!(retained.next(), Some(expected_image_text));
                if compact {
                    assert_eq!(
                        retained.collect::<Vec<_>>(),
                        ["next request", "queued supplement"]
                    );
                } else {
                    assert_eq!(retained.next(), Some("queued supplement"));
                    assert_eq!(retained.next(), Some("startup supplement"));
                    assert!(retained.all(|text| text == "next request"));
                }
            }
        }
    }

    #[tokio::test]
    async fn prestart_compaction_cancellation_keeps_the_accepted_image_input() {
        for (summary, abort_at_request) in [
            (SummaryOutcome::Success, true),
            (SummaryOutcome::StreamCancelled, false),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Session::open(&path).unwrap();
            seed_compaction_history(&mut journal, false);
            let run_id = Uuid::new_v4();
            let original = crate::ImageContent {
                data: "AA==".into(),
                mime_type: "image/png".into(),
            };
            let prepared = crate::ImageContent {
                data: "AQ==".into(),
                ..original.clone()
            };
            let trace = Arc::new(CompactionTrace(Mutex::default(), summary));
            let mut registry = Registry::default();
            registry.register(trace.clone()).unwrap();
            registry
                .register(Arc::new(InputUsage(Some("new question"))))
                .unwrap();
            let agent = Agent {
                registry: &registry,
                model: trace.as_ref(),
                model_name: "fixture",
                system_prompt: "base prompt",
                limits: compaction_limits(),
            };
            let cancel = CancellationToken::new();
            let mut notifications = Vec::new();
            let input = agent
                .prepare_extension_user_input_in_session(
                    &mut journal,
                    crate::InputEvent {
                        text: "original question".into(),
                        images: vec![original],
                        source: crate::InputSource::Extension,
                        streaming_behavior: None,
                    },
                    &cancel,
                    &mut |event| {
                        if let Notification::Committed(record) = event
                            && matches!(record.event, Event::UsageRecorded { .. })
                        {
                            notifications.push("input usage");
                        }
                    },
                )
                .await
                .unwrap()
                .unwrap();
            let (_sender, mut inputs) = mpsc::channel::<AgentInput>(1);
            let result = crate::with_user_image_preparer(
                {
                    let trace = trace.clone();
                    move |text, mut images, delivery| {
                        let trace = trace.clone();
                        async move {
                            assert!(matches!(delivery, crate::UserImagePreparation::Initial(_)));
                            assert_eq!(text, "new question");
                            assert_eq!(images[0].data, "AA==");
                            trace.0.lock().unwrap().push("prepare image");
                            images[0].data = "AQ==".into();
                            Ok((text, images))
                        }
                    }
                },
                agent.run_correlated_with_start_and_images(
                    &mut journal,
                    run_id,
                    Some(input.text),
                    input.images,
                    &mut inputs,
                    &cancel,
                    &mut |_| panic!("cancelled preflight started a turn"),
                    &mut |event| match event {
                        crate::AgentEvent::Notification(Notification::SummaryRequest) => {
                            if abort_at_request {
                                cancel.cancel();
                            }
                        }
                        crate::AgentEvent::AutoCompaction {
                            update: crate::AutoCompactionUpdate::Failed { aborted: true, .. },
                            ..
                        } => notifications.push("compaction aborted"),
                        crate::AgentEvent::Notification(Notification::Committed(record)) => {
                            match &record.event {
                                Event::ModelFinished {
                                    usage: crate::UsageReport::Unconfirmed,
                                    failure: Some(crate::ModelFailure::Cancelled),
                                    ..
                                } => notifications.push("summary finished"),
                                Event::UserWithImages { input_id, .. } => {
                                    assert_eq!(*input_id, Some(run_id));
                                    notifications.push("user");
                                }
                                Event::Run {
                                    state: RunState::Cancelled,
                                    ..
                                } => notifications.push("cancelled"),
                                _ => {}
                            }
                        }
                        crate::AgentEvent::Notification(Notification::RunEnded {
                            succeeded: false,
                            ..
                        }) => notifications.push("end"),
                        _ => {}
                    },
                ),
            )
            .await;
            assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
            let mut expected_trace = vec!["before compaction"];
            if !abort_at_request {
                expected_trace.push("summary request");
            }
            expected_trace.extend(["settle unconfirmed summary", "prepare image"]);
            assert_eq!(*trace.0.lock().unwrap(), expected_trace);
            assert_eq!(
                notifications,
                [
                    "input usage",
                    "summary finished",
                    "compaction aborted",
                    "user",
                    "cancelled",
                    "end",
                ]
            );
            drop(journal);

            let reopened = Session::open(&path).unwrap();
            assert_eq!(reopened.pending_before_agent_start_run(), None);
            assert!(crate::agent::resumable_compaction_run(&reopened).is_none());
            let notes: Vec<_> = reopened
                .records()
                .iter()
                .filter_map(|entry| match &entry.event {
                    Event::UsageRecorded { record } => record.note.as_deref(),
                    _ => None,
                })
                .collect();
            assert_eq!(notes, ["original question"]);
            assert!(matches!(
                reopened.records().last().unwrap().event,
                Event::Run {
                    state: RunState::Cancelled,
                    ..
                }
            ));
            assert!(matches!(
                reopened.current_messages().last(),
                Some(Message::UserWithImages { content, images })
                    if content == "new question" && images.as_slice() == std::slice::from_ref(&prepared)
            ));
        }
    }

    #[tokio::test]
    async fn aborting_prior_turn_end_recovery_keeps_the_accepted_image_input() {
        struct AbortRecoveredTurnEnd {
            previous: Uuid,
            cancel: CancellationToken,
            control: crate::LiveModelControl,
            selection: Arc<crate::LiveModelSelection>,
        }

        #[async_trait::async_trait]
        impl Extension for AbortRecoveredTurnEnd {
            fn id(&self) -> &str {
                "abort-recovered-turn-end"
            }

            fn handles_lifecycle(&self) -> bool {
                true
            }

            async fn lifecycle(
                &self,
                event: &crate::LifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<()> {
                if let crate::LifecycleEvent::TurnEnd { run_id, .. } = event
                    && *run_id == self.previous
                    && !self.cancel.is_cancelled()
                {
                    self.control.select(self.selection.clone());
                    self.cancel.cancel();
                    std::future::pending::<()>().await;
                }
                Ok(())
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let previous = Uuid::new_v4();
        let assistant_record = {
            let mut journal = Session::open(&path).unwrap();
            journal.set_run_id(Some(previous));
            journal
                .append(Event::Run {
                    state: RunState::Running,
                    initial: Some("old question".into()),
                })
                .unwrap();
            journal
                .append(Event::User {
                    content: "old question".into(),
                    input_id: Some(previous),
                })
                .unwrap();
            journal
                .append(Event::Assistant {
                    content: "old answer".into(),
                    invocations: vec![],
                    request_id: None,
                    usage: None,
                })
                .unwrap()
                .id
        };
        let mut journal = Session::open(&path).unwrap();
        let run_id = Uuid::new_v4();
        let cancel = CancellationToken::new();
        let control = crate::LiveModelControl::default();
        journal.set_live_model_control(control.clone());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let model = Arc::new(Capture(requests.clone()));
        let recovery_hook = Arc::new(AbortRecoveredTurnEnd {
            previous,
            cancel: cancel.clone(),
            control,
            selection: Arc::new(crate::LiveModelSelection {
                adapter: model.clone(),
                provider: None,
                request_provider: "fixture".into(),
                model: "selected-fixture".into(),
                thinking: None,
                limits: crate::Limits::default(),
            }),
        });
        let observations = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::default();
        registry.register(recovery_hook.clone()).unwrap();
        registry
            .register(Arc::new(Hook {
                id: "image-preflight",
                observations: observations.clone(),
            }))
            .unwrap();
        registry
            .register(Arc::new(InputUsage(Some("new question"))))
            .unwrap();
        let agent = Agent {
            registry: &registry,
            model: model.as_ref(),
            model_name: "fixture",
            system_prompt: "host prompt",
            limits: crate::Limits::default(),
        };
        let mut notifications = Vec::new();
        let mut observe = |event: Notification<'_>| match event {
            Notification::RunStarted { run_id: id } if id == run_id => notifications.push("start"),
            Notification::Committed(record) => match &record.event {
                Event::UsageRecorded { .. } => notifications.push("usage"),
                Event::ModelSelected { model, .. } if model == "selected-fixture" => {
                    notifications.push("model selected");
                }
                Event::UserWithImages { input_id, .. } => {
                    assert_eq!(*input_id, Some(run_id));
                    notifications.push("user");
                }
                Event::TurnEndCallbacksCompleted { .. } | Event::ModelRequested { .. } => {
                    panic!("cancelled preflight advanced the turn");
                }
                Event::Run {
                    state: RunState::Cancelled,
                    ..
                } => notifications.push("cancelled"),
                _ => {}
            },
            Notification::RunEnded {
                run_id: id,
                succeeded: false,
                ..
            } if id == run_id => notifications.push("end"),
            _ => {}
        };
        let input = agent
            .prepare_extension_user_input_in_session(
                &mut journal,
                crate::InputEvent {
                    text: "original question".into(),
                    images: vec![crate::ImageContent {
                        data: "AA==".into(),
                        mime_type: "image/png".into(),
                    }],
                    source: crate::InputSource::Extension,
                    streaming_behavior: None,
                },
                &cancel,
                &mut observe,
            )
            .await
            .unwrap()
            .unwrap();
        let (_sender, mut inputs) = mpsc::channel::<AgentInput>(1);
        let result = crate::with_user_image_preparer(
            |text, mut images, delivery| async move {
                let crate::UserImagePreparation::Initial(Some(selection)) = delivery else {
                    panic!("expected initial preparation for the selected model");
                };
                assert_eq!(selection.model, "selected-fixture");
                assert_eq!(text, "new question");
                assert_eq!(images[0].data, "AA==");
                images[0].data = "AQ==".into();
                Ok((text, images))
            },
            agent.run_correlated_with_start_and_images(
                &mut journal,
                run_id,
                Some(input.text),
                input.images,
                &mut inputs,
                &cancel,
                &mut |_| panic!("cancelled preflight started a turn"),
                &mut |event| {
                    if let crate::AgentEvent::Notification(event) = event {
                        observe(event);
                    }
                },
            ),
        )
        .await;
        assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
        assert_eq!(
            notifications,
            [
                "usage",
                "start",
                "model selected",
                "user",
                "cancelled",
                "end"
            ]
        );
        assert!(observations.lock().unwrap().is_empty());
        assert!(requests.lock().unwrap().is_empty());
        drop(journal);

        let mut sdk = SessionBuilder::new(model, "selected-fixture")
            .extension(recovery_hook)
            .unwrap()
            .extension(Arc::new(InputUsage(Some("new question"))))
            .unwrap()
            .open(&path)
            .unwrap();
        assert_eq!(
            sdk.journal().unwrap().pending_before_agent_start_run(),
            None
        );
        sdk.resume().await.unwrap();

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let saved_images: Vec<_> = requests[0]
            .iter()
            .filter_map(|message| match message {
                Message::UserWithImages { content, images } => {
                    Some((content.as_str(), images.as_slice()))
                }
                _ => None,
            })
            .collect();
        let prepared = crate::ImageContent {
            data: "AQ==".into(),
            mime_type: "image/png".into(),
        };
        assert_eq!(
            saved_images,
            [("new question", std::slice::from_ref(&prepared))]
        );
        let journal = sdk.journal().unwrap();
        let ordered: Vec<_> = journal
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                Event::UsageRecorded { record } => {
                    assert_eq!(record.note.as_deref(), Some("original question"));
                    Some("usage")
                }
                Event::UserWithImages { input_id, .. } => {
                    assert_eq!(*input_id, Some(run_id));
                    Some("user")
                }
                Event::TurnEndBoundaryApplied {
                    assistant_record: id,
                } if *id == assistant_record => Some("recovered turn"),
                Event::ModelRequested { .. } => Some("request"),
                _ => None,
            })
            .collect();
        assert_eq!(ordered, ["usage", "user", "recovered turn", "request"]);
    }

    #[tokio::test]
    async fn before_agent_start_reuses_image_plan_across_both_writes() {
        for image_saved in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let run_id = Uuid::new_v4();
            let original = crate::ImageContent {
                data: "AA==".into(),
                mime_type: "image/png".into(),
            };
            let prepared = crate::ImageContent {
                data: "AQ==".into(),
                ..original.clone()
            };
            let requests = Arc::new(Mutex::new(Vec::new()));
            let model = Arc::new(Capture(requests.clone()));
            let observations = Arc::new(Mutex::new(Vec::new()));
            let hook = Arc::new(Hook {
                id: "saved-image-hook",
                observations: observations.clone(),
            });
            let mut registry = Registry::default();
            registry.register(hook.clone()).unwrap();
            registry.register(Arc::new(InputUsage(None))).unwrap();
            let agent = Agent {
                registry: &registry,
                model: model.as_ref(),
                model_name: "fixture",
                system_prompt: "host prompt",
                limits: crate::Limits::default(),
            };
            let mut journal = Session::open(&path).unwrap();
            let cancel = CancellationToken::new();
            let input = agent
                .prepare_extension_user_input_in_session(
                    &mut journal,
                    crate::InputEvent {
                        text: "image question".into(),
                        images: vec![original.clone()],
                        source: crate::InputSource::Extension,
                        streaming_behavior: None,
                    },
                    &cancel,
                    &mut |_| {},
                )
                .await
                .unwrap()
                .unwrap();
            journal.set_run_id(Some(run_id));
            append_image_run(&mut journal, input.text, input.images, &mut |_| {}).unwrap();
            let (sender, mut inputs) = mpsc::channel::<AgentInput>(1);
            let mut observe = |_: Notification<'_>| {};
            let entered = Arc::new(tokio::sync::Notify::new());
            let notify = entered.clone();
            let mut preflight = Box::pin(crate::with_user_image_preparer(
                move |text, mut images, _| {
                    let notify = notify.clone();
                    let sender = sender.clone();
                    async move {
                        if !image_saved {
                            notify.notify_one();
                            std::future::pending::<()>().await;
                        }
                        let (reply, _) = tokio::sync::oneshot::channel();
                        let queued = AgentInput::EnqueueCustom {
                            message: crate::QueuedCustomMessage {
                                id: Uuid::new_v4(),
                                message: message("queued during image preparation"),
                                delivery: CustomMessageDelivery::NextTurn,
                            },
                            reply,
                        };
                        assert!(sender.try_send(queued).is_ok());
                        images[0].data = "AQ==".into();
                        Ok((format!("{text} (prepared)"), images))
                    }
                },
                prepare(
                    &agent,
                    &mut journal,
                    run_id,
                    None,
                    &mut inputs,
                    &cancel,
                    &mut observe,
                ),
            ));
            if image_saved {
                preflight.as_mut().await.unwrap();
            } else {
                tokio::select! {
                    _ = entered.notified() => {}
                    result = &mut preflight => panic!("image preparation did not pause: {result:?}"),
                }
            }
            drop(preflight);
            let (_, saved_plan) = plan(&journal, run_id).unwrap().unwrap();
            assert_eq!(saved_plan.image_prompt_record.is_some(), image_saved);
            let saved_message_id = saved_plan.messages[0].0;
            drop(journal);
            assert_eq!(observations.lock().unwrap().len(), 1);

            let mut sdk = SessionBuilder::new(model, "fixture")
                .extension(hook)
                .unwrap()
                .extension(Arc::new(InputUsage(None)))
                .unwrap()
                .open(&path)
                .unwrap();
            assert_eq!(
                sdk.journal().unwrap().pending_before_agent_start_run(),
                Some(run_id)
            );
            let mut events = sdk.subscribe();
            crate::with_user_image_preparer(
                move |text, mut images, delivery| {
                    let original = original.clone();
                    async move {
                        assert!(!image_saved, "resume must reuse the saved image");
                        assert!(matches!(delivery, crate::UserImagePreparation::Initial(_)));
                        assert_eq!(images.as_slice(), std::slice::from_ref(&original));
                        images[0].data = "AQ==".into();
                        Ok((format!("{text} (prepared)"), images))
                    }
                },
                sdk.resume(),
            )
            .await
            .unwrap();

            assert_eq!(observations.lock().unwrap().len(), 1);
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert!(
                matches!(&requests[0][0], Message::System { content } if content == "saved-image-hook")
            );
            assert_eq!(
                requests[0]
                    .iter()
                    .filter(
                        |message| matches!(message, Message::UserWithImages { content, images }
                        if content == "image question (prepared)"
                            && images.as_slice() == std::slice::from_ref(&prepared))
                    )
                    .count(),
                1
            );
            assert_eq!(
                user_texts(&requests[0]),
                if image_saved {
                    vec!["queued during image preparation", "saved-image-hook"]
                } else {
                    vec!["saved-image-hook"]
                },
            );
            let journal = sdk.journal().unwrap();
            assert_eq!(journal.pending_before_agent_start_run(), None);
            assert_eq!(
                journal
                    .records()
                    .iter()
                    .filter(|record| matches!(
                        &record.event,
                        Event::CustomMessageDelivered { id, .. } if *id == saved_message_id
                    ))
                    .count(),
                1
            );
            let input_events: Vec<_> = journal
                .records()
                .iter()
                .filter_map(|record| match &record.event {
                    Event::UsageRecorded { record } => {
                        assert_eq!(record.note.as_deref(), Some("image question"));
                        Some("usage")
                    }
                    Event::UserWithImages {
                        content,
                        images,
                        input_id,
                    } => {
                        assert_eq!(*input_id, Some(run_id));
                        assert_eq!(content, "image question (prepared)");
                        assert_eq!(images.as_slice(), std::slice::from_ref(&prepared));
                        Some("user")
                    }
                    Event::ModelRequested { model, .. } => {
                        assert_eq!(model, "fixture");
                        Some("request")
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(input_events, ["usage", "user", "request"]);

            let mut notifications = Vec::new();
            while let Ok(event) = events.try_recv() {
                match event {
                    crate::SessionEvent::RunStarted { run_id: id } if id == run_id => {
                        notifications.push("start");
                    }
                    crate::SessionEvent::Record(record) => match &record.event {
                        Event::UserWithImages { .. } => notifications.push("user"),
                        Event::ModelRequested { .. } => notifications.push("request"),
                        Event::UsageRecorded { .. } => notifications.push("usage"),
                        _ => {}
                    },
                    crate::SessionEvent::RunEnded {
                        run_id: id,
                        succeeded,
                    } if id == run_id => {
                        assert!(succeeded);
                        notifications.push("end");
                    }
                    _ => {}
                }
            }
            assert_eq!(notifications, ["start", "user", "request", "end"]);
        }
    }

    #[tokio::test]
    async fn initial_image_preparation_settles_before_dispatch_on_abort_or_error() {
        for preparation_fails in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let run_id = Uuid::new_v4();
            let original = crate::ImageContent {
                data: "AA==".into(),
                mime_type: "image/png".into(),
            };
            let prepared = crate::ImageContent {
                data: "AQ==".into(),
                ..original.clone()
            };
            let requests = Arc::new(Mutex::new(Vec::new()));
            let model = Capture(requests.clone());
            let observations = Arc::new(Mutex::new(Vec::new()));
            let mut registry = Registry::default();
            registry
                .register(Arc::new(Hook {
                    id: "resize-hook",
                    observations: observations.clone(),
                }))
                .unwrap();
            let agent = Agent {
                registry: &registry,
                model: &model,
                model_name: "fixture",
                system_prompt: "host prompt",
                limits: crate::Limits::default(),
            };
            let mut journal = Session::open(&path).unwrap();
            let (_sender, mut inputs) = mpsc::channel::<AgentInput>(1);
            let cancel = CancellationToken::new();
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let mut notified = Vec::new();
            let mut observe = |event: crate::AgentEvent<'_>| match event {
                crate::AgentEvent::Notification(Notification::Committed(record)) => {
                    match &record.event {
                        Event::User { .. } | Event::UserWithImages { .. } => notified.push("user"),
                        Event::Run {
                            state: RunState::Cancelled,
                            ..
                        } => notified.push("cancelled"),
                        Event::Run {
                            state: RunState::Failed,
                            ..
                        } => notified.push("failed"),
                        Event::ModelRequested { .. } => panic!("unexpected model request"),
                        _ => {}
                    }
                }
                crate::AgentEvent::Notification(Notification::RunEnded { succeeded, .. }) => {
                    assert!(!succeeded);
                    notified.push("end");
                }
                _ => {}
            };
            let mut started = |_| panic!("drive started despite abort or preparation error");
            let mut run = Box::pin(crate::with_user_image_preparer(
                {
                    let entered = entered.clone();
                    let release = release.clone();
                    move |text, mut images, delivery| {
                        let entered = entered.clone();
                        let release = release.clone();
                        async move {
                            assert!(matches!(delivery, crate::UserImagePreparation::Initial(_)));
                            entered.notify_one();
                            release.notified().await;
                            if preparation_fails {
                                return Err(Error::Config("fixture resize failure".into()));
                            }
                            images[0].data = "AQ==".into();
                            Ok((text, images))
                        }
                    }
                },
                agent.run_correlated_with_start_and_images(
                    &mut journal,
                    run_id,
                    None,
                    vec![original],
                    &mut inputs,
                    &cancel,
                    &mut started,
                    &mut observe,
                ),
            ));
            tokio::select! {
                _ = entered.notified() => {}
                result = &mut run => panic!("image preparation did not pause: {result:?}"),
            }
            assert_eq!(observations.lock().unwrap().len(), 1);
            if !preparation_fails {
                cancel.cancel();
                assert!(futures_util::poll!(run.as_mut()).is_pending());
            }
            release.notify_one();
            let result = run.await;
            if preparation_fails {
                assert!(
                    matches!(result, Err(Error::Config(error)) if error == "fixture resize failure")
                );
                assert_eq!(notified, ["failed", "end"]);
            } else {
                assert!(matches!(result, Err(Error::Cancelled)));
                assert_eq!(notified, ["user", "cancelled", "end"]);
            }
            assert!(requests.lock().unwrap().is_empty());
            drop(journal);

            let reopened = Session::open(&path).unwrap();
            assert_eq!(reopened.pending_before_agent_start_run(), None);
            let inputs: Vec<_> = reopened
                .records()
                .iter()
                .filter_map(|record| match &record.event {
                    Event::UserWithImages {
                        content,
                        images,
                        input_id,
                    } => {
                        assert_eq!(*input_id, Some(run_id));
                        assert!(content.is_empty());
                        assert_eq!(images.as_slice(), std::slice::from_ref(&prepared));
                        Some(record.id)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(inputs.len(), usize::from(!preparation_fails));
        }
    }

    #[tokio::test]
    async fn before_agent_start_keeps_prepared_image_when_agent_start_is_cancelled() {
        struct PausedAgentStart(tokio::sync::Notify);

        #[async_trait::async_trait]
        impl Extension for PausedAgentStart {
            fn id(&self) -> &str {
                "paused-agent-start"
            }

            fn handles_lifecycle(&self) -> bool {
                true
            }

            async fn lifecycle(
                &self,
                event: &crate::LifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<()> {
                if matches!(event, crate::LifecycleEvent::AgentStart { .. }) {
                    self.0.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let run_id = Uuid::new_v4();
        let original = crate::ImageContent {
            data: "AA==".into(),
            mime_type: "image/png".into(),
        };
        let prepared = crate::ImageContent {
            data: "AQ==".into(),
            ..original.clone()
        };
        let hook = Arc::new(PausedAgentStart(tokio::sync::Notify::new()));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let model = Capture(requests.clone());
        let mut registry = Registry::default();
        registry.register(hook.clone()).unwrap();
        let agent = Agent {
            registry: &registry,
            model: &model,
            model_name: "fixture",
            system_prompt: "host prompt",
            limits: crate::Limits::default(),
        };
        let mut journal = Session::open(&path).unwrap();
        let (_sender, mut followups) = mpsc::channel::<AgentInput>(1);
        let cancel = CancellationToken::new();
        let mut started = |_| panic!("drive started despite cancellation in agent_start");
        let mut observe = |_: crate::AgentEvent<'_>| {};
        let mut run = Box::pin(crate::with_user_image_preparer(
            |text, mut images, delivery| async move {
                assert!(matches!(delivery, crate::UserImagePreparation::Initial(_)));
                images[0].data = "AQ==".into();
                Ok((format!("{text} (prepared)"), images))
            },
            agent.run_correlated_with_start_and_images(
                &mut journal,
                run_id,
                Some("image question".into()),
                vec![original],
                &mut followups,
                &cancel,
                &mut started,
                &mut observe,
            ),
        ));
        tokio::select! {
            _ = hook.0.notified() => {}
            result = &mut run => panic!("agent_start did not pause: {result:?}"),
        }
        cancel.cancel();
        assert!(matches!(run.await, Err(Error::Cancelled)));
        drop(journal);

        assert!(requests.lock().unwrap().is_empty());
        let reopened = Session::open(&path).unwrap();
        assert_eq!(reopened.pending_before_agent_start_run(), None);
        let input: Vec<_> = reopened
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                Event::UserWithImages {
                    content,
                    images,
                    input_id: Some(id),
                } if *id == run_id => Some((content.as_str(), images.as_slice())),
                Event::User {
                    content,
                    input_id: Some(id),
                } if *id == run_id => Some((content.as_str(), &[][..])),
                _ => None,
            })
            .collect();
        assert_eq!(
            input,
            [("image question (prepared)", std::slice::from_ref(&prepared))]
        );
        assert!(matches!(
            reopened.records().last().unwrap().event,
            Event::Run {
                state: RunState::Cancelled,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn before_agent_start_resumes_image_input_across_preflight_checkpoints() {
        for (plan_saved, user_committed) in [(false, false), (true, false), (true, true)] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let run_id = Uuid::new_v4();
            let image = crate::ImageContent {
                data: "AA==".into(),
                mime_type: "image/png".into(),
            };
            let mut journal = Session::open(&path).unwrap();
            journal.set_run_id(Some(run_id));
            journal
                .append(Event::Run {
                    state: RunState::Running,
                    initial: None,
                })
                .unwrap();
            let prompt = ImagePrompt {
                text: "image question".into(),
                images: vec![image.clone()],
            };
            let (format, entry) = if plan_saved {
                let event =
                    Session::user_input_event(prompt.text, prompt.images, Some(run_id)).unwrap();
                let source = journal
                    .append(Event::SourceEntry {
                        format: IMAGE_PROMPT_FORMAT.into(),
                        entry: serde_json::to_value(event).unwrap(),
                    })
                    .unwrap()
                    .id;
                (
                    PLAN_FORMAT,
                    serde_json::to_value(Plan {
                        image_prompt_record: Some(source),
                        ..Plan::default()
                    }),
                )
            } else {
                (COMPACTION_FORMAT, serde_json::to_value(prompt))
            };
            journal
                .append(Event::SourceEntry {
                    format: format.into(),
                    entry: entry.unwrap(),
                })
                .unwrap();
            if user_committed {
                journal
                    .append_user_with_images(
                        "image question".into(),
                        vec![image.clone()],
                        Some(run_id),
                    )
                    .unwrap();
            }
            assert_eq!(journal.pending_before_agent_start_run(), Some(run_id));
            drop(journal);

            let requests = Arc::new(Mutex::new(Vec::new()));
            let observations = Arc::new(Mutex::new(Vec::new()));
            let mut sdk = SessionBuilder::new(Arc::new(Capture(requests.clone())), "fixture")
                .extension(Arc::new(Hook {
                    id: "image-recovery",
                    observations: observations.clone(),
                }))
                .unwrap()
                .open(&path)
                .unwrap();
            crate::with_user_image_preparer(
                move |text, images, delivery| async move {
                    assert!(!plan_saved, "resume must reuse the saved image preparation");
                    assert!(matches!(delivery, crate::UserImagePreparation::Initial(_)));
                    Ok((text, images))
                },
                sdk.resume(),
            )
            .await
            .unwrap();

            let observations = observations.lock().unwrap();
            if plan_saved {
                assert!(observations.is_empty());
            } else {
                assert!(matches!(
                    observations.as_slice(),
                    [(_, BeforeAgentStartEvent { trigger: AgentStartTrigger::User { prompt, images }, .. })]
                        if prompt == "image question" && images.as_slice() == std::slice::from_ref(&image)
                ));
            }
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(
                requests[0]
                    .iter()
                    .filter(|message| matches!(message, Message::UserWithImages { content, images }
                        if content == "image question" && images.as_slice() == std::slice::from_ref(&image)))
                    .count(),
                1
            );
            let journal = sdk.journal().unwrap();
            assert_eq!(journal.pending_before_agent_start_run(), None);
            assert_eq!(
                journal
                    .records()
                    .iter()
                    .filter(|record| matches!(
                        &record.event,
                        Event::UserWithImages { input_id: Some(id), images, .. }
                            if *id == run_id && images.as_slice() == std::slice::from_ref(&image)
                    ))
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn before_agent_start_sdk_resume_reuses_saved_plan_and_run_id() {
        enum Resume {
            BySession,
            WithObserver,
            WithEventObserver,
        }
        for (partially_delivered, resume) in [
            (false, Resume::BySession),
            (true, Resume::BySession),
            (false, Resume::WithObserver),
            (true, Resume::WithEventObserver),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Session::open(&path).unwrap();
            let run_id = Uuid::new_v4();
            let first_id = Uuid::new_v4();
            let last_id = Uuid::new_v4();
            journal.set_run_id(Some(run_id));
            journal
                .append(Event::Run {
                    state: RunState::Running,
                    initial: Some("question".into()),
                })
                .unwrap();
            crate::agent::queue_custom_message(
                &mut journal,
                crate::QueuedCustomMessage {
                    id: Uuid::new_v4(),
                    message: message("during preflight"),
                    delivery: CustomMessageDelivery::NextTurn,
                },
                &mut |_| {},
            )
            .unwrap();
            let queue = journal.queued_custom_messages().pop().unwrap().1;
            let plan_id = journal
                .append(Event::SourceEntry {
                    format: PLAN_FORMAT.into(),
                    entry: serde_json::to_value(Plan {
                        captures_next_turn: true,
                        system_prompt: Some("saved prompt".into()),
                        messages: vec![(first_id, message("first")), (last_id, message("last"))],
                        ..Plan::default()
                    })
                    .unwrap(),
                })
                .unwrap()
                .id;
            if partially_delivered {
                journal
                    .append(Event::User {
                        content: "question".into(),
                        input_id: Some(run_id),
                    })
                    .unwrap();
                for (id, message) in [(queue.id, queue.message), (first_id, message("first"))] {
                    journal
                        .append(Event::CustomMessageDelivered { id, message })
                        .unwrap();
                }
            }
            journal.set_run_id(None);
            crate::agent::queue_custom_message(
                &mut journal,
                crate::QueuedCustomMessage {
                    id: Uuid::new_v4(),
                    message: message("after the cutoff"),
                    delivery: CustomMessageDelivery::NextTurn,
                },
                &mut |_| {},
            )
            .unwrap();
            drop(journal);

            let observations = Arc::new(Mutex::new(Vec::new()));
            let requests = Arc::new(Mutex::new(Vec::new()));
            let mut sdk = SessionBuilder::new(Arc::new(Capture(requests.clone())), "fixture")
                .extension(Arc::new(Hook {
                    id: "unexpected",
                    observations: observations.clone(),
                }))
                .unwrap()
                .open(&path)
                .unwrap();
            assert!(matches!(
                sdk.prompt("new prompt").await,
                Err(Error::Session(_))
            ));
            assert!(matches!(
                sdk.run(None, Uuid::new_v4(), &mut |_| {}).await,
                Err(Error::Session(_))
            ));
            assert!(matches!(
                sdk.run(Some("new prompt".into()), run_id, &mut |_| {})
                    .await,
                Err(Error::Session(_))
            ));
            let mut observed_run = None;
            let mut observe = |notification: Notification<'_>| {
                if let Notification::RunStarted { run_id } = notification {
                    observed_run = Some(run_id);
                }
            };
            match resume {
                Resume::BySession => {
                    sdk.resume().await.unwrap();
                }
                Resume::WithObserver => {
                    sdk.run(None, run_id, &mut observe).await.unwrap();
                    assert_eq!(observed_run, Some(run_id));
                }
                Resume::WithEventObserver => {
                    sdk.run_with_events(None, run_id, &mut |event| {
                        if let crate::AgentEvent::Notification(notification) = event {
                            observe(notification);
                        }
                    })
                    .await
                    .unwrap();
                    assert_eq!(observed_run, Some(run_id));
                }
            }
            assert!(observations.lock().unwrap().is_empty());
            let journal = sdk.journal().unwrap();
            assert!(
                journal
                    .records()
                    .iter()
                    .any(|record| record.run_id == Some(run_id)
                        && matches!(
                            record.event,
                            Event::Run {
                                state: RunState::Completed,
                                ..
                            }
                        ))
            );
            assert_eq!(journal.pending_before_agent_start_run(), None);
            assert_eq!(journal.queued_custom_messages().len(), 1);
            let mut historical = Session::from_records(journal.records().to_vec()).unwrap();
            historical.checkout(plan_id).unwrap();
            assert_eq!(historical.pending_before_agent_start_run(), None);
            drop(journal);

            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert!(
                matches!(&requests[0][0], Message::System { content } if content == "saved prompt")
            );
            assert_eq!(
                user_texts(&requests[0]),
                ["question", "during preflight", "first", "last"]
            );
        }
    }

    fn user_texts(messages: &[Message]) -> Vec<&str> {
        messages
            .iter()
            .filter_map(|message| match message {
                Message::User { content } => Some(content.as_str()),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn before_agent_start_observes_tree_trigger_after_checkout() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Session::open(&path).unwrap();
        let trigger_id = Uuid::new_v4();
        journal
            .append(Event::TreeMessageQueued {
                input: crate::QueuedCustomMessage {
                    id: trigger_id,
                    message: message("tree trigger"),
                    delivery: CustomMessageDelivery::TriggerTurn,
                },
            })
            .unwrap();
        journal.checkout(1).unwrap();
        drop(journal);

        let observations = Arc::new(Mutex::new(Vec::new()));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut sdk = SessionBuilder::new(Arc::new(Capture(requests.clone())), "fixture")
            .extension(Arc::new(Hook {
                id: "observe",
                observations: observations.clone(),
            }))
            .unwrap()
            .open(&path)
            .unwrap();
        sdk.start().await.unwrap();
        assert!(matches!(observations.lock().unwrap().as_slice(),
            [(_, BeforeAgentStartEvent { trigger: AgentStartTrigger::Custom { message }, .. })]
                if message.content == ContextContent::Text("tree trigger".into())));
        assert_eq!(user_texts(&requests.lock().unwrap()[0]), ["tree trigger"]);
        assert_eq!(sdk.journal().unwrap().pending_custom_trigger(), None);
    }

    #[tokio::test]
    async fn before_agent_start_forces_final_prompt_after_context_transforms() {
        struct EditAfterForce;
        #[async_trait::async_trait]
        impl Extension for EditAfterForce {
            fn id(&self) -> &str {
                "section-after-force"
            }

            fn handles_before_agent_start(&self) -> bool {
                true
            }

            async fn before_agent_start_with_prompt_options(
                &self,
                event: &BeforeAgentStartEvent,
                _: &BeforeAgentStartPromptOptions,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<BeforeAgentStartPromptResult> {
                assert!(event.system_prompt.is_empty());
                Ok(BeforeAgentStartPromptResult {
                    system_prompt_options: crate::BeforeAgentStartPromptChanges {
                        sections: [("rules".into(), Some("section after force".into()))]
                            .into_iter()
                            .collect(),
                    },
                    ..Default::default()
                })
            }
        }

        struct Rewrite;
        #[async_trait::async_trait]
        impl Extension for Rewrite {
            fn id(&self) -> &str {
                "rewrite"
            }
            fn handles_context_with_system(&self) -> bool {
                true
            }
            async fn context_with_system(
                &self,
                messages: &mut crate::ContextMessages<'_>,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<crate::ContextChange> {
                messages.remove(0);
                messages.push(Message::System {
                    content: "ctx replacement".into(),
                });
                messages.push(Message::User {
                    content: "ctx user edit".into(),
                });
                Ok(crate::ContextChange::Changed)
            }
        }
        let requests = Arc::new(Mutex::new(Vec::new()));
        let observations = Arc::new(Mutex::new(Vec::new()));
        let mut sdk = SessionBuilder::new(Arc::new(Capture(requests.clone())), "fixture")
            .extension(Arc::new(Hook {
                id: "first",
                observations: observations.clone(),
            }))
            .unwrap()
            .extension(Arc::new(Hook {
                id: "clear",
                observations: observations.clone(),
            }))
            .unwrap()
            .extension(Arc::new(EditAfterForce))
            .unwrap()
            .extension(Arc::new(Rewrite))
            .unwrap()
            .in_memory()
            .unwrap();
        sdk.prompt("question").await.unwrap();
        let requests = requests.lock().unwrap();
        assert!(matches!(&requests[0][0], Message::System { content } if content.is_empty()));
        assert!(
            !requests[0][1..]
                .iter()
                .any(|message| matches!(message, Message::System { .. }))
        );
        assert!(user_texts(&requests[0]).contains(&"ctx user edit"));
    }

    #[tokio::test]
    async fn before_agent_start_consumes_next_turn_arrivals_before_hook_messages() {
        struct Paused {
            entered: tokio::sync::Notify,
            release: tokio::sync::Notify,
        }
        #[async_trait::async_trait]
        impl Extension for Paused {
            fn id(&self) -> &str {
                "paused"
            }
            fn handles_before_agent_start(&self) -> bool {
                true
            }
            async fn before_agent_start(
                &self,
                _: &BeforeAgentStartEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<crate::BeforeAgentStartResult> {
                self.entered.notify_one();
                self.release.notified().await;
                Ok(crate::BeforeAgentStartResult {
                    message: Some(message("hook message")),
                    ..Default::default()
                })
            }
        }
        let paused = Arc::new(Paused {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut sdk = SessionBuilder::new(Arc::new(Capture(requests.clone())), "fixture")
            .extension(paused.clone())
            .unwrap()
            .in_memory()
            .unwrap();
        sdk.queue_custom_message_next_turn(message("already queued"))
            .unwrap();
        let control = sdk.controls();
        tokio::time::timeout(Duration::from_secs(2), async {
            let (result, ()) = tokio::join!(sdk.prompt("question"), async {
                paused.entered.notified().await;
                control
                    .send_custom_message(
                        message("arrived during hook"),
                        CustomMessageDelivery::NextTurn,
                    )
                    .await
                    .unwrap();
                paused.release.notify_one();
            });
            result.unwrap();
        })
        .await
        .unwrap();
        assert_eq!(
            user_texts(&requests.lock().unwrap()[0]),
            [
                "question",
                "already queued",
                "arrived during hook",
                "hook message"
            ]
        );
    }

    #[tokio::test]
    async fn before_agent_start_abort_interrupts_returned_message_lifecycle() {
        struct PausedMessage(tokio::sync::Notify);
        #[async_trait::async_trait]
        impl Extension for PausedMessage {
            fn id(&self) -> &str {
                "paused-message"
            }
            fn handles_custom_message_lifecycle(&self) -> bool {
                true
            }
            async fn custom_message_lifecycle(
                &self,
                _: &crate::CustomMessageLifecycleEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<Option<CustomMessage>> {
                self.0.notify_one();
                std::future::pending().await
            }
        }
        let paused = Arc::new(PausedMessage(tokio::sync::Notify::new()));
        let observations = Arc::new(Mutex::new(Vec::new()));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut sdk = SessionBuilder::new(Arc::new(Capture(requests.clone())), "fixture")
            .extension(Arc::new(Hook {
                id: "first",
                observations,
            }))
            .unwrap()
            .extension(paused.clone())
            .unwrap()
            .in_memory()
            .unwrap();
        let control = sdk.controls();
        tokio::time::timeout(Duration::from_secs(2), async {
            let (result, ()) = tokio::join!(sdk.prompt("question"), async {
                paused.0.notified().await;
                control.abort();
            });
            assert!(matches!(result, Err(Error::Cancelled)));
        })
        .await
        .unwrap();
        assert!(requests.lock().unwrap().is_empty());
        let journal = sdk.journal().unwrap();
        assert_eq!(
            journal
                .records()
                .iter()
                .filter(|record| matches!(&record.event, Event::User { content, .. } if content == "question"))
                .count(),
            1
        );
        assert!(
            !journal
                .records()
                .iter()
                .any(|record| matches!(record.event, Event::CustomMessageDelivered { .. }))
        );
        assert_eq!(journal.pending_before_agent_start_run(), None);
    }

    #[tokio::test]
    async fn before_agent_start_cancellation_prevents_prompt_dispatch() {
        struct Waiting(Arc<tokio::sync::Notify>);

        #[async_trait::async_trait]
        impl Extension for Waiting {
            fn id(&self) -> &str {
                "waiting"
            }

            fn handles_before_agent_start(&self) -> bool {
                true
            }

            async fn before_agent_start(
                &self,
                _: &BeforeAgentStartEvent,
                _: Option<&ExtensionState>,
            ) -> ExtensionResult<crate::BeforeAgentStartResult> {
                self.0.notify_one();
                std::future::pending().await
            }
        }

        let waiting = Arc::new(tokio::sync::Notify::new());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::default();
        registry
            .register(Arc::new(Waiting(waiting.clone())))
            .unwrap();
        let model = Capture(requests.clone());
        let agent = crate::Agent {
            registry: &registry,
            model: &model,
            model_name: "fixture",
            system_prompt: "host prompt",
            limits: crate::Limits::default(),
        };
        let directory = tempfile::tempdir().unwrap();
        let mut session = Session::open(directory.path().join("session.jsonl")).unwrap();
        let cancel = CancellationToken::new();
        let run_id = Uuid::new_v4();
        let (_send, mut inputs) = tokio::sync::mpsc::channel::<crate::AgentInput>(1);
        let mut observe = |_: Notification<'_>| {};
        let (result, ()) = tokio::join!(
            agent.run_correlated(
                &mut session,
                run_id,
                Some("question".into()),
                &mut inputs,
                &cancel,
                &mut observe,
            ),
            async {
                tokio::select! {
                    _ = waiting.notified() => cancel.cancel(),
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {
                        panic!("run did not enter before_agent_start");
                    }
                }
            },
        );

        assert!(matches!(result, Err(Error::Cancelled)));
        assert!(requests.lock().unwrap().is_empty());
        assert!(plan(&session, run_id).unwrap().is_none());
    }
}
