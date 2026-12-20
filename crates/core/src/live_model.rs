//! A host can prepare a replacement route while a model request is active.
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

use crate::{AgentInput, Limits, Model, Notification, Result, Session};

/// A fully configured model to adopt at the next request boundary.
pub struct LiveModelSelection {
    pub adapter: Arc<dyn Model>,
    pub provider: Option<String>,
    pub request_provider: String,
    pub model: String,
    pub thinking: Option<String>,
    pub limits: Limits,
}

type SelectionCompletion = Box<dyn FnOnce(Result<crate::ExtensionStates>) + Send>;
struct PendingSelection {
    selection: Arc<LiveModelSelection>,
    recorded_model: String,
    complete: SelectionCompletion,
}

#[derive(Clone)]
pub(crate) struct StagedSelection {
    pub selection: Arc<LiveModelSelection>,
    recorded_model: Option<String>,
    journaled: bool,
    on_apply: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl StagedSelection {
    pub(crate) fn apply(
        &self,
        session: &mut Session,
        observe: &mut dyn FnMut(Notification<'_>),
    ) -> Result<()> {
        if self.journaled {
            return Ok(());
        }
        session.apply_live_model_selection_for_model(
            &self.selection,
            self.recorded_model
                .as_deref()
                .unwrap_or(&self.selection.model),
            observe,
        )?;
        if let Some(on_apply) = &self.on_apply {
            on_apply();
        }
        Ok(())
    }
}

/// Routes selection-hook usage to the current journal owner during catalog discovery.
#[doc(hidden)]
#[derive(Clone, Default)]
pub struct CatalogUsageRoute {
    sender: Arc<Mutex<Option<mpsc::UnboundedSender<AgentInput>>>>,
}

impl CatalogUsageRoute {
    /// Return the request to the caller for normal queuing if there is no catalog wait.
    pub fn route(&self, input: AgentInput) -> Option<AgentInput> {
        debug_assert!(matches!(input, AgentInput::AppendUsage { .. }));
        let sender = self.sender.lock().expect("catalog selection usage");
        match sender.as_ref() {
            Some(sender) => sender.send(input).err().map(|error| error.0),
            None => Some(input),
        }
    }
}

struct CatalogUsageScope<'a> {
    route: &'a CatalogUsageRoute,
}

impl Drop for CatalogUsageScope<'_> {
    fn drop(&mut self) {
        *self.route.sender.lock().expect("catalog selection usage") = None;
    }
}

#[derive(Default)]
struct LiveModelState {
    selection: Mutex<Option<StagedSelection>>,
    pending: Mutex<Option<PendingSelection>>,
    ready: tokio::sync::Notify,
    catalog_usage: Option<CatalogUsageRoute>,
}

/// Shared with the host while the agent owns the session journal.
#[derive(Clone, Default)]
pub struct LiveModelControl(Arc<LiveModelState>);

impl LiveModelControl {
    #[doc(hidden)]
    pub fn with_catalog_usage(catalog_usage: CatalogUsageRoute) -> Self {
        Self(Arc::new(LiveModelState {
            catalog_usage: Some(catalog_usage),
            ..LiveModelState::default()
        }))
    }

    /// Replace any selection that has not reached a request boundary yet.
    pub fn select(&self, selection: Arc<LiveModelSelection>) {
        self.select_for_model(selection, None);
    }

    /// Stage a selection whose journal ID may differ from the request model ID.
    #[doc(hidden)]
    pub fn select_for_model(
        &self,
        selection: Arc<LiveModelSelection>,
        recorded_model: Option<String>,
    ) {
        self.stage(selection, recorded_model, false, None);
    }

    /// Publish associated host settings when the session applies this selection.
    #[doc(hidden)]
    pub fn select_for_model_on_apply(
        &self,
        selection: Arc<LiveModelSelection>,
        recorded_model: Option<String>,
        on_apply: impl Fn() + Send + Sync + 'static,
    ) {
        self.stage(selection, recorded_model, false, Some(Arc::new(on_apply)));
    }

    fn stage(
        &self,
        selection: Arc<LiveModelSelection>,
        recorded_model: Option<String>,
        journaled: bool,
        on_apply: Option<Arc<dyn Fn() + Send + Sync>>,
    ) {
        *self.0.selection.lock().expect("live model control") = Some(StagedSelection {
            selection,
            recorded_model,
            journaled,
            on_apply,
        });
    }

    /// Persist the staged selection when the active run settles.
    #[doc(hidden)]
    pub fn apply_staged(
        &self,
        session: &mut Session,
        observe: &mut dyn FnMut(Notification<'_>),
    ) -> Result<()> {
        if let Some(next) = self.selection() {
            next.apply(session, observe)?;
        }
        Ok(())
    }

    pub(crate) fn selection(&self) -> Option<StagedSelection> {
        self.0.selection.lock().expect("live model control").clone()
    }

    /// Submit a thinking-only update to the owner of the active session's journal.
    #[doc(hidden)]
    pub fn submit_thinking(
        &self,
        selection: Arc<LiveModelSelection>,
        complete: impl FnOnce(Result<crate::ExtensionStates>) + Send + 'static,
    ) -> Result<()> {
        let recorded_model = selection.model.clone();
        self.submit_thinking_for_model(selection, recorded_model, complete)
    }

    /// Submit a thinking-only update with the session's recorded model ID.
    #[doc(hidden)]
    pub fn submit_thinking_for_model(
        &self,
        selection: Arc<LiveModelSelection>,
        recorded_model: String,
        complete: impl FnOnce(Result<crate::ExtensionStates>) + Send + 'static,
    ) -> Result<()> {
        let mut pending = self.0.pending.lock().expect("pending live model");
        if pending.is_some() {
            return Err(crate::Error::Config(
                "a model selection is already pending".into(),
            ));
        }
        *pending = Some(PendingSelection {
            selection,
            recorded_model,
            complete: Box::new(complete),
        });
        self.0.ready.notify_one();
        Ok(())
    }

    pub(crate) async fn ready(control: Option<&Self>) -> &Self {
        match control {
            Some(control) => {
                control.0.ready.notified().await;
                control
            }
            None => std::future::pending().await,
        }
    }

    /// Commit a submitted change in the agent or as the run settles.
    #[doc(hidden)]
    pub fn commit_pending(&self, session: &mut Session, observe: &mut dyn FnMut(Notification<'_>)) {
        let Some(PendingSelection {
            selection,
            recorded_model,
            complete,
        }) = self.take_pending()
        else {
            return;
        };
        let result = if session.host_binding().is_some() {
            Err(crate::Error::Session(
                "managed session model changes require their host".into(),
            ))
        } else {
            let before = session.records().len();
            let result = session.select_thinking_level(
                selection.provider.as_deref(),
                &recorded_model,
                selection.thinking.as_deref().unwrap_or("off"),
            );
            observe_selection(session, before, &selection, &recorded_model, observe);
            result
        };
        complete(result.map(|()| {
            self.stage(selection, None, true, None);
            session.extension_states()
        }));
    }

    #[doc(hidden)]
    pub fn reject_pending(&self, error: crate::Error) {
        if let Some(PendingSelection { complete, .. }) = self.take_pending() {
            complete(Err(error));
        }
    }

    fn take_pending(&self) -> Option<PendingSelection> {
        self.0.pending.lock().expect("pending live model").take()
    }
}

/// Execution identity for a journal notification emitted by a live selection.
#[doc(hidden)]
#[derive(Clone)]
pub struct ObservedLiveModel {
    pub provider: String,
    pub model: String,
    pub thinking: Option<String>,
    /// The journal ID when the relay uses a different request ID.
    pub recorded_model: Option<String>,
}

thread_local! {
    static LIVE_MODEL: std::cell::RefCell<Option<ObservedLiveModel>> = const { std::cell::RefCell::new(None) };
    static REQUEST_THINKING: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// The execution model associated with the live journal change being observed.
#[doc(hidden)]
pub fn observed_live_model() -> Option<ObservedLiveModel> {
    LIVE_MODEL.with(|model| model.borrow().clone())
}

fn observe_selection(
    session: &Session,
    before: usize,
    selection: &LiveModelSelection,
    recorded_model: &str,
    observe: &mut dyn FnMut(Notification<'_>),
) {
    let records = &session.records()[before..];
    if records.is_empty() {
        return;
    }
    struct Restore(Option<ObservedLiveModel>);
    impl Drop for Restore {
        fn drop(&mut self) {
            LIVE_MODEL.with(|model| model.replace(self.0.take()));
        }
    }
    let model = ObservedLiveModel {
        provider: selection.request_provider.clone(),
        model: selection.model.clone(),
        thinking: selection.thinking.clone(),
        recorded_model: (selection.model != recorded_model).then(|| recorded_model.to_owned()),
    };
    let _restore = Restore(LIVE_MODEL.with(|current| current.replace(Some(model))));
    for record in records {
        observe(Notification::Committed(record));
    }
}

/// The live selection captured by the request currently being observed.
#[doc(hidden)]
pub fn observed_request_thinking() -> Option<String> {
    REQUEST_THINKING.with(|level| level.borrow().clone())
}

pub(crate) fn with_request_thinking(level: Option<String>, observe: impl FnOnce()) {
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) {
            REQUEST_THINKING.with(|level| level.replace(self.0.take()));
        }
    }
    let _restore = Restore(REQUEST_THINKING.with(|current| current.replace(level)));
    observe();
}

impl Session {
    /// Keep the journal owner responsive while waiting on independent I/O.
    #[doc(hidden)]
    pub async fn wait_with_live_model<T>(
        &mut self,
        observe: &mut (dyn FnMut(Notification<'_>) + Send),
        future: impl std::future::Future<Output = T>,
    ) -> T {
        let Some(control) = self.live_model.clone() else {
            return future.await;
        };
        tokio::pin!(future);
        loop {
            tokio::select! {
                biased;
                ready = LiveModelControl::ready(Some(&control)) => ready.commit_pending(self, observe),
                result = &mut future => return result,
            }
        }
    }

    /// Service selection-hook usage while the journal owner waits for the model's tool catalog.
    #[doc(hidden)]
    pub async fn wait_for_tool_catalog<T>(
        &mut self,
        observe: &mut (dyn FnMut(Notification<'_>) + Send),
        future: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let Some(route) = self
            .live_model
            .as_ref()
            .and_then(|control| control.0.catalog_usage.clone())
        else {
            return self.wait_with_live_model(observe, future).await;
        };
        let (sender, mut usage) = mpsc::unbounded_channel();
        *route.sender.lock().expect("catalog selection usage") = Some(sender);
        let scope = CatalogUsageScope { route: &route };
        tokio::pin!(future);
        let mut result = loop {
            tokio::select! {
                biased;
                Some(input) = usage.recv() => {
                    if let Err(error) = input.apply(self, observe) {
                        break Err(error);
                    }
                }
                result = self.wait_with_live_model(observe, &mut future) => break result,
            }
        };
        // Sending and clearing share a lock, so accepted writes are ready to drain.
        drop(scope);
        while let Ok(input) = usage.try_recv() {
            let applied = input.apply(self, observe);
            result = result.and_then(|value| applied.map(|()| value));
        }
        result
    }

    /// Persist a prepared selection while retaining the exclusive journal lock.
    pub fn apply_live_model_selection(
        &mut self,
        selection: &LiveModelSelection,
        observe: &mut dyn FnMut(Notification<'_>),
    ) -> Result<()> {
        self.apply_live_model_selection_for_model(selection, &selection.model, observe)
    }

    fn apply_live_model_selection_for_model(
        &mut self,
        selection: &LiveModelSelection,
        recorded_model: &str,
        observe: &mut dyn FnMut(Notification<'_>),
    ) -> Result<()> {
        let existing = self.model_selection();
        let same_model = existing
            .as_ref()
            .is_some_and(|(model, _)| model == recorded_model)
            && self.model_provider() == selection.provider.as_deref();
        let same_thinking = existing.as_ref().and_then(|(_, level)| level.as_deref())
            == selection.thinking.as_deref();
        let before = self.records().len();
        if !(same_model && same_thinking) {
            if same_model && let Some(thinking) = selection.thinking.as_deref() {
                self.select_thinking_level(
                    selection.provider.as_deref(),
                    recorded_model,
                    thinking,
                )?;
            } else {
                self.select_provider_model(
                    selection.provider.as_deref(),
                    recorded_model,
                    selection.thinking.as_deref(),
                )?;
            }
        }
        self.record_request_identity(&selection.request_provider, &selection.model)?;
        observe_selection(self, before, selection, recorded_model, observe);
        Ok(())
    }
}
