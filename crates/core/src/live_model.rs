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
type PendingSelection = (Arc<LiveModelSelection>, SelectionCompletion);

#[derive(Clone)]
pub(crate) struct StagedSelection {
    pub selection: Arc<LiveModelSelection>,
    pub journaled: bool,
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
        self.stage(selection, false);
    }

    fn stage(&self, selection: Arc<LiveModelSelection>, journaled: bool) {
        *self.0.selection.lock().expect("live model control") = Some(StagedSelection {
            selection,
            journaled,
        });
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
        let mut pending = self.0.pending.lock().expect("pending live model");
        if pending.is_some() {
            return Err(crate::Error::Config(
                "a model selection is already pending".into(),
            ));
        }
        *pending = Some((selection, Box::new(complete)));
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
        let Some((selection, complete)) = self.take_pending() else {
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
                &selection.model,
                selection.thinking.as_deref().unwrap_or("off"),
            );
            for record in &session.records()[before..] {
                observe(Notification::Committed(record));
            }
            result
        };
        complete(result.map(|()| {
            self.stage(selection, true);
            session.extension_states()
        }));
    }

    #[doc(hidden)]
    pub fn reject_pending(&self, error: crate::Error) {
        if let Some((_, complete)) = self.take_pending() {
            complete(Err(error));
        }
    }

    fn take_pending(&self) -> Option<PendingSelection> {
        self.0.pending.lock().expect("pending live model").take()
    }
}

thread_local! {
    static REQUEST_THINKING: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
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
        let existing = self.model_selection();
        let same_model = existing
            .as_ref()
            .is_some_and(|(model, _)| model == &selection.model)
            && self.model_provider() == selection.provider.as_deref();
        let same_thinking = existing.as_ref().and_then(|(_, level)| level.as_deref())
            == selection.thinking.as_deref();
        let before = self.records().len();
        if !(same_model && same_thinking) {
            if same_model && let Some(thinking) = selection.thinking.as_deref() {
                self.select_thinking_level(
                    selection.provider.as_deref(),
                    &selection.model,
                    thinking,
                )?;
            } else {
                self.select_provider_model(
                    selection.provider.as_deref(),
                    &selection.model,
                    selection.thinking.as_deref(),
                )?;
            }
        }
        self.record_request_identity(&selection.request_provider, &selection.model)?;
        for record in &self.records()[before..] {
            observe(Notification::Committed(record));
        }
        Ok(())
    }
}
