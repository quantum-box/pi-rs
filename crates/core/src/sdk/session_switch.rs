//! Hook-aware replacement of an owned SDK session.
use super::*;

enum Replacement<'a> {
    New(Option<&'a Path>),
    Resume(&'a Path),
}

impl AgentSession {
    /// Replace the current session with an empty one using the host's builder.
    ///
    /// The source can veto the switch with `Error::Cancelled` before the SDK
    /// creates the destination. `None` creates an in-memory journal. A file
    /// destination must be unused.
    ///
    /// This uses the lifecycle and handoff rules of [Self::switch_session_with_hooks].
    pub async fn new_session_with_hooks(
        &mut self,
        builder: SessionBuilder,
        destination: Option<&Path>,
    ) -> Result<()> {
        self.replace_session(builder, Replacement::New(destination))
            .await
    }

    /// Replace the current session with an existing native journal.
    ///
    /// The source can veto the switch with `Error::Cancelled` before the SDK
    /// opens the destination. The host supplies the new session's model,
    /// extensions, and UI through the builder.
    ///
    /// The source must be idle with its pending journal work settled. A veto
    /// or a destination preparation error leaves it active.
    /// Once the destination is installed, source shutdown completes before
    /// destination startup. An error or dropped future after installation
    /// leaves the destination active. Its next operation can finish pending
    /// startup. Acquire new controls and event subscriptions after a switch.
    pub async fn switch_session_with_hooks(
        &mut self,
        builder: SessionBuilder,
        path: &Path,
    ) -> Result<()> {
        self.replace_session(builder, Replacement::Resume(path))
            .await
    }

    async fn replace_session(
        &mut self,
        builder: SessionBuilder,
        replacement: Replacement<'_>,
    ) -> Result<()> {
        self.start().await?;
        let order = self.control.input_order.try_acquire()?;
        let (reason, start_reason, shutdown_reason, before_target) = match replacement {
            Replacement::New(_) => (
                crate::SessionSwitchReason::New,
                crate::SessionStartReason::New,
                crate::SessionShutdownReason::New,
                None,
            ),
            Replacement::Resume(path) => (
                crate::SessionSwitchReason::Resume,
                crate::SessionStartReason::Resume,
                crate::SessionShutdownReason::Resume,
                Some(path.to_owned()),
            ),
        };
        let needs_drain = {
            let mut journal = self.journal()?;
            journal.ensure_idle_extension_work("resume pending session work before switching")?;
            let events = self.events.as_ref().expect("open session");
            let transition = crate::BeforeSessionTransition::Switch {
                reason,
                target_session_file: before_target,
            };
            let mut observe = |event: crate::Notification<'_>| {
                self.control.observe(&event);
                emit(events, &event);
            };
            let cancelled = tokio::select! {
                biased;
                _ = self.control.shutdown.cancelled() => return Err(Error::Cancelled),
                result = self.registry.session_transition_cancelled_in_session(
                    &transition,
                    &mut journal,
                    self.limits.tool_timeout,
                    &mut observe,
                ) => result?,
            };
            if cancelled {
                return Err(Error::Cancelled);
            }
            journal.pending_custom_trigger().is_some()
        };
        let order = if needs_drain {
            // A run triggered by the hook must be able to submit cloned controls.
            drop(order);
            self.drain_idle_triggers().await?;
            let order = self.control.input_order.try_acquire()?;
            self.journal()?
                .ensure_idle_extension_work("resume pending session work before switching")?;
            order
        } else {
            order
        };
        if self.control.shutdown.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let (journal, path) = match replacement {
            Replacement::New(path) => (
                Session::with_store(MemoryStore::default())?,
                path.map(std::path::absolute).transpose()?,
            ),
            Replacement::Resume(path) => {
                let path = std::path::absolute(path)?;
                (Session::open_existing(&path)?, Some(path))
            }
        };
        if journal.session_id() == self.session_id {
            return Err(Error::Session(
                "destination has the active session's journal ID".into(),
            ));
        }
        let mut next = builder.build(journal)?;
        if !next.model_identity_resolved {
            let journal = next.journal()?;
            let (_, model, _) = journal
                .model_identity_at(journal.head())
                .expect("unresolved journal model");
            return Err(Error::Config(format!(
                "destination session requires a registered model client for {model}",
            )));
        }
        let next_order = next.control.input_order.try_acquire()?;
        if self.control.shutdown.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if let (Replacement::New(_), Some(path)) = (replacement, &path) {
            next.journal()?.publish_and_bind_snapshot(path)?;
        }
        next.session_file = path;
        *next
            .control
            .owner
            .pending_start
            .lock()
            .expect("session startup") =
            Some(PendingStart::new(start_reason, self.session_file.clone()));

        // A dropped transition waiter releases the owned borrow. Keep the
        // replacement's startup admission blocked until source teardown ends.
        let shutdown = self.begin_close(
            Ok(()),
            shutdown_reason,
            next.session_file.clone(),
            Some(next_order),
        );
        *self = next;
        drop(order);

        let shutdown_result = shutdown
            .await
            .map_err(|_| Error::Session("session shutdown task did not complete".into()))
            .and_then(|result| result);
        let start_result = self.start().await;
        shutdown_result.and(start_result)
    }
}
