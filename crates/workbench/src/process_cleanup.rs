//! Own native subprocesses until their parent has joined them.
use std::process::ExitStatus;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pi_rs::{CancellationToken, Error, Result};
use process_wrap::tokio::{ChildWrapper, CommandWrap};

#[derive(Clone, Default)]
pub struct Children {
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    sealed: bool,
    children: Vec<Process>,
}

#[derive(Clone)]
pub(crate) struct Process {
    child: Arc<tokio::sync::Mutex<Option<Box<dyn ChildWrapper>>>>,
    cancel: CancellationToken,
}

pub fn owns_kill_target(child: &dyn ChildWrapper) -> bool {
    // On Windows the Job Object still owns descendants after the leader exits.
    // On Unix a process group ID is only safe while the leader is unreaped.
    cfg!(windows) || child.id().is_some()
}

impl Children {
    pub fn adopt(&self, mut child: Box<dyn ChildWrapper>) {
        let mut state = self.state.lock().expect("owned subprocesses");
        if state.sealed {
            let _ = child.start_kill();
        } else {
            state.children.push(Process::new(child));
        }
    }

    pub(crate) fn spawn<T>(
        &self,
        mut command: CommandWrap,
        take_pipes: impl FnOnce(&mut dyn ChildWrapper) -> T,
    ) -> Result<(Process, T)> {
        let mut state = self.state.lock().expect("owned subprocesses");
        if state.sealed {
            return Err(Error::Cancelled);
        }
        let mut child = command.spawn()?;
        let pipes = take_pipes(child.as_mut());
        let process = Process::new(child);
        state.children.push(process.clone());
        Ok((process, pipes))
    }

    pub async fn finish(self) -> Result<()> {
        let children = {
            let mut state = self.state.lock().expect("owned subprocesses");
            state.sealed = true;
            std::mem::take(&mut state.children)
        };
        for process in &children {
            process.cancel.cancel();
        }
        let results = futures_util::future::join_all(children.iter().map(Process::terminate)).await;
        results
            .into_iter()
            .find_map(|result| result.err())
            .map_or(Ok(()), |error| {
                Err(Error::Config(format!(
                    "Could not reap owned subprocess: {error}"
                )))
            })
    }
}

impl Process {
    fn new(child: Box<dyn ChildWrapper>) -> Self {
        Self {
            child: Arc::new(tokio::sync::Mutex::new(Some(child))),
            cancel: CancellationToken::new(),
        }
    }

    pub(crate) async fn wait(&self) -> Result<ExitStatus> {
        let mut owned = self.child.lock().await;
        let child = owned.as_mut().ok_or(Error::Cancelled)?;
        let status = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => return Err(Error::Cancelled),
            status = child.wait() => status?,
        };
        owned.take();
        Ok(status)
    }

    pub(crate) async fn terminate(&self) -> std::io::Result<()> {
        let mut owned = self.child.lock().await;
        Self::kill_and_reap(&mut owned).await
    }

    /// Give a stdio server time to honor EOF before terminating its group/job.
    pub(crate) async fn close_stdio(&self) -> std::io::Result<()> {
        let mut owned = self.child.lock().await;
        if let Some(child) = owned.as_mut() {
            let eof =
                tokio::time::timeout(Duration::from_secs(1), observe_exit(child.as_mut())).await;
            #[cfg(unix)]
            if eof.is_err() && child.signal(libc::SIGTERM).is_ok() {
                let _ =
                    tokio::time::timeout(Duration::from_millis(500), observe_exit(child.as_mut()))
                        .await;
            }
            #[cfg(not(unix))]
            let _ = eof;
        }
        Self::kill_and_reap(&mut owned).await
    }

    /// Fallback for a dropped transport. Explicit shutdown still joins the child.
    pub(crate) fn signal_on_drop(&self) {
        if let Ok(mut owned) = self.child.try_lock()
            && let Some(child) = owned.as_mut()
            && owns_kill_target(child.as_ref())
        {
            let _ = child.start_kill();
        }
    }

    async fn kill_and_reap(owned: &mut Option<Box<dyn ChildWrapper>>) -> std::io::Result<()> {
        let Some(child) = owned.as_mut() else {
            return Ok(());
        };
        // Keep the leader unreaped until after signaling, including when it
        // has already exited and only descendants are left in the group.
        if owns_kill_target(child.as_ref())
            && let Err(error) = child.start_kill()
            && child.inner_mut().try_wait()?.is_none()
        {
            // If the group signal fails, still terminate the direct child.
            child.inner_mut().start_kill().map_err(|_| error)?;
        }
        child.wait().await?;
        owned.take();
        Ok(())
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
async fn observe_exit(child: &mut dyn ChildWrapper) -> std::io::Result<()> {
    let Some(pid) = child.id() else {
        return Ok(());
    };
    loop {
        {
            // WNOWAIT lets us observe EOF-driven exit without releasing the PGID.
            let mut info = std::mem::MaybeUninit::<libc::siginfo_t>::zeroed();
            let status = unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid as _,
                    info.as_mut_ptr(),
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            };
            if status == -1 {
                let error = std::io::Error::last_os_error();
                if error.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error);
            }
            if unsafe { info.assume_init().si_pid() } != 0 {
                return Ok(());
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(windows)]
async fn observe_exit(child: &mut dyn ChildWrapper) -> std::io::Result<()> {
    // Waiting on the leader leaves the Job Object available for termination.
    child.inner_mut().wait().await.map(|_| ())
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
async fn observe_exit(_child: &mut dyn ChildWrapper) -> std::io::Result<()> {
    std::future::pending().await
}
