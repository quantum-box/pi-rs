//! The few `git` calls the pack's extensions make in the workspace.
use std::path::Path;
use std::time::Duration;

use pi_rs_core::ExtensionResult;
use pi_rs_extensions::{ExecOptions, exec_command};

const TIMEOUT: Duration = Duration::from_secs(30);

/// Standard output of a successful run, or what `git` said went wrong.
pub(crate) async fn git(workspace: &Path, arguments: &[&str]) -> ExtensionResult<String> {
    let arguments: Vec<String> = arguments.iter().map(|&word| word.to_owned()).collect();
    let run = exec_command(
        "git",
        &arguments,
        workspace,
        &ExecOptions {
            timeout: Some(TIMEOUT),
            max_buffer: Some(4 * 1024 * 1024),
            ..Default::default()
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    if run.killed {
        Err("git timed out".into())
    } else if run.code != 0 {
        Err(run.stderr.trim().to_owned())
    } else {
        Ok(run.stdout)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A repository with one committed file, `tracked.txt`.
    pub(crate) async fn repository() -> tempfile::TempDir {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path();
        std::fs::write(path.join("tracked.txt"), "one\n").unwrap();
        for arguments in [
            &["init", "--quiet"][..],
            &["config", "user.name", "test"],
            &["config", "user.email", "test@example.invalid"],
            &["config", "core.autocrlf", "false"],
            &["config", "commit.gpgsign", "false"],
            &["add", "tracked.txt"],
            &["commit", "--quiet", "-m", "first"],
        ] {
            git(path, arguments).await.unwrap();
        }
        directory
    }
}
