//! Read-only Git package notices for native interactive startup.
use super::{
    Cli, Installed, config, configured_resource_declarations, git_reference, index, key,
    source_identity,
};
use futures_util::{StreamExt, stream};
use pi_rs::CancellationToken;
use pi_rs_workbench::{package_install::cli::run_git_update_probe, process_cleanup::Children};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::{process::Command, task::JoinHandle};

const CONCURRENCY: usize = 4;
const CHECK_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Default)]
pub(crate) struct StartupCheck {
    cancel: CancellationToken,
    task: Option<JoinHandle<Vec<String>>>,
}

impl StartupCheck {
    pub(crate) fn start(&mut self, args: &Cli) {
        if args.offline || self.cancel.is_cancelled() {
            return;
        }
        let args = args.clone();
        let cancel = self.cancel.clone();
        // The TUI synchronously polls terminal input on a current-thread runtime.
        self.task = Some(tokio::task::spawn_blocking(move || {
            if cancel.is_cancelled() {
                return Vec::new();
            }
            let deadline = std::time::Instant::now() + CHECK_TIMEOUT;
            let candidates = candidates(&args, &cancel, deadline);
            if candidates.is_empty()
                || cancel.is_cancelled()
                || std::time::Instant::now() >= deadline
            {
                return Vec::new();
            }
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map(|runtime| runtime.block_on(check(candidates, &cancel, deadline.into())))
                .unwrap_or_default()
        }));
    }

    pub(crate) fn cancel(&self) {
        self.cancel.cancel();
    }

    pub(crate) async fn take_ready(&mut self) -> Vec<String> {
        if self.task.as_ref().is_some_and(JoinHandle::is_finished)
            && let Some(task) = self.task.take()
            && let Ok(names) = task.await
            && !self.cancel.is_cancelled()
        {
            return names;
        }
        Vec::new()
    }

    pub(crate) async fn finish(&mut self) {
        self.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for StartupCheck {
    fn drop(&mut self) {
        self.cancel();
    }
}

struct Candidate {
    git_dir: PathBuf,
    url: String,
    name: String,
    transport: String,
}

fn candidates(
    args: &Cli,
    cancel: &CancellationToken,
    deadline: std::time::Instant,
) -> Vec<Candidate> {
    let agent = config::agent_dir();
    let Ok(agent_root) = dunce::canonicalize(&agent) else {
        return Vec::new();
    };
    let cache = agent_root.join("packages");
    if !cache.symlink_metadata().is_ok_and(|file| file.is_dir())
        || !cache
            .join("index.json")
            .symlink_metadata()
            .is_ok_and(|file| file.is_file())
    {
        return Vec::new();
    }
    let Ok(installed) = index() else {
        return Vec::new();
    };
    // Temporary -e sources do not shadow configured packages in the notice.
    let Ok(declarations) = configured_resource_declarations(args, &installed, &[]) else {
        return Vec::new();
    };
    let mut seen = BTreeSet::new();
    declarations
        .into_iter()
        .take_while(|_| !cancel.is_cancelled() && std::time::Instant::now() < deadline)
        .filter_map(|entry| {
            let candidate = candidate(&entry.source, &cache, &installed)?;
            seen.insert(source_identity(&entry.source))
                .then_some(candidate)
        })
        .collect()
}

fn candidate(
    source: &str,
    cache: &Path,
    installed: &serde_json::Map<String, serde_json::Value>,
) -> Option<Candidate> {
    let specification = source.strip_prefix("git:")?;
    let (url, _) = git_reference(specification);
    // An explicit ref, even HEAD, is a pin.
    if url != specification || url.contains(char::is_control) || url.contains(['?', '#', '\\']) {
        return None;
    }
    let repository = if let Some(address) = url.strip_prefix("git@")
        && !url.contains("://")
    {
        let (host, path) = if address.starts_with('[') {
            let (host, rest) = address.split_once(']')?;
            host[1..].parse::<std::net::Ipv6Addr>().ok()?;
            (&address[..host.len() + 1], rest.strip_prefix(':')?)
        } else {
            let (host, path) = address.split_once(':')?;
            if !host
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
            {
                return None;
            }
            (host, path)
        };
        if host.is_empty() || path.trim_matches('/').is_empty() || path.starts_with('-') {
            return None;
        }
        reqwest::Url::parse(&format!("ssh://{host}/{}", path.trim_start_matches('/'))).ok()?
    } else {
        let parsed = reqwest::Url::parse(url).ok()?;
        if !matches!(parsed.scheme(), "https" | "http" | "ssh" | "git")
            || parsed.host().is_none()
            || parsed.path().trim_matches('/').is_empty()
            || parsed.password().is_some()
            || (parsed.scheme() != "ssh" && !parsed.username().is_empty())
        {
            return None;
        }
        parsed
    };
    let path = repository.path().trim_matches('/');
    let path = path.strip_suffix(".git").unwrap_or(path);
    let host = repository.host_str()?;
    if path.is_empty() {
        return None;
    }
    let package_key = key(source);
    let package: Installed = serde_json::from_value(installed.get(&package_key)?.clone()).ok()?;
    if package.source != source {
        return None;
    }
    let generation = package.root.parent()?.file_name()?.to_str()?;
    if package.root.file_name()? != "source" || !generation.starts_with("install-") {
        return None;
    }
    let expected = cache.join(package_key).join(generation).join("source");
    let git_dir = expected.join(".git");
    if dunce::canonicalize(&package.root).ok()? != expected
        || dunce::canonicalize(&git_dir).ok()? != git_dir
        || !git_dir.is_dir()
        || !git_dir.join("config").symlink_metadata().ok()?.is_file()
        || !git_dir.join("HEAD").symlink_metadata().ok()?.is_file()
        || !git_dir.join("objects").symlink_metadata().ok()?.is_dir()
        || !matches!(
            git_dir.join("commondir").symlink_metadata(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound
        )
    {
        return None;
    }
    let (manifest, _) = super::local_startup_manifest(&expected).ok()?;
    super::manifest_pi(&manifest).ok()?;
    Some(Candidate {
        git_dir,
        url: url.to_owned(),
        name: format!("{host}/{path}"),
        transport: repository.scheme().to_owned(),
    })
}

async fn check(
    candidates: Vec<Candidate>,
    cancel: &CancellationToken,
    deadline: tokio::time::Instant,
) -> Vec<String> {
    // Git must not discover local configuration for the remote command.
    let Ok(directory) = tempfile::tempdir() else {
        return Vec::new();
    };
    let Ok(directory_path) = dunce::canonicalize(directory.path()) else {
        return Vec::new();
    };
    let children = Children::default();
    let mut names = Vec::new();
    {
        let children = &children;
        let directory = &directory_path;
        let checks = stream::iter(candidates.into_iter().enumerate())
            .map(|(position, candidate)| async move {
                available_update(&candidate, directory, children)
                    .await
                    .then_some((position, candidate.name))
            })
            .buffer_unordered(CONCURRENCY);
        tokio::pin!(checks);
        let deadline = tokio::time::sleep_until(deadline);
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = &mut deadline => break,
                name = checks.next() => match name {
                    Some(Some(name)) => names.push(name),
                    Some(None) => (),
                    None => break,
                },
            }
        }
    }
    // Dropping pending captures transfers each still-owned process group here.
    let _ = children.finish().await;
    names.sort_unstable_by_key(|(position, _)| *position);
    names.into_iter().map(|(_, name)| name).collect()
}

async fn available_update(candidate: &Candidate, directory: &Path, children: &Children) -> bool {
    let mut config = git(directory);
    config
        .args(["config", "--no-includes", "--file"])
        .arg(candidate.git_dir.join("config"))
        .args(["--get-all", "remote.origin.url"]);
    let Ok(origin) = run_git_update_probe(config, children).await else {
        return false;
    };
    let origin = origin.strip_suffix(b"\n").unwrap_or(&origin);
    let origin = origin.strip_suffix(b"\r").unwrap_or(origin);
    if origin != candidate.url.as_bytes() {
        return false;
    }

    let mut local = git(directory);
    local
        .arg("--git-dir")
        .arg(&candidate.git_dir)
        .args(["rev-parse", "--verify", "HEAD^{commit}"]);
    let Ok(local) = run_git_update_probe(local, children).await else {
        return false;
    };
    let Some(local) = commit(&local) else {
        return false;
    };

    // Fresh native installs reconcile against the remote default HEAD.
    let mut remote = git(directory);
    if matches!(candidate.transport.as_str(), "http" | "https") {
        for key in [
            "http_proxy",
            "HTTP_PROXY",
            "https_proxy",
            "HTTPS_PROXY",
            "all_proxy",
            "ALL_PROXY",
            "no_proxy",
            "NO_PROXY",
        ] {
            if let Some(value) = std::env::var_os(key) {
                remote.env(key, value);
            }
        }
    }
    remote
        .env("GIT_ALLOW_PROTOCOL", &candidate.transport)
        .args([
            "-c",
            "http.followRedirects=false",
            "ls-remote",
            "--exit-code",
            "--",
        ])
        .args([candidate.url.as_str(), "HEAD"]);
    let Ok(remote) = run_git_update_probe(remote, children).await else {
        return false;
    };
    let mut heads = remote.split(|byte| *byte == b'\n').filter_map(|line| {
        line.trim_ascii_end()
            .strip_suffix(b"\tHEAD")
            .and_then(commit)
    });
    let (Some(remote), None) = (heads.next(), heads.next()) else {
        return false;
    };
    local.len() == remote.len() && !local.eq_ignore_ascii_case(remote)
}

fn commit(output: &[u8]) -> Option<&[u8]> {
    let output = output.trim_ascii_end();
    (matches!(output.len(), 40 | 64) && output.iter().all(u8::is_ascii_hexdigit)).then_some(output)
}

fn git(directory: &Path) -> Command {
    let mut command = Command::new("git");
    command.env_clear().current_dir(directory);
    // Preserve executable lookup, Windows startup, and non-interactive SSH agent access.
    for key in [
        "PATH",
        "SystemRoot",
        "WINDIR",
        "HOME",
        "USERPROFILE",
        "SSH_AUTH_SOCK",
    ] {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
    command
        .env(
            "GIT_CEILING_DIRECTORIES",
            directory.parent().expect("temporary directory parent"),
        )
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env(
            "GIT_CONFIG_GLOBAL",
            if cfg!(windows) { "NUL" } else { "/dev/null" },
        )
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_ALLOW_PROTOCOL", "");
    command
}
