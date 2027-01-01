//! Read-only Git package notices for native interactive startup.
use super::{Cli, Installed, config, configured_resource_declarations, git_reference, index, key};
use futures_util::{StreamExt, stream};
use pi_rs::CancellationToken;
use pi_rs_coding_agent::{package_install::cli::run_git_update_probe, process_cleanup::Children};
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
    // The user may relocate the whole cache. Anchor checkout validation at
    // its resolved root, keeping the index and checkout checks below it.
    let Ok(cache) = dunce::canonicalize(config::agent_dir().join("packages")) else {
        return Vec::new();
    };
    if !cache
        .join("index.json")
        .symlink_metadata()
        .is_ok_and(|file| file.is_file())
    {
        return Vec::new();
    }
    let Ok(installed) = index() else {
        return Vec::new();
    };
    installed_candidates(args, &cache, &installed, cancel, deadline)
}

fn installed_candidates(
    args: &Cli,
    cache: &Path,
    installed: &serde_json::Map<String, serde_json::Value>,
    cancel: &CancellationToken,
    deadline: std::time::Instant,
) -> Vec<Candidate> {
    // The check only needs a valid checkout and its manifest. Loading all
    // resources again would walk the entire package tree during shutdown.
    let active = || !cancel.is_cancelled() && std::time::Instant::now() < deadline;
    let available = |source: &str| {
        if !active() || !source.starts_with("git:") {
            return false;
        }
        let Some(value) = installed.get(&key(source)) else {
            return false;
        };
        let Some(root) = value["root"].as_str().map(Path::new) else {
            return false;
        };
        value["source"] == source
            && root.is_dir()
            && super::local_startup_manifest(root)
                .is_ok_and(|(manifest, _)| super::manifest_pi(&manifest).is_ok())
    };
    // Temporary -e sources do not shadow configured packages in the notice.
    let Ok(declarations) =
        configured_resource_declarations(args, args.trusted, &BTreeSet::new(), available)
    else {
        return Vec::new();
    };
    let mut seen = BTreeSet::new();
    declarations
        .iter()
        .take_while(|_| active())
        // A project delta can retain user declarations for separate cached
        // revisions. The full source identifies the checkout, including its pin.
        .filter(|&entry| seen.insert(entry.source.as_str()))
        .filter_map(|entry| candidate(&entry.source, cache, installed))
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

#[cfg(test)]
mod tests {
    use super::super::{PackageResources, resources};
    use super::*;
    use clap::Parser;
    use serde_json::json;

    #[test]
    fn package_update_notice_respects_the_first_usable_project_delta() {
        const CHILD: &str = "PI_RS_PACKAGE_NOTICE_TEST_HOME";
        let Some(home) = std::env::var_os(CHILD) else {
            let tmp = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    concat!(
                        "packages::package_update_notice::tests::",
                        "package_update_notice_respects_the_first_usable_project_delta"
                    ),
                    "--nocapture",
                ])
                .env(CHILD, tmp.path())
                .env("PI_RS_HOME", tmp.path())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        };
        let home = dunce::canonicalize(home).unwrap();
        let cache = home.join("packages");
        let mut args = Cli::parse_from(["pi"]);
        args.trusted = true;
        args.workspace = home.join("project");
        // The untrusted case below checks the cache against the actual
        // workspace directory, just as it does during a terminal launch.
        std::fs::create_dir(&args.workspace).unwrap();
        let source = "git:https://example.invalid/team/repo.git";
        let pin = format!("{source}#v1");
        let user = json!([pin, source, source]);
        let delta = json!({"source": format!("{source}#project"), "autoload": false});
        let set_packages = |args: &mut Cli, user: &serde_json::Value, project: serde_json::Value| {
            args.settings = serde_json::from_value(json!({
                "value": {},
                "resource_layers": [
                    [config::agent_dir(), {"packages": user}],
                    [args.workspace.join(".pi"), {"packages": project}]
                ],
                "diagnostics": [],
                "live_auto_retry": null,
                "live_auto_compaction": null
            }))
            .unwrap();
        };
        set_packages(&mut args, &user, json!([delta]));

        let skill_path = |root: &Path, name: &str| root.join("skills").join(name).join("SKILL.md");
        let checkout = |source: &str, skills: &[&str]| {
            let root = cache.join(key(source)).join("install-fixture/source");
            let git = root.join(".git");
            std::fs::create_dir_all(git.join("objects")).unwrap();
            std::fs::write(git.join("config"), "").unwrap();
            std::fs::write(git.join("HEAD"), "").unwrap();
            std::fs::write(root.join("pi-package.json"), "{}").unwrap();
            let skills = skills
                .iter()
                .map(|name| {
                    let path = skill_path(&root, name);
                    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                    std::fs::write(
                        &path,
                        format!("---\nname: {name}\ndescription: Fixture skill\n---\n"),
                    )
                    .unwrap();
                    path
                })
                .collect();
            Installed {
                source: source.to_owned(),
                root,
                version: None,
                resources: PackageResources {
                    skills,
                    ..PackageResources::default()
                },
            }
        };
        let pinned = checkout(&pin, &["shared"]);
        let unpinned = checkout(source, &["shared", "latest"]);
        let shared = skill_path(&pinned.root, "shared");
        let latest = skill_path(&unpinned.root, "latest");
        let installed = [&pinned, &unpinned]
            .into_iter()
            .map(|package| (key(&package.source), serde_json::to_value(package).unwrap()))
            .collect();
        std::fs::write(
            cache.join("index.json"),
            serde_json::to_vec(&installed).unwrap(),
        )
        .unwrap();

        let cancel = CancellationToken::new();
        let deadline = std::time::Instant::now() + CHECK_TIMEOUT;
        let select = |args: &Cli, deadline| {
            installed_candidates(args, &cache, &installed, &cancel, deadline)
        };
        let assert_unpinned = |args: &Cli| {
            let selected = select(args, deadline);
            assert_eq!(selected.len(), 1);
            assert_eq!(selected[0].git_dir, unpinned.root.join(".git"));
            assert_eq!(selected[0].name, "example.invalid/team/repo");
        };

        // A project delta retains both cached user revisions. The pinned
        // checkout wins for the shared resource and the unpinned skill still loads.
        assert_eq!(
            resources(&args).unwrap().skills,
            [shared.clone(), latest.clone()]
        );
        assert_unpinned(&args);

        let mut excluding_delta = delta.clone();
        excluding_delta["skills"] = json!(["-skills/shared/SKILL.md"]);
        set_packages(&mut args, &user, json!([excluding_delta]));
        assert_eq!(resources(&args).unwrap().skills, std::slice::from_ref(&latest));
        assert_unpinned(&args);

        // A transient pin leaves the configured unpinned checkout eligible.
        let mut transient = args.clone();
        transient.extensions.push(pin.clone());
        assert_unpinned(&transient);

        // An unpinned index entry cannot use the pinned checkout as its cache.
        let mut aliased = installed.clone();
        aliased.get_mut(&key(source)).unwrap()["root"] = json!(pinned.root);
        assert!(installed_candidates(&args, &cache, &aliased, &cancel, deadline).is_empty());

        // Ignoring an untrusted delta leaves the first user declaration in effect.
        args.trusted = false;
        assert_eq!(resources(&args).unwrap().skills, std::slice::from_ref(&shared));
        assert!(select(&args, deadline).is_empty());

        // The last project declaration replaces the delta and shadows the user source.
        args.trusted = true;
        set_packages(
            &mut args,
            &json!([source]),
            json!([delta, {"source": pin, "autoload": true}]),
        );
        assert_eq!(resources(&args).unwrap().skills, std::slice::from_ref(&shared));
        assert!(select(&args, deadline).is_empty());

        // A missing pin makes the delta and user declarations share one checkout.
        set_packages(&mut args, &user, json!([excluding_delta]));
        std::fs::rename(cache.join(key(&pin)), cache.join("old-pin")).unwrap();
        assert_eq!(resources(&args).unwrap().skills, [latest]);
        assert_unpinned(&args);

        #[cfg(unix)]
        {
            let relocated = home.join("relocated");
            std::fs::rename(&cache, &relocated).unwrap();
            std::os::unix::fs::symlink(&relocated, &cache).unwrap();
            let selected = candidates(&args, &cancel, deadline);
            assert_eq!(selected.len(), 1);
            assert_eq!(selected[0].git_dir, dunce::canonicalize(unpinned.root.join(".git")).unwrap());

            // Only the cache root can be relocated, not an indexed checkout.
            let checkout = cache.join(key(source));
            let other = home.join("other");
            std::fs::rename(&checkout, &other).unwrap();
            std::os::unix::fs::symlink(other, checkout).unwrap();
            assert!(candidates(&args, &cancel, deadline).is_empty());
        }

        assert!(select(&args, std::time::Instant::now()).is_empty());
        cancel.cancel();
        assert!(select(&args, deadline).is_empty());
    }
}
