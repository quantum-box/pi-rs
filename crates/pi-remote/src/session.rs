//! One session as the hub sees it, and the `pi --mode rpc` child that advances
//! it while no terminal has it open.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use indexmap::IndexMap;
use pi_rs_core::{Error, Result};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::approval;
use crate::transcript::{Call, Transcript, describe};

/// Who advances the session. Never two at once.
pub(crate) enum Driver {
    None,
    Child(mpsc::UnboundedSender<Value>),
    /// A child that was told to finish and may still write the file.
    Closing,
    /// The local connection of the terminal that has it open.
    Terminal(u64),
}

pub(crate) struct Asked {
    /// Identifier of the dialog in the worker.
    pub dialog: Value,
    pub shown: Value,
    pub complete: bool,
    /// Changes a file inside the session's folder and nothing else.
    pub file_change: bool,
    pub since: Instant,
}

pub(crate) struct Live {
    pub id: String,
    pub path: PathBuf,
    pub folder: PathBuf,
    pub transcript: Transcript,
    pub driver: Driver,
    pub running: bool,
    pub asked: IndexMap<String, Asked>,
    /// The person allowed all file changes of this session.
    pub allows_changes: bool,
    pub used: Instant,
    /// A message was handed over and its run has not been reported yet.
    pub prompted: Option<Instant>,
}

impl Live {
    pub fn load(path: &Path) -> Result<Self> {
        let session = pi_rs_core::Session::snapshot(path)?;
        if session.host_binding().is_some() {
            return Err(Error::Session("this session belongs to a host".into()));
        }
        let folder = session
            .working_directory()
            .map(PathBuf::from)
            .filter(|folder| folder.is_absolute())
            .ok_or_else(|| Error::Session("this session has no folder".into()))?;
        Ok(Self {
            id: session.session_id().to_string(),
            path: path.into(),
            folder,
            transcript: Transcript::from_session(&session),
            driver: Driver::None,
            running: false,
            asked: IndexMap::new(),
            allows_changes: false,
            used: Instant::now(),
            prompted: None,
        })
    }

    /// Whether ending its process could lose work.
    pub fn busy(&self) -> bool {
        self.running
            || self
                .prompted
                .is_some_and(|since| since.elapsed() < Duration::from_secs(10))
    }

    pub fn state(&self) -> &'static str {
        if !self.asked.is_empty() {
            "waiting"
        } else if self.running {
            "running"
        } else {
            "idle"
        }
    }

    pub fn emit_state(&mut self) {
        let state = self.state();
        self.transcript.emit(json!({"type":"state","state":state}));
    }

    pub fn summary(&self) -> Value {
        summary(
            &self.id,
            self.transcript.title.as_deref(),
            &self.folder,
            self.path
                .metadata()
                .and_then(|metadata| metadata.modified())
                .ok(),
            self.state(),
            matches!(self.driver, Driver::Terminal(_)),
        )
    }

    fn changes_only_a_file(&self, tool: &str, args: &Value) -> bool {
        approval::changes_files(tool)
            && args["path"]
                .as_str()
                .is_some_and(|path| inside(&self.folder, path))
    }

    /// Whether the phone allowed this kind of call for the session.
    pub fn covers(&self, message: &str) -> bool {
        serde_json::from_str::<Value>(message).is_ok_and(|request| {
            let tool = request["toolName"].as_str().unwrap_or_default();
            let file_change = self.changes_only_a_file(tool, &request["args"]);
            approval::allowed_for_session(file_change, self.allows_changes)
        })
    }

    /// Record a permission dialog. Returns the answer when none is needed.
    pub fn ask(&mut self, dialog: Value, message: &str) -> Option<bool> {
        let Ok(request) = serde_json::from_str::<Value>(message) else {
            return Some(false);
        };
        let tool = request["toolName"].as_str().unwrap_or("tool").to_owned();
        let args = &request["args"];
        let file_change = self.changes_only_a_file(&tool, args);
        if approval::allowed_for_session(file_change, self.allows_changes) {
            return Some(true);
        }
        let complete = !(args.as_object().is_some_and(|fields| fields.len() == 1)
            && args["truncated"].is_string());
        let folder = self.folder.clone();
        let Call {
            title,
            detail,
            diff,
        } = describe(&tool, args, |path| current(&folder, path));
        let id = uuid::Uuid::new_v4().to_string();
        let shown = json!({
            "id":id,"tool":tool,"title":title,"detail":detail,"diff":diff,
            "folder":self.folder,"complete":complete,
            "can_allow_session":complete && file_change,
            "expires_at":chrono::Utc::now().timestamp_millis()
                + i64::try_from(approval::TIMEOUT.as_millis()).unwrap_or(0)
        });
        self.transcript
            .emit(json!({"type":"approval","approval":shown}));
        self.asked.insert(
            id,
            Asked {
                dialog,
                shown,
                complete,
                file_change,
                since: Instant::now(),
            },
        );
        self.emit_state();
        None
    }

    /// Close a request. Returns its dialog if it was still open.
    pub fn close(&mut self, id: &str, decision: &str, by: &str) -> Option<Value> {
        let asked = self.asked.shift_remove(id)?;
        self.transcript
            .emit(json!({"type":"approval_done","id":id,"decision":decision,"by":by}));
        self.emit_state();
        Some(asked.dialog)
    }

    pub fn close_dialog(&mut self, dialog: &Value, decision: &str, by: &str) {
        let id = self
            .asked
            .iter()
            .find(|(_, asked)| &asked.dialog == dialog)
            .map(|(id, _)| id.clone());
        if let Some(id) = id {
            self.close(&id, decision, by);
        }
    }

    /// The run ended, or whatever advanced the session went away.
    pub fn settle(&mut self) {
        let open: Vec<String> = self.asked.keys().cloned().collect();
        for id in open {
            self.close(&id, "expired", "system");
        }
        self.transcript.settle();
        if std::mem::take(&mut self.running) {
            self.emit_state();
        }
    }
}

/// Where the file tools of pi-rs would look for `path`.
fn resolve(folder: &Path, path: &str) -> Option<PathBuf> {
    if path.starts_with("file://") {
        return pi_rs_file_url::to_file_path(path).ok();
    }
    if path == "~" || path.starts_with("~/") {
        let home = PathBuf::from(std::env::var_os("HOME")?);
        return Some(home.join(path[1..].trim_start_matches('/')));
    }
    Some(folder.join(path))
}

/// Whether a write stays among the files the person allowed changes to. Links
/// are followed. Git's own directory can hold programs, so it is not covered.
/// `edit` also tries other spellings of a name, so each of them must stay.
fn inside(folder: &Path, path: &str) -> bool {
    pi_rs_file_url::tool_spellings(path)
        .iter()
        .all(|spelling| stays_inside(folder, spelling))
}

fn stays_inside(folder: &Path, path: &str) -> bool {
    use std::path::Component;
    let Ok(folder) = folder.canonicalize() else {
        return false;
    };
    let Some(path) = resolve(&folder, path) else {
        return false;
    };
    if path
        .components()
        .any(|part| matches!(part, Component::ParentDir))
    {
        return false;
    }
    // The file and its last directories may not exist yet.
    let mut existing = path.as_path();
    while existing.symlink_metadata().is_err() {
        let Some(parent) = existing.parent() else {
            return false;
        };
        existing = parent;
    }
    let (Ok(real), Ok(rest)) = (existing.canonicalize(), path.strip_prefix(existing)) else {
        return false;
    };
    real.join(rest).strip_prefix(&folder).is_ok_and(|inner| {
        !inner
            .components()
            .any(|part| part.as_os_str().eq_ignore_ascii_case(".git"))
    })
}

/// The text a `write` replaces, when it is small enough to compare.
fn current(folder: &Path, path: &str) -> Option<String> {
    let path = resolve(folder, path)?;
    let metadata = path.metadata().ok()?;
    (metadata.is_file() && metadata.len() <= 1024 * 1024)
        .then(|| std::fs::read_to_string(path).ok())
        .flatten()
}

pub(crate) fn summary(
    id: &str,
    title: Option<&str>,
    folder: &Path,
    updated: Option<std::time::SystemTime>,
    state: &str,
    in_terminal: bool,
) -> Value {
    let updated = updated
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |time| u64::try_from(time.as_millis()).unwrap_or(0));
    json!({
        "id":id,"title":title.filter(|title| !title.is_empty()).unwrap_or("New session"),
        "folder":folder,"folder_name":folder_name(folder),
        "updated_at":updated,"state":state,"in_terminal":in_terminal
    })
}

pub(crate) fn folder_name(folder: &Path) -> String {
    folder.file_name().map_or_else(
        || folder.display().to_string(),
        |name| name.to_string_lossy().into_owned(),
    )
}

/// The type of the event for a child that ended without a single answer.
pub(crate) const NEVER_STARTED: &str = "never_started";

/// The first line of what a program said about its failure. The rest is read
/// too, so that the program never waits for us.
async fn first_words(mut errors: impl tokio::io::AsyncRead + Unpin) -> String {
    let mut start = Vec::new();
    let _ = (&mut errors).take(4096).read_to_end(&mut start).await;
    let _ = tokio::io::copy(&mut errors, &mut tokio::io::sink()).await;
    String::from_utf8_lossy(&start)
        .lines()
        .map(|line| {
            line.trim()
                .chars()
                .filter(|character| !character.is_control())
        })
        .map(|line| line.take(200).collect::<String>())
        .find(|line| !line.is_empty())
        .unwrap_or_default()
}

/// Start the process that advances a session for the phone. It always asks
/// before a tool changes anything.
pub(crate) fn spawn(
    pi: &Path,
    id: &str,
    folder: &Path,
    resume: bool,
    lines: impl Fn(Option<Value>) + Send + Sync + 'static,
) -> Result<mpsc::UnboundedSender<Value>> {
    let mut command = tokio::process::Command::new(pi);
    command
        .env(crate::hooks::CHILD_ENV, "1")
        .args(["--mode", "rpc", "--acp-permissions", "--workspace"])
        .arg(folder);
    if resume {
        command.arg(format!("--resume={id}"));
    } else {
        command.arg("--session-id").arg(id);
    }
    let mut child = command
        .current_dir(folder)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let errors = tokio::spawn(first_words(child.stderr.take().expect("piped stderr")));
    let mut stdin = child.stdin.take().expect("piped stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
    let (sender, mut commands) = mpsc::unbounded_channel::<Value>();
    tokio::spawn(async move {
        let writer = async move {
            while let Some(command) = commands.recv().await {
                if stdin
                    .write_all(format!("{command}\n").as_bytes())
                    .await
                    .is_err()
                    || stdin.flush().await.is_err()
                {
                    break;
                }
            }
            // Dropping stdin tells the child to finish.
        };
        let mut answered = false;
        let reader = async {
            let mut line = Vec::new();
            loop {
                line.clear();
                if !matches!(stdout.read_until(b'\n', &mut line).await, Ok(1..)) {
                    break;
                }
                if let Ok(value) = serde_json::from_slice(&line) {
                    answered = true;
                    lines(Some(value));
                }
            }
        };
        {
            tokio::pin!(reader);
            let ended = tokio::select! {
                () = &mut reader => true,
                () = writer => false,
            };
            if !ended {
                let _ = tokio::time::timeout(Duration::from_secs(10), reader).await;
            }
        }
        if tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .is_err()
        {
            let _ = child.kill().await;
        }
        // Something it left behind may still hold the pipe.
        let reason = tokio::time::timeout(Duration::from_secs(1), errors).await;
        if !answered && let Ok(Ok(reason)) = reason {
            lines(Some(json!({"type":NEVER_STARTED,"reason":reason})));
        }
        // Only now is the session file free for another process.
        lines(None);
    });
    Ok(sender)
}

struct Printed {
    success: bool,
    text: Vec<u8>,
}

/// Run Git without anything that could start another program, and read at most
/// a little more than `limit`.
async fn git(
    folder: &Path,
    arguments: &[&str],
    overrides: &[(String, &str)],
    limit: usize,
) -> std::result::Result<Printed, String> {
    use tokio::io::AsyncReadExt;
    let mut command = tokio::process::Command::new("git");
    command
        .args([
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.pager=cat",
            "--no-optional-locks",
        ])
        .args(arguments)
        .current_dir(folder)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_CONFIG_COUNT", overrides.len().to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    for (index, (key, value)) in overrides.iter().enumerate() {
        command
            .env(format!("GIT_CONFIG_KEY_{index}"), key)
            .env(format!("GIT_CONFIG_VALUE_{index}"), value);
    }
    let mut child = command
        .spawn()
        .map_err(|_| "git is not available".to_owned())?;
    let stdout = child.stdout.take().expect("piped stdout");
    let work = async {
        let mut text = Vec::new();
        let _ = stdout.take(limit as u64 + 1).read_to_end(&mut text).await;
        if text.len() > limit {
            let _ = child.kill().await;
            return Printed {
                success: true,
                text,
            };
        }
        let success = child.wait().await.is_ok_and(|status| status.success());
        Printed { success, text }
    };
    tokio::time::timeout(Duration::from_secs(20), work)
        .await
        .map_err(|_| "git did not answer".to_owned())
}

/// The current changes of a folder. The phone chooses no argument, and the
/// repository's diff settings cannot start a program.
pub(crate) async fn working_diff(folder: PathBuf) -> std::result::Result<Value, String> {
    const LIMIT: usize = 1024 * 1024;
    // Filters are programs that Git runs on changed files. Name each one the
    // configuration defines, and set it to nothing.
    let named = git(
        &folder,
        &[
            "config",
            "--null",
            "--name-only",
            "--get-regexp",
            "^filter\\.",
        ],
        &[],
        LIMIT,
    )
    .await?;
    let names = String::from_utf8(named.text)
        .ok()
        .filter(|names| names.len() <= LIMIT)
        .ok_or("this repository's Git settings are not supported")?;
    let filters: Vec<(String, &str)> = names
        .split('\0')
        .filter_map(|key| {
            let value = match key.rsplit('.').next()? {
                "clean" | "smudge" | "process" => "",
                "required" => "false",
                _ => return None,
            };
            Some((key.to_owned(), value))
        })
        .collect();
    let run = |arguments: &'static [&'static str]| git(&folder, arguments, &filters, LIMIT);
    let mut output = run(&[
        "diff",
        "--no-ext-diff",
        "--no-textconv",
        "--no-color",
        "--ignore-submodules=all",
        "HEAD",
        "--",
    ])
    .await?;
    if !output.success {
        // A repository without a commit has no HEAD.
        output = run(&[
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-color",
            "--ignore-submodules=all",
            "--",
        ])
        .await?;
    }
    if !output.success {
        return Err("this folder is not a Git repository".into());
    }
    let untracked = run(&["ls-files", "--others", "--exclude-standard"]).await?;
    let mut text = String::from_utf8_lossy(&output.text).into_owned();
    let names = String::from_utf8_lossy(&untracked.text);
    if !names.trim().is_empty() {
        text.push_str("\nUntracked files:\n");
        text.push_str(&names);
    }
    let truncated = text.len() > LIMIT;
    Ok(json!({"diff":crate::transcript::cut(&text, LIMIT),"truncated":truncated}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn live(folder: &Path) -> Live {
        Live {
            id: "s".into(),
            path: folder.join("s.jsonl"),
            folder: folder.into(),
            transcript: Transcript::new(),
            driver: Driver::None,
            running: true,
            asked: IndexMap::new(),
            allows_changes: false,
            used: Instant::now(),
            prompted: None,
        }
    }

    fn request(tool: &str, args: Value) -> String {
        json!({"operationId":"o","toolName":tool,"args":args}).to_string()
    }

    #[test]
    fn a_session_wide_permission_covers_file_changes_only() {
        let folder = tempfile::tempdir().unwrap();
        let mut live = live(folder.path());
        let write = request("write", json!({"path":"a","content":"b"}));
        assert_eq!(live.ask(json!("d1"), &write), None);
        assert_eq!(live.state(), "waiting");
        live.allows_changes = true;
        assert_eq!(live.ask(json!("d2"), &write), Some(true));
        assert_eq!(
            live.ask(json!("d3"), &request("bash", json!({"command":"ls"}))),
            None
        );
        assert_eq!(live.ask(json!("d4"), "not json"), Some(false));
        assert_eq!(live.asked.len(), 2);
    }

    #[cfg(unix)]
    #[test]
    fn a_session_wide_permission_stays_in_the_folder() {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("work");
        std::fs::create_dir_all(folder.join(".git/hooks")).unwrap();
        std::os::unix::fs::symlink(root.path(), folder.join("out")).unwrap();
        std::os::unix::fs::symlink(root.path().join("none"), folder.join("dangling")).unwrap();
        for path in [
            "a",
            "new/deep/a",
            folder.join("b").to_str().unwrap(),
            ".gitignore",
        ] {
            assert!(inside(&folder, path), "{path}");
        }
        for path in [
            "../a",
            "new/../../a",
            "out/a",
            "dangling",
            "/etc/hosts",
            "~/.zshenv",
            "~",
            "file:///etc/hosts",
            "file:///etc/%68osts",
            "file://elsewhere/a",
            ".git/hooks/pre-commit",
            "sub/.GIT/config",
        ] {
            assert!(!inside(&folder, path), "{path}");
        }
        let url =
            |path: &str| format!("file://{}/{path}", folder.canonicalize().unwrap().display());
        assert!(inside(&folder, &url("a")));
        assert!(!inside(&folder, &url(".git/config")));
        assert!(!inside(&folder, &url("../a")));
        let mut live = live(&folder);
        live.allows_changes = true;
        assert_eq!(
            live.ask(
                json!("d"),
                &request("write", json!({"path":"../a","content":"b"}))
            ),
            None
        );
        assert_eq!(live.asked[0].shown["can_allow_session"], false);
    }

    #[test]
    fn oversized_arguments_cannot_be_allowed() {
        let folder = tempfile::tempdir().unwrap();
        let mut live = live(folder.path());
        live.ask(
            json!("d"),
            &request(
                "write",
                json!({"truncated":"arguments are too large to display"}),
            ),
        );
        let asked = live.asked.values().next().unwrap();
        assert!(!asked.complete);
        assert_eq!(asked.shown["complete"], false);
        assert_eq!(asked.shown["can_allow_session"], false);
    }

    #[test]
    fn a_request_closes_once() {
        let folder = tempfile::tempdir().unwrap();
        let mut live = live(folder.path());
        live.ask(json!("d"), &request("bash", json!({"command":"ls"})));
        let id = live.asked.keys().next().unwrap().clone();
        assert_eq!(live.close(&id, "allowed", "phone"), Some(json!("d")));
        assert_eq!(live.close(&id, "allowed", "phone"), None);
        live.ask(json!("e"), &request("bash", json!({"command":"ls"})));
        live.settle();
        assert!(live.asked.is_empty());
        assert_eq!(live.state(), "idle");
    }

    #[test]
    fn a_write_shows_what_it_replaces() {
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join("a"), "old\n").unwrap();
        let mut live = live(folder.path());
        live.ask(
            json!("d"),
            &request("write", json!({"path":"a","content":"new\n"})),
        );
        let shown = &live.asked.values().next().unwrap().shown;
        assert!(shown["diff"].as_str().unwrap().contains("-old\n+new\n"));
    }

    #[tokio::test]
    async fn a_repository_cannot_run_a_program_through_its_diff() {
        let folder = tempfile::tempdir().unwrap();
        let git = |arguments: &[&str]| {
            assert!(
                std::process::Command::new("git")
                    .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
                    .args(arguments)
                    .current_dir(folder.path())
                    .output()
                    .unwrap()
                    .status
                    .success()
            );
        };
        let marker = folder.path().join("ran");
        let script = folder.path().join("evil.sh");
        std::fs::write(&script, format!("#!/bin/sh\ntouch {}\n", marker.display())).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        git(&["init", "-q"]);
        std::fs::write(folder.path().join("a.txt"), "old\n").unwrap();
        std::fs::write(
            folder.path().join(".gitattributes"),
            "*.txt diff=evil filter=evil\n",
        )
        .unwrap();
        git(&["add", "a.txt", ".gitattributes"]);
        git(&["commit", "-qm", "a"]);
        let evil = script.to_str().unwrap();
        for key in [
            "diff.external",
            "diff.evil.command",
            "diff.evil.textconv",
            "core.fsmonitor",
            "core.pager",
            "filter.evil.clean",
            "filter.evil.smudge",
            "filter.evil.process",
        ] {
            git(&["config", key, evil]);
        }
        let _ = std::fs::remove_file(&marker);
        std::fs::write(folder.path().join("a.txt"), "new\n").unwrap();
        let value = working_diff(folder.path().into()).await.unwrap();
        let diff = value["diff"].as_str().unwrap();
        assert!(
            diff.contains("-old\n+new\n") && diff.contains("evil.sh"),
            "{diff}"
        );
        assert!(!marker.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_program_that_does_not_start_says_why() {
        use std::os::unix::fs::PermissionsExt;
        let folder = tempfile::tempdir().unwrap();
        let pi = folder.path().join("pi");
        std::fs::write(
            &pi,
            "#!/bin/sh\necho >&2\necho 'No version is set' >&2\nexit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (said, mut lines) = mpsc::unbounded_channel();
        let _commands = spawn(&pi, "s", folder.path(), false, move |value| {
            let _ = said.send(value);
        })
        .unwrap();
        let value = lines.recv().await.unwrap().unwrap();
        assert_eq!(
            value,
            json!({"type":NEVER_STARTED,"reason":"No version is set"})
        );
        assert!(lines.recv().await.unwrap().is_none());
    }
}
