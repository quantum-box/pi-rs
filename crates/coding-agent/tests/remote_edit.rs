use futures_util::stream;
use pi_rs::*;
#[cfg(unix)]
use pi_rs_coding_agent::coding::LocalEditOperations;
use pi_rs_coding_agent::coding::{
    CodingTools, EditOperations, EditToolOptions, WriteOperations, create_edit_tool,
    create_edit_tool_with_options, create_write_tool,
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use unicode_normalization::UnicodeNormalization;

struct Store {
    value: Mutex<String>,
    calls: Mutex<Vec<&'static str>>,
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
    block_write: bool,
}
impl Store {
    fn new(value: &str, block_write: bool) -> Self {
        Self {
            value: Mutex::new(value.into()),
            calls: Mutex::new(vec![]),
            started: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            block_write,
        }
    }
}
#[async_trait::async_trait]
impl EditOperations for Store {
    async fn access(&self, _: &Path) -> Result<()> {
        self.calls.lock().unwrap().push("access");
        Ok(())
    }
    async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
        self.calls.lock().unwrap().push("read");
        Ok(self.value.lock().unwrap().as_bytes().to_vec())
    }
    async fn write_file(&self, _: &Path, content: &str) -> Result<()> {
        self.calls.lock().unwrap().push("edit");
        *self.value.lock().unwrap() = content.into();
        Ok(())
    }
}
#[async_trait::async_trait]
impl WriteOperations for Store {
    async fn mkdir(&self, _: &Path) -> Result<()> {
        Ok(())
    }
    async fn write_file(&self, _: &Path, content: &str) -> Result<()> {
        self.calls.lock().unwrap().push("write");
        if self.block_write {
            self.started.notify_one();
            self.release.notified().await;
        }
        *self.value.lock().unwrap() = content.into();
        Ok(())
    }
}
fn compatible_tool(root: &Path, operations: Arc<dyn EditOperations>) -> Result<Arc<dyn Tool>> {
    create_edit_tool_with_options(
        root,
        operations,
        EditToolOptions {
            allow_non_atomic_fallback: true,
        },
    )
}
fn context(token: CancellationToken) -> ToolContext {
    ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: token,
    }
}
struct Script(Mutex<Vec<ModelRequest>>);
#[async_trait::async_trait]
impl Model for Script {
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream> {
        let mut requests = self.0.lock().unwrap();
        requests.push(request);
        let events = if requests.len() == 1 {
            vec![ModelEvent::Complete {
                calls: vec![
                    ToolCall {
                        id: "valid".into(),
                        name: "edit".into(),
                        arguments: json!({"path":"file", "oldText":"one", "newText":"two"})
                            .to_string(),
                    },
                    ToolCall {
                        id: "invalid".into(),
                        name: "edit".into(),
                        arguments: json!({"path":"file", "edits":[{"oldText":"", "newText":"x"}]})
                            .to_string(),
                    },
                ],
                usage: None,
            }]
        } else {
            vec![
                ModelEvent::Text("done".into()),
                ModelEvent::Complete {
                    calls: vec![],
                    usage: None,
                },
            ]
        };
        Ok(Box::pin(stream::iter(events.into_iter().map(Ok))))
    }
}
#[tokio::test]
async fn model_edit_uses_backend_legacy_preparation_and_validation() {
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::new("one", false));
    assert!(
        CodingTools::new(root.path())
            .unwrap()
            .with_edit_operations(store.clone())
            .is_err()
    );
    let extension = CodingTools::local(root.path())
        .unwrap()
        .with_edit_operations(store.clone())
        .unwrap()
        .with_edit_options(EditToolOptions {
            allow_non_atomic_fallback: true,
        });
    let mut registry = Registry::default();
    registry.register(Arc::new(extension)).unwrap();
    let model = Script(Mutex::new(Vec::new()));
    let agent = Agent {
        model: &model,
        model_name: "fixture",
        registry: &registry,
        system_prompt: "fixture",
        limits: Limits::default(),
    };
    let mut session = Session::with_store(MemoryStore::default()).unwrap();
    let (_, mut inputs) = tokio::sync::mpsc::channel(1);
    agent
        .run(
            &mut session,
            Some("edit".into()),
            &mut inputs,
            &CancellationToken::new(),
            &mut |_: Notification<'_>| {},
        )
        .await
        .unwrap();
    let requests = model.0.lock().unwrap();
    let replies: Vec<_> = requests[1]
        .messages
        .iter()
        .filter_map(|m| match m {
            Message::Tool {
                call_id,
                content,
                is_error,
                ..
            } => Some((call_id.as_str(), content.as_str(), *is_error)),
            _ => None,
        })
        .collect();
    assert!(replies.iter().any(|(id, text, error)| *id == "valid"
        && !error
        && text.contains("Successfully replaced 1 block")));
    assert!(
        replies
            .iter()
            .any(|(id, _, error)| *id == "invalid" && *error)
    );
    assert_eq!(*store.value.lock().unwrap(), "two");
    assert_eq!(
        *store.calls.lock().unwrap(),
        vec!["access", "read", "read", "edit"]
    );
}
#[tokio::test]
async fn edit_preserves_bom_and_endings_and_reports_diff() {
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::new("\u{feff}one\r\nthree\r\n", false));
    let tool = compatible_tool(root.path(), store.clone()).unwrap();
    let result = tool
        .invoke(
            json!({"path":"file","edits":[{"oldText":"one","newText":"two"}]}),
            context(CancellationToken::new()),
        )
        .await;
    assert!(
        matches!(result,Outcome::SucceededWithDetails{details,..} if details["firstChangedLine"]==1 && details["patch"].as_str().unwrap().contains("+two"))
    );
    assert_eq!(*store.value.lock().unwrap(), "\u{feff}two\r\nthree\r\n");
}
#[tokio::test]
async fn remote_write_and_edit_on_same_backend_share_lock() {
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::new("old", true));
    let write = create_write_tool(root.path(), store.clone()).unwrap();
    let edit = compatible_tool(root.path(), store.clone()).unwrap();
    let first = tokio::spawn(async move {
        write
            .invoke(
                json!({"path":"file","content":"one"}),
                context(CancellationToken::new()),
            )
            .await
    });
    store.started.notified().await;
    let second = tokio::spawn(async move {
        edit.invoke(
            json!({"path":"file","edits":[{"oldText":"one","newText":"two"}]}),
            context(CancellationToken::new()),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    let finished = second.is_finished();
    store.release.notify_one();
    assert!(!finished, "edit must wait for in-flight write");
    assert!(matches!(first.await.unwrap(), Outcome::Succeeded(_)));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), second)
            .await
            .unwrap()
            .unwrap(),
        Outcome::SucceededWithDetails { .. }
    ));
    assert_eq!(*store.value.lock().unwrap(), "two");
}
struct SlowRead {
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
    writes: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl EditOperations for SlowRead {
    async fn access(&self, _: &Path) -> Result<()> {
        Ok(())
    }
    async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
        self.started.notify_one();
        self.release.notified().await;
        Ok(b"one".to_vec())
    }
    async fn write_file(&self, _: &Path, _: &str) -> Result<()> {
        self.writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}
#[tokio::test]
async fn cancellation_during_read_prevents_mutation_after_read_settles() {
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(SlowRead {
        started: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        writes: std::sync::atomic::AtomicUsize::new(0),
    });
    let tool = compatible_tool(root.path(), store.clone()).unwrap();
    let token = CancellationToken::new();
    let t = token.clone();
    let task = tokio::spawn(async move {
        tool.invoke(
            json!({"path":"file","edits":[{"oldText":"one","newText":"two"}]}),
            context(t),
        )
        .await
    });
    store.started.notified().await;
    token.cancel();
    store.release.notify_one();
    assert!(matches!(task.await.unwrap(),Outcome::Failed(text) if text.contains("aborted")));
    assert_eq!(store.writes.load(std::sync::atomic::Ordering::SeqCst), 0);
}

struct Changing {
    reads: std::sync::atomic::AtomicUsize,
    writes: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl EditOperations for Changing {
    async fn access(&self, _: &Path) -> Result<()> {
        Ok(())
    }
    async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
        let read = self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(if read == 0 {
            b"one".to_vec()
        } else {
            b"external".to_vec()
        })
    }
    async fn write_file(&self, _: &Path, _: &str) -> Result<()> {
        self.writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}
#[tokio::test]
async fn edit_refuses_to_overwrite_changed_backend_content() {
    let root = tempfile::tempdir().unwrap();
    let backend = Arc::new(Changing {
        reads: std::sync::atomic::AtomicUsize::new(0),
        writes: std::sync::atomic::AtomicUsize::new(0),
    });
    let tool = compatible_tool(root.path(), backend.clone()).unwrap();
    let result = tool
        .invoke(
            json!({"path":"file", "edits":[{"oldText":"one", "newText":"two"}]}),
            context(CancellationToken::new()),
        )
        .await;
    assert!(matches!(result, Outcome::Failed(text) if text.contains("file changed")));
    assert_eq!(backend.writes.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn local_edit_adapter_rejects_fifo_without_waiting() {
    use std::os::unix::ffi::OsStrExt;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("pipe");
    let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    let ops = LocalEditOperations;
    let checks = async {
        assert!(ops.access(&path).await.is_err());
        assert!(ops.read_file(&path).await.is_err());
        assert!(ops.write_file(&path, "x").await.is_err());
    };
    tokio::time::timeout(Duration::from_secs(2), checks)
        .await
        .expect("FIFO must not block edit adapter");
}

#[cfg(unix)]
#[tokio::test]
async fn injected_local_edit_names_a_fallback_with_a_symlink_loop() {
    let root = tempfile::tempdir().unwrap();
    let fallback = "meeting notes.md";
    std::os::unix::fs::symlink(fallback, root.path().join(fallback)).unwrap();
    let edit = create_edit_tool(root.path(), Arc::new(LocalEditOperations)).unwrap();
    let outcome = edit
        .invoke(
            json!({"path":"meeting\u{3000}notes.md", "edits":[{"oldText":"before", "newText":"after"}]}),
            context(CancellationToken::new()),
        )
        .await;

    assert!(matches!(
        outcome,
        Outcome::Failed(text)
            if text == format!("Could not edit file: {fallback}. Error code: ELOOP.")
    ));
}

struct Missing;
#[async_trait::async_trait]
impl EditOperations for Missing {
    async fn access(&self, _: &Path) -> Result<()> {
        Err(std::io::Error::from(std::io::ErrorKind::NotFound).into())
    }
    async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
        panic!("access must succeed first")
    }
    async fn write_file(&self, _: &Path, _: &str) -> Result<()> {
        panic!("access must succeed first")
    }
}
#[tokio::test]
async fn edit_reports_missing_file_before_reading() {
    let root = tempfile::tempdir().unwrap();
    let tool = create_edit_tool(root.path(), Arc::new(Missing)).unwrap();
    for name in ["missing", "missing\u{3000}notes.md"] {
        let result = tool
            .invoke(
                json!({"path":name, "edits":[{"oldText":"one", "newText":"two"}]}),
                context(CancellationToken::new()),
            )
            .await;
        assert!(matches!(
            result,
            Outcome::Failed(text)
                if text == format!("Could not edit file: {name}. Error code: ENOENT.")
        ));
    }
}

#[tokio::test]
async fn ambiguous_replacement_does_not_mutate_remote_file() {
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::new("one\none", false));
    let tool = compatible_tool(root.path(), store.clone()).unwrap();
    let result = tool
        .invoke(
            json!({"path":"file", "edits":[{"oldText":"one", "newText":"two"}]}),
            context(CancellationToken::new()),
        )
        .await;
    assert!(matches!(result, Outcome::Failed(text) if text.contains("occurrences")));
    assert_eq!(*store.value.lock().unwrap(), "one\none");
    assert!(!store.calls.lock().unwrap().contains(&"edit"));
}

#[derive(Default)]
struct SpellingBackend {
    files: Mutex<BTreeMap<PathBuf, String>>,
    accesses: Mutex<Vec<PathBuf>>,
    denied: Option<PathBuf>,
    identity_denied: Option<PathBuf>,
    edit_identity_requires_existing_file: bool,
    write_identity_requires_existing_file: bool,
    path_key: Option<fn(&Path) -> PathBuf>,
    write_gate: Option<(PathBuf, WriteGate)>,
    lookup_gate: Option<(PathBuf, LookupGate)>,
}

impl SpellingBackend {
    fn file_key(&self, path: &Path) -> PathBuf {
        self.path_key
            .map_or_else(|| path.to_owned(), |key| key(path))
    }
}

#[derive(Default)]
struct LookupGate {
    identity_started: tokio::sync::Notify,
    resume_identity: tokio::sync::Notify,
    access_started: tokio::sync::Notify,
    resume_access: tokio::sync::Notify,
    write_identity: tokio::sync::Notify,
}

#[derive(Default)]
struct WriteGate {
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
    edit_identity: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl EditOperations for SpellingBackend {
    async fn resource_identity(&self, path: &Path) -> Result<PathBuf> {
        if let Some((written, gate)) = &self.lookup_gate
            && path == written.as_path()
        {
            gate.identity_started.notify_one();
            gate.resume_identity.notified().await;
        }
        if self.identity_denied.as_deref() == Some(path) {
            return Err(std::io::Error::from(ErrorKind::PermissionDenied).into());
        }
        let key = self.file_key(path);
        let exists = self.files.lock().unwrap().contains_key(&key);
        if let Some((_, gate)) = &self.write_gate
            && exists
        {
            gate.edit_identity.notify_one();
        }
        if self.edit_identity_requires_existing_file && !exists {
            return Err(std::io::Error::from(ErrorKind::NotFound).into());
        }
        Ok(key)
    }

    async fn access(&self, path: &Path) -> Result<()> {
        self.accesses.lock().unwrap().push(path.to_owned());
        if let Some((written, gate)) = &self.lookup_gate
            && path == written.as_path()
        {
            gate.access_started.notify_one();
            gate.resume_access.notified().await;
        }
        if self.denied.as_deref() == Some(path) {
            return Err(std::io::Error::from(ErrorKind::PermissionDenied).into());
        }
        if !self
            .files
            .lock()
            .unwrap()
            .contains_key(&self.file_key(path))
        {
            return Err(std::io::Error::from(ErrorKind::NotFound).into());
        }
        Ok(())
    }

    async fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
        Ok(self.files.lock().unwrap()[&self.file_key(path)]
            .as_bytes()
            .to_vec())
    }

    async fn write_file(&self, path: &Path, content: &str) -> Result<()> {
        let key = self.file_key(path);
        *self.files.lock().unwrap().get_mut(&key).unwrap() = content.to_owned();
        Ok(())
    }
}

#[async_trait::async_trait]
impl WriteOperations for SpellingBackend {
    async fn resource_identity(&self, path: &Path) -> Result<PathBuf> {
        if let Some((blocked, gate)) = &self.lookup_gate {
            if path == blocked.as_path() {
                gate.identity_started.notify_one();
                gate.resume_identity.notified().await;
            } else if self.files.lock().unwrap().contains_key(path) {
                gate.write_identity.notify_one();
            }
        }
        let key = self.file_key(path);
        if self.write_identity_requires_existing_file
            && !self.files.lock().unwrap().contains_key(&key)
        {
            return Err(std::io::Error::from(ErrorKind::NotFound).into());
        }
        Ok(key)
    }

    async fn mkdir(&self, _: &Path) -> Result<()> {
        Ok(())
    }

    async fn write_file(&self, path: &Path, content: &str) -> Result<()> {
        let key = self.file_key(path);
        if let Some((blocked, gate)) = &self.write_gate
            && key == *blocked
        {
            gate.started.notify_one();
            gate.release.notified().await;
        }
        self.files.lock().unwrap().insert(key, content.to_owned());
        Ok(())
    }
}

#[tokio::test]
async fn remote_edit_prefers_the_written_name_and_reports_the_selected_spelling() {
    let root = tempfile::tempdir().unwrap();
    let written = "meeting\u{3000}notes.md";
    let plain = "meeting notes.md";
    let written_path = root.path().join(written);
    let plain_path = root.path().join(plain);
    let backend = Arc::new(SpellingBackend {
        files: Mutex::new(BTreeMap::from([
            (written_path.clone(), "before".into()),
            (plain_path.clone(), "before".into()),
        ])),
        ..Default::default()
    });
    let tool = compatible_tool(root.path(), backend.clone()).unwrap();
    let args = json!({"path":written, "edits":[{"oldText":"before", "newText":"after"}]});

    for (selected, expected_accesses) in [
        (written, vec![written_path.clone()]),
        (plain, vec![written_path.clone(), plain_path.clone()]),
    ] {
        let result = tool
            .invoke(args.clone(), context(CancellationToken::new()))
            .await;
        let Outcome::SucceededWithDetails { output, details } = result else {
            panic!("expected edit to succeed: {result:?}");
        };
        assert_eq!(
            output,
            format!("Successfully replaced 1 block(s) in {selected}.")
        );
        assert!(
            details["patch"]
                .as_str()
                .unwrap()
                .starts_with(&format!("--- {selected}\n+++ {selected}\n"))
        );
        assert_eq!(
            std::mem::take(&mut *backend.accesses.lock().unwrap()),
            expected_accesses
        );
        let mut files = backend.files.lock().unwrap();
        assert_eq!(files[&root.path().join(selected)], "after");
        if selected == written {
            assert_eq!(files[&plain_path], "before");
            files.remove(&written_path);
        }
    }
}

#[tokio::test]
async fn remote_edit_falls_back_when_identity_reports_not_found() {
    let root = tempfile::tempdir().unwrap();
    let written = "meeting\u{3000}notes.md";
    let fallback = root.path().join("meeting notes.md");
    let backend = Arc::new(SpellingBackend {
        files: Mutex::new(BTreeMap::from([(fallback.clone(), "before".into())])),
        edit_identity_requires_existing_file: true,
        ..Default::default()
    });
    let edit = compatible_tool(root.path(), backend.clone()).unwrap();
    let args = json!({"path":written, "edits":[{"oldText":"before", "newText":"after"}]});

    let outcome = edit
        .invoke(args.clone(), context(CancellationToken::new()))
        .await;
    assert!(matches!(outcome, Outcome::SucceededWithDetails { .. }));
    assert_eq!(
        backend.files.lock().unwrap().remove(&fallback).unwrap(),
        "after"
    );

    let outcome = edit.invoke(args, context(CancellationToken::new())).await;
    assert!(matches!(
        outcome,
        Outcome::Failed(text)
            if text == format!("Could not edit file: {written}. Error code: ENOENT.")
    ));
    assert_eq!(
        *backend.accesses.lock().unwrap(),
        vec![
            root.path().join(written),
            fallback.clone(),
            root.path().join(written),
            fallback
        ]
    );
}

#[tokio::test]
async fn remote_edit_match_error_names_the_fallback_spelling() {
    let root = tempfile::tempdir().unwrap();
    let fallback = "meeting notes.md";
    let path = root.path().join(fallback);
    let backend = Arc::new(SpellingBackend {
        files: Mutex::new(BTreeMap::from([(path.clone(), "before".into())])),
        ..Default::default()
    });
    let edit = compatible_tool(root.path(), backend.clone()).unwrap();
    let outcome = edit
        .invoke(
            json!({"path":"meeting\u{3000}notes.md", "edits":[{"oldText":"absent", "newText":"after"}]}),
            context(CancellationToken::new()),
        )
        .await;

    assert!(matches!(
        outcome,
        Outcome::Failed(text)
            if text.starts_with(&format!("Could not find the exact text in {fallback}."))
    ));
    assert_eq!(backend.files.lock().unwrap()[&path], "before");
}

#[tokio::test]
async fn remote_edit_stops_on_access_denial_for_an_unresolved_candidate() {
    let root = tempfile::tempdir().unwrap();
    let written = "Capture d'écran.txt";
    let denied = "Capture d'e\u{301}cran.txt";
    let sibling = root.path().join("Capture d’écran.txt");
    let backend = Arc::new(SpellingBackend {
        files: Mutex::new(BTreeMap::from([(sibling.clone(), "before".into())])),
        denied: Some(root.path().join(denied)),
        identity_denied: Some(root.path().join(denied)),
        ..Default::default()
    });
    let tool = compatible_tool(root.path(), backend.clone()).unwrap();
    let result = tool
        .invoke(
            json!({"path":written, "edits":[{"oldText":"before", "newText":"after"}]}),
            context(CancellationToken::new()),
        )
        .await;

    assert!(matches!(
        result,
        Outcome::Failed(text) if text == format!("Could not edit file: {denied}. Error code: EACCES.")
    ));
    assert_eq!(
        *backend.accesses.lock().unwrap(),
        vec![root.path().join(written), root.path().join(denied)]
    );
    assert_eq!(backend.files.lock().unwrap()[&sibling], "before");
}

#[tokio::test]
async fn remote_edit_rejects_identity_denial_for_the_written_path() {
    let root = tempfile::tempdir().unwrap();
    let written = "meeting\u{3000}notes.md";
    let fallback_path = root.path().join("meeting notes.md");
    let backend = Arc::new(SpellingBackend {
        files: Mutex::new(BTreeMap::from([(fallback_path.clone(), "before".into())])),
        identity_denied: Some(root.path().join(written)),
        ..Default::default()
    });
    let edit = compatible_tool(root.path(), backend.clone()).unwrap();
    let result = edit
        .invoke(
            json!({"path":written, "edits":[{"oldText":"before", "newText":"after"}]}),
            context(CancellationToken::new()),
        )
        .await;

    assert!(matches!(
        result,
        Outcome::Failed(text)
            if text == format!("Could not edit file: {written}. Error code: EACCES.")
    ));
    assert!(backend.accesses.lock().unwrap().is_empty());
    assert_eq!(backend.files.lock().unwrap()[&fallback_path], "before");
}

#[tokio::test]
async fn remote_edit_waits_for_a_write_to_its_fallback_before_accessing_it() {
    check_write_then_edit(false).await;
}

#[tokio::test]
async fn remote_edit_uses_a_new_exact_file_after_a_preceding_write() {
    check_write_then_edit(true).await;
}

async fn check_write_then_edit(create_exact: bool) {
    let root = tempfile::tempdir().unwrap();
    let plain = "meeting notes.md";
    let name = if create_exact {
        "meeting\u{3000}notes.md"
    } else {
        plain
    };
    let path = root.path().join(name);
    let fallback = root.path().join(plain);
    let backend = Arc::new(SpellingBackend {
        files: Mutex::new(BTreeMap::from([(
            fallback.clone(),
            if create_exact {
                "written".into()
            } else {
                "before".into()
            },
        )])),
        edit_identity_requires_existing_file: create_exact,
        write_gate: Some((path.clone(), WriteGate::default())),
        ..Default::default()
    });
    let write = create_write_tool(root.path(), backend.clone()).unwrap();
    let edit = compatible_tool(root.path(), backend.clone()).unwrap();
    let (_, gate) = backend.write_gate.as_ref().unwrap();

    let (write_result, edit_result) = tokio::time::timeout(Duration::from_secs(2), async {
        let write_task = tokio::spawn(async move {
            write
                .invoke(
                    json!({"path":name, "content":"written"}),
                    context(CancellationToken::new()),
                )
                .await
        });
        gate.started.notified().await;
        let edit_task = tokio::spawn(async move {
            edit.invoke(
                json!({"path":"meeting\u{3000}notes.md", "edits":[{"oldText":"written", "newText":"edited"}]}),
                context(CancellationToken::new()),
            )
            .await
        });

        gate.edit_identity.notified().await;
        let accessed_while_writing = backend.accesses.lock().unwrap().contains(&path);
        gate.release.notify_one();
        assert!(!accessed_while_writing);
        (write_task.await.unwrap(), edit_task.await.unwrap())
    })
    .await
    .expect("write and edit must settle");

    assert!(matches!(write_result, Outcome::Succeeded(_)));
    assert!(matches!(edit_result, Outcome::SucceededWithDetails { .. }));
    assert_eq!(backend.files.lock().unwrap()[&path], "edited");
    if create_exact {
        assert_eq!(backend.files.lock().unwrap()[&fallback], "written");
        assert_eq!(*backend.accesses.lock().unwrap(), vec![path]);
    }
}

#[tokio::test]
async fn remote_edit_waits_for_a_preceding_write_to_a_case_alias() {
    check_write_then_edit_case_alias(
        "meeting\u{3000}notes.md",
        "Meeting\u{3000}notes.md",
        |path| map_filename(path, str::to_lowercase),
    )
    .await;
}

#[tokio::test]
async fn remote_edit_waits_for_a_preceding_write_to_an_uppercase_alias() {
    check_write_then_edit_case_alias("Σ\u{3000}notes.md", "ς\u{3000}notes.md", |path| {
        map_filename(path, str::to_uppercase)
    })
    .await;
}

#[tokio::test]
async fn remote_edit_waits_for_a_preceding_write_to_a_lowercase_alias() {
    check_write_then_edit_case_alias("ẞ\u{3000}notes.md", "ß\u{3000}notes.md", |path| {
        map_filename(path, str::to_lowercase)
    })
    .await;
}

#[tokio::test]
async fn remote_edit_waits_for_a_preceding_write_to_a_mixed_unicode_case_alias() {
    check_write_then_edit_case_alias("Σß\u{3000}notes.md", "ςẞ\u{3000}notes.md", |path| {
        map_filename(path, fold_case)
    })
    .await;
}

#[tokio::test]
async fn remote_edit_waits_for_a_case_alias_when_folding_before_normalization_matters() {
    // NFD moves the acute accent before U+0345, but case folding maps U+0345 to iota.
    check_write_then_edit_case_alias(
        "α\u{0345}\u{0301}\u{3000}notes.md",
        "αι\u{0301}\u{3000}notes.md",
        |path| map_filename(path, fold_case),
    )
    .await;
}

#[tokio::test]
async fn remote_edit_waits_for_a_write_when_components_fold_in_different_orders() {
    check_write_then_edit_case_alias(
        "α\u{0345}\u{0301}/α\u{0345}\u{0301}\u{3000}notes.md",
        "αι\u{0301}/α\u{0301}\u{0345}\u{3000}notes.md",
        |path| {
            // The parent folds directly, while the filename decomposes first.
            let parent = map_filename(path.parent().unwrap(), fold_case);
            let filename = path.file_name().unwrap().to_str().unwrap();
            parent.join(fold_case(&filename.nfd().collect::<String>()))
        },
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn remote_edit_waits_for_a_unicode_case_alias_under_a_non_utf8_parent() {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    let root = tempfile::tempdir().unwrap();
    let parent = root.path().join(OsStr::from_bytes(b"\xff"));
    check_write_then_edit_case_alias_at(
        &parent,
        "Σß\u{3000}notes.md",
        "ςẞ\u{3000}notes.md",
        |path| map_filename(path, fold_case),
    )
    .await;
}

fn map_filename(path: &Path, map: fn(&str) -> String) -> PathBuf {
    path.with_file_name(map(path.file_name().unwrap().to_str().unwrap()))
}

fn fold_case(name: &str) -> String {
    unicase::UniCase::unicode(name).to_folded_case()
}

async fn check_write_then_edit_case_alias(
    written: &'static str,
    alias: &'static str,
    path_key: fn(&Path) -> PathBuf,
) {
    let root = tempfile::tempdir().unwrap();
    check_write_then_edit_case_alias_at(root.path(), written, alias, path_key).await;
}

async fn check_write_then_edit_case_alias_at(
    root: &Path,
    written: &'static str,
    alias: &'static str,
    path_key: fn(&Path) -> PathBuf,
) {
    let path = path_key(&root.join(written));
    assert_eq!(path, path_key(&root.join(alias)));
    let fallback = path_key(&root.join(alias.replace('\u{3000}', " ")));
    let disjoint = path_key(&root.join("other.md"));
    let ctx = || context(CancellationToken::new());

    for write_identity_requires_existing_file in [true, false] {
        let backend = Arc::new(SpellingBackend {
            files: Mutex::new(BTreeMap::from([(fallback.clone(), "before".into())])),
            edit_identity_requires_existing_file: true,
            write_identity_requires_existing_file,
            path_key: Some(path_key),
            write_gate: Some((path.clone(), WriteGate::default())),
            ..Default::default()
        });
        let write = create_write_tool(root, backend.clone()).unwrap();
        let edit = compatible_tool(root, backend.clone()).unwrap();
        let (_, gate) = backend.write_gate.as_ref().unwrap();

        let edit_result = tokio::time::timeout(Duration::from_secs(2), async {
            let first_write = write.clone();
            let write_task = tokio::spawn(async move {
                first_write
                    .invoke(json!({"path":written, "content":"before"}), ctx())
                    .await
            });
            gate.started.notified().await;
            let edit_task = tokio::spawn(async move {
                edit.invoke(
                    json!({"path":alias, "edits":[{"oldText":"before", "newText":"after"}]}),
                    ctx(),
                )
                .await
            });

            // The existing fallback is looked up only after the alias was missing.
            gate.edit_identity.notified().await;
            let other = write
                .invoke(json!({"path":"other.md", "content":"independent"}), ctx())
                .await;
            assert!(matches!(other, Outcome::Succeeded(_)));
            assert!(backend.accesses.lock().unwrap().is_empty());
            assert!(!backend.files.lock().unwrap().contains_key(&path));
            gate.release.notify_one();

            assert!(matches!(write_task.await.unwrap(), Outcome::Succeeded(_)));
            edit_task.await.unwrap()
        })
        .await
        .expect("a disjoint write must finish while the first write is held");

        assert!(matches!(
            edit_result,
            Outcome::SucceededWithDetails { output, .. }
                if output == format!("Successfully replaced 1 block(s) in {alias}.")
        ));
        let files = backend.files.lock().unwrap();
        assert_eq!(files[&path], "after");
        assert_eq!(files[&fallback], "before");
        assert_eq!(files[&disjoint], "independent");
        assert_eq!(*backend.accesses.lock().unwrap(), vec![root.join(alias)]);
    }
}

#[tokio::test]
async fn remote_edit_reserves_a_fallback_with_identity_denied_before_a_later_write() {
    let root = tempfile::tempdir().unwrap();
    let written = "meeting\u{3000}notes.md";
    let fallback = "meeting notes.md";
    let path = root.path().join(fallback);
    let backend = Arc::new(SpellingBackend {
        files: Mutex::new(BTreeMap::from([(path.clone(), "before".into())])),
        identity_denied: Some(path.clone()),
        edit_identity_requires_existing_file: true,
        lookup_gate: Some((root.path().join(written), LookupGate::default())),
        ..Default::default()
    });
    let edit = compatible_tool(root.path(), backend.clone()).unwrap();
    let write = create_write_tool(root.path(), backend.clone()).unwrap();
    let other_backend = Arc::new(SpellingBackend::default());
    let isolated_write = create_write_tool(root.path(), other_backend.clone()).unwrap();
    let (_, gate) = backend.lookup_gate.as_ref().unwrap();
    let ctx = || context(CancellationToken::new());

    let (edited, write_result) = tokio::time::timeout(Duration::from_secs(2), async {
        let edit_task = tokio::spawn(async move {
            edit.invoke(
                json!({"path":written, "edits":[{"oldText":"before", "newText":"after"}]}),
                ctx(),
            )
            .await
        });

        gate.identity_started.notified().await;
        let later_write = write.invoke(json!({"path":fallback, "content":"replacement"}), ctx());
        let release_lookup = async {
            let isolated = isolated_write
                .invoke(json!({"path":fallback, "content":"isolated"}), ctx())
                .await;
            assert!(matches!(isolated, Outcome::Succeeded(_)));
            gate.resume_identity.notify_one();

            gate.access_started.notified().await;
            gate.write_identity.notified().await;
            let disjoint = write
                .invoke(json!({"path":"other.md", "content":"disjoint"}), ctx())
                .await;
            assert!(matches!(disjoint, Outcome::Succeeded(_)));
            assert_eq!(backend.files.lock().unwrap()[&path], "before");
            gate.resume_access.notify_one();
        };
        let (written, ()) = tokio::join!(biased; later_write, release_lookup);
        (edit_task.await.unwrap(), written)
    })
    .await
    .expect("independent writes must finish while the edit is held");

    assert!(matches!(
        edited,
        Outcome::SucceededWithDetails { output, .. }
            if output == format!("Successfully replaced 1 block(s) in {fallback}.")
    ));
    assert!(matches!(write_result, Outcome::Succeeded(_)));
    assert_eq!(
        *backend.accesses.lock().unwrap(),
        vec![root.path().join(written), path.clone()]
    );
    assert_eq!(backend.files.lock().unwrap()[&path], "replacement");
    assert_eq!(other_backend.files.lock().unwrap()[&path], "isolated");
}

#[tokio::test]
async fn cancelled_remote_edit_and_write_release_registration_during_identity_lookup() {
    let root = tempfile::tempdir().unwrap();
    let blocked = "blocked.md";
    let blocked_path = root.path().join(blocked);
    let backend = Arc::new(SpellingBackend {
        files: Mutex::new(BTreeMap::from([(blocked_path.clone(), "before".into())])),
        lookup_gate: Some((blocked_path.clone(), LookupGate::default())),
        ..Default::default()
    });
    let edit = compatible_tool(root.path(), backend.clone()).unwrap();
    let write = create_write_tool(root.path(), backend.clone()).unwrap();
    let (_, gate) = backend.lookup_gate.as_ref().unwrap();

    for (operation, tool, args) in [
        (
            "edit",
            edit,
            json!({"path":blocked, "edits":[{"oldText":"before", "newText":"after"}]}),
        ),
        (
            "write",
            write.clone(),
            json!({"path":blocked, "content":"after"}),
        ),
    ] {
        let token = CancellationToken::new();
        let invoke = tool.invoke(args, context(token.clone()));
        let cancel_and_write = async {
            gate.identity_started.notified().await;
            token.cancel();
            write
                .invoke(
                    json!({"path":"other.md", "content":operation}),
                    context(CancellationToken::new()),
                )
                .await
        };
        let (cancelled, disjoint) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(invoke, cancel_and_write)
        })
        .await
        .unwrap_or_else(|_| panic!("{operation} kept the backend registration after cancellation"));

        assert!(matches!(cancelled, Outcome::Failed(text) if text == "Operation aborted"));
        assert!(matches!(disjoint, Outcome::Succeeded(_)));
        let files = backend.files.lock().unwrap();
        assert_eq!(files[&blocked_path], "before");
        assert_eq!(files[&root.path().join("other.md")], operation);
    }
    assert!(backend.accesses.lock().unwrap().is_empty());
}

struct AliasedStore(Store);
#[async_trait::async_trait]
impl WriteOperations for AliasedStore {
    async fn resource_identity(&self, path: &Path) -> Result<std::path::PathBuf> {
        Ok(path.parent().unwrap().join("canonical"))
    }
    async fn mkdir(&self, path: &Path) -> Result<()> {
        WriteOperations::mkdir(&self.0, path).await
    }
    async fn write_file(&self, path: &Path, value: &str) -> Result<()> {
        WriteOperations::write_file(&self.0, path, value).await
    }
}
#[async_trait::async_trait]
impl EditOperations for AliasedStore {
    async fn resource_identity(&self, path: &Path) -> Result<std::path::PathBuf> {
        Ok(path.parent().unwrap().join("canonical"))
    }
    async fn access(&self, path: &Path) -> Result<()> {
        EditOperations::access(&self.0, path).await
    }
    async fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
        EditOperations::read_file(&self.0, path).await
    }
    async fn write_file(&self, path: &Path, value: &str) -> Result<()> {
        EditOperations::write_file(&self.0, path, value).await
    }
}
#[tokio::test]
async fn backend_alias_identity_serializes_write_and_edit() {
    let root = tempfile::tempdir().unwrap();
    let backend = Arc::new(AliasedStore(Store::new("old", true)));
    let write = create_write_tool(root.path(), backend.clone()).unwrap();
    let edit = compatible_tool(root.path(), backend.clone()).unwrap();
    let first = tokio::spawn(async move {
        write
            .invoke(
                json!({"path":"alias", "content":"one"}),
                context(CancellationToken::new()),
            )
            .await
    });
    backend.0.started.notified().await;
    let second = tokio::spawn(async move {
        edit.invoke(
            json!({"path":"canonical", "edits":[{"oldText":"one", "newText":"two"}]}),
            context(CancellationToken::new()),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    let finished = second.is_finished();
    backend.0.release.notify_one();
    assert!(!finished, "alias edit must wait for write");
    assert!(matches!(first.await.unwrap(), Outcome::Succeeded(_)));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), second)
            .await
            .unwrap()
            .unwrap(),
        Outcome::SucceededWithDetails { .. }
    ));
    assert_eq!(*backend.0.value.lock().unwrap(), "two");
}

struct ConditionalStore {
    value: Mutex<String>,
    external_update: bool,
    fallback_calls: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl EditOperations for ConditionalStore {
    async fn access(&self, _: &Path) -> Result<()> {
        Ok(())
    }
    async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
        Ok(self.value.lock().unwrap().as_bytes().to_vec())
    }
    async fn write_file(&self, _: &Path, _: &str) -> Result<()> {
        self.fallback_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    async fn write_if_unchanged(
        &self,
        _: &Path,
        expected: &[u8],
        content: &str,
    ) -> Result<pi_rs_coding_agent::coding::ConditionalEdit> {
        let mut current = self.value.lock().unwrap();
        if self.external_update {
            *current = "external".into();
        }
        if current.as_bytes() != expected {
            return Ok(pi_rs_coding_agent::coding::ConditionalEdit::Conflict);
        }
        *current = content.into();
        Ok(pi_rs_coding_agent::coding::ConditionalEdit::Applied)
    }
}
#[tokio::test]
async fn conditional_edit_prevents_external_update_being_overwritten() {
    let root = tempfile::tempdir().unwrap();
    for external in [false, true] {
        let backend = Arc::new(ConditionalStore {
            value: Mutex::new("one".into()),
            external_update: external,
            fallback_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let tool = create_edit_tool(root.path(), backend.clone()).unwrap();
        let result = tool
            .invoke(
                json!({"path":"file", "edits":[{"oldText":"one", "newText":"two"}]}),
                context(CancellationToken::new()),
            )
            .await;
        if external {
            assert!(matches!(result, Outcome::Failed(text) if text.contains("file changed")));
        } else {
            assert!(matches!(result, Outcome::SucceededWithDetails { .. }));
        }
        assert_eq!(
            *backend.value.lock().unwrap(),
            if external { "external" } else { "two" }
        );
        assert_eq!(
            backend
                .fallback_calls
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn local_edit_adapter_preserves_permissions_and_symlink() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("target");
    let alias = root.path().join("alias");
    std::fs::write(&target, "old").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o640)).unwrap();
    std::os::unix::fs::symlink(&target, &alias).unwrap();
    let ops = pi_rs_coding_agent::coding::LocalEditOperations;
    ops.write_file(&alias, "new").await.unwrap();
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "new");
    assert!(
        std::fs::symlink_metadata(&alias)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        std::fs::metadata(&target).unwrap().permissions().mode() & 0o777,
        0o640
    );
}

struct RacyFallback {
    value: Mutex<String>,
    reads: std::sync::atomic::AtomicUsize,
    writes: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl EditOperations for RacyFallback {
    async fn access(&self, _: &Path) -> Result<()> {
        Ok(())
    }
    async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
        let mut value = self.value.lock().unwrap();
        let previous = value.as_bytes().to_vec();
        if self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
            *value = "external".into();
        }
        Ok(previous)
    }
    async fn write_file(&self, _: &Path, content: &str) -> Result<()> {
        self.writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        *self.value.lock().unwrap() = content.into();
        Ok(())
    }
}
#[tokio::test]
async fn non_atomic_fallback_requires_opt_in_and_exposes_external_race() {
    let root = tempfile::tempdir().unwrap();
    for opt_in in [false, true] {
        let backend = Arc::new(RacyFallback {
            value: Mutex::new("one".into()),
            reads: std::sync::atomic::AtomicUsize::new(0),
            writes: std::sync::atomic::AtomicUsize::new(0),
        });
        let tool = if opt_in {
            compatible_tool(root.path(), backend.clone()).unwrap()
        } else {
            create_edit_tool(root.path(), backend.clone()).unwrap()
        };
        let result = tool
            .invoke(
                json!({"path":"file", "edits":[{"oldText":"one", "newText":"two"}]}),
                context(CancellationToken::new()),
            )
            .await;
        if opt_in {
            assert!(matches!(result, Outcome::SucceededWithDetails { .. }));
            assert_eq!(*backend.value.lock().unwrap(), "two");
            assert_eq!(backend.writes.load(std::sync::atomic::Ordering::SeqCst), 1);
        } else {
            assert!(
                matches!(result, Outcome::Failed(text) if text.contains("enable non-atomic fallback explicitly"))
            );
            assert_eq!(*backend.value.lock().unwrap(), "one");
            assert_eq!(backend.writes.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn nested_edit_in_plan_mode_is_denied_before_preview_can_read() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Outer(Arc<Mutex<Option<Outcome>>>);
    #[async_trait::async_trait]
    impl Tool for Outer {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "orchestrator".into(),
                description: "Calls a nested tool".into(),
                parameters: json!({"type":"object"}),
            }
        }
        async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
            unreachable!()
        }
        async fn invoke_with_host(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: Option<&ExtensionState>,
            host: Arc<dyn ToolHost>,
        ) -> Outcome {
            let outcome = host
                .call(
                    "edit",
                    json!({
                        "path":"protected.txt", "oldText":"secret", "newText":"changed"
                    }),
                )
                .await;
            *self.0.lock().unwrap() = Some(outcome);
            Outcome::Succeeded("done".into())
        }
    }
    struct OuterExtension(Arc<Outer>);
    #[async_trait::async_trait]
    impl Extension for OuterExtension {
        fn id(&self) -> &str {
            "outer-test"
        }
        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            vec![self.0.clone()]
        }
    }
    struct PreviewProbe(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl AuthorizedToolPreview for PreviewProbe {
        async fn preview(&self, _: &str, name: &str, _: &serde_json::Value, _: &ToolContext) {
            if name == "edit" {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    struct ModelFixture(AtomicUsize);
    #[async_trait::async_trait]
    impl Model for ModelFixture {
        async fn stream(&self, _: ModelRequest) -> Result<ModelStream> {
            let calls = if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                vec![ToolCall {
                    id: "outer".into(),
                    name: "orchestrator".into(),
                    arguments: "{}".into(),
                }]
            } else {
                vec![]
            };
            Ok(Box::pin(stream::iter(vec![Ok(ModelEvent::Complete {
                calls,
                usage: None,
            })])))
        }
    }

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("protected.txt");
    std::fs::write(&path, "secret").unwrap();
    let nested = Arc::new(Mutex::new(None));
    let previews = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::default();
    registry
        .register(Arc::new(CodingTools::local(root.path()).unwrap()))
        .unwrap();
    registry
        .register(Arc::new(OuterExtension(Arc::new(Outer(nested.clone())))))
        .unwrap();
    registry
        .register(Arc::new(pi_rs_plan_mode::PlanMode::new([
            "orchestrator".into()
        ])))
        .unwrap();
    registry.set_authorized_tool_preview(Arc::new(PreviewProbe(previews.clone())));
    let model = ModelFixture(AtomicUsize::new(0));
    let agent = Agent {
        model: &model,
        model_name: "fixture",
        registry: &registry,
        system_prompt: "fixture",
        limits: Limits::default(),
    };
    let mut session = Session::with_store(MemoryStore::default()).unwrap();
    agent
        .extension_command(
            &mut session,
            "plan-mode",
            "start",
            "inspect",
            &mut |_: Notification<'_>| {},
        )
        .unwrap();
    let (_, mut inputs) = tokio::sync::mpsc::channel(1);
    agent
        .run(
            &mut session,
            Some("inspect".into()),
            &mut inputs,
            &CancellationToken::new(),
            &mut |_: Notification<'_>| {},
        )
        .await
        .unwrap();
    assert!(matches!(*nested.lock().unwrap(), Some(Outcome::Skipped(_))));
    assert_eq!(previews.load(Ordering::SeqCst), 0);
    assert_eq!(std::fs::read_to_string(path).unwrap(), "secret");
}
