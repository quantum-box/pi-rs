use pi_rs::{CancellationToken, Extension, Outcome, Result, ToolContext};
use pi_rs_coding_agent::{coding::ReadOperations, coding_factories::create_remote_read_only_tools};
use pi_rs_remote_find::{FindOperations, FindOptions};
use pi_rs_remote_grep::{GrepMatch, GrepOperations, GrepRequest};
use pi_rs_remote_ls::{LsOperations, LsStat};
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Backend {
    calls: Mutex<Vec<(&'static str, PathBuf)>>,
    files: BTreeMap<PathBuf, String>,
}
impl Backend {
    fn record(&self, name: &'static str, path: &Path) {
        self.calls.lock().unwrap().push((name, path.into()));
    }
}
#[async_trait::async_trait]
impl ReadOperations for Backend {
    async fn access(&self, p: &Path) -> Result<()> {
        self.record("read", p);
        if self.files.contains_key(p) {
            Ok(())
        } else {
            Err(std::io::Error::from(std::io::ErrorKind::NotFound).into())
        }
    }
    async fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
        self.files
            .get(path)
            .map(|s| s.as_bytes().to_vec())
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound).into())
    }
    async fn detect_image_mime_type(&self, _: &Path) -> Result<Option<String>> {
        Ok(None)
    }
}
#[async_trait::async_trait]
impl FindOperations for Backend {
    async fn exists(&self, p: &Path) -> Result<bool> {
        self.record("find", p);
        Ok(true)
    }
    async fn glob(&self, _: &str, cwd: &Path, _: FindOptions) -> Result<Vec<PathBuf>> {
        Ok(self
            .files
            .keys()
            .filter_map(|path| path.strip_prefix(cwd).ok().map(Path::to_owned))
            .collect())
    }
}
#[async_trait::async_trait]
impl GrepOperations for Backend {
    async fn is_directory(&self, p: &Path) -> Result<bool> {
        self.record("grep", p);
        Ok(true)
    }
    async fn search(
        &self,
        request: GrepRequest,
        _: CancellationToken,
        output: tokio::sync::mpsc::Sender<GrepMatch>,
    ) -> Result<()> {
        for (path, contents) in &self.files {
            if let Ok(relative) = path.strip_prefix(&request.path) {
                for (index, line) in contents.lines().enumerate() {
                    if line.contains(&request.pattern) {
                        output
                            .send(GrepMatch {
                                path: relative.to_string_lossy().into_owned(),
                                line_number: index as u64 + 1,
                                line: line.into(),
                                before: vec![],
                                after: vec![],
                            })
                            .await
                            .unwrap();
                    }
                }
            }
        }
        Ok(())
    }
}
#[async_trait::async_trait]
impl LsOperations for Backend {
    async fn exists(&self, p: &Path) -> Result<bool> {
        self.record("ls", p);
        Ok(true)
    }
    async fn stat(&self, _: &Path) -> Result<LsStat> {
        Ok(LsStat { is_directory: true })
    }
    async fn readdir(&self, path: &Path) -> Result<Vec<String>> {
        Ok(self
            .files
            .keys()
            .filter_map(|file| file.strip_prefix(path).ok()?.to_str().map(str::to_owned))
            .collect())
    }
}
fn context() -> ToolContext {
    ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    }
}
#[tokio::test]
async fn all_tools_share_backend_and_home_without_local_files() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("remote-root");
    let home = base.path().join("remote-home");
    let backend = Arc::new(Backend {
        calls: Mutex::new(vec![]),
        files: [(home.join("dir/file"), "remote needle".into())].into(),
    });
    let set = create_remote_read_only_tools(&root, backend.clone(), Some(home.clone())).unwrap();
    let tools = set.tools();
    assert_eq!(
        tools.iter().map(|t| t.spec().name).collect::<Vec<_>>(),
        ["read", "grep", "find", "ls"]
    );
    for tool in tools {
        let name = tool.spec().name;
        let args = match name.as_str() {
            "grep" => json!({"path":"~/dir", "pattern":"needle"}),
            "find" => json!({"path":"~/dir", "pattern":"*"}),
            "read" => json!({"path":"~/dir/file"}),
            _ => json!({"path":"~/dir"}),
        };
        let result = tool.invoke(args, context()).await;
        let output = match result {
            Outcome::Succeeded(text) | Outcome::SucceededWithDetails { output: text, .. } => text,
            other => panic!("{name}: {other:?}"),
        };
        assert!(
            output.contains(match name.as_str() {
                "read" | "grep" => "remote needle",
                _ => "file",
            }),
            "{name}: {output}"
        );
    }
    let calls = backend.calls.lock().unwrap();
    assert_eq!(calls.len(), 4);
    for (name, path) in calls.iter() {
        assert_eq!(
            path,
            &home.join(if *name == "read" { "dir/file" } else { "dir" })
        );
    }
}
#[tokio::test]
async fn absent_home_rejects_tilde_for_all_tools_before_backend_calls() {
    let root = tempfile::tempdir().unwrap();
    let backend = Arc::new(Backend::default());
    let set = create_remote_read_only_tools(root.path(), backend.clone(), None).unwrap();
    for tool in set.tools() {
        let name = tool.spec().name;
        let args = match name.as_str() {
            "grep" => json!({"path":"~/dir", "pattern":"needle"}),
            "find" => json!({"path":"~/dir", "pattern":"*"}),
            "read" => json!({"path":"~/dir/file"}),
            _ => json!({"path":"~/dir"}),
        };
        assert!(matches!(
            tool.invoke(args, context()).await,
            Outcome::Failed(_)
        ));
    }
    assert!(backend.calls.lock().unwrap().is_empty());
}

struct ModelScript(Mutex<Vec<pi_rs::ModelRequest>>);
#[async_trait::async_trait]
impl pi_rs::Model for ModelScript {
    async fn stream(&self, request: pi_rs::ModelRequest) -> Result<pi_rs::ModelStream> {
        let mut requests = self.0.lock().unwrap();
        requests.push(request);
        let calls = if requests.len() == 1 {
            [
                ("read", json!({"path":"@types/global.d.ts"})),
                ("grep", json!({"path":"@types", "pattern":"needle"})),
                ("find", json!({"path":"@types", "pattern":"*"})),
                ("ls", json!({"path":"@types"})),
            ]
            .into_iter()
            .map(|(name, args)| pi_rs::ToolCall {
                id: name.into(),
                name: name.into(),
                arguments: args.to_string(),
            })
            .collect()
        } else {
            vec![]
        };
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(
            pi_rs::ModelEvent::Complete { calls, usage: None },
        )])))
    }
}
#[tokio::test]
async fn model_calls_keep_literal_at_paths_in_one_remote_namespace() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("backend-root");
    let backend = Arc::new(Backend {
        calls: Mutex::new(vec![]),
        files: [
            (root.join("@types/global.d.ts"), "literal needle".into()),
            (root.join("types/global.d.ts"), "plain needle".into()),
            (root.join("types/plain-only.d.ts"), String::new()),
        ]
        .into(),
    });
    let set = create_remote_read_only_tools(&root, backend.clone(), None).unwrap();
    let mut registry = pi_rs::Registry::default();
    registry.register(Arc::new(set)).unwrap();
    let model = ModelScript(Mutex::new(vec![]));
    let agent = pi_rs::Agent {
        model: &model,
        model_name: "fixture",
        registry: &registry,
        system_prompt: "fixture",
        limits: pi_rs::Limits::default(),
    };
    let mut session = pi_rs::Session::with_store(pi_rs::MemoryStore::default()).unwrap();
    let (_, mut inputs) = tokio::sync::mpsc::channel(1);
    agent
        .run(
            &mut session,
            Some("search".into()),
            &mut inputs,
            &CancellationToken::new(),
            &mut |_: pi_rs::Notification<'_>| {},
        )
        .await
        .unwrap();
    let requests = model.0.lock().unwrap();
    let results: Vec<_> = requests[1]
        .messages
        .iter()
        .filter_map(|m| {
            if let pi_rs::Message::Tool {
                call_id,
                content,
                is_error,
                ..
            } = m
            {
                Some((call_id, content, is_error))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(results.len(), 4);
    for (id, content, is_error) in results {
        assert!(!is_error, "{id}: {content}");
        assert!(
            content.contains(match id.as_str() {
                "read" | "grep" => "literal needle",
                _ => "global.d.ts",
            }),
            "{id}: {content}"
        );
        assert!(
            !content.contains("plain needle") && !content.contains("plain-only.d.ts"),
            "{id}: {content}"
        );
    }
    let calls = backend.calls.lock().unwrap();
    assert_eq!(calls.len(), 4);
    assert!(calls.iter().all(|(name, path)| {
        path == &root.join(if *name == "read" {
            "@types/global.d.ts"
        } else {
            "@types"
        })
    }));
}

const SEARCH_TOOLS: [&str; 3] = ["find", "ls", "grep"];

type SearchCall = (&'static str, PathBuf);

#[derive(Default)]
struct SearchBackend {
    entries: BTreeMap<PathBuf, std::io::Result<bool>>,
    calls: Mutex<Vec<SearchCall>>,
    cancel_on: Option<(&'static str, CancellationToken)>,
}

impl SearchBackend {
    fn record(&self, operation: &'static str, path: &Path) {
        self.calls
            .lock()
            .unwrap()
            .push((operation, path.to_owned()));
        if let Some((trigger, token)) = &self.cancel_on
            && *trigger == operation
        {
            token.cancel();
        }
    }

    fn probe(&self, path: &Path) -> Result<Option<bool>> {
        self.record("probe", path);
        match self.entries.get(path) {
            Some(Ok(directory)) => Ok(Some(*directory)),
            Some(Err(error)) => Err(std::io::Error::new(error.kind(), error.to_string()).into()),
            None => Ok(None),
        }
    }
}

#[async_trait::async_trait]
impl FindOperations for SearchBackend {
    async fn exists(&self, path: &Path) -> Result<bool> {
        Ok(self.probe(path)?.is_some())
    }

    async fn glob(&self, _: &str, path: &Path, _: FindOptions) -> Result<Vec<PathBuf>> {
        self.record("glob", path);
        Ok(vec![PathBuf::from("child")])
    }
}

#[async_trait::async_trait]
impl LsOperations for SearchBackend {
    async fn exists(&self, path: &Path) -> Result<bool> {
        Ok(self.probe(path)?.is_some())
    }

    async fn stat(&self, path: &Path) -> Result<LsStat> {
        self.record("stat", path);
        Ok(LsStat {
            is_directory: matches!(self.entries.get(path), Some(Ok(true))),
        })
    }

    async fn readdir(&self, path: &Path) -> Result<Vec<String>> {
        self.record("readdir", path);
        Ok(vec!["child".into()])
    }
}

#[async_trait::async_trait]
impl GrepOperations for SearchBackend {
    async fn is_directory(&self, path: &Path) -> Result<bool> {
        self.probe(path)?
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound).into())
    }

    async fn search(
        &self,
        request: GrepRequest,
        _: CancellationToken,
        _: tokio::sync::mpsc::Sender<GrepMatch>,
    ) -> Result<()> {
        self.record("search", &request.path);
        Ok(())
    }
}

fn search_root() -> PathBuf {
    // The tools rebuild resolved paths from components before formatting errors.
    let base = if cfg!(windows) {
        r"C:\remote"
    } else {
        "/remote"
    };
    Path::new(base).join("O'Brien\u{3000}cwd")
}

fn search_home() -> PathBuf {
    search_root().with_file_name("O'Brien\u{a0}home")
}

async fn invoke_search(
    name: &str,
    path: &str,
    backend: &Arc<SearchBackend>,
    context: ToolContext,
) -> (Outcome, Vec<SearchCall>) {
    let root = search_root();
    let remote_home = Some(search_home());
    let tool = match name {
        "find" => pi_rs_remote_find::create_find_tool_with_options(
            &root,
            backend.clone(),
            pi_rs_remote_find::FindToolOptions { remote_home },
        ),
        "ls" => pi_rs_remote_ls::create_ls_tool_with_options(
            &root,
            backend.clone(),
            pi_rs_remote_ls::LsToolOptions { remote_home },
        ),
        "grep" => pi_rs_remote_grep::create_grep_tool_with_options(
            &root,
            backend.clone(),
            pi_rs_remote_grep::GrepToolOptions { remote_home },
        ),
        _ => unreachable!(),
    }
    .unwrap();
    let args = if name == "ls" {
        json!({"path": path})
    } else {
        json!({"path": path, "pattern": "needle"})
    };
    let outcome = tool.invoke(args, context).await;
    let calls = std::mem::take(&mut *backend.calls.lock().unwrap());
    (outcome, calls)
}

fn search_steps(name: &str, path: &Path) -> Vec<SearchCall> {
    match name {
        "find" => vec![("glob", path.to_owned())],
        "ls" => vec![
            ("stat", path.to_owned()),
            ("readdir", path.to_owned()),
            ("stat", path.join("child")),
        ],
        "grep" => vec![("search", path.to_owned())],
        _ => unreachable!(),
    }
}

#[tokio::test]
async fn remote_searches_keep_existing_spelling_and_vary_only_the_input() {
    let written = search_root().join("会議\u{3000}資料");
    let sibling = search_root().join("会議 資料");
    let home_written = search_home().join("meeting\u{a0}notes");
    let home_sibling = search_home().join("meeting notes");
    let backend = Arc::new(SearchBackend {
        entries: [
            (written.clone(), Ok(true)),
            (sibling, Ok(true)),
            (home_sibling.clone(), Ok(true)),
        ]
        .into(),
        ..SearchBackend::default()
    });
    for name in SEARCH_TOOLS {
        let (outcome, calls) = invoke_search(name, "会議\u{3000}資料", &backend, context()).await;
        assert!(
            matches!(outcome, Outcome::Succeeded(_)),
            "{name}: {outcome:?}"
        );
        let mut expected = vec![("probe", written.clone())];
        expected.extend(search_steps(name, &written));
        assert_eq!(calls, expected, "{name}");

        let (outcome, calls) =
            invoke_search(name, "~/meeting\u{a0}notes", &backend, context()).await;
        assert!(
            matches!(outcome, Outcome::Succeeded(_)),
            "{name}: {outcome:?}"
        );
        let mut expected = vec![
            ("probe", home_written.clone()),
            ("probe", home_sibling.clone()),
        ];
        expected.extend(search_steps(name, &home_sibling));
        assert_eq!(calls, expected, "{name}");
    }
}

#[tokio::test]
async fn remote_searches_try_distinct_resolved_spellings_in_order() {
    // Varying AM in the discarded component produces a duplicate resolved path.
    let path = "ignored AM.txt/../d'\u{a0}AM.txt";
    let candidates = [
        "d'\u{a0}AM.txt",
        "d\u{2019}\u{a0}AM.txt",
        "d' AM.txt",
        "d'\u{202f}AM.txt",
        "d\u{2019} AM.txt",
    ]
    .map(|name| search_root().join(name));
    let empty = Arc::new(SearchBackend::default());
    let backend = Arc::new(SearchBackend {
        entries: [
            (candidates[3].clone(), Ok(true)),
            (candidates[4].clone(), Ok(true)),
        ]
        .into(),
        ..SearchBackend::default()
    });
    for name in SEARCH_TOOLS {
        let (outcome, calls) = invoke_search(name, path, &backend, context()).await;
        assert!(
            matches!(outcome, Outcome::Succeeded(_)),
            "{name}: {outcome:?}"
        );
        let mut expected: Vec<_> = candidates[..4]
            .iter()
            .cloned()
            .map(|p| ("probe", p))
            .collect();
        expected.extend(search_steps(name, &candidates[3]));
        assert_eq!(calls, expected, "{name}");

        let (outcome, calls) = invoke_search(name, path, &empty, context()).await;
        assert!(
            matches!(outcome, Outcome::Failed(ref text)
                if *text == format!("Path not found: {}", candidates[0].display())),
            "{name}: {outcome:?}"
        );
        assert_eq!(calls, candidates.clone().map(|p| ("probe", p)), "{name}");
    }
}

#[tokio::test]
async fn remote_searches_keep_escaping_in_file_url_fallbacks_and_reject_invalid_inputs() {
    let prefix = if cfg!(windows) {
        "file:///C:/remote"
    } else {
        "file:///remote"
    };
    let written = search_root().with_file_name("Q%20A\u{3000}B#notes");
    let fallback = search_root().with_file_name("Q%20A B#notes");
    let backend = Arc::new(SearchBackend {
        entries: [(fallback.clone(), Ok(true))].into(),
        ..SearchBackend::default()
    });
    for name in SEARCH_TOOLS {
        let url = format!("{prefix}/Q%2520A%E3%80%80B%23notes");
        let (outcome, calls) = invoke_search(name, &url, &backend, context()).await;
        assert!(
            matches!(outcome, Outcome::Succeeded(_)),
            "{name}: {outcome:?}"
        );
        let mut expected = vec![("probe", written.clone()), ("probe", fallback.clone())];
        expected.extend(search_steps(name, &fallback));
        assert_eq!(calls, expected, "{name}");
        for invalid in [
            format!("{prefix}/A%2fB%E3%80%80notes"),
            "~//meeting\u{3000}notes".into(),
        ] {
            let (outcome, calls) = invoke_search(name, &invalid, &backend, context()).await;
            assert!(matches!(outcome, Outcome::Failed(_)), "{name}: {outcome:?}");
            assert!(calls.is_empty(), "{name}: {calls:?}");
        }
    }
}

#[tokio::test]
async fn remote_searches_stop_at_an_existing_file_or_a_probe_failure() {
    use std::io::{Error as IoError, ErrorKind};

    let path = "d'\u{a0}notes";
    let written = search_root().join(path);
    let curly = search_root().join("d\u{2019}\u{a0}notes");
    let plain = search_root().join("d' notes");
    let files = Arc::new(SearchBackend {
        entries: [(written.clone(), Ok(false)), (plain.clone(), Ok(true))].into(),
        ..SearchBackend::default()
    });
    let (outcome, calls) = invoke_search("grep", path, &files, context()).await;
    assert!(matches!(outcome, Outcome::Succeeded(_)), "{outcome:?}");
    assert_eq!(
        calls,
        [("probe", written.clone()), ("search", written.clone())]
    );
    let (outcome, calls) = invoke_search("ls", path, &files, context()).await;
    assert!(matches!(outcome, Outcome::Failed(ref text) if text.starts_with("Not a directory")));
    assert_eq!(
        calls,
        [("probe", written.clone()), ("stat", written.clone())]
    );

    let denied = Arc::new(SearchBackend {
        entries: [
            (
                curly.clone(),
                Err(IoError::new(ErrorKind::PermissionDenied, "probe denied")),
            ),
            (plain.clone(), Ok(true)),
        ]
        .into(),
        ..SearchBackend::default()
    });
    for name in SEARCH_TOOLS {
        let (outcome, calls) = invoke_search(name, path, &denied, context()).await;
        assert!(
            matches!(outcome, Outcome::Failed(ref text)
                if *text == format!("Could not check {}: probe denied", curly.display())),
            "{name}: {outcome:?}"
        );
        assert_eq!(
            calls,
            [("probe", written.clone()), ("probe", curly.clone())],
            "{name}"
        );
    }

    let missing = Arc::new(SearchBackend {
        entries: [
            (written.clone(), Err(IoError::from(ErrorKind::NotFound))),
            (plain.clone(), Ok(true)),
        ]
        .into(),
        ..SearchBackend::default()
    });
    for name in SEARCH_TOOLS {
        let (outcome, calls) = invoke_search(name, path, &missing, context()).await;
        assert!(
            matches!(outcome, Outcome::Succeeded(_)),
            "{name}: {outcome:?}"
        );
        let mut expected = vec![
            ("probe", written.clone()),
            ("probe", curly.clone()),
            ("probe", plain.clone()),
        ];
        expected.extend(search_steps(name, &plain));
        assert_eq!(calls, expected, "{name}");
    }
}

#[tokio::test]
async fn remote_searches_report_non_missing_errors_even_with_one_resolved_path() {
    use std::io::{Error as IoError, ErrorKind};

    let resolved = search_root().join("parent").join("child");
    // Also exercise a slash-separated drive path on Windows. The failed
    // probe and the full diagnostic must agree on its native spelling.
    let absolute = resolved.to_str().unwrap().replace('\\', "/");
    let backend = Arc::new(SearchBackend {
        entries: [(
            resolved.clone(),
            Err(IoError::new(ErrorKind::NotADirectory, "parent is a file")),
        )]
        .into(),
        ..SearchBackend::default()
    });
    for name in SEARCH_TOOLS {
        for input in [
            "parent/child",
            "ignored AM.txt/../parent/child",
            absolute.as_str(),
        ] {
            let (outcome, calls) = invoke_search(name, input, &backend, context()).await;
            assert!(
                matches!(outcome, Outcome::Failed(ref text)
                    if *text == format!("Could not check {}: parent is a file", resolved.display())),
                "{name}: {outcome:?}"
            );
            assert_eq!(calls, [("probe", resolved.clone())], "{name}");
        }
    }
}

#[tokio::test]
async fn remote_search_cancellation_stops_further_backend_calls() {
    let available = search_root().join("meeting notes");
    let missing = search_root().join("meeting\u{3000}notes");
    for name in SEARCH_TOOLS {
        let ctx = context();
        ctx.cancellation.cancel();
        let backend = Arc::new(SearchBackend::default());
        let (outcome, calls) = invoke_search(name, "meeting notes", &backend, ctx).await;
        assert!(matches!(outcome, Outcome::Failed(ref text) if text == "Operation aborted"));
        assert!(calls.is_empty(), "{name}: {calls:?}");

        for (input, path) in [
            ("meeting notes", &available),
            ("meeting\u{3000}notes", &missing),
        ] {
            let ctx = context();
            let backend = Arc::new(SearchBackend {
                entries: [(available.clone(), Ok(true))].into(),
                cancel_on: Some(("probe", ctx.cancellation.clone())),
                ..SearchBackend::default()
            });
            let (outcome, calls) = invoke_search(name, input, &backend, ctx).await;
            assert!(matches!(outcome, Outcome::Failed(ref text) if text == "Operation aborted"));
            assert_eq!(calls, [("probe", path.to_path_buf())], "{name}");
        }
    }

    let mut expected = vec![("probe", available.clone())];
    for operation in ["stat", "readdir"] {
        let ctx = context();
        let backend = Arc::new(SearchBackend {
            entries: [(available.clone(), Ok(true))].into(),
            cancel_on: Some((operation, ctx.cancellation.clone())),
            ..SearchBackend::default()
        });
        let (outcome, calls) = invoke_search("ls", "meeting notes", &backend, ctx).await;
        assert!(matches!(outcome, Outcome::Failed(ref text) if text == "Operation aborted"));
        expected.push((operation, available.clone()));
        assert_eq!(calls, expected);
    }

    for (name, operation) in [("find", "glob"), ("grep", "search")] {
        let ctx = context();
        let backend = Arc::new(SearchBackend {
            entries: [(available.clone(), Ok(true))].into(),
            cancel_on: Some((operation, ctx.cancellation.clone())),
            ..SearchBackend::default()
        });
        let (outcome, calls) = invoke_search(name, "meeting notes", &backend, ctx).await;
        assert!(
            matches!(outcome, Outcome::Failed(ref text) if text == "Operation aborted"),
            "{name}: {outcome:?}"
        );
        assert_eq!(
            calls,
            [("probe", available.clone()), (operation, available.clone())],
            "{name}"
        );
    }
}
