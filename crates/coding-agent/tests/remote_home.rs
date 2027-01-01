use pi_rs::{CancellationToken, Extension, Outcome, Result, Tool, ToolContext};
use pi_rs_coding_agent::coding::{
    CodingTools, ConditionalEdit, EditOperations, EditToolOptions, ReadOperations,
    RemotePathOptions, WriteOperations, create_edit_tool_with_path_options, create_read_tool,
    create_read_tool_with_options, create_write_tool, create_write_tool_with_options,
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Backend(Mutex<Vec<PathBuf>>);
impl Backend {
    fn record(&self, path: &Path) {
        self.0.lock().unwrap().push(path.into());
    }
}
#[async_trait::async_trait]
impl ReadOperations for Backend {
    async fn access(&self, path: &Path) -> Result<()> {
        self.record(path);
        Ok(())
    }
    async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
        Ok(b"old".to_vec())
    }
    async fn detect_image_mime_type(&self, _: &Path) -> Result<Option<String>> {
        Ok(None)
    }
}
#[async_trait::async_trait]
impl WriteOperations for Backend {
    async fn mkdir(&self, _: &Path) -> Result<()> {
        Ok(())
    }
    async fn write_file(&self, path: &Path, _: &str) -> Result<()> {
        self.record(path);
        Ok(())
    }
}
#[async_trait::async_trait]
impl EditOperations for Backend {
    async fn access(&self, path: &Path) -> Result<()> {
        self.record(path);
        Ok(())
    }
    async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
        Ok(b"old".to_vec())
    }
    async fn write_file(&self, _: &Path, _: &str) -> Result<()> {
        unreachable!()
    }
    async fn write_if_unchanged(&self, path: &Path, _: &[u8], _: &str) -> Result<ConditionalEdit> {
        self.record(path);
        Ok(ConditionalEdit::Applied)
    }
}
fn context() -> ToolContext {
    ToolContext {
        operation_id: uuid::Uuid::new_v4(),
        cancellation: CancellationToken::new(),
    }
}
fn args(name: &str, path: &str) -> Value {
    match name {
        "read" => json!({"path":path}),
        "write" => json!({"path":path, "content":"x"}),
        _ => json!({"path":path, "oldText":"old", "newText":"new"}),
    }
}
async fn exercise(
    tools: &[Arc<dyn Tool>],
    backend: &Backend,
    input: &str,
    expected: Option<&Path>,
) {
    for tool in tools {
        let name = tool.spec().name;
        let outcome = tool.invoke(args(&name, input), context()).await;
        match expected {
            Some(path) => {
                assert!(
                    matches!(
                        outcome,
                        Outcome::Succeeded(_) | Outcome::SucceededWithDetails { .. }
                    ),
                    "{outcome:?}"
                );
                let calls = backend.0.lock().unwrap();
                assert!(!calls.is_empty(), "{name}: no backend calls");
                assert!(
                    calls.iter().all(|call| call.as_path() == path),
                    "{name}: {calls:?}"
                );
            }
            None => {
                assert!(
                    matches!(outcome, Outcome::Failed(ref text) if text.contains("home directory is unavailable")),
                    "{outcome:?}"
                );
                assert!(backend.0.lock().unwrap().is_empty());
            }
        }
        backend.0.lock().unwrap().clear();
    }
}
#[tokio::test]
async fn injected_factories_use_configured_home_or_reject_tilde() {
    let root = tempfile::tempdir().unwrap();
    let home = tempfile::tempdir().unwrap();
    let backend = Arc::new(Backend::default());
    let options = RemotePathOptions {
        remote_home: Some(home.path().to_owned()),
    };
    let tools = vec![
        create_read_tool_with_options(root.path(), backend.clone(), options.clone()).unwrap(),
        create_write_tool_with_options(root.path(), backend.clone(), options.clone()).unwrap(),
        create_edit_tool_with_path_options(
            root.path(),
            backend.clone(),
            EditToolOptions::default(),
            options,
        )
        .unwrap(),
    ];
    exercise(&tools, &backend, "~/file", Some(&home.path().join("file"))).await;
    let tools = vec![
        create_read_tool(root.path(), backend.clone()).unwrap(),
        create_write_tool(root.path(), backend.clone()).unwrap(),
        create_edit_tool_with_path_options(
            root.path(),
            backend.clone(),
            EditToolOptions::default(),
            RemotePathOptions::default(),
        )
        .unwrap(),
    ];
    exercise(&tools, &backend, "~/file", None).await;
    assert!(
        create_read_tool_with_options(
            root.path(),
            backend,
            RemotePathOptions {
                remote_home: Some("relative".into())
            }
        )
        .is_err()
    );
}
#[tokio::test]
async fn injected_coding_tools_distinguish_home_relative_and_literal_at_paths() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let home = tempfile::tempdir().unwrap();
    let backend = Arc::new(Backend::default());
    for configured in [false, true] {
        let tools = CodingTools::local(&root)
            .unwrap()
            .with_read_operations(backend.clone())
            .unwrap()
            .with_write_operations(backend.clone())
            .unwrap()
            .with_edit_operations(backend.clone())
            .unwrap()
            .with_remote_home(configured.then(|| home.path().to_owned()))
            .unwrap();
        let selected: Vec<_> = tools
            .tools()
            .into_iter()
            .filter(|tool| ["read", "write", "edit"].contains(&tool.spec().name.as_str()))
            .collect();
        exercise(
            &selected,
            &backend,
            "~/file",
            configured.then_some(home.path().join("file")).as_deref(),
        )
        .await;
        for path in ["@types/global.d.ts", "@~/file"] {
            exercise(&selected, &backend, path, Some(&root.join(path))).await;
        }
    }
}

#[cfg(windows)]
#[tokio::test]
async fn injected_tools_reject_drive_relative_paths_before_backend_calls() {
    let root = tempfile::tempdir().unwrap();
    let backend = Arc::new(Backend::default());
    let tools = vec![
        create_read_tool(root.path(), backend.clone()).unwrap(),
        create_write_tool(root.path(), backend.clone()).unwrap(),
        create_edit_tool_with_path_options(
            root.path(),
            backend.clone(),
            EditToolOptions::default(),
            RemotePathOptions::default(),
        )
        .unwrap(),
    ];
    for tool in tools {
        let arguments = args(&tool.spec().name, "D:logs");
        assert!(matches!(
            tool.invoke(arguments, context()).await,
            Outcome::Failed(_)
        ));
        assert!(backend.0.lock().unwrap().is_empty());
    }
}
