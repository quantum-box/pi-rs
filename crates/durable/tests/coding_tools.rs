#![cfg(feature = "coding-tools")]

use async_trait::async_trait;
use pi_rs_core::{CancellationToken, Invocation, Outcome, ToolCall, ToolHost, ToolSpec};
use pi_rs_durable::{
    coding_tools,
    recovery::{ReplayPolicy, ToolRecovery, UncertainPolicy, recover_tool},
    runtime::RegisteredTool,
    tool,
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

struct Host;
#[async_trait]
impl ToolHost for Host {
    fn tools(&self) -> Vec<ToolSpec> {
        vec![]
    }
    async fn call(&self, _: &str, _: Value) -> Outcome {
        Outcome::Skipped("unused".into())
    }
}

async fn call(tools: &[RegisteredTool], name: &str, args: Value) -> Outcome {
    let registered = tools.iter().find(|t| t.tool.spec().name == name).unwrap();
    let invocation = Invocation {
        operation_id: uuid::Uuid::new_v4(),
        call: ToolCall {
            id: "call".into(),
            name: name.into(),
            arguments: args.to_string(),
        },
    };
    let cancel = CancellationToken::new();
    let prepared = tool::prepare(
        registered.tool.as_ref(),
        &invocation,
        &cancel,
        Duration::from_secs(5),
        jsonschema::is_valid,
    )
    .await
    .unwrap();
    tool::execute(
        registered.tool.as_ref(),
        &invocation,
        prepared,
        None,
        Arc::new(Host),
        &cancel,
        Duration::from_secs(5),
    )
    .await
    .outcome
}

#[tokio::test]
async fn coding_tools_execute_through_durable_adapter() {
    let dir = tempfile::tempdir().unwrap();
    let tools = coding_tools::local(dir.path()).unwrap();
    let mut names: Vec<_> = tools.iter().map(|t| t.tool.spec().name).collect();
    names.sort();
    assert_eq!(names, ["bash", "edit", "read", "write"]);
    let path = "@types/global.d.ts";
    let plain = dir.path().join("types/global.d.ts");
    std::fs::create_dir(plain.parent().unwrap()).unwrap();
    std::fs::write(&plain, "plain contents\n").unwrap();
    assert!(matches!(
        call(&tools, "write", json!({"path":path,"content":"one\ntwo\n"})).await,
        Outcome::Succeeded(_)
    ));
    let read = call(&tools, "read", json!({"path":path,"offset":2,"limit":1})).await;
    assert!(format!("{read:?}").contains("two"));
    let edited = call(&tools, "edit", json!({"path":path,"edits":[{"oldText":"one","newText":"ONE"},{"oldText":"two","newText":"TWO"}]})).await;
    assert!(
        matches!(
            edited,
            Outcome::Succeeded(_)
                | Outcome::SucceededWithDetails { .. }
                | Outcome::Structured { .. }
        ),
        "{edited:?}"
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join(path)).unwrap(),
        "ONE\nTWO\n"
    );
    let failed = call(
        &tools,
        "edit",
        json!({"path":path,"edits":[{"oldText":"missing","newText":"x"}]}),
    )
    .await;
    assert!(
        failed.is_error()
            && failed
                .tool_content()
                .contains("Could not find the exact text"),
        "{failed:?}"
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join(path)).unwrap(),
        "ONE\nTWO\n"
    );
    assert_eq!(std::fs::read_to_string(plain).unwrap(), "plain contents\n");
    let bash = call(&tools, "bash", json!({"command":"printf durable"})).await;
    assert!(format!("{bash:?}").contains("durable"), "{bash:?}");
    let failed = call(&tools, "bash", json!({"command":"exit 7"})).await;
    assert!(
        failed.is_error() && failed.tool_content().contains("Command exited with code 7"),
        "{failed:?}"
    );
}

#[test]
fn interrupted_changing_builtins_are_never_automatically_replayed() {
    let dir = tempfile::tempdir().unwrap();
    for tool in coding_tools::local(dir.path())
        .unwrap()
        .into_iter()
        .filter(|tool| tool.tool.spec().name != "read")
    {
        assert_eq!(
            recover_tool(
                tool.replay,
                Some(tool.replay),
                0,
                3,
                UncertainPolicy::InterruptedResult
            ),
            ToolRecovery::Interrupted
        );
        assert_eq!(
            recover_tool(
                tool.replay,
                Some(tool.replay),
                0,
                3,
                UncertainPolicy::RequireReconciliation
            ),
            ToolRecovery::Reconcile
        );
        assert_ne!(
            recover_tool(
                tool.replay,
                Some(ReplayPolicy::Safe),
                0,
                3,
                UncertainPolicy::InterruptedResult
            ),
            ToolRecovery::Replay
        );
    }
}

/// Only tools that change nothing may run again after a restart.
#[test]
fn only_the_reading_tools_are_replay_safe() {
    let dir = tempfile::tempdir().unwrap();
    let tools = coding_tools::local_selected(dir.path(), &coding_tools::TOOLS).unwrap();
    assert_eq!(tools.len(), coding_tools::TOOLS.len());
    let mut safe: Vec<_> = tools
        .iter()
        .filter(|t| t.replay == ReplayPolicy::Safe)
        .map(|t| t.tool.spec().name)
        .collect();
    safe.sort();
    assert_eq!(safe, ["find", "grep", "ls", "read"]);
}
