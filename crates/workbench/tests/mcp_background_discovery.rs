fn run_fixture(scenario: &str) {
    let interpreter = if cfg!(windows) { "python" } else { "python3" };
    let output = std::process::Command::new(interpreter)
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/mcp_background_discovery.py"
        ))
        .arg(env!("CARGO_BIN_EXE_pi"))
        .arg(scenario)
        .output()
        .expect("start MCP discovery fixture");
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn mcp_stdio_startup_waits_at_model_and_discovery_tool_boundaries() {
    run_fixture("discovery");
}

#[test]
fn mcp_direct_startup_deadline_allows_late_publication() {
    run_fixture("foreground-deadline");
}

#[test]
fn mcp_disabling_pending_startup_withdraws_prompt_and_codemode() {
    run_fixture("disable");
}

#[test]
fn mcp_manager_refreshes_open_server_list_and_detail() {
    run_fixture("manager-list");
    run_fixture("manager-detail");
}

#[test]
fn mcp_shutdown_cancels_stalled_initialization_before_startup_timeout() {
    run_fixture("shutdown");
}

#[test]
fn mcp_dispatch_deadline_preserves_other_advertised_tool_calls() {
    run_fixture("dispatch-deadline");
}
