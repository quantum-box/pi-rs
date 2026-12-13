#[test]
fn mcp_stdio_startup_waits_at_model_and_discovery_tool_boundaries() {
    let interpreter = if cfg!(windows) { "python" } else { "python3" };
    let output = std::process::Command::new(interpreter)
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/mcp_background_discovery.py"
        ))
        .arg(env!("CARGO_BIN_EXE_pi"))
        .output()
        .expect("start MCP discovery fixture");
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}
