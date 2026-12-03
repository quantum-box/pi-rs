#[test]
fn mcp_protocol_selection_over_stdio_and_http() {
    let interpreter = if cfg!(windows) { "python" } else { "python3" };
    let output = std::process::Command::new(interpreter)
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/mcp_protocol_parity.py"
        ))
        .arg(env!("CARGO_BIN_EXE_pi"))
        .output()
        .expect("start protocol parity fixture");
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}
