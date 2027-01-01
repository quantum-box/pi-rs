use std::path::Path;
use std::process::{Command, Output};

use serde_json::json;

const SERVER: &str = r#"
import json, sys
print("fixture INFO server starting", file=sys.stderr, flush=True)
if sys.argv[1] == "fail":
    print("fixture ERROR missing database", file=sys.stderr, flush=True)
    sys.exit(1)
for line in sys.stdin:
    request = json.loads(line)
    if "id" not in request:
        continue
    reply = {"jsonrpc": "2.0", "id": request["id"]}
    if request["method"] == "initialize":
        reply["result"] = {
            "protocolVersion": request["params"]["protocolVersion"],
            "serverInfo": {"name": "fixture", "version": "1"},
            "capabilities": {"tools": {}},
        }
    elif request["method"] == "tools/list":
        reply["result"] = {"tools": []}
    else:
        reply["error"] = {"code": -32601, "message": "Method unavailable"}
    print(json.dumps(reply), flush=True)
"#;

fn list(home: &Path, mode: &str) -> Output {
    let python = if cfg!(windows) { "python" } else { "python3" };
    std::fs::write(
        home.join("mcp.json"),
        json!({"mcpServers":{"fixture":{"command":python,"args":["-c",SERVER,mode]}}}).to_string(),
    )
    .unwrap();
    Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home)
        .env("PI_RS_HOME", home)
        .args(["mcp", "list"])
        .output()
        .unwrap()
}

#[test]
fn connected_server_stderr_stays_out_of_pi_output() {
    let home = tempfile::tempdir().unwrap();
    let output = list(home.path(), "serve");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(!stderr.contains("fixture INFO"), "{stderr}");
    assert!(!home.path().join("mcp.log").exists());
}

#[test]
fn failed_server_stderr_is_kept_in_the_private_log() {
    let home = tempfile::tempdir().unwrap();
    let output = list(home.path(), "fail");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("missing database"), "{stderr}");
    let log = std::fs::read_to_string(home.path().join("mcp.log")).unwrap();
    assert!(
        log.contains(
            "[fixture] error stderr: fixture INFO server starting\n    fixture ERROR missing database\n"
        ),
        "{log}"
    );
}
