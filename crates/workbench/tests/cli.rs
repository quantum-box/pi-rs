use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::process::Stdio;
use std::time::{Duration, Instant};

use pi_rs::{
    Agent, CancellationToken, Limits, MemoryStore, Notification, Registry, Session, ollama::Ollama,
};
use serde_json::{Value, json};

#[cfg(unix)]
#[tokio::test]
async fn rpc_classifier_discovery_preserves_legacy_extension_wire_without_codemode() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"extensions":["-builtin:codemode"]}).to_string(),
    )
    .unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"ollama":{"models":[{"id":"alpha"},{"id":"beta"}]}}}).to_string(),
    )
    .unwrap();
    let extension = root.path().join("wire.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, pathlib, sys
duplex = '--pi-rs-extension-v2' in sys.argv
request = json.loads(sys.stdin.readline())['request'] if duplex else json.load(sys.stdin)
result = None
if request['type'] == 'describe':
    result = dict(id='wire-probe', dependencies=[], commands=[], tools=[], lifecycle_hook=True,
                  model_selection_hook=True)
elif request['type'] == 'lifecycle':
    with pathlib.Path('wire.jsonl').open('a') as log:
        log.write(json.dumps([duplex, request['event']['type']]) + '\n')
reply = dict(type='complete') if duplex else dict(version=1)
print(json.dumps(dict(reply, response={'Ok':result})), flush=True)
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let router = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = tokio::io::BufReader::new(socket);
        let mut line = String::new();
        socket.read_line(&mut line).await.unwrap();
        assert_eq!(line, "GET /models HTTP/1.1\r\n");
        loop {
            line.clear();
            assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        let body = json!({"data":[{"id":"router-only-judge","status":{"value":"loaded"},
            "architecture":{"output_modalities":["decisions"]}}]})
        .to_string();
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    });
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HTTP_PROXY", proxy_url)
        .env("PI_RS_HOME", root.path())
        .env("LLAMA_BASE_URL", endpoint)
        .args([
            "--mode",
            "rpc",
            "--no-trust",
            "--no-mcp",
            "--no-session",
            "--model",
            "alpha",
            "--extension",
        ])
        .arg(extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(concat!(
        "{\"type\":\"set_model\",\"id\":\"switch\",\"provider\":\"ollama\",\"modelId\":\"beta\"}\n",
        "{\"type\":\"shutdown\",\"id\":\"end\"}\n",
    ).as_bytes()).await.unwrap();
    let output = tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).lines().any(|line| {
        let event: Value = serde_json::from_str(line).unwrap();
        event["id"] == "switch" && event["success"] == true
    }));
    assert_eq!(
        std::fs::read_to_string(root.path().join("wire.jsonl"))
            .unwrap()
            .trim(),
        "[false, \"model_select\"]"
    );
    tokio::time::timeout(Duration::from_secs(2), router)
        .await
        .unwrap()
        .unwrap();
    let cache = std::fs::read_to_string(root.path().join("llama-classifier-models.json")).unwrap();
    assert!(cache.contains("router-only-judge"), "{cache}");
    assert_eq!(
        proxy.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn mcp_login_timeout_bounds_discovery_and_preserves_configuration() {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = format!("http://{}/mcp", listener.local_addr().unwrap());
    let config = json!({"mcpServers":{"fixture":{"url":server}}}).to_string();
    std::fs::write(root.path().join("mcp.json"), &config).unwrap();
    let directory = root.path().join("mcp-auth");
    std::fs::create_dir_all(&directory).unwrap();
    let digest = Sha256::digest(serde_json::to_vec(&("fixture", &server)).unwrap());
    let credential = directory.join(format!("{digest:x}.json"));
    std::fs::write(&credential, "existing credentials").unwrap();
    let run = |timeout: &str| {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .stderr(Stdio::piped())
            .args(["mcp", "login", "fixture", "--timeout", timeout]);
        command
    };
    for invalid in ["0", "-1", "NaN", "inf"] {
        let output = run(invalid).output().await.unwrap();
        assert!(!output.status.success(), "accepted {invalid}");
    }
    let child = run("2").kill_on_drop(true).spawn().unwrap();
    let (_socket, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let output = tokio::time::timeout(Duration::from_secs(5), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("MCP login timed out"));
    assert_eq!(
        std::fs::read_to_string(root.path().join("mcp.json")).unwrap(),
        config
    );
    assert_eq!(
        std::fs::read_to_string(credential).unwrap(),
        "existing credentials"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn mcp_login_sigint_cancels_discovery() {
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = json!({"mcpServers":{"fixture":{"url":format!("http://{}/mcp", listener.local_addr().unwrap())}}}).to_string();
    std::fs::write(root.path().join("mcp.json"), &config).unwrap();
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args(["mcp", "login", "fixture", "--timeout", "60"])
        .kill_on_drop(true);
    let child = command.spawn().unwrap();
    let (_socket, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let pid = child.id().unwrap();
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT) }, 0);
    let output = tokio::time::timeout(Duration::from_secs(5), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(output.status.code(), Some(130));
    assert_eq!(
        std::fs::read_to_string(root.path().join("mcp.json")).unwrap(),
        config
    );
    assert!(!root.path().join("mcp-auth").exists());
}

#[test]
fn mcp_add_persists_oauth_client_options() {
    let root = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args(args)
            .output()
            .unwrap()
    };
    let output = run(&[
        "mcp",
        "add",
        "remote",
        "--url",
        "https://example.com/mcp",
        "--oauth-client-id",
        "client",
        "--oauth-client-secret",
        "${CLIENT_SECRET}",
        "--oauth-callback-port",
        "12345",
        "--oauth-client-name",
        "client name",
        "--oauth-client-registration",
        "dcr",
    ]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let path = root.path().join("mcp.json");
    let config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        config["mcpServers"]["remote"]["oauth"],
        json!({"clientId":"client","clientSecret":"${CLIENT_SECRET}","callbackPort":12345,"clientName":"client name","clientRegistration":"dcr"})
    );
    for args in [
        vec![
            "mcp",
            "add",
            "remote",
            "--oauth-client-id",
            "client",
            "--",
            "server",
        ],
        vec![
            "mcp",
            "add",
            "remote",
            "--url",
            "https://example.com/mcp",
            "--oauth-client-secret",
            "secret",
        ],
        vec![
            "mcp",
            "add",
            "remote",
            "--url",
            "https://example.com/mcp",
            "--oauth-client-id",
            "client",
            "--oauth-client-registration",
            "cimd",
        ],
        vec![
            "mcp",
            "add",
            "remote",
            "--url",
            "https://example.com/mcp",
            "--oauth-callback-port",
            "0",
        ],
        vec![
            "mcp",
            "add",
            "remote",
            "--url",
            "https://example.com/mcp",
            "--oauth-client-id",
            "client",
            "--bearer-token-env-var",
            "TOKEN",
        ],
        vec![
            "mcp",
            "add",
            "remote",
            "--url",
            "https://example.com/mcp",
            "--oauth-client-id",
            "client",
            "--header",
            "authorization=Bearer token",
        ],
    ] {
        assert!(!run(&args).status.success());
    }
    let after: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(after, config);
}

#[test]
fn mcp_added_oauth_secret_reference_is_resolved_for_login() {
    let root = tempfile::tempdir().unwrap();
    let command = |args: &[&str], secret: Option<&str>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env_remove("PI_RS_TEST_MCP_SECRET")
            .args(args);
        if let Some(secret) = secret {
            command.env("PI_RS_TEST_MCP_SECRET", secret);
        }
        command.output().unwrap()
    };
    let added = command(
        &[
            "mcp",
            "add",
            "fixture",
            "--url",
            "http://127.0.0.1:1/mcp",
            "--oauth-client-id",
            "client",
            "--oauth-client-secret",
            "${PI_RS_TEST_MCP_SECRET}",
        ],
        None,
    );
    assert!(added.status.success());
    let path = root.path().join("mcp.json");
    let before = std::fs::read(&path).unwrap();
    let missing = command(&["mcp", "login", "fixture"], None);
    assert!(!missing.status.success());
    assert!(
        String::from_utf8_lossy(&missing.stderr)
            .contains("missing environment variable PI_RS_TEST_MCP_SECRET")
    );
    let resolved = command(&["mcp", "login", "fixture"], Some("private-fixture-secret"));
    assert!(!resolved.status.success());
    assert!(!String::from_utf8_lossy(&resolved.stderr).contains("missing environment variable"));
    assert!(!String::from_utf8_lossy(&resolved.stderr).contains("private-fixture-secret"));
    assert!(!String::from_utf8_lossy(&resolved.stdout).contains("private-fixture-secret"));
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(!String::from_utf8_lossy(&before).contains("private-fixture-secret"));
}

#[test]
fn mcp_logout_local_targets_trusted_project_credentials() {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let project = root.path().join(".pi");
    let auth = home.join("mcp-auth");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir_all(&auth).unwrap();
    let global_url = "https://global.example/mcp";
    let local_url = "https://local.example/mcp";
    std::fs::write(
        home.join("mcp.json"),
        json!({"mcpServers":{"service":{"url":global_url},"global-only":{"url":global_url}}})
            .to_string(),
    )
    .unwrap();
    std::fs::write(
        project.join("mcp.json"),
        json!({"mcpServers":{"service":{"url":local_url}}}).to_string(),
    )
    .unwrap();
    let credential = |url| {
        let digest = Sha256::digest(serde_json::to_vec(&("service", url)).unwrap());
        auth.join(format!("{digest:x}.json"))
    };
    let global = credential(global_url);
    let local = credential(local_url);
    std::fs::write(&global, "global").unwrap();
    std::fs::write(&local, "local").unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .args(args)
            .output()
            .unwrap()
    };
    assert!(
        !run(&["--trust", "mcp", "logout", "global-only", "--local"])
            .status
            .success()
    );
    assert!(
        !run(&["--no-trust", "mcp", "logout", "service", "--local"])
            .status
            .success()
    );
    assert!(global.exists() && local.exists());
    let output = run(&["--trust", "mcp", "logout", "service", "-l"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(global.exists());
    assert!(!local.exists());
    std::fs::write(&local, "local").unwrap();
    let output = run(&["--trust", "mcp", "logout", "service"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(global.exists());
    assert!(!local.exists());
    std::fs::write(
        project.join("mcp.json"),
        json!({"mcpServers":{"service":{"enabled":false}}}).to_string(),
    )
    .unwrap();
    let output = run(&["--trust", "mcp", "logout", "service", "--local"]);
    assert!(!output.status.success());
    assert!(global.exists());
    std::fs::write(
        project.join("mcp.json"),
        json!({"mcpServers":{"service":{"type":"sse","url":global_url}}}).to_string(),
    )
    .unwrap();
    assert!(
        !run(&["--trust", "mcp", "logout", "service", "--local"])
            .status
            .success()
    );
    assert!(global.exists());
    std::fs::write(
        project.join("mcp.json"),
        json!({"mcpServers":{"service":{"url":global_url,"exposure":"typo"}}}).to_string(),
    )
    .unwrap();
    assert!(
        !run(&["--trust", "mcp", "logout", "service", "--local"])
            .status
            .success()
    );
    assert!(global.exists());
    std::fs::write(home.join("mcp.json"), json!({"mcpServers":{"service":{"url":global_url,"enabled":null,"exposure":null,"oauth":null,"description":null,"timeout":null}}}).to_string()).unwrap();
    for project_config in [
        json!({"mcpServers":{}}),
        json!({"mcpServers":{"service":{"enabled":true}}}),
    ] {
        std::fs::write(project.join("mcp.json"), project_config.to_string()).unwrap();
        std::fs::write(&global, "global").unwrap();
        let output = run(&["--trust", "mcp", "logout", "service"]);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!global.exists());
    }
    std::fs::write(home.join("mcp.json"), json!({"mcpServers":{"service":{"url":global_url,"oauth":{"callbackUrl":null,"callbackPort":null}}}}).to_string()).unwrap();
    for project_config in [
        json!({"mcpServers":{}}),
        json!({"mcpServers":{"service":{"enabled":true}}}),
    ] {
        std::fs::write(project.join("mcp.json"), project_config.to_string()).unwrap();
        std::fs::write(&global, "global").unwrap();
        let output = run(&["--trust", "mcp", "logout", "service"]);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!global.exists());
    }
    std::fs::write(
        home.join("mcp.json"),
        json!({"mcpServers":{"service":{"url":global_url,"timeout":0}}}).to_string(),
    )
    .unwrap();
    std::fs::write(
        project.join("mcp.json"),
        json!({"mcpServers":{"service":{"enabled":true}}}).to_string(),
    )
    .unwrap();
    std::fs::write(&global, "global").unwrap();
    let output = run(&["--trust", "mcp", "logout", "service"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!global.exists());
    std::fs::write(
        project.join("mcp.json"),
        json!({"mcpServers":{"service":{"url":global_url,"timeout":0.25}}}).to_string(),
    )
    .unwrap();
    std::fs::write(&global, "global").unwrap();
    let output = run(&["--trust", "mcp", "logout", "service", "--local"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!global.exists());
    std::fs::write(&global, "global").unwrap();
    for invalid in [json!(null), json!(-0.25), json!("0.25")] {
        std::fs::write(
            project.join("mcp.json"),
            json!({"mcpServers":{"service":{"url":global_url,"timeout":invalid}}}).to_string(),
        )
        .unwrap();
        assert!(
            !run(&["--trust", "mcp", "logout", "service", "--local"])
                .status
                .success()
        );
        assert!(global.exists());
    }
    std::fs::write(home.join("mcp.json"), json!({"mcpServers":{"service":{"url":global_url,"headers":{"authorization":"Bearer static"}}}}).to_string()).unwrap();
    assert!(
        !run(&["--no-trust", "mcp", "logout", "service"])
            .status
            .success()
    );
    assert!(global.exists());
}

#[test]
fn mcp_add_saves_stdio_and_http_options() {
    let root = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args(args)
            .output()
            .unwrap()
    };
    for args in [
        vec![
            "mcp",
            "add",
            "local",
            "--cwd",
            "subdir",
            "--description",
            "Local tools",
            "--env",
            "FIRST=one=two",
            "--env",
            "EMPTY=",
            "--",
            "server",
            "--flag",
        ],
        vec![
            "mcp",
            "add",
            "remote",
            "--url",
            "https://example.com/mcp",
            "--header",
            "X-First=one",
            "--header",
            "X-Second=two=three",
            "--header",
            "x-first=latest",
            "--bearer-token-env-var",
            "TOKEN",
            "--description",
            "Remote tools",
        ],
    ] {
        let output = run(&args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let config: Value =
        serde_json::from_slice(&std::fs::read(root.path().join("mcp.json")).unwrap()).unwrap();
    assert_eq!(
        config["mcpServers"]["local"],
        json!({"command":"server", "args":["--flag"], "cwd":"subdir", "description":"Local tools", "env":{"FIRST":"one=two", "EMPTY":""}})
    );
    assert_eq!(
        config["mcpServers"]["remote"]["headers"],
        json!({"x-first":"latest", "x-second":"two=three", "Authorization":"Bearer ${TOKEN}"})
    );
    assert_eq!(
        config["mcpServers"]["remote"]["description"],
        "Remote tools"
    );
    for args in [
        vec![
            "mcp",
            "add",
            "bad",
            "--url",
            "https://example.com/mcp",
            "--cwd",
            "dir",
        ],
        vec!["mcp", "add", "bad", "--header", "X=1", "--", "server"],
        vec![
            "mcp",
            "add",
            "remote",
            "--url",
            "https://example.com/mcp",
            "--env",
            "VAR=value",
        ],
        vec!["mcp", "add", "local", "--env", "=value", "--", "server"],
        vec![
            "mcp",
            "add",
            "local",
            "--bearer-token-env-var",
            "TOKEN",
            "--",
            "server",
        ],
        vec![
            "mcp",
            "add",
            "bad",
            "--url",
            "https://example.com/mcp",
            "--header",
            "bad",
        ],
        vec![
            "mcp",
            "add",
            "remote",
            "--url",
            "https://example.com/mcp",
            "--header",
            "Bad Name=value",
        ],
        vec![
            "mcp",
            "add",
            "remote",
            "--url",
            "https://example.com/mcp",
            "--header",
            "X-Test=bad\nvalue",
        ],
        vec![
            "mcp",
            "add",
            "bad",
            "--url",
            "https://example.com/mcp",
            "--header",
            "authorization=secret",
            "--bearer-token-env-var",
            "TOKEN",
        ],
    ] {
        assert!(!run(&args).status.success());
    }
    let after: Value =
        serde_json::from_slice(&std::fs::read(root.path().join("mcp.json")).unwrap()).unwrap();
    assert_eq!(after, config);
}

#[test]
fn mcp_config_writes_validate_urls_and_report_the_removal_scope() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("agent");
    let global = home.join("mcp.json");
    let project = root.path().join(".pi/mcp.json");
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .args(args)
            .output()
            .unwrap()
    };
    for args in [
        &[
            "mcp",
            "add",
            "global",
            "--url",
            "https://example.invalid/mcp?tenant=fixture",
        ][..],
        &[
            "mcp",
            "add",
            "local",
            "--url",
            "http://127.0.0.1:1/mcp",
            "--local",
        ][..],
    ] {
        let output = run(args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let old_global = std::fs::read(&global).unwrap();
    let old_project = std::fs::read(&project).unwrap();
    for url in [
        "not a URL",
        "ftp://example.invalid/mcp",
        "http://example.invalid/mcp",
        "https://account:fixture-secret@example.invalid/mcp",
    ] {
        let result = run(&["mcp", "add", "global", "--url", url]);
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(!result.status.success());
        assert!(error.contains("MCP URL"), "{error}");
        assert!(!error.contains("fixture-secret"));
    }
    let result = run(&["mcp", "remove", "local"]);
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(!result.status.success());
    assert!(
        error.contains("No global MCP server named \"local\"") && error.contains("use --local"),
        "{error}"
    );
    let result = run(&["mcp", "remove", "--local", "global"]);
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(!result.status.success());
    assert!(
        error.contains("No project MCP server named \"global\"") && error.contains("omit --local"),
        "{error}"
    );
    assert_eq!(std::fs::read(&global).unwrap(), old_global);
    assert_eq!(std::fs::read(&project).unwrap(), old_project);
    assert!(run(&["mcp", "remove", "--local", "local"]).status.success());
    assert!(run(&["mcp", "remove", "global"]).status.success());
}

#[test]
fn startup_fork_preserves_inert_sibling_history() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.jsonl");
    let entries = [
        json!({"type":"session","version":3,"id":"legacy"}),
        json!({"type":"message","id":"a","parentId":null,"message":{"role":"user","content":"root"}}),
        json!({"type":"session_info","id":"n","parentId":"a","name":"shared name"}),
        json!({"type":"message","id":"b","parentId":"n","message":{"role":"user","content":"sibling"}}),
        json!({"type":"message","id":"c","parentId":"n","message":{"role":"user","content":"active"}}),
    ];
    let source_text = entries
        .iter()
        .map(|v| v.to_string() + "\n")
        .collect::<String>();
    std::fs::write(&source, &source_text).unwrap();
    let sessions = root.path().join("sessions");
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .args(["--offline", "--no-mcp", "--no-trust", "--session-dir"])
        .arg(&sessions)
        .arg("--fork")
        .arg(&source)
        .arg("--print")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(std::fs::read_to_string(&source).unwrap(), source_text);
    let journals: Vec<_> = std::fs::read_dir(&sessions)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "jsonl")
        })
        .collect();
    assert_eq!(journals.len(), 1);
    let destination = &journals[0];
    let mut session = Session::open(destination).unwrap();
    assert_ne!(session.external_session_id(), "legacy");
    assert_eq!(session.parent_session(), Some(source.to_str().unwrap()));
    assert_eq!(session.name(), Some("shared name"));
    assert_eq!(
        session
            .records()
            .iter()
            .filter(|record| matches!(
                &record.event,
                pi_rs::Event::SessionInfo { name: Some(_), .. }
            ))
            .count(),
        1
    );
    assert!(
        session
            .current_messages()
            .iter()
            .any(|m| matches!(m, pi_rs::Message::User { content } if content == "active"))
    );
    let sibling = session
        .records()
        .iter()
        .find(|record| {
            matches!(&record.event,
        pi_rs::Event::User { content, .. } if content == "sibling")
        })
        .unwrap()
        .id;
    session.checkout(sibling).unwrap();
    assert!(
        session
            .current_messages()
            .iter()
            .any(|m| matches!(m, pi_rs::Message::User { content } if content == "sibling"))
    );
}

#[test]
fn repeated_session_id_selects_the_last_journal() {
    let root = tempfile::tempdir().unwrap();
    let sessions = root.path().join("sessions");
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .args(["--offline", "--no-mcp", "--no-trust", "--session-dir"])
        .arg(&sessions)
        .args([
            "--session-id",
            "first",
            "--session-id",
            "last",
            "name",
            "selected",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!sessions.join("first.jsonl").exists());
    assert!(sessions.join("last.jsonl").is_file());
}

#[test]
fn jsonl_session_id_can_be_opened_by_session_and_resume() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let sessions = root.path().join("sessions");
    let run = |arguments: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .args(["--offline", "--no-mcp", "--no-trust", "--session-dir"])
            .arg(&sessions)
            .args(arguments)
            .output()
            .unwrap()
    };
    let created = run(&["--session-id", "work.jsonl", "name", "existing-marker"]);
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    assert!(sessions.join("work.jsonl.jsonl").is_file());
    for reference in [vec!["--session", "work.jsonl"], vec!["--resume=work.jsonl"]] {
        let mut arguments = reference;
        arguments.push("inspect");
        let output = run(&arguments);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("existing-marker"));
    }
    assert!(!root.path().join("work.jsonl").exists());
}

#[test]
fn missing_session_id_does_not_create_a_journal() {
    let root = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .args([
            "--offline",
            "--no-mcp",
            "--no-trust",
            "--session",
            "missing-id",
            "--print",
            "hello",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("No session found matching 'missing-id'")
    );
    assert!(!root.path().join("missing-id").exists());
}

#[test]
fn uninstall_alias_removes_packages_in_the_selected_scope() {
    for command in ["remove", "uninstall"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let project = root.path().join(".pi");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&project).unwrap();
        let source = "git:https://example.com/team/package.git";
        let settings = json!({"packages": [source, "git:https://example.com/team/other.git"]});
        for directory in [&home, &project] {
            std::fs::write(directory.join("settings.json"), settings.to_string()).unwrap();
        }
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .args([command, source, "--local"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let local: Value =
            serde_json::from_slice(&std::fs::read(project.join("settings.json")).unwrap()).unwrap();
        let global: Value =
            serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap()).unwrap();
        assert_eq!(
            local["packages"],
            json!(["git:https://example.com/team/other.git"])
        );
        assert_eq!(global, settings);
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["type"], "package_removed");
        assert_eq!(result["source"], source);
    }
}

#[test]
fn offline_package_update_is_a_noop_but_checks_requested_source() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let settings = home.join("settings.json");
    let contents = json!({"packages": ["git:https://example.com/team/package.git"]}).to_string();
    std::fs::write(&settings, &contents).unwrap();

    for source in [None, Some("git:https://example.com/team/package.git")] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command.current_dir(root.path()).env("PI_RS_HOME", &home);
        command.args(["--offline", "update"]);
        if let Some(source) = source {
            command.arg(source);
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stdout.is_empty());
        assert_eq!(std::fs::read_to_string(&settings).unwrap(), contents);
        assert!(!home.join("packages").exists());
    }

    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .args([
            "--offline",
            "update",
            "git:https://example.com/team/missing.git",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("package is not configured"));
}

#[test]
fn explicit_prompt_directory_loads_immediate_files_in_rpc() {
    let root = tempfile::tempdir().unwrap();
    let prompts = root.path().join("custom");
    let prompts_url = format!("{}%20", reqwest::Url::from_file_path(&prompts).unwrap());
    #[cfg(unix)]
    {
        let decoy = root.path().join("custom ");
        std::fs::create_dir(&decoy).unwrap();
        std::fs::write(decoy.join("space-decoy.md"), "Wrong directory").unwrap();
    }
    std::fs::create_dir_all(prompts.join("nested")).unwrap();
    std::fs::write(prompts.join("nested/deep.md"), "Nested").unwrap();
    std::fs::write(prompts.join("top.md"), "Top level").unwrap();
    for (name, content) in [
        ("review.md", "Explicit file"),
        (" review.md", "Leading space"),
        ("review[1].md", "Literal brackets"),
        ("review1.md", "Glob decoy"),
        ("url[1] notes.md", "File URL"),
        ("missing1.md", "Missing URL decoy"),
    ] {
        std::fs::write(root.path().join(name), content).unwrap();
    }
    let prompt_url = reqwest::Url::from_file_path(root.path().join("url[1] notes.md")).unwrap();
    let missing_url = reqwest::Url::from_file_path(root.path().join("missing[1].md")).unwrap();
    let plain_missing_url =
        reqwest::Url::from_file_path(root.path().join("missing url.md")).unwrap();
    std::fs::write(
        prompts.join("unicode-space.md"),
        "---\nother: value\n---\n\u{0085}\nvisible",
    )
    .unwrap();
    std::fs::write(
        prompts.join("unicode-bom.md"),
        "---\nother: value\n---\n\u{feff}\nvisible",
    )
    .unwrap();
    std::fs::write(
        prompts.join("unicode-cut.md"),
        format!("{}😀tail", "x".repeat(59)),
    )
    .unwrap();
    std::fs::write(
        prompts.join("replacement-cut.md"),
        format!("{}�tail", "x".repeat(59)),
    )
    .unwrap();
    std::fs::write(
        prompts.join("replacement-before-cut.md"),
        format!("{}�😀tail", "x".repeat(58)),
    )
    .unwrap();
    std::fs::write(
        prompts.join("two-boms.md"),
        "\u{feff}\u{feff}---\ndescription: not frontmatter\n---\nbody",
    )
    .unwrap();
    std::fs::write(prompts.join(".hidden.md"), "Hidden").unwrap();
    std::fs::write(prompts.join("ignored.md"), "Ignored").unwrap();
    std::fs::write(prompts.join(".gitignore"), "ignored.md\n").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("top.md", prompts.join("audit.md")).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--no-prompt-templates",
            "--prompt-template",
        ])
        .arg(&prompts_url)
        .args([
            "--prompt-template",
            "review.md ",
            "--prompt-template",
            " review.md ",
            "--prompt-template",
            "review[1].md ",
            "--prompt-template",
            prompt_url.as_str(),
            "--prompt-template",
            missing_url.as_str(),
            "--prompt-template",
            "missing-parent/../missing.md",
            "--prompt-template",
            plain_missing_url.as_str(),
            "--prompt-template",
            "missing.md",
            "--mode",
            "rpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            // serde_json rejects unpaired surrogate escapes; preserve the raw
            // wire line for exact assertions and normalize only for inspection.
            let normalized = line.replace("\\ud83d", "\\ufffd");
            if sender
                .send((line, serde_json::from_str::<Value>(&normalized).unwrap()))
                .is_err()
            {
                break;
            }
        }
    });
    writeln!(input, "{}", json!({"id":"commands", "type":"get_commands"})).unwrap();
    input.flush().unwrap();
    let (wire, response) = loop {
        let (wire, event) = receiver.recv_timeout(Duration::from_secs(30)).unwrap();
        assert!(
            !event["message"]
                .as_str()
                .is_some_and(|message| message.ends_with(": prompt template path does not exist")),
            "resource diagnostics belong on stderr, got {wire}"
        );
        if event["id"] == "commands" {
            break (wire, event);
        }
    };
    assert!(wire.contains(&format!("{}\\ud83d...", "x".repeat(59))));
    assert!(wire.contains(&format!("{}�\\ud83d...", "x".repeat(58))));
    assert!(wire.contains(&format!("{}�...", "x".repeat(59))));
    assert!(!wire.contains("_pi_rs_prompt_surrogates"));
    let commands = response["data"]["commands"]
        .as_array()
        .expect("command list");
    for (name, expected) in [
        ("unicode-space", "\u{0085}".to_owned()),
        ("unicode-bom", "visible".to_owned()),
        ("unicode-cut", format!("{}�...", "x".repeat(59))),
        ("two-boms", "\u{feff}---".to_owned()),
        ("review", "Explicit file".to_owned()),
        (" review", "Leading space".to_owned()),
        ("review[1]", "Literal brackets".to_owned()),
        ("url[1] notes", "File URL".to_owned()),
    ] {
        let command = commands
            .iter()
            .find(|command| command["name"] == name)
            .unwrap();
        assert_eq!(command["description"], expected, "{name}");
    }
    let builtin = commands
        .iter()
        .find(|command| command["sourceInfo"]["path"] == "builtin:plan-mode")
        .expect("builtin plan command provenance");
    assert_eq!(builtin["sourceInfo"]["source"], "builtin");
    assert_eq!(builtin["sourceInfo"]["scope"], "user");
    for name in ["top", ".hidden", "ignored", "review"] {
        assert!(
            commands
                .iter()
                .any(|command| command["name"] == name && command["source"] == "prompt"),
            "{response}"
        );
    }
    assert!(
        !commands.iter().any(|command| {
            matches!(
                command["name"].as_str(),
                Some("deep" | "review1" | "missing1" | "space-decoy")
            )
        }),
        "{response}"
    );
    #[cfg(unix)]
    assert!(
        commands
            .iter()
            .any(|command| command["name"] == "audit" && command["source"] == "prompt"),
        "{response}"
    );
    writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    drop(input);
    let result = child.wait_with_output().unwrap();
    reader.join().unwrap();
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(result.status.success(), "{stderr}");
    assert!(!stderr.contains("missing-parent"), "{stderr}");
    for name in ["missing.md", "missing url.md", "missing[1].md"] {
        let warning = format!("{name}: prompt template path does not exist");
        assert_eq!(
            stderr
                .lines()
                .filter(|line| line.ends_with(&warning))
                .count(),
            1,
            "{stderr}"
        );
    }
}

fn accept_proxy_request(listener: TcpListener) -> (TcpStream, BufReader<TcpStream>, String) {
    handle_proxy_requests(listener, |socket, reader, first| {
        Some((socket, reader, first))
    })
}

// Read peers independently so an idle connection cannot block the request.
// Keep the same receiver across all requests handled by the fixture.
fn handle_proxy_requests<T>(
    listener: TcpListener,
    handle: impl FnMut(TcpStream, BufReader<TcpStream>, String) -> Option<T>,
) -> T {
    let deadline = Instant::now() + Duration::from_secs(30);
    handle_proxy_requests_while(listener, || Instant::now() < deadline, handle)
}

fn handle_proxy_requests_while<T>(
    listener: TcpListener,
    keep_waiting: impl Fn() -> bool,
    mut handle: impl FnMut(TcpStream, BufReader<TcpStream>, String) -> Option<T>,
) -> T {
    // Windows duplicates may not retain the original listener’s nonblocking mode.
    // Without this, accept can block after a reader has received the request.
    listener.set_nonblocking(true).unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    loop {
        assert!(
            keep_waiting(),
            "proxy fixture stopped before receiving the expected request"
        );
        if let Ok((socket, reader, first)) = receiver.try_recv() {
            if let Some(result) = handle(socket, reader, first) {
                return result;
            }
            continue;
        }
        match listener.accept() {
            Ok((socket, _)) => {
                let sender = sender.clone();
                std::thread::spawn(move || {
                    // Accepted sockets can inherit O_NONBLOCK on macOS.
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_read_timeout(Some(Duration::from_secs(10)))
                        .unwrap();
                    let mut reader = BufReader::new(socket.try_clone().unwrap());
                    let mut first = String::new();
                    if reader.read_line(&mut first).is_ok() && !first.is_empty() {
                        let _ = sender.send((socket, reader, first));
                    }
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("proxy request not received: {error}"),
        }
    }
}

#[test]
fn chatgpt_plan_provider_streams_through_the_cli() {
    responses_provider_streams_through_the_cli("openai-chatgpt");
}

#[test]
fn openai_api_key_provider_streams_through_the_cli() {
    responses_provider_streams_through_the_cli("openai");
}

#[test]
fn meta_provider_streams_through_the_cli() {
    responses_provider_streams_through_the_cli("meta");
}

#[test]
fn xai_provider_streams_through_the_cli() {
    responses_provider_streams_through_the_cli("xai");
}

#[test]
fn chat_completion_vllm_priority_respects_config_and_sampling_precedence() {
    for (provider_compat, model_compat, override_compat, sampling, expected) in [
        (
            json!({"vllmPriority":7}),
            json!({}),
            json!({}),
            json!({}),
            json!(7),
        ),
        (
            json!({"vllmPriority":7}),
            json!({"vllmPriority":0}),
            json!({}),
            json!({}),
            json!(0),
        ),
        (
            json!({"vllmPriority":7}),
            json!({"vllmPriority":2}),
            json!({"vllmPriority":-3}),
            json!({}),
            json!(-3),
        ),
        (
            json!({"vllmPriority":7}),
            json!({}),
            json!({}),
            json!({"priority":4}),
            json!(4),
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{"relay":{
                "baseUrl":base, "api":"openai-completions", "apiKey":"fixture",
                "compat":provider_compat,
                "models":[{"id":"fixture-model", "compat":model_compat, "samplingParams":sampling}],
                "modelOverrides":{"fixture-model":{"compat":override_compat}}
            }}})
            .to_string(),
        )
        .unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = accept_proxy_request(listener);
            assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["priority"], expected);
            let events = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--no-tools",
                "--offline",
                "--provider",
                "relay",
                "--model",
                "fixture-model",
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        server.join().unwrap();
    }
}

#[test]
fn responses_model_sampling_uses_pi_thinking_level_and_overrides() {
    for (level, temperature, top_k) in [("high", 0.2, 40), ("off", 0.7, 10)] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(root.path().join("models.json"), json!({"providers":{"openai":{
            "baseUrl":base,
            "models":[{"id":"fixture-model","reasoning":true,
                "thinkingLevelMap":{"high":"strong"},
                "samplingParams":{"temperature":0.7,"top_p":0.9,"top_k":10,"parallel_tool_calls":false,"max_tool_calls":3,"tool_choice":"required"},
                "samplingParamsByThinkingLevel":{"high":{"temperature":0.5,"top_k":40}}}],
            "modelOverrides":{"fixture-model":{"samplingParamsByThinkingLevel":{"high":{"temperature":0.2}}}}
        }}}).to_string()).unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = accept_proxy_request(listener);
            assert!(first.starts_with("POST /v1/responses "), "{first}");
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["temperature"], temperature);
            assert_eq!(body["top_p"], 0.9);
            assert_eq!(body["top_k"], top_k);
            assert_eq!(body["parallel_tool_calls"], false);
            assert_eq!(body["max_tool_calls"], 3);
            assert_eq!(body["tool_choice"], "required");
            if level == "high" {
                assert_eq!(body["reasoning"]["effort"], "strong");
            }
            let events = "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n";
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--no-tools",
                "--offline",
                "--provider",
                "openai",
                "--model",
                "fixture-model",
                "--api-key",
                "fixture",
                "--thinking",
                level,
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        server.join().unwrap();
    }
}

#[test]
fn malformed_settings_warn_without_blocking_offline_model_listing() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let project = root.path().join("project");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(project.join(".pi")).unwrap();
    let user = home.join("settings.json");
    let local = project.join(".pi/settings.json");
    std::fs::write(&user, "{}").unwrap();
    std::fs::write(&local, "{").unwrap();
    let run = |trust: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(&project)
            .env("PI_RS_HOME", &home)
            .args(trust)
            .args(["--offline", "--no-mcp", "--list-models"])
            .output()
            .unwrap()
    };
    let result = run(&["--trust"]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let warning = String::from_utf8_lossy(&result.stderr);
    assert!(
        warning.contains("Invalid settings file") && warning.contains("settings.json"),
        "{warning}"
    );
    assert_eq!(std::fs::read_to_string(&local).unwrap(), "{");
    std::fs::write(&user, "{").unwrap();
    std::fs::write(&local, "{}").unwrap();
    let result = run(&[]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(String::from_utf8_lossy(&result.stderr).contains("Invalid settings file"));
    assert_eq!(std::fs::read_to_string(&user).unwrap(), "{");
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(&project)
        .env("PI_RS_HOME", &home)
        .arg("--session")
        .arg(root.path().join("direct.jsonl"))
        .args(["--no-trust", "--offline", "--no-mcp", "serve"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("Invalid settings file"));
}

#[cfg(unix)]
#[test]
fn project_trust_preflight_keeps_denied_rpc_workspaces_isolated() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let project = root.path().join("project");
    let local = project.join(".pi");
    let log = root.path().join("launches");
    let fixture = |path: &std::path::Path, id: &str| {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let response = json!({"version": 1, "response": {"Ok": {
            "id": id, "dependencies": [], "commands": [], "tools": [],
            "project_trust_hook": true
        }}});
        let body = if id == "project-mcp" {
            format!("printf '%s\\n' '{id}' >> \"$PI_TEST_LAUNCH_LOG\"\n")
        } else {
            format!(
                "request=$(cat)\nprintf '%s %s\\n' '{id}' \"$request\" >> \"$PI_TEST_LAUNCH_LOG\"\nprintf '%s\\n' '{response}'\n"
            )
        };
        std::fs::write(path, format!("#!/bin/sh\n{body}")).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    };
    fixture(&agent.join("extensions/global"), "global");
    fixture(&local.join("extensions/automatic"), "project-auto");
    fixture(&local.join("configured"), "project-configured");
    fixture(&local.join("packaged"), "project-package");
    symlink(local.join("packaged"), agent.join("package-alias")).unwrap();
    std::fs::write(
        agent.join("settings.json"),
        json!({"packages":["./package-alias"]}).to_string(),
    )
    .unwrap();
    let mcp = local.join("mcp");
    fixture(&mcp, "project-mcp");
    std::fs::write(
        local.join("settings.json"),
        json!({"defaultProjectTrust":"always", "extensions":["configured"], "packages":["./packaged"]}).to_string(),
    ).unwrap();
    std::fs::write(
        local.join("mcp.json"),
        json!({"mcpServers":{"fixture":{"command":mcp}}}).to_string(),
    )
    .unwrap();

    let saved = agent.join("trust.json");
    let canonical = project.canonicalize().unwrap();
    for (stored, explicit, trusted) in [
        (None, None, false),
        (Some(false), None, false),
        (Some(true), Some("--no-trust"), false),
        (Some(false), Some("--trust"), true),
    ] {
        let stored =
            stored.map(|decision| json!({(canonical.to_string_lossy()): decision}).to_string());
        if let Some(value) = &stored {
            std::fs::write(&saved, value).unwrap();
        }
        std::fs::write(&log, "").unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(&project)
            .env("HOME", root.path())
            .env("PI_RS_HOME", &agent)
            .env("PI_TEST_LAUNCH_LOG", &log)
            .args(["--offline", "--no-session", "--mode", "rpc"])
            .args(explicit)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(
            child.stdin.as_mut().unwrap(),
            r#"{{"id":"trust-fixture","type":"get_commands"}}"#
        )
        .unwrap();
        // Configured MCP servers start in the background. EOF cancels pending
        // discovery, so keep the RPC connection open until the fixture starts.
        if trusted {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !std::fs::read_to_string(&log)
                .unwrap()
                .contains("project-mcp")
                && Instant::now() < deadline
                && child.try_wait().unwrap().is_none()
            {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        let output = child.wait_with_output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}\n{stderr}");
        assert!(
            stdout.lines().any(|line| {
                let value: Value = serde_json::from_str(line).unwrap();
                value["id"] == "trust-fixture" && value["success"] == true
            }),
            "{stdout}\n{stderr}"
        );
        let launches = std::fs::read_to_string(&log).unwrap();
        assert_eq!(launches.matches("global ").count(), 1, "{launches}");
        assert!(!launches.contains("project_trust"), "{launches}");
        for id in [
            "project-auto",
            "project-configured",
            "project-package",
            "project-mcp",
        ] {
            assert_eq!(launches.contains(id), trusted, "{id}: {launches}\n{stderr}");
        }
        assert_eq!(agent.join("packages/index.json").exists(), trusted);
        assert_eq!(std::fs::read_to_string(&saved).ok(), stored);
    }
}

#[test]
fn malformed_settings_keep_other_scope_in_package_listing() {
    for (bad_global, trusted) in [(true, true), (false, true), (false, false)] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let project = root.path().join("project");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(project.join(".pi")).unwrap();
        let user = home.join("settings.json");
        let local = project.join(".pi/settings.json");
        std::fs::write(
            &user,
            if bad_global {
                "{"
            } else {
                r#"{"packages":["git:https://example.com/user.git"]}"#
            },
        )
        .unwrap();
        std::fs::write(
            &local,
            if bad_global {
                r#"{"packages":["git:https://example.com/project.git"]}"#
            } else {
                "{"
            },
        )
        .unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(&project)
            .env("PI_RS_HOME", &home)
            .args([
                if trusted { "--trust" } else { "--no-trust" },
                "--offline",
                "--no-mcp",
                "list",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains(if bad_global {
                "project.git"
            } else {
                "user.git"
            }),
            "{stdout}"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            stderr.contains("Invalid settings file"),
            bad_global || trusted,
            "{stderr}"
        );
        assert_eq!(
            std::fs::read_to_string(if bad_global { &user } else { &local }).unwrap(),
            "{"
        );
    }
}

#[test]
fn malformed_settings_keep_other_scope_package_resources_in_rpc() {
    for bad_global in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let project = root.path().join("project");
        let package = root.path().join("package");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(project.join(".pi")).unwrap();
        std::fs::create_dir_all(package.join("skills/example")).unwrap();
        std::fs::write(
            package.join("pi-package.json"),
            r#"{"pi":{"skills":["skills"]}}"#,
        )
        .unwrap();
        std::fs::write(
            package.join("skills/example/SKILL.md"),
            "---\nname: example\ndescription: Example skill\n---\nbody",
        )
        .unwrap();
        let valid = json!({"packages":[package]}).to_string();
        let (broken, expected_reason) = if bad_global {
            (
                r#"{"theme""#,
                "Expected ':' after property name in JSON at position 8 (line 1 column 9)",
            )
        } else {
            (
                "\u{feff}{\r\n  \"🐈\" 1\r\n}",
                "Expected ':' after property name in JSON at position 10 (line 2 column 8)",
            )
        };
        let user_settings = home.join("settings.json");
        let project_settings = project.join(".pi/settings.json");
        std::fs::write(&user_settings, if bad_global { broken } else { &valid }).unwrap();
        std::fs::write(&project_settings, if bad_global { &valid } else { broken }).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(&project)
            .env("PI_RS_HOME", &home)
            .args([
                "--trust",
                "--offline",
                "--no-mcp",
                "--no-session",
                "--mode",
                "rpc",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(
            child.stdin.take().unwrap(),
            "{}",
            json!({"id":"commands","type":"get_commands"})
        )
        .unwrap();
        let output = child.wait_with_output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}");
        let broken_path = if bad_global {
            user_settings
        } else {
            project_settings
        };
        let canonical_path = broken_path.canonicalize().unwrap();
        let expected = format!(
            "Warning: Invalid settings file {}: {expected_reason}",
            canonical_path.display()
        );
        assert!(stderr.lines().any(|line| line == expected), "{stderr}");
        assert_eq!(
            stderr.matches("Invalid settings file").count(),
            1,
            "{stderr}"
        );
        assert_eq!(std::fs::read_to_string(broken_path).unwrap(), broken);
        let replies: Vec<Value> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(
            replies.iter().all(|reply| reply["type"] != "error"
                || !reply["message"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("Invalid settings file")),
            "{replies:?}"
        );
        let reply = replies
            .iter()
            .find(|reply| reply["id"] == "commands")
            .unwrap();
        assert!(
            reply["data"]["commands"]
                .as_array()
                .unwrap()
                .iter()
                .any(|command| command["name"] == "skill:example"),
            "{reply}"
        );
    }
}

#[test]
fn configured_skills_load_existing_paths_after_resolving_parents() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home[12]");
    for (base, name) in [
        (root.path(), "settings-skill"),
        (home.as_path(), "home-skill"),
        (root.path(), "glob-skill"),
        (root.path(), "surviving-skill"),
        (home.as_path(), "home-surviving-skill"),
    ] {
        let directory = base.join(name);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("SKILL.md"),
            format!("---\nname: {name}\ndescription: Skill fixture\n---\n"),
        )
        .unwrap();
    }
    std::fs::write(
        root.path().join("settings.json"),
        json!({
            "skills": [
                "absent[1]/../settings-skill/SKILL.md",
                "~//absent[1]/../home-skill/SKILL.md",
                "glob-*/SKILL.md",
                "absent[1]/../surviving-*/SKILL.md",
                "~//absent[1]/../home-surviving-*/SKILL.md",
            ]
        })
        .to_string(),
    )
    .unwrap();
    let mut child = isolated_cli_command(root.path())
        .env("HOME", &home)
        .env("USERPROFILE", &home)
        .args(["--offline", "--no-trust", "--no-mcp", "--no-session"])
        .args(["--mode", "rpc", "--no-extensions", "--no-context-files"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(
        child.stdin.take().unwrap(),
        "{}",
        json!({"id": "commands", "type": "get_commands"})
    )
    .unwrap();
    let output = child.wait_with_output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(!stderr.contains("absent[1]"), "{stderr}");
    let reply = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|reply| reply["id"] == "commands")
        .unwrap();
    let commands = reply["data"]["commands"].as_array().unwrap();
    for name in [
        "skill:settings-skill",
        "skill:home-skill",
        "skill:glob-skill",
        "skill:surviving-skill",
        "skill:home-surviving-skill",
    ] {
        assert!(
            commands.iter().any(|command| command["name"] == name),
            "{name}: {reply}"
        );
    }
}

#[test]
fn home_relative_resources_preserve_literal_home_components() {
    let root = tempfile::tempdir().unwrap();
    let home_parent = root.path().join("home[12]");
    let home = home_parent.join("profile[34]");
    std::fs::create_dir_all(home.join("literal[1]")).unwrap();
    let missing = [
        (home.join("missing-template.md"), "prompt template"),
        (
            home_parent.join("missing-parent-template.md"),
            "prompt template",
        ),
        (home_parent.join("missing-skill.md"), "skill"),
    ];
    let skill = home_parent.join("leaving-home");
    std::fs::create_dir(&skill).unwrap();
    std::fs::write(
        skill.join("SKILL.md"),
        "---\nname: leaving-home\ndescription: Skill fixture\n---\n",
    )
    .unwrap();
    let mut home_with_separator = home.as_os_str().to_owned();
    home_with_separator.push(std::path::MAIN_SEPARATOR_STR);
    let prompts = [
        ("~/prompts/*.md", "prompts", "review"),
        ("~//other/*.md", "other", "triage"),
        ("~/dir//x*.md", "dir", "x-ray"),
    ];
    for (_, dir, name) in prompts {
        let dir = home.join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(format!("{name}.md")), "Prompt fixture").unwrap();
    }
    let unmatched = ["no-match-*/../valid.md", "~/no-match-*/../valid.md"];
    for dir in [root.path(), home.as_path()] {
        std::fs::write(dir.join("valid.md"), "Parent glob must stay unmatched").unwrap();
    }

    let cli = || {
        let mut command = isolated_cli_command(root.path());
        command
            .env("HOME", &home_with_separator)
            .env("USERPROFILE", &home_with_separator)
            .args(["--offline", "--no-trust", "--no-mcp", "--no-session"])
            .args(["--no-extensions", "--no-context-files"]);
        command
    };
    for pattern in unmatched {
        let output = cli()
            .args(["--print", "--prompt-template", pattern])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{pattern}: {output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr
                .replace("\\\\", "/")
                .contains("no-match-*/../valid.md\" matched no files"),
            "{pattern}: {stderr}"
        );
    }

    for configured in [false, true] {
        let mut command = cli();
        command.args(["--mode", "rpc"]);
        if configured {
            let patterns: Vec<_> = prompts
                .iter()
                .map(|(pattern, _, _)| *pattern)
                .chain(unmatched)
                .collect();
            std::fs::write(
                root.path().join("settings.json"),
                json!({"prompts": patterns}).to_string(),
            )
            .unwrap();
        } else {
            command.arg("--no-prompt-templates");
            for (pattern, _, _) in prompts {
                command.args(["--prompt-template", pattern]);
            }
            command.args([
                "--prompt-template",
                "~/literal[1]/../missing-template.md",
                "--prompt-template",
                "~/literal[1]/../../missing-parent-template.md",
                "--skill",
                "~/literal[1]/../../missing-skill.md",
                "--skill",
                "~//../leaving-*/SKILL.md",
            ]);
        }

        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(
            child.stdin.take().unwrap(),
            "{}",
            json!({"id": "commands", "type": "get_commands"})
        )
        .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "{configured}: {output:?}");
        if !configured {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            for (path, kind) in &missing {
                let warning = format!("{}: {kind} path does not exist", path.display());
                assert_eq!(
                    stderr
                        .lines()
                        .filter(|line| line.ends_with(&warning))
                        .count(),
                    1,
                    "Expected one warning for {}: {stderr}",
                    path.display()
                );
                assert!(!stdout.contains(&format!("{kind} path does not exist")));
            }
        }
        let reply = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|reply| reply["id"] == "commands")
            .unwrap();
        let commands = reply["data"]["commands"].as_array().unwrap();
        for (pattern, _, name) in prompts {
            assert!(
                commands.iter().any(|command| command["name"] == name),
                "{configured}: {pattern}: {reply}"
            );
        }
        assert!(
            commands.iter().all(|command| command["name"] != "valid"),
            "{configured}: {reply}"
        );
        if !configured {
            assert!(
                commands
                    .iter()
                    .any(|command| command["name"] == "skill:leaving-home"),
                "{reply}"
            );
        }
    }
}

#[test]
fn cli_extension_package_resolves_doubled_home_separator() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let package_name = root.path().file_name().unwrap().to_str().unwrap();
    let package = home.join(package_name);
    std::fs::create_dir_all(package.join("prompts")).unwrap();
    std::fs::write(
        package.join("pi-package.json"),
        r#"{"pi":{"prompts":["prompts"]}}"#,
    )
    .unwrap();
    std::fs::write(package.join("prompts/home-package.md"), "Package prompt").unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("HOME", &home)
        .env("USERPROFILE", &home)
        .env("PI_RS_HOME", root.path().join("agent"))
        .args(["--offline", "--no-trust", "--no-mcp", "--no-session"])
        .args(["--mode", "rpc", "--extension"])
        .arg(format!("~//{package_name}"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(
        child.stdin.take().unwrap(),
        "{}",
        json!({"id":"commands","type":"get_commands"})
    )
    .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reply = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|reply| reply["id"] == "commands")
        .unwrap();
    assert!(
        reply["data"]["commands"]
            .as_array()
            .unwrap()
            .iter()
            .any(|command| command["name"] == "home-package"),
        "{reply}"
    );
}

#[test]
fn new_rpc_session_recovers_queue_settings_per_scope() {
    for bad_global in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let project = root.path().join("project");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(project.join(".pi")).unwrap();
        let user = home.join("settings.json");
        let local = project.join(".pi/settings.json");
        std::fs::write(&user, r#"{"steeringMode":"all"}"#).unwrap();
        std::fs::write(&local, r#"{"followUpMode":"one-at-a-time"}"#).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(&project)
            .env("PI_RS_HOME", &home)
            .args([
                "--trust",
                "--offline",
                "--no-mcp",
                "--no-session",
                "--mode",
                "rpc",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let output = child.stdout.take().unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                if let Ok(event) = serde_json::from_str::<Value>(&line)
                    && sender.send(event).is_err()
                {
                    break;
                }
            }
        });
        let request = |input: &mut std::process::ChildStdin, id: &str, kind: &str| {
            writeln!(input, "{}", json!({"id":id,"type":kind})).unwrap();
            input.flush().unwrap();
            loop {
                let event = receiver.recv_timeout(Duration::from_secs(30)).unwrap();
                if event["id"] == id {
                    return event;
                }
            }
        };
        assert!(request(&mut input, "initial", "get_state")["success"] == true);
        std::fs::write(&user, r#"{"steeringMode":"one-at-a-time"}"#).unwrap();
        std::fs::write(&local, r#"{"followUpMode":"all"}"#).unwrap();
        assert!(request(&mut input, "intermediate", "new_session")["success"] == true);
        if bad_global {
            std::fs::write(&user, "{").unwrap();
            std::fs::write(&local, r#"{"followUpMode":"one-at-a-time"}"#).unwrap();
        } else {
            std::fs::write(&user, r#"{"steeringMode":"all"}"#).unwrap();
            std::fs::write(&local, "{").unwrap();
        }
        assert!(request(&mut input, "new", "new_session")["success"] == true);
        let state = request(&mut input, "state", "get_state");
        assert_eq!(
            state["data"]["steeringMode"],
            if bad_global { "one-at-a-time" } else { "all" }
        );
        assert_eq!(
            state["data"]["followUpMode"],
            if bad_global { "one-at-a-time" } else { "all" }
        );
        drop(input);
        let status = child.wait().unwrap();
        assert!(status.success());
        reader.join().unwrap();
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert!(stderr.contains("Invalid settings file"), "{stderr}");
    }
}

#[test]
fn new_rpc_session_uses_latest_worker_queue_fallback() {
    for bad_global in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let project = root.path().join("project");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(project.join(".pi")).unwrap();
        std::fs::write(
            home.join("models.json"),
            r#"{"providers":{"openai":{"models":[{"id":"second"}]}}}"#,
        )
        .unwrap();
        let user = home.join("settings.json");
        let local = project.join(".pi/settings.json");
        std::fs::write(&user, r#"{"steeringMode":"all"}"#).unwrap();
        std::fs::write(&local, r#"{"followUpMode":"one-at-a-time"}"#).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(&project)
            .env("PI_RS_HOME", &home)
            .env("OPENAI_API_KEY", "test-key")
            .args([
                "--trust",
                "--offline",
                "--no-mcp",
                "--no-session",
                "--mode",
                "rpc",
                // Switch providers below to start a new worker with the updated queue settings.
                "--provider",
                "ollama",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let output = child.stdout.take().unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                if let Ok(event) = serde_json::from_str::<Value>(&line)
                    && sender.send(event).is_err()
                {
                    break;
                }
            }
        });
        let request = |input: &mut std::process::ChildStdin, id: &str, kind: &str| {
            writeln!(input, "{}", json!({"id":id,"type":kind})).unwrap();
            input.flush().unwrap();
            loop {
                let event = receiver.recv_timeout(Duration::from_secs(30)).unwrap();
                if event["id"] == id {
                    return event;
                }
            }
        };
        assert!(request(&mut input, "initial", "get_commands")["success"] == true);
        std::fs::write(&user, r#"{"steeringMode":"one-at-a-time"}"#).unwrap();
        std::fs::write(&local, r#"{"followUpMode":"all"}"#).unwrap();
        writeln!(
            input,
            "{}",
            json!({"id":"model","type":"set_model","provider":"openai","modelId":"second"})
        )
        .unwrap();
        input.flush().unwrap();
        loop {
            let event = receiver.recv_timeout(Duration::from_secs(30)).unwrap();
            if event["id"] == "model" {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
        }
        assert!(request(&mut input, "intermediate", "get_commands")["success"] == true);
        if bad_global {
            std::fs::write(&user, "{").unwrap();
            std::fs::write(&local, r#"{"followUpMode":"one-at-a-time"}"#).unwrap();
        } else {
            std::fs::write(&user, r#"{"steeringMode":"all"}"#).unwrap();
            std::fs::write(&local, "{").unwrap();
        }
        assert!(request(&mut input, "new", "new_session")["success"] == true);
        let state = request(&mut input, "state", "get_state");
        assert_eq!(
            state["data"]["steeringMode"],
            if bad_global { "one-at-a-time" } else { "all" }
        );
        assert_eq!(
            state["data"]["followUpMode"],
            if bad_global { "one-at-a-time" } else { "all" }
        );
        drop(input);
        let status = child.wait().unwrap();
        assert!(status.success());
        reader.join().unwrap();
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert!(stderr.contains("Invalid settings file"), "{stderr}");
    }
}

#[test]
fn switching_rpc_sessions_keeps_last_good_skill_settings() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let skill = root.path().join("skill/SKILL.md");
    let session = root.path().join("initial.jsonl");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(skill.parent().unwrap()).unwrap();
    std::fs::write(
        &skill,
        "---\nname: retained-fixture\ndescription: retained skill\n---\nbody",
    )
    .unwrap();
    let settings = home.join("settings.json");
    std::fs::write(&settings, json!({"skills":[skill]}).to_string()).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .arg("--session")
        .arg(&session)
        .args(["--no-trust", "--offline", "--no-mcp", "--mode", "rpc"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if let Ok(event) = serde_json::from_str::<Value>(&line)
                && sender.send(event).is_err()
            {
                break;
            }
        }
    });
    let request = |input: &mut std::process::ChildStdin, value: Value| {
        let id = value["id"].as_str().unwrap().to_owned();
        writeln!(input, "{value}").unwrap();
        input.flush().unwrap();
        loop {
            let event = receiver.recv_timeout(Duration::from_secs(30)).unwrap();
            if event["id"] == id {
                return event;
            }
        }
    };
    assert!(request(&mut input, json!({"id":"before","type":"get_commands"}))["success"] == true);
    std::fs::write(&settings, "{").unwrap();
    assert!(request(&mut input, json!({"id":"new","type":"new_session"}))["success"] == true);
    let switched = request(
        &mut input,
        json!({"id":"switch","type":"switch_session","sessionPath":session}),
    );
    assert!(switched["success"] == true, "{switched}");
    let commands = request(&mut input, json!({"id":"after","type":"get_commands"}));
    assert!(
        commands["data"]["commands"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["name"] == "skill:retained-fixture"),
        "{commands}"
    );
    drop(input);
    assert!(child.wait().unwrap().success());
    reader.join().unwrap();
}

#[test]
fn list_models_accepts_pi_models_json_comments_and_trailing_commas() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("models.json");
    let source = concat!(
        "\u{feff}",
        r#"{
  // Keep a comment outside a quoted URL and model name.
  "providers": {
    "fixture-relay": {
      "baseUrl": "http://127.0.0.1:1/v1",
      "api": "openai-completions",
      "models": [{"id":"fixture-jsonc", "name":"quoted \"// value\"",},], // end of line
    },
  },
}"#
    );
    std::fs::write(&path, source).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--provider",
            "fixture-relay",
            "--list-models=fixture-jsonc",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).contains("fixture-jsonc"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("models.json error"));
    assert_eq!(std::fs::read_to_string(path).unwrap(), source);
}

#[test]
fn google_ai_ultra_cli_catalog_and_auth_stay_on_the_dedicated_route() {
    let root = tempfile::tempdir().unwrap();
    let auth = root.path().join("auth.json");
    let command = |client: Option<&str>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env_remove("PI_GOOGLE_AI_ULTRA_CLIENT_ID")
            .env_remove("PI_GOOGLE_AI_ULTRA_CLIENT_SECRET")
            .env_remove("PI_RS_MODEL_TOKEN")
            .env("GEMINI_API_KEY", "unrelated-api-key")
            .args(["--offline", "--no-trust", "--no-extensions"]);
        if let Some(client) = client {
            command
                .env("PI_GOOGLE_AI_ULTRA_CLIENT_ID", client)
                .env("PI_GOOGLE_AI_ULTRA_CLIENT_SECRET", "fixture-client-secret");
        }
        command
    };
    let model_list = ["--mode", "json", "--list-models=google-ai-ultra"];
    let output = command(None).args(model_list).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(!String::from_utf8_lossy(&output.stdout).contains("google-ai-ultra"));

    let client = "123-test.apps.googleusercontent.com";
    let output = command(Some(client)).args(model_list).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let models: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(models.len(), 4);
    assert!(
        models
            .iter()
            .all(|model| model["provider"] == "google-ai-ultra")
    );

    let mut saved = json!({"google-ai-ultra":{
        "type": "oauth",
        "clientId": client,
        "access": "fixture-ultra-access",
        "refresh": "fixture-ultra-refresh",
        "expires": 4102444800000_u64,
        "dpopKey": {
            "kty": "EC",
            "crv": "P-256",
            "x": "axfR8uEsQkf4vOblY6RA8ncDfYEt6zOg9KE5RdiYwpY",
            "y": "T-NC4v4af5uO5-tKfA-eFivOM1drMV7Oy7ZAaDe_UfU",
            "d": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAE"
        },
        "dpopNonce": "fixture-nonce"
    }});
    let check = |client, include_secret| {
        let mut command = command(Some(client));
        command.args([
            "--provider",
            "google-ai-ultra",
            "auth",
            "check",
            "--json",
            "--no-refresh",
        ]);
        if include_secret {
            command.arg("--credentials");
        }
        let output = command.output().unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(!stdout.contains("fixture-ultra"));
        assert!(!stdout.contains("fixture-nonce"));
        assert!(!stdout.contains("fixture-client-secret"));
        (
            output.status.code(),
            serde_json::from_str::<Value>(&stdout).unwrap(),
        )
    };

    let (code, status) = check(client, false);
    assert_eq!(code, Some(1));
    assert_eq!(status["reason"], "credentials_not_configured");
    std::fs::write(&auth, saved.to_string()).unwrap();
    let (code, status) = check(client, false);
    assert_eq!(code, Some(0), "{status}");
    assert_eq!(status["authType"], "oauth");
    let (code, status) = check(client, true);
    assert_eq!(code, Some(1));
    assert_eq!(status["reason"], "credential_not_available");
    assert_eq!(
        check("456-other.apps.googleusercontent.com", false).0,
        Some(2)
    );

    for (arguments, error) in [
        (&["auth", "print-bearer-token"][..], "reserved"),
        (
            &["--endpoint", "http://127.0.0.1:1", "--list-models"][..],
            "official",
        ),
        (
            &[
                "--api-key",
                "irrelevant-inline-key",
                "--model",
                "gemini-4-hydrogen",
                "-p",
                "fixture",
            ][..],
            "account sign-in",
        ),
    ] {
        let output = command(Some(client))
            .args(["--provider", "google-ai-ultra"])
            .args(arguments)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{output:?}");
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(error), "{stderr}");
        assert!(!stderr.contains("fixture-ultra"));
    }

    saved["google-ai-ultra"]["expires"] = 1.into();
    std::fs::write(&auth, saved.to_string()).unwrap();
    assert_eq!(check(client, false).0, Some(2));
    let output = command(None)
        .args(["auth", "logout", "google-ai-ultra"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(&auth).unwrap()).unwrap(),
        json!({})
    );
}

#[test]
fn malformed_models_json_warns_and_keeps_the_builtin_listing() {
    let root = tempfile::tempdir().unwrap();
    let models = root.path().join("models.json");
    let run = |extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env("ANTHROPIC_API_KEY", "fixture-builtin-key")
            .env_remove("ANTHROPIC_AUTH_TOKEN")
            .env_remove("ANTHROPIC_OAUTH_TOKEN")
            .env_remove("PI_RS_MODEL_TOKEN")
            .args(["--offline", "--no-trust", "--no-mcp", "--no-extensions"])
            .args(extra)
            .output()
            .unwrap()
    };
    let list = ["--provider", "anthropic", "--list-models=claude-opus"];
    let baseline = run(&list);
    assert!(baseline.status.success(), "{baseline:?}");
    assert!(String::from_utf8_lossy(&baseline.stdout).contains("claude-opus"));
    assert!(!String::from_utf8_lossy(&baseline.stderr).contains("models.json error"));

    for malformed in [
        "{",
        "{,}",
        "[,]",
        "{ // comment\n ,}",
        r#"{"providers":[,]}"#,
        "[]",
        r#"{"providers":{"anthropic":{"baseUrl":"http://unapproved.example.test","apiKey":"fixture-secret"}}}"#,
    ] {
        std::fs::write(&models, malformed).unwrap();
        let output = run(&list);
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, baseline.stdout);
        let warning = String::from_utf8_lossy(&output.stderr);
        assert_eq!(warning.matches("Warning: models.json error:").count(), 1);
        assert!(warning.contains(models.to_str().unwrap()), "{warning}");
        assert!(!warning.contains("fixture-secret"), "{warning}");
        assert_eq!(std::fs::read_to_string(&models).unwrap(), malformed);
    }

    for (selection, error) in [
        (
            &["--provider", "fixture-relay"][..],
            "unknown model provider",
        ),
        (
            &["--model", "fixture-relay/fixture-model"][..],
            "unknown model provider",
        ),
        (
            &[
                "--provider",
                "anthropic",
                "--api-key",
                "fixture-inline-secret",
            ][..],
            "requires an explicit endpoint",
        ),
    ] {
        let mut arguments = selection.to_vec();
        arguments.push("--list-models");
        let output = run(&arguments);
        assert!(!output.status.success(), "{output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(error), "{stderr}");
        assert!(!stderr.contains("fixture-inline-secret"), "{stderr}");
    }
    std::fs::write(
        root.path().join("settings.json"),
        json!({"defaultProvider":"fixture-relay","defaultModel":"fixture-model"}).to_string(),
    )
    .unwrap();
    let recovered = run(&[
        "--model",
        "anthropic/claude-opus-4-6",
        "--list-models=claude-opus-4-6",
    ]);
    assert!(recovered.status.success(), "{recovered:?}");
    assert!(String::from_utf8_lossy(&recovered.stdout).contains("claude-opus-4-6"));
    for settings in [
        json!({"defaultProvider":"fixture-relay","defaultModel":"fixture-model"}),
        json!({"defaultModel":"fixture-relay/fixture-model"}),
    ] {
        std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();
        let unscoped = run(&["--list-models"]);
        assert!(unscoped.status.success(), "{unscoped:?}");
        assert!(String::from_utf8_lossy(&unscoped.stdout).contains("claude-opus-4-6"));

        let explicitly_scoped = run(&["--provider", "fixture-relay", "--list-models"]);
        assert!(!explicitly_scoped.status.success(), "{explicitly_scoped:?}");
        assert!(
            String::from_utf8_lossy(&explicitly_scoped.stderr).contains("unknown model provider")
        );
    }
    let invalid_route = run(&[
        "--provider",
        "ollama",
        "--endpoint",
        "invalid-endpoint",
        "--list-models",
    ]);
    assert!(!invalid_route.status.success(), "{invalid_route:?}");
    assert!(String::from_utf8_lossy(&invalid_route.stderr).contains("invalid model endpoint"));

    let auth = run(&[
        "--provider",
        "anthropic",
        "auth",
        "check",
        "--json",
        "--no-refresh",
    ]);
    assert_eq!(auth.status.code(), Some(2), "{auth:?}");
    let status: Value = serde_json::from_slice(&auth.stdout).unwrap();
    assert_eq!(status["reason"], "invalid_state");
}

#[test]
fn malformed_models_json_respects_an_explicit_builtin_despite_a_stale_saved_scope() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("models.json"), "{").unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({
            "defaultProvider":"fixture-relay",
            "defaultModel":"private-model",
            "enabledModels":["fixture-relay/private-model"]
        })
        .to_string(),
    )
    .unwrap();
    let start = |extra: &[&str]| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env("ANTHROPIC_API_KEY", "fixture-key")
            .env_remove("PI_RS_MODEL_TOKEN")
            .args([
                "--mode",
                "rpc",
                "--no-session",
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
            ])
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n")
            .unwrap();
        child.wait_with_output().unwrap()
    };
    let model = "anthropic/claude-opus-4-6";
    let recovered = start(&["--model", model]);
    assert!(recovered.status.success(), "{recovered:?}");
    let state = String::from_utf8(recovered.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|event| event["id"] == "state")
        .unwrap();
    assert_eq!(state["data"]["model"]["provider"], "anthropic");
    assert_eq!(state["data"]["model"]["id"], "claude-opus-4-6");
    for (selection, expected) in [
        (
            vec!["--model", "anthropic/unknown-fixture"],
            "explicit model is unavailable in the built-in catalog",
        ),
        (
            vec!["--model", model, "--models", "fixture-relay/private-model"],
            "requested model scope is unavailable",
        ),
    ] {
        let rejected = start(&selection);
        assert!(!rejected.status.success(), "{rejected:?}");
        assert!(String::from_utf8_lossy(&rejected.stderr).contains(expected));
    }
    let local = start(&[
        "--provider",
        "ollama",
        "--model",
        "private-model",
        "--endpoint",
        "http://127.0.0.1:1/v1/chat/completions",
    ]);
    assert!(local.status.success(), "{local:?}");
    assert!(String::from_utf8_lossy(&local.stdout).contains("\"id\":\"private-model\""));

    std::fs::write(
        root.path().join("settings.json"),
        json!({"defaultProvider":"anthropic"}).to_string(),
    )
    .unwrap();
    // Test with no saved or explicit scope against both fallback cases.
    for unreadable in [false, true] {
        let models = root.path().join("models.json");
        if unreadable {
            std::fs::remove_file(&models).unwrap();
            std::fs::create_dir(&models).unwrap();
        }
        for selection in [
            &["--model", "unknown-fixture"][..],
            &["--model", "anthropic/unknown-fixture"][..],
            &["--provider", "anthropic", "--model", "unknown-fixture"][..],
            &["--model", "anthropic/unknown-fixture", "--list-models"][..],
        ] {
            let rejected = start(selection);
            assert!(!rejected.status.success(), "{rejected:?}");
            assert!(
                String::from_utf8_lossy(&rejected.stderr)
                    .contains("explicit model is unavailable in the built-in catalog")
            );
        }
        let selected = start(&["--provider", "anthropic", "--model", "claude-opus-4-6"]);
        assert!(selected.status.success(), "{selected:?}");
        assert!(String::from_utf8_lossy(&selected.stdout).contains("claude-opus-4-6"));
    }

    for settings in [
        json!({"defaultProvider":"anthropic","defaultModel":"claude-opus"}),
        json!({"defaultModel":"anthropic/claude-opus"}),
    ] {
        std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();
        let rejected = start(&[]);
        assert!(!rejected.status.success(), "{rejected:?}");
        assert!(
            String::from_utf8_lossy(&rejected.stderr)
                .contains("saved model is unavailable on the selected route")
        );
        let recovered = start(&["--model", model]);
        assert!(recovered.status.success(), "{recovered:?}");
    }
}

#[test]
fn custom_model_with_an_explicit_endpoint_survives_malformed_models_json() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("models.json");
    let (endpoint, server) = model_fixture();
    for fallback in [true, false] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        if fallback {
            std::fs::write(&path, "{").unwrap();
            command.args(["--endpoint", &endpoint]);
        } else {
            // A valid profile can route a model ID outside the bundled catalog.
            std::fs::write(
                &path,
                json!({"providers":{"ollama":{"baseUrl":endpoint}}}).to_string(),
            )
            .unwrap();
        }
        let output = command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env_remove("PI_RS_MODEL_TOKEN")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-tools",
                "--no-session",
                "--provider",
                "ollama",
                "--model",
                "private-model",
                "--print",
                "same input",
            ])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, b"fixture answer\n");
        assert_eq!(
            String::from_utf8_lossy(&output.stderr).contains("models.json error"),
            fallback
        );
    }
    server.join().unwrap();
}

fn isolated_cli_command(root: &std::path::Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root)
        .env_clear()
        .env("HOME", root)
        .env("USERPROFILE", root)
        .env("PI_RS_HOME", root);
    // Winsock needs SystemRoot to load its TCP provider in the isolated child.
    #[cfg(windows)]
    command.env(
        "SystemRoot",
        std::env::var_os("SystemRoot").expect("Windows fixture requires SystemRoot"),
    );
    command
}

mod openrouter_catalog_update {
    use super::*;
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    const KEY: &str = "sk-or-fixture-model-catalog";
    const ALLOWED: &str = "openai/gpt-6.2-sol";
    const BLOCKED: &str = "openai/gpt-5.6-sol";
    const UNKNOWN: &str = "fixture/unknown-user-model";
    const DISCOVERED: &str = "fixture/ordinary-discovery";
    const REMOTE_NAME: &str = "fixture-remote-display-data";

    fn account_models() -> Value {
        json!({"data":[
            {
                "id": ALLOWED,
                "name": REMOTE_NAME,
                "context_length": 900_000,
                "top_provider": {"context_length": 262_144, "max_completion_tokens": 32_768},
                "pricing": {
                    "prompt": "0.000003",
                    "completion": "0.000015",
                    "input_cache_read": "0.000001",
                    "input_cache_write": "0.000002"
                }
            },
            {"id": UNKNOWN, "context_length": 42}
        ]})
    }

    struct Fixture {
        root: tempfile::TempDir,
        agents: PathBuf,
        listener: tokio::net::TcpListener,
        url: String,
    }

    impl Fixture {
        async fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let agents = root.path().join("agents");
            std::fs::create_dir(&agents).unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let fixture = Self {
                root,
                agents,
                listener,
                url,
            };
            fixture.configure("fixture", true);
            fixture
        }

        fn configure(&self, route: &str, with_key: bool) {
            self.configure_key(route, with_key.then_some(KEY));
        }

        fn configure_key(&self, route: &str, key: Option<&str>) {
            std::fs::write(
                self.agents.join("models.json"),
                json!({"providers":{
                    "openrouter":{
                        "baseUrl":format!("{}/{route}/v1/", self.url),
                        "apiKey":key
                    },
                    "anthropic":{"baseUrl":format!("{}/unrelated/v1", self.url)}
                }})
                .to_string(),
            )
            .unwrap();
        }

        fn snapshot(&self) -> PathBuf {
            self.agents.join("openrouter-models.json")
        }

        async fn run(
            &self,
            args: &[&str],
            mut account_response: Option<(u16, Value)>,
        ) -> (std::process::Output, bool) {
            let mut command = isolated_cli_command(self.root.path());
            command
                .env("PI_RS_HOME", &self.agents)
                // Reject attempts to leave the fixture instead of forwarding them.
                .env("HTTP_PROXY", &self.url)
                .env("HTTPS_PROXY", &self.url)
                .env("NO_PROXY", "127.0.0.1")
                .args(["--no-trust", "--no-mcp", "--no-extensions"])
                .args(args);
            let mut command = tokio::process::Command::from(command);
            command.kill_on_drop(true);
            let output = command.output();
            tokio::pin!(output);
            let mut discovered = false;
            let result = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    tokio::select! {
                        result = &mut output => break result.unwrap(),
                        connection = self.listener.accept() => {
                            let (socket, _) = connection.unwrap();
                            let mut socket = tokio::io::BufReader::new(socket);
                            let mut request = String::new();
                            socket.read_line(&mut request).await.unwrap();
                            let mut authorization = None;
                            loop {
                                let mut line = String::new();
                                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                                if line == "\r\n" {
                                    break;
                                }
                                if let Some((name, value)) = line.split_once(':')
                                    && name.eq_ignore_ascii_case("authorization")
                                {
                                    authorization = Some(value.trim().to_owned());
                                }
                            }
                            let (status, body) = match request.trim_end() {
                                "GET /fixture/v1/models/user HTTP/1.1" => {
                                    assert_eq!(
                                        authorization.as_deref().and_then(|value| value.strip_prefix("Bearer ")),
                                        Some(KEY)
                                    );
                                    account_response.take().expect("unexpected GET /models/user")
                                }
                                "GET /fixture/v1/models HTTP/1.1"
                                | "GET /alternate/v1/models HTTP/1.1" => {
                                    discovered = true;
                                    (200, json!({"data":[{"id": DISCOVERED}]}))
                                }
                                "GET /fixture/api/ps HTTP/1.1"
                                | "GET /alternate/api/ps HTTP/1.1" if discovered => (404, json!({})),
                                _ => panic!("unexpected request for {args:?}: {request:?}"),
                            };
                            let body = body.to_string();
                            socket.write_all(
                                format!(
                                    "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\n\
                                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                    body.len()
                                ).as_bytes()
                            ).await.unwrap();
                        }
                    }
                }
            })
            .await
            .unwrap_or_else(|_| panic!("timed out running pi {args:?}"));
            assert!(
                account_response.is_none(),
                "missing GET /models/user for {args:?}: {result:?}"
            );
            (result, discovered)
        }

        async fn update(&self, offline: bool, response: Option<(u16, Value)>, success: bool) {
            let args = if offline {
                &["--offline", "update", "--models"][..]
            } else {
                &["update", "--models"][..]
            };
            let (output, discovered) = self.run(args, response).await;
            assert_eq!(output.status.success(), success, "{args:?}: {output:?}");
            assert!(!discovered, "update used the ordinary /models endpoint");
        }

        async fn list(&self, offline: bool, personalized: bool) -> BTreeMap<String, Value> {
            let mut args = vec![
                "--provider",
                "openrouter",
                "--mode",
                "json",
                "--list-models",
            ];
            if offline {
                args.insert(0, "--offline");
            }
            let (output, discovered) = self.run(&args, None).await;
            assert!(output.status.success(), "{output:?}");
            if personalized {
                assert!(
                    !discovered,
                    "a generic catalog must not widen the account list"
                );
            } else if !offline {
                assert!(discovered, "missing ordinary /models discovery");
            }
            String::from_utf8(output.stdout)
                .unwrap()
                .lines()
                .map(|line| {
                    let row: Value = serde_json::from_str(line).unwrap();
                    assert_eq!(row["provider"], "openrouter");
                    (row["model"].as_str().unwrap().to_owned(), row)
                })
                .collect()
        }
    }

    #[tokio::test]
    async fn saves_account_limits_and_uses_the_snapshot_without_refetching() {
        let fixture = Fixture::new().await;
        let settings = fixture.agents.join("settings.json");
        let settings_contents = r#"{"packages":["./missing-fixture-package"]}"#;
        std::fs::write(&settings, settings_contents).unwrap();
        let snapshot = fixture.snapshot();
        fixture.update(true, None, true).await;
        assert!(!snapshot.exists());

        let bundled = fixture.list(false, false).await;
        assert!(bundled.contains_key(ALLOWED) && bundled.contains_key(BLOCKED));

        fixture
            .update(false, Some((200, account_models())), true)
            .await;
        assert_eq!(
            std::fs::read_to_string(settings).unwrap(),
            settings_contents
        );
        assert!(!fixture.agents.join("packages").exists());

        let saved = std::fs::read_to_string(&snapshot).unwrap();
        assert!(saved.contains(ALLOWED));
        for excluded in [
            BLOCKED,
            UNKNOWN,
            REMOTE_NAME,
            KEY,
            "/fixture/v1",
            fixture.url.as_str(),
        ] {
            assert!(!saved.contains(excluded), "snapshot contained {excluded}");
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&snapshot).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        let old_time = filetime::FileTime::from_unix_time(1_600_000_000, 0);
        filetime::set_file_mtime(&snapshot, old_time).unwrap();
        fixture.update(true, None, true).await;
        for offline in [false, true] {
            let models = fixture.list(offline, true).await;
            let row = &models[ALLOWED];
            let catalog_ids: Vec<_> = models.keys().map(String::as_str).collect();
            assert_eq!(catalog_ids, [ALLOWED]);
            assert_eq!(row["name"], bundled[ALLOWED]["name"]);
            assert_eq!(row["contextWindow"], 262_144);
            assert_eq!(row["maxTokens"], 32_768);
            assert_eq!(row["cost"]["input"].as_f64(), Some(3.0));
            assert_eq!(row["cost"]["output"].as_f64(), Some(15.0));
            assert_eq!(row["cost"]["cacheRead"].as_f64(), Some(1.0));
            assert_eq!(row["cost"]["cacheWrite"].as_f64(), Some(2.0));
            assert!(!models.contains_key(DISCOVERED));
        }
        assert_eq!(std::fs::read_to_string(&snapshot).unwrap(), saved);
        assert_eq!(
            filetime::FileTime::from_last_modification_time(&std::fs::metadata(&snapshot).unwrap()),
            old_time
        );

        // A one-off CLI endpoint must not inherit the configured account's
        // list or disable ordinary discovery on another relay.
        let endpoint = format!("{}/alternate/v1/chat/completions", fixture.url);
        let (output, discovered) = fixture
            .run(
                &[
                    "--provider",
                    "openrouter",
                    "--endpoint",
                    &endpoint,
                    "--api-key",
                    KEY,
                    "--mode",
                    "json",
                    "--list-models",
                ],
                None,
            )
            .await;
        assert!(output.status.success(), "{output:?}");
        assert!(discovered);
        let alternate = String::from_utf8(output.stdout).unwrap();
        assert!(alternate.contains(BLOCKED) && alternate.contains(DISCOVERED));

        fixture.configure("alternate", true);
        assert_eq!(fixture.list(false, false).await, bundled);
        assert_eq!(std::fs::read_to_string(&snapshot).unwrap(), saved);
    }

    #[tokio::test]
    async fn same_endpoint_does_not_reuse_a_different_accounts_offline_catalog() {
        let fixture = Fixture::new().await;
        // Ensure a detectable file edit even on a filesystem with coarse mtimes.
        filetime::set_file_mtime(
            fixture.agents.join("models.json"),
            filetime::FileTime::from_unix_time(1_600_000_000, 0),
        )
        .unwrap();
        fixture
            .update(false, Some((200, account_models())), true)
            .await;
        assert!(!fixture.list(true, true).await.contains_key(BLOCKED));

        let (inline, _) = fixture
            .run(
                &[
                    "--offline",
                    "--provider",
                    "openrouter",
                    "--api-key",
                    "fixture-inline",
                    "--mode",
                    "json",
                    "--list-models",
                ],
                None,
            )
            .await;
        assert!(inline.status.success(), "{inline:?}");
        assert!(String::from_utf8(inline.stdout).unwrap().contains(BLOCKED));

        fixture.configure_key("fixture", Some("fixture-rotated"));
        assert!(fixture.list(true, false).await.contains_key(BLOCKED));
    }

    #[tokio::test]
    async fn unrelated_logout_keeps_openrouters_offline_catalog_for_both_file_sources() {
        for stored_login in [false, true] {
            let fixture = Fixture::new().await;
            fixture.configure("fixture", !stored_login);
            let auth_path = fixture.agents.join("auth.json");
            let mut auth = json!({
                "anthropic": {"type": "api_key", "key": "fixture-unrelated"}
            });
            if stored_login {
                auth["openrouter"] = json!({
                    "type": "api_key",
                    "key": KEY,
                    "endpoint": format!("{}/fixture/v1/chat/completions", fixture.url)
                });
            }
            std::fs::write(&auth_path, auth.to_string()).unwrap();
            fixture
                .update(false, Some((200, account_models())), true)
                .await;
            let before = fixture.list(true, true).await;
            assert_eq!(
                before.keys().map(String::as_str).collect::<Vec<_>>(),
                [ALLOWED]
            );

            let (logout, discovered) = fixture.run(&["logout", "anthropic"], None).await;
            assert!(logout.status.success(), "{logout:?}");
            assert!(!discovered);
            let auth = std::fs::read_to_string(&auth_path).unwrap();
            assert!(
                serde_json::from_str::<Value>(&auth)
                    .unwrap()
                    .get("anthropic")
                    .is_none()
            );
            assert_eq!(fixture.list(true, true).await, before);

            if stored_login {
                let (logout, _) = fixture.run(&["logout", "openrouter"], None).await;
                assert!(logout.status.success(), "{logout:?}");
                assert!(fixture.list(true, false).await.contains_key(BLOCKED));
            }
        }
    }

    #[tokio::test]
    async fn keeps_the_last_catalog_on_errors_and_restores_the_bundle_on_fallback() {
        let fixture = Fixture::new().await;
        let bundled = fixture.list(false, false).await;
        fixture
            .update(false, Some((200, account_models())), true)
            .await;
        let snapshot = fixture.snapshot();
        let saved = std::fs::read(&snapshot).unwrap();
        let filtered = fixture.list(false, true).await;
        assert!(!filtered.contains_key(BLOCKED));

        for (status, body) in [(500, json!({})), (200, json!({"data": {}}))] {
            fixture.update(false, Some((status, body)), false).await;
            assert_eq!(std::fs::read(&snapshot).unwrap(), saved);
            assert_eq!(fixture.list(false, true).await, filtered);
        }

        for status in [Some(401), Some(403), Some(404), None] {
            if status.is_none() {
                fixture.configure("fixture", false);
            }
            fixture
                .update(false, status.map(|code| (code, json!({}))), true)
                .await;
            assert_eq!(
                fixture.list(false, false).await,
                bundled,
                "status {status:?}"
            );
            if status.is_some() {
                fixture
                    .update(false, Some((200, account_models())), true)
                    .await;
            }
        }
    }
}

fn catalog_fallback_rpc(root: &std::path::Path, extra: &[&str]) -> std::process::Output {
    let mut child = isolated_cli_command(root)
        .args([
            "--mode",
            "rpc",
            "--no-session",
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
        ])
        .args(extra)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n")
        .unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn catalog_fallback_requires_confirmation_for_a_shadowed_saved_model() {
    let root = tempfile::tempdir().unwrap();
    let models = root.path().join("models.json");
    let model = "gpt-4.1";
    std::fs::write(
        root.path().join("settings.json"),
        json!({"defaultProvider":"openai", "defaultModel":model, "enabledModels":[model]})
            .to_string(),
    )
    .unwrap();
    std::fs::write(
        &models,
        json!({"providers":{"openai":{
            "baseUrl":"http://127.0.0.1:1/v1",
            "models":[{"id":model, "api":"openai-completions"}]
        }}})
        .to_string(),
    )
    .unwrap();
    let configured = catalog_fallback_rpc(root.path(), &[]);
    assert!(configured.status.success(), "{configured:?}");
    assert!(String::from_utf8_lossy(&configured.stdout).contains("openai-completions"));

    for malformed in [
        "{",
        "{,}",
        "[,]",
        "{ // comment\n ,}",
        r#"{"providers":[,]}"#,
    ] {
        std::fs::write(&models, malformed).unwrap();
        let rejected = catalog_fallback_rpc(root.path(), &[]);
        assert!(!rejected.status.success(), "{malformed}: {rejected:?}");
        assert!(String::from_utf8_lossy(&rejected.stderr).contains("confirm the custom route"));
        assert!(rejected.stdout.is_empty(), "{rejected:?}");
        let auth = isolated_cli_command(root.path())
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--provider",
                "openai",
                "auth",
                "check",
                "--json",
                "--no-refresh",
            ])
            .output()
            .unwrap();
        assert_eq!(auth.status.code(), Some(2), "{malformed}: {auth:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&auth.stdout).unwrap()["reason"],
            "invalid_state"
        );
        assert_eq!(std::fs::read_to_string(&models).unwrap(), malformed);
    }

    for flags in [
        &["--provider", "openai", "--model", model][..],
        &["--model", "openai/gpt-4.1", "--models", "openai/gpt-4.1"][..],
    ] {
        let confirmed = catalog_fallback_rpc(root.path(), flags);
        assert!(confirmed.status.success(), "{flags:?}: {confirmed:?}");
        assert!(String::from_utf8_lossy(&confirmed.stdout).contains("openai-responses"));
    }

    std::fs::write(
        root.path().join("settings.json"),
        json!({"defaultProvider":"openai","enabledModels":["openai/gpt-4.1"]}).to_string(),
    )
    .unwrap();
    let rejected_scope = catalog_fallback_rpc(root.path(), &[]);
    assert!(!rejected_scope.status.success(), "{rejected_scope:?}");
    assert!(
        String::from_utf8_lossy(&rejected_scope.stderr)
            .contains("scope is unavailable on a confirmed route")
    );
    assert!(rejected_scope.stdout.is_empty(), "{rejected_scope:?}");

    for (provider, flags) in [
        ("ollama", &[][..]),
        ("ollama", &["--provider", "ollama"][..]),
        ("openai", &["--provider", "openai"][..]),
    ] {
        std::fs::write(
            root.path().join("settings.json"),
            json!({"defaultProvider":provider}).to_string(),
        )
        .unwrap();
        let rejected = catalog_fallback_rpc(root.path(), flags);
        assert!(
            !rejected.status.success(),
            "{provider} {flags:?}: {rejected:?}"
        );
        assert!(
            String::from_utf8_lossy(&rejected.stderr)
                .contains("saved provider route is unavailable")
        );
        assert!(rejected.stdout.is_empty(), "{rejected:?}");
    }

    std::fs::remove_file(root.path().join("settings.json")).unwrap();
    let unsaved = catalog_fallback_rpc(root.path(), &[]);
    assert!(unsaved.status.success(), "{unsaved:?}");
    let state: Value = serde_json::from_slice(&unsaved.stdout).unwrap();
    assert_eq!(state["data"]["model"]["provider"], "ollama");
    assert_eq!(state["data"]["model"]["id"], "qwen2.5:7b");
}

#[test]
fn catalog_fallback_requires_confirmation_for_retired_defaults() {
    for (provider, model) in [
        ("ant-ling", "Ring-2.6-1T"),
        ("together", "Prism-ML/Ternary-Bonsai-27B"),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("models.json"), "{").unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({"defaultProvider":provider, "defaultModel":model}).to_string(),
        )
        .unwrap();

        let unconfirmed = catalog_fallback_rpc(root.path(), &[]);
        assert!(!unconfirmed.status.success(), "{unconfirmed:?}");
        assert!(
            String::from_utf8_lossy(&unconfirmed.stderr).contains("confirm the custom route"),
            "{unconfirmed:?}"
        );

        let confirmed = catalog_fallback_rpc(
            root.path(),
            &[
                "--endpoint",
                "http://127.0.0.1:1/v1",
                "--api-key",
                "fixture-key",
            ],
        );
        assert!(confirmed.status.success(), "{confirmed:?}");
        let state: Value = serde_json::from_slice(&confirmed.stdout).unwrap();
        assert_eq!(state["data"]["model"]["provider"], provider);
        assert_eq!(state["data"]["model"]["id"], model);
    }
}

#[test]
fn catalog_fallback_listing_uses_only_credentials_bound_to_the_explicit_endpoint() {
    const TOKEN: &str = "synthetic-listing-token";
    for (host, credential_matches) in [("localhost", true), ("127.0.0.1", false)] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let endpoint = format!("http://{host}:{port}/v1/chat/completions");
        let saved_endpoint = if credential_matches {
            endpoint.as_str()
        } else {
            "http://127.0.0.1:1/v1/chat/completions"
        };
        std::fs::write(root.path().join("models.json"), "{").unwrap();
        std::fs::write(
            root.path().join("auth.json"),
            json!({"ollama":{"type":"api_key","key":TOKEN,"endpoint":saved_endpoint}}).to_string(),
        )
        .unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, request) =
                accept_proxy_request(listener.try_clone().unwrap());
            assert_eq!(request.trim_end(), "GET /v1/models HTTP/1.1");
            let mut authorization = None;
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("authorization")
                {
                    authorization = Some(value.trim().to_owned());
                }
            }
            assert_eq!(
                authorization,
                credential_matches.then(|| format!("Bearer {TOKEN}"))
            );
            let body = r#"{"data":[{"id":"fixture-listed-model"}]}"#;
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            listener
        });
        let output = isolated_cli_command(root.path())
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--provider",
                "ollama",
                "--endpoint",
                &endpoint,
                "--list-models=fixture-listed-model",
            ])
            .output()
            .unwrap();
        assert!(output.status.success(), "{host}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("fixture-listed-model"),
            "{host}: {output:?}"
        );
        let listener = server.join().unwrap();
        listener.set_nonblocking(true).unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

#[test]
fn catalog_fallback_uses_confirmed_scope_and_endpoint_credentials() {
    const SAVED: &str = "fixture/saved[1m]:7b";
    const OTHER: &str = "fixture/other:7b";
    const TOKEN: &str = "synthetic-test-sentinel";
    const CHAT: &str = "POST /v1/chat/completions HTTP/1.1";
    const MODELS: &str = "GET /v1/models HTTP/1.1";

    let other_first = format!("{OTHER},{SAVED}");
    let qualified_saved = format!("ollama/{SAVED}:off");
    for (host, scope, profile_valid, expected_model, expected_requests) in [
        ("127.0.0.1", SAVED, false, SAVED, &[CHAT][..]),
        (
            "127.0.0.1",
            qualified_saved.as_str(),
            false,
            SAVED,
            &[CHAT][..],
        ),
        ("127.0.0.1", OTHER, false, OTHER, &[MODELS, CHAT][..]),
        (
            "127.0.0.1",
            other_first.as_str(),
            false,
            OTHER,
            &[MODELS, CHAT][..],
        ),
        ("localhost", OTHER, false, OTHER, &[MODELS, CHAT][..]),
        ("localhost", OTHER, true, OTHER, &[MODELS, CHAT][..]),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!(
            "http://{host}:{}/v1/chat/completions",
            listener.local_addr().unwrap().port()
        );
        std::fs::write(
            root.path().join("models.json"),
            if profile_valid { "{}" } else { "{" },
        )
        .unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({"defaultProvider":"ollama", "defaultModel":SAVED}).to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("auth.json"),
            json!({"ollama":{"type":"api_key","key":TOKEN,"endpoint":endpoint}}).to_string(),
        )
        .unwrap();

        let (stop, finished) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let mut requests = Vec::new();
            loop {
                let socket = match listener.accept() {
                    Ok((socket, _)) => socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if finished.recv_timeout(Duration::from_millis(5)).is_ok() {
                            return requests;
                        }
                        continue;
                    }
                    Err(error) => panic!("model fixture accept failed: {error}"),
                };
                socket.set_nonblocking(false).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut reader = BufReader::new(&socket);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let request = request.trim_end().to_owned();
                let mut authorization = None;
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':') {
                        if name.eq_ignore_ascii_case("authorization") {
                            authorization = Some(value.trim().to_owned());
                        } else if name.eq_ignore_ascii_case("content-length") {
                            length = value.trim().parse().unwrap();
                        }
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                assert_eq!(
                    authorization.as_deref(),
                    Some("Bearer synthetic-test-sentinel"),
                    "{request}"
                );
                let (body, content_type) = match request.as_str() {
                    MODELS => (
                        json!({"data":[{"id":SAVED},{"id":OTHER}]}).to_string(),
                        "application/json",
                    ),
                    CHAT => {
                        let body: Value = serde_json::from_slice(&body).unwrap();
                        assert_eq!(body["model"], expected_model);
                        (
                            concat!(
                                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":\"stop\"}]}\n\n",
                                "data: [DONE]\n\n"
                            ).into(),
                            "text/event-stream",
                        )
                    }
                    _ if profile_valid && request.starts_with("GET /api/") => {
                        write!(&socket, "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                        continue;
                    }
                    _ => panic!("unexpected fixture request {request}"),
                };
                requests.push(request);
                write!(
                    &socket,
                    "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });

        let output = isolated_cli_command(root.path())
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-tools",
                "--no-session",
                "--endpoint",
                &endpoint,
                "--models",
                scope,
                "--thinking",
                "off",
                "--print",
                "fixture prompt",
            ])
            .output()
            .unwrap();
        stop.send(()).ok();
        let requests = server.join().unwrap();
        assert!(
            output.status.success(),
            "{host} {scope} {profile_valid}: {output:?}"
        );
        assert_eq!(output.stdout, b"fixture answer\n");
        assert_eq!(
            requests, expected_requests,
            "{host} {scope} {profile_valid}"
        );
    }
}

#[test]
fn catalog_fallback_preserves_the_literal_model_on_a_verified_route() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let endpoint = format!("{base}/v1/messages");
    let model = "claude-opus";
    let settings = json!({"defaultProvider":"anthropic","defaultModel":model});
    std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();
    let path = root.path().join("models.json");
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(60);
        for expected_model in [
            model,
            model,
            "claude-opus:high",
            "anthropic/fixture-model",
            model,
        ] {
            let (socket, request, body) = loop {
                let socket = match listener.accept() {
                    Ok((socket, _)) => socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(
                            Instant::now() < deadline,
                            "missing request for {expected_model}"
                        );
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => panic!("model fixture accept failed: {error}"),
                };
                let (request, body) = read_rpc_model_fixture_request(&socket, |_| Ok(())).unwrap();
                if request.starts_with("GET /v1/models/") {
                    write!(
                        &socket,
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                    .unwrap();
                    continue;
                }
                break (socket, request, body);
            };
            assert!(request.starts_with("POST /v1/messages "), "{request}");
            let request: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(request["model"], expected_model);
            let response = concat!(
                "data: {\"type\":\"message_start\",\"message\":{\"id\":\"fixture\",\"usage\":{\"input_tokens\":2,\"output_tokens\":0}}}\n\n",
                "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"fixture answer\"}}\n\n",
                "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n",
                "data: {\"type\":\"message_stop\"}\n\n",
            );
            write!(
                &socket,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{response}",
                response.len()
            )
            .unwrap();
        }
    });

    std::fs::write(&path, "{").unwrap();
    let run = |extra: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env_remove("PI_RS_MODEL_TOKEN")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-tools",
                "--no-session",
                "--provider",
                "anthropic",
                "--thinking",
                "off",
            ])
            .args(extra)
            .args(["--print", "fixture prompt"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, b"fixture answer\n");
    };
    run(&[
        "--endpoint",
        &endpoint,
        "--api-key",
        "fixture-key",
        "--model",
        model,
    ]);
    run(&["--endpoint", &endpoint, "--api-key", "fixture-key"]);
    run(&[
        "--endpoint",
        &endpoint,
        "--api-key",
        "fixture-key",
        "--model",
        "claude-opus:high",
    ]);
    run(&[
        "--endpoint",
        &endpoint,
        "--api-key",
        "fixture-key",
        "--model",
        "anthropic/fixture-model",
    ]);
    std::fs::write(
        &path,
        json!({"providers":{"anthropic":{
            "baseUrl":base, "apiKey":"fixture-key", "models":[{"id":model}]
        }}})
        .to_string(),
    )
    .unwrap();
    run(&[]);
    server.join().unwrap();
}

#[test]
fn unreadable_models_json_warns_for_the_catalog_and_keeps_legacy_auth_strict() {
    let root = tempfile::tempdir().unwrap();
    let models = root.path().join("models.json");
    std::fs::create_dir(&models).unwrap();
    let auth = root.path().join("auth.json");
    let saved = json!({"anthropic":{"type":"api_key","key":"fixture-key"}}).to_string();
    std::fs::write(&auth, &saved).unwrap();
    let run = |extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env_remove("PI_RS_MODEL_TOKEN")
            .args(["--offline", "--no-trust", "--no-mcp", "--no-extensions"])
            .args(extra)
            .output()
            .unwrap()
    };
    let listed = run(&["--provider", "anthropic", "--list-models=claude-opus-4-6"]);
    assert!(listed.status.success(), "{listed:?}");
    assert!(String::from_utf8_lossy(&listed.stdout).contains("claude-opus-4-6"));
    let warning = String::from_utf8_lossy(&listed.stderr);
    assert!(warning.contains("models.json error:") && warning.contains("could not read the file"));
    assert!(!warning.contains("fixture-key"));

    std::fs::remove_dir(&models).unwrap();
    std::fs::write(&models, "{").unwrap();
    for command in [
        &["login", "openai-chatgpt", "--list-accounts"][..],
        &["logout", "anthropic"][..],
    ] {
        let rejected = run(command);
        assert!(!rejected.status.success(), "{rejected:?}");
        let stderr = String::from_utf8_lossy(&rejected.stderr);
        assert!(
            stderr.contains("models.json") && !stderr.contains("Ignoring the file"),
            "{stderr}"
        );
        assert_eq!(std::fs::read_to_string(&auth).unwrap(), saved);
    }
}

fn model_profile_worker(root: &std::path::Path, revision: &str) -> std::process::Output {
    let snapshot = json!({
        "value":{},
        "diagnostics":[],
        "resource_layers":[[root, {}]]
    })
    .to_string();
    let mut worker = isolated_cli_command(root)
        .env("PI_RS_WORKER_MODEL_PROFILE_REVISION", revision)
        .arg("--session")
        .arg(root.join("worker.jsonl"))
        .args([
            "--provider",
            "ollama",
            "--model",
            "fixture",
            "--endpoint",
            "http://127.0.0.1:1/v1/chat/completions",
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--stdin-control",
            "--worker-settings-stdin",
            "serve",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = worker.stdin.take().unwrap();
    input
        .write_all(&(snapshot.len() as u64).to_be_bytes())
        .unwrap();
    input.write_all(snapshot.as_bytes()).unwrap();
    drop(input);
    worker.wait_with_output().unwrap()
}

#[test]
fn worker_rejects_a_changed_models_json_revision_even_when_the_file_is_missing() {
    use sha2::{Digest, Sha256};

    let root = tempfile::tempdir().unwrap();
    let models = root.path().join("models.json");
    let original = json!({"providers":{"ollama":{"baseUrl":"http://127.0.0.1:1"}}});
    let expected = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&original).unwrap())
    );
    for changed in [None, Some("{}"), Some("{")] {
        if let Some(changed) = changed {
            std::fs::write(&models, changed).unwrap();
        }
        let rejected = model_profile_worker(root.path(), &expected);
        assert!(!rejected.status.success(), "{changed:?}: {rejected:?}");
        assert!(
            String::from_utf8_lossy(&rejected.stderr)
                .contains("worker model configuration differs from its parent"),
            "{changed:?}: {rejected:?}"
        );
    }
}

#[test]
fn worker_rejects_leaving_models_json_fallback_with_an_equivalent_catalog() {
    use sha2::{Digest, Sha256};

    let root = tempfile::tempdir().unwrap();
    let models = root.path().join("models.json");
    let empty_revision = format!("{:x}", Sha256::digest(b"{}"));
    let fallback_revision = format!("{empty_revision}:fallback");

    for changed in [None, Some("{}")] {
        std::fs::write(&models, "{").unwrap();
        let fallback = model_profile_worker(root.path(), &fallback_revision);
        assert!(fallback.status.success(), "{fallback:?}");

        if let Some(contents) = changed {
            std::fs::write(&models, contents).unwrap();
        } else {
            std::fs::remove_file(&models).unwrap();
        }
        let rejected = model_profile_worker(root.path(), &fallback_revision);
        assert!(!rejected.status.success(), "{changed:?}: {rejected:?}");
        assert!(
            String::from_utf8_lossy(&rejected.stderr)
                .contains("worker model configuration differs from its parent"),
            "{changed:?}: {rejected:?}"
        );

        let equivalent = model_profile_worker(root.path(), &empty_revision);
        assert!(equivalent.status.success(), "{changed:?}: {equivalent:?}");
    }
}

#[test]
fn model_listing_searches_ids_with_pi_token_swaps() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"ollama":{"models":[
            {"id":"nova-2p", "name":"DistinctSparkName"},
            {"id":"nova-4x", "name":"Other"}
        ]}}})
        .to_string(),
    )
    .unwrap();
    for (search, expected, absent) in [
        ("p2", "nova-2p", "nova-4x"),
        ("DistinctSparkName", "No models matching", "nova-2p"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-mcp",
                "--offline",
                "--provider",
                "ollama",
                "--endpoint",
                "http://127.0.0.1:1/v1/chat/completions",
                "--list-models",
                search,
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(text.contains(expected), "{text}");
        assert!(!text.contains(absent), "{text}");
    }
}

#[test]
fn model_listing_uses_pi_table_collation_and_spacing() {
    let root = tempfile::tempdir().unwrap();
    let models: Vec<_> = ["Za", "zA", "z-a", "z_a", "ä", "日本語", "😀"]
        .into_iter()
        .map(|id| {
            json!({
                "id":id, "contextWindow":1_250_000, "maxTokens":1_250,
                "reasoning":false, "input":["text"],
            })
        })
        .collect();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"fixture":{
            "baseUrl":"http://127.0.0.1:1/v1",
            "api":"openai-completions",
            "apiKey":"fixture",
            "models":models,
        }}})
        .to_string(),
    )
    .unwrap();
    for (locale, expected) in [
        (
            "en_US.UTF-8",
            ["😀", "ä", "z_a", "z-a", "zA", "Za", "日本語"],
        ),
        (
            "sv_SE.UTF-8",
            ["😀", "z_a", "z-a", "zA", "Za", "ä", "日本語"],
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env("LC_ALL", locale)
            .args([
                "--offline",
                "--no-mcp",
                "--no-approve",
                "--provider",
                "fixture",
                "--list-models",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let text = String::from_utf8(output.stdout).unwrap();
        let ids: Vec<_> = text
            .lines()
            .skip(1)
            .filter_map(|line| line.split_ascii_whitespace().nth(1))
            .collect();
        assert_eq!(ids, expected);
        assert!(text.contains("fixture   😀     1.3M     1.3K"));
        assert!(text.contains("fixture   日本語    1.3M     1.3K"));
    }
}

#[test]
fn unrelated_provider_loads_legacy_responses_sampling_configuration() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{
            "openai":{"models":[{"id":"legacy","samplingParams":{"stream":false}}]},
            "ollama":{"models":[{"id":"local"}]}
        }})
        .to_string(),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--no-mcp",
            "--offline",
            "--provider",
            "ollama",
            "--endpoint",
            "http://127.0.0.1:1/v1/chat/completions",
            "--list-models",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("local"));
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--no-tools",
            "--offline",
            "--provider",
            "openai",
            "--model",
            "legacy",
            "--api-key",
            "fixture",
            "--endpoint",
            "http://127.0.0.1:1/v1/responses",
            "--print",
            "hello",
        ])
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(
        error.contains("openai/legacy") && error.contains("stream"),
        "{error}"
    );
}

#[test]
fn kimi_coding_models_send_their_specific_reasoning_options() {
    for (model, deepseek) in [("k3.1-pro", false), ("kimi-for-coding-highspeed", true)] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = accept_proxy_request(listener);
            assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
            let mut length = 0;
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                let line = line.to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
                headers.push_str(&line);
            }
            assert!(headers.contains("authorization: bearer fixture"));
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["model"], model);
            assert!(body["max_tokens"].is_number());
            assert!(body.get("max_completion_tokens").is_none());
            if deepseek {
                assert_eq!(body["thinking"]["type"], "enabled");
                assert!(body.get("reasoning_effort").is_none());
            } else {
                assert_eq!(body["reasoning_effort"], "high");
                assert!(body.get("thinking").is_none());
            }
            let events = concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--no-tools",
                "--offline",
                "--provider",
                "kimi-coding",
                "--model",
                model,
                "--thinking",
                "high",
                "--api-key",
                "fixture",
                "--endpoint",
                &endpoint,
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{model}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
        server.join().unwrap();
    }
}

#[test]
fn ant_ling_print_sends_binary_thinking_for_the_default_model() {
    let root = tempfile::tempdir().unwrap();
    for (settings, level, expected) in [
        (json!({}), Some("high"), "enabled"),
        (json!({}), Some("off"), "disabled"),
        (json!({}), None, "enabled"),
        (
            json!({"defaultProvider":"ant-ling","defaultModel":"Ring-2.6-1T"}),
            None,
            "enabled",
        ),
    ] {
        std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, mut request) =
                accept_proxy_request(listener.try_clone().unwrap());
            if request.starts_with("GET /v1/models ") {
                // The loopback endpoint enables discovery. An empty list leaves
                // selection to the bundled Ant Ling catalog.
                socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"data\":[]}").unwrap();
                (socket, reader, request) = accept_proxy_request(listener);
            }
            assert!(
                request.starts_with("POST /v1/chat/completions "),
                "{request}"
            );
            let mut length = None;
            for line in reader.by_ref().lines() {
                let line = line.unwrap();
                if line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = Some(value.trim().parse().unwrap());
                }
            }
            let mut body = vec![0; length.unwrap()];
            reader.read_exact(&mut body).unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            let events = concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
            body
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args(level.into_iter().flat_map(|level| ["--thinking", level]))
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--no-tools",
                "--offline",
                "--provider",
                "ant-ling",
                "--api-key",
                "fixture",
                "--endpoint",
                &endpoint,
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
        let request = server.join().unwrap();
        assert_eq!(request["model"], "Ling-3.1-flash");
        assert_eq!(request["thinking"], json!({"type":expected}));
        assert!(request.get("reasoning").is_none());
        assert!(request.get("reasoning_effort").is_none());
    }
}

#[test]
fn qwen_token_plans_use_model_specific_thinking_and_tool_format() {
    for (provider, model, level, effort) in [
        ("qwen-token-plan", "qwen3.7-plus", "high", None),
        ("qwen-token-plan", "qwen3.8-flash", "off", None),
        ("qwen-token-plan-cn", "qwen3.8-max", "off", None),
        (
            "qwen-token-plan-individual",
            "qwen3.6-flash",
            "medium",
            None,
        ),
        (
            "qwen-token-plan-individual-cn",
            "qwen3.7-max",
            "medium",
            None,
        ),
        ("qwen-token-plan-individual-cn", "qwen3.7-max", "off", None),
        ("qwen-token-plan-cn", "glm-5.2", "high", Some("high")),
        ("qwen-token-plan-cn", "qwen3.6-plus", "medium", None),
        ("qwen-token-plan", "qwen3.6-plus", "off", None),
        ("qwen-token-plan", "qwen4-max", "off", None),
        ("qwen-token-plan-individual", "deepseek-v4-pro", "off", None),
        (
            "qwen-token-plan-individual",
            "qwen3.8-max",
            "medium",
            Some("medium"),
        ),
        (
            "qwen-token-plan-individual-cn",
            "qwen4-max",
            "xhigh",
            Some("xhigh"),
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = loop {
                let (mut socket, reader, first) =
                    accept_proxy_request(listener.try_clone().unwrap());
                if first.starts_with("GET ") {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    continue;
                }
                break (socket, reader, first);
            };
            assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
            let mut length = 0;
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                let line = line.to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
                headers.push_str(&line);
            }
            assert!(headers.contains("authorization: bearer fixture"));
            let mut bytes = vec![0; length];
            reader.read_exact(&mut bytes).unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["model"], model);
            assert_eq!(body["enable_thinking"], level != "off");
            assert_eq!(body.get("reasoning_effort").and_then(Value::as_str), effort);
            let budget = match (model, level) {
                ("qwen3.7-plus", "high") => Some(16_384),
                ("qwen3.6-flash" | "qwen3.6-plus" | "qwen3.7-max", "medium") => Some(8_192),
                _ => None,
            };
            assert_eq!(body.get("thinking_budget").and_then(Value::as_u64), budget);
            assert!(body.get("store").is_none());
            assert_eq!(body["messages"][0]["role"], "system");
            let function = &body["tools"][0]["function"];
            assert_eq!(function["strict"], true);
            let required = function["parameters"]["required"].as_array().unwrap();
            for field in ["path", "offset", "limit"] {
                assert!(required.contains(&json!(field)), "missing {field}");
            }
            for field in ["offset", "limit"] {
                let alternatives = function["parameters"]["properties"][field]["anyOf"]
                    .as_array()
                    .unwrap();
                assert!(alternatives.contains(&json!({"type": "null"})));
            }
            assert_eq!(function["parameters"]["additionalProperties"], false);
            let events = concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--offline",
                "--tools",
                "read",
                "--max-output-tokens",
                "20000",
                "--output-budget",
                "20000",
                "--provider",
                provider,
                "--model",
                model,
                "--thinking",
                level,
                "--api-key",
                "fixture",
                "--endpoint",
                &endpoint,
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{provider}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
        server.join().unwrap();
    }
}

#[test]
fn xiaomi_providers_send_thinking_and_bearer_credentials() {
    for provider in [
        "xiaomi",
        "xiaomi-token-plan-cn",
        "xiaomi-token-plan-ams",
        "xiaomi-token-plan-sgp",
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = accept_proxy_request(listener);
            assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
            let mut length = 0;
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                let line = line.to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
                headers.push_str(&line);
            }
            assert!(headers.contains("authorization: bearer fixture"));
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["model"], "mimo-v2.6-pro");
            assert_eq!(body["thinking"]["type"], "enabled");
            assert!(body.get("reasoning_effort").is_none());
            assert!(body["max_completion_tokens"].is_number());
            assert!(body.get("max_tokens").is_none());
            let events = concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--no-tools",
                "--offline",
                "--provider",
                provider,
                "--model",
                "mimo-v2.6-pro",
                "--thinking",
                "high",
                "--api-key",
                "fixture",
                "--endpoint",
                &endpoint,
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{provider}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
        server.join().unwrap();
    }
}

#[test]
fn vercel_gateway_streams_messages_with_api_key() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/messages", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut socket, mut reader, first) = accept_proxy_request(listener);
        assert!(first.starts_with("POST /v1/messages "), "{first}");
        let mut length = 0;
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
            let line = line.to_ascii_lowercase();
            if let Some(value) = line.strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
            headers.push_str(&line);
        }
        assert!(headers.contains("x-api-key: fixture"));
        assert!(!headers.contains("authorization: bearer"));
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["model"], "anthropic/claude-sonnet-4.6");
        assert_eq!(body["thinking"]["type"], "adaptive");
        let events = concat!(
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"model\":\"anthropic/claude-sonnet-4.6\"}}\n\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"fixture answer\"}}\n\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "data: {\"type\":\"message_stop\"}\n\n"
        );
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
    });
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--no-tools",
            "--offline",
            "--provider",
            "vercel-ai-gateway",
            "--model",
            "anthropic/claude-sonnet-4.6",
            "--thinking",
            "high",
            "--api-key",
            "fixture",
            "--endpoint",
            &endpoint,
            "--print",
            "hello",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
    server.join().unwrap();
}

#[test]
fn minimax_regional_providers_use_the_messages_adapter() {
    for provider in ["minimax", "minimax-cn"] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!(
            "http://{}/anthropic/v1/messages",
            listener.local_addr().unwrap()
        );
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = accept_proxy_request(listener);
            assert!(first.starts_with("POST /anthropic/v1/messages "), "{first}");
            let mut length = 0;
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                let line = line.to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
                headers.push_str(&line);
            }
            assert!(headers.contains("authorization: bearer fixture"));
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["model"], "MiniMax-M3");
            assert_eq!(body["stream"], true);
            assert_eq!(body["thinking"]["type"], "adaptive");
            assert!(body.get("output_config").is_none());
            let events = concat!(
                "data: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"model\":\"MiniMax-M3\"}}\n\n",
                "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"fixture answer\"}}\n\n",
                "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
                "data: {\"type\":\"message_stop\"}\n\n"
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--no-tools",
                "--offline",
                "--provider",
                provider,
                "--model",
                "MiniMax-M3",
                "--thinking",
                "high",
                "--api-key",
                "fixture",
                "--endpoint",
                &endpoint,
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{provider}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
        server.join().unwrap();
    }
}

#[test]
fn configured_messages_thinking_budget_respects_native_output_limits() {
    for (provider, model, level, preferred, request_limit, run_limit) in [
        (
            "anthropic",
            "fixture-budgeted",
            "low",
            1536_u64,
            2048_u32,
            8192_u32,
        ),
        ("anthropic", "fixture-budgeted", "high", 3456, 10000, 3000),
        ("anthropic", "fixture-budgeted", "high", 3456, 10000, 10000),
        ("anthropic", "fixture-budgeted", "off", 0, 2048, 8192),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            r#"{"thinkingBudgets":{"low":1536,"high":3456}}"#,
        )
        .unwrap();
        std::fs::write(root.path().join("models.json"), json!({"providers":{"anthropic":{"models":[{"id":"fixture-budgeted","reasoning":true,"compat":{"forceAdaptiveThinking":false}}]}}}).to_string()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!(
            "http://{}/anthropic/v1/messages",
            listener.local_addr().unwrap()
        );
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = loop {
                let (mut socket, reader, first) =
                    accept_proxy_request(listener.try_clone().unwrap());
                if first.starts_with("GET /anthropic/v1/models/") {
                    socket.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    continue;
                }
                break (socket, reader, first);
            };
            assert!(first.starts_with("POST /anthropic/v1/messages "), "{first}");
            let mut length = 0;
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                let line = line.to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
                headers.push_str(&line);
            }
            assert!(headers.contains("x-api-key: fixture"));
            let mut bytes = vec![0; length];
            reader.read_exact(&mut bytes).unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["model"], model);
            assert_eq!(body["max_tokens"], request_limit.min(run_limit));
            if level == "off" {
                assert_eq!(body["thinking"]["type"], "disabled");
            } else {
                assert_eq!(body["thinking"]["type"], "enabled");
                assert_eq!(body["thinking"]["display"], "summarized");
                assert_eq!(
                    body["thinking"]["budget_tokens"],
                    preferred.min(body["max_tokens"].as_u64().unwrap() - 1024)
                );
            }
            let events = concat!(
                "data: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"model\":\"fixture\"}}\n\n",
                "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"fixture answer\"}}\n\n",
                "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
                "data: {\"type\":\"message_stop\"}\n\n"
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--no-tools",
                "--offline",
                "--provider",
                provider,
                "--model",
                model,
                "--thinking",
                level,
                "--max-output-tokens",
                &request_limit.to_string(),
                "--output-budget",
                &run_limit.to_string(),
                "--api-key",
                "fixture",
                "--endpoint",
                &endpoint,
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{provider}/{model}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
        server.join().unwrap();
    }
}

fn responses_provider_streams_through_the_cli(provider: &str) {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut socket, mut reader, first) = accept_proxy_request(listener);
        assert!(first.starts_with("POST /v1/responses "), "{first}");
        let mut length = None;
        let mut authorization = None;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("authorization:") {
                authorization = Some(value.trim().to_owned());
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        assert_eq!(authorization.as_deref(), Some("bearer fixture"));
        let mut body = vec![0; length.unwrap()];
        reader.read_exact(&mut body).unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["model"], "fixture-model");
        assert_eq!(body["store"], false);
        assert_eq!(body["stream"], true);
        let events = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"fixture answer\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n";
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}",events.len()).unwrap();
    });
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--no-tools",
            "--offline",
            "--provider",
            provider,
            "--model",
            "fixture-model",
            "--api-key",
            "fixture",
            "--endpoint",
            &endpoint,
            "--print",
            "hello",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
    server.join().unwrap();
}

#[test]
fn chatgpt_account_switch_preserves_separate_saved_sessions() {
    let root = tempfile::tempdir().unwrap();
    let credential = |id: &str| json!({"client_id":id,"subject":format!("user-{id}"),"email":null,"id_token":"id","access_token":format!("access-{id}"),"refresh_token":format!("refresh-{id}"),"expires_at":4_000_000_000u64,"scopes":["chatgpt.tokens.use.direct"]});
    std::fs::write(root.path().join("chatgpt-registrations.json"),json!({"active":"one","accounts":[{"client_id":"one","subject":"user-one","email":null},{"client_id":"two","subject":"user-two","email":null}]}).to_string()).unwrap();
    std::fs::write(
        root.path().join("chatgpt-sessions.json"),
        json!({"one":credential("one"),"two":credential("two")}).to_string(),
    )
    .unwrap();
    std::fs::write(
        root.path().join("auth.json"),
        json!({"openai-chatgpt":{"type":"oauth","credential":credential("one")}}).to_string(),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args(["login", "openai-chatgpt", "--account", "two"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!String::from_utf8_lossy(&output.stdout).contains("access-two"));
    let auth: Value =
        serde_json::from_slice(&std::fs::read(root.path().join("auth.json")).unwrap()).unwrap();
    assert_eq!(auth["openai-chatgpt"]["credential"]["client_id"], "two");
    let store: Value =
        serde_json::from_slice(&std::fs::read(root.path().join("chatgpt-sessions.json")).unwrap())
            .unwrap();
    assert_eq!(store["one"]["client_id"], "one");
    assert_eq!(store["two"]["client_id"], "two");
}

#[cfg(unix)]
#[test]
fn print_and_json_prompts_are_reported_as_interactive_input() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("input.py");
    std::fs::write(
        &extension,
        r##"#!/usr/bin/env python3
import json, os, sys
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'input-fixture', 'dependencies':[], 'commands':[], 'tools':[], 'input_hook':True}
elif request['type'] == 'input':
    with open(os.path.join(os.environ['PI_RS_HOME'], 'input-events.jsonl'), 'a') as log:
        log.write(json.dumps(request['event']) + '\n')
    result = {'action':'handled'}
else:
    result = None
print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    for mode in ["print", "json"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--offline",
                "--extension",
            ])
            .arg(&extension)
            .stdin(Stdio::null());
        if mode == "print" {
            command.arg("--print");
        } else {
            command.args(["--mode", "json"]);
        }
        let output = command.arg("hello").output().unwrap();
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let events = std::fs::read_to_string(root.path().join("input-events.jsonl")).unwrap();
    let events: Vec<Value> = events
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 2);
    for event in events {
        assert_eq!(event["source"], "interactive");
        assert_eq!(event["text"], "hello");
        assert!(event.get("streamingBehavior").is_none());
    }
}

#[cfg(unix)]
#[test]
fn rpc_input_hooks_receive_empty_and_whitespace_messages() {
    use std::os::unix::fs::PermissionsExt;
    struct KillOnDrop(Option<std::process::Child>);
    impl std::ops::Deref for KillOnDrop {
        type Target = std::process::Child;
        fn deref(&self) -> &Self::Target {
            self.0.as_ref().unwrap()
        }
    }
    impl std::ops::DerefMut for KillOnDrop {
        fn deref_mut(&mut self) -> &mut Self::Target {
            self.0.as_mut().unwrap()
        }
    }
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            if let Some(child) = &mut self.0 {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
    struct ReleaseOnDrop(Option<std::sync::mpsc::Sender<()>>);
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }
    struct StopOnDrop(std::sync::Arc<std::sync::atomic::AtomicBool>);
    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("empty-input.py");
    std::fs::write(
        &extension,
        r##"#!/usr/bin/env python3
import json, os, sys
duplex = '--pi-rs-extension-v1' not in sys.argv
frame = json.loads(sys.stdin.readline()) if duplex else None
request = frame['request'] if duplex else json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'empty-input', 'dependencies':[], 'commands':[], 'tools':[], 'input_hook':True, 'input_hook_host_calls':True}
elif request['type'] == 'input':
    event = request['event']
    with open(os.path.join(os.environ['PI_RS_HOME'], 'input-events.jsonl'), 'a') as log:
        log.write(json.dumps(event) + '\n')
    if event['text'] == '':
        assert frame['has_usage_records']
        usage = {'input':1,'output':0,'cacheRead':0,'cacheWrite':0,'totalTokens':1,
                 'cost':{'input':0,'output':0,'cacheRead':0,'cacheWrite':0,'total':0}}
        record = {'kind':'input','provider':'fixture','model':'child',
                  'note':event.get('streamingBehavior', 'idle'),'usage':usage}
        print(json.dumps({'type':'append_usage','record':record}),flush=True)
        assert json.loads(sys.stdin.readline()) == {'Ok':None}
    if event['text'] in ('', ' '):
        result = {'action':'handled'}
    elif event['text'] in ('\t', '\n'):
        result = {'action':'transform', 'text':'same input'}
    else:
        result = {'action':'continue'}
elif request['type'] in ('context', 'before_request'):
    result = request['request']
else:
    result = None
print(json.dumps({'type':'complete','response':{'Ok':result}} if duplex else {'version':1,'response':{'Ok':result}}))
"##,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let (release, gate) = std::sync::mpsc::channel();
    let server_stop = StopOnDrop(std::sync::Arc::new(std::sync::atomic::AtomicBool::new(
        false,
    )));
    let (endpoint, server) = model_fixture_with_gate_timeout(
        None,
        "stop",
        None,
        Some(gate),
        Duration::from_secs(150),
        Some(server_stop.0.clone()),
    );
    let mut release = ReleaseOnDrop(Some(release));
    let path = root.path().join("session.jsonl");
    let mut child = KillOnDrop(Some(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .arg("--session")
            .arg(&path)
            .args([
                "--no-mcp",
                "--no-trust",
                "--endpoint",
                &endpoint,
                "--mode",
                "rpc",
                "--extension",
            ])
            .arg(&extension)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    for request in [
        json!({"type":"prompt","id":"missing"}),
        json!({"type":"prompt","id":"null","message":null}),
    ] {
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
        let response = receiver.recv_timeout(Duration::from_secs(30)).unwrap();
        assert_eq!(response["id"], request["id"]);
        assert_eq!(response["success"], false, "{response}");
    }
    for (id, text, disposition) in [
        ("empty", "", Some("handled")),
        ("space", " ", Some("handled")),
        ("tab", "\t", Some("started")),
        ("newline", "\n", Some("started")),
        ("unhandled", "  ", None),
    ] {
        writeln!(input, "{}", json!({"type":"prompt","id":id,"message":text})).unwrap();
        input.flush().unwrap();
        let mut response = None;
        let mut ended = None;
        let mut observed = Vec::new();
        let mut streaming_handled = 0;
        loop {
            let event = receiver
                .recv_timeout(Duration::from_secs(30))
                .unwrap_or_else(|error| {
                    let _ = child.kill();
                    panic!("RPC input timed out: {error}");
                });
            if event["type"] == "response" && event["id"] == id {
                response = Some(event.clone());
                if id == "tab" {
                    for (command, request_id, behavior) in [
                        ("steer", "stream-steer", None),
                        ("follow_up", "stream-follow", None),
                        ("prompt", "stream-prompt-steer", Some("steer")),
                        ("prompt", "stream-prompt-follow", Some("followUp")),
                    ] {
                        let mut request = json!({"type":command,"id":request_id,"message":""});
                        if let Some(behavior) = behavior {
                            request["streamingBehavior"] = json!(behavior);
                        }
                        writeln!(input, "{request}").unwrap();
                    }
                    input.flush().unwrap();
                }
            }
            if event["type"] == "response"
                && event["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("stream-"))
            {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["disposition"], "handled", "{event}");
                streaming_handled += 1;
                if streaming_handled == 4 {
                    release.0.take().unwrap().send(()).unwrap();
                }
            }
            if event["type"] == "agent_end" {
                ended = Some(event.clone());
            }
            observed.push(event.clone());
            if event["type"] == "agent_settled" {
                break;
            }
        }
        let response = response.expect("prompt response");
        if id == "tab" {
            assert_eq!(streaming_handled, 4);
        }
        if let Some(disposition) = disposition {
            assert_eq!(response["success"], true, "{response}");
            assert_eq!(response["data"]["disposition"], disposition, "{response}");
            if disposition == "started" {
                let ended = ended.expect("agent_end for transformed input");
                assert_eq!(ended["success"], true, "{ended}; events: {observed:?}");
            }
        } else {
            assert_eq!(response["success"], false, "{response}");
        }
    }
    for command in ["steer", "follow_up"] {
        writeln!(
            input,
            "{}",
            json!({"type":command,"id":command,"message":""})
        )
        .unwrap();
        input.flush().unwrap();
        loop {
            let event = receiver
                .recv_timeout(Duration::from_secs(30))
                .unwrap_or_else(|error| {
                    let _ = child.kill();
                    panic!("RPC queued input timed out: {error}");
                });
            if event["type"] == "response" && event["id"] == command {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["disposition"], "handled", "{event}");
                break;
            }
        }
    }
    writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    drop(input);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        assert!(Instant::now() < deadline, "RPC did not exit after shutdown");
        std::thread::sleep(Duration::from_millis(10));
    }
    let result = child.0.take().unwrap().wait_with_output().unwrap();
    reader.join().unwrap();
    server.join().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let events: Vec<Value> = std::fs::read_to_string(root.path().join("input-events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        events
            .iter()
            .map(|event| event["text"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["", " ", "\t", "", "", "", "", "\n", "  ", "", ""]
    );
    assert!(events.iter().all(|event| event["source"] == "rpc"));
    let session = Session::open_existing(&path).unwrap();
    let notes: Vec<_> = session
        .records()
        .iter()
        .filter_map(|entry| match &entry.event {
            pi_rs::Event::UsageRecorded { record } => record.note.as_deref(),
            _ => None,
        })
        .collect();
    assert_eq!(
        notes,
        [
            "idle",
            "steer",
            "follow_up",
            "steer",
            "follow_up",
            "idle",
            "idle"
        ]
    );
}

#[cfg(unix)]
#[test]
fn rpc_idle_triggering_command_is_handled_even_when_model_fails() {
    use std::os::unix::fs::PermissionsExt;
    struct ChildGuard(std::process::Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("trigger.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, os, sys
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'trigger', 'dependencies':[], 'commands':['trigger'], 'tools':[], 'command_effects':True, 'input_hook':True}
elif request['type'] == 'command_effects':
    with open(os.path.join(os.environ['PI_RS_HOME'], 'commands'), 'a') as log:
        log.write('command\n')
    result = {'actions':[{'type':'trigger_message','message':{'customType':'hint','content':'same input','display':False}}]}
elif request['type'] == 'input':
    with open(os.path.join(os.environ['PI_RS_HOME'], 'hooks'), 'a') as log:
        log.write('input\n')
    result = {'action':'continue'}
elif request['type'] in ('context', 'before_request'):
    result = request['request']
else:
    result = None
print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let (release, gate) = std::sync::mpsc::channel();
    let (arrived, model_request) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(40);
        let mut count = 0;
        while count < 2 {
            let (mut socket, _) = match listener.accept() {
                Ok(connection) => connection,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "model fixture timed out");
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                }
                Err(error) => panic!("model fixture: {error}"),
            };
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut reader = BufReader::new(&socket);
            let mut length = 0;
            let mut metadata = false;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.is_empty() || line == "\r\n" {
                    break;
                }
                metadata |= line.starts_with("GET /api/ps ");
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            if metadata {
                write!(
                    socket,
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                continue;
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let request: Value = serde_json::from_slice(&body).unwrap();
            assert!(!request.to_string().contains("aGVsbG8="));
            assert!(
                request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|message| message["content"] == "same input")
            );
            arrived.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(30))
                .expect("model gate was not released");
            let (status, body) = if count == 0 {
                (
                    "200 OK",
                    "data: {\"id\":\"fixture\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
                )
            } else {
                ("400 Bad Request", "fixture model failure")
            };
            write!(socket, "HTTP/1.1 {status}\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            count += 1;
        }
    });
    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--endpoint",
                &endpoint,
                "--mode",
                "rpc",
                "--extension",
            ])
            .arg(&extension)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut input = child.0.stdin.take().unwrap();
    let output = child.0.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    for (id, success) in [("ok", true), ("failure", false)] {
        let mut request = json!({"type":"prompt", "id":id, "message":"/trigger"});
        if id == "failure" {
            request["images"] = json!([{"type":"image","data":"aGVsbG8=","mimeType":"image/png"}]);
        }
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
        let mut events = Vec::new();
        loop {
            let event = receiver
                .recv_timeout(Duration::from_secs(30))
                .expect("RPC event timeout");
            if event["type"] == "response" && event["id"] == id {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["disposition"], "handled", "{event}");
                assert!(!events.iter().any(|e: &Value| e["type"] == "agent_end"));
                model_request
                    .recv_timeout(Duration::from_secs(30))
                    .expect("model did not receive the triggered request");
                release.send(()).unwrap();
            }
            let settled = event["type"] == "agent_settled";
            events.push(event);
            if settled {
                break;
            }
        }
        let responses: Vec<_> = events
            .iter()
            .filter(|e| e["type"] == "response" && e["id"] == id)
            .collect();
        assert_eq!(responses.len(), 1, "{events:?}");
        assert_eq!(responses[0]["success"], true, "{events:?}");
        assert_eq!(responses[0]["data"]["disposition"], "handled", "{events:?}");
        assert_eq!(
            events.iter().filter(|e| e["type"] == "agent_start").count(),
            1,
            "{events:?}"
        );
        let ends: Vec<_> = events.iter().filter(|e| e["type"] == "agent_end").collect();
        assert_eq!(ends.len(), 1, "{events:?}");
        assert_eq!(ends[0]["success"], success, "{events:?}");
    }
    assert_eq!(
        std::fs::read_to_string(root.path().join("commands")).unwrap(),
        "command\ncommand\n"
    );
    assert!(!root.path().join("hooks").exists());
    writeln!(input, "{}", json!({"type":"shutdown"})).unwrap();
    drop(input);
    let deadline = Instant::now() + Duration::from_secs(30);
    while child.0.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "RPC did not shut down");
        std::thread::sleep(Duration::from_millis(10));
    }
    reader.join().unwrap();
    server.join().unwrap();
}

#[cfg(unix)]
#[path = "cli/extension_user_input.rs"]
mod extension_user_input;

#[cfg(unix)]
#[test]
fn extension_command_can_trigger_model_in_print_and_json_modes() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("trigger.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'trigger', 'dependencies':[], 'commands':['trigger'], 'tools':[], 'command_effects':True}
elif request['type'] == 'command_effects':
    result = {'actions':[{'type':'trigger_message','message':{'customType':'hint','content':'same input','display':False}}]}
elif request['type'] in ('context', 'before_request'):
    result = request['request']
else:
    result = None
print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let (endpoint, server) = model_fixture();
    for mode in ["--print", "--mode"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--endpoint",
                &endpoint,
                "--extension",
            ])
            .arg(&extension)
            .arg(mode);
        if mode == "--mode" {
            command.arg("json");
        }
        let output = command.arg("/trigger").output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
    }
    server.join().unwrap();

    let (endpoint, server) = model_fixture_with_finish(None, "length");
    for mode in ["print", "json"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--endpoint",
                &endpoint,
                "--extension",
            ])
            .arg(&extension);
        if mode == "print" {
            command.arg("--print");
        } else {
            command.args(["--mode", "json"]);
        }
        let output = command
            .args(["extension", "trigger", "trigger"])
            .output()
            .unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        if mode == "print" {
            assert_eq!(output.status.code(), Some(1));
            assert!(String::from_utf8_lossy(&output.stderr).contains("Response was truncated"));
            assert!(stdout.contains("fixture answer"));
        } else {
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let events: Vec<Value> = stdout
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(events[0]["type"], "session");
            assert!(events.iter().any(|event| event["type"] == "agent_start"));
            assert!(events.iter().any(|event| event["type"] == "agent_end"));
        }
    }
    server.join().unwrap();

    let (endpoint, server) = model_fixture();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--endpoint",
            &endpoint,
            "--extension",
        ])
        .arg(&extension)
        .args(["--mode", "rpc"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receive) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    for id in ["first", "second"] {
        writeln!(
            input,
            "{}",
            json!({"id": id, "type": "prompt", "message": "/trigger", "images":[{"type":"image","data":"aGVsbG8=","mimeType":"image/png"}]})
        )
        .unwrap();
        input.flush().unwrap();
        let mut started = false;
        loop {
            let event = receive.recv_timeout(Duration::from_secs(60)).unwrap();
            assert_ne!(event["message"]["role"], "user", "{event}");
            if event["type"] == "response" && event["id"] == id {
                assert_eq!(event["data"]["disposition"], "handled", "{event}");
                started = true;
            }
            if event["type"] == "agent_end" {
                assert!(started, "turn ended before prompt was acknowledged");
                assert!(
                    event["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .all(|message| message["role"] != "user"),
                    "{event}"
                );
                break;
            }
        }
    }
    writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    drop(input);
    let result = child.wait_with_output().unwrap();
    reader.join().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn executable_extension_can_add_custom_model_context_without_display() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("context.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'context', 'dependencies':[], 'commands':['context'], 'tools':[], 'command_effects':True}
elif request['type'] == 'command_effects':
    result = {'actions':[{'type':'message','message':{'customType':'hint','content':'model context','display':False,'details':{'private':'metadata'}}}]}
else:
    result = None
print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let session = root.path().join("session.jsonl");
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        // Ambient credentials must not choose the model. This one has an image
        // resize profile, so a handled command must be matched before its image
        // is decoded.
        .args(["--provider", "anthropic", "--api-key", "unused"])
        .arg("--session")
        .arg(&session)
        .args([
            "--mode",
            "rpc",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--extension",
        ])
        .arg(&extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receive) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    let mut until = |predicate: &dyn Fn(&Value) -> bool| loop {
        let event = receive
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|error| {
                let _ = child.kill();
                panic!("RPC event timed out: {error}");
            });
        if predicate(&event) {
            break event;
        }
    };
    writeln!(
        input,
        "{}",
        json!({"id":"context", "type":"prompt", "message":"/context", "images":[{"type":"image","data":"aGVsbG8=","mimeType":"image/png"}]})
    )
    .unwrap();
    input.flush().unwrap();
    let response = until(&|event| event["type"] == "response" && event["id"] == "context");
    assert_eq!(response["data"]["disposition"], "handled", "{response}");
    // A slash prompt that no command handles still prepares its image.
    writeln!(
        input,
        "{}",
        json!({"id":"unknown", "type":"prompt", "message":"/unknown", "images":[{"type":"image","data":"aGVsbG8=","mimeType":"image/png"}]})
    )
    .unwrap();
    input.flush().unwrap();
    let response = until(&|event| event["type"] == "response" && event["id"] == "unknown");
    assert_eq!(response["success"], false, "{response}");
    assert!(
        response["error"]
            .as_str()
            .is_some_and(|error| error.contains("cannot prepare model image")),
        "{response}"
    );
    writeln!(input, "{}", json!({"id":"entries", "type":"get_entries"})).unwrap();
    input.flush().unwrap();
    let response = until(&|event| event["type"] == "response" && event["id"] == "entries");
    let entry = response["data"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["type"] == "custom_message")
        .unwrap();
    assert_eq!(entry["customType"], "hint");
    assert_eq!(entry["display"], false);
    assert_eq!(entry["details"]["private"], "metadata");
    writeln!(
        input,
        "{}",
        json!({"id":"messages", "type":"get_messages", "includeNative":true})
    )
    .unwrap();
    input.flush().unwrap();
    let response = until(&|event| event["type"] == "response" && event["id"] == "messages");
    assert_eq!(response["data"]["messages"][0]["role"], "custom");
    assert_eq!(response["data"]["messages"][0]["content"], "model context");
    assert_eq!(response["data"]["messages"][0]["display"], false);
    assert_eq!(
        response["data"]["nativeMessages"][0]["content"],
        "model context"
    );
    assert!(
        !response["data"]["nativeMessages"]
            .to_string()
            .contains("metadata")
    );
    writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    drop(input);
    let result = child.wait_with_output().unwrap();
    reader.join().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let reopened = Session::snapshot(&session).unwrap();
    assert!(
        matches!(reopened.current_messages().last(), Some(pi_rs::Message::User { content }) if content == "model context")
    );
}

#[cfg(unix)]
#[test]
fn executable_extension_commands_persist_custom_entries_without_model_messages() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("bookmark.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'bookmark', 'dependencies':[], 'commands':['bookmark'], 'tools':[], 'command_entries':True}
elif request['type'] == 'command_output':
    result = {'entries':[{'customType':'bookmark', 'data':{'note':request['arguments']}}]}
else:
    result = None
print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let no_model = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .env_remove("ANTHROPIC_API_KEY")
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--provider",
            "anthropic",
            "--extension",
        ])
        .arg(&extension)
        .args(["extension", "bookmark", "bookmark", "offline"])
        .output()
        .unwrap();
    assert!(
        no_model.status.success(),
        "{}",
        String::from_utf8_lossy(&no_model.stderr)
    );
    let session = root.path().join("session.jsonl");
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .arg("--session")
        .arg(&session)
        .args([
            "--mode",
            "rpc",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--extension",
        ])
        .arg(&extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receive) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    let mut until = |predicate: &dyn Fn(&Value) -> bool| loop {
        let event = receive
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|error| {
                let _ = child.kill();
                panic!("RPC event timed out: {error}");
            });
        if predicate(&event) {
            break event;
        }
    };
    writeln!(
        input,
        "{}",
        json!({"id":"bookmark", "type":"prompt", "message":"/bookmark remember this"})
    )
    .unwrap();
    input.flush().unwrap();
    let response = until(&|event| event["type"] == "response" && event["id"] == "bookmark");
    assert_eq!(response["success"], true, "{response}");
    assert_eq!(response["data"]["disposition"], "handled");
    writeln!(input, "{}", json!({"id":"entries", "type":"get_entries"})).unwrap();
    input.flush().unwrap();
    let response = until(&|event| event["type"] == "response" && event["id"] == "entries");
    assert!(
        response["data"]["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["type"] == "custom"
                && entry["customType"] == "bookmark"
                && entry["data"]["note"] == "remember this")
    );
    writeln!(input, "{}", json!({"id":"messages", "type":"get_messages"})).unwrap();
    input.flush().unwrap();
    let response = until(&|event| event["type"] == "response" && event["id"] == "messages");
    assert!(response["data"]["messages"].as_array().unwrap().is_empty());
    writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    drop(input);
    let result = child.wait_with_output().unwrap();
    reader.join().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let reopened = Session::snapshot(&session).unwrap();
    assert!(reopened.branch().iter().any(|record| matches!(&record.event, pi_rs::Event::CustomEntry { entry } if entry.custom_type == "bookmark" && entry.data.as_ref().unwrap()["note"] == "remember this")));
    assert!(reopened.current_messages().is_empty());
}

#[cfg(unix)]
#[test]
fn rpc_reports_native_extension_failures_with_pi_fields() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("error.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
if request['type'] == 'describe':
    response = {'Ok':{'id':'failure-fixture', 'dependencies':[], 'commands':[], 'tools':[], 'lifecycle_hook':True, 'session_lifecycle_hook':True, 'resource_discovery_hook':True, 'input_hook':True}}
elif request['type'] == 'lifecycle' and request['event']['type'] == 'session_start':
    response = {'Err':'fixture start failure'}
elif request['type'] == 'discover_resources':
    response = {'Err':'fixture discovery failure'}
elif request['type'] == 'input':
    response = {'Ok':{'action':'handled'}}
else:
    response = {'Ok':None}
print(json.dumps({'version':1, 'response':response}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--mode",
            "rpc",
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--extension",
        ])
        .arg(&extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    writeln!(
        input,
        "{}",
        json!({"type":"prompt", "id":"run", "message":"hello"})
    )
    .unwrap();
    input.flush().unwrap();
    let mut failures = Vec::new();
    let mut responded = false;
    loop {
        let event = receiver
            .recv_timeout(Duration::from_secs(15))
            .unwrap_or_else(|error| {
                let _ = child.kill();
                panic!("RPC event timed out: {error}");
            });
        if event["type"] == "extension_error" {
            failures.push(event.clone());
        }
        assert_ne!(event["type"], "error", "unexpected generic error: {event}");
        if event["type"] == "response" && event["id"] == "run" {
            assert_eq!(event["success"], true);
            responded = true;
        }
        if responded && failures.len() >= 2 {
            break;
        }
    }
    for (kind, message) in [
        ("session_start", "fixture start failure"),
        ("resources_discover", "fixture discovery failure"),
    ] {
        let matching: Vec<_> = failures
            .iter()
            .filter(|failure| failure["event"] == kind)
            .collect();
        assert_eq!(matching.len(), 1, "expected one {kind} error: {failures:?}");
        let failure = matching[0];
        assert_eq!(
            failure["extensionPath"],
            extension.canonicalize().unwrap().to_str().unwrap()
        );
        assert_eq!(failure["extension"], "failure-fixture");
        assert!(failure["error"].as_str().unwrap().contains(message));
        assert_eq!(failure["message"], failure["error"]);
    }
    writeln!(input, "{}", json!({"type":"shutdown"})).unwrap();
    drop(input);
    let status = child.wait().unwrap();
    reader.join().unwrap();
    assert!(status.success());
}

#[cfg(unix)]
#[test]
fn rpc_streaming_shell_operations_deliver_output_and_cancel() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        r#"{"shellCommandPrefix":"export PI_PREFIX_EXAMPLE=1"}"#,
    )
    .unwrap();
    let extension = root.path().join("stream.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys, time
if '--pi-rs-extension-bash-v1' in sys.argv:
    request = json.loads(sys.stdin.readline())
    assert request['event']['command'].startswith('export PI_PREFIX_EXAMPLE=1\nstream ')
    print(json.dumps({'type':'output', 'data':list('日本'.encode())}), flush=True)
    time.sleep(30 if request['event']['command'].endswith('stream wait') else 0.25)
    print(json.dumps({'type':'output', 'data':list(' done'.encode())}), flush=True)
    print(json.dumps({'type':'complete', 'response':{'Ok':7}}), flush=True)
else:
    request = json.load(sys.stdin)
    if request['type'] == 'describe':
        result = {'id':'stream', 'dependencies':[], 'commands':[], 'tools':[], 'user_bash_operations_hook':True}
    elif request['type'] == 'user_bash_operations':
        result = request['event']['command'].startswith('stream')
    else:
        result = None
    print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--mode",
            "rpc",
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--extension",
        ])
        .arg(&extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receive) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    let mut until = |predicate: &dyn Fn(&Value) -> bool| {
        loop {
            let event = receive
                .recv_timeout(Duration::from_secs(30))
                .unwrap_or_else(|error| {
                    let _ = child.kill();
                    panic!("RPC event timed out: {error}");
                });
            if predicate(&event) {
                break event;
            }
        }
    };
    writeln!(
        input,
        "{}",
        json!({"type":"bash", "id":"stream", "command":"stream ok", "excludeFromContext":true})
    )
    .unwrap();
    input.flush().unwrap();
    let update = until(&|event| event["type"] == "bash_execution_update");
    assert_eq!(update["output"], "日本");
    let response = until(&|event| event["type"] == "response" && event["id"] == "stream");
    assert_eq!(response["data"]["output"], "日本 done");
    assert_eq!(response["data"]["exitCode"], 7);
    writeln!(
        input,
        "{}",
        json!({"type":"get_entries", "id":"entries", "includeNative":true})
    )
    .unwrap();
    input.flush().unwrap();
    let entries = until(&|event| event["type"] == "response" && event["id"] == "entries");
    let entry = entries["data"]["nativeEntries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["event"]["type"] == "bash_execution")
        .unwrap();
    assert_eq!(entry["event"]["command"], "stream ok");
    assert_eq!(entry["event"]["excludeFromContext"], true);
    writeln!(
        input,
        "{}",
        json!({"type":"bash", "id":"cancelled", "command":"stream wait"})
    )
    .unwrap();
    input.flush().unwrap();
    until(&|event| event["type"] == "bash_execution_update");
    let switch = json!({"type":"switch_session","id":"switch","sessionPath":"target.jsonl"});
    let abort = json!({"type":"abort_bash","id":"abort"});
    input
        .write_all(format!("{switch}\n{abort}\n").as_bytes())
        .unwrap();
    let rejected = until(&|event| event["type"] == "response" && event["id"] == "switch");
    assert_eq!(rejected["success"], false, "{rejected}");
    assert_eq!(
        rejected["error"], "wait for the current operation before switching sessions",
        "{rejected}"
    );
    let acknowledged = until(&|event| event["type"] == "response" && event["id"] == "abort");
    assert_eq!(acknowledged["success"], true, "{acknowledged}");
    let response = until(&|event| event["type"] == "response" && event["id"] == "cancelled");
    assert_eq!(response["data"]["cancelled"], true);
    assert_eq!(response["data"]["output"], "日本");
    writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    drop(input);
    let result = child.wait_with_output().unwrap();
    reader.join().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[cfg(unix)]
#[test]
fn rpc_notifies_native_extensions_of_actual_model_and_thinking_changes() {
    check_selection_usage_delivery(false);
}

#[cfg(unix)]
#[test]
fn rpc_stdin_eof_forwards_selection_and_shutdown_usage() {
    check_selection_usage_delivery(true);
}

#[cfg(unix)]
fn write_selection_usage_extension(directory: &std::path::Path) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let extension = directory.join("selection.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, os, socket, sys, time
duplex = '--pi-rs-extension-v1' not in sys.argv
frame = json.loads(sys.stdin.readline()) if duplex else None
request = frame['request'] if duplex else json.load(sys.stdin)
mixed_entries = os.environ.get('PI_RS_TEST_MIXED_TRANSITION_ENTRIES') == '1'
transition_gate = os.environ.get('PI_RS_TEST_SESSION_TRANSITION_GATE')

def append_usage(note):
    assert frame['has_usage_records']
    usage = {'input':1,'output':0,'cacheRead':0,'cacheWrite':0,'totalTokens':1,
             'cost':{'input':0,'output':0,'cacheRead':0,'cacheWrite':0,'total':0}}
    record = {'kind':'lifecycle','provider':'fixture','model':'child','note':note,'usage':usage}
    print(json.dumps({'type':'append_usage','record':record}),flush=True)
    assert json.loads(sys.stdin.readline()) == {'Ok':None}

if request['type'] == 'describe':
    result = {'id':'selection', 'dependencies':[], 'commands':[], 'tools':[],
              'session_transition_hook':True, 'transition_hook_host_calls':mixed_entries}
    if not transition_gate:
        result.update(lifecycle_hook=True, session_lifecycle_hook=True,
                      model_selection_hook=True, lifecycle_host_calls=True)
elif request['type'] == 'before_session_transition':
    if transition_gate:
        open(os.path.join(transition_gate, 'hook-entered'), 'w').close()
        release = os.path.join(transition_gate, 'release-hook')
        deadline = time.monotonic() + 12
        while not os.path.exists(release) and time.monotonic() < deadline:
            time.sleep(0.01)
    event = request['event']
    target_key = 'targetSessionFile' if duplex else 'target_session_file'
    target = event[target_key] if event['type'] == 'session_before_switch' else None
    result = target is not None and os.path.basename(target) == 'blocked-switch.jsonl'
    if mixed_entries and not result:
        assert frame['has_custom_entries']
        print(json.dumps({'type':'append_entry','entry':{'customType':'before-switch','data':{'marker':1}}}),flush=True)
        assert json.loads(sys.stdin.readline()) == {'Ok':None}
        append_usage('session_before_switch')
elif request['type'] == 'lifecycle':
    if request['event']['type'] == 'thinking_level_select' and request['event']['level'] == 'low':
        with socket.create_connection(('127.0.0.1', int(os.environ['SELECTION_GATE_PORT'])), timeout=15) as gate:
            assert gate.recv(1) == b'R'
    note = request['event']['type']
    if note in ('thinking_level_select', 'model_select', 'session_shutdown'):
        usage_note = note
        if note == 'session_shutdown' and request['event']['reason'] == 'resume':
            usage_note = 'session_shutdown:resume'
        append_usage(usage_note)
        with open(os.path.join(os.environ['PI_RS_HOME'], 'events.jsonl'), 'a') as log:
            log.write(json.dumps(request['event']) + '\n')
    result = None
else:
    result = None
print(json.dumps({'type':'complete','response':{'Ok':result}} if duplex else {'version':1,'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    extension
}

#[cfg(unix)]
fn check_selection_usage_delivery(stdin_eof: bool) {
    let directory = tempfile::tempdir().unwrap();
    let gate = TcpListener::bind("127.0.0.1:0").unwrap();
    gate.set_nonblocking(true).unwrap();
    std::fs::write(
        directory.path().join("models.json"),
        json!({"providers":{"ollama":{"models":[
            {"id":"alpha", "reasoning":true}, {"id":"beta", "reasoning":true},
            {"id":"gamma", "reasoning":false}
        ]}}})
        .to_string(),
    )
    .unwrap();
    let extension = write_selection_usage_extension(directory.path());
    let path = directory.path().join("session.jsonl");
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(directory.path())
        .env("PI_RS_HOME", directory.path())
        .env(
            "SELECTION_GATE_PORT",
            gate.local_addr().unwrap().port().to_string(),
        )
        .arg("--session")
        .arg(&path)
        .args([
            "--mode",
            "rpc",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--model",
            "alpha",
            "--thinking",
            "off",
            "--extension",
        ])
        .arg(&extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receive) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut delivery = Vec::new();
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            let event = serde_json::from_str::<Value>(&line).unwrap();
            if event["type"] == "entry_appended" && event["entry"]["type"] == "usage" {
                delivery.push(event["entry"]["note"].as_str().unwrap().to_owned());
            } else if event["type"] == "response" && event["command"] == "shutdown" {
                assert_eq!(event["success"], true, "{event}");
                delivery.push("shutdown acknowledged".to_owned());
            }
            if sender.send(event).is_err() {
                break;
            }
        }
        delivery
    });
    let mut thinking_hook: Option<TcpStream> = None;
    for request in [
        json!({"id":"think", "type":"set_thinking_level", "level":"low"}),
        json!({"id":"same-think", "type":"set_thinking_level", "level":"low"}),
        json!({"id":"model", "type":"set_model", "provider":"ollama", "modelId":"beta"}),
        json!({"id":"same-model", "type":"set_model", "provider":"ollama", "modelId":"beta"}),
        json!({"id":"clamp", "type":"set_model", "provider":"ollama", "modelId":"gamma"}),
        json!({"id":"same-clamp", "type":"set_model", "provider":"ollama", "modelId":"gamma"}),
    ] {
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
        if request["id"] == "model" {
            // The earlier thinking RPC must acknowledge while its extension
            // is still blocked. Give the subsequent model hook the chance to
            // overtake it before releasing the gate, as it did on main.
            let wait_until = Instant::now() + Duration::from_secs(2);
            let early = loop {
                match receive.recv_timeout(wait_until.saturating_duration_since(Instant::now())) {
                    Ok(value) if value["type"] == "response" && value["id"] == "model" => {
                        break Some(value);
                    }
                    Ok(_) => {}
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => break None,
                    Err(error) => panic!("RPC stopped with the thinking hook held: {error}"),
                }
            };
            thinking_hook.take().unwrap().write_all(b"R").unwrap();
            if let Some(response) = early {
                assert_eq!(response["success"], true, "{response}");
                continue;
            }
        }
        loop {
            let response = receive
                .recv_timeout(Duration::from_secs(20))
                .unwrap_or_else(|error| {
                    let _ = child.kill();
                    panic!("RPC event timed out: {error}");
                });
            if response["type"] == "response" && response["id"] == request["id"] {
                assert_eq!(response["success"], true, "{response}");
                break;
            }
        }
        if request["id"] == "think" {
            let deadline = Instant::now() + Duration::from_secs(10);
            thinking_hook = Some(loop {
                match gate.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error)
                        if error.kind() == std::io::ErrorKind::WouldBlock
                            && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => {
                        let _ = child.kill();
                        panic!("thinking hook did not connect: {error}");
                    }
                }
            });
        }
    }
    if !stdin_eof {
        writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    }
    drop(input);
    let result = child.wait_with_output().unwrap();
    let delivery = reader.join().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let events: Vec<Value> = std::fs::read_to_string(directory.path().join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 5, "{events:?}");
    assert_eq!(
        events[0],
        json!({"type":"thinking_level_select", "level":"low", "previousLevel":"off"})
    );
    assert_eq!(events[1]["type"], "model_select");
    assert_eq!(events[1]["previousModel"]["id"], "alpha");
    assert_eq!(events[1]["model"]["id"], "beta");
    assert_eq!(events[1]["source"], "set");
    assert_eq!(
        events[2],
        json!({"type":"thinking_level_select", "level":"off", "previousLevel":"low"})
    );
    assert_eq!(events[3]["type"], "model_select");
    assert_eq!(events[3]["previousModel"]["id"], "beta");
    assert_eq!(events[3]["model"]["id"], "gamma");
    assert_eq!(events[3]["source"], "set");
    assert_eq!(events[4]["type"], "session_shutdown");
    let session = Session::open_existing(&path).unwrap();
    let notes: Vec<_> = session
        .records()
        .iter()
        .filter_map(|entry| match &entry.event {
            pi_rs::Event::UsageRecorded { record } => record.note.as_deref(),
            _ => None,
        })
        .collect();
    assert_eq!(
        notes,
        [
            "thinking_level_select",
            "model_select",
            "thinking_level_select",
            "model_select",
            "session_shutdown",
        ]
    );
    let mut expected = notes;
    if !stdin_eof {
        expected.push("shutdown acknowledged");
    }
    assert_eq!(delivery, expected, "forward every committed usage in order");
}

#[cfg(unix)]
#[tokio::test]
async fn rpc_user_shell_save_errors_keep_exit_tails_and_restored_history() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    async fn request(
        input: &mut tokio::process::ChildStdin,
        output: &mut tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStdout>>,
        request: Value,
    ) -> (Value, Vec<Value>) {
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        input.flush().await.unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            let mut entries = Vec::new();
            while let Some(line) = output.next_line().await.unwrap() {
                let event: Value = serde_json::from_str(&line).unwrap();
                if event["type"] == "entry_appended"
                    && event["entry"]["message"]["role"] == "bashExecution"
                {
                    entries.push(event["entry"]["message"].clone());
                }
                if event["type"] == "response" && event["id"] == request["id"] {
                    assert_eq!(event["success"], true, "{event}");
                    return (event["data"].clone(), entries);
                }
            }
            panic!("RPC worker exited during {request}");
        })
        .await
        .expect("RPC shell request timed out")
    }

    let root = tempfile::tempdir().unwrap();
    let temp = root.path().join("spill");
    let parked = root.path().join("spill-parked");
    std::fs::create_dir(&temp).unwrap();
    let session = root.path().join("session.jsonl");
    let extension = root.path().join("shell-fixture");
    std::fs::write(
        &extension,
        r##"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-bash-v1' in sys.argv:
    request = json.loads(sys.stdin.readline())
    assert request['event']['command'] == 'remote large'
    data = b'START' + b'x' * 60000 + b'END'
    print(json.dumps({'type':'output','data':list(data)}), flush=True)
    print(json.dumps({'type':'complete','response':{'Ok':23}}), flush=True)
else:
    request = json.load(sys.stdin)
    kind = request['type']
    if kind == 'describe':
        result = {'id':'shell-fixture','dependencies':[],'commands':[],'tools':[],
                  'user_bash_hook':True,'user_bash_operations_hook':True}
    elif kind == 'user_bash_operations':
        result = request['event']['command'] == 'remote large'
    elif kind == 'user_bash' and request['event']['command'] == 'replacement':
        result = {'output':'replacement tail','exitCode':29,'truncated':True,
                  'fullOutputError':'remote storage unavailable'}
    else:
        result = None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
"##,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let spawn = || {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env("TMPDIR", &temp)
            .args([
                "--mode",
                "rpc",
                "--no-mcp",
                "--no-skills",
                "--no-trust",
                "--offline",
                "--session",
            ])
            .arg(&session)
            .arg("--extension")
            .arg(&extension)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };

    let mut child = spawn();
    let mut input = child.stdin.take().unwrap();
    let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let (saved, _) = request(
        &mut input, &mut output,
        json!({"type":"bash","id":"saved","command":"printf START; printf '%60000s' ''; printf END; exit 31"}),
    ).await;
    assert_eq!(saved["exitCode"], 31);
    assert_eq!(saved["truncated"], true);
    assert!(saved.get("fullOutputError").is_none());
    let path = saved["fullOutputPath"].as_str().unwrap();
    let complete = std::fs::read_to_string(path).unwrap();
    assert!(complete.starts_with("START") && complete.ends_with("END"));
    assert_eq!(complete.len(), 60_008);

    // Leave the running worker and its existing temp files intact. New spill
    // attempts now see a regular file where the temp directory should be.
    std::fs::rename(&temp, &parked).unwrap();
    std::fs::write(&temp, b"not a directory").unwrap();
    let mut failures = Vec::new();
    for (id, command, exit) in [
        (
            "native",
            "printf START; printf '%60000s' ''; printf END; exit 19",
            19,
        ),
        ("remote", "remote large", 23),
        ("replacement", "replacement", 29),
    ] {
        let (data, entries) = request(
            &mut input,
            &mut output,
            json!({"type":"bash","id":id,"command":command,"excludeFromContext":id=="remote"}),
        )
        .await;
        assert_eq!(data["exitCode"], exit, "{id}");
        assert_eq!(data["cancelled"], false);
        assert_eq!(data["truncated"], true);
        assert!(data.get("fullOutputPath").is_none());
        let error = data["fullOutputError"].as_str().unwrap();
        let tail = data["output"].as_str().unwrap();
        if id == "replacement" {
            assert_eq!(error, "remote storage unavailable");
            assert_eq!(tail, "replacement tail");
        } else {
            assert!(tail.ends_with("END") && !tail.starts_with("START"));
            assert!(tail.len() <= 50 * 1024);
            assert!(!tail.contains("Could not save the full output"));
        }
        let [entry] = entries.as_slice() else {
            panic!("missing live bash entry: {id}")
        };
        assert_eq!(entry["fullOutputError"], error);
        assert_eq!(entry["output"], tail);
        failures.push((command, data));
    }
    let (small, _) = request(
        &mut input, &mut output,
        json!({"type":"bash","id":"small","command":r"printf '\033[31m%.0s' {1..11000}; printf tiny"}),
    ).await;
    assert_eq!(small["output"], "tiny");
    assert_eq!(small["exitCode"], 0);
    assert_eq!(small["truncated"], false);
    assert!(small.get("fullOutputError").is_none());
    assert!(small.get("fullOutputPath").is_none());

    std::fs::remove_file(&temp).unwrap();
    std::fs::rename(&parked, &temp).unwrap();
    request(
        &mut input,
        &mut output,
        json!({"type":"shutdown","id":"stop"}),
    )
    .await;
    let result = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );

    let mut reopened = spawn();
    let mut input = reopened.stdin.take().unwrap();
    let mut output = tokio::io::BufReader::new(reopened.stdout.take().unwrap()).lines();
    let (history, _) = request(
        &mut input,
        &mut output,
        json!({"type":"get_messages","id":"history"}),
    )
    .await;
    let history = history["messages"].as_array().unwrap();
    for (command, live) in failures {
        let restored = history
            .iter()
            .find(|entry| entry["command"] == command)
            .unwrap();
        for field in [
            "fullOutputError",
            "output",
            "exitCode",
            "truncated",
            "cancelled",
        ] {
            assert_eq!(restored[field], live[field], "{command} {field}");
        }
        assert!(restored["fullOutputPath"].is_null());
    }
    let restored_spill = history
        .iter()
        .find(|entry| entry["exitCode"] == 31)
        .unwrap();
    assert_eq!(restored_spill["fullOutputPath"], path);
    assert!(restored_spill.get("fullOutputError").is_none());
    let restored_small = history
        .iter()
        .find(|entry| entry["output"] == "tiny")
        .unwrap();
    assert!(restored_small.get("fullOutputError").is_none());
    request(
        &mut input,
        &mut output,
        json!({"type":"shutdown","id":"stop"}),
    )
    .await;
    let result = tokio::time::timeout(Duration::from_secs(10), reopened.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[cfg(unix)]
#[test]
fn rpc_user_bash_extension_can_replace_execution_and_pass_through() {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let extension = directory.path().join("shell_extension.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id': 'shell-hook', 'dependencies': [], 'commands': [], 'tools': [], 'user_bash_hook': True}
elif request['type'] == 'user_bash':
    event = request['event']
    if event['command'].startswith('touch '):
        assert event['excludeFromContext'] and event['cwd']
        result = {'output': 'intercepted', 'exitCode': 7}
    else:
        result = None
else:
    result = None
print(json.dumps({'version': 1, 'response': {'Ok': result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let marker = directory.path().join("should-not-exist");
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(directory.path())
        .env("PI_RS_HOME", directory.path())
        .args([
            "--mode",
            "rpc",
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--extension",
        ])
        .arg(&extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (events, receive) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if events
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    for (id, command, excluded, expected, exit) in [
        (
            "replace",
            format!("touch {}", marker.display()),
            true,
            "intercepted",
            7,
        ),
        ("pass", "printf passthrough".into(), false, "passthrough", 0),
    ] {
        writeln!(
            input,
            "{}",
            json!({"type":"bash", "id":id, "command":command, "excludeFromContext":excluded})
        )
        .unwrap();
        input.flush().unwrap();
        loop {
            let event = receive.recv_timeout(Duration::from_secs(15)).unwrap();
            if event["type"] == "response" && event["id"] == id {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["output"], expected);
                assert_eq!(event["data"]["exitCode"], exit);
                break;
            }
        }
    }
    assert!(!marker.exists());
    writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    drop(input);
    let result = child.wait_with_output().unwrap();
    reader.join().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn rpc_live_toggles_override_project_settings_for_the_session() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(root.path().join(".pi")).unwrap();
    std::fs::write(
        home.join("models.json"),
        r#"{"providers":{"openai":{"models":[{"id":"second"}]}}}"#,
    )
    .unwrap();
    std::fs::write(
        home.join("settings.json"),
        r#"{"compaction":{"enabled":false},"retry":{"enabled":false}}"#,
    )
    .unwrap();
    std::fs::write(
        root.path().join(".pi/settings.json"),
        r#"{"compaction":{"enabled":true},"retry":{"enabled":true}}"#,
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("OPENAI_API_KEY", "test-key")
        .args([
            "--trust",
            "--no-mcp",
            "--offline",
            "--model",
            "fixture",
            "--no-session",
            "--context-window",
            "32",
            "--max-output-tokens",
            "128",
            "--mode",
            "rpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    {
        let mut request = |id: &str, kind: &str, enabled: Option<bool>| -> Value {
            let mut command = json!({"id":id, "type":kind});
            if let Some(enabled) = enabled {
                command["enabled"] = json!(enabled);
            }
            writeln!(input, "{command}").unwrap();
            input.flush().unwrap();
            loop {
                let reply = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
                if reply["id"] == id && reply["type"] == "response" {
                    assert_eq!(reply["success"], true, "{reply}");
                    break reply;
                }
            }
        };
        assert_eq!(
            request("initial", "get_state", None)["data"]["autoCompactionEnabled"],
            true
        );
        for enabled in [false, true, false] {
            request("compact", "set_auto_compaction", Some(enabled));
            assert_eq!(
                request("state", "get_state", None)["data"]["autoCompactionEnabled"],
                enabled
            );
            request("retry", "set_auto_retry", Some(enabled));
            assert_eq!(
                request("after-retry", "get_state", None)["data"]["autoCompactionEnabled"],
                enabled
            );
            let saved: Value =
                serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap())
                    .unwrap();
            assert_eq!(saved["compaction"]["enabled"], enabled);
            assert_eq!(saved["retry"]["enabled"], enabled);
        }
    }
    let command =
        json!({"id":"switch", "type":"set_model", "provider":"openai", "modelId":"second"});
    writeln!(input, "{command}").unwrap();
    input.flush().unwrap();
    loop {
        let reply = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
        if reply["id"] == "switch" && reply["type"] == "response" {
            assert_eq!(reply["success"], true, "{reply}");
            break;
        }
    }
    writeln!(
        input,
        "{}",
        json!({"id":"prompt", "type":"prompt", "message":"test worker restart"})
    )
    .unwrap();
    input.flush().unwrap();
    let mut saw_disabled = false;
    loop {
        let event = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
        saw_disabled |= event
            .to_string()
            .contains("automatic compaction is disabled");
        if event["type"] == "agent_settled"
            || (event["id"] == "prompt" && event["success"] == false)
        {
            assert!(
                saw_disabled,
                "replacement worker ignored disabled compaction: {event}"
            );
            break;
        }
    }
    writeln!(input, "{}", json!({"id":"stop", "type":"shutdown"})).unwrap();

    drop(input);
    let result = child.wait_with_output().unwrap();
    reader.join().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    // A new session resolves the still-unchanged trusted project settings.
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .args([
            "--trust",
            "--no-mcp",
            "--offline",
            "--model",
            "fixture",
            "--no-session",
            "--mode",
            "rpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut fresh = output;
    fresh
        .stdin
        .take()
        .unwrap()
        .write_all(
            b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"stop\",\"type\":\"shutdown\"}\n",
        )
        .unwrap();
    let result = fresh.wait_with_output().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let state = String::from_utf8(result.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|event| event["id"] == "state")
        .unwrap();
    assert_eq!(state["data"]["autoCompactionEnabled"], true);
}

#[test]
fn rpc_replacement_worker_reads_external_compaction_edit_with_retry_override() {
    rpc_replacement_compaction_edit_case(true);
}

#[test]
fn rpc_replacement_worker_reads_external_edit_without_live_overrides() {
    rpc_replacement_compaction_edit_case(false);
}

fn rpc_replacement_compaction_edit_case(live_retry: bool) {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(root.path().join(".pi")).unwrap();
    std::fs::write(
        root.path().join(".pi/settings.json"),
        r#"{"compaction":{"enabled":true},"retry":{"enabled":true}}"#,
    )
    .unwrap();
    std::fs::write(
        home.join("models.json"),
        r#"{"providers":{"openai":{"models":[{"id":"second"}]}}}"#,
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("OPENAI_API_KEY", "test-key")
        .args([
            "--trust",
            "--no-mcp",
            "--offline",
            "--model",
            "fixture",
            "--no-session",
            "--context-window",
            "32",
            "--max-output-tokens",
            "128",
            "--mode",
            "rpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    for command in [
        if live_retry {
            json!({"id":"startup","type":"set_auto_retry","enabled":false})
        } else {
            json!({"id":"startup","type":"get_commands"})
        },
        json!({"id":"switch","type":"set_model","provider":"openai","modelId":"second"}),
    ] {
        writeln!(input, "{command}").unwrap();
        input.flush().unwrap();
        loop {
            let event = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
            if event["id"] == command["id"] && event["type"] == "response" {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
        }
        if command["id"] == "startup" {
            std::fs::write(
                root.path().join(".pi/settings.json"),
                r#"{"compaction":{"enabled":false},"retry":{"enabled":true}}"#,
            )
            .unwrap();
        }
    }
    writeln!(
        input,
        "{}",
        json!({"id":"prompt","type":"prompt","message":"test"})
    )
    .unwrap();
    input.flush().unwrap();
    let mut disabled = false;
    loop {
        let event = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
        disabled |= event
            .to_string()
            .contains("automatic compaction is disabled");
        if event["type"] == "agent_settled"
            || (event["id"] == "prompt" && event["success"] == false)
        {
            break;
        }
    }
    assert!(
        disabled,
        "replacement worker ignored externally disabled compaction"
    );
    writeln!(input, "{}", json!({"type":"shutdown"})).unwrap();
    drop(input);
    let result = child.wait_with_output().unwrap();
    reader.join().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[tokio::test]
async fn rpc_manual_compaction_preflight_has_only_compaction_events() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    let root = tempfile::tempdir().unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--offline",
            "--no-approve",
            "--no-extensions",
            "--no-mcp",
            "--no-session",
            "--mode",
            "rpc",
            "--provider",
            "ollama",
            "--model",
            "fixture",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let events = tokio::time::timeout(Duration::from_secs(20), async {
        input
            .write_all(b"{\"id\":\"compact\",\"type\":\"compact\"}\n")
            .await
            .unwrap();
        let mut events = Vec::new();
        while let Some(line) = output.next_line().await.unwrap() {
            let event: Value = serde_json::from_str(&line).unwrap();
            match event["type"].as_str().unwrap() {
                "compaction_start" | "compaction_end" | "agent_start" | "agent_end"
                | "agent_settled" | "error" | "response" => events.push(event),
                _ => {}
            }
            if events.last().is_some_and(|event| event["id"] == "compact") {
                break;
            }
        }
        drop(input);
        assert!(child.wait().await.unwrap().success());
        events
    })
    .await
    .expect("manual compaction did not settle");
    assert_eq!(
        events,
        [
            json!({"type":"compaction_start","reason":"manual"}),
            json!({"type":"compaction_end","reason":"manual","aborted":false,"willRetry":false,
            "errorMessage":"Compaction failed: Nothing to compact (session too small)"}),
            json!({"id":"compact","type":"response","command":"compact","success":false,
            "error":"Nothing to compact (session too small)"}),
        ]
    );
}

#[test]
fn rpc_replacement_worker_keeps_retry_disabled() {
    rpc_replacement_retry_case(true);
}

#[test]
fn provider_retry_recovers_chat_completions_with_agent_retry_disabled() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        r#"{"retry":{"enabled":false,"provider":{"maxRetries":1}}}"#,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = std::thread::spawn(move || {
        let mut bodies = Vec::new();
        for attempt in 0..2 {
            let (mut socket, mut reader, first) =
                accept_proxy_request(listener.try_clone().unwrap());
            assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            bodies.push(serde_json::from_slice::<Value>(&body).unwrap());
            let (status, headers, body) = if attempt == 0 {
                ("429 Too Many Requests", "Retry-After-Ms: 0\r\n", "")
            } else {
                (
                    "200 OK",
                    "Content-Type: text/event-stream\r\n",
                    concat!(
                        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"retried answer\"},\"finish_reason\":null}]}\n\n",
                        "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                        "data: [DONE]\n\n",
                    ),
                )
            };
            write!(
                socket,
                "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            )
            .unwrap();
        }
        assert_eq!(bodies[0], bodies[1]);
    });
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--no-tools",
            "--offline",
            "--provider",
            "kimi-coding",
            "--model",
            "k3.1-pro",
            "--api-key",
            "fixture",
            "--endpoint",
            &endpoint,
            "--print",
            "hello",
        ])
        .output()
        .unwrap();
    server.join().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("retried answer"));
}

#[test]
fn json_mode_reports_a_failed_assistant_message() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    listener.set_nonblocking(true).unwrap();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            assert!(Instant::now() < deadline, "model request timed out");
            let mut socket = match listener.accept() {
                Ok((socket, _)) => socket,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                }
                Err(error) => panic!("fixture: {error}"),
            };
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header.is_empty() || header == "\r\n" {
                    break;
                }
                if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            if line.starts_with("POST ") {
                let body = r#"{"error":{"message":"provider-private-sentinel"}}"#;
                write!(socket, "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                break;
            }
            socket
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .unwrap();
        }
    });
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .env_remove("http_proxy")
        .env_remove("HTTP_PROXY")
        .env_remove("https_proxy")
        .env_remove("HTTPS_PROXY")
        .env_remove("all_proxy")
        .env_remove("ALL_PROXY")
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--provider",
            "openai",
            "--model",
            "fixture",
            "--api-key",
            "test-key",
            "--endpoint",
            &endpoint,
            "--mode",
            "json",
            "hello",
        ])
        .output()
        .unwrap();
    server.join().unwrap();
    let events: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let message = &events
        .iter()
        .find(|event| event["type"] == "message_end" && event["message"]["role"] == "assistant")
        .unwrap()["message"];
    assert_eq!(message["stopReason"], "error");
    assert_eq!(message["errorMessage"], "Model request failed");
    assert!(!message.to_string().contains("provider-private-sentinel"));
    assert!(
        events
            .iter()
            .find(|event| event["type"] == "agent_end")
            .unwrap()["messages"]
            .as_array()
            .unwrap()
            .contains(message)
    );
}

#[test]
fn rpc_replacement_worker_reads_external_retry_edit_with_compaction_override() {
    rpc_replacement_retry_case(false);
}

fn rpc_replacement_retry_case(live_retry: bool) {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(root.path().join(".pi")).unwrap();
    std::fs::write(
        root.path().join(".pi/settings.json"),
        r#"{"retry":{"enabled":true,"maxRetries":1,"baseDelayMs":0}}"#,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    std::fs::write(
        home.join("models.json"),
        json!({"providers":{"openai":{"baseUrl":endpoint,"apiKey":"test-key","models":[{"id":"second"}]}}}).to_string(),
    )
    .unwrap();
    listener.set_nonblocking(true).unwrap();
    let (stop, stopping) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let mut count = 0;
        while stopping.try_recv().is_err() {
            match listener.accept() {
                Ok((mut socket, _)) => {
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_read_timeout(Some(Duration::from_secs(3)))
                        .unwrap();
                    let mut reader = BufReader::new(socket.try_clone().unwrap());
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        continue;
                    }
                    if line.starts_with("POST ") {
                        count += 1;
                    }
                    let body = r#"{"error":{"message":"unavailable"}}"#;
                    let _ = write!(
                        socket,
                        "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5))
                }
                Err(error) => panic!("fixture: {error}"),
            }
        }
        count
    });
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("OPENAI_API_KEY", "test-key")
        .args([
            "--trust",
            "--no-mcp",
            "--offline",
            "--model",
            "fixture",
            "--no-session",
            "--mode",
            "rpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    for command in [
        if live_retry {
            json!({"id":"retry","type":"set_auto_retry","enabled":false})
        } else {
            json!({"id":"compaction","type":"set_auto_compaction","enabled":false})
        },
        json!({"id":"switch","type":"set_model","provider":"openai","modelId":"second"}),
    ] {
        writeln!(input, "{command}").unwrap();
        input.flush().unwrap();
        loop {
            let event = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
            if event["id"] == command["id"] && event["type"] == "response" {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
        }
        if !live_retry && command["id"] == "compaction" {
            std::fs::write(
                root.path().join(".pi/settings.json"),
                r#"{"retry":{"enabled":false,"maxRetries":1,"baseDelayMs":0}}"#,
            )
            .unwrap();
        }
    }
    writeln!(
        input,
        "{}",
        json!({"id":"prompt","type":"prompt","message":"test"})
    )
    .unwrap();
    input.flush().unwrap();
    let mut retry_event = false;
    let mut failed_message = None;
    let mut final_messages = None;
    loop {
        let event = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
        retry_event |= event.to_string().contains("auto_retry_start");
        if event["type"] == "message_end" && event["message"]["role"] == "assistant" {
            failed_message = Some(event["message"].clone());
        }
        if event["type"] == "agent_end" {
            final_messages = event["messages"].as_array().cloned();
        }
        if event["type"] == "agent_settled" {
            break;
        }
    }
    let failed_message = failed_message.expect("failed assistant message");
    assert_eq!(failed_message["stopReason"], "error");
    assert_eq!(
        failed_message["errorMessage"],
        "Model request failed temporarily"
    );
    assert!(final_messages.unwrap().contains(&failed_message));
    assert!(
        !retry_event,
        "replacement worker retried despite the live override"
    );
    writeln!(input, "{}", json!({"type":"shutdown"})).unwrap();
    drop(input);
    let result = child.wait_with_output().unwrap();
    reader.join().unwrap();
    stop.send(()).unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(server.join().unwrap(), 1);
}

#[tokio::test]
async fn headless_streams_delimit_retried_model_attempts() {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

    for (mode, rejects, abort_retry, shutdown_during_retry) in [
        ("json", 1, false, false),
        ("rpc", 1, false, false),
        ("rpc", 2, false, false),
        ("rpc", 1, true, false),
        ("rpc", 1, true, true),
    ] {
        let check_compaction = mode == "rpc" && rejects == 1 && !abort_retry;
        let (finish_compaction, compaction_gate) = tokio::sync::oneshot::channel();
        let root = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{"fixture":{"baseUrl":endpoint,"api":"openai-completions",
                "apiKey":"fixture","models":[{"id":"fixture-model"}]}}})
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({"retry":{"enabled":true,"maxRetries":1,
                "baseDelayMs":if abort_retry { 60000 } else { 0 },
                "provider":{"maxRetries":0}},
                "compaction":{"keepRecentTokens":1}})
            .to_string(),
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let mut compaction_gate = Some(compaction_gate);
            let requests = if abort_retry {
                1
            } else {
                2 + usize::from(check_compaction)
            };
            for attempt in 0..requests {
                let (mut socket, _) =
                    tokio::time::timeout(Duration::from_secs(30), listener.accept())
                        .await
                        .expect("model request timeout")
                        .unwrap();
                let mut request = tokio::io::BufReader::new(&mut socket);
                let mut line = String::new();
                request.read_line(&mut line).await.unwrap();
                assert!(line.starts_with("POST /v1/chat/completions "), "{line}");
                let mut length = 0;
                loop {
                    line.clear();
                    if request.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                request.read_exact(&mut vec![0; length]).await.unwrap();
                if attempt == 2 {
                    compaction_gate.take().unwrap().await.unwrap();
                }
                let (status, content_type, body) = if attempt < rejects {
                    (
                        "503 Service Unavailable",
                        "application/json",
                        r#"{"error":{"message":"fixture service temporarily unavailable"}}"#,
                    )
                } else {
                    (
                        "200 OK",
                        "text/event-stream",
                        concat!(
                            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"recovered\"},\"finish_reason\":\"stop\"}]}\n\n",
                            "data: [DONE]\n\n",
                        ),
                    )
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len(),
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env("NO_PROXY", "127.0.0.1")
            .args([
                "--offline",
                "--no-session",
                "--no-approve",
                "--no-extensions",
                "--no-mcp",
                "--no-tools",
                "--provider",
                "fixture",
                "--model",
                "fixture-model",
                "--mode",
                mode,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        if mode == "json" {
            command.arg("test");
        }
        let mut child = command.spawn().unwrap();
        let mut input = child.stdin.take();
        if mode == "json" {
            drop(input.take());
        } else if let Some(input) = input.as_mut() {
            input
                .write_all(b"{\"type\":\"prompt\",\"message\":\"test\"}\n")
                .await
                .unwrap();
        }
        let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
        let mut events = Vec::new();
        let mut acknowledged_abort = false;
        let mut shutdown_responses = Vec::new();
        tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(line) = output.next_line().await.unwrap() {
                let event: Value = serde_json::from_str(&line).unwrap();
                let kind = event["type"].as_str().unwrap();
                if shutdown_during_retry {
                    if kind == "auto_retry_start" {
                        input
                            .take()
                            .expect("RPC stdin")
                            .write_all(
                                concat!(
                                    "{\"id\":\"switch\",\"type\":\"switch_session\",\"sessionPath\":\"target.jsonl\"}\n",
                                    "{\"id\":\"cancel-retry\",\"type\":\"abort_retry\"}\n",
                                    "{\"id\":\"stop\",\"type\":\"shutdown\"}\n",
                                )
                                .as_bytes(),
                            )
                            .await
                            .unwrap();
                    }
                    if kind == "response" && event.get("id").is_some() {
                        shutdown_responses.push(event);
                    }
                    continue;
                }
                if abort_retry && kind == "auto_retry_start" {
                    input
                        .as_mut()
                        .expect("RPC stdin")
                        .write_all(b"{\"id\":\"retry-state\",\"type\":\"get_state\"}\n")
                        .await
                        .unwrap();
                }
                if kind == "response" && event["id"] == "retry-state" {
                    assert_eq!(event["success"], true, "{event}");
                    assert_eq!(event["data"]["isStreaming"], true, "{event}");
                    assert_eq!(event["data"]["isCompacting"], false, "{event}");
                    input
                        .as_mut()
                        .expect("RPC stdin")
                        .write_all(b"{\"id\":\"cancel-retry\",\"type\":\"abort_retry\"}\n")
                        .await
                        .unwrap();
                }
                if kind == "response" && event["id"] == "cancel-retry" {
                    assert_eq!(event["success"], true, "{event}");
                    acknowledged_abort = true;
                }
                if matches!(
                    kind,
                    "agent_start"
                        | "agent_end"
                        | "turn_start"
                        | "turn_end"
                        | "message_end"
                        | "auto_retry_start"
                        | "auto_retry_end"
                        | "agent_settled"
                ) {
                    events.push(event);
                }
                if events
                    .last()
                    .is_some_and(|event| event["type"] == "agent_settled")
                    && (!abort_retry || acknowledged_abort)
                {
                    break;
                }
            }
            if let Some(input) = input.as_mut() {
                let mut next = async |key: &str, value: &str| {
                    loop {
                        let line = output.next_line().await.unwrap().expect("RPC stdout");
                        let event: Value = serde_json::from_str(&line).unwrap();
                        if event[key] == value {
                            break event;
                        }
                    }
                };
                input
                    .write_all(b"{\"id\":\"settled-state\",\"type\":\"get_state\"}\n")
                    .await
                    .unwrap();
                let state = next("id", "settled-state").await;
                assert_eq!(state["success"], true, "{state}");
                assert_eq!(state["data"]["isStreaming"], false, "{state}");
                assert_eq!(state["data"]["isCompacting"], false, "{state}");

                if check_compaction {
                    input
                        .write_all(b"{\"id\":\"compact\",\"type\":\"compact\"}\n")
                        .await
                        .unwrap();
                    let start = next("type", "compaction_start").await;
                    assert_eq!(start["reason"], "manual", "{start}");
                    input
                        .write_all(b"{\"id\":\"compaction-state\",\"type\":\"get_state\"}\n")
                        .await
                        .unwrap();
                    let state = next("id", "compaction-state").await;
                    assert_eq!(state["success"], true, "{state}");
                    assert_eq!(state["data"]["isStreaming"], false, "{state}");
                    assert_eq!(state["data"]["isCompacting"], true, "{state}");
                    finish_compaction.send(()).unwrap();
                    let end = next("type", "compaction_end").await;
                    assert_eq!(end["reason"], "manual", "{end}");
                    let compact = next("id", "compact").await;
                    assert_eq!(compact["success"], true, "{compact}");

                    input
                        .write_all(b"{\"id\":\"compacted-state\",\"type\":\"get_state\"}\n")
                        .await
                        .unwrap();
                    let state = next("id", "compacted-state").await;
                    assert_eq!(state["success"], true, "{state}");
                    assert_eq!(state["data"]["isStreaming"], false, "{state}");
                    assert_eq!(state["data"]["isCompacting"], false, "{state}");
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{mode} with {rejects} rejects, abort={abort_retry}, shutdown={shutdown_during_retry}: {events:?}, {shutdown_responses:?}"
            )
        });
        drop(input);
        assert!(
            tokio::time::timeout(Duration::from_secs(30), child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
        server.await.unwrap();

        if shutdown_during_retry {
            assert_eq!(
                shutdown_responses,
                [
                    json!({"type":"response","id":"switch","command":"switch_session","success":false,
                        "error":"wait for the current operation before switching sessions"}),
                    json!({"type":"response","id":"cancel-retry","command":"abort_retry","success":true}),
                    json!({"type":"response","id":"stop","command":"shutdown","success":true}),
                ],
            );
            continue;
        }

        let mut expected = vec![
            "agent_start",
            "turn_start",
            "message_end",
            "message_end",
            "turn_end",
            "agent_end",
            "auto_retry_start",
        ];
        if abort_retry {
            expected.push("auto_retry_end");
        } else {
            expected.extend(["agent_start", "turn_start", "message_end"]);
            if rejects == 1 {
                expected.extend(["auto_retry_end", "turn_end", "agent_end"]);
            } else {
                expected.extend(["turn_end", "agent_end", "auto_retry_end"]);
            }
        }
        expected.push("agent_settled");
        let kinds: Vec<_> = events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds, expected,
            "{mode}, {rejects} rejects, abort={abort_retry}"
        );
        if abort_retry && !shutdown_during_retry {
            assert_eq!(events.last().unwrap()["aborted"], false, "{events:?}");
        }
        let failed = &events[5];
        assert_eq!(failed["willRetry"], true);
        assert_eq!(failed["success"], false);
        assert_eq!(
            failed["messages"],
            json!([events[2]["message"], events[3]["message"]])
        );
        assert_eq!(events[3]["message"]["stopReason"], "error");
        let success = !abort_retry && rejects == 1;
        let retry_end = events
            .iter()
            .find(|event| event["type"] == "auto_retry_end")
            .unwrap();
        assert_eq!(retry_end["success"], success);
        if !abort_retry {
            let end = events
                .iter()
                .rfind(|event| event["type"] == "agent_end")
                .unwrap();
            assert_eq!(end["willRetry"], false);
            assert_eq!(end["success"], success);
            assert_eq!(end["messages"], json!([events[9]["message"]]));
        }
    }
}

fn session_directory_probe(workspace: &std::path::Path, agent: &std::path::Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(workspace)
        .env("PI_RS_HOME", agent)
        .env_remove("PI_CODING_AGENT_SESSION_DIR")
        .args(["--mode", "rpc", "--offline", "--no-extensions", "--no-mcp"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn assert_session_directory_save_and_continue(
    command: impl Fn() -> Command,
    workspace: &std::path::Path,
    expected: &std::path::Path,
) {
    let run = |continuing| {
        let mut command = command();
        if continuing {
            command.arg("--continue");
        }
        let mut child = command.spawn().unwrap();
        let mut input = child.stdin.take().unwrap();
        if !continuing {
            writeln!(
                input,
                "{}",
                json!({"type": "set_session_name", "id": "name", "name": "Path parity"})
            )
            .unwrap();
        }
        writeln!(
            input,
            "{}",
            json!({"type": "get_state", "id": "state", "includeNative": true})
        )
        .unwrap();
        drop(input);
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{expected:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let state = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|reply| reply["id"] == "state")
            .unwrap();
        assert_eq!(state["success"], true, "{state}");
        state["data"].clone()
    };

    let created = run(false);
    let reported = workspace.join(created["sessionFile"].as_str().unwrap());
    assert!(reported.is_file(), "{reported:?}");
    let parent = reported.parent().unwrap().canonicalize().unwrap();
    assert!(
        expected.is_dir(),
        "expected {expected:?}, actual {parent:?}"
    );
    assert_eq!(parent, expected.canonicalize().unwrap());
    let resumed = run(true);
    assert_eq!(resumed["sessionId"], created["sessionId"]);
    assert_eq!(resumed["sessionName"], "Path parity");
    let resumed_file = workspace.join(resumed["sessionFile"].as_str().unwrap());
    assert_eq!(
        resumed_file.canonicalize().unwrap(),
        reported.canonicalize().unwrap()
    );
}

#[test]
fn session_directory_paths_save_and_continue_with_pi_precedence() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let workspace = root.path().join("project");
    let agent = root.path().join("agent");
    for directory in [&home, &workspace, &agent] {
        std::fs::create_dir(directory).unwrap();
    }
    let absolute = root.path().join("absolute sessions");
    let uri = reqwest::Url::from_file_path(root.path().join("URL sessions")).unwrap();

    for (setting, environment, cli, expected) in [
        (
            "~/settings-sessions",
            None,
            None,
            home.join("settings-sessions"),
        ),
        (
            "unused-setting",
            Some("~/env-sessions"),
            None,
            home.join("env-sessions"),
        ),
        (
            "unused-setting",
            Some("~/unused-env"),
            Some("~/cli-sessions"),
            home.join("cli-sessions"),
        ),
        (
            "../outside-sessions",
            None,
            None,
            root.path().join("outside-sessions"),
        ),
        (absolute.to_str().unwrap(), None, None, absolute.clone()),
        (uri.as_str(), None, None, root.path().join("URL sessions")),
        (
            "~/empty-overrides",
            Some(""),
            Some(""),
            home.join("empty-overrides"),
        ),
        ("~", None, None, home.clone()),
        (
            "~/legacy-sessions",
            None,
            Some("./~/legacy-sessions"),
            workspace.join("~/legacy-sessions"),
        ),
    ] {
        std::fs::write(
            agent.join("settings.json"),
            json!({"sessionDir": setting}).to_string(),
        )
        .unwrap();
        assert_session_directory_save_and_continue(
            || {
                let mut command = session_directory_probe(&workspace, &agent);
                command.env("HOME", &home).env("USERPROFILE", &home);
                if let Some(value) = environment {
                    command.env("PI_CODING_AGENT_SESSION_DIR", value);
                }
                if let Some(value) = cli {
                    command.args(["--session-dir", value]);
                }
                command
            },
            &workspace,
            &expected,
        );
    }
}

#[cfg(unix)]
#[test]
fn session_directory_home_join_removes_parent_components_before_following_links() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let workspace = root.path().join("project");
    let agent = root.path().join("agent");
    let target = root.path().join("other/nested");
    for directory in [&home, &workspace, &agent, &target] {
        std::fs::create_dir_all(directory).unwrap();
    }
    std::os::unix::fs::symlink(&target, home.join("alias")).unwrap();
    std::fs::write(
        agent.join("settings.json"),
        json!({"sessionDir": "~/alias/../sessions"}).to_string(),
    )
    .unwrap();
    assert_session_directory_save_and_continue(
        || {
            let mut command = session_directory_probe(&workspace, &agent);
            command.env("HOME", &home).env("USERPROFILE", &home);
            command
        },
        &workspace,
        &home.join("sessions"),
    );
    assert!(!root.path().join("other/sessions").exists());
}

#[cfg(unix)]
#[test]
fn session_directory_uses_account_home_without_home_environment() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("project");
    let agent = root.path().join("agent");
    let expected = root.path().join("sessions");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::create_dir(&agent).unwrap();
    // Anchor the expanded account home at the filesystem root before
    // descending into the fixture, so the test writes only to its temp dir.
    let relative = expected.strip_prefix("/").unwrap();
    let setting = format!("~/{}/{}", "../".repeat(64), relative.display());
    std::fs::write(
        agent.join("settings.json"),
        json!({"sessionDir": setting}).to_string(),
    )
    .unwrap();
    assert_session_directory_save_and_continue(
        || {
            let mut command = session_directory_probe(&workspace, &agent);
            command.env_remove("HOME").env_remove("USERPROFILE");
            command
        },
        &workspace,
        &expected,
    );
}

#[cfg(unix)]
#[test]
fn session_directory_with_empty_home_resolves_relative_suffix_and_bare_tilde() {
    use sha2::{Digest, Sha256};

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("project");
    let agent = root.path().join("agent");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::create_dir(&agent).unwrap();
    std::fs::write(
        agent.join("settings.json"),
        json!({"sessionDir": "~/nested/../sessions"}).to_string(),
    )
    .unwrap();
    let command = || {
        let mut command = session_directory_probe(&workspace, &agent);
        command.env("HOME", "");
        command
    };
    assert_session_directory_save_and_continue(command, &workspace, &workspace.join("sessions"));

    let hash = Sha256::digest(
        workspace
            .canonicalize()
            .unwrap()
            .as_os_str()
            .as_encoded_bytes(),
    );
    assert_session_directory_save_and_continue(
        || {
            let mut command = command();
            command.args(["--session-dir", "~"]);
            command
        },
        &workspace,
        &agent.join("sessions").join(format!("{hash:x}")),
    );
}

#[test]
fn rpc_correlates_commands_and_rejects_unknown_commands() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .args(["--mode", "rpc", "--no-session"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    for request in [
        r#"{"id":"state","type":"get_state"}"#,
        r#"{"id":"new","type":"new_session"}"#,
        r#"{"id":"unknown","type":"unsupported"}"#,
        r#"{"id":"stats","type":"get_session_stats"}"#,
        r#"{"id":"native","type":"get_state","includeNative":true}"#,
    ] {
        writeln!(stdin, "{request}").unwrap();
    }
    drop(stdin);
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let replies: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(replies.len(), 5);
    assert_eq!(replies[0]["id"], "state");
    assert_eq!(replies[0]["data"]["isStreaming"], false);
    assert!(replies[0]["data"].get("sessionFile").is_none());
    assert!(replies[0]["data"].get("sessionName").is_none());
    assert_eq!(replies[1]["success"], true);
    assert_eq!(replies[2]["id"], "unknown");
    assert_eq!(replies[2]["success"], false);
    assert_eq!(replies[3]["id"], "stats");
    assert!(replies[3]["data"].get("sessionFile").is_none());
    assert_eq!(replies[4]["id"], "native");
    assert!(replies[4]["data"]["sessionFile"].is_string());
}

// A nonblocking listener may produce nonblocking accepted sockets. Each
// fixture connection is read with a bounded blocking timeout, independently
// of the listener and of any idle peers on the same port.
fn read_rpc_model_fixture_request(
    socket: &TcpStream,
    after_setup: impl FnOnce(&TcpStream) -> std::io::Result<()>,
) -> std::io::Result<(String, Vec<u8>)> {
    socket.set_nonblocking(false)?;
    socket.set_read_timeout(Some(Duration::from_secs(3)))?;
    after_setup(socket)?;
    let mut reader = BufReader::new(socket.try_clone()?);
    let mut request = String::new();
    if reader.read_line(&mut request)? == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "missing request",
        ));
    }
    let mut length = 0;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value
                .trim()
                .parse()
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    Ok((request, body))
}

#[test]
fn radius_attachments_use_the_current_accounts_resize_profile() {
    use base64::Engine;
    use image::GenericImageView;
    use sha2::{Digest, Sha256};

    let root = tempfile::tempdir().unwrap();
    image::RgbImage::new(40, 20)
        .save(root.path().join("fixture.png"))
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let mut models =
        json!({"providers":{"radius":{"models":[{"id":"fixture","input":["text","image"]}]}}});
    std::fs::write(root.path().join("models.json"), models.to_string()).unwrap();
    let account = format!("key:{:x}", Sha256::digest(b"matching-key"));
    let mut catalog = json!({
        "origin":origin,"account":account,"baseUrl":format!("{origin}v1"),
        "models":[{"id":"fixture","name":"Fixture","reasoning":false,"input":["text","image"],
            "contextWindow":131072,"maxTokens":4096,"inputLimits":{"images":{"resize":{"maxWidth":16}}}}]
    });
    std::fs::write(root.path().join("radius-models.json"), catalog.to_string()).unwrap();
    catalog["models"][0]["inputLimits"]["images"]["resize"]["maxWidth"] = json!(24);
    let discovered = catalog.to_string();

    let worker = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(40);
        let mut dimensions = Vec::new();
        while dimensions.len() < 4 && Instant::now() < deadline {
            let (mut socket, _) = match listener.accept() {
                Ok(connection) => connection,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                }
                Err(error) => panic!("Radius fixture failed: {error}"),
            };
            let (request, body) = read_rpc_model_fixture_request(&socket, |_| Ok(())).unwrap();
            if request.starts_with("GET /v1/config ") {
                if dimensions.len() == 3 {
                    write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{discovered}", discovered.len()).unwrap();
                } else {
                    socket.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                }
                continue;
            }
            let path = request.split_ascii_whitespace().nth(1).unwrap();
            assert!(
                request.starts_with("POST ") && matches!(path, "/v1/messages" | "/messages"),
                "{request}"
            );
            let payload: Value = serde_json::from_slice(&body).unwrap();
            let image = payload["context"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|message| message["content"].as_array())
                .flatten()
                .find(|part| part["type"] == "image")
                .unwrap();
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(image["data"].as_str().unwrap())
                .unwrap();
            dimensions.push((
                path.to_owned(),
                image::load_from_memory(&bytes).unwrap().dimensions(),
            ));
            let reply = concat!(
                "data: {\"type\":\"text_start\",\"contentIndex\":0}\n\n",
                "data: {\"type\":\"text_end\",\"contentIndex\":0,\"content\":\"ok\"}\n\n",
                "data: {\"type\":\"done\",\"reason\":\"stop\"}\n\n",
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}", reply.len()).unwrap();
        }
        dimensions
    });

    for key in [
        Some("matching-key"),
        Some("different-key"),
        None,
        Some("matching-key"),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env("PI_RADIUS_GATEWAY", &origin)
            .env_remove("RADIUS_API_KEY");
        if let Some(key) = key {
            command.env("RADIUS_API_KEY", key);
            models["providers"]["radius"]
                .as_object_mut()
                .unwrap()
                .remove("apiKey");
        } else {
            models["providers"]["radius"]["apiKey"] = json!("!echo matching-key");
        }
        std::fs::write(root.path().join("models.json"), models.to_string()).unwrap();
        let output = command
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-session",
                "--provider",
                "radius",
                "--model",
                "fixture",
                "--print",
                "describe",
                "@fixture.png",
            ])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }
    assert_eq!(
        worker.join().unwrap(),
        [
            ("/v1/messages".into(), (16, 8)),
            ("/messages".into(), (40, 20)),
            ("/v1/messages".into(), (16, 8)),
            ("/v1/messages".into(), (24, 12)),
        ]
    );
}

#[test]
fn rpc_model_fixture_waits_for_request_on_nonblocking_accepted_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (socket, _) = listener.accept().unwrap();
    socket.set_nonblocking(true).unwrap();
    let mut reader = BufReader::new(socket.try_clone().unwrap());
    let mut line = String::new();
    let nonblocking_error = reader.read_line(&mut line).unwrap_err();
    assert_eq!(nonblocking_error.kind(), std::io::ErrorKind::WouldBlock);
    drop(reader);
    let (request, body) = read_rpc_model_fixture_request(&socket, |socket| {
        // Inspect the actual socket after the production fixture's setup,
        // before the peer sends any bytes. No reader scheduling is involved.
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let flags = unsafe { libc::fcntl(socket.as_raw_fd(), libc::F_GETFL) };
            assert!(flags >= 0);
            assert_eq!(flags & libc::O_NONBLOCK, 0);
        }
        #[cfg(windows)]
        {
            socket.set_read_timeout(Some(Duration::from_millis(100)))?;
            let mut probe = BufReader::new(socket.try_clone()?);
            let mut line = String::new();
            let timed_out = probe.read_line(&mut line).unwrap_err();
            assert_eq!(timed_out.kind(), std::io::ErrorKind::TimedOut);
            assert_ne!(timed_out.raw_os_error(), nonblocking_error.raw_os_error());
            socket.set_read_timeout(Some(Duration::from_secs(3)))?;
        }
        client.write_all(b"POST /api/show HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}")
    })
    .unwrap();
    assert_eq!(request, "POST /api/show HTTP/1.1\r\n");
    assert_eq!(body, b"{}");
}

#[test]
fn rpc_discovered_ollama_thinking_budget_reaches_worker_wire() {
    use std::sync::mpsc;
    struct KillOnDrop(std::process::Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"ollama":{"compat":{"supportsThinkingTokenBudget":true}}}}).to_string(),
    )
    .unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"thinkingBudgets":{"low":1500}}).to_string(),
    )
    .unwrap();
    let (send, receive) = mpsc::channel();
    let stopping = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server_stopping = stopping.clone();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut workers = Vec::new();
        while Instant::now() < deadline
            && !server_stopping.load(std::sync::atomic::Ordering::Relaxed)
        {
            match listener.accept() {
                Ok((mut socket, _)) => {
                    let send = send.clone();
                    workers.push(std::thread::spawn(move || {
                        let Ok((request, bytes)) = read_rpc_model_fixture_request(&socket, |_| Ok(())) else { return; };
                        let (body, content_type) = if request.starts_with("POST /api/show ") {
                            (r#"{"thinking":{"values":["off","low","high"]},"capabilities":["thinking"]}"#.to_owned(), "application/json")
                        } else if request.starts_with("GET /api/ps ") {
                            (r#"{"models":[]}"#.to_owned(), "application/json")
                        } else if request.starts_with("GET /v1/models ") {
                            (r#"{"data":[{"id":"dynamic"}]}"#.to_owned(), "application/json")
                        } else if request.starts_with("POST /v1/chat/completions ") {
                            let body: Value = serde_json::from_slice(&bytes).unwrap();
                            let _ = send.send(body);
                            ("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n".to_owned(), "text/event-stream")
                        } else { panic!("unexpected request {request}") };
                        let _ = write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                    }));
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5))
                }
                Err(error) => panic!("{error}"),
            }
        }
        for worker in workers {
            worker.join().unwrap();
        }
    });
    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", root.path())
            .args([
                "--workspace",
                root.path().to_str().unwrap(),
                "--offline",
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--max-output-tokens",
                "4096",
                "--model",
                "dynamic",
                "--endpoint",
                &endpoint,
                "--mode",
                "rpc",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut input = child.0.stdin.take().unwrap();
    let output = child.0.stdout.take().unwrap();
    let (events, replies) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if let Ok(value) = serde_json::from_str::<Value>(&line)
                && events.send(value).is_err()
            {
                break;
            }
        }
    });
    writeln!(
        input,
        "{}",
        json!({"id":"thinking","type":"set_thinking_level","level":"low"})
    )
    .unwrap();
    loop {
        let event = replies
            .recv_timeout(Duration::from_secs(10))
            .expect("thinking response");
        if event["id"] == "thinking" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    writeln!(
        input,
        "{}",
        json!({"id":"prompt","type":"prompt","message":"hello"})
    )
    .unwrap();
    let body = receive
        .recv_timeout(Duration::from_secs(10))
        .expect("model request");
    assert_eq!(body["thinking_token_budget"], 1500);
    stopping.store(true, std::sync::atomic::Ordering::Relaxed);
    drop(input);
    drop(child);
    drop(replies);
    reader.join().unwrap();
    server.join().unwrap();
}

#[test]
fn rpc_model_input_survives_dynamic_selection_and_defaults_configured_models() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    };
    struct StopOnDrop(Arc<AtomicBool>);
    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    struct KillOnDrop(std::process::Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"ollama":{"models":[{"id":"configured"}]}}}).to_string(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let fixture_address = listener.local_addr().unwrap();
    let endpoint = format!("http://{}/v1/chat/completions", fixture_address);
    let stop = Arc::new(AtomicBool::new(false));
    let _stop_guard = StopOnDrop(stop.clone());
    let stopped = stop.clone();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = requests.clone();
    let (idle_started, idle_ready) = mpsc::channel();
    let (release_idle, idle_release) = mpsc::channel();
    let (idle_finished, idle_done) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let mut connections = Vec::new();
        let mut idle_signals = Some((idle_started, idle_release, idle_finished));
        while !stopped.load(Ordering::Relaxed) {
            let (mut socket, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                }
                Err(e) => panic!("{e}"),
            };
            let idle_gate = idle_signals.take();
            let observed = observed.clone();
            connections.push(std::thread::spawn(move || {
                let (gate, idle_finished) = match idle_gate {
                    Some((started, release, finished)) => {
                        (Some((started, release)), Some(finished))
                    }
                    None => (None, None),
                };
                let result = read_rpc_model_fixture_request(&socket, |_| {
                    if let Some((started, release)) = gate {
                        let _ = started.send(());
                        // Dropping the sender on panic releases the handler.
                        let _ = release.recv();
                    }
                    Ok(())
                });
                if let Some(finished) = idle_finished {
                    let _ = finished.send(());
                }
                let (request, request_body) = match result {
                    Ok(request) => request,
                    Err(error) => {
                        observed
                            .lock()
                            .unwrap()
                            .push(format!("fixture read failed: {error}"));
                        return;
                    }
                };
                observed.lock().unwrap().push(request.clone());
                let body = if request.starts_with("GET /v1/models ") {
                    r#"{"data":[{"id":"dynamic"}]}"#
                } else if request.starts_with("GET /api/ps ") {
                    r#"{"models":[]}"#
                } else if request.starts_with("POST /api/show ") {
                    let body: Value = serde_json::from_slice(&request_body).unwrap();
                    match body["model"].as_str() {
                        Some("dynamic") => r#"{"capabilities":["vision"]}"#,
                        Some("configured") => r#"{"capabilities":[]}"#,
                        _ => panic!("unexpected model request: {body}"),
                    }
                } else {
                    panic!("unexpected request {request}")
                };
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            }));
        }
        for connection in connections {
            connection.join().unwrap();
        }
    });
    // Keep one accepted connection idle while the real discovery proceeds.
    // A serial fixture would wait for this peer and miss the probe deadline.
    let idle = TcpStream::connect(fixture_address).unwrap();
    idle_ready.recv_timeout(Duration::from_secs(3)).unwrap();
    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", root.path())
            .args([
                "--workspace",
                root.path().to_str().unwrap(),
                "--offline",
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--model",
                "dynamic",
                "--endpoint",
                &endpoint,
                "--mode",
                "rpc",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut input = child.0.stdin.take().unwrap();
    let output = child.0.stdout.take().unwrap();
    let (sender, receiver) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if let Ok(value) = serde_json::from_str::<Value>(&line)
                && sender.send(value).is_err()
            {
                break;
            }
        }
    });
    let mut request = |value: Value| -> Value {
        let id = value["id"].clone();
        writeln!(input, "{value}").unwrap();
        loop {
            let response = receiver
                .recv_timeout(Duration::from_secs(20))
                .expect("RPC response");
            if response["id"] == id {
                assert_eq!(response["success"], true, "{response}");
                break response["data"].clone();
            }
        }
    };
    let models = request(json!({"type":"get_available_models", "id":"models"}));
    assert!(matches!(
        idle_done.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    release_idle.send(()).unwrap();
    drop(idle);
    idle_done.recv_timeout(Duration::from_secs(3)).unwrap();
    assert!(
        models["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == "dynamic" && m["input"] == json!(["text", "image"])),
        "models: {models}; fixture requests: {:?}",
        requests.lock().unwrap()
    );
    assert!(
        models["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == "configured" && m["input"] == json!(["text"]))
    );
    let selected = request(
        json!({"type":"set_model", "id":"dynamic", "provider":"ollama", "modelId":"dynamic"}),
    );
    assert_eq!(selected["input"], json!(["text", "image"]));
    let state = request(json!({"type":"get_state", "id":"state"}));
    assert_eq!(state["model"]["input"], json!(["text", "image"]));
    let selected = request(
        json!({"type":"set_model", "id":"configured", "provider":"ollama", "modelId":"configured"}),
    );
    assert_eq!(selected["input"], json!(["text"]));
    let state = request(json!({"type":"get_state", "id":"state2"}));
    assert_eq!(state["model"]["input"], json!(["text"]));
    drop(input);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.0.kill();
            let _ = child.0.wait();
            panic!("RPC process did not exit after stdin closed");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    reader.join().unwrap();
    stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
    assert!(status.success());
}

#[test]
fn rpc_model_discovery_does_not_block_other_commands() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let (accepted, ready) = std::sync::mpsc::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        loop {
            let (mut socket, mut reader, first) =
                accept_proxy_request(listener.try_clone().unwrap());
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
            }
            if first.starts_with("GET /api/ps ") {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                continue;
            }
            assert!(first.starts_with("GET /v1/models "), "{first}");
            accepted.send(()).unwrap();
            let _ = gate.recv_timeout(Duration::from_secs(30));
            let body = br#"{"data":[{"id":"fixture-model"}]}"#;
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
            socket.write_all(body).unwrap();
            break;
        }
    });
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", root.path())
        .args([
            "--workspace",
            root.path().to_str().unwrap(),
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--model",
            "fixture-model",
            "--endpoint",
            &endpoint,
            "--mode",
            "rpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (events, received) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if events
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    writeln!(
        input,
        "{}",
        json!({"type":"get_available_models","id":"models"})
    )
    .unwrap();
    ready.recv_timeout(Duration::from_secs(30)).unwrap();
    writeln!(input, "{}", json!({"type":"get_state","id":"state"})).unwrap();
    let event = received.recv_timeout(Duration::from_secs(10));
    drop(input);
    // Allow the child to observe EOF while discovery is still held open.
    std::thread::sleep(Duration::from_millis(150));
    let _ = release.send(());
    let event = event.expect("state request blocked behind model discovery");
    assert_eq!(event["id"], "state", "{event}");
    assert_eq!(event["success"], true);
    let models = received.recv_timeout(Duration::from_secs(30)).unwrap();
    assert_eq!(models["id"], "models", "{models}");
    assert_eq!(models["success"], true, "{models}");
    assert!(
        models["data"]["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["id"] == "fixture-model")
    );
    let status = child.wait().unwrap();
    reader.join().unwrap();
    server.join().unwrap();
    assert!(status.success());
}

#[tokio::test]
async fn rpc_model_listing_preserves_switch_rejection_and_shutdown() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    const CHUNK: &str = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture\"},\"finish_reason\":null}]}\n\n";
    const FINISH: &str = concat!(
        "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("target.jsonl");
    Session::open(&target)
        .unwrap()
        .set_working_directory(root.path())
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let (chat_socket, chat_ready) = tokio::sync::oneshot::channel();
    let (list_socket, list_ready) = tokio::sync::oneshot::channel();
    let server = std::thread::spawn(move || {
        let mut chat_socket = Some(chat_socket);
        let socket = handle_proxy_requests(listener, |mut socket, mut reader, first| {
            let mut content_length = 0;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    content_length = value.trim().parse().unwrap();
                }
            }
            if first.starts_with("GET /v1/models ") {
                return Some(socket);
            }
            if first.starts_with("GET /api/ps ") {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                return None;
            }
            assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
            reader.read_exact(&mut vec![0; content_length]).unwrap();
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{CHUNK}",
                CHUNK.len() + FINISH.len()
            )
            .unwrap();
            chat_socket.take().unwrap().send(socket).unwrap();
            None
        });
        list_socket.send(socket).unwrap();
    });

    let mut child = tokio::process::Command::from(relay_fixture_cli(root.path(), false))
        .args([
            "--mode",
            "rpc",
            "--provider",
            "ollama",
            "--model",
            "fixture-model",
            "--thinking",
            "off",
            "--endpoint",
            &endpoint,
            "--no-extensions",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let mut next_event = async || -> Value {
        let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .expect("RPC event timed out")
            .unwrap()
            .expect("RPC stdout closed");
        serde_json::from_str(&line).unwrap()
    };

    input
        .write_all(b"{\"type\":\"prompt\",\"message\":\"start streaming\"}\n")
        .await
        .unwrap();
    let mut chat = tokio::time::timeout(Duration::from_secs(10), chat_ready)
        .await
        .expect("chat request timed out")
        .unwrap();
    while next_event().await["assistantMessageEvent"]["type"] != "text_delta" {}

    input
        .write_all(b"{\"type\":\"get_available_models\",\"id\":\"list\"}\n")
        .await
        .unwrap();
    let listing = tokio::time::timeout(Duration::from_secs(5), list_ready)
        .await
        .expect("model listing request timed out")
        .unwrap();
    let switch = json!({"type":"switch_session","id":"busy-switch","sessionPath":target});
    input
        .write_all(format!("{switch}\n").as_bytes())
        .await
        .unwrap();
    let rejected = loop {
        let event = next_event().await;
        assert_ne!(event["id"], "list", "{event}");
        assert_ne!(event["type"], "agent_settled", "{event}");
        if event["id"] == "busy-switch" {
            break event;
        }
    };
    assert_eq!(rejected["success"], false, "{rejected}");
    assert_eq!(
        rejected["error"], "wait for the current operation before switching sessions",
        "{rejected}"
    );

    chat.write_all(FINISH.as_bytes()).unwrap();
    drop(chat);
    while next_event().await["type"] != "agent_settled" {}

    let switch = json!({"type":"switch_session","id":"idle-switch","sessionPath":target});
    input
        .write_all(format!("{switch}\n{{\"type\":\"shutdown\",\"id\":\"stop\"}}\n").as_bytes())
        .await
        .unwrap();
    for id in ["idle-switch", "stop"] {
        let reply = loop {
            let event = next_event().await;
            if event["type"] == "response" {
                break event;
            }
        };
        assert_eq!(reply["id"], id, "{reply}");
        assert_eq!(reply["success"], true, "{reply}");
        if id == "idle-switch" {
            assert_eq!(reply["data"]["cancelled"], true, "{reply}");
        }
    }
    // Keep stdin and the unanswered HTTP request open until the child exits.
    assert!(
        tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("explicit shutdown waited for the model listing")
            .unwrap()
            .success()
    );
    drop(input);
    drop(listing);
    server.join().unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn rpc_model_listing_defers_switch_hook_and_allows_shutdown() {
    use futures_util::{StreamExt, stream::FuturesUnordered};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    const RPC_TIMEOUT: Duration = Duration::from_secs(5);

    for shutdown_while_listing in [false, true] {
        let case = if shutdown_while_listing {
            "shutdown while listing"
        } else {
            "switch after listing"
        };
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("target.jsonl");
        Session::open(&target)
            .unwrap()
            .set_working_directory(root.path())
            .unwrap();
        let hook_entered = root.path().join("hook-entered");
        let release_hook = root.path().join("release-hook");
        let stderr_path = root.path().join("stderr");
        // The gate fixture registers only the transition hook for this test.
        let extension = write_selection_usage_extension(root.path());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let (list_socket, list_ready) = tokio::sync::oneshot::channel();
        let last_http_request = std::cell::RefCell::new(String::new());
        let server = {
            let last_http_request = &last_http_request;
            async move {
                // Read connections concurrently so an idle peer cannot hold up discovery.
                let mut peers = FuturesUnordered::new();
                loop {
                    let (first, mut socket) = tokio::select! {
                        accepted = listener.accept() => {
                            let (socket, _) = accepted.map_err(|error| format!("HTTP accept failed: {error}"))?;
                            peers.push(async move {
                                let mut reader = tokio::io::BufReader::new(socket);
                                let mut first = String::new();
                                if reader.read_line(&mut first).await.ok()? == 0 {
                                    return None;
                                }
                                let mut line = String::new();
                                loop {
                                    line.clear();
                                    if reader.read_line(&mut line).await.ok()? == 0 || line == "\r\n" {
                                        break;
                                    }
                                }
                                Some((first, reader.into_inner()))
                            });
                            continue;
                        }
                        request = peers.next(), if !peers.is_empty() => {
                            let Some(request) = request.flatten() else {
                                continue;
                            };
                            request
                        }
                    };
                    *last_http_request.borrow_mut() = first.trim_end().to_owned();
                    if first.starts_with("GET /v1/models ") {
                        drop(listener);
                        return list_socket
                            .send(socket)
                            .map_err(|_| "RPC list HTTP receiver closed".to_owned());
                    }
                    if !first.starts_with("GET /api/ps ") {
                        return Err(format!("unexpected HTTP request: {first:?}"));
                    }
                    socket
                        .write_all(
                            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .map_err(|error| format!("HTTP /api/ps reply failed: {error}"))?;
                }
            }
        };

        let mut child = tokio::process::Command::from(relay_fixture_cli(root.path(), false))
            .env("PI_RS_TEST_SESSION_TRANSITION_GATE", root.path())
            .args([
                "--mode",
                "rpc",
                "--provider",
                "ollama",
                "--model",
                "fixture-model",
                "--thinking",
                "off",
                "--endpoint",
                &endpoint,
                "--extension",
            ])
            .arg(extension)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(&stderr_path).unwrap())
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut group = CliFixtureGroup::new(&child);
        let mut input = child.stdin.take().unwrap();
        let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
        let mut last_event = String::new();
        let exchange = async {
            let mut next_reply = async |id: &str, phase: &str| {
                let context = format!("RPC {id} ({phase})");
                let reply = tokio::time::timeout(RPC_TIMEOUT, async {
                    loop {
                        last_event = lines
                            .next_line()
                            .await
                            .map_err(|error| format!("{context}: stdout read failed: {error}"))?
                            .ok_or_else(|| format!("{context}: stdout closed"))?;
                        let event: Value = serde_json::from_str(&last_event)
                            .map_err(|error| format!("{context}: invalid JSON: {error}"))?;
                        if event["type"] == "response" {
                            return Ok::<_, String>(event);
                        }
                    }
                })
                .await
                .map_err(|_| format!("{context}: response timed out after {RPC_TIMEOUT:?}"))??;
                if reply["id"] != id || reply["success"] != true {
                    return Err(format!("{context}: unexpected response: {reply}"));
                }
                Ok(reply)
            };

            input
                .write_all(b"{\"type\":\"get_state\",\"id\":\"ready\"}\n")
                .await
                .map_err(|error| format!("RPC ready (initial worker startup): stdin: {error}"))?;
            next_reply("ready", "initial worker startup").await?;

            input
                .write_all(b"{\"type\":\"get_available_models\",\"id\":\"list\"}\n")
                .await
                .map_err(|error| format!("RPC list (start discovery): stdin: {error}"))?;
            let mut listing = tokio::time::timeout(RPC_TIMEOUT, list_ready)
                .await
                .map_err(|_| "RPC list (start discovery): GET /v1/models timed out".to_owned())?
                .map_err(|_| "RPC list (start discovery): HTTP fixture closed".to_owned())?;
            let switch = json!({"type":"switch_session","id":"switch","sessionPath":target});
            // The abort_bash reply acknowledges that RPC has routed the earlier switch.
            input
                .write_all(
                    format!("{switch}\n{{\"type\":\"abort_bash\",\"id\":\"barrier\"}}\n")
                        .as_bytes(),
                )
                .await
                .map_err(|error| {
                    format!("RPC switch and barrier (listing pending): stdin: {error}")
                })?;
            next_reply("barrier", "switch routed while listing is pending").await?;
            if hook_entered.exists() {
                return Err("RPC barrier: switch hook entered while listing was pending".to_owned());
            }

            let shutdown = b"{\"type\":\"shutdown\",\"id\":\"stop\"}\n";
            let switched = if shutdown_while_listing {
                input
                    .write_all(shutdown)
                    .await
                    .map_err(|error| format!("RPC stop (cancel pending switch): stdin: {error}"))?;
                next_reply("switch", "cancel switch while listing is pending").await?
            } else {
                let body = r#"{"data":[]}"#;
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                listing
                    .write_all(reply.as_bytes())
                    .await
                    .map_err(|error| format!("RPC list (finish discovery): HTTP reply: {error}"))?;
                next_reply("list", "catalog returned before switch").await?;
                tokio::time::timeout(RPC_TIMEOUT, async {
                    while !hook_entered.exists() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .map_err(|_| {
                    "RPC switch (after listing): hook did not enter within 5s".to_owned()
                })?;
                std::fs::write(&release_hook, "")
                    .map_err(|error| format!("RPC switch (release hook): {error}"))?;
                next_reply("switch", "replacement worker startup").await?
            };
            if switched["data"]["cancelled"] != shutdown_while_listing {
                return Err(format!(
                    "RPC switch ({case}): unexpected cancellation: {switched}"
                ));
            }
            if hook_entered.exists() == shutdown_while_listing {
                return Err(format!("RPC switch ({case}): unexpected hook-entry state"));
            }

            let stop_phase = if shutdown_while_listing {
                "shutdown after cancelling pending switch"
            } else {
                input
                    .write_all(shutdown)
                    .await
                    .map_err(|error| format!("RPC stop (after switch): stdin: {error}"))?;
                "shutdown after completed switch"
            };
            next_reply("stop", stop_phase).await?;
            // Keep stdin and the listing socket open through explicit shutdown.
            let status = tokio::time::timeout(RPC_TIMEOUT, child.wait())
                .await
                .map_err(|_| format!("RPC stop ({stop_phase}): process did not exit within 5s"))?
                .map_err(|error| format!("RPC stop ({stop_phase}): process wait: {error}"))?;
            if !status.success() {
                return Err(format!(
                    "RPC stop ({stop_phase}): process exited with {status}"
                ));
            }
            if hook_entered.exists() == shutdown_while_listing {
                return Err(format!(
                    "RPC stop ({stop_phase}): unexpected hook-entry state"
                ));
            }
            drop(listing);
            Ok(())
        };
        // Dropping the HTTP future also closes its listener and pending peers.
        if let Err(error) = tokio::try_join!(server, exchange) {
            drop(input);
            let _ = std::fs::write(&release_hook, "");
            let cleanup = group.reap_after_failure(&mut child).await;
            panic!(
                "{case}: {error}; {cleanup}; last HTTP request: {:?}; last RPC event: {}",
                last_http_request.borrow(),
                cli_fixture_diagnostics(last_event.as_bytes(), &stderr_path)
            );
        }
        group.disarm();
    }
}

#[test]
fn rpc_workspace_switch_defers_thinking_levels_and_orders_session_commands() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let launch = root.path().join("launch");
    let target = root.path().join("target");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(launch.join(".pi")).unwrap();
    std::fs::create_dir_all(target.join(".pi")).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    std::fs::write(
        home.join("models.json"),
        json!({"providers":{"ollama":{"baseUrl":base,"models":[{"id":"alpha","reasoning":false},{"id":"dynamic","reasoning":true}]}}}).to_string(),
    )
    .unwrap();
    std::fs::write(
        launch.join(".pi/settings.json"),
        json!({"defaultProvider":"ollama","defaultModel":"alpha"}).to_string(),
    )
    .unwrap();
    std::fs::write(
        target.join(".pi/settings.json"),
        json!({"enabledModels":["ollama/dynamic"]}).to_string(),
    )
    .unwrap();
    let target_session = root.path().join("target.jsonl");
    Session::open(&target_session)
        .unwrap()
        .set_working_directory(&target)
        .unwrap();
    let (accepted, ready) = std::sync::mpsc::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, mut reader, first) = accept_proxy_request(listener);
        assert!(first.starts_with("GET /v1/models "), "{first}");
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
        }
        accepted.send(()).unwrap();
        gate.recv_timeout(Duration::from_secs(10)).unwrap();
        let body = br#"{"data":[{"id":"dynamic"}]}"#;
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .unwrap();
        socket.write_all(body).unwrap();
    });
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", &home)
        .arg("--workspace")
        .arg(&launch)
        .arg("--session")
        .arg(root.path().join("launch.jsonl"))
        .args(["--mode", "rpc", "--offline", "--no-mcp", "--approve"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let (send, receive) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(child.stdout.take().unwrap())
            .lines()
            .map_while(Result::ok)
        {
            if send
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
        child.wait_with_output().unwrap()
    });
    writeln!(
        input,
        "{}",
        json!({"id":"switch","type":"switch_session","sessionPath":target_session})
    )
    .unwrap();
    ready.recv_timeout(Duration::from_secs(10)).unwrap();
    writeln!(input, "{}", json!({"id":"state","type":"get_state"})).unwrap();
    writeln!(
        input,
        "{}",
        json!({"id":"levels","type":"get_available_thinking_levels"})
    )
    .unwrap();
    assert!(receive.recv_timeout(Duration::from_millis(150)).is_err());
    writeln!(input, "{}", json!({"id":"new","type":"new_session"})).unwrap();
    writeln!(input, "{}", json!({"id":"state2","type":"get_state"})).unwrap();
    release.send(()).unwrap();
    let mut replies = Vec::new();
    while replies.len() < 5 {
        let event = receive.recv_timeout(Duration::from_secs(10)).unwrap();
        if ["switch", "state", "levels", "new", "state2"]
            .contains(&event["id"].as_str().unwrap_or_default())
        {
            replies.push(event);
        }
    }
    assert_eq!(replies[0]["id"], "switch");
    assert_eq!(replies[0]["success"], true);
    assert_eq!(replies[1]["id"], "state");
    assert_eq!(replies[1]["data"]["model"]["id"], "dynamic");
    assert_eq!(replies[2]["id"], "levels");
    assert!(replies[2]["data"]["levels"].as_array().unwrap().len() > 1);
    assert_eq!(replies[3]["id"], "new");
    assert_eq!(replies[3]["success"], true);
    assert_eq!(replies[4]["id"], "state2");
    assert_eq!(replies[4]["data"]["model"]["id"], "dynamic");
    writeln!(input, "{}", json!({"type":"shutdown"})).unwrap();
    drop(input);
    let output = reader.join().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn rpc_switch_session_forwards_outgoing_entries_in_commit_order_before_reply() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.jsonl");
    let blocked = root.path().join("blocked-switch.jsonl");
    let target = root.path().join("target.jsonl");
    for path in [&blocked, &target] {
        Session::open(path)
            .unwrap()
            .set_working_directory(root.path())
            .unwrap();
    }
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"ollama":{"models":[{"id":"alpha","reasoning":true}]}}}).to_string(),
    )
    .unwrap();
    let extension = write_selection_usage_extension(root.path());
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .env("PI_RS_TEST_MIXED_TRANSITION_ENTRIES", "1")
        .arg("--session")
        .arg(&source)
        .args([
            "--mode",
            "rpc",
            "--offline",
            "--no-mcp",
            "--no-trust",
            "--provider",
            "ollama",
            "--model",
            "alpha",
            "--thinking",
            "off",
            "--extension",
        ])
        .arg(extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    for request in [
        json!({"id":"blocked","type":"switch_session","sessionPath":blocked}),
        json!({"id":"after-veto","type":"get_state"}),
        json!({"id":"switch","type":"switch_session","sessionPath":target}),
        json!({"id":"entries","type":"get_entries"}),
    ] {
        writeln!(input, "{request}").unwrap();
    }
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let events: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let reply = |id: &str| {
        events
            .iter()
            .enumerate()
            .find(|(_, event)| event["type"] == "response" && event["id"] == id)
            .unwrap_or_else(|| panic!("missing reply to {id}: {events:?}"))
    };
    let (blocked_index, blocked_reply) = reply("blocked");
    let (switch_index, switch_reply) = reply("switch");
    assert_eq!(blocked_reply["success"], true, "{blocked_reply}");
    assert_eq!(blocked_reply["data"]["cancelled"], true, "{blocked_reply}");
    assert_eq!(switch_reply["success"], true, "{switch_reply}");
    assert_eq!(switch_reply["data"]["cancelled"], false, "{switch_reply}");

    let source_session = Session::open_existing(&source).unwrap();
    let (state_index, state_reply) = reply("after-veto");
    assert_eq!(state_reply["success"], true, "{state_reply}");
    assert_eq!(
        state_reply["data"]["sessionId"],
        json!(source_session.external_session_id()),
        "{state_reply}"
    );
    assert!(blocked_index < state_index && state_index < switch_index);

    let source_entries = pi_rs::pi_session::entries::project_entries(&source_session)
        .unwrap()
        .0;
    let is_transition_entry = |entry: &Value| {
        (entry["type"] == "custom" && entry["customType"] == "before-switch")
            || (entry["type"] == "usage"
                && matches!(
                    entry["note"].as_str(),
                    Some("session_before_switch" | "session_shutdown:resume")
                ))
    };
    let committed: Vec<_> = source_entries
        .iter()
        .filter(|entry| is_transition_entry(entry))
        .collect();
    assert_eq!(committed.len(), 3, "{source_entries:?}");
    assert_eq!(committed[0]["customType"], "before-switch");
    assert_eq!(committed[1]["note"], "session_before_switch");
    assert_eq!(committed[2]["note"], "session_shutdown:resume");

    let outgoing: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event["type"] == "entry_appended" && is_transition_entry(&event["entry"])
        })
        .map(|(index, event)| (index, &event["entry"]))
        .collect();
    assert_eq!(
        outgoing.iter().map(|(_, entry)| *entry).collect::<Vec<_>>(),
        committed,
        "{events:?}"
    );
    assert!(
        outgoing
            .iter()
            .all(|(index, _)| blocked_index < *index && *index < switch_index),
        "{events:?}"
    );

    let (_, target_reply) = reply("entries");
    assert_eq!(target_reply["success"], true, "{target_reply}");
    assert!(
        target_reply["data"]["entries"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| !is_transition_entry(entry)),
        "{target_reply}"
    );
}

#[test]
fn rpc_abort_and_shutdown_cancel_pending_switch_and_queued_prompt() {
    for control in ["abort", "shutdown"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let launch = root.path().join("launch");
        let target = root.path().join("target");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(launch.join(".pi")).unwrap();
        std::fs::create_dir_all(target.join(".pi")).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(home.join("models.json"), json!({"providers":{"ollama":{"baseUrl":base,"models":[{"id":"alpha","reasoning":false}]}}}).to_string()).unwrap();
        std::fs::write(
            launch.join(".pi/settings.json"),
            json!({"defaultProvider":"ollama","defaultModel":"alpha"}).to_string(),
        )
        .unwrap();
        std::fs::write(
            target.join(".pi/settings.json"),
            json!({"enabledModels":["ollama/dynamic"]}).to_string(),
        )
        .unwrap();
        let path = root.path().join("target.jsonl");
        Session::open(&path)
            .unwrap()
            .set_working_directory(&target)
            .unwrap();
        let (accepted, ready) = std::sync::mpsc::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, _) = accept_proxy_request(listener);
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
            }
            accepted.send(()).unwrap();
            let _ = gate.recv_timeout(Duration::from_secs(10));
            let body = br#"{"data":[{"id":"dynamic"}]}"#;
            let _ = write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(body);
        });
        let watch_usage = cfg!(unix) && control == "shutdown";
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        #[cfg(unix)]
        if watch_usage {
            command
                .arg("--extension")
                .arg(write_selection_usage_extension(root.path()));
        }
        let mut child = command
            .env("PI_RS_HOME", &home)
            .arg("--workspace")
            .arg(&launch)
            .arg("--session")
            .arg(root.path().join("launch.jsonl"))
            .args(["--mode", "rpc", "--offline", "--no-mcp", "--approve"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(child.stdout.take().unwrap())
                .lines()
                .map_while(Result::ok)
            {
                if send
                    .send(serde_json::from_str::<Value>(&line).unwrap())
                    .is_err()
                {
                    break;
                }
            }
            child.wait_with_output().unwrap()
        });
        writeln!(
            input,
            "{}",
            json!({"id":"switch","type":"switch_session","sessionPath":path})
        )
        .unwrap();
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        writeln!(
            input,
            "{}",
            json!({"id":"prompt","type":"prompt","message":"must not run"})
        )
        .unwrap();
        writeln!(input, "{}", json!({"id":"control","type":control})).unwrap();
        let mut replies = Vec::new();
        let mut shutdown_entries = 0;
        while replies.len() < 3 {
            let event = receive
                .recv_timeout(Duration::from_secs(3))
                .expect("control blocked by discovery");
            if event["type"] == "entry_appended"
                && event["entry"]["type"] == "usage"
                && event["entry"]["note"] == "session_shutdown"
            {
                shutdown_entries += 1;
            }
            if event.get("id").is_some() {
                replies.push(event);
            }
        }
        assert_eq!(
            shutdown_entries,
            usize::from(watch_usage),
            "forward usage before acknowledging a shutdown that cancels a switch"
        );
        assert_eq!(replies[0]["id"], "switch");
        assert_eq!(replies[0]["data"]["cancelled"], true);
        assert_eq!(replies[1]["id"], "prompt");
        assert_eq!(replies[1]["success"], false);
        assert_eq!(replies[2]["id"], "control");
        assert_eq!(replies[2]["success"], true);
        if control == "abort" {
            writeln!(input, "{}", json!({"id":"state","type":"get_state"})).unwrap();
            let state = receive.recv_timeout(Duration::from_secs(3)).unwrap();
            assert_eq!(state["id"], "state");
            assert_eq!(state["data"]["model"]["id"], "alpha");
            writeln!(input, "{}", json!({"type":"shutdown"})).unwrap();
        }
        drop(input);
        let _ = release.send(());
        let output = reader.join().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        server.join().unwrap();
    }
}

#[test]
fn rpc_new_session_recreates_cli_and_workspace_defaults() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let launch = root.path().join("launch");
    let target = root.path().join("target");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(home.join("models.json"), json!({"providers":{"ollama":{"baseUrl":"https://example.invalid/v1", "models":[{"id":"alpha","reasoning":true},{"id":"beta","reasoning":true}]}}}).to_string()).unwrap();
    for (workspace, model, thinking) in [(&launch, "alpha", "low"), (&target, "beta", "high")] {
        std::fs::create_dir_all(workspace.join(".pi")).unwrap();
        std::fs::write(workspace.join(".pi/settings.json"), json!({"defaultProvider":"ollama","defaultModel":model,"defaultThinkingLevel":thinking,"enabledModels":[format!("ollama/{model}:{thinking}")]}).to_string()).unwrap();
    }
    let target_session = root.path().join("target.jsonl");
    let mut session = Session::open(&target_session).unwrap();
    session.set_working_directory(&target).unwrap();
    drop(session);
    for explicit in [true, false] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .env("PI_RS_HOME", &home)
            .arg("--workspace")
            .arg(&launch)
            .arg("--session")
            .arg(root.path().join(if explicit {
                "explicit.jsonl"
            } else {
                "workspace.jsonl"
            }))
            .args(["--mode", "rpc", "--offline", "--no-mcp", "--approve"]);
        if explicit {
            command.args(["--model", "alpha", "--thinking", "low"]);
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut requests = Vec::new();
        if !explicit {
            requests
                .push(json!({"id":"switch","type":"switch_session","sessionPath":target_session}));
        }
        requests.push(json!({"id":"model","type":"set_model","provider":"ollama","modelId":if explicit { "beta" } else { "alpha" }}));
        requests.push(json!({"id":"thinking","type":"set_thinking_level","level":if explicit { "high" } else { "low" }}));
        requests.push(json!({"id":"new","type":"new_session"}));
        requests.push(json!({"id":"state","type":"get_state"}));
        child
            .stdin
            .take()
            .unwrap()
            .write_all(
                requests
                    .iter()
                    .map(|request| format!("{request}\n"))
                    .collect::<String>()
                    .as_bytes(),
            )
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let responses: Vec<Value> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for id in if explicit {
            vec!["model", "thinking", "new"]
        } else {
            vec!["switch", "model", "thinking", "new"]
        } {
            let response = responses.iter().find(|value| value["id"] == id).unwrap();
            assert_eq!(response["success"], true, "{response}");
        }
        let state = responses
            .iter()
            .find(|value| value["id"] == "state")
            .unwrap();
        assert_eq!(
            state["data"]["model"]["id"],
            if explicit { "alpha" } else { "beta" },
            "{state}"
        );
        assert_eq!(
            state["data"]["thinkingLevel"],
            if explicit { "low" } else { "high" },
            "{state}"
        );
    }
}

#[test]
fn scoped_thinking_applies_to_new_sessions_and_resumes_restore_branch_thinking() {
    let directory = tempfile::tempdir().unwrap();
    let home = directory.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("settings.json"),
        json!({
            "defaultProvider":"ollama", "defaultModel":"alpha",
            "defaultThinkingLevel":"medium",
            "enabledModels":["ollama/alpha:high", "ollama/beta:high"]
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        home.join("models.json"),
        json!({"providers":{"ollama":{
            "baseUrl":"https://example.invalid/v1", "models":[
                {"id":"alpha", "reasoning":true}, {"id":"beta", "reasoning":true},
                {"id":"gamma", "reasoning":true}
            ]
        }}})
        .to_string(),
    )
    .unwrap();
    for (index, arguments, saved_model, has_message, expected_model, expected_thinking) in [
        (0, vec![], "alpha", false, "alpha", "high"),
        (
            1,
            vec!["--model", "alpha"],
            "alpha",
            false,
            "alpha",
            "medium",
        ),
        (2, vec!["--model", "beta"], "alpha", false, "beta", "medium"),
        (4, vec![], "gamma", false, "alpha", "high"),
        (
            3,
            vec!["--model", "beta", "--thinking", "minimal"],
            "alpha",
            false,
            "beta",
            "minimal",
        ),
        (5, vec![], "alpha", true, "alpha", "low"),
        (6, vec!["--model", "alpha"], "alpha", true, "alpha", "low"),
        (7, vec!["--model", "beta"], "alpha", true, "beta", "low"),
        (
            8,
            vec!["--model", "beta", "--thinking", "minimal"],
            "alpha",
            true,
            "beta",
            "minimal",
        ),
        (9, vec![], "gamma", true, "gamma", "low"),
        (
            10,
            vec!["--provider", "ollama", "--model", "beta"],
            "alpha",
            true,
            "beta",
            "low",
        ),
    ] {
        let path = directory.path().join(format!("session-{index}.jsonl"));
        let mut session = Session::open(&path).unwrap();
        session
            .select_provider_model(None, saved_model, Some("low"))
            .unwrap();
        if has_message {
            session
                .append_user_with_images("existing conversation".into(), Vec::new(), None)
                .unwrap();
        }
        drop(session);
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", &home)
            .args(["--session"])
            .arg(&path)
            .args(["--workspace"])
            .arg(directory.path())
            .args(["--mode", "rpc", "--offline", "--no-mcp", "--no-trust"])
            .args(arguments)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"stop\",\"type\":\"shutdown\"}\n").unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let state: Value =
            serde_json::from_slice(output.stdout.split(|byte| *byte == b'\n').next().unwrap())
                .unwrap();
        assert_eq!(state["data"]["model"]["id"], expected_model, "{state}");
        assert_eq!(state["data"]["thinkingLevel"], expected_thinking, "{state}");
    }
}

#[test]
fn native_model_prompt_preserves_builtin_appends_on_empty_import() {
    use sha2::{Digest, Sha256};

    const PROJECT_GUIDANCE: &str = "Project guidance.";

    for supports_updates in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::write(root.join("AGENTS.md"), PROJECT_GUIDANCE).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(root.join("models.json"), json!({"providers":{"fixture-provider":{
            "api":"openai-completions", "baseUrl":endpoint, "apiKey":"fixture",
            "models":[{"id":"fixture-model","compat":{"supportsMidConvoSystemMessages":supports_updates}}]
        }}}).to_string()).unwrap();
        // This checks the connected server's guidance on the first request.
        // Only direct tools wait for discovery before that request is built.
        std::fs::write(
            root.join("mcp.json"),
            json!({"mcpServers":{"fixture":{
                "command": if cfg!(windows) { "python" } else { "python3" },
                "args": [
                    concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/mcp_protocol_parity.py"),
                    "--stdio", "legacy", root.join("mcp-trace").to_str().unwrap()
                ],
                "exposure":"direct",
                "description":"MCP guidance."
            }}})
            .to_string(),
        )
        .unwrap();
        let source = root.join("source.jsonl");
        std::fs::write(&source, format!("{}\n{}\n",
            json!({"type":"session","version":3}),
            json!({"type":"message","id":"base","parentId":null,"message":{
                "role":"system","content":"",
                "toolsAdded":[{"name":"read","description":"Read a file","parameters":{"type":"object"}}]
            }})
        )).unwrap();
        let command = || {
            let mut command = Command::new(env!("CARGO_BIN_EXE_pi-rs"));
            command
                .current_dir(root)
                .env("PI_RS_HOME", root)
                .arg("--session")
                .arg(root.join("native.jsonl"))
                .args(["--offline", "--no-trust", "--no-tools"]);
            command
        };
        let imported = command().arg("import").arg(&source).output().unwrap();
        assert!(
            imported.status.success(),
            "{}",
            String::from_utf8_lossy(&imported.stderr)
        );

        let server = std::thread::spawn(move || {
            handle_proxy_requests(listener, |mut socket, mut reader, first| {
                assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
                let mut headers = String::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    headers.push_str(&line);
                }
                let length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().unwrap())
                    })
                    .unwrap();
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let events = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}",
                    events.len()
                ).unwrap();
                Some(serde_json::from_slice::<Value>(&body).unwrap())
            })
        });
        let output = command()
            .args([
                "--provider",
                "fixture-provider",
                "--model",
                "fixture-model",
                "--project",
                ".",
                "--instruction",
                "CLI guidance.",
                "--print",
                "Continue",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let body = server.join().unwrap();
        let systems = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["role"] == "system")
            .map(|message| message["content"].as_str().unwrap())
            .collect::<Vec<_>>();
        let model = "<model>\nYou are powered by the model fixture-model (provider: fixture-provider).\n</model>";
        let hash = Sha256::digest(PROJECT_GUIDANCE);
        let guidance = format!(
            "\n\n# Project resource: AGENTS.md (sha256:{hash:x})\n{PROJECT_GUIDANCE}\n\nCLI guidance.\n\nMCP server fixture: MCP guidance."
        );
        if supports_updates {
            assert_eq!(
                systems,
                [
                    guidance,
                    format!("Updated system prompt section \"model\":\n\n{model}")
                ]
            );
        } else {
            assert_eq!(systems, [format!("{model}{guidance}")]);
        }
    }
}

#[test]
fn native_model_prompt_replays_imported_updates_on_the_selected_provider() {
    for (api, input, path, events) in [
        (
            "openai-responses",
            "input",
            "/v1/responses",
            "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n",
        ),
        (
            "openai-completions",
            "messages",
            "/v1/chat/completions",
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
        ),
        (
            "anthropic-messages",
            "messages",
            "/v1/messages",
            "data: {\"type\":\"message_start\",\"message\":{\"usage\":{}}}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{}}\n\ndata: {\"type\":\"message_stop\"}\n\n",
        ),
    ] {
        for supports_updates in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
            let profile = json!({"providers":{"fixture-provider":{
                "api":api,"baseUrl":endpoint,"apiKey":"fixture",
                "models":[{"id":"fixture-model","input":["text"],"contextWindow":65536,
                    "maxTokens":4096,"compat":{"supportsMidConvoSystemMessages":supports_updates}}]
            }}});
            std::fs::write(root.join("models.json"), profile.to_string()).unwrap();
            let source = root.join("source.jsonl");
            let previous_model = "<model>\nYou are powered by the model imported-model.\n</model>";
            let entries = [
                json!({"type":"session","version":3}),
                json!({"type":"message","id":"base","parentId":null,"message":{
                    "role":"system","content":"Original","sections":{"keep":"Keep","state":"Old state","model":previous_model}
                }}),
                json!({"type":"message","id":"before","parentId":"base","message":{
                    "role":"user","content":"Before update"
                }}),
                json!({"type":"message","id":"update","parentId":"before","message":{
                    "role":"system","content":"Additional","sections":{"state":"New state","keep":null}
                }}),
                json!({"type":"message","id":"after","parentId":"update","message":{
                    "role":"user","content":"After update"
                }}),
            ];
            let journal: String = entries.iter().map(|entry| format!("{entry}\n")).collect();
            std::fs::write(&source, &journal).unwrap();
            let native = root.join("native.jsonl");
            let command = || {
                let mut command = Command::new(env!("CARGO_BIN_EXE_pi-rs"));
                command
                    .current_dir(root)
                    .env("PI_RS_HOME", root)
                    .arg("--session")
                    .arg(&native)
                    .args(["--offline", "--no-trust", "--no-mcp", "--no-tools"]);
                command
            };
            let imported = command().arg("import").arg(&source).output().unwrap();
            assert!(
                imported.status.success(),
                "{}",
                String::from_utf8_lossy(&imported.stderr)
            );
            let check_reopen = api == "openai-completions" && supports_updates;
            let server = std::thread::spawn(move || {
                let mut received = Vec::new();
                let request_count = if check_reopen { 2 } else { 1 };
                for _ in 0..request_count {
                    let (mut socket, mut reader, first) =
                        accept_proxy_request(listener.try_clone().unwrap());
                    assert!(first.starts_with(&format!("POST {path} ")), "{first}");
                    let mut length = None;
                    loop {
                        let mut line = String::new();
                        reader.read_line(&mut line).unwrap();
                        if line == "\r\n" || line.is_empty() {
                            break;
                        }
                        if let Some(value) =
                            line.to_ascii_lowercase().strip_prefix("content-length:")
                        {
                            length = Some(value.trim().parse::<usize>().unwrap());
                        }
                    }
                    let mut body = vec![0; length.unwrap()];
                    reader.read_exact(&mut body).unwrap();
                    write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}",
                    events.len()
                ).unwrap();
                    received.push(serde_json::from_slice::<Value>(&body).unwrap());
                }
                received
            });
            let run = |prompt, extra: &[&str]| {
                let output = command()
                    .args(["--provider", "fixture-provider", "--model", "fixture-model"])
                    .args(extra)
                    .args(["--print", prompt])
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{api}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            };
            run("Continue", &["--instruction", "First request only."]);
            if check_reopen {
                run("After reopening", &[]);
            }
            let received = server.join().unwrap();
            let body = &received[0];
            let messages = body[input].as_array().unwrap();
            let roles: Vec<_> = messages
                .iter()
                .map(|message| message["role"].as_str().unwrap())
                .collect();
            let update = "Additional\n\nUpdated system prompt section \"state\":\n\nNew state\n\nRemoved system prompt section \"keep\".";
            let model = "<model>\nYou are powered by the model fixture-model (provider: fixture-provider).\n</model>";
            let model_update = format!("Updated system prompt section \"model\":\n\n{model}");
            let leading = format!("Original\n\nKeep\n\nOld state\n\n{previous_model}");
            let with_instruction = format!("{leading}\n\nFirst request only.");
            let collapsed =
                format!("Original\n\nAdditional\n\nNew state\n\n{model}\n\nFirst request only.");
            if api == "anthropic-messages" && supports_updates {
                assert_eq!(roles, ["user", "system", "system"], "{body}");
                assert_eq!(body["system"][0]["text"], with_instruction);
                assert_eq!(messages[1]["content"][0]["text"], update);
                assert_eq!(messages[2]["content"][0]["text"], model_update);
            } else if api == "anthropic-messages" {
                assert_eq!(roles, ["user"], "{body}");
                assert_eq!(body["system"][0]["text"], collapsed);
            } else if supports_updates {
                assert_eq!(
                    roles,
                    ["system", "user", "system", "user", "user", "system"],
                    "{api}"
                );
                assert_eq!(messages[0]["content"], with_instruction);
                assert_eq!(messages[2]["content"], update);
                assert_eq!(messages[5]["content"], model_update);
            } else {
                assert_eq!(roles, ["system", "user", "user", "user"], "{api}");
                assert_eq!(messages[0]["content"], collapsed);
            }
            if check_reopen {
                let messages = received[1][input].as_array().unwrap();
                let roles: Vec<_> = messages
                    .iter()
                    .map(|message| message["role"].as_str().unwrap())
                    .collect();
                assert_eq!(
                    roles,
                    [
                        "system",
                        "user",
                        "system",
                        "user",
                        "user",
                        "system",
                        "assistant",
                        "user"
                    ]
                );
                assert_eq!(messages[0]["content"], leading);
                assert_eq!(messages[2]["content"], update);
                assert_eq!(messages[4]["content"], "Continue");
                assert_eq!(messages[5]["content"], model_update);
                assert_eq!(messages[6]["content"], "fixture answer");
                assert_eq!(messages[7]["content"], "After reopening");
            }
            assert_eq!(std::fs::read_to_string(&source).unwrap(), journal);
        }
    }
}

#[test]
fn rpc_worker_preserves_imported_selection_and_cli_provenance() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("settings.json"),
        json!({"defaultProvider":"ollama","defaultModel":"physical"}).to_string(),
    )
    .unwrap();
    std::fs::write(home.join("models.json"), json!({"providers":{"ollama":{"baseUrl":"https://example.invalid/v1","models":[{"id":"physical","reasoning":true}]}}}).to_string()).unwrap();
    let source = root.path().join("pi.jsonl");
    let entries = [
        json!({"type":"session","version":3}),
        json!({"type":"model_change","id":"change","parentId":null,"provider":"router","modelId":"virtual"}),
        json!({"type":"message","id":"user","parentId":"change","message":{"role":"user","content":"question"}}),
        json!({"type":"message","id":"assistant","parentId":"user","message":{"role":"assistant","provider":"ollama","model":"physical","content":[]}}),
    ];
    std::fs::write(
        &source,
        entries
            .iter()
            .map(|entry| format!("{entry}\n"))
            .collect::<String>(),
    )
    .unwrap();
    for (label, flags, expected) in [
        ("implicit", vec![], vec!["virtual"]),
        ("thinking", vec!["--thinking", "high"], vec!["virtual"]),
        (
            "model",
            vec!["--model", "physical"],
            vec!["virtual", "physical"],
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(home.join("models.json"), json!({"providers":{"ollama":{"baseUrl":base,"models":[{"id":"physical","reasoning":true}]}}}).to_string()).unwrap();
        let server = std::thread::spawn(move || {
            loop {
                let (mut socket, mut reader, first) =
                    accept_proxy_request(listener.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                }
                if !first.starts_with("POST /v1/chat/completions ") {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    continue;
                }
                let events = concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                );
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
                break;
            }
        });
        let native = root.path().join(format!("{label}.jsonl"));
        let imported = Command::new(env!("CARGO_BIN_EXE_pi-rs"))
            .env("PI_RS_HOME", &home)
            .arg("--session")
            .arg(&native)
            .arg("--workspace")
            .arg(root.path())
            .args(["--offline", "--no-mcp", "--no-trust", "import"])
            .arg(&source)
            .output()
            .unwrap();
        assert!(
            imported.status.success(),
            "{}",
            String::from_utf8_lossy(&imported.stderr)
        );
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", &home)
            .arg("--session")
            .arg(&native)
            .arg("--workspace")
            .arg(root.path())
            .args(["--mode", "rpc", "--offline", "--no-mcp", "--no-trust"])
            .args(flags)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(child.stdout.take().unwrap())
                .lines()
                .map_while(Result::ok)
            {
                if send
                    .send(serde_json::from_str::<Value>(&line).unwrap())
                    .is_err()
                {
                    break;
                }
            }
            child.wait_with_output().unwrap()
        });
        writeln!(
            input,
            "{}",
            json!({"id":"prompt","type":"prompt","message":"continue"})
        )
        .unwrap();
        loop {
            let event = receive.recv_timeout(Duration::from_secs(15)).unwrap();
            if event["type"] == "agent_settled" {
                assert_eq!(event["aborted"], false, "{event}");
                break;
            }
        }
        writeln!(input, "{}", json!({"id":"entries","type":"get_entries"})).unwrap();
        let projected = loop {
            let event = receive.recv_timeout(Duration::from_secs(15)).unwrap();
            if event["type"] == "response" && event["id"] == "entries" {
                break event;
            }
        };
        let changes: Vec<_> = projected["data"]["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["type"] == "model_change")
            .filter_map(|entry| entry["modelId"].as_str())
            .collect();
        assert_eq!(changes, expected, "{label}: {projected}");
        if label == "thinking" {
            assert!(
                projected["data"]["entries"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|entry| entry["type"] == "thinking_level_change"
                        && entry["thinkingLevel"] == "high"),
                "{projected}"
            );
        }
        writeln!(input, "{}", json!({"type":"shutdown"})).unwrap();
        drop(input);
        let output = reader.join().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        server.join().unwrap();
    }
}

#[test]
fn omitted_user_with_empty_failed_assistant_is_a_resumed_session() {
    let directory = tempfile::tempdir().unwrap();
    let home = directory.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(home.join("settings.json"), json!({"defaultProvider":"ollama", "defaultModel":"alpha", "enabledModels":["ollama/alpha:high"]}).to_string()).unwrap();
    std::fs::write(home.join("models.json"), json!({"providers":{"ollama":{"baseUrl":"https://example.invalid/v1", "models":[{"id":"alpha", "reasoning":true}]}}}).to_string()).unwrap();
    for (index, reason, omit_assistant, expected) in [
        (0, "error", false, "low"),
        (1, "aborted", false, "low"),
        (2, "error", true, "high"),
    ] {
        let source = directory.path().join(format!("source-{index}.jsonl"));
        let native = directory.path().join(format!("native-{index}.jsonl"));
        let mut entries = vec![
            json!({"type":"session","version":3}),
            json!({"type":"model_change","id":"m","parentId":null,"provider":"ollama","modelId":"alpha"}),
            json!({"type":"thinking_level_change","id":"t","parentId":"m","thinkingLevel":"low"}),
            json!({"type":"message","id":"u","parentId":"t","message":{"role":"user","content":"question"}}),
            json!({"type":"message","id":"a","parentId":"u","message":{"role":"assistant","provider":"ollama","model":"alpha","stopReason":reason,"content":[]}}),
            json!({"type":"context_edit","id":"eu","parentId":"a","targetId":"u","replacement":null}),
        ];
        if omit_assistant {
            entries.push(json!({"type":"context_edit","id":"ea","parentId":"eu","targetId":"a","replacement":null}));
        }
        std::fs::write(
            &source,
            entries
                .iter()
                .map(|entry| format!("{entry}\n"))
                .collect::<String>(),
        )
        .unwrap();
        let imported = Command::new(env!("CARGO_BIN_EXE_pi-rs"))
            .env("PI_RS_HOME", &home)
            .arg("--session")
            .arg(&native)
            .arg("--workspace")
            .arg(directory.path())
            .args(["--offline", "--no-mcp", "--no-trust", "import"])
            .arg(&source)
            .output()
            .unwrap();
        assert!(
            imported.status.success(),
            "{}",
            String::from_utf8_lossy(&imported.stderr)
        );
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", &home)
            .arg("--session")
            .arg(&native)
            .arg("--workspace")
            .arg(directory.path())
            .args(["--mode", "rpc", "--offline", "--no-mcp", "--no-trust"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"stop\",\"type\":\"shutdown\"}\n").unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let state: Value =
            serde_json::from_slice(output.stdout.split(|byte| *byte == b'\n').next().unwrap())
                .unwrap();
        assert_eq!(state["data"]["thinkingLevel"], expected, "{state}");
    }
}

#[test]
fn invalid_thinking_levels_warn_and_keep_the_last_valid_selection() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("settings.json"),
        r#"{"defaultThinkingLevel":"medium"}"#,
    )
    .unwrap();
    for (arguments, expected, warnings) in [
        (vec!["--thinking", "invalid"], "medium", 1),
        (vec!["--thinking", "--invalid"], "medium", 1),
        (vec!["--thinking", "low", "--thinking", "invalid"], "low", 1),
        (
            vec!["--thinking", "invalid", "--thinking", "high"],
            "high",
            1,
        ),
        (vec!["--thinking", "low", "--thinking", "high"], "high", 0),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .env("PI_RS_HOME", directory.path())
            .args([
                "--mode",
                "rpc",
                "--no-session",
                "--no-mcp",
                "--offline",
                "--model",
                "test-thinking-fixture",
            ])
            .args(arguments)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().unwrap();
        child.stdin.take().unwrap().write_all(
            b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"stop\",\"type\":\"shutdown\"}\n",
        ).unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let response: Value =
            serde_json::from_slice(output.stdout.split(|byte| *byte == b'\n').next().unwrap())
                .unwrap();
        assert_eq!(response["data"]["thinkingLevel"], expected);
        assert_eq!(
            String::from_utf8_lossy(&output.stderr)
                .matches("Warning: Invalid thinking level")
                .count(),
            warnings
        );
    }
}

#[test]
fn native_notes_extension_is_saved_and_restored() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    for (command, text) in [("set", "Review parser"), ("append", "Test Unicode")] {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .arg("--session")
            .arg(&path)
            .args(["--extension", "notes", "extension", "notes", command, text])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let session = Session::open(path).unwrap();
    assert_eq!(
        session.extension_states()["notes"].data["text"],
        "Review parser\nTest Unicode"
    );
}

#[test]
fn cli_prompt_template_preserves_argument_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let template = root.path().join("audit.md");
    std::fs::write(&template, "$1|$2|$3|$4|$5|${6:-fallback}").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = std::thread::spawn(move || {
        loop {
            let (mut socket, mut reader, first) =
                accept_proxy_request(listener.try_clone().unwrap());
            let mut size = None;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.is_empty() || line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    size = Some(value.trim().parse().unwrap());
                }
            }
            if first.starts_with("GET /api/ps ") {
                write!(
                    socket,
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                continue;
            }
            assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
            let mut body = vec![0; size.unwrap()];
            reader.read_exact(&mut body).unwrap();
            let request: Value = serde_json::from_slice(&body).unwrap();
            let events = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
            return request;
        }
    });

    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command.env_clear();
    for name in ["PATH", "SystemRoot", "TEMP", "TMP"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let output = command
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--offline",
            "--no-session",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--provider",
            "ollama",
            "--model",
            "fixture",
            "--endpoint",
            &endpoint,
            "--prompt-template",
        ])
        .arg(&template)
        .args([
            "--print",
            "/audit doesn't  \"say \\\"hi\\\"\"\u{a0}日本語 \"open tail",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "fixture answer\n"
    );
    let request = server.join().unwrap();
    let message = request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "user")
        .unwrap();
    assert_eq!(
        message["content"],
        "doesn't|say \"hi\"|日本語|\"open|tail|fallback"
    );
}

#[test]
fn print_and_json_modes_accept_positional_prompts() {
    let (endpoint, server) = model_fixture();
    for mode in ["--print", "--mode"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command.args(["--no-session", "--endpoint", &endpoint, mode]);
        if mode == "--mode" {
            command.arg("json");
        }
        let output = command.arg("same input").output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        if mode == "--print" {
            assert_eq!(stdout, "fixture answer\n");
        } else {
            let records: Vec<Value> = stdout
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(records[0]["type"], "session");
            assert_eq!(records[0]["version"], 3);
            let mut saw_final_usage = false;
            for update in records
                .iter()
                .filter(|event| event["type"] == "message_update")
            {
                let usage = &update["usage"];
                assert!(usage.is_object(), "{update:?}");
                assert!(update.get("message").is_none(), "{update:?}");
                assert!(
                    update["assistantMessageEvent"].get("partial").is_none(),
                    "{update:?}"
                );
                if update["assistantMessageEvent"]["type"] == "text_end" {
                    assert_eq!(usage["input"], 12);
                    assert_eq!(usage["output"], 2);
                    assert_eq!(usage["cacheRead"], 7);
                    assert_eq!(usage["totalTokens"], 21);
                    saw_final_usage = true;
                }
            }
            assert!(saw_final_usage);
            let updates: Vec<_> = records
                .iter()
                .filter_map(|event| event.get("assistantMessageEvent"))
                .filter(|update| {
                    matches!(
                        update["type"].as_str(),
                        Some("thinking_delta" | "text_delta")
                    )
                })
                .collect();
            assert_eq!(updates.len(), 2);
            assert_eq!(updates[0]["type"], "thinking_delta");
            assert_eq!(updates[1]["type"], "text_delta");
            assert_eq!(updates[1]["delta"], "fixture answer");
            let final_message = records
                .iter()
                .find(|event| {
                    event["type"] == "message_end" && event["message"]["role"] == "assistant"
                })
                .unwrap();
            assert_eq!(
                final_message["message"]["content"][1]["text"],
                "fixture answer"
            );
            assert!(
                records
                    .iter()
                    .any(|event| event["type"] == "agent_end" && event["success"] == true)
            );
            assert!(!records.iter().any(|record| record["type"] == "answer"));
        }
    }
    server.join().unwrap();
}

#[test]
fn explicit_text_mode_prints_when_redirected() {
    let root = tempfile::tempdir().unwrap();
    let (endpoint, server) = model_fixture();
    for print in [false, true] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-session",
                "--endpoint",
                &endpoint,
                "--mode",
                "text",
            ]);
        if print {
            command.arg("--print");
        }
        let output = command.arg("same input").output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stdout, b"fixture answer\n");
    }
    server.join().unwrap();
}

#[test]
fn trace_and_native_run_preserve_json_message_update_snapshots() {
    let root = tempfile::tempdir().unwrap();
    let (endpoint, server) = model_fixture();
    for mode in ["--trace", "run"] {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--endpoint",
                &endpoint,
                "--mode",
                "json",
                mode,
                "same input",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let events: Vec<Value> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let end = events
            .iter()
            .find(|event| {
                event["type"] == "message_update"
                    && event["assistantMessageEvent"]["type"] == "text_end"
            })
            .unwrap();
        assert_eq!(end["usage"]["totalTokens"], 21);
        assert_eq!(end["message"]["usage"], end["usage"]);
        assert_eq!(end["assistantMessageEvent"]["partial"], end["message"]);
    }
    server.join().unwrap();
}

#[test]
fn json_print_mode_emits_only_agent_events_for_multiple_prompts() {
    let root = tempfile::tempdir().unwrap();
    let (endpoint, server) = model_fixture();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--endpoint",
            &endpoint,
            "--mode",
            "json",
            "same input",
            "second",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let events: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events[0]["type"], "session");
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "agent_end")
            .count(),
        2
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "agent_settled")
            .count(),
        2
    );
    assert!(!events.iter().any(|event| event["type"] == "answer"));
    server.join().unwrap();
}

#[test]
fn continue_reopens_the_latest_saved_session() {
    let directory = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", directory.path())
        .args([
            "--extension",
            "notes",
            "extension",
            "notes",
            "set",
            "remember this",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", directory.path())
        .args(["--continue", "--trace", "inspect"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8(output.stdout)
            .unwrap()
            .contains("remember this")
    );
}

fn model_fixture() -> (String, std::thread::JoinHandle<()>) {
    model_fixture_with_effort(None)
}

fn model_fixture_with_effort(
    effort: Option<&'static str>,
) -> (String, std::thread::JoinHandle<()>) {
    model_fixture_with_finish(effort, "stop")
}

fn model_fixture_with_finish(
    effort: Option<&'static str>,
    finish: &'static str,
) -> (String, std::thread::JoinHandle<()>) {
    model_fixture_with_config(effort, finish, None)
}

fn model_fixture_with_config(
    effort: Option<&'static str>,
    finish: &'static str,
    expected_token: Option<&'static str>,
) -> (String, std::thread::JoinHandle<()>) {
    model_fixture_with_gate(effort, finish, expected_token, None)
}

#[test]
fn mixed_azure_decision_profile_lists_only_routed_chat_models() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"azure":{
            "api":"pi-decision","baseUrl":"http://127.0.0.1:1/v1","apiKey":"fixture-decision-key",
            "models":[
                {"id":"judge","type":"classifier"},
                {"id":"chat-fixture","name":"Fixture Chat","type":"chat","api":"azure-openai-responses","baseUrl":"http://127.0.0.1:2"}
            ]
        }}}).to_string(),
    )
    .unwrap();
    let listed = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .env_remove("AZURE_OPENAI_BASE_URL")
        .env_remove("AZURE_OPENAI_RESOURCE_NAME")
        .env_remove("AZURE_OPENAI_API_KEY")
        .env_remove("PI_RS_MODEL_TOKEN")
        .args([
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--no-session",
            "--provider",
            "azure",
            "--mode",
            "json",
            "--list-models",
        ])
        .output()
        .unwrap();
    assert!(listed.status.success(), "{listed:?}");
    let rows: Vec<Value> = String::from_utf8_lossy(&listed.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["provider"], "azure");
    assert_eq!(rows[0]["model"], "chat-fixture");
    assert_eq!(rows[0]["name"], "Fixture Chat");
}

#[test]
fn mixed_decision_profile_lists_and_runs_model_scoped_chat() {
    let root = tempfile::tempdir().unwrap();
    let (chat_endpoint, server) = model_fixture_with_config(None, "stop", Some("fixture-chat-key"));
    let chat_base = chat_endpoint.strip_suffix("/chat/completions").unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"mixed-fixture":{
            "api":"pi-decision","baseUrl":"http://127.0.0.1:1/v1","apiKey":"fixture-decision-key",
            "models":[
                {"id":"judge","type":"classifier"},
                {"id":"chat-fixture","name":"Fixture Chat","type":"chat","api":"openai-completions","baseUrl":chat_base}
            ]
        }}}).to_string(),
    ).unwrap();
    let run = |extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env_remove("PI_RS_MODEL_TOKEN")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-tools",
                "--no-session",
                "--provider",
                "mixed-fixture",
            ])
            .args(extra)
            .output()
            .unwrap()
    };
    let listed = run(&["--mode", "json", "--list-models"]);
    assert!(listed.status.success(), "{listed:?}");
    let rows: Vec<Value> = String::from_utf8_lossy(&listed.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["provider"], "mixed-fixture");
    assert_eq!(rows[0]["model"], "chat-fixture");
    assert_eq!(rows[0]["name"], "Fixture Chat");

    for selection in ["--model", "--models"] {
        let prompted = run(&[
            selection,
            "chat-fixture",
            "--api-key",
            "fixture-chat-key",
            "--print",
            "same input",
        ]);
        assert!(prompted.status.success(), "{prompted:?}");
        assert_eq!(prompted.stdout, b"fixture answer\n");
    }
    server.join().unwrap();
}

fn model_fixture_with_gate(
    effort: Option<&'static str>,
    finish: &'static str,
    expected_token: Option<&'static str>,
    release_first: Option<std::sync::mpsc::Receiver<()>>,
) -> (String, std::thread::JoinHandle<()>) {
    model_fixture_with_gate_timeout(
        effort,
        finish,
        expected_token,
        release_first,
        Duration::from_secs(15),
        None,
    )
}

fn model_fixture_with_gate_timeout(
    effort: Option<&'static str>,
    finish: &'static str,
    expected_token: Option<&'static str>,
    mut release_first: Option<std::sync::mpsc::Receiver<()>>,
    gate_timeout: Duration,
    stop: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
) -> (String, std::thread::JoinHandle<()>) {
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        server.local_addr().unwrap()
    );
    server.set_nonblocking(true).unwrap();
    let handle = std::thread::spawn(move || {
        let mut completed = 0;
        let deadline = Instant::now() + Duration::from_secs(180);
        while completed < 2 {
            if stop
                .as_ref()
                .is_some_and(|stop| stop.load(std::sync::atomic::Ordering::Relaxed))
            {
                return;
            }
            let (mut socket, _) = match server.accept() {
                Ok(connection) => connection,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        Instant::now() < deadline,
                        "received {completed} of 2 model requests"
                    );
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                }
                Err(error) => panic!("model fixture accept failed: {error}"),
            };
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(&socket);
            let mut content_length = 0;
            let mut authorization = None;
            let mut metadata_request = false;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.is_empty() || line == "\r\n" {
                    break;
                }
                metadata_request |= line.starts_with("GET /api/ps ");
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    content_length = value.trim().parse().unwrap();
                }
                if line.to_ascii_lowercase().starts_with("authorization:") {
                    authorization = Some(line.split_once(':').unwrap().1.trim().to_owned());
                }
            }
            if let Some(token) = expected_token {
                assert_eq!(authorization, Some(format!("Bearer {token}")));
            }
            if metadata_request {
                write!(
                    socket,
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                continue;
            }
            completed += 1;
            let mut body = vec![0; content_length];
            reader.read_exact(&mut body).unwrap();
            let request: Value = serde_json::from_slice(&body).unwrap();
            if let Some(effort) = effort {
                assert_eq!(request["reasoning_effort"], effort);
            }
            assert!(
                request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|message| message["content"] == "same input")
            );
            let response = concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning\":\"private-reasoning-sentinel\"},\"finish_reason\":null}]}\n\n",
                "data: {\"id\":\"fixture-1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":null}]}\n\n",
                "data: {\"id\":\"fixture-1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":19,\"completion_tokens\":2,\"prompt_tokens_details\":{\"cached_tokens\":7}}}\n\n",
                "data: [DONE]\n\n",
            ).replace("\"finish_reason\":\"stop\"", &format!("\"finish_reason\":\"{finish}\""));
            if let Some(release) = release_first.take() {
                release
                    .recv_timeout(gate_timeout)
                    .expect("release first response");
            }
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{response}", response.len()).unwrap();
        }
    });
    (endpoint, handle)
}

#[test]
fn token_limit_preserves_partial_text_and_its_finish_reason() {
    let (endpoint, server) = model_fixture_with_finish(None, "length");
    let directory = tempfile::tempdir().unwrap();
    for index in 0..2 {
        let path = directory.path().join(format!("{index}.jsonl"));
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", directory.path().join("home"))
            .args([
                "--endpoint",
                &endpoint,
                "--print",
                "--no-tools",
                "--session",
            ])
            .arg(&path)
            .arg("same input")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            "Response was truncated: the model reached its output token limit.\n"
        );
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            "fixture answer\n"
        );
        let session = Session::open(path).unwrap();
        assert!(session.records().iter().any(|record| matches!(&record.event, pi_rs::Event::ModelFinished { metadata, .. } if metadata.finish_reason.as_deref() == Some("length"))));
    }
    server.join().unwrap();
}

#[test]
fn thinking_override_reaches_provider_and_restores_from_session() {
    let (endpoint, server) = model_fixture_with_effort(Some("none"));
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    for first in [true, false] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .env("PI_RS_HOME", directory.path().join("home"))
            .arg("--session")
            .arg(&path)
            .args(["--endpoint", &endpoint]);
        if first {
            command.args(["--thinking", "off"]);
        }
        let output = command.args(["run", "same input"]).output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert_eq!(
        Session::open(path)
            .unwrap()
            .model_selection()
            .unwrap()
            .1
            .as_deref(),
        Some("off")
    );
    server.join().unwrap();
}

#[tokio::test]
async fn cli_and_library_use_the_same_stream_and_do_not_emit_auth() {
    let (endpoint, server) = model_fixture();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session");
    let output = Command::new(env!("CARGO_BIN_EXE_pi-rs"))
        .arg("--session")
        .arg(&path)
        .arg("--workspace")
        .arg(dir.path())
        .args(["--endpoint", &endpoint, "run", "same input"])
        .env("PI_RS_MODEL_TOKEN", "private-test-token")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(!stdout.contains("private-test-token"));
    assert!(!stdout.contains("private-reasoning-sentinel"));
    assert!(
        !std::fs::read_to_string(path)
            .unwrap()
            .contains("private-test-token")
    );
    let events: Vec<Value> = stdout
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let stages: Vec<&str> = events
        .iter()
        .filter(|event| event["type"] == "model_progress")
        .filter_map(|event| event["stage"].as_str())
        .collect();
    assert_eq!(stages, ["waiting_for_model", "thinking", "generating"]);
    let answer = events
        .iter()
        .find(|event| event["type"] == "answer")
        .unwrap()["content"]
        .as_str()
        .unwrap();
    let metadata = events
        .iter()
        .find(|event| event["event"] == "model_finished")
        .unwrap();
    assert_eq!(metadata["metadata"]["cached_input_tokens"], 7);
    assert_eq!(metadata["usage"]["kind"], "measured");

    let model = Ollama::new(&endpoint, None).unwrap();
    let registry = Registry::default();
    let agent = Agent {
        model: &model,
        model_name: "qwen2.5:7b",
        registry: &registry,
        system_prompt: "fixture",
        limits: Limits::default(),
    };
    let mut session = Session::with_store(MemoryStore::default()).unwrap();
    let (_, mut inputs) = tokio::sync::mpsc::channel(1);
    let result = agent
        .run(
            &mut session,
            Some("same input".into()),
            &mut inputs,
            &CancellationToken::new(),
            &mut |_: Notification<'_>| {},
        )
        .await
        .unwrap();
    assert_eq!(answer, result);
    server.join().unwrap();
}

#[test]
fn plan_mode_changes_are_branch_local_and_can_be_discarded() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session");
    let run = |arguments: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi-rs"))
            .arg("--session")
            .arg(&path)
            .arg("--workspace")
            .arg(dir.path())
            .args(arguments)
            .output()
            .unwrap()
    };
    assert!(
        run(&["extension", "plan-mode", "start", "review before editing"])
            .status
            .success()
    );
    let active = Session::open(&path).unwrap().head();
    assert!(run(&["extension", "plan-mode", "accept"]).status.success());
    assert_eq!(
        Session::open(&path).unwrap().extension_states()["plan-mode"].data["mode"],
        "executing"
    );
    assert!(run(&["checkout", &active.to_string()]).status.success());
    assert_eq!(
        Session::open(&path).unwrap().extension_states()["plan-mode"].data["mode"],
        "planning"
    );
    assert!(run(&["extension", "plan-mode", "discard"]).status.success());
    assert_eq!(
        Session::open(&path).unwrap().extension_states()["plan-mode"].data["mode"],
        "normal"
    );
}

#[test]
fn persistent_worker_accepts_multiple_prompts_and_releases_the_journal() {
    let (endpoint, server) = model_fixture();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("persistent.jsonl");
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", directory.path().join("home"))
        .arg("--session")
        .arg(&path)
        .args(["--endpoint", &endpoint, "--trace", "serve"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else {
                break;
            };
            if let Ok(value) = serde_json::from_str::<Value>(&line) {
                let _ = sender.send(value);
            }
        }
    });
    for _ in 0..2 {
        writeln!(
            input,
            "{}",
            serde_json::json!({"type":"prompt","content":"same input"})
        )
        .unwrap();
        input.flush().unwrap();
        let mut events = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let event = receiver
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| {
                    panic!("worker did not settle: {error}; events: {events:?}")
                });
            let settled = event["type"] == "agent_settled";
            events.push(event);
            if settled {
                assert_eq!(events.last().unwrap()["success"], true, "{events:?}");
                break;
            }
        }
        assert!(
            events.iter().any(|event| event["type"] == "answer"),
            "{events:?}"
        );
        assert!(child.try_wait().unwrap().is_none());
        drop(Session::open(&path).unwrap());
    }
    writeln!(input, "{}", serde_json::json!({"type":"shutdown"})).unwrap();
    drop(input);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while child.try_wait().unwrap().is_none() {
        if std::time::Instant::now() > deadline {
            let _ = child.kill();
            panic!("persistent worker did not exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(child.wait().unwrap().success());
    reader.join().unwrap();
    server.join().unwrap();
}

#[test]
fn api_key_override_reaches_direct_and_rpc_requests_without_persistence() {
    let token = "override-test-secret";
    let (endpoint, server) = model_fixture_with_config(None, "stop", Some(token));
    let directory = tempfile::tempdir().unwrap();
    let session = directory.path().join("direct.jsonl");
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", directory.path().join("home"))
        .env("PI_RS_MODEL_TOKEN", "unused-environment-token")
        .arg("--session")
        .arg(&session)
        .args([
            "--endpoint",
            &endpoint,
            "--api-key",
            token,
            "--print",
            "same input",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stdout).contains(token));
    assert!(!String::from_utf8_lossy(&output.stderr).contains(token));
    assert!(!std::fs::read_to_string(session).unwrap().contains(token));
    let mut rpc = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", directory.path().join("home"))
        .env("PI_RS_MODEL_TOKEN", "unused-environment-token")
        .args([
            "--no-session",
            "--endpoint",
            &endpoint,
            "--api-key",
            token,
            "--mode",
            "rpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = rpc.stdin.take().unwrap();
    writeln!(input, "{{\"type\":\"prompt\",\"message\":\"same input\"}}").unwrap();
    input.flush().unwrap();
    let stdout = rpc.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            assert!(!line.contains(token));
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut events = Vec::new();
    loop {
        let event = receiver
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|error| {
                let _ = rpc.kill();
                let _ = rpc.wait();
                panic!("RPC did not settle: {error}; events: {events:?}");
            });
        let settled = event["type"] == "agent_settled";
        events.push(event);
        if settled {
            let end = events
                .iter()
                .find(|event| event["type"] == "agent_end")
                .expect("agent end precedes settlement");
            assert_eq!(end["success"], true, "{events:?}");
            assert_eq!(end["messages"][0]["role"], "user");
            assert_eq!(end["messages"][1]["role"], "assistant");
            let update = events
                .iter()
                .find(|event| event["assistantMessageEvent"]["type"] == "text_delta")
                .expect("streamed text update");
            assert_eq!(update["assistantMessageEvent"]["contentIndex"], 1);
            assert!(update.get("message").is_none(), "{update}");
            assert!(update["assistantMessageEvent"].get("partial").is_none());
            let entries: Vec<_> = events
                .iter()
                .filter(|event| event["type"] == "entry_appended")
                .map(|event| &event["entry"])
                .collect();
            let user = entries
                .iter()
                .position(|entry| entry["message"]["role"] == "user")
                .expect("user entry appended");
            let assistant = entries
                .iter()
                .position(|entry| entry["message"]["role"] == "assistant")
                .expect("assistant entry appended");
            assert!(assistant > user);
            for pair in entries[user..=assistant].windows(2) {
                assert_eq!(pair[1]["parentId"], pair[0]["id"]);
            }
            assert_eq!(events.last().unwrap()["aborted"], false);
            break;
        }
    }
    writeln!(
        input,
        "{{\"type\":\"get_messages\",\"id\":\"messages\",\"includeNative\":true}}"
    )
    .unwrap();
    input.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let messages = loop {
        let event = receiver
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|error| {
                let _ = rpc.kill();
                let _ = rpc.wait();
                panic!("RPC transcript did not arrive: {error}");
            });
        if event["type"] == "response" && event["id"] == "messages" {
            break event["data"].clone();
        }
    };
    assert_eq!(
        messages["messages"][1]["content"][1]["text"],
        "fixture answer"
    );
    assert_eq!(messages["messages"][1]["usage"]["cacheRead"], 7);
    assert_eq!(messages["nativeMessages"][1]["content"], "fixture answer");
    writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    input.flush().unwrap();
    drop(input);
    let output = rpc.wait_with_output().unwrap();
    reader.join().unwrap();
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains(token));
    server.join().unwrap();
}

#[tokio::test]
async fn rpc_get_entries_cursor_errors_match_while_idle_and_streaming() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    let root = tempfile::tempdir().unwrap();
    let journal = root.path().join("session.jsonl");
    let entry_id = {
        let mut session = Session::open(&journal).unwrap();
        session
            .append_user_with_images("earlier input".into(), Vec::new(), None)
            .unwrap();
        session.head().to_string()
    };
    let (release, gate) = std::sync::mpsc::channel();
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let (endpoint, fixture) = model_fixture_with_gate_timeout(
        None,
        "stop",
        None,
        Some(gate),
        Duration::from_secs(30),
        Some(stop.clone()),
    );
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .env("NO_PROXY", "127.0.0.1")
        .env("no_proxy", "127.0.0.1")
        .arg("--session")
        .arg(&journal)
        .args([
            "--mode",
            "rpc",
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--endpoint",
            &endpoint,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let mut next_event = async || -> Value {
        let line = tokio::time::timeout(Duration::from_secs(12), lines.next_line())
            .await
            .expect("RPC event timed out")
            .unwrap()
            .expect("RPC stdout closed");
        serde_json::from_str(&line).unwrap()
    };
    let mut responses = Vec::new();
    let requests = [
        (json!({"type":"get_state","id":"before"}), None),
        (
            json!({"type":"get_entries","id":"missing","since":"__missing__"}),
            Some("Entry not found: __missing__".to_owned()),
        ),
        (
            json!({"type":"get_entries","id":17,"since":entry_id.parse::<u64>().unwrap()}),
            Some(format!("Entry not found: {entry_id}")),
        ),
        (
            json!({"type":"get_entries","id":null,"since":null}),
            Some("Entry not found: null".to_owned()),
        ),
        (
            json!({"type":"get_entries","since":[1,null,[true,2],{}]}),
            Some("Entry not found: 1,,true,2,[object Object]".to_owned()),
        ),
        (
            json!({"type":"get_entries","id":"","since":{"toString":0}}),
            Some("Cannot convert object to primitive value".to_owned()),
        ),
        (
            json!({"type":"get_entries","id":"valid","since":entry_id}),
            None,
        ),
        (json!({"type":"get_state","id":"after"}), None),
    ];
    for (phase, streaming) in [
        ("before prompt", false),
        ("streaming", true),
        ("after settlement", false),
    ] {
        if streaming {
            input
                .write_all(b"{\"type\":\"prompt\",\"id\":\"start\",\"message\":\"same input\"}\n")
                .await
                .unwrap();
            while next_event().await["record"]["event"]["type"] != "model_requested" {}
        } else if phase == "after settlement" {
            release.send(()).unwrap();
            while next_event().await["type"] != "agent_settled" {}
        }
        for (request, _) in &requests {
            input
                .write_all(format!("{request}\n").as_bytes())
                .await
                .unwrap();
        }
        for (request, error) in &requests {
            let response = loop {
                let event = next_event().await;
                assert_ne!(event["type"], "agent_settled", "{phase}: {event}");
                if event["type"] == "response" {
                    break event;
                }
            };
            if let Some(error) = error {
                let mut expected = json!({
                    "type":"response","command":"get_entries","success":false,"error":error,
                });
                if let Some(id) = request.get("id") {
                    expected["id"] = id.clone();
                }
                responses.push((phase, response, expected));
            } else {
                assert_eq!(response["command"], request["type"], "{phase}: {response}");
                assert_eq!(response.get("id"), request.get("id"), "{phase}: {response}");
                assert_eq!(response["success"], true, "{phase}: {response}");
                if request["type"] == "get_state" {
                    assert_eq!(
                        response["data"]["isStreaming"], streaming,
                        "{phase}: {response}"
                    );
                } else {
                    let entries = response["data"]["entries"].as_array().unwrap();
                    assert!(entries.iter().all(|entry| entry["id"] != entry_id));
                    assert_eq!(entries.is_empty(), phase == "before prompt");
                }
            }
        }
    }
    input.write_all(b"{\"type\":\"shutdown\"}\n").await.unwrap();
    drop(input);
    assert!(
        tokio::time::timeout(Duration::from_secs(12), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    stop.store(true, Ordering::Relaxed);
    fixture.join().unwrap();
    for (phase, actual, expected) in responses {
        assert_eq!(actual, expected, "{phase}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn rpc_shutdown_and_eof_reply_to_clears_accepted_during_session_start() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    for (close_stdin, release_startup) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let root = tempfile::tempdir().unwrap();
        let extension = root.path().join("startup.py");
        let journal = root.path().join("session.jsonl");
        let waiting = root.path().join("startup.waiting");
        let release = root.path().join("startup.release");
        pi_rs::AgentInput::from(pi_rs::QueuedInput {
            id: uuid::Uuid::new_v4(),
            kind: pi_rs::InputKind::FollowUp,
            content: "queued before startup".into(),
        })
        .apply(&mut Session::open(&journal).unwrap(), &mut |_| {})
        .unwrap();
        std::fs::write(
            &extension,
            r#"#!/usr/bin/env python3
import json, os, pathlib, sys, time
request = json.load(sys.stdin)
result = None
if request['type'] == 'describe':
    result = {'id':'clear-startup-fixture', 'dependencies':[], 'commands':[], 'tools':[],
              'lifecycle_hook':True, 'session_lifecycle_hook':True}
elif request.get('event', {}).get('type') == 'session_start':
    gate = pathlib.Path(os.environ['PI_TEST_CLEAR_STARTUP_GATE'])
    # Outlast the five-second input grace when the test leaves the gate closed.
    deadline = time.monotonic() + 12
    gate.with_suffix('.waiting').touch()
    while not gate.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
print(json.dumps({'version':1,'response':{'Ok':result}}))
"#,
        )
        .unwrap();
        std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path().join("home"))
            .env("PI_TEST_CLEAR_STARTUP_GATE", &release)
            .arg("--session")
            .arg(&journal)
            .args([
                "--mode",
                "rpc",
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--extension",
            ])
            .arg(&extension)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut group = CliFixtureGroup::new(&child);
        let mut input = child.stdin.take().unwrap();
        let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
        input
            .write_all(b"{\"type\":\"clear_queue\",\"id\":\"shared\"}\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            while !waiting.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("session_start did not reach the gate");
        input
            .write_all(
                concat!(
                    "{\"type\":\"clear_queue\"}\n",
                    "{\"type\":\"clear_queue\",\"id\":\"shared\"}\n",
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        if close_stdin {
            drop(input);
            if release_startup {
                std::fs::write(&release, "").unwrap();
            }
        } else {
            input
                .write_all(
                    concat!(
                        "{\"type\":\"shutdown\",\"id\":\"stop\"}\n",
                        "{\"type\":\"get_state\",\"id\":\"after-shutdown\"}\n",
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }

        // The unreleased callback can hold startup for ten seconds.
        // Verify that shutdown and EOF finish before that timeout.
        let replies = tokio::time::timeout(Duration::from_secs(9), async {
            let mut replies = Vec::new();
            // Keep stdin open in the explicit shutdown cases.
            while let Some(line) = lines.next_line().await.unwrap() {
                let event: Value = serde_json::from_str(&line).unwrap();
                if event["type"] != "response" {
                    continue;
                }
                if event["id"] == "after-shutdown" {
                    assert_eq!(event["success"], false, "{event}");
                    assert_eq!(event["error"], "worker is shutting down");
                    if release_startup {
                        std::fs::write(&release, "").unwrap();
                    }
                } else {
                    replies.push(event);
                }
            }
            assert!(child.wait().await.unwrap().success());
            replies
        })
        .await
        .expect("RPC did not finish draining clears after shutdown or EOF");
        group.disarm();

        assert_eq!(
            replies.len(),
            if close_stdin { 3 } else { 4 },
            "{replies:?}"
        );
        for (reply, id) in replies[..3]
            .iter()
            .zip([Some("shared"), None, Some("shared")])
        {
            assert_eq!(reply["command"], "clear_queue", "{replies:?}");
            assert_eq!(reply.get("id"), id.map(Value::from).as_ref(), "{reply}");
            assert_eq!(reply["success"], release_startup, "{reply}");
            if !release_startup {
                assert!(
                    reply["error"]
                        .as_str()
                        .is_some_and(|error| !error.is_empty()),
                    "{reply}"
                );
            }
        }
        if !close_stdin {
            assert_eq!(
                replies[3],
                json!({"type":"response","command":"shutdown","id":"stop","success":true})
            );
        }
        if release_startup {
            assert_eq!(
                replies[0]["data"]["followUp"],
                json!(["queued before startup"])
            );
            assert_eq!(replies[1]["data"]["followUp"], json!([]));
            assert_eq!(replies[2]["data"]["followUp"], json!([]));
        }
        assert_eq!(
            Session::snapshot(&journal).unwrap().queued_inputs().len(),
            usize::from(!release_startup)
        );
    }
}

#[test]
fn rpc_controls_apply_while_idle_and_streaming() {
    let root = tempfile::tempdir().unwrap();
    let journal = root.path().join("session.jsonl");
    let (release, gate) = std::sync::mpsc::channel();
    let (endpoint, fixture) = model_fixture_with_gate(None, "stop", None, Some(gate));
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", root.path().join("home"))
        .args(["--workspace"])
        .arg(root.path())
        .args(["--session"])
        .arg(&journal)
        .args([
            "--no-trust",
            "--no-mcp",
            "--endpoint",
            &endpoint,
            "--mode",
            "rpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (events, receive) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if events
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    let mut send = |request: Value| {
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
    };
    let mut until = |matches: &dyn Fn(&Value) -> bool| {
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            let event = receive
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("RPC event timed out: {error}");
                });
            if matches(&event) {
                break event;
            }
        }
    };
    for command in ["set_steering_mode", "set_follow_up_mode"] {
        for (id, mode) in [("idle-first", "all"), ("idle-last", "one-at-a-time")] {
            send(json!({"type":command,"id":id,"mode":mode}));
            let response = until(&|event| event["type"] == "response" && event["id"] == id);
            assert_eq!(response["success"], true, "{response}");
            assert!(response.get("data").is_none(), "{response}");
        }
    }
    send(serde_json::json!({"type":"steer","id":"idle-steer","message":"queued while idle"}));
    let updated = until(&|event| event["type"] == "queue_update" || event["id"] == "idle-steer");
    assert_eq!(
        updated["steering"],
        serde_json::json!(["queued while idle"])
    );
    let queued = until(&|event| event["type"] == "response" && event["id"] == "idle-steer");
    assert_eq!(queued["data"]["disposition"], "queued");
    send(serde_json::json!({"type":"get_state","id":"idle-state"}));
    let state = until(&|event| event["id"] == "idle-state");
    assert_eq!(state["data"]["pendingMessageCount"], 1);
    assert_eq!(state["data"]["isStreaming"], false);
    send(serde_json::json!({"type":"clear_queue","id":"idle-clear"}));
    let cleared = until(&|event| event["id"] == "idle-clear");
    assert_eq!(
        cleared["data"]["steering"],
        serde_json::json!(["queued while idle"])
    );
    send(serde_json::json!({"type":"prompt","message":"same input"}));
    until(&|event| event["record"]["event"]["type"] == "model_requested");
    for command in ["set_steering_mode", "set_follow_up_mode"] {
        for (id, mode) in [("active-first", "all"), ("active-last", "one-at-a-time")] {
            send(json!({"type":command,"id":id,"mode":mode}));
            let response = until(&|event| event["type"] == "response" && event["id"] == id);
            assert_eq!(response["success"], true, "{response}");
            assert!(response.get("data").is_none(), "{response}");
        }
    }
    let settings: Value =
        serde_json::from_slice(&std::fs::read(root.path().join("home/settings.json")).unwrap())
            .unwrap();
    assert_eq!(settings["steeringMode"], "one-at-a-time");
    assert_eq!(settings["followUpMode"], "one-at-a-time");
    send(serde_json::json!({"type":"set_session_name","id":"rename","name":"  Active name  "}));
    let renamed = until(&|event| event["type"] == "session_info_changed");
    assert_eq!(renamed["name"], "Active name");
    assert_eq!(until(&|event| event["id"] == "rename")["success"], true);
    send(serde_json::json!({"type":"get_state","id":"renamed-state"}));
    let renamed_state = until(&|event| event["id"] == "renamed-state");
    assert_eq!(renamed_state["data"]["sessionName"], "Active name");
    assert_eq!(renamed_state["data"]["isStreaming"], true);
    send(serde_json::json!({"type":"bash","id":"shell","command":"echo parallel-shell"}));
    let shell = until(&|event| event["type"] == "response" && event["id"] == "shell");
    // Windows prevents reading a journal locked by the running agent.
    send(serde_json::json!({"type":"get_entries","id":"before-settlement","includeNative":true}));
    let before_settlement =
        until(&|event| event["type"] == "response" && event["id"] == "before-settlement");
    release.send(()).unwrap();
    until(&|event| event["type"] == "agent_settled");
    let after_settlement = std::fs::read_to_string(&journal).unwrap();
    assert_eq!(
        Session::snapshot(&journal).unwrap().name(),
        Some("Active name")
    );
    send(serde_json::json!({"type":"prompt","message":"same input"}));
    until(&|event| event["type"] == "agent_settled");
    send(serde_json::json!({"type":"shutdown"}));
    drop(input);
    let exit = child.wait_with_output().unwrap();
    reader.join().unwrap();
    fixture.join().unwrap();
    assert!(
        exit.status.success(),
        "{}",
        String::from_utf8_lossy(&exit.stderr)
    );
    assert_eq!(shell["success"], true, "{shell:?}");
    assert_eq!(
        shell["data"]["output"].as_str().unwrap().trim(),
        "parallel-shell"
    );
    assert_eq!(before_settlement["success"], true);
    assert!(
        !before_settlement["data"]["nativeEntries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["event"]["type"] == "bash_execution")
    );
    assert!(after_settlement.contains("parallel-shell"));
}

#[test]
fn export_flag_replaces_html_and_preserves_source() {
    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("session.jsonl");
    let mut session = Session::with_store(MemoryStore::default()).unwrap();
    session
        .append_user_with_images(
            "export <marker>\n\n## Export heading".into(),
            Vec::new(),
            None,
        )
        .unwrap();
    session.export_jsonl(&input).unwrap();
    let before = std::fs::read(&input).unwrap();
    let export = |destination: Option<&std::path::Path>| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", directory.path().join("home"))
            .current_dir(directory.path())
            .arg("--export")
            .arg(&input)
            .args(destination)
            .output()
            .unwrap()
    };
    let output = export(None);
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "Exported to: pi-session-session.html\n"
    );
    let document =
        std::fs::read_to_string(directory.path().join("pi-session-session.html")).unwrap();
    assert!(document.contains("export &lt;marker&gt;"));
    assert!(document.contains("<h2>Export heading</h2>"));
    let destination = directory.path().join("transcript.jsonl");
    std::fs::write(&destination, "old").unwrap();
    assert!(export(Some(&destination)).status.success());
    assert!(
        std::fs::read_to_string(destination)
            .unwrap()
            .starts_with("<!doctype html>")
    );
    assert!(!export(Some(&input)).status.success());
    assert_eq!(std::fs::read(input).unwrap(), before);
}

#[test]
fn http_idle_timeout_resets_on_data_and_can_be_disabled() {
    for (setting, intervals, header_delay, succeeds) in [
        (json!(500), vec![150, 150, 150, 150, 150, 150], 0, true),
        (json!(500), vec![900], 0, false),
        (json!(500), vec![], 900, false),
        (json!("disabled"), vec![900], 0, true),
    ] {
        let scenario = format!("{setting} {intervals:?} header={header_delay}");
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({"httpIdleTimeoutMs":setting,"retry":{"enabled":false}}).to_string(),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let server = std::thread::spawn(move || {
            let mut socket = loop {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(socket.try_clone().unwrap());
                let mut size = 0;
                let mut method = String::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if method.is_empty() {
                        method = line.clone();
                    }
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        size = value.trim().parse().unwrap();
                    }
                }
                if method.starts_with("GET ") {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    continue;
                }
                let mut request = vec![0; size];
                reader.read_exact(&mut request).unwrap();
                break socket;
            };
            std::thread::sleep(Duration::from_millis(header_delay));
            if socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n").is_err() { return; }
            let send = |socket: &mut std::net::TcpStream, text: &str, finish: Option<&str>| {
                let event = json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":finish}]});
                write!(socket, "data: {event}\n\n").and_then(|()| socket.flush())
            };
            if send(&mut socket, "a", None).is_err() {
                return;
            }
            for interval in intervals {
                std::thread::sleep(Duration::from_millis(interval));
                if send(&mut socket, "b", None).is_err() {
                    return;
                }
            }
            if send(&mut socket, "", Some("stop")).is_ok() {
                let _ = socket.write_all(b"data: [DONE]\n\n");
            }
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--offline",
                "--model",
                "test-fixture",
                "--endpoint",
                &endpoint,
                "--model-timeout-secs",
                "4",
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert_eq!(
            output.status.success(),
            succeeds,
            "{scenario}: stdout: {} stderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        if succeeds {
            assert!(String::from_utf8_lossy(&output.stdout).starts_with("ab"));
        } else {
            assert!(String::from_utf8_lossy(&output.stderr).contains("HTTP idle timeout"));
        }
        server.join().unwrap();
    }
}

#[test]
fn persistent_worker_applies_http_idle_timeout_edits() {
    let root = tempfile::tempdir().unwrap();
    let settings = root.path().join("settings.json");
    let write_settings = |timeout| {
        std::fs::write(
            &settings,
            json!({"httpIdleTimeoutMs":timeout,"retry":{"enabled":false}}).to_string(),
        )
        .unwrap();
    };
    write_settings(0);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = std::thread::spawn(move || {
        for should_timeout in [false, true, false] {
            loop {
                let (mut socket, _) = listener.accept().unwrap();
                let (request, _) = read_rpc_model_fixture_request(&socket, |_| Ok(())).unwrap();
                if request.starts_with("GET ") {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    continue;
                }
                assert!(
                    request.starts_with("POST /v1/chat/completions "),
                    "{request}"
                );
                std::thread::sleep(Duration::from_millis(700));
                let response = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
                let result = socket.write_all(response);
                if !should_timeout {
                    result.unwrap();
                }
                break;
            }
        }
    });

    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .arg("--session")
        .arg(root.path().join("session.jsonl"))
        .args([
            "--no-trust",
            "--no-mcp",
            "--offline",
            "--model",
            "test-fixture",
            "--endpoint",
            &endpoint,
            "--model-timeout-secs",
            "5",
            "serve",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (events, received) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Ok(event) = serde_json::from_str::<Value>(&line) {
                let _ = events.send(event);
            }
        }
    });

    for (updated, expected_success) in [(None, true), (Some(150), false), (Some(0), true)] {
        if let Some(timeout) = updated {
            write_settings(timeout);
            writeln!(input, "{}", json!({"type":"http_idle_timeout_changed"})).unwrap();
        }
        writeln!(input, "{}", json!({"type":"prompt","content":"hello"})).unwrap();
        input.flush().unwrap();
        let mut events = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(12);
        let settled = loop {
            let event = received
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("worker did not settle: {error}; events: {events:?}");
                });
            if event["type"] == "agent_settled" {
                break event;
            }
            events.push(event);
        };
        assert_eq!(settled["success"], expected_success, "{events:?}");
        if !expected_success {
            assert!(
                events.iter().any(|event| {
                    event["type"] == "error"
                        && event["message"]
                            .as_str()
                            .is_some_and(|message| message.contains("HTTP idle timeout"))
                }),
                "{events:?}"
            );
        }
    }
    writeln!(input, "{}", json!({"type":"shutdown"})).unwrap();
    drop(input);
    assert!(child.wait().unwrap().success());
    reader.join().unwrap();
    server.join().unwrap();
}

#[test]
fn http_idle_timeout_applies_to_native_provider_streams() {
    for (provider, endpoint_path) in [
        ("anthropic", "/v1/messages"),
        ("google", "/v1beta"),
        ("radius", "/v1/messages"),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({"httpIdleTimeoutMs":300,"retry":{"enabled":false}}).to_string(),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}{}", listener.local_addr().unwrap(), endpoint_path);
        let server = std::thread::spawn(move || {
            loop {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(socket.try_clone().unwrap());
                let mut size = 0;
                let mut method = String::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if method.is_empty() {
                        method = line.clone();
                    }
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        size = value.trim().parse().unwrap();
                    }
                }
                if method.starts_with("GET ") {
                    let _ = socket.write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                    continue;
                }
                let mut request = vec![0; size];
                reader.read_exact(&mut request).unwrap();
                let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n: heartbeat\n\n");
                let _ = socket.flush();
                std::thread::sleep(Duration::from_millis(650));
                break;
            }
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", root.path())
            .args([
                "--no-session",
                "--no-mcp",
                "--offline",
                "--provider",
                provider,
                "--model",
                "fixture-model",
                "--api-key",
                "fixture",
                "--endpoint",
                &endpoint,
                "--model-timeout-secs",
                "4",
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            !output.status.success(),
            "{provider}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("HTTP idle timeout"),
            "{provider}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        server.join().unwrap();
    }
}

#[test]
fn model_requests_use_configured_http_proxy_and_environment_overrides() {
    for (provider, path, from_env, offline) in [
        ("ollama", "/v1/chat/completions", false, false),
        ("ollama", "/v1/chat/completions", false, true),
        ("anthropic", "/v1/messages", false, true),
        ("google", "/v1beta", true, true),
        ("radius", "/v1/messages", true, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let proxy = format!("http://user:pass@{}", listener.local_addr().unwrap());
        let setting = if from_env {
            "http://127.0.0.1:1"
        } else {
            &proxy
        };
        std::fs::write(
            root.path().join("settings.json"),
            json!({"httpProxy":setting,"retry":{"enabled":false}}).to_string(),
        )
        .unwrap();
        let (server_tx, server_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                assert!(
                    Instant::now() < deadline,
                    "proxy did not receive a model request"
                );
                let (mut socket, mut reader, first) =
                    accept_proxy_request(listener.try_clone().unwrap());
                let mut headers = String::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    headers.push_str(&line.to_ascii_lowercase());
                }
                assert_eq!(first, "CONNECT 127.0.0.1:1 HTTP/1.1\r\n");
                socket
                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .unwrap();
                let mut first = String::new();
                reader.read_line(&mut first).unwrap();
                let mut origin_headers = String::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    origin_headers.push_str(&line.to_ascii_lowercase());
                }
                assert!(!origin_headers.contains("proxy-authorization:"));
                if first.starts_with("GET ") {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    continue;
                }
                socket.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                let _ = server_tx.send((first, headers));
                return;
            }
        });
        let target = format!("http://127.0.0.1:1{path}");
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .env("PI_RS_HOME", root.path())
            .env_remove("http_proxy")
            .env_remove("HTTP_PROXY")
            .env_remove("https_proxy")
            .env_remove("HTTPS_PROXY")
            .env_remove("no_proxy")
            .env_remove("NO_PROXY")
            .args([
                "--no-session",
                "--no-mcp",
                "--provider",
                provider,
                "--model",
                "fixture-model",
                "--api-key",
                "fixture",
                "--endpoint",
                &target,
                "--model-timeout-secs",
                "20",
                "--print",
                "hello",
            ]);
        if offline {
            command.arg("--offline");
        }
        if from_env {
            command.env("http_proxy", &proxy);
        }
        let stderr = tempfile::NamedTempFile::new().unwrap();
        let mut child = command
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr.reopen().unwrap()))
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(45);
        while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        if child.try_wait().unwrap().is_none() {
            let _ = child.kill();
            panic!(
                "{provider}: CLI timed out; stderr: {}",
                String::from_utf8_lossy(&std::fs::read(stderr.path()).unwrap())
            );
        }
        let status = child.wait().unwrap();
        let stderr = std::fs::read(stderr.path()).unwrap();
        let (request, headers) = server_rx
            .recv_timeout(Duration::from_secs(75))
            .unwrap_or_else(|error| {
                panic!(
                    "{provider}: proxy server did not finish ({error}); status: {}; stderr: {}",
                    status,
                    String::from_utf8_lossy(&stderr)
                )
            });
        assert!(request.starts_with("POST /"), "{provider}: {request}");
        assert!(
            headers.contains("proxy-authorization: basic dxnlcjpwyxnz"),
            "{provider}: {headers}"
        );
        assert!(!String::from_utf8_lossy(&stderr).contains("user:pass"));
    }
}

#[test]
fn no_proxy_bypasses_configured_proxy_for_matching_endpoint_and_port() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"httpProxy":"http://127.0.0.1:1","retry":{"enabled":false}}).to_string(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let target = listener.local_addr().unwrap();
    let endpoint = format!("http://{target}/v1/chat/completions");
    let (server_tx, server_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        loop {
            let (mut socket, mut reader, first) =
                accept_proxy_request(listener.try_clone().unwrap());
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
            }
            if first.starts_with("GET ") {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                continue;
            }
            socket
                .write_all(
                    b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .unwrap();
            let _ = server_tx.send(first);
            return;
        }
    });
    let stderr = tempfile::NamedTempFile::new().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", root.path())
        .env_remove("http_proxy")
        .env_remove("HTTP_PROXY")
        .env_remove("https_proxy")
        .env_remove("HTTPS_PROXY")
        .env("no_proxy", target.to_string())
        .args([
            "--no-session",
            "--no-mcp",
            "--offline",
            "--model",
            "fixture-model",
            "--endpoint",
            &endpoint,
            "--model-timeout-secs",
            "4",
            "--print",
            "hello",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr.reopen().unwrap()))
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(45);
    while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    if child.try_wait().unwrap().is_none() {
        let _ = child.kill();
        panic!(
            "CLI timed out; stderr: {}",
            String::from_utf8_lossy(&std::fs::read(stderr.path()).unwrap())
        );
    }
    let status = child.wait().unwrap();
    let request = server_rx
        .recv_timeout(Duration::from_secs(75))
        .unwrap_or_else(|error| {
            panic!(
                "direct server did not finish ({error}); status: {status}; stderr: {}",
                String::from_utf8_lossy(&std::fs::read(stderr.path()).unwrap())
            )
        });
    assert!(
        request.starts_with("POST /v1/chat/completions "),
        "{request}"
    );
}

#[test]
fn model_listing_uses_proxy_before_a_model_request() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"httpProxy":format!("http://{}", listener.local_addr().unwrap())}).to_string(),
    )
    .unwrap();
    let server = std::thread::spawn(move || {
        let (mut socket, mut reader, first) = accept_proxy_request(listener);
        assert_eq!(first, "CONNECT 127.0.0.1:1 HTTP/1.1\r\n");
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
        }
        socket
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .unwrap();
        let mut first = String::new();
        reader.read_line(&mut first).unwrap();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
        }
        let body = br#"{"data":[]}"#;
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
        socket.write_all(body).unwrap();
        first
    });
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", root.path())
        .env_remove("http_proxy")
        .env_remove("HTTP_PROXY")
        .env_remove("https_proxy")
        .env_remove("HTTPS_PROXY")
        .env_remove("no_proxy")
        .env_remove("NO_PROXY")
        .args([
            "--no-mcp",
            "--offline",
            "--provider",
            "ollama",
            "--endpoint",
            "http://127.0.0.1:1/v1/chat/completions",
            "--list-models",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(server.join().unwrap().starts_with("GET /v1/models "));
}

#[test]
fn model_listings_do_not_refresh_expired_sign_ins() {
    let root = tempfile::tempdir().unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_addr = proxy.local_addr().unwrap();
    let auth = root.path().join("auth.json");
    let mut saved = json!({
        "anthropic": {
            "type": "oauth", "access": "sk-ant-oat-access", "refresh": "refresh", "expires": 0
        },
        "radius": {
            "type": "oauth", "gateway": "https://radius.pi.dev/",
            "access": "old-token", "refresh": "fixture-refresh", "expires": 0
        },
        "github-copilot": {
            "type": "oauth", "access": "fixture-access", "refresh": "fixture-refresh",
            "expires": 1, "availableModelIds": ["gpt-6.2-sol"]
        }
    });
    std::fs::write(&auth, saved.to_string()).unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"httpProxy": format!("http://{proxy_addr}")}).to_string(),
    )
    .unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"ollama":{"baseUrl":"http://127.0.0.1:1/v1"}}}).to_string(),
    )
    .unwrap();

    let server = std::thread::spawn(move || {
        let mut requests = Vec::new();
        handle_proxy_requests(proxy, |mut socket, mut reader, first| {
            if first == "GET /done HTTP/1.1\r\n" {
                return Some(std::mem::take(&mut requests));
            }
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
            }
            requests.push(first);
            // Reject every request without opening a tunnel to the destination.
            socket
                .write_all(
                    b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .unwrap();
            None
        })
    });

    let command = || {
        let mut command = isolated_cli_command(root.path());
        command.args(["--no-session", "--no-trust", "--no-mcp", "--no-extensions"]);
        command
    };
    let anthropic = command()
        .args(["--provider", "anthropic", "--list-models=claude-opus-4-6"])
        .output()
        .unwrap();
    let radius = command()
        .args(["--provider", "radius", "--list-models=balanced"])
        .output()
        .unwrap();
    let unscoped = command().args(["--list-models"]).output().unwrap();
    let copilot = saved
        .as_object_mut()
        .unwrap()
        .remove("github-copilot")
        .unwrap();
    std::fs::write(&auth, saved.to_string()).unwrap();
    let mut child = command()
        .args([
            "--mode",
            "rpc",
            "--provider",
            "ollama",
            "--model",
            "fixture-active",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            let event = serde_json::from_str::<Value>(&line.unwrap()).unwrap();
            if sender.send(event).is_err() {
                break;
            }
        }
    });
    let mut request_models = |id: &str, timeout: Duration| {
        let request = json!({"id":id,"type":"get_available_models"});
        writeln!(input, "{request}").unwrap();
        let deadline = Instant::now() + timeout;
        loop {
            let response = receiver
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("RPC model list timed out: {error}");
                });
            if response["id"] == id {
                return response;
            }
        }
    };
    let timeout = Duration::from_secs(20);
    let signed_out = request_models("signed-out", timeout);
    saved["github-copilot"] = copilot;
    std::fs::write(&auth, saved.to_string()).unwrap();
    let signed_in = request_models("signed-in", timeout);
    saved["github-copilot"]["availableModelIds"] = json!(["gemini-4-neon"]);
    std::fs::write(&auth, saved.to_string()).unwrap();
    let updated = request_models("updated", timeout);

    let lock = root.path().join("auth.json.lock");
    std::fs::create_dir(&lock).unwrap();
    saved["github-copilot"]["availableModelIds"] = json!([]);
    let saved = saved.to_string();
    std::fs::write(&auth, &saved).unwrap();
    let locked = request_models("locked", Duration::from_secs(5));
    assert!(lock.is_dir());
    std::fs::remove_dir(lock).unwrap();
    let unlocked = request_models("unlocked", timeout);
    drop(input);
    let rpc = child.wait_with_output().unwrap();
    reader.join().unwrap();

    TcpStream::connect(proxy_addr)
        .unwrap()
        .write_all(b"GET /done HTTP/1.1\r\n\r\n")
        .unwrap();
    let requests = server.join().unwrap();
    assert!(
        requests.iter().all(|request| {
            request.starts_with("CONNECT 127.0.0.1:1 ")
                || request.starts_with("GET http://127.0.0.1:1/")
        }),
        "unexpected account request: {requests:?}"
    );
    assert_eq!(std::fs::read_to_string(auth).unwrap(), saved);
    let anthropic_row = ("anthropic", "claude-opus-4-6");
    let radius_row = ("radius", "balanced");
    let copilot_row = ("github-copilot", "gpt-6.2-sol");
    for (output, expected) in [
        (anthropic, &[anthropic_row][..]),
        (radius, &[radius_row][..]),
        (unscoped, &[anthropic_row, radius_row, copilot_row][..]),
    ] {
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        for &(provider, model) in expected {
            assert!(
                stdout.lines().any(|line| {
                    let mut columns = line.split_whitespace();
                    columns.next() == Some(provider) && columns.next() == Some(model)
                }),
                "missing fixture model {provider}/{model}: {stdout}"
            );
        }
    }
    assert!(rpc.status.success(), "{rpc:?}");
    for (response, expected) in [
        (&signed_out, None),
        (&signed_in, Some("gpt-6.2-sol")),
        (&updated, Some("gemini-4-neon")),
        (&locked, Some("gemini-4-neon")),
        (&unlocked, None),
    ] {
        assert_eq!(response["success"], true, "{response}");
        let copilot: Vec<_> = response["data"]["models"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|model| model["provider"] == "github-copilot")
            .map(|model| model["id"].as_str().unwrap())
            .collect();
        assert_eq!(copilot.as_slice(), expected.as_slice(), "{response}");
    }
    for response in [&signed_out, &signed_in, &updated, &locked, &unlocked] {
        let models = response["data"]["models"].as_array().unwrap();
        let contains = |provider: &str, id: &str| {
            models
                .iter()
                .any(|model| model["provider"] == provider && model["id"] == id)
        };
        assert!(
            contains("anthropic", "claude-opus-4-6"),
            "{}",
            response["id"]
        );
        // Radius must verify the current account before using its catalog.
        // A competing writer makes that check unavailable for this request.
        if response["id"] == "locked" {
            assert!(!models.iter().any(|model| model["provider"] == "radius"));
        } else {
            assert!(contains("radius", "balanced"), "{}", response["id"]);
        }
    }
}

#[test]
fn radius_auth_refresh_uses_proxy_from_settings() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"httpProxy":format!("http://{}", listener.local_addr().unwrap())}).to_string(),
    )
    .unwrap();
    std::fs::write(root.path().join("auth.json"), json!({"radius":{"type":"oauth","gateway":"http://127.0.0.1:1/","access":"old-token","refresh":"fixture-refresh","expires":0}}).to_string()).unwrap();
    let server = std::thread::spawn(move || {
        let (mut socket, mut reader, first) = accept_proxy_request(listener);
        assert_eq!(first, "CONNECT 127.0.0.1:1 HTTP/1.1\r\n");
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
        }
        socket
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .unwrap();
        let mut first = String::new();
        reader.read_line(&mut first).unwrap();
        let mut length = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        let response =
            br#"{"access_token":"new-token","refresh_token":"new-refresh","expires_in":3600}"#;
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", response.len()).unwrap();
        socket.write_all(response).unwrap();
        (first, body)
    });
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", root.path())
        .env("PI_RADIUS_GATEWAY", "http://127.0.0.1:1")
        .env_remove("http_proxy")
        .env_remove("HTTP_PROXY")
        .env_remove("https_proxy")
        .env_remove("HTTPS_PROXY")
        .env_remove("no_proxy")
        .env_remove("NO_PROXY")
        .args(["--provider", "radius", "auth", "print-bearer-token"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "new-token");
    let (request, body) = server.join().unwrap();
    assert!(request.starts_with("POST /v1/oauth/token "));
    assert!(
        String::from_utf8(body)
            .unwrap()
            .contains("refresh_token=fixture-refresh")
    );
}

#[test]
fn mcp_provider_authenticated_connection_uses_configured_proxy() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"httpProxy":format!("http://{}", listener.local_addr().unwrap())}).to_string(),
    )
    .unwrap();
    std::fs::write(root.path().join("mcp.json"), json!({"mcpServers":{"fixture":{"url":"http://127.0.0.1:1/mcp","auth":{"provider":"anthropic"},"oauth":false}}}).to_string()).unwrap();
    let server = std::thread::spawn(move || {
        let (mut socket, mut reader, first) = accept_proxy_request(listener);
        assert_eq!(first, "CONNECT 127.0.0.1:1 HTTP/1.1\r\n");
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
        }
        socket
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .unwrap();
        let mut first = String::new();
        reader.read_line(&mut first).unwrap();
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
            headers.push_str(&line.to_ascii_lowercase());
        }
        socket
            .write_all(
                b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
        (first, headers)
    });
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", root.path())
        .env("ANTHROPIC_API_KEY", "fixture-token")
        .env_remove("http_proxy")
        .env_remove("HTTP_PROXY")
        .env_remove("https_proxy")
        .env_remove("HTTPS_PROXY")
        .env_remove("no_proxy")
        .env_remove("NO_PROXY")
        .args(["mcp", "list"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let (request, headers) = server.join().unwrap_or_else(|_| {
        panic!(
            "MCP proxy fixture failed; status: {}; stderr: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )
    });
    assert!(request.starts_with("POST /mcp "), "{request}");
    assert!(
        headers.contains("authorization: bearer fixture-token"),
        "{headers}"
    );
    assert!(!String::from_utf8_lossy(&output.stderr).contains("fixture-token"));
}

#[test]
fn bare_model_patterns_search_provider_catalogs_before_local_model_fallback() {
    let root = tempfile::tempdir().unwrap();
    let models = json!({"providers":{
        "relay-one":{"api":"openai-completions","baseUrl":"https://one.example/v1","apiKey":"fixture",
            "models":[{"id":"widget-a","name":"Widget Alpha"},{"id":"widget-z-20260101","name":"Widget Snapshot"},
                {"id":"crystal-a","name":"Crystal"},{"id":"crystal-z","name":"Crystal Next"}]},
        "relay-two":{"api":"openai-completions","baseUrl":"https://two.example/v1",
            "models":[{"id":"widget-z","name":"Widget Pro"},{"id":"widget-a","name":"Widget Alpha"}]}
    }});
    std::fs::write(root.path().join("models.json"), models.to_string()).unwrap();
    let run = |query: &str, inline: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi"));
        cmd.current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--mode",
                "rpc",
                "--no-session",
                "--no-mcp",
                "--offline",
                "--model",
                query,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if inline {
            cmd.args(["--api-key", "inline-fixture"]);
        }
        let mut process = cmd.spawn().unwrap();
        if let Err(error) = process
            .stdin
            .take()
            .unwrap()
            .write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n")
        {
            assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        }
        process.wait_with_output().unwrap()
    };
    for (query, inline, provider, model) in [
        ("Widget", false, "relay-one", "widget-a"),
        ("Widget:high", false, "relay-one", "widget-a"),
        ("Widget", true, "relay-two", "widget-z"),
        ("widget-z-20260101", false, "relay-one", "widget-z-20260101"),
        ("Widget Pro", false, "relay-two", "widget-z"),
        ("Crystal", false, "relay-one", "crystal-z"),
        ("relay-one/Crystal", false, "relay-one", "crystal-a"),
    ] {
        let result = run(query, inline);
        assert!(
            result.status.success(),
            "{query}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        let output = String::from_utf8(result.stdout).unwrap();
        let response: Value = output
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|reply| reply["id"] == "state")
            .unwrap();
        assert_eq!(response["data"]["model"]["provider"], provider, "{query}");
        assert_eq!(response["data"]["model"]["id"], model, "{query}");
    }
    let ambiguous = run("Widget Alpha", true);
    assert!(!ambiguous.status.success());
    let stderr = String::from_utf8(ambiguous.stderr).unwrap();
    assert!(
        stderr.contains(
            "relay-one/widget-a, relay-two/widget-a. --api-key does not choose a provider."
        ),
        "{stderr}"
    );
}

#[test]
fn qualified_model_uses_the_explicit_authorization_on_its_own_route() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let models = json!({"providers":{"relay":{
        "api":"openai-completions", "baseUrl":format!("{host}/primary/v1"),
        "models":[
            {"id":"query-saved"},
            {"id":"query-header", "rank":-20, "baseUrl":format!("{host}/second/v1"),
                "headers":{"Authorization":"Bearer fixture-route"}}
        ]
    }}});
    let keys = json!({"relay":{
        "type":"api_key", "key":"fixture-primary",
        "endpoint":format!("{host}/primary/v1/chat/completions")
    }});
    std::fs::write(root.path().join("models.json"), models.to_string()).unwrap();
    std::fs::write(root.path().join("auth.json"), keys.to_string()).unwrap();

    let server = std::thread::spawn(move || {
        handle_proxy_requests(listener, |mut socket, mut reader, first| {
            if !first.starts_with("POST ") {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                return None;
            }
            let mut authorization = Vec::new();
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("authorization") {
                        authorization.push(value.trim().to_owned());
                    } else if name.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let events = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}",
                events.len()
            ).unwrap();
            Some((
                first,
                authorization,
                serde_json::from_slice::<Value>(&body).unwrap(),
            ))
        })
    });
    let output = isolated_cli_command(root.path())
        .args([
            "--offline",
            "--no-session",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--no-tools",
            "--model",
            "relay/query",
            "--print",
            "question",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (first, authorization, body) = server.join().unwrap();
    assert!(
        first.starts_with("POST /second/v1/chat/completions "),
        "{first}"
    );
    assert_eq!(authorization, ["Bearer fixture-route"]);
    assert_eq!(body["model"], "query-header");
}

#[test]
fn default_model_and_provider_are_read_as_separate_fields() {
    for (settings, provider, model) in [
        (
            json!({"defaultProvider":"ollama", "defaultModel":"anthropic/fixture"}),
            "ollama",
            "anthropic/fixture",
        ),
        (
            json!({"defaultProvider":"anthropic", "defaultModel":"anthropic/fixture"}),
            "anthropic",
            "anthropic/fixture",
        ),
        (
            json!({"defaultModel":"anthropic/legacy-model"}),
            "anthropic",
            "legacy-model",
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();
        let mut process = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", root.path())
            .env("ANTHROPIC_API_KEY", "fixture")
            .args(["--mode", "rpc", "--no-session", "--no-mcp", "--offline"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        process.stdin.take().unwrap().write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"new\",\"type\":\"new_session\"}\n{\"id\":\"after\",\"type\":\"get_state\"}\n").unwrap();
        let output = process.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let events: Vec<Value> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let state = events.iter().find(|event| event["id"] == "state").unwrap();
        assert_eq!(state["data"]["model"]["provider"], provider);
        assert_eq!(state["data"]["model"]["id"], model);
        let after = events.iter().find(|event| event["id"] == "after").unwrap();
        assert_eq!(after["data"]["model"]["provider"], provider);
        assert_eq!(after["data"]["model"]["id"], model);
    }
}

#[test]
fn startup_replaces_only_missing_retired_builtin_defaults() {
    for (settings, credential, models, extra, saved_session_model, expected) in [
        (
            json!({"defaultProvider":"qwen-token-plan-individual-cn","defaultModel":"qwen4-max-preview","defaultThinkingLevel":"off"}),
            "QWEN_TOKEN_PLAN_INDIVIDUAL_CN_API_KEY",
            json!({}),
            vec![],
            None,
            ("qwen-token-plan-individual-cn", "qwen3.8-max", "off"),
        ),
        (
            json!({"defaultProvider":"qwen-token-plan-individual","defaultModel":"qwen4-max-preview","defaultThinkingLevel":"off",
                "enabledModels":["qwen-token-plan-individual/qwen4-max*"]}),
            "QWEN_TOKEN_PLAN_INDIVIDUAL_API_KEY",
            json!({"providers":{"qwen-token-plan-individual":{"modelOverrides":{
                "qwen4-max-preview":{"maxTokens":8192}
            }}}}),
            vec![],
            None,
            ("qwen-token-plan-individual", "qwen4-max", "off"),
        ),
        (
            json!({"defaultProvider":"qwen-token-plan-individual","defaultModel":"qwen4-max-preview","defaultThinkingLevel":"off",
                "enabledModels":["qwen-token-plan-individual/qwen4-max*"]}),
            "QWEN_TOKEN_PLAN_INDIVIDUAL_API_KEY",
            json!({}),
            vec![
                "--endpoint",
                "https://token-plan.ap-southeast-1.maas.aliyuncs.com/compatible-mode/v1/chat/completions",
            ],
            None,
            ("qwen-token-plan-individual", "qwen4-max", "off"),
        ),
        (
            json!({"defaultProvider":"qwen-token-plan","defaultModel":"MiniMax-M2.5","defaultThinkingLevel":"off"}),
            "QWEN_TOKEN_PLAN_TEAM_API_KEY",
            json!({}),
            vec![],
            None,
            ("qwen-token-plan", "qwen3.8-max", "off"),
        ),
        (
            json!({"defaultProvider":"qwen-token-plan-cn","defaultModel":"qwen4-max-preview","defaultThinkingLevel":"off"}),
            "QWEN_TOKEN_PLAN_TEAM_CN_API_KEY",
            json!({"providers":{"qwen-token-plan-cn":{"models":[{"id":"qwen4-max-preview"}]}}}),
            vec![],
            None,
            ("qwen-token-plan-cn", "qwen4-max-preview", "off"),
        ),
        (
            json!({"defaultProvider":"qwen-token-plan-individual","defaultModel":"qwen4-max-preview","defaultThinkingLevel":"off"}),
            "QWEN_TOKEN_PLAN_INDIVIDUAL_API_KEY",
            json!({}),
            vec![
                "--provider",
                "qwen-token-plan-individual",
                "--model",
                "qwen4-max-preview",
            ],
            None,
            ("qwen-token-plan-individual", "qwen4-max-preview", "off"),
        ),
        (
            json!({"defaultProvider":"together","defaultModel":"Prism-ML/Ternary-Bonsai-27B"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec![],
            None,
            ("together", "moonshotai/Kimi-K3", "high"),
        ),
        (
            json!({"defaultProvider":"ant-ling","defaultModel":"Ring-2.6-1T"}),
            "ANT_LING_API_KEY",
            json!({}),
            vec![],
            None,
            ("ant-ling", "Ling-3.1-flash", "high"),
        ),
        (
            json!({"defaultModel":"ant-ling/Ling-2.6-1T","defaultThinkingLevel":"off"}),
            "ANT_LING_API_KEY",
            json!({}),
            vec![],
            None,
            ("ant-ling", "Ling-3.1-flash", "off"),
        ),
        (
            json!({"defaultProvider":"ant-ling","defaultModel":"Ling-2.6-flash"}),
            "GEMINI_API_KEY",
            json!({}),
            vec![],
            None,
            ("google", "gemini-4-argon", "medium"),
        ),
        (
            json!({"defaultProvider":"ant-ling","defaultModel":"Ring-2.6-1T","defaultThinkingLevel":"off"}),
            "ANT_LING_API_KEY",
            json!({"providers":{"ant-ling":{"models":[{"id":"Ring-2.6-1T"}]}}}),
            vec![],
            None,
            ("ant-ling", "Ring-2.6-1T", "off"),
        ),
        (
            json!({"defaultProvider":"ant-ling","defaultModel":"Ring-2.6-1T"}),
            "ANT_LING_API_KEY",
            json!({}),
            vec![
                "--provider",
                "ant-ling",
                "--model",
                "Ring-2.6-1T",
                "--thinking",
                "high",
            ],
            None,
            ("ant-ling", "Ring-2.6-1T", "high"),
        ),
        (
            json!({"defaultProvider":"ant-ling","defaultModel":"private-ling","defaultThinkingLevel":"off"}),
            "ANT_LING_API_KEY",
            json!({}),
            vec![],
            None,
            ("ant-ling", "private-ling", "off"),
        ),
        (
            json!({"defaultProvider":"ant-ling","defaultModel":"Ling-3.2-flash",
                "modelThinkingLevels":{"ant-ling/Ling-3.2-flash":"off"}}),
            "ANT_LING_API_KEY",
            json!({}),
            vec![],
            None,
            ("ant-ling", "Ling-3.2-flash", "off"),
        ),
        (
            json!({"defaultProvider":"ant-ling","defaultModel":"Ling-3.1-flash"}),
            "ANT_LING_API_KEY",
            json!({}),
            vec![],
            Some(("ant-ling", "Ring-2.6-1T", "Ling-3.1-flash")),
            ("ant-ling", "Ling-3.1-flash", "high"),
        ),
        (
            json!({"defaultProvider":"together","defaultModel":"openai/gpt-oss-120b","defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec![],
            None,
            ("together", "moonshotai/Kimi-K3", "off"),
        ),
        (
            json!({"defaultModel":"together/deepseek-ai/DeepSeek-V4-Pro-0813","defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec![],
            None,
            ("together", "moonshotai/Kimi-K3", "off"),
        ),
        (
            json!({"defaultProvider":"together","defaultModel":"MiniMaxAI/MiniMax-M3","defaultThinkingLevel":"off"}),
            "GEMINI_API_KEY",
            json!({}),
            vec![],
            None,
            ("google", "gemini-4-argon", "low"),
        ),
        (
            json!({"defaultProvider":"together","defaultModel":"moonshotai/Kimi-K3","defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec![],
            Some(("together", "thinkingmachines/Inkling", "moonshotai/Kimi-K3")),
            ("together", "moonshotai/Kimi-K3", "off"),
        ),
        (
            json!({"defaultProvider":"together","defaultModel":"thinkingmachines/Inkling","defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({"providers":{"together":{"models":[{"id":"thinkingmachines/Inkling"}]}}}),
            vec![],
            None,
            ("together", "thinkingmachines/Inkling", "off"),
        ),
        (
            json!({"defaultProvider":"together","defaultModel":"openai/gpt-oss-120b","defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec!["--provider", "together", "--model", "openai/gpt-oss-120b"],
            None,
            ("together", "openai/gpt-oss-120b", "off"),
        ),
        (
            json!({"defaultProvider":"together","defaultModel":"thinkingmachines/Inkling","defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec![
                "--provider",
                "together",
                "--model",
                "thinkingmachines/Inkling",
            ],
            None,
            ("together", "thinkingmachines/Inkling", "off"),
        ),
        (
            json!({"defaultProvider":"together","defaultModel":"MiniMaxAI/MiniMax-M3","defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec!["--model", "together/MiniMaxAI/MiniMax-M3:off"],
            None,
            ("together", "MiniMaxAI/MiniMax-M3", "off"),
        ),
        (
            json!({"defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec!["--model", "OPENAI/GPT-OSS-120B"],
            None,
            ("together", "openai/gpt-oss-120b", "off"),
        ),
        (
            json!({"defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec!["--model", "TOGETHER/THINKINGMACHINES/INKLING:off"],
            None,
            ("together", "thinkingmachines/Inkling", "off"),
        ),
        (
            json!({"defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec![
                "--provider",
                "together",
                "--model",
                "THINKINGMACHINES/INKLING",
            ],
            None,
            ("together", "thinkingmachines/Inkling", "off"),
        ),
        (
            json!({"defaultModel":"together/thinkingmachines/Inkling","defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({"providers":{"together":{"baseUrl":"https://fixture.example/v1","apiKey":"fixture"}}}),
            vec![],
            None,
            ("together", "thinkingmachines/Inkling", "off"),
        ),
        (
            json!({"defaultProvider":"together","defaultModel":"thinkingmachines/Inkling","defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({"providers":{"together":{"baseUrl":"https://fixture.example/v1","apiKey":"fixture"}}}),
            vec![],
            Some(("together", "openai/gpt-oss-120b", "openai/gpt-oss-120b")),
            ("together", "thinkingmachines/Inkling", "off"),
        ),
        (
            json!({"defaultProvider":"together","defaultModel":"private/unknown-model","defaultThinkingLevel":"off"}),
            "TOGETHER_API_KEY",
            json!({}),
            vec![],
            None,
            ("together", "private/unknown-model", "off"),
        ),
        (
            json!({"defaultProvider":"groq","defaultModel":"openai/gpt-oss-120b","defaultThinkingLevel":"off"}),
            "GROQ_API_KEY",
            json!({}),
            vec![],
            None,
            ("groq", "openai/gpt-oss-120b", "low"),
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let settings_path = root.path().join("settings.json");
        let models_path = root.path().join("models.json");
        let saved_settings = settings.to_string();
        std::fs::write(&settings_path, &saved_settings).unwrap();
        std::fs::write(&models_path, models.to_string()).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command.env_clear();
        for name in ["PATH", "SystemRoot", "HOME", "USERPROFILE", "TEMP", "TMP"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        if let Some((provider, model, _)) = saved_session_model {
            let path = root.path().join("resume.jsonl");
            let mut session = pi_rs::Session::open(&path).unwrap();
            session
                .select_provider_model(Some(provider), model, None)
                .unwrap();
            session
                .append_user_with_images("saved conversation".into(), vec![], None)
                .unwrap();
            command.arg("--session").arg(path);
        } else {
            command.arg("--no-session");
        }
        let mut process = command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env(credential, "fixture-key")
            .args(["--mode", "rpc", "--no-mcp", "--no-trust", "--offline"])
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        process.stdin.take().unwrap().write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"new\",\"type\":\"new_session\"}\n{\"id\":\"after\",\"type\":\"get_state\"}\n").unwrap();
        let output = process.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{settings}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let events: Vec<Value> = stdout
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(
            events
                .iter()
                .any(|event| event["id"] == "new" && event["success"] == true),
            "{settings}: {stdout}"
        );
        for id in ["state", "after"] {
            let data = &events.iter().find(|event| event["id"] == id).unwrap()["data"];
            assert_eq!(data["model"]["provider"], expected.0, "{settings}: {data}");
            let expected_model = if id == "state" {
                saved_session_model.map_or(expected.1, |(_, _, model)| model)
            } else {
                expected.1
            };
            assert_eq!(data["model"]["id"], expected_model, "{settings}: {data}");
            assert_eq!(data["thinkingLevel"], expected.2, "{settings}: {data}");
        }
        assert_eq!(
            std::fs::read_to_string(&settings_path).unwrap(),
            saved_settings
        );
    }
}

#[test]
fn qwen_token_plan_relay_only_replaces_a_saved_model_after_catalog_confirmation() {
    let individual = "qwen-token-plan-individual";
    let preview = "qwen4-max-preview";
    let current = "qwen4-max";
    let cases = [
        (individual, preview, None, &[][..], None, preview),
        (
            individual,
            preview,
            None,
            &["qwen4-max*"][..],
            None,
            preview,
        ),
        (
            individual,
            preview,
            None,
            &["qwen3.8-max*"][..],
            None,
            "qwen3.8-max",
        ),
        (individual, preview, None, &[current][..], None, current),
        (
            individual,
            preview,
            None,
            &[current, preview][..],
            None,
            preview,
        ),
        (
            individual,
            preview,
            None,
            &[current][..],
            Some("qwen-token-plan-individual/qwen4-max*"),
            preview,
        ),
        (
            individual,
            preview,
            None,
            &[preview][..],
            Some("qwen-token-plan-individual/qwen4-max"),
            current,
        ),
        (
            individual,
            preview,
            Some(current),
            &["qwen4-max*"][..],
            None,
            current,
        ),
        (
            "qwen-token-plan-cn",
            "MiniMax-M2.5",
            None,
            &[],
            None,
            "MiniMax-M2.5",
        ),
        (
            "qwen-token-plan-individual-cn",
            preview,
            Some(preview),
            &["qwen4-max*"],
            None,
            preview,
        ),
        (
            "qwen-token-plan",
            "MiniMax-M2.5",
            Some("MiniMax-M2.5"),
            &[],
            None,
            "MiniMax-M2.5",
        ),
        ("qwen-token-plan", "kimi-k2.5", None, &[], None, "kimi-k2.5"),
        ("qwen-token-plan", "glm-5", None, &[], None, "glm-5"),
        (
            "qwen-token-plan",
            "glm-5",
            Some(current),
            &[],
            None,
            current,
        ),
        (
            "qwen-token-plan",
            "MiniMax-M2.5",
            Some("minimax-m2.5"),
            &[current, "MiniMax-M2.5"],
            None,
            "minimax-m2.5",
        ),
    ];
    let override_cases = [
        (
            individual,
            preview,
            Some("QWEN4-MAX-PREVIEW"),
            &[][..],
            None,
            "QWEN4-MAX-PREVIEW",
        ),
        (
            individual,
            preview,
            None,
            &["qwen4-max*"][..],
            None,
            preview,
        ),
        (
            individual,
            preview,
            None,
            &[current][..],
            Some("qwen-token-plan-individual/qwen4-max*"),
            preview,
        ),
        (
            "qwen-token-plan",
            "MiniMax-M2.5",
            Some("minimax-m2.5"),
            &[current, "MiniMax-M2.5"],
            None,
            "minimax-m2.5",
        ),
    ];
    for ((provider, saved, advertised, scope, cli_scope, expected), max_override) in
        cases.into_iter().map(|case| (case, None)).chain(
            override_cases
                .into_iter()
                .map(|case| (case, Some(8192_u64))),
        )
    {
        let root = tempfile::tempdir().unwrap();
        let mut settings =
            json!({"defaultProvider":provider, "defaultModel":saved, "defaultThinkingLevel":"off"});
        let recased_preview = expected == "QWEN4-MAX-PREVIEW";
        if recased_preview {
            settings["defaultThinkingLevel"] = json!("low");
            settings["modelThinkingLevels"] = json!({(format!("{provider}/{saved}")):"xhigh"});
        }
        if !scope.is_empty() {
            settings["enabledModels"] = json!(
                scope
                    .iter()
                    .map(|pattern| format!("{provider}/{pattern}"))
                    .collect::<Vec<_>>()
            );
        }
        let saved_settings = settings.to_string();
        let path = root.path().join("settings.json");
        std::fs::write(&path, &saved_settings).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        if let Some(max_tokens) = max_override {
            let mut profile = json!({"modelOverrides":{(saved):{"maxTokens":max_tokens}}});
            if recased_preview {
                profile["baseUrl"] = json!(endpoint);
            }
            let profiles = json!({"providers":{(provider):profile}});
            std::fs::write(root.path().join("models.json"), profiles.to_string()).unwrap();
        }
        // Discovery, listing and RPC checks reuse this listener before the
        // prompt. Start its 30-second response deadline with the prompt.
        let (start_prompt, prompt) = std::sync::mpsc::channel::<Instant>();
        let server = std::thread::spawn(move || {
            let mut listed = false;
            let deadline = std::cell::Cell::new(None);
            let keep_waiting = || {
                match prompt.try_recv() {
                    Ok(until) => deadline.set(Some(until)),
                    Err(std::sync::mpsc::TryRecvError::Empty) => {}
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => return false,
                }
                deadline.get().is_none_or(|until| Instant::now() < until)
            };
            handle_proxy_requests_while(listener, keep_waiting, |mut socket, mut reader, first| {
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line.is_empty() || line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                if first.starts_with("GET /v1/models ") {
                    listed = true;
                    let (status, body) = if let Some(id) = advertised {
                        ("200 OK", json!({"data":[{"id":id}]}).to_string())
                    } else {
                        ("404 Not Found", "{}".to_owned())
                    };
                    write!(socket, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                    return None;
                }
                if first.starts_with("GET /api/ps ") {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    return None;
                }
                assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
                let mut data = vec![0; length];
                reader.read_exact(&mut data).unwrap();
                let body: Value = serde_json::from_slice(&data).unwrap();
                let events = concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                );
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
                Some((listed, body))
            })
        });
        let connection = ["--endpoint", endpoint.as_str(), "--api-key", "fixture"];
        let mut selection = connection.to_vec();
        if let Some(scope) = cli_scope {
            selection.extend(["--models", scope]);
        }

        let legacy = match expected {
            "MiniMax-M2.5" | "minimax-m2.5" => {
                Some((None, 196_608_u64, max_override.unwrap_or(32_768)))
            }
            "kimi-k2.5" => Some((None, 262_144, 98_304)),
            "glm-5" => Some((Some("high"), 202_752, 16_384)),
            "qwen4-max-preview" | "QWEN4-MAX-PREVIEW" => {
                Some((Some("xhigh"), 1_000_000, max_override.unwrap_or(393_216)))
            }
            _ => None,
        };
        if cli_scope.is_some() && legacy.is_some() {
            let listing = relay_fixture_cli(root.path(), false)
                .args(connection)
                .args(["--mode", "json", "--list-models", saved])
                .output()
                .unwrap();
            assert!(
                listing.status.success(),
                "{}",
                String::from_utf8_lossy(&listing.stderr)
            );
            for line in String::from_utf8(listing.stdout).unwrap().lines() {
                let row: Value = serde_json::from_str(line).unwrap();
                assert_ne!(row["model"], saved, "{settings}: {row}");
            }
        }
        if advertised == Some("MiniMax-M2.5") {
            let listing = relay_fixture_cli(root.path(), false)
                .args(connection)
                .args(["--list-models", saved])
                .output()
                .unwrap();
            assert!(
                listing.status.success(),
                "{}",
                String::from_utf8_lossy(&listing.stderr)
            );
            let listing = String::from_utf8(listing.stdout).unwrap();
            let row = listing.lines().nth(1).unwrap();
            assert_eq!(
                row.split_whitespace().collect::<Vec<_>>(),
                [provider, saved, "196.6K", "32.8K", "yes", "no"],
                "{listing}"
            );
        }
        if max_override.is_some() && expected != saved {
            let mut explicit = connection.to_vec();
            explicit.extend(["--provider", provider, "--model", expected]);
            let unoverridden_max = if recased_preview { 393_216 } else { 32_768 };
            for state in saved_session_states(saved_model_rpc(root.path(), &explicit, &[])) {
                assert_eq!(state["model"]["id"], expected, "{state}");
                assert_eq!(state["model"]["maxTokens"], unoverridden_max, "{state}");
                if recased_preview {
                    assert_eq!(state["thinkingLevel"], "low", "{state}");
                }
            }
            if recased_preview {
                let qualified = format!("{provider}/{expected}");
                let explicit = ["--model", &qualified, "--api-key", "fixture"];
                for state in saved_session_states(saved_model_rpc(root.path(), &explicit, &[])) {
                    assert_eq!(state["model"]["id"], expected, "{state}");
                    assert_eq!(state["model"]["maxTokens"], unoverridden_max, "{state}");
                    assert_eq!(state["thinkingLevel"], "low", "{state}");
                }
            }
        }
        let rpc = saved_model_rpc(root.path(), &selection, &[]);
        if provider == individual
            && saved == preview
            && !recased_preview
            && (scope.is_empty() || max_override.is_some() || advertised == Some(current))
        {
            let mut commands = Vec::new();
            for command in [
                json!({"id":"current", "type":"set_model", "provider":provider, "modelId":current}),
                json!({"id":"preview", "type":"set_model", "provider":provider, "modelId":preview}),
                json!({"id":"state", "type":"get_state"}),
            ] {
                writeln!(commands, "{command}").unwrap();
            }
            let output = relay_fixture_rpc(root.path(), &selection, &[], &commands);
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let events: Vec<Value> = String::from_utf8_lossy(&output.stdout)
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let response = |id| events.iter().find(|event| event["id"] == id).unwrap();
            assert_eq!(response("current")["success"], true, "{events:?}");
            assert_eq!(
                response("preview")["success"],
                advertised.is_none(),
                "{events:?}"
            );
            if let Some(max_tokens) = max_override {
                assert_eq!(response("preview")["data"]["maxTokens"], max_tokens);
            }
            assert_eq!(response("state")["data"]["model"]["id"], expected);
        }
        let mut print = relay_fixture_cli(root.path(), false);
        print.args(selection);
        if legacy.is_some() {
            print.args([
                "--thinking",
                "high",
                "--tools",
                "read",
                "--max-output-tokens",
                "20000",
                "--output-budget",
                "20000",
            ]);
        }
        start_prompt
            .send(Instant::now() + Duration::from_secs(30))
            .unwrap();
        let output = print.args(["--print", "hello"]).output().unwrap();
        assert!(
            output.status.success(),
            "{settings}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
        let (listed, body) = server.join().unwrap();
        assert!(listed, "{settings}");
        assert_eq!(body["model"], expected, "{settings}");
        if let Some((effort, _, max_tokens)) = legacy {
            assert_eq!(body["enable_thinking"], true, "{expected}: {body}");
            assert_eq!(body.get("reasoning_effort").and_then(Value::as_str), effort);
            assert!(body.get("thinking_budget").is_none(), "{expected}: {body}");
            assert_eq!(
                body["max_tokens"],
                max_tokens.min(20_000),
                "{expected}: {body}"
            );
            assert!(body.get("store").is_none(), "{expected}: {body}");
            assert_eq!(body["messages"][0]["role"], "system");
            assert_eq!(body["tools"][0]["function"]["strict"], true);
        }
        for state in saved_session_states(rpc) {
            if recased_preview {
                assert_eq!(state["thinkingLevel"], "xhigh", "{state}");
            }
            let model = &state["model"];
            assert_eq!(model["provider"], provider, "{settings}");
            assert_eq!(model["id"], expected, "{settings}");
            if let Some((_, context_window, max_tokens)) = legacy {
                assert_eq!(model["api"], "openai-completions");
                assert_eq!(model["reasoning"], true, "{model}");
                assert_eq!(model["contextWindow"], context_window, "{model}");
                assert_eq!(model["maxTokens"], max_tokens, "{model}");
            }
        }
        assert_eq!(std::fs::read_to_string(path).unwrap(), saved_settings);
    }
}

#[test]
fn qwen_relay_unlisted_model_keeps_its_tag_with_explicit_thinking() {
    for (thinking, expected) in [(Some("off"), "relay-only:low"), (None, "relay-only")] {
        let root = tempfile::tempdir().unwrap();
        // Exercise custom endpoint fallback when the local catalog cannot be read.
        std::fs::write(root.path().join("models.json"), "{").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let mut flags = vec![
            "--provider",
            "qwen-token-plan-individual",
            "--endpoint",
            endpoint.as_str(),
            "--api-key",
            "fixture",
            "--model",
            "relay-only:low",
        ];
        if let Some(level) = thinking {
            flags.extend(["--thinking", level]);
        }
        let (_, _, body) = qwen_relay_print_request(root.path(), &flags, listener, &["qwen4-max"]);
        assert_eq!(body["model"], expected, "{flags:?}: {body}");
    }
}

#[test]
fn qwen_relay_explicit_model_prefers_exact_tag_to_thinking_suffix() {
    let provider = "qwen-token-plan-individual";
    let base = "qwen4-max-preview";
    let tag = "qwen4-max-preview:high";
    let thinking_reference = "qwen4-max-preview:xhigh";
    for (configured, qualified, advertised) in [
        (true, false, None),
        (false, false, Some(tag)),
        (true, true, None),
        (false, true, Some(tag)),
        (false, false, Some(base)),
        (false, true, Some(base)),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let mut providers = json!({"ollama":{"baseUrl":"http://127.0.0.1:1/v1"}});
        if configured {
            providers[provider] = json!({"models":[{"id":tag,"reasoning":true}]});
        }
        if advertised == Some(base) {
            providers[provider]["modelOverrides"] =
                json!({(thinking_reference):{"reasoning":true}});
            providers[provider]["headers"] = json!({"Authorization":"Bearer fixture"});
        }
        if qualified {
            providers[provider]["baseUrl"] = json!(endpoint);
        }
        std::fs::write(
            root.path().join("settings.json"),
            json!({"defaultThinkingLevel":"low"}).to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":providers}).to_string(),
        )
        .unwrap();
        let server =
            advertised.map(|id| qwen_relay_catalog_fixture(listener, vec![Some(vec![id])]));
        let (model, expected_id, expected_thinking) = if advertised == Some(base) {
            (thinking_reference, base, "xhigh")
        } else {
            (tag, tag, "low")
        };
        let qualified_model = format!("{provider}/{model}");
        let reference = if qualified {
            qualified_model.as_str()
        } else {
            model
        };
        let mut flags = vec!["--api-key", "fixture", "--model", reference];
        if !qualified {
            flags.extend(["--provider", provider, "--endpoint", endpoint.as_str()]);
        }
        if advertised.is_some() {
            flags.extend(["--models", reference]);
        }
        for state in saved_session_states(saved_model_rpc(root.path(), &flags, &[])) {
            assert_eq!(state["model"]["provider"], provider, "{flags:?}: {state}");
            assert_eq!(state["model"]["id"], expected_id, "{flags:?}: {state}");
            assert_eq!(
                state["thinkingLevel"], expected_thinking,
                "{flags:?}: {state}"
            );
        }
        if let Some(server) = server {
            server.join().unwrap();
        }
    }
}

#[test]
fn qwen_relay_prefixed_model_id_reaches_chat_request() {
    enum Scope {
        Flag,
        Settings,
        None,
    }

    enum Route {
        Inferred,
        Provider,
        Endpoint,
    }
    enum Catalog {
        Full,
        Both,
        Configured,
        ConfiguredAndShort,
        Base,
        BundledBase,
        ConfiguredBase,
        ConfiguredBaseAndTag,
        ConfiguredBaseInheritedRoute,
        ConfiguredBaseSameRoute,
        ConfiguredBaseAndAdvertisedRoute,
        OverriddenBase,
    }

    let international = "qwen-token-plan-individual";
    let china = "qwen-token-plan-individual-cn";
    for (provider, route, scope, catalog, suffix) in [
        (
            international,
            Route::Inferred,
            Scope::Flag,
            Catalog::Full,
            ":high",
        ),
        (
            china,
            Route::Inferred,
            Scope::Settings,
            Catalog::Both,
            ":high",
        ),
        (
            international,
            Route::Endpoint,
            Scope::Flag,
            Catalog::Full,
            ":high",
        ),
        (
            china,
            Route::Provider,
            Scope::None,
            Catalog::Configured,
            ":high",
        ),
        (
            china,
            Route::Inferred,
            Scope::Settings,
            Catalog::ConfiguredAndShort,
            ":high",
        ),
        (
            international,
            Route::Inferred,
            Scope::Flag,
            Catalog::ConfiguredAndShort,
            ":prod",
        ),
        (
            international,
            Route::Inferred,
            Scope::Flag,
            Catalog::ConfiguredAndShort,
            "",
        ),
        (
            international,
            Route::Inferred,
            Scope::Flag,
            Catalog::Base,
            ":xhigh",
        ),
        (
            international,
            Route::Endpoint,
            Scope::Flag,
            Catalog::Base,
            ":xhigh",
        ),
        (
            international,
            Route::Endpoint,
            Scope::Flag,
            Catalog::BundledBase,
            ":xhigh",
        ),
        (
            international,
            Route::Inferred,
            Scope::Settings,
            Catalog::BundledBase,
            "",
        ),
        (
            international,
            Route::Provider,
            Scope::Flag,
            Catalog::ConfiguredBase,
            "",
        ),
        (
            international,
            Route::Provider,
            Scope::Flag,
            Catalog::ConfiguredBase,
            ":xhigh",
        ),
        (
            international,
            Route::Provider,
            Scope::Flag,
            Catalog::ConfiguredBaseAndTag,
            ":xhigh",
        ),
        (
            international,
            Route::Provider,
            Scope::Flag,
            Catalog::ConfiguredBaseInheritedRoute,
            "",
        ),
        (
            international,
            Route::Provider,
            Scope::Flag,
            Catalog::ConfiguredBaseSameRoute,
            ":high",
        ),
        (
            international,
            Route::Endpoint,
            Scope::Flag,
            Catalog::ConfiguredBase,
            ":xhigh",
        ),
        (
            international,
            Route::Provider,
            Scope::Flag,
            Catalog::ConfiguredBaseAndAdvertisedRoute,
            ":xhigh",
        ),
        (
            international,
            Route::Inferred,
            Scope::Flag,
            Catalog::OverriddenBase,
            ":xhigh",
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let configured_base = matches!(
            catalog,
            Catalog::ConfiguredBase
                | Catalog::ConfiguredBaseAndTag
                | Catalog::ConfiguredBaseInheritedRoute
                | Catalog::ConfiguredBaseSameRoute
                | Catalog::ConfiguredBaseAndAdvertisedRoute
        );
        let use_configured_route =
            matches!(catalog, Catalog::ConfiguredBase) && !matches!(route, Route::Endpoint);
        let preserve_base = (configured_base && !matches!(catalog, Catalog::ConfiguredBaseAndTag))
            || matches!(catalog, Catalog::OverriddenBase);
        let requires_project = matches!(
            catalog,
            Catalog::ConfiguredBaseInheritedRoute
                | Catalog::ConfiguredBaseSameRoute
                | Catalog::OverriddenBase
        );
        let base = if configured_base
            || matches!(catalog, Catalog::BundledBase | Catalog::OverriddenBase)
        {
            "qwen4-max"
        } else if suffix.is_empty() {
            "relay-custom"
        } else {
            "qwen4-max-preview"
        };
        let advertised_base = base.to_ascii_uppercase();
        let tag = format!("{base}{suffix}");
        let full_id = format!(
            "{}/{}",
            provider.to_ascii_uppercase(),
            tag.to_ascii_uppercase()
        );
        let reference = format!("{provider}/{tag}");
        let mut settings = json!({"defaultThinkingLevel":"low"});
        if matches!(scope, Scope::Settings) {
            settings["enabledModels"] = json!([reference]);
        }
        std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();

        // Supply wire capabilities without putting the discovered IDs in the configured catalog.
        let reasoning = json!({
            "reasoning":true,
            "compat":{"thinkingFormat":"qwen","supportsReasoningEffort":true},
            "thinkingLevelMap":{"low":"low","high":"high"},
        });
        let mut profile = json!({"modelOverrides":{(full_id.as_str()):reasoning}});
        if !matches!(catalog, Catalog::BundledBase) {
            profile["modelOverrides"][tag.as_str()] = reasoning.clone();
        }
        if matches!(catalog, Catalog::BundledBase) {
            let mut advertised_reasoning = reasoning.clone();
            advertised_reasoning["thinkingLevelMap"]["xhigh"] = json!("xhigh");
            profile["modelOverrides"][advertised_base.as_str()] = advertised_reasoning;
        }
        if !matches!(route, Route::Endpoint) {
            profile["baseUrl"] = json!(endpoint);
        }
        if matches!(catalog, Catalog::Configured | Catalog::ConfiguredAndShort) {
            profile["models"] = json!([{"id":full_id}]);
        }
        if configured_base {
            let address = listener.local_addr().unwrap();
            let alternate_url = format!("http://{address}/configured/v1");
            let mut model = reasoning.clone();
            model["id"] = json!(base);
            match catalog {
                Catalog::ConfiguredBaseInheritedRoute
                | Catalog::ConfiguredBaseAndAdvertisedRoute => {}
                Catalog::ConfiguredBaseSameRoute => {
                    model["baseUrl"] = json!(format!("http://{address}/v1/"));
                }
                _ => model["baseUrl"] = json!(alternate_url),
            }
            model["thinkingLevelMap"]["xhigh"] = json!("xhigh");
            if requires_project {
                model["headers"] = json!({"X-Project":"selected"});
            }
            let mut models = vec![model];
            if matches!(catalog, Catalog::ConfiguredBaseSameRoute) {
                models.insert(0, json!({"id":advertised_base}));
            }
            if matches!(catalog, Catalog::ConfiguredBaseAndAdvertisedRoute) {
                let mut alternate = reasoning.clone();
                alternate["id"] = json!(advertised_base);
                alternate["baseUrl"] = json!(alternate_url);
                models.push(alternate);
            }
            profile["models"] = json!(models);
            if !matches!(route, Route::Endpoint) {
                profile["apiKey"] = json!("fixture");
            }
        }
        if matches!(catalog, Catalog::OverriddenBase) {
            let mut model = reasoning.clone();
            model["headers"] = json!({"X-Project":"selected"});
            model["thinkingLevelMap"]["xhigh"] = json!("xhigh");
            profile["modelOverrides"][base] = model;
        }
        if preserve_base {
            let mut alternate = reasoning.clone();
            alternate["thinkingLevelMap"] = json!({"low":"medium","high":null,"xhigh":"max"});
            if requires_project {
                alternate["headers"] = json!({"X-Project":"advertised"});
            }
            profile["modelOverrides"][advertised_base.as_str()] = alternate;
        }
        let models = json!({"providers":{
            (provider):profile,
            "ollama":{"baseUrl":"http://127.0.0.1:1/v1"},
        }});
        std::fs::write(root.path().join("models.json"), models.to_string()).unwrap();

        let advertised = match catalog {
            Catalog::Full | Catalog::Configured => json!([{"id":full_id}]),
            Catalog::Both => json!([{"id":full_id}, {"id":tag}, {"id":advertised_base}]),
            Catalog::ConfiguredAndShort => json!([{"id":tag}]),
            Catalog::Base
            | Catalog::BundledBase
            | Catalog::ConfiguredBase
            | Catalog::ConfiguredBaseInheritedRoute
            | Catalog::ConfiguredBaseSameRoute
            | Catalog::OverriddenBase => json!([{"id":advertised_base}]),
            Catalog::ConfiguredBaseAndTag => json!([{"id":advertised_base}, {"id":full_id}]),
            Catalog::ConfiguredBaseAndAdvertisedRoute => {
                json!([{"id":advertised_base}, {"id":base}])
            }
        };
        let server = std::thread::spawn(move || {
            let mut listed = false;
            handle_proxy_requests(listener, |mut socket, mut reader, first| {
                let mut length = 0;
                let mut project = None;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line.is_empty() || line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':') {
                        if name.eq_ignore_ascii_case("content-length") {
                            length = value.trim().parse().unwrap();
                        } else if name.eq_ignore_ascii_case("x-project") {
                            project = Some(value.trim().to_owned());
                        }
                    }
                }
                if first.starts_with("GET /v1/models ") {
                    listed = true;
                    let body = json!({"data":advertised}).to_string();
                    write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                    return None;
                }
                if first.starts_with("GET ") {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    return None;
                }
                let configured_route = first.starts_with("POST /configured/v1/chat/completions ");
                assert!(
                    configured_route || first.starts_with("POST /v1/chat/completions "),
                    "{first}"
                );
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let request: Value = serde_json::from_slice(&body).unwrap();
                let accepts_model = if configured_route {
                    configured_base && request["model"] == base
                } else {
                    (preserve_base && request["model"] == base)
                        || advertised
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|model| model["id"] == request["model"])
                };
                let status = if requires_project && project.as_deref() != Some("selected") {
                    Some("403 Forbidden")
                } else if !accepts_model {
                    Some("404 Not Found")
                } else {
                    None
                };
                if let Some(status) = status {
                    write!(
                        socket,
                        "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                    .unwrap();
                    return Some((listed, configured_route, request, project));
                }
                let events = concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                );
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
                Some((listed, configured_route, request, project))
            })
        });

        let mut command = relay_fixture_cli(root.path(), false);
        command.args(["--model", &reference]);
        if !matches!(route, Route::Inferred) {
            command.args(["--provider", provider]);
        }
        if matches!(route, Route::Endpoint) {
            command.args(["--endpoint", &endpoint]);
        }
        if provider == china {
            command.env("PI_RS_MODEL_TOKEN", "fixture");
        } else {
            command.args(["--api-key", "fixture"]);
        }
        if matches!(scope, Scope::Flag) {
            command.args(["--models", &reference]);
        }
        let output = command.args(["--print", "hello"]).output().unwrap();
        assert!(
            output.status.success(),
            "{command:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
        let (listed, configured_route, request, project) = server.join().unwrap();
        if !matches!(scope, Scope::None) {
            assert!(listed, "{command:?}");
        }
        assert_eq!(configured_route, use_configured_route, "{command:?}");
        let (expected_id, expected_effort) = match catalog {
            Catalog::Full | Catalog::Configured | Catalog::ConfiguredBaseAndTag => {
                (full_id.as_str(), "low")
            }
            Catalog::ConfiguredBaseAndAdvertisedRoute | Catalog::OverriddenBase => (base, "xhigh"),
            Catalog::ConfiguredBase => (base, if suffix.is_empty() { "low" } else { "xhigh" }),
            Catalog::ConfiguredBaseInheritedRoute => (base, "low"),
            Catalog::ConfiguredBaseSameRoute => (base, "high"),
            Catalog::Both | Catalog::ConfiguredAndShort => (tag.as_str(), "low"),
            Catalog::BundledBase if suffix.is_empty() => (advertised_base.as_str(), "low"),
            Catalog::Base | Catalog::BundledBase => (advertised_base.as_str(), "xhigh"),
        };
        assert_eq!(request["model"], expected_id, "{command:?}: {request}");
        assert_eq!(
            project.as_deref(),
            requires_project.then_some("selected"),
            "{command:?}"
        );
        assert_eq!(request["enable_thinking"], true, "{command:?}: {request}");
        assert_eq!(
            request["reasoning_effort"], expected_effort,
            "{command:?}: {request}"
        );
    }
}

#[test]
fn qwen_relay_explicit_model_spelling_controls_request_headers() {
    let provider = "qwen-token-plan-individual";
    for (reference, advertised_ids, expected_id, expected_project) in [
        ("QWEN4-MAX", &["QWEN4-MAX"][..], "QWEN4-MAX", None),
        (
            "qwen-token-plan-individual/QWEN4-MAX:high",
            &["QWEN4-MAX"],
            "QWEN4-MAX",
            None,
        ),
        (
            "qwen-token-plan-individual/QWEN4-MAX",
            &["qwen4-Max", "qwen-token-plan-individual/QWEN4-MAX"],
            "qwen-token-plan-individual/QWEN4-MAX",
            None,
        ),
        (
            "qwen-token-plan-individual/QWEN4-MAX:high ",
            &["QWEN4-MAX"],
            "QWEN4-MAX",
            None,
        ),
        ("  QWEN4-MAX:high  ", &["QWEN4-MAX"], "QWEN4-MAX", None),
        ("qwen4-max", &["QWEN4-MAX"], "qwen4-max", Some("selected")),
        ("Qwen4-Max", &["QWEN4-MAX"], "qwen4-max", Some("selected")),
        ("Qwen4 Max", &["QWEN4-MAX"], "qwen4-max", Some("selected")),
        (
            "Qwen4 Ma:high",
            &["QWEN4-MAX"],
            "qwen4-max",
            Some("selected"),
        ),
        ("relay-unlisted", &["QWEN4-MAX"], "relay-unlisted", None),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let models = json!({"providers":{
            (provider):{
                "baseUrl":base_url,
                "models":[{"id":"qwen4-max","name":"Qwen4 Max","headers":{"X-Project":"selected"}}]
            },
            "ollama":{"baseUrl":"http://127.0.0.1:1/v1"},
        }});
        std::fs::write(root.path().join("models.json"), models.to_string()).unwrap();

        let advertised: Vec<_> = advertised_ids.iter().map(|id| json!({"id": id})).collect();
        let catalog = json!({"data": advertised}).to_string();
        let server = std::thread::spawn(move || {
            let mut listed = false;
            handle_proxy_requests(listener, |mut socket, mut reader, first| {
                let mut length = 0;
                let mut project = None;
                for line in reader.by_ref().lines().map(std::result::Result::unwrap) {
                    if line.is_empty() {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':') {
                        if name.eq_ignore_ascii_case("content-length") {
                            length = value.trim().parse().unwrap();
                        } else if name.eq_ignore_ascii_case("x-project") {
                            assert!(project.replace(value.trim().to_owned()).is_none());
                        }
                    }
                }
                if first.starts_with("GET /v1/models ") {
                    listed = true;
                    write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{catalog}", catalog.len()).unwrap();
                    return None;
                }
                if first.starts_with("GET ") {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    return None;
                }
                assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let request: Value = serde_json::from_slice(&body).unwrap();
                let events = concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                );
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
                Some((listed, request, project))
            })
        });

        let output = relay_fixture_cli(root.path(), false)
            .args([
                "--provider",
                provider,
                "--api-key",
                "fixture",
                "--models",
                "qwen4-max",
                "--model",
                reference,
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{reference}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (listed, request, project) = server.join().unwrap();
        assert!(listed, "{reference}");
        assert_eq!(request["model"], expected_id, "{reference}: {request}");
        assert_eq!(project.as_deref(), expected_project, "{reference}");
    }
}

#[test]
fn explicit_qwen_model_binds_the_inline_key_to_its_exact_route() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const KEY: &str = "fixture-inline-key";
    const PRIMARY: &str = "qwen4-max";
    const ALTERNATE: &str = "QWEN4-MAX";

    for (id, explicit_provider, pinned, listing_status, route, expected_project) in [
        (PRIMARY, false, false, Some(200), "/v1", Some("primary")),
        (PRIMARY, false, false, Some(503), "/v1", Some("primary")),
        (PRIMARY, true, false, Some(503), "/v1", Some("primary")),
        (
            ALTERNATE,
            true,
            false,
            None,
            "/alternate/v1",
            Some("alternate"),
        ),
        (PRIMARY, true, true, Some(200), "/pinned/v1", None),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let pinned_endpoint = format!("{origin}/pinned/v1/chat/completions");
        let profiles = json!({"providers": {
            (PROVIDER): {
                "baseUrl": format!("{origin}/v1"),
                "headers": {"X-Project": "primary"},
                "models": [{
                    "id": ALTERNATE,
                    "baseUrl": format!("{origin}/alternate/v1"),
                    "headers": {"X-Project": "alternate"},
                }],
            },
            "ollama": {"baseUrl": "http://127.0.0.1:1/v1"}
        }});
        std::fs::write(root.path().join("models.json"), profiles.to_string()).unwrap();

        let server = std::thread::spawn(move || {
            let mut listed = false;
            handle_proxy_requests(listener, |mut socket, mut reader, first| {
                let mut headers = std::collections::BTreeMap::new();
                for line in reader.by_ref().lines().map(std::result::Result::unwrap) {
                    if line.is_empty() {
                        break;
                    }
                    let (name, value) = line.split_once(':').unwrap();
                    headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
                }
                if first.starts_with("GET ") {
                    let expected = format!("GET {route}/models ");
                    if !first.starts_with(&expected) {
                        write!(socket, "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                        return None;
                    }
                    assert_eq!(headers["authorization"], format!("Bearer {KEY}"));
                    let (status, body) = match listing_status {
                        Some(503) => ("503 Service Unavailable", String::new()),
                        Some(200) => ("200 OK", json!({"data": [{"id": PRIMARY}]}).to_string()),
                        _ => panic!("unexpected model lookup: {first}"),
                    };
                    write!(socket, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                    listed = true;
                    return None;
                }

                assert!(
                    first.starts_with(&format!("POST {route}/chat/completions ")),
                    "{first}"
                );
                assert_eq!(headers["authorization"], format!("Bearer {KEY}"));
                assert_eq!(
                    headers.get("x-project").map(String::as_str),
                    expected_project
                );
                let mut body = vec![0; headers["content-length"].parse().unwrap()];
                reader.read_exact(&mut body).unwrap();
                let request: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(request["model"], id);
                let events = concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                );
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
                Some(listed)
            })
        });

        let reference = format!("{PROVIDER}/{id}");
        let mut command = relay_fixture_cli(root.path(), false);
        command.args(["--api-key", KEY, "--model", &reference]);
        if explicit_provider {
            command.args(["--provider", PROVIDER]);
        }
        if pinned {
            command.args(["--endpoint", &pinned_endpoint]);
        }
        if listing_status.is_some() {
            command.args(["--models", &reference]);
        }
        let output = command
            .args([
                "--model-timeout-secs",
                "5",
                "--no-extensions",
                "--no-tools",
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{reference} via {route}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stdout, b"fixture answer\n");
        assert_eq!(server.join().unwrap(), listing_status.is_some());
    }
}

#[test]
fn explicit_qwen_model_rejects_an_ambiguous_route_without_using_the_key() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    for alternate in [
        json!({"id": "QWEN4-MAX", "baseUrl": format!("{origin}/alternate/v1")}),
        json!({"id": "QWEN4-MAX", "headers": {"Authorization": "Bearer fixture-alternate"}}),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers": {"qwen-token-plan-individual": {
                "baseUrl": format!("{origin}/v1"),
                "models": [alternate],
            }}})
            .to_string(),
        )
        .unwrap();

        let output = relay_fixture_cli(root.path(), false)
            .args([
                "--api-key",
                "fixture-inline-key",
                "--model",
                "qwen-token-plan-individual/Qwen4-Max",
                "--model-timeout-secs",
                "1",
                "--no-extensions",
                "--no-tools",
                "--print",
                "hello",
            ])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("is ambiguous for qwen-token-plan-individual"),
            "{stderr}"
        );
        assert!(stderr.contains("QWEN4-MAX, qwen4-max"), "{stderr}");
        assert!(matches!(
            listener.accept(),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
        ));
    }
}

#[test]
fn qwen_relay_folded_id_requires_an_exact_spelling_across_model_override_accounts() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const BUNDLED: &str = "qwen3.6-flash";
    const ADVERTISED: &str = "QWEN3.6-FLASH";

    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{
            (PROVIDER): {
                "baseUrl":base,
                "apiKey":"fixture-account-a",
                "modelOverrides":{
                    (BUNDLED):{"headers":{"Authorization":"Bearer fixture-account-b"}}
                }
            },
            "ollama":{"baseUrl":"http://127.0.0.1:1/v1"}
        }})
        .to_string(),
    )
    .unwrap();

    let listed =
        qwen_relay_catalog_fixture(listener.try_clone().unwrap(), vec![Some(vec![ADVERTISED])]);
    let output = relay_fixture_cli(root.path(), false)
        .args([
            "--provider",
            PROVIDER,
            "--models",
            BUNDLED,
            "--model",
            "Qwen3.6-Flash",
            "--model-timeout-secs",
            "2",
            "--no-extensions",
            "--no-tools",
            "--print",
            "hello",
        ])
        .output()
        .unwrap();
    listed.join().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(
        stderr.contains("QWEN3.6-FLASH, qwen3.6-flash") && stderr.contains("is ambiguous"),
        "{stderr}"
    );
    listener.set_nonblocking(true).unwrap();
    assert!(matches!(
        listener.accept(),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
    ));

    for (id, expected_token) in [
        (BUNDLED, "Bearer fixture-account-b"),
        (ADVERTISED, "Bearer fixture-account-a"),
    ] {
        let (_, authorization, body) = qwen_relay_print_request(
            root.path(),
            &["--provider", PROVIDER, "--models", BUNDLED, "--model", id],
            listener.try_clone().unwrap(),
            &[ADVERTISED],
        );
        assert_eq!(body["model"], id);
        assert_eq!(authorization.as_deref(), Some(expected_token));
    }
}

#[test]
fn qwen_relay_advertised_spelling_keeps_bundled_limits_in_print_rpc_and_resume() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const BUNDLED: &str = "qwen3.6-flash";
    const ADVERTISED: &str = "QWEN3.6-FLASH";
    const NEW_SPELLING: &str = "Qwen3.6-Flash";

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().canonicalize().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    std::fs::write(
        workspace.join("models.json"),
        json!({"providers":{
            (PROVIDER):{"baseUrl":base,"apiKey":"fixture"},
            "ollama":{"baseUrl":"http://127.0.0.1:1/v1"}
        }})
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        workspace.join("settings.json"),
        json!({"defaultProvider":PROVIDER,"defaultModel":"qwen3.7-plus"}).to_string(),
    )
    .unwrap();

    let explicit = [
        "--provider",
        PROVIDER,
        "--models",
        BUNDLED,
        "--model",
        BUNDLED,
        "--max-output-tokens",
        "100000",
        "--thinking",
        "high",
    ];
    let listed =
        qwen_relay_catalog_fixture(listener.try_clone().unwrap(), vec![Some(vec![ADVERTISED])]);
    for state in saved_session_states(saved_model_rpc(&workspace, &explicit, &[])) {
        assert_eq!(state["model"]["id"], ADVERTISED, "{state}");
        assert_eq!(state["model"]["maxTokens"], 65_536, "{state}");
    }
    listed.join().unwrap();

    let history = workspace.join("alias.jsonl");
    let mut print = isolated_cli_command(&workspace);
    print
        .args(["--offline", "--no-trust", "--no-mcp", "--session"])
        .arg(&history);
    let (_, _, body) = qwen_relay_print_request_with_command(
        print,
        &explicit,
        listener.try_clone().unwrap(),
        &[ADVERTISED],
    );
    assert_eq!(body["model"], ADVERTISED, "{body}");
    assert_eq!(body["max_tokens"], 65_536, "{body}");
    assert!(body["thinking_budget"].is_number(), "{body}");
    assert_eq!(
        Session::snapshot(&history).unwrap().model_selection(),
        Some((BUNDLED.into(), Some("high".into())))
    );

    let resume = qwen_relay_resume_command(&workspace, &history);
    let (_, _, body) = qwen_relay_print_request_with_command(
        resume,
        &["--max-output-tokens", "100000"],
        listener,
        &[NEW_SPELLING, "qwen3.7-plus"],
    );
    assert_eq!(body["model"], NEW_SPELLING, "{body}");
    assert_eq!(body["max_tokens"], 65_536, "{body}");
    assert!(body["thinking_budget"].is_number(), "{body}");
}

#[test]
fn qwen_saved_defaults_use_the_advertised_spelling_on_startup_and_new_session() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    for (saved, advertised, expected_saved_level) in [
        ("qwen3.6-flash", "QWEN3.6-FLASH", "high"),
        ("qwen4-max-preview", "QWEN4-MAX-PREVIEW", "xhigh"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers": {
                (PROVIDER): {
                    "baseUrl": base,
                    "apiKey": "fixture-relay",
                    "modelOverrides": {(saved): {"maxTokens": 8192}}
                },
                "ollama": {"baseUrl": "http://127.0.0.1:1/v1"}
            }})
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({
                "defaultProvider": PROVIDER,
                "defaultModel": saved,
                "defaultThinkingLevel": "off",
                "modelThinkingLevels": {(format!("{PROVIDER}/{saved}")): "high"}
            })
            .to_string(),
        )
        .unwrap();
        let first = format!("{PROVIDER}/qwen4-max");
        let scoped = format!("{first},{PROVIDER}/{saved}:low");
        for (flags, expected_level) in [
            (&[][..], expected_saved_level),
            (&["--models", scoped.as_str()][..], "low"),
        ] {
            let listed = qwen_relay_catalog_fixture(
                listener.try_clone().unwrap(),
                vec![Some(vec!["qwen4-max", advertised])],
            );
            for state in saved_session_states(saved_model_rpc(root.path(), flags, &[])) {
                assert_eq!(state["model"]["id"], advertised, "{state}");
                assert_eq!(state["model"]["maxTokens"], 8192, "{state}");
                assert_eq!(state["thinkingLevel"], expected_level, "{state}");
            }
            listed.join().unwrap();
        }

        // The RPC workspace initialization can retry a failed bundled default lookup.
        let failures = if saved == "qwen3.6-flash" {
            vec![None, None]
        } else {
            vec![None]
        };
        let listed = qwen_relay_catalog_fixture(listener.try_clone().unwrap(), failures);
        let output = relay_fixture_rpc(
            root.path(),
            &[],
            &[],
            b"{\"id\":\"state\",\"type\":\"get_state\"}\n",
        );
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let state = String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|event| event["id"] == "state")
            .unwrap();
        assert_eq!(state["data"]["model"]["id"], saved, "{state}");
        assert_eq!(state["data"]["model"]["maxTokens"], 8192, "{state}");
        listed.join().unwrap();

        let (_, authorization, body) =
            qwen_relay_print_request(root.path(), &[], listener, &[advertised]);
        assert_eq!(authorization.as_deref(), Some("Bearer fixture-relay"));
        assert_eq!(body["model"], advertised, "{body}");
        assert_eq!(body["max_tokens"], 8192, "{body}");
    }
}

#[test]
fn qwen_relay_resume_resolves_the_model_selected_after_the_last_request() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const SAVED: &str = "qwen3.6-flash";
    const ADVERTISED: &str = "QWEN3.6-FLASH";
    const LOCAL: &str = "fixture-local";

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().canonicalize().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    std::fs::write(
        workspace.join("settings.json"),
        json!({"defaultProvider":"ollama", "defaultModel":LOCAL}).to_string(),
    )
    .unwrap();
    std::fs::write(
        workspace.join("models.json"),
        json!({"providers": {
            (PROVIDER): {
                "baseUrl": base, "apiKey": "fixture-relay",
                "modelOverrides": {(SAVED): {"maxTokens": 8192}}
            },
            "ollama": {"baseUrl": "http://127.0.0.1:1/v1", "models":[{"id":LOCAL}]}
        }})
        .to_string(),
    )
    .unwrap();

    let history = workspace.join("history.jsonl");
    {
        let mut session = Session::open(&history).unwrap();
        session.set_working_directory(&workspace).unwrap();
        session.select_model(LOCAL, Some("off")).unwrap();
        session.record_request_identity("ollama", LOCAL).unwrap();
        session
            .append_user_with_images("saved conversation".into(), vec![], None)
            .unwrap();
    }

    let catalog =
        qwen_relay_catalog_fixture(listener.try_clone().unwrap(), vec![Some(vec![ADVERTISED])]);
    let scope = format!("ollama/{LOCAL},{PROVIDER}/{SAVED}:low");
    let mut child = isolated_cli_command(&workspace)
        .args(["--offline", "--no-trust", "--no-mcp", "--no-extensions"])
        .args(["--mode", "rpc", "--models", &scope, "--session"])
        .arg(&history)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(
        child.stdin.take().unwrap(),
        "{}",
        json!({"id":"cycle", "type":"cycle_model"})
    )
    .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let cycled = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|event| event["id"] == "cycle")
        .unwrap();
    assert_eq!(cycled["data"]["model"]["id"], ADVERTISED, "{cycled}");
    assert_eq!(cycled["data"]["thinkingLevel"], "low", "{cycled}");
    catalog.join().unwrap();
    assert_eq!(
        Session::snapshot(&history).unwrap().model_selection(),
        Some((SAVED.into(), Some("low".into())))
    );

    let resume = qwen_relay_resume_command(&workspace, &history);
    let (_, authorization, body) =
        qwen_relay_print_request_with_command(resume, &[], listener, &[ADVERTISED]);
    assert_eq!(authorization.as_deref(), Some("Bearer fixture-relay"));
    assert_eq!(body["model"], ADVERTISED, "{body}");
    assert_eq!(body["max_tokens"], 8192, "{body}");
    assert_eq!(body["enable_thinking"], true, "{body}");
    assert!(body["thinking_budget"].is_number(), "{body}");
    assert_eq!(
        Session::snapshot(&history).unwrap().model_selection(),
        Some((SAVED.into(), Some("low".into())))
    );
}

#[test]
fn qwen_saved_models_skip_ambiguous_relay_spellings_without_an_exact_match() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const FALLBACK: &str = "qwen4-max";

    for (saved, upper, title) in [
        ("qwen3.6-flash", "QWEN3.6-FLASH", "Qwen3.6-Flash"),
        (
            "qwen4-max-preview",
            "QWEN4-MAX-PREVIEW",
            "Qwen4-Max-Preview",
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().canonicalize().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(
            workspace.join("settings.json"),
            json!({
                "defaultProvider":PROVIDER, "defaultModel":saved, "defaultThinkingLevel":"off"
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            workspace.join("models.json"),
            json!({"providers": {
                (PROVIDER): {"baseUrl":base, "apiKey":"fixture-relay"}
            }})
            .to_string(),
        )
        .unwrap();
        for (advertised, expected) in [
            (vec![upper, title, FALLBACK], FALLBACK),
            (vec![title, upper, FALLBACK, saved], saved),
        ] {
            let catalog = qwen_relay_catalog_fixture(
                listener.try_clone().unwrap(),
                vec![Some(advertised.clone())],
            );
            for model in saved_model_states(saved_model_rpc(&workspace, &[], &[])) {
                assert_eq!(model["id"], expected, "{advertised:?}: {model}");
            }
            catalog.join().unwrap();

            let history = workspace.join(format!("{expected}.jsonl"));
            {
                let mut session = Session::open(&history).unwrap();
                session.set_working_directory(&workspace).unwrap();
                session
                    .select_provider_model(Some(PROVIDER), saved, Some("low"))
                    .unwrap();
                session
                    .append_user_with_images("saved conversation".into(), vec![], None)
                    .unwrap();
            }
            let resume = qwen_relay_resume_command(&workspace, &history);
            let (_, authorization, body) = qwen_relay_print_request_with_command(
                resume,
                &[],
                listener.try_clone().unwrap(),
                &advertised,
            );
            assert_eq!(authorization.as_deref(), Some("Bearer fixture-relay"));
            assert_eq!(body["model"], expected, "{advertised:?}: {body}");
        }

        let catalog = qwen_relay_catalog_fixture(
            listener.try_clone().unwrap(),
            vec![Some(vec![upper, title])],
        );
        let output = saved_model_rpc(&workspace, &["--provider", PROVIDER], &[]);
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("no model is available"), "{stderr}");
        catalog.join().unwrap();

        let history = workspace.join("exact.jsonl");
        {
            let mut session = Session::open(&history).unwrap();
            session.set_working_directory(&workspace).unwrap();
            session
                .select_provider_model(Some(PROVIDER), upper, Some("low"))
                .unwrap();
            session
                .append_user_with_images("saved conversation".into(), vec![], None)
                .unwrap();
        }
        let resume = qwen_relay_resume_command(&workspace, &history);
        let (_, _, body) =
            qwen_relay_print_request_with_command(resume, &[], listener, &[upper, title]);
        assert_eq!(body["model"], upper, "{body}");
    }
}

#[test]
fn qwen_token_plan_rpc_new_session_uses_confirmed_relay_catalog() {
    let provider = "qwen-token-plan-individual";
    let preview = "qwen4-max-preview";
    let uppercase = "QWEN4-MAX-PREVIEW";
    let current = "qwen4-max";
    for (requested, advertised, scope, expected, level, switch_workspace) in [
        (preview, &[current][..], &[][..], current, "off", false),
        (uppercase, &[current], &[], current, "off", false),
        (preview, &[uppercase], &[], uppercase, "xhigh", false),
        (
            uppercase,
            &[uppercase],
            &[current, preview],
            uppercase,
            "xhigh",
            true,
        ),
        (
            preview,
            &["relay-next"],
            &[preview, "relay-next", current],
            "relay-next",
            "off",
            false,
        ),
        (
            preview,
            &["qwen3.8-max", current],
            &[preview, "qwen4-max:low", "qwen3.8-max:xhigh"],
            current,
            "low",
            false,
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut settings = json!({
            "defaultProvider":provider, "defaultModel":preview, "defaultThinkingLevel":"off"
        });
        if !scope.is_empty() {
            settings["enabledModels"] = json!(
                scope
                    .iter()
                    .map(|id| format!("{provider}/{id}"))
                    .collect::<Vec<_>>()
            );
        }
        if expected == uppercase {
            settings["modelThinkingLevels"] = json!({(format!("{provider}/{preview}")):"xhigh"});
            std::fs::write(
                root.path().join("models.json"),
                json!({"providers":{(provider):{
                    "modelOverrides":{(preview):{"maxTokens":8192}}
                }}})
                .to_string(),
            )
            .unwrap();
        }
        std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let listed = advertised.contains(&requested);
        let mut catalogs = vec![None, Some(advertised.to_vec())];
        if switch_workspace {
            catalogs.extend([None, None]);
        }
        let server = qwen_relay_catalog_fixture(listener, catalogs);
        let mut commands = vec![
            json!({"id":"start", "type":"get_state"}),
            json!({"id":"current", "type":"set_model", "provider":provider, "modelId":current}),
            json!({"id":"requested", "type":"set_model", "provider":provider, "modelId":requested}),
            json!({"id":"new", "type":"new_session"}),
            json!({"id":"after", "type":"get_state"}),
        ];
        if switch_workspace {
            let target = root.path().join("target");
            std::fs::create_dir(&target).unwrap();
            let target_session = root.path().join("target.jsonl");
            Session::open(&target_session)
                .unwrap()
                .set_working_directory(&target)
                .unwrap();
            commands.extend([
                json!({"id":"switch", "type":"switch_session", "sessionPath":target_session}),
                json!({"id":"switched", "type":"get_state"}),
                json!({"id":"new-in-target", "type":"new_session"}),
                json!({"id":"after-switch", "type":"get_state"}),
            ]);
        }
        if advertised == ["qwen3.8-max", current] {
            commands.push(json!({"id":"cycle", "type":"cycle_model"}));
        }
        let events = qwen_relay_rpc_events(root.path(), &endpoint, commands);
        let response = |id| events.iter().find(|event| event["id"] == id).unwrap();
        assert_eq!(
            response("start")["data"]["model"]["id"],
            preview,
            "{events:?}"
        );
        assert_eq!(response("current")["success"], true, "{events:?}");
        assert_eq!(response("requested")["success"], listed, "{events:?}");
        if listed {
            assert_eq!(response("requested")["data"]["id"], requested, "{events:?}");
            assert_eq!(
                response("requested")["data"]["maxTokens"],
                393_216,
                "{events:?}"
            );
        }
        assert_eq!(response("new")["data"]["cancelled"], false, "{events:?}");
        let after = &response("after")["data"];
        assert_eq!(after["model"]["id"], expected, "{events:?}");
        assert_eq!(after["thinkingLevel"], level, "{events:?}");
        if advertised == ["qwen3.8-max", current] {
            let cycled = &response("cycle")["data"];
            assert_eq!(cycled["isScoped"], true, "{events:?}");
            assert_eq!(cycled["model"]["id"], "qwen3.8-max", "{events:?}");
        }
        if expected == uppercase {
            assert_eq!(after["model"]["maxTokens"], 8192, "{events:?}");
        }
        if switch_workspace {
            assert_eq!(response("switch")["data"]["cancelled"], false, "{events:?}");
            assert_eq!(
                response("new-in-target")["data"]["cancelled"],
                false,
                "{events:?}"
            );
            for id in ["switched", "after-switch"] {
                let state = &response(id)["data"];
                assert_eq!(state["model"]["id"], preview, "{events:?}");
                assert_eq!(state["model"]["maxTokens"], 8192, "{events:?}");
                assert_eq!(state["thinkingLevel"], "xhigh", "{events:?}");
            }
        }
        server.join().unwrap();
    }
}

#[test]
fn qwen_token_plan_print_resumes_with_the_relay_spelling_of_the_historical_model() {
    assert_qwen_token_plan_print_relay_resume(
        &[
            "QWEN4-MAX-PREVIEW",
            "QWEN4-MAX-PREVIEW",
            "Qwen4-Max-Preview",
        ],
        None,
    );
}

#[test]
fn qwen_token_plan_print_keeps_imported_model_overrides_after_the_relay_reply() {
    assert_qwen_token_plan_print_relay_resume(&["QWEN4-MAX-PREVIEW"; 2], Some("low"));
}

fn assert_qwen_token_plan_print_relay_resume(
    advertised: &'static [&'static str],
    imported_thinking: Option<&str>,
) {
    let provider = "qwen-token-plan-individual";
    let saved = "qwen4-max-preview";
    let current = "qwen4-max";
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().canonicalize().unwrap();
    let history = workspace.join("history.jsonl");
    if let Some(level) = imported_thinking {
        let source = workspace.join("pi.jsonl");
        let entries = [
            json!({"type":"session","version":3,"cwd":workspace}),
            json!({"type":"message","id":"user","parentId":null,"message":{"role":"user","content":"saved conversation"}}),
            json!({"type":"model_change","id":"model","parentId":"user","provider":provider,"modelId":saved}),
            json!({"type":"thinking_level_change","id":"thinking","parentId":"model","thinkingLevel":level}),
        ];
        let mut file = std::fs::File::create(&source).unwrap();
        for entry in entries {
            writeln!(file, "{entry}").unwrap();
        }
        drop(file);
        let output = isolated_cli_command(&workspace)
            .args(["--offline", "--no-trust", "--no-mcp", "--session"])
            .arg(&history)
            .arg("import")
            .arg(&source)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    } else {
        let mut session = Session::open(&history).unwrap();
        session.set_working_directory(&workspace).unwrap();
        session
            .select_provider_model(Some(provider), saved, None)
            .unwrap();
        session
            .append_user_with_images("saved conversation".into(), vec![], None)
            .unwrap();
    }
    std::fs::write(
        workspace.join("settings.json"),
        json!({
            "defaultProvider":provider, "defaultModel":current, "defaultThinkingLevel":"off",
            "modelThinkingLevels":{(format!("{provider}/{saved}")):"xhigh"},
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        workspace.join("models.json"),
        json!({"providers":{(provider):{"modelOverrides":{(saved):{"maxTokens":8192}}}}})
            .to_string(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = std::thread::spawn(move || {
        let mut listings = Vec::new();
        let mut requests = Vec::new();
        handle_proxy_requests(listener, |mut socket, mut reader, first| {
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.is_empty() || line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            if first.starts_with("GET /v1/models ") {
                let mut models = vec![json!({"id":current})];
                if let Some(&id) = advertised.get(requests.len()) {
                    listings.push(id);
                    models.push(json!({"id":id}));
                }
                let body = json!({"data":models}).to_string();
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                return None;
            }
            if first.starts_with("GET /api/ps ") {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                return None;
            }
            assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let events = concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n",
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
            requests.push(serde_json::from_slice::<Value>(&body).unwrap());
            (requests.len() == advertised.len() + 1)
                .then(|| (std::mem::take(&mut listings), std::mem::take(&mut requests)))
        })
    });
    for session_mode in
        std::iter::repeat_n("--resume=history.jsonl", advertised.len()).chain(["--no-session"])
    {
        let output = isolated_cli_command(&workspace)
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--endpoint",
                &endpoint,
                "--api-key",
                "fixture",
                "--max-output-tokens",
                "20000",
                "--output-budget",
                "20000",
                "--print",
                session_mode,
                "続けて",
            ])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{session_mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("fixture answer"));
    }

    let (listings, requests) = server.join().unwrap();
    assert_eq!(listings.as_slice(), advertised);
    for (body, &model) in requests.iter().zip(advertised) {
        assert_eq!(body["model"], model, "{body}");
        assert_eq!(body["max_tokens"], 8192, "{body}");
        assert_eq!(body["enable_thinking"], true, "{body}");
        assert_eq!(
            body["reasoning_effort"],
            imported_thinking.unwrap_or("xhigh"),
            "{body}"
        );
    }
    let fresh = requests.last().unwrap();
    assert_eq!(fresh["model"], current, "{fresh}");
    assert_eq!(fresh["max_tokens"], 20_000, "{fresh}");
    assert_eq!(fresh["enable_thinking"], false, "{fresh}");
    assert!(fresh.get("reasoning_effort").is_none(), "{fresh}");
}

#[tokio::test]
async fn qwen_token_plan_rpc_live_thinking_keeps_the_advertised_image_profile() {
    use base64::Engine;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    const PROVIDER: &str = "qwen-token-plan-individual";
    const SAVED: &str = "qwen4-max-preview";
    const ADVERTISED: &str = "QWEN4-MAX-PREVIEW";

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().canonicalize().unwrap();
    let journal = workspace.join("history.jsonl");
    {
        let mut session = Session::open(&journal).unwrap();
        session.set_working_directory(&workspace).unwrap();
        session
            .select_provider_model(Some(PROVIDER), SAVED, Some("xhigh"))
            .unwrap();
        session
            .append_user_with_images("saved conversation".into(), vec![], None)
            .unwrap();
    }
    image::RgbImage::new(40, 20)
        .save(workspace.join("fixture.png"))
        .unwrap();
    std::fs::write(
        workspace.join("settings.json"),
        json!({"defaultProvider":PROVIDER, "defaultModel":"qwen4-max"}).to_string(),
    )
    .unwrap();
    std::fs::write(
        workspace.join("models.json"),
        json!({"providers":{(PROVIDER):{"modelOverrides":{
            (SAVED):{"inputLimits":{"images":{"resize":{"maxWidth":64}}}},
            (ADVERTISED):{"inputLimits":{"images":{"resize":{"maxWidth":16}}}}
        }}}})
        .to_string(),
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let (started, first_request) = tokio::sync::oneshot::channel();
    let (release, thinking_changed) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let mut started = Some(started);
        handle_proxy_requests(listener, |mut socket, mut reader, first| {
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.is_empty() || line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let (content_type, response) = if first.starts_with("GET /v1/models ") {
                (
                    "application/json",
                    json!({"data":[{"id":ADVERTISED}, {"id":"qwen4-max"}]}).to_string(),
                )
            } else if first.starts_with("GET /api/ps ") {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                return None;
            } else {
                assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let request: Value = serde_json::from_slice(&body).unwrap();
                let Some(started) = started.take() else {
                    let events = concat!(
                        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\n",
                        "data: [DONE]\n\n",
                    );
                    write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
                    return Some(request);
                };
                started.send(request).unwrap();
                thinking_changed
                    .recv_timeout(Duration::from_secs(15))
                    .unwrap();
                let call = json!({"choices":[{"index":0,"delta":{"tool_calls":[{
                    "index":0,"id":"fixture-read","type":"function",
                    "function":{"name":"read","arguments":"{\"path\":\"fixture.png\"}"}
                }]},"finish_reason":null}]});
                let finish =
                    json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]});
                (
                    "text/event-stream",
                    format!("data: {call}\n\ndata: {finish}\n\ndata: [DONE]\n\n"),
                )
            };
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
            None
        })
    });

    let mut child = tokio::process::Command::from(relay_fixture_cli(&workspace, false))
        .args([
            "--mode",
            "rpc",
            "--endpoint",
            &endpoint,
            "--api-key",
            "fixture",
            "--no-extensions",
            "--tools",
            "read",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut events = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();

    let output = tokio::time::timeout(Duration::from_secs(25), async {
        let switch = json!({"type":"switch_session", "id":"resume", "sessionPath":journal});
        input
            .write_all(format!("{switch}\n").as_bytes())
            .await
            .unwrap();
        loop {
            let line = events.next_line().await.unwrap().expect("switch response");
            let event: Value = serde_json::from_str(&line).unwrap();
            if event["id"] == "resume" {
                assert_eq!(event["success"], true, "{event}");
                assert_eq!(event["data"]["cancelled"], false, "{event}");
                break;
            }
        }

        let prompt = json!({"type":"prompt", "id":"prompt", "message":"Read fixture.png"});
        input
            .write_all(format!("{prompt}\n").as_bytes())
            .await
            .unwrap();
        let first = first_request.await.unwrap();
        assert_eq!(first["model"], ADVERTISED, "{first}");
        assert_eq!(first["reasoning_effort"], "xhigh", "{first}");

        // Hold the first model response until the worker has committed the change.
        let thinking = json!({"type":"set_thinking_level", "id":"thinking", "level":"low"});
        input
            .write_all(format!("{thinking}\n").as_bytes())
            .await
            .unwrap();
        loop {
            let line = events
                .next_line()
                .await
                .unwrap()
                .expect("thinking response");
            let event: Value = serde_json::from_str(&line).unwrap();
            assert_ne!(event["type"], "agent_end", "{event}");
            if event["id"] == "thinking" {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
        }
        release.send(()).unwrap();

        loop {
            let line = events.next_line().await.unwrap().expect("agent_end");
            let event: Value = serde_json::from_str(&line).unwrap();
            if event["type"] == "agent_end" {
                break;
            }
        }
        drop(input);
        child.wait_with_output().await.unwrap()
    })
    .await
    .expect("RPC live thinking and image tool round trip timed out");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let second = server.join().unwrap();
    assert_eq!(second["model"], ADVERTISED, "{second}");
    assert_eq!(second["reasoning_effort"], "low", "{second}");
    let image_url = second["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .find_map(|part| part["image_url"]["url"].as_str())
        .expect("read image in the follow-up model request");
    let (_, data) = image_url.split_once(";base64,").unwrap();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(data)
        .unwrap();
    assert_eq!(image::load_from_memory(&bytes).unwrap().width(), 16);

    let session = Session::open(&journal).unwrap();
    assert_eq!(
        session.model_selection(),
        Some((SAVED.into(), Some("low".into())))
    );
}

#[test]
fn qwen_token_plan_rpc_restores_historical_model_with_advertised_spelling() {
    let provider = "qwen-token-plan-individual";
    let saved = "qwen4-max-preview";
    let advertised = "QWEN4-MAX-PREVIEW";
    let current = "qwen4-max";
    for (default_model, different_workspace) in [(saved, false), (current, false), (current, true)]
    {
        let root = tempfile::tempdir().unwrap();
        let launch = root.path().canonicalize().unwrap();
        let workspace = if different_workspace {
            let target = launch.join("target");
            std::fs::create_dir(&target).unwrap();
            target
        } else {
            launch.clone()
        };
        std::fs::write(
            launch.join("settings.json"),
            json!({"defaultProvider":provider, "defaultModel":default_model}).to_string(),
        )
        .unwrap();
        std::fs::write(
            launch.join("models.json"),
            json!({"providers":{(provider):{"modelOverrides":{(saved):{"maxTokens":8192}}}}})
                .to_string(),
        )
        .unwrap();

        let create_history = |workspace: &std::path::Path, name: &str, model: &str| {
            let path = workspace.join(name);
            let mut session = Session::open(&path).unwrap();
            session.set_working_directory(workspace).unwrap();
            session
                .select_provider_model(Some(provider), model, Some("high"))
                .unwrap();
            session
                .append_user_with_images("saved conversation".into(), vec![], None)
                .unwrap();
            path
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let mut listings = Vec::new();
        if default_model == current {
            listings.extend([None, None, None]);
        }
        listings.push(Some(vec![advertised, current]));
        let server = qwen_relay_catalog_fixture(listener, listings);
        let ordinary_model = "fixture-uncatalogued-model";
        let mut requests = vec![json!({"id":"start", "type":"get_state"})];
        if default_model == current {
            // An ordinary saved ID can still be used with no complete relay list.
            // An eager lookup would exclude this ID before the old model is restored.
            let ordinary = create_history(&launch, "ordinary.jsonl", ordinary_model);
            requests.extend([
                json!({"id":"ordinary", "type":"switch_session", "sessionPath":ordinary}),
                json!({"id":"ordinary-state", "type":"get_state"}),
            ]);
        }
        let path = create_history(&workspace, "history.jsonl", saved);
        requests.extend([
            json!({"id":"switch", "type":"switch_session", "sessionPath":path}),
            json!({"id":"restored", "type":"get_state"}),
        ]);
        if default_model == saved {
            let exact = create_history(&workspace, "exact.jsonl", advertised);
            requests.extend([
                json!({"id":"switch-exact", "type":"switch_session", "sessionPath":exact}),
                json!({"id":"exact", "type":"get_state"}),
            ]);
        } else {
            requests.extend([
                json!({"id":"fresh", "type":"new_session"}),
                json!({"id":"fresh-state", "type":"get_state"}),
            ]);
        }
        let events = qwen_relay_rpc_events(&launch, &endpoint, requests);
        let response = |id| events.iter().find(|event| event["id"] == id).unwrap();
        let expected_start = if default_model == saved {
            advertised
        } else {
            current
        };
        assert_eq!(
            response("start")["data"]["model"]["id"],
            expected_start,
            "{events:?}"
        );
        if default_model == current {
            assert_eq!(
                response("ordinary")["data"]["cancelled"],
                false,
                "{events:?}"
            );
            assert_eq!(
                response("ordinary-state")["data"]["model"]["id"],
                ordinary_model,
                "{events:?}"
            );
        }
        assert_eq!(response("switch")["data"]["cancelled"], false, "{events:?}");
        let state = &response("restored")["data"];
        assert_eq!(state["messageCount"], 1, "{events:?}");
        assert_eq!(state["model"]["provider"], provider, "{events:?}");
        assert_eq!(state["model"]["id"], advertised, "{events:?}");
        assert_eq!(state["model"]["maxTokens"], 8192, "{events:?}");
        // This relay profile does not support high. Pi clamps to the next
        // supported level when restoring a saved choice.
        assert_eq!(
            state["model"]["thinkingLevels"],
            json!(["low", "medium", "xhigh"]),
            "{events:?}"
        );
        assert_eq!(state["thinkingLevel"], "xhigh", "{events:?}");
        if default_model == saved {
            assert_eq!(response("switch-exact")["data"]["cancelled"], false);
            let state = &response("exact")["data"];
            assert_eq!(state["model"]["id"], advertised, "{events:?}");
            assert_eq!(state["model"]["maxTokens"], 393_216, "{events:?}");
        } else {
            assert_eq!(response("fresh")["data"]["cancelled"], false, "{events:?}");
            let state = &response("fresh-state")["data"];
            assert_eq!(state["model"]["id"], current, "{events:?}");
            assert_eq!(state["model"]["maxTokens"], 262_144, "{events:?}");
        }
        server.join().unwrap();
    }
}

#[test]
fn qwen_relay_resume_keeps_a_distinct_advertised_id_over_a_configured_alias() {
    let provider = "qwen-token-plan-individual";
    let saved = "qwen4-max-preview";
    let configured = "QWEN4-MAX-PREVIEW";
    for (advertised, expected, max_tokens, thinking) in [
        (vec![configured, saved], saved, 8192, "xhigh"),
        (vec![configured], configured, 4096, "off"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().canonicalize().unwrap();
        std::fs::write(
            workspace.join("settings.json"),
            json!({
                "defaultProvider":provider, "defaultModel":"qwen4-max", "defaultThinkingLevel":"off",
                "modelThinkingLevels":{(format!("{provider}/{saved}")):"xhigh"},
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            workspace.join("models.json"),
            json!({"providers":{(provider):{
                "models":[{"id":configured,"maxTokens":4096,"reasoning":false}],
                "modelOverrides":{(saved):{"maxTokens":8192}},
            }}})
            .to_string(),
        )
        .unwrap();
        let path = workspace.join("history.jsonl");
        let mut session = Session::open(&path).unwrap();
        session.set_working_directory(&workspace).unwrap();
        session
            .select_provider_model(Some(provider), saved, None)
            .unwrap();
        session
            .append_user_with_images("saved conversation".into(), vec![], None)
            .unwrap();
        drop(session);

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let mut advertised = advertised;
        advertised.push("qwen4-max");
        let server = qwen_relay_catalog_fixture(listener, vec![Some(advertised)]);
        let events = qwen_relay_rpc_events(
            &workspace,
            &endpoint,
            [
                json!({"id":"switch", "type":"switch_session", "sessionPath":path}),
                json!({"id":"restored", "type":"get_state"}),
            ],
        );
        let response = |id| events.iter().find(|event| event["id"] == id).unwrap();
        assert_eq!(response("switch")["data"]["cancelled"], false, "{events:?}");
        let state = &response("restored")["data"];
        assert_eq!(state["model"]["id"], expected, "{events:?}");
        assert_eq!(state["model"]["maxTokens"], max_tokens, "{events:?}");
        assert_eq!(state["thinkingLevel"], thinking, "{events:?}");
        server.join().unwrap();
    }
}

#[test]
fn qwen_relay_retirement_keeps_distinct_advertised_scope_ids() {
    let provider = "qwen-token-plan-individual";
    let lower = "qwen4-max";
    let upper = "QWEN4-MAX";
    let scope = format!("{provider}/{lower}");
    for (advertised, expected, max_tokens) in [
        (vec![upper, lower], lower, 8192),
        (vec![upper], upper, 4096),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({"defaultProvider":provider,"defaultModel":"qwen4-max-preview"}).to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{(provider):{"modelOverrides":{
                (lower):{"maxTokens":8192}, (upper):{"maxTokens":4096},
            }}}})
            .to_string(),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let server = qwen_relay_catalog_fixture(listener, vec![Some(advertised)]);
        let output = saved_model_rpc(
            root.path(),
            &[
                "--endpoint",
                &endpoint,
                "--api-key",
                "fixture",
                "--models",
                &scope,
            ],
            &[],
        );
        for model in saved_model_states(output) {
            assert_eq!(model["id"], expected, "{model}");
            assert_eq!(model["maxTokens"], max_tokens, "{model}");
        }
        server.join().unwrap();
    }
}

#[test]
fn qwen_relay_saved_default_keeps_its_exact_advertised_spelling() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const SAVED: &str = "qwen4-max-preview";
    const CONFIGURED: &str = "QWEN4-MAX-PREVIEW";

    for (default, advertised, scoped, expected, max_tokens, thinking) in [
        (SAVED, vec![CONFIGURED, SAVED], false, SAVED, 8192, "xhigh"),
        (SAVED, vec![CONFIGURED, SAVED], true, SAVED, 8192, "xhigh"),
        (SAVED, vec![CONFIGURED], true, CONFIGURED, 4096, "off"),
        (SAVED, vec![SAVED], true, SAVED, 8192, "xhigh"),
        (
            CONFIGURED,
            vec![CONFIGURED, SAVED],
            true,
            CONFIGURED,
            4096,
            "off",
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let mut settings = json!({
            "defaultProvider":PROVIDER, "defaultModel":default, "defaultThinkingLevel":"off",
            "modelThinkingLevels":{(format!("{PROVIDER}/{SAVED}")):"xhigh"},
        });
        if scoped {
            settings["enabledModels"] = json!([
                format!("{PROVIDER}/{CONFIGURED}"),
                format!("{PROVIDER}/{SAVED}")
            ]);
        }
        std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{(PROVIDER):{
                "baseUrl":base, "apiKey":"fixture-relay",
                "models":[{"id":CONFIGURED,"maxTokens":4096,"reasoning":false}],
                "modelOverrides":{(SAVED):{"maxTokens":8192}},
            }}})
            .to_string(),
        )
        .unwrap();
        let catalog = qwen_relay_catalog_fixture(
            listener.try_clone().unwrap(),
            vec![Some(advertised.clone())],
        );
        for state in saved_session_states(saved_model_rpc(root.path(), &[], &[])) {
            assert_eq!(state["model"]["id"], expected, "{state}");
            assert_eq!(state["model"]["maxTokens"], max_tokens, "{state}");
            assert_eq!(state["thinkingLevel"], thinking, "{state}");
        }
        catalog.join().unwrap();

        let (path, authorization, body) =
            qwen_relay_print_request(root.path(), &[], listener, &advertised);
        assert!(path.starts_with("POST /v1/chat/completions "), "{path}");
        assert_eq!(authorization.as_deref(), Some("Bearer fixture-relay"));
        assert_eq!(body["model"], expected, "{body}");
        assert_eq!(body["max_tokens"], max_tokens, "{body}");
    }
}

#[test]
fn qwen_relay_retirement_uses_an_alternate_route_only_when_explicitly_scoped() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const LOWER: &str = "qwen4-max";
    const UPPER: &str = "QWEN4-MAX";
    for (flag_scope, saved_scope, alternate, reference) in [
        (false, false, UPPER, UPPER),
        (true, false, UPPER, UPPER),
        (false, true, UPPER, UPPER),
        (true, false, "Project-Only", "project-only"),
        (false, true, "Project-Only", "project-only"),
    ] {
        let scope = format!("{PROVIDER}/{reference}:low");
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let mut settings = json!({
            "defaultProvider":PROVIDER, "defaultModel":"qwen4-max-preview",
        });
        if saved_scope {
            settings["enabledModels"] = json!([scope]);
        }
        std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{(PROVIDER):{
                "baseUrl":format!("{origin}/v1"), "apiKey":"fixture-relay",
                "models":[{
                    "id":alternate, "baseUrl":format!("{origin}/alternate/v1"),
                    "headers":{"Authorization":"Bearer fixture-alternate"},
                    "maxTokens":4096,
                }],
                "modelOverrides":{(LOWER):{"maxTokens":8192}},
            }}})
            .to_string(),
        )
        .unwrap();

        let mut flags = vec!["--provider", PROVIDER];
        if flag_scope {
            flags.extend(["--models", scope.as_str()]);
        }
        let (expected, path_prefix, credential, max_tokens) = if flag_scope || saved_scope {
            (alternate, "/alternate/v1", "Bearer fixture-alternate", 4096)
        } else {
            (LOWER, "/v1", "Bearer fixture-relay", 8192)
        };
        let catalog = qwen_relay_catalog_fixture(
            listener.try_clone().unwrap(),
            vec![Some(vec![UPPER, LOWER])],
        );
        for model in saved_model_states(saved_model_rpc(root.path(), &flags, &[])) {
            assert_eq!(model["id"], expected, "{model}");
            assert_eq!(model["maxTokens"], max_tokens, "{model}");
        }
        catalog.join().unwrap();

        let (path, authorization, body) =
            qwen_relay_print_request(root.path(), &flags, listener, &[UPPER, LOWER]);
        assert!(
            path.starts_with(&format!("POST {path_prefix}/chat/completions ")),
            "{path}"
        );
        assert_eq!(authorization.as_deref(), Some(credential));
        assert_eq!(body["model"], expected, "{body}");
        assert_eq!(body["max_tokens"], max_tokens, "{body}");
    }
}

#[test]
fn qwen_relay_scope_prefers_a_single_exact_advertised_id_over_an_alternate_route() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const LOWER: &str = "qwen4-max";
    const UPPER: &str = "QWEN4-MAX";
    let advertised = [LOWER, "relay-replacement"];

    for (reference, expected, path_prefix, credential, max_tokens) in [
        (LOWER, LOWER, "/v1", "Bearer fixture-relay", 8192),
        (
            UPPER,
            UPPER,
            "/alternate/v1",
            "Bearer fixture-alternate",
            4096,
        ),
        (
            "Qwen4-Max",
            UPPER,
            "/alternate/v1",
            "Bearer fixture-alternate",
            4096,
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        std::fs::write(
            root.path().join("settings.json"),
            json!({"defaultProvider":PROVIDER, "defaultModel":"qwen4-max-preview"}).to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{(PROVIDER):{
                "baseUrl":format!("{origin}/v1"), "apiKey":"fixture-relay",
                "models":[{
                    "id":UPPER, "baseUrl":format!("{origin}/alternate/v1"),
                    "headers":{"Authorization":"Bearer fixture-alternate"},
                    "maxTokens":4096, "reasoning":true,
                }],
                "modelOverrides":{(LOWER):{"maxTokens":8192}},
            }}})
            .to_string(),
        )
        .unwrap();

        let scope = format!("{PROVIDER}/{reference}:low");
        let flags = ["--models", scope.as_str()];
        let catalog = qwen_relay_catalog_fixture(
            listener.try_clone().unwrap(),
            vec![Some(advertised.to_vec())],
        );
        let states = saved_session_states(saved_model_rpc(root.path(), &flags, &[]));
        for (phase, state) in ["startup", "new_session"].into_iter().zip(states) {
            assert_eq!(state["model"]["id"], expected, "{scope} {phase}: {state}");
            assert_eq!(
                state["model"]["maxTokens"], max_tokens,
                "{scope} {phase}: {state}"
            );
            assert_eq!(state["thinkingLevel"], "low", "{scope} {phase}: {state}");
        }
        catalog.join().unwrap();

        let (path, authorization, body) =
            qwen_relay_print_request(root.path(), &flags, listener, &advertised);
        assert!(
            path.starts_with(&format!("POST {path_prefix}/chat/completions ")),
            "{scope}: {path}"
        );
        assert_eq!(authorization.as_deref(), Some(credential), "{scope}");
        assert_eq!(body["model"], expected, "{scope}: {body}");
        assert_eq!(body["max_tokens"], max_tokens, "{scope}: {body}");
    }
}

#[test]
fn qwen_relay_selection_and_restoration_keep_model_routes_separate() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const SAVED: &str = "qwen4-max-preview";
    const ALIAS: &str = "QWEN4-MAX-PREVIEW";
    const CURRENT: &str = "qwen4-max";

    for (alternate_path, alias_auth, saved_auth, advertised) in [
        (true, None, None, [SAVED, CURRENT]),
        (false, Some("Bearer fixture-alias"), None, [SAVED, CURRENT]),
        (false, None, Some("Bearer fixture-saved"), [ALIAS, CURRENT]),
    ] {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().canonicalize().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let mut provider = json!({
            "baseUrl":format!("{origin}/v1"), "apiKey":"fixture-relay",
            "modelOverrides":{(SAVED):{"maxTokens":8192}},
        });
        if alternate_path {
            provider["models"] = json!([{
                "id":ALIAS, "baseUrl":format!("{origin}/alternate/v1"), "maxTokens":4096,
            }]);
        }
        if let Some(auth) = alias_auth {
            provider["models"] = json!([{
                "id":ALIAS, "headers":{"Authorization":auth}, "maxTokens":4096,
            }]);
        }
        if let Some(auth) = saved_auth {
            provider["modelOverrides"][SAVED]["headers"] = json!({"Authorization":auth});
        }
        std::fs::write(
            workspace.join("models.json"),
            json!({"providers":{(PROVIDER):provider}}).to_string(),
        )
        .unwrap();
        let settings = |default| {
            json!({
                "defaultProvider":PROVIDER, "defaultModel":default, "defaultThinkingLevel":"off",
                "modelThinkingLevels":{(format!("{PROVIDER}/{SAVED}")):"xhigh"},
            })
            .to_string()
        };
        let settings_path = workspace.join("settings.json");
        std::fs::write(&settings_path, settings(CURRENT)).unwrap();

        let history = workspace.join("history.jsonl");
        let mut session = Session::open(&history).unwrap();
        session.set_working_directory(&workspace).unwrap();
        session
            .select_provider_model(Some(PROVIDER), SAVED, None)
            .unwrap();
        session
            .append_user_with_images("saved conversation".into(), vec![], None)
            .unwrap();
        drop(session);

        let scope = format!("{PROVIDER}/{CURRENT},{PROVIDER}/{SAVED}");
        let explicit = format!("{PROVIDER}/{SAVED}");
        let resume = format!("--resume={}", history.display());
        let check_request = |flags: &[&str]| {
            let mut command = isolated_cli_command(&workspace);
            command.args(["--offline", "--no-trust", "--no-mcp"]);
            let (path, authorization, body) = qwen_relay_print_request_with_command(
                command,
                flags,
                listener.try_clone().unwrap(),
                &advertised,
            );
            assert!(
                path.starts_with("POST /v1/chat/completions "),
                "{flags:?}: {path}"
            );
            assert_eq!(
                authorization.as_deref(),
                Some(saved_auth.unwrap_or("Bearer fixture-relay")),
                "{flags:?}",
            );
            assert_eq!(body["model"], SAVED, "{flags:?}: {body}");
            assert_eq!(body["max_tokens"], 8192, "{flags:?}: {body}");
            assert_eq!(body["reasoning_effort"], "xhigh", "{flags:?}: {body}");
        };
        check_request(&["--models", &scope, "--model", &explicit, "--no-session"]);
        check_request(&["--models", &scope, &resume]);

        let catalog = qwen_relay_catalog_fixture(
            listener.try_clone().unwrap(),
            vec![Some(advertised.to_vec())],
        );
        let output = relay_fixture_rpc(
            &workspace,
            &["--models", &scope],
            &[],
            br#"{"id":"cycle","type":"cycle_model"}
"#,
        );
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let cycled = String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|event| event["id"] == "cycle")
            .unwrap();
        assert_eq!(cycled["data"]["model"]["id"], SAVED, "{cycled}");
        assert_eq!(cycled["data"]["model"]["maxTokens"], 8192, "{cycled}");
        assert_eq!(cycled["data"]["thinkingLevel"], "xhigh", "{cycled}");
        catalog.join().unwrap();

        let saved_settings = if saved_auth.is_some() {
            json!({
                "defaultModel":explicit, "defaultThinkingLevel":"off",
                "modelThinkingLevels":{(format!("{PROVIDER}/{SAVED}")):"xhigh"},
            })
            .to_string()
        } else {
            settings(SAVED)
        };
        std::fs::write(&settings_path, saved_settings).unwrap();
        let catalog = qwen_relay_catalog_fixture(listener, vec![Some(advertised.to_vec())]);
        for state in saved_session_states(saved_model_rpc(&workspace, &["--models", &scope], &[])) {
            assert_eq!(state["model"]["id"], SAVED, "{state}");
            assert_eq!(state["model"]["maxTokens"], 8192, "{state}");
            assert_eq!(state["thinkingLevel"], "xhigh", "{state}");
        }
        catalog.join().unwrap();
    }
}

fn qwen_relay_resume_command(workspace: &std::path::Path, history: &std::path::Path) -> Command {
    let mut resume = isolated_cli_command(workspace);
    resume
        .args(["--offline", "--no-trust", "--no-mcp"])
        .arg(format!("--resume={}", history.display()));
    resume
}

fn qwen_relay_print_request(
    root: &std::path::Path,
    flags: &[&str],
    listener: TcpListener,
    advertised: &[&str],
) -> (String, Option<String>, Value) {
    qwen_relay_print_request_with_command(
        relay_fixture_cli(root, false),
        flags,
        listener,
        advertised,
    )
}

fn qwen_relay_print_request_with_command(
    command: Command,
    flags: &[&str],
    listener: TcpListener,
    advertised: &[&str],
) -> (String, Option<String>, Value) {
    qwen_relay_print_request_with_catalog(command, flags, listener, Some(advertised))
}

fn qwen_relay_print_request_with_catalog(
    mut command: Command,
    flags: &[&str],
    listener: TcpListener,
    advertised: Option<&[&str]>,
) -> (String, Option<String>, Value) {
    let catalog = advertised.map(|ids| {
        let models: Vec<_> = ids.iter().map(|id| json!({"id":id})).collect();
        json!({"data":models}).to_string()
    });
    let server = std::thread::spawn(move || {
        handle_proxy_requests(listener, |mut socket, mut reader, first| {
            let mut length = 0;
            let mut authorization = None;
            for line in reader.by_ref().lines().map(std::result::Result::unwrap) {
                if line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    } else if name.eq_ignore_ascii_case("authorization") {
                        authorization = Some(value.trim().to_owned());
                    }
                }
            }
            if first.starts_with("GET /v1/models ")
                && let Some(catalog) = &catalog
            {
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{catalog}", catalog.len()).unwrap();
                return None;
            }
            if first.starts_with("GET ") {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                return None;
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let events = concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            );
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
            Some((first, authorization, serde_json::from_slice(&body).unwrap()))
        })
    });
    // Both CLI budgets must exceed the model limit for it to affect the request.
    command.args(["--output-budget", "100000"]);
    if !flags.contains(&"--max-output-tokens") {
        command.args(["--max-output-tokens", "100000"]);
    }
    let output = command
        .args(flags)
        .args(["--no-extensions", "--no-tools", "--print", "hello"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"ok\n");
    server.join().unwrap()
}

#[test]
fn qwen_relay_explicit_retired_model_keeps_its_spelling_when_unlisted() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const SAVED: &str = "qwen4-max-preview";
    const EXPLICIT: &str = "QWEN4-MAX-PREVIEW";
    const CURRENT: &str = "qwen4-max";

    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let settings = json!({
        "defaultProvider":PROVIDER, "defaultModel":SAVED, "defaultThinkingLevel":"low",
        "modelThinkingLevels":{(format!("{PROVIDER}/{SAVED}")):"xhigh"},
    })
    .to_string();
    let settings_path = root.path().join("settings.json");
    std::fs::write(&settings_path, &settings).unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{(PROVIDER):{
            "baseUrl":endpoint,
            "modelOverrides":{(SAVED):{"maxTokens":8192}},
        }}})
        .to_string(),
    )
    .unwrap();

    let qualified = format!("{PROVIDER}/{EXPLICIT}");
    let scope = format!("{PROVIDER}/{CURRENT}");
    for explicit in [
        &[
            "--endpoint",
            endpoint.as_str(),
            "--provider",
            PROVIDER,
            "--model",
            EXPLICIT,
        ][..],
        &["--model", qualified.as_str()][..],
    ] {
        let mut flags = vec![
            "--api-key",
            "fixture",
            "--models",
            scope.as_str(),
            "--max-output-tokens",
            "20000",
        ];
        flags.extend_from_slice(explicit);
        let (_, authorization, body) = qwen_relay_print_request(
            root.path(),
            &flags,
            listener.try_clone().unwrap(),
            &[CURRENT],
        );
        assert_eq!(
            authorization.as_deref(),
            Some("Bearer fixture"),
            "{flags:?}"
        );
        assert_eq!(body["model"], EXPLICIT, "{flags:?}: {body}");
        assert_eq!(body["max_tokens"], 20_000, "{flags:?}: {body}");
        assert_eq!(body["reasoning_effort"], "low", "{flags:?}: {body}");
    }
    assert_eq!(std::fs::read_to_string(settings_path).unwrap(), settings);
}

#[test]
fn qwen_relay_explicit_retired_model_prefers_a_matching_route() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const RETIRED: &str = "qwen4-max-preview";
    const UPPER: &str = "QWEN4-MAX-PREVIEW";
    const PREFIXED: &str = "QWEN-TOKEN-PLAN-INDIVIDUAL/QWEN4-MAX-PREVIEW";
    const CURRENT: &str = "qwen4-max";

    for (requested, authorized, advertised, expected_id) in [
        (UPPER, Some(RETIRED), CURRENT, RETIRED),
        ("Qwen4-Max-Preview", Some(UPPER), CURRENT, UPPER),
        (UPPER, None, PREFIXED, PREFIXED),
        (RETIRED, None, PREFIXED, PREFIXED),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let overrides = match authorized {
            Some(id) => json!({(id):{"headers":{"Authorization":"Bearer fixture-model"}}}),
            None => json!({(RETIRED):{"maxTokens":8192}}),
        };
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{(PROVIDER):{
                "baseUrl":base_url,
                "apiKey":"fixture-provider",
                "modelOverrides":overrides,
            }}})
            .to_string(),
        )
        .unwrap();

        let reference = format!("{PROVIDER}/{requested}");
        let scope = format!("{PROVIDER}/{CURRENT}");
        let (_, authorization, body) = qwen_relay_print_request(
            root.path(),
            &["--models", &scope, "--model", &reference],
            listener,
            &[advertised],
        );
        let expected_auth = if authorized.is_some() {
            "Bearer fixture-model"
        } else {
            "Bearer fixture-provider"
        };
        assert_eq!(body["model"], expected_id, "{reference}: {body}");
        assert_eq!(authorization.as_deref(), Some(expected_auth), "{reference}");
    }
}

#[test]
fn qwen_relay_advertised_retired_id_uses_metadata_for_its_exact_spelling() {
    const PROVIDER: &str = "qwen-token-plan-individual";
    const RETIRED: &str = "qwen4-max-preview";
    const MIXED: &str = "Qwen4-Max-Preview";
    const ADVERTISED: &str = "QWEN4-MAX-PREVIEW";
    const CURRENT: &str = "qwen4-max";

    for (requested, override_id, expected_max_tokens) in [
        (RETIRED, MIXED, 20_000),
        (RETIRED, RETIRED, 20_000),
        (MIXED, RETIRED, 20_000),
        (RETIRED, ADVERTISED, 8192),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{(PROVIDER):{
                "baseUrl":base_url,
                "apiKey":"fixture-provider",
                "modelOverrides":{(override_id):{"maxTokens":8192}},
            }}})
            .to_string(),
        )
        .unwrap();

        let reference = format!("{PROVIDER}/{requested}");
        let scope = format!("{PROVIDER}/{CURRENT}");
        let (_, authorization, body) = qwen_relay_print_request(
            root.path(),
            &[
                "--models",
                &scope,
                "--model",
                &reference,
                "--max-output-tokens",
                "20000",
            ],
            listener,
            &[CURRENT, ADVERTISED],
        );
        assert_eq!(
            body["model"], ADVERTISED,
            "{reference} with {override_id}: {body}",
        );
        assert_eq!(
            body["max_tokens"], expected_max_tokens,
            "{reference} with {override_id}: {body}",
        );
        assert_eq!(authorization.as_deref(), Some("Bearer fixture-provider"));
    }
}

#[test]
fn qwen_relay_startup_scope_prefers_exact_model_spelling() {
    let provider = "qwen-token-plan-individual";
    let preview = "qwen4-max-preview";
    let uppercase = "QWEN4-MAX-PREVIEW";
    for (pattern, expected, max_tokens, thinking) in [
        (preview.to_owned(), preview, 8192, "xhigh"),
        (format!("{provider}/{preview}"), preview, 8192, "xhigh"),
        (uppercase.to_owned(), uppercase, 393_216, "low"),
        ("Qwen4-Max-Preview".into(), uppercase, 393_216, "low"),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({
                "defaultProvider":provider, "defaultModel":preview, "defaultThinkingLevel":"low",
                "enabledModels":[pattern],
                "modelThinkingLevels":{(format!("{provider}/{preview}")):"xhigh"},
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{(provider):{"modelOverrides":{(preview):{"maxTokens":8192}}}}})
                .to_string(),
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let server = qwen_relay_catalog_fixture(listener, vec![Some(vec![uppercase, preview])]);
        let events = qwen_relay_rpc_events(
            root.path(),
            &endpoint,
            [json!({"id":"startup", "type":"get_state"})],
        );
        let response = events
            .iter()
            .find(|event| event["id"] == "startup")
            .unwrap();
        let state = &response["data"];
        assert_eq!(state["model"]["id"], expected, "{pattern}: {response}");
        assert_eq!(
            state["model"]["maxTokens"], max_tokens,
            "{pattern}: {response}"
        );
        assert_eq!(state["thinkingLevel"], thinking, "{pattern}: {response}");
        server.join().unwrap();
    }
}

#[test]
fn qwen_token_plan_rpc_explicit_reselection_uses_the_relay_id_settings() {
    let provider = "qwen-token-plan-individual";
    let preview = "qwen4-max-preview";
    let uppercase = "QWEN4-MAX-PREVIEW";
    let current = "qwen4-max";
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({
            "defaultProvider":provider, "defaultModel":preview, "defaultThinkingLevel":"low",
            "modelThinkingLevels":{(format!("{provider}/{preview}")):"xhigh"},
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{(provider):{"modelOverrides":{(preview):{"maxTokens":8192}}}}})
            .to_string(),
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = qwen_relay_catalog_fixture(
        listener,
        vec![None, Some(vec![uppercase]), Some(vec![uppercase])],
    );
    let events = qwen_relay_rpc_events(
        root.path(),
        &endpoint,
        [
            json!({"id":"first-select", "type":"set_model", "provider":provider, "modelId":uppercase}),
            json!({"id":"new", "type":"new_session"}),
            json!({"id":"inherited", "type":"get_state"}),
            json!({"id":"different", "type":"set_model", "provider":provider, "modelId":current}),
            json!({"id":"reselect", "type":"set_model", "provider":provider, "modelId":uppercase}),
            json!({"id":"explicit", "type":"get_state"}),
            json!({"id":"reset", "type":"new_session"}),
            json!({"id":"restored", "type":"get_state"}),
        ],
    );
    let data = |id| &events.iter().find(|event| event["id"] == id).unwrap()["data"];
    assert_eq!(data("first-select")["maxTokens"], 393_216, "{events:?}");
    assert_eq!(data("new")["cancelled"], false, "{events:?}");
    assert_eq!(data("different")["id"], current, "{events:?}");
    assert_eq!(data("reselect")["id"], uppercase, "{events:?}");
    assert_eq!(data("reselect")["maxTokens"], 393_216, "{events:?}");
    assert_eq!(data("reset")["cancelled"], false, "{events:?}");
    for (id, max_tokens, level) in [
        ("inherited", 8192, "xhigh"),
        ("explicit", 393_216, "low"),
        ("restored", 8192, "xhigh"),
    ] {
        let state = data(id);
        assert_eq!(state["model"]["id"], uppercase, "{events:?}");
        assert_eq!(state["model"]["maxTokens"], max_tokens, "{events:?}");
        assert_eq!(state["thinkingLevel"], level, "{events:?}");
    }
    server.join().unwrap();
}

#[test]
fn qwen_token_plan_rpc_new_session_uses_listed_relay_catalog() {
    let provider = "qwen-token-plan-individual";
    let preview = "qwen4-max-preview";
    let current = "qwen4-max";
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"defaultProvider":provider, "defaultModel":preview}).to_string(),
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = qwen_relay_catalog_fixture(listener, vec![None, Some(vec![current])]);
    let events = qwen_relay_rpc_events(
        root.path(),
        &endpoint,
        [
            json!({"id":"before", "type":"get_state"}),
            json!({"id":"listed", "type":"get_available_models"}),
            json!({"id":"new", "type":"new_session"}),
            json!({"id":"after", "type":"get_state"}),
        ],
    );
    let position = |id| events.iter().position(|event| event["id"] == id).unwrap();
    assert_eq!(
        events[position("before")]["data"]["model"]["id"],
        preview,
        "{events:?}"
    );
    let listed = &events[position("listed")];
    assert!(
        listed["data"]["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["provider"] == provider && model["id"] == current),
        "{listed}"
    );
    assert!(position("listed") < position("new"), "{events:?}");
    assert_eq!(
        events[position("new")]["data"]["cancelled"],
        false,
        "{events:?}"
    );
    assert_eq!(
        events[position("after")]["data"]["model"]["id"],
        current,
        "{events:?}"
    );
    server.join().unwrap();
}

#[test]
fn qwen_token_plan_print_uses_the_confirmed_implicit_relay_default() {
    let provider = "qwen-token-plan-individual";
    let preferred = "qwen3.8-max";
    let alternate = "QWEN3.8-MAX";
    let replacement = "qwen4-max";
    for (advertised, separate_auth, expected, max_tokens, effort) in [
        (Some(&[replacement][..]), false, replacement, 16_384, "high"),
        (Some(&[alternate][..]), false, alternate, 8192, "xhigh"),
        (None, false, preferred, 8192, "xhigh"),
        (Some(&[alternate][..]), true, preferred, 8192, "xhigh"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let mut preferred_override = json!({"maxTokens":8192});
        let token = if separate_auth {
            let token = "Bearer fixture-alternate";
            preferred_override["headers"] = json!({"Authorization":token});
            token
        } else {
            "Bearer fixture"
        };
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{(provider):{
                "baseUrl":base, "apiKey":"fixture",
                "modelOverrides":{
                    (preferred):preferred_override,
                    (replacement):{"maxTokens":16_384}
                }
            }}})
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({"defaultProvider":provider, "modelThinkingLevels":{
                (format!("{provider}/{preferred}")):"high",
                (format!("{provider}/{replacement}")):"high"
            }})
            .to_string(),
        )
        .unwrap();

        let (_, authorization, body) = qwen_relay_print_request_with_catalog(
            relay_fixture_cli(root.path(), false),
            &[],
            listener,
            advertised,
        );
        assert_eq!(authorization.as_deref(), Some(token));
        assert_eq!(body["model"], expected, "{body}");
        assert_eq!(body["max_tokens"], max_tokens, "{body}");
        assert_eq!(body["reasoning_effort"], effort, "{body}");
    }
}

#[test]
fn qwen_token_plan_rpc_new_session_refreshes_the_implicit_relay_model() {
    let provider = "qwen-token-plan-individual";
    let current = "qwen4-max";
    let preferred = "qwen3.8-max";
    let alternate = "QWEN3.8-MAX";
    for (initial, explicit, scope, advertised, expected) in [
        (
            preferred,
            false,
            &[preferred, current][..],
            current,
            current,
        ),
        ("relay-only", false, &["relay-only"][..], current, current),
        (
            preferred,
            true,
            &[preferred, current][..],
            current,
            preferred,
        ),
        (preferred, false, &[][..], alternate, alternate),
        (preferred, true, &[][..], alternate, preferred),
    ] {
        let root = tempfile::tempdir().unwrap();
        let enabled_models: Vec<_> = scope.iter().map(|id| format!("{provider}/{id}")).collect();
        std::fs::write(
            root.path().join("settings.json"),
            json!({
                "defaultProvider":provider, "enabledModels":enabled_models,
                "modelThinkingLevels":{(format!("{provider}/{preferred}")):"high"}
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{(provider):{"modelOverrides":{
                (preferred):{"maxTokens":8192},
                (alternate):{"contextWindow":900_000}
            }}}})
            .to_string(),
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let mut catalogs = Vec::new();
        if !explicit || !scope.is_empty() {
            catalogs.push(Some(vec![initial, current]));
        }
        catalogs.push(Some(vec![advertised]));
        let server = qwen_relay_catalog_fixture(listener, catalogs);
        let mut command = relay_fixture_cli(root.path(), false);
        command.args([
            "--mode",
            "rpc",
            "--endpoint",
            &endpoint,
            "--api-key",
            "fixture",
        ]);
        if explicit {
            command.args(["--model", initial]);
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let output = child.stdout.take().unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(output).lines() {
                let event = serde_json::from_str::<Value>(&line.unwrap()).unwrap();
                if sender.send(event).is_err() {
                    break;
                }
            }
        });
        let mut rpc = |id: &str, kind: &str| {
            writeln!(input, "{}", json!({"id":id, "type":kind})).unwrap();
            loop {
                let event = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
                if event["type"] == "response" && event["id"] == id {
                    assert_eq!(event["success"], true, "{event}");
                    break event;
                }
            }
        };
        let before = rpc("before", "get_state");
        assert_eq!(before["data"]["model"]["id"], initial, "{before}");
        let listed = rpc("listed", "get_available_models");
        assert!(
            listed["data"]["models"]
                .as_array()
                .unwrap()
                .iter()
                .any(|model| model["provider"] == provider && model["id"] == advertised),
            "{listed}"
        );
        let new = rpc("new", "new_session");
        assert_eq!(new["data"]["cancelled"], false, "{new}");
        let after = rpc("after", "get_state");
        assert_eq!(after["data"]["model"]["provider"], provider, "{after}");
        assert_eq!(after["data"]["model"]["id"], expected, "{after}");
        if expected == alternate {
            assert_eq!(after["data"]["model"]["maxTokens"], 8192, "{after}");
            assert_eq!(after["data"]["model"]["contextWindow"], 900_000, "{after}");
            assert_eq!(after["data"]["thinkingLevel"], "xhigh", "{after}");
        }

        drop(input);
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "{output:?}");
        reader.join().unwrap();
        server.join().unwrap();
    }
}

fn qwen_relay_rpc_events(
    root: &std::path::Path,
    endpoint: &str,
    requests: impl IntoIterator<Item = Value>,
) -> Vec<Value> {
    let mut commands = Vec::new();
    for command in requests {
        writeln!(commands, "{command}").unwrap();
    }
    let output = relay_fixture_rpc(
        root,
        &["--endpoint", endpoint, "--api-key", "fixture"],
        &[],
        &commands,
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn qwen_relay_catalog_fixture(
    listener: TcpListener,
    catalogs: Vec<Option<Vec<&'static str>>>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut catalogs = catalogs.into_iter();
        handle_proxy_requests(listener, |mut socket, mut reader, first| {
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.is_empty() || line == "\r\n" {
                    break;
                }
            }
            if first.starts_with("GET /api/ps ") {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                return None;
            }
            assert!(first.starts_with("GET /v1/models "), "{first}");
            if let Some(ids) = catalogs.next().unwrap() {
                let body =
                    json!({"data":ids.iter().map(|id| json!({"id":id})).collect::<Vec<_>>()})
                        .to_string();
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            } else {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
            }
            (catalogs.len() == 0).then_some(())
        })
    })
}

fn relay_fixture_cli(root: &std::path::Path, trusted: bool) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command.env_clear();
    for name in ["PATH", "SystemRoot", "HOME", "USERPROFILE", "TEMP", "TMP"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command.current_dir(root).env("PI_RS_HOME", root).args([
        "--no-session",
        "--no-mcp",
        if trusted { "--trust" } else { "--no-trust" },
        "--offline",
    ]);
    command
}

fn saved_model_rpc(
    root: &std::path::Path,
    extra: &[&str],
    credentials: &[(&str, &str)],
) -> std::process::Output {
    relay_fixture_rpc(
        root,
        extra,
        credentials,
        b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"new\",\"type\":\"new_session\"}\n{\"id\":\"after\",\"type\":\"get_state\"}\n",
    )
}

fn relay_fixture_rpc(
    root: &std::path::Path,
    extra: &[&str],
    credentials: &[(&str, &str)],
    requests: &[u8],
) -> std::process::Output {
    let mut child = relay_fixture_cli(root, false)
        .envs(credentials.iter().copied())
        .args(["--mode", "rpc"])
        .args(extra)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let write = child.stdin.take().unwrap().write_all(requests);
    let output = child.wait_with_output().unwrap();
    if output.status.success() {
        write.unwrap();
    }
    output
}

fn saved_model_states(output: std::process::Output) -> [Value; 2] {
    saved_session_states(output).map(|mut state| state["model"].take())
}

fn saved_session_states(output: std::process::Output) -> [Value; 2] {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let events: Vec<Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        events
            .iter()
            .any(|event| event["id"] == "new" && event["success"] == true)
    );
    ["state", "after"]
        .map(|id| events.iter().find(|event| event["id"] == id).unwrap()["data"].clone())
}

#[test]
fn together_retired_fallback_uses_the_relay_catalog_across_workspace_restore() {
    for (advertised, configured, relay_key, provider_flag, expected) in [
        (
            Some(vec!["relay-model"]),
            None,
            true,
            true,
            Some(("together", "relay-model")),
        ),
        (
            Some(vec!["relay-model"]),
            None,
            true,
            false,
            Some(("together", "relay-model")),
        ),
        (
            Some(vec!["relay-model"]),
            None,
            false,
            false,
            Some(("groq", "openai/gpt-oss-120b")),
        ),
        (
            Some(vec![]),
            Some("configured-model"),
            true,
            true,
            Some(("together", "configured-model")),
        ),
        (
            Some(vec![]),
            None,
            true,
            true,
            Some(("together", "moonshotai/Kimi-K3")),
        ),
        (
            None,
            None,
            true,
            true,
            Some(("together", "thinkingmachines/Inkling")),
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let mut profile = json!({"baseUrl":base, "models":configured.into_iter().map(|id| json!({"id":id})).collect::<Vec<_>>()});
        if relay_key {
            profile["apiKey"] = json!("relay-fixture");
        }
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{"together":profile}}).to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({"defaultProvider":"together","defaultModel":"thinkingmachines/Inkling"})
                .to_string(),
        )
        .unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = accept_proxy_request(listener);
            assert!(first.starts_with("GET /v1/models "), "{first}");
            let mut auth = None;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.is_empty() || line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("authorization")
                {
                    auth = Some(value.trim().to_owned());
                }
            }
            assert_eq!(auth.as_deref(), relay_key.then_some("Bearer relay-fixture"));
            let (status, body) = if let Some(ids) = advertised {
                (
                    "200 OK",
                    json!({"data":ids.into_iter().map(|id| json!({"id":id})).collect::<Vec<_>>()}),
                )
            } else {
                ("503 Service Unavailable", json!({}))
            };
            let body = body.to_string();
            write!(socket, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        });
        // Leaving --workspace unset lets RPC restore "." as an absolute path.
        let flags: &[&str] = if provider_flag {
            &["--provider", "together"]
        } else {
            &[]
        };
        let credentials: &[(&str, &str)] = if relay_key {
            &[]
        } else {
            &[
                ("GROQ_API_KEY", "official-fixture"),
                ("TOGETHER_API_KEY", "official-together-fixture"),
            ]
        };
        let output = saved_model_rpc(root.path(), flags, credentials);
        server.join().unwrap();
        if let Some((provider, id)) = expected {
            for model in saved_model_states(output) {
                assert_eq!(model["provider"], provider);
                assert_eq!(model["id"], id);
            }
        } else {
            assert!(!output.status.success());
            assert!(
                String::from_utf8_lossy(&output.stderr)
                    .contains("no model is available for the selected provider")
            );
        }
    }
}

#[test]
fn together_relay_fallback_respects_case_insensitive_model_route_ownership() {
    for advertised in [vec![], vec!["moonshotai/Kimi-K3", "relay-model"]] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(
            root.path().join("models.json"),
            json!({"providers":{"together":{
                "baseUrl":base,"apiKey":"relay-fixture",
                "models":[{"id":"MOONSHOTAI/KIMI-K3","baseUrl":"https://other.example/v1"}]
            }}})
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            root.path().join("settings.json"),
            json!({
                "defaultProvider":"together","defaultModel":"thinkingmachines/Inkling"
            })
            .to_string(),
        )
        .unwrap();
        let expected = if advertised.is_empty() {
            None
        } else {
            Some("relay-model")
        };
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = accept_proxy_request(listener);
            assert!(first.starts_with("GET /v1/models "), "{first}");
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.is_empty() || line == "\r\n" {
                    break;
                }
            }
            let body = json!({"data":advertised.into_iter().map(|id| json!({"id":id})).collect::<Vec<_>>()}).to_string();
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        });
        let output = saved_model_rpc(root.path(), &["--provider", "together"], &[]);
        server.join().unwrap();
        for model in saved_model_states(output) {
            assert_eq!(model["provider"], "together");
            let id = model["id"].as_str().unwrap();
            assert!(!id.eq_ignore_ascii_case("moonshotai/Kimi-K3"), "{id}");
            if let Some(expected) = expected {
                assert_eq!(id, expected);
            }
        }
    }
}

#[test]
fn together_retired_default_discovers_again_after_rpc_workspace_switch() {
    for (initial_catalogue, initial_model) in [
        (json!([{"id":"relay-before-switch"}]), "relay-before-switch"),
        (json!([]), "moonshotai/Kimi-K3"),
    ] {
        check_together_workspace_catalogue_refresh(initial_catalogue, initial_model);
    }
}

fn check_together_workspace_catalogue_refresh(initial_catalogue: Value, initial_model: &str) {
    let root = tempfile::tempdir().unwrap();
    let launch = root.path().join("launch");
    let target = root.path().join("target");
    std::fs::create_dir(&launch).unwrap();
    std::fs::create_dir(&target).unwrap();
    let target_session = root.path().join("target.jsonl");
    Session::open(&target_session)
        .unwrap()
        .set_working_directory(&target)
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"together":{"baseUrl":base,"apiKey":"relay-fixture"}}}).to_string(),
    )
    .unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"defaultProvider":"together","defaultModel":"thinkingmachines/Inkling"}).to_string(),
    )
    .unwrap();
    let server = std::thread::spawn(move || {
        for models in [initial_catalogue, json!([{"id":"relay-replacement"}])] {
            loop {
                let (mut socket, mut reader, first) =
                    accept_proxy_request(listener.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line.is_empty() || line == "\r\n" {
                        break;
                    }
                }
                if first.starts_with("GET /api/ps ") {
                    write!(
                        socket,
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                    .unwrap();
                    continue;
                }
                assert!(first.starts_with("GET /v1/models "), "{first}");
                let body = json!({"data":models}).to_string();
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                break;
            }
        }
    });

    let mut child = relay_fixture_cli(root.path(), false)
        .args(["--mode", "rpc", "--workspace"])
        .arg(&launch)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    for request in [
        json!({"id":"start","type":"get_state"}),
        json!({"id":"switch","type":"switch_session","sessionPath":target_session}),
        json!({"id":"switched","type":"get_state"}),
        json!({"id":"new","type":"new_session"}),
        json!({"id":"after","type":"get_state"}),
    ] {
        writeln!(input, "{request}").unwrap();
    }
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let events: Vec<Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let reply = |id| events.iter().find(|event| event["id"] == id).unwrap();
    for id in ["switch", "new"] {
        assert_eq!(reply(id)["success"], true, "{events:?}");
    }
    for (id, model) in [
        ("start", initial_model),
        ("switched", "relay-replacement"),
        ("after", "relay-replacement"),
    ] {
        assert_eq!(reply(id)["data"]["model"]["provider"], "together");
        assert_eq!(reply(id)["data"]["model"]["id"], model, "{events:?}");
    }
    server.join().unwrap();
}

#[test]
fn explicit_catalog_read_keeps_the_proxy_for_remote_routes_in_offline_mode() {
    let root = tempfile::tempdir().unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"httpProxy":format!("http://{}", proxy.local_addr().unwrap())}).to_string(),
    )
    .unwrap();
    // The proxy observes CONNECT without resolving this reserved remote name.
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"together":{
            "baseUrl":"https://catalog.invalid:8443/v1", "apiKey":"fixture-key",
            "models":[{"id":"configured-fixture"}]
        }}})
        .to_string(),
    )
    .unwrap();

    let server = std::thread::spawn(move || {
        handle_proxy_requests(proxy, |mut socket, mut reader, first| {
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
            // The fixture records the chosen destination and never opens a tunnel.
            socket
                .write_all(
                    b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .unwrap();
            (first.trim_end() == "CONNECT catalog.invalid:8443 HTTP/1.1").then_some(())
        });
    });

    let mut child = relay_fixture_cli(root.path(), false)
        .args([
            "--mode",
            "rpc",
            "--provider",
            "together",
            "--model",
            "configured-fixture",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(
        child.stdin.take().unwrap(),
        "{}",
        json!({"id":"models","type":"get_available_models"})
    )
    .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let reply = BufReader::new(output.stdout.as_slice())
        .lines()
        .map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap())
        .find(|reply| reply["id"] == "models")
        .unwrap();
    assert_eq!(reply["success"], true, "{reply}");
    assert!(
        reply["data"]["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| {
                model["id"] == "configured-fixture" && model["provider"] == "together"
            }),
        "{reply}"
    );
    server.join().unwrap();
}

#[test]
fn together_workspace_discovery_is_direct_and_replacement_inference_uses_the_proxy() {
    let root = tempfile::tempdir().unwrap();
    let launch = root.path().join("launch");
    let target = root.path().join("target");
    std::fs::create_dir(&launch).unwrap();
    std::fs::create_dir_all(target.join(".pi")).unwrap();
    let target_session = root.path().join("target.jsonl");
    Session::open(&target_session)
        .unwrap()
        .set_working_directory(&target)
        .unwrap();

    let relay = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", relay.local_addr().unwrap());
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let relay_key = if cfg!(unix) {
        "!printf relay-fixture"
    } else {
        "relay-fixture"
    };
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{
            "ollama":{"baseUrl":format!("{base}/ollama/v1")},
            "together":{
                "baseUrl":format!("{base}/together/v1"), "apiKey":relay_key,
                "models":[{"id":"separate-route", "baseUrl":format!("{base}/other/v1")}]
            }
        }})
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"defaultProvider":"ollama","defaultModel":"launch-model","httpProxy":proxy_url})
            .to_string(),
    )
    .unwrap();
    std::fs::write(
        target.join(".pi/settings.json"),
        json!({"defaultProvider":"together","defaultModel":"thinkingmachines/Inkling"}).to_string(),
    )
    .unwrap();

    let relay_addr = relay.local_addr().unwrap();
    let proxy_server = std::thread::spawn(move || {
        loop {
            let (mut socket, mut reader, first) = accept_proxy_request(proxy.try_clone().unwrap());
            assert_eq!(first.trim_end(), format!("CONNECT {relay_addr} HTTP/1.1"));
            let mut line = String::new();
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
            socket
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .unwrap();

            line.clear();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            let is_inference = line.starts_with("POST /together/v1/chat/completions ");
            assert!(
                is_inference
                    || line.starts_with("GET /ollama/api/ps ")
                    || line.starts_with("GET /together/api/ps "),
                "{line}"
            );
            let mut request = line.clone();
            let mut length = 0;
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
                request.push_str(&line);
            }
            request.push_str("x-fixture-proxy: forwarded\r\n\r\n");
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let mut origin = TcpStream::connect(relay_addr).unwrap();
            origin
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            origin.write_all(request.as_bytes()).unwrap();
            origin.write_all(&body).unwrap();
            std::io::copy(&mut origin, &mut socket).unwrap();
            if is_inference {
                break;
            }
        }
    });
    let server = std::thread::spawn(move || {
        let mut discovered = false;
        loop {
            let (mut socket, mut reader, first) = accept_proxy_request(relay.try_clone().unwrap());
            let mut authorization = None;
            let mut via_proxy = false;
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    match name.to_ascii_lowercase().as_str() {
                        "authorization" => authorization = Some(value.trim().to_owned()),
                        "x-fixture-proxy" => via_proxy = value.trim() == "forwarded",
                        "content-length" => length = value.trim().parse().unwrap(),
                        _ => {}
                    }
                }
            }
            if first.starts_with("GET /ollama/api/ps ")
                || first.starts_with("GET /together/api/ps ")
            {
                write!(
                    socket,
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                continue;
            }
            assert_eq!(authorization.as_deref(), Some("Bearer relay-fixture"));
            if first.starts_with("GET /together/v1/models ") {
                assert!(!via_proxy);
                assert!(!discovered);
                discovered = true;
                let body = r#"{"data":[{"id":"relay-replacement"},{"id":"separate-route"}]}"#;
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                continue;
            }
            assert!(
                first.starts_with("POST /together/v1/chat/completions "),
                "{first}"
            );
            assert!(discovered && via_proxy);
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["model"], "relay-replacement");
            let events = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"relay fixture answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
            break;
        }
    });

    let mut child = relay_fixture_cli(root.path(), true)
        .args([
            "--no-tools",
            "--no-skills",
            "--no-extensions",
            "--mode",
            "rpc",
            "--workspace",
        ])
        .arg(&launch)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let (events, received) = std::sync::mpsc::channel();
    let output = child.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if events
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    let mut observed = Vec::new();
    for request in [
        json!({"id":"start","type":"get_state"}),
        json!({"id":"switch","type":"switch_session","sessionPath":target_session}),
        json!({"id":"switched","type":"get_state"}),
        json!({"id":"new","type":"new_session"}),
        json!({"id":"after","type":"get_state"}),
        json!({"id":"prompt","type":"prompt","message":"fixture prompt"}),
    ] {
        writeln!(input, "{request}").unwrap();
        loop {
            let event = received.recv_timeout(Duration::from_secs(30)).unwrap();
            let matched = event["id"] == request["id"];
            observed.push(event);
            if matched {
                break;
            }
        }
    }
    while !observed.iter().any(|event| event["type"] == "agent_end") {
        observed.push(received.recv_timeout(Duration::from_secs(30)).unwrap());
    }
    assert!(
        observed.iter().any(|event| {
            event["type"] == "message_end"
                && event["message"]["content"].as_array().is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|part| part["text"] == "relay fixture answer")
                })
        }),
        "{:?}",
        observed.iter().find(|event| event["type"] == "agent_end")
    );
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    reader.join().unwrap();
    let events = observed;
    let reply = |id| events.iter().find(|event| event["id"] == id).unwrap();
    for id in ["switch", "new", "prompt"] {
        assert_eq!(reply(id)["success"], true, "{events:?}");
    }
    for (id, provider, model) in [
        ("start", "ollama", "launch-model"),
        ("switched", "together", "relay-replacement"),
        ("after", "together", "relay-replacement"),
    ] {
        assert_eq!(reply(id)["data"]["model"]["provider"], provider);
        assert_eq!(reply(id)["data"]["model"]["id"], model, "{events:?}");
    }
    server.join().unwrap();
    proxy_server.join().unwrap();
}

#[test]
fn together_saved_retired_id_uses_the_configured_case_and_model_route() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"together":{"baseUrl":"https://relay.example/v1","models":[{
            "id":"ThinkingMachines/INKLING",
            "api":"anthropic-messages",
            "baseUrl":"https://retired-model.example/v1"
        }]}}})
        .to_string(),
    )
    .unwrap();
    for settings in [
        json!({"defaultProvider":"together","defaultModel":"thinkingmachines/Inkling"}),
        json!({"defaultModel":"together/thinkingmachines/Inkling"}),
    ] {
        std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();
        for model in saved_model_states(saved_model_rpc(root.path(), &[], &[])) {
            assert_eq!(model["provider"], "together");
            assert_eq!(model["id"], "ThinkingMachines/INKLING");
            assert_eq!(model["api"], "anthropic-messages");
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let model_base = format!("http://{}/retired/v1", listener.local_addr().unwrap());
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"together":{"baseUrl":"https://relay.example/v1","models":[{
            "id":"ThinkingMachines/INKLING",
            "baseUrl":model_base
        }]}}})
        .to_string(),
    )
    .unwrap();
    let server = std::thread::spawn(move || {
        let (mut socket, mut reader, first) = accept_proxy_request(listener);
        assert!(
            first.starts_with("POST /retired/v1/chat/completions "),
            "{first}"
        );
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
            headers.push_str(&line);
        }
        assert!(
            headers
                .lines()
                .any(|line| line.eq_ignore_ascii_case("Authorization: Bearer inline-fixture"))
        );
        let size = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap())
            })
            .unwrap();
        let mut body = vec![0; size];
        reader.read_exact(&mut body).unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["model"], "ThinkingMachines/INKLING");
        let events = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
    });
    let output = relay_fixture_cli(root.path(), false)
        .args(["--api-key", "inline-fixture", "--print", "fixture prompt"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("ok"));
    server.join().unwrap();
}

#[test]
fn automatic_startup_uses_radius_catalogs_without_making_a_request() {
    let root = tempfile::tempdir().unwrap();
    let server = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    server.set_nonblocking(true).unwrap();
    let address = server.local_addr().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command.env_clear();
    for name in ["PATH", "SystemRoot", "HOME", "USERPROFILE", "TEMP", "TMP"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let mut child = command
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .env("PI_RADIUS_GATEWAY", format!("http://{address}"))
        .env("RADIUS_API_KEY", "radius-fixture")
        .env("GEMINI_API_KEY", "google-fixture")
        .args(["--mode", "rpc", "--no-session", "--no-mcp", "--offline"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n")
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let state = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|event| event["id"] == "state")
        .unwrap();
    assert_eq!(state["data"]["model"]["provider"], "google");
    assert_eq!(
        server.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn startup_chooses_authenticated_models_in_pi_provider_order() {
    let root = tempfile::tempdir().unwrap();
    let route = "https://example.invalid/v1";
    let models = json!({"providers":{"relay":{
        "api":"openai-completions", "baseUrl":route, "apiKey":"relay-fixture", "models":[{"id":"local-model"}]
    }}});
    std::fs::write(root.path().join("models.json"), models.to_string()).unwrap();
    for (anthropic, google, extra, expected_provider, expected_model) in [
        (true, true, vec![], "anthropic", "claude-opus-5-5"),
        (false, true, vec![], "google", "gemini-4-argon"),
        (false, false, vec![], "relay", "local-model"),
        (
            true,
            true,
            vec!["--provider", "ollama"],
            "ollama",
            "qwen2.5:7b",
        ),
        (
            true,
            true,
            vec!["--api-key", "inline-fixture"],
            "ollama",
            "qwen2.5:7b",
        ),
        (
            true,
            true,
            vec!["--models", "google/gemini-4-argon"],
            "google",
            "gemini-4-argon",
        ),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command.env_clear();
        for name in ["PATH", "SystemRoot", "HOME", "USERPROFILE", "TEMP", "TMP"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        if anthropic {
            command.env("ANTHROPIC_API_KEY", "anthropic-fixture");
        }
        if google {
            command.env("GEMINI_API_KEY", "google-fixture");
        }
        let mut process = command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args(["--mode", "rpc", "--no-session", "--no-mcp", "--offline"])
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        process.stdin.take().unwrap().write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"new\",\"type\":\"new_session\"}\n{\"id\":\"after\",\"type\":\"get_state\"}\n").unwrap();
        let output = process.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let events: Vec<Value> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for id in ["state", "after"] {
            let event = events.iter().find(|event| event["id"] == id).unwrap();
            assert_eq!(event["data"]["model"]["provider"], expected_provider);
            assert_eq!(event["data"]["model"]["id"], expected_model);
        }
    }
}

#[test]
fn selected_builtin_provider_uses_its_pi_default_without_a_model() {
    for (settings, provider_args) in [
        (json!({}), vec!["--provider", "google"]),
        (json!({"defaultProvider":"google"}), vec![]),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("settings.json"), settings.to_string()).unwrap();
        let mut process = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env("GEMINI_API_KEY", "fixture")
            .args(["--mode", "rpc", "--no-session", "--no-mcp", "--offline"])
            .args(provider_args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        process.stdin.take().unwrap().write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"new\",\"type\":\"new_session\"}\n{\"id\":\"after\",\"type\":\"get_state\"}\n").unwrap();
        let output = process.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let events: Vec<Value> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for id in ["state", "after"] {
            let event = events.iter().find(|event| event["id"] == id).unwrap();
            assert_eq!(event["data"]["model"]["provider"], "google");
            assert_eq!(event["data"]["model"]["id"], "gemini-4-argon");
        }
    }
}

#[test]
fn provider_flag_without_model_survives_workspace_refresh_and_new_session() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("models.json"), json!({"providers":{
        "ollama":{"baseUrl":"https://example.invalid/v1","models":[{"id":"alpha"}]},
        "relay":{"baseUrl":"https://example.invalid/v1","api":"openai-completions","models":[{"id":"beta"}]}
    }}).to_string()).unwrap();
    std::fs::write(root.path().join("settings.json"), json!({"defaultProvider":"ollama","defaultModel":"alpha","enabledModels":["ollama/alpha","relay/beta"]}).to_string()).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", root.path())
        .args([
            "--mode",
            "rpc",
            "--no-session",
            "--no-mcp",
            "--offline",
            "--provider",
            "relay",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(b"{\"id\":\"before\",\"type\":\"get_state\"}\n{\"id\":\"new\",\"type\":\"new_session\"}\n{\"id\":\"after\",\"type\":\"get_state\"}\n").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let events: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for id in ["before", "after"] {
        let state = events.iter().find(|event| event["id"] == id).unwrap();
        assert_eq!(state["data"]["model"]["provider"], "relay", "{state}");
        assert_eq!(state["data"]["model"]["id"], "beta", "{state}");
    }
}

#[test]
fn supplied_compaction_handles_imports_with_both_retention_modes() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("settings.json"),
        json!({"compaction":{"keepRecentTokens":1}}).to_string(),
    )
    .unwrap();
    let source = root.path().join("pi.jsonl");
    let journal = root.path().join("native.jsonl");
    let entries = [
        json!({"type":"session","version":3,"cwd":root.path()}),
        json!({"type":"message","id":"old","parentId":null,"message":{"role":"user","content":"old turn"}}),
        json!({"type":"message","id":"script","parentId":"old","message":{"role":"assistant","content":[
            {"type":"toolCall","id":"call","name":"codemode","arguments":{}}
        ]}}),
        json!({"type":"message","id":"result","parentId":"script","message":{
            "role":"toolResult","toolCallId":"call","toolName":"codemode","content":[],
            "nestedCalls":{"complete":true,"calls":[
                {"id":"call/1","name":"write","arguments":{"path":"written.ts"},"status":"ok"}
            ]}
        }}),
        json!({"type":"message","id":"new","parentId":"result","message":{"role":"user","content":"retained turn"}}),
    ];
    let jsonl = |rows: &[Value]| {
        rows.iter()
            .map(|row| row.to_string() + "\n")
            .collect::<String>()
    };
    std::fs::write(&source, jsonl(&entries)).unwrap();

    let command = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi"));
        cmd.current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "--offline",
                "--no-mcp",
                "--no-trust",
                "--no-extensions",
                "--session",
            ])
            .arg(&journal)
            .stdin(Stdio::null());
        cmd
    };
    let imported = command().arg("import").arg(&source).output().unwrap();
    assert!(imported.status.success(), "{imported:?}");
    let valid = std::fs::read_to_string(&journal).unwrap();
    let mut entries: Vec<Value> = valid
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let result = entries
        .iter_mut()
        .find(|row| row["event"]["entry"]["id"] == "result")
        .unwrap();
    let count = &mut result["piRsRecordMetadata"]["pi_rs_import_conversion_count_v1"];
    assert_eq!(*count, json!(1));
    *count = json!(0);
    let corrupted = jsonl(&entries);

    let summary = "  supplied summary  ";
    for turns in [&[][..], &["--keep-turns", "1"][..]] {
        let compact = || {
            command()
                .args([
                    "--model",
                    "anthropic/claude-opus-4-6",
                    "--api-key",
                    "fixture-key",
                ])
                .args(["compact", "--summary", summary])
                .args(turns)
                .output()
                .unwrap()
        };
        std::fs::write(&journal, &corrupted).unwrap();
        let rejected = compact();
        assert!(!rejected.status.success(), "{rejected:?}");
        assert!(
            String::from_utf8_lossy(&rejected.stderr)
                .contains("invalid imported Pi conversion provenance"),
            "{rejected:?}"
        );
        assert!(
            !Session::open(&journal)
                .unwrap()
                .records()
                .iter()
                .any(|record| { matches!(record.event, pi_rs::Event::Compacted { .. }) })
        );

        std::fs::write(&journal, &valid).unwrap();
        let accepted = compact();
        assert!(accepted.status.success(), "{accepted:?}");
        let session = Session::open(&journal).unwrap();
        let record = session
            .records()
            .iter()
            .find(|record| matches!(record.event, pi_rs::Event::Compacted { .. }))
            .unwrap();
        assert!(
            matches!(&record.event, pi_rs::Event::Compacted { summary: text, .. } if text == summary)
        );
        assert_eq!(
            session.record_metadata(record.id).unwrap()["details"],
            json!({"readFiles": [], "modifiedFiles": ["written.ts"]})
        );
    }
}

#[cfg(unix)]
#[test]
fn supplied_compaction_hooks_trigger_durable_turns_in_print_mode() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("compact-hooks.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-v2' in sys.argv:
    frame=json.loads(sys.stdin.readline()); request=frame['request']; kind=request['type']
    assert kind in ('before_compaction','after_compaction')
    print(json.dumps({'type':'send_message','delivery':'triggerTurn','message':{'customType':'compact-hook','content':'same input','display':False}}),flush=True)
    assert json.loads(sys.stdin.readline())=={'Ok':None}
    result=[request['summary'],request['keep_turns'],{'allow':True,'reason':None}] if kind=='before_compaction' else None
    print(json.dumps({'type':'complete','response':{'Ok':result}}),flush=True)
else:
    request=json.load(sys.stdin)
    if request['type']=='describe': result={'id':'compact-hook','dependencies':[],'commands':[],'tools':[],'compaction_hook_host_calls':True}
    elif request['type']=='before_request': result=request['request']
    else: result=None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = root.path().join("session.jsonl");
    let mut session = Session::open(&path).unwrap();
    session
        .append_user_with_images("old".into(), vec![], None)
        .unwrap();
    drop(session);
    let (endpoint, server) = model_fixture();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .arg("--session")
        .arg(&path)
        .args([
            "--no-mcp",
            "--no-trust",
            "--endpoint",
            &endpoint,
            "--extension",
        ])
        .arg(&extension)
        .args(["compact", "--summary", "summary", "--keep-turns", "0"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    server.join().unwrap();
    let session = Session::open(path).unwrap();
    assert!(session.pending_custom_trigger().is_none());
    assert_eq!(session.records().iter().filter(|record| matches!(&record.event,
        pi_rs::Event::CustomMessageDelivered { message, .. } if message.custom_type == "compact-hook")).count(), 2);
}

#[cfg(unix)]
#[test]
fn rpc_discovered_prompt_reports_extension_source() {
    use std::os::unix::fs::PermissionsExt;
    struct KillOnDrop(std::process::Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let root = tempfile::tempdir().unwrap();
    let extension_path = "native\u{3000}extensions/fixture.js";
    let extension = root.path().join(extension_path);
    let prompt = root.path().join("my\u{3000}prompts/discovered.md");
    let other_prompt = root.path().join("my prompts/discovered.md");
    for path in [&extension, &prompt, &other_prompt] {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    }
    std::fs::write(&prompt, "---\ndescription: discovered prompt\n---\nHello").unwrap();
    std::fs::write(&other_prompt, "Different prompt").unwrap();
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
request=json.load(sys.stdin)
if request['type']=='describe': result={'id':'fixture','dependencies':[],'commands':[],'tools':[],'resource_discovery_hook':True}
elif request['type']=='discover_resources': result={'skillPaths':[],'promptPaths':['missing/../my\u3000prompts/discovered.md'],'themePaths':['missing-theme.json']}
else: result=None
print(json.dumps({'version':1,'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path().join("home"))
            .args([
                "--mode",
                "rpc",
                "--no-mcp",
                "--no-trust",
                "--offline",
                "--extension",
            ])
            .arg(extension_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut input = child.0.stdin.take().unwrap();
    let output = child.0.stdout.take().unwrap();
    let mut stderr = child.0.stderr.take().unwrap();
    let stderr_reader = std::thread::spawn(move || {
        let mut text = String::new();
        stderr.read_to_string(&mut text).unwrap();
        text
    });
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    writeln!(input, "{}", json!({"id":"commands", "type":"get_commands"})).unwrap();
    input.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let response = loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let event = receiver.recv_timeout(remaining).unwrap();
        assert!(
            !event.to_string().contains("missing-theme.json"),
            "resource warnings belong on stderr: {event}"
        );
        if event["id"] == "commands" {
            break event;
        }
    };
    let command = response["data"]["commands"]
        .as_array()
        .unwrap()
        .iter()
        .find(|command| command["name"] == "discovered")
        .unwrap();
    assert_eq!(
        command["sourceInfo"],
        json!({
            "path":prompt.canonicalize().unwrap(), "source":"extension:fixture",
            "scope":"temporary", "origin":"top-level",
            "baseDir":extension.parent().unwrap().canonicalize().unwrap()
        })
    );
    writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    drop(input);
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "RPC process did not exit");
        std::thread::sleep(Duration::from_millis(10));
    };
    reader.join().unwrap();
    let stderr = stderr_reader.join().unwrap();
    assert!(
        status.success(),
        "RPC process exited with {status}: {stderr}"
    );
    assert_eq!(
        stderr
            .lines()
            .filter(|line| line.ends_with("missing-theme.json was not found"))
            .count(),
        1,
        "{stderr}"
    );
}

// Workers inherit the CLI's process group. Executable extensions have their own
// groups and these fixtures exit when their protocol input closes.
#[cfg(unix)]
struct CliFixtureGroup(Option<libc::pid_t>);

#[cfg(unix)]
impl CliFixtureGroup {
    fn new(child: &tokio::process::Child) -> Self {
        Self(Some(child.id().unwrap() as libc::pid_t))
    }

    fn kill(&mut self) -> std::io::Result<()> {
        let Some(pid) = self.0.take() else {
            return Ok(());
        };
        // The fixture starts the CLI in a new group with this ID.
        if unsafe { libc::kill(-pid, libc::SIGKILL) } == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            return Ok(());
        }
        Err(error)
    }

    async fn reap_after_failure(&mut self, child: &mut tokio::process::Child) -> String {
        let signal = match self.kill() {
            Ok(()) => String::new(),
            Err(error) => {
                let fallback = child.start_kill();
                format!("process group kill failed: {error}; direct child kill: {fallback:?}; ")
            }
        };
        let wait = match tokio::time::timeout(Duration::from_secs(2), child.wait()).await {
            Ok(Ok(status)) => format!("CLI exit status: {status}"),
            Ok(Err(error)) => format!("CLI wait failed: {error}"),
            Err(error) => format!("CLI reap timed out: {error}"),
        };
        format!("{signal}{wait}")
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

#[cfg(unix)]
impl Drop for CliFixtureGroup {
    fn drop(&mut self) {
        if let Err(error) = self.kill() {
            let _ = writeln!(
                std::io::stderr().lock(),
                "fixture process group kill failed: {error}"
            );
        }
    }
}

#[cfg(unix)]
fn cli_fixture_diagnostics(stdout: &[u8], stderr_path: &std::path::Path) -> String {
    let stderr = std::fs::read(stderr_path).unwrap_or_default();
    format!(
        "stdout: {:?}; stderr: {}",
        String::from_utf8_lossy(stdout),
        String::from_utf8_lossy(&stderr)
    )
}

#[cfg(unix)]
#[tokio::test]
async fn json_session_start_emits_committed_custom_entry_before_first_turn() {
    json_session_start_entry_case(false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn json_session_start_reports_extension_failure_only_on_stderr() {
    json_session_start_entry_case(true).await;
}

#[cfg(unix)]
async fn json_session_start_entry_case(fail_startup: bool) {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("lifecycle.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-v1' in sys.argv:
    request=json.load(sys.stdin)
    if request['type']=='describe': result={'id':'lifecycle','dependencies':[],'commands':[],'tools':[],'lifecycle_hook':True,'session_lifecycle_hook':True,'lifecycle_host_calls':True}
    elif request['type']=='before_request': result=request['request']
    else: result=None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
else:
    frame=json.loads(sys.stdin.readline())
    event=frame['request']['event']['type']
    if event in ('session_start','session_shutdown'):
        assert frame['has_custom_entries'] and frame['has_custom_entry_read']
        print(json.dumps({'type':'list_custom_entries','custom_type':'lifecycle'}),flush=True)
        previous=json.loads(sys.stdin.readline())['Ok']
        assert len(previous)==(0 if event=='session_start' else 1)
        print(json.dumps({'type':'append_entry','entry':{'customType':'lifecycle','data':{'event':event}}}),flush=True)
        assert json.loads(sys.stdin.readline())=={'Ok':None}
    print(json.dumps({'type':'complete','response':{'Ok':None}}),flush=True)
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let delayed_extension = root.path().join("delayed.py");
    std::fs::write(&delayed_extension, r##"#!/usr/bin/env python3
import json, os, pathlib, select, sys, time
if '--pi-rs-extension-v1' in sys.argv:
    request=json.load(sys.stdin)
    if request['type']=='describe': result={'id':'delayed','dependencies':['lifecycle'],'commands':[],'tools':[],'lifecycle_hook':True,'session_lifecycle_hook':True,'lifecycle_host_calls':True}
    elif request['type']=='before_request': result=request['request']
    else: result=None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
else:
    frame=json.loads(sys.stdin.readline())
    event=frame['request']['event']['type']
    response={'Ok':None}
    if event=='session_start':
        gate=pathlib.Path(os.environ['PI_TEST_STARTUP_GATE'])
        gate.with_suffix('.waiting').touch()
        # Bound the gate independently in case an inherited descriptor keeps stdin open.
        deadline=time.monotonic()+40
        while not gate.exists():
            remaining=deadline-time.monotonic()
            if remaining <= 0:
                raise TimeoutError('startup fixture gate was never released')
            # The host sends no input while this fixture holds the gate.
            if select.select([sys.stdin], [], [], min(0.01, remaining))[0]:
                assert not sys.stdin.buffer.read(1)
                sys.exit(0)
        print(json.dumps({'type':'append_entry','entry':{'customType':'delayed','data':{'event':event}}}),flush=True)
        assert json.loads(sys.stdin.readline())=={'Ok':None}
        if os.environ['PI_TEST_FAIL_STARTUP']=='1':
            response={'Err':'startup fixture failure'}
    print(json.dumps({'type':'complete','response':response}),flush=True)
"##).unwrap();
    std::fs::set_permissions(&delayed_extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let gate = root.path().join("startup.release");
    let session_path = root.path().join("session.jsonl");
    Session::open(&session_path)
        .unwrap()
        .append_custom_entry(pi_rs::CustomEntry {
            custom_type: "existing".into(),
            data: Some(json!("already in history")),
        })
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let serve_model = async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let (socket, _) = tokio::time::timeout_at(deadline, listener.accept()).await??;
            let mut socket = tokio::io::BufReader::new(socket);
            let mut length = 0;
            let mut metadata_request = false;
            loop {
                let mut line = String::new();
                tokio::time::timeout(Duration::from_secs(5), socket.read_line(&mut line)).await??;
                if line.is_empty() || line == "\r\n" {
                    break;
                }
                metadata_request |= line.starts_with("GET /api/ps ");
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().map_err(std::io::Error::other)?;
                }
            }
            if metadata_request {
                socket
                    .get_mut()
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await?;
                continue;
            }
            let mut body = vec![0; length];
            tokio::time::timeout(Duration::from_secs(5), socket.read_exact(&mut body)).await??;
            let request: Value = serde_json::from_slice(&body)?;
            if serde_json::to_string(&request["messages"])?.contains("session_start") {
                return Err(std::io::Error::other(
                    "startup entry leaked into model context",
                ));
            }
            let response = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            socket.get_mut().write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{response}", response.len()).as_bytes()).await?;
            return Ok(());
        }
    };
    let stderr_path = root.path().join("stderr");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .env("PI_TEST_FAIL_STARTUP", if fail_startup { "1" } else { "0" })
        .env("PI_TEST_STARTUP_GATE", &gate)
        .arg("--session")
        .arg(&session_path)
        .args([
            "--no-mcp",
            "--no-trust",
            "--endpoint",
            &endpoint,
            "--extension",
        ])
        .arg(&extension)
        .arg("--extension")
        .arg(&delayed_extension)
        .args(["--mode", "json", "same input"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(std::fs::File::create(&stderr_path).unwrap())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut group = CliFixtureGroup::new(&child);
    let mut stdout = tokio::io::BufReader::new(child.stdout.take().unwrap());
    let mut transcript = Vec::new();
    let exchange = async {
        let waiting = gate.with_extension("waiting");
        let startup = async {
            while !waiting.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::pin!(startup);
        let deadline = tokio::time::sleep(Duration::from_secs(30));
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                biased;
                _ = &mut deadline => return Err("JSON startup hook did not reach its gate".into()),
                _ = &mut startup => break,
                read = stdout.read_until(b'\n', &mut transcript) => {
                    if read.map_err(|error| format!("reading JSON startup stdout: {error}"))? == 0 {
                        return Err("JSON stdout closed before the startup hook reached its gate".into());
                    }
                }
            }
        }

        // Keep the second hook blocked until stdout delivers the first commit.
        let startup = tokio::time::timeout(Duration::from_secs(7), async {
            while transcript
                .iter()
                .filter(|&&byte| byte == b'\n')
                .take(2)
                .count()
                < 2
            {
                if stdout.read_until(b'\n', &mut transcript).await? == 0 {
                    return Err(std::io::Error::other("stdout closed"));
                }
            }
            Ok::<_, std::io::Error>(())
        })
        .await;
        let expected = "session header and first entry must arrive while the next hook is blocked";
        startup
            .map_err(|error| format!("{expected}: {error}"))?
            .map_err(|error| format!("{expected}: {error}"))?;

        let startup: Vec<Value> = transcript
            .split_inclusive(|&byte| byte == b'\n')
            .take(2)
            .map(serde_json::from_slice)
            .collect::<Result<_, _>>()
            .map_err(|error| format!("invalid JSON startup event: {error}"))?;
        if startup[0]["type"] != "session"
            || startup[1]["type"] != "entry_appended"
            || startup[1]["entry"]["customType"] != "lifecycle"
        {
            return Err("unexpected JSON header or first committed entry".into());
        }

        std::fs::write(&gate, "")
            .map_err(|error| format!("releasing JSON startup gate: {error}"))?;
        let (_, status, ()) = tokio::time::timeout(Duration::from_secs(25), async {
            tokio::try_join!(
                stdout.read_to_end(&mut transcript),
                child.wait(),
                serve_model
            )
        })
        .await
        .map_err(|error| format!("JSON turn did not exit and close stdout: {error}"))?
        .map_err(|error| format!("finishing JSON turn: {error}"))?;
        if !status.success() {
            return Err(format!("JSON process exited with {status}"));
        }
        Ok::<(), String>(())
    };
    if let Err(error) = exchange.await {
        let cleanup = group.reap_after_failure(&mut child).await;
        panic!(
            "{error}; {cleanup}; {}",
            cli_fixture_diagnostics(&transcript, &stderr_path)
        );
    }
    let transcript = String::from_utf8(transcript).unwrap();
    let events: Vec<Value> = transcript
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let stderr = std::fs::read_to_string(&stderr_path).unwrap();
    assert_eq!(
        stderr.contains("startup fixture failure"),
        fail_startup,
        "{stderr}"
    );
    assert_eq!(events[0]["type"], "session");
    assert_eq!(events[1]["type"], "entry_appended");
    assert_eq!(events[2]["type"], "entry_appended", "{events:?}");
    assert_eq!(events[3]["type"], "agent_start", "{events:?}");
    for event in &events {
        assert_ne!(event["event"], "custom_entry", "{events:?}");
        assert_ne!(event["type"], "extension_error", "{events:?}");
    }
    let appended: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "entry_appended")
        .collect();
    assert_eq!(appended.len(), 2);
    assert_eq!(appended[1]["entry"]["customType"], "delayed");
    assert_eq!(appended[1]["entry"]["parentId"], appended[0]["entry"]["id"]);
    assert_eq!(appended[0]["entry"]["type"], "custom");
    assert_eq!(appended[0]["entry"]["customType"], "lifecycle");
    assert_eq!(
        appended[0]["entry"]["data"],
        json!({"event":"session_start"})
    );
    assert!(appended[0]["entry"]["id"].is_string());
    assert!(appended[0]["entry"]["timestamp"].is_string());
    let session = Session::open(session_path).unwrap();
    let entries: Vec<_> = session
        .branch()
        .iter()
        .filter_map(|record| match &record.event {
            pi_rs::Event::CustomEntry { entry } if entry.custom_type == "lifecycle" => {
                entry.data.clone()
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        entries,
        vec![
            json!({"event":"session_start"}),
            json!({"event":"session_shutdown"})
        ]
    );
    group.disarm();
}

#[cfg(unix)]
#[test]
fn resource_discovery_trigger_runs_before_print_prompt() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("resources.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-v2' in sys.argv:
    frame=json.loads(sys.stdin.readline())
    assert frame['request']['type']=='discover_resources'
    print(json.dumps({'type':'send_message','delivery':'triggerTurn','message':{'customType':'resources','content':'same input','display':False}}),flush=True)
    assert json.loads(sys.stdin.readline())=={'Ok':None}
    print(json.dumps({'type':'complete','response':{'Ok':{'skillPaths':[],'promptPaths':[],'themePaths':[]}}}),flush=True)
else:
    request=json.load(sys.stdin)
    if request['type']=='describe': result={'id':'resources','dependencies':[],'commands':[],'tools':[],'resource_discovery_hook':True,'resources_hook_host_calls':True}
    elif request['type']=='before_request': result=request['request']
    else: result=None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let session_path = root.path().join("session.jsonl");
    let (endpoint, server) = model_fixture();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .arg("--session")
        .arg(&session_path)
        .args([
            "--no-mcp",
            "--no-trust",
            "--endpoint",
            &endpoint,
            "--extension",
        ])
        .arg(&extension)
        .args(["--print", "same input"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    server.join().unwrap();
    let session = Session::open(session_path).unwrap();
    let branch = session.branch();
    let custom = branch.iter().position(|r| matches!(&r.event, pi_rs::Event::CustomMessageDelivered { message, .. } if message.custom_type == "resources")).unwrap();
    let user = branch
        .iter()
        .position(
            |r| matches!(&r.event, pi_rs::Event::User { content, .. } if content == "same input"),
        )
        .unwrap();
    assert!(custom < user);
    assert!(session.pending_custom_trigger().is_none());
}

#[cfg(unix)]
#[test]
fn rpc_shell_hook_journals_custom_message_before_reply() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("shell-message.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-v2' in sys.argv:
    frame=json.loads(sys.stdin.readline())
    assert frame['request']['type']=='user_bash'
    print(json.dumps({'type':'send_message','delivery':'nextTurn','message':{'customType':'shell','content':'queued from shell','display':False,'details':{'source':'shell'}}}),flush=True)
    assert json.loads(sys.stdin.readline())=={'Ok':None}
    print(json.dumps({'type':'complete','response':{'Ok':{'output':'intercepted','exitCode':0}}}),flush=True)
else:
    request=json.load(sys.stdin)
    result={'id':'shell-message','dependencies':[],'commands':[],'tools':[],'user_bash_hook':True,'user_bash_hook_host_calls':True} if request['type']=='describe' else None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let session_path = root.path().join("session.jsonl");
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .arg("--session")
        .arg(&session_path)
        .args([
            "--mode",
            "rpc",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--extension",
        ])
        .arg(&extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (sender, receive) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender
                .send(serde_json::from_str::<Value>(&line).unwrap())
                .is_err()
            {
                break;
            }
        }
    });
    writeln!(
        input,
        "{}",
        json!({"type":"bash","id":"shell","command":"echo hi"})
    )
    .unwrap();
    input.flush().unwrap();
    loop {
        let event = receive
            .recv_timeout(Duration::from_secs(15))
            .unwrap_or_else(|error| {
                let _ = child.kill();
                panic!("shell callback timed out: {error}")
            });
        if event["type"] == "response" && event["id"] == "shell" {
            assert_eq!(event["success"], true, "{event}");
            break;
        }
    }
    writeln!(input, "{{\"type\":\"shutdown\"}}").unwrap();
    drop(input);
    let output = child.wait_with_output().unwrap();
    reader.join().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let session = Session::open(session_path).unwrap();
    let pending = session.queued_custom_messages();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].1.message.custom_type, "shell");
    assert_eq!(
        pending[0].1.message.details,
        Some(json!({"source":"shell"}))
    );
}

#[cfg(unix)]
#[tokio::test]
async fn rpc_streamed_shell_operation_can_send_custom_message() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("shell-stream.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-v2' in sys.argv:
    frame=json.loads(sys.stdin.readline()); kind=frame['request']['type']
    if kind=='user_bash_operations': result=True
    elif kind=='execute_user_bash':
        print(json.dumps({'type':'progress','partial_result':{'shellOutput':list(b'before')}}),flush=True)
        assert json.loads(sys.stdin.readline())=={'Ok':None}
        print(json.dumps({'type':'send_message','delivery':'nextTurn','message':{'customType':'stream-shell','content':'queued','display':False}}),flush=True)
        assert json.loads(sys.stdin.readline())=={'Ok':None}
        print(json.dumps({'type':'progress','partial_result':{'shellOutput':list(b'after')}}),flush=True)
        assert json.loads(sys.stdin.readline())=={'Ok':None}
        result=0
    else: raise AssertionError(kind)
    print(json.dumps({'type':'complete','response':{'Ok':result}}),flush=True)
else:
    request=json.load(sys.stdin)
    result={'id':'shell-stream','dependencies':[],'commands':[],'tools':[],'user_bash_operations_hook':True,'user_bash_hook_host_calls':True,'user_bash_stream_host_calls':True} if request['type']=='describe' else None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let session_path = root.path().join("session.jsonl");
    let stderr_path = root.path().join("stderr");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .arg("--session")
        .arg(&session_path)
        .args([
            "--mode",
            "rpc",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--extension",
        ])
        .arg(&extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(std::fs::File::create(&stderr_path).unwrap())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut group = CliFixtureGroup::new(&child);
    let mut input = child.stdin.take().unwrap();
    let mut stdout = tokio::io::BufReader::new(child.stdout.take().unwrap());
    let mut last_event = Vec::new();
    let mut shutdown_output = Vec::new();
    let exchange = async {
        // get_commands starts the extension worker that will handle bash.
        let startup = streamed_shell_fixture_request(
            &mut input,
            &mut stdout,
            &mut last_event,
            json!({"type":"get_commands","id":"startup"}),
            Duration::from_secs(30),
        )
        .await?;
        if startup["success"] != true {
            return Err(format!("RPC startup rejected: {startup}"));
        }

        let response = streamed_shell_fixture_request(
            &mut input,
            &mut stdout,
            &mut last_event,
            json!({"type":"bash","id":"shell","command":"echo hi"}),
            Duration::from_secs(15),
        )
        .await?;
        if response["success"] != true || response["data"]["output"] != "beforeafter" {
            return Err(format!("unexpected RPC shell response: {response}"));
        }

        let (_, status) = tokio::time::timeout(Duration::from_secs(30), async {
            input.write_all(b"{\"type\":\"shutdown\"}\n").await?;
            drop(input);
            tokio::try_join!(stdout.read_to_end(&mut shutdown_output), child.wait())
        })
        .await
        .map_err(|error| format!("RPC shutdown did not exit and close stdout: {error}"))?
        .map_err(|error| format!("RPC shutdown I/O: {error}"))?;
        for line in shutdown_output.split_inclusive(|&byte| byte == b'\n') {
            serde_json::from_slice::<Value>(line)
                .map_err(|error| format!("invalid RPC shutdown event: {error}"))?;
        }
        if !status.success() {
            return Err(format!("RPC process exited with {status}"));
        }
        Ok(())
    };
    if let Err(error) = exchange.await {
        let cleanup = group.reap_after_failure(&mut child).await;
        panic!(
            "{error}; {cleanup}; last event: {:?}; {}",
            String::from_utf8_lossy(&last_event),
            cli_fixture_diagnostics(&shutdown_output, &stderr_path)
        );
    }
    let session = Session::open(session_path).unwrap();
    assert_eq!(session.queued_custom_messages().len(), 1);
    assert_eq!(
        session.queued_custom_messages()[0].1.message.custom_type,
        "stream-shell"
    );
    group.disarm();
}

#[cfg(unix)]
async fn streamed_shell_fixture_request(
    input: &mut tokio::process::ChildStdin,
    stdout: &mut tokio::io::BufReader<tokio::process::ChildStdout>,
    last_event: &mut Vec<u8>,
    request: Value,
    timeout: Duration,
) -> Result<Value, String> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    use tokio::time::{Instant, timeout_at};

    let id = request["id"].as_str().unwrap();
    let command = request["type"].as_str().unwrap();
    let deadline = Instant::now() + timeout;
    timeout_at(deadline, input.write_all(format!("{request}\n").as_bytes()))
        .await
        .map_err(|error| format!("RPC {id} stdin timed out: {error}"))?
        .map_err(|error| format!("RPC {id} stdin write failed: {error}"))?;
    let mut line = Vec::new();
    loop {
        if Instant::now() >= deadline {
            return Err(format!("RPC {id} response timed out"));
        }
        let read = timeout_at(deadline, stdout.read_until(b'\n', &mut line))
            .await
            .map_err(|error| format!("RPC {id} response timed out: {error}"))?
            .map_err(|error| format!("RPC {id} stdout read failed: {error}"))?;
        if read == 0 {
            return Err(format!("RPC stdout closed while waiting for {id}"));
        }
        std::mem::swap(last_event, &mut line);
        line.clear();
        if Instant::now() >= deadline {
            return Err(format!("RPC {id} response timed out"));
        }
        let event: Value = serde_json::from_slice(last_event)
            .map_err(|error| format!("invalid RPC event while waiting for {id}: {error}"))?;
        if event["type"] == "response" && event["id"] == id {
            if event["command"] != command {
                return Err(format!(
                    "RPC {id} expected command {command:?}, got {}",
                    event["command"]
                ));
            }
            return Ok(event);
        }
    }
}

fn read_kimi_fixture_request(stream: TcpStream) -> std::io::Result<(TcpStream, String, Vec<u8>)> {
    // Accepted sockets can inherit nonblocking mode on Windows and macOS.
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut first = String::new();
    if reader.read_line(&mut first)? == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "missing HTTP request",
        ));
    }
    let mut length = 0;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "incomplete HTTP headers",
            ));
        }
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value
                .trim()
                .parse::<usize>()
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        }
    }
    if length > 64 * 1024 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "oversized HTTP request",
        ));
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    Ok((stream, first, body))
}

#[test]
fn kimi_fixture_waits_for_request_bytes_after_accept() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();
    let (read_tx, read_rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        let stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(10))
                }
                Err(error) => panic!("accept failed: {error}"),
            }
        };
        accepted_tx.send(()).unwrap();
        let (_, first, body) = read_kimi_fixture_request(stream).unwrap();
        read_tx.send((first, body)).unwrap();
    });
    let mut client = TcpStream::connect(address).unwrap();
    accepted_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(read_rx.recv_timeout(Duration::from_millis(150)).is_err());
    client
        .write_all(b"POST /api/oauth/token HTTP/1.1\r\nContent-Length: 4\r\n\r\ntest")
        .unwrap();
    let (first, body) = read_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(first.starts_with("POST /api/oauth/token "));
    assert_eq!(body, b"test");
    server.join().unwrap();
}

#[test]
fn kimi_bearer_minimum_matches_pi_window_after_persisting_refresh() {
    for (minimum, expires_in, succeeds) in [
        ("30s", 120, false),
        ("3m", 120, false),
        ("30s", 600, true),
        ("15m", 600, false),
    ] {
        let root = tempfile::tempdir().unwrap();
        let auth = root.path().join("auth.json");
        std::fs::write(&auth, json!({"kimi-coding":{"type":"oauth","access":"old","refresh":"old-refresh","expires":0},"other":{"type":"api_key","key":"keep"}}).to_string()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let host = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(15);
            let stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error)
                        if error.kind() == std::io::ErrorKind::WouldBlock
                            && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) => panic!("token request not received: {error}"),
                }
            };
            let (mut stream, first, request) = read_kimi_fixture_request(stream).unwrap();
            assert!(first.starts_with("POST /api/oauth/token "));
            assert!(String::from_utf8_lossy(&request).contains("refresh_token=old-refresh"));
            let body = format!(
                r#"{{"access_token":"new","refresh_token":"rotated","expires_in":{expires_in}}}"#
            );
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env("KIMI_CODE_OAUTH_HOST", host)
            .env_remove("KIMI_API_KEY")
            .args([
                "--provider",
                "kimi-coding",
                "auth",
                "print-bearer-token",
                "--min-expiry",
                minimum,
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let timed_out = child.try_wait().unwrap().is_none();
        if timed_out {
            let _ = child.kill();
        }
        let output = child.wait_with_output().unwrap();
        server.join().unwrap();
        assert!(
            !timed_out,
            "Kimi auth command timed out: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            output.status.success(),
            succeeds,
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        if succeeds {
            assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "new");
        }
        let stored: Value = serde_json::from_slice(&std::fs::read(auth).unwrap()).unwrap();
        assert_eq!(stored["kimi-coding"]["refresh"], "rotated");
        assert_eq!(stored["other"]["key"], "keep");
    }
}

#[cfg(unix)]
#[test]
fn kimi_auth_commands_wait_for_refresh_after_sigint() {
    for command in ["check", "print-bearer-token"] {
        let root = tempfile::tempdir().unwrap();
        let auth = root.path().join("auth.json");
        std::fs::write(&auth, json!({"kimi-coding":{"type":"oauth","access":"old","refresh":"old-refresh","expires":0}}).to_string()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let host = format!("http://{}", listener.local_addr().unwrap());
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut bytes = [0; 4096];
            assert!(socket.read(&mut bytes).unwrap() > 0);
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            let body = r#"{"access_token":"new","refresh_token":"rotated","expires_in":3600}"#;
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });
        let barrier = tempfile::NamedTempFile::new().unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_WORKER_REFRESH_BARRIER", barrier.path())
            .env("PI_RS_HOME", root.path())
            .env("KIMI_CODE_OAUTH_HOST", host)
            .args(["--provider", "kimi-coding", "auth", command])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(matches!(
            barrier.as_file().try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            child.try_wait().unwrap().is_none(),
            "{command} exited during refresh"
        );
        release_tx.send(()).unwrap();
        let output = child.wait_with_output().unwrap();
        server.join().unwrap();
        assert_eq!(
            output.status.code(),
            Some(130),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stored: Value = serde_json::from_slice(&std::fs::read(&auth).unwrap()).unwrap();
        assert_eq!(stored["kimi-coding"]["refresh"], "rotated");
        barrier.as_file().try_lock().unwrap();
        barrier.as_file().unlock().unwrap();
    }
}

#[test]
fn auth_check_with_model_uses_catalog_resolution_without_crossing_endpoints() {
    let root = tempfile::tempdir().unwrap();
    let models = json!({"providers":{
        "relay-one":{"api":"openai-completions","baseUrl":"https://one.example/v1","apiKey":"fixture-one",
            "models":[{"id":"widget-a","name":"Widget Alpha"},{"id":"widget-b","baseUrl":"https://other.example/v1"}]},
        "relay-two":{"api":"openai-completions","baseUrl":"https://two.example/v1",
            "models":[{"id":"widget-z","name":"Widget Pro"},{"id":"widget-a","name":"Widget Alpha"},{"id":"relay-one/local-only"}]}
    }});
    std::fs::write(root.path().join("models.json"), models.to_string()).unwrap();
    for (model, code, provider, status, reason) in [
        ("relay-one/Widget Alpha", 0, "relay-one", "ready", None),
        ("relay-one/local-only", 0, "relay-one", "ready", None),
        (
            "Widget Alpha",
            2,
            "Widget Alpha",
            "invalid",
            Some("invalid_state"),
        ),
        (
            "Widget:high",
            1,
            "relay-two",
            "not_ready",
            Some("credentials_not_configured"),
        ),
        (
            "Widget Pro",
            1,
            "relay-two",
            "not_ready",
            Some("credentials_not_configured"),
        ),
        (
            "relay-one/widget-b",
            1,
            "relay-one",
            "not_ready",
            Some("credentials_not_configured"),
        ),
        (
            "unknown-local-catalog-id",
            2,
            "unknown-local-catalog-id",
            "invalid",
            Some("invalid_state"),
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args(["auth", "check", "--model", model, "--json", "--no-refresh"])
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(code),
            "{model}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let response: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(response["provider"], provider);
        assert_eq!(response["status"], status);
        assert_eq!(response["reason"].as_str(), reason);
    }
}

#[cfg(unix)]
#[test]
fn auth_check_reads_readonly_store_and_environment_keys() {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    let auth = home.join("auth.json");
    std::fs::write(&auth, json!({"kimi-coding":{"type":"oauth","access":"cached","refresh":"refresh","expires":9_000_000_000_000_u64}}).to_string()).unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o555)).unwrap();
    let kimi = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .args(["--provider", "kimi-coding", "auth", "check", "--json"])
        .output()
        .unwrap();
    let env_key = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("OPENAI_API_KEY", "fixture-key")
        .args(["--provider", "openai", "auth", "check", "--json"])
        .output()
        .unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(
        &auth,
        json!({"kimi-coding":{"type":"oauth","access":"expired","refresh":"refresh","expires":0}})
            .to_string(),
    )
    .unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o555)).unwrap();
    let expired = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .args(["--provider", "kimi-coding", "auth", "check", "--json"])
        .output()
        .unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::remove_file(&auth).unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o555)).unwrap();
    let missing = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("OPENAI_API_KEY", "fixture-key")
        .args(["--provider", "openai", "auth", "check", "--json"])
        .output()
        .unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(expired.status.code(), Some(2));
    assert!(missing.status.success());
    assert!(
        kimi.status.success(),
        "{}",
        String::from_utf8_lossy(&kimi.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&kimi.stdout).unwrap()["status"],
        "ready"
    );
    assert!(
        env_key.status.success(),
        "{}",
        String::from_utf8_lossy(&env_key.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&env_key.stdout).unwrap()["status"],
        "ready"
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn wait_for_child_open_file(child: &mut std::process::Child, path: &std::path::Path) {
    let path = std::fs::canonicalize(path).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        #[cfg(target_os = "linux")]
        let opened = std::fs::read_dir(format!("/proc/{}/fd", child.id()))
            .ok()
            .is_some_and(|entries| {
                entries.flatten().any(|entry| {
                    std::fs::read_link(entry.path())
                        .ok()
                        .is_some_and(|target| target == path)
                })
            });
        #[cfg(target_os = "macos")]
        let opened = Command::new("/usr/sbin/lsof")
            .args(["-Fn", "-p", &child.id().to_string()])
            .output()
            .ok()
            .is_some_and(|output| {
                let expected = format!("n{}", path.display());
                String::from_utf8_lossy(&output.stdout)
                    .lines()
                    .any(|line| line == expected)
            });
        if opened {
            return;
        }
        if child.try_wait().unwrap().is_some() || Instant::now() >= deadline {
            let _ = child.kill();
            panic!("child never opened lock file {}", path.display());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn cancelled_chatgpt_login_and_logout_do_not_wait_for_held_refresh_lock() {
    for action in ["login", "logout"] {
        let root = tempfile::tempdir().unwrap();
        let lock_path = root.path().join("chatgpt-refresh.lock");
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .unwrap();
        lock.lock().unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", root.path())
            .args([action, "openai-chatgpt"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        wait_for_child_open_file(&mut child, &lock_path);
        assert!(child.try_wait().unwrap().is_none());
        assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
        let deadline = Instant::now() + Duration::from_secs(3);
        while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let status = child.try_wait().unwrap();
        lock.unlock().unwrap();
        if status.is_none() {
            let _ = child.kill();
        }
        let output = child.wait_with_output().unwrap();
        assert!(
            status.is_some(),
            "{action} did not cancel while the lock was held"
        );
        assert_eq!(
            output.status.code(),
            Some(130),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[cfg(unix)]
#[test]
fn sigint_interrupts_waiting_for_auth_json_lock() {
    for arguments in [
        vec!["--provider", "kimi-coding", "auth", "check"],
        vec!["login", "openai-chatgpt"],
    ] {
        let root = tempfile::tempdir().unwrap();
        let lock = root.path().join("auth.json.lock");
        std::fs::create_dir(&lock).unwrap();
        std::fs::write(root.path().join("auth.json"), "{}").unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", root.path())
            .args(arguments)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        std::thread::sleep(Duration::from_secs(2));
        assert!(child.try_wait().unwrap().is_none());
        assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
        let deadline = Instant::now() + Duration::from_secs(3);
        while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let status = child.try_wait().unwrap();
        if status.is_none() {
            let _ = child.kill();
        }
        let output = child.wait_with_output().unwrap();
        assert!(status.is_some(), "auth lock wait ignored SIGINT");
        assert_eq!(
            output.status.code(),
            Some(130),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(lock.exists());
    }
}

#[cfg(unix)]
#[test]
fn sigint_cancels_running_package_install() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let bin = root.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let marker = root.path().join("git-started");
    let git = bin.join("git");
    std::fs::write(
        &git,
        "#!/bin/sh\nprintf ready > \"$PI_TEST_GIT_STARTED\"\nexec /bin/sleep 30\n",
    )
    .unwrap();
    std::fs::set_permissions(&git, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(
        &std::env::var_os("PATH").unwrap_or_default(),
    )))
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .env("PATH", path)
        .env("PI_TEST_GIT_STARTED", &marker)
        .args(["install", "git:https://example.invalid/pkg.git"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !marker.exists() && child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    if !marker.exists() {
        let _ = child.kill();
        let output = child.wait_with_output().unwrap();
        panic!(
            "package did not start: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
    let deadline = Instant::now() + Duration::from_secs(4);
    while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = child.try_wait().unwrap();
    if status.is_none() {
        let _ = child.kill();
    }
    let output = child.wait_with_output().unwrap();
    assert!(status.is_some(), "package ignored SIGINT");
    assert_eq!(
        output.status.code(),
        Some(130),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
#[test]
fn auth_check_reads_root_owned_0755_directory_when_unprivileged() {
    use std::os::unix::{fs::PermissionsExt, process::CommandExt};
    if unsafe { libc::geteuid() } != 0 {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(home.join("auth.json"), json!({"kimi-coding":{"type":"oauth","access":"cached","refresh":"refresh","expires":9_000_000_000_000_u64}}).to_string()).unwrap();
    let binary = root.path().join("pi-test");
    std::fs::copy(env!("CARGO_BIN_EXE_pi"), &binary).unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
    let output = Command::new(&binary)
        .uid(65534)
        .gid(65534)
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .args([
            "--provider",
            "kimi-coding",
            "auth",
            "check",
            "--json",
            "--no-refresh",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["status"],
        "ready"
    );
}

#[cfg(unix)]
#[test]
fn sigint_cancels_package_install_waiting_for_package_lock() {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let source = "git:https://example.invalid/pkg.git";
    let directory = root
        .path()
        .join("packages")
        .join(format!("{:x}", Sha256::digest(source.as_bytes())));
    std::fs::create_dir_all(&directory).unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join("install.lock"))
        .unwrap();
    lock.lock().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args(["install", source])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_secs(2));
    assert!(child.try_wait().unwrap().is_none());
    assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
    let deadline = Instant::now() + Duration::from_secs(3);
    while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = child.try_wait().unwrap();
    lock.unlock().unwrap();
    if status.is_none() {
        let _ = child.kill();
    }
    let output = child.wait_with_output().unwrap();
    assert!(status.is_some(), "package lock wait ignored SIGINT");
    assert_eq!(
        output.status.code(),
        Some(130),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
#[test]
fn sigint_interrupts_managed_model_discovery() {
    for mode in [
        vec!["--mode", "rpc"],
        vec!["--models", "ollama/*", "serve"],
        vec!["--models", "ollama/*", "mcp", "login", "fixture"],
        vec!["--list-models=ollama/*", "mcp", "login", "fixture"],
    ] {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut bytes = [0; 4096];
            assert!(socket.read(&mut bytes).unwrap() > 0);
            started_tx.send(()).unwrap();
            let _ = release_rx.recv();
        });
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", root.path())
            .env_remove("HTTP_PROXY")
            .env_remove("http_proxy")
            .env_remove("ALL_PROXY")
            .env_remove("all_proxy")
            .args(["--no-mcp", "--provider", "ollama", "--endpoint", &endpoint])
            .args(&mode)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        started_rx
            .recv_timeout(Duration::from_secs(15))
            .unwrap_or_else(|e| panic!("{mode:?}: {e}"));
        assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
        let deadline = Instant::now() + Duration::from_secs(3);
        while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let status = child.try_wait().unwrap();
        let _ = release_tx.send(());
        if status.is_none() {
            let _ = child.kill();
        }
        let output = child.wait_with_output().unwrap();
        server.join().unwrap();
        assert!(status.is_some(), "model discovery ignored SIGINT");
        assert_eq!(
            output.status.code(),
            Some(130),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[cfg(unix)]
#[test]
fn sigint_interrupts_open_rpc_and_piped_stdin() {
    for args in [vec!["--mode", "rpc"], vec!["--print"]] {
        let root = tempfile::tempdir().unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", root.path())
            .args(["--no-mcp", "--offline", "--model", "fixture"])
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        std::thread::sleep(Duration::from_secs(5));
        assert!(child.try_wait().unwrap().is_none());
        assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
        let deadline = Instant::now() + Duration::from_secs(3);
        while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let status = child.try_wait().unwrap();
        if status.is_none() {
            let _ = child.kill();
        }
        let output = child.wait_with_output().unwrap();
        assert!(status.is_some(), "{args:?} ignored SIGINT");
        assert_eq!(
            output.status.code(),
            Some(130),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[cfg(unix)]
#[test]
fn radius_refresh_survives_sigint_and_persists_rotated_token() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let gateway = format!("http://{}/", listener.local_addr().unwrap());
    let auth = root.path().join("auth.json");
    std::fs::write(&auth, json!({"radius":{"type":"oauth","gateway":gateway,"access":"old","refresh":"old-refresh","expires":0}}).to_string()).unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut buffer = [0; 4096];
        assert!(socket.read(&mut buffer).unwrap() > 0);
        started_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        let body = r#"{"access_token":"new","refresh_token":"rotated","expires_in":3600}"#;
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
    });
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", root.path())
        .env("PI_RADIUS_GATEWAY", &gateway)
        .args(["--provider", "radius", "auth", "print-bearer-token"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
    std::thread::sleep(Duration::from_millis(200));
    assert!(child.try_wait().unwrap().is_none());
    release_tx.send(()).unwrap();
    let output = child.wait_with_output().unwrap();
    server.join().unwrap();
    assert_eq!(
        output.status.code(),
        Some(130),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stored: Value = serde_json::from_slice(&std::fs::read(auth).unwrap()).unwrap();
    assert_eq!(stored["radius"]["refresh"], "rotated");
}

#[cfg(unix)]
#[test]
fn sigint_interrupts_rpc_session_transition_hook() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("slow-transition.py");
    let marker = root.path().join("transition-started");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, os, sys, time
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'slow-transition', 'dependencies':[], 'commands':[], 'tools':[], 'session_transition_hook':True}
elif request['type'] == 'before_session_transition':
    with open(os.path.join(os.environ['PI_RS_HOME'], 'transition-started'), 'w') as f:
        f.write(str(os.getpid()))
    time.sleep(30)
    result = False
else:
    result = None
print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--mode",
            "rpc",
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--offline",
            "--model",
            "fixture",
            "--extension",
        ])
        .arg(extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    writeln!(stdin, "{}", json!({"type":"new_session", "id":"test"})).unwrap();
    stdin.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !marker.exists() && child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    if !marker.exists() {
        let _ = child.kill();
        drop(stdin);
        let output = child.wait_with_output().unwrap();
        panic!(
            "transition hook did not start: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
    let deadline = Instant::now() + Duration::from_secs(4);
    while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = child.try_wait().unwrap();
    if status.is_none() {
        let _ = child.kill();
    }
    drop(stdin);
    let output = child.wait_with_output().unwrap();
    assert!(status.is_some(), "RPC transition wait ignored SIGINT");
    let extension_pid: i32 = std::fs::read_to_string(&marker).unwrap().parse().unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while unsafe { libc::kill(extension_pid, 0) } == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_ne!(
        unsafe { libc::kill(extension_pid, 0) },
        0,
        "transition extension survived shutdown"
    );
    assert_eq!(
        output.status.code(),
        Some(130),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn anthropic_federation_auth_check_without_refresh_uses_only_the_identity_file() {
    let root = tempfile::tempdir().unwrap();
    let identity = root.path().join("jwt");
    let assertion = "local-test-identity";
    std::fs::write(&identity, assertion).unwrap();
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env_remove("ANTHROPIC_AUTH_TOKEN")
            .env_remove("ANTHROPIC_OAUTH_TOKEN")
            .env_remove("ANTHROPIC_API_KEY")
            .env("ANTHROPIC_FEDERATION_RULE_ID", "federation-rule")
            .env("ANTHROPIC_ORGANIZATION_ID", "organization")
            .env("ANTHROPIC_IDENTITY_TOKEN_FILE", &identity)
            .args(["--provider", "anthropic", "auth"]);
        command
    };
    let check = || {
        command()
            .args(["check", "--json", "--no-refresh"])
            .output()
            .unwrap()
    };
    let output = check();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["status"], "ready");
    assert_eq!(status["authType"], "oauth");
    assert!(status.get("credentials").is_none());
    assert_eq!(std::fs::read_to_string(&identity).unwrap(), assertion);

    std::fs::write(&identity, "").unwrap();
    let output = check();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["reason"], "invalid_state");

    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"anthropic":{
            "headers":{"Authorization":"Bearer fixture-header"}
        }}})
        .to_string(),
    )
    .unwrap();
    let output = check();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["status"], "ready");
    assert_eq!(status["authType"], "oauth");
    assert!(status.get("credentials").is_none());

    let output = command()
        .args(["check", "--json", "--credentials", "--no-refresh"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["authType"], "oauth");
    assert_eq!(status["credentials"], "fixture-header");

    let export = command().arg("print-bearer-token").output().unwrap();
    assert!(export.status.success(), "{export:?}");
    assert_eq!(
        String::from_utf8_lossy(&export.stdout).trim(),
        "fixture-header"
    );
    let export = command().arg("print-api-key").output().unwrap();
    assert!(!export.status.success());

    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"anthropic":{"headers":{"x-api-key":"fixture-key"}}}}).to_string(),
    )
    .unwrap();
    let export = command().arg("print-api-key").output().unwrap();
    assert!(export.status.success(), "{export:?}");
    assert_eq!(
        String::from_utf8_lossy(&export.stdout).trim(),
        "fixture-key"
    );
    let export = command().arg("print-bearer-token").output().unwrap();
    assert!(!export.status.success());
    assert!(String::from_utf8_lossy(&export.stderr).contains("No usable OAuth bearer token"));

    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"anthropic":{
            "headers":{"Authorization":"!pi-rs-missing-auth-fixture-command"}
        }}})
        .to_string(),
    )
    .unwrap();
    let output = check();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(status.get("authType").is_none());

    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"anthropic":{
            "headers":{"Authorization":"Bearer fixture-header", "x-other":"invalid\nvalue"}
        }}})
        .to_string(),
    )
    .unwrap();
    let output = command().args(["check", "--json"]).output().unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["reason"], "invalid_state");
}

#[test]
fn auth_login_distinguishes_the_key_switch_from_the_global_key_option() {
    let root = tempfile::tempdir().unwrap();
    let invoke = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args(args)
            .output()
            .unwrap()
    };
    for args in [
        ["auth", "login", "--api-key", "Anthropic"],
        ["auth", "login", "Anthropic", "--api-key"],
    ] {
        let output = invoke(&args);
        assert_eq!(output.status.code(), Some(1));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("requires an interactive terminal")
        );
    }
    let output = invoke(&["auth", "login", "Anthropic", "--api-key", "--no-browser"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("--no-browser only applies to account sign-in")
    );
    let output = invoke(&["--api-key", "unused-fixture", "auth", "login", "Anthropic"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("omit --api-key when resolving configured credentials")
    );
    assert!(!root.path().join("auth.json").exists());
}

#[test]
fn legacy_enterprise_login_passes_the_domain_to_copilot_only() {
    let root = tempfile::tempdir().unwrap();
    for (provider, expected) in [
        ("github-copilot", "invalid GitHub Enterprise domain"),
        ("anthropic", "--enterprise-url requires github-copilot"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args([
                "login",
                provider,
                "--enterprise-url",
                "http://insecure.example",
            ])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{output:?}"
        );
    }
    assert!(!root.path().join("auth.json").exists());
}

#[test]
fn auth_logout_resolves_provider_names_and_preserves_other_credential_sources() {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("models.json");
    let models = json!({"providers":{"example-lab":{
        "name":"Example Lab", "api":"openai-completions",
        "baseUrl":"https://example.test/v1", "apiKey":"configured-fixture",
        "models":[{"id":"chat"}]
    }}})
    .to_string();
    std::fs::write(&config, &models).unwrap();
    let auth = root.path().join("auth.json");
    let oauth =
        json!({"type":"oauth", "access":"test-access", "refresh":"test-refresh", "expires":1});
    let original = json!({
        "example-lab":{"type":"api_key", "key":"saved-fixture", "endpoint":"https://example.test/v1/chat/completions"},
        "extension-oauth":oauth,
        "unrelated":{"type":"api_key", "key":"retained-fixture"}
    });
    std::fs::write(&auth, original.to_string()).unwrap();
    let logout = |provider: &str| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args(["auth", "logout", provider])
            .output()
            .unwrap()
    };
    let output = logout("  eXaMpLe LAB  ");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        "Removed stored API key for Example Lab. Environment variables and models.json config are unchanged."
    );
    let output = logout("extension-oauth");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        "Logged out of extension-oauth."
    );
    let after = std::fs::read_to_string(&auth).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&after).unwrap(),
        json!({"unrelated":original["unrelated"]})
    );
    assert_eq!(std::fs::read_to_string(&config).unwrap(), models);

    let output = logout("Google Vertex AI");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout)
            .starts_with("No stored credentials for Google Vertex AI.")
    );
    let output = logout("missing");
    assert_eq!(output.status.code(), Some(1));
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(diagnostic.contains("Unknown provider \"missing\".\n"));
    assert!(diagnostic.contains("Stored credentials: unrelated"));
    assert_eq!(std::fs::read_to_string(&auth).unwrap(), after);
}

#[test]
fn auth_logout_prioritizes_exact_stored_ids_and_works_with_invalid_model_config() {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("models.json");
    std::fs::write(
        &config,
        json!({"providers":{"relay":{
            "name":"extension-oauth", "api":"openai-completions",
            "baseUrl":"https://example.test/v1", "models":[{"id":"chat"}]
        }}})
        .to_string(),
    )
    .unwrap();
    let auth = root.path().join("auth.json");
    let relay = json!({"type":"api_key", "key":"relay-key"});
    let source = json!({"extension-oauth":{"type":"oauth"}, "relay":relay});
    std::fs::write(&auth, source.to_string()).unwrap();
    let logout = |id: &str| {
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .args(["auth", "logout", id])
            .output()
            .unwrap()
    };
    let output = logout("extension-oauth");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_str::<Value>(&std::fs::read_to_string(&auth).unwrap()).unwrap(),
        json!({"relay":relay})
    );
    std::fs::write(&config, "{").unwrap();
    let output = logout("relay");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_str::<Value>(&std::fs::read_to_string(&auth).unwrap()).unwrap(),
        json!({})
    );
}

#[test]
fn auth_logout_removes_unusable_oauth_for_the_selected_local_provider() {
    let root = tempfile::tempdir().unwrap();
    let auth = root.path().join("auth.json");
    std::fs::write(
        &auth,
        json!({
            "openai-chatgpt":{"type":"oauth", "credential":{"client_id":"broken-client"}},
            "radius":{"type":"oauth", "gateway":"https://configured-gateway.example.test/"}
        })
        .to_string(),
    )
    .unwrap();
    let sessions = root.path().join("chatgpt-sessions.json");
    std::fs::write(
        &sessions,
        json!({"broken-client":{}, "other-client":{}}).to_string(),
    )
    .unwrap();
    for provider in ["openai-chatgpt", "radius"] {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env(
                "PI_RADIUS_GATEWAY",
                "https://configured-gateway.example.test/",
            )
            .args(["auth", "logout", provider])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert_eq!(
        serde_json::from_str::<Value>(&std::fs::read_to_string(&auth).unwrap()).unwrap(),
        json!({})
    );
    assert_eq!(
        serde_json::from_str::<Value>(&std::fs::read_to_string(&sessions).unwrap()).unwrap(),
        json!({"other-client":{}})
    );
}

#[test]
fn auth_logout_keeps_radius_credentials_for_a_different_gateway() {
    let root = tempfile::tempdir().unwrap();
    let auth = root.path().join("auth.json");
    let original = json!({"radius":{
        "type":"oauth", "access":"test-access", "refresh":"test-refresh", "expires":1,
        "gateway":"https://other-gateway.example.test/"
    }});
    std::fs::write(&auth, original.to_string()).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .env(
            "PI_RADIUS_GATEWAY",
            "https://configured-gateway.example.test/",
        )
        .args(["auth", "logout", "radius"])
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(
        String::from_utf8_lossy(&result.stdout).starts_with("No stored credentials for Radius.")
    );
    assert_eq!(
        serde_json::from_str::<Value>(&std::fs::read_to_string(&auth).unwrap()).unwrap(),
        original
    );
}

#[test]
fn chatgpt_auth_check_no_refresh_uses_saved_credential() {
    let root = tempfile::tempdir().unwrap();
    let credential = json!({"client_id":"client","subject":"subject","email":null,"id_token":"id","access_token":"cached","refresh_token":"refresh","expires_at":1,"scopes":["chatgpt.tokens.use.direct"]});
    let auth = root.path().join("auth.json");
    let original = json!({"openai-chatgpt":{"type":"oauth","credential":credential}}).to_string();
    std::fs::write(&auth, &original).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args([
            "--provider",
            "openai-chatgpt",
            "auth",
            "check",
            "--json",
            "--no-refresh",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["status"], "ready");
    assert_eq!(std::fs::read_to_string(auth).unwrap(), original);
}

#[test]
fn chatgpt_access_and_account_login_wait_for_shared_auth_lock() {
    for login in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let credential = json!({"client_id":"client","subject":"subject","email":null,"id_token":"id","access_token":"cached","refresh_token":"refresh","expires_at":4_000_000_000u64,"scopes":["chatgpt.tokens.use.direct"]});
        std::fs::write(root.path().join("auth.json"), json!({"openai-chatgpt":{"type":"oauth","credential":credential},"kimi-coding":{"type":"api_key","key":"keep"}}).to_string()).unwrap();
        std::fs::write(
            root.path().join("chatgpt-sessions.json"),
            json!({"client":credential}).to_string(),
        )
        .unwrap();
        std::fs::write(root.path().join("chatgpt-registrations.json"), json!({"active":"client","accounts":[{"client_id":"client","subject":"subject","email":null}]}).to_string()).unwrap();
        let chat_lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.path().join("chatgpt-refresh.lock"))
            .unwrap();
        chat_lock.lock().unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if login {
            command.args(["login", "openai-chatgpt", "--account", "client"]);
        } else {
            command.args(["--provider", "openai-chatgpt", "auth", "check", "--json"]);
        }
        let mut child = command.spawn().unwrap();
        std::thread::sleep(Duration::from_secs(2));
        assert!(child.try_wait().unwrap().is_none());
        let shared = root.path().join("auth.json.lock");
        std::fs::create_dir(&shared).unwrap();
        chat_lock.unlock().unwrap();
        std::thread::sleep(Duration::from_millis(300));
        let waited = child.try_wait().unwrap().is_none();
        std::fs::remove_dir(shared).unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            waited,
            "ChatGPT exited instead of waiting for the shared auth lock"
        );
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: Value =
            serde_json::from_slice(&std::fs::read(root.path().join("auth.json")).unwrap()).unwrap();
        assert_eq!(value["kimi-coding"]["key"], "keep");
        assert_eq!(
            value["openai-chatgpt"]["credential"]["refresh_token"],
            "refresh"
        );
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn cancelled_mcp_logout_does_not_wait_for_held_refresh_lock() {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let name = "fixture";
    let url = "http://127.0.0.1:8765/mcp";
    std::fs::write(
        root.path().join("mcp.json"),
        json!({"mcpServers":{name:{"url":url,"oauth":true}}}).to_string(),
    )
    .unwrap();
    let digest = Sha256::digest(serde_json::to_vec(&(name, url)).unwrap());
    let directory = root.path().join("mcp-auth");
    std::fs::create_dir_all(&directory).unwrap();
    let credentials = directory.join(format!("{digest:x}.json"));
    let lock_path = credentials.with_extension("lock");
    std::fs::write(&credentials, b"unchanged").unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .unwrap();
    lock.lock().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args(["mcp", "logout", name])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_child_open_file(&mut child, &lock_path);
    assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
    let deadline = Instant::now() + Duration::from_secs(3);
    while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = child.try_wait().unwrap();
    lock.unlock().unwrap();
    if status.is_none() {
        let _ = child.kill();
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        status.is_some(),
        "MCP logout did not cancel while the lock was held"
    );
    assert_eq!(
        output.status.code(),
        Some(130),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(std::fs::read(credentials).unwrap(), b"unchanged");
}

#[test]
fn reopened_tree_trigger_uses_origin_provider_and_restores_selected_branch() {
    use pi_rs::{
        ContextContent, CustomMessage, CustomMessageDelivery, Event, QueuedCustomMessage, Record,
        RunState,
    };
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    let selected = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint_a = format!("http://{}/v1", origin.local_addr().unwrap());
    let endpoint_b = format!("http://{}/v1", selected.local_addr().unwrap());
    std::fs::write(home.join("models.json"), json!({"providers":{
        "relay-a":{"api":"openai-completions","baseUrl":endpoint_a,"apiKey":"key-a","models":[{"id":"shared","maxTokens":64,"contextWindow":12000}]},
        "relay-b":{"api":"openai-completions","baseUrl":endpoint_b,"apiKey":"key-b","models":[{"id":"shared","maxTokens":128,"contextWindow":24000}]}
    }}).to_string()).unwrap();
    let trigger = uuid::Uuid::new_v4();
    let message = CustomMessage {
        custom_type: "tree".into(),
        content: ContextContent::Text("trigger from A".into()),
        display: false,
        details: None,
    };
    let events = vec![
        (
            None,
            None,
            Event::Created {
                session_id: uuid::Uuid::new_v4(),
            },
        ),
        (
            Some(1),
            None,
            Event::ModelSelected {
                model: "shared".into(),
                thinking: None,
                provider: Some("relay-a".into()),
            },
        ),
        (
            Some(2),
            None,
            Event::TreeMessageQueued {
                input: QueuedCustomMessage {
                    id: trigger,
                    delivery: CustomMessageDelivery::TriggerTurn,
                    message: message.clone(),
                },
            },
        ),
        (
            Some(3),
            Some(trigger),
            Event::Run {
                state: RunState::Running,
                initial: None,
            },
        ),
        (
            Some(4),
            Some(trigger),
            Event::CustomMessageDelivered {
                id: trigger,
                message,
            },
        ),
        (Some(5), None, Event::Checkout { target: 1 }),
        (
            Some(1),
            None,
            Event::ModelSelected {
                model: "shared".into(),
                thinking: None,
                provider: Some("relay-b".into()),
            },
        ),
        (
            Some(7),
            None,
            Event::User {
                content: "selected branch B".into(),
                input_id: None,
            },
        ),
    ];
    let records: Vec<Record> = events
        .into_iter()
        .enumerate()
        .map(|(index, (parent, run_id, event))| Record {
            id: index as u64 + 1,
            parent,
            run_id,
            event,
            version: 3,
            timestamp: None,
        })
        .collect();
    let path = root.path().join("session.jsonl");
    Session::from_records(records)
        .unwrap()
        .export_jsonl(&path)
        .unwrap();
    let serve = |listener: TcpListener, expected: &'static str, max_tokens: u64| {
        std::thread::spawn(move || {
            let (mut socket, mut reader, request) = accept_proxy_request(listener);
            assert!(request.starts_with("POST "), "{request}");
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                headers.push_str(&line.to_ascii_lowercase());
            }
            assert!(
                headers.contains(&format!("authorization: bearer {expected}")),
                "{headers}"
            );
            let content_length: usize = headers
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let mut body = vec![0; content_length];
            reader.read_exact(&mut body).unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["model"], "shared");
            assert_eq!(body["max_tokens"], max_tokens);
            let events = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
        })
    };
    let a = serve(origin, "key-a", 64);
    let b = serve(selected, "key-b", 128);
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .arg("--session")
        .arg(&path)
        .args([
            "--no-mcp",
            "--no-trust",
            "--no-tools",
            "--offline",
            "--provider",
            "relay-b",
            "--model",
            "shared",
            "--print",
            "new prompt",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    a.join().unwrap();
    b.join().unwrap();
    let session = Session::open(&path).unwrap();
    assert_eq!(session.model_provider(), Some("relay-b"));
    assert!(session.branch().iter().any(|record| matches!(&record.event, Event::User { content, .. } if content == "selected branch B")));
    assert_eq!(session.pending_custom_trigger(), None);
}

#[test]
fn bedrock_auth_check_handles_saved_profile_and_ambient_chain() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let auth = home.join("auth.json");
    let check = |args: &[&str], vars: &[(&str, &str)]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_CONFIG_FILE", root.path().join("missing-config"))
            .env(
                "AWS_SHARED_CREDENTIALS_FILE",
                root.path().join("missing-credentials"),
            );
        for key in [
            "AWS_PROFILE",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_BEARER_TOKEN_BEDROCK",
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            "AWS_WEB_IDENTITY_TOKEN_FILE",
        ] {
            command.env_remove(key);
        }
        for (key, value) in vars {
            command.env(key, value);
        }
        command
            .args(["--provider", "amazon-bedrock", "auth"])
            .args(args)
            .output()
            .unwrap()
    };
    std::fs::write(
        &auth,
        json!({"amazon-bedrock":{"type":"api_key","env":{"AWS_PROFILE":"selected"}}}).to_string(),
    )
    .unwrap();
    let profile = check(&["check", "--json"], &[]);
    assert_eq!(profile.status.code(), Some(0));
    assert_eq!(
        serde_json::from_slice::<Value>(&profile.stdout).unwrap(),
        json!({"status":"ready","provider":"amazon-bedrock","authType":"api_key"})
    );
    let profile_secret = check(&["check", "--json", "--credentials"], &[]);
    assert_eq!(profile_secret.status.code(), Some(1));
    assert_eq!(
        serde_json::from_slice::<Value>(&profile_secret.stdout).unwrap()["reason"],
        "credential_not_available"
    );
    assert!(!check(&["print-api-key"], &[]).status.success());

    std::fs::write(
        &auth,
        json!({"amazon-bedrock":{"type":"api_key"}}).to_string(),
    )
    .unwrap();
    let missing = check(&["check", "--json"], &[]);
    assert_eq!(missing.status.code(), Some(1));
    assert_eq!(
        serde_json::from_slice::<Value>(&missing.stdout).unwrap()["reason"],
        "credentials_not_configured"
    );
    for vars in [
        vec![("AWS_PROFILE", "ambient")],
        vec![
            ("AWS_ACCESS_KEY_ID", "key"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
        ],
        vec![("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/fixture")],
    ] {
        let ambient = check(&["check", "--json"], &vars);
        assert_eq!(
            ambient.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&ambient.stderr)
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&ambient.stdout).unwrap()["status"],
            "ready"
        );
        let secret = check(&["check", "--json", "--credentials"], &vars);
        assert_eq!(secret.status.code(), Some(1));
        assert_eq!(
            serde_json::from_slice::<Value>(&secret.stdout).unwrap()["reason"],
            "credential_not_available"
        );
    }
    let bearer_only = check(
        &["check", "--json"],
        &[("AWS_BEARER_TOKEN_BEDROCK", "token")],
    );
    assert_eq!(bearer_only.status.code(), Some(1));
    assert_eq!(
        serde_json::from_slice::<Value>(&bearer_only.stdout).unwrap()["reason"],
        "credentials_not_configured"
    );
    std::fs::write(&auth, "{}").unwrap();
    let ambient_bearer = check(
        &["check", "--json"],
        &[("AWS_BEARER_TOKEN_BEDROCK", "token")],
    );
    assert_eq!(ambient_bearer.status.code(), Some(0));
    std::fs::write(
        &auth,
        json!({"amazon-bedrock":{"type":"api_key","key":"stored-token"}}).to_string(),
    )
    .unwrap();
    let bearer = check(&["check", "--json", "--credentials"], &[]);
    assert_eq!(bearer.status.code(), Some(0));
    assert_eq!(
        serde_json::from_slice::<Value>(&bearer.stdout).unwrap()["credentials"],
        "stored-token"
    );
}

#[test]
fn bedrock_saved_chain_overrides_models_json_api_key_for_requests_and_auth_check() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("models.json"),
        json!({"providers":{"amazon-bedrock":{"apiKey":"models-bearer"}}}).to_string(),
    )
    .unwrap();
    std::fs::write(
        home.join("auth.json"),
        json!({"amazon-bedrock":{"type":"api_key"}}).to_string(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut socket, mut reader, first) = accept_proxy_request(listener);
        assert!(first.starts_with("POST /model/"), "{first}");
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
            headers.push_str(&line);
        }
        let lower = headers.to_ascii_lowercase();
        assert!(
            lower.contains("authorization: aws4-hmac-sha256"),
            "{headers}"
        );
        assert!(headers.contains("Credential=CHAINACCESS/"), "{headers}");
        assert!(!headers.contains("models-bearer"));
        write!(
            socket,
            "HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
        )
        .unwrap();
    });
    let configure = |command: &mut Command| {
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("AWS_REGION", "us-east-1")
            .env("AWS_ACCESS_KEY_ID", "CHAINACCESS")
            .env("AWS_SECRET_ACCESS_KEY", "chain-secret")
            .env("AWS_ENDPOINT_URL_BEDROCK_RUNTIME", &endpoint)
            .env("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "false")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_CONFIG_FILE", root.path().join("missing-config"))
            .env(
                "AWS_SHARED_CREDENTIALS_FILE",
                root.path().join("missing-credentials"),
            )
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env_remove("AWS_PROFILE")
            .env_remove("AWS_SESSION_TOKEN")
            .env_remove("AWS_BEARER_TOKEN_BEDROCK");
    };
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    configure(&mut command);
    let output = command
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--no-tools",
            "--offline",
            "--provider",
            "amazon-bedrock",
            "--model",
            "amazon.nova-2-lite-v1:0",
            "--print",
            "hello",
        ])
        .output()
        .unwrap();
    server.join().unwrap();
    assert!(
        !output.status.success(),
        "fixture intentionally returns an error"
    );
    let mut check = Command::new(env!("CARGO_BIN_EXE_pi"));
    configure(&mut check);
    let output = check
        .args([
            "--provider",
            "amazon-bedrock",
            "auth",
            "check",
            "--json",
            "--credentials",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["reason"],
        "credential_not_available"
    );
    std::fs::write(home.join("auth.json"), "{}").unwrap();
    let mut fallback = Command::new(env!("CARGO_BIN_EXE_pi"));
    configure(&mut fallback);
    let output = fallback
        .args(["--provider", "amazon-bedrock", "auth", "print-api-key"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        "models-bearer"
    );
}

#[test]
fn bedrock_explicit_auth_modes_ignore_ambient_bearer() {
    for mode in ["chain", "profile", "ambient", "stored", "override"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let auth = match mode {
            "chain" | "override" => json!({"amazon-bedrock":{"type":"api_key"}}),
            "profile" => {
                json!({"amazon-bedrock":{"type":"api_key","env":{"AWS_PROFILE":"selected"}}})
            }
            "stored" => json!({"amazon-bedrock":{"type":"api_key","key":"stored-token"}}),
            _ => json!({}),
        };
        std::fs::write(home.join("auth.json"), auth.to_string()).unwrap();
        let credentials = root.path().join("credentials");
        std::fs::write(
            &credentials,
            "[selected]\naws_access_key_id=PROFILEACCESS\naws_secret_access_key=profile-secret\n",
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = accept_proxy_request(listener);
            assert!(first.starts_with("POST /model/"), "{first}");
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                headers.push_str(&line);
            }
            match mode {
                "chain" | "profile" => {
                    assert!(
                        headers
                            .to_ascii_lowercase()
                            .contains("authorization: aws4-hmac-sha256"),
                        "{headers}"
                    );
                    let key = if mode == "chain" {
                        "CHAINACCESS"
                    } else {
                        "PROFILEACCESS"
                    };
                    assert!(headers.contains(&format!("Credential={key}/")), "{headers}");
                    assert!(!headers.contains("ambient-token"));
                }
                "ambient" => assert!(headers.contains("Bearer ambient-token"), "{headers}"),
                "stored" => assert!(headers.contains("Bearer stored-token"), "{headers}"),
                "override" => assert!(headers.contains("Bearer override-token"), "{headers}"),
                _ => unreachable!(),
            }
            write!(
                socket,
                "HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            )
            .unwrap();
        });
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("AWS_REGION", "us-east-1")
            .env("AWS_ACCESS_KEY_ID", "CHAINACCESS")
            .env("AWS_SECRET_ACCESS_KEY", "chain-secret")
            .env("AWS_BEARER_TOKEN_BEDROCK", "ambient-token")
            .env("AWS_ENDPOINT_URL_BEDROCK_RUNTIME", endpoint)
            .env("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "false")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_CONFIG_FILE", root.path().join("missing-config"))
            .env("AWS_SHARED_CREDENTIALS_FILE", credentials)
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env_remove("AWS_PROFILE")
            .env_remove("AWS_SESSION_TOKEN")
            .args([
                "--no-session",
                "--no-mcp",
                "--no-trust",
                "--no-tools",
                "--offline",
                "--provider",
                "amazon-bedrock",
                "--model",
                "amazon.nova-2-lite-v1:0",
            ]);
        if mode == "override" {
            command.args(["--api-key", "override-token"]);
        }
        let output = command.args(["--print", "hello"]).output().unwrap();
        server.join().unwrap();
        assert!(
            !output.status.success(),
            "fixture intentionally returns an error"
        );
    }
}

#[test]
fn bedrock_explicit_chain_fails_without_aws_credentials_instead_of_using_bearer() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("auth.json"),
        json!({"amazon-bedrock":{"type":"api_key"}}).to_string(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("AWS_REGION", "us-east-1")
        .env("AWS_BEARER_TOKEN_BEDROCK", "ambient-token")
        .env(
            "AWS_ENDPOINT_URL_BEDROCK_RUNTIME",
            format!("http://{}", listener.local_addr().unwrap()),
        )
        .env("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "false")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_CONFIG_FILE", root.path().join("missing-config"))
        .env(
            "AWS_SHARED_CREDENTIALS_FILE",
            root.path().join("missing-credentials"),
        )
        .env("NO_PROXY", "127.0.0.1,localhost");
    for key in [
        "AWS_PROFILE",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_ROLE_ARN",
    ] {
        command.env_remove(key);
    }
    let output = command
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--no-tools",
            "--offline",
            "--provider",
            "amazon-bedrock",
            "--model",
            "amazon.nova-2-lite-v1:0",
            "--print",
            "hello",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "request was sent despite missing chain credentials"
    );
}

#[test]
fn bedrock_uses_configured_provider_and_model_headers() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("models.json"),
        json!({"providers":{"amazon-bedrock":{
            "headers":{"X-Route":"provider", "X-Private":"$PI_RS_TEST_BEDROCK_HEADER"},
            "models":[{"id":"test-model", "headers":{"x-route":"model"}}]
        }}})
        .to_string(),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let child = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("AWS_REGION", "us-east-1")
        .env("AWS_DEFAULT_REGION", "us-east-1")
        .env("AWS_ENDPOINT_URL_BEDROCK_RUNTIME", endpoint)
        .env("AWS_BEARER_TOKEN_BEDROCK", "test-token")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("PI_RS_TEST_BEDROCK_HEADER", "route-secret")
        .env_remove("AWS_PROFILE")
        .args([
            "--no-session",
            "--no-mcp",
            "--no-trust",
            "--no-tools",
            "--offline",
            "--provider",
            "amazon-bedrock",
            "--model",
            "test-model",
            "--print",
            "hello",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (mut socket, mut reader, request) = accept_proxy_request(listener);
    assert!(
        request.starts_with("POST /model/test-model/converse-stream"),
        "{request}"
    );
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        if line == "\r\n" || line.is_empty() {
            break;
        }
        headers.push_str(&line.to_ascii_lowercase());
    }
    assert!(headers.contains("x-route: model"), "{headers}");
    assert!(headers.contains("x-private: route-secret"), "{headers}");
    assert!(
        headers.contains("authorization: bearer test-token"),
        "{headers}"
    );
    socket
        .write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
        .unwrap();
    drop(socket);
    let output = child.wait_with_output().unwrap();
    assert!(!output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("route-secret"));
}

#[tokio::test]
async fn mcp_oauth_login_uses_workbench_proxy_setting_and_no_proxy() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    use tokio::net::TcpListener as AsyncListener;
    use tokio::process::Command as AsyncCommand;

    async fn headers<R: tokio::io::AsyncBufRead + Unpin>(
        reader: &mut R,
        deadline: tokio::time::Instant,
    ) -> (String, usize) {
        tokio::time::timeout_at(deadline, async {
            let mut first = String::new();
            assert_ne!(
                reader.read_line(&mut first).await.unwrap(),
                0,
                "missing request line"
            );
            let mut total = first.len();
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert_ne!(
                    reader.read_line(&mut line).await.unwrap(),
                    0,
                    "incomplete request headers"
                );
                total += line.len();
                assert!(total <= 64 * 1024, "headers too large");
                if line == "\r\n" {
                    break;
                }
                assert!(
                    !line
                        .to_ascii_lowercase()
                        .starts_with("proxy-authorization:")
                );
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
            }
            assert!(length <= 64 * 1024, "body too large");
            (first, length)
        })
        .await
        .expect("fixture header deadline")
    }

    for (bypass, explicit_metadata) in [(false, false), (false, true), (true, false), (true, true)]
    {
        let root = tempfile::tempdir().unwrap();
        let origin = AsyncListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = AsyncListener::bind("127.0.0.1:0").await.unwrap();
        let origin_addr = origin.local_addr().unwrap();
        let proxy_port = proxy.local_addr().unwrap().port();
        let base = format!("http://{origin_addr}");
        std::fs::write(
            root.path().join("settings.json"),
            json!({"httpProxy":format!("http://localhost:{proxy_port}")}).to_string(),
        )
        .unwrap();
        let mut oauth = json!({"clientRegistration":"dcr"});
        if explicit_metadata {
            oauth["authServerMetadataUrl"] = json!(format!("{base}/metadata"));
        }
        std::fs::write(
            root.path().join("mcp.json"),
            json!({"mcpServers":{"fixture":{"url":format!("{base}/mcp"),"oauth":oauth}}})
                .to_string(),
        )
        .unwrap();
        let (selected, unused) = if bypass {
            (origin, proxy)
        } else {
            (proxy, origin)
        };
        let server_base = base.clone();
        // Share one deadline with the subprocess, including startup and discovery.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            loop {
                let Ok(Ok((socket, _))) =
                    tokio::time::timeout_at(deadline, selected.accept()).await
                else {
                    break;
                };
                let mut socket = tokio::io::BufReader::new(socket);
                let (mut first, mut length) = headers(&mut socket, deadline).await;
                if !bypass {
                    assert_eq!(first, format!("CONNECT {origin_addr} HTTP/1.1\r\n"));
                    socket
                        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                        .await
                        .unwrap();
                    (first, length) = headers(&mut socket, deadline).await;
                }
                let mut body = vec![0; length];
                tokio::time::timeout_at(
                    deadline,
                    tokio::io::AsyncReadExt::read_exact(&mut socket, &mut body),
                )
                .await
                .expect("fixture body deadline")
                .unwrap();
                let registration = first.starts_with("POST /register ");
                let metadata = first.starts_with("GET /metadata ")
                    || first.contains("/.well-known/oauth-authorization-server")
                    || first.contains("/.well-known/openid-configuration");
                let issuer = if first.contains("oauth-authorization-server/mcp") {
                    format!("{server_base}/mcp")
                } else {
                    server_base.clone()
                };
                requests.push(first);
                let (status, body) = if metadata {
                    ("200 OK", json!({"issuer":issuer,"authorization_endpoint":format!("{server_base}/authorize"),"token_endpoint":format!("{server_base}/token"),"registration_endpoint":format!("{server_base}/register"),"response_types_supported":["code"]}).to_string())
                } else if registration {
                    ("400 Bad Request", "{}".to_owned())
                } else {
                    ("404 Not Found", "{}".to_owned())
                };
                socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
                if registration {
                    break;
                }
            }
            requests
        });
        let mut command = AsyncCommand::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env_remove("http_proxy")
            .env_remove("HTTP_PROXY")
            .env_remove("https_proxy")
            .env_remove("HTTPS_PROXY")
            .env_remove("all_proxy")
            .env_remove("ALL_PROXY")
            .env_remove("NO_PROXY")
            .env("no_proxy", if bypass { "127.0.0.1" } else { "" })
            .args(["mcp", "login", "fixture"])
            .kill_on_drop(true)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let output = tokio::time::timeout_at(deadline, command.output())
            .await
            .expect("login exceeded fixture deadline")
            .unwrap();
        assert!(!output.status.success(), "fixture rejects registration");
        let requests = tokio::time::timeout_at(deadline + Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        assert!(
            requests.iter().any(|line| if explicit_metadata {
                line.starts_with("GET /metadata ")
            } else {
                line.starts_with("GET /.well-known/")
            }),
            "bypass={bypass} explicit={explicit_metadata} requests={requests:?} stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            requests
                .last()
                .is_some_and(|line| line.starts_with("POST /register ")),
            "bypass={bypass} explicit={explicit_metadata} requests={requests:?} stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(100), unused.accept())
                .await
                .is_err(),
            "unexpected route"
        );
    }
}

#[test]
fn before_agent_start_cli_resumes_saved_plans_on_the_same_run_id() {
    use pi_rs::{Event, Record, RunState};
    for (invocation, structured) in [
        (&["--mode", "text", "resume"][..], false),
        (&["--print"][..], false),
        (&["--print"][..], true),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let path = root.join("session.jsonl");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        std::fs::write(
            root.join("models.json"),
            json!({"providers":{"preflight":{
                "api":"openai-completions", "baseUrl":endpoint, "apiKey":"fixture",
                "models":[{"id":"fixture", "contextWindow":65536, "maxTokens":4096}]
            }}})
            .to_string(),
        )
        .unwrap();
        let run_id = uuid::Uuid::new_v4();
        let record = |id, parent, run_id, event| Record {
            id,
            parent,
            run_id,
            event,
            version: 3,
            timestamp: None,
        };
        Session::from_records(vec![
            record(
                1,
                None,
                None,
                Event::Created {
                    session_id: uuid::Uuid::new_v4(),
                },
            ),
            record(
                2,
                Some(1),
                Some(run_id),
                Event::Run {
                    state: RunState::Running,
                    initial: Some("original input".into()),
                },
            ),
            record(
                3,
                Some(2),
                Some(run_id),
                Event::SourceEntry {
                    format: "pi-rs:before-agent-start-v1".into(),
                    entry: if structured {
                        json!({"systemPromptSections":[
                            ["rules", "<rules>\nsaved rules\n</rules>"],
                            ["extra", "<extra>\nsaved extra\n</extra>"]
                        ], "messages":[]})
                    } else {
                        json!({"systemPrompt":"saved override", "messages":[]})
                    },
                },
            ),
        ])
        .unwrap()
        .export_jsonl(&path)
        .unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, mut reader, first) = accept_proxy_request(listener);
            assert!(first.starts_with("POST /v1/chat/completions "));
            let mut length = 0;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let events = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
            serde_json::from_slice::<Value>(&body).unwrap()
        });
        let output = Command::new(env!("CARGO_BIN_EXE_pi-rs"))
            .current_dir(root)
            .env("PI_RS_HOME", root)
            .arg("--session")
            .arg(&path)
            .args([
                "--provider",
                "preflight",
                "--model",
                "fixture",
                "--offline",
                "--no-mcp",
                "--no-trust",
                "--no-tools",
            ])
            .args(invocation)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{invocation:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let body = server.join().unwrap();
        let system = body["messages"][0]["content"].as_str().unwrap();
        if structured {
            assert_eq!(system.matches("<rules>").count(), 1);
            assert!(system.contains("<rules>\nsaved rules\n</rules>"));
            assert!(system.contains("<tools>"));
            assert!(system.find("<cwd>").unwrap() < system.find("<extra>").unwrap());
        } else {
            assert_eq!(system, "saved override");
        }
        assert_eq!(body["messages"][1]["content"], "original input");
        let journal = Session::open(&path).unwrap();
        assert!(
            journal
                .records()
                .iter()
                .any(|record| record.run_id == Some(run_id)
                    && matches!(
                        record.event,
                        Event::Run {
                            state: RunState::Completed,
                            ..
                        }
                    ))
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn usage_entries_stream_from_headless_commands_and_rpc_startup() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    let extension = root.path().join("report.py");
    std::fs::write(
        &extension,
        r##"#!/usr/bin/env python3
import json, os, sys
usage={'input':2,'output':3,'cacheRead':0,'cacheWrite':0,'totalTokens':5,
       'cost':{'input':0,'output':0,'cacheRead':0,'cacheWrite':0,'total':0.125}}
record={'kind':'fixture','provider':'fixture','model':'child','usage':usage}
if '--pi-rs-extension-v1' in sys.argv:
    request=json.load(sys.stdin)
    if request['type']=='describe':
        result={'id':'usage-fixture','dependencies':[],'commands':['account','account_and_run','account_and_input'],'tools':[],
                'command_effects':True,'lifecycle_hook':True,'session_lifecycle_hook':True,
                'lifecycle_host_calls':True,'resource_discovery_hook':True,'resources_hook_host_calls':True,
                'input_hook':True,'input_hook_host_calls':True}
    elif request['type']=='command_effects':
        result={'actions':[{'type':'usage','record':{**record,'note':'command'}}]}
        if request['name']=='account_and_input':
            result['actions'].append({'type':'send_user_message','message':{'content':'from command'}})
        if request['name']=='account_and_run':
            result['actions'].append({'type':'trigger_message',
                'message':{'customType':'fixture','content':'run','display':False}})
    elif request['type'] in ('context', 'before_request'):
        result=request['request']
    else:
        result=None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
else:
    frame=json.loads(sys.stdin.readline())
    request=frame['request']
    note=None
    result=None
    if request['type']=='discover_resources':
        note='discovery'
        result={'skillPaths':[],'promptPaths':[],'themePaths':[]}
    elif request['type']=='input':
        note='input'
        result={'action':'handled'}
    elif request.get('event',{}).get('type')=='session_start' and not os.getenv('PI_USAGE_FIXTURE_SKIP_STARTUP'):
        note='startup'
    elif request.get('event',{}).get('type')=='session_shutdown' and os.getenv('PI_USAGE_FIXTURE_RECORD_SHUTDOWN'):
        note='shutdown'
    if note:
        assert frame['has_usage_records']
        print(json.dumps({'type':'append_usage','record':{**record,'note':note}}),flush=True)
        assert json.loads(sys.stdin.readline())=={'Ok':None}
        if note=='input' and os.getenv('PI_USAGE_FIXTURE_TRIGGER_INPUT'):
            if os.getenv('PI_USAGE_FIXTURE_EXTENSION_INPUT'):
                assert request['event']['source']=='extension'
            assert frame['has_custom_messages']
            print(json.dumps({'type':'send_message','delivery':'triggerTurn',
                 'message':{'customType':'fixture','content':'trigger from input','display':False}}),flush=True)
            assert json.loads(sys.stdin.readline())=={'Ok':None}
    print(json.dumps({'type':'complete','response':{'Ok':result}}),flush=True)
"##,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    for (name, mode, commands, notes) in [
        (
            "command",
            "json",
            &["extension", "usage-fixture", "account"][..],
            &["startup", "discovery", "command", "shutdown"][..],
        ),
        (
            "input",
            "json",
            &["handled prompt"][..],
            &["startup", "discovery", "input", "shutdown"][..],
        ),
        (
            "command_then_run",
            "json",
            &["extension", "usage-fixture", "account_and_run"][..],
            &["startup", "discovery", "command", "discovery", "shutdown"][..],
        ),
        (
            "input_then_run",
            "json",
            &["handled prompt"][..],
            &["startup", "discovery", "input", "shutdown"][..],
        ),
        (
            "extension_input_then_run",
            "json",
            &["/account_and_input"][..],
            &["startup", "discovery", "command", "input", "shutdown"][..],
        ),
        (
            "resume_trigger",
            "json",
            &["resume"][..],
            &["startup", "discovery", "shutdown"][..],
        ),
        (
            "explicit_resume",
            "json",
            &["resume"][..],
            &["startup", "discovery", "shutdown"][..],
        ),
        (
            "resume_off_branch",
            "json",
            &["resume"][..],
            &["startup", "discovery", "shutdown"][..],
        ),
        (
            "resume_trigger_ancestor",
            "json",
            &["resume"][..],
            &["startup", "discovery", "shutdown"][..],
        ),
        ("rpc", "rpc", &[][..], &["startup", "discovery"][..]),
        ("rpc_recovery", "rpc", &[][..], &["discovery"][..]),
    ] {
        let path = root.path().join(format!("{name}.jsonl"));
        if name == "rpc_recovery" {
            let session = Session::open(&path).unwrap();
            let mut marker = session.records()[0].clone();
            drop(session);
            marker.id = 2;
            marker.parent = Some(1);
            marker.event = pi_rs::Event::TreeTriggerHandoff {
                run_id: uuid::Uuid::new_v4(),
                return_to: 1,
            };
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(file, "{}", serde_json::to_string(&marker).unwrap()).unwrap();
        }
        let mut resumed_id = None;
        let explicit_id = (name == "explicit_resume").then(uuid::Uuid::new_v4);
        let off_branch = name == "resume_off_branch";
        let handoff = off_branch || name == "resume_trigger_ancestor";
        if name == "resume_trigger" || explicit_id.is_some() || handoff {
            let session = Session::open(&path).unwrap();
            let mut queued = session.records()[0].clone();
            drop(session);
            let id = uuid::Uuid::new_v4();
            resumed_id = Some(id);
            queued.id = 2;
            queued.parent = Some(1);
            queued.event = pi_rs::Event::CustomMessageQueued {
                input: pi_rs::QueuedCustomMessage {
                    id,
                    delivery: pi_rs::CustomMessageDelivery::TriggerTurn,
                    message: pi_rs::CustomMessage {
                        custom_type: "fixture".into(),
                        content: pi_rs::ContextContent::Text("resumed trigger".into()),
                        display: false,
                        details: None,
                    },
                },
            };
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            if handoff {
                let mut user = queued.clone();
                user.event = pi_rs::Event::User {
                    content: "selected prompt".into(),
                    input_id: None,
                };
                writeln!(file, "{}", serde_json::to_string(&user).unwrap()).unwrap();
                let pi_rs::Event::CustomMessageQueued { input } = queued.event else {
                    unreachable!()
                };
                queued.id = 3;
                queued.parent = Some(2);
                queued.event = pi_rs::Event::TreeMessageQueued { input };
                writeln!(file, "{}", serde_json::to_string(&queued).unwrap()).unwrap();
                queued.id = 4;
                queued.parent = Some(3);
                queued.run_id = Some(id);
                queued.event = pi_rs::Event::Run {
                    state: pi_rs::RunState::Running,
                    initial: None,
                };
                if off_branch {
                    writeln!(file, "{}", serde_json::to_string(&queued).unwrap()).unwrap();
                    queued.id = 5;
                    queued.parent = Some(4);
                    queued.run_id = None;
                    queued.event = pi_rs::Event::Checkout { target: 2 };
                }
            }
            writeln!(file, "{}", serde_json::to_string(&queued).unwrap()).unwrap();
            if let Some(id) = explicit_id {
                let mut sibling = queued.clone();
                sibling.id = 3;
                sibling.parent = Some(2);
                sibling.run_id = Some(id);
                sibling.event = pi_rs::Event::Run {
                    state: pi_rs::RunState::Completed,
                    initial: None,
                };
                writeln!(file, "{}", serde_json::to_string(&sibling).unwrap()).unwrap();
                sibling.id = 4;
                sibling.parent = Some(3);
                sibling.run_id = None;
                sibling.event = pi_rs::Event::Checkout { target: 2 };
                writeln!(file, "{}", serde_json::to_string(&sibling).unwrap()).unwrap();
            }
        }
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"));
        if let Some(id) = explicit_id {
            command.arg("--run-id").arg(id.to_string());
        }
        let server = if matches!(
            name,
            "command_then_run"
                | "input_then_run"
                | "extension_input_then_run"
                | "resume_trigger"
                | "explicit_resume"
                | "resume_off_branch"
                | "resume_trigger_ancestor"
        ) {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
            std::fs::write(
                home.join("models.json"),
                json!({"providers":{"fixture":{
                    "api":"openai-completions", "baseUrl":endpoint, "apiKey":"fixture",
                    "models":[{"id":"fixture","contextWindow":65536,"maxTokens":4096}]
                }}})
                .to_string(),
            )
            .unwrap();
            command.args(["--provider", "fixture"]);
            if matches!(
                name,
                "input_then_run"
                    | "extension_input_then_run"
                    | "resume_trigger"
                    | "explicit_resume"
                    | "resume_off_branch"
                    | "resume_trigger_ancestor"
            ) {
                command.args(["--model", "fixture"]);
            }
            if matches!(name, "input_then_run" | "extension_input_then_run") {
                command.env("PI_USAGE_FIXTURE_TRIGGER_INPUT", "1");
            }
            if name == "extension_input_then_run" {
                command.env("PI_USAGE_FIXTURE_EXTENSION_INPUT", "1");
            }
            explicit_id.is_none().then(|| std::thread::spawn(move || {
                let mut seen = 0;
                handle_proxy_requests(listener, |mut socket, mut reader, first| {
                    if first.starts_with("GET /v1/models ") {
                        let body = r#"{"data":[{"id":"fixture"}]}"#;
                        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                        return None;
                    }
                    assert!(first.starts_with("POST /v1/chat/completions "), "{first}");
                    let mut length = 0;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                            break;
                        }
                        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                            length = value.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; length];
                    reader.read_exact(&mut body).unwrap();
                    seen += 1;
                    if handoff && seen == 2 {
                        let request: Value = serde_json::from_slice(&body).unwrap();
                        assert!(request["messages"].as_array().unwrap().iter().any(|message| {
                            message["role"] == "user" && message["content"] == "selected prompt"
                        }), "{request}");
                    }
                    let events = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
                    write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
                    (seen == if handoff { 2 } else { 1 }).then_some(())
                });
            }))
        } else {
            None
        };
        if name == "rpc_recovery" {
            command.env("PI_USAGE_FIXTURE_SKIP_STARTUP", "1");
        }
        if mode == "json" {
            command.env("PI_USAGE_FIXTURE_RECORD_SHUTDOWN", "1");
        }
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .args(["--no-mcp", "--no-trust", "--offline", "--extension"])
            .arg(&extension)
            .arg("--session")
            .arg(&path)
            .args(["--mode", mode])
            .args(commands)
            .stdin(if mode == "rpc" {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let is_usage =
            |event: &Value| event["type"] == "entry_appended" && event["entry"]["type"] == "usage";
        let mut child = command.spawn().unwrap();
        let mut entries = Vec::new();
        if mode == "rpc" {
            child
                .stdin
                .as_mut()
                .unwrap()
                .write_all(b"{\"type\":\"get_commands\",\"id\":\"start\"}\n")
                .await
                .unwrap();
            let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
            let _ = tokio::time::timeout(Duration::from_secs(15), async {
                while entries.len() < notes.len() {
                    let Some(line) = lines.next_line().await.unwrap() else {
                        break;
                    };
                    let event: Value = serde_json::from_str(&line).unwrap();
                    if is_usage(&event) {
                        entries.push(event["entry"].clone());
                    }
                }
            })
            .await;
            drop(child.stdin.take());
            tokio::time::timeout(Duration::from_secs(15), async {
                while let Some(line) = lines.next_line().await.unwrap() {
                    let event: Value = serde_json::from_str(&line).unwrap();
                    if is_usage(&event) {
                        entries.push(event["entry"].clone());
                    }
                }
            })
            .await
            .unwrap();
        }
        let result = tokio::time::timeout(Duration::from_secs(15), child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            result.status.success(),
            explicit_id.is_none(),
            "{name}: {result:?}"
        );
        if let Some(id) = explicit_id {
            assert!(
                String::from_utf8_lossy(&result.stderr).contains(&id.to_string()),
                "{result:?}"
            );
        }
        if let Some(server) = server {
            server.join().unwrap();
        }
        let stdout = String::from_utf8(result.stdout).unwrap();
        let events: Vec<Value> = stdout
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        if matches!(
            name,
            "input_then_run" | "extension_input_then_run" | "resume_trigger"
        ) {
            assert!(events.iter().any(|event| event["type"] == "agent_start"));
            assert!(events.iter().any(|event| event["type"] == "agent_settled"
                && event["aborted"].as_bool() == Some(false)));
        }
        entries.extend(
            events
                .into_iter()
                .filter(is_usage)
                .map(|event| event["entry"].clone()),
        );
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry["note"].as_str().unwrap())
                .collect::<Vec<_>>(),
            notes,
            "{mode}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        let journal = Session::open_existing(&path).unwrap();
        if let Some(id) = resumed_id {
            if handoff {
                assert!(journal.pending_custom_trigger().is_none());
                let completed: Vec<_> = journal
                    .records()
                    .iter()
                    .filter(|record| {
                        matches!(
                            record.event,
                            pi_rs::Event::Run {
                                state: pi_rs::RunState::Completed,
                                ..
                            }
                        )
                    })
                    .map(|record| record.run_id)
                    .collect();
                assert_eq!(completed.len(), 2);
                assert_eq!(completed[0], Some(id));
                assert_ne!(completed[1], Some(id));
            } else if explicit_id.is_some() {
                assert_eq!(journal.pending_custom_trigger(), Some(id));
                assert!(
                    !journal
                        .records()
                        .iter()
                        .any(|record| record.run_id == Some(id))
                );
            } else {
                assert!(journal.pending_custom_trigger().is_none());
                assert!(
                    journal
                        .records()
                        .iter()
                        .filter(|record| matches!(
                            record.event,
                            pi_rs::Event::Run {
                                state: pi_rs::RunState::Completed,
                                ..
                            }
                        ))
                        .map(|record| record.run_id)
                        .eq([Some(id)])
                );
            }
        }
        if matches!(name, "input_then_run" | "extension_input_then_run") {
            assert!(journal.pending_custom_trigger().is_none());
            assert!(journal.records().iter().any(|record| {
                matches!(
                    record.event,
                    pi_rs::Event::Run {
                        state: pi_rs::RunState::Completed,
                        ..
                    }
                )
            }));
        }
        if name == "rpc_recovery" {
            assert!(
                journal
                    .records()
                    .iter()
                    .any(|record| { matches!(record.event, pi_rs::Event::Checkout { target: 1 }) })
            );
        }
        if name == "command" {
            let command = journal.records().iter().find(|entry| {
                matches!(&entry.event, pi_rs::Event::UsageRecorded { record } if record.note.as_deref() == Some("command"))
            }).unwrap();
            let parent = entries[2]["parentId"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            let startup = entries[0]["id"].as_str().unwrap().parse::<u64>().unwrap();
            assert_eq!(
                entries[2]["id"].as_str().unwrap().parse::<u64>().unwrap(),
                command.id
            );
            // The runtime can persist additional visible setup entries between the hooks.
            assert!(parent >= startup && parent < command.id);
            assert!(journal.branch().iter().any(|entry| entry.id == parent));
        }
        assert_eq!(journal.statistics().tokens.total, 5 * notes.len() as u64);
    }
}

#[test]
fn a_new_prompt_continues_past_an_interrupted_tool_call() {
    for rpc in [false, true] {
        continue_past_interrupted_tool_call(rpc);
    }
}

// Print mode runs in-process; RPC goes through the worker the TUI also uses.
fn continue_past_interrupted_tool_call(rpc: bool) {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    std::fs::write(
        root.path().join("models.json"),
        json!({"providers":{"relay":{
            "baseUrl":base, "api":"openai-completions", "apiKey":"fixture",
            "models":[{"id":"fixture-model"}]
        }}})
        .to_string(),
    )
    .unwrap();
    let session = root.path().join("session.jsonl");
    let server = std::thread::spawn(move || {
        let (mut socket, mut reader, _) = accept_proxy_request(listener);
        let mut length = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse::<usize>().unwrap();
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        let body = String::from_utf8(body).unwrap();
        assert!(body.contains("may have partially run"), "{body}");
        let events = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"continued\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
    });
    let operation_id = "57574251-c585-466c-bda8-358c23f7edc1";
    let journal: String = [
        json!({"type":"created","session_id":operation_id}),
        json!({"type":"user","content":"run it"}),
        json!({"type":"assistant","content":"","invocations":[{
            "operation_id":operation_id,
            "call":{"id":"call","name":"bash","arguments":"{}"}
        }]}),
        json!({"type":"tool_started","operation_id":operation_id}),
        json!({"type":"tool_finished","operation_id":operation_id,"outcome":{
            "status":"unknown","detail":"cancelled after dispatch was committed"
        }}),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, event)| {
        let record = json!({
            "version":5, "id":index + 1, "parent":(index > 0).then_some(index),
            "run_id":operation_id, "timestamp":"2026-01-01T00:00:00.000Z", "event":event
        });
        format!("{record}\n")
    })
    .collect();
    std::fs::write(&session, journal).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .args(["--no-mcp", "--no-trust", "--offline", "--provider", "relay"])
        .args(["--model", "fixture-model", "--session"])
        .arg(&session);
    if rpc {
        command.args(["--mode", "rpc"]);
    } else {
        command.args(["--print", "continue"]);
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut seen = String::new();
    if rpc {
        writeln!(stdin, r#"{{"type":"prompt","message":"continue"}}"#).unwrap();
        while !seen.contains("continued") {
            assert_ne!(stdout.read_line(&mut seen).unwrap(), 0, "{seen}");
        }
    }
    drop(stdin);
    stdout.read_to_string(&mut seen).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(seen.contains("continued"), "{seen}");
    server.join().unwrap();
}
