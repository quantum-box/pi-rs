use std::process::{Command, Output};

fn run(args: &[&str]) -> Output {
    let home = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn package_config_is_reserved_when_stdio_is_redirected() {
    use std::io::Write;
    use std::process::Stdio;

    let help = run(&["config", "--help"]);
    assert!(help.status.success(), "{help:?}");
    let help = String::from_utf8_lossy(&help.stdout);
    assert!(help.contains("config") && help.contains("--local"));

    let agent = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let settings = agent.path().join("settings.json");
    std::fs::write(&settings, r#"{"theme":"dark","packages":[]}"#).unwrap();
    for args in [&["config"][..], &["--mode", "rpc", "config"][..]] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .env("PI_RS_HOME", agent.path())
            .current_dir(workspace.path())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // If the child exits before the pipe can be written, that's expected.
        let _ = child
            .stdin
            .take()
            .unwrap()
            .write_all(b"must not reach a model\n");
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("pi config requires a terminal"));
    }
    let unexpected = run(&["config", "unexpected"]);
    assert!(!unexpected.status.success(), "{unexpected:?}");
    assert!(String::from_utf8_lossy(&unexpected.stderr).contains("unexpected"));
    assert!(!agent.path().join("sessions").exists());
    assert_eq!(
        std::fs::read_to_string(settings).unwrap(),
        r#"{"theme":"dark","packages":[]}"#
    );
}

#[test]
fn version_reports_the_build_revision_for_both_entry_points() {
    let home = tempfile::tempdir().unwrap();
    let expected = format!("pi-rs {}\n", env!("PI_RS_CLI_VERSION"));
    for bin in [env!("CARGO_BIN_EXE_pi"), env!("CARGO_BIN_EXE_pi-rs")] {
        for flag in ["--version", "-v", "-V"] {
            let output = Command::new(bin)
                .current_dir(home.path())
                .env("PI_RS_HOME", home.path())
                .env("PATH", home.path())
                .arg(flag)
                .output()
                .unwrap();
            assert!(output.status.success(), "{bin} {flag}: {output:?}");
            assert_eq!(output.stdout, expected.as_bytes());
        }
    }
}

#[test]
fn version_takes_precedence_over_help_in_either_order() {
    let version = run(&["--version"]);
    assert!(version.status.success());
    for args in [["--help", "--version"], ["--version", "--help"]] {
        let output = run(&args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert_eq!(output.stdout, version.stdout, "{args:?}");
        assert_eq!(output.stderr, version.stderr, "{args:?}");
    }
}

#[test]
fn parse_errors_take_precedence_over_metadata_in_either_order() {
    for args in [
        ["--help", "--mode", "invalid"],
        ["--mode", "invalid", "--help"],
        ["--version", "--tui-mode", "invalid"],
        ["--tui-mode", "invalid", "--version"],
        ["--help", "--tools", "read,+bash"],
        ["--tools", "read,+bash", "--help"],
        ["-ptread,+bash", "--help", "--offline"],
    ] {
        let output = run(&args);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        assert!(!output.stderr.is_empty(), "{args:?}: {output:?}");
    }
}

#[test]
fn root_parse_errors_use_pi_messages_without_help_or_version() {
    for (args, expected) in [
        (
            &["--mode"][..],
            "Error: --mode requires text, json, or rpc\n",
        ),
        (
            &["--tui-mode"][..],
            "Error: --tui-mode requires regular or fullscreen\n",
        ),
        (&["--name"][..], "Error: --name requires a value\n"),
        (
            &["--use-theme"][..],
            "Error: --use-theme requires a theme name\n",
        ),
        (&["-z"][..], "Error: Unknown option: -z\n"),
        (&["-e"][..], "Error: Unknown option: -e\n"),
        (&["-t"][..], "Error: Unknown option: -t\n"),
        (&["-xt"][..], "Error: Unknown option: -xt\n"),
        (
            &["--mode", "bad", "--mode", "json", "--thinking", "bad"][..],
            concat!(
                "Error: Invalid mode \"bad\". Valid values: text, json, rpc\n",
                "Warning: Invalid thinking level \"bad\". Valid values: off, minimal, low, medium, high, xhigh, max\n",
            ),
        ),
    ] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        assert_eq!(output.stderr, expected.as_bytes(), "{args:?}");
    }
}

#[test]
fn root_bare_hyphen_is_rejected_unless_owned_by_an_option_or_delimiter() {
    for args in [
        &["--version", "-"][..],
        &["-", "--help"][..],
        &["--print", "-"][..],
        &["--list-models", "-"][..],
        &["--export", "missing.jsonl", "-"][..],
        &["-", "list"][..],
    ] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        assert_eq!(output.stderr, b"Error: Unknown option: -\n", "{args:?}");
    }

    let output = run(&["--mode", "-"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert_eq!(
        output.stderr,
        b"Error: --mode requires text, json, or rpc\nError: Unknown option: -\n"
    );

    let version = run(&["--version"]);
    for args in [
        ["--version", "--", "-"],
        ["--version", "--name", "-"],
        ["--version", "--model", "-"],
    ] {
        let output = run(&args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert_eq!(output.stdout, version.stdout, "{args:?}");
        assert_eq!(output.stderr, version.stderr, "{args:?}");
    }
}

#[test]
fn workspace_consumes_a_separate_dash_before_help_or_version() {
    let home = tempfile::tempdir().unwrap();
    std::fs::create_dir(home.path().join("-")).unwrap();
    for flag in ["--version", "--help"] {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env("PI_RS_HOME", home.path())
            .args([flag, "--workspace", "-"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{flag}: {output:?}");
        if flag == "--version" {
            assert_eq!(output.stdout, run(&[flag]).stdout);
        } else {
            assert!(output.stdout.starts_with(b"Usage: pi "));
        }
        assert!(output.stderr.is_empty(), "{flag}: {output:?}");
    }
    let input = home.path().join("session.jsonl");
    write_export_session(&input, "workspace dash");
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .args(["--workspace", "-", "--export"])
        .arg(&input)
        .args(["--help", "output.html"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(
        std::fs::read_to_string(home.path().join("output.html"))
            .unwrap()
            .contains("workspace dash")
    );
}

#[test]
fn unknown_dash_with_equals_retains_the_original_token() {
    for args in [&["-=foo"][..], &["--version", "-=foo"][..]] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        assert_eq!(output.stderr, b"Error: Unknown option: -=foo\n", "{args:?}");
    }
}

#[test]
fn unknown_long_options_use_pi_wording_and_first_occurrence_order() {
    for (args, expected) in [
        (&["--export"][..], "Error: Unknown option: --export\n"),
        (
            &["--system-prompt"][..],
            "Error: Unknown option: --system-prompt\n",
        ),
        (&["--extension"][..], "Error: Unknown option: --extension\n"),
        (
            &[
                "--z-fixture",
                "--a-fixture",
                "--z-fixture=update",
                "--model",
            ][..],
            "Error: Unknown options: --z-fixture, --a-fixture, --model\n",
        ),
    ] {
        let mut argv = vec!["--offline", "--no-approve", "--no-extensions", "--no-mcp"];
        argv.extend_from_slice(args);
        let output = run(&argv);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        assert_eq!(output.stderr, expected.as_bytes(), "{args:?}");
    }

    for option in ["--export", "--model", "--extension"] {
        let output = run(&["--version", option]);
        assert!(output.status.success(), "{option}: {output:?}");
        assert_eq!(output.stdout, run(&["--version"]).stdout);
    }
    let output = run(&["--version", "-e"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(output.stderr, b"Error: Unknown option: -e\n");
}

#[test]
fn model_listing_reports_unknown_options_before_showing_results() {
    let output = run(&[
        "--offline",
        "--no-extensions",
        "--no-approve",
        "--no-mcp",
        "--list-models",
        "--z-fixture",
        "--model",
    ]);
    assert!(output.status.success(), "{output:?}");
    assert!(!output.stdout.is_empty(), "{output:?}");
    assert_eq!(
        output.stderr,
        b"Error: Unknown options: --z-fixture, --model\n"
    );
}

fn llama_fixture_command(program: &str, home: &std::path::Path) -> Command {
    let mut command = Command::new(program);
    command
        .current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env("USERPROFILE", home)
        .env("PI_RS_HOME", home);
    // Winsock needs SystemRoot to load its TCP provider in the isolated child.
    #[cfg(windows)]
    command.env(
        "SystemRoot",
        std::env::var_os("SystemRoot").expect("Windows fixture requires SystemRoot"),
    );
    command
}

fn accept_llama_request(
    listener: &std::net::TcpListener,
    deadline: std::time::Instant,
    expected: &str,
) -> std::io::BufReader<std::net::TcpStream> {
    use std::io::ErrorKind;
    use std::time::{Duration, Instant};

    loop {
        assert!(Instant::now() < deadline, "did not receive {expected}");
        let socket = match listener.accept() {
            Ok((socket, _)) => socket,
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(10));
                continue;
            }
            Err(error) => panic!("could not accept {expected}: {error}"),
        };
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_millis(250)))
            .unwrap();
        // A client can open and abandon a connection before writing a request.
        match socket.peek(&mut [0]) {
            Ok(1) => {
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                return std::io::BufReader::new(socket);
            }
            Ok(_) => {}
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(error) => panic!("could not read {expected}: {error}"),
        }
    }
}

fn llama_fixture_proxy() -> (std::net::TcpListener, String) {
    let proxy = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    proxy.set_nonblocking(true).unwrap();
    let url = format!("http://{}", proxy.local_addr().unwrap());
    (proxy, url)
}

fn assert_llama_proxy_unused(proxy: &std::net::TcpListener) {
    assert_eq!(
        proxy.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn configured_llama_chat_router_uses_router_catalog_and_preserves_offline_metadata() {
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::io::{ErrorKind, Write};
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let (proxy, proxy_url) = llama_fixture_proxy();
    let router = std::thread::spawn(move || {
        let models = json!({"data":[
            {"id":"decision", "architecture":{"output_modalities":["decisions"]},
                "status":{"value":"loaded"}},
            {"id":"org/chat?x&y=+ gguf", "source":"preset",
                "architecture":{"input_modalities":["image"],"output_modalities":["text","decisions"]},
                "status":{"value":"loaded","args":["--ctx-size","1024"]}},
            {"id":"asleep", "source":"cache", "status":{"value":"sleeping"}},
            {"id":"aa-cached", "source":"cache", "status":{"value":"unloaded"}},
        ]});
        for template in [
            Some(json!({"chat_template":"{{ enable_thinking }}"})),
            None,
            Some(json!({"chat_template":"plain"})),
        ] {
            let deadline = Instant::now() + Duration::from_secs(12);
            for (line, response) in [
                ("GET /gateway/models HTTP/1.1", models.clone()),
                (
                    "GET /gateway/props HTTP/1.1",
                    json!({"models_autoload":true}),
                ),
            ] {
                let (socket, _) = read_llama_request(&listener, deadline, line, "llama-fixture");
                reply_to_llama_request(socket, "application/json", &response.to_string());
            }
            let mut routes = vec![
                "GET /gateway/props?model=org%2Fchat%3Fx%26y%3D%2B+gguf&autoload=false HTTP/1.1",
                "GET /gateway/props?model=asleep&autoload=false HTTP/1.1",
            ];
            while !routes.is_empty() {
                let (index, mut socket, _) =
                    read_llama_request_one_of(&listener, deadline, &routes, "llama-fixture");
                let route = routes.swap_remove(index);
                if route.contains("model=asleep") {
                    reply_to_llama_request(
                        socket,
                        "application/json",
                        r#"{"chat_template":"plain"}"#,
                    );
                } else if let Some(template) = &template {
                    reply_to_llama_request(socket, "application/json", &template.to_string());
                } else {
                    write!(socket.get_mut(), "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                }
            }
        }
        listener
    });
    let list = |url: &str, key: &str, extra: &[&str]| {
        let output = llama_fixture_command(env!("CARGO_BIN_EXE_pi"), home.path())
            .env("HTTP_PROXY", &proxy_url)
            .env("LLAMA_BASE_URL", url)
            .env("LLAMA_API_KEY", key)
            .args([
                "--no-approve",
                "--no-extensions",
                "--no-mcp",
                "--mode",
                "json",
            ])
            .args(extra)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>()
    };
    let endpoint = format!("http://{address}/gateway/v1");
    let online = ["--provider", "llama.cpp", "--list-models"];
    let offline = ["--offline", "--provider", "llama.cpp", "--list-models"];
    let rows = list(&endpoint, "llama-fixture", &online);
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(rows[0]["model"], "org/chat?x&y=+ gguf");
    assert_eq!(rows[0]["contextWindow"], 1024);
    assert_eq!(rows[0]["images"], true);
    assert_eq!(rows[0]["label"], "preset");
    assert_eq!(rows[0]["reasoning"], true);
    assert_eq!(rows[1]["model"], "aa-cached");
    assert_eq!(rows[1]["rank"], 1);
    assert_eq!(rows[1]["reasoning"], false);
    assert_eq!(rows[2]["model"], "asleep");
    assert_eq!(rows[2]["reasoning"], false);
    assert_eq!(list(&endpoint, "llama-fixture", &offline), rows);
    assert_eq!(
        list(
            &endpoint,
            "llama-fixture",
            &[
                "--offline",
                "--provider",
                "llama.cpp",
                "--list-models=preset"
            ],
        ),
        rows[..1],
    );
    assert!(list(&endpoint, "different-fixture", &offline).is_empty());
    assert!(
        list(
            &format!("http://{address}/other/v1"),
            "llama-fixture",
            &offline
        )
        .is_empty()
    );

    // A failed probe keeps the same model's bound capability. A valid plain
    // template removes it and publishes the updated capability offline.
    assert_eq!(list(&endpoint, "llama-fixture", &online), rows);
    let cleared = list(&endpoint, "llama-fixture", &online);
    assert_eq!(cleared[0]["reasoning"], false);
    assert_eq!(cleared[1..], rows[1..]);
    assert_eq!(list(&endpoint, "llama-fixture", &offline), cleared);
    let listener = router.join().unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert!(
        !std::fs::read_to_string(home.path().join("llama-classifier-models.json"))
            .unwrap()
            .contains("chat_template")
    );

    // This remains loopback, but is outside the CLI's offline probe allowlist.
    let remote = format!("https://127.0.0.2:{}/gateway", address.port());
    // Keep the all-provider probe away from the default local Ollama address.
    std::fs::write(
        home.path().join("models.json"),
        json!({"providers":{"ollama":{"baseUrl":format!("{remote}/v1")}}}).to_string(),
    )
    .unwrap();

    let cache = home.path().join("llama-classifier-models.json");
    let mut snapshot: Value = serde_json::from_slice(&std::fs::read(&cache).unwrap()).unwrap();
    let scope = Sha256::digest(
        [
            b"pi-rs llama classifier catalog v1\0".as_slice(),
            remote.as_bytes(),
            &[0],
            b"llama-fixture",
        ]
        .concat(),
    );
    snapshot["scope"] = json!(format!("{scope:x}"));
    std::fs::write(cache, snapshot.to_string()).unwrap();
    let all_models = list(&remote, "llama-fixture", &["--offline", "--list-models"]);
    assert!(
        all_models
            .iter()
            .filter(|row| row["provider"] == "llama.cpp")
            .eq(cleared.iter())
    );
    assert_llama_proxy_unused(&proxy);
}

#[test]
fn failed_llama_template_probe_preserves_a_concurrent_successful_publication() {
    use serde_json::{Value, json};
    use std::io::Write;
    use std::net::TcpListener;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/router/v1", listener.local_addr().unwrap());
    let start_listing = || {
        llama_fixture_command(env!("CARGO_BIN_EXE_pi"), home.path())
            .env("NO_PROXY", "127.0.0.1")
            .env("LLAMA_BASE_URL", &endpoint)
            .env("LLAMA_API_KEY", "router-fixture")
            .args([
                "--provider",
                "llama.cpp",
                "--mode",
                "json",
                "--list-models",
                "--no-approve",
                "--no-extensions",
                "--no-mcp",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let props_request = || {
        let deadline = Instant::now() + Duration::from_secs(10);
        let (socket, _) = read_llama_request(
            &listener,
            deadline,
            "GET /router/models HTTP/1.1",
            "router-fixture",
        );
        reply_to_llama_request(
            socket,
            "application/json",
            &json!({"data":[{"id":"chat","status":{"value":"loaded"}}]}).to_string(),
        );
        read_llama_request(
            &listener,
            deadline,
            "GET /router/props?model=chat&autoload=false HTTP/1.1",
            "router-fixture",
        )
        .0
    };
    let reasoning = |output: Output| {
        assert!(output.status.success(), "{output:?}");
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["reasoning"].clone()
    };
    let initial = start_listing();
    reply_to_llama_request(
        props_request(),
        "application/json",
        r#"{"chat_template":"plain"}"#,
    );
    assert_eq!(reasoning(initial.wait_with_output().unwrap()), false);

    let slow = start_listing();
    let mut slow_props = props_request();
    let fast = start_listing();
    reply_to_llama_request(
        props_request(),
        "application/json",
        r#"{"chat_template":"enable_thinking"}"#,
    );
    assert_eq!(reasoning(fast.wait_with_output().unwrap()), true);

    let cache = home.path().join("llama-classifier-models.json");
    let saved = std::fs::read(&cache).unwrap();
    #[cfg(unix)]
    let identity = {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(&cache).unwrap().ino()
    };
    write!(
        slow_props.get_mut(),
        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    assert_eq!(reasoning(slow.wait_with_output().unwrap()), true);
    assert_eq!(std::fs::read(&cache).unwrap(), saved);
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            std::fs::metadata(&cache).unwrap().ino(),
            identity,
            "rewrote unchanged cache"
        );
    }
}

#[test]
fn llama_rpc_levels_refresh_a_known_model_that_finishes_sleeping() {
    use serde_json::{Value, json};
    use std::io::Write;
    use std::net::TcpListener;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("settings.json"),
        r#"{"defaultThinkingLevel":"high"}"#,
    )
    .unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/router/v1", listener.local_addr().unwrap());
    let mut rpc = llama_fixture_command(env!("CARGO_BIN_EXE_pi"), home.path())
        .env("NO_PROXY", "127.0.0.1")
        .env("LLAMA_BASE_URL", endpoint)
        .env("LLAMA_API_KEY", "router-fixture")
        .args([
            "--provider",
            "llama.cpp",
            "--model",
            "chat",
            "--mode",
            "rpc",
            "--no-session",
            "--no-approve",
            "--no-extensions",
            "--no-mcp",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let request = |line| {
        read_llama_request(
            &listener,
            Instant::now() + Duration::from_secs(10),
            line,
            "router-fixture",
        )
        .0
    };
    let catalog = |state| {
        reply_to_llama_request(
            request("GET /router/models HTTP/1.1"),
            "application/json",
            &json!({"data":[{"id":"chat","status":{"value":state}}]}).to_string(),
        )
    };
    catalog("sleeping");
    reply_to_llama_request(
        request("GET /router/props?model=chat&autoload=false HTTP/1.1"),
        "application/json",
        r#"{"chat_template":"plain"}"#,
    );

    let mut stdin = rpc.stdin.take().unwrap();
    writeln!(
        stdin,
        r#"{{"type":"get_available_thinking_levels","id":"levels"}}"#
    )
    .unwrap();
    catalog("loaded");
    let cache = home.path().join("llama-classifier-models.json");
    let sleeping = std::fs::read(&cache).unwrap();
    reply_to_llama_request(
        request("GET /router/props?model=chat&autoload=false HTTP/1.1"),
        "application/json",
        r#"{"chat_template":"enable_thinking"}"#,
    );
    for command in [
        json!({"type":"set_model", "provider":"llama.cpp", "modelId":"chat", "id":"selection"}),
        json!({"type":"get_state", "id":"state"}),
        json!({"type":"shutdown"}),
    ] {
        writeln!(stdin, "{command}").unwrap();
    }
    drop(stdin);
    let models = request("GET /router/models HTTP/1.1");
    assert_eq!(std::fs::read(&cache).unwrap(), sleeping);
    reply_to_llama_request(
        models,
        "application/json",
        r#"{"data":[{"id":"chat","status":{"value":"loaded"}}]}"#,
    );
    reply_to_llama_request(
        request("GET /router/props?model=chat&autoload=false HTTP/1.1"),
        "application/json",
        r#"{"chat_template":"enable_thinking"}"#,
    );
    let output = rpc.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let responses: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let response = |id| {
        let row = responses.iter().find(|row| row["id"] == id).unwrap();
        assert_eq!(row["success"], true, "{row}");
        &row["data"]
    };
    assert_eq!(response("levels")["levels"], json!(["off", "medium"]));
    assert_eq!(response("selection")["id"], "chat");
    assert_eq!(response("state")["thinkingLevel"], "medium");
    let request = listener.accept();
    assert!(
        matches!(request, Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "set_model requested the catalog again"
    );
}

#[test]
fn live_llama_rpc_uses_the_worker_effective_thinking_level() {
    use serde_json::{Value, json};
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    for effective in ["low", "high"] {
        let home = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}/router/v1", listener.local_addr().unwrap());
        let mut rpc = llama_fixture_command(env!("CARGO_BIN_EXE_pi"), home.path())
            .env("LLAMA_BASE_URL", endpoint)
            .env("LLAMA_API_KEY", "router-fixture")
            .args([
                "--provider",
                "llama.cpp",
                "--model",
                "chat",
                "--thinking",
                "off",
                "--mode",
                "rpc",
                "--no-approve",
                "--no-tools",
                "--no-extensions",
                "--no-mcp",
                "--model-timeout-secs",
                "30",
            ])
            .arg("--session")
            .arg(home.path().join("session.jsonl"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = rpc.stdin.take().unwrap();
        let stdout = rpc.stdout.take().unwrap();
        let (events, incoming) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let event: Value = serde_json::from_str(&line.unwrap()).unwrap();
                if events.send(event).is_err() {
                    break;
                }
            }
        });
        let mut send = |event: Value| {
            writeln!(stdin, "{event}").unwrap();
            stdin.flush().unwrap();
        };
        let wait = |description: &str, matches: &dyn Fn(&Value) -> bool| {
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                let event = incoming
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .unwrap_or_else(|error| panic!("did not receive {description}: {error}"));
                if matches(&event) {
                    break event;
                }
            }
        };
        let deadline = || Instant::now() + Duration::from_secs(15);
        let models = "GET /router/models HTTP/1.1";
        let chat = "POST /router/v1/chat/completions HTTP/1.1";
        let key = "router-fixture";
        let reply_catalog = |socket, level| {
            reply_to_llama_request(
                socket,
                "application/json",
                r#"{"data":[{"id":"chat","context_length":8192,"status":{"value":"loaded"}}]}"#,
            );
            let props = read_llama_request(
                &listener,
                deadline(),
                "GET /router/props?model=chat&autoload=false HTTP/1.1",
                key,
            )
            .0;
            reply_to_llama_request(
                props,
                "application/json",
                &json!({"chat_template_caps":{"reasoning_effort_levels":[level]}}).to_string(),
            );
        };

        send(json!({"type":"prompt","id":"prompt","message":"First turn"}));
        let first = loop {
            let (route, socket, body) =
                read_llama_request_one_of(&listener, deadline(), &[models, chat], key);
            if route == 1 {
                assert_eq!(
                    body["chat_template_kwargs"],
                    json!({"enable_thinking":false})
                );
                break socket;
            }
            reply_catalog(socket, "high");
        };
        // Wait until the outer RPC loop observes the start before serving
        // distinct catalog replies to the parent and worker.
        wait("agent start", &|event| event["type"] == "agent_start");
        send(json!({"type":"set_thinking_level","id":"thinking","level":"high"}));
        reply_catalog(
            read_llama_request(&listener, deadline(), models, key).0,
            "high",
        );
        reply_catalog(
            read_llama_request(&listener, deadline(), models, key).0,
            effective,
        );
        let changed = wait("thinking change", &|event| {
            event["type"] == "thinking_level_changed"
        });
        assert_eq!(changed["level"], effective, "{changed}");
        let result = wait("thinking response", &|event| event["id"] == "thinking");
        assert_eq!(result["success"], true, "{result}");
        assert_eq!(result["data"]["level"], effective, "{result}");
        send(json!({"type":"get_state","id":"state"}));
        let state = wait("state", &|event| event["id"] == "state");
        assert_eq!(state["data"]["thinkingLevel"], effective, "{state}");
        send(json!({"type":"follow_up","id":"next","message":"Second turn"}));
        let queued = wait("queued follow-up", &|event| event["id"] == "next");
        assert_eq!(queued["success"], true, "{queued}");
        reply_to_llama_request(first, "text/event-stream", LLAMA_FIXTURE_COMPLETION);
        let (second, body) = read_llama_request(&listener, deadline(), chat, key);
        assert_eq!(
            body["chat_template_kwargs"],
            json!({"enable_thinking":true,"reasoning_effort":effective})
        );
        assert!(body.get("reasoning_effort").is_none(), "{body}");
        reply_to_llama_request(second, "text/event-stream", LLAMA_FIXTURE_COMPLETION);
        let ended = wait("completed prompt", &|event| event["type"] == "agent_end");
        assert!(ended.get("error").is_none(), "{ended}");
        send(json!({"type":"shutdown","id":"shutdown"}));
        let shutdown = wait("shutdown", &|event| event["id"] == "shutdown");
        assert_eq!(shutdown["success"], true, "{shutdown}");
        drop(stdin);
        assert!(rpc.wait().unwrap().success());
        reader.join().unwrap();
    }
}

const LLAMA_FIXTURE_COMPLETION: &str = concat!(
    "data: {\"id\":\"fixture\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Fixture answer\"},\"finish_reason\":null}]}\n\n",
    "data: {\"id\":\"fixture\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
    "data: [DONE]\n\n"
);

fn read_llama_request(
    listener: &std::net::TcpListener,
    deadline: std::time::Instant,
    expected: &str,
    expected_key: &str,
) -> (std::io::BufReader<std::net::TcpStream>, serde_json::Value) {
    let (_, socket, body) =
        read_llama_request_one_of(listener, deadline, &[expected], expected_key);
    (socket, body)
}

fn read_llama_request_one_of(
    listener: &std::net::TcpListener,
    deadline: std::time::Instant,
    expected: &[&str],
    expected_key: &str,
) -> (
    usize,
    std::io::BufReader<std::net::TcpStream>,
    serde_json::Value,
) {
    use std::io::{BufRead, Read};

    let mut socket = accept_llama_request(listener, deadline, &expected.join(" or "));
    let mut line = String::new();
    socket.read_line(&mut line).unwrap();
    let route = expected
        .iter()
        .position(|route| *route == line.trim_end())
        .unwrap_or_else(|| panic!("unexpected request {line:?}, expected {expected:?}"));
    let mut length = 0;
    let mut auth = None;
    loop {
        line.clear();
        assert_ne!(socket.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("authorization") {
                auth = Some(value.trim().to_owned());
            } else if name.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().unwrap();
            }
        }
    }
    assert_eq!(auth, Some(format!("Bearer {expected_key}")));
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).unwrap();
    let body = if bytes.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (route, socket, body)
}

fn reply_to_llama_request(
    mut socket: std::io::BufReader<std::net::TcpStream>,
    mime: &str,
    body: &str,
) {
    use std::io::Write;
    write!(
        socket.get_mut(),
        "HTTP/1.1 200 OK\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
}

#[test]
fn llama_chat_dispatch_applies_reported_template_efforts() {
    use serde_json::json;
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/router/v1", listener.local_addr().unwrap());
    let props = |levels| json!({"chat_template_caps":{"reasoning_effort_levels":levels}});
    let cases = [
        (
            Some(props(json!(["xhigh", "none", "minimal"]))),
            "high",
            Some(json!({"enable_thinking":true,"reasoning_effort":"xhigh"})),
        ),
        (
            None,
            "off",
            Some(json!({"enable_thinking":false,"reasoning_effort":"none"})),
        ),
        (
            Some(props(json!(["low"]))),
            "off",
            Some(json!({"enable_thinking":false})),
        ),
        (
            Some(props(json!(["none", "unknown", "HIGH"]))),
            "high",
            None,
        ),
        (
            Some(json!({
                "chat_template":"{{ enable_thinking }}",
                "chat_template_caps":{"reasoning_effort_levels":["none"]}
            })),
            "medium",
            Some(json!({"enable_thinking":true,"preserve_thinking":true})),
        ),
    ];
    let server_cases = cases.clone();
    let router = std::thread::spawn(move || {
        for (props, _, expected) in server_cases {
            let deadline = Instant::now() + Duration::from_secs(12);
            let request = |line| read_llama_request(&listener, deadline, line, "router-fixture");
            if let Some(props) = props {
                reply_to_llama_request(
                    request("GET /router/models HTTP/1.1").0,
                    "application/json",
                    r#"{"data":[{"id":"chat","status":{"value":"sleeping"}}]}"#,
                );
                reply_to_llama_request(
                    request("GET /router/props?model=chat&autoload=false HTTP/1.1").0,
                    "application/json",
                    &props.to_string(),
                );
            }
            let (socket, body) = request("POST /router/v1/chat/completions HTTP/1.1");
            assert_eq!(body["model"], "chat");
            assert_eq!(
                body.get("chat_template_kwargs"),
                expected.as_ref(),
                "{body}"
            );
            assert!(body.get("reasoning_effort").is_none(), "{body}");
            reply_to_llama_request(socket, "text/event-stream", LLAMA_FIXTURE_COMPLETION);
        }
    });
    for (props, level, _) in cases {
        let mut command = llama_fixture_command(env!("CARGO_BIN_EXE_pi"), home.path());
        command
            .env("LLAMA_BASE_URL", &endpoint)
            .env("LLAMA_API_KEY", "router-fixture")
            .args([
                "--provider",
                "llama.cpp",
                "--model",
                "chat",
                "--thinking",
                level,
                "--no-session",
                "--no-approve",
                "--no-tools",
                "--no-extensions",
                "--no-mcp",
                "--print",
                "--model-timeout-secs",
                "5",
            ]);
        if props.is_none() {
            command.arg("--offline");
        }
        let output = command.arg("Say hello").output().unwrap();
        assert!(output.status.success(), "{level}: {output:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "Fixture answer"
        );
    }
    router.join().unwrap();
}

#[test]
fn llama_chat_dispatch_uses_the_bound_credential_and_model_limits() {
    use serde_json::json;
    use std::io::Write;
    use std::net::TcpListener;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let home = tempfile::tempdir().unwrap();
    let auth = home.path().join("auth.json");
    std::fs::write(
        &auth,
        json!({"llama.cpp":{"type":"api_key","key":"legacy-fixture"}}).to_string(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&auth, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let (proxy, proxy_url) = llama_fixture_proxy();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut outputs = Vec::new();
        let (socket, _) = read_llama_request(
            &listener,
            deadline,
            "GET /gateway/models HTTP/1.1",
            "router-fixture",
        );
        reply_to_llama_request(
            socket,
            "application/json",
            &json!({"data":[{
                "id":"fixture-chat", "context_length":1024, "status":{"value":"loaded"}
            }, {
                "id":"zz-other", "context_length":2048, "status":{"value":"sleeping"}
            }]})
            .to_string(),
        );
        let mut probes = vec![
            (
                "GET /gateway/props?model=fixture-chat&autoload=false HTTP/1.1",
                "{% if enable_thinking %}",
            ),
            (
                "GET /gateway/props?model=zz-other&autoload=false HTTP/1.1",
                "plain",
            ),
        ];
        while !probes.is_empty() {
            let routes: Vec<_> = probes.iter().map(|(route, _)| *route).collect();
            let (index, socket, _) =
                read_llama_request_one_of(&listener, deadline, &routes, "router-fixture");
            let (_, template) = probes.swap_remove(index);
            reply_to_llama_request(
                socket,
                "application/json",
                &json!({"chat_template":template}).to_string(),
            );
        }
        for (model, thinking) in [
            ("fixture-chat", Some(true)),
            ("fixture-chat", Some(true)),
            ("fixture-chat", Some(false)),
            ("zz-other", None),
        ] {
            let (socket, body) = read_llama_request(
                &listener,
                deadline,
                "POST /gateway/v1/chat/completions HTTP/1.1",
                "router-fixture",
            );
            assert_eq!(body["model"], model);
            assert!(body.get("reasoning_effort").is_none(), "{body}");
            if let Some(enabled) = thinking {
                assert_eq!(
                    body["chat_template_kwargs"],
                    json!({
                        "enable_thinking":enabled,"preserve_thinking":true
                    })
                );
            } else {
                assert!(body.get("chat_template_kwargs").is_none(), "{body}");
            }
            outputs.push(body["max_tokens"].as_u64().unwrap());
            reply_to_llama_request(socket, "text/event-stream", LLAMA_FIXTURE_COMPLETION);
        }
        outputs
    });

    let endpoint = format!("http://{address}/gateway/v1");
    let prompt = |extra: &[&str]| {
        let output = llama_fixture_command(env!("CARGO_BIN_EXE_pi"), home.path())
            .env("HTTP_PROXY", &proxy_url)
            .env("LLAMA_BASE_URL", &endpoint)
            .env("LLAMA_API_KEY", "router-fixture")
            .args([
                "--provider",
                "llama.cpp",
                "--no-session",
                "--no-approve",
                "--no-tools",
                "--no-extensions",
                "--no-mcp",
                "--print",
                "--model-timeout-secs",
                "5",
            ])
            .args(extra)
            .arg("Say hello")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "Fixture answer"
        );
    };
    prompt(&[]);
    prompt(&[
        "--offline",
        "--model",
        "fixture-chat",
        "--max-output-tokens",
        "123",
        "--thinking",
        "medium",
    ]);
    prompt(&[
        "--offline",
        "--model",
        "fixture-chat",
        "--context-window",
        "4096",
        "--thinking",
        "off",
    ]);
    prompt(&["--offline", "--model", "zz-other", "--thinking", "medium"]);
    let outputs = server.join().unwrap();
    assert!((1..1024).contains(&outputs[0]), "{outputs:?}");
    assert_eq!(outputs[1..3], [123, 1024]);

    let mut rpc = llama_fixture_command(env!("CARGO_BIN_EXE_pi"), home.path())
        .env("HTTP_PROXY", &proxy_url)
        .env("LLAMA_BASE_URL", &endpoint)
        .env("LLAMA_API_KEY", "router-fixture")
        .args([
            "--provider",
            "llama.cpp",
            "--model",
            "fixture-chat",
            "--offline",
            "--no-session",
            "--no-extensions",
            "--no-mcp",
            "--mode",
            "rpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = rpc.stdin.take().unwrap();
    for request in [
        json!({"type":"get_available_thinking_levels", "id":"capable"}),
        json!({"type":"set_thinking_level", "level":"high"}),
        json!({"type":"get_state", "id":"clamped"}),
        json!({"type":"set_model", "provider":"llama.cpp", "modelId":"zz-other", "id":"switch"}),
        json!({"type":"get_available_thinking_levels", "id":"plain"}),
        json!({"type":"get_state", "id":"off"}),
        json!({"type":"shutdown"}),
    ] {
        writeln!(stdin, "{request}").unwrap();
    }
    drop(stdin);
    let output = rpc.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let responses: Vec<serde_json::Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let response = |id: &str| {
        let result = responses
            .iter()
            .find(|event| event["id"] == id)
            .unwrap_or_else(|| panic!("missing {id}: {responses:?}"));
        assert_eq!(result["success"], true, "{result}");
        &result["data"]
    };
    assert_eq!(response("capable")["levels"], json!(["off", "medium"]));
    assert_eq!(response("clamped")["thinkingLevel"], "medium");
    assert_eq!(response("switch")["reasoning"], false);
    assert_eq!(response("plain")["levels"], json!(["off"]));
    assert_eq!(response("off")["thinkingLevel"], "off");
    assert_llama_proxy_unused(&proxy);
}

#[test]
fn llama_proxy_still_receives_https_router_and_explicit_chat_routes() {
    use serde_json::json;
    use std::io::{BufRead, Write};
    use std::time::{Duration, Instant};

    for (scheme, explicit) in [("https", false), ("http", true)] {
        let home = tempfile::tempdir().unwrap();
        let (proxy, proxy_url) = llama_fixture_proxy();
        let (origin, _) = llama_fixture_proxy();
        let address = origin.local_addr().unwrap();
        let endpoint = format!("{scheme}://{address}/gateway");
        let mut command = llama_fixture_command(env!("CARGO_BIN_EXE_pi"), home.path());
        command
            .env("HTTP_PROXY", &proxy_url)
            .env("LLAMA_BASE_URL", &endpoint)
            .args([
                "--provider",
                "llama.cpp",
                "--no-approve",
                "--no-extensions",
                "--no-mcp",
            ]);
        if explicit {
            std::fs::write(
                home.path().join("models.json"),
                json!({"providers":{"llama.cpp":{
                    "api":"openai-completions",
                    "apiKey":"explicit-fixture",
                    "baseUrl":format!("{endpoint}/v1"),
                    "models":[{"id":"explicit-model"}]
                }}})
                .to_string(),
            )
            .unwrap();
            command.args([
                "--offline",
                "--no-tools",
                "--no-session",
                "--model",
                "explicit-model",
                "--model-timeout-secs",
                "2",
                "--print",
                "Say hello",
            ]);
        } else {
            command.arg("--list-models");
        }

        let proxy = std::thread::spawn(move || {
            let mut socket = accept_llama_request(
                &proxy,
                Instant::now() + Duration::from_secs(5),
                "proxy CONNECT",
            );
            let mut line = String::new();
            socket.read_line(&mut line).unwrap();
            assert_eq!(line, format!("CONNECT {address} HTTP/1.1\r\n"));
            socket
                .get_mut()
                .write_all(
                    b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .unwrap();
        });
        let output = command.output().unwrap();
        proxy.join().unwrap();
        assert_llama_proxy_unused(&origin);
        if explicit {
            assert!(!output.status.success(), "{output:?}");
        } else {
            assert!(output.status.success(), "{output:?}");
        }
    }
}

#[test]
fn llama_worker_refreshes_context_on_idle_model_switch() {
    check_llama_worker_switch(LlamaWorkerSwitch::Idle);
}

#[test]
fn llama_worker_refreshes_a_known_model_that_finishes_sleeping() {
    check_llama_worker_switch(LlamaWorkerSwitch::KnownLoaded);
}

#[test]
fn llama_worker_refreshes_context_on_live_model_switch() {
    check_llama_worker_switch(LlamaWorkerSwitch::Live);
}

#[test]
fn llama_worker_preserves_explicit_thinking_off_on_live_model_switch() {
    check_llama_worker_switch(LlamaWorkerSwitch::LiveOff);
}

#[test]
fn offline_llama_worker_fits_output_using_explicit_context_on_switch() {
    check_llama_worker_switch(LlamaWorkerSwitch::Offline);
}

#[test]
fn delayed_live_llama_discovery_keeps_the_newer_idle_cache() {
    check_llama_worker_switch(LlamaWorkerSwitch::DelayedLive);
}

#[test]
fn llama_worker_filters_images_after_switching_to_a_text_only_router_model() {
    check_llama_worker_switch(LlamaWorkerSwitch::Images);
}

enum LlamaWorkerSwitch {
    Idle,
    KnownLoaded,
    Live,
    LiveOff,
    Offline,
    DelayedLive,
    Images,
}

fn check_llama_worker_switch(mode: LlamaWorkerSwitch) {
    use serde_json::{Value, json};
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::process::{Child, Stdio};
    use std::time::{Duration, Instant};

    struct Worker(Child);
    impl Drop for Worker {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let thinking_off = matches!(mode, LlamaWorkerSwitch::LiveOff);
    let cross_provider = matches!(mode, LlamaWorkerSwitch::Live | LlamaWorkerSwitch::LiveOff);
    let known_loaded = matches!(mode, LlamaWorkerSwitch::KnownLoaded);
    let offline = matches!(mode, LlamaWorkerSwitch::Offline);
    let delayed_live = matches!(mode, LlamaWorkerSwitch::DelayedLive);
    let test_images = matches!(mode, LlamaWorkerSwitch::Images);
    // Synthetic 1x1 RGB PNG.
    let image = json!({"mimeType":"image/png","data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNoaGgAAAMEAYFL09IQAAAAAElFTkSuQmCC"});
    let home = tempfile::tempdir().unwrap();
    let session = home.path().join("session.jsonl");
    let system = home.path().join("system.txt");
    std::fs::write(&system, "Reply briefly.").unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let auth = home.path().join("auth.json");
    std::fs::write(
        &auth,
        json!({"llama.cpp":{"type":"api_key","key":"legacy-fixture"}}).to_string(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&auth, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    if cross_provider {
        std::fs::write(
            home.path().join("models.json"),
            json!({"providers":{"fixture-origin":{
                "api":"openai-completions",
                "baseUrl":format!("http://{address}/origin/v1"),
                "apiKey":"origin-fixture",
                "models":[{"id":"initial-model","contextWindow":8192}]
            }}})
            .to_string(),
        )
        .unwrap();
    }
    let mut command = llama_fixture_command(env!("CARGO_BIN_EXE_pi-rs"), home.path());
    command
        .env("NO_PROXY", "127.0.0.1")
        .env("LLAMA_BASE_URL", format!("http://{address}/router/v1"))
        .env("LLAMA_API_KEY", "router-fixture")
        .args([
            "--provider",
            if cross_provider {
                "fixture-origin"
            } else {
                "llama.cpp"
            },
        ])
        .args([
            "--model",
            "initial-model",
            "--terminal-managed-worker",
            "--stdin-control",
            "--trace",
            "--no-tools",
            "--no-extensions",
            "--no-mcp",
            "--no-approve",
            "--model-timeout-secs",
            "10",
        ])
        .arg("--session")
        .arg(&session)
        .arg("--system-prompt")
        .arg(&system)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    if offline {
        command.args(["--offline", "--context-window", "1024"]);
    }
    let mut worker = Worker(command.arg("serve").spawn().unwrap());
    let stdout = worker.0.stdout.take().unwrap();
    let (events, incoming) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let event: Value = serde_json::from_str(&line.unwrap()).unwrap();
            if events.send(event).is_err() {
                break;
            }
        }
    });
    let mut send = |event: Value| {
        let stdin = worker.0.stdin.as_mut().unwrap();
        writeln!(stdin, "{event}").unwrap();
        stdin.flush().unwrap();
    };
    let wait = |description: &str, matches: &dyn Fn(&Value) -> bool| {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let event = incoming
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| panic!("did not receive {description}: {error}"));
            assert_ne!(event["type"], "error", "{event}");
            assert_ne!(event["type"], "input_rejected", "{event}");
            if matches(&event) {
                break event;
            }
        }
    };
    let request = |line, key| {
        read_llama_request(
            &listener,
            Instant::now() + Duration::from_secs(15),
            line,
            key,
        )
    };
    let catalog = |socket, model, window, status| {
        let input = if test_images && model == "initial-model" {
            json!(["text", "image"])
        } else {
            json!(["text"])
        };
        reply_to_llama_request(
            socket,
            "application/json",
            &json!({"data":[{
                "id":model, "context_length":window, "status":{"value":status},
                "architecture":{"input_modalities":input}
            }]})
            .to_string(),
        );
    };
    let request_props = |model| {
        let line = format!("GET /router/props?model={model}&autoload=false HTTP/1.1");
        read_llama_request(
            &listener,
            Instant::now() + Duration::from_secs(15),
            &line,
            "router-fixture",
        )
        .0
    };
    let reply_props = |socket, template| {
        reply_to_llama_request(
            socket,
            "application/json",
            &json!({"chat_template":template}).to_string(),
        );
    };
    let complete = |socket| {
        reply_to_llama_request(socket, "text/event-stream", LLAMA_FIXTURE_COMPLETION);
    };

    if !cross_provider && !offline {
        let (socket, _) = request("GET /router/models HTTP/1.1", "router-fixture");
        if known_loaded {
            catalog(socket, "initial-model", 1024, "sleeping");
            reply_props(request_props("initial-model"), "plain");
        } else {
            catalog(socket, "initial-model", 8192, "loaded");
            reply_props(request_props("initial-model"), "plain");
        }
    }
    wait("worker readiness", &|event| {
        event["type"] == "backend_ready"
    });

    let cache = home.path().join("llama-classifier-models.json");
    let sleeping = known_loaded.then(|| std::fs::read(&cache).unwrap());
    if test_images {
        send(json!({"type":"prompt","content":"Vision prompt","images":[image.clone()]}));
        let (socket, body) = request(
            "POST /router/v1/chat/completions HTTP/1.1",
            "router-fixture",
        );
        assert_eq!(body["model"], "initial-model");
        assert!(
            body.to_string().contains("data:image/png;base64,"),
            "{body}"
        );
        complete(socket);
        let event = wait("settled vision run", &|event| {
            event["type"] == "agent_settled"
        });
        assert_eq!(event["success"], true, "{event}");
    }

    let delayed = if cross_provider || delayed_live {
        send(json!({"type":"prompt","content":"First message"}));
        let (initial, body) = if cross_provider {
            request(
                "POST /origin/v1/chat/completions HTTP/1.1",
                "origin-fixture",
            )
        } else {
            request(
                "POST /router/v1/chat/completions HTTP/1.1",
                "router-fixture",
            )
        };
        assert_eq!(body["model"], "initial-model");
        assert_eq!(body["max_tokens"], 2048);

        let selection = uuid::Uuid::new_v4();
        let target = if delayed_live {
            "obsolete-model"
        } else {
            "router-small"
        };
        let thinking = if thinking_off { "off" } else { "high" };
        send(json!({
            "type":"select_live_model", "id":selection, "provider":"llama.cpp",
            "model":target, "thinking":thinking, "reported_reasoning":false, "reported_thinking":false
        }));
        let (discovery, _) = request("GET /router/models HTTP/1.1", "router-fixture");
        if delayed_live {
            catalog(discovery, "obsolete-model", 4096, "loaded");
            let pending_props = request_props("obsolete-model");
            complete(initial);
            let event = wait("settled original run", &|event| {
                assert_ne!(event["id"], json!(selection), "{event}");
                event["type"] == "agent_settled"
            });
            assert_eq!(event["success"], true, "{event}");
            Some((selection, pending_props))
        } else {
            send(json!({"type":"set_auto_retry","enabled":false,"id":"while-discovering"}));
            let event = wait("control response during model discovery", &|event| {
                assert_ne!(event["id"], json!(selection), "{event}");
                event["id"] == "while-discovering"
            });
            assert_eq!(event["success"], true, "{event}");
            catalog(discovery, "router-small", 1024, "loaded");
            reply_props(request_props("router-small"), "enable_thinking");
            let event = wait("live model selection", &|event| {
                event["id"] == json!(selection)
            });
            assert_eq!(event["success"], true, "{event}");
            let effective = if thinking_off { "off" } else { "medium" };
            assert_eq!(event["data"]["thinking"], effective, "{event}");

            send(json!({"type":"followup","content":"Follow-up on the new model"}));
            wait("queued follow-up", &|event| {
                event["type"] == "queue_update"
                    && event["followUp"] == json!(["Follow-up on the new model"])
            });
            complete(initial);
            None
        }
    } else {
        None
    };
    let target = if known_loaded {
        "initial-model"
    } else {
        "router-small"
    };
    if !cross_provider {
        send(json!({
            "type":"configure", "model":target, "thinking":"medium",
            "reported_reasoning":false, "session":session,
        }));
        let mut prompt = json!({"type":"prompt","content":"First message on the new model"});
        if test_images {
            prompt["images"] = json!([image]);
        }
        send(prompt);
        if !offline {
            let (discovery, _) = request("GET /router/models HTTP/1.1", "router-fixture");
            let window = if test_images { 8192 } else { 1024 };
            catalog(discovery, target, window, "loaded");
            reply_props(request_props(target), "enable_thinking");
        }
    }

    let (socket, body) = request(
        "POST /router/v1/chat/completions HTTP/1.1",
        "router-fixture",
    );
    assert_eq!(body["model"], target);
    assert!(body.get("reasoning_effort").is_none(), "{body}");
    if offline {
        assert!(body.get("chat_template_kwargs").is_none(), "{body}");
    } else {
        assert_eq!(
            body["chat_template_kwargs"],
            json!({"enable_thinking":!thinking_off,"preserve_thinking":true})
        );
    }
    if test_images {
        let messages = body["messages"].as_array().unwrap();
        let user = messages
            .iter()
            .rev()
            .find(|message| message["role"] == "user")
            .unwrap();
        assert_eq!(
            user["content"],
            "First message on the new model\n\n(image omitted: model does not support images)"
        );
        assert!(
            !body.to_string().contains("data:image/png;base64,"),
            "{body}"
        );
    }
    let output = body["max_tokens"].as_u64().unwrap();
    if test_images {
        assert_eq!(output, 2048);
    } else {
        assert!(
            (1..1024).contains(&output),
            "incorrect output allowance {output}"
        );
    }
    if let Some(sleeping) = &sleeping {
        assert_eq!(&std::fs::read(&cache).unwrap(), sleeping);
    }
    if let Some((selection, pending_props)) = delayed {
        // The idle refresh has published and the newer run is now in flight.
        let newest: Value = serde_json::from_slice(&std::fs::read(&cache).unwrap()).unwrap();
        assert_eq!(newest["models"][0]["id"], "router-small");
        assert_eq!(newest["models"][0]["context_window"], 1024);
        assert_eq!(newest["models"][0]["template_reasoning"], true);

        reply_props(pending_props, "plain");
        let event = wait("stale selection rejected", &|event| {
            event["id"] == json!(selection)
        });
        assert_eq!(event["success"], false, "{event}");
        assert_eq!(event["retryWhenIdle"], true, "{event}");
        let after_stale: Value = serde_json::from_slice(&std::fs::read(&cache).unwrap()).unwrap();
        assert_eq!(after_stale, newest, "stale discovery overwrote the cache");
    }
    complete(socket);
    let event = wait("settled worker run", &|event| {
        event["type"] == "agent_settled"
    });
    assert_eq!(event["success"], true, "{event}");

    if let Some(sleeping) = sleeping {
        // The first read-only probe found a thinking template. Sleep and
        // request failures retain it. A plain template clears the observation.
        for (state, template, thinking, expected) in [
            (
                Some("sleeping"),
                None,
                "medium",
                Some(json!({"enable_thinking":true,"preserve_thinking":true})),
            ),
            (
                None,
                None,
                "off",
                Some(json!({"enable_thinking":false,"preserve_thinking":true})),
            ),
            (
                Some("loaded"),
                None,
                "medium",
                Some(json!({"enable_thinking":true,"preserve_thinking":true})),
            ),
            (Some("loaded"), Some("plain"), "medium", None),
            (None, None, "medium", None),
            (Some("loaded"), None, "medium", None),
        ] {
            send(json!({
                "type":"configure", "model":target, "thinking":thinking, "session":session,
            }));
            send(json!({"type":"prompt","content":"Check the current template"}));
            let (mut discovery, _) = request("GET /router/models HTTP/1.1", "router-fixture");
            let unavailable = b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            if let Some(state) = state {
                catalog(discovery, target, 1024, state);
                let mut props = request_props(target);
                if let Some(template) = template {
                    reply_props(props, template);
                } else {
                    props.get_mut().write_all(unavailable).unwrap();
                }
            } else {
                discovery.get_mut().write_all(unavailable).unwrap();
            }

            let (socket, body) = request(
                "POST /router/v1/chat/completions HTTP/1.1",
                "router-fixture",
            );
            assert_eq!(body["model"], target);
            assert_eq!(
                body.get("chat_template_kwargs"),
                expected.as_ref(),
                "{body}"
            );
            assert!(body.get("reasoning_effort").is_none(), "{body}");
            complete(socket);
            let event = wait("settled template refresh run", &|event| {
                event["type"] == "agent_settled"
            });
            assert_eq!(event["success"], true, "{event}");
            assert_eq!(std::fs::read(&cache).unwrap(), sleeping);
        }
    }
}

#[test]
fn cli_model_resolution_ranks_duplicate_display_names_by_canonical_id() {
    use serde_json::{Value, json};
    use std::{io::Write, process::Stdio};

    let home = tempfile::tempdir().unwrap();
    let profiles = json!({"providers":{
        "fixture-relay":{
            "api":"openai-completions", "baseUrl":"https://example.invalid/v1",
            "apiKey":"fixture",
            "models":[
                {"id":"draft", "name":"Shared Orchard", "rank":3},
                {"id":"preset", "name":"Shared Orchard", "rank":-1},
                {"id":"legacy-a", "name":"Legacy Favorite"},
                {"id":"legacy-z", "name":"Legacy Favorite Extra"}
            ]
        },
        "fixture-other":{
            "api":"openai-completions", "baseUrl":"https://other.invalid/v1",
            "models":[{"id":"preset", "name":"Shared Orchard", "rank":-50}]
        }
    }});
    std::fs::write(home.path().join("models.json"), profiles.to_string()).unwrap();

    for (query, extra, expected) in [
        ("fixture-relay/Orch", &[][..], "preset"),
        (
            "Shared Orchard",
            &["--provider", "fixture-relay"][..],
            "preset",
        ),
        ("Orch", &["--provider", "fixture-relay"][..], "preset"),
        ("Orch", &[][..], "preset"),
        ("fixture-relay/draft", &[][..], "draft"),
        ("draft", &["--provider", "fixture-relay"][..], "draft"),
        (
            "Legacy Favorite",
            &["--provider", "fixture-relay"][..],
            "legacy-a",
        ),
    ] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env("PI_RS_HOME", home.path())
            .env_remove("PI_RS_MODEL_TOKEN")
            .args([
                "--offline",
                "--no-session",
                "--no-mcp",
                "--no-extensions",
                "--mode",
                "rpc",
            ])
            .args(["--model", query])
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
            .write_all(b"{\"type\":\"get_state\",\"id\":\"state\"}\n")
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{query}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let state = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|event| event["id"] == "state")
            .unwrap();
        assert_eq!(
            state["data"]["model"]["provider"], "fixture-relay",
            "{query}"
        );
        assert_eq!(state["data"]["model"]["id"], expected, "{query}");
    }
}

#[test]
fn model_listing_orders_by_rank_and_searches_labels() {
    use serde_json::{Value, json};

    let home = tempfile::tempdir().unwrap();
    let profile = json!({
        "providers": {"fixture-relay": {
            "baseUrl": "https://example.invalid/v1",
            "api": "openai-completions",
            "models": [
                {"id":"late-a", "rank":3},
                {"id":"zero-b"},
                {"id":"zero-a", "rank":-0.0},
                {"id":"fast-z", "name":"Custom display name", "rank":1, "label":"Origami"},
            ],
            "modelOverrides": {"fast-z": {"rank":-1.5, "label":"Quetzal"}}
        }}
    });
    std::fs::write(home.path().join("models.json"), profile.to_string()).unwrap();
    let list = |extra: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env("PI_RS_HOME", home.path())
            .args([
                "--offline",
                "--no-approve",
                "--no-mcp",
                "--no-extensions",
                "--provider",
                "fixture-relay",
            ])
            .args(extra)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(!String::from_utf8_lossy(&output.stderr).contains("models.json error"));
        String::from_utf8(output.stdout).unwrap()
    };

    let text = list(&["--list-models"]);
    let names = text
        .lines()
        .skip(1)
        .map(|line| line.split_whitespace().nth(1).unwrap());
    assert!(names.eq(["fast-z", "zero-a", "zero-b", "late-a"]), "{text}");
    let text = list(&["--list-models=fixture Quetzal"]);
    assert!(text.contains("fast-z"), "{text}");
    assert!(!text.contains("Quetzal"), "{text}");
    for query in ["--list-models=Origami", "--list-models=Custom display"] {
        assert!(list(&[query]).starts_with("No models matching"), "{query}");
    }
    let text = list(&["--mode", "json", "--list-models"]);
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows[0]["model"], "fast-z");
    assert_eq!(rows[0]["rank"], -1.5);
    assert_eq!(rows[0]["label"], "Quetzal");
    assert!(rows[2].get("rank").is_none());
    assert!(rows[2].get("label").is_none());
}

#[test]
fn json_model_listing_exposes_nix_chat_catalog_delta_offline() {
    let home = tempfile::tempdir().unwrap();
    let list = |provider| {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env("PI_RS_HOME", home.path())
            .env("OPENROUTER_API_KEY", "fixture")
            .env("AWS_BEARER_TOKEN_BEDROCK", "fixture")
            .args([
                "--offline",
                "--no-approve",
                "--no-extensions",
                "--no-mcp",
                "--provider",
                provider,
                "--mode",
                "json",
                "--list-models",
            ])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .map(|row| (row["model"].as_str().unwrap().to_owned(), row))
            .collect::<std::collections::BTreeMap<_, _>>()
    };

    let openrouter = list("openrouter");
    let glm = &openrouter["~z-ai/glm-latest"];
    assert_eq!(glm["maxTokens"], 943_718);
    assert_eq!(glm["images"], true);
    assert_eq!(glm["cost"]["input"], 0.7);
    assert_eq!(glm["inputLimits"]["images"]["resize"]["maxWidth"], 2000);
    assert_eq!(
        openrouter["~z-ai/glm-flash-latest:tee"]["maxTokens"],
        943_718
    );
    assert_eq!(
        openrouter["openai/gpt-5.6-sol"]["cost"]["tiers"][0]["output"],
        45.0
    );
    assert!(!openrouter.contains_key("recursive/flint-v1.0:free"));
    assert!(!openrouter.contains_key("~perplexity/pplx-decider-latest:free"));
    assert!(openrouter.contains_key("openrouter/fusion"));

    let bedrock = list("amazon-bedrock");
    assert_eq!(
        bedrock["global.amazon.ergo-1.0"]["contextWindow"],
        1_048_576
    );
    assert_eq!(bedrock["us.amazon.ergo-1.0"]["cost"]["input"], 1.1);
}

#[test]
fn json_model_listing_exposes_radius_cost_and_image_limits_offline() {
    let home = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .env("RADIUS_API_KEY", "fixture")
        .env_remove("PI_RADIUS_GATEWAY")
        .args([
            "--offline",
            "--no-approve",
            "--no-extensions",
            "--no-mcp",
            "--provider",
            "radius",
            "--mode",
            "json",
            "--list-models",
            "balanced",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let row = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|row| row["model"] == "balanced" && row["provider"] == "radius")
        .expect("Radius balanced catalog entry");
    assert_eq!(row["cost"]["cacheRead"], 0.3);
    assert_eq!(row["inputLimits"]["images"]["resize"]["maxWidth"], 2000);
}

#[test]
fn deferred_builtin_errors_precede_model_selection() {
    let output = run(&[
        "--offline",
        "--no-approve",
        "--provider",
        "unknown-provider-fixture",
        "--model",
    ]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(output.stderr, b"Error: Unknown option: --model\n");
}

#[test]
fn model_listing_surfaces_resource_discovery_errors_during_option_validation() {
    let output = run(&[
        "--offline",
        "--no-approve",
        "--list-models",
        "--skill",
        "missing-fixture-*.md",
        "--extra-fixture",
    ]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stderr).contains("missing-fixture-*.md"));
}

#[test]
fn bare_at_is_an_attachment_even_after_a_prompt() {
    for args in [
        &["--print", "--offline", "--no-session", "@"][..],
        &["--print", "--offline", "--no-session", "prompt", "--", "@"][..],
    ] {
        let output = run(args);
        assert!(!output.status.success(), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("expected a regular file"),
            "{args:?}: {output:?}"
        );
    }
}

#[test]
fn rpc_rejects_file_arguments_before_startup() {
    for args in [
        &["--mode", "rpc", "@missing.txt"][..],
        &["--mode", "rpc", "--", "@"][..],
        &[
            "--mode",
            "rpc",
            "--provider",
            "unknown-fixture",
            "@missing.txt",
        ][..],
    ] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        assert_eq!(
            output.stderr, b"Error: @file arguments are not supported in RPC mode\n",
            "{args:?}"
        );
    }
}

#[test]
fn rpc_file_arguments_are_checked_before_root_help() {
    for args in [
        &["--help", "--mode", "rpc", "@missing.txt"][..],
        &["--mode", "rpc", "-h", "--", "@"][..],
        &["--mode", "text", "--mode", "rpc", "--help", "@missing.txt"][..],
        &["--help", "--mode=rpc", "--list-models", "@missing.txt"][..],
    ] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        assert_eq!(
            output.stderr, b"Error: @file arguments are not supported in RPC mode\n",
            "{args:?}"
        );
    }

    let version = run(&["--version"]);
    let output = run(&["--mode", "rpc", "@missing.txt", "--help", "--version"]);
    assert!(output.status.success());
    assert_eq!(output.stdout, version.stdout);
    assert_eq!(output.stderr, version.stderr);

    for args in [
        &["--mode", "rpc", "--mode", "text", "--help", "@missing.txt"][..],
        &["--mode", "rpc", "--name", "@session-name", "--help"][..],
    ] {
        let output = run(args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("Usage"));
    }
}

#[test]
fn export_runs_before_help_but_version_runs_before_export() {
    let export = run(&["--export", "missing-session.jsonl", "--help"]);
    assert!(!export.status.success(), "{export:?}");
    assert!(export.stdout.is_empty());
    let version = run(&["--version"]);
    let output = run(&["--export", "missing-session.jsonl", "--help", "--version"]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, version.stdout);
}

#[test]
fn export_reports_all_usage_on_the_selected_branch() {
    use serde_json::json;
    let home = tempfile::tempdir().unwrap();
    let input = home.path().join("session.jsonl");
    let usage = |input, output, total| {
        json!({"input":input,"output":output,"cacheRead":3,"cacheWrite":4,
            "cost":{"input":0.01,"output":0.01,"total":total}})
    };
    let entries = [
        json!({"type":"session","version":3}),
        json!({"type":"message","id":"u","parentId":null,"message":{"role":"user","content":"Start"}}),
        json!({"type":"usage","id":"other","parentId":"u","usage":usage(999, 999, 42.0)}),
        json!({"type":"message","id":"a","parentId":"u","message":{"role":"assistant",
            "stopReason":"toolUse","content":[{"type":"toolCall","id":"call","name":"read","arguments":{}}],
            "usage":usage(100, 10, 0.1)}}),
        json!({"type":"message","id":"t","parentId":"a","message":{"role":"toolResult",
            "toolCallId":"call","content":[{"type":"text","text":"Tool output"}],
            "isError":false,"usage":usage(30, 3, 0.01)}}),
        json!({"type":"usage","id":"warm","parentId":"t",
            "usage":{"input":200,"output":1,"cacheRead":3,"cacheWrite":4,"cost":{"input":0.01,"output":0.01}}}),
        json!({"type":"compaction","id":"c","parentId":"warm","firstKeptEntryId":"t",
            "summary":"Compaction","tokensBefore":2000,"usage":usage(400, 40, 0.05)}),
        json!({"type":"branch_summary","id":"b","parentId":"c","fromId":"other",
            "summary":"Branch summary","usage":usage(50, 5, 0.004)}),
    ];
    let contents = entries.map(|entry| entry.to_string()).join("\n") + "\n";
    std::fs::write(&input, &contents).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .arg("--export")
        .arg(&input)
        .arg("report.html")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let html = std::fs::read_to_string(home.path().join("report.html")).unwrap();
    assert!(
        html.contains("Input: 780 · Output: 59 · Cache read: 15 · Cache write: 20 · Cost: $0.184"),
        "{html}"
    );
    assert_eq!(std::fs::read_to_string(input).unwrap(), contents);
}

#[test]
fn export_with_help_preserves_explicit_output_even_when_it_names_a_subcommand() {
    let home = tempfile::tempdir().unwrap();
    let input = home.path().join("session.jsonl");
    let mut session = pi_rs::Session::with_store(pi_rs::MemoryStore::default()).unwrap();
    session
        .append_user_with_images("export marker".into(), Vec::new(), None)
        .unwrap();
    session.export_jsonl(&input).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .args(["--mode", "rpc", "@missing.txt", "--help", "--export"])
        .arg(&input)
        .arg("rpc-report.html")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(
        std::fs::read_to_string(home.path().join("rpc-report.html"))
            .unwrap()
            .contains("export marker")
    );
    for destination in ["report.html", "run"] {
        for order in 0..3 {
            let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
            command
                .current_dir(home.path())
                .env("PI_RS_HOME", home.path())
                .arg("--export")
                .arg(&input);
            match order {
                0 => {
                    command.args([destination, "--help"]);
                }
                1 => {
                    command.args(["--help", destination]);
                }
                _ => {
                    command.args(["--help", "--mode", "json", destination]);
                }
            }
            let output = command.output().unwrap();
            assert!(output.status.success(), "{destination} {order}: {output:?}");
            let document = std::fs::read_to_string(home.path().join(destination))
                .unwrap_or_else(|error| panic!("{destination} {order}: {error}; {output:?}"));
            assert!(document.contains("export marker"));
            std::fs::remove_file(home.path().join(destination)).unwrap();
        }
    }
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .arg("--export")
        .arg(&input)
        .args(["--help", "--", "--version"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(
        std::fs::read_to_string(home.path().join("--version"))
            .unwrap()
            .contains("export marker")
    );
    let invalid = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .arg("--export")
        .arg(&input)
        .args(["--max-requests", "bad", "--help", "--", "--out"])
        .output()
        .unwrap();
    assert!(!invalid.status.success());
    assert!(!home.path().join("--out").exists());
    let trusted = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .args(["--trust", "--export"])
        .arg(&input)
        .args(["--no-trust", "--help", "--", "--trusted-output"])
        .output()
        .unwrap();
    assert!(trusted.status.success(), "{trusted:?}");
    assert!(
        std::fs::read_to_string(home.path().join("--trusted-output"))
            .unwrap()
            .contains("export marker")
    );
    let ordinary = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .args(["--trust", "--export"])
        .arg(&input)
        .args(["--no-trust", "--help", "ordinary.html"])
        .output()
        .unwrap();
    assert!(ordinary.status.success(), "{ordinary:?}");
    assert!(
        std::fs::read_to_string(home.path().join("ordinary.html"))
            .unwrap()
            .contains("export marker")
    );
    for before_export in [false, true] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(home.path())
            .env("PI_RS_HOME", home.path());
        if before_export {
            command.arg("prompt.html");
        }
        command.arg("--export").arg(&input).arg("--help");
        if !before_export {
            command.args(["--print", "prompt.html"]);
        }
        let output = command.output().unwrap();
        assert!(output.status.success(), "{before_export}: {output:?}");
        assert!(
            std::fs::read_to_string(home.path().join("prompt.html"))
                .unwrap()
                .contains("export marker")
        );
        std::fs::remove_file(home.path().join("prompt.html")).unwrap();
    }
    let first = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .arg("first.html")
        .arg("--export")
        .arg(&input)
        .args(["second.html", "--help"])
        .output()
        .unwrap();
    assert!(first.status.success(), "{first:?}");
    assert!(home.path().join("first.html").exists());
    assert!(!home.path().join("second.html").exists());
    let hyphenated = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .arg("--export")
        .arg(&input)
        .args(["--help", "--print", "---output"])
        .output()
        .unwrap();
    assert!(hyphenated.status.success(), "{hyphenated:?}");
    assert!(
        std::fs::read_to_string(home.path().join("---output"))
            .unwrap()
            .contains("export marker")
    );
    std::fs::write(home.path().join("attachment"), "keep").unwrap();
    let attachment = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .arg("--export")
        .arg(&input)
        .args(["@attachment", "--help", "attachment-output.html"])
        .output()
        .unwrap();
    assert!(attachment.status.success(), "{attachment:?}");
    assert!(
        std::fs::read_to_string(home.path().join("attachment-output.html"))
            .unwrap()
            .contains("export marker")
    );
    assert_eq!(
        std::fs::read_to_string(home.path().join("attachment")).unwrap(),
        "keep"
    );
    for args in [
        &["--help", "@attachment", "later.html"][..],
        &["@attachment", "@attachment", "--help", "later.html"][..],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env("PI_RS_HOME", home.path())
            .arg("--export")
            .arg(&input)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert!(
            std::fs::read_to_string(home.path().join("later.html"))
                .unwrap()
                .contains("export marker")
        );
        assert_eq!(
            std::fs::read_to_string(home.path().join("attachment")).unwrap(),
            "keep"
        );
        std::fs::remove_file(home.path().join("later.html")).unwrap();
    }
}

#[cfg(unix)]
#[test]
fn attached_non_utf8_export_input_is_not_mistaken_for_help() {
    use std::os::unix::ffi::OsStringExt;
    let home = tempfile::tempdir().unwrap();
    let name = std::ffi::OsString::from_vec(b"session-\xff.jsonl".to_vec());
    let input = home.path().join(name);
    let mut argument = std::ffi::OsString::from("--export=");
    argument.push(&input);
    let plain = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .arg(&argument)
        .arg("--help")
        .output()
        .unwrap();
    assert!(!plain.status.success(), "{plain:?}");
    assert!(plain.stdout.is_empty());
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(home.path())
        .env("PI_RS_HOME", home.path())
        .arg(argument)
        .args(["--help", "--", "--out"])
        .output()
        .unwrap();
    assert!(!output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty());
    assert!(!output.stderr.is_empty());
    assert!(!home.path().join("--out").exists());
}

#[test]
fn name_consumes_a_following_help_token_before_version() {
    let version = run(&["--version"]);
    let output = run(&["--name", "--help", "--version"]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, version.stdout);
    assert!(output.stderr.is_empty());
}

#[test]
fn pi_value_options_consume_metadata_and_delimiters() {
    let help = run(&["--provider", "--version", "--help"]);
    assert!(help.status.success(), "{help:?}");
    assert!(String::from_utf8_lossy(&help.stdout).contains("Usage:"));
    let version = run(&["--version"]);
    let output = run(&["--help", "--thinking", "--", "--version"]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, version.stdout);
    assert!(String::from_utf8_lossy(&output.stderr).contains("Invalid thinking level \"--\""));
}

#[cfg(unix)]
#[test]
fn extension_help_survives_clustered_help_and_help_as_a_value() {
    use std::os::unix::fs::PermissionsExt;
    let home = tempfile::tempdir().unwrap();
    let extension = home.path().join("fixture.sh");
    std::fs::write(&extension, r##"#!/bin/sh
cat >/dev/null
printf '%s\n' '{"version":1,"response":{"Ok":{"id":"metadata-fixture","dependencies":[],"commands":[],"tools":[],"flags":[{"name":"fixture-switch","default":false}]}}}'
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    for args in [&["-ph"][..], &["--name", "--help", "--help"][..]] {
        let output = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env("PI_RS_HOME", home.path())
            .args(["--no-trust", "--extension"])
            .arg(&extension)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("--fixture-switch"),
            "{args:?}: {output:?}"
        );
    }
}

#[test]
fn thinking_warning_precedes_metadata_but_does_not_prevent_it() {
    for metadata in ["--help", "--version"] {
        let output = run(&[metadata, "--thinking", "not-a-level"]);
        assert!(output.status.success(), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("Invalid thinking level"));
        assert!(!output.stdout.is_empty());
    }
}

#[test]
fn option_values_and_native_subcommands_keep_their_ownership() {
    let value = run(&["--thinking", "--help", "--version"]);
    assert!(value.status.success(), "{value:?}");
    assert!(String::from_utf8_lossy(&value.stderr).contains("Invalid thinking level"));
    let version = run(&["--version"]);
    assert_eq!(value.stdout, version.stdout);

    let native_help = run(&["mcp", "--help"]);
    assert!(native_help.status.success(), "{native_help:?}");
    assert!(String::from_utf8_lossy(&native_help.stdout).contains("Usage:"));
    assert_ne!(native_help.stdout, version.stdout);
}

fn write_export_session(path: &std::path::Path, marker: &str) {
    let mut session = pi_rs::Session::with_store(pi_rs::MemoryStore::default()).unwrap();
    session
        .append_user_with_images(marker.into(), Vec::new(), None)
        .unwrap();
    session.export_jsonl(path).unwrap();
}

#[test]
fn repeated_exports_select_last_input_and_first_message_without_touching_inputs() {
    for help in [false, true] {
        for output_position in 0..4 {
            let dir = tempfile::tempdir().unwrap();
            let a = dir.path().join("a.jsonl");
            let b = dir.path().join("b.jsonl");
            write_export_session(&a, "first marker");
            write_export_session(&b, "second marker");
            let a_before = std::fs::read(&a).unwrap();
            let b_before = std::fs::read(&b).unwrap();
            let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
            command
                .current_dir(dir.path())
                .env("PI_RS_HOME", dir.path());
            if output_position == 1 {
                command.arg("result.html");
            }
            command.arg("--export").arg(&a);
            if output_position == 2 {
                command.arg("result.html");
            }
            if help {
                command.arg("--help");
            }
            command.arg("--export").arg(&b);
            if output_position == 3 {
                command.arg("result.html");
            }
            let result = command.output().unwrap();
            assert!(
                result.status.success(),
                "help={help} position={output_position}: {result:?}"
            );
            let dest = if output_position == 0 {
                dir.path().join("pi-session-b.html")
            } else {
                dir.path().join("result.html")
            };
            let html = std::fs::read_to_string(dest).unwrap();
            assert!(html.contains("second marker") && !html.contains("first marker"));
            assert_eq!(std::fs::read(&a).unwrap(), a_before);
            assert_eq!(std::fs::read(&b).unwrap(), b_before);
        }
    }
}

#[test]
fn export_validation_precedence_and_delimiter_preserve_files() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.jsonl");
    let b = dir.path().join("b.jsonl");
    write_export_session(&a, "A");
    write_export_session(&b, "B");
    let before_a = std::fs::read(&a).unwrap();
    let before = std::fs::read(&b).unwrap();
    for extra in [&["--max-requests", "bad"][..], &["--mode", "bad"][..]] {
        for help in [false, true] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi"));
            cmd.current_dir(dir.path())
                .env("PI_RS_HOME", dir.path())
                .arg("--export")
                .arg(&a)
                .arg("--export")
                .arg(&b)
                .args(extra);
            if help {
                cmd.arg("--help");
            }
            let result = cmd.args(["--", "--output"]).output().unwrap();
            assert!(!result.status.success(), "{result:?}");
            assert!(!dir.path().join("--output").exists());
            assert_eq!(std::fs::read(&b).unwrap(), before);
            assert_eq!(std::fs::read(&a).unwrap(), before_a);
        }
    }
    let result = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(dir.path())
        .env("PI_RS_HOME", dir.path())
        .arg("--export")
        .arg(&a)
        .arg("--export")
        .arg(&b)
        .args(["--help", "--version"])
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    assert!(!dir.path().join("pi-session-b.html").exists());
    assert_eq!(std::fs::read(&a).unwrap(), before_a);
    assert_eq!(std::fs::read(&b).unwrap(), before);
    for destination in ["--output", "-"] {
        let result = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(dir.path())
            .env("PI_RS_HOME", dir.path())
            .arg("--export")
            .arg(&a)
            .arg("--export")
            .arg(&b)
            .args(["--help", "@attachment", "--", destination, "ignored"])
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
        assert!(
            std::fs::read_to_string(dir.path().join(destination))
                .unwrap()
                .contains('B')
        );
    }
    assert!(!dir.path().join("ignored").exists());
    assert_eq!(std::fs::read(&b).unwrap(), before);
}

#[cfg(unix)]
#[test]
fn repeated_exports_preserve_non_utf8_paths() {
    use std::os::unix::ffi::OsStringExt;
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.jsonl");
    let b = dir
        .path()
        .join(std::ffi::OsString::from_vec(b"input-\xff.jsonl".to_vec()));
    let out = dir
        .path()
        .join(std::ffi::OsString::from_vec(b"output-\xfe.html".to_vec()));
    write_export_session(&a, "old marker");
    let before = std::fs::read(&a).unwrap();
    let mut attached = std::ffi::OsString::from("--export=");
    attached.push(&b);
    let result = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(dir.path())
        .env("PI_RS_HOME", dir.path())
        .arg("--export")
        .arg(&a)
        .arg(attached)
        .arg("--help")
        .arg(&out)
        .output()
        .unwrap();
    assert!(!result.status.success(), "{result:?}");
    assert!(!out.exists());
    assert_eq!(std::fs::read(&a).unwrap(), before);
}

#[test]
fn export_ownership_respects_native_commands_and_option_values() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.jsonl");
    write_export_session(&source, "ownership marker");
    for help in [false, true] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi"));
        cmd.current_dir(dir.path())
            .env("PI_RS_HOME", dir.path())
            .args(["--name", "--version", "--no-tools", "--export"])
            .arg(&source)
            .args(["@attachment", "--print", "---out"]);
        if help {
            cmd.arg("--help");
        }
        let result = cmd.output().unwrap();
        assert!(result.status.success(), "{result:?}");
        assert!(
            std::fs::read_to_string(dir.path().join("---out"))
                .unwrap()
                .contains("ownership marker")
        );
        std::fs::remove_file(dir.path().join("---out")).unwrap();
    }
    let native = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(dir.path())
        .env("PI_RS_HOME", dir.path())
        .args(["mcp", "--help", "--export"])
        .arg(&source)
        .output()
        .unwrap();
    let help = String::from_utf8_lossy(&native.stdout);
    assert!(
        help.contains("Usage: pi mcp") || help.contains("Usage: pi.exe mcp"),
        "{native:?}"
    );
    assert!(!dir.path().join("pi-session-source.html").exists());
}

#[test]
fn export_rejects_output_alias_of_selected_session() {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first.jsonl");
    let last = dir.path().join("last.jsonl");
    write_export_session(&first, "first");
    write_export_session(&last, "last");
    let before = std::fs::read(&last).unwrap();
    let first_before = std::fs::read(&first).unwrap();
    #[cfg(unix)]
    let alias = {
        let alias = dir.path().join("source-link");
        std::os::unix::fs::symlink(&last, &alias).unwrap();
        alias
    };
    #[cfg(unix)]
    let outputs = vec![last.clone(), alias];
    #[cfg(not(unix))]
    let outputs = vec![last.clone()];
    for output in outputs {
        for help in [false, true] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi"));
            cmd.current_dir(dir.path())
                .env("PI_RS_HOME", dir.path())
                .arg("--export")
                .arg(&first)
                .arg("--export")
                .arg(&last);
            if help {
                cmd.arg("--help");
            }
            let result = cmd.arg(&output).output().unwrap();
            assert!(!result.status.success(), "{result:?}");
            assert_eq!(std::fs::read(&last).unwrap(), before);
            assert_eq!(std::fs::read(&first).unwrap(), first_before);
        }
    }
}

#[test]
fn missing_or_empty_last_export_never_falls_back_to_earlier_input() {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first.jsonl");
    write_export_session(&first, "sentinel");
    let before = std::fs::read(&first).unwrap();
    for help in [false, true] {
        for last in [
            &["--export"][..],
            &["--export="][..],
            &["--export", "missing.jsonl"][..],
            &["--model"][..],
            &["--provider"][..],
        ] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi"));
            cmd.current_dir(dir.path())
                .env("PI_RS_HOME", dir.path())
                .arg("--export")
                .arg(&first);
            if help {
                cmd.arg("--help");
            }
            let result = cmd.args(last).output().unwrap();
            assert!(!result.status.success(), "{help} {last:?}: {result:?}");
            assert_eq!(std::fs::read(&first).unwrap(), before);
            assert!(!dir.path().join("pi-session-first.html").exists());
        }
    }
}

#[test]
fn earlier_empty_export_does_not_block_valid_later_input() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("session.jsonl");
    let destination = dir.path().join("output.html");
    write_export_session(&input, "valid session");
    std::fs::write(&destination, "old output").unwrap();
    for help in [false, true] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(dir.path())
            .env("PI_RS_HOME", dir.path())
            .args(["--export", "", "--export"])
            .arg(&input)
            .arg(&destination);
        if help {
            command.arg("--help");
        }
        let output = command.output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(
            std::fs::read_to_string(&destination)
                .unwrap()
                .contains("valid session")
        );
    }
}

#[test]
fn repeated_export_destination_cannot_overwrite_any_earlier_input() {
    for help in [false, true] {
        for destination in [
            "default",
            "explicit",
            "output-symlink",
            "input-symlink",
            "home-alias",
            "hard-link",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let earlier = dir.path().join("pi-session-b.html");
            let selected = dir.path().join("b.jsonl");
            write_export_session(&earlier, "earlier sentinel");
            write_export_session(&selected, "selected sentinel");
            let earlier_before = std::fs::read(&earlier).unwrap();
            let selected_before = std::fs::read(&selected).unwrap();
            let alias = dir.path().join("alias");
            #[cfg(unix)]
            if matches!(destination, "output-symlink" | "input-symlink") {
                std::os::unix::fs::symlink(&earlier, &alias).unwrap();
            }
            #[cfg(unix)]
            if destination == "hard-link" {
                std::fs::hard_link(&earlier, &alias).unwrap();
            }
            #[cfg(not(unix))]
            if matches!(
                destination,
                "output-symlink" | "input-symlink" | "hard-link"
            ) {
                continue;
            }
            let home_alias = std::path::PathBuf::from("~/pi-session-b.html");
            let previous = match destination {
                "input-symlink" => &alias,
                "home-alias" => &home_alias,
                _ => &earlier,
            };
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi"));
            cmd.current_dir(dir.path())
                .env("PI_RS_HOME", dir.path())
                .env("HOME", dir.path())
                .env("USERPROFILE", dir.path())
                .arg("--export")
                .arg(previous)
                .arg("--export")
                .arg(&selected);
            if help {
                cmd.arg("--help");
            }
            match destination {
                "explicit" | "input-symlink" | "home-alias" => {
                    cmd.arg("./pi-session-b.html");
                }
                "output-symlink" | "hard-link" => {
                    cmd.arg(&alias);
                }
                _ => {}
            }
            let result = cmd.output().unwrap();
            assert!(!result.status.success(), "{help} {destination}: {result:?}");
            assert_eq!(std::fs::read(&earlier).unwrap(), earlier_before);
            assert_eq!(std::fs::read(&selected).unwrap(), selected_before);
        }
    }
}

#[test]
fn export_preserves_custom_flag_value_named_like_native_command() {
    for help in [false, true] {
        for custom_value in ["run", "mcp", "export"] {
            let dir = tempfile::tempdir().unwrap();
            let source = dir.path().join("session.jsonl");
            write_export_session(&source, "exported marker");
            let before = std::fs::read(&source).unwrap();
            let sentinel = dir.path().join(custom_value);
            std::fs::write(&sentinel, "do not overwrite").unwrap();
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi"));
            cmd.current_dir(dir.path())
                .env("PI_RS_HOME", dir.path())
                .arg("report.html")
                .args(["--custom", custom_value, "--export"])
                .arg(&source);
            if help {
                cmd.arg("--help");
            }
            let result = cmd.output().unwrap();
            assert!(result.status.success(), "{help} {custom_value}: {result:?}");
            assert!(
                std::fs::read_to_string(dir.path().join("report.html"))
                    .unwrap()
                    .contains("exported marker")
            );
            assert_eq!(std::fs::read(&source).unwrap(), before);
            assert_eq!(
                std::fs::read_to_string(sentinel).unwrap(),
                "do not overwrite"
            );
        }
    }
}

#[test]
fn short_tools_equals_validates_the_value_for_help_and_version() {
    for flag in ["--help", "--version"] {
        for tools in ["-t=+read,-bash", "-pt=+read,-bash"] {
            let result = run(&[tools, flag]);
            assert!(result.status.success(), "{tools} {flag}: {result:?}");
            assert!(result.stderr.is_empty(), "{result:?}");
            assert!(!result.stdout.is_empty());
        }
        let invalid = run(&["-t=read,+bash", flag]);
        assert!(!invalid.status.success(), "{invalid:?}");
        assert!(invalid.stdout.is_empty());
        assert!(String::from_utf8_lossy(&invalid.stderr).contains("cannot be mixed"));
    }
}

#[test]
fn export_with_help_validates_short_tools_equals_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("session.jsonl");
    write_export_session(&source, "marker");
    for (tools, valid) in [("-t=+read,-bash", true), ("-t=read,+bash", false)] {
        let destination = dir
            .path()
            .join(if valid { "valid.html" } else { "invalid.html" });
        let result = Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(dir.path())
            .env("PI_RS_HOME", dir.path())
            .arg("--export")
            .arg(&source)
            .arg(&destination)
            .args([tools, "--help"])
            .output()
            .unwrap();
        assert_eq!(result.status.success(), valid, "{tools}: {result:?}");
        assert_eq!(destination.exists(), valid);
    }
}
