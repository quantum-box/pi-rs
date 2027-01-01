use std::fs::File;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

// A socket accepted from a nonblocking listener can itself be nonblocking on
// macOS. Normalize it before using timeouts for the fixture's gate protocol.
fn prepare_gate(socket: &std::net::TcpStream) {
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
}

fn gate_waits_for_delayed_bytes_even_if_accepted_socket_was_nonblocking() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut socket, _) = listener.accept().unwrap();
    // Simulate platforms where accept inherits the listener's O_NONBLOCK.
    socket.set_nonblocking(true).unwrap();
    prepare_gate(&socket);
    let (sent, received) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut byte = [0];
        let result = socket.read_exact(&mut byte).map(|()| byte);
        sent.send(result).unwrap();
    });
    assert!(matches!(
        received.recv_timeout(Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    client.write_all(b"S").unwrap();
    assert_eq!(
        received
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap(),
        *b"S"
    );
    reader.join().unwrap();
}

// Existing PTY scenarios start after the first-run experience. An explicit
// setting in a fixture still controls what the application shows.
trait TerminalFixtureCommand {
    fn spawn_with_intro_seen(&mut self) -> std::io::Result<Child>;
}

impl TerminalFixtureCommand for Command {
    fn spawn_with_intro_seen(&mut self) -> std::io::Result<Child> {
        set_fixture_intro_seen(self)?;
        self.spawn()
    }
}

fn set_fixture_intro_seen(command: &Command) -> std::io::Result<()> {
    let Some(home) = command
        .get_envs()
        .find_map(|(name, value)| (name == "PI_RS_HOME").then_some(value).flatten())
    else {
        return Ok(());
    };
    let home = std::path::Path::new(home);
    let path = home.join("settings.json");
    let mut settings: serde_json::Map<String, serde_json::Value> = match std::fs::read(&path) {
        Ok(bytes) => match serde_json::from_slice(&bytes) {
            Ok(settings) => settings,
            // A fixture may deliberately preconfigure an invalid settings file.
            Err(_) => return Ok(()),
        },
        Err(error) if error.kind() == ErrorKind::NotFound => serde_json::Map::new(),
        Err(error) => return Err(error),
    };
    if !settings.contains_key("radiusIntroShown") {
        settings.insert("radiusIntroShown".into(), true.into());
        std::fs::create_dir_all(home)?;
        std::fs::write(path, serde_json::to_vec(&settings)?)?;
    }
    Ok(())
}

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
struct BoundedProcess {
    child: Child,
    master: Option<File>,
}
impl Drop for BoundedProcess {
    fn drop(&mut self) {
        drop(self.master.take());
        let _ = self.child.kill();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                result => {
                    if !std::thread::panicking() {
                        panic!("terminal child did not exit after kill: {result:?}");
                    }
                    return;
                }
            }
        }
    }
}

fn strip_sgr(text: &str) -> std::borrow::Cow<'_, str> {
    static COLORS: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let colors = COLORS.get_or_init(|| regex::Regex::new(r"\x1b\[[0-9;]*m").unwrap());
    colors.replace_all(text, "")
}

fn settings_row_shows(text: &str, label: &str, value: &str) -> bool {
    let text = strip_sgr(text);
    text.match_indices(label).any(|(index, _)| {
        let tail = &text[index + label.len()..];
        tail.starts_with(' ')
            && tail
                .trim_start_matches(' ')
                .strip_prefix(value)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with([' ', '\x1b']))
    })
}

#[track_caller]
fn output_until(master: &mut File, predicate: impl Fn(&str) -> bool) {
    output_until_with_timeout(master, Duration::from_secs(10), predicate);
}

// Submit the literal model query without accepting an argument suggestion.
#[track_caller]
fn submit_model_query(master: &mut File, query: &str) {
    master
        .write_all(format!("\x1b[200~/model {query}\x1b[201~\r").as_bytes())
        .unwrap();
}

fn prestart_compaction_command(root: &std::path::Path, endpoint: &str) -> Command {
    let session_path = root.join("session.jsonl");
    let mut events = vec![pi_rs::Event::Created {
        session_id: uuid::Uuid::new_v4(),
    }];
    for question in ["old question", "recent question"] {
        events.push(pi_rs::Event::User {
            content: question.into(),
            input_id: None,
        });
        events.push(pi_rs::Event::Assistant {
            content: "earlier answer".into(),
            invocations: vec![],
            request_id: None,
            usage: Some(pi_rs::Usage {
                input_tokens: 3950,
                output_tokens: 5,
            }),
        });
    }
    let records = events
        .into_iter()
        .zip(1..)
        .map(|(event, id)| pi_rs::Record {
            id,
            parent: (id > 1).then_some(id - 1),
            run_id: None,
            version: 3,
            timestamp: None,
            event,
        });
    pi_rs::Session::from_records(records.collect())
        .unwrap()
        .export_jsonl(&session_path)
        .unwrap();
    let home = root.join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("settings.json"),
        r#"{"compaction":{"enabled":true,"reserveTokens":4500,"keepRecentTokens":1}}"#,
    )
    .unwrap();
    std::fs::write(
        home.join("models.json"),
        serde_json::json!({"providers":{"preflight":{
            "api":"openai-completions","baseUrl":endpoint,"apiKey":"fixture",
            "models":[{"id":"fixture","contextWindow":8192,"maxTokens":64}]
        }}})
        .to_string(),
    )
    .unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root)
        .env("PI_RS_HOME", home)
        .env("TERM", "xterm-256color")
        .args([
            "--no-trust",
            "--no-extensions",
            "--no-mcp",
            "--no-tools",
            "--provider",
            "preflight",
            "--model",
            "fixture",
            "--context-window",
            "8192",
            "--max-output-tokens",
            "64",
            "--session",
        ])
        .arg(session_path);
    command
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PrestartSummaryFixture {
    Truncated,
    HoldForAbort,
    Overrun,
}

fn prestart_compaction_fixture(
    outcome: PrestartSummaryFixture,
) -> (
    String,
    std::sync::mpsc::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
    std::thread::JoinHandle<()>,
) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let (release, gate) = std::sync::mpsc::channel();
    let (summary_received, received) = tokio::sync::oneshot::channel();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(30);
        for summary in [true, false] {
            let mut socket = loop {
                let mut socket = loop {
                    match listener.accept() {
                        Ok((socket, _)) => break socket,
                        Err(error)
                            if error.kind() == ErrorKind::WouldBlock
                                && Instant::now() < deadline =>
                        {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => panic!("waiting for model request: {error}"),
                    }
                };
                prepare_gate(&socket);
                let mut reader = BufReader::new(&socket);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut length = 0;
                loop {
                    let mut header = String::new();
                    if reader.read_line(&mut header).unwrap() == 0 || header == "\r\n" {
                        break;
                    }
                    if let Some((key, value)) = header.split_once(':')
                        && key.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                if !request.starts_with("POST /v1/chat/completions ") {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                    continue;
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let body = String::from_utf8(body).unwrap();
                assert_eq!(
                    body.contains("Summarize only this older conversation."),
                    summary,
                    "{body}"
                );
                assert_eq!(body.contains("next question"), !summary, "{body}");
                break socket;
            };
            if summary && outcome == PrestartSummaryFixture::HoldForAbort {
                summary_received.send(()).unwrap();
                gate.recv_timeout(Duration::from_secs(30)).unwrap();
                return;
            }
            let text = if summary {
                "discarded summary"
            } else {
                "Live output from the turn."
            };
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"{text}\"}},\"finish_reason\":null}}]}}\n\n").unwrap();
            if !summary {
                gate.recv_timeout(Duration::from_secs(30)).unwrap();
            }
            if summary && outcome == PrestartSummaryFixture::Overrun {
                socket.write_all(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":65}}\n\ndata: [DONE]\n\n").unwrap();
                return;
            }
            let finish = if summary { "length" } else { "stop" };
            write!(socket, "data: {{\"choices\":[{{\"index\":0,\"delta\":{{}},\"finish_reason\":\"{finish}\"}}]}}\n\ndata: [DONE]\n\n").unwrap();
        }
    });
    (endpoint, release, received, server)
}

#[tokio::main(flavor = "current_thread")]
async fn rpc_prestart_compaction_finishes_before_agent_start_and_can_abort() {
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    for outcome in [
        PrestartSummaryFixture::Truncated,
        PrestartSummaryFixture::HoldForAbort,
        PrestartSummaryFixture::Overrun,
    ] {
        let abort_summary = outcome == PrestartSummaryFixture::HoldForAbort;
        let overrun = outcome == PrestartSummaryFixture::Overrun;
        let root = tempfile::tempdir().unwrap();
        let (endpoint, release, received, server) = prestart_compaction_fixture(outcome);
        let mut child =
            tokio::process::Command::from(prestart_compaction_command(root.path(), &endpoint))
                .args(["--mode", "rpc"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
        let events = tokio::time::timeout(Duration::from_secs(30), async {
            input
                .write_all(
                    b"{\"id\":\"prompt\",\"type\":\"prompt\",\"message\":\"next question\"}\n",
                )
                .await
                .unwrap();
            let mut events = Vec::new();
            let mut received = Some(received);
            while let Some(line) = output.next_line().await.unwrap() {
                let event: Value = serde_json::from_str(&line).unwrap();
                if abort_summary && event["type"] == "compaction_start" {
                    received.take().unwrap().await.unwrap();
                    input
                        .write_all(b"{\"id\":\"abort\",\"type\":\"abort\"}\n")
                        .await
                        .unwrap();
                }
                if !abort_summary && !overrun && event["type"] == "agent_start" {
                    release.send(()).unwrap();
                }
                let done = event["type"] == "agent_settled"
                    || event["id"] == "abort"
                    || (overrun && event["id"] == "prompt" && event["success"] == false);
                events.push(event);
                if done {
                    break;
                }
            }
            if abort_summary {
                release.send(()).unwrap();
            }
            input.write_all(b"{\"type\":\"shutdown\"}\n").await.unwrap();
            drop(input);
            while let Some(line) = output.next_line().await.unwrap() {
                events.push(serde_json::from_str(&line).unwrap());
            }
            assert!(child.wait().await.unwrap().success());
            events
        })
        .await
        .expect("RPC pre-start compaction did not settle");
        server.join().unwrap();
        let lifecycle: Vec<_> = events
            .iter()
            .filter_map(|event| {
                let kind = event["type"].as_str()?;
                (matches!(
                    kind,
                    "compaction_start"
                        | "compaction_end"
                        | "agent_start"
                        | "agent_end"
                        | "agent_settled"
                ) || event["id"] == "prompt")
                    .then_some(kind)
            })
            .collect();
        if abort_summary || overrun {
            assert_eq!(
                lifecycle,
                ["compaction_start", "compaction_end", "response"],
                "{events:?}"
            );
        } else {
            assert_eq!(
                lifecycle,
                [
                    "compaction_start",
                    "compaction_end",
                    "response",
                    "agent_start",
                    "agent_end",
                    "agent_settled"
                ],
                "{events:?}"
            );
            assert!(events.iter().any(|event| event["type"] == "message_update"));
        }
        let end = events
            .iter()
            .find(|event| event["type"] == "compaction_end")
            .unwrap();
        assert_eq!(end["aborted"], abort_summary);
        let prompt = events.iter().find(|event| event["id"] == "prompt").unwrap();
        assert_eq!(prompt["success"], !abort_summary && !overrun);
        if overrun {
            assert!(
                prompt["error"].as_str().unwrap().contains("budget"),
                "{prompt}"
            );
            assert!(
                end["errorMessage"].as_str().unwrap().contains("budget"),
                "{end}"
            );
        } else if !abort_summary {
            assert_eq!(prompt["data"], json!({"disposition":"started"}));
        }
    }
}

fn terminal_streams_live_output_after_rejecting_prestart_summary() {
    let root = tempfile::tempdir().unwrap();
    let (endpoint, release, _, server) =
        prestart_compaction_fixture(PrestartSummaryFixture::Truncated);
    let (mut master, mut slave) = (-1, -1);
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master) };
    let slave = unsafe { File::from_raw_fd(slave) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        prestart_compaction_command(root.path(), &endpoint)
            .args(["--tui-mode", "fullscreen"])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"next question\r").unwrap();
    output_until_with_timeout(&mut master, Duration::from_secs(20), |text| {
        assert!(!text.contains("discarded summary"));
        text.contains("Live output from the turn.")
    });
    release.send(()).unwrap();
    server.join().unwrap();
}

fn regular_scrollback_streams_text_and_repairs_reclassified_markdown() {
    const HEAD: &str = "SCROLLBACKMARKBEGIN";
    const FIRST_TAIL: &str = "SCROLLBACKMARKVISIBLE";
    const SECOND_TAIL: &str = "SCROLLBACKMARKRESOLVED";
    const FINAL_TAIL: &str = "SCROLLBACKMARKCOMPLETE";
    const RESIZED_COLUMNS: u16 = 96;

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    std::fs::write(
        home.join("models.json"),
        serde_json::json!({"providers":{"scroll-provider":{
            "api":"openai-completions", "baseUrl":endpoint, "apiKey":"fixture",
            "models":[{"id":"scroll-model","contextWindow":8192,"maxTokens":512}]
        }}})
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        home.join("settings.json"),
        r#"{"showChangelog":false,"terminal":{"clearOnShrink":true}}"#,
    )
    .unwrap();
    let (advance, gate) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error)
                    if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("waiting for scrollback fixture request: {error}"),
            }
        };
        prepare_gate(&socket);
        let mut request = BufReader::new(&socket);
        let mut line = String::new();
        request.read_line(&mut line).unwrap();
        assert!(line.starts_with("POST /v1/chat/completions "));
        let mut length = None;
        loop {
            line.clear();
            assert_ne!(request.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = Some(value.trim().parse().unwrap());
            }
        }
        let mut body = vec![0; length.unwrap()];
        request.read_exact(&mut body).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["model"],
            "scroll-model"
        );

        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
        let send = |socket: &mut std::net::TcpStream, content: &str| {
            let chunk = serde_json::json!({
                "choices":[{"index":0,"delta":{"content":content},"finish_reason":null}]
            });
            write!(socket, "data: {chunk}\n\n").unwrap();
            socket.flush().unwrap();
        };
        let paragraphs = (0..20)
            .map(|i| format!("Terminal paragraph {i}\n\n"))
            .collect::<String>();
        send(
            &mut socket,
            &format!("[{HEAD}][fixture]\n\n{paragraphs}{FIRST_TAIL}"),
        );
        gate.recv_timeout(Duration::from_secs(15)).unwrap();
        send(
            &mut socket,
            &format!("\n\n[fixture]: https://example.invalid/\n\n{SECOND_TAIL}"),
        );
        gate.recv_timeout(Duration::from_secs(15)).unwrap();
        send(&mut socket, &format!("\n\n{FINAL_TAIL}"));
        gate.recv_timeout(Duration::from_secs(15)).unwrap();
        socket.write_all(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":19,\"completion_tokens\":17}}\n\ndata: [DONE]\n\n").unwrap();
    });

    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env_clear()
        .env("HOME", &home)
        .env("PI_RS_HOME", &home)
        .env("TERM", "xterm-256color")
        .env("LANG", "en_US.UTF-8")
        .args([
            "--no-trust",
            "--no-extensions",
            "--no-tools",
            "--no-mcp",
            "--no-session",
            "--provider",
            "scroll-provider",
            "--model",
            "scroll-model",
            "--tui-mode",
            "regular",
        ]);
    set_fixture_intro_seen(&command).unwrap();
    let (mut master, _slave, process) = spawn_child_pty_with_size(&mut command, 12, 78);
    let mut output = Vec::new();
    wait_for_synchronized_frame(
        &mut master,
        &mut output,
        "scrollback fixture startup",
        |frame| frame.contains("scroll-model"),
    );
    master.write_all(b"Render isolated scrollback.\r").unwrap();
    let mut streamed_heads = 0;
    wait_for_synchronized_frame(
        &mut master,
        &mut output,
        "the first streamed paragraphs",
        |frame| {
            streamed_heads += frame.matches(HEAD).count();
            if !frame.contains(FIRST_TAIL) {
                return false;
            }
            assert!(completion_terminal_text(frame).contains(&format!("[{HEAD}][fixture]")));
            assert_eq!(
                streamed_heads, 1,
                "streaming repeated the prefix: {frame:?}"
            );
            true
        },
    );

    let assert_prefix_absent = |frame: &str| {
        assert!(
            !frame.contains(HEAD),
            "frame repeated the scrolled prefix: {frame:?}"
        );
    };
    master.write_all(b"/settings\r").unwrap();
    wait_for_synchronized_frame(&mut master, &mut output, "settings to open", |frame| {
        assert_prefix_absent(frame);
        frame.contains("Auto-compact")
    });
    resize_widget_terminal(&master, &process, 18, RESIZED_COLUMNS);
    wait_for_synchronized_frame(
        &mut master,
        &mut output,
        "the transcript rebuild on resize",
        |frame| {
            let Some((before_clear, replay)) = frame.split_once("\x1b[3J") else {
                assert_prefix_absent(frame);
                return false;
            };
            assert!(frame.contains("Auto-compact"), "{frame:?}");
            assert_prefix_absent(before_clear);
            assert_eq!(replay.matches(HEAD).count(), 1, "{frame:?}");
            true
        },
    );
    master.write_all(b"\x1b").unwrap();
    wait_for_synchronized_frame(&mut master, &mut output, "settings to close", |frame| {
        assert_prefix_absent(frame);
        !frame.contains("Auto-compact") && frame.contains(FIRST_TAIL)
    });

    advance.send(()).unwrap();
    wait_for_synchronized_frame(
        &mut master,
        &mut output,
        "the reference link repair",
        |frame| {
            if !frame.contains(SECOND_TAIL) {
                return false;
            }
            let (_, replay) = frame
                .split_once("\x1b[3J")
                .unwrap_or_else(|| panic!("reclassified row was not rewritten: {frame:?}"));
            assert_eq!(frame.matches(HEAD).count(), 1, "{frame:?}");
            assert!(replay.contains(HEAD), "{frame:?}");
            assert!(!completion_terminal_text(frame).contains(&format!("[{HEAD}][fixture]")));
            true
        },
    );

    let assert_prefix_reused = |frame: &str| {
        assert_prefix_absent(frame);
        assert!(
            !frame.contains("\x1b[3J"),
            "final commit rebuilt an unchanged prefix: {frame:?}"
        );
    };
    advance.send(()).unwrap();
    wait_for_synchronized_frame(&mut master, &mut output, "the final live delta", |frame| {
        assert_prefix_reused(frame);
        frame.contains(FINAL_TAIL)
    });
    advance.send(()).unwrap();
    let idle_border = "─".repeat(usize::from(RESIZED_COLUMNS));
    wait_for_synchronized_frame(&mut master, &mut output, "the idle commit", |frame| {
        assert_prefix_reused(frame);
        frame.contains(FINAL_TAIL)
            && frame.contains("36 tokens")
            // Both editor borders are full-width rules once the working label is gone.
            && completion_terminal_text(frame)
                .lines()
                .filter(|line| *line == idle_border.as_str())
                .count() >= 2
    });
    consume_synchronized_frames(&mut output, |frame| {
        assert_prefix_reused(frame);
        false
    });
    server.join().unwrap();
}

#[tokio::main(flavor = "current_thread")]
async fn rpc_prestart_abort_during_agent_start_hook_reports_no_agent_lifecycle() {
    use serde_json::Value;
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("agent-start");
    let gate = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let executable = std::env::current_exe().unwrap();
    let executable = shell_words::quote(executable.to_str().unwrap());
    std::fs::write(
        &extension,
        format!("#!/bin/sh\nPI_RS_TEST_AGENT_START_GATE={} exec {executable} --exact agent_start_fixture_process --nocapture 3>&1 >/dev/null 2>>hook.stderr\n",
            gate.local_addr().unwrap()),
    ).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o700)).unwrap();
    let stderr_path = root.path().join("rpc.stderr");
    let stderr = File::create(&stderr_path).unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .args([
            "--offline",
            "--no-tools",
            "--no-mcp",
            "--no-trust",
            "--no-session",
            "--mode",
            "rpc",
            "--provider",
            "ollama",
            "--model",
            "fixture",
            "--extension",
        ])
        .arg(extension)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::from(stderr))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let mut events = Vec::new();
    let diagnostics = |stage: &str, events: &[Value]| {
        format!(
            "RPC {stage}; events={events:?}; stderr={}; hook stderr={}",
            std::fs::read_to_string(&stderr_path).unwrap_or_default(),
            std::fs::read_to_string(root.path().join("hook.stderr")).unwrap_or_default()
        )
    };
    input
        .write_all(b"{\"id\":\"ready\",\"type\":\"get_state\"}\n")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let line = output
                .next_line()
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{}", diagnostics("closed during startup", &events)));
            let event: Value = serde_json::from_str(&line).unwrap();
            let ready = event["id"] == "ready";
            if ready {
                assert_eq!(event["success"], true, "{event}");
            }
            events.push(event);
            if ready {
                break;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{}", diagnostics("get_state readiness timed out", &events)));

    input
        .write_all(b"{\"id\":\"prompt\",\"type\":\"prompt\",\"message\":\"hello\"}\n")
        .await
        .unwrap();
    let mut ready_socket = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            tokio::select! {
                ready = gate.accept() => break ready.unwrap().0,
                line = output.next_line() => {
                    let line = line.unwrap()
                        .unwrap_or_else(|| panic!("{}", diagnostics("closed before hook-ready", &events)));
                    let event: Value = serde_json::from_str(&line).unwrap();
                    let prompt_settled = event["id"] == "prompt";
                    events.push(event);
                    assert!(!prompt_settled, "{}", diagnostics("prompt settled before hook-ready", &events));
                }
            }
        }
    }).await.unwrap_or_else(|_| panic!("{}", diagnostics("hook-ready timed out", &events)));

    input
        .write_all(b"{\"id\":\"abort\",\"type\":\"abort\"}\n")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !["prompt", "abort"]
            .iter()
            .all(|id| events.iter().any(|event| event["id"] == *id))
        {
            let line = output.next_line().await.unwrap().unwrap_or_else(|| {
                panic!("{}", diagnostics("closed before abort settled", &events))
            });
            events.push(serde_json::from_str(&line).unwrap());
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{}", diagnostics("abort settlement timed out", &events)));
    assert_eq!(
        events.iter().find(|event| event["id"] == "abort").unwrap()["success"],
        true
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        // A settled abort must also release the blocked native hook.
        let mut byte = [0];
        use tokio::io::AsyncReadExt;
        assert_eq!(ready_socket.read(&mut byte).await.unwrap(), 0);
    })
    .await
    .unwrap_or_else(|_| panic!("{}", diagnostics("hook did not exit after abort", &events)));
    input.write_all(b"{\"type\":\"shutdown\"}\n").await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(line) = output.next_line().await.unwrap() {
            events.push(serde_json::from_str(&line).unwrap());
        }
        assert!(
            child.wait().await.unwrap().success(),
            "{}",
            diagnostics("shutdown failed", &events)
        );
    })
    .await
    .unwrap_or_else(|_| panic!("{}", diagnostics("shutdown timed out", &events)));
    let response = events.iter().find(|event| event["id"] == "prompt").unwrap();
    assert_eq!(response["success"], false, "{events:?}");
    assert!(response["error"].as_str().unwrap().contains("cancel"));
    assert!(events.iter().any(|event| event["id"] == "abort"));
    assert!(
        !events.iter().any(|event| {
            matches!(
                event["type"].as_str(),
                Some("agent_start" | "agent_end" | "agent_settled")
            ) || event["record"]["event"]["type"] == "model_requested"
        }),
        "{events:?}"
    );
}

pub(super) fn agent_start_fixture_process() {
    use serde_json::{Value, json};

    let Ok(gate) = std::env::var("PI_RS_TEST_AGENT_START_GATE") else {
        return;
    };
    // The launcher routes protocol replies to fd 3, away from libtest stdout.
    let mut output = unsafe { File::from_raw_fd(3) };
    let mut input = std::io::stdin().lock();
    let mut line = String::new();
    input.read_line(&mut line).unwrap();
    let request: Value = serde_json::from_str(&line).unwrap();
    if request["type"] == "describe" {
        writeln!(
            output,
            "{}",
            json!({"version":1,"response":{"Ok":{
                "id":"agent-start-gate","dependencies":[],"tools":[],"commands":[],
                "lifecycle_hook":true,"lifecycle_host_calls":true
            }}})
        )
        .unwrap();
        return;
    }
    if request["request"]["event"]["type"] == "agent_start" {
        // Connect only after decoding the event, then stay in the hook until
        // the host cancels it. Readiness cannot be mistaken for CLI startup.
        let _ready = std::net::TcpStream::connect(gate).unwrap();
        std::io::copy(&mut input, &mut std::io::sink()).unwrap();
    }
    writeln!(
        output,
        "{}",
        json!({"type":"complete","response":{"Ok":null}})
    )
    .unwrap();
}

#[track_caller]
fn output_until_with_timeout(
    master: &mut File,
    timeout: Duration,
    predicate: impl Fn(&str) -> bool,
) {
    read_terminal_until(master, timeout, "expected input", predicate, String::new);
}

#[track_caller]
fn read_terminal_until(
    master: &mut File,
    timeout: Duration,
    expected: &str,
    predicate: impl Fn(&str) -> bool,
    diagnostic: impl FnOnce() -> String,
) {
    let mut output = Vec::new();
    read_terminal_output_until(
        master,
        timeout,
        expected,
        &mut output,
        |output| predicate(&String::from_utf8_lossy(output)),
        diagnostic,
    );
}

#[track_caller]
fn read_terminal_output_until(
    master: &mut File,
    timeout: Duration,
    expected: &str,
    output: &mut Vec<u8>,
    mut predicate: impl FnMut(&mut Vec<u8>) -> bool,
    diagnostic: impl FnOnce() -> String,
) {
    let deadline = Instant::now() + timeout;
    let mut buffer = [0; 8192];
    while Instant::now() < deadline {
        let drained = match master.read(&mut buffer) {
            Ok(count) => {
                output.extend_from_slice(&buffer[..count]);
                count == 0
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => true,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => panic!("terminal read failed: {error}"),
        };
        if predicate(output) {
            return;
        }
        if drained {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    let tail = output.len().saturating_sub(8192);
    panic!(
        "terminal did not render {expected}. Last output: {}{}",
        String::from_utf8_lossy(&output[tail..]),
        diagnostic()
    );
}

fn spawn_auth_login(root: &std::path::Path, args: &[&str]) -> (File, File, Process) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root)
        .env("PI_RS_HOME", root)
        .env("TERM", "xterm-256color")
        .args(["auth", "login"])
        .args(args);
    spawn_child_pty(&mut command)
}

fn startup_git_package_notices_are_noninteractive_and_honor_offline() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("agent");
    let workspace = root.path().join("workspace");
    let bin = root.path().join("bin");
    std::fs::create_dir(&home).unwrap();
    std::fs::create_dir(&bin).unwrap();
    std::fs::create_dir_all(workspace.join(".pi")).unwrap();
    let log = home.join("probes");
    let release = home.join("release");
    let git = bin.join("git");
    std::fs::write(
        &git,
        r#"#!/bin/sh
case "$1" in
  config)
    printf 'config\n' >> "$HOME/probes"
    IFS= read -r origin < "$4"
    printf '%s\n' "$origin"
    ;;
  --git-dir)
    printf 'local\n' >> "$HOME/probes"
    printf '1111111111111111111111111111111111111111\n'
    ;;
  -c)
    printf 'remote|%s|%s|%s\n' "$GIT_TERMINAL_PROMPT" "$GIT_SSH_COMMAND" "$$" >> "$HOME/probes"
    test "$GIT_TERMINAL_PROMPT" = 0 || exit 10
    case "$GIT_SSH_COMMAND" in *BatchMode=yes*) ;; *) exit 11 ;; esac
    if IFS= read -r line; then exit 12; fi
    test "$3" = ls-remote && test "$6" = 'ssh://private-user@example.invalid/team/repo.git' || exit 13
    remaining=750
    while [ ! -f "$HOME/release" ] && [ "$remaining" -gt 0 ]; do
      /bin/sleep 0.02
      remaining=$((remaining - 1))
    done
    test -f "$HOME/release" || exit 15
    printf '2222222222222222222222222222222222222222\tHEAD\n'
    printf 'private diagnostic\n' >&2
    ;;
  *) printf 'unexpected %s\n' "$1" >> "$HOME/probes"; exit 14 ;;
esac
"#,
    )
    .unwrap();
    std::fs::set_permissions(&git, std::fs::Permissions::from_mode(0o700)).unwrap();

    let update = "git:ssh://private-user@example.invalid/team/repo.git";
    let pinned = "git:https://example.invalid/team/pinned#HEAD";
    let wrong_origin = "git:https://example.invalid/team/wrong-origin";
    let untrusted = "git:https://example.invalid/team/untrusted";
    let mut index = serde_json::Map::new();
    for (source, origin) in [
        (update, "ssh://private-user@example.invalid/team/repo.git"),
        (pinned, "https://example.invalid/team/pinned"),
        (wrong_origin, "https://example.invalid/team/other"),
        (untrusted, "https://example.invalid/team/untrusted"),
    ] {
        let key = pi_rs_coding_agent::package_install::cli::key(source);
        let checkout = home
            .join("packages")
            .join(&key)
            .join("install-fixture/source");
        std::fs::create_dir_all(checkout.join(".git/objects")).unwrap();
        std::fs::write(checkout.join(".git/config"), format!("{origin}\n")).unwrap();
        std::fs::write(
            checkout.join(".git/HEAD"),
            "1111111111111111111111111111111111111111\n",
        )
        .unwrap();
        index.insert(
            key,
            serde_json::json!({"source": source, "root": checkout, "resources": {}}),
        );
    }
    std::fs::write(
        home.join("packages/index.json"),
        serde_json::to_vec(&index).unwrap(),
    )
    .unwrap();
    std::fs::write(
        home.join("settings.json"),
        serde_json::json!({
            "packages": [update, {"source": update}, pinned, wrong_origin],
            "theme": "dark"
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        workspace.join(".pi/settings.json"),
        serde_json::json!({"packages": [untrusted]}).to_string(),
    )
    .unwrap();

    for (offline, cancel) in [(false, false), (true, false), (false, true)] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(&workspace)
            .env_clear()
            .env("HOME", &home)
            .env("PI_RS_HOME", &home)
            .env("PATH", &bin)
            .env("TERM", "xterm-256color")
            .env("GIT_SSH_COMMAND", "unexpected inherited SSH command")
            .args([
                "--tui-mode",
                "regular",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-session",
                "--provider",
                "anthropic",
                "--model",
                "claude-sonnet-4-6",
            ]);
        if offline {
            command.env("PI_OFFLINE", "1");
        }
        let (mut master, _slave, mut process) = spawn_child_pty(&mut command);
        output_until(&mut master, |text| text.contains("Enter to send"));
        if !offline {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if std::fs::read_to_string(&log).is_ok_and(|log| log.contains("remote|")) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the background Git probe never started"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        // The probe stays in flight while local terminal input is processed.
        master.write_all(b"/help\r").unwrap();
        output_until(&mut master, |text| {
            let text = strip_sgr(text);
            assert!(!text.contains("Package Updates Available"));
            text.contains("/quit")
        });
        if !offline && !cancel {
            std::fs::write(&release, "").unwrap();
            output_until(&mut master, |text| {
                let text = strip_sgr(text);
                assert!(!text.contains("private-user"));
                assert!(!text.contains("private diagnostic"));
                text.contains("Package Updates Available")
                    && text.contains("pi update --extensions")
                    && text.contains("- example.invalid/team/repo")
            });
        }
        master.write_all(b"/quit\r").unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = process.0.try_wait().unwrap() {
                assert!(status.success(), "{status}");
                break;
            }
            assert!(Instant::now() < deadline, "TUI did not exit");
            let mut output = [0; 8192];
            let _ = master.read(&mut output);
            std::thread::sleep(Duration::from_millis(5));
        }
        if offline {
            assert!(!log.exists(), "an offline startup invoked the Git probe");
        } else {
            let trace = std::fs::read_to_string(&log).unwrap();
            assert_eq!(
                trace.lines().filter(|line| *line == "config").count(),
                2,
                "{trace}"
            );
            assert_eq!(
                trace.lines().filter(|line| *line == "local").count(),
                1,
                "{trace}"
            );
            let remote: Vec<_> = trace
                .lines()
                .filter(|line| line.starts_with("remote|"))
                .collect();
            assert_eq!(remote.len(), 1, "{trace}");
            assert!(
                remote[0].starts_with("remote|0|ssh ") && remote[0].contains("BatchMode=yes"),
                "{trace}"
            );
            if cancel {
                let pid: libc::pid_t = remote[0].rsplit_once('|').unwrap().1.parse().unwrap();
                // Signal zero checks existence without interrupting any process.
                assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "Git survived TUI exit");
                assert_eq!(
                    std::io::Error::last_os_error().raw_os_error(),
                    Some(libc::ESRCH)
                );
            } else {
                std::fs::remove_file(&release).unwrap();
            }
            std::fs::remove_file(&log).unwrap();
        }
    }
}

fn startup_git_package_notice_uses_cached_user_fallback_and_https_proxy() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("agent");
    let workspace = root.path().join("workspace");
    let bin = root.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    std::fs::create_dir_all(workspace.join(".pi")).unwrap();
    let git = bin.join("git");
    std::fs::write(
        &git,
        r#"#!/bin/sh
case "$1" in
  config)
    IFS= read -r origin < "$4" || exit 10
    printf '%s\n' "$origin"
    ;;
  --git-dir)
    printf '1111111111111111111111111111111111111111\n'
    ;;
  -c)
    test "$3" = ls-remote && test "$6" = 'https://example.invalid/team/repo.git' || exit 11
    test "$GIT_ALLOW_PROTOCOL" = https && test "$GIT_TERMINAL_PROMPT" = 0 || exit 12
    test "$https_proxy" = 'http://proxy.invalid:8080' || exit 13
    test "$NO_PROXY" = 'bypass.invalid' || exit 14
    test -z "${GIT_ASKPASS+x}${GIT_CONFIG_COUNT+x}${GH_TOKEN+x}" || exit 15
    printf '2222222222222222222222222222222222222222\tHEAD\n'
    ;;
  *) exit 16 ;;
esac
"#,
    )
    .unwrap();
    std::fs::set_permissions(&git, std::fs::Permissions::from_mode(0o700)).unwrap();

    let origin = "https://example.invalid/team/repo.git";
    let source = format!("git:{origin}");
    let pinned = format!("{source}#v1");
    let checkout = |source: &str| {
        home.join("packages")
            .join(pi_rs_coding_agent::package_install::cli::key(source))
            .join("install-fixture/source")
    };
    let available = checkout(&source);
    std::fs::create_dir_all(available.join(".git/objects")).unwrap();
    std::fs::write(available.join(".git/config"), format!("{origin}\n")).unwrap();
    std::fs::write(
        available.join(".git/HEAD"),
        "1111111111111111111111111111111111111111\n",
    )
    .unwrap();
    std::fs::write(available.join("pi-package.json"), "{}").unwrap();

    // Keep the pin indexed after its checkout is gone. The project delta
    // resolves against the later user declaration with a usable checkout.
    let mut index = serde_json::Map::new();
    for (source, checkout) in [(&pinned, checkout(&pinned)), (&source, available)] {
        index.insert(
            pi_rs_coding_agent::package_install::cli::key(source),
            serde_json::json!({"source": source, "root": checkout, "resources": {}}),
        );
    }
    std::fs::write(
        home.join("packages/index.json"),
        serde_json::to_vec(&index).unwrap(),
    )
    .unwrap();
    std::fs::write(
        home.join("settings.json"),
        serde_json::json!({"packages": [pinned, source], "theme": "dark"}).to_string(),
    )
    .unwrap();
    std::fs::write(
        workspace.join(".pi/settings.json"),
        serde_json::json!({
            "packages": [{"source": format!("{source}#project"), "autoload": false}]
        })
        .to_string(),
    )
    .unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(&workspace)
        .env_clear()
        .env("HOME", &home)
        .env("PI_RS_HOME", &home)
        .env("PATH", &bin)
        .env("TERM", "xterm-256color")
        .env("https_proxy", "http://proxy.invalid:8080")
        .env("NO_PROXY", "bypass.invalid")
        .env("GIT_ASKPASS", "fixture-askpass")
        .env("GIT_CONFIG_COUNT", "0")
        .env("GH_TOKEN", "fixture-token")
        .args([
            "--tui-mode",
            "regular",
            "--trust",
            "--no-mcp",
            "--no-extensions",
            "--no-session",
            "--provider",
            "anthropic",
            "--model",
            "claude-sonnet-4-6",
        ]);
    let (mut master, _slave, _process) = spawn_child_pty(&mut command);
    output_until(&mut master, |text| {
        let text = strip_sgr(text);
        text.contains("Package Updates Available")
            && text.contains("pi update --extensions")
            && text.contains("- example.invalid/team/repo")
    });
}

fn radius_intro_pty_command(home: &std::path::Path, mode: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(home)
        .env_clear()
        .env("PI_RS_HOME", home)
        .env("TERM", "xterm-256color")
        .args(["--tui-mode", mode, "--offline", "--no-trust", "--no-mcp"]);
    command
}

fn radius_intro_command(home: &std::path::Path, mode: &str) -> Command {
    let mut command = radius_intro_pty_command(home, mode);
    command.args([
        "--no-extensions",
        "--provider",
        "ollama",
        "--model",
        "fixture",
        "--endpoint",
        "http://127.0.0.1:9",
    ]);
    command
}

fn fixture_radius_intro_seen(home: &std::path::Path) -> bool {
    std::fs::read(home.join("settings.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .is_some_and(|settings| settings["radiusIntroShown"] == true)
}

fn fullscreen_radius_intro_plays_once_and_can_open_the_login_picker() {
    let home = tempfile::tempdir().unwrap();
    {
        let mut command = radius_intro_command(home.path(), "regular");
        let (mut master, _slave, _child) = spawn_child_pty_with_initial_settings(&mut command);
        output_until(&mut master, |text| text.contains("Enter to send"));
        master.write_all(b"/radius\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Unknown command. Use /help.")
        });
        assert!(!fixture_radius_intro_seen(home.path()));
    }
    {
        let mut command = radius_intro_command(home.path(), "fullscreen");
        let (mut master, _slave, _child) = spawn_child_pty_with_initial_settings(&mut command);
        output_until(&mut master, |text| text.contains("extends your Pi"));
        assert!(fixture_radius_intro_seen(home.path()));
        master.write_all(b"\x1b[<0;20;20M\x1b[<0;20;20m").unwrap();
        output_until(&mut master, |text| text.contains("Sign in to Radius"));
        master.write_all(b"\x1b").unwrap();
        output_until(&mut master, |text| text.contains("Enter to send"));
    }
    let mut command = radius_intro_command(home.path(), "fullscreen");
    let (mut master, _slave, _child) = spawn_child_pty_with_initial_settings(&mut command);
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/help\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Shift+Enter inserts a newline")
    });
}

fn radius_command_replays_the_intro_and_confirm_closes_it_for_a_configured_provider() {
    let home = tempfile::tempdir().unwrap();
    let mut command = radius_intro_command(home.path(), "fullscreen");
    command.env("RADIUS_API_KEY", "fixture");
    let (mut master, _slave, _child) = spawn_child_pty(&mut command);
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/radius\r").unwrap();
    output_until(&mut master, |text| text.contains("extends your Pi"));
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| text.contains("Enter to send"));
}

fn radius_intro_yields_to_a_draft_typed_during_startup() {
    let home = tempfile::tempdir().unwrap();
    let extension = write_ui_extension_script(
        home.path(),
        &ui_extension_fixture_script(
            r#"
if event['type'] == 'session_start':
    import time
    from pathlib import Path
    Path('radius-startup-waiting').touch()
    deadline = time.monotonic() + 15
    while not Path('radius-startup-release').exists():
        assert time.monotonic() < deadline, 'fixture did not release startup'
        time.sleep(0.01)
    notify('Radius draft fixture released startup')
"#,
            "",
        ),
    );
    let mut command = radius_intro_command(home.path(), "fullscreen");
    command
        .env(
            "PATH",
            std::env::var_os("PATH").expect("PATH for the Python fixture"),
        )
        .arg("--extension")
        .arg(extension);
    let (mut master, _slave, _child) = spawn_child_pty_with_initial_settings(&mut command);
    output_until(&mut master, |text| {
        assert!(
            !fixture_radius_intro_seen(home.path()),
            "the intro was marked seen while the startup hook was still waiting"
        );
        text.contains("Enter to send") && home.path().join("radius-startup-waiting").is_file()
    });
    master.write_all(b"draft before readiness").unwrap();
    output_until(&mut master, |text| text.contains("draft before readiness"));

    std::fs::write(home.path().join("radius-startup-release"), b"release").unwrap();
    output_until(&mut master, |text| {
        text.contains("Radius draft fixture released startup")
    });
    // Leave the draft alone while the worker publishes backend_ready and the
    // terminal gets a chance to render the first-run intro.
    let observe_until = Instant::now() + Duration::from_millis(750);
    output_until(&mut master, |text| {
        assert!(!text.contains("extends your Pi"));
        assert!(
            !fixture_radius_intro_seen(home.path()),
            "the automatic intro claimed a fullscreen start with an active draft"
        );
        Instant::now() >= observe_until
    });
    master.write_all(b" still editable").unwrap();
    output_until(&mut master, |text| {
        text.contains("draft before readiness still editable")
    });
    assert!(!fixture_radius_intro_seen(home.path()));
}

fn radius_intro_can_be_dismissed_with_settings_locked() {
    let home = tempfile::tempdir().unwrap();
    let lock = File::options()
        .write(true)
        .create_new(true)
        .open(home.path().join("settings.lock"))
        .unwrap();
    lock.lock().unwrap();
    let mut command = radius_intro_command(home.path(), "fullscreen");
    let (mut master, _slave, _child) = spawn_child_pty_with_initial_settings(&mut command);
    output_until(&mut master, |text| text.contains("extends your Pi"));
    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/help\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Shift+Enter inserts a newline")
    });
    assert!(!fixture_radius_intro_seen(home.path()));
    drop(lock);
    output_until(&mut master, |_| fixture_radius_intro_seen(home.path()));
}

fn radius_intro_scopes_runtime_key_to_the_radius_route() {
    let gateway = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}", gateway.local_addr().unwrap());
    // Radius probes /v1/config at startup. Refuse the connection immediately
    // so the fixture exercises route selection without waiting on an idle socket.
    drop(gateway);
    let endpoint = format!("{origin}/messages");
    for (provider, empty_radius_key) in
        [("radius", false), ("anthropic", false), ("anthropic", true)]
    {
        let home = tempfile::tempdir().unwrap();
        if empty_radius_key {
            std::fs::write(
                home.path().join("auth.json"),
                serde_json::json!({
                    "radius": {"type": "api_key", "key": "", "endpoint": &endpoint}
                })
                .to_string(),
            )
            .unwrap();
        }
        let mut command = radius_intro_pty_command(home.path(), "fullscreen");
        command.env("PI_RADIUS_GATEWAY", &origin).args([
            "--no-extensions",
            "--provider",
            provider,
            "--model",
            "fixture",
            "--endpoint",
            &endpoint,
            "--api-key",
            "fixture-runtime-key",
        ]);
        let (mut master, _slave, _child) = spawn_child_pty(&mut command);
        output_until(&mut master, |text| text.contains("Enter to send"));
        master.write_all(b"/radius\r").unwrap();
        output_until(&mut master, |text| text.contains("extends your Pi"));
        master.write_all(b"\r").unwrap();
        if provider == "radius" {
            output_until(&mut master, |text| {
                assert!(
                    !text.contains("Sign in to Radius"),
                    "a runtime key bound to the Radius gateway still offered sign-in"
                );
                text.contains("Enter to send")
            });
        } else {
            output_until(&mut master, |text| text.contains("Sign in to Radius"));
            master.write_all(b"\x1b").unwrap();
            output_until(&mut master, |text| text.contains("Enter to send"));
        }
    }
}

#[cfg(target_os = "macos")]
fn terminal_project_trust_dispatch_reuses_the_sandboxed_registration() {
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::{PermissionsExt, symlink};

    for (vote, explicit, saved, fallback, trusted, malformed_native) in [
        ("yes", None, false, false, true, false),
        ("no", None, false, false, false, false),
        ("undecided", None, false, true, false, false),
        ("error", None, false, true, false, false),
        ("yes", Some("--no-trust"), false, false, false, false),
        ("yes", None, true, false, false, false),
        ("yes", None, false, true, false, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let workspace = root.path().join("workspace");
        let local = workspace.join(".pi");
        let log = root.path().join("launches");
        let session = root.path().join("session.jsonl");
        let private = root.path().join("private-session-probe");
        let user_extensions = agent.join("extensions");
        std::fs::create_dir_all(&user_extensions).unwrap();
        for directory in [&agent, &user_extensions] {
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        std::fs::create_dir_all(local.join("extensions")).unwrap();
        std::fs::write(&log, "").unwrap();
        std::fs::write(&private, "private session data\n").unwrap();
        std::fs::write(local.join("input"), "workspace file\n").unwrap();
        let canonical = workspace.canonicalize().unwrap();
        let trust_path = agent.join("trust.json");
        let native_trust = agent.join("native-project-trust.json");
        if malformed_native {
            std::fs::write(&native_trust, b"{").unwrap();
        }
        if saved {
            std::fs::write(
                &trust_path,
                json!({(canonical.to_string_lossy()): false}).to_string(),
            )
            .unwrap();
        }
        let voter = agent.join("extensions/voter");
        let voter_description = json!({
            "id":"voter", "dependencies":[], "commands":["confirm"], "tools":[]
        });
        let mut vote_response = voter_description.clone();
        if vote == "error" {
            vote_response["project_trust_error"] = json!("fixture runtime error");
        } else {
            vote_response["project_trust"] =
                json!({"trusted":vote, "remember":vote == "no" || malformed_native});
        }
        let envelope = |value| json!({"version":1, "response":{"Ok":value}});
        let bytes = format!(
            r#"#!/bin/bash
IFS= read -r request || :
case "$request" in
  *'"project_trust":{{'*)
    [[ -z "$PI_TEST_TRUST_LOG" ]] || exit 10
    case "$request" in *'"session"'*) exit 11 ;; esac
    case "$request" in *'{workspace}'*) ;; *) exit 12 ;; esac
    if IFS= read -r _ < '{private}'; then exit 13; fi
    if IFS= read -r _ < '{input}'; then exit 14; fi
    if IFS= read -r _ <&9; then exit 15; fi
    printf '%s\n' '{vote_response}' ;;
  *'"type":"describe"'*)
    printf 'voter-describe\n' >> "$PI_TEST_TRUST_LOG"
    printf '%s\n' '{description}' ;;
  *'"type":"command"'*)
    printf 'worker-command\n' >> "$PI_TEST_TRUST_LOG"
    case "$0" in /private/tmp/pi-trust-*/voter)
      printf 'worker-staged\n' >> "$PI_TEST_TRUST_LOG" ;;
    esac
    printf '%s\n' '{{"version":1,"response":{{"Err":"fixture registration reached worker"}}}}' ;;
  *) printf '%s\n' '{{"version":1,"response":{{"Ok":null}}}}' ;;
esac
"#,
            workspace = canonical.display(),
            private = private.display(),
            input = local.join("input").display(),
            vote_response = envelope(vote_response),
            description = envelope(voter_description),
        );
        let digest = format!("{:x}", Sha256::digest(bytes.as_bytes()));
        std::fs::write(&voter, bytes).unwrap();
        std::fs::set_permissions(&voter, std::fs::Permissions::from_mode(0o700)).unwrap();
        let project = local.join("extensions/project");
        let project_description =
            json!({"id":"project", "dependencies":[], "commands":[], "tools":[]});
        let mut project_vote = project_description.clone();
        project_vote["project_trust"] = json!({"trusted":"yes", "remember":true});
        let project_bytes = format!(
            r#"#!/bin/bash
IFS= read -r request || :
case "$request" in
  *'"project_trust":{{'*) printf '%s\n' '{project_vote}' ;;
  *'"type":"describe"'*)
    printf 'project-describe\n' >> "$PI_TEST_TRUST_LOG"
    printf '%s\n' '{project_description}' ;;
  *) printf '%s\n' '{{"version":1,"response":{{"Ok":null}}}}' ;;
esac
"#,
            project_vote = envelope(project_vote),
            project_description = envelope(project_description),
        );
        let project_digest = format!("{:x}", Sha256::digest(project_bytes.as_bytes()));
        std::fs::write(&project, project_bytes).unwrap();
        std::fs::set_permissions(&project, std::fs::Permissions::from_mode(0o700)).unwrap();
        symlink(&project, agent.join("extensions/workspace-alias")).unwrap();
        let mcp = local.join("mcp");
        std::fs::write(
            &mcp,
            "#!/bin/bash\nprintf 'project-mcp\\n' >> \"$PI_TEST_TRUST_LOG\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&mcp, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(
            local.join("mcp.json"),
            json!({"mcpServers":{"fixture":{"command":mcp}}}).to_string(),
        )
        .unwrap();
        std::fs::write(
            local.join("settings.json"),
            json!({"packages":[voter]}).to_string(),
        )
        .unwrap();
        let settings_path = agent.join("settings.json");
        std::fs::write(
            &settings_path,
            json!({
                "extensions":["extensions/workspace-alias", "extensions/voter"],
                "projectTrustExtensions":[
                    {"path":"extensions/voter","id":"voter","sha256":digest},
                    {"path":"extensions/workspace-alias","id":"project","sha256":project_digest}
                ]
            })
            .to_string(),
        )
        .unwrap();

        std::fs::set_permissions(&settings_path, std::fs::Permissions::from_mode(0o600)).unwrap();

        let inherited = File::open(&private).unwrap();
        let inherited_fd = inherited.as_raw_fd();
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        unsafe {
            command.pre_exec(move || {
                if libc::dup2(inherited_fd, 9) < 0 || libc::fcntl(9, libc::F_SETFD, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        command
            .current_dir(&workspace)
            .env("PI_RS_HOME", &agent)
            .env("PI_TEST_TRUST_LOG", &log)
            .env("TERM", "xterm-256color")
            .args(["--offline", "--tui-mode", "fullscreen", "--session"])
            .arg(&session)
            .args(explicit);
        let (mut master, _slave, _process) = spawn_child_pty(&mut command);
        output_until(&mut master, |text| {
            if fallback {
                text.contains("Load project configuration?")
                    && (vote != "error" || text.contains("fixture runtime error"))
                    && (!malformed_native
                        || text.contains("Cannot remember native project trust vote:"))
            } else {
                assert!(
                    !text.contains("Load project configuration?"),
                    "unexpected fallback for {vote}: {text}"
                );
                text.contains("Enter to send")
            }
        });
        if fallback {
            assert_eq!(std::fs::read_to_string(&log).unwrap(), "");
            assert!(!trust_path.exists());
            master.write_all(b"\x1b[B\r").unwrap();
            output_until(&mut master, |text| {
                text.contains("Project configuration skipped")
            });
        }
        master.write_all(b"/extension voter confirm\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("fixture registration reached worker")
                && (!trusted
                    || std::fs::read_to_string(&log)
                        .is_ok_and(|record| record.contains("project-mcp")))
        });
        let log = std::fs::read_to_string(&log).unwrap();
        assert_eq!(
            log.matches("voter-describe").count(),
            usize::from(saved || explicit.is_some()),
            "{vote}: {log}"
        );
        assert_eq!(
            log.matches("project-describe").count(),
            usize::from(trusted),
            "{vote}: {log}"
        );
        assert_eq!(
            log.matches("project-mcp").count(),
            usize::from(trusted),
            "{vote}: {log}"
        );
        assert_eq!(log.matches("worker-command").count(), 1, "{vote}: {log}");
        assert_eq!(
            log.matches("worker-staged").count(),
            usize::from(!saved && explicit.is_none()),
            "{vote}: {log}"
        );
        assert_eq!(agent.join("packages/index.json").exists(), trusted);
        let remembered = vote == "no" && !saved && !fallback;
        if remembered {
            let decisions: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&native_trust).unwrap()).unwrap();
            let decision = &decisions[canonical.to_string_lossy().as_ref()];
            assert_eq!(decision["trusted"], false);
            assert_eq!(decision["workspace"]["path"].as_str(), canonical.to_str());
            assert!(!trust_path.exists());
        } else if saved || fallback {
            let decisions: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&trust_path).unwrap()).unwrap();
            assert_eq!(decisions[canonical.to_string_lossy().as_ref()], false);
        } else {
            assert!(!trust_path.exists());
        }
        if malformed_native {
            assert_eq!(std::fs::read(&native_trust).unwrap(), b"{");
        } else if !remembered {
            assert!(!native_trust.exists());
        }
        if trusted {
            let rpc_log = root.path().join("rpc-launches");
            let mut rpc = Command::new(env!("CARGO_BIN_EXE_pi"))
                .current_dir(&workspace)
                .env("PI_RS_HOME", &agent)
                .env("PI_TEST_TRUST_LOG", &rpc_log)
                .args(["--offline", "--no-session", "--mode", "rpc"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            writeln!(
                rpc.stdin.take().unwrap(),
                "{}",
                json!({"id":"fixture","type":"get_commands"})
            )
            .unwrap();
            let rpc = rpc.wait_with_output().unwrap();
            assert!(
                rpc.status.success(),
                "{}",
                String::from_utf8_lossy(&rpc.stderr)
            );
            assert!(String::from_utf8_lossy(&rpc.stdout).contains(r#""id":"fixture""#));
            assert_eq!(
                std::fs::read_to_string(rpc_log).unwrap(),
                "voter-describe\n"
            );
            assert!(!trust_path.exists());
        }
    }
}

fn terminal_project_trust_prepares_deferred_packages_on_manual_approval() {
    assert_deferred_package_activation(PackageApproval::Initial);
}

fn terminal_project_trust_prepares_deferred_packages_on_trusted_resume() {
    assert_deferred_package_activation(PackageApproval::Saved);
}

fn terminal_project_trust_defers_cargo_only_resume_until_approval() {
    assert_deferred_package_activation(PackageApproval::OnResume);
}

enum PackageApproval {
    Initial,
    Saved,
    OnResume,
}

fn assert_deferred_package_activation(approval: PackageApproval) {
    let resume = !matches!(approval, PackageApproval::Initial);
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("project");
    let package = root.path().join("user-package");
    std::fs::create_dir(&agent).unwrap();
    std::fs::create_dir_all(workspace.join(".pi")).unwrap();
    std::fs::write(workspace.join(".pi/settings.json"), b"{}").unwrap();
    std::fs::create_dir_all(package.join("src")).unwrap();
    std::fs::create_dir_all(package.join("prompts")).unwrap();
    std::fs::write(package.join("prompts/approved-now.md"), "Activated").unwrap();
    std::fs::write(
        package.join("Cargo.toml"),
        "[package]\nname = 'manual-approval'\nversion = '0.1.0'\nedition = '2021'\n",
    )
    .unwrap();
    std::fs::write(package.join("src/lib.rs"), "pub fn fixture() {}").unwrap();
    std::fs::write(
        agent.join("settings.json"),
        serde_json::json!({"packages":[package]}).to_string(),
    )
    .unwrap();
    let destination = root.path().join("destination");
    let journal = root.path().join("destination.jsonl");
    let build_context = root.path().join("package-build-context");
    if resume {
        // No .pi directory exists here. The worker must validate the snapshot
        // against the admitted directory even when the session uses an alias.
        let alias = root.path().join("alias");
        std::fs::create_dir(&destination).unwrap();
        std::os::unix::fs::symlink(&destination, &alias).unwrap();
        for (directory, context) in [(&workspace, "startup"), (&destination, "destination")] {
            let cargo = directory.join(".cargo");
            std::fs::create_dir(&cargo).unwrap();
            std::fs::write(
                cargo.join("config.toml"),
                format!("[env]\nPI_TEST_PACKAGE_BUILD_CONTEXT = '{context}'\n"),
            )
            .unwrap();
        }
        std::fs::write(
            package.join("build.rs"),
            r#"fn main() {
    let path = std::env::var_os("PI_TEST_PACKAGE_BUILD_CONTEXT_FILE").unwrap();
    let context = std::env::var("PI_TEST_PACKAGE_BUILD_CONTEXT")
        .unwrap_or_else(|_| "<unset>".into());
    std::fs::write(path, context).unwrap();
}
"#,
        )
        .unwrap();
        let mut session = pi_rs::Session::open(&journal).unwrap();
        session.set_working_directory(&alias).unwrap();
        session
            .append_user_with_images("resume-ready".into(), vec![], None)
            .unwrap();
        if matches!(approval, PackageApproval::Saved) {
            std::fs::write(
                agent.join("trust.json"),
                serde_json::json!({(destination.canonicalize().unwrap().to_str().unwrap()): true})
                    .to_string(),
            )
            .unwrap();
        }
    }
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(&workspace)
        .env("PI_RS_HOME", &agent)
        .env("TERM", "xterm-256color")
        .args(["--offline", "--tui-mode", "fullscreen", "--session"])
        .arg(root.path().join("session.jsonl"));
    if resume {
        command
            .env("PI_TEST_PACKAGE_BUILD_CONTEXT_FILE", &build_context)
            .env_remove("PI_TEST_PACKAGE_BUILD_CONTEXT");
    }
    let (mut master, _slave, _process) = spawn_child_pty(&mut command);
    output_until(&mut master, |text| {
        text.contains("Load project configuration?")
    });
    let index = agent.join("packages/index.json");
    assert!(!index.exists());
    let ready = if resume {
        master.write_all(b"\x1b[B\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Project configuration skipped")
        });
        assert!(!index.exists());
        assert!(!build_context.exists());
        write!(master, "/resume {}\r", journal.display()).unwrap();
        if matches!(approval, PackageApproval::OnResume) {
            output_until(&mut master, |text| {
                text.contains("Load project configuration?") || index.exists()
            });
            assert!(!index.exists());
            assert!(!build_context.exists());
            master.write_all(b"\r").unwrap();
            "Project configuration trusted"
        } else {
            "resume-ready"
        }
    } else {
        master.write_all(b"\r").unwrap();
        "Project configuration trusted"
    };
    output_until_with_timeout(&mut master, Duration::from_secs(60), |text| {
        text.contains(ready) && index.is_file()
    });
    if resume {
        // The index is published after the build script has recorded Cargo's config.
        assert_eq!(
            std::fs::read_to_string(&build_context).unwrap(),
            "destination",
            "deferred package build after /resume must use the destination Cargo configuration"
        );
    }
    master.write_all(b"/prompts\r").unwrap();
    output_until(&mut master, |text| text.contains("/approved-now"));
    if resume {
        master.write_all(b"/mcp\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("No MCP servers configured.")
        });
    }
}

fn terminal_project_trust_routes_around_a_malformed_native_store() {
    for default in [None, Some("never")] {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let workspace = root.path().join("workspace");
        let native = agent.join("native-project-trust.json");
        let legacy = agent.join("trust.json");
        std::fs::create_dir(&agent).unwrap();
        std::fs::create_dir_all(workspace.join(".pi")).unwrap();
        std::fs::write(workspace.join(".pi/settings.json"), b"{}").unwrap();
        std::fs::write(&native, b"{").unwrap();
        if let Some(default) = default {
            std::fs::write(
                agent.join("settings.json"),
                serde_json::json!({"defaultProjectTrust":default}).to_string(),
            )
            .unwrap();
        }

        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(&workspace)
            .env("PI_RS_HOME", &agent)
            .env("TERM", "xterm-256color")
            .args(["--offline", "--tui-mode", "fullscreen", "--session"])
            .arg(root.path().join("session.jsonl"));
        let (mut master, _slave, _process) = spawn_child_pty(&mut command);
        if default.is_none() {
            output_until(&mut master, |text| {
                text.contains("Load project configuration?")
            });
            assert!(!legacy.exists());
            master.write_all(b"\x1b[B\r").unwrap();
            output_until(&mut master, |text| {
                text.contains("Project configuration skipped")
            });
            let decisions: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&legacy).unwrap()).unwrap();
            assert_eq!(
                decisions[workspace.canonicalize().unwrap().to_str().unwrap()],
                false
            );
        } else {
            output_until(&mut master, |text| {
                assert!(!text.contains("Load project configuration?"), "{text}");
                text.contains("Enter to send")
            });
            assert!(!legacy.exists());
        }
        assert_eq!(std::fs::read(&native).unwrap(), b"{");
    }
}

fn package_config_picker_saves_only_the_selected_scope() {
    let temp = tempfile::tempdir().unwrap();
    let agent = temp.path().join("agent");
    let workspace = temp.path().join("workspace");
    let user_themes = temp.path().join("user-package/themes");
    let project_themes = workspace.join("project-package/themes");
    for directory in [
        &agent,
        &workspace.join(".pi"),
        &user_themes,
        &project_themes,
    ] {
        std::fs::create_dir_all(directory).unwrap();
    }
    std::fs::write(
        user_themes.parent().unwrap().join("package.json"),
        r#"{"name":"fixture-user-package","pi":{"themes":["themes"]}}"#,
    )
    .unwrap();
    let mut fixture_theme: serde_json::Value =
        serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
    fixture_theme["name"] = "fixture-paint".into();
    fixture_theme["colors"]["success"] = "#19324b".into();
    let theme = serde_json::to_vec(&fixture_theme).unwrap();
    for (path, bytes) in [
        (user_themes.join("fixture-paint.json"), theme.as_slice()),
        (
            user_themes.join("theme-a.json"),
            include_bytes!("../assets/themes/dark.json").as_slice(),
        ),
        (
            user_themes.join("theme-b.json"),
            include_bytes!("../assets/themes/light.json").as_slice(),
        ),
        (
            project_themes.join("private.json"),
            include_bytes!("../assets/themes/light.json").as_slice(),
        ),
    ] {
        std::fs::write(path, bytes).unwrap();
    }
    let user_path = agent.join("settings.json");
    let project_path = workspace.join(".pi/settings.json");
    let trust_path = agent.join("trust.json");
    let user_original = serde_json::json!({
        "theme": "fixture-paint",
        "terminal": {"trueColor": true},
        "packages": [{
            "source": "../user-package",
            "themes": ["themes/*.json", "-themes/theme-b.json"],
            "prompts": ["!*"],
            "extra": "keep"
        }]
    });
    let project_original = serde_json::json!({
        "packages": ["../project-package"],
        "editorPaddingX": 2
    });
    let trust_original = serde_json::to_vec(&std::collections::BTreeMap::from([(
        workspace.canonicalize().unwrap(),
        false,
    )]))
    .unwrap();
    std::fs::write(&user_path, serde_json::to_vec(&user_original).unwrap()).unwrap();
    std::fs::write(
        &project_path,
        serde_json::to_vec(&project_original).unwrap(),
    )
    .unwrap();
    std::fs::write(&trust_path, &trust_original).unwrap();
    std::fs::write(
        agent.join("keybindings.json"),
        r#"{"tui.select.down":["ctrl+n"]}"#,
    )
    .unwrap();
    std::fs::write(agent.join("models.json"), "{invalid").unwrap();
    let ansi = regex::Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]").unwrap();
    let selected_row = |frame: &str, row: &str| {
        ansi.replace_all(frame, "")
            .contains(&format!(">     {row}"))
    };
    let command = || package_config_command(&workspace, &agent);
    let read = |path: &std::path::Path| -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    };

    let mut process = spawn_package_config(&mut command(), 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        frame.contains("Global Resources")
            && frame.contains("\x1b[38;2;25;50;75m")
            && frame.contains("theme-b.json")
            && !frame.contains("private.json")
            && !frame.contains("switch mode")
    });
    master.write_all(b"theme-").unwrap();
    output_until(master, |frame| {
        selected_row(frame, "[x] theme-a.json") && frame.contains("> theme-")
    });
    master.write_all(b" ").unwrap();
    output_until(master, |frame| selected_row(frame, "[ ] theme-a.json"));
    master.write_all(b"\x0e").unwrap(); // Remapped Select Down.
    output_until(master, |frame| selected_row(frame, "[ ] theme-b.json"));
    master.write_all(b"\x1b[D").unwrap(); // Cursor movement keeps the selected row.
    output_until(master, |frame| selected_row(frame, "[ ] theme-b.json"));
    master.write_all(b" ").unwrap();
    output_until(master, |frame| selected_row(frame, "[x] theme-b.json"));
    master.write_all(b"\x1b").unwrap();
    output_until(master, |frame| frame.contains("\x1b[?1049l"));
    wait_package_config_exit(process, true);
    let mut user_expected = user_original;
    user_expected["packages"][0]["themes"] = serde_json::json!([
        "themes/*.json",
        "-themes/theme-a.json",
        "+themes/theme-b.json"
    ]);
    assert_eq!(read(&user_path), user_expected);
    assert_eq!(read(&project_path), project_original);

    let mut process = spawn_package_config(command().arg("--local"), 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| frame.contains("Project is not trusted"));
    wait_package_config_exit(process, false);

    let mut project_seeded = project_original.clone();
    project_seeded["packages"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "source": user_themes.parent().unwrap(),
            "autoload": false,
            "themes": ["!themes/theme-b.json"]
        }));
    std::fs::write(&project_path, serde_json::to_vec(&project_seeded).unwrap()).unwrap();

    let mut process = spawn_package_config(command().args(["-l", "-a"]), 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        frame.contains("Project Local Resources") && frame.contains("private.json")
    });
    master.write_all(b"theme-b").unwrap();
    output_until(master, |frame| selected_row(frame, "[-] theme-b.json"));
    master.write_all(b" ").unwrap();
    output_until(master, |frame| selected_row(frame, "[+] theme-b.json"));
    let project_loaded = read(&project_path);
    assert_eq!(
        project_loaded["packages"][1]["themes"],
        serde_json::json!(["+themes/theme-b.json"])
    );
    master.write_all(b" ").unwrap();
    output_until(master, |frame| selected_row(frame, "[x] theme-b.json"));
    assert_eq!(read(&project_path), project_original);
    master.write_all(b" ").unwrap();
    output_until(master, |frame| selected_row(frame, "[-] theme-b.json"));
    let project_unloaded = read(&project_path);
    let delta = &project_unloaded["packages"][1];
    assert_eq!(delta["autoload"], false);
    assert_eq!(delta["themes"], serde_json::json!(["-themes/theme-b.json"]));
    assert_eq!(read(&user_path), user_expected);
    master.write_all(b"\r").unwrap();
    output_until(master, |frame| selected_row(frame, "[+] theme-b.json"));
    master.write_all(b" ").unwrap();
    output_until(master, |frame| selected_row(frame, "[x] theme-b.json"));
    master.write_all(b"\t").unwrap();
    output_until(master, |frame| {
        frame.contains("Global Resources") && selected_row(frame, "[x] theme-b.json")
    });
    master.write_all(b"\x03").unwrap();
    output_until(master, |frame| frame.contains("\x1b[?1049l"));
    wait_package_config_exit(process, true);
    assert_eq!(read(&user_path), user_expected);
    assert_eq!(read(&project_path), project_original);
    assert_eq!(std::fs::read(trust_path).unwrap(), trust_original);
    assert!(!agent.join("sessions").exists());
    assert!(!agent.join("packages/index.json").exists());
    assert!(!agent.join("auth.json").exists());
}

fn package_config_picker_saves_only_with_a_visible_selection() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    std::fs::create_dir_all(root.path().join("package/themes")).unwrap();
    std::fs::write(root.path().join("package/themes/a.json"), "{}").unwrap();
    std::fs::create_dir(&agent).unwrap();
    std::fs::create_dir(&workspace).unwrap();
    let settings = agent.join("settings.json");
    let original = r#"{"packages":["../package"]}"#;
    std::fs::write(&settings, original).unwrap();

    let command = || package_config_command(&workspace, &agent);
    let mut process = spawn_package_config(&mut command(), 1, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| frame.contains("Terminal too small"));
    master.write_all(b" \x03").unwrap();
    output_until(master, |frame| frame.contains("\x1b[?1049l"));
    wait_package_config_exit(process, true);
    assert_eq!(std::fs::read_to_string(&settings).unwrap(), original);

    let ansi = regex::Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]").unwrap();
    let selected_row = |frame: &str, row: &str| {
        ansi.replace_all(frame, "")
            .contains(&format!(">     {row}"))
    };
    let mut process = spawn_package_config(&mut command(), 8, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        selected_row(frame, "[x] a.json") && ansi.replace_all(frame, "").contains("Global > ")
    });
    master.write_all(b"\r").unwrap();
    output_until(master, |frame| selected_row(frame, "[ ] a.json"));
    master.write_all(b"\x03").unwrap();
    output_until(master, |frame| frame.contains("\x1b[?1049l"));
    wait_package_config_exit(process, true);
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(settings).unwrap()).unwrap();
    assert_eq!(
        saved["packages"][0]["themes"],
        serde_json::json!(["-themes/a.json"])
    );
}

fn package_config_picker_edits_the_winning_package_for_a_shared_path() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    let inner = root.path().join("outer/inner");
    std::fs::create_dir_all(inner.join("themes")).unwrap();
    std::fs::create_dir_all(workspace.join(".pi")).unwrap();
    std::fs::create_dir(&agent).unwrap();
    std::fs::write(inner.join("themes/shared.json"), "{}").unwrap();
    std::fs::write(
        root.path().join("outer/package.json"),
        r#"{"pi":{"themes":["inner/themes/shared.json"]}}"#,
    )
    .unwrap();
    let user_path = agent.join("settings.json");
    let user_settings = r#"{"packages":["../outer"]}"#;
    std::fs::write(&user_path, user_settings).unwrap();
    let project_path = workspace.join(".pi/settings.json");
    std::fs::write(&project_path, r#"{"packages":["../../outer/inner"]}"#).unwrap();

    let mut command = package_config_command(&workspace, &agent);
    let mut process = spawn_package_config(command.args(["--local", "--approve"]), 32, 110);
    let master = process.master.as_mut().unwrap();
    let ansi = regex::Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]").unwrap();
    output_until(master, |frame| {
        let frame = ansi.replace_all(frame, "");
        frame.contains("../../outer/inner (project)") && frame.contains(">     [x] shared.json")
    });
    master.write_all(b" ").unwrap();
    output_until(master, |frame| {
        ansi.replace_all(frame, "")
            .contains(">     [-] shared.json")
    });
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&project_path).unwrap()).unwrap();
    assert_eq!(
        saved,
        serde_json::json!({"packages": [{
            "source": "../../outer/inner",
            "themes": ["-themes/shared.json"]
        }]})
    );
    assert_eq!(std::fs::read_to_string(&user_path).unwrap(), user_settings);
    master.write_all(b"\t").unwrap();
    output_until(master, |frame| {
        let frame = ansi.replace_all(frame, "");
        frame.contains("../outer (user)") && frame.contains(">     [x] shared.json")
    });
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
}

fn package_config_picker_inherits_global_winner_for_a_shared_path() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    let themes = root.path().join("outer/inner/themes");
    std::fs::create_dir_all(&themes).unwrap();
    std::fs::create_dir_all(workspace.join(".pi")).unwrap();
    std::fs::create_dir(&agent).unwrap();
    std::fs::write(themes.join("shared.json"), "{}").unwrap();
    std::fs::write(themes.join("aaa.json"), "{}").unwrap();
    std::fs::write(
        root.path().join("outer/package.json"),
        r#"{"pi":{"themes":["inner/themes/aaa.json","inner/themes/shared.json"]}}"#,
    )
    .unwrap();
    let user_path = agent.join("settings.json");
    let global =
        r#"{"packages":["../outer",{"source":"../outer/inner","themes":["-themes/shared.json"]}]}"#;
    std::fs::write(&user_path, global).unwrap();
    let project_path = workspace.join(".pi/settings.json");
    std::fs::write(
        &project_path,
        r#"{"packages":[{"source":"../../outer/inner","autoload":false,"themes":["+themes/shared.json"]}]}"#,
    )
    .unwrap();

    let mut command = package_config_command(&workspace, &agent);
    command.args(["--local", "--approve"]);
    let ansi = regex::Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]").unwrap();
    let mut process = spawn_package_config(&mut command, 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        ansi.replace_all(frame, "")
            .contains(">     [x] aaa.json · ../outer (user)")
    });
    master.write_all(b"\x1b[B").unwrap();
    output_until(master, |frame| {
        ansi.replace_all(frame, "")
            .contains(">     [+] shared.json · ../outer/inner (user)")
    });
    master.write_all(b" ").unwrap();
    output_until(master, |frame| {
        ansi.replace_all(frame, "")
            .contains(">     [x] shared.json · ../outer (user)")
    });
    let read_project = || {
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(&project_path).unwrap()).unwrap()
    };
    assert_eq!(read_project(), serde_json::json!({"packages": []}));

    master.write_all(b" ").unwrap();
    output_until(master, |frame| {
        let frame = ansi.replace_all(frame, "");
        frame.contains(">     [-] shared.json · ../outer (user)") && frame.contains("[x] aaa.json")
    });
    let saved = read_project();
    assert_eq!(saved["packages"].as_array().unwrap().len(), 1);
    assert_eq!(
        saved["packages"][0]["source"],
        dunce::canonicalize(root.path().join("outer"))
            .unwrap()
            .to_str()
            .unwrap()
    );
    assert_eq!(saved["packages"][0]["autoload"], false);
    assert_eq!(
        saved["packages"][0]["themes"],
        serde_json::json!(["-inner/themes/shared.json"])
    );
    assert_eq!(std::fs::read_to_string(user_path).unwrap(), global);
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
}

fn package_config_picker_inherits_direct_extension_in_declaration_order() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    let extension = root.path().join("package/extensions/demo");
    std::fs::create_dir_all(extension.parent().unwrap()).unwrap();
    std::fs::create_dir_all(workspace.join(".pi")).unwrap();
    std::fs::create_dir(&agent).unwrap();
    std::fs::write(&extension, ui_extension_fixture_script("", "")).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o700)).unwrap();

    let user_path = agent.join("settings.json");
    let project_path = workspace.join(".pi/settings.json");
    let package = serde_json::json!({
        "source": "../package",
        "extensions": ["-extensions/demo"]
    });
    let direct = serde_json::json!("../package/extensions/demo");
    let project = serde_json::json!({"packages": [{
        "source": "../../package",
        "autoload": false,
        "extensions": ["+extensions/demo"]
    }]});
    let ansi = regex::Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]").unwrap();
    let read_project = || {
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(&project_path).unwrap()).unwrap()
    };
    for (direct_wins, packages) in [(true, [&direct, &package]), (false, [&package, &direct])] {
        std::fs::write(
            &user_path,
            serde_json::json!({"packages": packages}).to_string(),
        )
        .unwrap();
        std::fs::write(&project_path, project.to_string()).unwrap();
        let mut command = package_config_command(&workspace, &agent);
        let mut process = spawn_package_config(command.args(["--local", "--approve"]), 32, 110);
        let master = process.master.as_mut().unwrap();
        output_until(master, |frame| {
            ansi.replace_all(frame, "").contains(">     [+] demo")
        });

        master.write_all(b" ").unwrap();
        if direct_wins {
            output_until(master, |frame| frame.contains("No resources found"));
        } else {
            output_until(master, |frame| {
                ansi.replace_all(frame, "").contains(">     [-] demo")
            });
            assert_eq!(
                read_project()["packages"][0]["extensions"],
                serde_json::json!(["-extensions/demo"])
            );
            master.write_all(b" ").unwrap();
            output_until(master, |frame| {
                ansi.replace_all(frame, "").contains(">     [ ] demo")
            });
        }
        assert_eq!(read_project(), serde_json::json!({"packages": []}));
        master.write_all(b"\x03").unwrap();
        wait_package_config_exit(process, true);
    }
}

fn package_config_picker_clears_override_without_reactivating_duplicate_source() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    let themes = root.path().join("package/themes");
    for directory in [&agent, &workspace.join(".pi"), &themes] {
        std::fs::create_dir_all(directory).unwrap();
    }
    for name in ["a.json", "b.json"] {
        std::fs::write(themes.join(name), "{}").unwrap();
    }
    let user_settings = r#"{"packages":["../package"]}"#;
    let user_path = agent.join("settings.json");
    std::fs::write(&user_path, user_settings).unwrap();
    let project_path = workspace.join(".pi/settings.json");
    let shadowed = serde_json::json!({
        "source": "../.././package",
        "themes": ["-themes/b.json"]
    });
    let project = serde_json::json!({"packages": [&shadowed, {
        "source": "../../package",
        "autoload": false,
        "themes": ["+themes/a.json"]
    }]});
    std::fs::write(&project_path, project.to_string()).unwrap();
    let read_project = || {
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(&project_path).unwrap()).unwrap()
    };

    let mut command = package_config_command(&workspace, &agent);
    let mut process = spawn_package_config(command.args(["--local", "--approve"]), 32, 110);
    let master = process.master.as_mut().unwrap();
    let shows = |frame: &str, selected: &str| {
        let frame = strip_sgr(frame);
        frame.contains(&format!(">     {selected} a.json")) && frame.contains("[x] b.json")
    };
    output_until(master, |frame| shows(frame, "[+]"));
    master.write_all(b" ").unwrap();
    output_until(master, |frame| shows(frame, "[x]"));
    assert_eq!(
        read_project(),
        serde_json::json!({"packages": [&shadowed, {
            "source": "../../package",
            "autoload": false
        }]})
    );
    master.write_all(b" ").unwrap();
    output_until(master, |frame| shows(frame, "[-]"));
    assert_eq!(
        read_project(),
        serde_json::json!({"packages": [&shadowed, {
            "source": "../../package",
            "autoload": false,
            "themes": ["-themes/a.json"]
        }]})
    );
    assert_eq!(std::fs::read_to_string(user_path).unwrap(), user_settings);
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
}

fn package_config_picker_resolves_symlinked_resources_by_real_path() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    let project_themes = workspace.join("project-package/themes");
    let alias_themes = root.path().join("z-alias/themes");
    let fallback_themes = root.path().join("a-fallback/themes");
    for directory in [
        &agent,
        &workspace.join(".pi"),
        &project_themes,
        &alias_themes,
        &fallback_themes,
    ] {
        std::fs::create_dir_all(directory).unwrap();
    }
    let shared = project_themes.join("shared.json");
    write_package_config_theme(&shared, "shared-fixture", "#19324b");
    write_package_config_theme(
        &fallback_themes.join("spare.json"),
        "shared-fixture",
        "#385470",
    );
    std::os::unix::fs::symlink(&shared, alias_themes.join("alias.json")).unwrap();
    std::fs::write(
        root.path().join("z-alias/package.json"),
        r#"{"pi":{"themes":["themes/alias.json"]}}"#,
    )
    .unwrap();
    let user_path = agent.join("settings.json");
    let user_settings = r#"{"theme":"shared-fixture","terminal":{"trueColor":true},"packages":["../z-alias","../a-fallback"]}"#;
    std::fs::write(&user_path, user_settings).unwrap();
    let project_path = workspace.join(".pi/settings.json");
    let project_settings = |themes: Option<&str>| {
        let mut package = serde_json::json!({"source":"../project-package","autoload":false});
        if let Some(pattern) = themes {
            package["themes"] = serde_json::json!([pattern]);
        }
        serde_json::json!({"packages":[package]})
    };
    let read_project = || {
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(&project_path).unwrap()).unwrap()
    };
    std::fs::write(
        &project_path,
        project_settings(Some("-themes/shared.json")).to_string(),
    )
    .unwrap();
    let mut command = package_config_command(&workspace, &agent);
    command.args(["--local", "--approve"]);

    let mut process = spawn_package_config(&mut command, 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        let plain = strip_sgr(frame);
        plain.contains(">     [x] spare.json")
            && plain.contains("[-] shared.json")
            && !plain.contains("alias.json")
            && frame.contains("\x1b[38;2;56;84;112m")
    });
    master.write_all(b"\x1b[B").unwrap();
    output_until(master, |frame| {
        strip_sgr(frame).contains(">     [-] shared.json")
    });
    master.write_all(b" ").unwrap();
    output_until(master, |frame| {
        strip_sgr(frame).contains(">     [+] shared.json")
    });
    assert_eq!(
        read_project(),
        project_settings(Some("+themes/shared.json"))
    );
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);

    let mut process = spawn_package_config(&mut command, 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        strip_sgr(frame).contains(">     [x] spare.json") && frame.contains("\x1b[38;2;25;50;75m")
    });
    master.write_all(b"\x1b[B").unwrap();
    output_until(master, |frame| {
        strip_sgr(frame).contains(">     [+] shared.json")
    });
    master.write_all(b" ").unwrap();
    output_until(master, |frame| {
        let plain = strip_sgr(frame);
        plain.contains(">     [x] alias.json · ../z-alias (user)") && !plain.contains("shared.json")
    });
    assert_eq!(read_project(), project_settings(None));
    assert_eq!(std::fs::read_to_string(user_path).unwrap(), user_settings);
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
}

fn package_config_picker_toggles_all_aliases_of_the_selected_theme() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    let package = workspace.join("package");
    let themes = package.join("themes");
    for directory in [&agent, &workspace.join(".pi"), &themes] {
        std::fs::create_dir_all(directory).unwrap();
    }
    let original = themes.join("a.json");
    write_package_config_theme(&original, "alias-fixture", "#19324b");
    std::os::unix::fs::symlink(&original, themes.join("b.json")).unwrap();
    write_package_config_theme(&themes.join("peer.json"), "alias-fixture", "#385470");
    std::fs::write(
        package.join("package.json"),
        r#"{"pi":{"themes":["themes/b.json","themes/a.json","themes/peer.json"]}}"#,
    )
    .unwrap();
    std::fs::write(
        agent.join("settings.json"),
        r#"{"theme":"alias-fixture","terminal":{"trueColor":true}}"#,
    )
    .unwrap();
    let project = workspace.join(".pi/settings.json");
    std::fs::write(
        &project,
        r#"{"packages":[{"source":"../package","autoload":false,"themes":["+themes/a.json","themes/*.json"]}]}"#,
    )
    .unwrap();
    let patterns = || {
        let settings: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&project).unwrap()).unwrap();
        settings["packages"][0]["themes"].clone()
    };

    let mut command = package_config_command(&workspace, &agent);
    command.args(["--local", "--approve"]);
    let mut process = spawn_package_config(&mut command, 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        let plain = strip_sgr(frame);
        plain.contains(">     [x] a.json")
            && plain.contains("[x] peer.json")
            && !plain.contains("b.json")
            && frame.contains("\x1b[38;2;25;50;75m")
    });
    master.write_all(b" ").unwrap();
    let shows_unload = |frame: &str| {
        let plain = strip_sgr(frame);
        plain.contains(">     [-] b.json")
            && plain.contains("[x] peer.json")
            && !plain.contains("a.json")
    };
    output_until(master, shows_unload);
    assert_eq!(
        patterns(),
        serde_json::json!(["themes/*.json", "-themes/b.json", "-themes/a.json"])
    );
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);

    let mut process = spawn_package_config(&mut command, 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        shows_unload(frame)
            && frame.contains("\x1b[38;2;56;84;112m")
            && !frame.contains("\x1b[38;2;25;50;75m")
    });
    master.write_all(b" ").unwrap();
    output_until(master, |frame| {
        strip_sgr(frame).contains(">     [+] b.json")
    });
    master.write_all(b" ").unwrap();
    output_until(master, |frame| {
        let plain = strip_sgr(frame);
        plain.contains(">     [x] b.json") && plain.contains("[x] peer.json")
    });
    assert_eq!(patterns(), serde_json::json!(["themes/*.json"]));
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
}

fn package_config_picker_keeps_disabled_auto_theme_from_loading_through_aliases() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let user_themes = agent.join("themes");
    let workspace = root.path().join("workspace");
    let project_themes = workspace.join(".pi/themes");
    let package = root.path().join("package");
    let package_themes = package.join("themes");
    for directory in [&user_themes, &project_themes, &package_themes] {
        std::fs::create_dir_all(directory).unwrap();
    }
    let shared = project_themes.join("shared.json");
    write_package_config_theme(&shared, "auto-alias-fixture", "#19324b");
    std::os::unix::fs::symlink(&shared, user_themes.join("user-alias.json")).unwrap();
    std::os::unix::fs::symlink(&shared, package_themes.join("package-alias.json")).unwrap();
    write_package_config_theme(
        &package_themes.join("peer.json"),
        "auto-alias-fixture",
        "#385470",
    );
    std::fs::write(
        package.join("package.json"),
        r#"{"pi":{"themes":["themes/package-alias.json","themes/peer.json"]}}"#,
    )
    .unwrap();
    std::fs::write(
        agent.join("settings.json"),
        r#"{"theme":"auto-alias-fixture","terminal":{"trueColor":true},"packages":["../package"]}"#,
    )
    .unwrap();
    std::fs::write(
        workspace.join(".pi/settings.json"),
        r#"{"themes":["-themes/shared.json"]}"#,
    )
    .unwrap();

    let mut command = package_config_command(&workspace, &agent);
    let mut process = spawn_package_config(command.arg("--approve"), 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        let plain = strip_sgr(frame);
        plain.contains("[x] peer.json")
            && frame.contains("\x1b[38;2;56;84;112m")
            && !frame.contains("\x1b[38;2;25;50;75m")
    });
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
}

fn package_config_picker_uses_startup_order_for_same_named_themes() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    std::fs::create_dir(&agent).unwrap();
    std::fs::create_dir(&workspace).unwrap();
    for (package, file, color) in [
        ("z-package", "first.json", "#19324b"),
        ("a-package", "second.json", "#385470"),
    ] {
        let themes = root.path().join(package).join("themes");
        std::fs::create_dir_all(&themes).unwrap();
        write_package_config_theme(&themes.join(file), "ordered-fixture", color);
    }
    let settings = agent.join("settings.json");
    let original = r#"{"theme":"ordered-fixture","terminal":{"trueColor":true},"packages":["../z-package","../a-package"]}"#;
    std::fs::write(&settings, original).unwrap();

    let mut command = package_config_command(&workspace, &agent);
    let mut process = spawn_package_config(&mut command, 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        let plain = strip_sgr(frame);
        plain.contains(">     [x] second.json")
            && plain.contains("[x] first.json")
            && frame.contains("\x1b[38;2;25;50;75m")
            && !frame.contains("\x1b[38;2;56;84;112m")
    });
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
    assert_eq!(std::fs::read_to_string(settings).unwrap(), original);
}

fn write_package_config_theme(path: &std::path::Path, name: &str, text_color: &str) {
    let mut theme: serde_json::Value =
        serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
    theme["name"] = name.into();
    theme["colors"]["text"] = text_color.into();
    std::fs::write(path, serde_json::to_vec(&theme).unwrap()).unwrap();
}

fn package_config_picker_shows_winning_project_pattern() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    let themes = root.path().join("package/themes");
    std::fs::create_dir_all(&themes).unwrap();
    std::fs::create_dir_all(workspace.join(".pi")).unwrap();
    std::fs::create_dir(&agent).unwrap();
    for name in ["peer.json", "shared.json"] {
        std::fs::write(themes.join(name), "{}").unwrap();
    }
    std::fs::write(
        agent.join("settings.json"),
        r#"{"packages":[{"source":"../package","themes":["-themes/shared.json"]}]}"#,
    )
    .unwrap();
    let project_path = workspace.join(".pi/settings.json");
    std::fs::write(
        &project_path,
        r#"{"packages":[{"source":"../../package","autoload":false,"themes":["-themes/shared.json","themes/*.json"]}]}"#,
    ).unwrap();
    let read_rules = || {
        let project: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&project_path).unwrap()).unwrap();
        project["packages"][0]["themes"].clone()
    };
    let mut command = package_config_command(&workspace, &agent);
    let mut process = spawn_package_config(command.args(["--local", "--approve"]), 32, 200);
    let master = process.master.as_mut().unwrap();
    let ansi = regex::Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]").unwrap();
    output_until(master, |frame| {
        ansi.replace_all(frame, "").contains(">     [x] peer.json")
    });
    master.write_all(b"\x1b[B").unwrap();
    output_until(master, |frame| {
        let frame = ansi.replace_all(frame, "");
        frame.contains(">     [x] shared.json") && frame.contains("project filter")
    });
    for (checkbox, rules) in [
        (
            "[-]",
            serde_json::json!(["themes/*.json", "-themes/shared.json"]),
        ),
        (
            "[+]",
            serde_json::json!(["themes/*.json", "+themes/shared.json"]),
        ),
        ("[x]", serde_json::json!(["themes/*.json"])),
    ] {
        master.write_all(b" ").unwrap();
        output_until(master, |frame| {
            let frame = ansi.replace_all(frame, "");
            frame.contains(&format!(">     {checkbox} shared.json"))
                && frame.contains("[x] peer.json")
        });
        assert_eq!(read_rules(), rules);
    }
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
}

fn package_config_picker_inherits_a_project_empty_allowlist() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    let themes = workspace.join("package/themes");
    std::fs::create_dir_all(&themes).unwrap();
    std::fs::create_dir(workspace.join(".pi")).unwrap();
    std::fs::create_dir(&agent).unwrap();
    for name in ["a.json", "b.json"] {
        std::fs::write(themes.join(name), "{}").unwrap();
    }
    let settings = workspace.join(".pi/settings.json");
    let original = serde_json::json!({"packages": [{
        "source": "../package",
        "themes": [],
        "extra": "keep"
    }]});
    std::fs::write(&settings, serde_json::to_vec(&original).unwrap()).unwrap();
    let read =
        || serde_json::from_slice::<serde_json::Value>(&std::fs::read(&settings).unwrap()).unwrap();

    let mut command = package_config_command(&workspace, &agent);
    let mut process = spawn_package_config(command.args(["--local", "--approve"]), 32, 110);
    let master = process.master.as_mut().unwrap();
    let ansi = regex::Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]").unwrap();
    let shows = |frame: &str, selected: &str| {
        let frame = ansi.replace_all(frame, "");
        frame.contains(&format!(">     {selected} a.json")) && frame.contains("[ ] b.json")
    };
    output_until(master, |frame| shows(frame, "[ ]"));
    for (checkbox, selector) in [("[+]", "+themes/a.json"), ("[-]", "-themes/a.json")] {
        master.write_all(b" ").unwrap();
        output_until(master, |frame| shows(frame, checkbox));
        let filters = read()["packages"][0]["themes"].as_array().unwrap().clone();
        assert_eq!(filters.len(), 2);
        assert_eq!(filters[1], serde_json::json!(selector));
    }
    master.write_all(b" ").unwrap();
    output_until(master, |frame| shows(frame, "[ ]"));
    assert_eq!(read(), original);
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);

    std::fs::write(themes.join("c.json"), "{}").unwrap();
    let mut process = spawn_package_config(&mut command, 32, 110);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        let plain = ansi.replace_all(frame, "");
        shows(frame, "[ ]") && plain.contains("[ ] c.json")
    });
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
}

fn package_config_picker_identifies_same_names_on_short_terminals() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    std::fs::create_dir(&agent).unwrap();
    std::fs::create_dir(&workspace).unwrap();
    for package in ["package-a", "package-b"] {
        let themes = root.path().join(package).join("themes");
        std::fs::create_dir_all(&themes).unwrap();
        std::fs::write(themes.join("dark.json"), "{}").unwrap();
    }
    let settings = agent.join("settings.json");
    let original = r#"{"packages":["../package-a","../package-b"]}"#;
    std::fs::write(&settings, original).unwrap();
    let ansi = regex::Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]").unwrap();

    let mut command = package_config_command(&workspace, &agent);
    let mut process = spawn_package_config(&mut command, 24, 20);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        ansi.replace_all(frame, "").contains(">     [x] dark.json")
    });
    master.write_all(b"\r").unwrap();
    output_until(master, |frame| frame.contains("Resize or filter"));
    assert_eq!(std::fs::read_to_string(&settings).unwrap(), original);
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);

    let mut process = spawn_package_config(&mut command, 2, 110);
    let master = process.master.as_mut().unwrap();
    let shows = |frame: &str, checkbox: &str, package: &str| {
        ansi.replace_all(frame, "")
            .contains(&format!(">     {checkbox} dark.json · ../{package} (user)"))
    };
    output_until(master, |frame| shows(frame, "[x]", "package-a"));
    master.write_all(b"\x1b[6~").unwrap(); // Page Down crosses package and kind headings.
    output_until(master, |frame| shows(frame, "[x]", "package-b"));
    master.write_all(b"\r").unwrap();
    output_until(master, |frame| shows(frame, "[ ]", "package-b"));
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&settings).unwrap()).unwrap();
    assert_eq!(
        saved,
        serde_json::json!({"packages": ["../package-a", {
            "source": "../package-b",
            "themes": ["-themes/dark.json"]
        }]})
    );
}

fn package_config_picker_identifies_selection_without_group_headings() {
    let root = tempfile::tempdir().unwrap();
    let agent = root.path().join("agent");
    let workspace = root.path().join("workspace");
    std::fs::create_dir(&agent).unwrap();
    std::fs::create_dir(&workspace).unwrap();
    let package_a = "package-with-a-long-common-prefix-a";
    let package_b = "package-with-a-long-common-prefix-b";
    for package in [package_a, package_b] {
        let themes = root.path().join(package).join("themes");
        std::fs::create_dir_all(&themes).unwrap();
        std::fs::write(themes.join("dark.json"), "{}").unwrap();
    }
    let settings = agent.join("settings.json");
    let first = format!("../{package_a}");
    let second = format!("../{package_b}");
    let original = serde_json::json!({"packages": [&first, &second]});
    let saved = serde_json::json!({"packages": [&first, {
        "source": &second,
        "themes": ["-themes/dark.json"]
    }]});
    let ansi = regex::Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]").unwrap();
    let shows = |frame: &str, checkbox: &str, package: &str| {
        ansi.replace_all(frame, "")
            .contains(&format!(">     {checkbox} dark.json · {package} (user)"))
    };
    let mut command = package_config_command(&workspace, &agent);

    // Across viewport sizes, the selected row identifies its own package.
    for height in [13, 16, 32] {
        std::fs::write(&settings, original.to_string()).unwrap();
        let mut process = spawn_package_config(&mut command, height, 110);
        let master = process.master.as_mut().unwrap();
        output_until(master, |frame| shows(frame, "[x]", &first));
        master.write_all(b"\x1b[B").unwrap();
        output_until(master, |frame| shows(frame, "[x]", &second));
        master.write_all(b"\r").unwrap();
        output_until(master, |frame| shows(frame, "[ ]", &second));
        master.write_all(b"\x03").unwrap();
        wait_package_config_exit(process, true);

        let document: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&settings).unwrap()).unwrap();
        assert_eq!(document, saved);
    }

    // At the same height, clipped labels can be ambiguous in the grouped view.
    std::fs::write(&settings, original.to_string()).unwrap();
    let mut process = spawn_package_config(&mut command, 13, 48);
    let master = process.master.as_mut().unwrap();
    output_until(master, |frame| {
        ansi.replace_all(frame, "").contains(">     [x] dark.json")
    });
    master.write_all(b"\r").unwrap();
    output_until(master, |frame| frame.contains("Resize or filter"));
    master.write_all(b"\x03").unwrap();
    wait_package_config_exit(process, true);
    assert_eq!(
        std::fs::read_to_string(settings).unwrap(),
        original.to_string()
    );
}

fn package_config_command(workspace: &std::path::Path, agent: &std::path::Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(workspace)
        .env("PI_RS_HOME", agent)
        .env_remove("NO_COLOR")
        .arg("config");
    // The picker must use this PTY even when the test runner has a controlling terminal.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as libc::c_ulong, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    command
}

fn spawn_package_config(command: &mut Command, rows: u16, columns: u16) -> BoundedProcess {
    let (master, _slave, child) = spawn_pty_child(command, rows, columns);
    BoundedProcess {
        child,
        master: Some(master),
    }
}

fn wait_package_config_exit(mut process: BoundedProcess, success: bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    // On macOS a session leader can wait for pending output to drain from
    // its controlling PTY. Keep reading until it exits, including teardown.
    let master = process.master.as_mut().unwrap();
    loop {
        let mut drain = [0; 8192];
        let _ = master.read(&mut drain);
        if let Some(status) = process.child.try_wait().unwrap() {
            assert_eq!(status.success(), success, "{status}");
            break;
        }
        assert!(Instant::now() < deadline, "pi config did not exit");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn spawn_child_pty(command: &mut Command) -> (File, File, Process) {
    set_fixture_intro_seen(command).unwrap();
    spawn_child_pty_with_initial_settings(command)
}

fn spawn_child_pty_with_initial_settings(command: &mut Command) -> (File, File, Process) {
    spawn_child_pty_with_size(command, 32, 110)
}

fn spawn_child_pty_with_size(
    command: &mut Command,
    rows: u16,
    columns: u16,
) -> (File, File, Process) {
    let (master, slave, child) = spawn_pty_child(command, rows, columns);
    (master, slave, Process(child))
}

fn spawn_pty_child(command: &mut Command, rows: u16, columns: u16) -> (File, File, Child) {
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: rows,
        ws_col: columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    // Only the stdio duplicates should survive exec. A child retaining the
    // master would keep a blocked terminal write alive after test cleanup.
    for fd in [master_fd, slave_fd] {
        assert_eq!(
            unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) },
            0
        );
    }
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let child = command
        .stdin(Stdio::from(slave.try_clone().unwrap()))
        .stdout(Stdio::from(slave.try_clone().unwrap()))
        .stderr(Stdio::from(slave.try_clone().unwrap()))
        .spawn()
        .unwrap();
    (master, slave, child)
}

fn regular_scrollback_keeps_live_prefix_when_durable_draft_shrinks() {
    use std::os::unix::fs::PermissionsExt;

    const HEAD: &str = "DURABLESCROLLBEGIN";
    const TAIL: &str = "DURABLESCROLLTAIL";
    const DRAFT: &str = "DURABLESCROLLDRAFT";
    const FINAL: &str = "DURABLESCROLLFINISH";

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    std::fs::write(
        home.join("settings.json"),
        r#"{"tuiMode":"regular","quietStartup":true,"theme":"dark","terminal":{"clearOnShrink":false}}"#,
    )
    .unwrap();
    let binary = root.path().join("pi");
    std::fs::copy(env!("CARGO_BIN_EXE_pi"), &binary).unwrap();
    let companion = root.path().join("pi-rs-durable");
    std::fs::write(
        &companion,
        format!(
            r#"#!/usr/bin/env python3
import json, pathlib, sys, time

def send(**event):
    print(json.dumps(event), flush=True)

def assistant(text):
    return {{'role':'assistant','content':[{{'type':'text','text':text}}]}}

for command, data in [
    ('get_state', {{'model':{{'id':'scroll-fixture'}},'isStreaming':False}}),
    ('get_messages', {{'messages':[]}}),
]:
    assert json.loads(sys.stdin.readline())['type'] == command
    send(type='response', command=command, success=True, data=data)
send(type='agent_start')
body = '\n\n'.join(['{HEAD}'] + [f'Paragraph {{i}}' for i in range(20)] + ['{TAIL}'])
send(type='message_update', message=assistant(body))
deadline = time.monotonic() + 25
while not pathlib.Path('finish').exists():
    assert time.monotonic() < deadline, 'finish gate timed out'
    time.sleep(0.01)
send(type='message_end', message=assistant(body + '\n\n{FINAL}'))
send(type='agent_end')
sys.stdin.read()
"#
        ),
    )
    .unwrap();
    std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut command = Command::new(binary);
    command
        .current_dir(root.path())
        .env("HOME", &home)
        .env("PI_RS_HOME", &home)
        .env("TERM", "xterm-256color")
        .args(["--durable", "--tui"]);
    set_fixture_intro_seen(&command).unwrap();
    let (mut master, _slave, process) = spawn_child_pty_with_size(&mut command, 12, 78);
    output_until(&mut master, |text| {
        completed_frame(text, |frame| frame.contains(TAIL) && frame.contains(HEAD))
    });
    let draft = format!("\x1b[200~{DRAFT}{}\x1b[201~", "z".repeat(165));
    master.write_all(draft.as_bytes()).unwrap();
    output_until(&mut master, |text| {
        completed_frame(text, |frame| frame.contains(DRAFT))
    });
    master.write_all(b"\x15").unwrap();
    output_until(&mut master, |text| {
        completed_frame(text, |frame| {
            if !frame.contains(TAIL) || frame.contains(DRAFT) {
                return false;
            }
            assert!(
                !text.contains("\x1b[3J"),
                "clearing the draft purged scrollback"
            );
            assert!(
                !text.contains(HEAD),
                "clearing the draft repeated the live prefix"
            );
            true
        })
    });
    for (rows, columns) in [(50, 96), (9, 58)] {
        resize_widget_terminal(&master, &process, rows, columns);
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                if !frame.contains("\x1b[3J") || !frame.contains(TAIL) {
                    return false;
                }
                assert_eq!(frame.matches(HEAD).count(), 1, "{rows}×{columns}");
                true
            })
        });
    }
    std::fs::write(root.path().join("finish"), "").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains(HEAD), "finishing repeated the live prefix");
        completed_frame(text, |frame| frame.contains(FINAL))
    });
}

fn durable_pending_inputs_stay_out_of_history_and_restore_the_draft() {
    use std::os::unix::fs::PermissionsExt;
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(
            home.join("keybindings.json"),
            r#"{"app.message.dequeue":["ctrl+c","ctrl+q"],"app.message.followUp":"alt+enter"}"#,
        )
        .unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"tuiMode": mode, "quietStartup":true, "theme":"dark"}).to_string(),
        )
        .unwrap();
        let binary = root.path().join("pi");
        std::fs::copy(env!("CARGO_BIN_EXE_pi"), &binary).unwrap();
        let companion = root.path().join("pi-rs-durable");
        std::fs::write(&companion, r#"#!/usr/bin/env python3
import json, sys
session = '00000000-0000-0000-0000-000000000001'
child = '00000000-0000-0000-0000-000000000002'
image = dict(type='image', mimeType='image/png',
             data='iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=')
pending = [{'inputMode':'steer','text':'FIRST-QUEUED','imageCount':0},
           {'inputMode':'followUp','text':'SECOND-QUEUED','imageCount':1}]
for line in sys.stdin:
    request = json.loads(line)
    command = request['type']
    if command == 'get_state':
        data = dict(sessionId=session, durablePendingInputs=1, pendingMessageCount=len(pending))
    elif command == 'get_messages':
        data = dict(messages=[])
    elif command == 'durable_get_pending_inputs':
        data = dict(sessionId=session, total=len(pending), inputs=pending)
    elif command == 'list_foreground_subagents':
        data = dict(sessionId=session, conversationIds=[child])
    elif command == 'get_foreground_subagent':
        assert request['conversationId'] == child
        data = dict(conversationId=child, isRunning=False,
                    messages=[dict(role='user', content='CHILD-TRANSCRIPT')])
    elif command == 'prompt':
        if pending:
            assert request['message'] == '/mcp-other' and request['images'] == [], request
            answer = 'EDITED-PROMPT-RECEIVED'
        else:
            expected = '/mcp-other reconnect FIRST-QUEUED\n\nSECOND-QUEUED\n\nLATER-DRAFT'
            assert request['message'] == expected and request['images'] == [image], request
            answer = 'EDITED-ATTACHMENT-RECEIVED'
        data = {}
    elif command == 'clear_queue':
        assert request['includeContent'] and pending
        data = dict(inputs=[
            dict(inputMode='steer', content=[dict(type='text', text='FIRST-QUEUED')]),
            dict(inputMode='followUp', content=[dict(type='text', text='SECOND-QUEUED'), image]),
        ])
        pending = []
    else:
        raise AssertionError(command)
    print(json.dumps(dict(type='response',command=command,success=True,id=request.get('id'),data=data)),flush=True)
    if command == 'prompt':
        message = dict(role='assistant', content=[dict(type='text', text=answer)])
        print(json.dumps(dict(type='message_end', message=message)), flush=True)
"#).unwrap();
        std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut command = Command::new(binary);
        command
            .current_dir(root.path())
            .env("HOME", &home)
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args(["--durable", "--tui"]);
        set_fixture_intro_seen(&command).unwrap();
        let (mut master, _slave, _process) = spawn_child_pty_with_size(&mut command, 18, 100);
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                let frame = completion_terminal_text(frame);
                frame.contains("Steering: FIRST-QUEUED")
                    && frame.contains("Follow-up: [1 image] SECOND-QUEUED")
                    && frame.contains("Ctrl+Q to edit all queued messages")
            })
        });
        master.write_all(b"/agents\r").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| frame.contains("Subagent 00000000"))
        });
        master.write_all(b"\x1b[B\r").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| frame.contains("CHILD-TRANSCRIPT"))
        });
        master.write_all(b"\x1b").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| frame.contains("Steering: FIRST-QUEUED"))
        });

        master.write_all(b"/mcp\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("MCP management is unavailable in Durable mode.")
        });
        master.write_all(b"-other\r").unwrap();
        output_until(&mut master, |text| text.contains("EDITED-PROMPT-RECEIVED"));

        master.write_all(b"LATER-DRAFT").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| frame.contains("LATER-DRAFT"))
        });
        master.write_all(b"\x11").unwrap();
        output_until(&mut master, |text| {
            assert!(
                !text.contains("\x1b[3J"),
                "{mode} cleared scrollback on dequeue"
            );
            completed_frame(text, |frame| {
                let frame = completion_terminal_text(frame);
                let Some((_, remaining)) = frame.split_once("FIRST-QUEUED") else {
                    return false;
                };
                let Some((_, remaining)) = remaining.split_once("SECOND-QUEUED") else {
                    return false;
                };
                remaining.contains("LATER-DRAFT")
                    && !frame.contains("Steering:")
                    && !frame.contains("edit all queued messages")
            })
        });

        // Ctrl+PageUp, then Ctrl+A to prepend the command to the restored draft.
        master.write_all(b"\x1b[5;5~\x01/mcp reconnect ").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                completion_terminal_text(frame).contains("/mcp reconnect FIRST-QUEUED")
            })
        });
        // Place the caret after /mcp, try Alt+Enter, then edit and submit with Enter.
        master
            .write_all(b"\x01\x06\x06\x06\x06\x1b\r-other\r")
            .unwrap();
        output_until(&mut master, |text| {
            text.contains("EDITED-ATTACHMENT-RECEIVED")
        });
    }
}

fn llama_router_terminal_command(root: &std::path::Path, address: std::net::SocketAddr) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", root)
        .env("PI_RS_HOME", root)
        .env("TERM", "xterm-256color")
        // A proxied request would reach this fixture as CONNECT and fail its route assertions.
        .env("HTTP_PROXY", format!("http://{address}"))
        .env("LLAMA_BASE_URL", "http://127.0.0.1:1/other")
        .env("LLAMA_API_KEY", "wrong-router-key")
        .current_dir(root)
        .args([
            "--offline",
            "--no-trust",
            "--no-extensions",
            "--no-mcp",
            "--no-session",
            "--provider",
            "openai",
            "--model",
            "gpt-4o",
            "--tui-mode",
            "regular",
        ]);
    command
}

fn spawn_llama_router_terminal(
    root: &std::path::Path,
    address: std::net::SocketAddr,
) -> (File, File, Process) {
    spawn_child_pty(&mut llama_router_terminal_command(root, address))
}

fn llama_status_picker_reads_configured_router_and_cancels_in_flight() {
    use serde_json::json;
    use std::net::TcpListener;

    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let url = format!("http://{address}/router");
    std::fs::write(
        root.path().join("auth.json"),
        json!({"llama.cpp": {
            "type":"api_key", "key":"fixture-router-key", "endpoint":&url,
            "env":{"LLAMA_BASE_URL":format!("{url}/v1/")},
        }})
        .to_string(),
    )
    .unwrap();

    let (held, requested) = std::sync::mpsc::channel();
    let (closed, cancelled) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let catalog = json!({"data":[
            {"id":"local-cold","source":"models_dir","status":{"value":"unloaded","failed":true}},
            {"id":"org/chat:q4","source":"cache","status":{"value":"unloaded"}},
            {"id":"chat-preset","source":"preset","status":{"value":"sleeping","args":["--hf-repo","org/chat"]}},
            {"id":"local-live","source":"models_dir","status":{"value":"loaded"},
                "architecture":{"output_modalities":["decisions"]}},
            {"id":"remote-cache","source":"cache","status":{"value":"loading"}}
        ]});
        for index in 0..5 {
            let (socket, _) = listener.accept().unwrap();
            prepare_gate(&socket);
            let mut socket = BufReader::new(socket);
            let mut request = String::new();
            socket.read_line(&mut request).unwrap();
            assert_eq!(request.trim_end(), "GET /router/models HTTP/1.1");
            let headers = (&mut socket)
                .lines()
                .map(Result::unwrap)
                .take_while(|line| !line.is_empty())
                .collect::<Vec<_>>();
            assert!(
                headers.iter().any(|line| {
                    line.split_once(':').is_some_and(|(name, value)| {
                        name.eq_ignore_ascii_case("authorization")
                            && value.trim() == "Bearer fixture-router-key"
                    })
                }),
                "{headers:?}"
            );
            let (status, extra, body) = match index {
                0 => (
                    "307 Temporary Redirect",
                    "Location: /unexpected\r\n",
                    String::new(),
                ),
                1 => ("200 OK", "", catalog.to_string()),
                2 => {
                    socket
                        .get_mut()
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{\"data\":")
                        .unwrap();
                    held.send(()).unwrap();
                    let end = socket.read(&mut [0]);
                    assert!(
                        matches!(end, Ok(0))
                            || end
                                .is_err_and(|error| { error.kind() == ErrorKind::ConnectionReset })
                    );
                    closed.send(()).unwrap();
                    continue;
                }
                3 => ("200 OK", "", json!({"data":[]}).to_string()),
                _ => (
                    "200 OK",
                    "",
                    json!({"data":[{"id":"single-model"}]}).to_string(),
                ),
            };
            write!(
                socket.get_mut(),
                "HTTP/1.1 {status}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });

    let (mut master, _slave, mut process) = spawn_llama_router_terminal(root.path(), address);
    output_until(&mut master, |text| text.contains("Enter to send"));

    master.write_all(b"/lla").unwrap();
    output_until(&mut master, |text| {
        text.contains("/llama") && text.contains("Manage llama.cpp router models")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("HTTP 307") && text.contains("Retry")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        let (Some(sleeping), Some(loaded), Some(unloaded)) = (
            text.find("chat-preset"),
            text.find("local-live"),
            text.find("local-cold"),
        ) else {
            return false;
        };
        text.contains("sleeping")
            && text.contains("unloaded (failed)")
            && text.contains("models-dir")
            && text.contains("loading")
            && text.contains("hf cache · same repo as chat-preset")
            && sleeping < loaded
            && loaded < unloaded
    });
    master.write_all(b"remote-cache\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("remote-cache · loading · hf cache")
    });

    master.write_all(b"/llama\r").unwrap();
    // Keep reading terminal output until the picker is visible and the request is held.
    output_until(&mut master, |text| {
        text.contains("Reading llama.cpp router catalog") && requested.try_recv().is_ok()
    });
    master.write_all(b"\x1b").unwrap();
    // Keep draining the PTY while confirming the stream closes before its timeout.
    output_until_with_timeout(&mut master, Duration::from_secs(1), |_| {
        cancelled.try_recv().is_ok()
    });

    master.write_all(b"/llama\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("No models reported by the router") && text.contains("Refresh status")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("did not return a llama.cpp router catalog") && text.contains("Retry")
    });
    // Use the unambiguous Escape encoding before typing the next command.
    master.write_all(b"\x1b[27u/quit\r").unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut output = Vec::new();
    while process.0.try_wait().unwrap().is_none() && Instant::now() < deadline {
        let mut buffer = [0; 8192];
        if let Ok(count) = master.read(&mut buffer) {
            output.extend_from_slice(&buffer[..count]);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let status = process.0.try_wait().unwrap();
    assert!(
        status.is_some_and(|status| status.success()),
        "terminal did not exit cleanly ({status:?}): {}",
        String::from_utf8_lossy(&output)
    );
    server.join().unwrap();
}

fn llama_model_changes_require_confirmation_and_wait_for_the_selected_model() {
    use serde_json::{Value, json};
    use std::net::{TcpListener, TcpStream};

    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let url = format!("http://{address}/router");
    std::fs::write(
        root.path().join("auth.json"),
        json!({"llama.cpp": {
            "type":"api_key", "key":"fixture-router-key", "endpoint":&url,
            "env":{"LLAMA_BASE_URL":format!("{url}/v1/")},
        }})
        .to_string(),
    )
    .unwrap();

    fn read_request(listener: &TcpListener) -> (TcpStream, String, Option<Value>) {
        let (socket, _) = listener.accept().unwrap();
        prepare_gate(&socket);
        let mut socket = BufReader::new(socket);
        let mut request = String::new();
        socket.read_line(&mut request).unwrap();
        let mut authorization = None;
        let mut content_type = None;
        let mut length = 0;
        for line in (&mut socket)
            .lines()
            .map(Result::unwrap)
            .take_while(|line| !line.is_empty())
        {
            let (name, value) = line.split_once(':').unwrap();
            match name.to_ascii_lowercase().as_str() {
                "authorization" => authorization = Some(value.trim().to_owned()),
                "content-type" => content_type = Some(value.trim().to_owned()),
                "content-length" => length = value.trim().parse::<usize>().unwrap(),
                _ => {}
            }
        }
        assert_eq!(authorization.as_deref(), Some("Bearer fixture-router-key"));
        let body = if request.starts_with("POST ") {
            assert_eq!(content_type.as_deref(), Some("application/json"));
            let mut bytes = vec![0; length];
            socket.read_exact(&mut bytes).unwrap();
            Some(serde_json::from_slice(&bytes).unwrap())
        } else {
            assert_eq!(length, 0);
            None
        };
        (socket.into_inner(), request.trim_end().to_owned(), body)
    }

    fn reply(mut socket: TcpStream, status: &str, content_type: &str, body: &str) {
        write!(socket,
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ).unwrap();
    }

    let server = std::thread::spawn(move || {
        let catalog = |target: &str, resident: bool, broken: bool, ghost: bool| {
            let mut rows = vec![
                json!({"id":"other-live","source":"models_dir","status":{"value":"loaded"}}),
                json!({"id":"org/chat:q4","source":"cache","status":{"value":target}}),
                json!({"id":"broken","source":"preset","status":{"value":"unloaded","failed":broken,"exit_code":17}}),
            ];
            if resident {
                rows.push(json!({"id":"resident","source":"preset","status":{"value":"sleeping"}}));
            }
            if ghost {
                rows.push(json!({"id":"ghost","source":"preset","status":{"value":"unloaded"}}));
            }
            json!({"data":rows}).to_string()
        };
        let get = "GET /router/models HTTP/1.1";
        let load = "POST /router/models/load HTTP/1.1";
        let unload = "POST /router/models/unload HTTP/1.1";
        let ok = "200 OK";
        let accepted = json!({"success":true}).to_string();
        let sse = "GET /router/models/sse HTTP/1.1";
        let mut ghost_attempt = 0;
        for (request, model, status, body) in [
            (get, None, ok, catalog("unloaded", true, false, true)),
            (load, Some("org/chat:q4"), ok, accepted.clone()),
            (get, None, ok, catalog("sleeping", true, false, true)),
            (get, None, ok, catalog("loading", true, false, true)),
            (get, None, ok, catalog("loaded", true, false, true)),
            (get, None, ok, catalog("loaded", true, false, true)),
            (unload, Some("resident"), ok, accepted.clone()),
            (get, None, ok, catalog("loaded", true, false, true)),
            (get, None, ok, catalog("loaded", false, false, true)),
            (get, None, ok, catalog("loaded", false, false, true)),
            (load, Some("broken"), "409 Conflict", "{}".into()),
            (get, None, ok, catalog("loaded", false, false, true)),
            (load, Some("broken"), ok, accepted.clone()),
            (get, None, ok, catalog("loaded", false, true, true)),
            (get, None, ok, catalog("loaded", false, true, true)),
            (load, Some("ghost"), ok, accepted.clone()),
            (get, None, ok, catalog("loaded", false, true, false)),
            (get, None, ok, catalog("loaded", false, true, true)),
            (load, Some("ghost"), ok, accepted),
            (get, None, ok, catalog("loaded", false, true, false)),
            (get, None, ok, catalog("loaded", false, true, false)),
        ] {
            let mut received = read_request(&listener);
            if request == load {
                // Either connection may arrive first. Send both responses before the first poll.
                let mut watcher = read_request(&listener);
                if received.1 == sse {
                    std::mem::swap(&mut received, &mut watcher);
                }
                assert_eq!(watcher.1, sse);
                assert!(watcher.2.is_none());
                if model == Some("org/chat:q4") {
                    reply(watcher.0, "404 Not Found", "application/json", "{}");
                } else {
                    let event = |model, event, status| {
                        let payload = json!({"model":model,"event":event,"data":{"status":status}});
                        format!("data: {payload}\n\n")
                    };
                    let mut events = event("other-live", "model_status", "unloaded");
                    if model == Some("ghost") {
                        let statuses = if ghost_attempt == 0 {
                            ["loaded", "unloaded"]
                        } else {
                            ["unloaded", "loaded"]
                        };
                        ghost_attempt += 1;
                        events.push_str(&event("ghost", "model_status", statuses[0]));
                        events.push_str(&event("ghost", "status_change", statuses[1]));
                    }
                    reply(watcher.0, ok, "text/event-stream", &events);
                }
            }
            let (socket, actual, payload) = received;
            assert_eq!(actual, request);
            assert_eq!(payload, model.map(|model| json!({"model":model})));
            reply(socket, status, "application/json", &body);
        }
    });

    let (mut master, _slave, _process) = spawn_llama_router_terminal(root.path(), address);
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/llama\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("llama.cpp router status") && frame.contains("unloaded")
    });

    master.write_all(b"org/chat:q4\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Load model? · org/chat:q4")
            && frame.contains("router limits may evict other models")
            && frame.contains("Cancel")
    });
    master.write_all(b"\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("llama.cpp router status") && frame.contains("org/chat:q4")
    });
    master.write_all(b"\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Load model? · org/chat:q4")
    });
    master.write_all(b"\x1b[B\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Loaded org/chat:q4") && frame.contains("other-live")
    });

    master.write_all(b"resident\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Unload model? · resident")
    });
    master.write_all(b"\x1b[27u").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("llama.cpp router status") && frame.contains("resident")
    });
    master.write_all(b"\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Unload model? · resident")
    });
    master.write_all(b"\x1b[B\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Unloaded resident") && frame.contains("other-live")
    });

    for message in ["HTTP 409", "model exited with code 17"] {
        master.write_all(b"broken\r").unwrap();
        wait_for_widget_frame(&mut master, |frame| frame.contains("Load model? · broken"));
        master.write_all(b"\x1b[B\r").unwrap();
        wait_for_widget_frame(&mut master, |frame| frame.contains(message));
    }

    master.write_all(b"ghost\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| frame.contains("Load model? · ghost"));
    master.write_all(b"\x1b[B\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("llama.cpp model failed to load") && frame.contains("ghost")
    });

    master.write_all(b"ghost\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| frame.contains("Load model? · ghost"));
    master.write_all(b"\x1b[B\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Load started for ghost")
            && frame.contains("other-live")
            && frame.contains("unloaded (failed)")
    });
    server.join().unwrap();
}

// A download starts a stream and a mutation concurrently. A connection may
// arrive before its request, so waiting for its first byte here would block
// another complete request. Keep idle connections for the next call.
#[cfg(debug_assertions)]
fn ready_llama_request(
    listener: &std::net::TcpListener,
    pending: &mut Vec<std::net::TcpStream>,
) -> std::net::TcpStream {
    llama_request_until(listener, pending, || false).expect("fixture request")
}

#[cfg(debug_assertions)]
fn llama_request_until(
    listener: &std::net::TcpListener,
    pending: &mut Vec<std::net::TcpStream>,
    finished: impl Fn() -> bool,
) -> Option<std::net::TcpStream> {
    let deadline = Instant::now() + Duration::from_secs(12);
    loop {
        if finished() {
            return None;
        }
        let accepted = match listener.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(true).unwrap();
                pending.push(socket);
                true
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => false,
            Err(error) => panic!("Waiting for llama.cpp fixture connection: {error}"),
        };
        let mut index = 0;
        while index < pending.len() {
            match pending[index].peek(&mut [0]) {
                Ok(0) => {
                    pending.remove(index);
                }
                Ok(_) => {
                    let socket = pending.remove(index);
                    prepare_gate(&socket);
                    return Some(socket);
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => index += 1,
                Err(error) if error.kind() == ErrorKind::ConnectionReset => {
                    pending.remove(index);
                }
                Err(error) => panic!("Reading llama.cpp fixture request: {error}"),
            }
        }
        assert!(
            Instant::now() < deadline,
            "Waiting for llama.cpp fixture request"
        );
        if !accepted {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

#[cfg(debug_assertions)]
fn llama_fixture_keeps_idle_connections_without_blocking_requests() {
    use std::net::{TcpListener, TcpStream};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let mut first = TcpStream::connect(address).unwrap();
    let mut second = TcpStream::connect(address).unwrap();
    second.write_all(b"second\r\n").unwrap();
    let mut pending = Vec::new();
    let mut read = || {
        let socket = ready_llama_request(&listener, &mut pending);
        let mut line = String::new();
        BufReader::new(socket).read_line(&mut line).unwrap();
        line
    };
    assert_eq!(read(), "second\r\n");
    first.write_all(b"first\r\n").unwrap();
    assert_eq!(read(), "first\r\n");

    let (done, observed) = std::sync::mpsc::channel();
    let finished = || observed.try_recv().is_ok();
    let mut extra = TcpStream::connect(address).unwrap();
    extra.write_all(b"final catalog\r\n").unwrap();
    let socket = llama_request_until(&listener, &mut pending, finished).unwrap();
    let mut line = String::new();
    BufReader::new(socket).read_line(&mut line).unwrap();
    assert_eq!(line, "final catalog\r\n");
    done.send(()).unwrap();
    assert!(llama_request_until(&listener, &mut pending, finished).is_none());
}

#[cfg(debug_assertions)]
fn llama_hub_download_confirms_start_and_stop_and_refreshes_the_selected_target() {
    use serde_json::{Value, json};
    use std::net::{TcpListener, TcpStream};

    const COMPLETED_DOWNLOAD: &str = "org/public-model:Q4_K_M";
    const POLL_STOP: &str = "org/stop-poll";
    const SSE_STOP: &str = "org/stop-sse";

    fn next(
        listener: &TcpListener,
        pending: &mut Vec<TcpStream>,
    ) -> (TcpStream, String, Option<Value>) {
        request(ready_llama_request(listener, pending))
    }

    fn request(socket: TcpStream) -> (TcpStream, String, Option<Value>) {
        let mut socket = BufReader::new(socket);
        let mut line = String::new();
        socket.read_line(&mut line).unwrap();
        let mut authorization = None;
        let mut length = 0;
        for header in (&mut socket)
            .lines()
            .map(Result::unwrap)
            .take_while(|line| !line.is_empty())
        {
            let (name, value) = header.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("Authorization") {
                authorization = Some(value.trim().to_owned());
            } else if name.eq_ignore_ascii_case("Content-Length") {
                length = value.trim().parse().unwrap();
            }
        }
        let expected_auth = (!line.starts_with("GET /hub/")).then_some("Bearer fixture-router-key");
        assert_eq!(authorization.as_deref(), expected_auth);
        let mut bytes = vec![0; length];
        socket.read_exact(&mut bytes).unwrap();
        let body = (!bytes.is_empty()).then(|| serde_json::from_slice(&bytes).unwrap());
        (socket.into_inner(), line.trim_end().to_owned(), body)
    }

    fn reply(mut socket: TcpStream, mime: &str, body: &str) {
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        ).unwrap();
    }

    fn catalog(socket: TcpStream, target: Option<(&str, &str)>) {
        catalog_with_live_model(socket, target, "other-live");
    }

    fn catalog_with_live_model(socket: TcpStream, target: Option<(&str, &str)>, live_model: &str) {
        let mut rows = vec![json!({"id":live_model,"status":{"value":"loaded"}})];
        if let Some((model, status)) = target {
            rows.push(json!({"id":model,"status":{"value":status}}));
        }
        reply(
            socket,
            "application/json",
            &json!({"data":rows}).to_string(),
        );
    }

    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let url = format!("http://{address}/router");
    std::fs::write(
        root.path().join("auth.json"),
        json!({"llama.cpp": {
            "type":"api_key", "key":"fixture-router-key", "endpoint":&url,
            "env":{"LLAMA_BASE_URL":format!("{url}/v1/")},
        }})
        .to_string(),
    )
    .unwrap();

    let (finish, ready) = std::sync::mpsc::channel();
    let (rendered, complete_frame) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let mut pending = Vec::new();
        let get = "GET /router/models HTTP/1.1";
        let reload = "GET /router/models?reload=1 HTTP/1.1";
        let sse = "GET /router/models/sse HTTP/1.1";
        let start = "POST /router/models HTTP/1.1";
        let stop = "POST /router/models/unload HTTP/1.1";

        let (socket, route, body) = next(&listener, &mut pending);
        assert_eq!((route.as_str(), body), (get, None));
        catalog(socket, None);

        // The first staged download was declined. The next HTTP request is
        // a public Hub search with neither the router key nor the Hub token.
        let (socket, route, body) = next(&listener, &mut pending);
        assert_eq!(
            route,
            "GET /hub/api/models?search=public+model&filter=gguf&sort=downloads&direction=-1&limit=20 HTTP/1.1"
        );
        assert!(body.is_none());
        reply(
            socket,
            "application/json",
            r#"[{"id":"org/public-model"},{"id":"org/private-model","private":true},{"id":"bad/../repo"}]"#,
        );

        for model in [COMPLETED_DOWNLOAD, POLL_STOP, SSE_STOP] {
            let complete = model == COMPLETED_DOWNLOAD;
            let (socket, route, body) = next(&listener, &mut pending);
            assert_eq!((route.as_str(), body), (get, None));
            catalog(
                socket,
                (!complete).then_some((COMPLETED_DOWNLOAD, "unloaded")),
            );
            let mut watcher = next(&listener, &mut pending);
            let mut mutation = next(&listener, &mut pending);
            if watcher.1 == start {
                std::mem::swap(&mut watcher, &mut mutation);
            }
            assert_eq!((watcher.1.as_str(), watcher.2), (sse, None));
            assert_eq!(
                (mutation.1.as_str(), mutation.2),
                (start, Some(json!({"model":model})))
            );
            reply(mutation.0, "application/json", "{}");
            let mut stream = watcher.0;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n")
                .unwrap();
            for (target, done) in [("other-live", 97), (model, 39)] {
                write!(
                    stream,
                    "data: {}\n\n",
                    json!({
                        "event":"download_progress", "model":target,
                        "data":{"progress":{"file":{"done":done,"total":100}}}
                    })
                )
                .unwrap();
            }
            let mut published = false;
            loop {
                let (socket, route, body) = next(&listener, &mut pending);
                if complete && !published && ready.try_recv().is_ok() {
                    write!(
                        stream,
                        "data: {}\n\n",
                        json!({"event":"download_finished","model":model})
                    )
                    .unwrap();
                    published = true;
                }
                match route.as_str() {
                    path if path == get => {
                        assert!(body.is_none());
                        catalog(
                            socket,
                            Some((model, if published { "unloaded" } else { "downloading" })),
                        );
                    }
                    path if path == reload && complete => {
                        assert!(published && body.is_none());
                        catalog(socket, Some((model, "unloaded")));
                        break;
                    }
                    path if path == stop && !complete => {
                        assert_eq!(body, Some(json!({"model":model})));
                        let sse_first = model == SSE_STOP;
                        let (status, refreshed_row) = if sse_first {
                            write!(
                                stream,
                                "data: {}\n\n",
                                json!({"event":"download_failed","model":model,"data":{"stopped":true}})
                            )
                            .unwrap();
                            ("downloading", "sse-live")
                        } else {
                            // Leave the stream open without a terminal event through the refresh.
                            ("incomplete", "poll-live")
                        };
                        reply(socket, "application/json", "{}");

                        if !sse_first {
                            // A successful unload request does not confirm the stop.
                            // Require another poll before advertising the new status.
                            let (socket, route, body) = next(&listener, &mut pending);
                            assert_eq!((route.as_str(), body), (get, None));
                            catalog(socket, Some((model, "downloading")));
                        }
                        let (socket, route, body) = next(&listener, &mut pending);
                        assert_eq!((route.as_str(), body), (get, None));
                        catalog(socket, Some((model, status)));

                        if sse_first {
                            // Keep the catalog stale so only SSE can confirm the stop.
                            // The watcher may need another poll to observe the event.
                            while let Some(socket) =
                                llama_request_until(&listener, &mut pending, || {
                                    !matches!(
                                        complete_frame.try_recv(),
                                        Err(std::sync::mpsc::TryRecvError::Empty)
                                    )
                                })
                            {
                                let (socket, route, body) = request(socket);
                                assert_eq!((route.as_str(), body), (get, None));
                                catalog_with_live_model(
                                    socket,
                                    Some((model, status)),
                                    refreshed_row,
                                );
                            }
                        } else {
                            // The incomplete poll settles the stop. The next read is
                            // the catalog refresh, with a row absent from the poll.
                            let (socket, route, body) = next(&listener, &mut pending);
                            assert_eq!((route.as_str(), body), (get, None));
                            catalog_with_live_model(socket, Some((model, status)), refreshed_row);
                        }
                        break;
                    }
                    _ => panic!("Unexpected download request {route}"),
                }
            }
        }
    });

    let mut command = llama_router_terminal_command(root.path(), address);
    command
        .args(["--model-timeout-secs", "30"])
        .env("HF_TOKEN", "fixture-hub-read-token")
        .env("PI_RS_TEST_LLAMA_HUB_URL", format!("http://{address}/hub"));
    let (mut master, _slave, _process) = spawn_child_pty(&mut command);
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/llama\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Download GGUF by repository")
    });

    master.write_all(b"Download GGUF by repository\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Hugging Face GGUF repository")
    });
    master
        .write_all(b"https://example.invalid/org/repo\r")
        .unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Enter owner/repo or owner/repo:quant")
    });
    master.write_all(b"\x1b[27u").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("llama.cpp router status")
    });
    master.write_all(b"\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Hugging Face GGUF repository")
    });
    master.write_all(b"org/declined:Q4_K_M\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Download GGUF? · org/declined:Q4_K_M")
    });
    master.write_all(b"\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("llama.cpp router status")
    });

    // The catalog picker restores the previous filter after a declined confirmation.
    let mut search = vec![0x7f; "Download GGUF by repository".len()];
    search.extend_from_slice(b"Search Hugging Face\r");
    master.write_all(&search).unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Search public Hugging Face")
    });
    master.write_all(b"public model\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Hugging Face GGUF repositories")
            && frame.contains("org/public-model")
            && !frame.contains("org/private-model")
    });
    master.write_all(b"\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Hugging Face GGUF repository") && frame.contains("org/public-model")
    });
    master.write_all(b":Q4_K_M\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Download GGUF? · org/public-model:Q4_K_M")
    });
    master.write_all(b"\x1b[B\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| frame.contains("39% · 39 / 100 bytes"));
    finish.send(()).unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Downloaded org/public-model:Q4_K_M") && frame.contains("other-live")
    });

    for (model, refreshed_row) in [(POLL_STOP, "poll-live"), (SSE_STOP, "sse-live")] {
        master.write_all(b"Download GGUF by repository\r").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains("Hugging Face GGUF repository")
        });
        write!(master, "{model}\r").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains(&format!("Download GGUF? · {model}"))
        });
        master.write_all(b"\x1b[B\r").unwrap();
        wait_for_widget_frame(&mut master, |frame| frame.contains("39% · 39 / 100 bytes"));
        master.write_all(b"\x1b[27u").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains(&format!("Stop download? · {model}"))
        });
        master.write_all(b"\r").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains(&format!("Downloading {model}"))
        });
        master.write_all(b"\r").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains(&format!("Stop download? · {model}"))
        });
        master.write_all(b"\x1b[B\r").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains(&format!("Paused download of {model}"))
                && frame.contains(refreshed_row)
                && (model == SSE_STOP || frame.contains("incomplete"))
        });
    }
    rendered.send(()).unwrap();
    server.join().unwrap();
}

fn durable_retry_countdown_updates_without_input_or_rpc_events() {
    durable_retry_countdown_terminal_case(false);
}

fn durable_reconnected_retry_countdown_survives_compaction_before_history() {
    durable_retry_countdown_terminal_case(true);
}

fn durable_retry_countdown_terminal_case(reconnect_during_compaction: bool) {
    use std::os::unix::fs::PermissionsExt;

    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"tuiMode": mode, "quietStartup": true, "theme": "dark"}).to_string(),
        )
        .unwrap();
        let binary = root.path().join("pi");
        std::fs::copy(env!("CARGO_BIN_EXE_pi"), &binary).unwrap();
        let companion = root.path().join("pi-rs-durable");
        std::fs::write(
            &companion,
            r#"#!/usr/bin/env python3
import json, os, sys, time
for command in ('get_state', 'get_messages'):
    assert json.loads(sys.stdin.readline())['type'] == command
now = int(time.time() * 1000)
model_retry = {'from':now,'at':now+30000,'attempt':2,'maxAttempts':3}
def send(frame):
    print(json.dumps(frame), flush=True)
if os.environ['TEST_RECONNECT_DURING_COMPACTION'] == '1':
    operation = '00000000-0000-0000-0000-000000000042'
    submission = '00000000-0000-0000-0000-000000000043'
    send({'type':'response','command':'get_state','success':True,'data':{
        'isStreaming':False,'isCompacting':True,
        'durableCompaction':{'version':1,'operationId':operation,'cancelWaiting':True},
        'durableCompactionRetry':dict(model_retry, attempt=1)}})
    send({'type':'durable_compaction_retry','operationId':operation,'window':None})
    send({'type':'durable_compaction_end','operationId':operation,'status':'Applied',
          'deferredInputs':{'operationId':operation,'disposition':'activated','submissionIds':[submission]}})
    send({'type':'agent_start'})
    # Send the generation window once, before the terminal can replay the compaction end.
    send({'type':'durable_model_retry','window':model_retry})
else:
    send({'type':'response','command':'get_state','success':True,'data':{
        'isStreaming':True,'durableModelRetry':model_retry}})
send({'type':'response','command':'get_messages','success':True,'data':{'messages':[]}})
sys.stdin.read()
"#,
        )
        .unwrap();
        std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut command = Command::new(binary);
        command
            .current_dir(root.path())
            .env("HOME", &home)
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .env(
                "TEST_RECONNECT_DURING_COMPACTION",
                if reconnect_during_compaction {
                    "1"
                } else {
                    "0"
                },
            )
            .args(["--durable", "--tui"]);
        set_fixture_intro_seen(&command).unwrap();
        let (mut master, _slave, _process) = spawn_child_pty_with_size(&mut command, 18, 100);
        read_terminal_until(
            &mut master,
            Duration::from_secs(10),
            &format!("a decreasing retry countdown in {mode} mode"),
            |output| {
                let mut first = None;
                for frame in output.split("\x1b[?2026h").skip(1) {
                    let Some((frame, _)) = frame.split_once("\x1b[?2026l") else {
                        continue;
                    };
                    let text = completion_terminal_text(frame);
                    let Some((_, status)) = text.split_once("再試行待ち (2/3) ") else {
                        continue;
                    };
                    let Some((seconds, _)) = status.split_once('s') else {
                        continue;
                    };
                    if let Ok(seconds) = seconds.parse::<u64>()
                        && seconds < *first.get_or_insert(seconds)
                    {
                        return true;
                    }
                }
                false
            },
            String::new,
        );
    }
}

// This cross-package case is registered only by the explicit CI invocation.
// Workbench alone does not build pi-rs-durable; enabling the case without a
// companion is an error, not a skipped test.
fn durable_real_companion_tree_fork_preserves_regular_scrollback() {
    durable_real_companion_tree_fork(false);
}

fn durable_real_companion_tree_fork_preserves_image() {
    durable_real_companion_tree_fork(true);
}

fn durable_real_companion_tree_fork(with_image: bool) {
    use base64::Engine;
    use serde_json::{Value, json};
    use std::sync::mpsc;

    let companion = std::env::var_os("PI_RS_TEST_DURABLE_BIN")
        .expect("PI_RS_TEST_DURABLE_BIN must name the built pi-rs-durable binary");
    assert!(
        std::path::Path::new(&companion).is_file(),
        "PI_RS_TEST_DURABLE_BIN does not exist"
    );
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("settings.json"),
        json!({"tuiMode":"regular","quietStartup":true,"theme":"dark","terminal":{"images":if with_image { json!("kitty") } else { json!(false) },"showImages":true}})
            .to_string(),
    )
    .unwrap();
    let front = root.path().join("pi");
    let local_companion = root.path().join("pi-rs-durable");
    std::fs::copy(env!("CARGO_BIN_EXE_pi"), &front).unwrap();
    std::fs::copy(companion, &local_companion).unwrap();
    let db = root.path().join("history.sqlite");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        for answer in ["ANSWER_1", "ANSWER_2"] {
            let deadline = Instant::now() + Duration::from_secs(20);
            let (mut socket, _) = loop {
                match listener.accept() {
                    Ok(accepted) => break accepted,
                    Err(error)
                        if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) => panic!("provider accept: {error}"),
                }
            };
            prepare_gate(&socket);
            let mut input = BufReader::new(&mut socket);
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert_ne!(input.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut request = vec![0; length];
            input.read_exact(&mut request).unwrap();
            let delta =
                json!({"type":"response.output_text.delta","output_index":0,"delta":answer});
            let complete = json!({"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":answer}]}],"usage":{"input_tokens":1,"output_tokens":1}}});
            let body = format!("data: {delta}\n\ndata: {complete}\n\n");
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let mut seed = Process(
        Command::new(&local_companion)
            .args(["--db"])
            .arg(&db)
            .args(["--endpoint", &endpoint, "--model", "fixture", "--rpc"])
            .env("OPENAI_API_KEY", "fixture-key")
            .env("PI_RS_HOME", &home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut stdin = seed.0.stdin.take().unwrap();
    let stdout = seed.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            let Ok(frame) = serde_json::from_str::<Value>(&line) else {
                break;
            };
            if tx.send(frame).is_err() {
                break;
            }
        }
    });
    let next = |predicate: &dyn Fn(&Value) -> bool| loop {
        let frame = rx
            .recv_timeout(Duration::from_secs(20))
            .expect("seed RPC response timed out");
        if predicate(&frame) {
            break frame;
        }
    };
    writeln!(stdin, "{}", json!({"type":"get_state","id":"state"})).unwrap();
    let state = next(&|frame| frame["id"] == "state");
    let session = state["data"]["sessionId"].as_str().unwrap();
    let mut png = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgba8(201, 101)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let image = json!({"type":"image","mimeType":"image/png","data":base64::engine::general_purpose::STANDARD.encode(png.into_inner())});
    for prompt in ["COMMON_ANCESTOR", "SECOND_PROMPT"] {
        let images = if with_image && prompt == "COMMON_ANCESTOR" {
            vec![image.clone()]
        } else {
            vec![]
        };
        writeln!(
            stdin,
            "{}",
            json!({"type":"prompt","message":prompt,"images":images})
        )
        .unwrap();
        assert_eq!(next(&|frame| frame["type"] == "agent_end")["success"], true);
    }
    drop(stdin);
    assert!(seed.0.wait().unwrap().success());
    server.join().unwrap();
    let mut command = Command::new(front);
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("TERM", "xterm-256color")
        .env("OPENAI_API_KEY", "fixture-key")
        .args(["--durable", "--tui", "--db"])
        .arg(&db)
        .args(["--endpoint", &endpoint, "--conversation", session]);
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| {
        text.contains("ANSWER_2") && (!with_image || text.contains(KITTY_IMAGE))
    });
    master.write_all(b"/fork\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Session tree (Enter to fork)")
    });
    let fork_session = std::cell::OnceCell::new();
    master.write_all(b"\x1b[A\r").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b[3J"), "scrollback purged: {text:?}");
        if !text.contains("Forked to new session") || (with_image && !text.contains(KITTY_IMAGE)) {
            return false;
        }
        let boundary = text
            .rfind("Durable session ID")
            .expect("fork session boundary");
        let fork = &text[boundary..];
        let child = fork
            .strip_prefix("Durable session ID ")
            .and_then(|rest| rest.get(..session.len()))
            .and_then(|id| uuid::Uuid::parse_str(id).ok())
            .expect("forked session ID");
        assert_ne!(child.to_string(), session);
        fork_session.set(child).unwrap();
        for value in ["COMMON_ANCESTOR", "ANSWER_1", "SECOND_PROMPT"] {
            assert_eq!(fork.matches(value).count(), 1, "{value}: {fork:?}");
        }
        assert!(fork.find("COMMON_ANCESTOR") < fork.find("ANSWER_1"));
        assert!(fork.find("ANSWER_1") < fork.find("SECOND_PROMPT"));
        assert!(!fork.contains("ANSWER_2"));
        if with_image {
            assert!(
                fork.contains("1 attached image(s)"),
                "image attachment missing: {fork:?}"
            );
            assert!(
                fork.contains(KITTY_IMAGE),
                "kitty payload missing from fork: {fork:?}"
            );
        }
        true
    });

    // Move back one more entry inside the child, without starting another session.
    let child = fork_session.into_inner().unwrap();
    master.write_all(b"/tree\r").unwrap();
    output_until(&mut master, |text| text.contains("Session tree"));
    master.write_all(b"\x1b[A\r").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b[3J"), "scrollback purged: {text:?}");
        text.contains("No summary")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b[3J"), "scrollback purged: {text:?}");
        if !text.contains("Moved to selected entry") || (with_image && !text.contains(KITTY_IMAGE))
        {
            return false;
        }
        let boundary = text
            .rfind("Durable session ID")
            .expect("checkout session boundary");
        let checkout = &text[boundary..];
        assert!(checkout.starts_with(&format!("Durable session ID {child}")));
        for value in ["COMMON_ANCESTOR", "ANSWER_1"] {
            assert_eq!(checkout.matches(value).count(), 1, "{value}: {checkout:?}");
        }
        assert!(checkout.find("COMMON_ANCESTOR") < checkout.find("ANSWER_1"));
        assert!(!checkout.contains("SECOND_PROMPT"));
        assert!(!checkout.contains("ANSWER_2"));
        if with_image {
            assert!(checkout.contains("1 attached image(s)"));
            assert!(checkout.contains(KITTY_IMAGE));
        }
        true
    });
}

fn durable_delayed_history_preserves_messages_and_startup_warning() {
    use std::os::unix::fs::PermissionsExt;

    for (mode, theme, invalid_keys, legacy, reply_with_colors) in [
        ("regular", "dark", true, false, false),
        ("regular", "dark", false, false, false),
        ("fullscreen", "dark", true, false, false),
        ("regular", "dark", true, true, false),
        ("regular", "system", true, false, false),
        ("regular", "system", true, false, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(
            home.join("keybindings.json"),
            if invalid_keys { "[]" } else { "{}" },
        )
        .unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"tuiMode": mode, "quietStartup": true, "theme": theme}).to_string(),
        )
        .unwrap();
        let binary = root.path().join("pi");
        std::fs::copy(env!("CARGO_BIN_EXE_pi"), &binary).unwrap();
        let companion = root.path().join("pi-rs-durable");
        std::fs::write(&companion, r##"#!/usr/bin/env python3
import json, os, sys, time
for line in sys.stdin:
    request = json.loads(line)
    if request['type'] == 'get_state':
        print(json.dumps({'type':'response','command':'get_state','success':True,'data':{'sessionId':'00000000-0000-0000-0000-000000000001'}}), flush=True)
        open(os.environ['TEST_STATE_READY'], 'w').close()
    elif request['type'] == 'get_messages':
        live = {'role':'user','content':[{'type':'text','text':'LIVE_OVERLAP'}]}
        assistant = {'role':'assistant','content':[{'type':'text','text':'ASSISTANT_HISTORY'}],'timestamp':0,'stopReason':'stop'}
        legacy = os.environ['TEST_LEGACY'] == '1'
        print(json.dumps({'type':'message_end','message':assistant,**({} if legacy else {'durableCommitted':True,'durableAssistantEventSequence':1})}), flush=True)
        print(json.dumps({'type':'message_start','message':live,**({} if legacy else {'durableUserEventSequence':1})}), flush=True)
        if not legacy:
            print(json.dumps({'type':'message_start','message':live,'durableUserEventSequence':2}), flush=True)
        while not os.path.exists(os.environ['TEST_RELEASE_HISTORY']):
            time.sleep(0.01)
        data = {'messages':[{'role':'user','content':[{'type':'text','text':'FIRST_HISTORY'}]},{'role':'user','content':[{'type':'text','text':'SECOND_HISTORY'}]},{'role':'user','content':[{'type':'text','text':'THIRD_HISTORY'}]}, assistant, {'role':'toolResult'}, live]}
        post = {'role':'user','content':[{'type':'text','text':'AFTER_SNAPSHOT'}]}
        answer = {'role':'assistant','content':[{'type':'text','text':'LATE_ANSWER'}],'timestamp':0,'stopReason':'stop'}
        if not legacy:
            data['durableUserEventWatermark'] = 1
            data['durableAssistantEventWatermark'] = 1
            data['durablePendingVisibleInputIds'] = ['00000000-0000-0000-0000-000000000002']
            data['messages'].append(post)
            data['messages'].append(answer)
            occurrence_answer = {'role':'assistant','content':[{'type':'text','text':'OCCURRENCE_ANSWER'}],'durableMessageId':'00000000-0000-0000-0000-000000000006'}
            data['messages'].append(occurrence_answer)
            data['durablePendingVisibleAnswerIds'] = ['00000000-0000-0000-0000-000000000004']
        print(json.dumps({'type':'response','command':'get_messages','success':True,'data':data}), flush=True)
        if not legacy:
            print(json.dumps({'type':'message_start','message':post,'durableUserEventSequence':3,'durableSubmissionId':'00000000-0000-0000-0000-000000000002'}), flush=True)
            print(json.dumps({'type':'message_start','message':post,'durableUserEventSequence':4,'durableSubmissionId':'00000000-0000-0000-0000-000000000003'}), flush=True)
            print(json.dumps({'type':'message_end','message':answer,'durableCommitted':True,'durableAnswerId':'00000000-0000-0000-0000-000000000004'}), flush=True)
            print(json.dumps({'type':'message_end','message':answer,'durableCommitted':True,'durableAnswerId':'00000000-0000-0000-0000-000000000005'}), flush=True)
            print(json.dumps({'type':'message_end','message':occurrence_answer,'durableCommitted':True,'durableAssistantEventSequence':2}), flush=True)
            occurrence_answer['durableMessageId'] = '00000000-0000-0000-0000-000000000007'
            print(json.dumps({'type':'message_end','message':occurrence_answer,'durableCommitted':True,'durableAssistantEventSequence':3}), flush=True)
"##).unwrap();
        std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o755)).unwrap();
        let gate = root.path().join("release");
        let ready = root.path().join("state-ready");
        let mut command = Command::new(binary);
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .env("TEST_STATE_READY", &ready)
            .env("TEST_RELEASE_HISTORY", &gate)
            .env("TEST_LEGACY", if legacy { "1" } else { "0" })
            .args(["--durable", "--tui"]);
        let (mut master, _process) = spawn_capability_test_terminal(&mut command);
        let reply_terminal = master.try_clone().unwrap();
        let reply_sent = std::cell::Cell::new(false);
        output_until(&mut master, |text| {
            if reply_with_colors && !reply_sent.get() && text.contains("\x1b]11;?\x07") {
                (&reply_terminal)
                    .write_all(b"EARLY-\x1b]10;rgb:ffff/ffff/ffff\x07INPUT-\x1b]11;rgb:0000/0000/0000\x071210\x1b[?1;2c")
                    .unwrap();
                reply_sent.set(true);
            }
            let ready = (!invalid_keys || text.contains("Invalid keybindings file"))
                && text.contains("Durable session ID 00000000-0000-0000-0000-000000000001")
                && (!reply_with_colors || text.contains("EARLY-INPUT-1210"));
            if ready && mode == "regular" {
                assert!(!text.contains("\x1b[3J"), "scrollback cleared: {text:?}");
                assert!(
                    !text.contains("LIVE_OVERLAP"),
                    "live message preceded history: {text:?}"
                );
                assert_eq!(
                    text.matches("Invalid keybindings file").count(),
                    usize::from(invalid_keys)
                );
            }
            ready
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(ready.exists(), "mock companion did not return state");
        if theme == "system" && !reply_with_colors {
            // This PTY sends no color replies. Keep history gated past the
            // startup color timeout so any fallback repaint is observable.
            std::thread::sleep(Duration::from_millis(150));
        }
        std::fs::write(&gate, b"go").unwrap();
        output_until(&mut master, |text| {
            if mode == "regular" {
                assert!(!text.contains("\x1b[3J"), "scrollback cleared: {text:?}");
                assert!(
                    !text.contains("Invalid keybindings file"),
                    "warning repeated: {text:?}"
                );
            }
            let complete = [
                "FIRST_HISTORY",
                "SECOND_HISTORY",
                "THIRD_HISTORY",
                "ASSISTANT_HISTORY",
                "LIVE_OVERLAP",
            ]
            .iter()
            .all(|part| text.contains(part))
                && text.matches("LIVE_OVERLAP").count() >= 2
                && text.matches("ASSISTANT_HISTORY").count() >= if legacy { 2 } else { 1 }
                && (legacy || text.matches("AFTER_SNAPSHOT").count() >= 2)
                && (legacy || text.matches("LATE_ANSWER").count() >= 2)
                && (legacy || text.matches("OCCURRENCE_ANSWER").count() >= 2)
                && (mode != "fullscreen" || text.contains("Invalid keybindings file"));
            if complete && mode == "fullscreen" {
                assert_eq!(
                    text.matches("Invalid keybindings file").count(),
                    1,
                    "{text}"
                );
            }
            if complete {
                assert_eq!(text.matches("LIVE_OVERLAP").count(), 2, "{text}");
                assert_eq!(
                    text.matches("ASSISTANT_HISTORY").count(),
                    if legacy { 2 } else { 1 },
                    "{text}"
                );
                if !legacy {
                    assert_eq!(text.matches("AFTER_SNAPSHOT").count(), 2, "{text}");
                    assert_eq!(text.matches("LATE_ANSWER").count(), 2, "{text}");
                    assert_eq!(text.matches("OCCURRENCE_ANSWER").count(), 2, "{text}");
                }
                assert!(
                    text.find("THIRD_HISTORY") < text.find("ASSISTANT_HISTORY")
                        && text.find("ASSISTANT_HISTORY") < text.find("LIVE_OVERLAP"),
                    "{text}"
                );
            }
            complete
        });
    }
}

fn durable_compaction_command_and_cancel_preserve_draft() {
    for deferred in [false, true] {
        durable_compaction_terminal_case(deferred, false);
    }
}

fn durable_compaction_dequeue_and_recovery_use_late_capability() {
    durable_compaction_terminal_case(true, true);
}

fn durable_legacy_dequeue_preserves_activated_follow_ups_across_reconnect() {
    use std::os::unix::fs::PermissionsExt;

    const BLOCKED: &str =
        "This companion cannot safely edit the queue with deferred inputs enabled.";

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    std::fs::write(
        home.join("settings.json"),
        r#"{"tuiMode":"regular","quietStartup":true,"theme":"dark"}"#,
    )
    .unwrap();
    let binary = root.path().join("pi");
    std::fs::copy(env!("CARGO_BIN_EXE_pi"), &binary).unwrap();
    let companion = root.path().join("pi-rs-durable");
    std::fs::write(
        &companion,
        r#"#!/usr/bin/env python3
import json, sys, time
from pathlib import Path

session = '00000000-0000-0000-0000-000000000001'
operation = '00000000-0000-0000-0000-000000000042'
receipt = Path('receipt')
reopened = receipt.exists()
pending = json.loads(receipt.read_text()) if reopened else []
queued = [] if reopened else [dict(message='ORDINARY-QUEUED', inputMode='steer')]
running = None

def emit(**frame):
    print(json.dumps(frame), flush=True)

def message(item):
    return dict(role='user', content=[dict(type='text', text=item['message'])])

for line in sys.stdin:
    request = json.loads(line)
    command = request['type']
    with open('requests', 'a') as log:
        log.write(line)
    if command == 'get_state':
        active = operation if reopened else None
        data = dict(sessionId=session, isStreaming=False, durablePendingInputs=1,
                    pendingMessageCount=len(queued),
                    durableCompaction=dict(version=1, operationId=active, cancelWaiting=True),
                    durableDeferredCompactionInputs=dict(version=1, operationId=active,
                        terminalStatus=True, statusQuery=True, detachedRecovery=True))
    elif command == 'get_messages':
        data = dict(messages=[])
    elif command == 'durable_get_pending_inputs':
        data = dict(sessionId=session, total=len(queued), inputs=[
            dict(inputMode=item['inputMode'], text=item['message'], imageCount=0)
            for item in queued])
    elif command == 'durable_compact_with_retry':
        assert not reopened
        data = dict(operationId=operation, deferredInputAdmission=True)
    elif command == 'durable_defer_compaction_input':
        assert not reopened and request['operationId'] == operation
        assert request['streamingBehavior'] == 'followUp'
        pending.append(dict(request, inputMode='followUp'))
        receipt.write_text(json.dumps(pending))
        data = dict(disposition='deferred', submissionId=request['submissionId'])
    elif command == 'clear_queue':
        # The old handler ignores the scope and withdraws the waiting follow-up.
        assert request['includeContent']
        data = dict(inputs=[dict(message(item), inputMode=item['inputMode']) for item in queued])
        queued = []
    elif command == 'get_last_assistant_text':
        assert reopened and running is not None
        data = dict(text=None)
    elif command == 'prompt':
        assert reopened and running is not None and request['message'] == 'REOPENED-DRAFT'
        assert [item['message'] for item in queued] == ['DEFERRED-SECOND']
        data = dict(disposition='queued')
    else:
        raise AssertionError(command)
    emit(type='response', command=command, success=True, id=request.get('id'), data=data)
    if command == 'durable_compact_with_retry':
        now = int(time.time() * 1000)
        emit(type='durable_compaction_retry', operationId=operation,
             window={'from':now, 'at':now + 60000})
    if command == 'get_messages' and reopened:
        # Apply after the startup state snapshot. Hold the events until after
        # the first Alt+Up so the TUI still sees an in-progress compaction.
        running, waiting = pending
        queued.append(waiting)
    if command == 'get_last_assistant_text':
        emit(type='durable_compaction_end', operationId=operation, status='Applied',
             deferredInputs=dict(operationId=operation, disposition='activated',
                                 submissionIds=[item['submissionId'] for item in pending]))
        emit(type='agent_start')
        emit(type='message_start', durableSubmissionId=running['submissionId'],
             message=message(running))
    if command == 'prompt':
        emit(type='message_end', message=dict(role='assistant',
             content=[dict(type='text', text='DRAFT-VERIFIED')]))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut command = Command::new(binary);
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", &home)
        .env("PI_RS_HOME", &home)
        .env("TERM", "xterm-256color")
        .current_dir(root.path())
        .args(["--durable", "--tui", "--resume-deferred-compaction-inputs"]);

    let (mut master, process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| text.contains("Durable session ID"));
    master.write_all(b"/compact\r").unwrap();
    output_until(&mut master, |text| text.contains("再試行待ち"));
    for input in ["DEFERRED-FIRST", "DEFERRED-SECOND"] {
        master
            .write_all(format!("{input}\x1b\r").as_bytes())
            .unwrap();
        output_until(&mut master, |text| {
            text.contains("Input deferred until compaction completes")
        });
    }
    master.write_all(b"UNSENT-DRAFT").unwrap();
    output_until(&mut master, |text| text.contains("UNSENT-DRAFT"));
    master.write_all(b"\x1b[1;3A").unwrap(); // Alt+Up
    output_until(&mut master, |text| {
        text.contains(BLOCKED)
            && completed_frame(text, |frame| {
                let frame = completion_terminal_text(frame);
                frame.contains("Steering: ORDINARY-QUEUED")
                    && frame.contains("UNSENT-DRAFT")
                    && !frame.contains("to edit all queued messages")
            })
    });
    drop(process);
    drop(master);

    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| text.contains("Durable session ID"));
    master.write_all(b"REOPENED-DRAFT").unwrap();
    output_until(&mut master, |text| text.contains("REOPENED-DRAFT"));
    master.write_all(b"\x1b[1;3A").unwrap(); // Alt+Up before the compaction event
    output_until(&mut master, |text| text.contains(BLOCKED));
    master.write_all(b"\x18").unwrap(); // Ctrl+X releases the fixture's events
    output_until(&mut master, |text| {
        text.contains("Compaction completed")
            && text.contains("DEFERRED-FIRST")
            && completed_frame(text, |frame| {
                let frame = completion_terminal_text(frame);
                frame.contains("Follow-up: DEFERRED-SECOND") && frame.contains("REOPENED-DRAFT")
            })
    });
    master.write_all(b"\x1b[1;3A").unwrap(); // Alt+Up after the compaction event
    output_until(&mut master, |text| text.contains(BLOCKED));
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| text.contains("DRAFT-VERIFIED"));

    let log = std::fs::read_to_string(root.path().join("requests")).unwrap();
    let requests: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let staged: Vec<_> = requests
        .iter()
        .filter(|r| r["type"] == "durable_defer_compaction_input")
        .collect();
    assert_eq!(staged.len(), 2);
    assert_eq!(staged[0]["message"], "DEFERRED-FIRST");
    assert_eq!(staged[1]["message"], "DEFERRED-SECOND");
    assert!(!requests.iter().any(|r| r["type"] == "clear_queue"));
}

fn durable_compaction_terminal_case(deferred: bool, dequeue: bool) {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("settings.json"),
        serde_json::json!({"tuiMode":"regular","quietStartup":true,"theme":"dark"}).to_string(),
    )
    .unwrap();
    let binary = root.path().join("pi");
    std::fs::copy(env!("CARGO_BIN_EXE_pi"), &binary).unwrap();
    let companion = root.path().join("pi-rs-durable");
    std::fs::write(&companion, r##"#!/usr/bin/env python3
import json, os, sys, time
operation = '00000000-0000-0000-0000-000000000042'
detached_operation = '00000000-0000-0000-0000-000000000043'
detached_submission = '00000000-0000-0000-0000-000000000044'
run_settled = False
deferred = '--resume-deferred-compaction-inputs' in sys.argv
dequeue = os.environ['TEST_DEQUEUE'] == '1'
receipts = []
queries = 0
for line in sys.stdin:
    r = json.loads(line)
    with open(os.environ['TEST_REQUEST_LOG'], 'a') as f:
        f.write(json.dumps(r) + '\n')
    t = r['type']
    if t == 'get_state':
        data = {'sessionId':'00000000-0000-0000-0000-000000000001','isStreaming':dequeue and not run_settled,
                'durableCompaction':{'version':1,'operationId':None,'cancelWaiting':True},
                'durableClearQueuePreservesActivated':1}
        if deferred and (not dequeue or run_settled):
            data['durableDeferredCompactionInputs'] = {'version':1,'operationId':None,'terminalStatus':True,'statusQuery':True,'detachedRecovery':True}
    elif t == 'get_messages':
        data = {'messages':[]}
    elif t == 'durable_compact_with_retry':
        data = {'operationId':operation,'deferredInputAdmission':deferred}
    elif t == 'durable_defer_compaction_input':
        receipts.append(r['submissionId'])
        data = {'disposition':'deferred','submissionId':r['submissionId']}
    elif t == 'clear_queue' and dequeue:
        scope = r['deferredCompaction']
        assert r['includeContent'] and scope['operationId'] == operation and scope['submissionIds'] == receipts
        assert scope['draftRequestSize']['hasText'] and not scope['draftRequestSize']['hasImages']
        data = {'inputs':[], 'deferredCompaction':{'operationId':operation, 'submissionIds':receipts}}
        receipts = []
    elif t == 'durable_cancel_compaction':
        data = {'cancelled':True}
    elif t == 'prompt':
        assert not deferred and r['message'] == '/recover-deferred'
        data = {'disposition':'started'}
    elif t == 'durable_list_detached_compaction_batches':
        assert deferred and run_settled
        data = {'operationIds':[detached_operation],'nextCursor':None}
    elif t == 'durable_get_deferred_compaction_status' and r['operationId'] == detached_operation:
        data = {'operationId':detached_operation,'disposition':'detached','submissionIds':[detached_submission]}
    elif t == 'durable_get_detached_compaction_input':
        assert (r['operationId'], r['submissionId']) == (detached_operation, detached_submission)
        data = {'operationId':detached_operation,'submissionId':detached_submission,
            'payload':{'type':'text','content':'RESTORED_AFTER_ADAPTER'}}
    elif t == 'durable_get_deferred_compaction_status':
        queries += 1
        data = {'operationId':operation,'disposition':'detached','submissionIds':receipts}
    else:
        data = None
    response = {'type':'response','command':t,'success':True,'id':r.get('id'),'data':data}
    if t == 'durable_get_deferred_compaction_status' and r['operationId'] == operation and queries == 1:
        response.update(success=False, data=None, error='temporary read failure')
    print(json.dumps(response), flush=True)
    if t == 'get_messages' and dequeue:
        run_settled = True
        print(json.dumps({'type':'agent_end','success':True}), flush=True)
        print(json.dumps({'type':'message_end','message':{'role':'assistant','content':[{'type':'text','text':'RECOVERED_TURN'}]}}), flush=True)
    if t == 'clear_queue' and dequeue:
        print(json.dumps({'type':'durable_compaction_end','operationId':operation,'status':'Applied','error':None,
            'deferredInputs':{'operationId':operation,'disposition':'detached','submissionIds':receipts}}), flush=True)
    if t == 'durable_compact_with_retry':
        now = int(time.time() * 1000)
        print(json.dumps({'type':'durable_compaction_retry','operationId':operation,'window':{'from':now,'at':now+60000,'attempt':1,'maxAttempts':3}}), flush=True)
    if t == 'prompt':
        print(json.dumps({'type':'agent_end','success':True}), flush=True)
        print(json.dumps({'type':'message_end','message':{'role':'assistant',
            'content':[{'type':'text','text':'RECOVERY_LITERAL_RECEIVED'}]}}), flush=True)
    if t == 'durable_cancel_compaction':
        end = {'type':'durable_compaction_end','operationId':operation,'status':'Aborted','error':None}
        print(json.dumps(end), flush=True)
"##).unwrap();
    std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o755)).unwrap();
    let log = root.path().join("requests");
    let mut command = Command::new(binary);
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("TERM", "xterm-256color")
        .env("TEST_REQUEST_LOG", &log)
        .env("TEST_DEQUEUE", if dequeue { "1" } else { "0" })
        .args(["--durable", "--tui"]);
    if deferred {
        command.arg("--resume-deferred-compaction-inputs");
    }
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| {
        text.contains("Durable session ID") && (!dequeue || text.contains("RECOVERED_TURN"))
    });
    if dequeue {
        master.write_all(b"/recover-deferred\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Restored detached input")
                && completed_frame(text, |frame| {
                    completion_terminal_text(frame).contains("RESTORED_AFTER_ADAPTER")
                })
        });
        master.write_all(b"\x03").unwrap();
    } else if !deferred {
        master.write_all(b"/recover-deferred\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("RECOVERY_LITERAL_RECEIVED")
        });
    }
    master.write_all(b"/compact instructions\r").unwrap();
    output_until(&mut master, |text| text.contains("再試行待ち (1/3)"));
    if deferred {
        master.write_all(b"deferred draft\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Input deferred until compaction completes")
        });
    }
    if dequeue {
        master.write_all(b"deferred follow-up\x1b\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Input deferred until compaction completes")
        });
    }
    master.write_all(b"unsent draft").unwrap();
    output_until(&mut master, |text| text.contains("unsent draft"));
    if dequeue {
        master.write_all(b"\x1b[1;3A").unwrap(); // Alt+Up
        output_until(&mut master, |text| {
            text.contains("Compaction completed")
                && completed_frame(text, |frame| {
                    let frame = completion_terminal_text(frame);
                    let Some((_, remaining)) = frame.split_once("deferred draft") else {
                        return false;
                    };
                    let Some((_, remaining)) = remaining.split_once("deferred follow-up") else {
                        return false;
                    };
                    remaining.contains("unsent draft")
                        && frame.matches("deferred draft").count() == 1
                        && frame.matches("deferred follow-up").count() == 1
                })
        });
    } else {
        master.write_all(b"\x1b").unwrap();
        output_until(&mut master, |text| {
            text.contains("Compaction cancelled")
                && text.contains("unsent draft")
                && (!deferred
                    || (text.contains("Restored deferred input")
                        && text.contains("deferred draft")))
        });
    }
    let requests = std::fs::read_to_string(log).unwrap();
    let requests: Vec<serde_json::Value> = requests
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let compact = requests
        .iter()
        .find(|r| r["type"] == "durable_compact_with_retry")
        .unwrap();
    assert_eq!(compact["customInstructions"], "instructions");
    if dequeue {
        let staged: Vec<_> = requests
            .iter()
            .filter(|request| request["type"] == "durable_defer_compaction_input")
            .collect();
        assert_eq!(staged.len(), 2);
        assert_eq!(staged[0]["streamingBehavior"], "steer");
        assert_eq!(staged[1]["streamingBehavior"], "followUp");
        let clear = requests
            .iter()
            .find(|request| request["type"] == "clear_queue")
            .unwrap();
        // Rebuild the follow-up as it would appear on the wire, including the delimiter.
        let mut draft = (*staged[1]).clone();
        draft["message"] =
            serde_json::json!("deferred draft\n\ndeferred follow-up\n\nunsent draft");
        assert_eq!(
            clear["deferredCompaction"],
            serde_json::json!({
                "operationId":staged[0]["operationId"],
                "submissionIds":[staged[0]["submissionId"], staged[1]["submissionId"]],
                "draftRequestSize":{
                    "bytes":serde_json::to_vec(&draft).unwrap().len() + 1,
                    "hasText":true,
                    "hasImages":false
                }
            })
        );
        let commands: Vec<_> = requests
            .iter()
            .map(|request| request["type"].as_str().unwrap())
            .collect();
        assert!(commands.starts_with(&[
            "get_state",
            "get_messages",
            "get_state",
            "durable_list_detached_compaction_batches",
            "durable_get_deferred_compaction_status",
            "durable_get_detached_compaction_input",
            "durable_get_deferred_compaction_status",
            "durable_compact_with_retry",
        ]));
        assert_eq!(
            commands
                .iter()
                .filter(|&&command| command == "get_state")
                .count(),
            2
        );
        assert!(!requests.iter().any(|request| matches!(
            request["type"].as_str(),
            Some("abort" | "durable_cancel_compaction" | "prompt" | "follow_up")
        )));

        return;
    }
    if deferred {
        let staged = requests
            .iter()
            .find(|r| r["type"] == "durable_defer_compaction_input")
            .unwrap();
        assert_eq!(staged["streamingBehavior"], "steer");
        assert_eq!(staged["message"], "deferred draft");
        assert_eq!(staged["id"], staged["submissionId"]);
        assert_eq!(
            staged["operationId"],
            "00000000-0000-0000-0000-000000000042"
        );
        let queries: Vec<_> = requests
            .iter()
            .filter(|r| r["type"] == "durable_get_deferred_compaction_status")
            .collect();
        assert!(queries.len() >= 2);
        assert!(
            queries
                .iter()
                .all(|query| query["operationId"] == staged["operationId"])
        );
        assert_ne!(queries[0]["id"], queries[1]["id"]);
    } else {
        let commands: Vec<_> = requests
            .iter()
            .map(|request| request["type"].as_str().unwrap())
            .collect();
        assert_eq!(
            commands,
            [
                "get_state",
                "get_messages",
                "prompt",
                "durable_compact_with_retry",
                "durable_cancel_compaction",
            ]
        );
    }
    let cancel = requests
        .iter()
        .find(|r| r["type"] == "durable_cancel_compaction")
        .unwrap();
    assert_eq!(
        cancel["operationId"],
        "00000000-0000-0000-0000-000000000042"
    );
    assert!(
        !requests
            .iter()
            .any(|r| r["type"] == "abort" || r["type"] == "clear_queue")
    );
}

fn durable_early_interrupt_restores_legacy_companion_input() {
    use std::os::unix::fs::PermissionsExt;
    for tagged in ["yes", "no"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"tuiMode":"regular","quietStartup":true,"theme":"dark"}).to_string(),
        )
        .unwrap();
        let binary = root.path().join("pi");
        std::fs::copy(env!("CARGO_BIN_EXE_pi"), &binary).unwrap();
        let companion = root.path().join("pi-rs-durable");
        std::fs::write(&companion, r#"#!/usr/bin/env python3
import json, os, sys, time
expected = 'held input\n\ndraft'
def emit(**fields):
    print(json.dumps(fields), flush=True)
def reply(command, data=None):
    emit(type='response', command=command, success=True, data=data)
for command in ('get_state', 'get_messages'):
    assert json.loads(sys.stdin.readline())['type'] == command
# A resumed turn may start before the companion answers get_state.
emit(type='agent_start')
now = int(time.time() * 1000)
emit(type='durable_model_retry', window={'from':now, 'at':now+60000, 'attempt':1, 'maxAttempts':3})
requests = []
for line in sys.stdin:
    req = json.loads(line)
    requests.append(req)
    if req['type'] == 'abort':
        break
reply('get_state', {'isStreaming':True})
reply('get_messages', {'messages':[]})
image = {'type':'image', 'mimeType':'image/png', 'data':'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII='}
if requests == [{'type':'clear_queue','includeContent':True}, {'type':'abort'}]:
    first = {'content':[{'type':'text','text':'held input'}, image]}
    if os.environ['TEST_TAGGED_INPUTS']=='yes':
        reply('clear_queue', {'inputs':[dict(first, inputMode='steer')]})
    else:
        expected = 'held input\n\nlater\n\ndraft'
        later = {'content':[{'type':'text','text':'later'}]}
        reply('clear_queue', {'inputs':[later, first], 'steering':['held input'], 'followUp':['later']})
emit(type='agent_end')
reply('abort')
prompt = json.loads(sys.stdin.readline())
if prompt['type'] == 'prompt' and prompt['message'] == expected and prompt['images'] == [image]:
    reply('get_state', {'sessionId':'restored-image', 'isStreaming':False})
sys.stdin.read()
"#).unwrap();
        std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut command = Command::new(binary);
        command
            .current_dir(root.path())
            .env("TEST_TAGGED_INPUTS", tagged)
            .env("HOME", &home)
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args(["--durable", "--tui"]);
        set_fixture_intro_seen(&command).unwrap();
        let (mut master, _process) = spawn_capability_test_terminal(&mut command);
        output_until(&mut master, |text| text.contains("再試行待ち"));
        master.write_all(b"draft").unwrap();
        output_until(&mut master, |text| text.contains("draft"));
        master.write_all(b"\x1b").unwrap();
        output_until(&mut master, |text| text.contains("held input"));
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| text.contains("restored-image"));
    }
}

fn durable_empty_snapshot_keeps_overtaking_events() {
    use std::os::unix::fs::PermissionsExt;
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("keybindings.json"), "[]").unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"tuiMode":mode,"quietStartup":true,"theme":"dark"}).to_string(),
        )
        .unwrap();
        let binary = root.path().join("pi");
        std::fs::copy(env!("CARGO_BIN_EXE_pi"), &binary).unwrap();
        let companion = root.path().join("pi-rs-durable");
        std::fs::write(&companion, r##"#!/usr/bin/env python3
import json, os, sys, time
for line in sys.stdin:
    request = json.loads(line)
    if request['type'] == 'get_state':
        print(json.dumps({'type':'response','command':'get_state','success':True,'data':{'sessionId':'00000000-0000-0000-0000-000000000001'}}), flush=True)
    elif request['type'] == 'get_messages':
        print(json.dumps({'type':'message_start','message':{'role':'user','content':[{'type':'text','text':'OVERTAKE_USER'}]},'durableUserEventSequence':1}), flush=True)
        print(json.dumps({'type':'message_end','message':{'role':'assistant','content':[{'type':'text','text':'OVERTAKE_ANSWER'}]},'durableCommitted':True,'durableAssistantEventSequence':1}), flush=True)
        while not os.path.exists(os.environ['TEST_RELEASE_HISTORY']): time.sleep(0.01)
        print(json.dumps({'type':'response','command':'get_messages','success':True,'data':{'messages':[],'durableUserEventWatermark':0,'durableAssistantEventWatermark':0}}), flush=True)
"##).unwrap();
        std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o755)).unwrap();
        let gate = root.path().join("release");
        let mut command = Command::new(binary);
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .env("TEST_RELEASE_HISTORY", &gate)
            .args(["--durable", "--tui"]);
        let (mut master, _process) = spawn_capability_test_terminal(&mut command);
        output_until(&mut master, |text| {
            text.contains("Invalid keybindings file")
                && text.contains("Durable session ID 00000000-0000-0000-0000-000000000001")
        });
        std::fs::write(&gate, b"go").unwrap();
        output_until(&mut master, |text| {
            let complete = text.contains("OVERTAKE_USER") && text.contains("OVERTAKE_ANSWER");
            if complete {
                assert_eq!(text.matches("OVERTAKE_USER").count(), 1, "{text}");
                assert_eq!(text.matches("OVERTAKE_ANSWER").count(), 1, "{text}");
                assert!(
                    text.find("OVERTAKE_USER") < text.find("OVERTAKE_ANSWER"),
                    "{text}"
                );
                if mode == "regular" {
                    assert!(!text.contains("\x1b[3J"), "{text:?}");
                }
            }
            complete
        });
    }
}

fn hotkeys_keeps_active_bindings_until_reload() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let path = home.join("keybindings.json");
    std::fs::write(&path, r#"{"app.exit":"ctrl+q"}"#).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("TERM", "xterm-256color")
        .args([
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--no-session",
            "--mode",
            "text",
            "--tui-mode",
            "regular",
        ]);
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| text.contains("Enter to send"));
    std::fs::write(&path, "[]").unwrap();
    master.write_all(b"/hotkeys\r").unwrap();
    output_until(&mut master, |text| {
        let Some(index) = text.find("Exit when editor is empty") else {
            return false;
        };
        let line = &text[..index];
        let line = line.rsplit(['\r', '\n']).next().unwrap_or(line);
        assert!(line.contains("Ctrl+Q"), "{line:?}");
        assert!(!line.contains("Ctrl+D"), "{line:?}");
        true
    });
    std::fs::write(&path, r#"{"app.exit":"ctrl+q","app.clear":42}"#).unwrap();
    master.write_all(b"/reload\r").unwrap();
    output_until(&mut master, |text| text.contains("Reloaded settings"));
    master.write_all(b"/hotkeys\r").unwrap();
    output_until(&mut master, |text| {
        let Some(index) = text.find("Exit when editor is empty") else {
            return false;
        };
        let line = &text[..index];
        let line = line.rsplit(['\r', '\n']).next().unwrap_or(line);
        assert!(line.contains("Ctrl+Q"), "{line:?}");
        assert!(!line.contains("Ctrl+D"), "{line:?}");
        true
    });
}

fn explicit_text_mode_opens_interactive_terminal() {
    let root = tempfile::tempdir().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .env("TERM", "xterm-256color")
        .args([
            "--offline",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--no-session",
            "--mode",
            "text",
        ]);
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| text.contains("Enter to send"));
}

fn auth_login_uses_a_hidden_prompt_and_saves_the_selected_endpoint() {
    let root = tempfile::tempdir().unwrap();
    let models = serde_json::json!({"providers":{"relay":{
        "name":"Fixture Relay", "api":"openai-completions",
        "baseUrl":"https://example.test/v1", "models":[{"id":"chat"}]
    }}});
    std::fs::write(root.path().join("models.json"), models.to_string()).unwrap();
    let (mut master, slave, mut process) =
        spawn_auth_login(root.path(), &["--api-key", "  fIXTURE Relay  "]);
    output_until(&mut master, |text| {
        text.contains("Enter Fixture Relay API key: ")
    });
    master.write_all(b"private-fixture-value\r").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("private-fixture-value"), "credential echoed");
        text.contains("Saved API key for Fixture Relay.")
    });
    assert!(process.0.wait().unwrap().success());
    let auth: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.path().join("auth.json")).unwrap()).unwrap();
    assert_eq!(auth["relay"]["type"], "api_key");
    assert_eq!(auth["relay"]["key"], "private-fixture-value");
    assert_eq!(
        auth["relay"]["endpoint"],
        "https://example.test/v1/chat/completions"
    );
    let mut settings = std::mem::MaybeUninit::<libc::termios>::uninit();
    assert_eq!(
        unsafe { libc::tcgetattr(slave.as_raw_fd(), settings.as_mut_ptr()) },
        0
    );
    let settings = unsafe { settings.assume_init() };
    assert_ne!(settings.c_lflag & libc::ECHO, 0);
}

fn auth_login_sigint_exits_while_waiting_for_browser_authorization() {
    let root = tempfile::tempdir().unwrap();
    let (mut master, _slave, mut process) =
        spawn_auth_login(root.path(), &["--no-browser", "openrouter"]);
    output_until(&mut master, |text| {
        text.contains("Continue in your browser: https://openrouter.ai/auth")
    });
    assert_eq!(
        unsafe { libc::kill(process.0.id() as libc::pid_t, libc::SIGINT) },
        0
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = process.0.try_wait().unwrap() {
            assert_eq!(status.code(), Some(130));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "sign-in did not exit after SIGINT"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(!root.path().join("auth.json").exists());
}

fn google_ai_ultra_login_validates_loopback_and_masks_manual_redirect() {
    use std::net::TcpStream;

    let root = tempfile::tempdir().unwrap();
    for manual in [false, true] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path())
            .env("TERM", "xterm-256color")
            .env(
                "PI_GOOGLE_AI_ULTRA_CLIENT_ID",
                "123-test.apps.googleusercontent.com",
            )
            .env("PI_GOOGLE_AI_ULTRA_CLIENT_SECRET", "fixture-client-secret")
            .args(["auth", "login", "google-ai-ultra", "--no-browser"]);
        let (mut master, slave, mut process) = spawn_child_pty(&mut command);
        let authorization = std::cell::RefCell::new(None);
        output_until(&mut master, |text| {
            assert!(!text.contains("fixture-client-secret"));
            if !text.contains("Paste the final redirect URL") {
                return false;
            }
            assert!(text.contains("Unpaid Services terms"));
            let url = text
                .lines()
                .find_map(|line| line.strip_prefix("Continue with Google in your browser: "))
                .unwrap()
                .trim();
            *authorization.borrow_mut() = Some(reqwest::Url::parse(url).unwrap());
            true
        });
        let authorization = authorization.into_inner().unwrap();
        assert_eq!(authorization.host_str(), Some("accounts.google.com"));
        let callback = authorization
            .query_pairs()
            .find(|(key, _)| key == "redirect_uri")
            .unwrap()
            .1;
        let state = authorization
            .query_pairs()
            .find(|(key, _)| key == "state")
            .unwrap()
            .1;
        let mut callback = reqwest::Url::parse(&callback).unwrap();
        assert_eq!(callback.host_str(), Some("127.0.0.1"));
        let request = |url: &reqwest::Url| {
            let mut socket = TcpStream::connect(("127.0.0.1", url.port().unwrap())).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            write!(
                socket,
                "GET {}?{} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
                url.path(),
                url.query().unwrap()
            )
            .unwrap();
            let mut body = String::new();
            socket.read_to_string(&mut body).unwrap();
            body
        };
        callback.set_query(Some("state=unrelated&code=unrelated"));
        assert!(request(&callback).contains("Invalid callback."));
        callback.set_query(None);
        callback
            .query_pairs_mut()
            .append_pair("state", &state)
            .append_pair("error", "access_denied");
        if manual {
            master.write_all(callback.as_str().as_bytes()).unwrap();
            master.write_all(b"\r").unwrap();
        } else {
            assert!(request(&callback).contains("Authorization failed."));
        }
        output_until(&mut master, |text| {
            assert!(!text.contains("error=access_denied"), "redirect echoed");
            text.contains("Google AI Ultra sign-in was canceled")
        });
        assert!(!process.0.wait().unwrap().success());
        let mut settings = std::mem::MaybeUninit::<libc::termios>::uninit();
        assert_eq!(
            unsafe { libc::tcgetattr(slave.as_raw_fd(), settings.as_mut_ptr()) },
            0
        );
        assert_ne!(unsafe { settings.assume_init() }.c_lflag & libc::ECHO, 0);
        assert!(!root.path().join("auth.json").exists());
    }
}

fn google_ai_ultra_tui_login_shows_terms_and_masks_redirect_input() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let opener = root.path().join(if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    });
    std::fs::write(&opener, "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(&opener, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::join_paths(
        std::iter::once(root.path().to_path_buf()).chain(
            std::env::var_os("PATH")
                .iter()
                .flat_map(std::env::split_paths),
        ),
    )
    .unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path())
        .env("TERM", "xterm-256color")
        .env("PATH", path)
        .env(
            "PI_GOOGLE_AI_ULTRA_CLIENT_ID",
            "123-test.apps.googleusercontent.com",
        )
        .env("PI_GOOGLE_AI_ULTRA_CLIENT_SECRET", "fixture-client-secret")
        .args([
            "--offline",
            "--no-session",
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--model",
            "fixture",
            "--tui-mode",
            "fullscreen",
        ]);
    let (mut master, _slave, _process) = spawn_child_pty(&mut command);
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/login google-ai-ultra\r").unwrap();
    output_until(&mut master, |text| {
        let text = strip_sgr(text);
        assert!(!text.contains("Paste or enter your API key"));
        text.contains("Sign in with Google (AI Ultra)")
            && text.contains("Unpaid Services terms")
            && text.contains("https://accounts.google.com/")
            && text.contains("Paste the final redirect URL")
    });
    master.write_all(b"fixture-redirect-secret").unwrap();
    output_until(&mut master, |text| {
        let text = strip_sgr(text);
        assert!(!text.contains("fixture-redirect-secret"));
        text.contains("••••")
    });
    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| {
        text.contains("Google AI Ultra sign-in cancelled")
    });
    assert!(!root.path().join("auth.json").exists());
}

fn bug_report_completion_consent_and_branch_export_in_both_modes() {
    use std::os::unix::fs::PermissionsExt;

    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(
            home.join("auth.json"),
            br#"{"relay":{"type":"api_key","key":"test-credential-value"}}"#,
        )
        .unwrap();
        std::fs::write(
            home.join("settings.json"),
            br#"{"defaultModel":"test-settings-value"}"#,
        )
        .unwrap();
        let session_path = root.path().join("session.jsonl");
        let saved_workspace = root.path().join("saved-workspace");
        std::fs::create_dir(&saved_workspace).unwrap();
        let mut session = pi_rs::Session::open(&session_path).unwrap();
        session.set_working_directory(&saved_workspace).unwrap();
        let anchor = session.head();
        session
            .append_user_with_images("inactive branch fixture".into(), vec![], None)
            .unwrap();
        session.checkout(anchor).unwrap();
        session
            .append_user_with_images("active branch fixture".into(), vec![], None)
            .unwrap();
        let session_id = session.session_id();
        drop(session);

        let mut master_fd = -1;
        let mut slave_fd = -1;
        let mut size = libc::winsize {
            ws_row: 32,
            ws_col: 120,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master_fd,
                    &mut slave_fd,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::addr_of_mut!(size),
                )
            },
            0
        );
        let mut master = unsafe { File::from_raw_fd(master_fd) };
        let slave = unsafe { File::from_raw_fd(slave_fd) };
        let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
        assert_eq!(
            unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0
        );
        let _process = Process(
            Command::new(env!("CARGO_BIN_EXE_pi"))
                .current_dir(root.path())
                .env("PI_RS_HOME", &home)
                .env("PI_RS_BUG_TEST_SECRET", "test-environment-value")
                .env("TERM", "xterm-256color")
                .args([
                    "--no-trust",
                    "--no-mcp",
                    "--no-extensions",
                    "--offline",
                    "--provider",
                    "ollama",
                    "--model",
                    "fixture",
                    "--tui-mode",
                    mode,
                    "--session",
                ])
                .arg(&session_path)
                .stdin(Stdio::from(slave.try_clone().unwrap()))
                .stdout(Stdio::from(slave.try_clone().unwrap()))
                .stderr(Stdio::from(slave))
                .spawn_with_intro_seen()
                .unwrap(),
        );
        let archives = || {
            std::fs::read_dir(root.path())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|extension| extension == "zip"))
                .collect::<Vec<_>>()
        };
        output_until(&mut master, |text| text.contains("Enter to send"));
        let journal = std::fs::read(&session_path).unwrap();
        master.write_all(b"/bu\t").unwrap();
        output_until(&mut master, |text| text.contains("/bug"));
        master.write_all(b" cancelled description\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Metadata and diagnostics only")
        });
        assert!(archives().is_empty());
        master.write_all(b"\x1b").unwrap();
        output_until(&mut master, |text| text.contains("Bug report cancelled"));
        assert!(archives().is_empty());

        master.write_all(b"/bug example description\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Include current-branch transcript")
        });
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| text.contains("Bug report exported to:"));
        let paths = archives();
        assert_eq!(paths.len(), 1);
        let path = &paths[0];
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o077, 0);
        let mut archive = zip::ZipArchive::new(File::open(path).unwrap()).unwrap();
        assert_eq!(archive.len(), 2);
        assert!(archive.by_name("session.jsonl").is_err());
        let mut metadata = String::new();
        archive
            .by_name("report.json")
            .unwrap()
            .read_to_string(&mut metadata)
            .unwrap();
        let report: serde_json::Value = serde_json::from_str(&metadata).unwrap();
        assert_eq!(report["description"], "example description");
        assert_eq!(report["sessionId"], session_id.to_string());
        assert_eq!(report["transcriptIncluded"], false);
        let mut diagnostics = String::new();
        archive
            .by_name("diagnostics.json")
            .unwrap()
            .read_to_string(&mut diagnostics)
            .unwrap();
        let details: serde_json::Value = serde_json::from_str(&diagnostics).unwrap();
        assert_eq!(details["userMessages"], 1);
        for marker in [
            "active branch fixture",
            "inactive branch fixture",
            "test-credential-value",
            "test-settings-value",
            "test-environment-value",
            "cancelled description",
        ] {
            assert!(!metadata.contains(marker) && !diagnostics.contains(marker));
        }
        drop(archive);
        std::fs::remove_file(path).unwrap();

        master.write_all(b"/bug\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Include current-branch transcript")
        });
        master.write_all(b"\x1b[B\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Bug report exported to:") && !archives().is_empty()
        });
        let paths = archives();
        assert_eq!(paths.len(), 1);
        let mut archive = zip::ZipArchive::new(File::open(&paths[0]).unwrap()).unwrap();
        assert_eq!(archive.len(), 3);
        let report: serde_json::Value =
            serde_json::from_reader(archive.by_name("report.json").unwrap()).unwrap();
        assert!(report["description"].is_null());
        assert_eq!(report["transcriptIncluded"], true);
        let mut file = archive.by_name("session.jsonl").unwrap();
        assert_eq!(file.unix_mode().unwrap() & 0o777, 0o600);
        let mut transcript = String::new();
        file.read_to_string(&mut transcript).unwrap();
        let records = transcript
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let branch = pi_rs::Session::from_serialized_records(records).unwrap();
        assert_eq!(branch.current_messages().len(), 1);
        assert!(transcript.contains("active branch fixture"));
        assert!(!transcript.contains("inactive branch fixture"));
        assert_eq!(std::fs::read(&session_path).unwrap(), journal);
        assert!(!saved_workspace.read_dir().unwrap().any(|entry| {
            entry
                .unwrap()
                .path()
                .extension()
                .is_some_and(|extension| extension == "zip")
        }));
    }
}

fn typing_redraws_in_a_synchronized_frame() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let mut master_fd = -1;
        let mut slave_fd = -1;
        let mut size = libc::winsize {
            ws_row: 32,
            ws_col: 110,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master_fd,
                    &mut slave_fd,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::addr_of_mut!(size),
                )
            },
            0
        );
        let mut master = unsafe { File::from_raw_fd(master_fd) };
        let slave = unsafe { File::from_raw_fd(slave_fd) };
        let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
        assert_eq!(
            unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0
        );
        let _process = Process(
            Command::new(env!("CARGO_BIN_EXE_pi"))
                .current_dir(root.path())
                .env("PI_RS_HOME", root.path().join("home"))
                .env("TERM", "xterm-256color")
                .args(["--no-trust", "--no-mcp", "--offline", "--tui-mode", mode])
                .stdin(Stdio::from(slave.try_clone().unwrap()))
                .stdout(Stdio::from(slave.try_clone().unwrap()))
                .stderr(Stdio::from(slave))
                .spawn_with_intro_seen()
                .unwrap(),
        );
        output_until(&mut master, |text| text.contains("Enter to send"));
        master.write_all(b"flicker check").unwrap();
        output_until(&mut master, |text| {
            text.split("\x1b[?2026h").skip(1).any(|frame| {
                frame.split_once("\x1b[?2026l").is_some_and(|(body, _)| {
                    body.contains("flicker check")
                        && body.contains(if mode == "fullscreen" {
                            "\x1b[2J"
                        } else {
                            "\x1b[J"
                        })
                })
            })
        });
    }
}

fn fullscreen_widget_terminal(
    widgets: &[(&str, Vec<String>)],
) -> (tempfile::TempDir, File, Process) {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    std::fs::write(
        home.join("settings.json"),
        r#"{"fullscreenScrollbar":"always","showHardwareCursor":true}"#,
    )
    .unwrap();
    let session_path = root.path().join("session.jsonl");
    let mut session = pi_rs::Session::open(&session_path).unwrap();
    for index in 0..80 {
        session
            .append_user_with_images(format!("history-row-{index:02}"), vec![], None)
            .unwrap();
    }
    drop(session);

    let extension = root.path().join("widgets.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, sys
if '--pi-rs-extension-v1' in sys.argv:
    request = json.load(sys.stdin)
    result = {'id':'widgets-fixture','dependencies':[],'commands':[],'tools':[],
              'lifecycle_hook':True,'session_lifecycle_hook':True,'lifecycle_host_calls':True} if request['type'] == 'describe' else None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
else:
    event = json.loads(sys.stdin.readline())['request']['event']
    if event['type'] == 'session_start':
        for key, (placement, lines) in enumerate(json.loads(os.environ['PI_TEST_WIDGETS'])):
            print(json.dumps({'type':'ui','request':{'method':'setWidget','widgetKey':str(key),
                  'widgetPlacement':placement,'widgetLines':lines}}), flush=True)
            assert json.loads(sys.stdin.readline()) == {'Ok':None}
    print(json.dumps({'type':'complete','response':{'Ok':None}}), flush=True)
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let (master, process) = spawn_capability_test_terminal(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("PI_TEST_WIDGETS", serde_json::to_string(widgets).unwrap())
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--tui-mode",
                "fullscreen",
                "--model",
                "fixture",
                "--session",
            ])
            .arg(&session_path)
            .arg("--extension")
            .arg(&extension),
    );
    (root, master, process)
}

fn wait_for_widget_frame(master: &mut File, predicate: impl Fn(&str) -> bool) {
    output_until(master, |text| {
        text.split("\x1b[?2026h")
            .skip(1)
            .filter_map(|frame| frame.split_once("\x1b[?2026l").map(|(body, _)| body))
            .any(&predicate)
    });
}

fn resize_widget_terminal(master: &File, process: &Process, rows: u16, columns: u16) {
    let size = libc::winsize {
        ws_row: rows,
        ws_col: columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &size) },
        0
    );
    assert_eq!(
        unsafe { libc::kill(process.0.id() as libc::pid_t, libc::SIGWINCH) },
        0
    );
}

fn dialog_prefill_scrolls_to_unicode_tail_and_keeps_empty_rename_open() {
    let set_column = regex::Regex::new(r"\x1b\[(?:[0-9]+;)?([0-9]+)[GH]\x1b\[\?25h").unwrap();
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let sessions = root.path().join("sessions");
        std::fs::create_dir(&home).unwrap();
        std::fs::create_dir(&sessions).unwrap();
        std::fs::write(
            home.join("settings.json"),
            br#"{"showHardwareCursor":true}"#,
        )
        .unwrap();
        std::fs::write(home.join("models.json"), br#"{"providers":{"ollama":{"baseUrl":"http://127.0.0.1:1/v1","models":[{"id":"alpha"}]}}}"#).unwrap();

        let path = sessions.join("fixture.jsonl");
        let mut session = pi_rs::Session::open(&path).unwrap();
        session.set_working_directory(root.path()).unwrap();
        session
            .append_user_with_images("fixture user".into(), vec![], None)
            .unwrap();
        let record = session.head();
        session
            .set_label(record, Some("existing label".into()))
            .unwrap();
        let long = format!("{}-TAIL終", "界".repeat(40));
        session.set_name(&long).unwrap();
        drop(session);

        let (mut master, _slave, process) = spawn_child_pty(
            Command::new(env!("CARGO_BIN_EXE_pi"))
                .current_dir(root.path())
                .env("PI_RS_HOME", &home)
                .env("TERM", "xterm-256color")
                .args([
                    "--offline",
                    "--no-trust",
                    "--no-mcp",
                    "--tui-mode",
                    mode,
                    "--provider",
                    "ollama",
                    "--model",
                    "alpha",
                    "--endpoint",
                    "http://127.0.0.1:1/v1/chat/completions",
                    "--session",
                ])
                .arg(&path)
                .arg("--session-dir")
                .arg(&sessions),
        );
        output_until(&mut master, |text| text.contains("Enter to send"));
        resize_widget_terminal(&master, &process, 30, 38);
        let send = |master: &mut File, text: &str| master.write_all(text.as_bytes()).unwrap();
        let wait_for_heading = |master: &mut File, heading: &str, column: &str| {
            wait_for_widget_frame(master, |frame| {
                frame.contains(heading)
                    && set_column
                        .captures_iter(frame)
                        .last()
                        .is_some_and(|cursor| &cursor[1] == column)
            });
        };

        let exercise_joined_grapheme = |master: &mut File, widths: [u16; 2]| {
            for width in widths {
                let column = width.to_string();
                resize_widget_terminal(master, &process, 30, width);
                send(
                    master,
                    &format!("\x1b[F\x15\x1b[200~{}👩💻\x1b[201~", "ab".repeat(20)),
                );
                wait_for_heading(master, "💻", &column);
                send(master, "\x1b[D\x1b[200~\u{200d}\x1b[201~");
                wait_for_heading(master, "👩‍💻", &column);

                // A displayed cursor after the joined glyph still edits inside it.
                send(master, "X");
                resize_widget_terminal(master, &process, 30, 38);
                wait_for_widget_frame(master, |frame| frame.contains("👩‍X💻"));
                resize_widget_terminal(master, &process, 30, width);
                send(master, "\x1b[45;5u");
                wait_for_heading(master, "👩‍💻", &column);

                send(master, "\x1b[3~");
                wait_for_widget_frame(master, |frame| {
                    frame.contains("👩‍")
                        && !frame.contains('💻')
                        && set_column
                            .captures_iter(frame)
                            .last()
                            .is_some_and(|cursor| cursor[1] == column)
                });
                send(master, "\x1b[45;5u");
                wait_for_heading(master, "👩‍💻", &column);

                send(master, "\x1b[45;5u");
                resize_widget_terminal(master, &process, 30, 38);
                wait_for_widget_frame(master, |frame| frame.contains("👩💻"));
            }
        };

        send(&mut master, &format!("\x1b[200~/model {long}\x1b[201~\r"));
        // A left edge that lands inside a wide glyph omits that glyph. The
        // displayed suffix ends at column 36, so the end cursor is at 37.
        wait_for_heading(
            &mut master,
            &format!("Select model · {}-TAIL終", "界".repeat(7)),
            "37",
        );
        send(&mut master, "\x1b[H");
        wait_for_heading(
            &mut master,
            &format!("Select model · {}", "界".repeat(11)),
            "16",
        );
        send(&mut master, "\x1b[F");
        wait_for_heading(
            &mut master,
            &format!("Select model · {}-TAIL終", "界".repeat(7)),
            "37",
        );
        resize_widget_terminal(&master, &process, 30, 18);
        wait_for_heading(&mut master, "Select model · 終", "18");
        resize_widget_terminal(&master, &process, 30, 17);
        wait_for_heading(&mut master, &format!("{}-TAIL終", "界".repeat(4)), "16");
        send(&mut master, "\x1b[D");
        wait_for_heading(&mut master, "Select model · 終", "16");
        send(&mut master, "x\x1b[D");
        wait_for_heading(&mut master, "Select model · Lx", "17");
        send(&mut master, "\x1b[45;5u");
        wait_for_heading(&mut master, "Select model · 終", "16");
        send(&mut master, "\x1b[F");
        wait_for_heading(&mut master, &format!("{}-TAIL終", "界".repeat(4)), "16");
        resize_widget_terminal(&master, &process, 30, 15);
        wait_for_heading(&mut master, &format!("{}-TAIL終", "界".repeat(3)), "14");
        resize_widget_terminal(&master, &process, 30, 12);
        wait_for_heading(&mut master, &format!("{}-TAIL終", "界".repeat(2)), "12");
        send(&mut master, "\x1b[H");
        wait_for_heading(&mut master, &"界".repeat(6), "1");
        send(&mut master, "x");
        wait_for_heading(&mut master, &format!("x{}", "界".repeat(5)), "2");
        exercise_joined_grapheme(&mut master, [17, 18]);
        send(&mut master, "\x1b");
        wait_for_widget_frame(&mut master, |frame| {
            !frame.contains("Select model") && frame.contains("\x1b[?25h")
        });

        resize_widget_terminal(&master, &process, 30, 38);
        send(&mut master, "/resume\r");
        wait_for_widget_frame(&mut master, |frame| frame.contains("Resume session"));
        send(&mut master, "\x12");
        wait_for_heading(
            &mut master,
            &format!("Rename session · {}-TAIL終", "界".repeat(6)),
            "37",
        );

        resize_widget_terminal(&master, &process, 30, 20);
        wait_for_heading(&mut master, "Rename session · 終", "20");
        resize_widget_terminal(&master, &process, 30, 19);
        wait_for_heading(&mut master, &format!("{}-TAIL終", "界".repeat(5)), "18");
        send(&mut master, "\x1b[D");
        wait_for_heading(&mut master, "Rename session · 終", "18");
        send(&mut master, "x\x1b[D");
        wait_for_heading(&mut master, "Rename session · Lx", "19");
        send(&mut master, "\x1b[45;5u");
        wait_for_heading(&mut master, "Rename session · 終", "18");
        send(&mut master, "\x1b[F");
        wait_for_heading(&mut master, &format!("{}-TAIL終", "界".repeat(5)), "18");
        resize_widget_terminal(&master, &process, 30, 17);
        wait_for_heading(&mut master, &format!("{}-TAIL終", "界".repeat(4)), "16");
        resize_widget_terminal(&master, &process, 30, 13);
        wait_for_heading(&mut master, &format!("{}-TAIL終", "界".repeat(2)), "12");
        send(&mut master, "!");
        wait_for_heading(&mut master, "-TAIL終!", "13");
        send(&mut master, "\x1b[45;5u");
        wait_for_heading(&mut master, "-TAIL終", "12");
        send(&mut master, "\x1b[45;5u");
        wait_for_heading(&mut master, "Rename sessio", "1");
        send(&mut master, "\r");
        wait_for_heading(&mut master, "Rename sessio", "1");
        assert_eq!(
            pi_rs::Session::snapshot(&path).unwrap().name(),
            Some(long.as_str())
        );
        send(&mut master, "\x1b");
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains("Resume sessio") && !frame.contains("Rename sessio")
        });
        send(&mut master, "\x12");
        wait_for_heading(&mut master, "-TAIL終", "12");
        exercise_joined_grapheme(&mut master, [19, 20]);
        send(&mut master, "\x1b");
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains("Resume session") && !frame.contains("Rename session")
        });
        send(&mut master, "\x1b");
        wait_for_widget_frame(&mut master, |frame| {
            !frame.contains("Resume sessio") && frame.contains("\x1b[?25h")
        });

        resize_widget_terminal(&master, &process, 30, 38);
        send(&mut master, "/tree\r");
        wait_for_widget_frame(&mut master, |frame| frame.contains("Session tree"));
        send(&mut master, "L");
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains("Label record") && frame.contains("existing label")
        });
        send(
            &mut master,
            "\x1b[45;5u\x1b[200~ \u{3000}trimmed label\u{00a0} \x1b[201~\r",
        );
        wait_for_widget_frame(&mut master, |frame| frame.contains("Session tree"));
        assert_eq!(
            pi_rs::Session::snapshot(&path)
                .unwrap()
                .labels()
                .get(&record)
                .map(String::as_str),
            Some("trimmed label")
        );
        send(&mut master, "L");
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains("Label record") && frame.contains("trimmed label")
        });
        send(
            &mut master,
            "\x1b[45;5u\x1b[200~ \u{3000}\u{feff}\x1b[201~\r",
        );
        wait_for_widget_frame(&mut master, |frame| {
            frame.contains("Session tree") && !frame.contains("trimmed label")
        });
        assert!(
            !pi_rs::Session::snapshot(&path)
                .unwrap()
                .labels()
                .contains_key(&record)
        );
    }
}

fn tall_widget(label: &str) -> Vec<String> {
    std::iter::once(label.to_owned())
        .chain((0..9).map(|i| format!("{label}-filler-{i}")))
        .collect()
}

fn fullscreen_extension_widgets_stay_with_editor_when_scrolling_and_resizing() {
    let (_root, mut master, process) = fullscreen_widget_terminal(&[
        ("aboveEditor", tall_widget("dock-above")),
        ("belowEditor", vec!["dock-below".into()]),
    ]);
    let assert_dock = |frame: &str, draft: &str| {
        let above = frame.find("dock-above").expect("above-editor widget");
        let editor = frame.find(draft).expect("editor draft");
        let below = frame.find("dock-below").expect("below-editor widget");
        assert!(
            above < editor && editor < below,
            "unexpected dock: {frame:?}"
        );
    };
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("dock-below") && frame.contains("history-row-79")
    });

    master.write_all(b"dock-draft").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        if !frame.contains("history-row-79") || !frame.contains("dock-draft") {
            return false;
        }
        assert_dock(frame, "dock-draft");
        true
    });
    master.write_all(b"\x1b[5~").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        if !frame.contains("history-row-")
            || frame.contains("history-row-79")
            || !frame.contains("dock-draft")
        {
            return false;
        }
        assert_dock(frame, "dock-draft");
        true
    });

    // Ctrl+Shift+F, followed by text that exists only in the fixed widget.
    master.write_all(b"\x1b[102;6udock-above").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("dock-above-filler-0") && frame.contains("No matches")
    });
    master.write_all(b"\x1b").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("dock-draft") && !frame.contains("No matches")
    });

    resize_widget_terminal(&master, &process, 9, 72);
    master.write_all(b"-short").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        if !frame.contains("dock-draft-short") || frame.contains("dock-above-filler-8") {
            return false;
        }
        assert_dock(frame, "dock-draft-short");
        // The scroll thumb occupies the one remaining transcript row.
        assert!(frame.contains("┃") && !frame.contains("│"), "{frame:?}");
        true
    });
}

fn fullscreen_extension_widgets_yield_to_search_on_a_short_terminal() {
    let (_root, mut master, process) = fullscreen_widget_terminal(&[
        ("aboveEditor", tall_widget("dock-above")),
        ("belowEditor", tall_widget("dock-below")),
    ]);
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("dock-above") && frame.contains("dock-below")
    });
    resize_widget_terminal(&master, &process, 9, 72);
    master.write_all(b"preserved-draft").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("\x1b[9;1H")
            && !frame.contains("\x1b[10;1H")
            && frame.contains("preserved-draft")
            && frame.contains("dock-below")
    });

    master.write_all(b"\x1b[102;6u").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Find in transcript")
            && frame.contains("preserved-draft")
            && frame.contains("\x1b[?25h")
    });
    master.write_all(b"history-row-79").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains(" 1/1 ")
            && frame.contains("history-row-79")
            && frame.contains("preserved-draft")
    });
    master.write_all(b"x").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("history-row-79x") && frame.contains("No matches")
    });
    master.write_all(b"\x1b").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("preserved-draft")
            && frame.contains("dock-below")
            && !frame.contains("No matches")
    });
}

fn fullscreen_extension_widgets_yield_to_settings_pagination() {
    let (_root, mut master, _process) = fullscreen_widget_terminal(&[
        ("aboveEditor", tall_widget("above-first")),
        ("aboveEditor", tall_widget("above-second")),
        ("belowEditor", tall_widget("below-first")),
        ("belowEditor", tall_widget("below-second")),
    ]);
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("above-first") && frame.contains("below-second-filler-8")
    });
    master.write_all(b"/settings\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        if !frame.contains("Settings") || !frame.contains("(1/") {
            return false;
        }
        assert!(
            frame.contains("Auto-compact") && frame.contains("Editor padding"),
            "{frame:?}"
        );
        true
    });
    master.write_all(b"\x1b[6~").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Settings") && frame.contains("(11/")
    });
    master.write_all(b"\x1b[5~").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("Settings") && frame.contains("(1/")
    });
    master.write_all(b"\x1b").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        frame.contains("above-first") && frame.contains("below-second-filler-8")
    });
}

fn terminal_appearance_notifications_follow_the_saved_theme_selection() {
    let root = tempfile::tempdir().unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path().join("home"))
            .env("TERM", "xterm-256color")
            .args(["--offline", "--no-trust", "--no-mcp", "--use-theme", "dark"])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b[?2031h"));
        assert!(!text.contains("\x1b[?996n"));
        text.contains("\x1b]11;?\x07") && text.contains("Enter to send")
    });
    master.write_all(b"\x1b[?1;2c/reload\r").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b[?2031h"));
        assert!(!text.contains("\x1b[?996n"));
        text.contains("Reloaded settings") && text.contains("\x1b]11;?\x07")
    });
    master.write_all(b"\x1b[?1;2c/theme light/dark\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("\x1b[?2031h\x1b[?996n") && text.contains("\x1b]11;?\x07")
    });
    master.write_all(b"/theme light\r").unwrap();
    output_until(&mut master, |text| text.contains("\x1b[?2031l"));
    master.write_all(b"/theme system\r").unwrap();
    output_until(&mut master, |text| text.contains("\x1b[?2031h\x1b[?996n"));
    master.write_all(b"/quit\r").unwrap();
    output_until(&mut master, |text| text.contains("\x1b[?2031l"));
}

fn reload_applies_saved_theme_changes_without_overriding_cli_selection() {
    for explicit_theme in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let settings = home.join("settings.json");
        std::fs::write(&settings, br#"{"theme":"dark"}"#).unwrap();
        let mut master_fd = -1;
        let mut slave_fd = -1;
        let mut size = libc::winsize {
            ws_row: 32,
            ws_col: 110,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master_fd,
                    &mut slave_fd,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::addr_of_mut!(size),
                )
            },
            0
        );
        let mut master = unsafe { File::from_raw_fd(master_fd) };
        let slave = unsafe { File::from_raw_fd(slave_fd) };
        let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
        assert_eq!(
            unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0
        );
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--tui-mode",
                "fullscreen",
            ]);
        if explicit_theme {
            command.args(["--use-theme", "dark"]);
        }
        let _process = Process(
            command
                .stdin(Stdio::from(slave.try_clone().unwrap()))
                .stdout(Stdio::from(slave.try_clone().unwrap()))
                .stderr(Stdio::from(slave))
                .spawn_with_intro_seen()
                .unwrap(),
        );

        output_until(&mut master, |text| {
            assert!(!text.contains("\x1b[?2031h"));
            text.contains("Enter to send") && text.contains("\x1b]11;?\x07")
        });
        std::fs::write(&settings, br#"{"theme":"system"}"#).unwrap();
        master.write_all(b"\x1b[?1;2c/reload\r").unwrap();
        output_until(&mut master, |text| {
            let queries = text.matches("\x1b]11;?\x07").count();
            assert!(queries <= 1);
            if explicit_theme {
                assert!(!text.contains("\x1b[?2031h"));
            }
            text.contains("Reloaded settings")
                && queries == 1
                && (explicit_theme || text.contains("\x1b[?2031h"))
        });
        if !explicit_theme {
            master.write_all(b"\x1b[?997;2n").unwrap();
        }
        master.write_all(b"\x1b[?1;2c/settings\r").unwrap();
        output_until(&mut master, |text| {
            assert!(!text.contains("\x1b]11;?\x07"));
            text.contains("Auto-compact")
        });
        master.write_all(b"Theme").unwrap();
        let expected = if explicit_theme { "dark" } else { "system" };
        output_until(&mut master, |text| {
            settings_row_shows(text, "Theme", expected)
        });
    }
}

fn malformed_models_json_warns_at_terminal_startup_and_reload() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    let models = home.join("models.json");
    std::fs::write(&models, "{,}").unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        prepare_gate(&socket);
        let mut request = String::new();
        let mut reader = BufReader::new(&socket);
        reader.read_line(&mut request).unwrap();
        assert!(request.starts_with("GET /v1/models "), "{request}");
        loop {
            request.clear();
            if reader.read_line(&mut request).unwrap() == 0 || request == "\r\n" {
                break;
            }
        }
        let body = r#"{"data":[
            {"id":"qwen2.5:7b"},
            {"id":"company/private-model"},
            {"id":"company/private-model:high"},
            {"id":"company/ambiguous:high"},
            {"id":"company/shared"}
        ]}"#;
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
    });
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 180,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env_clear()
            .env("HOME", &home)
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .env("ANTHROPIC_API_KEY", "fixture-builtin-key")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-session",
                "--tui-mode",
                "regular",
                "--provider",
                "ollama",
                "--model",
                "qwen2.5:7b",
                "--endpoint",
                &endpoint,
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| {
        text.contains("models.json error:") && text.contains("Enter to send")
    });

    let mut profiles = serde_json::json!({
        "providers": {
            "ollama": {"models": [{"id": "company/cold:high"}]},
            "anthropic": {
                "baseUrl": "http://127.0.0.1:1",
                "apiKey": "fixture-key",
                "models": [
                    {"id": "company/literal:high"},
                    {"id": "company/ambiguous:high"},
                    {"id": "company/cold:high"},
                    {"id": "inactive/stale-model"},
                    {"id": "ollama/qwen2.5:7b"}
                ]
            }
        }
    });
    std::fs::write(&models, profiles.to_string()).unwrap();
    submit_model_query(&mut master, "company/cold:high");
    output_until(&mut master, |text| {
        text.contains(r#"Model "company/cold:high" is ambiguous"#)
    });

    submit_model_query(&mut master, "qwen2.5:7b");
    output_until(&mut master, |text| text.contains("Model: qwen2.5:7b"));
    server.join().unwrap();

    submit_model_query(&mut master, "company/ambiguous:high");
    output_until(&mut master, |text| {
        text.contains(r#"Model "company/ambiguous:high" is ambiguous"#)
    });
    submit_model_query(&mut master, "ollama/company/ambiguous:high");
    output_until(&mut master, |text| {
        text.contains("Model: company/ambiguous:high")
    });

    submit_model_query(&mut master, "company/shared");
    output_until(&mut master, |text| text.contains("Model: company/shared"));
    profiles["providers"]["anthropic"]["models"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"id": "company/shared"}));
    std::fs::write(&models, profiles.to_string()).unwrap();
    submit_model_query(&mut master, "company/shared");
    output_until(&mut master, |text| {
        text.contains(r#"Model "company/shared" is ambiguous"#)
    });

    submit_model_query(&mut master, "inactive/stale-model");
    output_until(&mut master, |text| {
        text.contains("Model: inactive/stale-model")
    });
    // The exact literal belongs to Anthropic even when Ollama is active.
    submit_model_query(&mut master, "ollama/qwen2.5:7b");
    output_until(&mut master, |text| text.contains("Model: qwen2.5:7b"));
    submit_model_query(&mut master, "COMPANY/LITERAL:HIGH");
    output_until(&mut master, |text| {
        text.contains("Model: company/literal:high")
    });
    submit_model_query(&mut master, "ollama/qwen2.5:7b");
    output_until(&mut master, |text| text.contains("Model: qwen2.5:7b"));

    std::fs::write(&models, "{,}").unwrap();
    submit_model_query(&mut master, "inactive/stale-model");
    output_until(&mut master, |text| {
        text.contains(r#"unknown model provider "inactive""#)
    });
    submit_model_query(&mut master, "company/private-model");
    output_until(&mut master, |text| {
        text.contains("Model: company/private-model")
    });
    submit_model_query(&mut master, "anthropic/claude-opus-4-6");
    output_until(&mut master, |text| text.contains("Model: claude-opus-4-6"));
    submit_model_query(&mut master, "company/private-model:high");
    output_until(&mut master, |text| {
        text.contains("Model: company/private-model:high")
    });
    submit_model_query(&mut master, "company/private");
    output_until(&mut master, |text| {
        text.contains(r#"unknown model provider "company""#)
    });

    std::fs::write(&models, r#"{"providers":[]}"#).unwrap();
    master.write_all(b"/reload\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("invalid model configuration") && text.contains("Reloaded settings")
    });

    std::fs::remove_file(&models).unwrap();
    std::fs::create_dir(&models).unwrap();
    master.write_all(b"/reload\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("could not read the file") && text.contains("Reloaded settings")
    });

    std::fs::remove_dir(&models).unwrap();
    std::fs::write(&models, "{}").unwrap();
    master.write_all(b"/reload\r").unwrap();
    output_until(&mut master, |text| text.contains("Reloaded settings"));
    master.write_all(b"prompt-still-usable").unwrap();
    output_until(&mut master, |text| text.contains("prompt-still-usable"));
}

fn terminal_color_and_hyperlink_capabilities_apply_at_startup_and_reload_in_both_modes() {
    const RGB: &str = "\x1b[38;2;255;0;0m";
    const INDEXED: &str = "\x1b[38;5;196m";
    const RGB_BG: &str = "\x1b[48;2;128;128;128m";
    const INDEXED_BG: &str = "\x1b[48;5;244m";
    const TRANSCRIPT: &str = "committed terminal fixture";
    const URL: &str = "https://example.com/terminal";
    let osc_link = format!("\x1b]8;;{URL}\x1b\\");
    for mode in ["regular", "fullscreen"] {
        for (configured, env, before, after) in
            [(false, "1", INDEXED, RGB), (true, "0", RGB, INDEXED)]
        {
            let root = tempfile::tempdir().unwrap();
            let home = root.path().join("home");
            std::fs::create_dir_all(home.join("themes")).unwrap();
            let session_path = root.path().join("session.jsonl");
            pi_rs::Session::open(&session_path)
                .unwrap()
                .append_user_with_images(format!("{TRANSCRIPT} {URL}"), vec![], None)
                .unwrap();
            let settings = home.join("settings.json");
            std::fs::write(
                &settings,
                serde_json::json!({"theme":"color-fixture","terminal":{"trueColor":configured,"hyperlinks":configured}})
                    .to_string(),
            )
            .unwrap();
            let mut theme: serde_json::Value =
                serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
            theme["name"] = serde_json::json!("color-fixture");
            theme["colors"]["border"] = serde_json::json!("#ff0000");
            theme["colors"]["userMessageBg"] = serde_json::json!("#808080");
            std::fs::write(home.join("themes/color-fixture.json"), theme.to_string()).unwrap();

            let (mut master, _process) = spawn_capability_test_terminal(
                Command::new(env!("CARGO_BIN_EXE_pi"))
                    .current_dir(root.path())
                    .env("PI_RS_HOME", &home)
                    .env("TERM", "xterm-256color")
                    .env("PI_TRUE_COLOR", env)
                    .env("PI_HYPERLINKS", env)
                    .env_remove("NO_COLOR")
                    .args([
                        "--offline",
                        "--no-trust",
                        "--no-mcp",
                        "--no-extensions",
                        "--tui-mode",
                        mode,
                        "--session",
                    ])
                    .arg(&session_path),
            );
            output_until(&mut master, |text| {
                assert!(
                    !text.contains(after),
                    "unexpected color mode before reload in {mode}"
                );
                if before == INDEXED {
                    assert!(!text.contains("\x1b[38;2;") && !text.contains("\x1b[48;2;"));
                }
                let background = if configured { RGB_BG } else { INDEXED_BG };
                let ready = text.contains("Enter to send")
                    && text.contains(TRANSCRIPT)
                    && text.contains(before)
                    && text.contains(background)
                    && text.contains(URL);
                if ready {
                    assert_eq!(text.contains(&osc_link), configured, "{mode}");
                }
                ready
            });
            std::fs::write(
                &settings,
                br#"{"theme":"color-fixture","terminal":{"trueColor":"auto","hyperlinks":"auto"}}"#,
            )
            .unwrap();
            master.write_all(b"/reload\r").unwrap();
            output_until(&mut master, |text| {
                let background = if configured { INDEXED_BG } else { RGB_BG };
                // Typing /reload can redraw the transcript using the old settings.
                // Match the transcript and its link in the completed reload frame.
                text.split("\x1b[?2026h")
                    .skip(1)
                    .filter_map(|frame| frame.split_once("\x1b[?2026l"))
                    .map(|(frame, _)| frame)
                    .any(|frame| {
                        let ready = frame.contains("Reloaded settings")
                            && frame.contains(TRANSCRIPT)
                            && frame.contains(after)
                            && frame.contains(background)
                            && frame.contains(URL);
                        if ready {
                            assert_eq!(frame.contains(&osc_link), !configured, "{mode}");
                        }
                        ready
                    })
            });
        }
    }
}

fn markdown_show_link_urls_redraws_saved_messages_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().canonicalize().unwrap();
        let home = workspace.join("home");
        std::fs::create_dir(&home).unwrap();
        let settings_path = home.join("settings.json");
        std::fs::write(
            &settings_path,
            br#"{"terminal":{"hyperlinks":true},"markdown":{"codeBlockIndent":""}}"#,
        )
        .unwrap();

        let local = workspace.join("source.md");
        std::fs::write(&local, "").unwrap();
        let local_url = reqwest::Url::from_file_path(&local).unwrap();
        let file_link = format!("\x1b]8;;{local_url}\x1b\\");
        let session_path = workspace.join("session.jsonl");
        pi_rs::Session::open(&session_path)
            .unwrap()
            .append_user_with_images(
                "[Local](source.md:23:5) [Missing](missing.md)".into(),
                vec![],
                None,
            )
            .unwrap();
        let (mut master, _process) = spawn_capability_test_terminal(
            Command::new(env!("CARGO_BIN_EXE_pi"))
                .current_dir(&workspace)
                .env("PI_RS_HOME", &home)
                .env("TERM", "xterm-256color")
                .args([
                    "--offline",
                    "--no-trust",
                    "--no-mcp",
                    "--no-extensions",
                    "--tui-mode",
                    mode,
                    "--session",
                ])
                .arg(&session_path),
        );
        let shows_target = |text: &str| text.contains(" (source.md:23:5)");
        output_until(&mut master, |text| {
            let ready = text.contains("Enter to send") && text.contains(" (missing.md)");
            if ready {
                assert!(text.contains(&file_link), "{mode}: {text}");
                assert!(!shows_target(text), "{mode}: {text}");
                assert!(!text.contains("\x1b]8;;missing.md"), "{mode}: {text}");
            }
            ready
        });

        master.write_all(b"/settings\r").unwrap();
        output_until(&mut master, |text| text.contains("Settings"));
        master.write_all(b"Show link URLs").unwrap();
        output_until(&mut master, |text| {
            settings_row_shows(text, "Show link URLs", "false")
        });
        master.write_all(b"\r").unwrap();
        let redrawn = std::cell::Cell::new(false);
        output_until(&mut master, |text| {
            redrawn.set(redrawn.get() || (shows_target(text) && text.contains(&file_link)));
            settings_row_shows(text, "Show link URLs", "true")
        });
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(settings_path).unwrap()).unwrap();
        assert_eq!(saved["markdown"]["showLinkUrls"], true);
        assert_eq!(saved["markdown"]["codeBlockIndent"], "");
        master.write_all(b"\x03").unwrap();
        if !redrawn.get() {
            output_until(&mut master, |text| {
                shows_target(text) && text.contains(&file_link)
            });
        }
    }
}

fn markdown_show_link_urls_respects_trusted_project_override() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().canonicalize().unwrap();
    let home = workspace.join("home");
    let project = workspace.join(".pi");
    std::fs::create_dir(&home).unwrap();
    std::fs::create_dir(&project).unwrap();
    let user_settings = home.join("settings.json");
    let project_settings = project.join("settings.json");
    let user_contents =
        br#"{"radiusIntroShown":true,"terminal":{"hyperlinks":true},"markdown":{"showLinkUrls":true}}"#;
    let project_contents = br#"{"markdown":{"showLinkUrls":false}}"#;
    std::fs::write(&user_settings, user_contents).unwrap();
    std::fs::write(&project_settings, project_contents).unwrap();

    let (mut master, _process) = spawn_capability_test_terminal(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(&workspace)
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--offline",
                "--trust",
                "--no-mcp",
                "--no-extensions",
                "--tui-mode",
                "regular",
                "--session",
            ])
            .arg(workspace.join("session.jsonl")),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/settings\r").unwrap();
    output_until(&mut master, |text| text.contains("Settings"));
    master.write_all(b"Show link URLs").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Show link URLs", "false (project)")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        strip_sgr(text).contains("Show link URLs is set by the project")
    });
    assert_eq!(
        std::fs::read(user_settings).unwrap().as_slice(),
        user_contents
    );
    assert_eq!(
        std::fs::read(project_settings).unwrap().as_slice(),
        project_contents
    );
}

fn markdown_links_follow_restored_imported_session_workspaces() {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    let launch = root.join("launch");
    let home = root.join("user-home");
    let agent = root.join("agent");
    std::fs::create_dir(&agent).unwrap();
    std::fs::write(
        agent.join("settings.json"),
        br#"{"terminal":{"hyperlinks":true}}"#,
    )
    .unwrap();
    let absolute = root.join("absolute");
    let absolute_with_parent = root.join("missing/../absolute");
    let actual = root.join("actual");
    std::fs::create_dir_all(actual.join("sub")).unwrap();
    std::fs::create_dir(&launch).unwrap();
    std::os::unix::fs::symlink("../actual/sub", launch.join("ref")).unwrap();
    std::os::unix::fs::symlink("actual/sub", root.join("alias")).unwrap();
    std::fs::write(actual.join("notes.md"), "wrong target").unwrap();
    let cases = [
        ("../alias", root.join("alias")),
        ("~/project", home.join("project")),
        ("~/missing/../project", home.join("project")),
        ("~/literal", launch.join("~/literal")),
        ("~literal", launch.join("~literal")),
        (".", launch.clone()),
        ("ref/..", actual),
        ("relative", launch.join("relative")),
        ("missing/../relative", launch.join("relative")),
        (absolute.to_str().unwrap(), absolute.clone()),
        (absolute_with_parent.to_str().unwrap(), absolute.clone()),
    ];
    std::fs::create_dir_all(home.join("literal")).unwrap();
    for (index, (stored_cwd, expected_cwd)) in cases.into_iter().enumerate() {
        std::fs::create_dir_all(&expected_cwd).unwrap();
        let (file, href) = if stored_cwd == "../alias" {
            (root.join("notes.md"), "../notes.md")
        } else {
            (expected_cwd.join("source.md"), "source.md:23")
        };
        std::fs::write(&file, "").unwrap();
        let url = reqwest::Url::from_file_path(file).unwrap();
        let osc_link = format!("\x1b]8;;{url}\x1b\\");
        let header = json!({"type":"session","version":3,"cwd":stored_cwd});
        let message = json!({
            "type":"message", "id":"user", "parentId":null,
            "message":{"role":"user","content":format!("[Restored source]({href})")},
        });
        let source = root.join(format!("upstream-{index}.jsonl"));
        let directory = root.join(format!("sessions-{index}"));
        std::fs::create_dir(&directory).unwrap();
        let session = directory.join("imported.jsonl");
        std::fs::write(&source, format!("{header}\n{message}\n")).unwrap();
        super::sessions::import(&source, &session).unwrap();
        assert_eq!(
            pi_rs::Session::snapshot(&session)
                .unwrap()
                .working_directory(),
            Some(stored_cwd)
        );

        let command = || {
            let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
            command
                .current_dir(&launch)
                .env("HOME", &home)
                .env("PI_RS_HOME", &agent)
                .env("TERM", "xterm-256color")
                .args(["--offline", "--no-trust", "--no-mcp", "--no-extensions"]);
            command
        };
        let inspected = |command: &mut Command| {
            let output = command.arg("inspect").output().unwrap();
            assert!(
                output.status.success(),
                "{stored_cwd}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains(stored_cwd));
        };
        if stored_cwd == "~/project" || stored_cwd.contains("missing/..") {
            inspected(command().arg("--session").arg(&session));
        }
        if stored_cwd == "~/project" {
            inspected(
                command()
                    .current_dir(&expected_cwd)
                    .arg("--session-dir")
                    .arg(&directory)
                    .arg("--continue"),
            );
        }
        let (mut master, _process) = spawn_capability_test_terminal(
            command()
                .args(["--tui-mode", "regular", "--session"])
                .arg(&session),
        );
        output_until(&mut master, |text| {
            let ready = text.contains("Enter to send") && text.contains("Restored source");
            if ready {
                assert!(text.contains(&osc_link), "{stored_cwd}: {text}");
                assert!(
                    !text.contains(&format!(" ({href})")),
                    "{stored_cwd}: {text}"
                );
            }
            ready
        });
    }
}

fn spawn_capability_test_terminal(command: &mut Command) -> (File, Process) {
    spawn_capability_test_terminal_sized(command, 110, 32)
}

fn spawn_capability_test_terminal_sized(
    command: &mut Command,
    columns: u16,
    rows: u16,
) -> (File, Process) {
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: rows,
        ws_col: columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let process = Process(
        command
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    (master, process)
}

fn terminal_hyperlink_capabilities_reprobe_tmux_after_override() {
    use std::os::unix::fs::PermissionsExt;

    const LABEL: &str = "tmux link fixture";
    const URL: &str = "https://example.com/tmux-link";
    let osc_link = format!("\x1b]8;;{URL}\x1b\\");
    let fallback = format!(" ({URL})");

    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir(&home).unwrap();
        let settings = home.join("settings.json");
        let features = root.path().join("features");
        let probe_log = root.path().join("probe-log");
        let tmux = root.path().join("tmux");
        std::fs::write(&probe_log, "").unwrap();
        std::fs::write(
            &tmux,
            "#!/bin/sh\nprintf 'probe\\n' >> \"$PI_TEST_TMUX_PROBE_LOG\"\nIFS= read -r features < \"$PI_TEST_TMUX_FEATURES\"\nprintf '%s\\n' \"$features\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&tmux, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(&features, "RGB\n").unwrap();
        std::fs::write(
            &settings,
            br#"{"terminal":{"hyperlinks":null,"trueColor":null}}"#,
        )
        .unwrap();
        let session_path = root.path().join("session.jsonl");
        pi_rs::Session::open(&session_path)
            .unwrap()
            .append_user_with_images(format!("[{LABEL}]({URL})"), vec![], None)
            .unwrap();
        let path = std::env::join_paths(
            std::iter::once(root.path().to_owned()).chain(
                std::env::var_os("PATH")
                    .iter()
                    .flat_map(std::env::split_paths),
            ),
        )
        .unwrap();
        let (mut master, _process) = spawn_capability_test_terminal(
            terminal_fixture_command(root.path(), "tmux-hyperlinks")
                .env("PI_RS_HOME", &home)
                .env("TERM", "xterm-256color")
                .env("TMUX", "fixture")
                .env("PATH", path)
                .env("PI_TEST_TMUX_FEATURES", &features)
                .env("PI_TEST_TMUX_PROBE_LOG", &probe_log)
                .env_remove("PI_HYPERLINKS")
                .args([
                    "--offline",
                    "--no-trust",
                    "--no-mcp",
                    "--no-extensions",
                    "--tui-mode",
                    mode,
                    "--session",
                ])
                .arg(&session_path),
        );
        let probes = || std::fs::read_to_string(&probe_log).unwrap().lines().count();
        output_until(&mut master, |text| {
            text.contains("Enter to send") && text.contains(LABEL) && text.contains(&fallback)
        });
        assert_eq!(probes(), 1, "{mode}");

        std::fs::write(&settings, br#"{"terminal":{"hyperlinks":true}}"#).unwrap();
        master.write_all(b"/reload\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Reloaded settings") && text.contains(&osc_link)
        });
        assert_eq!(probes(), 1, "{mode}");

        // Force a visual change on the next automatic probe. Regular mode
        // retains the existing link when explicit and detected support agree.
        std::fs::write(&settings, br#"{"terminal":{"hyperlinks":false}}"#).unwrap();
        master.write_all(b"/reload\r").unwrap();
        output_until(&mut master, |text| {
            text.split("\x1b[?2026h").skip(1).any(|frame| {
                frame.split_once("\x1b[?2026l").is_some_and(|(body, _)| {
                    body.contains("Reloaded settings")
                        && body.contains(&fallback)
                        && !body.contains(&osc_link)
                })
            })
        });
        assert_eq!(probes(), 1, "{mode}");

        std::fs::write(&features, "RGB,hyperlinks\n").unwrap();
        std::fs::write(&settings, br#"{"terminal":{"hyperlinks":"auto"}}"#).unwrap();
        master.write_all(b"/reload\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Reloaded settings") && text.contains(&osc_link) && probes() == 2
        });
        master.write_all(b"cached probe fixture").unwrap();
        output_until(&mut master, |text| text.contains("cached probe fixture"));
        assert_eq!(probes(), 2, "{mode}");
    }
}

fn osc_test_mount_supported(root: &std::path::Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        root.ancestors().all(|path| {
            let path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
            let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
            // SAFETY: path is NUL-terminated, and statfs initializes stat on success.
            unsafe {
                libc::statfs(path.as_ptr(), stat.as_mut_ptr()) == 0
                    && [
                        libc::EXT4_SUPER_MAGIC as u32,
                        libc::BTRFS_SUPER_MAGIC as u32,
                        libc::XFS_SUPER_MAGIC as u32,
                        libc::TMPFS_MAGIC as u32,
                    ]
                    .contains(&(stat.assume_init().f_type as u32))
            }
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = root;
        cfg!(target_os = "macos")
    }
}

fn resume_report_bodies<'a>(text: &'a str, token: &'a str) -> impl Iterator<Item = &'a str> {
    use sha2::{Digest, Sha256};
    text.split("\x1b]7577;").skip(1).filter_map(move |report| {
        let (report, _) = report.split_once("\x1b\\")?;
        let (body, mac) = report.rsplit_once(":mac=")?;
        assert_eq!(
            mac,
            format!("{:x}", Sha256::digest(format!("{body}:{token}")))
        );
        assert!(!report.contains(token));
        Some(body)
    })
}

fn terminal_reports_persistent_resume_command_and_keeps_token_out_of_children() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    const TOKEN: &str = "terminal-test-token";
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().canonicalize().unwrap();
    if !osc_test_mount_supported(&workspace) {
        return;
    }
    let session_path = workspace.join("session with spaces.jsonl");
    let session_dir = workspace.join("new journals");
    let profile = workspace.join("profile with spaces");
    pi_rs::Session::open(&session_path)
        .unwrap()
        .append_user_with_images("resume test transcript".into(), vec![], None)
        .unwrap();

    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(&workspace)
            .env("PI_RS_HOME", workspace.join("home"))
            .env("TERM", "xterm-256color")
            .env("OSC7577_TOKEN", TOKEN)
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--coding-tools",
                "--tui-mode=regular",
                "--models=qwen*,mistral*",
                "--use-theme=dark",
                "--max-requests=4",
                "--max-output-tokens=256",
                "--output-budget=512",
                "--model-timeout-secs=20",
                "--context-window=4096",
                "--terminal-resume",
                "--workspace",
            ])
            .arg(&workspace)
            .arg("--agent-dir")
            .arg(&profile)
            .arg("--session")
            .arg(&session_path)
            .arg("--session-dir")
            .arg(&session_dir)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );

    let verify = |text: &str, path: &std::path::Path| {
        let expected = [
            "--terminal-resume",
            "--session",
            path.to_str().unwrap(),
            "--workspace",
            workspace.to_str().unwrap(),
            "--agent-dir",
            profile.to_str().unwrap(),
            "--no-trust",
            "--no-mcp",
            "--offline",
            "--coding-tools",
            "--tui-mode=regular",
            "--models=qwen*,mistral*",
            "--use-theme=dark",
            "--max-requests=4",
            "--max-output-tokens=256",
            "--output-budget=512",
            "--model-timeout-secs=20",
            "--context-window=4096",
            "--session-dir",
            session_dir.to_str().unwrap(),
        ];
        let expected = expected.map(|arg| STANDARD.encode(arg)).join(",");
        resume_report_bodies(text, TOKEN).any(|body| {
            body.ends_with(&format!(
                ",{expected}:cwd={}",
                STANDARD.encode(workspace.to_str().unwrap())
            ))
        })
    };
    output_until(&mut master, |text| {
        text.contains("Enter to send") && verify(text, &session_path)
    });

    master.write_all(b"/new\r").unwrap();
    output_until(&mut master, |text| {
        let Some(new_path) = std::fs::read_dir(&session_dir)
            .ok()
            .and_then(|mut dir| dir.find_map(|entry| entry.ok().map(|entry| entry.path())))
        else {
            return false;
        };
        assert_ne!(new_path, session_path);
        verify(text, &new_path)
    });
    master
        .write_all(b"!test -z \"${OSC7577_TOKEN+x}\" && test \"$PI_RS_HOME\" = \"$PI_CODING_AGENT_DIR\" && printf %s \"$PI_RS_HOME\" > child-profile && touch child-token-absent\r")
        .unwrap();
    output_until_with_timeout(&mut master, Duration::from_secs(20), |_| {
        workspace.join("child-token-absent").is_file()
    });
    assert_eq!(
        std::fs::read_to_string(workspace.join("child-profile")).unwrap(),
        profile.to_str().unwrap()
    );
    master.write_all(b"/quit\r").unwrap();
    output_until(&mut master, |text| {
        resume_report_bodies(text, TOKEN).any(|body| body.ends_with(":clear=1"))
    });
}

fn terminal_resume_prompts_again_for_a_shared_workspace() {
    assert_terminal_resume_project_trust(ResumeTrustFixture::SharedWorkspace, false);
}

fn terminal_resume_prompts_again_for_shared_project_configuration() {
    assert_terminal_resume_project_trust(ResumeTrustFixture::SharedConfiguration, false);
}

fn terminal_resume_preserves_saved_project_denial() {
    assert_terminal_resume_project_trust(ResumeTrustFixture::SharedConfiguration, true);
}

fn terminal_resume_prompts_before_a_project_stdio_launch() {
    assert_terminal_resume_project_trust(ResumeTrustFixture::Stdio, false);
}

fn terminal_resume_prompts_before_a_project_enables_global_stdio() {
    assert_terminal_resume_project_trust(ResumeTrustFixture::StdioOverride, false);
}

#[derive(Clone, Copy)]
enum ResumeTrustFixture {
    SharedWorkspace,
    SharedConfiguration,
    Stdio,
    StdioOverride,
}

fn assert_terminal_resume_project_trust(fixture: ResumeTrustFixture, saved_denial: bool) {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    if !osc_test_mount_supported(&root) {
        return;
    }
    let workspace = root.join("shared workspace");
    let project = workspace.join(".pi");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir(workspace.join(".git")).unwrap();
    let home = root.join("home");
    std::fs::create_dir(&home).unwrap();
    let stdio = matches!(
        fixture,
        ResumeTrustFixture::Stdio | ResumeTrustFixture::StdioOverride
    );
    match fixture {
        ResumeTrustFixture::SharedWorkspace | ResumeTrustFixture::SharedConfiguration => {
            let shared = if matches!(fixture, ResumeTrustFixture::SharedWorkspace) {
                &workspace
            } else {
                &project
            };
            std::fs::set_permissions(shared, std::fs::Permissions::from_mode(0o1777)).unwrap();
        }
        ResumeTrustFixture::Stdio => {
            std::fs::write(
                project.join("mcp.json"),
                r#"{"mcpServers":{"fixture":{"command":"/usr/bin/true","cwd":"."}}}"#,
            )
            .unwrap();
        }
        ResumeTrustFixture::StdioOverride => {
            std::fs::write(
                home.join("mcp.json"),
                r#"{"mcpServers":{"fixture":{"command":"/usr/bin/true","enabled":false}}}"#,
            )
            .unwrap();
            std::fs::write(
                project.join("mcp.json"),
                r#"{"mcpServers":{"fixture":{"enabled":true}}}"#,
            )
            .unwrap();
        }
    }
    std::fs::write(
        home.join("settings.json"),
        r#"{"defaultProjectTrust":"always"}"#,
    )
    .unwrap();
    if saved_denial {
        std::fs::write(
            home.join("trust.json"),
            serde_json::json!({(workspace.to_str().unwrap()): false}).to_string(),
        )
        .unwrap();
    }
    let journal = root.join("session.jsonl");
    pi_rs::Session::open(&journal)
        .unwrap()
        .set_working_directory(&workspace)
        .unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(&workspace)
        .env("PI_RS_HOME", home)
        .env("TERM", "xterm-256color")
        .args(["--terminal-resume", "--offline", "--workspace"])
        .arg(&workspace)
        .arg("--session")
        .arg(&journal);
    if !stdio {
        command.args(["--no-mcp", "--no-extensions"]);
    }
    let (mut master, _slave, _process) = spawn_child_pty(&mut command);
    if saved_denial {
        output_until(&mut master, |text| {
            assert!(!text.contains("Load project configuration?"));
            text.contains("Enter to send")
        });
        return;
    }
    output_until(&mut master, |text| {
        text.contains("Load project configuration?")
    });
    master.write_all(b"\x1b[B\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Project configuration skipped")
    });
}

fn terminal_resume_worker_rejects_a_missing_journal_before_startup() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let journal = root.join("missing.jsonl");
    let home = root.join("unused home");
    let output = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", &home)
        .args([
            "--terminal-managed-worker",
            "--terminal-resume-worker",
            "--stdin-control",
            "--offline",
            "--no-trust",
            "--workspace",
        ])
        .arg(&root)
        .arg("--session")
        .arg(&journal)
        .arg("serve")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("requires an existing private regular journal"),
        "{stderr}"
    );
    assert!(!journal.exists());
    assert!(!home.exists());
}

const KITTY_IMAGE: &str = "\x1b_Ga=t,";
const ITERM_IMAGE: &str = "\x1b]1337;File=inline=1;";
const IMAGE_TRANSCRIPT: &str = "saved image fixture";

fn completed_frame(text: &str, check: impl Fn(&str) -> bool) -> bool {
    text.split("\x1b[?2026h")
        .skip(1)
        .filter_map(|frame| frame.split_once("\x1b[?2026l"))
        .any(|(frame, _)| check(frame))
}

#[track_caller]
fn wait_for_synchronized_frame(
    master: &mut File,
    output: &mut Vec<u8>,
    expected: &str,
    mut check: impl FnMut(&str) -> bool,
) {
    // A previous read may already have received this frame.
    if consume_synchronized_frames(output, &mut check) {
        return;
    }
    read_terminal_output_until(
        master,
        Duration::from_secs(10),
        expected,
        output,
        |output| consume_synchronized_frames(output, &mut check),
        String::new,
    );
}

fn consume_synchronized_frames(output: &mut Vec<u8>, mut check: impl FnMut(&str) -> bool) -> bool {
    const BEGIN: &[u8] = b"\x1b[?2026h";
    const END: &[u8] = b"\x1b[?2026l";
    let mut consumed = 0;
    let mut matched = false;
    while let Some(begin) = output[consumed..]
        .windows(BEGIN.len())
        .position(|bytes| bytes == BEGIN)
    {
        let start = consumed + begin + BEGIN.len();
        let Some(end) = output[start..]
            .windows(END.len())
            .position(|bytes| bytes == END)
        else {
            break;
        };
        let end = start + end;
        consumed = end + END.len();
        if check(&String::from_utf8_lossy(&output[start..end])) {
            matched = true;
            break;
        }
    }
    output.drain(..consumed);
    matched
}

fn synchronized_terminal_frames_preserve_unread_bytes() {
    let wire = concat!(
        "noise\x1b[?2026hwaiting\x1b[?2026l",
        "\x1b[?2026h前\x1b[?2026l",
        "\x1b[?2026hbefore settings\x1b[?2026l",
        "\x1b[?2026h後\x1b[?2026l\x1b[?20",
    )
    .as_bytes();
    for split in 0..=wire.len() {
        let mut output = wire[..split].to_vec();
        let mut seen = Vec::new();
        let mut first = |frame: &str| {
            seen.push(frame.to_owned());
            frame == "前"
        };
        let already_read = consume_synchronized_frames(&mut output, &mut first);
        output.extend_from_slice(&wire[split..]);
        if !already_read {
            assert!(consume_synchronized_frames(&mut output, first));
        }
        assert!(consume_synchronized_frames(&mut output, |frame| {
            seen.push(frame.to_owned());
            frame == "後"
        }));
        assert_eq!(
            seen,
            ["waiting", "前", "before settings", "後"],
            "split at {split}"
        );
        assert_eq!(output, b"\x1b[?20", "split at {split}");
    }
}

#[track_caller]
fn wait_for_fixture_frame(master: &mut File, root: &std::path::Path, mode: &str, expected: &str) {
    read_terminal_until(
        master,
        Duration::from_secs(10),
        &format!("{mode} fixture frame containing {expected:?}"),
        |output| {
            completed_frame(output, |frame| {
                completion_terminal_text(frame).contains(expected)
            })
        },
        || {
            format!(
                "\nfixture stderr: {}",
                std::fs::read_to_string(root.join("fixture.stderr")).unwrap_or_default()
            )
        },
    );
}

#[track_caller]
fn wait_for_fixture_record(
    master: &mut File,
    root: &std::path::Path,
    mode: &str,
    file: &str,
    expected: &str,
) {
    let path = root.join(file);
    read_terminal_until(
        master,
        Duration::from_secs(10),
        &format!("{mode} fixture callback record {file}"),
        |_| std::fs::read_to_string(&path).is_ok_and(|record| record == expected),
        || {
            format!(
                "\ncallback record: {:?}\nfixture stderr: {}",
                std::fs::read_to_string(&path),
                std::fs::read_to_string(root.join("fixture.stderr")).unwrap_or_default()
            )
        },
    );
}

fn write_image_settings(root: &std::path::Path, images: serde_json::Value, show_images: bool) {
    let value = serde_json::json!({
        "theme": "dark",
        "terminal": {"images": images, "showImages": show_images},
    });
    std::fs::write(root.join("home/settings.json"), value.to_string()).unwrap();
}

fn spawn_image_terminal(
    root: &std::path::Path,
    mode: &str,
    protocol: &str,
    attach_image: bool,
) -> (File, File, Process, libc::winsize) {
    use base64::Engine;

    let home = root.join("home");
    std::fs::create_dir_all(&home).unwrap();
    write_image_settings(root, serde_json::json!(protocol), true);
    let path = root.join("session.jsonl");
    let mut attachments = Vec::new();
    if attach_image {
        let mut png = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgba8(201, 101)
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
        attachments.push(pi_rs::ImageContent {
            data: base64::engine::general_purpose::STANDARD.encode(png.into_inner()),
            mime_type: "image/png".into(),
        });
    }
    pi_rs::Session::open(&path)
        .unwrap()
        .append_user_with_images(IMAGE_TRANSCRIPT.into(), attachments, None)
        .unwrap();

    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 42,
        ws_col: 110,
        ws_xpixel: 990,
        ws_ypixel: 756,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root)
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .env("PI_IMAGE_PROTOCOL", "iterm2")
            .env("VISUAL", "./image-editor")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--tui-mode",
                mode,
                "--session",
            ])
            .arg(path)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave.try_clone().unwrap()))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    (master, slave, process, size)
}

fn terminal_image_protocol_applies_at_startup_reload_and_resize_in_both_modes() {
    const DELETE_KITTY: &str = "\x1b_Ga=d,d=I,";
    const QUERY_CELL: &str = "\x1b[16t";
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, slave, process, mut size) =
            spawn_image_terminal(root.path(), mode, "kitty", true);
        output_until(&mut master, |text| {
            assert!(!text.contains(ITERM_IMAGE), "{mode}");
            text.contains(IMAGE_TRANSCRIPT)
                && text.contains(KITTY_IMAGE)
                && text.contains(",c=60,r=15,")
                && text.contains("Enter to send")
        });

        write_image_settings(root.path(), serde_json::json!("iterm2"), true);
        master.write_all(b"\x1b[?1;2c/reload\r").unwrap();
        output_until(&mut master, |text| {
            let Some((before, after)) = text.split_once(ITERM_IMAGE) else {
                return false;
            };
            assert!(before.contains(DELETE_KITTY), "{mode}");
            after.contains(";width=60;height=16;") && text.contains("Reloaded settings")
        });

        size.ws_col = 100;
        size.ws_xpixel = 900;
        assert_eq!(
            unsafe { libc::ioctl(slave.as_raw_fd(), libc::TIOCSWINSZ, &size) },
            0
        );
        assert_eq!(
            unsafe { libc::kill(process.0.id() as libc::pid_t, libc::SIGWINCH) },
            0
        );
        output_until(&mut master, |text| {
            text.split_once(QUERY_CELL)
                .is_some_and(|(_, frame)| frame.contains(ITERM_IMAGE))
        });

        write_image_settings(root.path(), serde_json::json!(false), true);
        master.write_all(b"/reload\r").unwrap();
        output_until(&mut master, |text| {
            text.contains(if mode == "regular" {
                "\x1b[3J"
            } else {
                "\x1b[2J"
            }) && completed_frame(text, |frame| {
                frame.contains("Reloaded settings")
                    && frame.contains(IMAGE_TRANSCRIPT)
                    && (mode != "regular" || frame.contains("\x1b[3J"))
                    && !frame.contains(ITERM_IMAGE)
                    && !frame.contains(KITTY_IMAGE)
            })
        });

        write_image_settings(root.path(), serde_json::json!("auto"), false);
        master.write_all(b"/reload\r").unwrap();
        output_until(&mut master, |text| {
            let Some((_, frame)) = text.split_once(QUERY_CELL) else {
                return false;
            };
            completed_frame(frame, |frame| {
                frame.contains("Reloaded settings")
                    && !frame.contains(ITERM_IMAGE)
                    && !frame.contains(KITTY_IMAGE)
            })
        });

        write_image_settings(root.path(), serde_json::json!("auto"), true);
        master.write_all(b"/reload\r").unwrap();
        output_until(&mut master, |text| {
            text.contains(ITERM_IMAGE) && text.contains("Reloaded settings")
        });
    }
}

fn terminal_image_protocol_switch_preserves_regular_scrollback_without_images() {
    let root = tempfile::tempdir().unwrap();
    let (mut master, _slave, _process, _) =
        spawn_image_terminal(root.path(), "regular", "iterm2", false);
    output_until(&mut master, |text| {
        text.contains(IMAGE_TRANSCRIPT) && text.contains("Enter to send")
    });
    write_image_settings(root.path(), serde_json::json!("kitty"), true);
    master.write_all(b"/reload\r").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b[3J"), "{text}");
        completed_frame(text, |frame| frame.contains("Reloaded settings"))
    });
}

fn switch_image_terminal_mode(master: &mut File, mode: &str, check: impl Fn(&str) -> bool) {
    let (previous, control) = if mode == "regular" {
        ("fullscreen", "\x1b[?1049l")
    } else {
        ("regular", "\x1b[?1049h")
    };
    master.write_all(b"/settings\r").unwrap();
    output_until(master, |text| text.contains("Settings"));
    master.write_all(b"TUI mode").unwrap();
    output_until(master, |text| {
        settings_row_shows(text, "TUI mode", previous)
    });
    master.write_all(b"\r").unwrap();
    output_until(master, |text| {
        text.split_once(control).is_some_and(|(_, restored)| {
            settings_row_shows(restored, "TUI mode", mode) && check(restored)
        })
    });
    master.write_all(b"\x03").unwrap();
    output_until(master, |text| {
        completed_frame(text, |frame| {
            frame.contains("0 tokens") && !settings_row_shows(frame, "TUI mode", mode)
        })
    });
}

fn terminal_image_visibility_reflows_the_regular_screen_after_fullscreen_reload() {
    let root = tempfile::tempdir().unwrap();
    let (mut master, _slave, _process, _) =
        spawn_image_terminal(root.path(), "regular", "iterm2", true);
    output_until(&mut master, |text| {
        text.contains(ITERM_IMAGE) && text.contains("Enter to send")
    });

    for show_images in [false, true] {
        switch_image_terminal_mode(&mut master, "fullscreen", |_| true);
        write_image_settings(root.path(), serde_json::json!("iterm2"), show_images);
        master.write_all(b"/reload\r").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                frame.contains("Reloaded settings") && frame.contains(ITERM_IMAGE) == show_images
            })
        });
        switch_image_terminal_mode(&mut master, "regular", |text| {
            completed_frame(text, |frame| {
                frame.contains("\x1b[3J")
                    && frame.contains(IMAGE_TRANSCRIPT)
                    && frame.contains(ITERM_IMAGE) == show_images
            })
        });
    }
}

fn start_blocked_image_reload(
    root: &std::path::Path,
    package_root: &std::path::Path,
    master: &mut File,
) {
    use std::os::unix::fs::PermissionsExt;

    // A user-configured package must be outside the untrusted workspace.
    let package = package_root.join("reload-package.sh");
    std::fs::write(
        &package,
        r#"#!/bin/sh
: > "$PI_RS_HOME/probe-started"
for i in $(seq 1 100); do
    if [ -f "$PI_RS_HOME/probe-release" ]; then
        printf '%s\n' '{"version":1,"response":{"Ok":{"id":"probe","dependencies":[],"commands":[],"tools":[]}}}'
        exit 0
    fi
    sleep .1
done
exit 1
"#,
    )
    .unwrap();
    std::fs::set_permissions(&package, std::fs::Permissions::from_mode(0o755)).unwrap();
    let home = root.join("home");
    std::fs::write(
        home.join("settings.json"),
        serde_json::json!({"theme":"dark","terminal":{"images":"kitty"},"packages":[package]})
            .to_string(),
    )
    .unwrap();
    master.write_all(b"/reload\r").unwrap();
}

fn external_editor_replays_saved_images_once_on_the_main_screen() {
    use std::os::unix::fs::PermissionsExt;

    const KITTY_PLACEMENT: &str = "\x1b_Ga=p,";
    for (protocol, image, other) in [
        ("iterm2", ITERM_IMAGE, KITTY_IMAGE),
        ("kitty", KITTY_IMAGE, ITERM_IMAGE),
    ] {
        let root = tempfile::tempdir().unwrap();
        let editor = root.path().join("image-editor");
        std::fs::write(&editor, "#!/bin/sh\nprintf 'IMAGE_EDITOR_RUNNING\\n'\n").unwrap();
        std::fs::set_permissions(&editor, std::fs::Permissions::from_mode(0o700)).unwrap();
        let (mut master, _slave, _process, _) =
            spawn_image_terminal(root.path(), "fullscreen", protocol, true);
        output_until(&mut master, |text| {
            text.contains(image)
                && text.contains(IMAGE_TRANSCRIPT)
                && text.contains("Enter to send")
        });
        master.write_all(b"draft-before-image-editor").unwrap();
        output_until(&mut master, |text| {
            text.contains("draft-before-image-editor")
        });
        for _ in 0..2 {
            master.write_all(&[7]).unwrap();
            output_until(&mut master, |text| {
                let Some((_, main)) = text.split_once("\x1b[?1049l") else {
                    return false;
                };
                let Some((history, editor)) = main.split_once("IMAGE_EDITOR_RUNNING") else {
                    return false;
                };
                assert_eq!(history.matches("\x1b[3J").count(), 1, "{protocol}");
                assert_eq!(history.matches(IMAGE_TRANSCRIPT).count(), 1, "{protocol}");
                assert_eq!(history.matches(image).count(), 1, "{protocol}");
                if protocol == "kitty" {
                    assert_eq!(history.matches(KITTY_PLACEMENT).count(), 1, "{protocol}");
                    let (_, placement) = history.split_once(image).unwrap();
                    assert!(placement.contains(KITTY_PLACEMENT), "{protocol}");
                } else {
                    assert!(!history.contains(KITTY_PLACEMENT), "{protocol}");
                }
                assert!(!history.contains(other), "{protocol}");
                assert!(!history.contains("draft-before-image-editor"), "{protocol}");
                editor
                    .split_once("\x1b[?1049h")
                    .is_some_and(|(_, restored)| {
                        restored.contains(image)
                            && restored.contains(IMAGE_TRANSCRIPT)
                            && restored.contains("draft-before-image-editor")
                            && (protocol != "kitty" || restored.contains(KITTY_PLACEMENT))
                    })
            });
        }
    }
}

fn terminal_image_exit_replay_uses_settings_from_an_interrupted_reload() {
    let root = tempfile::tempdir().unwrap();
    let package_root = tempfile::tempdir().unwrap();
    let (mut master, _slave, process, _) =
        spawn_image_terminal(root.path(), "fullscreen", "iterm2", true);
    output_until(&mut master, |text| {
        text.contains(ITERM_IMAGE) && text.contains("Enter to send")
    });
    start_blocked_image_reload(root.path(), package_root.path(), &mut master);
    let home = root.path().join("home");
    output_until(&mut master, |_| home.join("probe-started").exists());
    assert_eq!(
        unsafe { libc::kill(process.0.id() as libc::pid_t, libc::SIGINT) },
        0
    );
    output_until(&mut master, |text| {
        let Some((_, replay)) = text.split_once("\x1b[?1049l") else {
            return false;
        };
        assert!(!replay.contains(ITERM_IMAGE), "{replay}");
        replay.contains(IMAGE_TRANSCRIPT) && replay.contains(KITTY_IMAGE)
    });
    std::fs::File::create(home.join("probe-release")).unwrap();
}

fn terminal_image_interrupt_during_reload_keeps_regular_transcript() {
    let root = tempfile::tempdir().unwrap();
    let package_root = tempfile::tempdir().unwrap();
    let (mut master, slave, mut process, _) =
        spawn_image_terminal(root.path(), "regular", "iterm2", true);
    output_until(&mut master, |text| {
        completed_frame(text, |frame| {
            frame.contains(IMAGE_TRANSCRIPT) && frame.contains(ITERM_IMAGE)
        })
    });
    let terminal_flags = || {
        let mut settings = std::mem::MaybeUninit::<libc::termios>::uninit();
        assert_eq!(
            unsafe { libc::tcgetattr(slave.as_raw_fd(), settings.as_mut_ptr()) },
            0
        );
        unsafe { settings.assume_init().c_lflag }
    };
    let cooked_flags = libc::ICANON | libc::ECHO;
    assert_eq!(terminal_flags() & cooked_flags, 0);

    start_blocked_image_reload(root.path(), package_root.path(), &mut master);
    let home = root.path().join("home");
    let erased = std::cell::Cell::new(false);
    let record_erase = |text: &str| {
        erased.set(erased.get() || text.contains("\x1b[2J") || text.contains("\x1b[3J"));
    };
    output_until(&mut master, |text| {
        record_erase(text);
        home.join("probe-started").exists()
    });
    assert_eq!(
        unsafe { libc::kill(process.0.id() as libc::pid_t, libc::SIGINT) },
        0
    );
    output_until(&mut master, |text| {
        record_erase(text);
        text.contains("Resume this session with pi --agent-dir") && text.contains(" --session ")
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = process.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "pi did not exit during package preparation"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    std::fs::File::create(home.join("probe-release")).unwrap();
    assert_eq!(status.code(), Some(130));
    assert_eq!(terminal_flags() & cooked_flags, cooked_flags);
    assert!(
        !erased.get(),
        "interrupted reload erased the regular transcript"
    );
}

fn initial_appearance_report_keeps_late_color_replies() {
    let root = tempfile::tempdir().unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    unsafe {
        command.pre_exec(move || {
            if libc::setsid() < 0 || libc::ioctl(slave_fd, libc::TIOCSCTTY as libc::c_ulong, 0) < 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = command
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .env("TERM", "xterm-256color")
        .env("COLORTERM", "truecolor")
        .env_remove("PI_TRUE_COLOR")
        .env_remove("NO_COLOR")
        .args([
            "--no-trust",
            "--no-mcp",
            "--offline",
            "--use-theme",
            "system",
        ])
        .stdin(Stdio::from(slave.try_clone().unwrap()))
        .stdout(Stdio::from(slave.try_clone().unwrap()))
        .stderr(Stdio::from(slave))
        .spawn_with_intro_seen()
        .unwrap();
    // The command retains copies of the slave descriptors. Drop them and let
    // the PTY master close before the child guard waits, including on panic.
    drop(command);
    let mut process = BoundedProcess {
        child,
        master: Some(unsafe { File::from_raw_fd(master_fd) }),
    };
    let master = process.master.as_mut().unwrap();
    output_until_with_timeout(master, Duration::from_secs(30), |text| {
        assert!(!text.contains("\x1b[38;2;"));
        text.contains("\x1b]11;?\x07") && text.contains("Enter to send")
    });
    // No DA1: the first appearance report is delayed past the 100 ms
    // initial fallback and arrives after the foreground reply.
    master.write_all(b"\x1b]10;rgb:ffff/ffff/ffff\x07").unwrap();
    std::thread::sleep(Duration::from_millis(160));
    // Discard already-rendered startup frames before observing the response.
    let mut pre_response = Vec::new();
    let mut buffer = [0; 8192];
    loop {
        match master.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => pre_response.extend_from_slice(&buffer[..count]),
            Err(error) if error.kind() == ErrorKind::WouldBlock => break,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => panic!("terminal read failed: {error}"),
        }
    }
    assert!(!String::from_utf8_lossy(&pre_response).contains("\x1b[38;2;"));
    master
        .write_all(b"\x1b[?997;1n\x1b]11;rgb:0000/0000/0000\x07")
        .unwrap();
    // Pi applies the accumulated late result when its query reaches DA1.
    master.write_all(b"\x1b[?1;2c").unwrap();
    output_until(master, |text| text.contains("\x1b[38;2;"));
    master.write_all(b"\x04").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut drain = [0; 8192];
        let _ = master.read(&mut drain);
        if let Some(status) = process.child.try_wait().unwrap() {
            assert!(
                status.success(),
                "terminal child exited unsuccessfully: {status}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "child failed to exit after Ctrl-D"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn settings_picker_can_be_operated_with_the_mouse() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--model",
                "fixture",
                "--tui-mode",
                "fullscreen",
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/settings\r").unwrap();
    output_until(&mut master, |text| text.contains("Auto-compact"));
    // Header row, picker title, then the first setting (SGR mouse uses 1-based coordinates).
    master.write_all(b"\x1b[<0;2;3M\x1b[<0;2;3m").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Auto-compact", "false")
    });
    let settings: serde_json::Value =
        serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["compaction"]["enabled"], false);
    master.write_all(b"Warnings\r").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Anthropic extra usage", "true")
    });
    master.write_all(b" ").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Anthropic extra usage", "false")
    });
    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Warnings", "configure")
    });
    let settings: serde_json::Value =
        serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["warnings"]["anthropicExtraUsage"], false);
    assert_eq!(settings["compaction"]["enabled"], false);

    master.write_all(b"\x15Notices\r").unwrap();
    output_until(&mut master, |text| {
        [
            "Cache misses",
            "Cache warming",
            "Compaction costs",
            "Reasoning drops",
        ]
        .into_iter()
        .all(|label| settings_row_shows(text, label, "false"))
    });
    master.write_all(b" ").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Cache misses", "true")
    });
    master.write_all(b"\x1b[B\x1b[B\x1b[B\r").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Reasoning drops", "true")
    });
    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Notices", "configure")
    });
    let settings: serde_json::Value =
        serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap()).unwrap();
    assert_eq!(
        settings["notices"],
        serde_json::json!({"cacheMisses":true,"reasoningDrops":true})
    );
    assert_eq!(settings["warnings"]["anthropicExtraUsage"], false);
}

fn project_settings_do_not_prevent_live_compaction_and_retry_toggles() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(root.path().join(".pi")).unwrap();
    std::fs::write(
        home.join("models.json"),
        r#"{"providers":{
            "ollama":{"baseUrl":"http://127.0.0.1:0/v1"},
            "openai":{
                "baseUrl":"http://127.0.0.1:0/v1","apiKey":"test-key","models":[{"id":"second"}]
            }
        }}"#,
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
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env_clear()
            .env("HOME", &home)
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--trust",
                "--no-mcp",
                "--offline",
                "--provider",
                "ollama",
                "--model",
                "fixture",
                "--context-window",
                "32",
                "--max-output-tokens",
                "128",
                "--tui-mode",
                "fullscreen",
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    for (label, key, enabled, disabled) in [
        ("Auto-compact", "compaction", "true", "false"),
        ("Auto-retry", "retry", "on", "off"),
    ] {
        master.write_all(b"/settings\r").unwrap();
        output_until(&mut master, |text| text.contains("Auto-compact"));
        master.write_all(label.as_bytes()).unwrap();
        output_until(&mut master, |text| settings_row_shows(text, label, enabled));
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| {
            settings_row_shows(text, label, disabled)
        });
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap()).unwrap();
        assert_eq!(saved[key]["enabled"], false);
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| settings_row_shows(text, label, enabled));
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap()).unwrap();
        assert_eq!(saved[key]["enabled"], true);
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| {
            settings_row_shows(text, label, disabled)
        });
        master.write_all(b"\x1b").unwrap();
        output_until(&mut master, |text| text.contains("Enter to send"));
    }
    submit_model_query(&mut master, "openai/second");
    output_until(&mut master, |text| text.contains("Model: second"));
    master.write_all(b"test worker restart\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("automatic compaction is disabled")
    });
}

fn editor_component_edits_then_restores_native_keys_in_both_modes() {
    use std::os::unix::fs::PermissionsExt;

    for mode in ["regular", "fullscreen"] {
        let directory = tempfile::tempdir().unwrap();
        let session_path = directory.path().join("session.jsonl");
        let extension = directory.path().join("editor-component.py");
        std::fs::write(&extension, r#"#!/usr/bin/env python3
import json, sys
if '--pi-rs-extension-v1' in sys.argv:
    json.load(sys.stdin)
    descriptor = {'id':'editor-component','dependencies':[],'commands':[],'tools':[],'lifecycle_hook':True,'session_lifecycle_hook':True,'lifecycle_host_calls':True}
    print(json.dumps({'version':1,'response':{'Ok':descriptor}}))
else:
    event = json.loads(sys.stdin.readline())['request']['event']
    def ui(method, **fields):
        print(json.dumps({'type':'ui','request':{'method':method,**fields}}), flush=True)
        assert json.loads(sys.stdin.readline()) == {'Ok':None}
    if event['type'] == 'session_start':
        ui('setEditorComponent', component={'placeholder':'Editor component ready','keybindings':[{'key':'f6','action':'deleteCharBackward'}]})
    if event['type'] == 'session_info_changed':
        ui('setEditorComponent', component=None)
        ui('notify', message='Default editor restored after ' + event['name'])
    print(json.dumps({'type':'complete','response':{'Ok':None}}), flush=True)
"#).unwrap();
        std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (mut master, mut slave) = (-1, -1);
        let mut size = libc::winsize {
            ws_row: 32,
            ws_col: 110,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master,
                    &mut slave,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::addr_of_mut!(size),
                )
            },
            0
        );
        let mut master = unsafe { File::from_raw_fd(master) };
        let slave = unsafe { File::from_raw_fd(slave) };
        let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
        assert_eq!(
            unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0
        );
        let mut process = Process(
            Command::new(env!("CARGO_BIN_EXE_pi"))
                .current_dir(directory.path())
                .env("PI_RS_HOME", directory.path().join("home"))
                .env("TERM", "xterm-256color")
                .args(["--no-trust", "--no-mcp", "--offline", "--tui-mode", mode])
                .arg("--session")
                .arg(&session_path)
                .arg("--extension")
                .arg(&extension)
                .stdin(Stdio::from(slave.try_clone().unwrap()))
                .stdout(Stdio::from(slave.try_clone().unwrap()))
                .stderr(Stdio::from(slave))
                .spawn_with_intro_seen()
                .unwrap(),
        );
        output_until(&mut master, |text| text.contains("component ready"));
        master
            .write_all(b"\x1b[?1;2c/name custom-keptX\x1b[17~\r")
            .unwrap();
        output_until(&mut master, |text| {
            text.contains("Default editor restored after custom-kept")
        });
        assert_eq!(
            pi_rs::Session::snapshot(&session_path).unwrap().name(),
            Some("custom-kept"),
            "{mode}"
        );
        master.write_all(b"/name plain-keptX\x1b[17~\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Default editor restored after plain-keptX")
        });
        assert_eq!(
            pi_rs::Session::snapshot(&session_path).unwrap().name(),
            Some("plain-keptX"),
            "{mode}"
        );
        master.write_all(b"/qui\t").unwrap();
        output_until(&mut master, |text| text.contains("/quit"));
        master.write_all(b"\r").unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = process.0.try_wait().unwrap() {
                assert!(status.success(), "{mode}: {status}");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{mode}: completed quit command did not exit"
            );
            let mut output = [0; 8192];
            let _ = master.read(&mut output);
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

fn delayed_color_reply_does_not_type_tail_or_open_editor() {
    use std::os::unix::fs::PermissionsExt;
    fn wait_for(master: &mut File, expected: &str, timeout: Duration) -> String {
        let deadline = Instant::now() + timeout;
        let mut bytes = Vec::new();
        let mut buffer = [0; 8192];
        while Instant::now() < deadline {
            match master.read(&mut buffer) {
                Ok(count) => bytes.extend_from_slice(&buffer[..count]),
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
                Err(error) => panic!("terminal read failed: {error}"),
            }
            let text = String::from_utf8_lossy(&bytes);
            if text.contains(expected) {
                return text.into_owned();
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        panic!(
            "terminal did not render {expected}: {}",
            String::from_utf8_lossy(&bytes)
        );
    }
    let root = tempfile::tempdir().unwrap();
    let editor = root.path().join("editor.sh");
    let marker = root.path().join("editor-opened");
    std::fs::write(&editor, b"#!/bin/sh\ntouch \"$PI_TEST_EDITOR_MARKER\"\n").unwrap();
    std::fs::set_permissions(&editor, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    // Pi needs the slave on stdio but must not retain a copy of the master,
    // which the test closes to release any blocked terminal write.
    for fd in [master_fd, slave_fd] {
        assert_eq!(
            unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) },
            0
        );
    }
    let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    unsafe {
        command.pre_exec(move || {
            if libc::setsid() < 0 || libc::ioctl(slave_fd, libc::TIOCSCTTY as libc::c_ulong, 0) < 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut process = BoundedProcess {
        child: command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path().join("home"))
            .env("TERM", "xterm-256color")
            .env("EDITOR", &editor)
            .env("PI_TEST_EDITOR_MARKER", &marker)
            .env_remove("VISUAL")
            .args(["--no-trust", "--no-mcp", "--offline"])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
        master: Some(master),
    };
    let master = process.master.as_mut().unwrap();
    wait_for(master, "Enter to send", Duration::from_secs(30));
    master.write_all(b"\x1b]11;rgb:0000/").unwrap();
    std::thread::sleep(Duration::from_millis(650));
    master.write_all(b"0000/0000\x07typed-after-color").unwrap();
    let text = wait_for(master, "typed-after-color", Duration::from_secs(10));
    assert!(
        !text.contains("0000/0000"),
        "OSC tail reached the editor: {text}"
    );
    assert!(!marker.exists(), "OSC BEL opened the external editor");
}

fn debug_command_and_global_shortcut_write_session_snapshots() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args(["--no-trust", "--no-mcp", "--offline", "--model", "fixture"])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/debug\r").unwrap();
    output_until(&mut master, |text| text.contains("Debug log written"));
    let path = home.join("pi-debug.log");
    let output = std::fs::read_to_string(&path).unwrap();
    assert!(output.contains("Terminal: 110x32"));
    assert!(output.contains("=== All rendered lines with visible widths ==="));
    assert!(output.contains("=== Agent messages (JSONL) ==="));
    std::fs::remove_file(&path).unwrap();
    master.write_all(b"/changelog\r/settings\r").unwrap();
    output_until(&mut master, |text| text.contains("Settings"));
    // Kitty CSI-u for Shift+Ctrl+D, delivered while the settings picker has focus.
    master.write_all(b"\x1b[100;6u").unwrap();
    output_until(&mut master, |_| {
        std::fs::read_to_string(&path)
            .is_ok_and(|snapshot| snapshot.contains("=== Agent messages (JSONL) ==="))
    });
    // The first release can scroll off the 32-row screen. The debug
    // snapshot includes the entire transcript, even behind the picker.
    let snapshot = std::fs::read_to_string(&path).unwrap();
    assert!(snapshot.contains("What's New"));
    assert!(snapshot.contains("Added native MCP"));
    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| text.contains("Debug log written"));
}

fn worker_start_custom_entries_preserve_terminal_ui_and_release_the_journal() {
    let root = tempfile::tempdir().unwrap();
    let session = root.path().join("startup.jsonl");
    let mut initial = pi_rs::Session::open(&session).unwrap();
    initial.set_working_directory(root.path()).unwrap();
    drop(initial);
    let script = ui_extension_fixture_script(
        r#"
if event['type'] == 'session_start':
    def call(**request):
        print(json.dumps(request), flush=True)
        return json.loads(sys.stdin.readline())['Ok']
    assert call(type='append_entry',entry={'customType':'fixture','data':'saved'}) is None
    rows = call(type='list_custom_entries',custom_type='fixture')
    assert [row['entry']['data'] for row in rows] == ['saved']
    notify('Entry saved before prompt')
    import time
    from pathlib import Path
    deadline = time.monotonic() + 8
    while not Path('release-hook').exists():
        assert time.monotonic() < deadline
        time.sleep(0.01)
    notify('Startup entry released')
"#,
        "",
    );
    let (mut terminal, _process) = start_ui_extension_script(
        root.path(),
        &["--session", session.to_str().unwrap()],
        &script,
    );
    output_until(&mut terminal, |text| {
        text.contains("Entry saved before prompt")
    });
    let journal = pi_rs::Session::open_existing(&session).unwrap();
    assert_eq!(
        journal
            .branch()
            .iter()
            .filter(|r| matches!(&r.event, pi_rs::Event::CustomEntry { entry } if entry.custom_type == "fixture"))
            .count(),
        1
    );
    drop(journal);
    std::fs::write(root.path().join("release-hook"), "").unwrap();
    output_until(&mut terminal, |text| {
        text.contains("Startup entry released")
    });
}

fn startup_extension_lists_and_reads_named_theme_palettes() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let theme_path = root.path().join("explicit-theme.json");
    let mut theme: serde_json::Value =
        serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
    theme["name"] = serde_json::json!("startup:fixture-theme");
    theme["colors"]["accent"] = serde_json::json!("#123456");
    std::fs::write(&theme_path, format!("\u{feff}{theme}")).unwrap();
    let project_themes = root.path().join(".pi/themes");
    std::fs::create_dir_all(&project_themes).unwrap();
    theme["name"] = serde_json::json!("untrusted-project-theme");
    std::fs::write(project_themes.join("project.json"), theme.to_string()).unwrap();
    let extension = root.path().join("theme-catalog");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, os, sys
if '--pi-rs-extension-v1' in sys.argv:
    request = json.load(sys.stdin)
    result = {'id':'theme-catalog','dependencies':[],'commands':[],'tools':[],'lifecycle_hook':True,'session_lifecycle_hook':True,'lifecycle_host_calls':True} if request['type'] == 'describe' else None
    print(json.dumps({'version':1,'response':{'Ok':result}}))
else:
    frame = json.loads(sys.stdin.readline())
    event = frame['request']['event']
    def active():
        print(json.dumps({'type':'ui','request':{'method':'getActiveTheme'}}), flush=True)
        return json.loads(sys.stdin.readline())['Ok']
    def notify(message):
        print(json.dumps({'type':'ui','request':{'method':'notify','message':message}}), flush=True)
        assert json.loads(sys.stdin.readline()) == {'Ok':None}
    if event['type'] == 'session_start' and event['reason'] == 'new':
        assert active()['name'] == 'light'
        notify('Rebound theme palette verified')
    elif event['type'] == 'session_start':
        print(json.dumps({'type':'ui','request':{'method':'getAllThemes'}}), flush=True)
        response = json.loads(sys.stdin.readline())['Ok']
        assert response[0] == {'name':'system'}, response
        expected = os.path.realpath(os.environ['PI_TEST_THEME_PATH'])
        assert {'name':'startup:fixture-theme','path':expected} in response, response
        def lookup(name):
            print(json.dumps({'type':'ui','request':{'method':'getTheme','name':name}}), flush=True)
            return json.loads(sys.stdin.readline())['Ok']
        selected = lookup('startup:fixture-theme')
        assert selected['path'] == expected and selected['name'] == 'startup:fixture-theme', selected
        assert selected['colors']['accent'] == {'kind':'rgb','r':18,'g':52,'b':86}, selected
        light = lookup('light')
        assert light['name'] == 'light' and 'path' not in light and light['colors'], light
        system = lookup('system')
        assert system['name'] == 'system' and 'path' not in system and system['colors'], system
        assert lookup('untrusted-project-theme') is None
        assert lookup(expected) is None
        assert lookup('light/dark') is None
        def select(theme):
            print(json.dumps({'type':'ui','request':{'method':'setTheme','theme':theme}}), flush=True)
            return json.loads(sys.stdin.readline())['Ok']
        assert select('startup:fixture-theme') == {'success':True}
        assert active() == selected
        settings_path = os.path.join(os.environ['PI_RS_HOME'], 'settings.json')
        def settings_bytes():
            with open(settings_path, 'rb') as file:
                return file.read()
        for missing in ['untrusted-project-theme', 'light/dark', expected, 'Startup:fixture-theme']:
            assert select('light') == {'success':True}
            assert active() == light
            saved = settings_bytes()
            result = select(missing)
            assert result['success'] is False and result['error'], result
            fallback = active()
            assert fallback['name'] == 'system' and 'path' not in fallback, fallback
            assert settings_bytes() == saved
        assert select('light') == {'success':True}
        saved = settings_bytes()
        with open(settings_path, 'wb') as file:
            file.write(b'{')
        try:
            result = select('startup:fixture-theme')
            assert result['success'] is False and result['error'], result
            assert active() == light
            assert settings_bytes() == b'{'
        finally:
            with open(settings_path, 'wb') as file:
                file.write(saved)
        assert select(selected) == {'success':True}
        palette = active()
        assert palette['name'] == selected['name'], palette
        assert palette['colors'] == selected['colors'], palette
        assert 'path' not in palette, palette
        notify('Startup theme palettes verified')
    print(json.dumps({'type':'complete','response':{'Ok':None}}), flush=True)
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .args([
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--tui-mode",
                "fullscreen",
            ])
            .arg("--theme")
            .arg(&theme_path)
            .args(["--use-theme", "startup:fixture-theme"])
            .arg("--extension")
            .arg(&extension)
            .env("PI_RS_HOME", root.path().join("home"))
            .env("PI_TEST_THEME_PATH", &theme_path)
            .env("TERM", "xterm-256color")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| {
        text.contains("Startup theme palettes verified")
    });
    master.write_all(b"/new\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Rebound theme palette verified")
    });
    let settings: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.path().join("home/settings.json")).unwrap())
            .unwrap();
    assert_eq!(settings["theme"], "light");
}

fn model_command_ranks_qualified_label_queries_and_keeps_literal_ids() {
    let home = tempfile::tempdir().unwrap();
    // Exercise the configured rows with a local, unavailable discovery endpoint.
    let profiles = serde_json::json!({"providers":{
        "ollama":{"baseUrl":"http://127.0.0.1:0/v1"},
        "fixture":{
            "api":"openai-completions", "baseUrl":"http://127.0.0.1:0/v1", "apiKey":"fixture",
            "models":[
                {"id":"beta", "name":"Beta", "label":"remote lagoon", "rank":2},
                {"id":"zeta", "name":"Orchard", "label":"remote lagoon", "rank":-1},
                {"id":"vendor/literal:high", "name":"Literal"}
            ]
        }
    }});
    std::fs::write(home.path().join("models.json"), profiles.to_string()).unwrap();
    let (mut master, _slave, _process) = spawn_child_pty(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env_clear()
            .env("HOME", home.path())
            .env("PI_RS_HOME", home.path())
            .env("TERM", "xterm-256color")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-session",
                "--tui-mode",
                "regular",
                "--provider",
                "fixture",
                "--model",
                "beta",
            ]),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    submit_model_query(&mut master, "fixture/lagn");
    output_until(&mut master, |text| {
        text.contains("Select model") && text.contains("Orchard") && text.contains("remote lagoon")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| text.contains("Model: zeta"));

    submit_model_query(&mut master, "fixture/beta");
    output_until(&mut master, |text| text.contains("Model: beta"));
    submit_model_query(&mut master, "fixture/vendor/literal:high");
    output_until(&mut master, |text| {
        text.contains("Model: vendor/literal:high")
    });

    submit_model_query(&mut master, "fixture/uncatalogued");
    output_until(&mut master, |text| text.contains("Model: uncatalogued"));
}

fn model_command_preserves_qualified_literal_and_unlisted_routes() {
    let home = tempfile::tempdir().unwrap();
    let session_path = home.path().join("session.jsonl");
    let profiles = serde_json::json!({"providers":{
        "ollama":{"baseUrl":"http://127.0.0.1:0/v1"},
        "fixture":{
            "api":"openai-completions", "baseUrl":"http://127.0.0.1:0/v1", "apiKey":"fixture",
            "models":[{"id":"beta"}, {"id":"fixture/free"}, {"id":"fixture/free:high"}]
        },
        "fixture-alt":{
            "api":"openai-completions", "baseUrl":"http://127.0.0.1:0/other/v1", "apiKey":"fixture",
            "models":[{"id":"fixture/free"}, {"id":"fixture/free:high"}, {"id":"new-model"},
                {"id":"fixture/colliding-model"}]
        }
    }});
    std::fs::write(home.path().join("models.json"), profiles.to_string()).unwrap();
    let (mut master, _slave, _process) = spawn_child_pty(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env_clear()
            .env("HOME", home.path())
            .env("PI_RS_HOME", home.path())
            .env("TERM", "xterm-256color")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--tui-mode",
                "regular",
                "--provider",
                "fixture",
                "--model",
                "beta",
                "--session",
            ])
            .arg(&session_path),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));

    for (query, id) in [
        ("fixture/free", "fixture/free"),
        ("fixture/free:high", "fixture/free:high"),
        ("fixture/new-model", "new-model"),
        ("fixture/colliding-model", "colliding-model"),
    ] {
        submit_model_query(&mut master, query);
        output_until(&mut master, |text| text.contains(&format!("Model: {id}")));
        let session = pi_rs::Session::snapshot(&session_path).unwrap();
        assert_eq!(session.model_provider(), Some("fixture"), "{query}");
        assert_eq!(session.model_selection().unwrap().0, id, "{query}");
    }
}

fn model_argument_completion_inserts_before_submitting_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let home = tempfile::tempdir().unwrap();
        let journal = home.path().join("session.jsonl");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let profiles = serde_json::json!({"providers":{"fixture":{
            "api":"openai-completions", "baseUrl": endpoint, "apiKey":"fixture",
            "models":[{"id":"initial"}, {
                "id":"vendor/switch:high", "label":"router97-completion"
            }]
        }}});
        std::fs::write(home.path().join("models.json"), profiles.to_string()).unwrap();
        let (mut master, _slave, _process) = spawn_child_pty(
            Command::new(env!("CARGO_BIN_EXE_pi"))
                .current_dir(home.path())
                .env_clear()
                .env("HOME", home.path())
                .env("PI_RS_HOME", home.path())
                .env("TERM", "xterm-256color")
                .args([
                    "--offline",
                    "--no-trust",
                    "--no-mcp",
                    "--no-extensions",
                    "--tui-mode",
                    mode,
                    "--provider",
                    "fixture",
                    "--model",
                    "initial",
                    "--session",
                ])
                .arg(&journal),
        );
        wait_for_fixture_frame(&mut master, home.path(), mode, "Enter to send");
        let initial = pi_rs::Session::snapshot(&journal).unwrap().records().len();
        master.write_all(b"/model router97-complet").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            let text = completion_terminal_text(frame);
            text.contains("/model router97-complet")
                && text.contains("Autocomplete")
                && text.contains("fixture/vendor/switch:high")
        });
        master.write_all(b"i").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            let text = completion_terminal_text(frame);
            text.contains("/model router97-completi")
                && text.contains("Autocomplete")
                && text.contains("fixture/vendor/switch:high")
        });
        master.write_all(b"\r").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            let text = completion_terminal_text(frame);
            text.contains("/model fixture/vendor/switch:high") && !text.contains("Autocomplete")
        });
        assert_eq!(
            pi_rs::Session::snapshot(&journal).unwrap().records().len(),
            initial,
            "{mode}: selecting an argument should only edit the draft",
        );
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        master.write_all(b"\r").unwrap();
        wait_for_fixture_frame(&mut master, home.path(), mode, "Model: vendor/switch:high");
        let session = pi_rs::Session::snapshot(&journal).unwrap();
        assert_eq!(session.model_provider(), Some("fixture"));
        assert_eq!(session.model_selection().unwrap().0, "vendor/switch:high");
    }
}

fn model_argument_enter_after_credential_reload_keeps_the_draft() {
    for mode in ["regular", "fullscreen"] {
        check_model_argument_enter_after_credential_reload(mode, &[]);
        check_model_argument_enter_after_credential_reload(
            mode,
            &["--models", "fixture/*,gated/*"],
        );
    }
}

fn check_model_argument_enter_after_credential_reload(mode: &str, scope_args: &[&str]) {
    const DRAFT: &str = "/model gated/refresh98-lock";
    const SELECTED: &str = "› gated/refresh98-locked";

    let scoped = !scope_args.is_empty();
    let home = tempfile::tempdir().unwrap();
    let journal = home.path().join("session.jsonl");
    let auth = home.path().join("auth.json");
    let lock = home.path().join("auth.json.lock");
    let profiles = serde_json::json!({"providers":{
        "fixture":{
            "api":"openai-completions", "baseUrl":"http://127.0.0.1:0/v1",
            "models":[{"id":"initial"}, {"id":"other"}]
        },
        "gated":{
            "api":"openai-responses", "baseUrl":"http://127.0.0.1:0/v1",
            "models":[{"id":"refresh98-locked"}]
        }
    }});
    std::fs::write(home.path().join("models.json"), profiles.to_string()).unwrap();
    std::fs::write(
        &auth,
        br#"{"gated":{"type":"api_key","key":"fixture-key","endpoint":"http://127.0.0.1:0/v1/responses"}}"#,
    )
    .unwrap();
    let (mut master, _slave, _process) = spawn_child_pty(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env_clear()
            .env("HOME", home.path())
            .env("PI_RS_HOME", home.path())
            .env("TERM", "xterm-256color")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--tui-mode",
                mode,
                "--provider",
                "fixture",
                "--model",
                "initial",
                "--session",
            ])
            .arg(&journal)
            .args(scope_args),
    );
    wait_for_fixture_frame(&mut master, home.path(), mode, "Enter to send");

    std::fs::create_dir(&lock).unwrap();
    master.write_all(b"/reload\r").unwrap();
    wait_for_fixture_frame(&mut master, home.path(), mode, "Reloaded settings");
    master.write_all(DRAFT.as_bytes()).unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        let text = completion_terminal_text(frame);
        text.contains(DRAFT) && text.contains(SELECTED)
    });
    let initial = pi_rs::Session::snapshot(&journal).unwrap().records().len();
    if scoped {
        // Fullscreen shows the picker in place of the transcript. Dismiss it
        // before releasing the reload, then reopen it after seeing the notice.
        master.write_all(b"\x1b").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            let text = completion_terminal_text(frame);
            text.contains(DRAFT) && !text.contains("Autocomplete")
        });
    }
    std::fs::write(&auth, "{}").unwrap();
    std::fs::remove_dir(lock).unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        let text = completion_terminal_text(frame);
        text.contains("Provider credentials reloaded")
            && text.contains(DRAFT)
            && !text.contains("Autocomplete")
    });

    if scoped {
        // As in Pi, a credential-only reload retains the resolved session scope.
        master.write_all(b"e").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            let text = completion_terminal_text(frame);
            text.contains("/model gated/refresh98-locke") && text.contains(SELECTED)
        });
        master.write_all(b"\r").unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            let text = completion_terminal_text(frame);
            text.contains("/model gated/refresh98-locked") && !text.contains("Autocomplete")
        });
    } else {
        // The reload removed the open picker. The first Enter still belongs to it.
        master.write_all(b"\rx").unwrap();
        wait_for_fixture_frame(
            &mut master,
            home.path(),
            mode,
            "/model gated/refresh98-lockx",
        );
    }
    assert_eq!(
        pi_rs::Session::snapshot(&journal).unwrap().records().len(),
        initial,
    );

    master.write_all(b"\x15").unwrap();
    submit_model_query(&mut master, "fixture/other");
    wait_for_fixture_frame(&mut master, home.path(), mode, "Model: other");
    assert_eq!(
        pi_rs::Session::snapshot(&journal)
            .unwrap()
            .model_selection()
            .unwrap()
            .0,
        "other",
    );
}

fn model_catalog_refresh_uses_reloaded_openrouter_route_and_key() {
    use serde_json::{Value, json};
    use std::net::TcpListener;

    const OLD_MODEL: &str = "openai/gpt-6.2-sol";
    const NEW_MODEL: &str = "~openai/gpt-sol-latest";
    const ANSWER: &str = "Reply from the reloaded route.";
    let home = tempfile::tempdir().unwrap();
    let loopback_listener = || {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    };
    let old_listener = loopback_listener();
    let new_listener = loopback_listener();
    let models_path = home.path().join("models.json");
    let cache_path = home.path().join("openrouter-models.json");
    let write_profiles = |listener: &TcpListener, route: &str, key: &str| {
        let base = format!("http://{}/{route}/v1", listener.local_addr().unwrap());
        let profiles = json!({"providers":{"openrouter":{"baseUrl":base,"apiKey":key}}});
        std::fs::write(&models_path, profiles.to_string()).unwrap();
    };
    let wait_for_request = |master: &mut File, listener: &TcpListener, request: &str, key: &str| {
        let mut received = None;
        read_terminal_output_until(
            master,
            Duration::from_secs(10),
            request,
            &mut Vec::new(),
            |_| {
                let (socket, _) = match listener.accept() {
                    Ok(pair) => pair,
                    Err(error)
                        if matches!(
                            error.kind(),
                            ErrorKind::WouldBlock | ErrorKind::Interrupted
                        ) =>
                    {
                        return false;
                    }
                    Err(error) => panic!("waiting for {request}: {error}"),
                };
                prepare_gate(&socket);
                let mut reader = BufReader::new(socket);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                assert_eq!(line.trim_end(), request);
                let mut authorization = None;
                let mut length = 0;
                loop {
                    line.clear();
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
                assert_eq!(authorization, Some(format!("Bearer {key}")), "{request}");
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                received = Some((reader.into_inner(), body));
                true
            },
            String::new,
        );
        received.unwrap()
    };
    let serve_catalog = |master: &mut File,
                         listener: &TcpListener,
                         route: &str,
                         key: &str,
                         model: &str| {
        let request = format!("GET /{route}/v1/models/user HTTP/1.1");
        let (mut socket, request_body) = wait_for_request(master, listener, &request, key);
        assert!(request_body.is_empty());
        let body = json!({"data":[{"id":model}]}).to_string();
        write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        drop(socket);
        output_until(master, |_| {
            std::fs::read(&cache_path)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                .is_some_and(|cache| cache["models"] == json!({(model):{}}))
        });
    };

    write_profiles(&old_listener, "old", "fixture-old");
    let (mut master, _slave, _process) = spawn_child_pty(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env_clear()
            .env("HOME", home.path())
            .env("PI_RS_HOME", home.path())
            .env("TERM", "xterm-256color")
            .env("HTTP_PROXY", "http://127.0.0.1:0")
            .env("HTTPS_PROXY", "http://127.0.0.1:0")
            .env("ALL_PROXY", "http://127.0.0.1:0")
            .env("NO_PROXY", "127.0.0.1")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .args([
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--tui-mode",
                "regular",
                "--provider",
                "openrouter",
                "--model",
                OLD_MODEL,
                "--thinking",
                "off",
            ]),
    );
    wait_for_fixture_frame(&mut master, home.path(), "regular", "Enter to send");
    serve_catalog(&mut master, &old_listener, "old", "fixture-old", OLD_MODEL);

    write_profiles(&new_listener, "new", "fixture-new");
    master.write_all(b"/reload\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Provider credentials reloaded")
    });

    // Send on the current model before /model can reload the profiles itself.
    master
        .write_all(b"Check the reloaded connection\r")
        .unwrap();
    let (mut socket, body) = wait_for_request(
        &mut master,
        &new_listener,
        "POST /new/v1/chat/completions HTTP/1.1",
        "fixture-new",
    );
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["model"], OLD_MODEL);
    let delta = json!({"choices":[{"index":0,"delta":{"content":ANSWER},"finish_reason":null}]});
    let done = json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]});
    let body = format!("data: {delta}\n\ndata: {done}\n\ndata: [DONE]\n\n");
    write!(
        socket,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    drop(socket);
    let mut answer_visible = false;
    wait_for_synchronized_frame(
        &mut master,
        &mut Vec::new(),
        "completed reply from the reloaded route",
        |frame| {
            let frame = completion_terminal_text(frame);
            answer_visible |= frame.contains(ANSWER);
            answer_visible && !frame.contains("Escで取消")
        },
    );

    // This model is absent from the old account cache. Its exact selection
    // must succeed before the new account has returned its catalog.
    submit_model_query(&mut master, &format!("openrouter/{NEW_MODEL}"));
    output_until(&mut master, |text| {
        text.contains(&format!("Model: {NEW_MODEL}"))
    });
    serve_catalog(&mut master, &new_listener, "new", "fixture-new", NEW_MODEL);
}

fn model_argument_completion_refreshes_while_relay_discovery_finishes() {
    use serde_json::json;

    let home = tempfile::tempdir().unwrap();
    let journal = home.path().join("session.jsonl");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let profiles = json!({"providers":{
        "ollama":{"baseUrl":"http://127.0.0.1:0/v1"},
        "openrouter":{"baseUrl":endpoint, "apiKey":"fixture-key"},
        "fixture":{
            "api":"openai-completions", "baseUrl":"http://127.0.0.1:0/v1",
            "models":[
                {"id":"initial"},
                {"id":"vendor/decoy", "name":"refresh9 decoy"},
                {"id":"vendor/first", "name":"refresh98 display", "label":"Shared label", "rank":10},
                {"id":"vendor/pinned:high", "name":"refresh98 display", "label":"Shared label", "rank":12}
            ]
        }
    }});
    std::fs::write(home.path().join("models.json"), profiles.to_string()).unwrap();

    let accept_get = |master: &mut File, route: &str| {
        let mut received = None;
        read_terminal_output_until(
            master,
            Duration::from_secs(10),
            route,
            &mut Vec::new(),
            |_| match listener.accept() {
                Ok((socket, _)) => {
                    received = Some(socket);
                    true
                }
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) =>
                {
                    false
                }
                Err(error) => panic!("expected GET {route}: {error}"),
            },
            String::new,
        );
        let socket = received.expect("expected a catalog request");
        prepare_gate(&socket);
        let mut reader = BufReader::new(socket);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert_eq!(line.trim_end(), format!("GET {route} HTTP/1.1"));
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        reader.into_inner()
    };
    let reply = |mut socket: std::net::TcpStream, status: &str, body: &str| {
        write!(
            socket,
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        )
        .unwrap();
    };
    let (mut master, _slave, _process) = spawn_child_pty(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(home.path())
            .env_clear()
            .env("HOME", home.path())
            .env("PI_RS_HOME", home.path())
            .env("TERM", "xterm-256color")
            // Account refresh needs online mode. Route every non-fixture request
            // to a closed loopback port, including credential metadata traffic.
            .env("HTTP_PROXY", "http://127.0.0.1:0")
            .env("HTTPS_PROXY", "http://127.0.0.1:0")
            .env("ALL_PROXY", "http://127.0.0.1:0")
            .env("NO_PROXY", "127.0.0.1")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .args([
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--tui-mode",
                "regular",
                "--provider",
                "fixture",
                "--model",
                "initial",
                "--session",
            ])
            .arg(&journal),
    );
    wait_for_fixture_frame(&mut master, home.path(), "regular", "Enter to send");

    // Startup on fixture leaves OpenRouter alone. An explicit model command
    // prepares the account cache before the next command exercises relay fallback.
    submit_model_query(&mut master, "fixture/vendor/decoy");
    reply(
        accept_get(&mut master, "/v1/models/user"),
        "200 OK",
        r#"{"data":[{"id":"openai/gpt-6.2-sol"}]}"#,
    );
    // The parent publishes the account cache on its UI thread. Drain the
    // selection redraws so bounded PTYs cannot block that thread.
    let cache = home.path().join("openrouter-models.json");
    read_terminal_until(
        &mut master,
        Duration::from_secs(5),
        "account catalog publication",
        |_| cache.is_file(),
        String::new,
    );

    submit_model_query(&mut master, "fixture/initial");
    wait_for_fixture_frame(&mut master, home.path(), "regular", "Model: initial");
    let initial = pi_rs::Session::snapshot(&journal).unwrap().records().len();
    reply(
        accept_get(&mut master, "/v1/models/user"),
        "404 Not Found",
        "{}",
    );
    let relay = accept_get(&mut master, "/v1/models");

    master.write_all(b"/model refresh9").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        let text = completion_terminal_text(frame);
        text.contains("/model refresh9") && text.contains("fixture/vendor/decoy")
    });
    master.write_all(b"8").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        let text = completion_terminal_text(frame);
        text.contains("/model refresh98")
            && text.contains("› fixture/vendor/first")
            && text.contains("Shared label")
            && !text.contains("fixture/vendor/decoy")
    });
    master.write_all(b"\x1b[B").unwrap();
    wait_for_fixture_frame(
        &mut master,
        home.path(),
        "regular",
        "› fixture/vendor/pinned:high",
    );

    reply(relay, "200 OK", r#"{"data":[{"id":"~vendor/refresh98"}]}"#);
    wait_for_widget_frame(&mut master, |frame| {
        let text = completion_terminal_text(frame);
        text.contains("/model refresh98")
            && text.contains("› fixture/vendor/pinned:high")
            && text.contains("openrouter/~vendor/refresh98")
    });
    master.write_all(b"\r").unwrap();
    wait_for_widget_frame(&mut master, |frame| {
        let text = completion_terminal_text(frame);
        text.contains("/model fixture/vendor/pinned:high") && !text.contains("Autocomplete")
    });
    assert_eq!(
        pi_rs::Session::snapshot(&journal).unwrap().records().len(),
        initial,
    );
    master.write_all(b"\r").unwrap();
    wait_for_fixture_frame(
        &mut master,
        home.path(),
        "regular",
        "Model: vendor/pinned:high",
    );
    let session = pi_rs::Session::snapshot(&journal).unwrap();
    assert_eq!(session.model_provider(), Some("fixture"));
    assert_eq!(session.model_selection().unwrap().0, "vendor/pinned:high");
}

fn start_theme_extension(root: &std::path::Path, args: &[&str], handler: &str) -> (File, Process) {
    start_ui_extension(root, args, handler, "")
}

fn start_ui_extension(
    root: &std::path::Path,
    args: &[&str],
    handler: &str,
    autocomplete: &str,
) -> (File, Process) {
    start_ui_extension_script(
        root,
        args,
        &ui_extension_fixture_script(handler, autocomplete),
    )
}

fn ui_extension_fixture_script(handler: &str, autocomplete: &str) -> String {
    let fixture = r#"import json, sys
if '--pi-rs-extension-v1' in sys.argv:
    request = json.load(sys.stdin)
    result = {'id':'theme-extension','dependencies':[],'commands':[],'tools':[],'lifecycle_hook':True,'lifecycle_host_calls':True,'session_lifecycle_hook':True,'model_selection_hook':True} if request['type'] == 'describe' else None
    if request['type'] == 'autocomplete':
        result = autocomplete(request)
    if request['type'] == 'describe':
        result['autocomplete_hook'] = 'autocomplete' in globals()
    if request['type'] in ('render_header', 'render_footer'):
        context = request['context']
        section = request['type'].split('_', 1)[1]
        result = {'lines': [[{'text': f"Mounted {section} {context['width']} {context['theme']['name']}"}]]}
    if request['type'] == 'render_widget':
        context = request['context']
        result = {'lines': [[{'text': f"Widget {request['key']} {context['width']} {context['theme']['name']}", 'color': 'accent'}]]}
    print(json.dumps({'version':1,'response':{'Ok':result}}))
    sys.exit(0)
event = json.loads(sys.stdin.readline())['request']['event']
def ui(method, **fields):
    print(json.dumps({'type':'ui','request':{'method':method,**fields}}), flush=True)
    response = json.loads(sys.stdin.readline())
    assert 'Ok' in response, response
    return response['Ok']
def active():
    return ui('getActiveTheme')['name']
def notify(message):
    assert ui('notify', message=message) is None
"#;
    format!(
        "#!/usr/bin/env python3\n{autocomplete}\n{fixture}{handler}\nprint(json.dumps({{'type':'complete','response':{{'Ok':None}}}}), flush=True)\n"
    )
}

fn start_ui_extension_script(
    root: &std::path::Path,
    args: &[&str],
    script: &str,
) -> (File, Process) {
    let extension = write_ui_extension_script(root, script);
    start_ui_extension_executable(root, args, &extension, "success")
}

fn write_ui_extension_script(root: &std::path::Path, script: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let extension = root.join("theme-extension.py");
    std::fs::write(&extension, script).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    extension
}

fn terminal_fixture_command(root: &std::path::Path, deadlines: &str) -> Command {
    use std::os::unix::fs::PermissionsExt;

    let harness = std::env::current_exe().unwrap();
    let quoted_harness = shell_words::quote(harness.to_str().unwrap());
    let launcher = root.join("terminal-cli");
    std::fs::write(
        &launcher,
        format!(
            "#!/bin/sh\nexec {quoted_harness} --exact terminal_host --nocapture -- \"$@\" 3>&1 1>/dev/null\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut command = Command::new(&launcher);
    command
        .env("PI_RS_TEST_TERMINAL_WORKER", &launcher)
        .env("PI_RS_TEST_TERMINAL_DEADLINES", deadlines)
        .env("RUST_MIN_STACK", (8 * 1024 * 1024).to_string())
        .current_dir(root);
    command
}

fn start_ui_extension_executable(
    root: &std::path::Path,
    args: &[&str],
    extension: &std::path::Path,
    deadlines: &str,
) -> (File, Process) {
    let home = root.join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(home.join("settings.json"), br#"{"theme":"dark"}"#).unwrap();
    std::fs::write(
        home.join("models.json"),
        br#"{"providers":{"ollama":{"models":[{"id":"fixture","reasoning":true},{"id":"alternate","reasoning":true}]}}}"#,
    )
    .unwrap();

    let (mut master, mut slave) = (-1, -1);
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master) };
    let slave = unsafe { File::from_raw_fd(slave) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut process = Process(
        terminal_fixture_command(root, deadlines)
            .env("PI_RS_HOME", home)
            .env("TERM", "xterm-256color")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--model",
                "fixture",
                "--thinking",
                "off",
            ])
            .arg("--extension")
            .arg(extension)
            .args(args)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave.try_clone().unwrap()))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    send_primary_device_attributes(&mut master, &slave, || {
        if let Some(status) = process.0.try_wait().unwrap() {
            panic!("terminal fixture exited before entering raw mode: {status}");
        }
    });
    (master, process)
}

fn send_primary_device_attributes(master: &mut File, slave: &File, mut check_child: impl FnMut()) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut attributes = std::mem::MaybeUninit::<libc::termios>::uninit();
        // SAFETY: tcgetattr initializes attributes on success, and slave stays open.
        assert_eq!(
            unsafe { libc::tcgetattr(slave.as_raw_fd(), attributes.as_mut_ptr()) },
            0,
            "read terminal fixture attributes: {}",
            std::io::Error::last_os_error()
        );
        let attributes = unsafe { attributes.assume_init() };
        if attributes.c_lflag & (libc::ICANON | libc::ECHO) == 0 {
            master.write_all(b"\x1b[?1;2c").unwrap();
            return;
        }
        check_child();
        assert!(
            Instant::now() < deadline,
            "terminal fixture did not enter raw mode"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn terminal_probe_reply_is_sent_after_raw_mode() {
    let (mut master_fd, mut slave_fd) = (-1, -1);
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let mut slave = unsafe { File::from_raw_fd(slave_fd) };
    let mut attributes = std::mem::MaybeUninit::<libc::termios>::uninit();
    assert_eq!(
        unsafe { libc::tcgetattr(slave_fd, attributes.as_mut_ptr()) },
        0
    );
    let mut attributes = unsafe { attributes.assume_init() };
    attributes.c_lflag |= libc::ECHO | libc::ICANON;
    assert_eq!(
        unsafe { libc::tcsetattr(slave_fd, libc::TCSANOW, &attributes) },
        0
    );
    let raw = slave.try_clone().unwrap();
    let mut installed = false;
    send_primary_device_attributes(&mut master, &slave, || {
        // The first observation of cooked mode releases the fixture startup.
        // The pre-fix write echoes its response before this transition.
        unsafe { libc::cfmakeraw(&mut attributes) };
        assert_eq!(
            unsafe { libc::tcsetattr(raw.as_raw_fd(), libc::TCSANOW, &attributes) },
            0
        );
        installed = true;
    });
    assert!(installed, "probe response bypassed raw-mode readiness");
    let mut reply = [0; 7];
    let flags = unsafe { libc::fcntl(slave_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(slave_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut offset = 0;
    while offset < reply.len() {
        match slave.read(&mut reply[offset..]) {
            Ok(0) => panic!("terminal probe closed before the full response"),
            Ok(count) => offset += count,
            Err(error)
                if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) =>
            {
                assert!(
                    Instant::now() < deadline,
                    "terminal probe response timed out after {offset} bytes"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("terminal probe read failed: {error}"),
        }
    }
    assert_eq!(&reply, b"\x1b[?1;2c");
}

fn completion_terminal_text(text: &str) -> std::borrow::Cow<'_, str> {
    static CSI: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    CSI.get_or_init(|| regex::Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]").unwrap())
        .replace_all(text, "")
}

fn native_autocomplete_renders_and_applies_in_both_terminal_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("report draft.md"), "").unwrap();
        let (mut master, _process) = start_theme_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteProvider', key='issues', provider={
        'trigger':'#', 'items':[
            {'value':'#123', 'label':'First issue', 'description':'First description'},
            {'value':'#456', 'label':'Second issue', 'description':'Second description'},
        ],
    }) is None
    for index in range(31):
        assert ui('setAutocompleteProvider', key=f'slot-{index}', provider={'trigger':'~','items':[]}) is None
    assert ui('setAutocompleteProvider', key='overflow', provider={'trigger':'~','items':[]}) is False
    assert ui('setAutocompleteProvider', key='slot-0') is None
    assert ui('setAutocompleteProvider', key='overflow', provider={'trigger':'~','items':[]}) is None
    notify('Autocomplete fixture ready')
"#,
        );
        output_until(&mut master, |text| {
            text.contains("Autocomplete fixture ready")
        });
        master.write_all(b"#").unwrap();
        output_until(&mut master, |text| {
            text.contains("First issue") && text.contains("Second issue")
        });
        master.write_all(b"4").unwrap();
        output_until(&mut master, |text| {
            text.contains("#4") && text.contains("Second issue")
        });
        master.write_all(b"\t").unwrap();
        output_until(&mut master, |text| text.contains("#456"));
        master.write_all(b"\x15#1").unwrap();
        output_until(&mut master, |text| text.contains("First issue"));
        master.write_all(b"\x1b[D\x1b").unwrap();
        std::thread::sleep(Duration::from_millis(100));
        master.write_all(b"\x7fZ").unwrap();
        output_until(&mut master, |text| {
            completion_terminal_text(text).contains("Z1")
        });

        master.write_all(b"\x05\x15(#4").unwrap();
        output_until(&mut master, |text| text.contains("Second issue"));
        master.write_all(b"\t").unwrap();
        output_until(&mut master, |text| {
            completion_terminal_text(text).contains("(#456")
        });

        master.write_all(b"\x15/hotk").unwrap();
        output_until(&mut master, |text| text.contains("/hotkeys"));

        master.write_all(b"\x15(@\"report d").unwrap();
        output_until(&mut master, |text| text.contains("report draft.md"));
        master.write_all(b"\t").unwrap();
        output_until(&mut master, |text| {
            completion_terminal_text(text).contains("(\"report draft.md\" ")
        });
    }
}

fn native_dynamic_autocomplete_wraps_and_applies_in_both_terminal_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process) =
            start_autocomplete_fixture(root.path(), mode, "wrapped", "success");
        wait_for_fixture_frame(&mut master, root.path(), mode, "Dynamic completion ready");
        master.write_all(b"tail\x01(#r").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Wrapped Right result");
        master.write_all(b"\t").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "(<#right>tail");

        master.write_all(b"\x05\x15!g").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Wrapped Static choice");
        master.write_all(b"\t").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "<!go>");

        master.write_all(b"\x05\x15/hotk").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Wrapped hotkeys");
        master.write_all(b"\t").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "/hotkeys");

        master.write_all(b"\x1b[Z").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Thinking level: minimal");
        master.write_all(b"\x1b[Z").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Outer completion released");
        // Seed the trigger with paste so only the final draft starts completion.
        master.write_all(b"\x05\x15\x1b[200~#\x1b[201~r").unwrap();
        output_until(&mut master, |text| {
            assert!(!text.contains("Wrapped Right result"));
            completed_frame(text, |frame| frame.contains("Right result"))
        });
        master.write_all(b"\t").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "[#right]");
    }
}

fn start_autocomplete_fixture(
    root: &std::path::Path,
    mode: &str,
    scenario: &str,
    deadlines: &str,
) -> (File, Process) {
    let executable = write_autocomplete_fixture(root, scenario);
    start_ui_extension_executable(root, &["--tui-mode", mode], &executable, deadlines)
}

fn write_autocomplete_fixture(root: &std::path::Path, scenario: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let executable = root.join(scenario);
    let harness = std::env::current_exe().unwrap();
    let harness = shell_words::quote(harness.to_str().unwrap());
    // Keep libtest's stdout out of the extension protocol.
    std::fs::write(
        &executable,
        format!(
            "#!/bin/sh\nPI_RS_TEST_AUTOCOMPLETE_SCENARIO={scenario} exec {harness} --exact terminal_autocomplete_process --nocapture 3>&1 1>/dev/null\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755)).unwrap();
    executable
}

fn start_gated_autocomplete(
    root: &std::path::Path,
    mode: &str,
    deadlines: &str,
) -> (File, Process, std::net::TcpListener) {
    start_gated_autocomplete_fixture(root, mode, "gated", deadlines)
}

fn start_gated_autocomplete_fixture(
    root: &std::path::Path,
    mode: &str,
    scenario: &str,
    deadlines: &str,
) -> (File, Process, std::net::TcpListener) {
    let listener = autocomplete_callback_gate(root);
    let (mut master, process) = start_autocomplete_fixture(root, mode, scenario, deadlines);
    wait_for_fixture_frame(&mut master, root, mode, "Dynamic completion ready");
    (master, process, listener)
}

fn autocomplete_callback_gate(root: &std::path::Path) -> std::net::TcpListener {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    std::fs::write(
        root.join("autocomplete-gate"),
        listener.local_addr().unwrap().port().to_string(),
    )
    .unwrap();
    listener
}

fn wait_for_autocomplete_callback(
    listener: &std::net::TcpListener,
    mode: &str,
    master: &mut File,
) -> std::net::TcpStream {
    let socket = std::cell::Cell::new(None);
    read_terminal_until(
        master,
        Duration::from_secs(5),
        &format!("{mode} autocomplete callback gate"),
        |_| {
            // Keep draining the PTY while the callback starts. In fullscreen
            // mode the frame can span multiple reads before the next key is read.
            match listener.accept() {
                Ok((connection, _)) => {
                    socket.set(Some(connection));
                    true
                }
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) =>
                {
                    false
                }
                Err(error) => panic!("waiting for autocomplete callback in {mode}: {error}"),
            }
        },
        String::new,
    );
    let mut socket = socket.into_inner().unwrap();
    prepare_gate(&socket);
    let mut started = [0];
    socket.read_exact(&mut started).unwrap();
    assert_eq!(started, *b"S");
    socket
}

fn native_dynamic_autocomplete_accepts_input_around_apply_in_both_terminal_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process, gate) = start_gated_autocomplete(root.path(), mode, "success");
        master.write_all(b"tail\x01(#").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Right result");
        master.write_all(b"\t").unwrap();
        let mut apply = wait_for_autocomplete_callback(&gate, mode, &mut master);

        // The fixture has entered ApplyCompletion and cannot reply until X
        // has been written to the terminal.
        master.write_all(b"X").unwrap();
        apply.write_all(b"R").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "(<#rightX>tail");
    }
}

fn native_dynamic_autocomplete_refreshes_suggestions_after_edit_in_both_terminal_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("gate-suggestions"), "").unwrap();
        let (mut master, _process, gate) = start_gated_autocomplete(root.path(), mode, "success");
        master.write_all(b"#").unwrap();
        // Keep the old callback's reply withheld while editing. Cancellation
        // and late replies are checked separately without a real-time deadline.
        let _stale = wait_for_autocomplete_callback(&gate, mode, &mut master);
        master.write_all(b"f").unwrap();
        output_until(&mut master, |text| {
            assert!(!text.contains("Stale result"), "{mode}");
            completed_frame(text, |frame| frame.contains("Fresh result"))
        });
    }
}

fn forced_file_refresh_blocks_confirmations_until_the_latest_reply_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        for name in ["report.txt", "reporting.txt"] {
            std::fs::write(root.path().join(name), "").unwrap();
        }
        let (mut master, _process, gate) =
            start_gated_autocomplete_fixture(root.path(), mode, "file-refresh", "success");
        master.write_all(b"\x1b[200~@r\x1b[201~e").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                frame.contains("report.txt") && frame.contains("reporting.txt")
            })
        });

        master.write_all(b"p").unwrap();
        let _stale = wait_for_autocomplete_callback(&gate, mode, &mut master);
        master.write_all(b"\t").unwrap();
        let _forced = wait_for_autocomplete_callback(&gate, mode, &mut master);
        // The next gated Tab proves Enter and Alt+Enter left the draft intact.
        master.write_all(b"\r\x1b\r\t").unwrap();
        let mut latest = wait_for_autocomplete_callback(&gate, mode, &mut master);
        latest.write_all(b"R").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                frame.contains("report.txt") && frame.contains("reporting.txt")
            })
        });
        master.write_all(b"\r!").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "report.txt !");
    }
}

fn wait_for_cancelled_autocomplete(
    master: &mut File,
    mut socket: std::net::TcpStream,
    reason: &str,
) {
    // The terminal has to finish writing the previous frame before it can handle
    // the cancelling key. Require EOF from the blocked callback while draining it.
    socket.set_nonblocking(true).unwrap();
    read_terminal_output_until(
        master,
        Duration::from_secs(5),
        reason,
        &mut Vec::new(),
        |_| match socket.read(&mut [0]) {
            Ok(0) => true,
            Ok(n) => panic!("expected EOF from the cancelled callback, received {n} bytes"),
            Err(error)
                if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) =>
            {
                false
            }
            Err(error) => panic!("waiting for callback cancellation: {error}"),
        },
        String::new,
    );
}

fn editing_model_completion_keeps_cancel_keys_in_the_menu_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process, gate) =
            start_gated_autocomplete_fixture(root.path(), mode, "model-refresh", "success");

        master.write_all(b"\x1b[200~/model fres\x1b[201~h").unwrap();
        let _first_lookup = wait_for_autocomplete_callback(&gate, mode, &mut master);
        master
            .write_all(b"\x03\x1b[200~new draft\x1b[201~")
            .unwrap();
        wait_for_widget_frame(&mut master, |frame| {
            let text = completion_terminal_text(frame);
            text.contains("new draft") && !text.contains("/model fresh")
        });

        for cancel in [b"\x03", b"\x1b"] {
            master
                .write_all(b"\x15\x1b[200~/model f\x1b[201~i")
                .unwrap();
            wait_for_widget_frame(&mut master, |frame| {
                let text = completion_terminal_text(frame);
                text.contains("/model fi") && text.contains("› Model fixture choice")
            });
            master.write_all(b"x").unwrap();
            let refresh = wait_for_autocomplete_callback(&gate, mode, &mut master);
            master.write_all(cancel).unwrap();
            wait_for_cancelled_autocomplete(&mut master, refresh, &format!("{mode}: {cancel:?}"));
            master.write_all(b"\x1b[200~!\x1b[201~").unwrap();
            wait_for_widget_frame(&mut master, |frame| {
                let text = completion_terminal_text(frame);
                text.contains("/model fix!") && !text.contains("Autocomplete")
            });
        }
    }
}

fn model_catalog_restart_keeps_cancel_keys_out_of_the_draft_and_stream() {
    use serde_json::json;

    const MODEL: &str = "openai/gpt-6.2-sol";
    for mode in ["regular", "fullscreen"] {
        for cancel in [b"\x03", b"\x1b"] {
            let root = tempfile::tempdir().unwrap();
            let home = root.path().join("home");
            std::fs::create_dir(&home).unwrap();
            std::fs::write(home.join("settings.json"), br#"{"theme":"dark"}"#).unwrap();
            let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            server.set_nonblocking(true).unwrap();
            let endpoint = format!("http://{}/v1", server.local_addr().unwrap());
            std::fs::write(
                home.join("models.json"),
                json!({"providers":{"openrouter":{"baseUrl":endpoint,"apiKey":"fixture"}}})
                    .to_string(),
            )
            .unwrap();
            let gate = autocomplete_callback_gate(root.path());
            let extension = write_autocomplete_fixture(root.path(), "model-refresh");
            let (mut master, slave, mut process) = spawn_child_pty(
                terminal_fixture_command(root.path(), "success")
                    .env("HOME", &home)
                    .env("PI_RS_HOME", &home)
                    .env("TERM", "xterm-256color")
                    .env("http_proxy", "http://127.0.0.1:0")
                    .env("https_proxy", "http://127.0.0.1:0")
                    .env("all_proxy", "http://127.0.0.1:0")
                    .env("no_proxy", "127.0.0.1")
                    .env("AWS_EC2_METADATA_DISABLED", "true")
                    .env_remove("OPENROUTER_API_KEY")
                    .args(["--no-trust", "--no-mcp", "--tui-mode", mode])
                    .args([
                        "--provider",
                        "openrouter",
                        "--model",
                        MODEL,
                        "--thinking",
                        "off",
                    ])
                    .arg("--extension")
                    .arg(extension),
            );
            send_primary_device_attributes(&mut master, &slave, || {
                assert!(process.0.try_wait().unwrap().is_none());
            });
            wait_for_fixture_frame(&mut master, root.path(), mode, "Dynamic completion ready");

            master.write_all(b"start a held response\r").unwrap();
            let (mut catalog, mut stream) =
                accept_openrouter_catalog_and_chat(&server, &mut master);
            stream.write_all(concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Held response started.\"},\"finish_reason\":null}]}\n\n",
            ).as_bytes()).unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, "Held response started.");

            master.write_all(b"\x1b[200~/model  f\x1b[201~i").unwrap();
            wait_for_widget_frame(&mut master, |frame| {
                let text = completion_terminal_text(frame);
                text.contains("/model  fi") && text.contains("› Model fixture choice")
            });
            master.write_all(b"x").unwrap();
            let edit = wait_for_autocomplete_callback(&gate, mode, &mut master);

            // Publishing the startup account catalog replaces the outstanding edit lookup.
            let body = json!({"data":[{"id":MODEL}]}).to_string();
            write!(
                catalog,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            )
            .unwrap();
            drop(catalog);
            let refresh = wait_for_autocomplete_callback(&gate, mode, &mut master);
            wait_for_cancelled_autocomplete(&mut master, edit, &format!("{mode}: edit request"));

            master.write_all(cancel).unwrap();
            wait_for_cancelled_autocomplete(&mut master, refresh, &format!("{mode}: {cancel:?}"));
            master.write_all(b"\x1b[200~!\x1b[201~").unwrap();
            wait_for_widget_frame(&mut master, |frame| {
                let text = completion_terminal_text(frame);
                text.contains("/model  fix!") && !text.contains("Autocomplete")
            });

            stream.write_all(concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\" Response continued after cancel.\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n",
            ).as_bytes()).unwrap();
            drop(stream);
            wait_for_fixture_frame(
                &mut master,
                root.path(),
                mode,
                "Response continued after cancel.",
            );
        }
    }
}

fn slash_path_refresh_blocks_quit_in_both_modes() {
    for (scenario, path, custom_confirm) in [
        ("slash-file-refresh", "/quit", false),
        ("slash-catalog-refresh", "/quit notes.txt", false),
        ("slash-file-refresh", "/quit", true),
        ("slash-catalog-refresh", "/quit notes.txt", true),
    ] {
        for mode in ["regular", "fullscreen"] {
            let root = tempfile::tempdir().unwrap();
            if custom_confirm {
                let home = root.path().join("home");
                std::fs::create_dir_all(&home).unwrap();
                std::fs::write(
                    home.join("keybindings.json"),
                    br#"{"tui.select.confirm":"f8"}"#,
                )
                .unwrap();
            }
            let (mut master, _process, gate) =
                start_gated_autocomplete_fixture(root.path(), mode, scenario, "success");
            master.write_all(b"\x1b[200~/qu\x1b[201~i").unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, "Quit path");

            master.write_all(b"t").unwrap();
            let _stale = wait_for_autocomplete_callback(&gate, mode, &mut master);
            // The next lookup reaches the gate only if Enter and Alt+Enter leave /quit in the editor.
            master.write_all(b"\r\x1b\r\t").unwrap();
            let mut latest = wait_for_autocomplete_callback(&gate, mode, &mut master);
            latest.write_all(b"R").unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, "Refreshed quit path");
            if custom_confirm {
                master.write_all(b"\x1b[19~X").unwrap();
            } else {
                master.write_all(b"\rX").unwrap();
            }
            wait_for_fixture_frame(&mut master, root.path(), mode, &format!("{path}X"));
        }
    }
}

fn nonforced_delegated_absolute_file_stays_in_the_editor_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let report = root.path().join("report.txt");
        std::fs::write(&report, "").unwrap();
        // The delegate searches for `rep*`. Keep its path metadata out of the results.
        std::fs::write(root.path().join("target-path"), report.to_str().unwrap()).unwrap();
        let journal = root.path().join("session.jsonl");
        let (mut master, _process) = start_ui_extension_script(
            root.path(),
            &["--tui-mode", mode, "--session", journal.to_str().unwrap()],
            r#"#!/usr/bin/env python3
import json, sys
from pathlib import Path

report = Path("target-path").read_text()
request = json.loads(sys.stdin.readline())
if "--pi-rs-extension-v1" in sys.argv:
    kind = request["type"]
    result = None
    if kind == "describe":
        result = {"id":"path-collision","dependencies":[],"commands":[report[1:]],"tools":[],
                  "lifecycle_hook":True,"lifecycle_host_calls":True,"session_lifecycle_hook":True,
                  "autocomplete_hook":True,"command_effects":True}
    elif kind == "autocomplete":
        call = request["call"]
        if call["method"] == "getSuggestions" and call["draft"]["text"] == "/rep":
            assert not call["force"]
            query = str(Path(report).with_name("rep"))
            result = {"type":"delegate", "call":{"method":"getSuggestions",
                      "draft":{"text":query,"cursor":len(query.encode("utf-8"))},"force":False}}
        elif call["method"] == "afterDelegate":
            result = call["result"]
            assert result["items"] == [{"value":report}]
            result["prefix"] = "/rep"
            result["items"][0]["label"] = "Delegated absolute report"
    elif kind == "command_effects":
        assert request["name"] == report[1:]
        with open("collision-invocations", "a") as trace:
            print(request["arguments"], file=trace)
        result = {"actions":[{"type":"message","message":{
            "customType":"path-collision","content":"Explicit path command ran","display":True
        }}]}
    print(json.dumps({"version":1,"response":{"Ok":result}}))
    sys.exit(0)

def ui(method, **fields):
    print(json.dumps({"type":"ui","request":{"method":method,**fields}}), flush=True)
    return json.loads(sys.stdin.readline())["Ok"]

if request["request"]["event"]["type"] == "session_start":
    assert ui("setAutocompleteCallback", key="file", extension="path-collision", triggers=["/"]) is True
    assert ui("notify", message="Path collision ready") is None
print(json.dumps({"type":"complete","response":{"Ok":None}}), flush=True)
"#,
        );
        wait_for_fixture_frame(&mut master, root.path(), mode, "Path collision ready");

        // Paste the complete command so this submission has no completion menu.
        write!(master, "\x1b[200~{} probe\x1b[201~\r", report.display()).unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Explicit path command ran");
        assert_eq!(
            std::fs::read_to_string(root.path().join("collision-invocations")).unwrap(),
            "probe\n",
        );

        master.write_all(b"\x1b[200~/re\x1b[201~p").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Delegated absolute report");
        master.write_all(b"\r\x01Read ").unwrap();
        let prompt = format!("Read {}", report.display());
        wait_for_fixture_frame(&mut master, root.path(), mode, &prompt);
        master.write_all(b"\r").unwrap();
        read_terminal_until(
            &mut master,
            Duration::from_secs(10),
            &format!("{mode} prompt containing the completed path"),
            |_| {
                pi_rs::Session::snapshot(&journal).is_ok_and(|session| {
                    session.branch().iter().any(|record| {
                        matches!(&record.event, pi_rs::Event::User { content, .. } if content == &prompt)
                    })
                })
            },
            String::new,
        );
        assert_eq!(
            std::fs::read_to_string(root.path().join("collision-invocations")).unwrap(),
            "probe\n",
        );
    }
}

fn accepted_absolute_file_bypasses_a_matching_extension_command_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let directory = root.path().join("reports");
        std::fs::create_dir(&directory).unwrap();
        let report = directory.join("report.txt");
        std::fs::write(&report, "").unwrap();
        std::fs::write(
            root.path().join("collision-command"),
            report.strip_prefix("/").unwrap().to_str().unwrap(),
        )
        .unwrap();
        let invocations = root.path().join("collision-invocations");
        let journal = root.path().join("session.jsonl");
        let (mut master, _process) = start_ui_extension_script(
            root.path(),
            &["--tui-mode", mode, "--session", journal.to_str().unwrap()],
            r#"#!/usr/bin/env python3
import json, sys
from pathlib import Path

command = Path("collision-command").read_text()
request = json.load(sys.stdin)
if request["type"] == "describe":
    result = {"id":"path-collision","dependencies":[],"commands":[command],"tools":[],
              "command_effects":True}
elif request["type"] == "command_effects":
    assert request["name"] == command
    with open("collision-invocations", "a") as trace:
        print(request["arguments"], file=trace)
    result = {"actions":[{"type":"message","message":{
        "customType":"path-collision","content":"Matching extension command ran","display":True
    }}]}
else:
    result = None
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
        );
        wait_for_fixture_frame(&mut master, root.path(), mode, "Enter to send");
        // A deliberately typed command must still reach this same handler.
        write!(master, "{} probe\r", report.display()).unwrap();
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "Matching extension command ran",
        );
        assert_eq!(std::fs::read_to_string(&invocations).unwrap(), "probe\n");

        write!(master, "\x1b[200~@{}/rep\x1b[201~\t", directory.display()).unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, report.to_str().unwrap());
        master.write_all(b"\r").unwrap();
        let expected = format!("\"{}\" ", report.display());
        read_terminal_until(
            &mut master,
            Duration::from_secs(10),
            &format!("{mode} committed absolute path prompt"),
            |_| {
                assert_eq!(std::fs::read_to_string(&invocations).unwrap(), "probe\n");
                pi_rs::Session::snapshot(&journal).is_ok_and(|session| {
                    session.branch().iter().any(|record| {
                        matches!(&record.event, pi_rs::Event::User { content, .. } if content == &expected)
                    })
                })
            },
            String::new,
        );
    }
}

fn matching_extension_literal_and_wrapped_native_file_keep_their_own_triggers_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("report.txt"), "").unwrap();
        let (mut master, _process) =
            start_autocomplete_fixture(root.path(), mode, "file-provenance", "success");
        wait_for_fixture_frame(&mut master, root.path(), mode, "Dynamic completion ready");
        master.write_all(b"\x1b[200~@re\x1b[201~p").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Mention report");
        master.write_all(b"\rL").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "@report.txt L");

        master.write_all(b"\x15\x1b[200~@r\x1b[201~e").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Wrapped report");
        master.write_all(b"\rW").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                let plain = completion_terminal_text(frame);
                plain.contains("report.txt W") && !plain.contains("@report.txt W")
            })
        });
    }
}

fn force_only_and_duplicate_value_wrappers_keep_file_triggers_per_row_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("report.txt"), "").unwrap();
        let (mut master, _process) =
            start_autocomplete_fixture(root.path(), mode, "file-provenance", "success");
        wait_for_fixture_frame(&mut master, root.path(), mode, "Dynamic completion ready");

        master.write_all(b"\x1b[200~force @r\x1b[201~e").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "report.txt");
        master.write_all(b"\rF").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "force report.txt F");

        master
            .write_all(b"\x15\x1b[200~mixed @r\x1b[201~e")
            .unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Mention report");
        master.write_all(b"\rL").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "mixed @report.txt L");

        master
            .write_all(b"\x15\x1b[200~mixed @r\x1b[201~e")
            .unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Mention report");
        master.write_all(b"\x1b[B\rN").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "mixed report.txt N");
    }
}

fn repeated_delegate_keeps_the_original_native_file_row_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("report.txt"), "").unwrap();
        let (mut master, _process) =
            start_autocomplete_fixture(root.path(), mode, "file-provenance", "success");
        wait_for_fixture_frame(&mut master, root.path(), mode, "Dynamic completion ready");

        for (selection, expected) in [
            (&b"\rL"[..], "repeat @report.txt L"),
            (&b"\x1b[B\rN"[..], "repeat report.txt N"),
        ] {
            master
                .write_all(b"\x15\x1b[200~repeat @r\x1b[201~e")
                .unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, "Mention report");
            master.write_all(selection).unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, expected);
        }
    }
}

fn nested_delegates_restore_native_file_completion_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("report.txt"), "").unwrap();
        let (mut master, _process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    for key in ('inner', 'outer'):
        assert ui('setAutocompleteCallback', key=key, extension='theme-extension') is True
    notify('Nested file completion ready')
"#,
            r#"
def autocomplete(request):
    key = request['key']
    call = request['call']
    if call['method'] == 'getSuggestions':
        text = call['draft']['text']
        if key == 'outer' and text == 'use @rep':
            forwarded = 'probe ' + text
        elif key == 'inner' and text == 'probe use @rep':
            forwarded = 'use @rep'
        else:
            return None
        draft = {'text':forwarded, 'cursor':len(forwarded)}
        return {'type':'delegate', 'call':dict(call, draft=draft), 'state':None}
    if call['method'] == 'afterDelegate':
        result = call['result']
        assert result['prefix'] == '@rep'
        assert result['items'][0]['value'] == '@report.txt'
        if key == 'outer':
            result['items'][0]['label'] = 'Restored native candidate'
        return result
"#,
        );
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "Nested file completion ready",
        );
        master.write_all(b"\x1b[200~use @re\x1b[201~p").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Restored native candidate");
        master.write_all(b"\rX").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "use report.txt X");
    }
}

fn next_replaces_discarded_file_origins_with_fresh_nested_origins_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("report.txt"), "").unwrap();
        let (mut master, _process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    for key in ('inner', 'outer'):
        assert ui('setAutocompleteCallback', key=key, extension='theme-extension') is True
    notify('File lookup restart ready')
"#,
            r#"
def autocomplete(request):
    key = request['key']
    call = request['call']
    method = call['method']
    if method == 'getSuggestions' and call['draft']['text'] in ('@re', 'use @re'):
        if key == 'outer':
            assert not call['force']
            return {'type':'delegate', 'call':dict(call, force=True)}
        if call['force'] or call['draft']['text'] == 'use @re':
            return {'type':'next'}
        return {'type':'suggestions', 'prefix':'@re', 'items':[
            {'value':'@report.txt', 'label':'Literal report mention'},
        ]}
    if method == 'afterDelegate':
        assert key == 'outer' and call['delegatedCall']['force']
        assert call['result']['prefix'] == '@re'
        assert call['result']['items'][0]['value'] == '@report.txt'
        return {'type':'next'}
    if method == 'afterNext':
        result = call['result']
        if key == 'inner' and not call['call']['force']:
            assert result['items'][0]['value'] == '@report.txt'
            result['items'][0]['label'] = 'Fresh native report'
        return result
    return None
"#,
        );
        wait_for_fixture_frame(&mut master, root.path(), mode, "File lookup restart ready");
        master.write_all(b"\x1b[200~@r\x1b[201~e").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Literal report mention");
        master.write_all(b"\rX").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "@report.txt X");

        master.write_all(b"\x15\x1b[200~use @r\x1b[201~e").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Fresh native report");
        master.write_all(b"\rX").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "use report.txt X");
    }
}

fn delegated_file_completion_tracks_candidates_added_after_the_request_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteCallback', key='late-file', extension='theme-extension') is True
    notify('Delegated file completion ready')
"#,
            r#"
def autocomplete(request):
    from pathlib import Path
    call = request['call']
    if call['method'] == 'getSuggestions' and call['draft']['text'] == '猫 "unfinished\nmode=@"annual n':
        assert not call['force']
        # The initial fallback was computed before this file existed.
        Path('annual notes.md').touch()
        return {'type':'delegate', 'call':dict(call, force=True), 'state':None}
    if call['method'] == 'afterDelegate':
        result = call['result']
        assert result['prefix'] == '@"annual n'
        assert result['items'][0]['value'] == '@"annual notes.md"'
        result['items'][0]['label'] = 'Late native candidate'
        return result
"#,
        );
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "Delegated file completion ready",
        );
        write!(
            master,
            "\x1b[200~猫 \"unfinished\nmode=@\"annual \x1b[201~n"
        )
        .unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Late native candidate");
        master.write_all(b"\rX").unwrap();
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            r#"mode="annual notes.md" X"#,
        );
    }
}

fn native_dynamic_autocomplete_falls_back_when_apply_times_out_in_both_terminal_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process, gate) =
            start_gated_autocomplete(root.path(), mode, "apply-timeout");
        master.write_all(b"#").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Right result");
        master.write_all(b"\t").unwrap();
        let mut apply = wait_for_autocomplete_callback(&gate, mode, &mut master);

        // Keep the gate closed. The host deadline must cancel the child and
        // apply the selected item using the default edit.
        assert_eq!(apply.read(&mut [0]).unwrap(), 0, "{mode}");
        wait_for_fixture_frame(&mut master, root.path(), mode, "#right");
    }
}

fn native_autocomplete_rewrites_repeated_delegation_through_the_builtin_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process) =
            start_autocomplete_fixture(root.path(), mode, "rewrite", "success");
        wait_for_fixture_frame(&mut master, root.path(), mode, "Rewrite fixture ready");
        // Seed the trigger with paste, then start one natural completion with m.
        master.write_all(b"\x1b[200~#\x1b[201~m").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Rewritten built-in choice");
        master.write_all(b"\tX").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "[done]X RIGHT");
        wait_for_fixture_record(
            &mut master,
            root.path(),
            mode,
            "rewrite-apply-verified",
            "ok",
        );
    }
}

fn same_input_next_completes_current_line_commands_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteCallback', key='slash-next', extension='theme-extension', triggers=['/']) is True
    notify('Current-line completion ready')
"#,
            r#"
def autocomplete(request):
    from pathlib import Path
    call = request['call']
    if call['method'] == 'getSuggestions' and call['draft']['text'] == '猫 "unfinished\n/mo':
        assert not call['force']
        return {'type':'next'}
    if call['method'] == 'afterNext':
        result = call['result']
        assert result['prefix'] == '/mo'
        assert result['items'][0]['value'] == 'model'
        Path(__file__).with_name('slash-next.txt').write_text('model')
    return None
"#,
        );
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "Current-line completion ready",
        );
        // Paste the first line and partial token, then trigger one natural lookup.
        write!(master, "\x1b[200~猫 \"unfinished\n/m\x1b[201~o").unwrap();
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "<provider/model> — Select a model",
        );
        master.write_all(b"\tX").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "/model X");
        wait_for_fixture_record(&mut master, root.path(), mode, "slash-next.txt", "model");
    }
}

fn slash_catalog_next_and_force_delegate_keep_one_slash_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteProvider', key='slash-catalog', provider={
        'trigger':'/', 'items':[{'value':'/model', 'label':'Catalog model'}]
    }) is None
    assert ui('setAutocompleteCallback', key='slash-next', extension='theme-extension', triggers=['/']) is True
    notify('Current-line completion ready')
"#,
            r#"
def autocomplete(request):
    from pathlib import Path
    call = request['call']
    if call['method'] == 'getSuggestions':
        if call['draft']['text'] == '/mo':
            assert not call['force']
            return {'type':'delegate', 'call':dict(call, force=True), 'state':None}
        if call['draft']['text'] == '猫 "unfinished\n/mo':
            assert not call['force']
            return {'type':'next'}
    if call['method'] == 'afterDelegate':
        result = call['result']
        assert result['prefix'] == '/mo'
        assert result['items'] == [{'value':'/model', 'label':'Catalog model'}]
        Path(__file__).with_name('slash-force.txt').write_text(result['items'][0]['value'])
    if call['method'] == 'afterNext':
        result = call['result']
        assert result['prefix'] == '/mo'
        assert result['items'] == [{'value':'model', 'label':'Catalog model'}]
        Path(__file__).with_name('slash-next.txt').write_text(result['items'][0]['value'])
    return None
"#,
        );
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "Current-line completion ready",
        );
        // Force changes only the lower lookup. Its catalog value is already complete.
        master.write_all(b"\x1b[200~/m\x1b[201~o").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Catalog model");
        master.write_all(b"\tX").unwrap();
        output_until(&mut master, |text| {
            let text = completion_terminal_text(text);
            assert!(!text.contains("//model"));
            text.contains("/modelX")
        });
        wait_for_fixture_record(&mut master, root.path(), mode, "slash-force.txt", "/model");

        // Enter leaves the forced literal in the draft even though /model is a command.
        master.write_all(b"\x15\x1b[200~/m\x1b[201~o").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Catalog model");
        master.write_all(b"\rE").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "/modelE");

        // Paste the first line and partial token, then trigger one natural lookup.
        write!(master, "\x15\x1b[200~猫 \"unfinished\n/m\x1b[201~o").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Catalog model");
        master.write_all(b"\tX").unwrap();
        output_until(&mut master, |text| {
            let text = completion_terminal_text(text);
            assert!(!text.contains("//model"));
            text.contains("/model X")
        });
        wait_for_fixture_record(&mut master, root.path(), mode, "slash-next.txt", "model");
    }
}

fn slash_catalog_next_keeps_absolute_paths_editable_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let journal = root.path().join("session.jsonl");
        let (mut master, _process) = start_ui_extension_script(
            root.path(),
            &["--tui-mode", mode, "--session", journal.to_str().unwrap()],
            r#"#!/usr/bin/env python3
import json, sys
from pathlib import Path

if '--pi-rs-extension-v1' in sys.argv:
    request = json.load(sys.stdin)
    reply = None
    if request['type'] == 'describe':
        reply = {'id':'slash-catalog','dependencies':[],'commands':['nested/status','fixture.command'],
                 'tools':[],'lifecycle_hook':True,'lifecycle_host_calls':True,'session_lifecycle_hook':True,
                 'autocomplete_hook':True,'command_effects':True}
    elif request['type'] == 'autocomplete':
        call = request['call']
        if call['method'] in ('getSuggestions', 'applyCompletion'):
            reply = {'type':'next'}
        if call['method'] == 'getSuggestions' and call['draft']['text'] == '/hot':
            assert not call['force']
            reply = {'type':'suggestions', 'prefix':'/hot', 'items':[
                {'value':'/hotkeys', 'label':'Callback hotkeys'}
            ]}
        if call['method'] == 'afterNext' and call['result'] and call['call']['method'] == 'getSuggestions':
            prefix = call['result']['prefix']
            paths = {
                '/rep': ('/report.txt', 'Catalog root report'),
                '/repo': ('/report.txt', 'Catalog root report'),
                '/rea': ('/readme', 'Catalog readme'),
                '/tm': ('/tmp/report.txt', 'Catalog report'),
                '/tmp': ('/tmp/report.txt', 'Catalog report'),
            }
            if prefix in paths:
                value, label = paths[prefix]
                row = call['result']['items'][0]
                assert row == {'value':value,'label':label}
                if prefix in ('/repo', '/tmp'):
                    row['label'] = 'Returned ' + label
                    reply = call['result']
        if call['method'] == 'applyCompletion':
            Path(__file__).with_name('selected-value').write_text(call['item']['value'])
            if call['prefix'] == '/hot':
                assert call['draft'] == {'text':'/hot', 'cursor':4}
                assert call['item']['value'] == '/hotkeys'
                reply = {'type':'edit', 'start':0, 'end':4, 'text':'/hotkeys', 'cursor':8}
    elif request['type'] == 'command_effects':
        assert request['name'] in ('nested/status', 'fixture.command')
        reply = {'actions':[{'type':'message','message':{
            'customType':'slash-catalog','content':'Ran ' + request['name'],'display':True
        }}]}
    print(json.dumps({'version':1,'response':{'Ok':reply}}))
    sys.exit(0)

def ui(method, **fields):
    print(json.dumps({'type':'ui','request':{'method':method,**fields}}), flush=True)
    return json.loads(sys.stdin.readline())['Ok']

event = json.loads(sys.stdin.readline())['request']['event']
if event['type'] == 'session_start':
    assert ui('setAutocompleteProvider', key='slash', provider={'trigger':'/', 'items':[
        {'value':'/report.txt', 'label':'Catalog root report'},
        {'value':'/readme', 'label':'Catalog readme'},
        {'value':'/tmp/report.txt', 'label':'Catalog report'},
        {'value':'/quit notes.txt', 'label':'Catalog quit file'},
        {'value':'/nested/status', 'label':'Catalog command'},
        {'value':'/fixture.command', 'label':'Catalog dotted command'},
        {'value':'/name Review Q4', 'label':'Catalog review name'},
        {'value':'/compact Keep decisions', 'label':'Catalog compact instructions'},
    ]}) is None
    assert ui('setAutocompleteCallback', key='next', extension='slash-catalog', triggers=['/']) is True
    assert ui('notify', message='Slash catalog ready') is None
print(json.dumps({'type':'complete','response':{'Ok':None}}), flush=True)
"#,
        );
        wait_for_fixture_frame(&mut master, root.path(), mode, "Slash catalog ready");
        for (input, label, confirm, path, suffix) in [
            (
                b"/re\x1b[201~p".as_slice(),
                "Catalog root report",
                b"\rE".as_slice(),
                "/report.txt",
                "E",
            ),
            (
                b"/rep\x1b[201~o".as_slice(),
                "Returned Catalog root report",
                b"\x1b\rF".as_slice(),
                "/report.txt",
                "F",
            ),
            (
                b"/re\x1b[201~a".as_slice(),
                "Catalog readme",
                b"\rR".as_slice(),
                "/readme",
                "R",
            ),
            (
                b"/t\x1b[201~m".as_slice(),
                "Catalog report",
                b"\rE".as_slice(),
                "/tmp/report.txt",
                "E",
            ),
            (
                b"/q\x1b[201~u".as_slice(),
                "Catalog quit file",
                b"\rQ".as_slice(),
                "/quit notes.txt",
                "Q",
            ),
            (
                b"/tm\x1b[201~p".as_slice(),
                "Returned Catalog report",
                b"\x1b\rF".as_slice(),
                "/tmp/report.txt",
                "F",
            ),
            (
                b"/t\x1b[201~m".as_slice(),
                "Catalog report",
                b"\tT".as_slice(),
                "/tmp/report.txt",
                "T",
            ),
        ] {
            master.write_all(b"\x15\x1b[200~").unwrap();
            master.write_all(input).unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, label);
            master.write_all(confirm).unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, &format!("{path}{suffix}"));
            wait_for_fixture_record(&mut master, root.path(), mode, "selected-value", path);
        }

        for (input, label, name) in [
            (
                b"/n\x1b[201~e".as_slice(),
                "Catalog command",
                "nested/status",
            ),
            (
                b"/f\x1b[201~i".as_slice(),
                "Catalog dotted command",
                "fixture.command",
            ),
        ] {
            master.write_all(b"\x15\x1b[200~").unwrap();
            master.write_all(input).unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, label);
            master.write_all(b"\r").unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, &format!("Ran {name}"));
            wait_for_fixture_record(&mut master, root.path(), mode, "selected-value", name);
        }

        master.write_all(b"\x1b[200~/n\x1b[201~a").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Catalog review name");
        master.write_all(b"\r").unwrap();
        read_terminal_until(
            &mut master,
            Duration::from_secs(10),
            &format!("{mode} session renamed by completion"),
            |_| {
                pi_rs::Session::snapshot(&journal)
                    .is_ok_and(|session| session.name() == Some("Review Q4"))
            },
            String::new,
        );
        wait_for_fixture_record(
            &mut master,
            root.path(),
            mode,
            "selected-value",
            "name Review Q4",
        );

        master.write_all(b"\x1b[200~/ho\x1b[201~t").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Callback hotkeys");
        master.write_all(b"\r").unwrap();
        // The fullscreen viewport shows the end of the shortcuts listing.
        let visible_binding = if mode == "fullscreen" {
            "tui.select.confirm"
        } else {
            "Scroll to bottom"
        };
        wait_for_fixture_frame(&mut master, root.path(), mode, visible_binding);
        wait_for_fixture_record(&mut master, root.path(), mode, "selected-value", "/hotkeys");

        master.write_all(b"\x1b[200~/com\x1b[201~p").unwrap();
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "Catalog compact instructions",
        );
        master.write_all(b"\r").unwrap();
        // The empty session reaches the compaction handler without a model request.
        wait_for_fixture_frame(&mut master, root.path(), mode, "Nothing to compact");
        wait_for_fixture_record(
            &mut master,
            root.path(),
            mode,
            "selected-value",
            "compact Keep decisions",
        );
    }
}

fn discarded_forced_slash_lookup_keeps_callback_command_executable_in_both_modes() {
    for (mode, bare) in ["regular", "fullscreen"]
        .into_iter()
        .flat_map(|mode| [(mode, false), (mode, true)])
    {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteProvider', key='slash', provider={'trigger':'/', 'items':[
        {'value':'/hotkeys', 'label':'Catalog hotkeys'},
    ]}) is None
    for key in ('inner', 'outer'):
        assert ui('setAutocompleteCallback', key=key, extension='theme-extension', triggers=['/']) is True
    notify('Forced probe ready')
"#,
            r#"
def autocomplete(request):
    from pathlib import Path

    call = request['call']
    key = request['key']
    trace = Path(__file__).with_name('slash-lookups')
    if call['method'] == 'getSuggestions' and call['draft']['text'] in ('/hot', '/hotk'):
        if key == 'outer':
            assert not call['force']
            return {'type':'delegate', 'call':dict(call, force=True), 'state':None}
        if call['force']:
            return {'type':'next'}
        with trace.open('a') as output:
            output.write('command /hotkeys\n')
        prefix = call['draft']['text']
        if prefix == '/hotk':
            return {'type':'next'}
        return {'type':'suggestions', 'prefix':prefix, 'items':[
            {'value':'/hotkeys', 'label':'Catalog hotkeys'},
        ]}
    if key == 'outer' and call['method'] == 'afterDelegate':
        assert call['delegatedCall']['force']
        assert call['result'] == {'type':'suggestions', 'prefix':call['call']['draft']['text'], 'items':[
            {'value':'/hotkeys', 'label':'Catalog hotkeys'},
        ]}
        trace.write_text('forced /hotkeys\n')
        return {'type':'next'}
    if key == 'outer' and call['method'] == 'afterNext':
        if call['call']['draft']['text'] == '/hotk':
            row = call['result']['items'][0]
            assert row['value'] == 'hotkeys'
            row['value'] = '/' + row['value']
        return call['result']
    return None
"#,
        );
        wait_for_fixture_frame(&mut master, root.path(), mode, "Forced probe ready");
        let draft: &[u8] = if bare {
            b"\x1b[200~/hot\x1b[201~k"
        } else {
            b"\x1b[200~/ho\x1b[201~t"
        };
        master.write_all(draft).unwrap();
        // Callbacks may restore the slash that the normal catalog strips.
        wait_for_fixture_frame(&mut master, root.path(), mode, "Catalog hotkeys");
        wait_for_fixture_record(
            &mut master,
            root.path(),
            mode,
            "slash-lookups",
            "forced /hotkeys\ncommand /hotkeys\n",
        );
        master.write_all(b"\r").unwrap();
        let visible_binding = if mode == "fullscreen" {
            "tui.select.confirm"
        } else {
            "Scroll to bottom"
        };
        wait_for_fixture_frame(&mut master, root.path(), mode, visible_binding);
    }
}

fn retained_forced_slash_lookup_keeps_quit_editable_in_both_modes() {
    for (mode, variant, selected_row, select_command) in
        ["regular", "fullscreen"].into_iter().flat_map(|mode| {
            [
                (mode, "path-only", 0, false),
                (mode, "bare", 0, false),
                (mode, "bare", 1, true),
                (mode, "distinct", 0, false),
                (mode, "distinct", 1, false),
                (mode, "identical", 0, false),
                (mode, "identical", 1, false),
                (mode, "identical-reversed", 0, false),
                (mode, "identical-reversed", 1, false),
                (mode, "saved-alone", 0, false),
                (mode, "command-renamed", 0, false),
                (mode, "command-renamed", 1, false),
                (mode, "identical-extra", 1, false),
                (mode, "normal-first:identical", 0, false),
                (mode, "normal-first:identical", 1, false),
                (mode, "normal-first:identical-reversed", 0, false),
                (mode, "normal-first:identical-reversed", 1, false),
                (mode, "normal-first:command-renamed", 1, false),
                (mode, "normal-first:bare", 1, true),
                (mode, "next-after-state", 0, true),
                (mode, "command-first", 0, false),
                (mode, "command-first", 1, false),
            ]
        })
    {
        let (order, variant) = variant.split_once(':').unwrap_or(("force-first", variant));
        let root = tempfile::tempdir().unwrap();
        let (mut master, mut process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteProvider', key='slash', provider={'trigger':'/', 'items':[
        {'value':'/quit', 'label':'Catalog quit path'},
        {'value':'/help', 'label':'Catalog help command'},
    ]}) is None
    assert ui('setAutocompleteCallback', key='save-path', extension='theme-extension', triggers=['/']) is True
    notify('Retained path ready')
"#,
            &format!(
                "order = {order:?}\nvariant = {variant:?}\n{}",
                r#"
def autocomplete(request):
    call = request['call']
    if call['method'] == 'getSuggestions' and call['draft']['text'] in ('/qu', '/qui'):
        assert not call['force']
        return {'type':'delegate', 'call':dict(call, force=order == 'force-first'), 'state':None}
    if call['method'] == 'afterDelegate':
        prefix = call['call']['draft']['text']
        force = call['delegatedCall']['force']
        result = call['result']
        if force:
            assert result == {'type':'suggestions', 'prefix':prefix, 'items':[
                {'value':'/quit', 'label':'Catalog quit path'},
            ]}
        if prefix == '/qui' and variant != 'next-after-state':
            if call['state'] is None:
                return {'type':'delegate', 'call':dict(call['call'], force=not force), 'state':result}
            saved, commands = (result, call['state']) if force else (call['state'], result)
            path = saved['items'][0]
            command = commands['items'][0]
            assert command['value'] == 'quit'
            assert path['label'] == command['label'] == 'Catalog quit path'
            if variant == 'saved-alone':
                return saved
            if variant != 'bare':
                command['value'] = '/' + command['value']
                assert path['value'] == command['value'] == '/quit'
            if variant in ('distinct', 'command-first'):
                path['label'] = 'Retained quit path'
            if variant == 'command-renamed':
                command['label'] = 'Renamed command'
            if variant in ('command-first', 'identical-reversed', 'identical-extra'):
                saved['items'].insert(0, command)
            else:
                saved['items'].append(command)
            if variant == 'identical-extra':
                saved['items'].append(dict(command, label='Extra row'))
            return saved
        if force:
            return {
                'type':'delegate',
                'call':dict(call['call'], draft={'text':'/he', 'cursor':3}),
                'state':result,
            }
        assert result == {'type':'suggestions', 'prefix':'/he', 'items':[
            {'value':'help', 'label':'Catalog help command'},
        ]}
        if variant == 'next-after-state':
            return {'type':'next'}
        saved = call['state']
        saved['items'][0]['label'] = 'Retained quit path'
        return saved
    if call['method'] == 'afterNext' and variant == 'next-after-state':
        command = call['result']['items'][0]
        assert command['value'] == 'quit'
        command['value'] = '/quit'
        return call['result']
    return None
"#,
            ),
        );
        wait_for_fixture_frame(&mut master, root.path(), mode, "Retained path ready");
        let draft: &[u8] = if variant == "path-only" {
            b"\x1b[200~/q\x1b[201~u"
        } else {
            b"\x1b[200~/qu\x1b[201~i"
        };
        master.write_all(draft).unwrap();
        let label = if matches!(
            variant,
            "bare"
                | "identical"
                | "identical-reversed"
                | "saved-alone"
                | "next-after-state"
                | "command-renamed"
                | "identical-extra"
        ) {
            "Catalog quit path"
        } else {
            "Retained quit path"
        };
        wait_for_fixture_frame(&mut master, root.path(), mode, label);
        if selected_row == 1 {
            master.write_all(b"\x1b[B").unwrap();
        }
        if select_command {
            master.write_all(b"\r").unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(status) = process.0.try_wait().unwrap() {
                    assert!(
                        status.success(),
                        "{mode} {order} {variant} quit failed: {status}"
                    );
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "{mode} {order} {variant} did not execute row {selected_row}"
                );
                let _ = master.read(&mut [0; 8192]);
                std::thread::sleep(Duration::from_millis(5));
            }
        } else {
            master.write_all(b"\rX").unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, "/quitX");
        }
    }
}

fn rewritten_autocomplete_default_edit_matches_pi_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("path-fixture.txt"), "").unwrap();
        let (mut master, _process) =
            start_autocomplete_fixture(root.path(), mode, "range", "success");
        wait_for_fixture_frame(&mut master, root.path(), mode, "Range fixture ready");
        // Pi prints these results for the original draft and the forwarded /hotk prefix.
        for (before, expected) in [
            ("say #m", "shotkeysX RIGHT"),
            ("猫 café #m", "猫 cahotkeysX RIGHT"),
        ] {
            master
                .write_all(format!("\x05\x15 RIGHT\x01{before}").as_bytes())
                .unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, "Virtual slash choice");
            master.write_all(b"\tX").unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, expected);
        }

        master.write_all(b"\x05\x15 RIGHT\x01say plain").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "say plain RIGHT");
        master.write_all(b"\t").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Virtual slash choice");
        master.write_all(b"\tX").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "say hotkeysX RIGHT");
        master.write_all(b"\x05\x15 RIGHT\x01plain").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "plain RIGHT");
        master.write_all(b"\t").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Virtual slash choice");
        master.write_all(b"\tX").unwrap();
        output_until(&mut master, |text| {
            let text = completion_terminal_text(text);
            assert!(!text.contains("//hotkeys X RIGHT"));
            text.contains("/hotkeys X RIGHT")
        });
        wait_for_fixture_record(
            &mut master,
            root.path(),
            mode,
            "apply-contexts.txt",
            "say #m RIGHT\n猫 café #m RIGHT\nsay plain RIGHT\nplain RIGHT\n",
        );

        for (before, label, expected) in [
            ("@le", "Legacy attachment", "@legacyX RIGHT"),
            ("@leg", "Dynamic attachment", "@legacy X RIGHT"),
        ] {
            master
                .write_all(format!("\x05\x15 RIGHT\x01{before}").as_bytes())
                .unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, label);
            master.write_all(b"\tX").unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, expected);
        }

        master.write_all(b"\x05\x15/hotk").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "/hotkeys");
        master.write_all(b"\tX").unwrap();
        output_until(&mut master, |text| {
            let text = completion_terminal_text(text);
            assert!(!text.contains("//hotkeysX"));
            text.contains("/hotkeysX")
        });
        wait_for_fixture_record(
            &mut master,
            root.path(),
            mode,
            "native-command-item.txt",
            "hotkeys",
        );
        let path_prefix = root.path().join("path-fix").display().to_string();
        let path = format!("{path_prefix}ture.txt");
        master
            .write_all(format!("\x15{path_prefix}").as_bytes())
            .unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, &path_prefix);
        master.write_all(b"\t").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, &path);
        wait_for_fixture_record(
            &mut master,
            root.path(),
            mode,
            "native-path-item.txt",
            &path,
        );
    }
}

fn paste_completion_payload(master: &mut File, mode: &str, token: &str) {
    let mut input = b" RIGHT\x01\x1b[200~".to_vec();
    input.extend([b'A'; 1010]);
    input.extend(b"\x1b[201~");
    input.extend(token.as_bytes());
    let mut pending = input.as_slice();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !pending.is_empty() {
        match master.write(pending) {
            Ok(count) if count > 0 => pending = &pending[count..],
            Err(error)
                if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted)
                    && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            result => panic!("could not send bracketed paste in {mode}: {result:?}"),
        }
    }
}

fn autocomplete_and_dynamic_widget_preserve_collapsed_paste_during_resize_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteCallback', key='alias', extension='theme-extension') is True
    assert ui('setWidgetRenderer', widgetKey='paste', enabled=True, widgetPlacement='belowEditor') is None
    notify('Paste fixture ready')
"#,
            r#"
def autocomplete(request):
    call = request['call']
    method = call['method']
    if method == 'getSuggestions':
        draft = call['draft']
        before = draft['text'].encode()[:draft['cursor']].decode()
        if before.endswith('#m'):
            assert before == 'A'*1010 + '#m'
            return {'type':'delegate', 'call':{
                'method':'getSuggestions','draft':{'text':'/hotk','cursor':5},'force':False,
            }}
        if before.endswith(' #w'):
            from pathlib import Path
            Path('paste-draft.txt').write_text(draft['text'])
            assert before == 'A'*1010 + 'hotkeysX #w'
            return {'type':'suggestions','prefix':'#w',
                    'items':[{'value':'#w','label':'Expanded paste verified'}]}
    if method == 'afterDelegate':
        result = call['result']
        assert result['items'][0]['value'] == 'hotkeys'
        result['items'][0]['label'] = 'Paste rewrite choice'
        return result
    return None
"#,
        );
        output_until(&mut master, |text| {
            text.contains("Paste fixture ready") && text.contains("Widget paste 110 dark")
        });
        paste_completion_payload(&mut master, mode, "#m");
        output_until(&mut master, |text| text.contains("Paste rewrite choice"));
        resize_widget_terminal(&master, &process, 32, 84);
        output_until(&mut master, |text| text.contains("Widget paste 84 dark"));
        master.write_all(b"\tX").unwrap();
        output_until(&mut master, |text| {
            completion_terminal_text(text).contains("[paste #1 1010 chars]hotkeysX RIGHT")
        });
        resize_widget_terminal(&master, &process, 32, 96);
        output_until(&mut master, |text| text.contains("Widget paste 96 dark"));
        master.write_all(b" #w").unwrap();
        output_until(&mut master, |text| text.contains("Expanded paste verified"));
        assert_eq!(
            std::fs::read_to_string(root.path().join("paste-draft.txt")).unwrap(),
            format!("{}hotkeysX #w RIGHT", "A".repeat(1010)),
            "{mode}",
        );
    }
}

fn delegated_extension_at_completion_preserves_paste_inside_its_prefix_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    for key in ('inner', 'wrapper'):
        assert ui('setAutocompleteCallback', key=key, extension='theme-extension') is True
    notify('Extension at-paste ready')
"#,
            r#"
def autocomplete(request):
    from pathlib import Path
    key = request['key']
    call = request['call']
    method = call['method']
    prefix = '@' + 'x'*1002 + 'q'
    value = prefix[:-1] + 'done'
    full_edit = {'type':'edit','start':0,'end':len(prefix),'text':value,'cursor':len(value)}
    if method == 'getSuggestions':
        if key == 'wrapper':
            return {'type':'next'}
        if call['draft']['text'] == prefix:
            return {'type':'suggestions','prefix':prefix,
                    'items':[{'value':value,'label':'Extension choice'}]}
        return {'type':'empty'}
    if method == 'afterNext':
        return call['result']
    if method == 'applyCompletion':
        assert call['draft'] == {'text':prefix,'cursor':len(prefix)}
        assert call['prefix'] == prefix and call['item']['value'] == value
        if key == 'wrapper':
            call['item']['label'] = 'Decorated choice'
            return {'type':'delegate','call':call,'state':None}
        assert call['item']['label'] == 'Decorated choice'
        return full_edit
    if method == 'afterDelegate':
        assert call['result'] == full_edit
        Path('extension-at-paste.txt').write_text('passed through')
        return None
"#,
        );
        wait_for_fixture_frame(&mut master, root.path(), mode, "Extension at-paste ready");
        write!(master, "@\x1b[200~{}\x1b[201~xq", "x".repeat(1001)).unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "@[paste #1 1001 chars]xq");
        master.write_all(b"\t").unwrap();
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "@[paste #1 1001 chars]xdone",
        );
        assert_eq!(
            std::fs::read_to_string(root.path().join("extension-at-paste.txt")).unwrap(),
            "passed through"
        );
    }
}

fn autocomplete_delegated_apply_remaps_paste_while_dynamic_widget_resizes_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        for (token, added) in [("#m", ""), ("#s", "猫 ")] {
            let root = tempfile::tempdir().unwrap();
            let (mut master, process) = start_ui_extension(
                root.path(),
                &["--tui-mode", mode],
                r#"
if event['type'] == 'session_start':
    for key in ('inner', 'alias'):
        assert ui('setAutocompleteCallback', key=key, extension='theme-extension') is True
    assert ui('setWidgetRenderer', widgetKey='delegated', enabled=True, widgetPlacement='belowEditor') is None
    notify('Delegated paste ready')
"#,
                r#"
def autocomplete(request):
    from pathlib import Path
    key = request['key']
    call = request['call']
    method = call['method']
    if method == 'getSuggestions' and key == 'alias':
        draft = call['draft']
        before = draft['text'].encode()[:draft['cursor']].decode()
        if before.endswith(('#m', '#s')):
            assert before[:-2] == 'A'*1010
            return {'type':'delegate','call':{
                'method':'getSuggestions','draft':{'text':'/hotk','cursor':5},'force':False,
            }}
        if before.endswith(' #w'):
            Path('delegated-draft.txt').write_text(draft['text'], encoding='utf-8')
            return {'type':'suggestions','prefix':'#w',
                    'items':[{'value':'#w','label':'Delegated source verified'}]}
    if method == 'applyCompletion':
        draft = call['draft']
        if key == 'alias':
            shifted = draft['text'].endswith('#s RIGHT')
            added = '猫 ' if shifted else ''
            left = added + 'A'*1010 + '#n'
        elif draft['text'].startswith('猫 '):
            left = '猫 ' + 'A'*1010 + '#o'
        else:
            return None
        return {'type':'delegate','call':dict(call, draft={
            'text':left+' RIGHT','cursor':len(left.encode()),
        })}
    if method == 'afterDelegate':
        result = call['result']
        if call['call']['method'] == 'getSuggestions':
            result['items'][0]['label'] = 'Delegated paste choice'
            return result
        draft = call['delegatedCall']['draft']
        start = draft['cursor'] - 2
        assert result == {'type':'edit','start':start,'end':draft['cursor'],
                          'text':'hotkeys','cursor':start+7}, result
        Path(key + '-delegated.txt').write_text(str(result['start']))
    return None
"#,
            );
            output_until(&mut master, |text| {
                text.contains("Delegated paste ready") && text.contains("Widget delegated 110 dark")
            });
            paste_completion_payload(&mut master, mode, token);
            output_until(&mut master, |text| text.contains("Delegated paste choice"));
            resize_widget_terminal(&master, &process, 32, 84);
            output_until(&mut master, |text| {
                text.contains("Widget delegated 84 dark")
            });
            master.write_all(b"\tX #w").unwrap();
            output_until(&mut master, |text| {
                text.contains("Delegated source verified")
            });
            assert_eq!(
                std::fs::read_to_string(root.path().join("delegated-draft.txt")).unwrap(),
                format!("{added}{}hotkeysX #w RIGHT", "A".repeat(1010)),
                "{mode}, {token}",
            );
            let start = (added.len() + 1010).to_string();
            assert_eq!(
                std::fs::read_to_string(root.path().join("alias-delegated.txt")).unwrap(),
                start
            );
            if !added.is_empty() {
                assert_eq!(
                    std::fs::read_to_string(root.path().join("inner-delegated.txt")).unwrap(),
                    start
                );
            }
            master.write_all(b"\x1b").unwrap();
            output_until(&mut master, |text| {
                completion_terminal_text(text).contains("[paste #1 1010 chars]hotkeysX #w RIGHT")
            });
        }
    }
}

fn enter_applies_a_virtual_non_slash_prefix_without_submitting_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, mut process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteCallback', key='alias', extension='theme-extension') is True
    notify('Enter fixture ready')
"#,
            r#"
def autocomplete(request):
    call = request['call']
    if call['method'] == 'getSuggestions' and call['draft']['text'] == '/hotk':
        return {'type':'suggestions','prefix':'#alias',
                'items':[{'value':'/quit','label':'Virtual quit choice'}]}
    return None
"#,
        );
        output_until(&mut master, |text| text.contains("Enter fixture ready"));
        master.write_all(b"/hotk").unwrap();
        output_until(&mut master, |text| text.contains("Virtual quit choice"));
        master.write_all(b"\rX").unwrap();
        output_until(&mut master, |text| {
            completion_terminal_text(text).contains("/hot/quitX")
        });
        assert!(process.0.try_wait().unwrap().is_none(), "{mode}");
    }
}

fn theme_requests_finish_during_selection_callbacks() {
    let root = tempfile::tempdir().unwrap();
    let (mut master, _process) = start_theme_extension(
        root.path(),
        &[],
        r#"
if event['type'] == 'session_start':
    notify('Theme selection fixture ready')
elif event['type'] == 'thinking_level_select' and event['level'] == 'low':
    assert active() == 'dark'
    assert ui('getTheme', name='system')['name'] == 'system'
    assert ui('setTheme', theme='light') == {'success':True}
    assert active() == 'light'
    notify('Selection callback finished with light theme')
elif event['type'] == 'model_select':
    assert active() == 'light'
    assert ui('setTheme', theme='dark') == {'success':True}
    assert active() == 'dark'
    notify('Model callback finished with dark theme')
"#,
    );
    output_until(&mut master, |text| {
        text.contains("Theme selection fixture ready")
    });
    master.write_all(b"/thinking low\r").unwrap();
    output_until_with_timeout(&mut master, Duration::from_secs(5), |text| {
        assert!(!text.contains("timed out"), "{text}");
        text.contains("Selection callback finished with light theme")
    });
    let settings: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.path().join("home/settings.json")).unwrap())
            .unwrap();
    assert_eq!(settings["theme"], "light");
    submit_model_query(&mut master, "ollama/alternate");
    output_until_with_timeout(&mut master, Duration::from_secs(5), |text| {
        assert!(!text.contains("timed out"), "{text}");
        text.contains("Model callback finished with dark theme")
    });
}

fn mounted_header_and_footer_redraw_after_extension_theme_selection_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process) = start_theme_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert active() == 'dark'
    assert ui('setHeaderRenderer', enabled=True) is None
    assert ui('setFooterRenderer', enabled=True) is None
elif event['type'] == 'thinking_level_select' and event['level'] == 'low':
    assert ui('setTheme', theme='light') == {'success':True}
    assert active() == 'light'
"#,
        );
        output_until(&mut master, |text| {
            text.contains("Mounted header 110 dark") && text.contains("Mounted footer 110 dark")
        });
        master.write_all(b"/thinking low\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Mounted header 110 light") && text.contains("Mounted footer 110 light")
        });
    }
}

fn builtin_thinking_completion_opens_the_selector_in_both_terminal_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, _process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    notify('Thinking completion ready')
"#,
            "",
        );
        output_until(&mut master, |text| {
            text.contains("Thinking completion ready")
        });
        master.write_all(b"/ThK").unwrap();
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "<level> — Select a thinking level",
        );
        master.write_all(b"\r").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Thinking level");
    }
}

fn submitted_multi_component_extension_commands_reach_the_worker_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let journal = root.path().join("session.jsonl");
        let (mut master, _process) = start_ui_extension_script(
            root.path(),
            &[
                "--tui-mode",
                mode,
                "--session",
                journal.to_str().unwrap(),
                "--endpoint",
                "http://127.0.0.1:9",
            ],
            r#"#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
if request["type"] == "describe":
    result = {"id":"nested-command","dependencies":[],"commands":["ops/status","status"],"tools":[],
              "command_effects":True}
elif request["type"] == "command_effects":
    result = {"actions":[{"type":"message","message":{
        "customType":"nested-command",
        "content":"Extension received " + request["name"] + " " + request["arguments"],"display":True
    }}]}
else:
    result = None
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
        );
        wait_for_fixture_frame(&mut master, root.path(), mode, "Enter to send");
        for (prefix, command, argument, suffix) in [
            ("", "ops/status", "plain", ""),
            ("  \u{feff}\u{a0}", "ops/status", "normalized", "  "),
            ("\u{feff}", "status", "single", "  "),
        ] {
            write!(
                master,
                "\x1b[200~{prefix}/{command} {argument}{suffix}\x1b[201~\r"
            )
            .unwrap();
            wait_for_fixture_frame(
                &mut master,
                root.path(),
                mode,
                &format!("Extension received {command} {argument}"),
            );
        }

        master
            .write_all(b"\x1b[200~/ops/stauts check\x1b[201~\r")
            .unwrap();
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "Unknown command. Use /help.",
        );
        assert!(
            pi_rs::Session::snapshot(&journal)
                .unwrap()
                .records()
                .iter()
                .all(|record| !matches!(&record.event, pi_rs::Event::User { .. })),
            "{mode} must not submit a misspelled command as a prompt"
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ImageModelSwitch {
    None,
    BeforeAgentStart,
    FollowUp,
    Interactive,
    InteractiveDefault,
}

fn extension_user_input_renders_and_preserves_active_drafts_in_both_modes() {
    check_terminal_extension_images(ImageModelSwitch::None);
}

fn extension_initial_images_use_the_model_selected_during_preflight_in_both_modes() {
    check_terminal_extension_images(ImageModelSwitch::BeforeAgentStart);
}

fn extension_followup_resizes_for_the_live_model_in_both_modes() {
    check_terminal_extension_images(ImageModelSwitch::FollowUp);
}

fn interactive_steer_rechecks_image_limits_at_live_model_delivery_in_both_modes() {
    check_terminal_extension_images(ImageModelSwitch::Interactive);
    check_terminal_extension_images(ImageModelSwitch::InteractiveDefault);
}

fn check_terminal_extension_images(model_switch: ImageModelSwitch) {
    use base64::Engine;

    let switch_initial = model_switch == ImageModelSwitch::BeforeAgentStart;
    let switch_model = model_switch != ImageModelSwitch::None;
    let default_limits = model_switch == ImageModelSwitch::InteractiveDefault;
    let (source_width, delivery_model, delivery_width) = if default_limits {
        (2400, "default-size", 2000)
    } else {
        (40, "wide", 24)
    };

    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let journal = root.path().join("session.jsonl");
        let home = root.path().join("home");
        std::fs::create_dir(&home).unwrap();
        // Leave room for the default auto-compaction reserve before image delivery.
        std::fs::write(
            home.join("models.json"),
            br#"{"providers":{"ollama":{"models":[
                {"id":"fixture","input":["text","image"],"contextWindow":128000,"inputLimits":{"images":{"resize":{"maxWidth":16}}}},
                {"id":"wide","input":["text","image"],"contextWindow":128000,"inputLimits":{"images":{"resize":{"maxWidth":24}}}},
                {"id":"default-size","input":["text","image"],"contextWindow":128000}
            ]}}}"#,
        )
        .unwrap();
        image::RgbImage::new(source_width, if default_limits { 300 } else { 20 })
            .save(root.path().join("fixture.png"))
            .unwrap();
        let extension = write_ui_extension_script(
            root.path(),
            r#"#!/usr/bin/env python3
import base64, json, os, sys, time
from pathlib import Path
r = json.load(sys.stdin)
root = Path(__file__).parent
if r["type"] == "describe":
    result = {"id":"terminal-input","dependencies":[],"tools":[],"commands":["ops/show","ops/followup"],
              "command_effects":True,"input_hook":True,"active_input_commands":["ops/followup"],
              "before_agent_start_hook":os.environ["PI_RS_TEST_SWITCH_BEFORE_AGENT_START"] == "1"}
elif r["type"] == "command_effects":
    message = {"content":r["arguments"]}
    if r["name"] == "ops/followup":
        message["deliverAs"] = "followUp"
    result = {"actions":[{"type":"send_user_message","message":message}]}
elif r["type"] == "input":
    event = r["event"]
    result = {"action":"continue"}
    if event["source"] == "extension" or event["text"] == "keep  two spaces":
        text = "Caption after input hook" if event["text"] == "raw-caption" else event["text"]
        result = {"action":"transform","text":text,
                  "images":[{"mimeType":"image/png","data":base64.b64encode(
                      (root / "fixture.png").read_bytes()).decode()}]}
        if os.environ["PI_RS_TEST_BROKEN_EXTENSION_IMAGE"] == "1":
            result["images"].append({"mimeType":"image/png","data":"iVBORw0KGgo="})
elif r["type"] == "before_agent_start":
    event = r["event"]
    assert event["prompt"] == "Caption after input hook", event
    image, = event["images"]
    assert base64.b64decode(image["data"]) == (root / "fixture.png").read_bytes()
    (root / "before-agent-start").write_text("ready")
    while not (root / "release-before-agent-start").exists():
        time.sleep(0.01)
    result = {}
elif r["type"] in ("context", "before_request"):
    result = r["request"]
else:
    result = None
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
        );

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        listener.set_nonblocking(true).unwrap();
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let (requests, received) = std::sync::mpsc::channel::<serde_json::Value>();
        let server = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(20);
            let mut first = true;
            loop {
                let (mut socket, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        if matches!(
                            gate.try_recv(),
                            Err(std::sync::mpsc::TryRecvError::Disconnected)
                        ) {
                            return;
                        }
                        assert!(Instant::now() < deadline, "model request did not arrive");
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => panic!("model fixture accept failed: {error}"),
                };
                prepare_gate(&socket);
                let mut reader = BufReader::new(&socket);
                let mut method = String::new();
                reader.read_line(&mut method).unwrap();
                let mut size = 0;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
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
                let mut body = vec![0; size];
                reader.read_exact(&mut body).unwrap();
                requests
                    .send(serde_json::from_slice(&body).unwrap())
                    .unwrap();
                socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Extension input stream marker\"}}]}\n\n").unwrap();
                if first && gate.recv_timeout(Duration::from_secs(20)).is_err() {
                    return;
                }
                socket.write_all(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n").unwrap();
                if !first {
                    return;
                }
                first = false;
            }
        });
        let mut command = terminal_fixture_command(root.path(), "success");
        command
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .env(
                "PI_RS_TEST_SWITCH_BEFORE_AGENT_START",
                if switch_initial { "1" } else { "0" },
            )
            .env(
                "PI_RS_TEST_BROKEN_EXTENSION_IMAGE",
                if switch_model { "0" } else { "1" },
            )
            .args(["--offline", "--no-trust", "--no-mcp", "--model", "fixture"])
            .args(["--tui-mode", mode, "--endpoint", &endpoint])
            .arg("--session")
            .arg(&journal)
            .arg("--extension")
            .arg(extension);
        let (mut master, slave, mut process) = spawn_child_pty(&mut command);
        send_primary_device_attributes(&mut master, &slave, || {
            assert!(process.0.try_wait().unwrap().is_none());
        });

        wait_for_fixture_frame(&mut master, root.path(), mode, "Enter to send");
        master
            .write_all(b"\x1b[200~ /ops/show raw-caption \x1b[201~\r")
            .unwrap();
        if switch_initial {
            wait_for_fixture_record(
                &mut master,
                root.path(),
                mode,
                "before-agent-start",
                "ready",
            );
            let snapshot = pi_rs::Session::snapshot(&journal).unwrap();
            assert!(
                snapshot.records().iter().all(|record| {
                    !matches!(&record.event, pi_rs::Event::UserWithImages { .. })
                })
            );
            assert!(received.try_recv().is_err());
            submit_model_query(&mut master, "ollama/wide");
            wait_for_fixture_frame(&mut master, root.path(), mode, "Model: wide");
            std::fs::write(root.path().join("release-before-agent-start"), b"").unwrap();
        }
        read_terminal_until(
            &mut master,
            Duration::from_secs(10),
            "committed extension caption and model response",
            |text| {
                let text = completion_terminal_text(text);
                text.contains("Caption after input hook")
                    && (switch_model || text.contains("[Image omitted:"))
                    && text.contains("Extension input stream marker")
            },
            String::new,
        );
        let snapshot = pi_rs::Session::snapshot(&journal).unwrap();
        let users: Vec<_> = snapshot
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                pi_rs::Event::User { content, .. } => Some((content.as_str(), &[][..])),
                pi_rs::Event::UserWithImages {
                    content, images, ..
                } => Some((content.as_str(), images.as_slice())),
                _ => None,
            })
            .collect();
        let [(caption, images)] = users.as_slice() else {
            panic!("expected exactly one user message");
        };
        let [image] = *images else {
            panic!("expected exactly one user message with one image");
        };
        if switch_model {
            assert_eq!(*caption, "Caption after input hook");
        } else {
            assert!(caption.starts_with("Caption after input hook\n\n[Image omitted: "));
            assert!(caption.contains("cannot prepare model image"));
        }
        let image_width = |data: &str| {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(data)
                .unwrap();
            image::load_from_memory(&bytes).unwrap().width()
        };
        let assert_request_image = |request: &serde_json::Value, model: &str, text: &str, width| {
            assert_eq!(request["model"], model);
            let messages = request["messages"].as_array().unwrap();
            let user = messages
                .iter()
                .rfind(|message| message["role"] == "user")
                .unwrap();
            let parts = user["content"].as_array().unwrap();
            let [caption, image] = parts.as_slice() else {
                panic!("expected text and one image: {parts:?}");
            };
            assert_eq!(caption["text"], text);
            let url = image["image_url"]["url"].as_str().unwrap();
            assert_eq!(image_width(url.split_once(";base64,").unwrap().1), width);
        };
        let (first_model, first_width) = if switch_initial {
            ("wide", 24)
        } else {
            ("fixture", 16)
        };
        assert_eq!(image_width(&image.data), first_width);
        let first = received.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_request_image(&first, first_model, caption, first_width);

        if !switch_model {
            // Only ops/followup opts into active execution. A padded
            // ops/show must not enter the queue via either submission key.
            master
                .write_all(b"\x1b[200~ /ops/show test \x1b[201~\r")
                .unwrap();
            write!(
                master,
                "\x1b[200~\u{feff}\u{a0}/ops/show\u{feff}\x1b[201~\x1b\r"
            )
            .unwrap();
        }

        let path = "  /tmp/a  b.txt  ";
        let prose = "  indented  text  ";
        // An input hook can attach a full-size image after the terminal's
        // admission check. This follows the ordinary steering path.
        let interactive = model_switch == ImageModelSwitch::Interactive || default_limits;
        let first_draft = if interactive {
            "keep  two spaces"
        } else {
            " \u{feff}/ops/followup keep  two spaces  "
        };
        let drafts = [first_draft, path, prose];
        let count = if switch_model { 1 } else { drafts.len() };
        for draft in &drafts[..count] {
            write!(master, "\x1b[200~{draft}\x1b[201~\r").unwrap();
        }
        read_terminal_until(
            &mut master,
            Duration::from_secs(10),
            "active extension command and literal drafts queued",
            |_| {
                let Ok(session) = pi_rs::Session::snapshot(&journal) else {
                    return false;
                };
                let messages = session.queued_inputs();
                let expected = [
                    (
                        if interactive {
                            pi_rs::InputKind::Steer
                        } else {
                            pi_rs::InputKind::FollowUp
                        },
                        "keep  two spaces",
                    ),
                    (pi_rs::InputKind::Steer, path),
                    (pi_rs::InputKind::Steer, prose),
                ];
                if !messages
                    .iter()
                    .map(|message| (message.input.kind, message.input.content.as_str()))
                    .eq(expected[..count].iter().copied())
                {
                    return false;
                }
                assert_eq!(messages[0].images.len(), if switch_model { 1 } else { 2 });
                assert_eq!(image_width(&messages[0].images[0].data), source_width);
                assert!(
                    messages[1..]
                        .iter()
                        .all(|message| message.images.is_empty())
                );
                true
            },
            || "stream is held open by the model fixture".into(),
        );
        if model_switch == ImageModelSwitch::FollowUp || interactive {
            submit_model_query(&mut master, &format!("ollama/{delivery_model}"));
            wait_for_fixture_frame(
                &mut master,
                root.path(),
                mode,
                &format!("Model: {delivery_model}"),
            );
        }
        if switch_model {
            release.send(()).unwrap();

            let second = received.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_request_image(&second, delivery_model, "keep  two spaces", delivery_width);
            let initial_user = second["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|message| message["role"] == "user")
                .unwrap();
            let url = initial_user["content"][1]["image_url"]["url"]
                .as_str()
                .unwrap();
            assert_eq!(url.split_once(";base64,").unwrap().1, image.data);
            let session = pi_rs::Session::snapshot(&journal).unwrap();
            let delivered = session
                .records()
                .iter()
                .find_map(|record| match &record.event {
                    pi_rs::Event::UserWithImages {
                        content, images, ..
                    } if content == "keep  two spaces" => Some(images),
                    _ => None,
                })
                .unwrap();
            assert_eq!(delivered.len(), 1);
            assert_eq!(image_width(&delivered[0].data), delivery_width);
            assert!(session.queued_inputs().is_empty());
        }
        drop(release);
        server.join().unwrap();
        drop(process);
    }
}

fn review_keeps_child_prompt_out_of_parent_transcript_in_both_modes() {
    const PARENT_INPUT: &str = "Ordinary input after hook";
    const PARENT_ANSWER: &str = "Ordinary model answer";
    const REVIEW_ANSWER: &str = "Independent model answer";
    const SNAPSHOT_HEADER: &str = "Parent conversation as data:";

    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let journal = root.path().join("session.jsonl");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let server = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(30);
            for (review, answer) in [(false, PARENT_ANSWER), (true, REVIEW_ANSWER)] {
                loop {
                    let (mut socket, _) = match listener.accept() {
                        Ok(connection) => connection,
                        Err(error)
                            if error.kind() == ErrorKind::WouldBlock
                                && Instant::now() < deadline =>
                        {
                            std::thread::sleep(Duration::from_millis(5));
                            continue;
                        }
                        Err(error) => panic!("waiting for {mode} model request: {error}"),
                    };
                    prepare_gate(&socket);
                    let mut reader = BufReader::new(&mut socket);
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if !line.starts_with("POST /v1/chat/completions ") {
                        socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                        continue;
                    }
                    let mut length = None;
                    loop {
                        line.clear();
                        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                        if line == "\r\n" {
                            break;
                        }
                        if let Some((name, value)) = line.split_once(':')
                            && name.eq_ignore_ascii_case("content-length")
                        {
                            length = Some(value.trim().parse().unwrap());
                        }
                    }
                    let mut body = vec![0; length.unwrap()];
                    reader.read_exact(&mut body).unwrap();
                    let body = String::from_utf8(body).unwrap();
                    assert!(body.contains(PARENT_INPUT), "{mode}: {body}");
                    assert_eq!(body.contains(SNAPSHOT_HEADER), review, "{mode}: {body}");
                    if review {
                        assert!(body.contains("Check this change"), "{mode}: {body}");
                        assert!(body.contains(PARENT_ANSWER), "{mode}: {body}");
                    }

                    let chunk = serde_json::json!({
                        "choices":[{"index":0,"delta":{"content":answer},"finish_reason":null}]
                    });
                    write!(
                        socket,
                        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {chunk}\n\n",
                    )
                    .unwrap();
                    socket.write_all(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n").unwrap();
                    break;
                }
            }
        });

        let (mut master, _process) = start_ui_extension_script(
            root.path(),
            &[
                "--tui-mode",
                mode,
                "--provider",
                "ollama",
                "--endpoint",
                &endpoint,
                "--no-tools",
                "--session",
                journal.to_str().unwrap(),
            ],
            r#"#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
if request["type"] == "describe":
    result = {"id":"review-input-fixture","dependencies":[],"commands":[],"tools":[],"input_hook":True}
elif request["type"] == "input":
    if request["event"]["text"] == "ordinary input draft":
        result = {"action":"transform","text":"Ordinary input after hook"}
    else:
        result = {"action":"continue"}
elif request["type"] in ("context", "before_request"):
    result = request["request"]
else:
    result = None
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
        );

        wait_for_fixture_frame(&mut master, root.path(), mode, "Enter to send");
        master
            .write_all(b"\x1b[200~ordinary input draft\x1b[201~\r")
            .unwrap();
        let mut output = Vec::new();
        let mut input_visible = false;
        let mut parent_answer_visible = false;
        wait_for_synchronized_frame(
            &mut master,
            &mut output,
            "completed parent turn with the transformed user input",
            |frame| {
                let frame = completion_terminal_text(frame);
                input_visible |= frame.contains(PARENT_INPUT);
                parent_answer_visible |= frame.contains(PARENT_ANSWER);
                input_visible && parent_answer_visible && !frame.contains("Escで取消")
            },
        );

        master
            .write_all(b"\x1b[200~/review Check this change\x1b[201~\r")
            .unwrap();
        wait_for_synchronized_frame(&mut master, &mut output, "review answer", |frame| {
            let frame = completion_terminal_text(frame);
            assert!(
                !frame.contains("Review task:") && !frame.contains(SNAPSHOT_HEADER),
                "{mode} displayed the child review prompt: {frame}",
            );
            frame.contains(REVIEW_ANSWER)
        });
        server.join().unwrap();
    }
}

fn padded_slash_prompt_submission_in_both_terminal_modes() {
    const SKILL: &str = "/skill:fixture  keep  two spaces";
    const TEMPLATE: &str = r#"/fixture-template "two words" '' tail"#;

    for mode in ["regular", "fullscreen"] {
        for (draft, normalized) in [
            (" /etc ", None),
            ("\u{feff}/etc  ", None),
            ("  /tmp/report.md  ", None),
            ("\u{feff}\u{a0}/tmp/report.md  ", None),
            (" /skill:missing  ", None),
            ("/skill:missing  ", None),
            ("\u{feff}/skill:missing  two words  ", None),
            ("\u{a0}/skill:fixture  keep  two spaces  ", Some(SKILL)),
            (
                r#" /fixture-template "two words" '' tail  "#,
                Some(TEMPLATE),
            ),
        ] {
            let hook_input = normalized.unwrap_or(draft);
            let root = tempfile::tempdir().unwrap();
            let journal = root.path().join("session.jsonl");
            let skill = root.path().join("fixture.md");
            let template = root.path().join("fixture-template.md");
            std::fs::write(
                &skill,
                "---\nname: fixture\ndescription: Fixture skill\n---\nskill body\n",
            )
            .unwrap();
            std::fs::write(&template, "$1|$2|$3").unwrap();
            let expected = match hook_input {
                SKILL => format!(
                    "<skill name=\"fixture\" location=\"{}\">\nReferences are relative to {}.\n\nskill body\n</skill>\n\nkeep  two spaces",
                    skill.display(),
                    root.path().display(),
                ),
                TEMPLATE => "two words||tail".into(),
                _ => draft.to_owned(),
            };
            let (mut master, _process) = start_ui_extension_script(
                root.path(),
                &[
                    "--tui-mode",
                    mode,
                    "--session",
                    journal.to_str().unwrap(),
                    "--endpoint",
                    "http://127.0.0.1:9",
                    "--skill",
                    skill.to_str().unwrap(),
                    "--prompt-template",
                    template.to_str().unwrap(),
                ],
                r#"#!/usr/bin/env python3
import json, sys
from pathlib import Path
request = json.load(sys.stdin)
if request["type"] == "describe":
    result = {"id":"input-recorder","dependencies":[],"commands":[],"tools":[],"input_hook":True}
elif request["type"] == "input":
    Path(__file__).with_name("input.txt").write_text(request["event"]["text"], encoding="utf-8")
    result = {"action":"continue"}
else:
    result = None
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
            );
            wait_for_fixture_frame(&mut master, root.path(), mode, "Enter to send");
            write!(master, "\x1b[200~{draft}\x1b[201~\r").unwrap();
            read_terminal_until(
                &mut master,
                Duration::from_secs(10),
                &format!("{mode} committed padded slash prompt {draft:?}"),
                |_| {
                    pi_rs::Session::snapshot(&journal).is_ok_and(|session| {
                        let prompts: Vec<_> = session
                            .records()
                            .iter()
                            .filter_map(|record| match &record.event {
                                pi_rs::Event::User { content, .. } => Some(content.as_str()),
                                _ => None,
                            })
                            .collect();
                        prompts == [expected.as_str()]
                    })
                },
                String::new,
            );
            assert_eq!(
                std::fs::read_to_string(root.path().join("input.txt")).unwrap(),
                hook_input,
                "{mode} input hook for {draft:?}",
            );
        }
    }
}

fn bom_prefixed_slash_completion_submits_in_both_terminal_modes() {
    for mode in ["regular", "fullscreen"] {
        for wrapped in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let absolute_prefix = root.path().join("absolute-");
            let first_file = root.path().join("absolute-a.txt");
            std::fs::write(&first_file, "").unwrap();
            std::fs::write(root.path().join("absolute-b.txt"), "").unwrap();
            let handler = if wrapped {
                r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteCallback', key='bom', extension='theme-extension') is True
    notify('BOM completion ready')
"#
            } else {
                r#"
if event['type'] == 'session_start':
    notify('BOM completion ready')
"#
            };
            let (mut master, _process) = start_ui_extension(
                root.path(),
                &["--tui-mode", mode],
                handler,
                r#"
def autocomplete(request):
    from pathlib import Path
    call = request['call']
    if call['method'] == 'applyCompletion' and call['prefix'] == '/mo':
        text = '\ufeff/mo'
        assert call['draft'] == {'text':text, 'cursor':len(text.encode('utf-8'))}
        assert call['item']['value'] == 'model'
        Path(__file__).with_name('bom-apply.txt').write_text('model')
    if call['method'] == 'afterNext':
        return call['result']
    return {'type':'next'}
"#,
            );
            wait_for_fixture_frame(&mut master, root.path(), mode, "BOM completion ready");
            master
                .write_all("\x1b[200~\u{feff}\x1b[201~/mo".as_bytes())
                .unwrap();
            wait_for_fixture_frame(
                &mut master,
                root.path(),
                mode,
                "<provider/model> — Select a model",
            );
            master.write_all(b"\r").unwrap();
            wait_for_fixture_frame(&mut master, root.path(), mode, "Select model");
            if wrapped {
                wait_for_fixture_record(&mut master, root.path(), mode, "bom-apply.txt", "model");
            }

            master.write_all(b"\x1b").unwrap();
            // The editor draws its own cursor with the hardware cursor hidden.
            // Wait for a complete editor frame after dismissing the picker.
            wait_for_widget_frame(&mut master, |frame| {
                !frame.contains("Select model")
                    && completion_terminal_text(frame).contains("0 tokens")
            });

            master
                .write_all(format!("\x1b[200~{}\x1b[201~\t", absolute_prefix.display()).as_bytes())
                .unwrap();
            output_until(&mut master, |text| {
                text.contains("absolute-a.txt") && text.contains("absolute-b.txt")
            });
            master.write_all(b"\rX").unwrap();
            wait_for_fixture_frame(
                &mut master,
                root.path(),
                mode,
                &format!("{}X", first_file.display()),
            );
        }
    }
}

fn quoted_attachment_directory_completion_continues_in_both_terminal_modes() {
    for mode in ["regular", "fullscreen"] {
        for wrapped in [false, true] {
            let root = tempfile::tempdir().unwrap();
            std::fs::create_dir(root.path().join("reports")).unwrap();
            std::fs::write(root.path().join("reports/annual note.txt"), "").unwrap();
            let handler = if wrapped {
                r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteCallback', key='paths', extension='theme-extension') is True
    notify('Quoted completion ready')
"#
            } else {
                r#"
if event['type'] == 'session_start':
    notify('Quoted completion ready')
"#
            };
            let (mut master, _process) = start_ui_extension(
                root.path(),
                &["--tui-mode", mode],
                handler,
                r#"
def autocomplete(request):
    call = request['call']
    if call['method'] == 'afterNext':
        result = call['result']
        if call['call']['method'] == 'getSuggestions' and result and result.get('prefix') == '@"rep':
            for item in result['items']:
                if item['value'] == '@"reports/"':
                    item['label'] = 'Decorated directory'
        return result
    if call['method'] == 'applyCompletion' and call['item'].get('label') == 'Decorated directory':
        call['item']['description'] = 'Forwarded description'
        return {'type':'delegate', 'call':call, 'state':None}
    if call['method'] == 'afterDelegate':
        from pathlib import Path
        Path('directory-apply.txt').write_text('forwarded')
        return call['result']
    return {'type':'next'}
"#,
            );
            output_until(&mut master, |text| text.contains("Quoted completion ready"));
            master.write_all(b"see @\"re\" END").unwrap();
            for _ in 0..5 {
                master.write_all(b"\x1b[D").unwrap();
            }
            master.write_all(b"p").unwrap();
            let label = if wrapped {
                "Decorated directory"
            } else {
                "reports/"
            };
            wait_for_fixture_frame(&mut master, root.path(), mode, label);
            master.write_all(b"\tan").unwrap();
            output_until(&mut master, |text| {
                let text = completion_terminal_text(text);
                text.contains(r#"see "reports/an" END"#) && text.contains("annual note.txt")
            });
            if wrapped {
                wait_for_fixture_record(
                    &mut master,
                    root.path(),
                    mode,
                    "directory-apply.txt",
                    "forwarded",
                );
            }
            master.write_all(b"\tX").unwrap();
            let expected = r#"see "reports/annual note.txt" X END"#;
            output_until(&mut master, |text| {
                completion_terminal_text(text).contains(expected)
            });
        }
    }
}

fn quoted_file_completion_keeps_native_edits_through_presentation_delegation_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        for name in ["report.txt", "@report.txt"] {
            std::fs::write(root.path().join(name), "").unwrap();
        }
        let (mut master, _process) = start_ui_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert ui('setAutocompleteCallback', key='quoted-file', extension='theme-extension') is True
    notify('Quoted file completion ready')
"#,
            r#"
def autocomplete(request):
    from pathlib import Path
    call = request['call']
    if call['method'] == 'afterNext':
        result = call['result']
        if call['call']['method'] == 'getSuggestions' and result and result['prefix'].startswith('@"'):
            # Keep the exact native row when a second filename adds a leading @.
            value = result['prefix'] + '"'
            result['items'] = [item for item in result['items'] if item['value'] == value]
        return result
    if call['method'] == 'applyCompletion':
        field = 'label' if call['item']['value'].startswith('@"@') else 'description'
        call['item'][field] = 'Decorated report'
        return {'type':'delegate', 'call':call, 'state':field}
    if call['method'] == 'afterDelegate':
        original = call['call']
        draft = original['draft']
        value = original['item']['value']
        assert call['result'] == {
            'type':'edit', 'start':4, 'end':draft['cursor'] + 1,
            'text':value + ' ', 'cursor':4 + len(value) + 1,
        }, call
        reply = 'return' if draft['text'].endswith(' RETURN') else 'null'
        Path('quoted-file-apply.txt').write_text(call['state'] + ' ' + reply)
        return call['result'] if reply == 'return' else None
    return {'type':'next'}
"#,
        );
        wait_for_fixture_frame(
            &mut master,
            root.path(),
            mode,
            "Quoted file completion ready",
        );
        for (name, field) in [("report.txt", "description"), ("@report.txt", "label")] {
            for (tail, reply) in [("END", "null"), ("RETURN", "return")] {
                let draft = format!(r#"see @"{name}" {tail}"#);
                write!(master, "\x05\x15\x1b[200~{draft}\x1b[201~").unwrap();
                for _ in 0..tail.len() + 2 {
                    master.write_all(b"\x1b[D").unwrap();
                }
                master.write_all(b"\t").unwrap();
                wait_for_fixture_frame(
                    &mut master,
                    root.path(),
                    mode,
                    &format!(r#"see "{name}"  {tail}"#),
                );
                assert_eq!(
                    std::fs::read_to_string(root.path().join("quoted-file-apply.txt")).unwrap(),
                    format!("{field} {reply}"),
                );
                master.write_all(b"X").unwrap();
                wait_for_fixture_frame(
                    &mut master,
                    root.path(),
                    mode,
                    &format!(r#"see "{name}" X {tail}"#),
                );
            }
        }
    }
}

fn native_dynamic_completion_and_widget_share_the_editor_in_both_modes() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, process) =
            start_autocomplete_fixture(root.path(), mode, "joint", "success");
        wait_for_fixture_frame(&mut master, root.path(), mode, "Widget joint 110 dark");
        master.write_all(b"#joint").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "Second dynamic choice");

        // Rerender the widget while the completion picker owns editor navigation.
        resize_widget_terminal(&master, &process, 32, 84);
        wait_for_fixture_frame(&mut master, root.path(), mode, "Widget joint 84 dark");
        master.write_all(b"\x1b[B\t").unwrap();
        wait_for_fixture_frame(&mut master, root.path(), mode, "[second via callback]");
    }
}

fn dynamic_widget_renders_through_native_host_at_current_width_and_theme() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let (mut master, process) = start_theme_extension(
            root.path(),
            &["--tui-mode", mode],
            r#"
if event['type'] == 'session_start':
    assert ui('setWidgetRenderer', widgetKey='progress', enabled=True, widgetPlacement='belowEditor') is None
elif event['type'] == 'thinking_level_select' and event['level'] == 'low':
    assert ui('setTheme', theme='light') == {'success':True}
elif event['type'] == 'model_select':
    assert ui('setWidget', widgetKey='progress', widgetLines=['Static replacement']) is None
"#,
        );
        output_until(&mut master, |text| {
            text.contains("Widget progress 110 dark")
        });
        resize_widget_terminal(&master, &process, 32, 76);
        output_until(&mut master, |text| text.contains("Widget progress 76 dark"));
        master.write_all(b"/thinking low\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Widget progress 76 light")
        });
        submit_model_query(&mut master, "ollama/alternate");
        output_until(&mut master, |text| text.contains("Static replacement"));
    }
}

fn static_widget_overflow_keeps_executable_callback_running() {
    let root = tempfile::tempdir().unwrap();
    let (mut master, process) = start_theme_extension(
        root.path(),
        &["--tui-mode", "fullscreen"],
        r#"
if event['type'] == 'session_start':
    for i in range(65):
        assert ui('setWidget', widgetKey=f'widget-{i}', widgetLines=[f'Static row {i}']) is None
    assert ui('setWidget', widgetKey='widget-0', widgetLines=None) is None
    assert ui('setWidget', widgetKey='widget-65', widgetLines=['Added after removal']) is None
    notify('Static widget callback continued')
"#,
    );
    resize_widget_terminal(&master, &process, 80, 110);
    output_until(&mut master, |text| {
        text.contains("too many extension widgets")
            && text.contains("Static widget callback continued")
            && text.contains("Added after removal")
    });
}

fn final_selection_callback_can_read_but_cannot_change_theme() {
    let root = tempfile::tempdir().unwrap();
    let (mut master, mut process) = start_theme_extension(
        root.path(),
        &[],
        r#"
import os, pathlib
if event['type'] == 'session_start':
    notify('Final selection fixture ready')
elif event['type'] == 'thinking_level_select':
    result = [active(), ui('getTheme', name='system')['name'], ui('setTheme', theme='light'), active()]
    path = pathlib.Path(os.environ['PI_RS_HOME']) / 'final-selection.json'
    path.write_text(json.dumps(result))
"#,
    );
    output_until(&mut master, |text| {
        text.contains("Final selection fixture ready")
    });
    master
        .write_all(b"!echo shell-$(printf waiting); sleep 20\r")
        .unwrap();
    output_until(&mut master, |text| text.contains("shell-waiting"));
    // Shift-Tab queues a thinking change while the shell keeps the worker busy.
    master.write_all(b"\x1b[Z").unwrap();
    output_until(&mut master, |text| text.contains("Thinking level:"));
    let home = root.path().join("home");
    let result = home.join("final-selection.json");
    assert!(!result.exists());
    master.write_all(b"/quit\r").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = process.0.try_wait().unwrap() {
            assert!(status.success(), "interactive process failed: {status}");
            break;
        }
        assert!(Instant::now() < deadline, "final selection did not settle");
        let mut output = [0; 8192];
        let _ = master.read(&mut output);
        std::thread::sleep(Duration::from_millis(5));
    }
    let result: serde_json::Value =
        serde_json::from_slice(&std::fs::read(result).unwrap()).unwrap();
    assert_eq!(
        result,
        serde_json::json!(["dark", "system", {"success":false,"error":"UI not available"}, "dark"])
    );
    let settings: serde_json::Value =
        serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["theme"], "dark");
}

fn reload_discards_extension_palette_if_saved_theme_is_missing() {
    let root = tempfile::tempdir().unwrap();
    let (mut master, _process) = start_theme_extension(
        root.path(),
        &[],
        r#"
if event['type'] == 'session_start' and event['reason'] == 'startup':
    palette = ui('getTheme', name='light')
    palette['name'] = 'local-palette'
    assert ui('setTheme', theme=palette) == {'success':True}
    assert active() == 'local-palette'
    notify('Local palette installed')
elif event['type'] == 'session_start' and event['reason'] == 'reload':
    assert active() == 'system', active()
    notify('Reload replaced the local palette with system')
"#,
    );
    output_until(&mut master, |text| text.contains("Local palette installed"));
    std::fs::write(
        root.path().join("home/settings.json"),
        br#"{"theme":"missing-theme"}"#,
    )
    .unwrap();
    master.write_all(b"/reload\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Reload replaced the local palette with system")
    });
}

fn reload_reads_saved_theme_after_named_extension_selection() {
    for cli_theme in [None, Some("system")] {
        let root = tempfile::tempdir().unwrap();
        let args = cli_theme.map(|name| ["--use-theme", name]);
        let (mut master, _process) = start_theme_extension(
            root.path(),
            args.as_ref().map_or(&[], |args| &args[..]),
            r#"
if event['type'] == 'session_start' and event['reason'] == 'startup':
    assert ui('setTheme', theme='light') == {'success':True}
    assert active() == 'light'
    notify('Named extension theme installed')
elif event['type'] == 'session_start' and event['reason'] == 'reload':
    notify('Theme after reload is ' + active())
"#,
        );
        output_until(&mut master, |text| {
            text.contains("Named extension theme installed")
        });
        std::fs::write(
            root.path().join("home/settings.json"),
            br#"{"theme":"dark"}"#,
        )
        .unwrap();
        master.write_all(b"/reload\r").unwrap();
        let expected = format!("Theme after reload is {}", cli_theme.unwrap_or("dark"));
        output_until(&mut master, |text| text.contains(&expected));
    }
}

fn named_theme_lookup_and_selection_share_snapshot_until_reload() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("theme.json");
    let mut theme: serde_json::Value =
        serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
    theme["name"] = serde_json::json!("original");
    std::fs::write(&path, theme.to_string()).unwrap();
    let (mut master, _process) = start_theme_extension(
        root.path(),
        &["--theme", path.to_str().unwrap()],
        r#"
if event['type'] == 'session_start' and event['reason'] == 'startup':
    assert ui('getTheme', name='original')['name'] == 'original'
    notify('Original theme snapshot ready')
elif event['type'] == 'session_info_changed':
    assert ui('getTheme', name='renamed') is None
    assert ui('setTheme', theme='renamed')['success'] is False
    original = ui('getTheme', name='original')
    assert ui('setTheme', theme='original') == {'success':True}
    assert ui('getActiveTheme') == original
    notify('Lookup and selection used the original snapshot')
elif event['type'] == 'session_start' and event['reason'] == 'reload':
    assert ui('getTheme', name='original') is None
    renamed = ui('getTheme', name='renamed')
    assert ui('setTheme', theme='renamed') == {'success':True}
    assert ui('getActiveTheme') == renamed
    notify('Lookup and selection used the refreshed snapshot')
"#,
    );
    output_until(&mut master, |text| {
        text.contains("Original theme snapshot ready")
    });
    theme["name"] = serde_json::json!("renamed");
    theme["colors"]["accent"] = serde_json::json!("#123456");
    std::fs::write(&path, theme.to_string()).unwrap();
    master.write_all(b"/name refresh-test\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Lookup and selection used the original snapshot")
    });
    master.write_all(b"/reload\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Lookup and selection used the refreshed snapshot")
    });
}

fn executable_custom_markdown_transforms_fallback_in_both_terminal_modes() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("custom-markdown.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, sys

request = json.load(sys.stdin)
kind = request["type"]
result = None
if kind == "describe":
    result = {"id":"custom-markdown", "dependencies":[], "commands":[], "tools":[],
              "custom_markdown_transform_hook":True, "custom_message_renderers":["typed", "declines"]}
elif kind == "render_custom_message":
    custom_type = request["message"]["customType"]
    with open(os.environ["PI_RS_TEST_CUSTOM_MARKDOWN_TRACE"], "a") as trace:
        trace.write(custom_type + "\n")
    if custom_type == "typed":
        result = {"lines":[[{"text":"typed renderer wins"}]]}
elif kind == "transform_markdown":
    markdown = request["markdown"]
    with open(os.environ["PI_RS_TEST_CUSTOM_MARKDOWN_TRACE"], "a") as trace:
        trace.write(json.dumps(markdown) + "\n")
    context = request["context"]
    assert context["messageType"] == "custom" and not context["isStreaming"]
    assert context["messageId"] > 0 and context["timestamp"] and context["availableWidth"] > 0
    assert set(context) == {"messageType", "isStreaming", "messageId", "timestamp", "availableWidth"}
    result = {"raw fallback":"decorated fallback", "":"decorated empty", "retained fallback":None}[markdown]

print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o700)).unwrap();

    for mode in ["regular", "fullscreen"] {
        let home = root.path().join(format!("{mode}-home"));
        let journal = root.path().join(format!("{mode}.jsonl"));
        let trace = root.path().join(format!("{mode}-trace"));
        let mut session = pi_rs::Session::open(&journal).unwrap();
        for (custom_type, content, display) in [
            ("declines", "raw fallback", true),
            ("typed", "raw typed", true),
            ("unregistered", "", true),
            ("unchanged", "retained fallback", true),
            ("hidden", "raw hidden", false),
        ] {
            session
                .append_custom_message(pi_rs::CustomMessage {
                    custom_type: custom_type.into(),
                    content: pi_rs::ContextContent::Text(content.into()),
                    display,
                    details: None,
                })
                .unwrap();
        }
        drop(session);
        let original_journal = std::fs::read(&journal).unwrap();

        let (mut master, _process) = spawn_capability_test_terminal(
            Command::new(env!("CARGO_BIN_EXE_pi"))
                .current_dir(root.path())
                .env("PI_RS_HOME", home)
                .env("PI_RS_TEST_CUSTOM_MARKDOWN_TRACE", &trace)
                .env("TERM", "xterm-256color")
                .args([
                    "--offline",
                    "--no-mcp",
                    "--no-trust",
                    "--model",
                    "fixture",
                    "--tui-mode",
                    mode,
                    "--session",
                ])
                .arg(&journal)
                .arg("--extension")
                .arg(&extension),
        );
        output_until_with_timeout(&mut master, Duration::from_secs(15), |text| {
            text.contains("typed renderer wins")
                && text.contains("decorated fallback")
                && text.contains("decorated empty")
                && text.contains("retained fallback")
        });

        let trace = std::fs::read_to_string(trace).unwrap();
        assert!(trace.find("declines").unwrap() < trace.find(r#""raw fallback""#).unwrap());
        assert!(trace.contains(r#""retained fallback""#), "{mode}: {trace}");
        assert!(!trace.contains("raw typed"), "{mode}: {trace}");
        assert!(!trace.contains("raw hidden"), "{mode}: {trace}");
        // Startup may append session and model metadata to the original records.
        let saved = std::fs::read(&journal).unwrap();
        assert!(
            saved.starts_with(&original_journal),
            "{mode}: journal records changed"
        );
    }
}

fn extension_tool_renderer_displays_resumed_result_and_updates_on_expand() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let session = root.path().join("session.jsonl");
    let source = root.path().join("pi-session.jsonl");
    std::fs::write(
        &source,
        r#"{"type":"session","version":3}
{"type":"message","id":"a","parentId":null,"message":{"role":"assistant","content":[{"type":"toolCall","id":"call","name":"lookup","arguments":{"path":"example"}}]}}
{"type":"message","id":"r","parentId":"a","message":{"role":"toolResult","toolCallId":"call","toolName":"lookup","content":[{"type":"text","text":"original result"}],"isError":false}}
"#,
    )
    .unwrap();

    let seed = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .args(["--offline", "--no-mcp", "--no-trust", "--session"])
        .arg(&session)
        .arg("import")
        .arg(&source)
        .output()
        .unwrap();
    assert!(
        seed.status.success(),
        "{}",
        String::from_utf8_lossy(&seed.stderr)
    );

    let extension = root.path().join("renderer.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
result = None
if request["type"] == "describe":
    result = {"id":"renderer", "commands":[], "dependencies":[], "tools":[{
        "spec":{"name":"lookup","description":"Lookup","parameters":{"type":"object"}},
        "execution":"sequential", "renderers":{"shell":"default","call":True,"result":True}
    }]}
elif request["type"] == "render_tool_section":
    context = request["context"]
    if request["section"] == "call":
        text = "rendered call " + context["args"]["path"]
    else:
        original = context["result"]["content"][0]["text"]
        text = ("expanded " if context["expanded"] else "collapsed ") + original
    result = {"lines":[[{"text":text,"color":"accent"}]]}
print(json.dumps({"version":1,"response":{"Ok":result}}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o700)).unwrap();

    let (mut master_fd, mut slave_fd) = (-1, -1);
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--offline",
                "--no-mcp",
                "--no-trust",
                "--model",
                "fixture",
                "--tui-mode",
                "fullscreen",
                "--session",
            ])
            .arg(&session)
            .arg("--extension")
            .arg(&extension)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until_with_timeout(&mut master, Duration::from_secs(15), |text| {
        text.contains("rendered call example") && text.contains("collapsed original result")
    });
    master.write_all(b"\x0f").unwrap();
    output_until(&mut master, |text| {
        text.contains("expanded original result")
    });
}

fn delayed_thinking_callback_preserves_the_next_selection() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let session_path = root.path().join("session.jsonl");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("models.json"),
        br#"{"providers":{"ollama":{"models":[{"id":"fixture","reasoning":true,"thinkingLevelMap":{"xhigh":"xhigh"}}]}}}"#,
    ).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let extension = root.path().join("selection.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, os, socket, sys
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'selection', 'dependencies':[], 'commands':[], 'tools':[], 'lifecycle_hook':True, 'model_selection_hook':True}
elif request['type'] == 'lifecycle':
    event = request['event']
    if event.get('type') == 'thinking_level_select' and event.get('level') == 'low':
        host, port = os.environ['PI_RS_TEST_SELECTION_GATE'].rsplit(':', 1)
        with socket.create_connection((host, int(port)), timeout=10) as gate:
            gate.sendall(b'S')
            if gate.recv(1) != b'G':
                raise RuntimeError('selection gate was not released')
    with open(os.path.join(os.environ['PI_RS_HOME'], 'events.jsonl'), 'a') as log:
        log.write(json.dumps(event) + '\n')
    result = None
else:
    result = None
print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let (mut master_fd, mut slave_fd) = (-1, -1);
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .env(
                "PI_RS_TEST_SELECTION_GATE",
                listener.local_addr().unwrap().to_string(),
            )
            .args([
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--model",
                "fixture",
                "--thinking",
                "off",
                "--session",
            ])
            .arg(&session_path)
            .arg("--extension")
            .arg(&extension)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/thinking low\r").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut gate = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(error) if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                let mut output = [0; 8192];
                let _ = master.read(&mut output);
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("first selection callback did not start: {error}"),
        }
    };
    prepare_gate(&gate);
    let mut started = [0];
    gate.read_exact(&mut started).unwrap();
    assert_eq!(&started, b"S");
    // Queue the second selection while the first callback is still held.
    master.write_all(b"/thinking high\r").unwrap();
    assert!(!home.join("events.jsonl").exists());
    let session = pi_rs::Session::snapshot(&session_path).unwrap();
    assert!(
        session
            .model_selection()
            .is_some_and(|(_, level)| level.as_deref() == Some("low")),
        "the UI must not apply the queued selection before the callback completes"
    );
    gate.write_all(b"G").unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    let events = loop {
        let mut output = [0; 8192];
        let _ = master.read(&mut output);
        let events: Vec<serde_json::Value> = std::fs::read_to_string(home.join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        if events.len() >= 2 {
            break events;
        }
        assert!(
            Instant::now() < deadline,
            "selection callbacks did not complete: {events:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(
        events,
        vec![
            serde_json::json!({"type":"thinking_level_select", "level":"low", "previousLevel":"off"}),
            serde_json::json!({"type":"thinking_level_select", "level":"high", "previousLevel":"low"}),
        ]
    );
    let session = pi_rs::Session::snapshot(&session_path).unwrap();
    assert!(
        session
            .model_selection()
            .is_some_and(|(_, level)| level.as_deref() == Some("high"))
    );
}

fn thinking_command_notifies_native_extension_from_terminal() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("models.json"),
        br#"{"providers":{"ollama":{"models":[{"id":"fixture","reasoning":true,"thinkingLevelMap":{"xhigh":"xhigh"}}]}}}"#,
    )
    .unwrap();
    let extension = root.path().join("selection.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, os, sys
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'selection', 'dependencies':[], 'commands':[], 'tools':[], 'lifecycle_hook':True, 'model_selection_hook':True}
elif request['type'] == 'lifecycle':
    with open(os.path.join(os.environ['PI_RS_HOME'], 'events.jsonl'), 'a') as log:
        log.write(json.dumps(request['event']) + '\n')
    result = None
else:
    result = None
print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--model",
                "fixture",
                "--thinking",
                "off",
                "--extension",
            ])
            .arg(&extension)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/thinking low\r").unwrap();
    let path = home.join("events.jsonl");
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut terminal_output = Vec::new();
    let mut buffer = [0; 8192];
    while std::fs::metadata(&path).map_or(true, |metadata| metadata.len() == 0)
        && Instant::now() < deadline
    {
        match master.read(&mut buffer) {
            Ok(count) => terminal_output.extend_from_slice(&buffer[..count]),
            Err(error)
                if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
            Err(error) => panic!("terminal read failed: {error}"),
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let contents = std::fs::read_to_string(path).unwrap_or_else(|error| {
        panic!(
            "extension did not receive selection: {error}; terminal output: {}",
            String::from_utf8_lossy(&terminal_output)
        )
    });
    let event: serde_json::Value = serde_json::from_str(contents.lines().next().unwrap()).unwrap();
    assert_eq!(
        event,
        serde_json::json!({"type":"thinking_level_select", "level":"low", "previousLevel":"off"})
    );
}

fn follow_up_submits_the_selected_command_with_a_remapped_key() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    std::fs::write(
        home.join("keybindings.json"),
        br#"{"app.message.followUp":"ctrl+q"}"#,
    )
    .unwrap();
    let (mut master, _process) = spawn_capability_test_terminal(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", home)
            .env("TERM", "xterm-256color")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-session",
            ]),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/re").unwrap();
    output_until(&mut master, |text| {
        text.contains("/reload") && text.contains("/resume")
    });
    // Pi ranks /resume first and /reload second for /re.
    master.write_all(b"\x1b[B\x11").unwrap(); // Down, Ctrl+Q
    output_until(&mut master, |text| text.contains("Reloaded settings"));
}

fn follow_up_confirms_a_file_completion_and_leaves_the_draft_editable() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("follow-up-a.txt"), "").unwrap();
    std::fs::write(root.path().join("follow-up-b.txt"), "").unwrap();
    let (mut master, _process) = spawn_capability_test_terminal(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path().join("home"))
            .env("TERM", "xterm-256color")
            .args([
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--no-session",
            ]),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"check @follow-up-").unwrap();
    output_until(&mut master, |text| {
        text.contains("follow-up-a.txt") && text.contains("follow-up-b.txt")
    });
    master.write_all(b"\x1b\r!").unwrap(); // Alt+Enter, then keep typing
    output_until(&mut master, |text| {
        completion_terminal_text(text).contains("check follow-up-a.txt !")
    });
}

fn autocomplete_settings_cycle_starts_at_first_preset_for_custom_value() {
    for mode in ["regular", "fullscreen"] {
        check_setting_cycle(
            mode,
            r#"{"autocompleteMaxVisible":4}"#,
            None,
            "Autocomplete max items",
            "autocompleteMaxVisible",
            "4",
            &[
                serde_json::json!(3),
                serde_json::json!(5),
                serde_json::json!(7),
            ],
        );
    }
}

fn settings_treats_integer_equivalent_editor_padding_as_the_same_preset() {
    for mode in ["regular", "fullscreen"] {
        check_setting_cycle(
            mode,
            r#"{"editorPaddingX":2.0}"#,
            None,
            "Editor padding",
            "editorPaddingX",
            "2",
            &[serde_json::json!(3), serde_json::json!(0)],
        );
    }
}

fn settings_keeps_custom_fullscreen_wheel_speed_in_the_cycle() {
    use serde_json::json;

    for mode in ["regular", "fullscreen"] {
        check_setting_cycle(
            mode,
            r#"{"fullscreenWheelScrollLines":7}"#,
            None,
            "Fullscreen wheel scrolling",
            "fullscreenWheelScrollLines",
            "7",
            &[
                json!(10),
                json!("auto"),
                json!(1),
                json!(2),
                json!(3),
                json!(5),
                json!(7),
            ],
        );
    }
}

fn settings_applies_fullscreen_wheel_choice_over_a_trusted_project_value() {
    use serde_json::json;

    for mode in ["regular", "fullscreen"] {
        check_setting_cycle(
            mode,
            r#"{"fullscreenWheelScrollLines":2}"#,
            Some(r#"{"fullscreenWheelScrollLines":7}"#),
            "Fullscreen wheel scrolling",
            "fullscreenWheelScrollLines",
            "7",
            &[
                json!(10),
                json!("auto"),
                json!(1),
                json!(2),
                json!(3),
                json!(5),
                json!(7),
                json!(10),
            ],
        );
    }
}

fn settings_reopen_shows_project_wheel_speed_without_resetting_live_scroll() {
    let (_root, mut master, _process, _) = wheel_project_terminal("fullscreen");
    choose_live_fullscreen_wheel_speed(&mut master);

    master.write_all(b"/settings\r").unwrap();
    output_until(&mut master, |text| text.contains("Auto-compact"));
    master.write_all(b"Fullscreen wheel scrolling").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Fullscreen wheel scrolling", "7")
    });
    master.write_all(b"\x1b").unwrap();
    assert_fullscreen_wheel_scroll(&mut master, 10, |frame| frame.contains("history-row-79"));
}

fn fork_picker_uses_original_imported_messages_across_branches() {
    use pi_rs::{Event, Message, Session};
    use serde_json::json;

    const ORIGINAL: &str = "original off-branch input";
    const CURRENT: &str = "current branch input";
    const ANCHOR: &str = "answer on the other branch";
    const EDITED: &str = "edited off-branch input";
    const IMAGE: &str = concat!(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8A",
        "AwMCAO+aR1sAAAAASUVORK5CYII="
    );

    let root = tempfile::tempdir().unwrap();
    let pi_source = root.path().join("pi.jsonl");
    let entries = [
        json!({"type":"session","version":3}),
        json!({"type":"message","id":"root","parentId":null,
            "message":{"role":"user","content":"root input"}}),
        json!({"type":"message","id":"anchor","parentId":"root",
            "message":{"role":"assistant","provider":"ollama","model":"fixture",
                "content":[{"type":"text","text":ANCHOR}]}}),
        json!({"type":"message","id":"chosen","parentId":"anchor",
            "message":{"role":"user","content":[{"type":"text","text":ORIGINAL},
                {"type":"image","mimeType":"image/png","data":IMAGE}]}}),
        json!({"type":"context_edit","id":"edit","parentId":"chosen","targetId":"chosen",
            "replacement":{"content":EDITED}}),
        json!({"type":"message","id":"current","parentId":"root",
            "message":{"role":"user","content":CURRENT}}),
        json!({"type":"message","id":"image-only","parentId":"current",
            "message":{"role":"user","content":[{"type":"image","mimeType":"image/png","data":IMAGE}]}}),
    ];
    std::fs::write(
        &pi_source,
        entries.iter().map(|e| format!("{e}\n")).collect::<String>(),
    )
    .unwrap();
    let imported = super::session_import::read(&pi_source).unwrap();
    let session_path = root.path().join("native.jsonl");
    imported.export_jsonl(&session_path).unwrap();
    let source_id = |id: &str| {
        imported
            .records()
            .iter()
            .find(|record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == id))
            .unwrap()
            .id
    };
    let chosen_label = format!("{} {ORIGINAL}", source_id("chosen"));
    let current_label = format!("{} {CURRENT}", source_id("current"));

    for mode in ["regular", "fullscreen"] {
        let copies = root.path().join(mode);
        let (mut master, _process) = spawn_capability_test_terminal(
            Command::new(env!("CARGO_BIN_EXE_pi"))
                .current_dir(root.path())
                .env("PI_RS_HOME", root.path().join("home"))
                .env("TERM", "xterm-256color")
                .args([
                    "--offline",
                    "--no-mcp",
                    "--no-extensions",
                    "--no-context-files",
                    "--model",
                    "fixture",
                    "--tui-mode",
                    mode,
                    "--session",
                ])
                .arg(&session_path)
                .arg("--session-dir")
                .arg(&copies),
        );
        output_until(&mut master, |text| text.contains("Enter to send"));
        master.write_all(b"/fork\r").unwrap();
        output_until(&mut master, |text| {
            assert!(!text.contains(EDITED), "{text}");
            text.contains("Fork from user message")
                && text.contains(&chosen_label)
                && text.contains(&current_label)
        });
        // The last text choice is preselected. A single move must reach the
        // imported off-branch entry even though the session ends in an image.
        master.write_all(b"\x1b[A\r").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                frame.contains(ORIGINAL) && frame.contains("1 image(s) attached")
            })
        });

        let mut journal_paths = std::fs::read_dir(&copies)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "jsonl"));
        let fork = Session::snapshot(journal_paths.next().unwrap()).unwrap();
        assert!(journal_paths.next().is_none());
        let messages = fork.conversation_at(fork.head()).unwrap();
        assert!(
            matches!(
                messages.as_slice(),
                [Message::User { content: root }, Message::Assistant { content: answer, .. }]
                    if root == "root input" && answer == ANCHOR
            ),
            "{messages:?}"
        );
        assert!(!fork.records().iter().any(
            |record| matches!(&record.event, Event::SourceEntry { entry, .. } if entry["id"] == "chosen")
        ));
    }
}

fn settings_live_wheel_speed_resets_when_forking_or_cloning() {
    for command in ["fork", "clone"] {
        let (root, mut master, _process, last) = wheel_project_terminal("fullscreen");
        choose_live_fullscreen_wheel_speed(&mut master);
        let input = if command == "fork" {
            format!("/fork {last}\r")
        } else {
            "/clone\r".into()
        };
        master.write_all(input.as_bytes()).unwrap();
        // The destination file can exist while a pre-fork frame is still
        // buffered. Anchor scrolling to a frame drawn after the new input.
        let marker = "wheel-transition-ready";
        master.write_all(marker.as_bytes()).unwrap();
        assert_fullscreen_wheel_scroll(&mut master, 7, |frame| {
            frame.contains(marker)
                && frame.contains("history-row-78")
                && std::fs::read_dir(root.path().join("copies")).is_ok_and(|mut entries| {
                    entries.any(|entry| {
                        entry.is_ok_and(|entry| {
                            entry
                                .path()
                                .extension()
                                .is_some_and(|extension| extension == "jsonl")
                        })
                    })
                })
        });
    }
}

fn settings_switching_into_fullscreen_reapplies_project_wheel_speed() {
    let label = "Fullscreen wheel scrolling";
    for initial in ["regular", "fullscreen"] {
        let (_root, mut master, _process, _) = wheel_project_terminal(initial);
        master.write_all(b"/settings\r").unwrap();
        output_until(&mut master, |text| text.contains("Auto-compact"));
        master.write_all(label.as_bytes()).unwrap();
        output_until(&mut master, |text| settings_row_shows(text, label, "7"));
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| settings_row_shows(text, label, "10"));

        master.write_all(b"\x15TUI mode").unwrap();
        output_until(&mut master, |text| {
            settings_row_shows(text, "TUI mode", initial)
        });
        if initial == "fullscreen" {
            master.write_all(b"\r").unwrap();
            output_until(&mut master, |text| {
                text.contains("\x1b[?1049l") && settings_row_shows(text, "TUI mode", "regular")
            });
            master.write_all(b"\x15Fullscreen wheel scrolling").unwrap();
            output_until(&mut master, |text| settings_row_shows(text, label, "10"));
            master.write_all(b"\x15TUI mode").unwrap();
            output_until(&mut master, |text| {
                settings_row_shows(text, "TUI mode", "regular")
            });
        }
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("\x1b[?1049h") && settings_row_shows(text, "TUI mode", "fullscreen")
        });
        master.write_all(b"\x15Fullscreen wheel scrolling").unwrap();
        output_until(&mut master, |text| settings_row_shows(text, label, "10"));
        master.write_all(b"\x1b").unwrap();
        assert_fullscreen_wheel_scroll(&mut master, 7, |frame| frame.contains("history-row-79"));
    }
}

fn wheel_project_terminal(mode: &str) -> (tempfile::TempDir, File, Process, u64) {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir(&home).unwrap();
    std::fs::create_dir(root.path().join(".pi")).unwrap();
    std::fs::write(
        root.path().join(".pi/settings.json"),
        r#"{"fullscreenWheelScrollLines":7}"#,
    )
    .unwrap();
    let session_path = root.path().join("wheel-session.jsonl");
    let last = seed_wheel_history(&session_path);
    let (mut master, process) = spawn_capability_test_terminal(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--trust",
                "--offline",
                "--no-mcp",
                "--no-extensions",
                "--no-context-files",
                "--model",
                "fixture",
                "--tui-mode",
                mode,
                "--session",
            ])
            .arg(session_path)
            .arg("--session-dir")
            .arg(root.path().join("copies")),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    (root, master, process, last)
}

fn seed_wheel_history(path: &std::path::Path) -> u64 {
    let mut session = pi_rs::Session::open(path).unwrap();
    for index in 0..80 {
        session
            .append_user_with_images(format!("history-row-{index:02}"), vec![], None)
            .unwrap();
    }
    session.head()
}

fn choose_live_fullscreen_wheel_speed(master: &mut File) {
    master.write_all(b"/settings\r").unwrap();
    output_until(master, |text| text.contains("Auto-compact"));
    master.write_all(b"Fullscreen wheel scrolling").unwrap();
    output_until(master, |text| {
        settings_row_shows(text, "Fullscreen wheel scrolling", "7")
    });
    master.write_all(b"\r").unwrap();
    output_until(master, |text| {
        settings_row_shows(text, "Fullscreen wheel scrolling", "10")
    });
    master.write_all(b"\x1b").unwrap();
    wait_for_widget_frame(master, |frame| {
        frame.contains("history-row-79") && !frame.contains("Fullscreen wheel scrolling")
    });
}

fn assert_fullscreen_wheel_scroll(master: &mut File, lines: u16, ready: impl Fn(&str) -> bool) {
    let history =
        regex::Regex::new(r"\x1b\[(\d+);1H(?:\x1b\[[0-9;]*m| )*history-row-(\d+)").unwrap();
    let anchor = std::cell::Cell::new(None);
    wait_for_widget_frame(master, |frame| {
        if !ready(frame) || frame.contains("Fullscreen wheel scrolling") {
            return false;
        }
        anchor.set(history.captures(frame).map(|captures| {
            (
                captures[1].parse::<u16>().unwrap(),
                captures[2].parse::<u16>().unwrap(),
            )
        }));
        anchor.get().is_some()
    });
    let (row, record) = anchor.get().unwrap();
    master.write_all(b"\x1b[<64;5;10M").unwrap();
    wait_for_widget_frame(master, |frame| {
        history.captures_iter(frame).any(|captures| {
            captures[1].parse::<u16>().unwrap() == row + lines
                && captures[2].parse::<u16>().unwrap() == record
        })
    });
}

fn check_setting_cycle(
    mode: &str,
    settings: &str,
    project_settings: Option<&str>,
    label: &str,
    key: &str,
    initial_value: &str,
    expected: &[serde_json::Value],
) {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(home.join("settings.json"), settings).unwrap();
    let project_path = root.path().join(".pi/settings.json");
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("TERM", "xterm-256color")
        .args([
            "--no-mcp",
            "--no-skills",
            "--no-extensions",
            "--no-context-files",
            "--offline",
            "--model",
            "fixture",
            "--tui-mode",
            mode,
        ]);
    if let Some(project) = project_settings {
        std::fs::create_dir(root.path().join(".pi")).unwrap();
        std::fs::write(&project_path, project).unwrap();
        command.arg("--trust");
        if mode == "fullscreen" {
            let session_path = root.path().join("wheel-session.jsonl");
            seed_wheel_history(&session_path);
            command.arg("--session").arg(session_path);
        }
    } else {
        command.arg("--no-trust");
    }
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| text.contains("Enter to send"));
    for name in ["sample-a", "sample-b"] {
        std::fs::File::create(root.path().join(name)).unwrap();
    }
    let file_draft = format!("look at {}/sample-\t", root.path().display());
    master.write_all(file_draft.as_bytes()).unwrap();
    output_until(&mut master, |text| {
        text.contains("Autocomplete") && text.contains("sample-b")
    });
    master.write_all(b"\r-draft").unwrap();
    output_until(&mut master, |text| text.contains("sample-a-draft"));

    // Pi ranks /settings first for /se. Exercise both ways to accept it.
    master.write_all(b"\x15/se").unwrap();
    output_until(&mut master, |text| {
        text.contains("Autocomplete") && text.contains("/settings") && text.contains("/session")
    });
    master.write_all(b"\t suffix").unwrap();
    output_until(&mut master, |text| text.contains("/settings suffix"));

    master.write_all(b"\x15/se").unwrap();
    output_until(&mut master, |text| {
        text.contains("Autocomplete") && text.contains("/settings") && text.contains("/session")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| text.contains("Auto-compact"));
    master.write_all(label.as_bytes()).unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, label, initial_value)
    });
    for expected in expected {
        master.write_all(b"\r").unwrap();
        let display = expected
            .as_str()
            .map_or_else(|| expected.to_string(), str::to_owned);
        output_until(&mut master, |text| {
            settings_row_shows(text, label, &display)
        });
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap()).unwrap();
        assert_eq!(saved[key], *expected);
    }
    if let Some(project) = project_settings {
        assert_eq!(std::fs::read_to_string(project_path).unwrap(), project);
        master.write_all(b"\x1b").unwrap();
        if mode == "fullscreen" {
            assert_fullscreen_wheel_scroll(&mut master, 10, |frame| {
                frame.contains("history-row-79")
            });
        } else {
            wait_for_widget_frame(&mut master, |frame| {
                frame.contains("tokens") && !frame.contains("Settings")
            });
        }
        master.write_all(b"/reload\r").unwrap();
        output_until(&mut master, |text| text.contains("Reloaded settings"));
        master.write_all(b"/settings\r").unwrap();
        output_until(&mut master, |text| text.contains("Auto-compact"));
        master.write_all(label.as_bytes()).unwrap();
        output_until(&mut master, |text| settings_row_shows(text, label, "7"));
    }
}

fn accept_openrouter_catalog_and_chat(
    listener: &std::net::TcpListener,
    master: &mut File,
) -> (std::net::TcpStream, std::net::TcpStream) {
    let mut catalog = None;
    let mut stream = None;
    // A full PTY can otherwise block the next redraw before the provider starts.
    read_terminal_output_until(
        master,
        Duration::from_secs(10),
        "startup catalog and chat requests",
        &mut Vec::new(),
        |_| {
            let (socket, _) = match listener.accept() {
                Ok(connection) => connection,
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) =>
                {
                    return false;
                }
                Err(error) => panic!("waiting for startup catalog and chat requests: {error}"),
            };
            prepare_gate(&socket);
            let mut reader = BufReader::new(socket);
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            let mut length = 0;
            loop {
                let mut header = String::new();
                assert_ne!(reader.read_line(&mut header).unwrap(), 0);
                if header == "\r\n" {
                    break;
                }
                if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            reader.read_exact(&mut vec![0; length]).unwrap();
            match request.trim_end() {
                "GET /v1/models/user HTTP/1.1" => {
                    assert!(catalog.replace(reader.into_inner()).is_none());
                }
                "POST /v1/chat/completions HTTP/1.1" => {
                    assert!(stream.replace(reader.into_inner()).is_none());
                }
                _ => panic!("unexpected request: {request}"),
            }
            catalog.is_some() && stream.is_some()
        },
        String::new,
    );
    (catalog.unwrap(), stream.unwrap())
}

fn startup_openrouter_refresh_preserves_streaming_queues() {
    use serde_json::json;

    const MODEL: &str = "openai/gpt-6.2-sol";
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let journal = root.path().join("session.jsonl");
    std::fs::create_dir(&home).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    std::fs::write(
        home.join("models.json"),
        json!({"providers":{"openrouter":{"baseUrl":format!("{base}/v1"),"apiKey":"fixture"}}})
            .to_string(),
    )
    .unwrap();
    std::fs::write(
        home.join("keybindings.json"),
        br#"{"app.message.followUp":"ctrl+q"}"#,
    )
    .unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .env("TERM", "xterm-256color")
        .env("HTTP_PROXY", &base)
        .env("HTTPS_PROXY", &base)
        .env("NO_PROXY", "127.0.0.1")
        .args(["--no-trust", "--no-mcp", "--no-extensions", "--session"])
        .arg(&journal)
        .args([
            "--tui-mode",
            "regular",
            "--provider",
            "openrouter",
            "--model",
            MODEL,
        ]);
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"start a held response\r").unwrap();

    let (mut catalog, mut stream) = accept_openrouter_catalog_and_chat(&listener, &mut master);
    stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"held-stream-marker\"},\"finish_reason\":null}]}\n\n").unwrap();
    output_until(&mut master, |text| text.contains("held-stream-marker"));

    let body = json!({"data":[{"id":MODEL,"top_provider":{"max_completion_tokens":768}}]});
    let body = body.to_string();
    write!(
        catalog,
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    )
    .unwrap();
    drop(catalog);

    // The parent commits the cache and updates its profiles in the same loop iteration.
    let cache = home.join("openrouter-models.json");
    read_terminal_until(
        &mut master,
        Duration::from_secs(5),
        "startup catalog publication",
        |text| {
            assert!(
                !text.contains("cannot redirect controls for an active session"),
                "{text}"
            );
            cache.is_file()
        },
        String::new,
    );

    master.write_all(b"queued steering\r").unwrap();
    master.write_all(b"queued follow-up\x11").unwrap();
    output_until(&mut master, |text| {
        assert!(
            !text.contains("cannot redirect controls for an active session"),
            "{text}"
        );
        pi_rs::Session::snapshot(&journal).is_ok_and(|session| {
            let queued = session.queued_inputs();
            [
                (pi_rs::InputKind::Steer, "queued steering"),
                (pi_rs::InputKind::FollowUp, "queued follow-up"),
            ]
            .into_iter()
            .all(|(kind, text)| {
                queued
                    .iter()
                    .any(|message| message.input.kind == kind && message.input.content == text)
            })
        })
    });
    // Keep the first response open until both inputs reached the same session's queue.
    drop(stream);
}

fn settings_stays_open_after_changes_and_editor_cancel() {
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let session_path = root.path().join("session.jsonl");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        let home = root.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("models.json"), br#"{"providers":{"ollama":{"models":[{"id":"test-fixture","reasoning":true,"thinkingLevelMap":{"xhigh":"xhigh"}}]}}}"#).unwrap();
        let project_settings = root.path().join(".pi/settings.json");
        let project = br#"{"externalEditor":"project-editor"}"#;
        std::fs::create_dir(project_settings.parent().unwrap()).unwrap();
        std::fs::write(&project_settings, project).unwrap();
        listener.set_nonblocking(true).unwrap();
        let (finish, finished) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let mut finished = Some(finished);
            let mut streaming: Option<std::thread::JoinHandle<()>> = None;
            let deadline = Instant::now() + Duration::from_secs(60);
            while Instant::now() < deadline
                && streaming.as_ref().is_none_or(|task| !task.is_finished())
            {
                let (mut socket, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                        continue;
                    }
                    Err(error) => panic!("fixture accept failed: {error}"),
                };
                socket.set_nonblocking(false).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(1)))
                    .unwrap();
                let mut reader = BufReader::new(socket.try_clone().unwrap());
                let mut method = String::new();
                if reader.read_line(&mut method).is_err() || method.is_empty() {
                    continue;
                }
                let mut size = 0;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).is_err() || line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        size = value.trim().parse().unwrap();
                    }
                }
                if method.starts_with("GET ") {
                    let body = br#"{"data":[{"id":"test-fixture"}]}"#;
                    let _ = write!(
                        socket,
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = socket.write_all(body);
                    continue;
                }
                let mut body = vec![0; size];
                if reader.read_exact(&mut body).is_err() {
                    continue;
                }
                let Some(finished) = finished.take() else {
                    continue;
                };
                streaming = Some(std::thread::spawn(move || {
                    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"live-stream-marker\"},\"finish_reason\":null}]}\n\n").unwrap();
                    socket.flush().unwrap();
                    let _ = finished.recv_timeout(Duration::from_secs(45));
                    let _ = socket.write_all(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n");
                }));
            }
            if let Some(task) = streaming {
                task.join().unwrap();
            }
        });
        let mut master_fd = -1;
        let mut slave_fd = -1;
        let mut size = libc::winsize {
            ws_row: 32,
            ws_col: 110,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master_fd,
                    &mut slave_fd,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::addr_of_mut!(size),
                )
            },
            0
        );
        let mut master = unsafe { File::from_raw_fd(master_fd) };
        let slave = unsafe { File::from_raw_fd(slave_fd) };
        let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
        assert_eq!(
            unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0
        );
        let _process = Process(
            Command::new(env!("CARGO_BIN_EXE_pi"))
                .args([
                    "--workspace",
                    root.path().to_str().unwrap(),
                    "--session",
                    session_path.to_str().unwrap(),
                    "--trust",
                    "--no-mcp",
                    "--offline",
                    "--model",
                    "test-fixture",
                    "--endpoint",
                    &endpoint,
                    "--tui-mode",
                    mode,
                ])
                .env("PI_RS_HOME", root.path().join("home"))
                .env("TERM", "xterm-256color")
                .stdin(Stdio::from(slave.try_clone().unwrap()))
                .stdout(Stdio::from(slave.try_clone().unwrap()))
                .stderr(Stdio::from(slave))
                .spawn_with_intro_seen()
                .unwrap(),
        );
        output_until(&mut master, |text| text.contains("Enter to send"));
        master.write_all(b"hello\r").unwrap();
        output_until(&mut master, |text| text.contains("live-stream-marker"));
        master.write_all(b"/settings\r").unwrap();
        output_until(&mut master, |text| {
            settings_row_shows(text, "Auto-compact", "true")
        });
        master.write_all(b" ").unwrap();
        output_until(&mut master, |text| {
            settings_row_shows(text, "Auto-compact", "false")
        });
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| {
            settings_row_shows(text, "Auto-compact", "true")
        });
        for (setting, first, second) in [
            ("Transport", "sse", Some("websocket")),
            ("HTTP idle timeout", "disabled", Some("30 sec")),
            ("Steering mode", "all", None),
            ("Follow-up mode", "all", None),
        ] {
            master.write_all(setting.as_bytes()).unwrap();
            master.write_all(b"\r").unwrap();
            output_until(&mut master, |text| settings_row_shows(text, setting, first));
            if let Some(second) = second {
                master.write_all(b"\r").unwrap();
                output_until(&mut master, |text| {
                    settings_row_shows(text, setting, second)
                });
            }
            master.write_all(&vec![0x7f; setting.len()]).unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(session) = pi_rs::Session::snapshot(&session_path)
                && session.queue_mode(pi_rs::InputKind::Steer) == pi_rs::QueueMode::All
                && session.queue_mode(pi_rs::InputKind::FollowUp) == pi_rs::QueueMode::All
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "queue mode changes were not applied to the session"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        // Fix the mistyped search in place before activating its result.
        master
            .write_all(b"TUU mode\x01\x1b[C\x1b[C\x1b[3~I\x1b[F\r")
            .unwrap();
        let changed = if mode == "regular" {
            "fullscreen"
        } else {
            "regular"
        };
        output_until(&mut master, |text| {
            settings_row_shows(text, "TUI mode", changed)
        });
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| {
            settings_row_shows(text, "TUI mode", mode)
        });
        master
            .write_all(b"\x7f\x7f\x7f\x7f\x7f\x7f\x7f\x7f")
            .unwrap();
        let thinking_label = "Default thinking level per model";
        master.write_all(thinking_label.as_bytes()).unwrap();
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| text.contains("Thinking: select model"));
        master.write_all(b"ollama/test-fixture\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Thinking level · ollama/test-fixture") && text.contains("high")
        });
        master.write_all(b"high\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("ollama/test-fixture · high")
        });
        master.write_all(b"\x03").unwrap();
        output_until(&mut master, |text| {
            text.contains("Default thinking level per model") && text.contains("1 configured")
        });
        master.write_all(&vec![0x7f; thinking_label.len()]).unwrap();
        master.write_all(b"Edit shellPath\r").unwrap();
        output_until(&mut master, |text| text.contains("Edit shellPath as JSON"));
        master.write_all(b"\x1b").unwrap();
        output_until(&mut master, |text| {
            text.contains("Edit shellPath") && text.contains("to change")
        });
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| text.contains("Edit shellPath as JSON"));
        master.write_all(b"\x13").unwrap();
        output_until(&mut master, |text| {
            text.contains("Edit shellPath") && text.contains("to change")
        });
        master.write_all(b"\x15Edit externalEditor\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Edit externalEditor as JSON")
                && text.contains("overridden by the project")
        });
        master.write_all(b"\x13").unwrap();
        output_until(&mut master, |text| {
            text.contains("Edit externalEditor") && text.contains("to change")
        });
        let settings: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.path().join("home/settings.json")).unwrap())
                .unwrap();
        assert_eq!(settings["transport"], "websocket");
        assert_eq!(settings["httpIdleTimeoutMs"], 30_000);
        assert_eq!(settings["steeringMode"], "all");
        assert_eq!(settings["followUpMode"], "all");
        assert_eq!(
            settings["modelThinkingLevels"]["ollama/test-fixture"],
            "high"
        );
        assert_eq!(settings["shellPath"], "");
        assert_eq!(settings["externalEditor"], "");
        assert_eq!(std::fs::read(project_settings).unwrap(), project);
        finish.send(()).unwrap();
        server.join().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(session) = pi_rs::Session::snapshot(&session_path)
                && session.model_selection().is_some_and(|(model, level)| {
                    model == "test-fixture" && level.as_deref() == Some("high")
                })
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "thinking level was not saved after streaming completed: {}",
                std::fs::read_to_string(&session_path).unwrap_or_default()
            );
            let mut buffer = [0; 8192];
            let _ = master.read(&mut buffer);
            std::thread::sleep(Duration::from_millis(20));
        }
        master.write_all(b"\x1b/quit\r").unwrap();
    }
}

fn resize_and_suspend_preserve_input_and_restore_terminal() {
    exercise_terminal_suspend("fullscreen", SuspendTrigger::Key);
}

fn external_suspend_restores_the_terminal_and_preserves_the_draft() {
    for mode in ["regular", "fullscreen"] {
        exercise_terminal_suspend(mode, SuspendTrigger::Signal);
    }
}

fn external_suspend_interrupts_the_wait_during_reload_without_losing_preparation() {
    exercise_terminal_suspend("fullscreen", SuspendTrigger::Reload);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SuspendTrigger {
    Key,
    Signal,
    Reload,
}

fn exercise_terminal_suspend(mode: &str, trigger: SuspendTrigger) {
    const TOKEN: &str = "test-suspend-resume-token";
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let report_resume = osc_test_mount_supported(&root.path().canonicalize().unwrap());
    let home = root.path().join("home");
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 30,
        ws_col: 100,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // openpty initializes both descriptors only when it returns zero.
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert!(flags >= 0);
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut original = std::mem::MaybeUninit::<libc::termios>::uninit();
    assert_eq!(
        unsafe { libc::tcgetattr(slave.as_raw_fd(), original.as_mut_ptr()) },
        0
    );
    let original = unsafe { original.assume_init() };
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command.process_group(0);
    if report_resume {
        command.env("OSC7577_TOKEN", TOKEN);
    } else {
        command.env_remove("OSC7577_TOKEN");
    }
    // The test owns this child job, so suspension cannot stop the test runner.
    unsafe {
        command.pre_exec(|| {
            libc::signal(libc::SIGTSTP, libc::SIG_DFL);
            Ok(())
        });
    }
    let mut process = Process(
        command
            .args([
                "--workspace",
                workspace.to_str().unwrap(),
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--tui-mode",
                mode,
            ])
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave.try_clone().unwrap()))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| {
        text.contains("Enter to send")
            && (!report_resume
                || resume_report_bodies(text, TOKEN).any(|body| body.contains(":argv=")))
    });
    for round in 0..16 {
        size.ws_col = 90 + round;
        assert_eq!(
            unsafe { libc::ioctl(slave.as_raw_fd(), libc::TIOCSWINSZ, &size) },
            0
        );
        assert_eq!(
            unsafe { libc::kill(process.0.id() as libc::pid_t, libc::SIGWINCH) },
            0
        );
        let marker = format!("resize-marker-{round}");
        master.write_all(marker.as_bytes()).unwrap();
        output_until(&mut master, |text| text.contains(&marker));
        master.write_all(b"\x15").unwrap();
    }
    if trigger == SuspendTrigger::Reload {
        use std::os::unix::fs::PermissionsExt;
        // The user-configured probe must be outside the untrusted workspace.
        let package = root.path().join("slow-package.sh");
        std::fs::write(
            &package,
            r#"#!/bin/sh
: > "$PI_RS_HOME/probe-started"
for i in $(seq 1 160); do
    if [ -f "$PI_RS_HOME/probe-release" ]; then
        printf '%s\n' '{"version":1,"response":{"Ok":{"id":"probe","dependencies":[],"commands":[],"tools":[]}}}'
        exit 0
    fi
    sleep .1
done
exit 1
"#,
        )
        .unwrap();
        std::fs::set_permissions(&package, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(
            home.join("settings.json"),
            serde_json::json!({"packages":[package]}).to_string(),
        )
        .unwrap();
        master.write_all(b"/reload\r").unwrap();
        output_until(&mut master, |_| home.join("probe-started").exists());
    } else {
        master.write_all(b"resume-draft").unwrap();
        output_until(&mut master, |text| text.contains("resume-draft"));
    }
    if trigger == SuspendTrigger::Key {
        master.write_all(b"\x1a").unwrap();
    } else {
        assert_eq!(
            unsafe { libc::kill(process.0.id() as libc::pid_t, libc::SIGTSTP) },
            0
        );
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut stopped = false;
    let mut before_stop = Vec::new();
    let mut buffer = [0; 8192];
    while Instant::now() < deadline {
        while let Ok(count @ 1..) = master.read(&mut buffer) {
            before_stop.extend_from_slice(&buffer[..count]);
        }
        let mut status = 0;
        let observed = unsafe {
            libc::waitpid(
                process.0.id() as libc::pid_t,
                &mut status,
                libc::WNOHANG | libc::WUNTRACED,
            )
        };
        if observed > 0 {
            assert!(libc::WIFSTOPPED(status));
            assert_eq!(libc::WSTOPSIG(status), libc::SIGTSTP);
            stopped = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(stopped, "foreground job did not suspend");
    while let Ok(count @ 1..) = master.read(&mut buffer) {
        before_stop.extend_from_slice(&buffer[..count]);
    }
    let before_stop = String::from_utf8_lossy(&before_stop);
    assert!(before_stop.contains("\x1b[?2004l"), "{before_stop:?}");
    if mode == "fullscreen" {
        assert!(before_stop.contains("\x1b[?1049l"), "{before_stop:?}");
        assert!(before_stop.contains("\x1b[?1006l"), "{before_stop:?}");
    }
    let mut paused = std::mem::MaybeUninit::<libc::termios>::uninit();
    assert_eq!(
        unsafe { libc::tcgetattr(slave.as_raw_fd(), paused.as_mut_ptr()) },
        0
    );
    let paused = unsafe { paused.assume_init() };
    assert_eq!(
        paused.c_lflag & !libc::PENDIN,
        original.c_lflag & !libc::PENDIN
    );
    assert_eq!(
        unsafe { libc::kill(-(process.0.id() as libc::pid_t), libc::SIGCONT) },
        0
    );
    if trigger == SuspendTrigger::Reload && report_resume {
        output_until(&mut master, |text| {
            assert!(!text.contains("\x1b]11;?"));
            resume_report_bodies(text, TOKEN).any(|body| body.contains(":argv="))
                && text.contains("\x1b[>4;2m")
        });
        std::fs::File::create(home.join("probe-release")).unwrap();
        output_until(&mut master, |text| text.contains("Reloaded settings"));
    } else {
        let marker = if trigger == SuspendTrigger::Reload {
            std::fs::File::create(home.join("probe-release")).unwrap();
            "Reloaded settings"
        } else {
            "resume-draft"
        };
        output_until(&mut master, |text| {
            assert!(!text.contains("\x1b]11;?"));
            text.contains(marker)
                && text.contains("\x1b[>4;2m")
                && (!report_resume
                    || resume_report_bodies(text, TOKEN).any(|body| body.contains(":argv=")))
        });
    }
    // An old or foreign DA1 and late OSC must not launch another query after
    // the shell owned the terminal, and ordinary input must still be usable.
    master
        .write_all(b"\x1b[?1;2c\x1b]11;rgb:ffff/ffff/ffff\x07-after-resume")
        .unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b]11;?"));
        text.contains("-after-resume")
    });
    master.write_all(b"\x15/quit\r").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while process.0.try_wait().unwrap().is_none() && Instant::now() < deadline {
        let mut buffer = [0; 8192];
        let _ = master.read(&mut buffer);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        process
            .0
            .try_wait()
            .unwrap()
            .is_some_and(|status| status.success())
    );
    let mut restored = std::mem::MaybeUninit::<libc::termios>::uninit();
    assert_eq!(
        unsafe { libc::tcgetattr(slave.as_raw_fd(), restored.as_mut_ptr()) },
        0
    );
    let restored = unsafe { restored.assume_init() };
    // PENDIN is a kernel typeahead flag, not a persistent terminal mode.
    assert_eq!(
        original.c_lflag & !libc::PENDIN,
        restored.c_lflag & !libc::PENDIN
    );
    assert_eq!(original.c_iflag, restored.c_iflag);
    assert_eq!(original.c_oflag, restored.c_oflag);
    assert_eq!(original.c_cflag, restored.c_cflag);
    assert_eq!(original.c_cc, restored.c_cc);
}

fn resume_picker_and_runtime_skip_malformed_theme_before_journal_update() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let sessions = root.path().join("sessions");
    let seed = Command::new(env!("CARGO_BIN_EXE_pi"))
        .current_dir(root.path())
        .env("PI_RS_HOME", &home)
        .args(["--offline", "--no-mcp", "--no-trust", "--session-dir"])
        .arg(&sessions)
        .args(["--session-id", "target", "name", "Resume Fixture"])
        .output()
        .unwrap();
    assert!(
        seed.status.success(),
        "{}",
        String::from_utf8_lossy(&seed.stderr)
    );
    let journal = sessions.join("target.jsonl");
    let original = std::fs::read(&journal).unwrap();
    let bad = root.path().join("broken.json");
    let good = root.path().join("good.json");
    std::fs::write(&bad, "not JSON").unwrap();
    let mut theme: serde_json::Value =
        serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
    theme["name"] = serde_json::json!("fixture-theme");
    std::fs::write(&good, theme.to_string()).unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    unsafe {
        command.pre_exec(move || {
            if libc::setsid() < 0 || libc::ioctl(slave_fd, libc::TIOCSCTTY as libc::c_ulong, 0) < 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut process = Process(
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--offline",
                "--no-mcp",
                "--no-trust",
                "--no-extensions",
                "--tui-mode",
                "fullscreen",
                "--session-dir",
            ])
            .arg(&sessions)
            .args([
                "--resume",
                "--name",
                "Resumed Fixture",
                "--use-theme",
                "fixture-theme",
                "--theme",
            ])
            .arg(&bad)
            .arg("--theme")
            .arg(&good)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Resume session"));
    assert_eq!(std::fs::read(&journal).unwrap(), original);
    master.write_all(b"Resume Fixture").unwrap();
    output_until(&mut master, |text| text.contains("Resume Fixture"));
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/theme fixture-theme\r").unwrap();
    output_until(&mut master, |_| {
        std::fs::read(home.join("settings.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .is_some_and(|settings| settings["theme"] == "fixture-theme")
    });
    master.write_all(b"/quit\r").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while process.0.try_wait().unwrap().is_none() && Instant::now() < deadline {
        let mut buf = [0; 8192];
        let _ = master.read(&mut buf);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        process
            .0
            .try_wait()
            .unwrap()
            .is_some_and(|status| status.success())
    );
    assert_eq!(
        pi_rs::Session::open(&journal).unwrap().name(),
        Some("Resumed Fixture")
    );
    assert!(std::fs::read(&journal).unwrap().starts_with(&original));
}

fn rpc_resume_uses_controlling_terminal_without_corrupting_protocol() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let mut seed = Command::new(env!("CARGO_BIN_EXE_pi"))
        .args([
            "--workspace",
            root.path().to_str().unwrap(),
            "--session-id",
            "target",
            "--mode",
            "rpc",
            "--no-mcp",
        ])
        .env("PI_RS_HOME", &home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    seed.stdin.take().unwrap().write_all(b"{\"id\":\"name\",\"type\":\"set_session_name\",\"name\":\"Resume Fixture\"}\n{\"id\":\"stop\",\"type\":\"shutdown\"}\n").unwrap();
    assert!(seed.wait_with_output().unwrap().status.success());
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 30,
        ws_col: 100,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let mut slave = unsafe { File::from_raw_fd(slave_fd) };
    let mut initial_termios = std::mem::MaybeUninit::<libc::termios>::uninit();
    assert_eq!(
        unsafe { libc::tcgetattr(slave_fd, initial_termios.as_mut_ptr()) },
        0
    );
    let initial_termios = unsafe { initial_termios.assume_init() };
    let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    unsafe {
        command.pre_exec(move || {
            if libc::setsid() < 0 || libc::ioctl(slave_fd, libc::TIOCSCTTY as libc::c_ulong, 0) < 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut process = Process(
        command
            .args([
                "--workspace",
                root.path().to_str().unwrap(),
                "--resume",
                "--mode",
                "rpc",
                "--no-mcp",
            ])
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .env_remove("NO_COLOR")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b]10;?"));
        assert!(!text.contains("\x1b]11;?"));
        assert!(!text.contains("\x1b]4;"));
        assert!(!text.contains("\x1b[c"));
        text.contains("Resume session")
    });
    master.write_all(b"Resume Fixture").unwrap();
    output_until(&mut master, |text| {
        text.contains("Resume session") && text.contains("Resume Fixture")
    });
    // Queue input for the next terminal owner in the same write as selection.
    master.write_all(b"\rnext shell command\n").unwrap();
    output_until(&mut master, |text| text.contains("\x1b[?1049l"));
    // The alternate-screen exit is emitted before raw mode is restored.
    // Wait for terminal handoff before reading as the next owner.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut current = std::mem::MaybeUninit::<libc::termios>::uninit();
        assert_eq!(
            unsafe { libc::tcgetattr(slave_fd, current.as_mut_ptr()) },
            0
        );
        let current = unsafe { current.assume_init() };
        // PENDIN is a transient kernel typeahead flag on macOS and Linux.
        if current.c_lflag & !libc::PENDIN == initial_termios.c_lflag & !libc::PENDIN
            && current.c_iflag == initial_termios.c_iflag
            && current.c_oflag == initial_termios.c_oflag
            && current.c_cflag == initial_termios.c_cflag
            && current.c_cc == initial_termios.c_cc
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "terminal was not restored: lflag={:#x}/{:#x}, iflag={:#x}/{:#x}, oflag={:#x}/{:#x}, cflag={:#x}/{:#x}, cc={:?}/{:?}",
            current.c_lflag,
            initial_termios.c_lflag,
            current.c_iflag,
            initial_termios.c_iflag,
            current.c_oflag,
            initial_termios.c_oflag,
            current.c_cflag,
            initial_termios.c_cflag,
            current.c_cc,
            initial_termios.c_cc,
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let flags = unsafe { libc::fcntl(slave.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(slave.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let expected = b"next shell command\n";
    let mut queued = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while queued.len() < expected.len() {
        let mut buffer = [0; 128];
        match slave.read(&mut buffer) {
            Ok(0) => panic!("terminal closed before handoff input"),
            Ok(count) => queued.extend_from_slice(&buffer[..count]),
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => panic!("next owner's terminal input: {error}"),
        }
        assert!(
            Instant::now() < deadline,
            "incomplete handoff input: {queued:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(queued, expected);
    process
        .0
        .stdin
        .take()
        .unwrap()
        .write_all(
            b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"stop\",\"type\":\"shutdown\"}\n",
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while process.0.try_wait().unwrap().is_none() && Instant::now() < deadline {
        let mut buffer = [0; 8192];
        let _ = master.read(&mut buffer);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        process
            .0
            .try_wait()
            .unwrap()
            .is_some_and(|status| status.success())
    );
    let mut output = String::new();
    process
        .0
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut output)
        .unwrap();
    let events: Vec<serde_json::Value> = output
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let state = events.iter().find(|event| event["id"] == "state").unwrap();
    assert!(
        state["data"]["sessionFile"]
            .as_str()
            .unwrap()
            .ends_with("/target.jsonl")
    );
}

fn resume_selector_escape_cancels_with_redirected_stdio() {
    let root = tempfile::tempdir().unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 30,
        ws_col: 100,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let _slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master_fd, libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    unsafe {
        command.pre_exec(move || {
            if libc::setsid() < 0 || libc::ioctl(slave_fd, libc::TIOCSCTTY as libc::c_ulong, 0) < 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut process = Process(
        command
            .args([
                "--workspace",
                root.path().to_str().unwrap(),
                "--resume",
                "--print",
                "must not run",
                "--no-mcp",
            ])
            .env("PI_RS_HOME", root.path().join("home"))
            .env("TERM", "xterm-256color")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Resume session"));
    master.write_all(b"\x1b").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut terminal_output = Vec::new();
    while process.0.try_wait().unwrap().is_none() && Instant::now() < deadline {
        let mut buffer = [0; 8192];
        if let Ok(count) = master.read(&mut buffer) {
            terminal_output.extend_from_slice(&buffer[..count]);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        process
            .0
            .try_wait()
            .unwrap()
            .is_some_and(|status| status.success())
    );
    let mut buffer = [0; 8192];
    if let Ok(count) = master.read(&mut buffer) {
        terminal_output.extend_from_slice(&buffer[..count]);
    }
    let terminal_output = String::from_utf8_lossy(&terminal_output);
    assert!(!terminal_output.contains("\x1b]10;?"));
    assert!(!terminal_output.contains("\x1b]11;?"));
    assert!(!terminal_output.contains("\x1b[c"));
    let mut output = String::new();
    process
        .0
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut output)
        .unwrap();
    assert!(output.is_empty(), "unexpected stdout: {output}");
}

fn settings_switches_terminal_modes_and_restores_input() {
    for initial in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let mut master_fd = -1;
        let mut slave_fd = -1;
        let mut size = libc::winsize {
            ws_row: 32,
            ws_col: 110,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master_fd,
                    &mut slave_fd,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::addr_of_mut!(size),
                )
            },
            0
        );
        let mut master = unsafe { File::from_raw_fd(master_fd) };
        let slave = unsafe { File::from_raw_fd(slave_fd) };
        let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
        assert_eq!(
            unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0
        );
        let _process = Process(
            Command::new(env!("CARGO_BIN_EXE_pi"))
                .args([
                    "--workspace",
                    root.path().to_str().unwrap(),
                    "--no-trust",
                    "--no-mcp",
                    "--offline",
                    "--tui-mode",
                    initial,
                ])
                .env("PI_RS_HOME", root.path().join("home"))
                .env("TERM", "xterm-256color")
                .stdin(Stdio::from(slave.try_clone().unwrap()))
                .stdout(Stdio::from(slave.try_clone().unwrap()))
                .stderr(Stdio::from(slave))
                .spawn_with_intro_seen()
                .unwrap(),
        );
        output_until(&mut master, |text| text.contains("Enter to send"));
        master.write_all(b"/settings\r").unwrap();
        output_until(&mut master, |text| text.contains("Settings"));
        master.write_all(b"TUI mode").unwrap();
        output_until(&mut master, |text| text.contains("TUI mode"));
        master.write_all(b"\r").unwrap();
        let (control, changed) = if initial == "regular" {
            ("\u{1b}[?1049h", "fullscreen")
        } else {
            ("\u{1b}[?1049l", "regular")
        };
        output_until(&mut master, |text| {
            text.contains(control) && settings_row_shows(text, "TUI mode", changed)
        });
        master.write_all(b"\r").unwrap();
        let control = if initial == "regular" {
            "\u{1b}[?1049l"
        } else {
            "\u{1b}[?1049h"
        };
        output_until(&mut master, |text| {
            text.contains(control) && settings_row_shows(text, "TUI mode", initial)
        });
        let settings: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.path().join("home/settings.json")).unwrap())
                .unwrap();
        assert_eq!(settings["tuiMode"], initial);
        master.write_all(b"\x03").unwrap();
        output_until(&mut master, |text| text.contains("0 tokens"));
        if initial == "regular" {
            for (label, key, expected) in [
                ("Quiet startup", "quietStartup", serde_json::json!(true)),
                (
                    "Collapse changelog",
                    "collapseChangelog",
                    serde_json::json!(true),
                ),
                (
                    "Session share destination",
                    "sessionShareDestination",
                    serde_json::json!("gist"),
                ),
                (
                    "Default project trust",
                    "defaultProjectTrust",
                    serde_json::json!("always"),
                ),
                (
                    "Fullscreen wheel scrolling",
                    "fullscreenWheelScrollLines",
                    serde_json::json!(1),
                ),
                (
                    "Mermaid diagrams",
                    "markdown.mermaid",
                    serde_json::json!("off"),
                ),
            ] {
                master.write_all(b"/settings\r").unwrap();
                output_until(&mut master, |text| text.contains("Settings"));
                master.write_all(label.as_bytes()).unwrap();
                output_until(&mut master, |text| text.contains(label));
                master.write_all(b"\r").unwrap();
                let displayed = if key == "defaultProjectTrust" {
                    "Always trust".into()
                } else {
                    expected
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| expected.to_string())
                };
                output_until(&mut master, |text| {
                    settings_row_shows(text, label, &displayed)
                });
                let settings: serde_json::Value = serde_json::from_slice(
                    &std::fs::read(root.path().join("home/settings.json")).unwrap(),
                )
                .unwrap();
                let actual = key.split('.').fold(&settings, |value, part| &value[part]);
                assert_eq!(*actual, expected);
                master.write_all(b"\x03").unwrap();
                output_until(&mut master, |text| text.contains("0 tokens"));
            }
        }
        master.write_all(b"draft survives").unwrap();
        output_until(&mut master, |text| text.contains("draft survives"));
        let mut previous = None;
        for (key, notice) in [
            (b"\x0f", "Tool output: expanded"),
            (b"\x14", "Thinking blocks: hidden"),
            (b"\x0f", "Tool output: collapsed"),
            (b"\x14", "Thinking blocks: visible"),
        ] {
            master.write_all(key).unwrap();
            output_until(&mut master, |text| {
                text.contains(notice)
                    && text.contains("draft survives")
                    && previous.is_none_or(|previous| !text.contains(previous))
            });
            previous = Some(notice);
        }
        let settings: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.path().join("home/settings.json")).unwrap())
                .unwrap();
        assert_eq!(settings["hideThinkingBlock"], false);
    }
}

fn settings_theme_preview_cancel_and_automatic_selection() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(home.join("settings.json"), br#"{"theme":"dark"}"#).unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .args([
                "--workspace",
                root.path().to_str().unwrap(),
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--tui-mode",
                "fullscreen",
            ])
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| {
        text.contains("Enter to send") && text.contains("\x1b]11;?\x07")
    });
    master.write_all(b"\x1b[?1;2c/settings\r").unwrap();
    output_until(&mut master, |text| text.contains("Auto-compact"));
    master.write_all(b"Theme\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Automatic · follow terminal appearance")
    });
    master.write_all(b"light").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b]11;?\x07"));
        text.contains("Theme · light")
    });
    let read_theme = || -> String {
        serde_json::from_slice::<serde_json::Value>(
            &std::fs::read(home.join("settings.json")).unwrap(),
        )
        .unwrap()["theme"]
            .as_str()
            .unwrap()
            .into()
    };
    assert_eq!(read_theme(), "dark");
    master.write_all(b"\x03").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Theme", "dark") && text.contains("to change")
    });
    assert_eq!(read_theme(), "dark");
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Automatic · follow terminal appearance")
    });
    master.write_all(b"light\r").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b[?2031h"));
        text.contains("\x1b]11;?\x07")
            && settings_row_shows(text, "Theme", "light")
            && text.contains("to change")
    });
    assert_eq!(read_theme(), "light");
    master.write_all(b"\x1b[?1;2c\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Automatic · follow terminal appearance")
    });
    master.write_all(b"light\r").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("\x1b[?2031h"));
        text.contains("\x1b]11;?\x07") && settings_row_shows(text, "Theme", "light")
    });
    master.write_all(b"\x1b[?1;2c").unwrap();
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Automatic · follow terminal appearance")
    });
    master.write_all(b"\x1b[H\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Automatic theme") && text.contains("Light theme · light")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Light theme") && text.contains("system")
    });
    master.write_all(b"system\r").unwrap();
    output_until(&mut master, |text| text.contains("Light theme · system"));
    master.write_all(b"\x1b[B\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Dark theme") && text.contains("dark")
    });
    master.write_all(b"dark\r").unwrap();
    output_until(&mut master, |text| text.contains("Dark theme · dark"));
    master.write_all(b"\x1b[B\x1b[B\r").unwrap();
    output_until(&mut master, |text| {
        settings_row_shows(text, "Theme", "system/dark") && text.contains("to change")
    });
    assert_eq!(read_theme(), "system/dark");
}

fn settings_choose_and_clear_per_model_thinking() {
    check_per_model_thinking_settings(false, false, false);
}

fn project_per_model_thinking_preserves_live_edits_and_disk_precedence() {
    check_per_model_thinking_settings(true, false, false);
}

fn clearing_per_model_thinking_uses_unqualified_model_fallback() {
    check_per_model_thinking_settings(false, true, false);
}

fn delayed_per_model_thinking_callback_preserves_next_selection() {
    check_per_model_thinking_settings(false, true, true);
}

fn check_per_model_thinking_settings(project_override: bool, model_fallback: bool, delayed: bool) {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let session_path = root.path().join("session.jsonl");
    std::fs::create_dir_all(&home).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let extension = root.path().join("selection.py");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, os, socket, sys
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'selection', 'dependencies':[], 'commands':[], 'tools':[], 'lifecycle_hook':True, 'model_selection_hook':True, 'session_lifecycle_hook':bool(os.environ.get('PI_RS_TEST_SELECTION_GATE'))}
elif request['type'] == 'lifecycle':
    event = request['event']
    address = os.environ.get('PI_RS_TEST_SELECTION_GATE')
    if address and event.get('type') == 'session_start':
        host, port = address.rsplit(':', 1)
        with socket.create_connection((host, int(port)), timeout=15) as gate:
            gate.sendall(b'R')
            if gate.recv(1) != b'G':
                raise RuntimeError('startup gate was not released')
        print(json.dumps({'version':1, 'response':{'Ok':None}}))
        sys.exit(0)
    if address and os.environ.get('PI_RS_TEST_DELAY_SELECTION') and event.get('type') == 'thinking_level_select' and event.get('level') == 'high':
        host, port = address.rsplit(':', 1)
        with socket.create_connection((host, int(port)), timeout=10) as gate:
            gate.sendall(b'S')
            if gate.recv(1) != b'G':
                raise RuntimeError('selection gate was not released')
    with open(os.path.join(os.environ['PI_RS_HOME'], 'events.jsonl'), 'a') as log:
        log.write(json.dumps(event) + '\n')
    result = None
else:
    result = None
print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let initial_settings = if model_fallback {
        serde_json::json!({"defaultThinkingLevel":"medium", "modelThinkingLevels":{"fixture-model":"low"}})
    } else {
        serde_json::json!({"defaultThinkingLevel":"low"})
    };
    std::fs::write(home.join("settings.json"), initial_settings.to_string()).unwrap();
    if project_override {
        std::fs::create_dir_all(root.path().join(".pi")).unwrap();
        std::fs::write(
            root.path().join(".pi/settings.json"),
            br#"{"modelThinkingLevels":{"ollama/fixture-model":"low"}}"#,
        )
        .unwrap();
    }
    std::fs::write(home.join("models.json"), br#"{"providers":{"ollama":{"models":[{"id":"fixture-model","reasoning":true,"thinkingLevelMap":{"xhigh":"xhigh"}},{"id":"plain-model","reasoning":false}]}}}"#).unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command.env(
        "PI_RS_TEST_SELECTION_GATE",
        listener.local_addr().unwrap().to_string(),
    );
    if delayed {
        command.env("PI_RS_TEST_DELAY_SELECTION", "1");
    } else {
        command.env_remove("PI_RS_TEST_DELAY_SELECTION");
    }
    let _process = Process(
        command
            .args([
                "--workspace",
                root.path().to_str().unwrap(),
                "--session",
                session_path.to_str().unwrap(),
                "--trust",
                "--no-mcp",
                "--offline",
                "--model",
                "fixture-model",
                "--endpoint",
                "http://127.0.0.1:1/v1/chat/completions",
                "--tui-mode",
                "fullscreen",
            ])
            .arg("--extension")
            .arg(&extension)
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    {
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut output = Vec::new();
        let mut startup = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error)
                    if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    let mut chunk = [0; 8192];
                    if let Ok(count) = master.read(&mut chunk) {
                        output.extend_from_slice(&chunk[..count]);
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!(
                    "extension session startup did not reach gate: {error}; terminal: {}",
                    String::from_utf8_lossy(&output)
                ),
            }
        };
        prepare_gate(&startup);
        let mut ready = [0];
        startup.read_exact(&mut ready).unwrap();
        assert_eq!(&ready, b"R");
        startup.write_all(b"G").unwrap();
    }
    master.write_all(b"/settings\r").unwrap();
    output_until(&mut master, |text| text.contains("Auto-compact"));
    master
        .write_all(b"Default thinking level per model\r")
        .unwrap();
    output_until(&mut master, |text| text.contains("Thinking: select model"));
    master.write_all(b"ollama/fixture-model\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Thinking level · ollama/fixture-model") && text.contains("high")
    });
    master.write_all(b"high\r").unwrap();
    let displayed = "high";
    if !delayed {
        output_until(&mut master, |text| {
            text.contains(&format!("ollama/fixture-model · {displayed}"))
        });
    }
    let read_settings = || -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap()).unwrap()
    };
    let wait_level = |master: &mut File, expected: &str| {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(session) = pi_rs::Session::snapshot(&session_path)
                && session.model_selection().is_some_and(|(model, level)| {
                    model == "fixture-model" && level.as_deref() == Some(expected)
                })
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "thinking level was not applied to the session"
            );
            // A full PTY can block the UI before it persists the selection.
            let mut output = [0; 8192];
            let _ = master.read(&mut output);
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    wait_level(&mut master, displayed);
    assert_eq!(
        read_settings()["modelThinkingLevels"]["ollama/fixture-model"],
        "high"
    );
    let wait_notifications = |master: &mut File, count: usize| {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut terminal = Vec::new();
        loop {
            // A full PTY output buffer can prevent the UI dispatching events.
            let mut output = [0; 8192];
            if let Ok(count) = master.read(&mut output) {
                terminal.extend_from_slice(&output[..count]);
            }
            let entries: Vec<serde_json::Value> =
                std::fs::read_to_string(home.join("events.jsonl"))
                    .unwrap_or_default()
                    .lines()
                    .filter_map(|line| serde_json::from_str(line).ok())
                    .collect();
            if entries.len() >= count {
                return entries;
            }
            assert!(
                Instant::now() < deadline,
                "selection events were not delivered: {entries:?}; terminal: {}",
                String::from_utf8_lossy(&terminal)
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    if delayed {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut observed_output = Vec::new();
        let mut gate = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error)
                    if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    let mut output = [0; 8192];
                    if let Ok(count) = master.read(&mut output) {
                        observed_output.extend_from_slice(&output[..count]);
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!(
                    "first per-model callback did not start: {error}; terminal: {}; events: {}",
                    String::from_utf8_lossy(&observed_output),
                    std::fs::read_to_string(home.join("events.jsonl")).unwrap_or_default()
                ),
            }
        };
        prepare_gate(&gate);
        let mut started = [0];
        gate.read_exact(&mut started).unwrap();
        assert_eq!(&started, b"S");
        // Queue the complete second selection while the first callback is held.
        master.write_all(b"\rClear\r").unwrap();
        assert!(!home.join("events.jsonl").exists());
        assert_eq!(
            read_settings()["modelThinkingLevels"]["ollama/fixture-model"],
            "high"
        );
        gate.write_all(b"G").unwrap();
    }
    let notifications = wait_notifications(&mut master, if delayed { 2 } else { 1 });
    assert_eq!(
        notifications[0],
        serde_json::json!({"type":"thinking_level_select", "level":"high", "previousLevel":"low"})
    );
    if !delayed {
        master.write_all(b"\x03").unwrap();
        output_until(&mut master, |text| {
            text.contains("Default thinking level per model")
                && text.contains(if model_fallback {
                    "2 configured"
                } else {
                    "1 configured"
                })
        });
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| text.contains("Thinking: select model"));
        master.write_all(b"ollama/fixture-model").unwrap();
        let reopened = if project_override { "low" } else { "high" };
        output_until(&mut master, |text| {
            text.contains(&format!("ollama/fixture-model · {reopened}"))
        });
        master.write_all(b"\r").unwrap();
        output_until(&mut master, |text| {
            text.contains("Clear override · use default")
        });
        master.write_all(b"Clear\r").unwrap();
        output_until(&mut master, |text| text.contains("Thinking: select model"));
    }
    if model_fallback {
        assert_eq!(
            read_settings()["modelThinkingLevels"],
            serde_json::json!({"fixture-model":"low"})
        );
    } else {
        assert!(read_settings().get("modelThinkingLevels").is_none());
    }
    wait_level(&mut master, "low");
    let notifications = wait_notifications(&mut master, 2);
    assert_eq!(
        notifications[0],
        serde_json::json!({"type":"thinking_level_select", "level":"high", "previousLevel":"low"})
    );
    assert_eq!(
        notifications[1],
        serde_json::json!({"type":"thinking_level_select", "level":"low", "previousLevel":"high"})
    );
    master
        .write_all(&vec![0x7f; "ollama/fixture-model".len()])
        .unwrap();
    master.write_all(b"ollama/plain-model\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Thinking level · ollama/plain-model") && text.contains("off")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("ollama/plain-model · off")
    });
    assert_eq!(
        read_settings()["modelThinkingLevels"]["ollama/plain-model"],
        "off"
    );
    wait_level(&mut master, "low");
    master.write_all(b"\x03").unwrap();
    output_until(&mut master, |text| {
        text.contains("Default thinking level per model")
            && text.contains(if project_override || model_fallback {
                "2 configured"
            } else {
                "1 configured"
            })
    });
}

fn llama_idle_model_selection_refreshes_thinking_after_sleep() {
    let root = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/router/v1", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        for (route, body) in [
            (
                "/router/models",
                r#"{"data":[{"id":"chat","status":{"value":"sleeping"}}]}"#,
            ),
            (
                "/router/props?model=chat&autoload=false",
                r#"{"chat_template":"plain"}"#,
            ),
            (
                "/router/models",
                r#"{"data":[{"id":"chat","status":{"value":"loaded"}}]}"#,
            ),
            (
                "/router/props?model=chat&autoload=false",
                r#"{"chat_template":"enable_thinking"}"#,
            ),
        ] {
            let deadline = Instant::now() + Duration::from_secs(10);
            let socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error)
                        if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    result => panic!("expected {route}: {result:?}"),
                }
            };
            prepare_gate(&socket);
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).unwrap();
            assert_eq!(line.trim_end(), format!("GET {route} HTTP/1.1"));
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
            write!(
                socket.get_mut(),
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    let session_path = root.path().join("session.jsonl");
    let (mut master, _slave, _process) = spawn_child_pty(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path().join("home"))
            .env("LLAMA_BASE_URL", endpoint)
            .env("LLAMA_API_KEY", "fixture")
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-extensions",
                "--no-mcp",
                "--provider",
                "llama.cpp",
                "--model",
                "chat",
                "--tui-mode",
                "fullscreen",
                "--session",
            ])
            .arg(&session_path),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/model llama.cpp/chat:high\r").unwrap();
    output_until(&mut master, |text| text.contains("Model: chat"));
    let session = pi_rs::Session::open(&session_path).unwrap();
    assert_eq!(
        session.model_selection(),
        Some(("chat".into(), Some("medium".into())))
    );
    server.join().unwrap();
}

fn thinking_model_discovery_can_be_cancelled_while_server_is_slow() {
    let root = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let (release, gate) = std::sync::mpsc::channel::<()>();
    let (accepted, connected) = std::sync::mpsc::channel::<()>();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        let socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break Some(socket),
                Err(error)
                    if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(10))
                }
                Err(_) => break None,
            }
        };
        if let Some(socket) = socket {
            let _ = accepted.send(());
            let _ = gate.recv_timeout(Duration::from_secs(10));
            drop(socket);
        }
    });
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .args([
                "--workspace",
                root.path().to_str().unwrap(),
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--model",
                "fixture",
                "--endpoint",
                &endpoint,
                "--tui-mode",
                "fullscreen",
            ])
            .env("PI_RS_HOME", root.path().join("home"))
            .env("TERM", "xterm-256color")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/settings\r").unwrap();
    output_until(&mut master, |text| text.contains("Auto-compact"));
    master
        .write_all(b"Default thinking level per model\r")
        .unwrap();
    output_until(&mut master, |text| text.contains("Loading thinking models"));
    connected.recv_timeout(Duration::from_secs(5)).unwrap();
    let start = Instant::now();
    master.write_all(b"\x03").unwrap();
    output_until(&mut master, |text| {
        text.contains("Default thinking level per model") && text.contains("to change")
    });
    assert!(start.elapsed() < Duration::from_secs(3));
    release.send(()).unwrap();
    server.join().unwrap();
}

fn save_default_model_persists_provider_and_extends_scope() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(home.join("settings.json"), br#"{"defaultProvider":"anthropic","defaultModel":"old-model","enabledModels":["ollama/first"],"modelThinkingLevels":{"ollama/first":"high"}}"#).unwrap();
    std::fs::write(home.join("models.json"), br#"{"providers":{"ollama":{"baseUrl":"http://127.0.0.1:1/v1","models":[{"id":"first","name":"First Fixture","reasoning":true,"thinkingLevelMap":{"high":"high"}},{"id":"second","reasoning":false}]}}}"#).unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .args([
                "--workspace",
                root.path().to_str().unwrap(),
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--provider",
                "ollama",
                "--model",
                "first",
                "--endpoint",
                "http://127.0.0.1:1/v1/chat/completions",
                "--tui-mode",
                "fullscreen",
            ])
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/settings\r").unwrap();
    output_until(&mut master, |text| text.contains("Auto-compact"));
    master.write_all(b"Save default model\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Save default model") && text.contains("to change")
    });
    let read_settings = || -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(home.join("settings.json")).unwrap()).unwrap()
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while read_settings()["defaultProvider"] != "ollama" {
        assert!(Instant::now() < deadline, "default model was not saved");
        let mut buffer = [0; 8192];
        let _ = master.read(&mut buffer);
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(read_settings()["defaultProvider"], "ollama");
    assert_eq!(read_settings()["defaultModel"], "first");
    master.write_all(b"\x03").unwrap();
    output_until(&mut master, |text| text.contains("0 tokens"));
    master.write_all(b"/model\r").unwrap();
    output_until(&mut master, |text| text.contains("Select model"));
    master.write_all(b"ollama/second").unwrap();
    // The query alone is visible even when the scoped list has no matching row.
    output_until(&mut master, |text| {
        completed_frame(text, |frame| {
            frame.contains("ollama/second") && frame.contains("No matches")
        })
    });
    master.write_all(b"\t").unwrap();
    output_until(&mut master, |text| {
        completed_frame(text, |frame| {
            let text = completion_terminal_text(frame);
            text.contains("ollama/second") && text.contains("› second [ollama]")
        })
    });
    master.write_all(b"\x13").unwrap();
    output_until(&mut master, |text| {
        text.contains("Default model: ollama/second")
    });
    let saved = read_settings();
    assert_eq!(saved["defaultProvider"], "ollama");
    assert_eq!(saved["defaultModel"], "second");
    assert_eq!(
        saved["enabledModels"],
        serde_json::json!(["ollama/first", "ollama/second"])
    );
    master.write_all(b"\x10").unwrap();
    output_until(&mut master, |text| {
        text.contains("Switched to First Fixture (thinking: high)")
    });
    master.write_all(b"\x1b[Z").unwrap();
    output_until(&mut master, |text| {
        text.contains("Thinking level: off") && !text.contains("Switched to First Fixture")
    });
    master.write_all(b"\x10").unwrap();
    output_until(&mut master, |text| {
        text.contains("Switched to second") && !text.contains("Thinking level: off")
    });
    let mut restart = Command::new(env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_HOME", &home)
        .args([
            "--workspace",
            root.path().to_str().unwrap(),
            "--no-trust",
            "--no-session",
            "--no-mcp",
            "--offline",
            "--mode",
            "rpc",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    restart
        .stdin
        .take()
        .unwrap()
        .write_all(
            b"{\"id\":\"state\",\"type\":\"get_state\"}\n{\"id\":\"stop\",\"type\":\"shutdown\"}\n",
        )
        .unwrap();
    let output = restart.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let events: Vec<serde_json::Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let state = events.iter().find(|event| event["id"] == "state").unwrap();
    assert_eq!(state["data"]["model"]["provider"], "ollama");
    assert_eq!(state["data"]["model"]["id"], "second");
}

fn exit_during_shell_restores_terminal_and_drains_late_key_release() {
    let root = tempfile::tempdir().unwrap();
    let (mut master_fd, mut slave_fd) = (-1, -1);
    let mut size = libc::winsize {
        ws_row: 30,
        ws_col: 100,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut original = std::mem::MaybeUninit::<libc::termios>::uninit();
    assert_eq!(
        unsafe { libc::tcgetattr(slave.as_raw_fd(), original.as_mut_ptr()) },
        0
    );
    let original = unsafe { original.assume_init() };
    // Open the slave separately so nonblocking reads in the test cannot
    // change the file status flags of the child's inherited stdio.
    use std::os::unix::{ffi::OsStrExt, fs::OpenOptionsExt};
    let mut slave_name = [0; libc::PATH_MAX as usize];
    assert_eq!(
        unsafe { libc::ttyname_r(slave.as_raw_fd(), slave_name.as_mut_ptr(), slave_name.len()) },
        0
    );
    let slave_name = unsafe { std::ffi::CStr::from_ptr(slave_name.as_ptr()) };
    let mut input_probe = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOCTTY | libc::O_NONBLOCK)
        .open(std::ffi::OsStr::from_bytes(slave_name.to_bytes()))
        .unwrap();
    #[cfg(debug_assertions)]
    let barrier_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    #[cfg(debug_assertions)]
    barrier_listener.set_nonblocking(true).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    #[cfg(debug_assertions)]
    command.env(
        "PI_RS_TEST_INPUT_DRAIN_BARRIER",
        barrier_listener.local_addr().unwrap().to_string(),
    );
    let mut process = Process(
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path().join("home"))
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--offline",
                "--model",
                "fixture",
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave.try_clone().unwrap()))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master
        .write_all(b"!echo shell-$(printf running); sleep 10\r")
        .unwrap();
    output_until(&mut master, |text| text.contains("shell-running"));
    master.write_all(b"\x03\x03").unwrap();
    output_until(&mut master, |text| text.contains("\x1b[<u"));
    #[cfg(debug_assertions)]
    let mut barrier = {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match barrier_listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error)
                    if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    std::thread::yield_now();
                }
                Err(error) => panic!("terminal drain barrier: {error}"),
            }
        }
    };
    #[cfg(debug_assertions)]
    {
        prepare_gate(&barrier);
        let mut ready = [0];
        barrier.read_exact(&mut ready).unwrap();
        assert_eq!(&ready, b"D");
    }
    master.write_all(b"\x1b[99;5:3u").unwrap();
    #[cfg(debug_assertions)]
    barrier.write_all(b"C").unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let mut state = std::mem::MaybeUninit::<libc::termios>::uninit();
        assert_eq!(
            unsafe { libc::tcgetattr(slave.as_raw_fd(), state.as_mut_ptr()) },
            0
        );
        if unsafe { state.assume_init() }.c_lflag & libc::ICANON == original.c_lflag & libc::ICANON
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "terminal remained in raw mode during worker shutdown"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    // Canonical input is released only after a newline, so complete the line
    // to reveal any escape bytes that the shutdown left for the parent shell.
    master.write_all(b"\n").unwrap();
    let mut remaining = [0; 64];
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match input_probe.read(&mut remaining) {
            Ok(count) if count > 0 => {
                assert_eq!(
                    &remaining[..count],
                    b"\n",
                    "late key release leaked to terminal input"
                );
                break;
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            other => panic!("terminal input read failed: {other:?}"),
        }
        assert!(
            Instant::now() < deadline,
            "canonical newline was not delivered"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut shutdown_output = Vec::new();
    loop {
        let status = process.0.try_wait().unwrap();
        // Both child output streams share the PTY. Drain after try_wait as
        // well, so the final panic message is captured even on a quick exit.
        // The nonblocking read retains any bytes read before WouldBlock.
        let _ = (&mut master)
            .take(64 * 1024)
            .read_to_end(&mut shutdown_output);
        if let Some(status) = status {
            assert!(
                status.success(),
                "interactive process failed: {status}\nchild PTY shutdown output:\n{}",
                String::from_utf8_lossy(&shutdown_output).escape_debug()
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "worker shutdown did not finish\nchild PTY shutdown output:\n{}",
            String::from_utf8_lossy(&shutdown_output).escape_debug()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn reload_preserves_broken_settings_in_restarted_worker() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let skill = root.path().join("special/SKILL.md");
    let previous = root.path().join("previous/SKILL.md");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(skill.parent().unwrap()).unwrap();
    std::fs::create_dir_all(previous.parent().unwrap()).unwrap();
    std::fs::write(
        &previous,
        "---\nname: previous-fixture-skill\ndescription: previous-skill-description\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        &skill,
        "---\nname: special-fixture-skill\ndescription: unique-reload-skill-description\n---\nbody",
    )
    .unwrap();
    let settings = home.join("settings.json");
    std::fs::write(
        &settings,
        serde_json::json!({"skills":[previous]}).to_string(),
    )
    .unwrap();
    std::fs::write(
        home.join("models.json"),
        br#"{"providers":{"ollama":{"models":[{"id":"test-fixture"}]}}}"#,
    )
    .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let (sender, receiver) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(90);
        let mut requests = 0;
        while Instant::now() < deadline {
            let (mut socket, _) = match listener.accept() {
                Ok(connection) => connection,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                }
                Err(error) => panic!("{error}"),
            };
            prepare_gate(&socket);
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let mut request = String::new();
            if reader.read_line(&mut request).is_err() {
                continue;
            }
            let mut length = 0;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).is_err() || line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            if request.starts_with("GET ") {
                let body = br#"{"data":[{"id":"test-fixture"}]}"#;
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                socket.write_all(body).unwrap();
                continue;
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            sender
                .send(String::from_utf8_lossy(&body).into_owned())
                .unwrap();
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n").unwrap();
            requests += 1;
            if requests == 2 {
                return;
            }
        }
    });
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--offline",
                "--coding-tools",
                "--provider",
                "ollama",
                "--model",
                "test-fixture",
                "--endpoint",
                &endpoint,
                "--tui-mode",
                "fullscreen",
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    fn wait_terminal(
        master: &mut File,
        label: &str,
        initial: &str,
        predicate: impl Fn(&str) -> bool,
    ) -> String {
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut output = initial.as_bytes().to_vec();
        let mut buffer = [0; 8192];
        loop {
            match master.read(&mut buffer) {
                Ok(count) => output.extend_from_slice(&buffer[..count]),
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
                Err(error) => panic!("{label}: terminal read failed: {error}"),
            }
            let text = String::from_utf8_lossy(&output);
            if predicate(&text) {
                return text.into_owned();
            }
            assert!(
                Instant::now() < deadline,
                "{label}: timed out; terminal: {text}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    fn wait_request(
        master: &mut File,
        receiver: &std::sync::mpsc::Receiver<String>,
        label: &str,
    ) -> (String, String) {
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut output = Vec::new();
        let mut buffer = [0; 8192];
        loop {
            if let Ok(body) = receiver.try_recv() {
                return (body, String::from_utf8_lossy(&output).into_owned());
            }
            match master.read(&mut buffer) {
                Ok(count) => output.extend_from_slice(&buffer[..count]),
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
                Err(error) => panic!("{label}: terminal read failed: {error}"),
            }
            assert!(
                Instant::now() < deadline,
                "{label}: timed out; terminal: {}",
                String::from_utf8_lossy(&output)
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    wait_terminal(&mut master, "startup", "", |text| {
        text.contains("Enter to send")
    });
    std::fs::write(&settings, serde_json::json!({"skills":[skill]}).to_string()).unwrap();
    master.write_all(b"first request\r").unwrap();
    let (first, observed) = wait_request(&mut master, &receiver, "first request");
    assert!(first.contains("unique-reload-skill-description"), "{first}");
    let idle = |text: &str| {
        let frame = text.rsplit("\x1b[?2026h").next().unwrap_or_default();
        frame.contains("done") && frame.contains("\x1b[?2026l") && !frame.contains("Escで取消")
    };
    if !idle(&observed) {
        wait_terminal(&mut master, "first response idle", &observed, idle);
    }
    std::fs::write(&settings, "{").unwrap();
    master.write_all(b"/reload\r").unwrap();
    loop {
        let output = wait_terminal(&mut master, "reload", "", |text| {
            text.contains("Reloaded settings")
                || text.contains("Wait for the shell command to finish")
        });
        if output.contains("Reloaded settings") {
            break;
        }
        master.write_all(b"\r").unwrap();
    }
    master.write_all(b"hello\r").unwrap();
    let (body, _) = wait_request(&mut master, &receiver, "second request");
    assert!(body.contains("unique-reload-skill-description"), "{body}");
    server.join().unwrap();
}

fn reload_waits_for_auth_lock_without_closing_terminal() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--model",
                "fixture",
                "--tui-mode",
                "fullscreen",
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    let lock = home.join("auth.json.lock");
    std::fs::create_dir(&lock).unwrap();
    master.write_all(b"/reload\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Reloading provider credentials")
    });
    master.write_all(b"reload-still-responsive").unwrap();
    output_until(&mut master, |text| text.contains("reload-still-responsive"));
    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| {
        text.contains("Provider credential reload cancelled")
    });
    assert!(process.0.try_wait().unwrap().is_none());
    std::fs::remove_dir(lock).unwrap();
    master.write_all(b"\x15/reload\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Provider credentials reloaded")
    });
    assert!(process.0.try_wait().unwrap().is_none());
    assert_eq!(
        unsafe { libc::kill(process.0.id() as i32, libc::SIGINT) },
        0
    );
    let deadline = Instant::now() + Duration::from_secs(3);
    while process.0.try_wait().unwrap().is_none() && Instant::now() < deadline {
        let mut output = [0; 8192];
        let _ = master.read(&mut output);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        process
            .0
            .try_wait()
            .unwrap()
            .and_then(|status| status.code()),
        Some(130)
    );
}

fn sigint_cancels_interactive_startup_model_discovery() {
    use std::net::TcpListener;
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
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
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let _master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let mut process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .env_remove("HTTP_PROXY")
            .env_remove("http_proxy")
            .env_remove("ALL_PROXY")
            .env_remove("all_proxy")
            .args([
                "--no-trust",
                "--no-mcp",
                "--provider",
                "ollama",
                "--endpoint",
                &endpoint,
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    started_rx.recv_timeout(Duration::from_secs(15)).unwrap();
    assert_eq!(
        unsafe { libc::kill(process.0.id() as i32, libc::SIGINT) },
        0
    );
    let deadline = Instant::now() + Duration::from_secs(3);
    while process.0.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = process.0.try_wait().unwrap();
    let _ = release_tx.send(());
    server.join().unwrap();
    assert_eq!(status.and_then(|status| status.code()), Some(130));
}

fn external_sigint_interrupts_stalled_interactive_transition() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let extension = root.path().join("slow-transition.py");
    let marker = home.join("transition-started");
    std::fs::write(&extension, r##"#!/usr/bin/env python3
import json, os, sys, time
request = json.load(sys.stdin)
if request['type'] == 'describe':
    result = {'id':'slow-transition', 'dependencies':[], 'commands':[], 'tools':[], 'session_transition_hook':True}
elif request['type'] == 'before_session_transition':
    # The PTY driver reads the PID as soon as the marker exists.
    marker = os.path.join(os.environ['PI_RS_HOME'], 'transition-started')
    with open(marker + '.tmp', 'w') as f:
        f.write(str(os.getpid()))
    os.replace(marker + '.tmp', marker)
    time.sleep(30)
    result = False
else:
    result = None
print(json.dumps({'version':1, 'response':{'Ok':result}}))
"##).unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--model",
                "fixture",
                "--tui-mode",
                "fullscreen",
                "--extension",
            ])
            .arg(extension)
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/new\r").unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !marker.exists() && process.0.try_wait().unwrap().is_none() && Instant::now() < deadline {
        // Keep the PTY flowing while the worker starts; a full output buffer
        // can otherwise prevent the UI from dispatching the command.
        let mut output = [0; 8192];
        let _ = master.read(&mut output);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(marker.exists(), "transition hook did not start");
    let extension_pid: i32 = std::fs::read_to_string(&marker).unwrap().parse().unwrap();
    assert_eq!(
        unsafe { libc::kill(process.0.id() as i32, libc::SIGINT) },
        0
    );
    let deadline = Instant::now() + Duration::from_secs(4);
    while process.0.try_wait().unwrap().is_none() && Instant::now() < deadline {
        let mut output = [0; 8192];
        let _ = master.read(&mut output);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        process
            .0
            .try_wait()
            .unwrap()
            .and_then(|status| status.code()),
        Some(130)
    );
    let deadline = Instant::now() + Duration::from_secs(2);
    while unsafe { libc::kill(extension_pid, 0) } == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_ne!(
        unsafe { libc::kill(extension_pid, 0) },
        0,
        "transition extension survived shutdown"
    );
}

fn sigint_restores_terminal_before_waiting_for_refresh_barrier() {
    use std::net::TcpListener;
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let auth = home.join("auth.json");
    std::fs::write(&auth, serde_json::json!({"kimi-coding":{"type":"oauth","access":"old","refresh":"old-refresh","expires":0}}).to_string()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut data = [0u8; 4096];
        assert!(socket.read(&mut data).unwrap() > 0);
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
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut original = std::mem::MaybeUninit::<libc::termios>::uninit();
    assert_eq!(
        unsafe { libc::tcgetattr(slave.as_raw_fd(), original.as_mut_ptr()) },
        0
    );
    let original = unsafe { original.assume_init() };
    let mut process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .env("KIMI_CODE_OAUTH_HOST", host)
            .env_remove("KIMI_API_KEY")
            .args([
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--provider",
                "kimi-coding",
                "--model",
                "kimi-for-coding",
                "--tui-mode",
                "fullscreen",
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave.try_clone().unwrap()))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"hello\r").unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if started_rx.try_recv().is_ok() {
            break;
        }
        let mut output = [0; 8192];
        let _ = master.read(&mut output);
        assert!(Instant::now() < deadline, "refresh request did not start");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        unsafe { libc::kill(process.0.id() as i32, libc::SIGINT) },
        0
    );
    let signalled = Instant::now();
    let deadline = signalled + Duration::from_secs(2);
    let mut output = Vec::new();
    let mut restored = false;
    while Instant::now() < deadline {
        let mut buffer = [0; 8192];
        if let Ok(n) = master.read(&mut buffer) {
            output.extend_from_slice(&buffer[..n]);
        }
        let mut current = std::mem::MaybeUninit::<libc::termios>::uninit();
        assert_eq!(
            unsafe { libc::tcgetattr(slave.as_raw_fd(), current.as_mut_ptr()) },
            0
        );
        let current = unsafe { current.assume_init() };
        if current.c_lflag & !libc::PENDIN == original.c_lflag & !libc::PENDIN
            && current.c_iflag == original.c_iflag
            && current.c_oflag == original.c_oflag
            && current.c_cflag == original.c_cflag
            && current.c_cc == original.c_cc
            && output
                .windows(b"\x1b[?1049l".len())
                .any(|chunk| chunk == b"\x1b[?1049l")
        {
            restored = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    while signalled.elapsed() < Duration::from_millis(2500)
        && process.0.try_wait().unwrap().is_none()
    {
        let mut data = [0; 8192];
        let _ = master.read(&mut data);
        std::thread::sleep(Duration::from_millis(20));
    }
    let still_waiting = process.0.try_wait().unwrap().is_none();
    release_tx.send(()).unwrap();
    server.join().unwrap();
    let deadline = Instant::now() + Duration::from_secs(6);
    while process.0.try_wait().unwrap().is_none() && Instant::now() < deadline {
        let mut data = [0; 8192];
        let _ = master.read(&mut data);
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = process.0.try_wait().unwrap();
    assert!(
        restored,
        "terminal was not restored before the refresh completed"
    );
    assert!(still_waiting, "process did not wait for the refresh");
    assert_eq!(status.and_then(|status| status.code()), Some(130));
    let stored: serde_json::Value = serde_json::from_slice(&std::fs::read(auth).unwrap()).unwrap();
    assert_eq!(stored["kimi-coding"]["refresh"], "rotated");
}

fn bedrock_login_selects_profile_chain_and_logout() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--model",
                "fixture",
                "--tui-mode",
                "fullscreen",
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/login amazon-bedrock\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Existing AWS credential chain")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| text.contains("amazon-bedrock API key"));
    master.write_all(b"fixture-bearer\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("API key saved for amazon-bedrock")
    });
    let auth: serde_json::Value =
        serde_json::from_slice(&std::fs::read(home.join("auth.json")).unwrap()).unwrap();
    assert_eq!(auth["amazon-bedrock"]["key"], "fixture-bearer");
    master.write_all(b"/login amazon-bedrock\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Existing AWS credential chain")
    });
    master.write_all(b"\x1b[B\r").unwrap();
    output_until(&mut master, |text| text.contains("Enter AWS profile name"));
    master.write_all(b"my-profile\r").unwrap();
    output_until(&mut master, |text| text.contains("AWS profile saved"));
    let auth: serde_json::Value =
        serde_json::from_slice(&std::fs::read(home.join("auth.json")).unwrap()).unwrap();
    assert_eq!(auth["amazon-bedrock"]["env"]["AWS_PROFILE"], "my-profile");
    master.write_all(b"/login amazon-bedrock\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Existing AWS credential chain")
    });
    master.write_all(b"\x1b[B\x1b[B\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Configure AWS credentials")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Using existing AWS credential chain")
    });
    let auth: serde_json::Value =
        serde_json::from_slice(&std::fs::read(home.join("auth.json")).unwrap()).unwrap();
    assert_eq!(
        auth["amazon-bedrock"],
        serde_json::json!({"type":"api_key"})
    );
    master.write_all(b"/logout amazon-bedrock\r").unwrap();
    output_until(&mut master, |text| text.contains("Removed saved API key"));
    let auth: serde_json::Value =
        serde_json::from_slice(&std::fs::read(home.join("auth.json")).unwrap()).unwrap();
    assert!(auth.get("amazon-bedrock").is_none());
}

fn tree_navigation_during_streaming_restores_the_queue_before_checkout() {
    for mode in ["regular", "fullscreen"] {
        check_streaming_tree_navigation(mode);
    }
}

fn check_streaming_tree_navigation(mode: &str) {
    let root = tempfile::tempdir().unwrap();
    let session_path = root.path().join("session.jsonl");
    let mut session = pi_rs::Session::open(&session_path).unwrap();
    session
        .append_user_with_images("historical anchor".into(), vec![], None)
        .unwrap();
    let anchor = session.head();
    drop(session);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    listener.set_nonblocking(true).unwrap();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(45);
        while Instant::now() < deadline {
            let (mut socket, _) = match listener.accept() {
                Ok(connection) => connection,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    if matches!(
                        released.try_recv(),
                        Err(std::sync::mpsc::TryRecvError::Disconnected)
                    ) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                }
                Err(error) => panic!("fixture accept failed: {error}"),
            };
            prepare_gate(&socket);
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let mut method = String::new();
            reader.read_line(&mut method).unwrap();
            let mut size = 0;
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap() == 0 || header == "\r\n" {
                    break;
                }
                if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                    size = value.trim().parse().unwrap();
                }
            }
            if method.starts_with("GET ") {
                let body = r#"{"data":[{"id":"test-fixture"}]}"#;
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                continue;
            }
            let mut body = vec![0; size];
            reader.read_exact(&mut body).unwrap();
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"live-stream-marker\"}}]}\n\n").unwrap();
            let _ = released.recv_timeout(Duration::from_secs(45));
            return;
        }
    });

    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path().join("home"))
            .env("TERM", "xterm-256color")
            .args([
                "--session",
                session_path.to_str().unwrap(),
                "--offline",
                "--no-trust",
                "--no-mcp",
                "--no-skills",
                "--no-extensions",
                "--model",
                "test-fixture",
                "--endpoint",
                &endpoint,
                "--tui-mode",
                mode,
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );

    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"active prompt\r").unwrap();
    output_until(&mut master, |text| text.contains("live-stream-marker"));
    master.write_all(b"retained draft\r").unwrap();
    // The terminal can redraw while the worker saves the input. Keep
    // draining the PTY so a full output buffer cannot stall that redraw.
    output_until(&mut master, |_| {
        pi_rs::Session::snapshot(&session_path).is_ok_and(|session| {
            session
                .queued_inputs()
                .iter()
                .any(|message| message.input.content == "retained draft")
        })
    });

    master.write_all(b"/tree\r").unwrap();
    output_until(&mut master, |text| text.contains("Session tree"));
    master.write_all(b"historical anchorL").unwrap();
    output_until(&mut master, |text| text.contains("Label record"));
    master.write_all(b"stream-bookmark\r").unwrap();
    output_until(&mut master, |text| text.contains("[stream-bookmark]"));
    let labeled = pi_rs::Session::snapshot(&session_path).unwrap();
    assert_eq!(
        labeled.labels().get(&anchor).map(String::as_str),
        Some("stream-bookmark")
    );
    assert!(
        !labeled.queued_inputs().is_empty(),
        "editing a label keeps queued input"
    );

    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| text.contains("Summarize branch?"));
    let session = pi_rs::Session::snapshot(&session_path).unwrap();
    assert!(session.branch().iter().any(|record| matches!(&record.event,
        pi_rs::Event::User { content, .. } if content == "active prompt"
    )));
    assert!(
        !session.queued_inputs().is_empty(),
        "opening the selector keeps queued input"
    );

    master.write_all(b"\r").unwrap();
    output_until_with_timeout(&mut master, Duration::from_secs(20), |text| {
        text.contains("Navigated to selected point") && text.contains("retained draft")
    });
    let session = pi_rs::Session::snapshot(&session_path).unwrap();
    assert!(session.queued_inputs().is_empty());
    assert!(
        !session.branch().iter().any(|record| matches!(&record.event,
            pi_rs::Event::User { content, .. } if content == "active prompt"
        ))
    );
    drop(release);
    server.join().unwrap();
}

fn vertex_login_saves_service_account_configuration() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let credentials_file = root.path().join("service-account.json");
    std::fs::write(&credentials_file, "{}").unwrap();
    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--model",
                "fixture",
                "--tui-mode",
                "fullscreen",
            ])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/login google-vertex\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Service account credentials file")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| text.contains("google-vertex API key"));
    master.write_all(b"fixture-key\r").unwrap();
    output_until(&mut master, |text| {
        assert!(!text.contains("fixture-key"));
        text.contains("API key saved for google-vertex")
    });
    let auth: serde_json::Value =
        serde_json::from_slice(&std::fs::read(home.join("auth.json")).unwrap()).unwrap();
    assert_eq!(auth["google-vertex"]["key"], "fixture-key");
    master.write_all(b"/login google-vertex\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Service account credentials file")
    });
    master.write_all(b"\x1b[B\x1b[B\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Enter Google Cloud project ID")
    });
    master.write_all(b"project-id\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Enter Google Cloud location")
    });
    master.write_all(b"us-central1\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Enter service account credentials file path")
    });
    master.write_all(b"service-account.json\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Google Vertex AI credentials saved")
    });

    let auth: serde_json::Value =
        serde_json::from_slice(&std::fs::read(home.join("auth.json")).unwrap()).unwrap();
    let entry = &auth["google-vertex"];
    let saved_file = std::path::Path::new(
        entry["env"]["GOOGLE_APPLICATION_CREDENTIALS"]
            .as_str()
            .unwrap(),
    );
    assert!(saved_file.is_absolute());
    assert_eq!(
        saved_file.canonicalize().unwrap(),
        credentials_file.canonicalize().unwrap()
    );
    assert_eq!(
        *entry,
        serde_json::json!({
            "type": "api_key",
            "env": {
                "GOOGLE_CLOUD_PROJECT": "project-id",
                "GOOGLE_CLOUD_LOCATION": "us-central1",
                "GOOGLE_APPLICATION_CREDENTIALS": saved_file,
            },
        })
    );
}

fn external_editor_replays_the_fullscreen_transcript_once_per_launch() {
    use std::os::unix::fs::PermissionsExt;

    let history_marker = regex::Regex::new(r"history-\d{2}").unwrap();
    for mode in ["fullscreen", "regular"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let editor = root.path().join("editor");
        let release = root.path().join("release-editor");
        let session = root.path().join("session.jsonl");
        let messages: Vec<_> = (0..24).map(|index| format!("history-{index:02}")).collect();
        // Leave more replay output than the PTY can buffer so the test can
        // stop draining after the purge, before the editor can start.
        let replay_filler = "\n\nOutput from replay fixture.".repeat(32);
        let events = std::iter::once(pi_rs::Event::Created {
            session_id: uuid::Uuid::new_v4(),
        })
        .chain(messages.iter().enumerate().map(|(index, message)| {
            let filler = if mode == "fullscreen" && index + 1 < messages.len() {
                replay_filler.as_str()
            } else {
                ""
            };
            if index % 2 == 0 {
                pi_rs::Event::User {
                    content: format!("{message}{filler}"),
                    input_id: None,
                }
            } else {
                pi_rs::Event::Assistant {
                    content: format!("**{message}**{filler}"),
                    invocations: vec![],
                    request_id: None,
                    usage: None,
                }
            }
        }));
        let records = events.zip(1..).map(|(event, id)| pi_rs::Record {
            id,
            parent: (id > 1).then_some(id - 1),
            run_id: None,
            version: 3,
            timestamp: None,
            event,
        });
        pi_rs::Session::from_records(records.collect())
            .unwrap()
            .export_jsonl(&session)
            .unwrap();
        std::fs::create_dir(&home).unwrap();
        std::fs::write(
            home.join("settings.json"),
            r#"{"theme":"dark","quietStartup":true,"terminal":{"trueColor":true}}"#,
        )
        .unwrap();
        std::fs::write(
            &editor,
            r#"#!/bin/sh
printf 'EDITOR_READY\n'
attempt=0
while [ "$attempt" -lt 200 ]; do
    if [ -f release-editor ]; then
        action=$(cat release-editor)
        rm release-editor
        if [ "$action" = cancel ]; then
            printf 'DISCARDED_DRAFT\n' > "$1"
            exit 130
        fi
        if [ "$action" = read ]; then
            IFS= read -r input || exit 1
            printf '%s\n' "$input" > editor-input
        fi
        printf 'EDITED_DRAFT\n' > "$1"
        exit 0
    fi
    attempt=$((attempt + 1))
    sleep .05
done
exit 1
"#,
        )
        .unwrap();
        std::fs::set_permissions(&editor, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
        command
            .current_dir(root.path())
            .env("PI_RS_HOME", &home)
            .env("VISUAL", &editor)
            .env_remove("NO_COLOR")
            .env("TERM", "xterm-256color")
            .args([
                "--no-trust",
                "--no-mcp",
                "--no-extensions",
                "--offline",
                "--model",
                "fixture",
                "--tui-mode",
                mode,
                "--session",
            ])
            .arg(session);
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as libc::c_ulong, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        set_fixture_intro_seen(&command).unwrap();
        let (master, terminal, child) = spawn_pty_child(&mut command, 12, 76);
        drop(command);
        // Release both PTY ends before waiting for the session leader. macOS
        // can wait for pending terminal output during process teardown.
        let mut process = BoundedProcess {
            child,
            master: Some(master),
        };
        let slave = terminal;
        let master = process.master.as_mut().unwrap();
        let tty_modes = || {
            let mut modes = std::mem::MaybeUninit::<libc::termios>::uninit();
            assert_eq!(
                unsafe { libc::tcgetattr(slave.as_raw_fd(), modes.as_mut_ptr()) },
                0
            );
            unsafe { modes.assume_init() }
        };
        let assert_full_history = |text: &str| {
            let plain = strip_sgr(text);
            assert!(
                history_marker
                    .find_iter(&plain)
                    .map(|matched| matched.as_str())
                    .eq(messages.iter().map(String::as_str)),
                "unexpected transcript markers: {:?}",
                history_marker.find_iter(&plain).collect::<Vec<_>>()
            );
        };
        let assert_regular_update = |text: &str| {
            if let Some((_, restored)) = text.rsplit_once("\x1b[3J") {
                assert_full_history(restored);
            } else {
                // Without a purge the existing transcript is still in scrollback.
                assert!(!history_marker.is_match(&strip_sgr(text)), "{text:?}");
            }
        };

        output_until(master, |text| {
            if !text.contains("history-23") {
                return false;
            }
            if mode == "regular" {
                let initial = text.rsplit("\x1b[3J").next().unwrap();
                assert_full_history(initial);
            }
            true
        });
        master.write_all(b"ORIGINAL_DRAFT").unwrap();
        output_until(master, |text| text.contains("ORIGINAL_DRAFT"));

        let mut expected_draft = String::from("EDITED_DRAFT");
        for action in ["save", "cancel", "missing"] {
            if action == "missing" {
                std::fs::remove_file(&editor).unwrap();
            }
            let fullscreen_save = mode == "fullscreen" && action == "save";
            let open_editor: &[u8] = if fullscreen_save {
                // Queue Ctrl+G and Enter together so the reader can decode
                // both before the full-screen handoff.
                b"\x07\r"
            } else {
                b"\x07"
            };
            master.write_all(open_editor).unwrap();
            let mut output = Vec::new();

            if mode == "fullscreen" && action != "missing" {
                read_terminal_output_until(
                    master,
                    Duration::from_secs(10),
                    "main-screen scrollback purge",
                    &mut output,
                    |output| String::from_utf8_lossy(output).contains("\x1b[3J"),
                    String::new,
                );
                let modes = tty_modes();
                assert_eq!(modes.c_lflag & (libc::ECHO | libc::ICANON), 0);
                assert_eq!(modes.c_oflag & libc::OPOST, 0);
                master.write_all(b"PRIVATE_TYPEAHEAD\r").unwrap();
            }

            if action != "missing" {
                read_terminal_output_until(
                    master,
                    Duration::from_secs(10),
                    "external editor ready",
                    &mut output,
                    |output| String::from_utf8_lossy(output).contains("EDITOR_READY"),
                    String::new,
                );
                let output = String::from_utf8_lossy(&output);
                let (handoff, _) = output.split_once("EDITOR_READY").unwrap();
                if mode == "fullscreen" {
                    let (_, main_screen) = handoff.split_once("\x1b[?1049l").unwrap();
                    assert_eq!(main_screen.matches("\x1b[3J").count(), 1);
                    assert!(main_screen.contains("\x1b[48;2;"));
                    assert!(main_screen.contains("\r\n"));
                    assert!(!main_screen.contains("\r\r\n"));
                    assert!(!main_screen.contains("_DRAFT"));
                    assert!(!main_screen.contains("PRIVATE_TYPEAHEAD"));
                    assert_full_history(main_screen);
                } else {
                    assert!(!handoff.contains("\x1b[?1049l"));
                    assert!(!handoff.contains("\x1b[3J"));
                    assert_regular_update(handoff);
                }

                let modes = tty_modes();
                assert_eq!(
                    modes.c_lflag & (libc::ECHO | libc::ICANON),
                    libc::ECHO | libc::ICANON
                );
                assert_ne!(modes.c_oflag & libc::OPOST, 0);
                let editor_action = if fullscreen_save {
                    // This line must reach the editor after the replay probe was discarded.
                    master.write_all(b"EDITOR_INPUT\n").unwrap();
                    "read"
                } else {
                    action
                };
                // Publish the release atomically so the editor cannot read an empty file.
                let ready = root.path().join("ready");
                std::fs::write(&ready, editor_action).unwrap();
                std::fs::rename(ready, &release).unwrap();
            }

            output_until(master, |text| {
                let resumed = if mode == "fullscreen" {
                    let Some((handoff, resumed)) = text.split_once("\x1b[?1049h") else {
                        return false;
                    };
                    if action == "missing" {
                        let (_, main_screen) = handoff.split_once("\x1b[?1049l").unwrap();
                        assert_eq!(main_screen.matches("\x1b[3J").count(), 1);
                        assert_full_history(main_screen);
                    }
                    resumed
                } else {
                    text
                };
                assert!(!resumed.contains("PRIVATE_TYPEAHEAD"), "{resumed:?}");
                completed_frame(resumed, |frame| {
                    if !frame.contains(expected_draft.as_str())
                        || (action == "missing" && !frame.contains("Failed to launch"))
                    {
                        return false;
                    }
                    assert!(!frame.contains("DISCARDED_DRAFT"), "{frame:?}");
                    if mode == "regular" {
                        assert_regular_update(frame);
                    }
                    true
                })
            });
            if fullscreen_save {
                assert_eq!(
                    std::fs::read_to_string(root.path().join("editor-input")).unwrap(),
                    "EDITOR_INPUT\n"
                );
                // The buffered Enter must not submit the edited draft. Fresh
                // input after resume must still append to that draft.
                master.write_all(b"-AFTER-SAVE").unwrap();
                expected_draft.push_str("-AFTER-SAVE");
                output_until(master, |text| {
                    completed_frame(text, |frame| frame.contains(expected_draft.as_str()))
                });
            }
            if mode == "fullscreen" && action == "cancel" {
                // The cancelled editor did not read stdin. A fresh key must reach
                // the existing draft without any of the replay probe.
                master.write_all(b"-AFTER-CANCEL").unwrap();
                expected_draft.push_str("-AFTER-CANCEL");
                output_until(master, |text| {
                    assert!(!text.contains("PRIVATE_TYPEAHEAD"), "{text:?}");
                    text.contains(expected_draft.as_str())
                });
            }
        }
        assert_eq!(tty_modes().c_lflag & (libc::ECHO | libc::ICANON), 0);
        master.write_all(b"-AFTER-FAILURE").unwrap();
        expected_draft.push_str("-AFTER-FAILURE");
        output_until(master, |text| text.contains(expected_draft.as_str()));
    }
}

fn external_editor_ctrl_c_does_not_cancel_active_backend_shell() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let editor = root.path().join("editor");
    std::fs::write(
        &editor,
        "#!/bin/sh\ntrap 'printf done > \"$PI_RS_HOME/editor-done\"; exit 130' INT\nprintf 'EDITOR_READY\\n'\nwhile :; do sleep 1; done\n",
    )
    .unwrap();
    std::fs::set_permissions(&editor, std::fs::Permissions::from_mode(0o755)).unwrap();
    let (mut master_fd, mut slave_fd) = (-1, -1);
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    // Declare the process guard first so the PTY master closes before the
    // guard waits, including on assertion failure.
    let mut process: Process;
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .env("EDITOR", &editor)
        .env("TERM", "xterm-256color")
        .args([
            "--no-trust",
            "--no-mcp",
            "--no-extensions",
            "--offline",
            "--model",
            "fixture",
        ])
        .stdin(Stdio::from(slave.try_clone().unwrap()))
        .stdout(Stdio::from(slave.try_clone().unwrap()))
        .stderr(Stdio::from(slave));
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as libc::c_ulong, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    process = Process(command.spawn_with_intro_seen().unwrap());
    output_until(&mut master, |text| text.contains("Enter to send"));
    master
        .write_all(b"!echo WORKER_ACTIVE; while [ ! -f allow-worker ]; do sleep .1; done; echo survived > worker-marker\r")
        .unwrap();
    output_until(&mut master, |text| text.contains("WORKER_ACTIVE"));
    master.write_all(&[7]).unwrap();
    output_until(&mut master, |text| text.contains("EDITOR_READY"));
    master.write_all(&[3]).unwrap();
    let editor_done = root.path().join("home/editor-done");
    let deadline = Instant::now() + Duration::from_secs(6);
    while !editor_done.exists() && Instant::now() < deadline {
        let mut bytes = [0; 8192];
        let _ = master.read(&mut bytes);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        editor_done.exists(),
        "editor did not observe terminal Ctrl+C"
    );
    std::thread::sleep(Duration::from_millis(200));
    std::fs::write(root.path().join("allow-worker"), "go").unwrap();
    let deadline = Instant::now() + Duration::from_secs(6);
    while !root.path().join("worker-marker").exists() && Instant::now() < deadline {
        let mut bytes = [0; 8192];
        let _ = master.read(&mut bytes);
        assert!(process.0.try_wait().unwrap().is_none(), "frontend exited");
        std::thread::sleep(Duration::from_millis(20));
    }
    let survived = root.path().join("worker-marker").exists();
    // Closing the PTY before waiting prevents terminal teardown from blocking
    // the test's process guard on platforms that drain an open master.
    drop(master);
    let _ = process.0.kill();
    let _ = process.0.wait();
    assert!(survived, "editor Ctrl+C cancelled active worker operation");
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn extension_editor_timeout_disconnects_reparented_terminal_reader() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let extension = root.path().join("editor-extension.py");
    let editor = root.path().join("editor.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, pathlib, sys
if '--pi-rs-extension-v1' in sys.argv:
    request = json.load(sys.stdin)
    result = {
        'id':'editor-fixture','dependencies':[],'commands':[],'host_calls':True,
        'tools':[{'spec':{'name':'ask_editor','description':'Open an editor',
                          'parameters':{'type':'object'}},
                  'execution':'sequential','transactional':True}]
    } if request['type'] == 'describe' else None
    if request['type'] == 'before_request':
        result = request['request']
    elif request['type'] == 'before_tool':
        result = {'allow':True,'reason':None}
    print(json.dumps({'version':1,'response':{'Ok':result}}))
else:
    frame = json.loads(sys.stdin.readline())
    assert frame['request']['type'] == 'invoke'
    print(json.dumps({'type':'ui','request':{
        'method':'editor','title':'EDIT EXTENSION DRAFT','prefill':'PRIVATE_FORM_VALUE','timeout':6000
    }}), flush=True)
    response = json.loads(sys.stdin.readline())
    pathlib.Path('ui-reply').write_text(json.dumps(response))
    result = {'outcome':{'status':'succeeded','detail':'finished'}}
    print(json.dumps({'type':'complete','response':{'Ok':result}}), flush=True)
"#,
    )
    .unwrap();
    std::fs::write(
        &editor,
        r#"#!/usr/bin/env python3
import errno, os, pathlib, signal, sys
try:
    os.fstat(77)
except OSError as error:
    assert error.errno == errno.EBADF
else:
    raise RuntimeError('editor inherited an extra real terminal descriptor')
child = os.fork()
if child:
    os.waitpid(child, 0)
    sys.exit(0)
signal.signal(signal.SIGHUP, signal.SIG_IGN)
signal.alarm(20)
# Escape the editor's session, but keep an inherited tty descriptor.
os.setsid()
assert os.isatty(0)
size = os.get_terminal_size()
print(f'EDITOR READY {size.columns}x{size.lines}', flush=True)
assert sys.stdin.readline() == 'editor-input\n'
size = os.get_terminal_size()
print(f'EDITOR WAITING {size.columns}x{size.lines}', flush=True)
try:
    line = sys.stdin.readline()
except OSError:
    line = ''
pathlib.Path('editor-end').write_text(line if line else 'disconnected')
"#,
    )
    .unwrap();
    for path in [&extension, &editor] {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut sent_call = false;
        while Instant::now() < deadline {
            let (mut socket, _) = match listener.accept() {
                Ok(connection) => connection,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                }
                Err(error) => panic!("fixture model accept failed: {error}"),
            };
            prepare_gate(&socket);
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let is_post = line.starts_with("POST ");
            let mut length = 0;
            loop {
                line.clear();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            if !is_post {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                continue;
            }
            reader.read_exact(&mut vec![0; length]).unwrap();
            let events = if sent_call {
                concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Fixture finished\"},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n",
                )
            } else {
                concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"editor-call\",\"type\":\"function\",\"function\":{\"name\":\"ask_editor\",\"arguments\":\"{}\"}}]},\"finish_reason\":null}]}\n\n",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
                    "data: [DONE]\n\n",
                )
            };
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
            if sent_call {
                return;
            }
            sent_call = true;
        }
        panic!("model fixture timed out");
    });

    let (mut master_fd, mut slave_fd) = (-1, -1);
    let mut size = libc::winsize {
        ws_row: 32,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let mut baseline = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::tcgetattr(slave_fd, &mut baseline) }, 0);
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) },
        0
    );
    for fd in [master_fd, slave_fd] {
        assert_eq!(
            unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) },
            0
        );
    }
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    command
        .current_dir(root.path())
        .env("PI_RS_HOME", root.path().join("home"))
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env("no_proxy", "127.0.0.1,localhost")
        .env("VISUAL", &editor)
        .env("TERM", "xterm-256color")
        .args([
            "--no-session",
            "--no-trust",
            "--no-mcp",
            "--offline",
            "--tui-mode",
            "fullscreen",
            "--model",
            "fixture",
            "--endpoint",
            &endpoint,
            "--extension",
        ])
        .arg(extension)
        .stdin(slave.try_clone().unwrap())
        .stdout(slave.try_clone().unwrap())
        .stderr(slave.try_clone().unwrap());
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0
                || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0
                || libc::dup2(0, 77) < 0
            {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let mut process = BoundedProcess {
        child: command.spawn_with_intro_seen().unwrap(),
        master: Some(master),
    };
    let master = process.master.as_mut().unwrap();
    output_until(master, |text| text.contains("Enter to send"));
    master.write_all(b"exercise editor fixture\r").unwrap();
    output_until(master, |text| text.contains("EDIT EXTENSION DRAFT"));
    master.write_all(&[7]).unwrap();
    output_until(master, |text| {
        let Some((handoff, _)) = text.split_once("EDITOR READY 110x32") else {
            return false;
        };
        let (_, main_screen) = handoff.split_once("\x1b[?1049l").unwrap();
        let (_, transcript) = main_screen.split_once("\x1b[3J").unwrap();
        let plain = strip_sgr(transcript);
        assert!(plain.contains("exercise editor fixture"), "{plain:?}");
        assert!(!plain.contains("PRIVATE_FORM_VALUE"), "{plain:?}");
        assert!(!plain.contains("EDIT EXTENSION DRAFT"), "{plain:?}");
        true
    });
    size.ws_row = 34;
    size.ws_col = 112;
    assert_eq!(
        unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &size) },
        0
    );
    // The relay copies window size before forwarding each input buffer.
    master.write_all(b"editor-input\r").unwrap();
    output_until(master, |text| text.contains("EDITOR WAITING 112x34"));

    output_until(master, |text| text.contains("Fixture finished"));
    server.join().unwrap();
    let reply: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.path().join("ui-reply")).unwrap()).unwrap();
    assert_eq!(reply, serde_json::json!({"Ok":null}));
    master.write_all(b"frontend-kept-input").unwrap();
    output_until(master, |text| text.contains("frontend-kept-input"));

    let marker = root.path().join("editor-end");
    let deadline = Instant::now() + Duration::from_secs(3);
    while !marker.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(std::fs::read_to_string(marker).unwrap(), "disconnected");
    // A normal frontend shutdown must still restore the pre-editor tty modes.
    assert_eq!(
        unsafe { libc::kill(process.child.id() as libc::pid_t, libc::SIGINT) },
        0
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut bytes = [0; 8192];
        let _ = master.read(&mut bytes);
        if process.child.try_wait().unwrap().is_some() {
            break;
        }
        assert!(Instant::now() < deadline, "frontend did not shut down");
        std::thread::sleep(Duration::from_millis(10));
    }
    // Darwin revokes the old slave descriptor when its session leader exits.
    let mut restored = unsafe { std::mem::zeroed() };
    assert_eq!(
        unsafe { libc::tcgetattr(master.as_raw_fd(), &mut restored) },
        0
    );
    assert_eq!(restored.c_iflag, baseline.c_iflag);
    assert_eq!(restored.c_oflag, baseline.c_oflag);
    assert_eq!(restored.c_lflag, baseline.c_lflag);
    assert_eq!(restored.c_cc, baseline.c_cc);
}

fn mcp_inspector_lists_servers_and_announced_tool_exposure() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let project = root.path().join(".pi");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&project).unwrap();
    let server = root.path().join("mcp-fixture.py");
    let tool_name = root.path().join("tool-name");
    std::fs::write(&tool_name, "fixture_tool").unwrap();
    std::fs::write(
        &server,
        r#"
import json, pathlib, sys
name = pathlib.Path(sys.argv[1]).read_text()
if name == "fail":
    sys.exit(1)
for line in sys.stdin:
    request = json.loads(line)
    if request["method"] == "initialize":
        result = {
            "protocolVersion": request["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fixture", "version": "1"},
        }
    elif request["method"] == "tools/list":
        result = {"tools": [{"name": name, "inputSchema": {"type": "object"}}]}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
"#,
    )
    .unwrap();
    std::fs::write(
        home.join("mcp.json"),
        r#"{"mcpServers":{"retired":{"enabled":false,"command":"unused"}}}"#,
    )
    .unwrap();
    std::fs::write(
        project.join("mcp.json"),
        serde_json::json!({"mcpServers":{"ready":{"command":"python3","args":[server, tool_name],"description":"Fixture server description","toolExposure":{"fixture_tool":"hidden"}}}}).to_string(),
    )
    .unwrap();

    let mut master_fd = -1;
    let mut slave_fd = -1;
    let mut size = libc::winsize {
        ws_row: 25,
        ws_col: 110,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master_fd,
                &mut slave_fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::addr_of_mut!(size),
            )
        },
        0
    );
    let mut master = unsafe { File::from_raw_fd(master_fd) };
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
        0
    );
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .args(["--trust", "--offline", "--tui-mode", "fullscreen"])
            .env("PI_RS_HOME", &home)
            .env("TERM", "xterm-256color")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave))
            .spawn_with_intro_seen()
            .unwrap(),
    );
    output_until(&mut master, |text| text.contains("Enter to send"));
    master.write_all(b"/mcp\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("MCP servers")
            && text.contains("ready · connected · 1 tool · codemode · project")
            && text.contains("retired · disabled · 0 tools · codemode · global")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("MCP server · ready") && text.contains("Fixture server description")
    });
    master.write_all(b"t").unwrap();
    output_until(&mut master, |text| {
        text.contains("MCP tools · ready") && text.contains("fixture_tool · hidden")
    });
    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| text.contains("MCP server · ready"));

    std::fs::write(&tool_name, "replacement_tool").unwrap();
    master.write_all(b"r").unwrap();
    output_until(&mut master, |text| text.contains("Reconnected"));
    master.write_all(b"t").unwrap();
    output_until(&mut master, |text| {
        text.contains("replacement_tool · codemode") && !text.contains("fixture_tool · hidden")
    });
    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| text.contains("MCP server · ready"));

    std::fs::write(&tool_name, "fail").unwrap();
    master.write_all(b"r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Status · failed") && text.contains("Tools · 0")
    });
    std::fs::write(&tool_name, "fixture_tool").unwrap();
    master.write_all(b"r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Reconnected") && text.contains("Tools · 1")
    });

    master.write_all(b"x").unwrap();
    output_until(&mut master, |text| {
        text.contains("Exposure of ready") && text.contains("codemode ✓")
    });
    master.write_all(b"\x1b[B\x1b[B\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("Exposure updated") && text.contains("Exposure · direct")
    });
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(project.join("mcp.json")).unwrap()).unwrap();
    assert_eq!(saved["mcpServers"]["ready"]["exposure"], "direct");
    assert_eq!(
        saved["mcpServers"]["ready"]["toolExposure"]["fixture_tool"],
        "hidden"
    );
    master.write_all(b"t").unwrap();
    output_until(&mut master, |text| text.contains("fixture_tool · hidden"));
    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| text.contains("MCP server · ready"));

    for enabled in [false, true] {
        master.write_all(b"e").unwrap();
        output_until(&mut master, |text| {
            if enabled {
                text.contains("Enabled") && text.contains("Tools · 1")
            } else {
                text.contains("Disabled") && text.contains("Tools · 0")
            }
        });
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(project.join("mcp.json")).unwrap()).unwrap();
        assert_eq!(saved["mcpServers"]["ready"]["enabled"], enabled);
        assert_eq!(
            saved["mcpServers"]["ready"]["toolExposure"]["fixture_tool"],
            "hidden"
        );
    }

    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| text.contains("MCP servers"));
    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| text.contains("Enter to send"));

    // The inspector reports the applied configuration while the running
    // connection still uses it, even after mcp.json changes on disk.
    std::fs::write(project.join("mcp.json"), r#"{"mcpServers":{}}"#).unwrap();
    master.write_all(b"/mcp\r").unwrap();
    output_until(&mut master, |text| {
        text.contains("ready · connected · 1 tool")
    });
    master.write_all(b"\r").unwrap();
    output_until(&mut master, |text| text.contains("MCP server · ready"));
    master.write_all(b"t").unwrap();
    output_until(&mut master, |text| text.contains("fixture_tool · hidden"));
}

fn mcp_manager_handles_loopback_oauth_sign_in_and_sign_out() {
    run_mcp_manager_oauth_fixture(&[]);
}

fn mcp_reconnect_waits_for_interrupted_first_prompt_sign_in_cleanup() {
    run_mcp_manager_oauth_fixture(&["interrupt-first-prompt"]);
}

fn mcp_reconnect_waits_for_interrupted_initialized_notification() {
    run_mcp_manager_oauth_fixture(&["interrupt-initialized"]);
}

fn mcp_reconnect_waits_for_initialized_cleanup_with_short_timeout() {
    run_mcp_manager_oauth_fixture(&["interrupt-initialized-short-timeout"]);
}

fn mcp_reconnect_waits_for_interrupted_rejected_connection_cleanup() {
    run_mcp_manager_oauth_fixture(&["interrupt-rejected-connection"]);
}

fn run_mcp_manager_oauth_fixture(args: &[&str]) {
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/mcp_manager_oauth.py");
    let output = Command::new("python3")
        .arg(fixture)
        .arg(env!("CARGO_BIN_EXE_pi"))
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn terminal_runner_cli_compatibility() {
    let exe = std::env::current_exe().unwrap();
    let run = |arguments: &[&str]| {
        Command::new(&exe)
            .env_remove("RUSTC_BOOTSTRAP")
            .args(arguments)
            .output()
            .unwrap()
    };
    let name = "gate_waits_for_delayed_bytes_even_if_accepted_socket_was_nonblocking";
    let output = run(&["--list", "--exact", name, "--format=json"]);
    assert_eq!(output.status.code(), Some(101));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("only accepted on the nightly compiler")
    );

    let Some(native) = option_env!("PI_RS_NATIVE_LIBTEST") else {
        // The host probe executable is only available to native test runs.
        return;
    };
    let native_unstable = Command::new(native)
        .env_remove("RUSTC_BOOTSTRAP")
        .args(["--list", "-Z", "unstable-options"])
        .output()
        .unwrap()
        .status
        .success();
    if native_unstable {
        let output = run(&[
            "-Z",
            "unstable-options",
            "--format=json",
            "--list",
            "--exact",
            name,
        ]);
        assert!(output.status.success());
        let events: Vec<serde_json::Value> = output
            .stdout
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        assert_eq!(events.len(), 3);
        assert_eq!(events[1]["name"], name);
        assert_eq!(events[2]["tests"], 1);

        let output = run(&[
            "-Z",
            "unstable-options",
            "--format=json",
            "--show-output",
            "--exact",
            name,
        ]);
        assert!(output.status.success());
        let events: Vec<serde_json::Value> = output
            .stdout
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        assert_eq!(events.last().unwrap()["event"], "ok");

        let output = Command::new(&exe)
            .env("PATH", "/nonexistent-pi-terminal-test")
            .args([
                "-Z",
                "unstable-options",
                "--format=json",
                "--show-output",
                "--exact",
                "mcp_manager_handles_loopback_oauth_sign_in_and_sign_out",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(101));
        let events: Vec<serde_json::Value> = output
            .stdout
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        assert_eq!(events[2]["event"], "failed");
        assert!(events[2]["stdout"].as_str().unwrap().contains("panicked"));
    } else {
        let output = run(&["-Z", "unstable-options", "--list"]);
        assert_eq!(output.status.code(), Some(101));
        // Stable libtest honors the variable at runtime, independent of how
        // the executable was built. Even an empty value enables -Z.
        for value in ["1", "0", ""] {
            let output = Command::new(&exe)
                .env("RUSTC_BOOTSTRAP", value)
                .args([
                    "-Z",
                    "unstable-options",
                    "--format=json",
                    "--list",
                    "--exact",
                    name,
                ])
                .output()
                .unwrap();
            assert!(output.status.success());
            let events: Vec<serde_json::Value> = output
                .stdout
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_slice(line).unwrap())
                .collect();
            assert_eq!(events[1]["name"], name);
        }
    }

    use std::os::unix::ffi::OsStrExt;
    for bootstrap in [None, Some(&b"0"[..]), Some(b"1"), Some(b""), Some(b"\xff")] {
        let compare = |args: &[&str]| {
            let run = |program: &std::path::Path| {
                let mut command = Command::new(program);
                command.env_remove("RUSTC_BOOTSTRAP");
                if let Some(bootstrap) = bootstrap {
                    command.env("RUSTC_BOOTSTRAP", std::ffi::OsStr::from_bytes(bootstrap));
                }
                command.args(args).output().unwrap()
            };
            let expected = run(native.as_ref());
            let actual = run(&exe);
            assert_eq!(
                (
                    actual.status.code(),
                    String::from_utf8_lossy(&actual.stderr)
                ),
                (
                    expected.status.code(),
                    String::from_utf8_lossy(&expected.stderr)
                ),
                "arguments {args:?}, RUSTC_BOOTSTRAP={bootstrap:?}",
            );
        };
        compare(&["--list", "--fail-fast"]);
        compare(&["--list", "-Z", "unstable-options", "--fail-fast"]);
        compare(&["--list", "-Z", "unstable-options", "--format=json"]);
        compare(&["--help", "--fail-fast"]);
        compare(&["--help", "-Zfoo", "--fail-fast"]);
        compare(&["--help", "--format=bad", "--fail-fast"]);
        compare(&["--help", "--fail-fast=1"]);
        compare(&["--help", "--fail-fast="]);
        compare(&["--help", "--fail-fast", "--fail-fast"]);
        compare(&["--help", "--", "--fail-fast"]);
    }

    compare_foreground_terminal(native, &exe);

    let flag_supported = Command::new(native)
        .args(["--help", "--fail-fast"])
        .output()
        .unwrap()
        .status
        .success();
    if flag_supported {
        compare_parallel_fail_fast(native, &exe);
        terminal_runner_order_and_signals(native, &exe);
        if cfg!(any(target_os = "macos", target_os = "linux")) {
            exit_registration_gate(&exe);
        }
        foreground_signal_cleanup(&exe);
    }
    foreground_individual_signal(&exe, flag_supported);

    let output = run(&["--show-output", "--exact", name]);
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.find("successes:").unwrap() < stdout.find("test result:").unwrap());
}

fn compare_foreground_terminal(native: &str, exe: &std::path::Path) {
    use std::os::unix::process::CommandExt;

    for program in [std::path::Path::new(native), exe] {
        for fail_fast in [false, true] {
            if fail_fast
                && !Command::new(native)
                    .args(["--help", "--fail-fast"])
                    .output()
                    .unwrap()
                    .status
                    .success()
            {
                continue;
            }
            let mut master = -1;
            let mut slave = -1;
            assert_eq!(
                unsafe {
                    libc::openpty(
                        &mut master,
                        &mut slave,
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                    )
                },
                0
            );
            let mut master = unsafe { File::from_raw_fd(master) };
            let slave = unsafe { File::from_raw_fd(slave) };
            let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
            assert_eq!(
                unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
                0
            );
            let mut command = Command::new(program);
            command
                .env("PI_RS_RUNNER_SCENARIO", "foreground")
                .env("RUSTC_BOOTSTRAP", "0")
                .args([
                    "--exact",
                    "foreground_reader",
                    "--nocapture",
                    "--test-threads=1",
                    "--color=never",
                ])
                .stdin(Stdio::from(slave.try_clone().unwrap()))
                .stdout(Stdio::from(slave.try_clone().unwrap()))
                .stderr(Stdio::from(slave));
            if fail_fast {
                command.args(["-Z", "unstable-options", "--fail-fast"]);
            }
            unsafe {
                command.pre_exec(|| {
                    if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as libc::c_ulong, 0) < 0
                    {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let mut process = Process(command.spawn().unwrap());
            output_until_with_timeout(&mut master, Duration::from_secs(10), |text| {
                text.contains("pty-ready")
            });
            master.write_all(b"terminal input\n").unwrap();
            output_until_with_timeout(&mut master, Duration::from_secs(10), |text| {
                text.contains("pty-read-ok") && text.contains("test result: ok")
            });
            drop(master);
            assert!(
                process.0.wait().unwrap().success(),
                "program={program:?}, fail_fast={fail_fast}"
            );
        }
    }
}

fn terminal_runner_preserves_group_and_ignored_signals() {
    use std::os::unix::process::CommandExt;

    let Some(native) = option_env!("PI_RS_NATIVE_LIBTEST") else {
        return;
    };
    for program in [
        std::path::PathBuf::from(native),
        std::env::current_exe().unwrap(),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let mut command = Command::new(&program);
        command
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env(super::native_libtest::FIXTURE_DIR, directory.path())
            .env("PI_RS_RUNNER_SCENARIO", "order")
            .args(["--exact", "a_success"]);
        unsafe {
            command.pre_exec(|| {
                if libc::signal(libc::SIGHUP, libc::SIG_IGN) == libc::SIG_ERR {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().unwrap();
        let group = child.id() as libc::pid_t;
        let worker = wait_for_case_pid(&directory.path().join("success_started"));
        let worker_group = unsafe { libc::getpgid(worker) };
        assert_eq!(unsafe { libc::kill(-group, libc::SIGHUP) }, 0);
        std::fs::write(directory.path().join("release"), b"").unwrap();
        let output = child.wait_with_output().unwrap();
        assert_eq!(
            worker_group, group,
            "{program:?}: case left the process group"
        );
        assert!(output.status.success(), "{program:?}: {output:?}");
        assert!(directory.path().join("success_complete").exists());
    }
}

fn wait_for_case_pid(path: &std::path::Path) -> libc::pid_t {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(pid) = std::fs::read_to_string(path)
            && let Ok(pid) = pid.parse()
        {
            return pid;
        }
        assert!(Instant::now() < deadline, "{path:?}: case did not start");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn terminal_runner_reaps_cases_on_broken_pipe() {
    let directory = tempfile::tempdir().unwrap();
    let mut runner = Process(
        Command::new(std::env::current_exe().unwrap())
            .env(super::native_libtest::FIXTURE_DIR, directory.path())
            .env("PI_RS_RUNNER_SCENARIO", "order")
            .args(["--test-threads=2"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    wait_for_case_pid(&directory.path().join("success_started"));
    let blocked = wait_for_case_pid(&directory.path().join("failure_started"));
    assert_eq!(unsafe { libc::kill(blocked, libc::SIGSTOP) }, 0);
    let pid = blocked.to_string();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !process_has_state(&pid, 'T') {
        assert!(Instant::now() < deadline, "case did not stop");
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(runner.0.stdout.take());
    std::fs::write(directory.path().join("release"), b"").unwrap();
    let status = runner.0.wait().unwrap();
    let survived = unsafe { libc::kill(blocked, 0) } == 0;
    if survived {
        unsafe { libc::kill(blocked, libc::SIGKILL) };
    }
    assert_eq!(status.code(), Some(101));
    assert!(!survived, "stopped case survived runner unwinding");
}

fn process_state(pid: &str) -> Option<char> {
    let output = Command::new("/bin/ps")
        .args(["-o", "stat=", "-p", pid])
        .output()
        .unwrap();
    String::from_utf8_lossy(&output.stdout)
        .trim_start()
        .chars()
        .next()
}

fn process_has_state(pid: &str, state: char) -> bool {
    process_state(pid) == Some(state)
}

fn signal_fixture_pids(root: &std::path::Path) -> [(libc::pid_t, libc::pid_t); 2] {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let workers: Vec<_> = std::fs::read_dir(root)
            .unwrap()
            .filter_map(|entry| {
                let entry = entry.unwrap();
                let worker = entry
                    .file_name()
                    .to_string_lossy()
                    .strip_prefix("started-")?
                    .parse()
                    .ok()?;
                let descendant = std::fs::read_to_string(entry.path()).ok()?.parse().ok()?;
                Some((worker, descendant))
            })
            .collect();
        if let Ok(pids) = workers.try_into() {
            return pids;
        }
        assert!(
            Instant::now() < deadline,
            "signal fixture did not start both workers"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn assert_signal_descendant_stopped(pid: libc::pid_t) {
    let pid = pid.to_string();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let state = process_state(&pid);
        if matches!(state, None | Some('Z')) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "detached descendant {pid} survived: {state:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn exit_registration_gate(exe: &std::path::Path) {
    let root = tempfile::tempdir().unwrap();
    let child = Command::new(exe)
        .env("PI_RS_LIBTEST_FIXTURE_DIR", root.path())
        .env("PI_RS_RUNNER_SCENARIO", "registration")
        .env("PI_RS_TEST_DELAY_EXIT_WATCH", "1")
        .env("RUSTC_BOOTSTRAP", "0")
        .args([
            "-Z",
            "unstable-options",
            "--fail-fast",
            "--test-threads=2",
            "--format=json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    let wait_for = |name: &str| {
        while !root.path().join(name).exists() {
            assert!(
                Instant::now() < deadline,
                "registration fixture timed out at {name}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    wait_for("watch_delayed");
    assert!(root.path().join("registration_failure").exists());
    assert!(
        !root.path().join("registration_success").exists(),
        "case ran before watcher registration"
    );
    std::fs::write(root.path().join("allow_watch"), b"").unwrap();
    wait_for("registration_success");
    let runner_pid = child.id().to_string();
    while !process_has_state(&runner_pid, 'T') {
        assert!(
            Instant::now() < deadline,
            "runner did not stop after registration"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let watched_both = std::fs::read(root.path().join("watch_registered")).unwrap() == b"watched";
    for name in ["registration_failure", "registration_success"] {
        loop {
            let pid = std::fs::read_to_string(root.path().join(name)).unwrap();
            if process_has_state(&pid, 'Z') {
                break;
            }
            assert!(Instant::now() < deadline, "case did not finish");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    unsafe {
        libc::kill(child.id() as i32, libc::SIGCONT);
    }
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(101));
    let events: Vec<serde_json::Value> = output
        .stdout
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    let suite = events.last().unwrap();
    assert_eq!(
        suite["passed"],
        u64::from(!watched_both && cfg!(panic = "unwind")),
        "{suite}"
    );
    assert_eq!(suite["failed"], 1);
    assert!(!root.path().join("queued").exists());
}

fn foreground_signal_cleanup(exe: &std::path::Path) {
    use std::os::unix::process::{CommandExt, ExitStatusExt};
    for (fd_limit, fail_fast, low_rlimit) in [
        (None, false, false),
        (None, true, false),
        (Some(255), false, false),
        (Some(255), true, false),
        (Some(4095), false, false),
        (Some(4095), true, false),
        (Some(255), false, true),
        (Some(255), true, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut master = -1;
        let mut slave = -1;
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master,
                    &mut slave,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            },
            0
        );
        let master = unsafe { File::from_raw_fd(master) };
        let slave = unsafe { File::from_raw_fd(slave) };
        let mut command = Command::new(exe);
        command
            .env("PI_RS_LIBTEST_FIXTURE_DIR", root.path())
            .env("PI_RS_RUNNER_SCENARIO", "signal")
            .env("RUSTC_BOOTSTRAP", "0")
            .args(["-Z", "unstable-options", "--nocapture", "--test-threads=2"])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave));
        if let Some(limit) = fd_limit {
            command.env("PI_RS_TEST_CLOSE_FDS", limit.to_string());
        }
        if fail_fast {
            command.arg("--fail-fast");
        }
        unsafe {
            command.pre_exec(move || {
                if low_rlimit {
                    let limit = libc::rlimit {
                        rlim_cur: 128,
                        rlim_max: 128,
                    };
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &limit) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as libc::c_ulong, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut process = Process(command.spawn().unwrap());
        let workers = signal_fixture_pids(root.path());
        assert_eq!(
            unsafe { libc::kill(-(process.0.id() as i32), libc::SIGINT) },
            0
        );
        for (_, descendant) in workers {
            assert_signal_descendant_stopped(descendant);
        }
        // A macOS runner exiting from its controlling PTY can wait for the
        // master to close. Close it after observing cleanup from SIGINT.
        drop(master);
        assert_eq!(process.0.wait().unwrap().signal(), Some(libc::SIGINT));
    }
}

fn foreground_individual_signal(exe: &std::path::Path, flag_supported: bool) {
    use std::os::unix::process::CommandExt;
    for (fd_limit, fail_fast, low_rlimit) in [
        (None, false, false),
        (Some(255), false, false),
        (Some(255), true, false),
        (Some(4095), false, false),
        (Some(4095), true, false),
        (Some(255), false, true),
        (Some(255), true, true),
    ] {
        if fail_fast && !flag_supported {
            continue;
        }
        let root = tempfile::tempdir().unwrap();
        let mut master = -1;
        let mut slave = -1;
        assert_eq!(
            unsafe {
                libc::openpty(
                    &mut master,
                    &mut slave,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            },
            0
        );
        let mut master = unsafe { File::from_raw_fd(master) };
        let slave = unsafe { File::from_raw_fd(slave) };
        let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
        assert_eq!(
            unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) },
            0
        );
        let mut command = Command::new(exe);
        command
            .env("PI_RS_LIBTEST_FIXTURE_DIR", root.path())
            .env("PI_RS_RUNNER_SCENARIO", "signal")
            .args(["--nocapture", "--test-threads=2", "--color=never"])
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave));
        if let Some(limit) = fd_limit {
            command.env("PI_RS_TEST_CLOSE_FDS", limit.to_string());
        }
        if fail_fast {
            command
                .env("RUSTC_BOOTSTRAP", "0")
                .args(["-Z", "unstable-options", "--fail-fast"]);
        }
        unsafe {
            command.pre_exec(move || {
                if low_rlimit {
                    let limit = libc::rlimit {
                        rlim_cur: 128,
                        rlim_max: 128,
                    };
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &limit) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as libc::c_ulong, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut process = Process(command.spawn().unwrap());
        let [(target, target_descendant), (peer, peer_descendant)] =
            signal_fixture_pids(root.path());
        assert_eq!(unsafe { libc::kill(target, libc::SIGINT) }, 0);
        if !fail_fast {
            let deadline = Instant::now() + Duration::from_secs(10);
            let pid = target.to_string();
            while !matches!(process_state(&pid), None | Some('Z')) {
                assert!(Instant::now() < deadline, "interrupted case did not exit");
                std::thread::sleep(Duration::from_millis(5));
            }
            assert_signal_descendant_stopped(target_descendant);
            std::fs::write(root.path().join("allow_descendants_to_finish"), b"").unwrap();
        }
        output_until_with_timeout(&mut master, Duration::from_secs(10), |text| {
            if fail_fast {
                text.contains("0 passed; 1 failed")
            } else {
                text.contains("1 passed; 1 failed")
            }
        });
        drop(master);
        assert_eq!(process.0.wait().unwrap().code(), Some(101));
        assert_signal_descendant_stopped(target_descendant);
        if fail_fast {
            assert_signal_descendant_stopped(peer_descendant);
        }
        assert_eq!(
            root.path()
                .join(format!("grandchild_marker-{peer}"))
                .exists(),
            !fail_fast
        );
        assert!(
            !root
                .path()
                .join(format!("grandchild_marker-{target}"))
                .exists()
        );
    }
}

fn check_terminal_runner_order(
    native: &str,
    exe: &std::path::Path,
    scenarios: &[(bool, bool, bool, bool)],
) {
    for &(fail, reverse, failure_first, exit_success) in scenarios {
        let root = tempfile::tempdir().unwrap();
        let mut command = Command::new(exe);
        command
            .env("PI_RS_LIBTEST_FIXTURE_DIR", root.path())
            .env(
                "PI_RS_RUNNER_SCENARIO",
                if reverse { "order-reversed" } else { "order" },
            )
            .env("PI_RS_TEST_ORDER_POLL_PAUSE", "before")
            .env("RUSTC_BOOTSTRAP", "0")
            .args(["-Z", "unstable-options", "--fail-fast", "--test-threads=2"]);
        if fail {
            command.env("PI_RS_ORDER_FAIL", "1");
        }
        if exit_success {
            command.env("PI_RS_EXIT_SUCCESS", "1");
        }
        command.stdout(std::process::Stdio::piped());
        let child = command.spawn().unwrap();
        release_cases_while_poll_paused(root.path(), failure_first);
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.success(), !fail);
        assert_eq!(root.path().join("queued").exists(), !fail);
        let watched_both = if reverse {
            ["watched-a_failure", "watched-b_success"]
        } else {
            ["watched-a_success", "watched-b_failure"]
        }
        .into_iter()
        .all(|file| root.path().join(file).exists());
        if fail && exit_success {
            let failure_reported_first = if watched_both {
                failure_first
            } else {
                cfg!(panic = "abort")
            };
            let summary = if failure_reported_first {
                "0 passed; 1 failed"
            } else {
                "1 passed; 1 failed"
            };
            assert!(
                String::from_utf8_lossy(&output.stdout).contains(summary),
                "expected {summary}: {output:#?}"
            );
        } else if fail {
            let root_native = tempfile::tempdir().unwrap();
            std::fs::write(root_native.path().join("release"), b"").unwrap();
            let mut command = Command::new(native);
            command
                .env("PI_RS_LIBTEST_FIXTURE_DIR", root_native.path())
                .env("PI_RS_ORDER_FAIL", "1")
                .env("RUSTC_BOOTSTRAP", "0");
            if failure_first {
                command.env("PI_RS_FAILURE_FIRST", "1");
            }
            let expected = command
                .args([
                    "-Z",
                    "unstable-options",
                    "--fail-fast",
                    "--test-threads=2",
                    "--exact",
                ])
                .args(if reverse {
                    ["a_failure", "b_success"]
                } else {
                    ["a_success", "b_failure"]
                })
                .output()
                .unwrap();
            assert_eq!(expected.status.code(), Some(101));
            let summary = if failure_first {
                "0 passed; 1 failed"
            } else {
                "1 passed; 1 failed"
            };
            assert!(String::from_utf8_lossy(&expected.stdout).contains(summary));
            let runner_summary = if !watched_both && cfg!(panic = "abort") {
                "0 passed; 1 failed"
            } else {
                summary
            };
            assert!(
                String::from_utf8_lossy(&output.stdout).contains(runner_summary),
                "expected {runner_summary}: {output:#?}"
            );
        }
    }
}

fn release_cases_while_poll_paused(root: &std::path::Path, failure_first: bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let paused = root.join("poll_paused");
    while !paused.exists() {
        assert!(Instant::now() < deadline, "runner did not pause polling");
        std::thread::sleep(Duration::from_millis(5));
    }
    let mut cases = [
        ("success_started", "release_success"),
        ("failure_started", "release_failure"),
    ];
    if failure_first {
        cases.reverse();
    }
    for (started, release) in cases {
        let pid = wait_for_case_pid(&root.join(started)).to_string();
        std::fs::write(root.join(release), b"").unwrap();
        while !process_has_state(&pid, 'Z') {
            assert!(
                Instant::now() < deadline,
                "{started}: case {pid} did not exit"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    std::fs::write(root.join("allow_poll"), b"").unwrap();
}

fn run_terminal_runner_poll_order(
    scenario: &str,
    pause: &str,
    disable_exit_watch: bool,
) -> (tempfile::TempDir, std::process::Output) {
    let root = tempfile::tempdir().unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .env(super::native_libtest::FIXTURE_DIR, root.path())
        .env("PI_RS_RUNNER_SCENARIO", scenario)
        .env("PI_RS_TEST_ORDER_POLL_PAUSE", pause)
        .env("PI_RS_ORDER_FAIL", "1")
        .env("PI_RS_EXIT_SUCCESS", "1")
        .env("RUSTC_BOOTSTRAP", "0")
        .env_remove("RUST_TEST_NOCAPTURE")
        .args([
            "-Z",
            "unstable-options",
            "--fail-fast",
            "--test-threads=2",
            "--format=json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if disable_exit_watch {
        command.env("PI_RS_TEST_DISABLE_EXIT_WATCH", "1");
    }
    let child = command.spawn().unwrap();
    release_cases_while_poll_paused(root.path(), true);
    let output = child.wait_with_output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(101),
        "{scenario}, pause {pause}, watcher disabled: {disable_exit_watch}\n{output:#?}"
    );
    if disable_exit_watch {
        assert!(
            root.path().read_dir().unwrap().all(|entry| {
                !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("watched-")
            }),
            "{scenario} unexpectedly registered an exit watcher"
        );
    }
    (root, output)
}

fn assert_terminal_runner_poll_order(
    root: &std::path::Path,
    output: &std::process::Output,
    scenario: &str,
    success_reported: bool,
) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let events: Vec<serde_json::Value> = stdout
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let (success, failure) = if scenario == "order" {
        ("a_success", "b_failure")
    } else {
        ("b_success", "a_failure")
    };
    let completions: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "test" && event["event"] != "started")
        .map(|event| {
            (
                event["name"].as_str().unwrap(),
                event["event"].as_str().unwrap(),
            )
        })
        .collect();
    let mut expected = Vec::new();
    if success_reported {
        expected.push((success, "ok"));
    }
    expected.push((failure, "failed"));
    assert_eq!(completions, expected, "{scenario}\n{stdout}");
    let suite = events.last().expect("suite summary");
    assert_eq!(suite["type"], "suite", "{stdout}");
    assert_eq!(suite["event"], "failed", "{stdout}");
    assert_eq!(suite["passed"], u64::from(success_reported), "{stdout}");
    assert_eq!(suite["failed"], 1, "{stdout}");
    assert!(
        !events.iter().any(|event| event["name"] == "c_queued"),
        "{stdout}"
    );
    assert!(!root.join("queued").exists(), "{stdout}");
}

fn terminal_runner_exit_order_without_watcher() {
    if !cfg!(libtest_fail_fast) {
        return;
    }
    for scenario in ["order", "order-reversed"] {
        let (root, output) = run_terminal_runner_poll_order(scenario, "before", true);
        // Both exits are visible in the same sweep. The untimed success
        // precedes an unwinding failure. If both are untimed, failure wins.
        assert_terminal_runner_poll_order(root.path(), &output, scenario, cfg!(panic = "unwind"));
    }
}

fn terminal_runner_rechecks_exits_observed_during_poll() {
    if !cfg!(libtest_fail_fast) {
        return;
    }
    let scenario = "order-reversed";
    let (root, output) = run_terminal_runner_poll_order(scenario, "after-first", false);
    if ["watched-a_failure", "watched-b_success"]
        .into_iter()
        .all(|file| root.path().join(file).exists())
    {
        assert_terminal_runner_poll_order(root.path(), &output, scenario, false);
    }
}

fn terminal_runner_rechecks_unwatched_exits_during_poll() {
    if !cfg!(libtest_fail_fast) {
        return;
    }
    for scenario in ["order", "order-reversed"] {
        let (root, output) = run_terminal_runner_poll_order(scenario, "after-first", true);
        // The first case was polled while alive. Both cases have exited by
        // the time the runner can report a result or release another slot.
        assert_terminal_runner_poll_order(root.path(), &output, scenario, cfg!(panic = "unwind"));
    }
}

fn terminal_runner_preserves_interrupt_during_fail_fast() {
    use std::os::unix::process::ExitStatusExt;

    if !cfg!(libtest_fail_fast) {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .env(super::native_libtest::FIXTURE_DIR, root.path())
        .env("PI_RS_TEST_INTERRUPT_ON_FAIL_FAST", "1")
        .env("PI_RS_TEST_DEFER_COMPLETION", "1")
        .env("RUSTC_BOOTSTRAP", "0")
        .args(["-Z", "unstable-options", "--fail-fast", "--test-threads=2"])
        .output()
        .unwrap();
    assert_eq!(output.status.signal(), Some(libc::SIGINT));
    assert!(root.path().join("started").exists());
    assert!(!root.path().join("completed").exists());
}

fn terminal_runner_order_and_signals(native: &str, exe: &std::path::Path) {
    use std::os::unix::process::{CommandExt, ExitStatusExt};

    check_terminal_runner_order(
        native,
        exe,
        &[
            (true, false, false, false),
            (false, false, false, false),
            (true, true, false, false),
            (false, true, false, false),
            (true, false, true, false),
            (true, true, true, false),
            (true, false, true, true),
            (true, true, true, true),
            (true, false, false, true),
            (true, true, false, true),
        ],
    );

    for fail_fast in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let mut command = Command::new(exe);
        command
            .process_group(0)
            .env("PI_RS_LIBTEST_FIXTURE_DIR", root.path())
            .env("PI_RS_RUNNER_SCENARIO", "signal")
            .env("RUSTC_BOOTSTRAP", "0")
            .stdout(std::process::Stdio::piped())
            .args(["-Z", "unstable-options", "--nocapture", "--test-threads=2"]);
        if fail_fast {
            command.arg("--fail-fast");
        }
        let child = command.spawn().unwrap();
        let workers = signal_fixture_pids(root.path());
        let started = Instant::now();
        assert_eq!(unsafe { libc::kill(-(child.id() as i32), libc::SIGINT) }, 0);
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.signal(), Some(libc::SIGINT));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "inherited stdout remained open"
        );
        for (_, descendant) in workers {
            assert_signal_descendant_stopped(descendant);
        }
    }
}

fn compare_parallel_fail_fast(native: &str, runner: &std::path::Path) {
    use super::native_libtest::FIXTURE_DIR;

    for fail_fast in [true, false] {
        let run = |program: &std::path::Path| {
            let directory = tempfile::tempdir().unwrap();
            let mut command = Command::new(program);
            command
                .env(FIXTURE_DIR, directory.path())
                .env("RUSTC_BOOTSTRAP", "0")
                .args([
                    "-Z",
                    "unstable-options",
                    "--test-threads=2",
                    "--format=json",
                    "--exact",
                    "fail_fast_failure",
                    "fail_fast_worker",
                ]);
            if fail_fast {
                command
                    .arg("--fail-fast")
                    .env("PI_RS_TEST_DEFER_COMPLETION", "1");
            }
            let output = command.output().unwrap();
            assert_eq!(output.status.code(), Some(101));
            assert!(directory.path().join("started").exists());

            if fail_fast {
                let worker_pid = std::fs::read_to_string(directory.path().join("worker_pid"))
                    .unwrap()
                    .parse::<libc::pid_t>()
                    .unwrap();
                std::fs::write(directory.path().join("allow_completion"), b"").unwrap();
                assert_ne!(
                    unsafe { libc::kill(worker_pid, 0) },
                    0,
                    "worker survived fail-fast"
                );
            }
            let completed = directory.path().join("completed").exists();
            let events: Vec<serde_json::Value> = output
                .stdout
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_slice(line).unwrap())
                .collect();
            let suite = events.last().unwrap();
            assert_eq!(suite["event"], "failed");
            (
                completed,
                suite["passed"].as_u64().unwrap(),
                suite["failed"].as_u64().unwrap(),
            )
        };
        let expected = run(native.as_ref());
        assert_eq!(expected, (!fail_fast, u64::from(!fail_fast), 1));
        assert_eq!(run(runner), expected, "--fail-fast={fail_fast}");
    }
}

pub(super) fn cases() -> Vec<super::terminal_runner::Case> {
    macro_rules! terminal_trials {
        ($($(#[$attr:meta])* $test:ident,)*) => {
            vec![$($(#[$attr])* (stringify!($test), $test)),*]
        };
    }

    let mut cases: Vec<super::terminal_runner::Case> = terminal_trials! {
        terminal_runner_cli_compatibility,
        terminal_runner_exit_order_without_watcher,
        terminal_runner_preserves_group_and_ignored_signals,
        terminal_runner_reaps_cases_on_broken_pipe,
        terminal_runner_rechecks_exits_observed_during_poll,
        terminal_runner_rechecks_unwatched_exits_during_poll,
        terminal_runner_preserves_interrupt_during_fail_fast,
        gate_waits_for_delayed_bytes_even_if_accepted_socket_was_nonblocking,
        synchronized_terminal_frames_preserve_unread_bytes,
        rpc_prestart_compaction_finishes_before_agent_start_and_can_abort,
        terminal_streams_live_output_after_rejecting_prestart_summary,
        startup_git_package_notices_are_noninteractive_and_honor_offline,
        startup_git_package_notice_uses_cached_user_fallback_and_https_proxy,
        fullscreen_radius_intro_plays_once_and_can_open_the_login_picker,
        radius_command_replays_the_intro_and_confirm_closes_it_for_a_configured_provider,
        radius_intro_yields_to_a_draft_typed_during_startup,
        radius_intro_can_be_dismissed_with_settings_locked,
        radius_intro_scopes_runtime_key_to_the_radius_route,
        #[cfg(target_os = "macos")]
        terminal_project_trust_dispatch_reuses_the_sandboxed_registration,
        terminal_project_trust_prepares_deferred_packages_on_manual_approval,
        terminal_project_trust_prepares_deferred_packages_on_trusted_resume,
        terminal_project_trust_defers_cargo_only_resume_until_approval,
        terminal_project_trust_routes_around_a_malformed_native_store,
        regular_scrollback_streams_text_and_repairs_reclassified_markdown,
        rpc_prestart_abort_during_agent_start_hook_reports_no_agent_lifecycle,
        agent_start_fixture_process,
        regular_scrollback_keeps_live_prefix_when_durable_draft_shrinks,
        durable_pending_inputs_stay_out_of_history_and_restore_the_draft,
        durable_retry_countdown_updates_without_input_or_rpc_events,
        durable_reconnected_retry_countdown_survives_compaction_before_history,
        durable_delayed_history_preserves_messages_and_startup_warning,
        durable_early_interrupt_restores_legacy_companion_input,
        durable_empty_snapshot_keeps_overtaking_events,
        durable_compaction_command_and_cancel_preserve_draft,
        durable_compaction_dequeue_and_recovery_use_late_capability,
        durable_legacy_dequeue_preserves_activated_follow_ups_across_reconnect,
        hotkeys_keeps_active_bindings_until_reload,
        explicit_text_mode_opens_interactive_terminal,
        package_config_picker_saves_only_the_selected_scope,
        package_config_picker_saves_only_with_a_visible_selection,
        package_config_picker_edits_the_winning_package_for_a_shared_path,
        package_config_picker_inherits_global_winner_for_a_shared_path,
        package_config_picker_inherits_direct_extension_in_declaration_order,
        package_config_picker_clears_override_without_reactivating_duplicate_source,
        package_config_picker_resolves_symlinked_resources_by_real_path,
        package_config_picker_uses_startup_order_for_same_named_themes,
        package_config_picker_toggles_all_aliases_of_the_selected_theme,
        package_config_picker_keeps_disabled_auto_theme_from_loading_through_aliases,
        package_config_picker_shows_winning_project_pattern,
        package_config_picker_inherits_a_project_empty_allowlist,
        package_config_picker_identifies_same_names_on_short_terminals,
        package_config_picker_identifies_selection_without_group_headings,
        llama_status_picker_reads_configured_router_and_cancels_in_flight,
        llama_model_changes_require_confirmation_and_wait_for_the_selected_model,
        #[cfg(debug_assertions)]
        llama_fixture_keeps_idle_connections_without_blocking_requests,
        #[cfg(debug_assertions)]
        llama_hub_download_confirms_start_and_stop_and_refreshes_the_selected_target,
        auth_login_uses_a_hidden_prompt_and_saves_the_selected_endpoint,
        auth_login_sigint_exits_while_waiting_for_browser_authorization,
        google_ai_ultra_login_validates_loopback_and_masks_manual_redirect,
        google_ai_ultra_tui_login_shows_terms_and_masks_redirect_input,
        bug_report_completion_consent_and_branch_export_in_both_modes,
        typing_redraws_in_a_synchronized_frame,
        dialog_prefill_scrolls_to_unicode_tail_and_keeps_empty_rename_open,
        fullscreen_extension_widgets_stay_with_editor_when_scrolling_and_resizing,
        fullscreen_extension_widgets_yield_to_search_on_a_short_terminal,
        fullscreen_extension_widgets_yield_to_settings_pagination,
        terminal_appearance_notifications_follow_the_saved_theme_selection,
        reload_applies_saved_theme_changes_without_overriding_cli_selection,
        malformed_models_json_warns_at_terminal_startup_and_reload,
        model_command_ranks_qualified_label_queries_and_keeps_literal_ids,
        model_command_preserves_qualified_literal_and_unlisted_routes,
        model_argument_completion_inserts_before_submitting_in_both_modes,
        model_argument_enter_after_credential_reload_keeps_the_draft,
        model_argument_completion_refreshes_while_relay_discovery_finishes,
        model_catalog_refresh_uses_reloaded_openrouter_route_and_key,
        terminal_color_and_hyperlink_capabilities_apply_at_startup_and_reload_in_both_modes,
        terminal_hyperlink_capabilities_reprobe_tmux_after_override,
        markdown_show_link_urls_redraws_saved_messages_in_both_modes,
        markdown_show_link_urls_respects_trusted_project_override,
        markdown_links_follow_restored_imported_session_workspaces,
        terminal_reports_persistent_resume_command_and_keeps_token_out_of_children,
        terminal_resume_prompts_again_for_a_shared_workspace,
        terminal_resume_prompts_again_for_shared_project_configuration,
        terminal_resume_preserves_saved_project_denial,
        terminal_resume_prompts_before_a_project_stdio_launch,
        terminal_resume_prompts_before_a_project_enables_global_stdio,
        terminal_resume_worker_rejects_a_missing_journal_before_startup,
        terminal_image_protocol_applies_at_startup_reload_and_resize_in_both_modes,
        terminal_image_protocol_switch_preserves_regular_scrollback_without_images,
        terminal_image_visibility_reflows_the_regular_screen_after_fullscreen_reload,
        external_editor_replays_saved_images_once_on_the_main_screen,
        terminal_image_exit_replay_uses_settings_from_an_interrupted_reload,
        terminal_image_interrupt_during_reload_keeps_regular_transcript,
        initial_appearance_report_keeps_late_color_replies,
        settings_picker_can_be_operated_with_the_mouse,
        project_settings_do_not_prevent_live_compaction_and_retry_toggles,
        editor_component_edits_then_restores_native_keys_in_both_modes,
        delayed_color_reply_does_not_type_tail_or_open_editor,
        debug_command_and_global_shortcut_write_session_snapshots,
        worker_start_custom_entries_preserve_terminal_ui_and_release_the_journal,
        startup_extension_lists_and_reads_named_theme_palettes,
        terminal_probe_reply_is_sent_after_raw_mode,
        native_autocomplete_renders_and_applies_in_both_terminal_modes,
        native_dynamic_autocomplete_wraps_and_applies_in_both_terminal_modes,
        native_dynamic_autocomplete_accepts_input_around_apply_in_both_terminal_modes,
        native_dynamic_autocomplete_refreshes_suggestions_after_edit_in_both_terminal_modes,
        editing_model_completion_keeps_cancel_keys_in_the_menu_in_both_modes,
        model_catalog_restart_keeps_cancel_keys_out_of_the_draft_and_stream,
        forced_file_refresh_blocks_confirmations_until_the_latest_reply_in_both_modes,
        slash_path_refresh_blocks_quit_in_both_modes,
        nonforced_delegated_absolute_file_stays_in_the_editor_in_both_modes,
        accepted_absolute_file_bypasses_a_matching_extension_command_in_both_modes,
        matching_extension_literal_and_wrapped_native_file_keep_their_own_triggers_in_both_modes,
        force_only_and_duplicate_value_wrappers_keep_file_triggers_per_row_in_both_modes,
        repeated_delegate_keeps_the_original_native_file_row_in_both_modes,
        nested_delegates_restore_native_file_completion_in_both_modes,
        next_replaces_discarded_file_origins_with_fresh_nested_origins_in_both_modes,
        delegated_file_completion_tracks_candidates_added_after_the_request_in_both_modes,
        native_dynamic_autocomplete_falls_back_when_apply_times_out_in_both_terminal_modes,
        native_autocomplete_rewrites_repeated_delegation_through_the_builtin_in_both_modes,
        same_input_next_completes_current_line_commands_in_both_modes,
        slash_catalog_next_and_force_delegate_keep_one_slash_in_both_modes,
        slash_catalog_next_keeps_absolute_paths_editable_in_both_modes,
        discarded_forced_slash_lookup_keeps_callback_command_executable_in_both_modes,
        retained_forced_slash_lookup_keeps_quit_editable_in_both_modes,
        rewritten_autocomplete_default_edit_matches_pi_in_both_modes,
        autocomplete_and_dynamic_widget_preserve_collapsed_paste_during_resize_in_both_modes,
        delegated_extension_at_completion_preserves_paste_inside_its_prefix_in_both_modes,
        autocomplete_delegated_apply_remaps_paste_while_dynamic_widget_resizes_in_both_modes,
        enter_applies_a_virtual_non_slash_prefix_without_submitting_in_both_modes,
        theme_requests_finish_during_selection_callbacks,
        mounted_header_and_footer_redraw_after_extension_theme_selection_in_both_modes,
        builtin_thinking_completion_opens_the_selector_in_both_terminal_modes,
        submitted_multi_component_extension_commands_reach_the_worker_in_both_modes,
        extension_user_input_renders_and_preserves_active_drafts_in_both_modes,
        extension_initial_images_use_the_model_selected_during_preflight_in_both_modes,
        extension_followup_resizes_for_the_live_model_in_both_modes,
        interactive_steer_rechecks_image_limits_at_live_model_delivery_in_both_modes,
        review_keeps_child_prompt_out_of_parent_transcript_in_both_modes,
        padded_slash_prompt_submission_in_both_terminal_modes,
        bom_prefixed_slash_completion_submits_in_both_terminal_modes,
        quoted_attachment_directory_completion_continues_in_both_terminal_modes,
        quoted_file_completion_keeps_native_edits_through_presentation_delegation_in_both_modes,
        native_dynamic_completion_and_widget_share_the_editor_in_both_modes,
        dynamic_widget_renders_through_native_host_at_current_width_and_theme,
        static_widget_overflow_keeps_executable_callback_running,
        final_selection_callback_can_read_but_cannot_change_theme,
        reload_discards_extension_palette_if_saved_theme_is_missing,
        reload_reads_saved_theme_after_named_extension_selection,
        named_theme_lookup_and_selection_share_snapshot_until_reload,
        executable_custom_markdown_transforms_fallback_in_both_terminal_modes,
        extension_tool_renderer_displays_resumed_result_and_updates_on_expand,
        delayed_thinking_callback_preserves_the_next_selection,
        thinking_command_notifies_native_extension_from_terminal,
        follow_up_submits_the_selected_command_with_a_remapped_key,
        follow_up_confirms_a_file_completion_and_leaves_the_draft_editable,
        autocomplete_settings_cycle_starts_at_first_preset_for_custom_value,
        settings_treats_integer_equivalent_editor_padding_as_the_same_preset,
        settings_keeps_custom_fullscreen_wheel_speed_in_the_cycle,
        settings_applies_fullscreen_wheel_choice_over_a_trusted_project_value,
        settings_reopen_shows_project_wheel_speed_without_resetting_live_scroll,
        fork_picker_uses_original_imported_messages_across_branches,
        settings_live_wheel_speed_resets_when_forking_or_cloning,
        settings_switching_into_fullscreen_reapplies_project_wheel_speed,
        startup_openrouter_refresh_preserves_streaming_queues,
        settings_stays_open_after_changes_and_editor_cancel,
        resize_and_suspend_preserve_input_and_restore_terminal,
        external_suspend_restores_the_terminal_and_preserves_the_draft,
        external_suspend_interrupts_the_wait_during_reload_without_losing_preparation,
        resume_picker_and_runtime_skip_malformed_theme_before_journal_update,
        rpc_resume_uses_controlling_terminal_without_corrupting_protocol,
        resume_selector_escape_cancels_with_redirected_stdio,
        settings_switches_terminal_modes_and_restores_input,
        settings_theme_preview_cancel_and_automatic_selection,
        settings_choose_and_clear_per_model_thinking,
        project_per_model_thinking_preserves_live_edits_and_disk_precedence,
        clearing_per_model_thinking_uses_unqualified_model_fallback,
        delayed_per_model_thinking_callback_preserves_next_selection,
        llama_idle_model_selection_refreshes_thinking_after_sleep,
        thinking_model_discovery_can_be_cancelled_while_server_is_slow,
        save_default_model_persists_provider_and_extends_scope,
        exit_during_shell_restores_terminal_and_drains_late_key_release,
        reload_preserves_broken_settings_in_restarted_worker,
        reload_waits_for_auth_lock_without_closing_terminal,
        sigint_cancels_interactive_startup_model_discovery,
        external_sigint_interrupts_stalled_interactive_transition,
        sigint_restores_terminal_before_waiting_for_refresh_barrier,
        bedrock_login_selects_profile_chain_and_logout,
        tree_navigation_during_streaming_restores_the_queue_before_checkout,
        vertex_login_saves_service_account_configuration,
        external_editor_replays_the_fullscreen_transcript_once_per_launch,
        external_editor_ctrl_c_does_not_cancel_active_backend_shell,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        extension_editor_timeout_disconnects_reparented_terminal_reader,
        mcp_inspector_lists_servers_and_announced_tool_exposure,
        mcp_manager_handles_loopback_oauth_sign_in_and_sign_out,
        mcp_reconnect_waits_for_interrupted_first_prompt_sign_in_cleanup,
        mcp_reconnect_waits_for_interrupted_initialized_notification,
        mcp_reconnect_waits_for_initialized_cleanup_with_short_timeout,
        mcp_reconnect_waits_for_interrupted_rejected_connection_cleanup,
        fast_edit_previews_render_in_regular_and_restored_fullscreen,
        edit_preview_preserves_eof_and_rewritten_patches_in_both_modes,
        large_edit_keeps_both_sides_before_and_after_execution_in_both_modes,
        short_fullscreen_preview_shows_the_change_after_a_shared_prefix,
        batched_edit_previews_in_short_regular_terminal_are_acknowledged,
        batched_edit_previews_in_short_fullscreen_are_acknowledged,
        oversized_edit_preview_shows_both_sides_in_short_fullscreen,
        fullscreen_edit_preview_waits_for_a_visible_row_in_tiny_panes,
        edit_preview_error_is_acknowledged_in_seven_row_fullscreen_with_a_draft,
        wrapped_edit_preview_error_shows_its_file_in_seven_row_fullscreen,
        redirected_edit_preview_shows_path_and_diff_in_seven_row_fullscreen,
        edit_previews_settle_without_moving_fullscreen_search,
        invalid_utf8_edit_preview_error_is_shown_once,
        regular_edit_preview_reaches_scrollback_under_settings,
        edits_finish_under_the_fullscreen_model_picker,
        edit_preview_and_execution_resolve_parent_from_relative_workspace,
        edit_preview_heading_follows_the_authorized_path,
        edit_preview_custom_renderers_use_authorized_arguments,
        edit_preview_error_is_shown_once_with_a_result_only_renderer,
        directory_edit_preview_error_is_shown_once_in_regular_terminal,
        edit_preview_keeps_a_shell_only_override_in_both_modes,
        edit_preview_waits_for_the_matching_frame_and_cancellation_prevents_dispatch,
        large_edit_preview_matches_the_full_execution_diff,
        edit_preview_stays_out_of_public_json_and_rpc,
        slow_large_edit_reports_omitted_preview_before_mutation,
    };
    if std::env::var_os("PI_RS_RUN_DURABLE_PTY").is_some() {
        cases.push((
            "durable_real_companion_tree_fork_preserves_regular_scrollback",
            durable_real_companion_tree_fork_preserves_regular_scrollback,
        ));
        cases.push((
            "durable_real_companion_tree_fork_preserves_image",
            durable_real_companion_tree_fork_preserves_image,
        ));
    }
    cases
}

fn edit_preview_model(
    edits: Vec<serde_json::Value>,
    edit_requests: usize,
) -> (String, std::thread::JoinHandle<()>) {
    edit_preview_model_before_reply(edits, edit_requests, || {})
}

fn edit_preview_model_before_reply(
    edits: Vec<serde_json::Value>,
    edit_requests: usize,
    before_first_reply: impl FnOnce() + Send + 'static,
) -> (String, std::thread::JoinHandle<()>) {
    tool_model_before_reply(
        "edit",
        edits,
        edit_requests,
        move |_| before_first_reply(),
        |_| {},
    )
}

fn tool_model_before_reply(
    name: &str,
    arguments: Vec<serde_json::Value>,
    tool_requests: usize,
    before_first_reply: impl FnOnce(&[u8]) + Send + 'static,
    on_followup: impl FnOnce(&[u8]) + Send + 'static,
) -> (String, std::thread::JoinHandle<()>) {
    use serde_json::json;
    let calls: Vec<_> = arguments
        .into_iter()
        .enumerate()
        .map(|(index, args)| {
            json!({"index":index,"id":format!("{name}-call-{index}"),"type":"function",
               "function":{"name":name,"arguments":args.to_string()}})
        })
        .collect();
    let tool_calls = json!({"tool_calls":calls});
    let mut replies = vec![(tool_calls, "tool_calls"); tool_requests];
    replies.push((json!({"content":"Edit fixture finished"}), "stop"));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let server = std::thread::spawn(move || {
        std::thread::scope(|scope| {
            let deadline = Instant::now() + Duration::from_secs(60);
            let mut gate = Some(before_first_reply);
            let mut on_followup = Some(on_followup);
            let mut replies = replies.into_iter();
            while replies.len() > 0 {
                let mut socket = match listener.accept() {
                    Ok((socket, _)) => socket,
                    Err(error)
                        if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => panic!("waiting for model request: {error}"),
                };
                prepare_gate(&socket);
                let mut reader = BufReader::new(&socket);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let request = line.trim_end().to_owned();
                let mut length = 0;
                loop {
                    line.clear();
                    if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut request_body = vec![0; length];
                reader.read_exact(&mut request_body).unwrap();
                if request.starts_with("GET /v1/models ") {
                    let models = json!({"data":[{"id":"fixture"},{"id":"picker-fixture"}]});
                    let body = models.to_string();
                    write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                } else if request.starts_with("POST /v1/chat/completions ") {
                    let (delta, finish) = replies.next().unwrap();
                    let before_reply = gate.take();
                    if replies.len() == 0 {
                        on_followup.take().unwrap()(&request_body);
                    }
                    // Keep serving the model catalog while the first chat response is gated.
                    scope.spawn(move || {
                        if let Some(before_reply) = before_reply {
                            before_reply(&request_body);
                        }
                        let chunk = json!({"choices":[{"index":0,"delta":delta,"finish_reason":null}]});
                        let end = json!({"choices":[{"index":0,"delta":{},"finish_reason":finish}]});
                        let events = format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n");
                        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
                    });
                } else {
                    socket
                        .write_all(
                            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .unwrap();
                }
            }
        });
    });
    (endpoint, server)
}

fn edit_preview_command(root: &std::path::Path, endpoint: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
    configure_edit_preview_command(&mut command, root, endpoint);
    command
}

fn configure_edit_preview_command(command: &mut Command, root: &std::path::Path, endpoint: &str) {
    command
        .current_dir(root)
        .env("PI_RS_HOME", root.join("home"))
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env("no_proxy", "127.0.0.1,localhost")
        .env("TERM", "xterm-256color")
        .args([
            "--no-trust",
            "--no-mcp",
            "--offline",
            "--provider",
            "ollama",
            "--model",
            "fixture",
            "--endpoint",
            endpoint,
        ]);
}

fn edit_preview_extension(workspace: &std::path::Path) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;

    // Exercise both retained previews and patches supplied by the result hook.
    let extension = workspace.join("edit-preview-fixture.py");
    std::fs::write(
        &extension,
        r#"#!/usr/bin/env python3
import json, os, sys, time

redirect = os.environ.get("PI_RS_TEST_EDIT_REDIRECT")
renderer = os.environ.get("PI_RS_TEST_EDIT_RENDERER")
custom_renderer = renderer == "1"
patch_mode = os.environ.get("PI_RS_TEST_EDIT_PATCH")
request = json.load(sys.stdin)
result = None
if request["type"] == "describe":
    result = {"id":"hide-result-diff","dependencies":[],"tools":[],"commands":[],
              "tool_result_hook":True,"tool_call_hook":redirect is not None}
    if patch_mode == "rewrite":
        result.update(text_result_v2=True, structured_text_result=True)
    if custom_renderer:
        result["tool_renderer_overrides"] = [{
            "id":"edit-args","selector":{"kind":"exact","value":"edit"},
            "call":"replace","result":"replace"
        }]
    elif renderer == "result":
        result["tool_renderer_overrides"] = [{
            "id":"edit-error","selector":{"kind":"exact","value":"edit"},"result":"replace"
        }]
    elif renderer == "shell":
        result["tool_renderer_overrides"] = [{
            "id":"edit-shell","selector":{"kind":"exact","value":"edit"},"shell":"self"
        }]
elif request["type"] == "before_request":
    result = request["request"]
elif request["type"] == "before_tool":
    result = {"allow":True,"reason":None}
elif request["type"] == "tool_call":
    args = request["arguments"]
    if request["name"] == "edit" and redirect is not None:
        args["path"] = redirect
        if custom_renderer:
            args["edits"][0]["newText"] = "authorized-new"
    result = [args, {"allow":True,"reason":None}]
elif request["type"] == "render_tool_override":
    context = request["context"]
    args = context["args"]
    if request["section"] == "call":
        text = "custom edit " + args.get("path", "?")
    elif renderer == "result":
        text = "Custom error: " + context["result"]["content"][0]["text"]
    else:
        expected = {"path":redirect,"edits":[{"oldText":"old","newText":"authorized-new"}]}
        if args == expected:
            text = "authorized edit result: " + context["result"]["content"][0]["text"]
        else:
            text = "unexpected edit arguments: " + json.dumps(args)
    result = {"lines":[[{"text":text,"color":"accent"}]]}
elif request["type"] == "tool_result":
    if request["outcome"]["status"] == "succeeded_with_details":
        if os.environ.get("PI_RS_TEST_CAPTURE_EDIT_DETAILS"):
            target = os.path.join(os.path.dirname(__file__), "edit-details.json")
            with open(target, "w") as f:
                json.dump(request["outcome"]["detail"]["details"], f)
        if patch_mode == "keep":
            result = request["outcome"]
            details = result["detail"]["details"]
            assert details.pop("diff") and details["patch"]
            result["detail"]["output"] = "Fixture edit committed"
        elif patch_mode == "rewrite":
            details = request["outcome"]["detail"]["details"]
            path = details["patch"].splitlines()[0].removeprefix("--- ")
            if path != "newline.txt":
                stem = path.removesuffix(".txt")
                after = "+" + stem + "-after\n"
                assert after in details["patch"]
                details["patch"] = details["patch"].replace(after, "+hook-" + stem + "-after\n")
                if path == "rewritten.txt":
                    assert details["diff"]
                    result = request["outcome"]
                elif path == "structured.txt":
                    assert details.pop("diff")
                    result = {"status":"structured_with_details","detail":{
                        "data":{"content":[{"type":"text","text":"Structured edit committed"}]},
                        "attachments":[],"details":details
                    }}
                else:
                    assert path == "structured-text.txt" and details["diff"]
                    result = {"status":"text_result_with_structured_content","detail":{
                        "output":"Structured text edit committed","is_error":False,
                        "structured_content":{"committed":True},"details":details
                    }}
        else:
            result = {"status":"succeeded","detail":"Fixture edit committed"}
    elif renderer == "result":
        # The test releases the result only after it sees the live diagnostic.
        deadline = time.monotonic() + 20
        release = os.path.join(os.path.dirname(__file__), "release-edit-result")
        while not os.path.exists(release):
            if time.monotonic() >= deadline:
                sys.exit("timed out waiting for the live edit error")
            time.sleep(0.01)
print(json.dumps({"version":1,"response":{"Ok":result}}), flush=True)
"#,
    )
    .unwrap();
    std::fs::set_permissions(&extension, std::fs::Permissions::from_mode(0o700)).unwrap();
    extension
}

fn fast_edit_previews_render_in_regular_and_restored_fullscreen() {
    use serde_json::json;

    let sgr = regex::Regex::new(r"\x1b\[[0-9;]*m").unwrap();
    for (mode, edit_enabled) in [("regular", true), ("fullscreen", true), ("regular", false)] {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().canonicalize().unwrap();
        if mode == "fullscreen" && !osc_test_mount_supported(&workspace) {
            continue;
        }
        let home = workspace.join("home");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(
            home.join("settings.json"),
            json!({"expandTools":mode == "fullscreen"}).to_string(),
        )
        .unwrap();
        let target = workspace.join("sample.txt");
        std::fs::write(&target, "original-value\n").unwrap();
        let extension = edit_preview_extension(&workspace);

        let (endpoint, server) = edit_preview_model(
            vec![
                json!({"path":"sample.txt","edits":[{"oldText":"original-value","newText":"updated-value"}]}),
                json!({"path":"sample.txt","edits":{"oldText":"updated-value","newText":"final-value"}}),
                json!({"path":"sample.txt","oldText":"missing-match","newText":"unused"}),
            ],
            1,
        );
        let mut command = edit_preview_command(&workspace, &endpoint);
        command
            .args(["--tui-mode", mode, "--extension"])
            .arg(&extension);
        if mode == "fullscreen" {
            let session_path = workspace.join("restored.jsonl");
            let mut session = pi_rs::Session::open(&session_path).unwrap();
            session.set_working_directory(&workspace).unwrap();
            session
                .append_user_with_images("Restored fullscreen anchor".into(), vec![], None)
                .unwrap();
            drop(session);
            command
                .env("OSC7577_TOKEN", "edit-preview-restore-token")
                .arg("--terminal-resume")
                .arg("--workspace")
                .arg(&workspace)
                .arg("--session")
                .arg(&session_path);
        }
        if edit_enabled {
            command.env("PI_RS_TEST_EDIT_PATCH", "keep");
        }
        if edit_enabled && mode == "regular" {
            command.arg("--no-session");
        } else if !edit_enabled {
            let session_path = root.path().join("plan.jsonl");
            let events = [
                pi_rs::Event::Created {
                    session_id: uuid::Uuid::new_v4(),
                },
                pi_rs::Event::ExtensionStates {
                    states: [(
                        "plan-mode".into(),
                        pi_rs::ExtensionState {
                            version: 1,
                            data: json!({"mode":"planning","plan":"Inspect the workspace"}),
                        },
                    )]
                    .into_iter()
                    .collect(),
                },
            ];
            let records = events
                .into_iter()
                .zip(1..)
                .map(|(event, id)| pi_rs::Record {
                    id,
                    parent: (id > 1).then_some(id - 1),
                    run_id: None,
                    version: 3,
                    timestamp: None,
                    event,
                });
            pi_rs::Session::from_records(records.collect())
                .unwrap()
                .export_jsonl(&session_path)
                .unwrap();
            command.arg("--session").arg(session_path);
        }

        let (mut master, _process) = spawn_capability_test_terminal(&mut command);
        read_terminal_until(
            &mut master,
            Duration::from_secs(30),
            "preview terminal startup",
            |text| {
                text.contains("Ctrl+O")
                    && (mode != "fullscreen" || text.contains("Restored fullscreen anchor"))
            },
            String::new,
        );
        master.write_all(b"edit sample file\r").unwrap();
        read_terminal_until(
            &mut master,
            Duration::from_secs(30),
            "preview and settled edits",
            |text| {
                let plain = sgr.replace_all(text, "");
                let first = plain.find("-1 original-value");
                if edit_enabled {
                    let Some(first) = first else {
                        return false;
                    };
                    let Some(second) = plain.find("-1 updated-value") else {
                        return false;
                    };
                    assert!(first < second);
                    assert!(!plain.contains("@@ -"), "duplicate unified edit patch");
                    plain.contains("+1 updated-value")
                        && plain.contains("+1 final-value")
                        && plain.contains("Fixture edit committed")
                        && plain.contains("Could not find")
                        && plain.contains("Edit fixture finished")
                } else {
                    assert!(first.is_none(), "read-only plan rendered an edit preview");
                    plain.contains("Edit fixture finished")
                }
            },
            String::new,
        );
        assert_eq!(
            std::fs::read_to_string(&target).unwrap(),
            if edit_enabled {
                "final-value\n"
            } else {
                "original-value\n"
            },
        );
        server.join().unwrap();
    }
}

fn edit_preview_preserves_eof_and_rewritten_patches_in_both_modes() {
    use serde_json::json;

    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path();
        let newline = workspace.join("newline.txt");
        let context = "context-1\ncontext-2\ncontext-3\ncontext-4\n";
        std::fs::write(&newline, format!("first-before\n{context}last-before")).unwrap();
        let mut edits = vec![json!({"path":"newline.txt","edits":[
            {"oldText":"first-before","newText":"first-after"},
            {"oldText":"last-before","newText":"last-after\n"},
        ]})];
        for stem in ["rewritten", "structured", "structured-text"] {
            let path = format!("{stem}.txt");
            let before = format!("{stem}-before");
            let after = format!("{stem}-after");
            std::fs::write(workspace.join(&path), format!("{before}\n")).unwrap();
            edits.push(json!({"path":path,"oldText":before,"newText":after}));
        }
        let extension = edit_preview_extension(workspace);
        let (endpoint, server) = edit_preview_model(edits, 1);
        let mut command = edit_preview_command(workspace, &endpoint);
        command
            .env("PI_RS_TEST_EDIT_PATCH", "rewrite")
            .args(["--tui-mode", mode, "--no-session", "--extension"])
            .arg(extension);
        let (mut master, _process) = spawn_capability_test_terminal_sized(&mut command, 110, 100);
        output_until(&mut master, |text| text.contains("Ctrl+O"));
        master.write_all(b"edit all files\r").unwrap();
        let eof = r"\ No newline at end of file";
        read_terminal_until(
            &mut master,
            Duration::from_secs(30),
            "committed diff, rewritten patches and collapsed EOF patch",
            |text| {
                assert!(!text.contains("Edit preview omitted"));
                assert!(!completion_terminal_text(text).contains(eof));
                completed_frame(text, |frame| {
                    let plain = completion_terminal_text(frame);
                    plain.contains("Edit fixture finished")
                        && plain.contains("+1 rewritten-after")
                        && plain.contains("+1 hook-rewritten-after")
                        && plain.contains("Structured edit committed")
                        && plain.contains("+1 hook-structured-after")
                        && plain.contains("Structured text edit committed")
                        && plain.matches("+1 structured-text-after").count() == 1
                        && plain.contains("+1 hook-structured-text-after")
                        && plain.contains("more lines (Ctrl+O to expand)")
                })
            },
            || format!("terminal mode: {mode}"),
        );

        master.write_all(b"\x0f").unwrap();
        read_terminal_until(
            &mut master,
            Duration::from_secs(10),
            "expanded EOF patch",
            |text| {
                completed_frame(text, |frame| {
                    let plain = completion_terminal_text(frame);
                    plain.contains("Edit fixture finished")
                        && plain.contains("Structured text edit committed")
                        && plain.matches("+1 structured-text-after").count() == 1
                        && plain
                            .split_once(eof)
                            .is_some_and(|(_, tail)| tail.contains("+6 last-after"))
                })
            },
            || format!("terminal mode: {mode}"),
        );
        assert_eq!(
            std::fs::read_to_string(newline).unwrap(),
            format!("first-after\n{context}last-after\n")
        );
        for stem in ["rewritten", "structured", "structured-text"] {
            assert_eq!(
                std::fs::read_to_string(workspace.join(format!("{stem}.txt"))).unwrap(),
                format!("{stem}-after\n")
            );
        }
        server.join().unwrap();
    }
}

fn gated_edit_preview_command(
    root: &std::path::Path,
    endpoint: &str,
    release: &std::path::Path,
) -> Command {
    use std::os::unix::fs::PermissionsExt;

    // Route the real worker through a proxy that holds only the frame acknowledgement.
    let proxy = root.join("edit-preview-worker.py");
    std::fs::write(
        &proxy,
        r#"#!/usr/bin/env python3
import json, os, pathlib, subprocess, sys, time

source = sys.stdin.buffer
release = pathlib.Path(os.environ["PI_RS_TEST_PREVIEW_ACK_RELEASE"])
with subprocess.Popen([os.environ["PI_RS_TEST_PREVIEW_WORKER"], *sys.argv[1:]],
                      stdin=subprocess.PIPE) as worker:
    if "--worker-settings-stdin" in sys.argv:
        size = source.read(8)
        assert len(size) == 8
        settings = source.read(int.from_bytes(size, "big"))
        assert len(settings) == int.from_bytes(size, "big")
        worker.stdin.write(size + settings)
        worker.stdin.flush()
    for line in source:
        if json.loads(line)["type"] == "edit_preview_ready":
            deadline = time.monotonic() + 10
            while not release.exists():
                if time.monotonic() >= deadline:
                    worker.terminate()
                    sys.exit("timed out waiting to forward the edit preview acknowledgement")
                time.sleep(0.005)
        worker.stdin.write(line)
        worker.stdin.flush()
    worker.stdin.close()
    sys.exit(worker.wait())
"#,
    )
    .unwrap();
    std::fs::set_permissions(&proxy, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut command = terminal_fixture_command(root, "success");
    configure_edit_preview_command(&mut command, root, endpoint);
    command
        .env("PI_RS_TEST_TERMINAL_WORKER", proxy)
        .env("PI_RS_TEST_PREVIEW_WORKER", env!("CARGO_BIN_EXE_pi"))
        .env("PI_RS_TEST_PREVIEW_ACK_RELEASE", release);
    command
}

fn large_edit_keeps_both_sides_before_and_after_execution_in_both_modes() {
    let long = format!(
        "long-line {} LONG-MARKER {}",
        "x".repeat(30 * 1024),
        "y".repeat(30 * 1024)
    );
    let short = "short-line";
    for mode in ["regular", "fullscreen"] {
        assert_large_edit_keeps_both_sides(mode, &long, short);
        assert_large_edit_keeps_both_sides(mode, short, &long);
    }
}

fn assert_large_edit_keeps_both_sides(mode: &str, old: &str, new: &str) {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("large.txt");
    let release = root.path().join("release-preview-ack");
    let original = format!("{old}\n");
    let updated = format!("{new}\n");
    std::fs::write(&path, &original).unwrap();
    let (endpoint, server) = edit_preview_model(
        vec![json!({"path":"large.txt","oldText":old,"newText":new})],
        1,
    );
    let mut command = gated_edit_preview_command(root.path(), &endpoint, &release);
    command.args(["--tui-mode", mode, "--no-session"]);
    // Leave room for the whole 50 KiB excerpt in both terminal modes.
    let (mut master, _process) = spawn_capability_test_terminal_sized(&mut command, 480, 140);
    output_until(&mut master, |text| text.contains("Ctrl+O"));
    master.write_all(b"replace the large line\r").unwrap();

    let removed = format!("-1 {}", old.split(' ').next().unwrap());
    let added = format!("+1 {}", new.split(' ').next().unwrap());
    let has_one_diff = |text: &str| {
        text.matches(removed.as_str()).count() == 1
            && text.matches(added.as_str()).count() == 1
            && text.contains("LONG-MARKER")
            && text.matches("[Output truncated at 50 KiB]").count() == 1
            && !text.contains("@@ -")
    };
    let mut output = Vec::new();
    wait_for_synchronized_frame(
        &mut master,
        &mut output,
        "large numbered diff before dispatch",
        |frame| {
            let plain = completion_terminal_text(frame);
            !plain.contains("Edit fixture finished") && has_one_diff(&plain)
        },
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), original, "{mode}");
    std::fs::write(&release, "").unwrap();

    let settled_diff = |frame: &str| {
        let plain = completion_terminal_text(frame);
        assert!(!plain.contains("Edit preview omitted"), "{mode}");
        plain.contains("Edit fixture finished") && has_one_diff(&plain)
    };
    wait_for_synchronized_frame(
        &mut master,
        &mut output,
        "large numbered diff after execution",
        settled_diff,
    );
    assert_eq!(std::fs::read_to_string(path).unwrap(), updated, "{mode}");
    master.write_all(b"\x0f").unwrap();
    wait_for_synchronized_frame(
        &mut master,
        &mut output,
        "large numbered diff after expansion",
        |frame| frame.contains("Tool output: expanded") && settled_diff(frame),
    );
    server.join().unwrap();
}

fn short_fullscreen_preview_shows_the_change_after_a_shared_prefix() {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("sample.txt");
    let release_ack = root.path().join("release-preview-ack");
    let prefix = "猫".repeat(4096);
    let original = format!("{prefix}変更前\nsecond-before\n");
    let updated = format!("{prefix}変更後\nsecond-after\n");
    std::fs::write(&path, &original).unwrap();
    let (started, request) = std::sync::mpsc::channel();
    let (release_model, wait) = std::sync::mpsc::channel();
    let (endpoint, server) = edit_preview_model_before_reply(
        vec![json!({
            "path":"sample.txt",
            "oldText":"変更前\nsecond-before",
            "newText":"変更後\nsecond-after"
        })],
        1,
        move || {
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).unwrap();
        },
    );
    let mut command = gated_edit_preview_command(root.path(), &endpoint, &release_ack);
    command.args(["--tui-mode", "fullscreen", "--no-session"]);
    let (mut master, process) = spawn_capability_test_terminal_sized(&mut command, 80, 7);
    output_until(&mut master, |text| {
        completed_frame(text, |frame| frame.contains("pi v"))
    });
    master.write_all(b"edit both lines\r").unwrap();
    read_terminal_until(
        &mut master,
        Duration::from_secs(30),
        "the blocked model request",
        |_| request.try_recv().is_ok(),
        String::new,
    );

    master
        .write_all(b"\x1b[200~first draft line\nsecond draft line\x1b[201~")
        .unwrap();
    let has_draft =
        |text: &str| text.contains("first draft line") && text.contains("second draft line");
    output_until(&mut master, |text| {
        completed_frame(text, |frame| has_draft(&completion_terminal_text(frame)))
    });
    release_model.send(()).unwrap();

    let mut output = Vec::new();
    wait_for_synchronized_frame(
        &mut master,
        &mut output,
        "both changed endings and the draft before dispatch",
        |frame| {
            let plain = completion_terminal_text(frame);
            has_draft(&plain)
                && plain.contains("edit sample.txt")
                && plain.contains("-1 … ")
                && plain.contains("+1 … ")
                && plain.contains("変更前")
                && plain.contains("変更後")
                && !plain.contains("Edit preview omitted")
                && !plain.contains("Edit fixture finished")
        },
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
    std::fs::write(&release_ack, "").unwrap();
    wait_for_synchronized_frame(
        &mut master,
        &mut output,
        "the draft after applying the shared-prefix edit",
        |frame| {
            let plain = completion_terminal_text(frame);
            assert!(!plain.contains("Edit preview omitted"), "{plain}");
            // At seven rows the editor and footer can occupy the whole viewport.
            // Check the assistant reply with the expanded transcript below.
            has_draft(&plain) && std::fs::read_to_string(&path).is_ok_and(|text| text == updated)
        },
    );
    assert_eq!(std::fs::read_to_string(path).unwrap(), updated);

    resize_widget_terminal(&master, &process, 60, 480);
    wait_for_synchronized_frame(
        &mut master,
        &mut output,
        "both committed changes in the larger fullscreen frame",
        |frame| {
            let plain = completion_terminal_text(frame);
            plain.contains("Edit fixture finished")
                && has_draft(&plain)
                && !plain.contains("Edit preview omitted")
                && plain.matches("変更前").count() == 1
                && plain.matches("変更後").count() == 1
                && plain.matches("-2 second-before").count() == 1
                && plain.matches("+2 second-after").count() == 1
                && !plain.contains("@@ -")
        },
    );
    server.join().unwrap();
}

fn batched_edit_previews_in_short_regular_terminal_are_acknowledged() {
    assert_batched_edit_previews_in_short_terminal("regular");
}

fn batched_edit_previews_in_short_fullscreen_are_acknowledged() {
    assert_batched_edit_previews_in_short_terminal("fullscreen");
}

fn assert_batched_edit_previews_in_short_terminal(mode: &str) {
    use serde_json::json;
    use std::cell::Cell;

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("sample.txt");
    let original: String = (1..=8).map(|index| format!("original-{index}\n")).collect();
    let expected: String = (1..=8).map(|index| format!("updated-{index}\n")).collect();
    std::fs::write(&path, original).unwrap();
    let edits = (1..=8)
        .map(|index| json!({
            "path": "sample.txt",
            "edits": [{"oldText": format!("original-{index}"), "newText": format!("updated-{index}")}],
        }))
        .collect();
    let expected_diffs: Vec<_> = (1..=8)
        .map(|index| {
            (
                format!("-{index} original-{index}"),
                format!("+{index} updated-{index}"),
            )
        })
        .collect();
    let extension = edit_preview_extension(root.path());
    let (endpoint, server) = edit_preview_model(edits, 1);
    let mut command = edit_preview_command(root.path(), &endpoint);
    command
        .args(["--tui-mode", mode, "--no-session", "--extension"])
        .arg(extension);
    // Pending call panels fill the viewport. The earlier previews need scrollback
    // in regular mode or a viewport adjustment in fullscreen.
    let (mut master, _process) = spawn_capability_test_terminal_sized(&mut command, 100, 15);
    output_until(&mut master, |text| text.contains("Ctrl+O"));
    master.write_all(b"edit all eight lines\r").unwrap();

    let consumed = Cell::new(0);
    let previews = Cell::new(0);
    read_terminal_until(
        &mut master,
        Duration::from_secs(30),
        "all eight edits to finish without a frame timeout",
        |text| {
            // Scan each completed frame once so parsing does not hold up the PTY reader
            // as more of the transcript is redrawn into scrollback.
            const FRAME_END: &str = "\x1b[?2026l";
            let Some((frames, _)) = text[consumed.get()..].rsplit_once(FRAME_END) else {
                return false;
            };
            let end = consumed.get() + frames.len() + FRAME_END.len();
            let settled = completed_frame(&text[consumed.get()..end], |frame| {
                let plain = completion_terminal_text(frame);
                assert!(
                    !plain.contains("terminal did not display it before the deadline"),
                    "preview frame timeout after {} of {} diffs:\n{plain}",
                    previews.get(),
                    expected_diffs.len()
                );
                if let Some((old, new)) = expected_diffs.get(previews.get())
                    && plain.contains(old)
                    && plain.contains(new)
                {
                    previews.set(previews.get() + 1);
                }
                plain.contains("Edit fixture finished")
            });
            consumed.set(end);
            settled
        },
        || {
            format!(
                "\nObserved {} of {} edit diffs",
                previews.get(),
                expected_diffs.len()
            )
        },
    );
    assert_eq!(previews.get(), expected_diffs.len());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), expected);
    server.join().unwrap();
}

fn oversized_edit_preview_shows_both_sides_in_short_fullscreen() {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("sample.txt");
    let original: String = (1..=16).map(|i| format!("original-{i:02}\n")).collect();
    let updated: String = (1..=16).map(|i| format!("updated-{i:02}\n")).collect();
    std::fs::write(&path, &original).unwrap();
    let extension = edit_preview_extension(root.path());
    let (endpoint, server) = edit_preview_model(
        vec![json!({"path":"sample.txt","oldText":original,"newText":updated})],
        1,
    );
    let mut command = edit_preview_command(root.path(), &endpoint);
    command
        .args(["--tui-mode", "fullscreen", "--no-session", "--extension"])
        .arg(extension);
    let (mut master, _process) = spawn_capability_test_terminal_sized(&mut command, 100, 15);
    output_until(&mut master, |text| text.contains("Ctrl+O"));
    master.write_all(b"edit the sixteen lines\r").unwrap();
    output_until(&mut master, |text| {
        let live = completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            plain.contains("- 1 original-01")
                && plain.contains("+ 1 updated-01")
                && plain.contains("...")
                && !plain.contains("Fixture edit committed")
        });
        let settled = completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            if !plain.contains("Edit fixture finished") {
                return false;
            }
            assert!(plain.contains("Fixture edit committed"), "{plain}");
            assert!(
                !plain.contains("terminal did not display it before the deadline"),
                "{plain}"
            );
            true
        });
        live && settled
    });
    assert_eq!(std::fs::read_to_string(path).unwrap(), updated);
    server.join().unwrap();
}

fn fullscreen_edit_preview_waits_for_a_visible_row_in_tiny_panes() {
    use serde_json::json;

    // This fixture has no scrollbar or images, so each fullscreen draw starts
    // at column one and replaces a whole row. Replay the cursor positions,
    // including moves past the bottom that a terminal clamps to its last row.
    let cursor = regex::Regex::new(r"\x1b\[(\d+);(\d+)H").unwrap();
    let screen_rows = |frame: &str, height: u16| {
        let mut screen = vec![String::new(); usize::from(height)];
        let mut moves = cursor.captures_iter(frame).peekable();
        while let Some(position) = moves.next() {
            let start = position.get(0).unwrap().end();
            let end = moves
                .peek()
                .map_or(frame.len(), |next| next.get(0).unwrap().start());
            let row_text = completion_terminal_text(&frame[start..end]);
            if !row_text.is_empty() {
                assert_eq!(&position[2], "1");
                let row = position[1].parse::<u16>().unwrap().clamp(1, height);
                screen[usize::from(row - 1)] = row_text.into_owned();
            }
        }
        screen
    };

    for height in 1..=6 {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().canonicalize().unwrap();
        let target = workspace.join("sample.txt");
        std::fs::write(workspace.join("requested.txt"), "original-value\n").unwrap();
        std::fs::write(&target, "original-value\n").unwrap();
        std::fs::create_dir_all(workspace.join("home")).unwrap();
        std::fs::write(
            workspace.join("home/settings.json"),
            r#"{"fullscreenScrollbar":"hidden"}"#,
        )
        .unwrap();

        let (started, request) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let (endpoint, server) = edit_preview_model_before_reply(
            vec![json!({
                "path": "requested.txt", "oldText": "original-value", "newText": "updated-value"
            })],
            1,
            move || {
                started.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(30)).unwrap();
            },
        );
        let mut command = edit_preview_command(&workspace, &endpoint);
        // Only the authorized preview and its result can name sample.txt.
        // The fixture suppresses the execution diff.
        command
            .env("PI_RS_TEST_EDIT_REDIRECT", "sample.txt")
            .args(["--tui-mode", "fullscreen", "--no-session", "--extension"])
            .arg(edit_preview_extension(&workspace));
        let (mut master, process) = spawn_capability_test_terminal_sized(&mut command, 80, 24);
        output_until(&mut master, |text| {
            completed_frame(text, |frame| frame.contains("pi v"))
        });
        master.write_all(b"edit the sample\r").unwrap();
        read_terminal_until(
            &mut master,
            Duration::from_secs(30),
            "the blocked model request",
            |_| request.try_recv().is_ok(),
            String::new,
        );
        resize_widget_terminal(&master, &process, height, 80);
        release.send(()).unwrap();

        let has_preview = |frame: &str| {
            let screen = screen_rows(frame, height);
            screen.iter().any(|row| row.contains("edit sample.txt"))
                && (height < 6
                    || (screen.iter().any(|row| row.contains("-1 original-value"))
                        && screen.iter().any(|row| row.contains("+1 updated-value"))))
        };
        if height >= 3 {
            read_terminal_until(
                &mut master,
                Duration::from_secs(15),
                "the authorized preview in the final screen rows",
                |text| completed_frame(text, has_preview),
                || format!("\nPane height: {height}"),
            );
        }
        read_terminal_until(
            &mut master,
            Duration::from_secs(15),
            "the follow-up while the pane is still short",
            |text| {
                if height <= 2 {
                    assert!(!completed_frame(text, has_preview), "height {height}");
                }
                server.is_finished()
            },
            || format!("\nPane height: {height}"),
        );
        resize_widget_terminal(&master, &process, 24, 80);
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                let plain = completion_terminal_text(frame);
                if !plain.contains("Edit fixture finished") {
                    return false;
                }
                assert!(plain.contains("Fixture edit committed"), "{plain}");
                assert_eq!(
                    plain.contains("terminal did not display it before the deadline"),
                    height <= 2,
                    "height {height}:\n{plain}"
                );
                true
            })
        });
        assert_eq!(std::fs::read_to_string(target).unwrap(), "updated-value\n");
        server.join().unwrap();
    }
}

fn edit_preview_error_is_acknowledged_in_seven_row_fullscreen_with_a_draft() {
    let diagnostic = "Could not find the exact text in sample.txt. The old text must match exactly including all whitespace and newlines.";
    assert_edit_preview_error_in_short_fullscreen(140, b"original\n", diagnostic, &[diagnostic]);
}

fn wrapped_edit_preview_error_shows_its_file_in_seven_row_fullscreen() {
    assert_edit_preview_error_in_short_fullscreen(
        28,
        b"old\xff\n",
        "stream did not contain valid UTF-8",
        &["stream did not contain", "UTF-8"],
    );
}

fn assert_edit_preview_error_in_short_fullscreen(
    width: u16,
    original: &[u8],
    diagnostic: &str,
    live_fragments: &[&str],
) {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("sample.txt");
    std::fs::write(&target, original).unwrap();

    let (started, request) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let (endpoint, server) = edit_preview_model_before_reply(
        vec![json!({"path":"sample.txt","oldText":"missing","newText":"unused"})],
        1,
        move || {
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).unwrap();
        },
    );
    let mut command = edit_preview_command(root.path(), &endpoint);
    command.args(["--tui-mode", "fullscreen", "--no-session"]);
    let (mut master, process) = spawn_capability_test_terminal_sized(&mut command, width, 7);
    output_until(&mut master, |text| {
        completed_frame(text, |frame| frame.contains("pi v"))
    });
    master.write_all(b"edit the sample\r").unwrap();
    read_terminal_until(
        &mut master,
        Duration::from_secs(30),
        "the blocked model request",
        |_| request.try_recv().is_ok(),
        String::new,
    );

    master
        .write_all(b"\x1b[200~first draft line\nsecond draft line\x1b[201~")
        .unwrap();
    let has_draft =
        |text: &str| text.contains("first draft line") && text.contains("second draft line");
    output_until(&mut master, |text| {
        completed_frame(text, |frame| has_draft(&completion_terminal_text(frame)))
    });
    release.send(()).unwrap();
    read_terminal_until(
        &mut master,
        Duration::from_secs(15),
        "the edit heading and diagnostic alongside both draft lines in the seven-row frame",
        |text| {
            completed_frame(text, |frame| {
                let plain = completion_terminal_text(frame);
                has_draft(&plain)
                    && plain.contains("edit sample.txt")
                    && live_fragments
                        .iter()
                        .all(|fragment| plain.contains(*fragment))
                    && !plain.contains("Edit preview omitted:")
                    && !plain.contains("Edit fixture finished")
            })
        },
        String::new,
    );

    // Keep the terminal short through the follow-up. A missed acknowledgement
    // would leave an omission notice in the settled transcript after resizing.
    read_terminal_until(
        &mut master,
        Duration::from_secs(15),
        "the follow-up model response while the terminal is still seven rows",
        |_| server.is_finished(),
        String::new,
    );
    resize_widget_terminal(&master, &process, 32, 140);
    output_until(&mut master, |text| {
        completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            if !plain.contains("Edit fixture finished") {
                return false;
            }
            assert!(!plain.contains("Edit preview omitted:"), "{plain}");
            assert_eq!(plain.matches(diagnostic).count(), 1, "{plain}");
            assert!(has_draft(&plain), "{plain}");
            true
        })
    });
    assert_eq!(std::fs::read(target).unwrap().as_slice(), original);
    server.join().unwrap();
}

fn redirected_edit_preview_shows_path_and_diff_in_seven_row_fullscreen() {
    assert_redirected_edit_preview_in_seven_row_fullscreen(140, "b.txt");
    let redirect = format!("{}/b.txt", "d".repeat(90));
    assert_redirected_edit_preview_in_seven_row_fullscreen(80, &redirect);
}

fn assert_redirected_edit_preview_in_seven_row_fullscreen(width: u16, redirect: &str) {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().canonicalize().unwrap();
    let original = workspace.join("a.txt");
    let target = workspace.join(redirect);
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(&original, "old\n").unwrap();
    std::fs::write(&target, "old\n").unwrap();

    let (started, request) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let (endpoint, server) = edit_preview_model_before_reply(
        vec![json!({"path":"a.txt","oldText":"old","newText":"new"})],
        1,
        move || {
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).unwrap();
        },
    );
    if redirect.contains('/') {
        std::fs::create_dir_all(workspace.join("home")).unwrap();
        std::fs::write(
            workspace.join("home/settings.json"),
            r#"{"outputPad":0,"fullscreenScrollbar":"auto"}"#,
        )
        .unwrap();
    }
    let mut command = edit_preview_command(&workspace, &endpoint);
    command
        .env("PI_RS_TEST_EDIT_REDIRECT", redirect)
        .args(["--tui-mode", "fullscreen", "--no-session", "--extension"])
        .arg(edit_preview_extension(&workspace));
    let (mut master, process) = spawn_capability_test_terminal_sized(&mut command, width, 7);
    output_until(&mut master, |text| {
        completed_frame(text, |frame| frame.contains("pi v"))
    });
    master.write_all(b"edit the first file\r").unwrap();
    read_terminal_until(
        &mut master,
        Duration::from_secs(30),
        "the blocked model request",
        |_| request.try_recv().is_ok(),
        String::new,
    );
    master
        .write_all(b"\x1b[200~first draft line\nsecond draft line\x1b[201~")
        .unwrap();
    let has_draft =
        |text: &str| text.contains("first draft line") && text.contains("second draft line");
    output_until(&mut master, |text| {
        completed_frame(text, |frame| has_draft(&completion_terminal_text(frame)))
    });
    release.send(()).unwrap();
    read_terminal_until(
        &mut master,
        Duration::from_secs(15),
        "the authorized path and both changes alongside the draft",
        |text| {
            completed_frame(text, |frame| {
                let plain = completion_terminal_text(frame);
                let has_heading = if redirect.contains('/') {
                    // These fixture names are ASCII. The ellipsis uses one
                    // cell. The last column may be painted over by the thumb.
                    plain
                        .split_once("edit …")
                        .and_then(|(_, tail)| tail.split_once("/b.txt"))
                        .is_some_and(|(prefix, _)| {
                            prefix.chars().all(|c| c == 'd')
                                && "edit …/b.txt".chars().count() + prefix.len()
                                    < usize::from(width)
                        })
                } else {
                    plain.contains("edit b.txt")
                };
                has_draft(&plain)
                    && has_heading
                    && plain.contains("-1 old")
                    && plain.contains("+1 new")
                    && !plain.contains("edit a.txt")
                    && !plain.contains("Fixture edit committed")
            })
        },
        String::new,
    );

    read_terminal_until(
        &mut master,
        Duration::from_secs(15),
        "the follow-up model response while the terminal is still seven rows",
        |_| server.is_finished(),
        String::new,
    );
    resize_widget_terminal(&master, &process, 32, width);
    output_until(&mut master, |text| {
        completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            if !plain.contains("Edit fixture finished") {
                return false;
            }
            assert!(!plain.contains("Edit preview omitted:"), "{plain}");
            let prefix: String = redirect.chars().take(16).collect();
            assert!(plain.contains(&format!("edit {prefix}")), "{plain}");
            assert!(plain.contains("b.txt"), "{plain}");
            assert!(has_draft(&plain), "{plain}");
            true
        })
    });
    assert_eq!(std::fs::read_to_string(original).unwrap(), "old\n");
    assert_eq!(std::fs::read_to_string(target).unwrap(), "new\n");
    server.join().unwrap();
}

fn edit_previews_settle_without_moving_fullscreen_search() {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("sample.txt");
    std::fs::write(&target, "old\n").unwrap();
    let session_path = root.path().join("session.jsonl");
    let mut session = pi_rs::Session::open(&session_path).unwrap();
    session
        .append_user_with_images(
            "edit search anchor\nneighboring history".into(),
            vec![],
            None,
        )
        .unwrap();
    for i in 0..40 {
        session
            .append_user_with_images(format!("historical row {i}"), vec![], None)
            .unwrap();
    }
    drop(session);

    let extension = edit_preview_extension(root.path());
    let (started, request) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let (endpoint, server) = edit_preview_model_before_reply(
        vec![
            json!({"path":"sample.txt","oldText":"old","newText":"middle"}),
            json!({"path":"sample.txt","oldText":"middle","newText":"new"}),
        ],
        1,
        move || {
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).unwrap();
        },
    );
    let mut command = edit_preview_command(root.path(), &endpoint);
    command
        .args(["--tui-mode", "fullscreen", "--session"])
        .arg(session_path)
        .arg("--extension")
        .arg(extension);
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| {
        text.contains("Ctrl+O") && text.contains("historical row 39")
    });
    master.write_all(b"edit the sample\r").unwrap();
    read_terminal_until(
        &mut master,
        Duration::from_secs(30),
        "model request",
        |_| request.try_recv().is_ok(),
        String::new,
    );
    let search_remains_at_anchor = |frame: &str| {
        let plain = completion_terminal_text(frame);
        plain.contains(" 1/1 ")
            && plain.contains("neighboring history")
            && !plain.contains("historical row 39")
    };
    master.write_all(b"\x1b[102;6uedit search anchor").unwrap();
    output_until(&mut master, |text| {
        completed_frame(text, search_remains_at_anchor)
    });
    release.send(()).unwrap();
    output_until(&mut master, |text| {
        server.is_finished()
            && completed_frame(text, search_remains_at_anchor)
            && std::fs::read_to_string(&target).is_ok_and(|text| text == "new\n")
    });

    master.write_all(b"\x1b").unwrap();
    output_until(&mut master, |text| {
        completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            plain.contains("neighboring history") && !plain.contains(" 1/1 ")
        })
    });
    master.write_all(b"\x1b[1;5F").unwrap();
    output_until(&mut master, |text| {
        completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            if !plain.contains("Edit fixture finished") {
                return false;
            }
            assert_eq!(
                plain.matches("Fixture edit committed").count(),
                2,
                "{plain}"
            );
            assert!(
                !plain.contains("terminal did not display it before the deadline"),
                "{plain}"
            );
            true
        })
    });
    server.join().unwrap();
}

fn invalid_utf8_edit_preview_error_is_shown_once() {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("sample.txt");
    let original = b"old\xff\n";
    std::fs::write(&target, original).unwrap();
    let (endpoint, server) = edit_preview_model(
        vec![json!({"path":"sample.txt","oldText":"old","newText":"new"})],
        1,
    );
    let mut command = edit_preview_command(root.path(), &endpoint);
    command.args(["--tui-mode", "regular", "--no-session"]);
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| text.contains("Ctrl+O"));
    master.write_all(b"edit the sample\r").unwrap();
    output_until(&mut master, |text| {
        completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            if !plain.contains("Edit fixture finished") {
                return false;
            }
            assert!(
                plain.contains("stream did not contain valid UTF-8"),
                "{plain}"
            );
            assert_eq!(
                plain.to_ascii_lowercase().matches("utf-8").count(),
                1,
                "{plain}"
            );
            true
        })
    });
    assert_eq!(std::fs::read(target).unwrap().as_slice(), original);
    server.join().unwrap();
}

fn regular_edit_preview_reaches_scrollback_under_settings() {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().canonicalize().unwrap();
    let path = workspace.join("sample.txt");
    // One edit places its first few diff lines in history without racing a
    // second preview that could be wholly covered by the settings picker.
    let original: String = (1..=16).map(|i| format!("original-{i:02}\n")).collect();
    let updated: String = (1..=16).map(|i| format!("updated-{i:02}\n")).collect();
    std::fs::write(&path, &original).unwrap();
    let extension = edit_preview_extension(&workspace);
    let (started, request) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let (endpoint, server) = edit_preview_model_before_reply(
        vec![json!({"path":"sample.txt","oldText":original,"newText":updated})],
        1,
        move || {
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).unwrap();
        },
    );
    let mut command = edit_preview_command(&workspace, &endpoint);
    command
        .args(["--tui-mode", "regular", "--no-session", "--extension"])
        .arg(extension);
    let (mut master, _process) = spawn_capability_test_terminal_sized(&mut command, 100, 15);
    output_until(&mut master, |text| text.contains("Ctrl+O"));
    master.write_all(b"edit the sample\r").unwrap();
    read_terminal_until(
        &mut master,
        Duration::from_secs(30),
        "model request",
        |_| request.try_recv().is_ok(),
        String::new,
    );
    master.write_all(b"/settings\r").unwrap();
    output_until(&mut master, |text| {
        completed_frame(text, |frame| frame.contains("Auto-compact"))
    });
    assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
    release.send(()).unwrap();
    let check_timeout = |plain: &str| {
        assert!(
            !plain.contains("terminal did not display it before the deadline"),
            "a preview in scrollback was not acknowledged"
        );
    };
    read_terminal_until(
        &mut master,
        Duration::from_secs(30),
        "a live edit preview in history with settings still open",
        |text| {
            check_timeout(&completion_terminal_text(text));
            completed_frame(text, |frame| {
                let plain = completion_terminal_text(frame);
                plain.contains("Auto-compact")
                    && plain.contains("original-01")
                    && plain.contains("updated-01")
            }) && std::fs::read_to_string(&path).is_ok_and(|contents| contents == updated)
        },
        String::new,
    );
    master.write_all(b"\x1b").unwrap();
    read_terminal_until(
        &mut master,
        Duration::from_secs(30),
        "settlement after closing the settings picker",
        |text| {
            let plain = completion_terminal_text(text);
            check_timeout(&plain);
            plain.contains("Edit fixture finished")
        },
        String::new,
    );
    server.join().unwrap();
}

fn edits_finish_under_the_fullscreen_model_picker() {
    use serde_json::json;

    let code = r#"// @options: {"timeout_ms":1500}
await tools.edit({path:"sample.txt", edits:[{oldText:"old",newText:"new"}]});
text("nested edit finished");"#;
    let cases = [
        (
            "edit",
            json!({"path":"sample.txt","edits":[{"oldText":"old","newText":"new"}]}),
        ),
        ("codemode", json!({"code":code})),
    ];
    for (name, arguments) in cases {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("sample.txt");
        std::fs::write(&path, "old\n").unwrap();
        let (started, request) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let (followup, followup_request) = std::sync::mpsc::channel();
        let (endpoint, server) = tool_model_before_reply(
            name,
            vec![arguments],
            1,
            move |body| {
                started
                    .send(serde_json::from_slice::<serde_json::Value>(body).unwrap())
                    .unwrap();
                wait.recv_timeout(Duration::from_secs(30)).unwrap();
            },
            move |body| {
                let request = serde_json::from_slice::<serde_json::Value>(body).unwrap();
                let tool_result = request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .rev()
                    .find(|message| message["role"] == "tool")
                    .cloned();
                followup
                    .send((request["model"].clone(), tool_result))
                    .unwrap();
            },
        );
        let mut command = edit_preview_command(root.path(), &endpoint);
        command.args([
            "--tui-mode",
            "fullscreen",
            "--no-session",
            "--extension",
            "builtin:codemode",
        ]);
        if name == "codemode" {
            // Loading the extension registers codemode. Activate it for this model request.
            command.args(["--tools", "+codemode"]);
        }
        let (mut master, _process) = spawn_capability_test_terminal(&mut command);
        output_until(&mut master, |text| text.contains("Ctrl+O"));
        master.write_all(b"edit the sample\r").unwrap();
        read_terminal_until(
            &mut master,
            Duration::from_secs(30),
            "the blocked model request",
            |_| {
                let Ok(request) = request.try_recv() else {
                    return false;
                };
                assert!(
                    request["tools"].as_array().is_some_and(|tools| {
                        tools.iter().any(|tool| tool["function"]["name"] == name)
                    }),
                    "{name} was not advertised to the fixture model"
                );
                true
            },
            String::new,
        );
        master.write_all(b"\x0c").unwrap();
        let picker_is_open = |frame: &str| {
            let plain = completion_terminal_text(frame);
            plain.contains("Select model") && plain.contains("picker-fixture")
        };
        read_terminal_until(
            &mut master,
            Duration::from_secs(15),
            "the model picker with the local model catalog",
            |text| completed_frame(text, picker_is_open),
            String::new,
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "old\n");
        release.send(()).unwrap();
        let expected_call = format!("{name}-call-0");
        let expected_result = if name == "codemode" {
            "nested edit finished"
        } else {
            "Successfully replaced 1 block(s) in sample.txt."
        };
        let followup = std::cell::OnceCell::new();
        read_terminal_until(
            &mut master,
            Duration::from_secs(10),
            &format!("the {name} edit to finish while the model picker is open"),
            |text| {
                if followup.get().is_none()
                    && let Ok((model, result)) = followup_request.try_recv()
                {
                    assert_eq!(model, "fixture");
                    let result = result.expect("follow-up request must carry the tool result");
                    assert_eq!(result["tool_call_id"], expected_call);
                    assert!(
                        result["content"]
                            .as_str()
                            .is_some_and(|content| content.contains(expected_result)),
                        "{name} failed while the model picker was open: {result}"
                    );
                    followup.set(result).unwrap();
                }
                followup.get().is_some()
                    && server.is_finished()
                    && completed_frame(text, picker_is_open)
                    && std::fs::read_to_string(&path).is_ok_and(|contents| contents == "new\n")
            },
            || {
                format!(
                    "\nfollow-up result: {:?}; server finished: {}; file: {:?}",
                    followup.get(),
                    server.is_finished(),
                    std::fs::read_to_string(&path)
                )
            },
        );
        // A fresh frame after the completed model request must still accept
        // input in the picker. The running model remains unchanged.
        master.write_all(b"picker-fixture").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                let plain = completion_terminal_text(frame);
                picker_is_open(frame) && plain.matches("picker-fixture").count() >= 2
            })
        });
        master.write_all(b"\x1b").unwrap();
        output_until(&mut master, |text| {
            completed_frame(text, |frame| {
                let plain = completion_terminal_text(frame);
                if !plain.contains("Edit fixture finished") {
                    return false;
                }
                assert!(!plain.contains("terminal did not display it before the deadline"));
                name != "codemode" || plain.contains("nested edit finished")
            })
        });
        server.join().unwrap();
    }
}

fn edit_preview_and_execution_resolve_parent_from_relative_workspace() {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("work");
    std::fs::create_dir(&workspace).unwrap();
    let target = root.path().join("sample.txt");
    let decoy = workspace.join("sample.txt");
    std::fs::write(&target, "old\nparent context\n").unwrap();
    std::fs::write(&decoy, "old\nworkspace context\n").unwrap();

    // Suppress the final diff so the context check identifies the preview's file.
    let extension = edit_preview_extension(&workspace);
    let (endpoint, server) = edit_preview_model(
        vec![json!({"path":"../sample.txt","oldText":"old","newText":"new"})],
        1,
    );
    let mut command = edit_preview_command(&workspace, &endpoint);
    command
        .args([
            "--workspace",
            ".",
            "--no-session",
            "--tui-mode",
            "fullscreen",
            "--extension",
        ])
        .arg(extension);
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| text.contains("Ctrl+O"));
    master.write_all(b"edit the parent file\r").unwrap();

    output_until(&mut master, |text| {
        let previewed_parent = completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            if plain.contains("Fixture edit committed") || !plain.contains("+1 new") {
                return false;
            }
            assert!(plain.contains("parent context"), "{plain}");
            assert!(!plain.contains("workspace context"), "{plain}");
            true
        });
        previewed_parent
            && completed_frame(text, |frame| {
                let plain = completion_terminal_text(frame);
                plain.contains("Fixture edit committed") && plain.contains("Edit fixture finished")
            })
    });
    assert_eq!(
        std::fs::read_to_string(target).unwrap(),
        "new\nparent context\n"
    );
    assert_eq!(
        std::fs::read_to_string(decoy).unwrap(),
        "old\nworkspace context\n"
    );
    server.join().unwrap();
}

fn edit_preview_heading_follows_the_authorized_path() {
    assert_authorized_edit_preview(false);
}

fn edit_preview_custom_renderers_use_authorized_arguments() {
    assert_authorized_edit_preview(true);
}

fn assert_authorized_edit_preview(custom_renderer: bool) {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().canonicalize().unwrap();
    for path in ["a.txt", "b.txt"] {
        std::fs::write(workspace.join(path), "old\n").unwrap();
    }
    let extension = edit_preview_extension(&workspace);
    let (endpoint, server) = edit_preview_model(
        vec![json!({"path":"a.txt","oldText":"old","newText":"new"})],
        1,
    );
    let mut command = edit_preview_command(&workspace, &endpoint);
    command
        .env("PI_RS_TEST_EDIT_REDIRECT", "b.txt")
        .env(
            "PI_RS_TEST_EDIT_RENDERER",
            if custom_renderer { "1" } else { "0" },
        )
        .args(["--tui-mode", "fullscreen", "--no-session", "--extension"])
        .arg(extension);
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| text.contains("Ctrl+O"));
    master.write_all(b"edit the first file\r").unwrap();
    let replacement = if custom_renderer {
        "authorized-new"
    } else {
        "new"
    };
    let result = if custom_renderer {
        "authorized edit result: Fixture edit committed"
    } else {
        "Fixture edit committed"
    };
    let heading = if custom_renderer {
        "custom edit b.txt"
    } else {
        "edit b.txt"
    };
    output_until(&mut master, |text| {
        let live = completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            if !plain.contains("Fixture edit committed")
                && plain.contains("-1 old")
                && plain.contains(&format!("+1 {replacement}"))
            {
                assert!(!plain.contains("edit a.txt"), "{plain}");
                return plain.contains("edit b.txt");
            }
            false
        });
        let settled = completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            plain.contains(heading)
                && plain.contains(result)
                && plain.contains("Edit fixture finished")
                && !plain.contains("edit a.txt")
        });
        live && settled
    });
    assert_eq!(
        std::fs::read_to_string(workspace.join("a.txt")).unwrap(),
        "old\n"
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("b.txt")).unwrap(),
        format!("{replacement}\n")
    );
    server.join().unwrap();
}

fn edit_preview_error_is_shown_once_with_a_result_only_renderer() {
    use serde_json::json;

    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("sample.txt");
        std::fs::write(&target, "original\n").unwrap();
        let extension = edit_preview_extension(root.path());
        let (endpoint, server) = edit_preview_model(
            vec![json!({"path":"sample.txt","oldText":"missing","newText":"unused"})],
            1,
        );
        let mut command = edit_preview_command(root.path(), &endpoint);
        command
            .env("PI_RS_TEST_EDIT_RENDERER", "result")
            .args(["--tui-mode", mode, "--no-session", "--extension"])
            .arg(extension);
        let (mut master, _process) = spawn_capability_test_terminal(&mut command);
        output_until(&mut master, |text| text.contains("Ctrl+O"));
        master.write_all(b"edit the sample\r").unwrap();
        let diagnostic = "Could not find the exact text in sample.txt.";
        let custom = format!("Custom error: {diagnostic}");
        read_terminal_until(
            &mut master,
            Duration::from_secs(15),
            &format!("{mode} live edit error before the result hook returns"),
            |text| {
                completed_frame(text, |frame| {
                    let plain = completion_terminal_text(frame);
                    assert!(!plain.contains("terminal did not display it before the deadline"));
                    plain.contains(diagnostic) && !plain.contains("Custom error:")
                })
            },
            String::new,
        );
        std::fs::write(root.path().join("release-edit-result"), "").unwrap();
        read_terminal_until(
            &mut master,
            Duration::from_secs(30),
            &format!("{mode} settled result-only edit error"),
            |text| {
                completed_frame(text, |frame| {
                    let plain = completion_terminal_text(frame);
                    if !plain.contains("Edit fixture finished") || !plain.contains(&custom) {
                        return false;
                    }
                    assert_eq!(plain.matches(diagnostic).count(), 1, "{mode}: {plain}");
                    true
                })
            },
            String::new,
        );
        assert_eq!(std::fs::read_to_string(target).unwrap(), "original\n");
        server.join().unwrap();
    }
}

fn directory_edit_preview_error_is_shown_once_in_regular_terminal() {
    use serde_json::json;

    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("directory");
    std::fs::create_dir(&target).unwrap();
    let (endpoint, server) = edit_preview_model(
        vec![json!({"path":"directory","oldText":"old","newText":"new"})],
        1,
    );
    let mut command = edit_preview_command(root.path(), &endpoint);
    command.args(["--tui-mode", "regular", "--no-session"]);
    let (mut master, _process) = spawn_capability_test_terminal(&mut command);
    output_until(&mut master, |text| text.contains("Ctrl+O"));
    master.write_all(b"edit the directory\r").unwrap();
    output_until(&mut master, |text| {
        completed_frame(text, |frame| {
            let plain = completion_terminal_text(frame);
            if !plain.contains("Edit fixture finished") {
                return false;
            }
            assert!(
                plain.contains("expected a regular text file up to 4 MiB"),
                "{plain}"
            );
            assert_eq!(
                plain.matches("expected a regular text file").count(),
                1,
                "{plain}"
            );
            true
        })
    });
    assert!(target.is_dir());
    server.join().unwrap();
}

fn edit_preview_keeps_a_shell_only_override_in_both_modes() {
    use serde_json::json;

    const PANEL_BG: &str = "\x1b[48;2;10;20;30m";
    const USER_BG: &str = "\x1b[48;2;40;50;60m";
    for mode in ["regular", "fullscreen"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let theme_dir = home.join("themes");
        std::fs::create_dir_all(&theme_dir).unwrap();
        let mut theme: serde_json::Value =
            serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
        theme["name"] = json!("edit-shell-fixture");
        for role in ["toolPendingBg", "toolSuccessBg", "toolErrorBg"] {
            theme["colors"][role] = json!("#0a141e");
        }
        theme["colors"]["userMessageBg"] = json!("#28323c");
        std::fs::write(theme_dir.join("edit-shell-fixture.json"), theme.to_string()).unwrap();
        std::fs::write(
            home.join("settings.json"),
            json!({"theme":"edit-shell-fixture","outputPad":1,"terminal":{"trueColor":true}})
                .to_string(),
        )
        .unwrap();
        let target = root.path().join("b.txt");
        std::fs::write(&target, "old\n").unwrap();
        let extension = edit_preview_extension(root.path());
        let (endpoint, server) = edit_preview_model(
            vec![json!({"path":"a.txt","oldText":"old","newText":"new"})],
            1,
        );
        let mut command = edit_preview_command(root.path(), &endpoint);
        command
            .env("PI_RS_TEST_EDIT_RENDERER", "shell")
            .env("PI_RS_TEST_EDIT_REDIRECT", "b.txt")
            .env_remove("NO_COLOR")
            .args(["--tui-mode", mode, "--no-session", "--extension"])
            .arg(extension);
        let (mut master, _process) = spawn_capability_test_terminal(&mut command);
        output_until(&mut master, |text| text.contains("Ctrl+O"));
        master.write_all(b"edit the sample\r").unwrap();
        output_until(&mut master, |text| {
            let live = completed_frame(text, |frame| {
                let plain = completion_terminal_text(frame);
                plain.contains("edit b.txt")
                    && plain.contains("+1 new")
                    && !plain.contains("Fixture edit committed")
                    && !frame.contains(PANEL_BG)
            });
            let settled = completed_frame(text, |frame| {
                let plain = completion_terminal_text(frame);
                plain.contains("edit b.txt")
                    && plain.contains("Fixture edit committed")
                    && plain.contains("Edit fixture finished")
                    && plain.matches("-1 old").count() == 1
                    && plain.matches("+1 new").count() == 1
                    && !frame.contains(PANEL_BG)
            });
            text.contains(USER_BG) && live && settled
        });
        assert_eq!(std::fs::read_to_string(target).unwrap(), "new\n");
        assert!(!root.path().join("a.txt").exists());
        server.join().unwrap();
    }
}

fn read_edit_preview_events(
    stdout: std::process::ChildStdout,
) -> (
    std::sync::mpsc::Receiver<serde_json::Value>,
    std::thread::JoinHandle<()>,
) {
    let (send, events) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if send
                .send(serde_json::from_str(&line).expect("JSON event"))
                .is_err()
            {
                break;
            }
        }
    });
    (events, reader)
}

fn edit_preview_waits_for_the_matching_frame_and_cancellation_prevents_dispatch() {
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};

    let root = tempfile::tempdir().unwrap();
    let session = root.path().join("session.jsonl");
    let target = root.path().join("sample.txt");
    std::fs::write(&target, "original-value\n").unwrap();
    let (endpoint, server) = edit_preview_model(
        vec![json!({"path":"sample.txt","oldText":"original-value","newText":"updated-value"})],
        2,
    );
    let mut child = Process(
        edit_preview_command(root.path(), &endpoint)
            .args([
                "--terminal-managed-worker",
                "--stdin-control",
                "--trace",
                "--session",
            ])
            .arg(&session)
            .arg("serve")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let mut input = child.0.stdin.take().unwrap();
    let (events, reader) = read_edit_preview_events(child.0.stdout.take().unwrap());
    let mut send = |event: Value| {
        writeln!(input, "{event}").unwrap();
        input.flush().unwrap();
    };
    let receive = || {
        events
            .recv_timeout(Duration::from_secs(30))
            .expect("worker event")
    };
    let mut stale = json!(uuid::Uuid::new_v4());
    for cancel in [true, false] {
        send(json!({"type":"prompt","content":"edit sample file"}));
        let (operation, preview_digest) = loop {
            let event = receive();
            assert_ne!(event["type"], "error", "{event}");
            assert_ne!(event["type"], "agent_settled", "{event}");
            assert_ne!(event["record"]["event"]["type"], "tool_started", "{event}");
            if event["type"] == "internal_edit_preview" {
                assert_eq!(event["awaitFrame"], true, "{event}");
                let preview = event["text"].as_str().unwrap();
                assert!(preview.contains("+1 updated-value"));
                break (
                    event["operationId"].clone(),
                    event["diffSha256"]
                        .as_str()
                        .expect("preview digest")
                        .to_owned(),
                );
            }
        };
        assert_ne!(operation, stale);
        send(json!({"type":"edit_preview_ready","operation_id":stale}));
        let deadline = Instant::now() + Duration::from_millis(100);
        while let Ok(event) =
            events.recv_timeout(deadline.saturating_duration_since(Instant::now()))
        {
            assert_ne!(event["record"]["event"]["type"], "tool_started", "{event}");
        }
        assert_eq!(
            std::fs::read_to_string(&target).unwrap(),
            "original-value\n"
        );
        if cancel {
            send(json!({"type":"cancel"}));
        } else {
            // Change the diff after previewing while leaving the edit applicable.
            std::fs::write(&target, "inserted context\noriginal-value\n").unwrap();
        }
        send(json!({"type":"edit_preview_ready","operation_id":operation}));
        let mut started = false;
        let mut execution_digest = None;
        loop {
            let event = receive();
            let record = &event["record"]["event"];
            started |= record["type"] == "tool_started";
            if event["type"] == "internal_edit_execution_diff" {
                assert_eq!(event["operationId"], operation);
                assert_ne!(event["diffSha256"].as_str(), Some(preview_digest.as_str()));
                execution_digest = Some(event["diffSha256"].as_str().unwrap().to_owned());
            }
            if !cancel && record["type"] == "tool_finished" && record["operation_id"] == operation {
                let diff = record["outcome"]["detail"]["details"]["diff"]
                    .as_str()
                    .expect("numbered edit diff");
                assert!(diff.contains("+2 updated-value"));
                assert_eq!(
                    execution_digest.as_deref(),
                    Some(format!("{:x}", Sha256::digest(diff)).as_str())
                );
            }
            if event["type"] == "agent_settled" {
                assert_eq!(event["aborted"], cancel, "{event}");
                assert_eq!(event["success"], !cancel, "{event}");
                break;
            }
        }
        assert_eq!(started, !cancel);
        assert_eq!(execution_digest.is_some(), !cancel);
        assert_eq!(
            std::fs::read_to_string(&target).unwrap(),
            if cancel {
                "original-value\n"
            } else {
                "inserted context\nupdated-value\n"
            }
        );
        stale = operation;
    }
    let journal = std::fs::read_to_string(&session).unwrap();
    assert!(!journal.contains("internal_edit_preview"));
    assert!(!journal.contains("internal_edit_execution_diff"));
    assert!(!journal.contains("diffSha256"));
    send(json!({"type":"shutdown","force":false}));
    drop(input);
    assert!(child.0.wait().unwrap().success());
    reader.join().unwrap();
    server.join().unwrap();
}

fn large_edit_preview_matches_the_full_execution_diff() {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let filler = "x".repeat(60 * 1024);
    let context: String = (1..=12).map(|i| format!("context-{i:02}\n")).collect();
    for change_after_preview in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("sample.txt");
        let (original, edits) = if change_after_preview {
            (
                format!("early-before\n{context}old{filler}A\n"),
                json!([
                    {"oldText":"early-before","newText":"early-after"},
                    {"oldText":"old","newText":"new"}
                ]),
            )
        } else {
            (
                format!("old{filler}\n"),
                json!([{"oldText":"old","newText":"new"}]),
            )
        };
        std::fs::write(&path, &original).unwrap();
        let (endpoint, server) =
            edit_preview_model(vec![json!({"path":"sample.txt","edits":edits})], 1);
        let extension = edit_preview_extension(root.path());
        let mut child = Process(
            edit_preview_command(root.path(), &endpoint)
                .env("PI_RS_TEST_CAPTURE_EDIT_DETAILS", "1")
                .args([
                    "--terminal-managed-worker",
                    "--stdin-control",
                    "--trace",
                    "--session",
                ])
                // The internal worker receives the session path from its host.
                .arg(root.path().join("session.jsonl"))
                .arg("--extension")
                .arg(extension)
                .arg("serve")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        let mut input = child.0.stdin.take().unwrap();
        let (events, reader) = read_edit_preview_events(child.0.stdout.take().unwrap());
        let mut send = |event: serde_json::Value| {
            writeln!(input, "{event}").unwrap();
            input.flush().unwrap();
        };
        let receive = || {
            events
                .recv_timeout(Duration::from_secs(30))
                .expect("worker event")
        };
        send(json!({"type":"prompt","content":"edit sample file"}));
        let preview = loop {
            let event = receive();
            assert_ne!(event["type"], "error", "{event}");
            assert_ne!(event["type"], "agent_settled", "{event}");
            assert_ne!(event["record"]["event"]["type"], "tool_started", "{event}");
            if event["type"] == "internal_edit_preview" {
                break event;
            }
        };
        assert_eq!(preview["awaitFrame"], true);
        assert_eq!(preview["omitted"], false);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        let operation = &preview["operationId"];
        let excerpt = preview["text"].as_str().expect("preview excerpt");
        let preview_digest = preview["diffSha256"].as_str().expect("preview digest");
        assert!(excerpt.ends_with("[Output truncated at 50 KiB]"));

        let expected = if change_after_preview {
            assert!(excerpt.contains("early-after"));
            // Change the tail outside the excerpt without invalidating either replacement.
            std::fs::write(&path, format!("early-before\n{context}old{filler}B\n")).unwrap();
            format!("early-after\n{context}new{filler}B\n")
        } else {
            assert!(excerpt.starts_with("-1 old"));
            assert!(excerpt.contains("\n+1 new"));
            let full_diff = format!("-1 old{filler}\n+1 new{filler}");
            assert_eq!(preview_digest, format!("{:x}", Sha256::digest(full_diff)));
            format!("new{filler}\n")
        };
        send(json!({"type":"edit_preview_ready","operation_id":operation}));

        let mut execution_digest = None;
        let mut checked_result = false;
        loop {
            let event = receive();
            let record = &event["record"]["event"];
            assert_ne!(event["type"], "error", "{event}");
            if event["type"] == "internal_edit_execution_diff" {
                assert_eq!(&event["operationId"], operation);
                execution_digest = Some(
                    event["diffSha256"]
                        .as_str()
                        .expect("execution digest")
                        .to_owned(),
                );
            }
            if record["type"] == "tool_finished" && &record["operation_id"] == operation {
                assert_eq!(
                    record["outcome"],
                    json!({"status":"succeeded","detail":"Fixture edit committed"})
                );
                let details: serde_json::Value = serde_json::from_slice(
                    &std::fs::read(root.path().join("edit-details.json")).unwrap(),
                )
                .unwrap();
                let diff = details["diff"].as_str().expect("numbered edit diff");
                assert_eq!(details.as_object().unwrap().len(), 3);
                let actual = execution_digest
                    .as_deref()
                    .expect("execution digest arrived before result");
                assert_eq!(
                    diff, excerpt,
                    "preview and execution share the bounded excerpt"
                );
                assert!(
                    diff.strip_suffix("\n[Output truncated at 50 KiB]")
                        .is_some_and(|body| body.len() <= 50 * 1024)
                );
                if change_after_preview {
                    assert_ne!(actual, preview_digest, "the full diff changed");
                } else {
                    assert!(diff.contains("\n+1 new"));
                    assert_eq!(actual, preview_digest, "the full diff matches");
                }
                checked_result = true;
            }
            if event["type"] == "agent_settled" {
                assert_eq!(event["success"], true, "{event}");
                break;
            }
        }
        assert!(checked_result);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), expected);
        send(json!({"type":"shutdown","force":false}));
        drop(input);
        assert!(child.0.wait().unwrap().success());
        reader.join().unwrap();
        server.join().unwrap();
    }
}

fn edit_preview_stays_out_of_public_json_and_rpc() {
    use serde_json::{Value, json};
    let assert_public_event = |event: &Value| {
        assert_ne!(event["type"], "internal_edit_preview");
        assert_ne!(event["type"], "internal_edit_execution_diff");
    };
    for mode in ["json", "rpc"] {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("sample.txt");
        std::fs::write(&target, "original-value\n").unwrap();
        let (endpoint, server) = edit_preview_model(
            vec![json!({"path":"sample.txt","oldText":"original-value","newText":"updated-value"})],
            1,
        );
        let mut command = edit_preview_command(root.path(), &endpoint);
        command.args(["--mode", mode, "--no-session"]);
        if mode == "json" {
            let output = command.args(["-p", "edit sample file"]).output().unwrap();
            assert!(output.status.success(), "{output:?}");
            let stdout = String::from_utf8(output.stdout).unwrap();
            for line in stdout.lines() {
                let event: Value = serde_json::from_str(line).unwrap();
                assert_public_event(&event);
            }
            assert!(stdout.contains("Edit fixture finished"), "{stdout}");
        } else {
            let mut child = Process(
                command
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .spawn()
                    .unwrap(),
            );
            let mut input = child.0.stdin.take().unwrap();
            let (events, reader) = read_edit_preview_events(child.0.stdout.take().unwrap());
            writeln!(
                input,
                "{}",
                json!({"type":"prompt","id":"edit","message":"edit sample file"})
            )
            .unwrap();
            input.flush().unwrap();
            loop {
                let event = events
                    .recv_timeout(Duration::from_secs(30))
                    .expect("RPC event");
                assert_public_event(&event);
                if event["type"] == "agent_end" {
                    assert_eq!(event["success"], true, "{event}");
                    assert!(
                        event.to_string().contains("Edit fixture finished"),
                        "{event}"
                    );
                    break;
                }
            }
            drop(input);
            assert!(child.0.wait().unwrap().success());
            reader.join().unwrap();
            for event in events.try_iter() {
                assert_public_event(&event);
            }
        }
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "updated-value\n");
        server.join().unwrap();
    }
}

fn slow_large_edit_reports_omitted_preview_before_mutation() {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("large.txt");
    let old = (0..70_000)
        .map(|i| format!("a{i:06}\n"))
        .collect::<String>();
    let new = (0..70_000)
        .map(|i| format!("b{i:06}\n"))
        .collect::<String>();
    std::fs::write(&path, &old).unwrap();
    let owner = std::env::var_os("HOME").unwrap_or_default();
    let lock_dir = std::env::temp_dir().join(format!(
        "pi-rs-file-locks-{:x}",
        Sha256::digest(owner.as_encoded_bytes())
    ));
    std::fs::create_dir_all(&lock_dir).unwrap();
    let canonical = path.canonicalize().unwrap();
    let lock_path = lock_dir.join(format!(
        "{:x}.lock",
        Sha256::digest(canonical.as_os_str().as_encoded_bytes())
    ));
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path)
        .unwrap();
    lock.lock().unwrap();

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let args = json!({"path":"large.txt","edits":[{"oldText":old,"newText":new}]}).to_string();
    let server = std::thread::spawn(move || {
        let mut socket = loop {
            let (mut socket, _) = listener.accept().unwrap();
            prepare_gate(&socket);
            let mut reader = BufReader::new(&socket);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let post = line.starts_with("POST ");
            let mut length = 0;
            loop {
                line.clear();
                if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            reader.read_exact(&mut vec![0; length]).unwrap();
            if post {
                break socket;
            }
            socket
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .unwrap();
        };
        let delta = json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,
            "id":"large-edit","type":"function","function":{"name":"edit","arguments":args}
        }]},"finish_reason":null}]});
        let finish = json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]});
        let body = format!("data: {delta}\n\ndata: {finish}\n\ndata: [DONE]\n\n");
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    });
    let (mut master, _process) = spawn_capability_test_terminal(
        Command::new(env!("CARGO_BIN_EXE_pi"))
            .current_dir(root.path())
            .env("PI_RS_HOME", root.path().join("home"))
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("no_proxy", "127.0.0.1,localhost")
            .env("TERM", "xterm-256color")
            .args([
                "--no-session",
                "--no-trust",
                "--no-mcp",
                "--offline",
                "--model",
                "fixture",
                "--endpoint",
                &endpoint,
                "--tui-mode",
                "regular",
            ]),
    );
    output_until_with_timeout(&mut master, Duration::from_secs(20), |text| {
        text.contains("Ctrl+O")
    });
    master.write_all(b"edit the large file\r").unwrap();
    output_until_with_timeout(&mut master, Duration::from_secs(30), |text| {
        text.contains("Edit preview omitted: preview exceeded the time limit.")
    });
    assert!(
        std::fs::read_to_string(&path)
            .unwrap()
            .starts_with("a000000\n")
    );
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 70_000 * 8);
    master.write_all(b"\x1b").unwrap();
    lock.unlock().unwrap();
    server.join().unwrap();
}
