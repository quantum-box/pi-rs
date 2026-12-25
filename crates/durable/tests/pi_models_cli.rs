//! `pi-rs-durable` without --db or --endpoint, asking a stand-in for `pi`.
#![cfg(all(unix, feature = "text-cli"))]

use std::{
    fs,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
};

/// Answers like `pi --internal-model-bridge` and logs every request.
const HOST: &str = r#"#!/bin/sh
read -r line
printf '%s\n' "$* $line" >> "$(dirname "$0")/requests"
case "$line" in
  *'"op":"info"'*) echo '{"type":"info","provider":"fake","model":"fake-1","contextWindow":100000,"maxOutputTokens":1234}' ;;
  *'"op":"prompt"'*) echo '{"type":"prepared","text":"composed by pi"}' ;;
  *'"op":"mcpServers"'*) cat "$(dirname "$0")/mcp" 2>/dev/null || echo '{"type":"prepared","text":"{}"}' ;;
  *'"op":"input"'*) echo '{"type":"prepared","text":"expanded by pi"}' ;;
  *) echo 'not a reply'
     echo '{"type":"text","text":"hello from pi"}'
     echo '{"type":"complete","calls":[],"usage":null}' ;;
esac
"#;

struct Fixture {
    root: tempfile::TempDir,
    host: PathBuf,
}

impl Fixture {
    fn new(script: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("work")).unwrap();
        let host = root.path().join("pi");
        fs::write(&host, script).unwrap();
        fs::set_permissions(&host, fs::Permissions::from_mode(0o755)).unwrap();
        Self { root, host }
    }

    fn run(&self, arguments: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
            .current_dir(self.root.path().join("work"))
            .env("PI_RS_HOME", self.root.path().join("agent"))
            .arg("--model-host")
            .arg(&self.host)
            .args(arguments)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    }

    fn requests(&self) -> String {
        fs::read_to_string(self.root.path().join("requests")).unwrap()
    }

    fn databases(&self) -> Vec<PathBuf> {
        let Ok(directories) = fs::read_dir(self.root.path().join("agent/durable")) else {
            return Vec::new();
        };
        directories
            .flat_map(|directory| fs::read_dir(directory.unwrap().path()).unwrap())
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|kind| kind == "sqlite"))
            .collect()
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn conversation_id(output: &Output) -> String {
    text(&output.stderr)
        .lines()
        .find_map(|line| line.strip_prefix("Conversation "))
        .expect("conversation id")
        .to_owned()
}

#[test]
fn a_prompt_alone_starts_a_saved_conversation_with_coding_tools() {
    let fixture = Fixture::new(HOST);
    let first = fixture.run(&["hi"]);
    assert!(first.status.success(), "{}", text(&first.stderr));
    assert_eq!(text(&first.stdout), "hello from pi\n");

    let id = conversation_id(&first);
    let databases = fixture.databases();
    assert_eq!(databases.len(), 1);
    assert_eq!(databases[0].file_stem().unwrap(), id.as_str());
    let requests = fixture.requests();
    assert!(requests.contains("--internal-model-bridge --no-session"));
    assert!(requests.contains("--provider fake --model fake-1"));
    assert!(requests.contains(r#""model":"fake-1""#), "{requests}");
    assert!(requests.contains(r#""max_output_tokens":1234"#));
    assert!(requests.contains(r#""name":"bash""#));
    // pi composes the system prompt, reading context files itself.
    assert!(requests.contains(r#""content":"composed by pi""#));
    assert!(
        requests
            .lines()
            .any(|line| line.contains(r#""op":"prompt""#)
                && line.contains("--workspace")
                && !line.contains("--no-context-files"))
    );
    assert!(!requests.contains("--thinking"));

    // The ID is enough to continue: provider and model are saved.
    let second = fixture.run(&["--conversation", &id, "again"]);
    assert!(second.status.success(), "{}", text(&second.stderr));
    assert_eq!(conversation_id(&second), id);
    assert_eq!(fixture.databases().len(), 1);
    assert!(
        fixture.requests().lines().any(
            |line| line.starts_with("--provider fake --model fake-1") && line.contains("again")
        )
    );
}

#[test]
fn flags_reach_pi_and_tools_can_be_turned_off() {
    let fixture = Fixture::new(HOST);
    let output = fixture.run(&[
        "--provider",
        "fake",
        "--model",
        "alias",
        "--thinking",
        "high",
        "--no-tools",
        "--session-id",
        "notes",
        "hi",
    ]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    let requests = fixture.requests();
    assert!(requests.contains("--thinking high --provider fake --model alias"));
    assert!(requests.contains(r#""tools":[]"#), "{requests}");

    let again = fixture.run(&["--session-id", "notes", "--no-tools", "more"]);
    assert!(again.status.success(), "{}", text(&again.stderr));
    assert_eq!(conversation_id(&again), conversation_id(&output));
}

#[test]
fn a_missing_conversation_and_a_failing_pi_say_why() {
    let fixture = Fixture::new(HOST);
    let missing = fixture.run(&[
        "--conversation",
        "00000000-0000-4000-8000-000000000000",
        "hi",
    ]);
    assert!(!missing.status.success());
    assert!(text(&missing.stderr).contains("no saved conversation"));
    assert!(fixture.databases().is_empty());

    let broken = Fixture::new("#!/bin/sh\necho 'Error: configuration: no API key' >&2\nexit 1\n");
    let output = broken.run(&["hi"]);
    assert!(!output.status.success());
    assert!(text(&output.stderr).contains("no API key"));
    assert!(broken.databases().is_empty());
}

#[test]
fn a_named_database_keeps_coding_tools_opt_in() {
    let fixture = Fixture::new(HOST);
    let database = fixture.root.path().join("named.sqlite");
    let output = fixture.run(&["--db", path(&database), "hi"]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    assert!(fixture.requests().contains(r#""tools":[]"#));
    assert!(fixture.databases().is_empty());

    let refused = fixture.run(&["--db", path(&database), "--tools", "read", "hi"]);
    assert!(!refused.status.success());
    assert!(text(&refused.stderr).contains("--tools needs --coding-tools"));
}

fn path(path: &Path) -> &str {
    path.to_str().unwrap()
}

#[test]
fn continue_picks_the_conversation_used_last() {
    let fixture = Fixture::new(HOST);
    // Nothing is saved yet, so --continue starts a conversation.
    let first = fixture.run(&["-c", "one"]);
    assert!(first.status.success(), "{}", text(&first.stderr));
    let second = fixture.run(&["--no-tools", "two"]);
    let (first, second) = (conversation_id(&first), conversation_id(&second));
    assert_ne!(first, second);

    // The later one was saved without tools and resumes without them.
    let continued = fixture.run(&["--continue", "three"]);
    assert!(continued.status.success(), "{}", text(&continued.stderr));
    assert_eq!(conversation_id(&continued), second);

    // Using the earlier one again makes it the latest.
    std::thread::sleep(std::time::Duration::from_millis(20));
    let resumed = fixture.run(&["--conversation", &first, "four"]);
    assert!(resumed.status.success(), "{}", text(&resumed.stderr));
    std::thread::sleep(std::time::Duration::from_millis(20));
    let continued = fixture.run(&["-c", "five"]);
    assert_eq!(conversation_id(&continued), first);
    assert_eq!(fixture.databases().len(), 2);
}

#[test]
fn resume_without_a_terminal_says_what_to_use() {
    let fixture = Fixture::new(HOST);
    let output = fixture.run(&["-r", "hi"]);
    assert!(!output.status.success());
    assert!(text(&output.stderr).contains("--continue"));
}

#[test]
fn naming_a_model_on_resume_switches_the_conversation() {
    // Echo the model that was asked for, as `pi` would resolve it.
    let fixture = Fixture::new(
        r#"#!/bin/sh
read -r line
printf '%s\n' "$* $line" >> "$(dirname "$0")/requests"
provider=fake
model=fake-1
while [ $# -gt 0 ]; do
  case "$1" in
    --provider) provider=$2 ;;
    --model) model=$2 ;;
  esac
  shift
done
case "$line" in
  *'"op":"info"'*) printf '{"type":"info","provider":"%s","model":"%s","contextWindow":100000,"maxOutputTokens":100}\n' "$provider" "$model" ;;
  *'"op":"prompt"'*) echo '{"type":"prepared","text":"composed by pi"}' ;;
  *'"op":"mcpServers"'*) cat "$(dirname "$0")/mcp" 2>/dev/null || echo '{"type":"prepared","text":"{}"}' ;;
  *) printf '{"type":"text","text":"%s/%s"}\n' "$provider" "$model"
     echo '{"type":"complete","calls":[],"usage":null}' ;;
esac
"#,
    );
    let first = fixture.run(&["hi"]);
    assert!(first.status.success(), "{}", text(&first.stderr));
    let id = conversation_id(&first);

    let switched = fixture.run(&["-c", "--provider", "other", "--model", "second", "hi"]);
    assert!(switched.status.success(), "{}", text(&switched.stderr));
    assert_eq!(conversation_id(&switched), id);
    assert_eq!(text(&switched.stdout), "other/second\n");

    // The new choice is what the conversation keeps.
    let kept = fixture.run(&["--conversation", &id, "hi"]);
    assert!(kept.status.success(), "{}", text(&kept.stderr));
    assert_eq!(text(&kept.stdout), "other/second\n");

    // --rpc switches an idle conversation, which the terminal's /model uses.
    let mut child = Command::new(env!("CARGO_BIN_EXE_pi-rs-durable"))
        .current_dir(fixture.root.path().join("work"))
        .env("PI_RS_HOME", fixture.root.path().join("agent"))
        .arg("--model-host")
        .arg(&fixture.host)
        .args(["--conversation", &id, "--rpc"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(
            b"{\"type\":\"set_model\",\"id\":\"1\",\"modelId\":\"third\"}\n{\"type\":\"get_state\",\"id\":\"2\"}\n",
        )
        .unwrap();
    let output = child.wait_with_output().unwrap();
    let replies = text(&output.stdout);
    let replies: Vec<serde_json::Value> = replies
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let reply = |id: &str| {
        replies
            .iter()
            .find(|reply| reply["id"] == id)
            .unwrap_or_else(|| panic!("no reply {id}: {replies:?}"))
    };
    assert_eq!(reply("1")["data"]["id"], "third", "{replies:?}");
    assert_eq!(reply("2")["data"]["model"]["id"], "third");
    let after = fixture.run(&["--conversation", &id, "hi"]);
    assert_eq!(text(&after.stdout), "fake/third\n");
}

#[test]
fn files_and_commands_are_prepared_by_pi() {
    let fixture = Fixture::new(HOST);
    let output = fixture.run(&["@notes.md", "summarize"]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    let requests = fixture.requests();
    assert!(requests.contains(r#""op":"input","parts":["@notes.md","summarize"]"#));
    assert!(
        requests.contains(r#""content":"expanded by pi""#),
        "{requests}"
    );

    let plain = Fixture::new(HOST);
    assert!(plain.run(&["just", "words"]).status.success());
    let requests = plain.requests();
    assert!(!requests.contains(r#""op":"input""#));
    assert!(requests.contains(r#""content":"just words""#), "{requests}");
}

/// A stdio MCP server with one tool.
const SERVER: &str = r#"
import json, sys
for line in sys.stdin:
    request = json.loads(line)
    if "id" not in request:
        continue
    method = request["method"]
    if method == "initialize":
        result = {"protocolVersion": request["params"]["protocolVersion"],
                  "serverInfo": {"name": "fixture", "version": "1"}, "capabilities": {"tools": {}}}
    elif method == "tools/list":
        result = {"tools": [{"name": "lookup", "description": "Look it up",
                             "inputSchema": {"type": "object"}}]}
    else:
        result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
"#;

#[test]
fn configured_mcp_servers_add_their_tools() {
    let fixture = Fixture::new(HOST);
    let server = fixture.root.path().join("server.py");
    fs::write(&server, SERVER).unwrap();
    let servers = serde_json::json!({
        "fixture": {"command": "python3", "args": [server]},
        "off": {"command": "false", "enabled": false},
        "broken": {"command": "/nonexistent-mcp-server"},
    });
    let reply = serde_json::json!({"type": "prepared", "text": servers.to_string()});
    fs::write(fixture.root.path().join("mcp"), format!("{reply}\n")).unwrap();

    let output = fixture.run(&["hi"]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    let warnings = text(&output.stderr);
    assert!(warnings.contains("MCP server broken"), "{warnings}");
    assert!(!warnings.contains("MCP server off"), "{warnings}");
    assert!(
        fixture
            .requests()
            .contains(r#""name":"mcp__fixture__lookup""#),
        "{}",
        fixture.requests()
    );

    let without = fixture.run(&["--no-mcp", "hi"]);
    assert!(without.status.success());
    assert!(!text(&without.stderr).contains("MCP server"));
}
