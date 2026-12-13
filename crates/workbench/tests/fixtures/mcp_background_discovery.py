"""Gate a real stdio handshake or tool listing while pi uses a loopback model."""

from contextlib import contextmanager
import http.server
import json
import os
from pathlib import Path
import queue
import subprocess
import sys
import tempfile
import threading
import time


def wait_for(path, timeout):
    deadline = time.monotonic() + timeout
    while not path.exists():
        assert time.monotonic() < deadline, f"timed out waiting for {path.name}"
        time.sleep(0.01)


def stdio(root, mode):
    gate = "tools/list" if mode == "list" else "initialize"
    for line in sys.stdin:
        request = json.loads(line)
        method = request["method"]
        if method == "initialize":
            (root / "pid").write_text(str(os.getpid()))
            result = {
                "protocolVersion": request["params"]["protocolVersion"],
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fixture", "version": "1"},
                "instructions": "Fixture server summary.",
            }
        elif method == "tools/list":
            result = {"tools": [{
                "name": "hello",
                "description": "Get the fixture greeting",
                "inputSchema": {"type": "object"},
            }]}
        elif method == "tools/call":
            (root / "called").write_text(request["params"]["name"])
            result = {"content": [{"type": "text", "text": "late MCP greeting"}]}
        else:
            continue
        if method == gate:
            timestamp = root / "gate-timestamp"
            timestamp.write_text(str(time.monotonic()))
            timestamp.rename(root / "gated")
            wait_for(root / "release", 30)
            if mode == "fail":
                return
        print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)


def tool_calls(calls):
    return [
        {"delta": {"tool_calls": [
            {
                "index": index,
                "id": f"call-{index}",
                "type": "function",
                "function": {"name": name, "arguments": json.dumps(args)},
            }
            for index, (name, args) in enumerate(calls)
        ]}, "finish_reason": None},
        {"delta": {}, "finish_reason": "tool_calls"},
    ]


@contextmanager
def model_fixture(root, calls=(), wait_for_stdio=False):
    requests = []
    first_request = threading.Event()
    first_reply = threading.Event()
    second_request = threading.Event()

    class Chat(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append(((root / "release").exists(), request))
            first = len(requests) == 1
            if first:
                first_request.set()
                if wait_for_stdio:
                    wait_for(root / "gated", 6)
            else:
                second_request.set()
            events = tool_calls(calls) if first and calls else [
                {"delta": {"content": "fixture answer"}, "finish_reason": "stop"}
            ]
            body = "".join(
                f"data: {json.dumps({'choices': [{'index': 0, **event}]})}\n\n"
                for event in events
            ).encode() + b"data: [DONE]\n\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            if first:
                first_reply.set()

        def log_message(self, *args):
            pass

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Chat) as chat:
        thread = threading.Thread(target=chat.serve_forever, daemon=True)
        thread.start()
        try:
            endpoint = f"http://127.0.0.1:{chat.server_port}/v1/chat/completions"
            yield endpoint, requests, first_request, first_reply, second_request
        finally:
            chat.shutdown()
            thread.join()


def configure(root, exposure="codemode", mode="ok", overrides=None):
    server = {
        "command": sys.executable,
        "args": [__file__, "--stdio", str(root), mode],
        "exposure": exposure,
    }
    if overrides:
        server["toolExposure"] = overrides
    (root / "mcp.json").write_text(json.dumps({"mcpServers": {"slow": server}}))
    (root / "settings.json").write_text(json.dumps({"radiusIntroShown": True}))


def command(cli, root, endpoint):
    return [
        cli, "--agent-dir", str(root), "--no-trust", "--offline",
        "--provider", "ollama", "--model", "fixture", "--endpoint", endpoint,
    ]


def subprocess_env():
    return {key: value for key, value in os.environ.items() if not key.lower().endswith("proxy")}


def offered(request):
    return {tool["function"]["name"] for tool in request.get("tools", [])}


def assert_stopped(pid, deadline):
    if os.name != "posix":
        return
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.02)
    raise AssertionError(f"MCP fixture process {pid} survived CLI shutdown")


def check(cli, scenario, exposure="codemode", overrides=None):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        (root / "independent.txt").write_text("independent tool result")
        mode = {"failed": "fail", "foreground-deadline": "list"}.get(scenario, "ok")
        configure(root, exposure, mode, overrides)
        codemode = ("codemode", {"code": "return await tools.mcp__slow__hello({});"})
        search = ("tool_search", {"query": "fixture greeting"})
        calls = {
            "codemode": [codemode],
            "search": [search],
            "failed": [codemode],
            "foreground-deadline": [("codemode", {"code": "return 1234;"})],
            "dispatch-deadline": [
                ("codemode", {"code": "return 1234;"}),
                ("read", {"path": "independent.txt"}),
            ],
        }.get(scenario, [])
        with model_fixture(root, calls, wait_for_stdio=scenario == "shutdown") as model:
            endpoint, requests, first_request, first_reply, second_request = model
            args = command(cli, root, endpoint) + ["--no-session"]
            if scenario == "search" and exposure != "deferred":
                args.extend(["--tools", "tool_search"])
            if scenario == "foreground-deadline":
                args.extend(["--tools", "+codemode"])
            if scenario == "dispatch-deadline":
                args.extend(["--model-timeout-secs", "2"])
            args.extend(["-p", "Give a short fixture answer"])
            process = subprocess.Popen(
                args, cwd=root, env=subprocess_env(), stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True,
            )
            try:
                wait_for(root / "gated", 10)
                shutdown_deadline = None
                if scenario == "foreground":
                    assert not first_request.wait(0.25), requests
                    (root / "release").touch()
                elif scenario == "shutdown":
                    # The fixture has received initialize and is still gated.
                    # Initialization itself times out at ten seconds.
                    shutdown_deadline = float((root / "gated").read_text()) + 5
                    assert first_reply.wait(2), requests
                elif scenario in ("foreground-deadline", "codemode", "search", "failed"):
                    assert first_reply.wait(13 if scenario == "foreground-deadline" else 7), requests
                    assert not second_request.wait(0.25), requests
                    (root / "release").touch()
                stdout, stderr = process.communicate(
                    timeout=shutdown_deadline - time.monotonic() if shutdown_deadline else 20,
                )
                assert process.returncode == 0, (scenario, stdout, stderr)
                assert "fixture answer" in stdout, (scenario, stdout, stderr)
                assert len(requests) == (2 if calls else 1), requests
                released, first = requests[0]
                assert released == (scenario == "foreground"), requests
                if scenario == "foreground":
                    assert "mcp__slow__hello" in offered(first), first
                else:
                    assert "mcp__slow__hello" not in offered(first), first
                    assert ("tool_search" if scenario == "search" else "codemode") in offered(first), first
                    assert "slow: connecting" in json.dumps(first["messages"]), first
                if calls:
                    released, second = requests[1]
                    assert released == (scenario != "dispatch-deadline"), second
                    messages = json.dumps(second["messages"])
                    if scenario == "failed":
                        assert "MCP slow" in stderr, stderr
                        assert "slow: failed" in messages, second
                    elif scenario == "dispatch-deadline":
                        assert "read" in offered(first), first
                        tool_results = json.dumps([m for m in second["messages"] if m["role"] == "tool"])
                        assert "1234" in tool_results and "independent tool result" in tool_results, second
                    elif scenario == "foreground-deadline":
                        assert "mcp__slow__hello" in offered(second), second
                    else:
                        assert "Fixture server summary." in messages, second
                        if scenario == "codemode":
                            assert (root / "called").read_text() == "hello"
                            assert "late MCP greeting" in messages, second
                        else:
                            assert "mcp__slow__hello" in offered(second), second
                if shutdown_deadline:
                    assert time.monotonic() < shutdown_deadline
                    assert not (root / "release").exists()
                assert_stopped(
                    int((root / "pid").read_text()),
                    shutdown_deadline or time.monotonic() + 3,
                )
            finally:
                (root / "release").touch()
                if process.poll() is None:
                    process.kill()
                    process.communicate()


class Worker:
    def __init__(self, process):
        self.process = process
        self.events = queue.Queue()
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()

    def read(self):
        try:
            for line in self.process.stdout:
                try:
                    self.events.put(json.loads(line))
                except json.JSONDecodeError:
                    continue
        finally:
            self.events.put(None)

    def send(self, **message):
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def expect(self, event_type, matches=lambda event: True):
        deadline = time.monotonic() + 5
        seen = []
        while time.monotonic() < deadline:
            try:
                event = self.events.get(timeout=max(0, deadline - time.monotonic()))
            except queue.Empty:
                break
            assert event is not None, seen
            seen.append(event)
            if event["type"] == event_type and matches(event):
                return event
        raise AssertionError((event_type, seen))

    def reply(self, request, value):
        self.send(type="extension_ui_response", id=request["id"], value=value)


def check_manager(cli, scenario):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        configure(root)
        with model_fixture(root) as (endpoint, requests, _, _, _), (root / "stderr").open("w+") as log:
            args = command(cli, root, endpoint) + ["--session", str(root / "session.jsonl"), "serve"]
            with subprocess.Popen(
                args, cwd=root, env=subprocess_env(), stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=log, text=True,
            ) as process:
                worker = Worker(process)
                try:
                    wait_for(root / "gated", 8)
                    worker.expect("backend_ready")
                    worker.send(type="mcp_status", inspect=True)
                    listing = worker.expect("extension_ui_request", lambda e: e.get("title") == "MCP servers")
                    assert "slow · connecting · 0 tools" in listing["options"][0], listing
                    if scenario == "manager-list":
                        (root / "release").touch()
                        worker.expect("extension_ui_cancelled", lambda e: e["id"] == listing["id"])
                        listing = worker.expect("extension_ui_request", lambda e: e.get("title") == "MCP servers")
                        assert "slow · connected · 1 tool" in listing["options"][0], listing
                    worker.reply(listing, listing["options"][0])
                    detail = worker.expect("extension_ui_request", lambda e: e.get("title") == "MCP server · slow")
                    if scenario == "manager-detail":
                        assert "Status · connecting" in json.dumps(detail, ensure_ascii=False), detail
                        (root / "release").touch()
                        worker.expect("extension_ui_cancelled", lambda e: e["id"] == detail["id"])
                        detail = worker.expect("extension_ui_request", lambda e: e.get("title") == "MCP server · slow")
                    if scenario == "disable":
                        worker.reply(detail, "toggle")
                        detail = worker.expect("extension_ui_request", lambda e: e.get("title") == "MCP server · slow")
                        assert "Status · disabled" in json.dumps(detail, ensure_ascii=False), detail
                    else:
                        assert "Status · connected" in json.dumps(detail, ensure_ascii=False), detail
                        assert any(action["value"] == "tools" for action in detail["actions"]), detail
                    worker.reply(detail, "back")
                    listing = worker.expect("extension_ui_request", lambda e: e.get("title") == "MCP servers")
                    worker.reply(listing, None)
                    assert worker.expect("agent_settled")["success"]
                    if scenario == "disable":
                        worker.send(type="prompt", content="Give a short fixture answer")
                        assert worker.expect("agent_settled")["success"]
                        assert len(requests) == 1, requests
                        request = requests[0][1]
                        assert "slow: connecting" not in json.dumps(request["messages"]), request
                        assert "codemode" not in offered(request), request
                    process.stdin.close()
                    assert process.wait(timeout=5) == 0
                finally:
                    (root / "release").touch()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    worker.reader.join()


if __name__ == "__main__":
    if sys.argv[1] == "--stdio":
        stdio(Path(sys.argv[2]), sys.argv[3])
    else:
        cli, scenario = sys.argv[1:]
        if scenario == "discovery":
            check(cli, "foreground", "direct")
            check(cli, "foreground", "codemode", {"hello": "direct"})
            check(cli, "codemode")
            check(cli, "search")
            check(cli, "search", "deferred")
            check(cli, "failed")
        elif scenario in ("disable", "manager-list", "manager-detail"):
            check_manager(cli, scenario)
        else:
            check(cli, scenario, "direct" if scenario == "foreground-deadline" else "codemode")
