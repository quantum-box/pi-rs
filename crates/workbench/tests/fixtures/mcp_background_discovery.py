"""Gate a real stdio handshake while pi -p talks to a loopback model."""

import http.server
import json
import os
from pathlib import Path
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


def stdio(root, fail):
    for line in sys.stdin:
        request = json.loads(line)
        method = request["method"]
        if method == "initialize":
            (root / "pid").write_text(str(os.getpid()))
            (root / "initializing").touch()
            wait_for(root / "release", 30)
            if fail:
                return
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
        print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)


def completion(content):
    return [{"delta": {"content": content}, "finish_reason": "stop"}]


def tool_call(name, args):
    return [
        {"delta": {"tool_calls": [{
            "index": 0,
            "id": "call-1",
            "type": "function",
            "function": {"name": name, "arguments": json.dumps(args)},
        }]}, "finish_reason": None},
        {"delta": {}, "finish_reason": "tool_calls"},
    ]


def assert_stopped(pid):
    if os.name != "posix":
        return
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.02)
    raise AssertionError(f"MCP fixture process {pid} survived CLI shutdown")


def check(cli, scenario, exposure, overrides=None):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        fail = scenario == "failed"
        action = {
            "codemode": ("codemode", {"code": "return await tools.mcp__slow__hello({});"}),
            "search": ("tool_search", {"query": "fixture greeting"}),
            "failed": ("codemode", {"code": "return await tools.mcp__slow__hello({});"}),
        }.get(scenario)
        first_model_request = threading.Event()
        first_reply_written = threading.Event()
        second_model_request = threading.Event()
        requests = []

        class Chat(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                requests.append(((root / "release").exists(), request))
                first = len(requests) == 1
                if first:
                    first_model_request.set()
                else:
                    second_model_request.set()

                # Leave initialization gated through the first model reply for
                # the text-only case so normal CLI shutdown has to cancel it.
                if first and scenario == "unused":
                    wait_for(root / "initializing", 8)
                events = tool_call(*action) if first and action else completion("fixture answer")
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
                    first_reply_written.set()

            def log_message(self, *args):
                pass

        server = {
            "command": sys.executable,
            "args": [__file__, "--stdio", str(root), "fail" if fail else "ok"],
            "exposure": exposure,
        }
        if overrides:
            server["toolExposure"] = overrides
        (root / "mcp.json").write_text(json.dumps({"mcpServers": {"slow": server}}))
        (root / "settings.json").write_text(json.dumps({"radiusIntroShown": True}))
        env = {key: value for key, value in os.environ.items() if not key.lower().endswith("proxy")}
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Chat) as chat:
            thread = threading.Thread(target=chat.serve_forever, daemon=True)
            thread.start()
            endpoint = f"http://127.0.0.1:{chat.server_port}/v1/chat/completions"
            args = [
                cli, "--agent-dir", str(root), "--no-trust", "--no-session", "--offline",
                "--provider", "ollama", "--model", "fixture", "--endpoint", endpoint,
            ]
            if scenario == "search":
                args.extend(["--tools", "tool_search"])
            args.extend(["-p", "Give a short fixture answer"])
            process = subprocess.Popen(
                args, cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            try:
                wait_for(root / "initializing", 10)
                if scenario == "foreground":
                    assert not first_model_request.wait(0.25), requests
                    (root / "release").touch()
                elif action:
                    assert first_reply_written.wait(8), requests
                    assert not second_model_request.wait(0.25), requests
                    (root / "release").touch()
                stdout, stderr = process.communicate(timeout=20)
                assert process.returncode == 0, (scenario, stdout, stderr)
                assert "fixture answer" in stdout, (scenario, stdout, stderr)
                assert len(requests) == (2 if action else 1), requests

                released, first = requests[0]
                assert released == (scenario == "foreground"), requests
                offered = {tool["function"]["name"] for tool in first.get("tools", [])}
                if scenario == "foreground":
                    assert "mcp__slow__hello" in offered, offered
                else:
                    assert "mcp__slow__hello" not in offered, offered
                    assert ("tool_search" if scenario == "search" else "codemode") in offered, offered
                    assert "slow: connecting" in json.dumps(first["messages"]), first
                if action:
                    released, second = requests[1]
                    assert released, second
                    messages = json.dumps(second["messages"])
                    if fail:
                        assert "MCP slow" in stderr, stderr
                        assert "slow: failed" in messages, second
                    else:
                        assert "Fixture server summary." in messages, second
                        if scenario == "codemode":
                            assert (root / "called").read_text() == "hello"
                            assert "late MCP greeting" in messages, second
                        else:
                            offered = {tool["function"]["name"] for tool in second.get("tools", [])}
                            assert "mcp__slow__hello" in offered, offered
                if scenario == "unused":
                    assert not (root / "release").exists()
                assert_stopped(int((root / "pid").read_text()))
            finally:
                (root / "release").touch()
                if process.poll() is None:
                    process.kill()
                    process.communicate()
                chat.shutdown()
                thread.join()


if __name__ == "__main__":
    if sys.argv[1] == "--stdio":
        stdio(Path(sys.argv[2]), sys.argv[3] == "fail")
    else:
        cli = sys.argv[1]
        check(cli, "unused", "codemode")
        check(cli, "foreground", "direct")
        check(cli, "foreground", "codemode", {"hello": "direct"})
        check(cli, "codemode", "codemode")
        check(cli, "search", "codemode")
        check(cli, "failed", "codemode")
