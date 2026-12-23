"""Exercise MCP negotiation through the native CLI with local stdio and HTTP peers."""

import http.server
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

# HTTPServer looks up its host name when it binds; on macOS CI runners that takes
# about 35 seconds for every server a test starts.
socket.getfqdn = lambda name="": name or "localhost"


VERSION = "2026-07-28"
STDIO_TIMEOUT = 5
TOOLS = {"tools": [{"name": "hello", "inputSchema": {"type": "object"}}]}


def answer(request, case):
    method = request["method"]
    if method == "initialize":
        if case in {"legacy", "legacy_january", "unknown_version", "stateless_result", "version_restart", "version_mismatch", "notification_error"}:
            protocol = {
                "legacy_january": "2025-01-01",
                "unknown_version": "2025-01-02",
                "stateless_result": VERSION,
                "version_restart": VERSION,
                "version_mismatch": VERSION,
            }.get(case, request["params"]["protocolVersion"])
            result = {
                "protocolVersion": protocol,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fixture", "version": "1"},
            }
        elif case == "invalid_result":
            result = {"capabilities": {}}
        else:
            request_id = request["id"]
            if case == "wrong_id":
                request_id = "unrelated"
            return {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {"code": -32601, "message": "initialize rejected"},
            }
    elif method == "server/discover":
        result = {
            "resultType": "complete",
            "ttlMs": 0,
            "cacheScope": "private",
            "supportedVersions": [VERSION],
            "capabilities": {"tools": {}},
        }
    elif method == "tools/list":
        result = TOOLS
    else:
        return None
    return {"jsonrpc": "2.0", "id": request["id"], "result": result}


def version_rejection(request):
    return {
        "jsonrpc": "2.0", "id": request["id"],
        "error": {"code": -32022, "message": "Version refused", "data": {"supported": [VERSION]}},
    }


def stdio(case, trace_path):
    if case == "restart_stubborn" and os.name == "posix":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    with open(trace_path, "a", encoding="utf-8", buffering=1) as trace:
        print(f"spawn:{os.getpid()}", file=trace)
        initialized = False
        next_id = 0
        for line in sys.stdin:
            request = json.loads(line)
            method = request["method"]
            print(method, file=trace)
            if "id" in request:
                # The old native client started at zero. The stateless retry
                # must continue the same small sequence within each process.
                assert request["id"] == next_id <= 2**31 - 1, request
                next_id += 1
            if case == "disconnect":
                return
            if case == "timeout" and method == "server/discover":
                os.close(sys.stderr.fileno())
                time.sleep(20)
                print("stall expired", file=trace)
                return
            response = answer(request, case)
            if method == "initialize":
                initialized = True
            if method == "server/discover":
                if case == "version_reject" or (
                    initialized and case in {"version_restart", "restart_eof", "restart_stubborn"}
                ):
                    response = version_rejection(request)
                if case == "version_mismatch":
                    response["result"]["supportedVersions"] = ["2025-11-25"]
            if response is not None:
                print(json.dumps(response), flush=True)
            if case == "restart" and method == "initialize":
                return
            if case == "restart_stubborn" and initialized and method == "server/discover":
                # This instance refuses to read stdin again after rejecting discovery.
                time.sleep(10)
                print("stall expired", file=trace)
                return
        if case == "restart_eof" and initialized:
            # A shutdown notification larger than the pipe must drain before
            # the old server can finish releasing its state and exit.
            print(json.dumps({
                "jsonrpc": "2.0", "method": "notifications/message",
                "params": {"level": "info", "data": "x" * (2 * 1024 * 1024)},
            }), flush=True)
            print("stdin-eof", file=trace)


def run_cli(cli, root, entries):
    agent = root / "agent"
    agent.mkdir(exist_ok=True)
    config = agent / "mcp.json"
    saved = json.dumps({"mcpServers": entries})
    config.write_text(saved, encoding="utf-8")
    env = {key: value for key, value in os.environ.items() if not key.lower().endswith("proxy")}
    result = subprocess.run(
        [cli, "--agent-dir", str(agent), "--no-trust", "mcp", "list", "--json"],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        timeout=35,
    )
    assert config.read_text(encoding="utf-8") == saved
    report = json.loads(result.stdout)
    assert not report["errors"], report
    assert result.returncode == int(any(row["state"] != "connected" for row in report["servers"])), result
    return {row["name"]: row for row in report["servers"]}


def assert_case(reports, name, observed, expected, connected):
    report = reports[name]
    assert observed == expected, (name, observed, expected, report)
    assert report["state"] == ("connected" if connected else "failed"), report
    assert report["tools"] == (["hello"] if connected else []), report


def assert_stopped(pids):
    if os.name != "posix":
        return
    for pid in pids:
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.02)
        else:
            raise AssertionError(f"MCP fixture process {pid} survived CLI shutdown")


def read_stdio_trace(path):
    trace = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    pids = [int(event.removeprefix("spawn:")) for event in trace if event.startswith("spawn:")]
    methods = [event for event in trace if not event.startswith("spawn:")]
    return pids, methods


def check_stdio_timeout(cli, root):
    # Run alone so other stdio peers cannot contend with Python startup for
    # this connection's deadline. Use the normal fixture budget for both launches.
    trace = root / "timeout"
    entry = {
        "command": sys.executable,
        "args": [__file__, "--stdio", "timeout", str(trace)],
        "timeout": STDIO_TIMEOUT,
    }
    reports = run_cli(cli, root, {"timeout": entry})
    pids, methods = read_stdio_trace(trace)
    assert len(pids) == 1, ("timeout", pids, methods, reports)
    assert_case(reports, "timeout", methods, ["initialize", "server/discover"], False)
    assert_stopped(pids)

    # Reopen the entry with an explicit revision after the timed-out child exits.
    trace.unlink()
    entry["args"][2] = "reject"
    entry["protocolVersion"] = VERSION
    reports = run_cli(cli, root, {"timeout": entry})
    restarted, methods = read_stdio_trace(trace)
    assert len(restarted) == 1 and restarted != pids, ("reconnect", pids, restarted, methods, reports)
    assert_case(reports, "timeout", methods, ["server/discover", "tools/list"], True)
    assert_stopped(restarted)


def check_stdio(cli, root):
    discovery = ["server/discover", "tools/list"]
    auto = ["initialize", *discovery]
    legacy = ["initialize", "notifications/initialized", "tools/list"]
    cases = {
        "direct": ("reject", {"protocol": VERSION}, discovery, True, 1),
        "old_key": ("reject", {"protocolVersion": VERSION}, discovery, True, 1),
        "old_wins": ("reject", {"protocolVersion": VERSION, "protocol": "auto"}, discovery, True, 1),
        "old_wins_null": ("reject", {"protocolVersion": VERSION, "protocol": None}, discovery, True, 1),
        "new_null": ("reject", {"protocol": None}, [], False, 0),
        "old_invalid": ("reject", {"protocolVersion": "unknown", "protocol": VERSION}, [], False, 0),
        "new_invalid": ("reject", {"protocol": "unknown"}, [], False, 0),
        "legacy": ("legacy", {}, legacy, True, 1),
        "legacy_january": ("legacy_january", {}, legacy, True, 1),
        "unknown_version": ("unknown_version", {}, ["initialize"], False, 1),
        "version_restart": ("version_restart", {}, ["initialize", "server/discover", *discovery], True, 2),
        "version_auto": ("version_restart", {"protocol": "auto"}, ["initialize", "server/discover"], False, 1),
        "version_reject": ("version_reject", {"protocol": VERSION}, ["server/discover"], False, 1),
        "version_mismatch": ("version_mismatch", {}, ["initialize", "server/discover"], False, 1),
        "implicit": ("reject", {}, auto, True, 1),
        "auto": ("reject", {"protocol": "auto"}, auto, True, 1),
        "stateless_result": ("stateless_result", {}, auto, True, 1),
        "invalid_result": ("invalid_result", {}, auto, True, 1),
        "wrong_id": ("wrong_id", {}, ["initialize"], False, 1),
        "restart": ("restart", {}, auto, True, 2),
        "restart_eof": ("restart_eof", {}, ["initialize", "server/discover", "stdin-eof", *discovery], True, 2),
        "restart_stubborn": ("restart_stubborn", {}, ["initialize", "server/discover", *discovery], True, 2),
        "explicit_auto": ("restart", {"protocol": "auto"}, ["initialize"], False, 1),
        "disconnect": ("disconnect", {}, ["initialize"], False, 1),
    }
    entries = {
        name: {
            "command": sys.executable,
            "args": [__file__, "--stdio", case, str(root / name)],
            "timeout": STDIO_TIMEOUT,
            **settings,
        }
        for name, (case, settings, _, _, _) in cases.items()
    }
    reports = run_cli(cli, root, entries)
    for name, (_, _, expected, connected, launches) in cases.items():
        pids, methods = read_stdio_trace(root / name)
        assert len(set(pids)) == launches, (name, pids, methods)
        assert_case(reports, name, methods, expected, connected)
        if name == "restart_eof":
            events = (root / name).read_text(encoding="utf-8").splitlines()
            assert events.index("stdin-eof") < events.index(f"spawn:{pids[1]}"), events
        if name in {"restart", "version_restart", "restart_eof", "restart_stubborn"}:
            assert_stopped(pids)


def roots_request(request_id):
    return {"jsonrpc": "2.0", "id": request_id, "method": "roots/list", "params": {}}


def check_http_roots_association(cli, root):
    callbacks = {}
    rejected = threading.Event()

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.headers["Authorization"] == "Bearer fixture"
            method = request.get("method")
            if method == "tools/list":
                # This stream belongs to a still-pending outbound client request.
                assert request["id"] == 2, request
                self.begin_sse()
                self.event(roots_request("associated"))
                if rejected.wait(3):
                    self.event(answer(request, "reject"))
                else:
                    self.event({"jsonrpc": "2.0", "id": request["id"], "result": {"tools": []}})
            elif method is None:
                callbacks[request["id"]] = request
                if request["id"] == "associated":
                    # A reply POST has no originating client request, even while
                    # the tools/list POST remains pending on a different stream.
                    self.begin_sse()
                    self.event(roots_request("unassociated"))
                else:
                    self.send_response(202)
                    self.end_headers()
                    rejected.set()
            else:
                assert method in {"initialize", "server/discover"}, request
                body = json.dumps(answer(request, "reject")).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        def begin_sse(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()

        def event(self, message):
            self.wfile.write(f"data: {json.dumps(message)}\n\n".encode())
            self.wfile.flush()

        def log_message(self, *_args):
            pass

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            reports = run_cli(cli, root, {
                "roots": {
                    "url": f"http://127.0.0.1:{server.server_port}/mcp",
                    "headers": {"Authorization": "Bearer fixture"},
                    "timeout": 5,
                },
            })
            assert callbacks.get("associated", {}).get("result", {}).get("roots"), callbacks
            assert callbacks.get("unassociated", {}).get("error", {}).get("code") == -32602, callbacks
            assert reports["roots"]["tools"] == ["hello"], reports
        finally:
            server.shutdown()
            thread.join()


def check_http(cli, root):
    trace = {}
    trace_lock = threading.Lock()
    discovery = ["server/discover", "tools/list"]
    auto = ["initialize", *discovery]
    cases = {
        "direct": ({"protocol": VERSION}, discovery, True),
        "old_key": ({"protocolVersion": VERSION}, discovery, True),
        "legacy": ({}, ["initialize", "notifications/initialized", "tools/list"], True),
        "rpc_rejection": ({}, auto, True),
        "legacy_january": ({}, ["initialize", "notifications/initialized", "tools/list"], True),
        "unknown_version": ({}, ["initialize"], False),
        "version_restart": ({}, ["initialize", "server/discover"], False),
        "version_reject": ({"protocol": VERSION}, ["server/discover"], False),
        "sse_rejection": ({}, auto, True),
        "stateless_result": ({}, auto, True),
        "bad_request": ({}, auto, True),
        "bad_request_code": ({}, auto, True),
        "invalid_result": ({}, auto, True),
        "unauthorized": ({}, ["initialize"], False),
        "forbidden": ({}, ["initialize"], False),
        "not_found": ({}, ["initialize"], False),
        "not_implemented": ({}, ["initialize"], False),
        "notification_error": ({}, ["initialize", "notifications/initialized"], False),
        "invalid_json": ({}, ["initialize"], False),
        "empty_accepted": ({}, ["initialize"], False),
        "wrong_id": ({}, ["initialize"], False),
        "disconnect": ({}, ["initialize"], False),
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            case = self.path.removeprefix("/")
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method = request["method"]
            assert self.headers["Authorization"] == "Bearer fixture"
            with trace_lock:
                trace.setdefault(case, []).append(method)
            status = 200
            session = None
            content_type = "application/json"
            body = json.dumps(answer(request, case))
            if method == "initialize":
                if case == "disconnect":
                    self.close_connection = True
                    return
                if case == "invalid_json":
                    body = "{"
                if case == "sse_rejection":
                    content_type = "text/event-stream"
                    body = f"data: {body}\n\n"
                status = {
                    "empty_accepted": 202,
                    "bad_request": 400,
                    "bad_request_code": 400,
                    "unauthorized": 401,
                    "forbidden": 403,
                    "not_found": 404,
                    "not_implemented": 501,
                }.get(case, 200)
                if case == "empty_accepted":
                    body = ""
                if case == "bad_request":
                    body = "Legacy initialization unavailable"
                if case == "bad_request_code":
                    body = json.dumps({
                        "jsonrpc": "2.0",
                        "error": {"code": -32022, "message": "Unsupported protocol version"},
                    })
                if case == "stateless_result":
                    session = "must-not-be-reused"
            elif method == "notifications/initialized":
                status = 400 if case == "notification_error" else 202
                body = ""
            elif method == "server/discover":
                assert self.headers.get("Mcp-Session-Id") is None
                assert self.headers["Mcp-Protocol-Version"] == VERSION
                assert request["id"] == int(case in {"rpc_rejection", "sse_rejection", "stateless_result", "bad_request", "bad_request_code", "invalid_result", "version_restart"})
                if case in {"version_restart", "version_reject"}:
                    status = 400
                    body = json.dumps(version_rejection(request))
            raw = body.encode()
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(raw)))
            if session:
                self.send_header("Mcp-Session-Id", session)
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *_args):
            pass

    class ProtocolServer(http.server.ThreadingHTTPServer):
        # All cases now connect concurrently. Leave room for follow-up requests
        # while the server thread dispatches the initial burst (Python default: 5).
        request_queue_size = max(64, 2 * len(cases))

    with ProtocolServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            entries = {
                case: {
                    "url": f"http://127.0.0.1:{server.server_port}/{case}",
                    "headers": {"Authorization": "Bearer fixture"},
                    "timeout": 5,
                    **settings,
                }
                for case, (settings, _, _) in cases.items()
            }
            reports = run_cli(cli, root, entries)
            for case, (_, expected, connected) in cases.items():
                observed = trace.get(case, [])
                if case == "disconnect":
                    # Native HTTP network retry already permits up to three attempts.
                    assert 1 <= len(observed) <= 3 and set(observed) == {"initialize"}, trace
                    expected = observed
                assert_case(reports, case, observed, expected, connected)
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    if sys.argv[1] == "--stdio":
        stdio(*sys.argv[2:])
    else:
        with tempfile.TemporaryDirectory(prefix="pi-mcp-protocol-") as directory:
            root = Path(directory)
            check_stdio(sys.argv[1], root)
            check_stdio_timeout(sys.argv[1], root)
            check_http(sys.argv[1], root)
            check_http_roots_association(sys.argv[1], root)
