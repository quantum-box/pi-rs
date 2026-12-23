"""Terminal and model-wire fixture for the MCP OAuth manager."""

import fcntl
import http.server
import json
import os
import pty
import re
import select
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import termios
import threading
import time
import urllib.parse
from pathlib import Path

# HTTPServer looks up its host name when it binds; on macOS CI runners that takes
# about 35 seconds for every server a test starts.
socket.getfqdn = lambda name="": name or "localhost"

class Chat(http.server.BaseHTTPRequestHandler):
    offered = []
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.offered.append([tool["function"]["name"] for tool in request.get("tools", [])])
        event = {"choices": [{"index": 0, "delta": {"content": f"fixture response {len(self.offered)}"}, "finish_reason": "stop"}]}
        body = f"data: {json.dumps(event)}\n\ndata: [DONE]\n\n".encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass

class OAuth(http.server.BaseHTTPRequestHandler):
    token_requests = 0
    bearer_requests = 0
    disconnected = False
    fail_next_listing = False
    hold_initialized = False
    hold_listing = False
    session_version = None
    session_started = threading.Event()
    initialized = threading.Event()
    release_initialized = threading.Event()
    listing = threading.Event()
    release_listing = threading.Event()
    initialize_before_delete = threading.Event()
    delete_requests = 0
    delete_requests_lock = threading.Lock()
    deleting = threading.Event()
    release_delete = threading.Event()
    deleted = threading.Event()

    @property
    def base(self):
        return f"http://127.0.0.1:{self.server.server_port}"

    def reply(self, code, response=None, headers=None):
        body = json.dumps(response).encode() if response is not None else b""
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        issuer = self.base + "/issuer"
        if self.path == "/protected-resource":
            self.reply(200, {"resource": self.base + "/mcp", "authorization_servers": [issuer]})
        elif self.path == "/.well-known/oauth-authorization-server/issuer":
            self.reply(200, {
                "issuer": issuer, "authorization_endpoint": self.base + "/authorize",
                "token_endpoint":self.base+"/token",
                "response_types_supported":["code"], "grant_types_supported":["authorization_code"],
                "token_endpoint_auth_methods_supported":["none","client_secret_post"],
                "code_challenge_methods_supported":["S256"],
            })
        else:
            self.reply(405)

    def do_DELETE(self):
        assert self.path == "/mcp"
        assert self.headers.get("Mcp-Session-Id") == "fixture-sign-in"
        with self.delete_requests_lock:
            type(self).delete_requests += 1
        assert self.headers.get("Authorization") == "Bearer fixture-access"
        assert self.headers.get("X-Fixture-Route") == "configured"
        assert self.headers.get("Mcp-Protocol-Version") == self.session_version
        self.deleting.set()
        assert self.release_delete.wait(4), "session cleanup response was never released"
        self.deleted.set()
        self.reply(204)

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.path == "/token":
            assert b"code=fixture-code" in body and b"code_verifier=" in body
            type(self).token_requests += 1
            self.reply(200, {"access_token":"fixture-access","token_type":"Bearer","expires_in":3600})
            return
        assert self.path == "/mcp"
        if self.disconnected:
            self.reply(503, {"error": "temporarily_unavailable"})
            return
        if self.headers.get("Authorization") != "Bearer fixture-access":
            if self.headers.get("X-Fixture-Route") != "configured":
                self.reply(401)
                return
            metadata = self.base + "/protected-resource"
            self.reply(
                401,
                {"error": "invalid_token"},
                {"WWW-Authenticate": f'Bearer resource_metadata="{metadata}"'},
            )
            return
        type(self).bearer_requests += 1
        req = json.loads(body)
        headers = None
        if req["method"] == "initialize":
            use_session = self.fail_next_listing or self.hold_initialized or self.hold_listing
            if use_session and not self.deleted.is_set():
                if self.session_started.is_set():
                    self.initialize_before_delete.set()
                    self.reply(409, {"error": "previous session still active"})
                    return
                type(self).session_version = req["params"]["protocolVersion"]
                self.session_started.set()
                headers = {"Mcp-Session-Id": "fixture-sign-in"}
            result = {
                "protocolVersion": req["params"]["protocolVersion"],
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fixture", "version": "1"},
            }
        elif req["method"] == "notifications/initialized":
            if self.hold_initialized and not self.deleted.is_set():
                assert self.headers.get("Mcp-Session-Id") == "fixture-sign-in"
                self.initialized.set()
                assert self.release_initialized.wait(8), "initialized response was never released"
            self.reply(202)
            return
        elif req["method"] == "tools/list":
            if self.hold_listing and not self.deleted.is_set():
                assert self.headers.get("Mcp-Session-Id") == "fixture-sign-in"
                self.listing.set()
                assert self.release_listing.wait(8), "tool listing response was never released"
            if self.fail_next_listing and not self.deleted.is_set():
                assert self.headers.get("Mcp-Session-Id") == "fixture-sign-in"
                self.reply(200, {
                    "jsonrpc": "2.0",
                    "id": req["id"],
                    "error": {"code": -32000, "message": "fixture tool listing failure"},
                })
                return
            result = {"tools":[{"name":"managed","inputSchema":{"type":"object"}}]}
        else:
            self.reply(202)
            return
        self.reply(200, {"jsonrpc":"2.0","id":req["id"],"result":result}, headers)

    def log_message(self, format, *args):
        pass

with (
    tempfile.TemporaryDirectory() as folder,
    http.server.ThreadingHTTPServer(("127.0.0.1", 0), Chat) as chat,
    http.server.ThreadingHTTPServer(("127.0.0.1", 0), OAuth) as oauth,
):
    for server in [chat, oauth]:
        threading.Thread(target=server.serve_forever, daemon=True).start()
    root = Path(folder)
    home = root / "home"
    home.mkdir()
    browser = root / "browser"
    browser.mkdir()
    launcher = r"""#!/usr/bin/env python3
import os, pathlib, socket, sys, urllib.parse
capture = pathlib.Path(os.environ["PI_TEST_MCP_BROWSER_URL"])
# The reader starts as soon as the capture appears.
temporary = capture.with_name(f"{capture.name}.{os.getpid()}.tmp")
temporary.write_text(sys.argv[-1])
os.replace(temporary, capture)
if capture.with_suffix(".manual").exists():
    sys.exit(1)
args = urllib.parse.parse_qs(urllib.parse.urlsplit(sys.argv[-1]).query)
callback = args["redirect_uri"][0]
parts = urllib.parse.urlsplit(callback)
assert parts.hostname in ("127.0.0.1", "localhost")
query = urllib.parse.urlencode({"state":args["state"][0],"code":"fixture-code"})
# Exit after opening the callback, as the desktop browser launcher does.
# The Rust process begins reading the redirect once that launcher exits.
with socket.create_connection((parts.hostname, parts.port), timeout=5) as redirect:
    request = f"GET {parts.path}?{query} HTTP/1.1\r\nHost: {parts.netloc}\r\nConnection: close\r\n\r\n"
    redirect.sendall(request.encode())
"""
    for program in ("open", "xdg-open"):
        executable = browser/program
        executable.write_text(launcher)
        executable.chmod(0o755)
    base = f"http://127.0.0.1:{oauth.server_port}"
    config = home/"mcp.json"
    fixture = {
        "url": base + "/mcp",
        "oauth": {"clientId": "fixture-client"},
        "headers": {"X-Fixture-Route": "configured"},
        "exposure": "direct",
    }
    if sys.argv[2:] == ["interrupt-initialized-short-timeout"]:
        fixture["timeout"] = 2
    config.write_text(json.dumps({"mcpServers": {"fixture": fixture}}))
    saved = config.read_bytes()
    (home/"settings.json").write_text(json.dumps({"radiusIntroShown": True}))
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 28, 125, 0, 0))
    endpoint = f"http://127.0.0.1:{chat.server_port}/v1/chat/completions"
    process = subprocess.Popen([
        sys.argv[1], "--provider", "ollama", "--endpoint", endpoint, "--model", "fixture",
        "--offline", "--no-trust", "--tui-mode", "fullscreen",
    ],
        cwd=root,
        env={
            "HOME": str(home),
            "PI_RS_HOME": str(home),
            "TERM": "xterm-256color",
            "PATH": str(browser) + os.pathsep + os.environ.get("PATH", ""),
            "PI_TEST_MCP_BROWSER_URL": str(root / "authorization-url"),
            "NO_PROXY": "127.0.0.1,localhost",
            "no_proxy": "127.0.0.1,localhost",
        },
        stdin=slave,
        stdout=slave,
        stderr=slave,
        start_new_session=True,
    )
    os.close(slave)

    pending_output = bytearray()

    def wait_for_server(event, timeout):
        # Drain redraws while the UI makes progress on a bounded PTY.
        deadline = time.monotonic() + timeout
        while not event.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return event.is_set()
            if select.select([master], [], [], min(.05, remaining))[0]:
                chunk = os.read(master, 65536)
                if not chunk:
                    break
                pending_output.extend(chunk)
        return event.is_set()

    def expect(*patterns, timeout=12, absent=False):
        # Preserve early output, including states a negative assertion must reject.
        data = bytes(pending_output)
        pending_output.clear()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if select.select([master], [], [], .15)[0]:
                try:
                    data += os.read(master, 65536)
                except OSError:
                    break
            text = re.sub(rb"\x1b\[[0-?]*[ -/]*[@-~]", b"", data).decode(errors="replace")
            if all(pattern in text for pattern in patterns):
                assert not absent, (patterns, text)
                return
        if not absent:
            raise AssertionError((patterns, data[-4500:].decode(errors="replace")))
    def send(keys):
        os.write(master, keys)
    def expect_server_list():
        # A previous frame can contain both "MCP servers need attention"
        # and the fixture name before the selection dialog is ready.
        expect("MCP servers", "› fixture ·", "Enter confirm")
    def manager(*patterns):
        send(b"/mcp\r")
        expect_server_list()
        send(b"\r")
        expect("MCP server · fixture", "Exposure", *patterns)
    def close_manager():
        send(b"\x1b")
        expect_server_list()
        send(b"\x1b")
        expect("Enter to send")
        time.sleep(.15)
    def prompt(words):
        previous = len(Chat.offered)
        send(words.encode() + b"\r")
        expect(f"fixture response {previous + 1}")
        time.sleep(.7)
        assert len(Chat.offered) == previous + 1, Chat.offered
        return {tool for tool in Chat.offered[-1] if tool.startswith("mcp__")}
    def interrupt_first_prompt(stage):
        OAuth.fail_next_listing = stage == "interrupt-first-prompt"
        OAuth.hold_initialized = stage in (
            "interrupt-initialized",
            "interrupt-initialized-short-timeout",
        )
        OAuth.hold_listing = stage == "interrupt-rejected-connection"
        send(b"First prompt\r")
        expect("Sign in to MCP fixture", "Open the browser to connect")
        send(b"y")
        if OAuth.hold_initialized:
            assert wait_for_server(OAuth.initialized, 8), "initialized notification did not arrive"
        else:
            if OAuth.hold_listing:
                assert wait_for_server(OAuth.listing, 8), "post-sign-in tool listing did not arrive"
                data = json.loads(saved)
                data["mcpServers"]["fixture"]["exposure"] = "hidden"
                config.write_text(json.dumps(data))
                OAuth.release_listing.set()
            assert wait_for_server(OAuth.deleting, 8), "post-sign-in session cleanup did not start"
        assert OAuth.token_requests == 1

        send(b"\x1b[27u")
        expect("execution cancelled", timeout=2)
        assert not Chat.offered, Chat.offered
        hold_delete_until = 0.0
        if OAuth.hold_initialized:
            assert wait_for_server(OAuth.deleting, 3), "interruption did not promptly start session cleanup"
            # Keep 202 blocked through reconnect and hold DELETE past the short startup deadline.
            hold_delete_until = time.monotonic() + 2.25
        if OAuth.hold_listing:
            config.write_bytes(saved)
        manager("Reconnect")
        send(b"r")
        expect("Status · connecting", timeout=2)
        pending_delete_wait = max(.3, hold_delete_until - time.monotonic())
        assert not wait_for_server(OAuth.initialize_before_delete, pending_delete_wait), (
            "initialize raced the pending DELETE"
        )
        assert not OAuth.deleted.is_set()

        OAuth.release_delete.set()
        expect("Reconnected", "Status · connected", "Tools · 1")
        OAuth.release_initialized.set()
        assert not OAuth.initialize_before_delete.is_set()
        assert OAuth.token_requests == 1
        close_manager()
        assert prompt("Prompt after reconnect") == {"mcp__fixture__managed"}, Chat.offered
        if OAuth.hold_initialized:
            with OAuth.delete_requests_lock:
                assert OAuth.delete_requests == 1, (
                    f"expected one DELETE for fixture-sign-in, got {OAuth.delete_requests}"
                )

    def manager_sign_in_and_sign_out():
        manager()
        send(b"i")
        expect("Signed in", "Sign out", "Tools · 1")
        assert OAuth.token_requests == 1 and OAuth.bearer_requests >= 2
        close_manager()
        assert prompt("Signed in prompt") == {"mcp__fixture__managed"}, Chat.offered
        manager()
        send(b"o")
        expect("Signed out", "needs sign-in", "Tools · 0")
        close_manager()
        assert prompt("Signed out prompt") == set(), Chat.offered
        assert config.read_bytes() == saved
        capture = root / "authorization-url"
        capture.unlink()
        capture.with_suffix(".manual").touch()
        manager()
        send(b"i")
        expect("Open this authorization URL", "Paste redirect URL")
        send(b"\r")
        expect("Paste the browser redirect URL")
        deadline = time.monotonic() + 5
        while not capture.exists() and time.monotonic() < deadline:
            time.sleep(.02)
        assert capture.exists(), "browser launcher did not publish the authorization URL"
        authorization = urllib.parse.urlsplit(capture.read_text())
        parameters = urllib.parse.parse_qs(authorization.query)
        callback = parameters["redirect_uri"][0]
        OAuth.fail_next_listing = True
        for state in ["fixture-wrong-state", parameters["state"][0]]:
            redirect = callback + "?" + urllib.parse.urlencode({"state": state, "code": "fixture-code"})
            send(redirect.encode() + b"\r")
            if state == "fixture-wrong-state":
                expect("Invalid redirect URL")
                assert OAuth.token_requests == 1
        assert wait_for_server(OAuth.deleting, 8), "post-sign-in tool listing failure did not start cleanup"
        assert OAuth.token_requests == 2
        expect("Status · failed", timeout=0.5, absent=True)
        assert not OAuth.deleted.is_set()
        OAuth.release_delete.set()
        expect("Status · failed", "Tools · 0")
        send(b"r")
        expect("Status · connected", "Tools · 1")
        assert OAuth.token_requests == 2
        OAuth.disconnected = True
        send(b"r")
        expect("Status · failed", "Tools · 0")

    try:
        expect("Enter to send")
        if len(sys.argv) > 2:
            interrupt_first_prompt(sys.argv[2])
        else:
            manager_sign_in_and_sign_out()
    finally:
        OAuth.release_initialized.set()
        OAuth.release_listing.set()
        OAuth.release_delete.set()
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=2)
        os.close(master)
        chat.shutdown()
        oauth.shutdown()
