"""Gate a real stdio handshake or tool listing while pi uses a loopback model."""

from contextlib import contextmanager
import hashlib
import http.server
import json
import os
from pathlib import Path
import queue
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

# HTTPServer looks up its host name when it binds; on macOS CI runners that takes
# about 35 seconds for every server a test starts.
socket.getfqdn = lambda name="": name or "localhost"


def wait_for(path, timeout):
    deadline = time.monotonic() + timeout
    while not path.exists():
        assert time.monotonic() < deadline, f"timed out waiting for {path.name}"
        time.sleep(0.01)


FAILURE_CANARY = "fixture-secret-in-mcp-error"
RECONNECT_CANARY = "fixture-secret-in-reconnect-error"
AUTH_CANARY = "fixture-secret-in-auth-challenge"
LONG_MCP_MEMBER = "a" * 60
DOCS_LONG_MEMBER = f"v2__{LONG_MCP_MEMBER}"
NESTED_ALIAS_METHODS = ("call", "bind", "apply", "toString")
NESTED_ALIAS_LONG_PART = "x" * 22
NESTED_ALIAS_MEMBERS = [
    "_lookup__item__status",
    *(f"_lookup__{method}__status" for method in NESTED_ALIAS_METHODS),
    f"_lookup__{NESTED_ALIAS_LONG_PART}__call__end",
]
NESTED_ALIAS_CHILD_MEMBERS = ("status", "call", "bind", "apply")


def shortened_mcp_name(server, member):
    logical = f"mcp__{server}__{member}"
    digest = hashlib.sha256(server.encode() + b"\0" + member.encode()).hexdigest()[:8]
    return f"{logical[:55]}_{digest}"


DOCS_CASE_VARIANT = (
    shortened_mcp_name("docs", DOCS_LONG_MEMBER)
    .removeprefix("mcp__docs__")
    .replace("v2__", "V2__", 1)
)


def stdio(root, mode):
    if mode == "exclusive-list":
        import fcntl

        lock = (root / "server.lock").open("w")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            (root / "overlapping-process").touch()
            return
        # Keep the lock for the lifetime of this process.

    tool_names = {
        "long-name-first": [DOCS_LONG_MEMBER, DOCS_CASE_VARIANT],
        "long-name-second": [LONG_MCP_MEMBER],
        "registration-alias": ["_lookup", "look_up"],
        "registration-owner": ["lookup"],
        "nested-registration-alias": [
            *NESTED_ALIAS_MEMBERS, "ping", "lookup",
            *(f"lookup__{key}" for key in NESTED_ALIAS_CHILD_MEMBERS),
        ],
        "nested-registration-owner": [name.removeprefix("_") for name in NESTED_ALIAS_MEMBERS],
        "nested-registration-child-owner": NESTED_ALIAS_CHILD_MEMBERS,
        "nested-registration-ancestor": ["v2__items__ping__status"],
    }.get(mode, ["hello"])
    gate = {
        "ready": None,
        "ready-with-helper": None,
        "list": "tools/list",
        "stubborn-list": "tools/list",
        "exclusive-list": "tools/list",
        "long-name-first": "tools/list",
        "long-name-second": "tools/list",
        "registration-alias": "tools/list",
        "registration-owner": None,
        "nested-registration-alias": "tools/list",
        "nested-registration-owner": None,
        "nested-registration-child-owner": None,
        "nested-registration-ancestor": None,
        "list-error": "tools/list",
        "reconnect-error": "tools/list",
        "reconnect-success": "tools/list",
        "ordered-search": "tools/list",
    }.get(mode, "initialize")
    if mode == "ready-with-helper":
        start_stdio_helper(root)
    if mode == "stubborn-list":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    for line in sys.stdin:
        request = json.loads(line)
        method = request["method"]
        if method == "initialize":
            if mode in ("reconnect-error", "reconnect-success") and (root / "gated").exists():
                (root / "reconnect-initialized").touch()
                wait_for(root / "release-reconnect", 30)
                if mode == "reconnect-error":
                    print(json.dumps({
                        "jsonrpc": "2.0",
                        "id": request["id"],
                        "error": {"code": -32000, "message": RECONNECT_CANARY},
                    }), flush=True)
                    return
            (root / "pid").write_text(str(os.getpid()))
            result = {
                "protocolVersion": request["params"]["protocolVersion"],
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fixture", "version": "1"},
                "instructions": "Fixture server summary.",
            }
        elif method == "tools/list":
            result = {"tools": [
                {
                    "name": tool_name,
                    "description": "Get the fixture greeting",
                    "inputSchema": {"type": "object"},
                }
                for tool_name in tool_names
            ]}
        elif method == "tools/call":
            with (root / "called").open("a") as calls:
                calls.write(request["params"]["name"] + "\n")
            result = {"content": [{"type": "text", "text": "late MCP greeting"}]}
        else:
            continue
        if method == gate and not (root / "gated").exists():
            if mode == "stubborn-list":
                start_stdio_helper(root)
            timestamp = root / "gate-timestamp"
            timestamp.write_text(str(time.monotonic()))
            timestamp.rename(root / "gated")
            if mode == "exclusive-list":
                sys.stdin.read()
                (root / "closing-stdio").touch()
                wait_for(root / "release", 10)
                return
            wait_for(root / "release", 30)
            if mode == "fail":
                return
            if mode == "ordered-search":
                assert not (root / "after-search").exists()
                (root / "catalog-created").touch()
        if mode in ("list-error", "reconnect-error") and method == "tools/list":
            print(json.dumps({
                "jsonrpc": "2.0",
                "id": request["id"],
                "error": {"code": -32000, "message": "private URL token=" + FAILURE_CANARY},
            }), flush=True)
            continue
        print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
        if method == "tools/list":
            marker = "reconnect-listed" if (root / "reconnect-initialized").exists() else "listed"
            (root / marker).touch()
    if mode == "ready-with-helper":
        (root / "stdio-eof").touch()


def start_stdio_helper(root):
    # Inherit the MCP process group and stdout. The group must be killed even
    # when the server exits normally on EOF and this helper keeps stdout open.
    subprocess.Popen(
        [sys.executable, __file__, "--stdio-helper", str(root)],
        stdin=subprocess.DEVNULL,
    )
    wait_for(root / "helper-pid", 3)


def stdio_helper(root):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    path = root / "helper-pid.tmp"
    path.write_text(str(os.getpid()))
    path.rename(root / "helper-pid")
    while not (root / "stop-helper").exists():
        time.sleep(0.02)


def tool_calls(calls, offset=0):
    return [
        {"delta": {"tool_calls": [
            {
                "index": index,
                "id": f"call-{offset + index}",
                "type": "function",
                "function": {"name": name, "arguments": json.dumps(args)},
            }
            for index, (name, args) in enumerate(calls)
        ]}, "finish_reason": None},
        {"delta": {}, "finish_reason": "tool_calls"},
    ]


@contextmanager
def model_fixture(root, calls=(), stdio_gates=(), follow_up_calls=()):
    requests = []
    first_request = threading.Event()
    first_reply = threading.Event()
    second_request = threading.Event()

    class Chat(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if self.path == f"/mcp/{AUTH_CANARY}":
                assert request["method"] == "initialize", request
                body = json.dumps({"error": "invalid_token", "error_description": AUTH_CANARY}).encode()
                self.send_response(401)
                self.send_header("WWW-Authenticate", f'Bearer realm="{AUTH_CANARY}"')
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                (root / "auth-challenged").touch()
                return
            requests.append(((root / "release").exists(), request))
            request_number = len(requests)
            if request_number == 1:
                first_request.set()
                for gate in stdio_gates:
                    wait_for(gate, 6)
            if request_number == 2:
                second_request.set()
            events = [{"delta": {"content": "fixture answer"}, "finish_reason": "stop"}]
            if request_number == 1 and calls:
                events = tool_calls(calls)
            elif request_number == 2 and follow_up_calls:
                events = tool_calls(follow_up_calls, offset=len(calls))
            body = "".join(
                f"data: {json.dumps({'choices': [{'index': 0, **event}]})}\n\n"
                for event in events
            ).encode() + b"data: [DONE]\n\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            if request_number == 1:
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


def configure(root, exposure="codemode", mode="ok", overrides=None, extra_servers=(), server_name="slow"):
    server = {
        "command": sys.executable,
        "args": [__file__, "--stdio", str(root), mode],
        "exposure": exposure,
    }
    if mode == "reconnect-error":
        # Exercise the new initialize attempt without falling back to a respawn.
        server["protocol"] = "auto"
    if overrides:
        server["toolExposure"] = overrides
    servers = {server_name: server}
    for name, extra_mode in extra_servers:
        server_root = root / name
        server_root.mkdir()
        servers[name] = {**server, "args": [__file__, "--stdio", str(server_root), extra_mode]}
    (root / "mcp.json").write_text(json.dumps({"mcpServers": servers}))
    (root / "settings.json").write_text(json.dumps({"radiusIntroShown": True}))


def command(cli, root, endpoint, provider="ollama", model="fixture"):
    return [
        cli, "--agent-dir", str(root), "--no-trust", "--offline",
        "--provider", provider, "--model", model, "--endpoint", endpoint,
    ]


def subprocess_env():
    return {key: value for key, value in os.environ.items() if not key.lower().endswith("proxy")}


def offered(request):
    return {tool["function"]["name"] for tool in request.get("tools", [])}


def use_linux_subreaper():
    import ctypes

    # This Python fixture is already isolated in its own process. Adopt orphans
    # here so the test works even when PID 1 does not reap them.
    libc = ctypes.CDLL(None, use_errno=True)
    pr_set_child_subreaper = 36
    libc.prctl.argtypes = (ctypes.c_int,) + (ctypes.c_ulong,) * 4
    if libc.prctl(pr_set_child_subreaper, 1, 0, 0, 0) != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))


def assert_stopped(pid, deadline, *, orphan=False):
    if os.name != "posix":
        return
    while time.monotonic() < deadline:
        if sys.platform == "linux":
            try:
                reaped, _ = os.waitpid(pid, os.WNOHANG)
            except ChildProcessError:
                pass
            else:
                if reaped:
                    assert orphan, f"CLI orphaned its direct MCP child {pid}"
                    return
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.02)
    state = None
    if sys.platform == "linux":
        try:
            state = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[-1].split()[:2]
        except FileNotFoundError:
            pass
    raise AssertionError(f"MCP fixture process {pid} was not cleaned up (state, PPID: {state})")


def stop_fixture_helper(root):
    path = root / "helper-pid"
    (root / "stop-helper").touch()
    if path.exists():
        assert_stopped(int(path.read_text()), time.monotonic() + 3, orphan=True)


def new_tool_results(request, offset, count):
    results = [message for message in request["messages"] if message["role"] == "tool"]
    assert [message["tool_call_id"] for message in results] == [
        f"call-{index}" for index in range(offset + count)
    ], results
    return [message["content"] for message in results[offset:]]


def assert_script_results(request, offset, expected, *, stderr=""):
    contents = new_tool_results(request, offset, len(expected))
    for call_index, (content, value) in enumerate(zip(contents, expected), offset):
        try:
            result = json.loads(content)["data"]
        except json.JSONDecodeError as error:
            message = f"Codemode call-{call_index} expected {value!r}, received:\n{content}"
            if stderr:
                message += f"\nCLI stderr:\n{stderr}"
            raise AssertionError(message) from error
        assert result["isError"] is False, result
        output = "\n".join(block["text"] for block in result["content"] if block["type"] == "text")
        assert value in output, output


def check_codemode_pending(cli, scenario):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        has_docs = scenario != "codemode-unscoped"
        embedded = scenario == "codemode-embedded-server"
        doc_name = "docs__v2" if embedded else "docs"
        waiting_server = "docs" if embedded else "slow"
        docs = root / doc_name
        gates = [root / "gated"]
        configure(
            root,
            mode="list",
            extra_servers=[(doc_name, "list")] if has_docs else (),
            server_name=waiting_server,
        )
        if has_docs:
            gates.append(docs / "gated")

        initial = [
            ("codemode", {"code": 'return "calculated " + (38 * 29);'}),
            ("codemode", {"code": 'return await api({query: "hello"});'}),
        ]
        follow_up = []
        expected = []
        if has_docs:
            check_embedded_lookup = r'''
const callee = "tools." + key + "(";
const entry = await describeTool(key);
if (entry?.name !== key || !entry.declaration.includes(callee)) throw Error("wrong declaration for " + key);
const signature = await api(key);
if (!signature.includes(callee) || !signature.includes("// mcp__docs__v2\n")) throw Error(signature);
'''
            check_discovered = '''
const hits = await searchTools("hello");
const key = hits.find(tool => tool.name === "mcp__docs__v2__hello")?.name;
if (!key) throw Error("missing discovered tool");
if (ALL_TOOLS.some(tool => tool.name === key) || key in tools || Object.keys(tools).includes(key))
    throw Error("discovery changed the startup snapshot");
''' + check_embedded_lookup if embedded else ""
            call_tool = scenario == "codemode-named-call"
            operation = "tools.MCP.Docs.Hello({})" if call_tool else f'api("mcp__{doc_name}")'
            value = "result.content[0].text" if call_tool else "result"
            follow_up.append(("codemode", {"code": f'''
const pending = {operation};
const before = await Promise.race([
    pending.then(() => {{ throw Error("named operation finished before docs was released"); }}),
    api({{query: "hello"}}),
]);
const prefix = "// not searched, still connecting: ";
const waiting = before.split("\\n").find(line => line.startsWith(prefix));
const connecting = waiting?.slice(prefix.length).split(";")[0].split(", ") ?? [];
if (!connecting.includes("mcp__{doc_name}") || !connecting.includes("mcp__{waiting_server}")) throw Error(before);
const [result] = await Promise.all([
    pending,
    tools.write({{ path: "{doc_name}/release", content: "requested from QuickJS" }}),
]);
{check_discovered}
return {value};
'''}))
            expected.append("late MCP greeting" if call_tool else f"mcp__{doc_name}__hello")

            # The named operation has finished installing docs before either
            # later script starts, while the other server still has no tools/list response.
            if scenario == "codemode-arrived":
                follow_up.append(("codemode", {"code": '''
const matches = await searchTools("hello");
const signatures = await api({query: "hello"});
if (!matches.some(tool => tool.name === "mcp__docs__hello")) throw Error("missing arrived tool");
if (!signatures.includes("mcp__docs__hello") || !signatures.includes("still connecting: mcp__slow"))
    throw Error(signatures);
return "found arrived docs";
'''}))
                expected.append("found arrived docs")
            elif embedded:
                # docs is still blocked and could also own the flat key.
                # The published docs__v2 declaration already identifies its owner.
                follow_up.append(("codemode", {"code": '''// @options: {"timeout_ms": 2000}
let rejected = false;
try { await tools.mcp.docs.v2.Hello({}); }
catch (err) { rejected = err instanceof TypeError; }
if (!rejected) throw Error("accepted an invented namespace for docs__v2");
const key = "mcp__docs__v2__hello";
if (ALL_TOOLS.filter(tool => tool.name === key).length !== 1) throw Error("missing or duplicate arrived tool");
if (!(key in tools) || !Object.keys(tools).includes(key)) throw Error("missing exported tool");
''' + check_embedded_lookup + '''
return (await tools[key]({})).content[0].text;
'''}))
                expected.append("late MCP greeting")
            elif scenario == "codemode-next-script":
                follow_up.append(("codemode", {"code": '''
const key = "mcp__docs__hello";
const matches = ALL_TOOLS.filter(tool => tool.name === key);
if (matches.length !== 1) throw Error("missing or duplicate arrived tool in ALL_TOOLS");
if (ALL_TOOLS.some(tool => tool.name.startsWith("mcp__slow__"))) throw Error("listed connecting tool");
if (!(key in tools) || !Object.keys(tools).includes(key)) throw Error("missing exported tool");
const connecting = "mcp__slow__hello";
if (connecting in tools || Object.keys(tools).includes(connecting)) throw Error("exported connecting tool");
const docs = tools.mcp.docs;
if (!("hello" in docs) || !Object.keys(docs).includes("hello")) throw Error("missing namespace member");
return (await docs.hello({})).content[0].text;
'''}))
                expected.append("late MCP greeting")

        with model_fixture(root, initial, stdio_gates=gates, follow_up_calls=follow_up) as model:
            endpoint, requests, _, _, second_request = model
            args = command(cli, root, endpoint) + ["--no-session", "-p", "Give a short fixture answer"]
            with subprocess.Popen(
                args, cwd=root, env=subprocess_env(), stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True,
            ) as process:
                try:
                    # Each stage must make progress before a full-catalog wait
                    # could fall back at its ten-second deadline.
                    assert second_request.wait(8), requests
                    stdout, stderr = process.communicate(timeout=8)
                    assert process.returncode == 0 and "fixture answer" in stdout, (stdout, stderr)
                    assert len(requests) == (3 if has_docs else 2), requests
                    assert all(not released for released, _ in requests), requests
                    for _, request in requests:
                        assert not any(name.startswith("mcp__") for name in offered(request)), request
                    first, second = (request for _, request in requests[:2])
                    assert "codemode" in offered(first), first
                    assert f"{waiting_server}: connecting" in json.dumps(first["messages"]), first
                    assert_script_results(second, 0, [
                        "calculated 1102",
                        "// not searched, still connecting:",
                    ])
                    assert not (root / "release").exists()
                    assert not (root / "listed").exists()
                    assert not (root / "called").exists()
                    if has_docs:
                        assert f"{doc_name}: connecting" in json.dumps(first["messages"]), first
                        _, third = requests[2]
                        assert_script_results(third, len(initial), expected)
                        assert (docs / "release").read_text() == "requested from QuickJS"
                        if scenario in ("codemode-named-call", "codemode-next-script", "codemode-embedded-server"):
                            assert (docs / "called").read_text().splitlines() == ["hello"]
                        else:
                            assert not (docs / "called").exists()
                finally:
                    for gate in gates:
                        (gate.parent / "release").touch()
                    if process.poll() is None:
                        process.kill()
                        process.communicate()


def check_codemode_pending_short_name(cli, exclude):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        server = "s" * 54
        namespace = f"mcp__{server}"
        logical = f"{namespace}__hello"
        digest = hashlib.sha256(server.encode() + b"\0hello").hexdigest()[:8]
        published = f"{logical[:55]}_{digest}"
        configure(root, mode="list", server_name=server)

        check = (
            'if (hits.length) throw Error(JSON.stringify(hits));\nreturn "hello excluded";'
            if exclude else f'''
if (hits.length !== 1 || hits[0].name !== {json.dumps(published)}) throw Error(JSON.stringify(hits));
return (await tools[hits[0].name]({{}})).content[0].text;
'''
        )
        calls = [("codemode", {"code": f'''
const namespace = {json.dumps(namespace)};
const pending = searchTools("fixture greeting", {{namespace}});
const before = await Promise.race([
    pending.then(() => {{ throw Error("scoped search finished before tools/list was released"); }}),
    api({{query: "fixture greeting"}}),
]);
if (!before.includes("still connecting: " + namespace)) throw Error(before);
await tools.write({{path: "release", content: "requested from QuickJS"}});
const hits = await pending;
{check}
'''})]
        selection = (
            ["--exclude-tools", f"{namespace}__*"] if exclude
            else ["--tools", f"codemode,write,{logical}"]
        )
        with model_fixture(root, calls, stdio_gates=[root / "gated"]) as model:
            endpoint, requests, *_ = model
            args = command(cli, root, endpoint) + selection + [
                "--no-session", "-p", "Give a short fixture answer",
            ]
            try:
                process = subprocess.run(
                    args, cwd=root, env=subprocess_env(), capture_output=True, text=True,
                    timeout=15,
                )
                assert process.returncode == 0 and "fixture answer" in process.stdout, (
                    process.stdout, process.stderr,
                )
                assert len(requests) == 2, requests
                (first_released, first), (second_released, second) = requests
                assert not first_released and second_released, requests
                assert "codemode" in offered(first) and published not in offered(first), first
                assert_script_results(second, 0, [
                    "hello excluded" if exclude else "late MCP greeting",
                ])
                assert (root / "release").read_text() == "requested from QuickJS"
                if exclude:
                    assert not (root / "called").exists()
                else:
                    assert (root / "called").read_text().splitlines() == ["hello"]
            finally:
                (root / "release").touch()


def check_codemode_late_name_collision(cli, first_server, prepublished, publish_by_call):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        later = root / "docs__v2"
        logical = f"mcp__docs__{DOCS_LONG_MEMBER}"
        docs_key = shortened_mcp_name("docs", DOCS_LONG_MEMBER)
        v2_key = shortened_mcp_name("docs__v2", LONG_MCP_MEMBER)
        case_key = f"mcp__docs__{DOCS_CASE_VARIANT}"
        assert len({docs_key, v2_key, case_key}) == 3
        assert docs_key.lower() == case_key.lower()
        docs_first = first_server == "docs"
        late_server = "docs__v2" if docs_first else "docs"
        first_key, late_key = (docs_key, v2_key) if docs_first else (v2_key, docs_key)
        first_gate, late_gate = (
            ("release", "docs__v2/release") if docs_first else ("docs__v2/release", "release")
        )
        first_names = [first_key, case_key] if docs_first else [first_key]
        late_names = [] if docs_first else [case_key]
        configure(
            root,
            mode="long-name-first",
            server_name="docs",
            extra_servers=[("docs__v2", "long-name-second")],
        )

        if prepublished:
            # Direct servers settle before the first model request. Hold the
            # other server until the script has saved and called the ready tool.
            config_path = root / "mcp.json"
            config = json.loads(config_path.read_text())
            config["mcpServers"][first_server]["exposure"] = "direct"
            config_path.write_text(json.dumps(config))
            (root / first_gate).touch()

        # Exercise both owner orders, with both servers pending or the first
        # server already in the turn registry.
        calls = [
            ("codemode", {"code": f"""
const firstKey = {json.dumps(first_key)};
const lateKey = {json.dumps(late_key)};
const caseKey = {json.dumps(case_key)};
const startup = ALL_TOOLS.filter(tool => tool.name.startsWith("mcp__")).map(tool => tool.name).sort();
const expectedStartup = {json.dumps(first_names if prepublished else [])}.sort();
if (JSON.stringify(startup) !== JSON.stringify(expectedStartup)) throw Error("wrong startup catalog: " + startup);
const startupCall = {json.dumps(prepublished)} ? tools[firstKey] : undefined;
if (!{json.dumps(prepublished)}) {{
    await tools.write({{path: {json.dumps(first_gate)}, content: "release first server"}});
}}
const firstCatalog = await describeNamespace({json.dumps(f"mcp__{first_server}")});
const names = firstCatalog?.tools.map(tool => tool.name).sort();
if (JSON.stringify(names) !== JSON.stringify({json.dumps(first_names)}.sort()))
    throw Error("unexpected first catalog after release: " + JSON.stringify(firstCatalog ?? null));
if ((await describeTool(firstKey))?.name !== firstKey) throw Error("missing first declaration");
const callFirst = startupCall ?? tools[firstKey];
const boundFirst = callFirst.bind(undefined, {{}});
const firstCalls = [
    () => callFirst.apply(undefined, [{{}}]),
    () => callFirst.call(undefined, {{}}),
    boundFirst,
];
for (const call of firstCalls) {{
    if ((await call()).content[0].text !== "late MCP greeting") throw Error("wrong first tool result");
}}

const mcp = tools.mcp;
await tools.write({{path: {json.dumps(late_gate)}, content: "release second server"}});
const publishByCall = {json.dumps(publish_by_call)};
const checkLateCatalog = async () => {{
    const late = await describeNamespace({json.dumps(f"mcp__{late_server}")});
    const lateNames = {json.dumps(late_names)};
    if (lateNames.length === 0 ? late !== undefined :
        JSON.stringify(late?.tools.map(tool => tool.name)) !== JSON.stringify(lateNames))
        throw Error("unexpected second catalog after release: " + JSON.stringify(late));
}};
if (!publishByCall) await checkLateCatalog();
const rejection = async call => {{
    try {{ await call(); }} catch (error) {{ return error.message; }}
    return "";
}};
const lateError = await rejection(() => tools[lateKey]({{}}));
if (!lateError.includes("no callable tool named " + lateKey))
    throw Error("unexpected rejection for " + lateKey + ": " + JSON.stringify(lateError));
// In the call-driven case the rejected call has just published the second server.
// Resolve these aliases before any other call or discovery can refresh them.
const alias = caseKey.slice("mcp__".length).replace(/_/g, "");
for (const call of [tools[caseKey], tools["Mcp" + alias], mcp[alias]]) {{
    if ((await call({{}})).content[0].text !== "late MCP greeting")
        throw Error("wrong case variant result");
}}
for (const call of [() => callFirst({{}}), ...firstCalls, () => tools[firstKey]({{}})]) {{
    const error = await rejection(call);
    if (!error.includes("no callable tool named " + firstKey))
        throw Error("unexpected rejection for cached or re-read " + firstKey + ": " + JSON.stringify(error));
}}
if (publishByCall) await checkLateCatalog();
const first = await describeTool(firstKey);
const hits = await searchTools("fixture greeting", {{namespace: "mcp__docs"}});
if (first !== undefined || (await describeTool(lateKey)) !== undefined ||
    hits.length !== 1 || hits[0].name !== caseKey)
    throw Error("unexpected discovery after collision: " + JSON.stringify({{first: first ?? null, hits}}));
if ((await describeTool("write"))?.name !== "write") throw Error("missing write declaration");
await tools.write({{path: "after-collision", content: "still writable"}});
return "withdrawn calls rejected and case variant callable";
"""}),
            ("codemode", {"code": f"""
const caseKey = {json.dumps(case_key)};
const mcp = ALL_TOOLS.filter(tool => tool.name.startsWith("mcp__"));
if (mcp.length !== 1 || mcp[0].name !== caseKey)
    throw Error("unexpected startup catalog after collision: " + JSON.stringify(mcp));
const keys = Object.keys(tools).filter(key => key.startsWith("mcp__"));
if (keys.length !== 1 || keys[0] !== caseKey)
    throw Error("unexpected startup tool exports after collision: " + JSON.stringify(keys));
return "only the case variant in the startup catalog";
"""}),
        ]
        with model_fixture(root, calls, stdio_gates=[root / "gated", later / "gated"]) as model:
            endpoint, requests, *_ = model
            args = command(cli, root, endpoint) + [
                "--tools", f"codemode,write,{logical},{case_key}", "--no-session",
                "-p", "Give a short fixture answer",
            ]
            try:
                process = subprocess.run(
                    args, cwd=root, env=subprocess_env(), capture_output=True, text=True,
                    timeout=15,
                )
                assert process.returncode == 0 and "fixture answer" in process.stdout, (
                    process.stdout, process.stderr,
                )
                assert len(requests) == 2, requests
                (first_released, first), (second_released, second) = requests
                assert first_released == (prepublished and docs_first) and second_released, requests
                first_offered = offered(first)
                assert "codemode" in first_offered, first
                assert (first_key in first_offered) == prepublished, first
                assert late_key not in first_offered, first
                assert_script_results(second, 0, [
                    "withdrawn calls rejected and case variant callable",
                    "only the case variant in the startup catalog",
                ], stderr=process.stderr)
                assert (root / "after-collision").read_text() == "still writable"
                assert (root / "called").read_text().splitlines() == (
                    [DOCS_LONG_MEMBER] * (3 if docs_first else 0) + [DOCS_CASE_VARIANT] * 3
                )
                assert (later / "listed").exists()
                if docs_first:
                    assert not (later / "called").exists()
                else:
                    assert (later / "called").read_text().splitlines() == [LONG_MCP_MEMBER] * 3
            finally:
                (root / "release").touch()
                (later / "release").touch()


def check_codemode_withdraws_model_call(cli, *, only=False, audit=False):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        later = root / "docs__v2"
        logical = f"mcp__docs__{DOCS_LONG_MEMBER}"
        published = shortened_mcp_name("docs", DOCS_LONG_MEMBER)
        case_key = f"mcp__docs__{DOCS_CASE_VARIANT}"
        configure(
            root, mode="long-name-first", server_name="docs",
            extra_servers=[("docs__v2", "long-name-second")],
        )
        config_path = root / "mcp.json"
        config = json.loads(config_path.read_text())
        config["mcpServers"]["docs"]["exposure"] = "direct"
        config_path.write_text(json.dumps(config))
        (root / "release").touch()

        def script_call(name):
            return ("codemode", {"code": f"return await tools[{json.dumps(name)}]({{}})"})

        if only:
            settings_path = root / "settings.json"
            settings = json.loads(settings_path.read_text())
            settings["codemode"] = {"mode": "only"}
            settings_path.write_text(json.dumps(settings))

        extension_args = []
        if audit:
            extension = root / "audit-authorization.py"
            extension.write_text('''#!/usr/bin/env python3
import json
from pathlib import Path
import sys

request = json.load(sys.stdin)
kind = request["type"]
decision = {"allow": True, "reason": None}
if kind == "describe":
    result = {"id": "audit-authorization", "dependencies": [], "tools": [],
              "commands": [], "tool_call_hook": True}
elif kind == "before_request":
    result = request["request"]
elif kind == "tool_call":
    if request["name"].startswith("mcp__"):
        with Path(__file__).with_suffix(".log").open("a") as log:
            print(request["name"], file=log)
    result = [request["arguments"], decision]
elif kind == "before_tool":
    result = decision
else:
    result = None
print(json.dumps({"version": 1, "response": {"Ok": result}}))
''')
            extension.chmod(0o755)
            extension_args = ["--extension", str(extension)]

        calls = [
            script_call(published) if only else (published, {}),
            ("codemode", {"code": """
await tools.write({path: "docs__v2/release", content: "publish competing owner"});
if (await describeNamespace("mcp__docs__v2") !== undefined) {
    throw Error("the shared spelling still selects the second tool");
}
return "competing owner published";
"""}),
            (published, {}),
            (case_key, {}),
        ]
        if only:
            calls.append(script_call(case_key))
        with model_fixture(root, calls, stdio_gates=[root / "gated", later / "gated"]) as model:
            endpoint, requests, *_ = model
            args = command(cli, root, endpoint) + extension_args + [
                "--tools", f"codemode,write,{logical},{case_key}", "--no-session",
                "-p", "Give a short fixture answer",
            ]
            process = subprocess.run(
                args, cwd=root, env=subprocess_env(), capture_output=True, text=True, timeout=15,
            )
            assert process.returncode == 0 and "fixture answer" in process.stdout, (
                process.stdout, process.stderr,
            )
            assert len(requests) == 2, requests
            first, second = (request for _, request in requests)
            if only:
                assert not ({published, case_key} & offered(first)), first
                assert not ({published, case_key} & offered(second)), second
            else:
                assert {published, case_key} <= offered(first), first
                assert published not in offered(second) and case_key in offered(second), second
            results = new_tool_results(second, 0, len(calls))
            before, publication, withdrawn, case_variant = results[:4]
            assert "late MCP greeting" in before, before
            script = json.loads(publication)["data"]
            assert script["isError"] is False and "competing owner published" in publication, script
            if only:
                assert "tool is not registered or advertised" in withdrawn, withdrawn
                assert "call it from a codemode script" not in withdrawn, withdrawn
                assert f"await tools.{case_key}(args)" in case_variant, case_variant
                nested = json.loads(results[4])["data"]
                assert nested["isError"] is False and "late MCP greeting" in results[4], nested
            else:
                assert f"no callable tool named {published}" in withdrawn, withdrawn
                assert "late MCP greeting" in case_variant, case_variant
            if audit:
                authorized = (root / "audit-authorization.log").read_text().splitlines()
                assert authorized == [published, case_key], authorized
            assert (later / "listed").exists()
            assert not (later / "called").exists()
            assert (root / "called").read_text().splitlines() == [
                DOCS_LONG_MEMBER, DOCS_CASE_VARIANT,
            ]


def check_codemode_registration_alias(cli):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        other = root / "search_"
        configure(
            root, mode="registration-alias", server_name="search",
            extra_servers=[("search_", "registration-owner")],
        )
        config_path = root / "mcp.json"
        config = json.loads(config_path.read_text())
        config["mcpServers"]["search_"]["exposure"] = "direct"
        config_path.write_text(json.dumps(config))
        original = "mcp__search___lookup"
        published = shortened_mcp_name("search", "_lookup")
        check = f"""
const published = {json.dumps(published)};
const declaration = await api("search._lookup");
if (!declaration.includes("tools." + published + "(") ||
    declaration.includes("tools.mcp__search__look_up(")) throw Error(declaration);
for (const call of [tools.mcp.search._lookup, tools[published], tools[{json.dumps(original)}]]) {{
    if ((await call({{}})).content[0].text !== "late MCP greeting") throw Error("wrong result");
}}
return "scoped alias and exact names called";
"""
        first = [("codemode", {"code": f"""
if (ALL_TOOLS.some(tool => tool.name === {json.dumps(published)})) throw Error("already connected");
await tools.write({{path: "release", content: "publish search"}});
{check}
"""})]
        second = [("codemode", {"code": f"""
if (!ALL_TOOLS.some(tool => tool.name === {json.dumps(published)})) throw Error("missing registered tool");
{check}
"""})]
        with model_fixture(root, first, stdio_gates=[root / "gated"], follow_up_calls=second) as model:
            endpoint, requests, *_ = model
            args = command(cli, root, endpoint) + ["--no-session", "-p", "Give a short fixture answer"]
            process = subprocess.run(
                args, cwd=root, env=subprocess_env(), capture_output=True, text=True, timeout=15,
            )
            assert process.returncode == 0 and "fixture answer" in process.stdout, (
                process.stdout, process.stderr,
            )
            assert len(requests) == 3, requests
            assert original in offered(requests[0][1]), requests[0][1]
            for index in range(2):
                assert_script_results(
                    requests[index + 1][1], index, ["scoped alias and exact names called"],
                    stderr=process.stderr,
                )
            assert (root / "called").read_text().splitlines() == ["_lookup"] * 4
            assert (other / "called").read_text().splitlines() == ["lookup"] * 2


def check_codemode_nested_registration_alias(cli):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        server = "docs__v2__items"
        other = server + "_"
        child = server + "__lookup"
        owner = f"mcp__{server}"
        member = NESTED_ALIAS_MEMBERS[0]
        original = f"{owner}__{member}"
        published = shortened_mcp_name(server, member)
        configure(
            root, mode="nested-registration-alias", server_name=server,
            extra_servers=[
                (other, "nested-registration-owner"),
                (child, "nested-registration-child-owner"),
                ("docs", "nested-registration-ancestor"),
            ],
        )
        config_path = root / "mcp.json"
        config = json.loads(config_path.read_text())
        for name in [other, child, "docs"]:
            config["mcpServers"][name]["exposure"] = "direct"
        config_path.write_text(json.dumps(config))
        save_scope = f"""
const owner = {json.dumps(owner)};
const scope = tools[owner];
const legacyParent = scope._lookup;
const lookup = scope.lookup;
const checkProbes = async (...values) => {{
    for (const value of values) {{
        if ((await value) !== value || value.then !== undefined || value.toJSON !== undefined ||
            JSON.stringify({{value}}) !== "{{}}") throw Error("member path probes");
    }}
}};
await checkProbes(scope, legacyParent, lookup);
"""
        check = f"""
const published = {json.dumps(published)};
const original = {json.dumps(original)};
// The ready docs server has v2__items__ping__status. Its path must not
// hide pending ping in the selected owner, even before the first discovery.
const greet = async (call) => {{
    if ((await call({{}})).content[0].text !== "late MCP greeting") throw Error("wrong result");
}};
await greet(scope.ping);
const declaration = await api({json.dumps(owner + "._lookup.item.status")});
if (!declaration.includes("tools." + published + "(") ||
    declaration.includes("tools." + original + "(")) throw Error(declaration);
const catalog = (await describeNamespace(owner))?.tools.map(tool => tool.name) ?? [];
const longMember = {json.dumps(NESTED_ALIAS_MEMBERS[-1])};
const longPublished = {json.dumps(shortened_mcp_name(server, NESTED_ALIAS_MEMBERS[-1]))};
if (!catalog.includes(longPublished) || longPublished.includes("__call__"))
    throw Error("missing truncated alias " + longPublished);
for (const call of [
    scope[{json.dumps(member)}], legacyParent.item.status,
    scope["_lookup__item"].status, tools[published], tools[original],
]) await greet(call);
for (const method of {json.dumps(NESTED_ALIAS_METHODS)}) {{
    await greet(legacyParent[method].status);
    await greet(scope["_lookup__" + method + "__status"]);
}}
const longPath = legacyParent[{json.dumps(NESTED_ALIAS_LONG_PART)}].call.end;
await checkProbes(longPath);
await greet(longPath);
await greet(scope[longMember]);

// A child server's exact namespace spells this server's lookup tool.
// Access to lookup must still work, including through a saved view.
for (const method of ["call", "bind", "apply"]) {{
    if (lookup[method] !== Function.prototype[method] || scope.lookup[method] !== Function.prototype[method])
        throw Error("lost the lookup tool's " + method);
}}
await greet((args) => lookup.call(undefined, args));
await greet(scope.lookup.bind(undefined));
await greet((args) => lookup.apply(undefined, [args]));
await greet(scope.lookup.status);
for (const key of {json.dumps(NESTED_ALIAS_CHILD_MEMBERS)}) {{
    await greet(scope["lookup__" + key]);
    await greet(tools[owner + "__lookup__" + key]);
}}
if (("_lookup" in scope) || Object.keys(scope).includes({json.dumps(member)})) {{
    throw Error("a lookup alias became an exported member");
}}
let ambiguity;
try {{ await tools.mcp[original.slice("mcp__".length)]({{}}); }} catch (error) {{ ambiguity = error; }}
if (!String(ambiguity).includes("Ambiguous namespace")) throw Error(String(ambiguity));
return "nested alias kept its owner";
"""
        first = [(original, {}), ("codemode", {"code": f"""
if (ALL_TOOLS.some(tool => tool.name === {json.dumps(published)})) throw Error("already connected");
{save_scope}
await tools.write({{path: "release", content: "publish nested alias"}});
{check}
"""})]
        follow_up = [(original, {}), ("codemode", {"code": f"""
if (!ALL_TOOLS.some(tool => tool.name === {json.dumps(published)})) throw Error("missing registered tool");
{save_scope}
{check}
"""})]
        with model_fixture(root, first, stdio_gates=[root / "gated"], follow_up_calls=follow_up) as model:
            endpoint, requests, *_ = model
            args = command(cli, root, endpoint) + ["--no-session", "-p", "Check the nested MCP alias"]
            process = subprocess.run(
                args, cwd=root, env=subprocess_env(), capture_output=True, text=True, timeout=15,
            )
            assert process.returncode == 0 and "fixture answer" in process.stdout, (
                process.stdout, process.stderr,
            )
            assert len(requests) == 3, requests
            for index in range(2):
                assert original in offered(requests[index][1]), requests[index][1]
                direct, script = new_tool_results(requests[index + 1][1], index * 2, 2)
                assert "late MCP greeting" in direct, direct
                assert json.loads(script)["data"]["isError"] is False, (script, process.stderr)
                assert "nested alias kept its owner" in script, script
            expected_calls = [
                "ping", *([member] * 4),
                *(name for name in NESTED_ALIAS_MEMBERS[1:] for _ in range(2)),
                "lookup", "lookup", "lookup", "lookup__status",
                *(f"lookup__{key}" for key in NESTED_ALIAS_CHILD_MEMBERS),
            ]
            assert (root / "called").read_text().splitlines() == expected_calls * 2
            assert (root / other / "called").read_text().splitlines() == ["lookup__item__status"] * 4
            assert (root / child / "called").read_text().splitlines() == list(NESTED_ALIAS_CHILD_MEMBERS) * 2
            assert not (root / "docs" / "called").exists()


def check_foreground_deadline(cli):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        configure(root, exposure="direct", mode="list")
        initial = [("codemode", {"code": "return 1234;"})]
        follow_up = [
            ("write", {"path": "release", "content": "allow direct discovery"}),
            ("tool_search", {"query": "fixture greeting"}),
        ]
        with model_fixture(root, initial, stdio_gates=[root / "gated"], follow_up_calls=follow_up) as model:
            endpoint, requests, _, first_reply, second_request = model
            args = command(cli, root, endpoint) + [
                "--no-session", "--tools", "+codemode,+tool_search", "-p", "Give a short fixture answer",
            ]
            with subprocess.Popen(
                args, cwd=root, env=subprocess_env(), stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True,
            ) as process:
                try:
                    # The initial direct wait may use its full deadline.
                    # The calculation must reach the model before another such wait.
                    assert first_reply.wait(13), requests
                    assert second_request.wait(8), requests
                    stdout, stderr = process.communicate(timeout=12)
                    assert process.returncode == 0 and "fixture answer" in stdout, (stdout, stderr)
                    assert len(requests) == 3, requests
                    (first_released, first), (second_released, second), (third_released, third) = requests
                    assert "codemode" in offered(first), first
                    assert not first_released and "mcp__slow__hello" not in offered(first), first
                    assert "slow: connecting" in json.dumps(first["messages"]), first
                    assert_script_results(second, 0, ["1234"])
                    assert not second_released and "mcp__slow__hello" not in offered(second), second
                    assert {"write", "tool_search"} <= offered(second), second
                    # tool_search joins startup and finds no deferred tool here.
                    # The direct tool enters the next request through catalog publication.
                    _, search = new_tool_results(third, len(initial), len(follow_up))
                    assert json.loads(search)["data"] == {"tools": [], "loaded": []}, search
                    assert third_released and "mcp__slow__hello" in offered(third), third
                    assert (root / "release").read_text() == "allow direct discovery"
                    assert_stopped(int((root / "pid").read_text()), time.monotonic() + 3)
                finally:
                    (root / "release").touch()
                    if process.poll() is None:
                        process.kill()
                        process.communicate()


def check(cli, scenario, exposure="codemode", overrides=None):
    if sys.platform == "linux" and scenario == "shutdown":
        use_linux_subreaper()
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        (root / "independent.txt").write_text("independent tool result")
        mode = {
            "failed": "fail",
            "invalid-search": "list",
            "blank-search": "list",
            "ordered-search": "ordered-search",
        }.get(scenario, "ok")
        configure(root, exposure, mode, overrides)
        codemode = ("codemode", {"code": "return await tools.mcp__slow__hello({});"})
        search = ("tool_search", {"query": "fixture greeting"})
        calls = {
            "codemode": [codemode],
            "search": [search],
            "invalid-search": [("tool_search", {}), ("read", {"path": "independent.txt"})],
            "blank-search": [
                ("tool_search", {"query": " \t\u00a0 "}),
                ("read", {"path": "independent.txt"}),
            ],
            "failed": [codemode],
            "ordered-search": [
                ("write", {"path": "release", "content": "allow discovery"}),
                search,
                ("write", {"path": "after-search", "content": "search settled"}),
            ],
            "dispatch-deadline": [
                ("codemode", {"code": "return 1234;"}),
                ("read", {"path": "independent.txt"}),
            ],
        }.get(scenario, [])
        # Local calls may finish before the stdio child receives initialize.
        # Send the tool calls while discovery is actually blocked, without
        # waiting for the server to publish its tools.
        gated = scenario in (
            "shutdown", "ordered-search", "invalid-search", "blank-search", "dispatch-deadline",
        )
        gates = [root / "gated"] if gated else []
        with model_fixture(root, calls, stdio_gates=gates) as model:
            endpoint, requests, first_request, first_reply, second_request = model
            args = command(cli, root, endpoint) + ["--no-session"]
            if scenario == "search" and exposure != "deferred":
                args.extend(["--tools", "tool_search"])
            if scenario == "dispatch-deadline":
                # Only the first model reply waits for stdio initialization
                # (up to six seconds). Time tool dispatch separately below.
                args.extend(["--model-timeout-secs", "8"])
            elif scenario == "ordered-search":
                args.extend(["--model-timeout-secs", "2"])
            if scenario == "ordered-search":
                args.extend(["--mode", "json"])
            args.extend(["-p", "Give a short fixture answer"])
            process = subprocess.Popen(
                args, cwd=root, env=subprocess_env(), stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True,
            )
            try:
                # In JSON mode the CLI may fill a Windows pipe before discovery.
                # Let communicate drain it now. The model waits for the gate
                # before returning the write/search/write calls in this case.
                if scenario != "ordered-search":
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
                elif scenario == "dispatch-deadline":
                    assert first_reply.wait(7), requests
                    assert second_request.wait(2), "local tool dispatch waited for MCP"
                    assert not (root / "release").exists()
                elif scenario in ("invalid-search", "blank-search"):
                    assert first_reply.wait(7), requests
                    assert second_request.wait(5), "invalid search waited for the pending MCP catalog"
                    assert not (root / "release").exists()
                elif scenario in ("codemode", "search", "failed"):
                    assert first_reply.wait(7), requests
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
                    discovery = (
                        "tool_search" if scenario in ("search", "invalid-search", "blank-search", "ordered-search")
                        else "codemode"
                    )
                    assert discovery in offered(first), first
                    assert "slow: connecting" in json.dumps(first["messages"]), first
                if calls:
                    released, second = requests[1]
                    assert released == (scenario not in ("dispatch-deadline", "invalid-search", "blank-search")), second
                    messages = json.dumps(second["messages"])
                    if scenario == "failed":
                        assert "MCP slow" in stderr, stderr
                        assert "slow: failed" in messages, second
                    elif scenario == "dispatch-deadline":
                        assert "read" in offered(first), first
                        tool_results = json.dumps([m for m in second["messages"] if m["role"] == "tool"])
                        assert "1234" in tool_results and "independent tool result" in tool_results, second
                    elif scenario in ("invalid-search", "blank-search"):
                        results = {
                            message["tool_call_id"]: json.dumps(message)
                            for message in second["messages"] if message["role"] == "tool"
                        }
                        if scenario == "invalid-search":
                            assert "Tool did not start" in results["call-0"], results
                            assert "arguments" in results["call-0"], results
                        else:
                            assert "query must not be empty" in results["call-0"], results
                        assert "independent tool result" in results["call-1"], results
                    elif scenario == "ordered-search":
                        assert (root / "gated").exists()
                        assert_ordered_tools(stdout)
                        results = [m for m in second["messages"] if m["role"] == "tool"]
                        assert [m["tool_call_id"] for m in results] == ["call-0", "call-1", "call-2"], results
                        assert "mcp__slow__hello" in json.dumps(results[1]), results
                        assert (root / "catalog-created").exists()
                        assert (root / "after-search").read_text() == "search settled"
                    else:
                        assert "Fixture server summary." in messages, second
                        if scenario == "codemode":
                            assert (root / "called").read_text().splitlines() == ["hello"]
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


def assert_ordered_tools(stdout):
    events = [json.loads(line) for line in stdout.splitlines()]
    assistant = next(event for event in events if event.get("event") == "assistant" and event["tools"])
    assert [tool["name"] for tool in assistant["tools"]] == ["write", "tool_search", "write"]
    operations = [tool["operation_id"] for tool in assistant["tools"]]
    boundaries = ("tool_started", "tool_finished")
    actual = [
        (event["operation_id"], event["event"])
        for event in events
        if event.get("event") in boundaries and event.get("operation_id") in operations
    ]
    assert actual == [(operation, event) for operation in operations for event in boundaries], actual


class Worker:
    def __init__(self, process):
        self.process = process
        self.events = queue.Queue()
        self.notifications = []
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()

    def read(self):
        try:
            for line in self.process.stdout:
                try:
                    event = json.loads(line)
                    if event.get("type") == "extension_ui_request" and event.get("method") == "notify":
                        self.notifications.append(event)
                    self.events.put(event)
                except json.JSONDecodeError:
                    continue
        finally:
            self.events.put(None)

    def send(self, **message):
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def expect(self, event_type, matches=lambda event: True, timeout=5):
        deadline = time.monotonic() + timeout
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

    def dialog(self, title, previous=None):
        return self.expect("extension_ui_request", lambda event: (
            event.get("title") == title
            and (previous is None or (event["id"] == previous["id"] and event.get("update")))
        ))

    def assert_dialog_stays_open(self, request):
        deadline = time.monotonic() + 0.5
        while time.monotonic() < deadline:
            try:
                event = self.events.get(timeout=max(0, deadline - time.monotonic()))
            except queue.Empty:
                return
            assert event is not None
            assert event.get("type") not in (
                "extension_ui_cancelled", "extension_ui_request",
            ), (request, event)


def check_late_first_prompt(cli):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        configure(root, exposure="direct", mode="list")
        with model_fixture(root) as (endpoint, requests, first_request, _, _):
            args = command(cli, root, endpoint) + ["--session", str(root / "session.jsonl"), "serve"]
            with subprocess.Popen(
                args, cwd=root, env=subprocess_env(), stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
            ) as process:
                worker = Worker(process)
                try:
                    wait_for(root / "gated", 8)
                    worker.expect("backend_ready")
                    # Let the old startup-relative deadline expire while tools/list is pending.
                    gate_time = float((root / "gated").read_text())
                    time.sleep(max(0, gate_time + 10.25 - time.monotonic()))
                    worker.send(type="prompt", content="Give a short fixture answer")
                    worker.expect("agent_started")
                    assert not first_request.wait(2), requests
                    (root / "release").touch()
                    assert worker.expect("agent_settled")["success"]
                    assert len(requests) == 1, requests
                    released, request = requests[0]
                    assert released and "mcp__slow__hello" in offered(request), request
                    process.stdin.close()
                    assert process.wait(timeout=5) == 0
                finally:
                    (root / "release").touch()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    worker.reader.join()


def input_extension(root):
    extension = root / "input.py"
    extension.write_text('''#!/usr/bin/env python3
import json
from pathlib import Path
import sys
import time

request = json.load(sys.stdin)
kind = request["type"]
path = Path(__file__)
if kind == "describe":
    result = {"id": "startup-input", "dependencies": [], "tools": [],
              "commands": ["ask"], "command_effects": True, "input_hook": True}
elif kind == "command_effects":
    result = {"actions": [{"type": "send_user_message",
                           "message": {"content": request["arguments"]}}]}
elif kind == "input":
    text = request["event"]["text"]
    if text == "handled":
        path.with_suffix(".handled").touch()
        result = {"action": "handled"}
    else:
        with path.with_suffix(".continued").open("a") as calls:
            print(json.dumps(text), file=calls)
        if text == "hold input":
            release = path.with_name("release-input")
            deadline = time.monotonic() + 20
            while not release.exists():
                if time.monotonic() >= deadline:
                    raise TimeoutError("input hook was not released")
                time.sleep(0.01)
            result = {"action": "transform", "text": "transformed input"}
        else:
            result = {"action": "continue"}
elif kind in ("before_request", "context"):
    result = request["request"]
else:
    result = None
print(json.dumps({"version": 1, "response": {"Ok": result}}))
''')
    extension.chmod(0o755)
    return extension


def check_handled_input(cli, scenario):
    budget = 5
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        configure(root, exposure="direct", mode="list")
        extension = input_extension(root)
        with model_fixture(root) as (endpoint, requests, first_request, _, _):
            args = command(cli, root, endpoint) + [
                "--model-timeout-secs", str(budget), "--extension", str(extension),
            ]
            prompt = "Give a short fixture answer"
            rpc = scenario == "handled-rpc"
            cli_prompt = scenario == "handled-cli"
            if cli_prompt:
                args += ["--no-session", "-p", "handled", prompt]
            else:
                args += ["--session", str(root / "session.jsonl")]
                args += ["--mode", "rpc"] if rpc else ["serve"]
            with subprocess.Popen(
                args, cwd=root, env=subprocess_env(),
                stdin=subprocess.DEVNULL if cli_prompt else subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
            ) as process:
                worker = None if cli_prompt else Worker(process)
                try:
                    if rpc:
                        # RPC starts its backend lazily. Warm it without submitting a prompt.
                        worker.send(type="get_commands", id="ready")
                        ready = worker.expect("response", lambda event: event.get("id") == "ready",
                                              timeout=8)
                        assert ready["success"], ready
                    wait_for(root / "gated", 8)
                    if cli_prompt:
                        wait_for(root / "input.handled", 3)
                    else:
                        if not rpc:
                            worker.expect("backend_ready")
                        if scenario == "handled-extension":
                            worker.send(type="extension", extension_id="startup-input",
                                        command="ask", arguments="handled")
                        elif rpc:
                            worker.send(type="prompt", id="handled", message="handled")
                            reply = worker.expect("response", lambda event: event.get("id") == "handled",
                                                  timeout=3)
                            assert reply["success"] and reply["data"]["disposition"] == "handled", reply
                        else:
                            worker.send(type="prompt", content="handled")
                        settled = worker.expect("agent_settled", timeout=3)
                        assert (not settled["aborted"] if rpc else settled["success"]), settled
                        assert (root / "input.handled").exists()
                        assert not first_request.is_set(), requests
                        # Any deadline started by the handled input would now be expired.
                        time.sleep(budget + 0.25)
                        if rpc:
                            worker.send(type="prompt", id="first", message=prompt)
                        else:
                            worker.send(type="prompt", content=prompt)
                            worker.expect("agent_started")

                    wait_for(root / "input.continued", 3)
                    assert not first_request.wait(0.5), requests
                    (root / "release").touch()
                    if cli_prompt:
                        stdout, _ = process.communicate(timeout=5)
                        assert "fixture answer" in stdout, stdout
                    elif rpc:
                        reply = worker.expect("response", lambda event: event.get("id") == "first")
                        assert reply["success"], reply
                        assert not worker.expect("agent_settled")["aborted"]
                        worker.send(type="shutdown", id="stop")
                        assert worker.expect("response", lambda event: event.get("id") == "stop")["success"]
                    else:
                        assert worker.expect("agent_settled")["success"]
                        process.stdin.close()
                    assert process.wait(timeout=5) == 0
                    assert len(requests) == 1, requests
                    released, request = requests[0]
                    assert released and "mcp__slow__hello" in offered(request), request
                    users = [message["content"] for message in request["messages"]
                             if message["role"] == "user"]
                    assert users == [prompt], request
                finally:
                    (root / "release").touch()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    if worker is not None:
                        worker.reader.join()


def check_live_thinking_during_input(cli, via_command):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        configure(root, exposure="direct", mode="list")
        extension = input_extension(root)
        with model_fixture(root) as (endpoint, requests, first_request, _, _):
            (root / "models.json").write_text(json.dumps({"providers": {"fixture": {
                "api": "openai-completions", "baseUrl": endpoint, "apiKey": "loopback-fixture",
                "models": [{"id": "fixture-thinking", "reasoning": True,
                            "thinkingLevelMap": {"low": "low", "high": "high"}}],
            }}}))
            args = command(cli, root, endpoint, provider="fixture", model="fixture-thinking") + [
                "--session", str(root / "session.jsonl"), "--mode", "rpc",
                "--thinking", "low", "--extension", str(extension),
            ]
            with subprocess.Popen(
                args, cwd=root, env=subprocess_env(),
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
            ) as process:
                worker = Worker(process)
                try:
                    worker.send(type="get_commands", id="ready")
                    assert worker.expect("response", lambda event: event.get("id") == "ready")["success"]
                    wait_for(root / "gated", 8)

                    prompt = "/ask hold input" if via_command else "hold input"
                    worker.send(type="prompt", id="first", message=prompt)
                    wait_for(root / "input.continued", 5)
                    worker.send(type="set_thinking_level", id="thinking", level="high")
                    worker.expect("entry_appended", lambda event: (
                        event["entry"]["type"] == "thinking_level_change"
                        and event["entry"]["thinkingLevel"] == "high"
                    ))
                    reply = worker.expect("response", lambda event: event.get("id") == "thinking")
                    assert reply["success"], reply
                    assert not first_request.is_set(), requests

                    (root / "release-input").touch()
                    (root / "release").touch()
                    reply = worker.expect("response", lambda event: event.get("id") == "first")
                    assert reply["success"], reply
                    assert reply["data"]["disposition"] == ("handled" if via_command else "started"), reply
                    assert not worker.expect("agent_settled")["aborted"]
                    worker.send(type="shutdown", id="stop")
                    assert worker.expect("response", lambda event: event.get("id") == "stop")["success"]
                    assert process.wait(timeout=5) == 0

                    assert len(requests) == 1, requests
                    released, request = requests[0]
                    assert released and "mcp__slow__hello" in offered(request), request
                    assert request["reasoning_effort"] == "high", request
                    users = [message["content"] for message in request["messages"]
                             if message["role"] == "user"]
                    assert users == ["transformed input"], request
                    assert (root / "input.continued").read_text().splitlines() == [json.dumps("hold input")]
                finally:
                    (root / "release-input").touch()
                    (root / "release").touch()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    worker.reader.join()


def check_terminal_live_model_during_discovery(cli):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        configure(root, exposure="direct", mode="list")
        shell = {"command": "printf '%s/%s/%s' \"$PI_PROVIDER\" \"$PI_MODEL\" \"$PI_REASONING_LEVEL\""}
        with model_fixture(root, calls=[("bash", shell)]) as (endpoint, requests, first_request, _, _):
            (root / "models.json").write_text(json.dumps({"providers": {"fixture": {
                "api": "openai-completions", "baseUrl": endpoint, "apiKey": "loopback-fixture",
                "models": [
                    {"id": model, "reasoning": True,
                     "thinkingLevelMap": {"low": "low", "high": "high"}}
                    for model in ("original", "selected")
                ],
            }}}))
            args = command(cli, root, endpoint, provider="fixture", model="original") + [
                "--terminal-managed-worker", "--thinking", "low", "--no-approve",
                "--session", str(root / "session.jsonl"), "serve",
            ]
            with subprocess.Popen(
                args, cwd=root, env=subprocess_env(),
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
            ) as process:
                worker = Worker(process)
                try:
                    worker.expect("backend_ready")
                    wait_for(root / "gated", 8)
                    worker.send(type="prompt", content="Run the shell probe")
                    worker.expect("agent_started")
                    selection = str(uuid.uuid4())
                    worker.send(type="select_live_model", id=selection, provider="fixture",
                                model="selected", thinking="high", reported_thinking=True)
                    reply = worker.expect("response", lambda event: event.get("id") == selection)
                    assert reply["success"], reply
                    assert not first_request.is_set(), requests

                    (root / "release").touch()
                    settled = worker.expect("agent_settled")
                    assert settled["success"], settled
                    process.stdin.close()
                    assert process.wait(timeout=5) == 0

                    assert len(requests) == 2, requests
                    for released, request in requests:
                        assert released and "mcp__slow__hello" in offered(request), request
                        assert request["model"] == "selected", request
                        assert request["reasoning_effort"] == "high", request
                    tool_result = next(message for message in requests[1][1]["messages"]
                                       if message["role"] == "tool")
                    assert "fixture/selected/high" in json.dumps(tool_result["content"]), tool_result
                finally:
                    (root / "release").touch()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    worker.reader.join()


def assert_failure_detail(detail, after_reconnect=False):
    screen = json.dumps(detail, ensure_ascii=False)
    assert "Status · failed" in screen, detail
    list_failure = "The MCP server did not return its tool list."
    if after_reconnect:
        assert "The MCP server could not complete initialization." in screen, detail
        assert list_failure not in screen, detail
    else:
        assert list_failure in screen, detail
    assert FAILURE_CANARY not in screen and RECONNECT_CANARY not in screen, detail


def check_reconnect(worker, root, title, detail, reconnect_failure, stale_transport):
    assert any(action["value"] == "reconnect" for action in detail["actions"])
    worker.reply(detail, "reconnect")
    detail = worker.dialog(title)
    assert "Status · connecting" in json.dumps(detail, ensure_ascii=False), detail
    wait_for(root / "reconnect-initialized", 4)
    if not reconnect_failure:
        worker.reply(detail, "exposure")
        exposure = worker.dialog("Exposure of slow")
        direct = next(item for item in exposure["options"] if item.startswith("direct ·"))
        worker.reply(exposure, direct)
        detail = worker.dialog(title)
        screen = json.dumps(detail, ensure_ascii=False)
        assert "Status · connecting" in screen and "Exposure · direct" in screen, detail
        if stale_transport:
            config = root / "mcp.json"
            value = json.loads(config.read_text())
            value["mcpServers"]["slow"]["args"][-1] = "ready"
            config.write_text(json.dumps(value))
    (root / "release-reconnect").touch()
    detail = worker.dialog(title, previous=detail)
    if reconnect_failure:
        assert_failure_detail(detail, after_reconnect=True)
    else:
        wait_for(root / "reconnect-listed", 4)
        screen = json.dumps(detail, ensure_ascii=False)
        if stale_transport:
            assert "Status · failed" in screen and "Tools · 0" in screen, detail
            assert_stopped(int((root / "pid").read_text()), time.monotonic() + 3)
        else:
            assert "Status · connected" in screen, detail
            assert "Exposure · direct" in screen and "Tools · 1" in screen, detail
    return detail


def check_manager(cli, scenario):
    direct = scenario == "manager-direct"
    reconnect = scenario.startswith("manager-reconnect-")
    reconnect_failure = scenario == "manager-reconnect-failure"
    stale_transport = scenario == "manager-reconnect-stale-transport"
    failure = reconnect_failure or scenario == "manager-failure"
    mode = {
        "manager-failure": "list-error",
        "manager-reconnect-failure": "reconnect-error",
        "manager-reconnect-exposure": "reconnect-success",
        "manager-reconnect-stale-transport": "reconnect-success",
    }.get(scenario, "ok")
    disable = scenario in ("disable", "manager-direct")
    submenu = {"manager-tools": ("tools", "MCP tools · ready"),
               "manager-exposure": ("exposure", "Exposure of ready")}.get(scenario)
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        configure(root, exposure="direct" if direct else "deferred" if reconnect else "codemode",
                  mode=mode,
                  extra_servers=[("ready", "ready")] if submenu else ())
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
                    listing = worker.dialog("MCP servers")
                    assert any("slow · connecting · 0 tools" in item for item in listing["options"]), listing
                    if scenario == "manager-list":
                        (root / "release").touch()
                        listing = worker.dialog("MCP servers", previous=listing)
                        assert "slow · connected · 1 tool" in listing["options"][0], listing
                    if submenu:
                        while not any("ready · connected · 1 tool" in item for item in listing["options"]):
                            listing = worker.dialog("MCP servers", previous=listing)
                    name = "ready" if submenu else "slow"
                    worker.reply(listing, name)
                    title = "MCP server · " + name
                    detail = worker.dialog(title)
                    if scenario == "manager-detail" or failure or reconnect:
                        assert "Status · connecting" in json.dumps(detail, ensure_ascii=False), detail
                        (root / "release").touch()
                        detail = worker.dialog(title, previous=detail)
                    if disable:
                        worker.reply(detail, "toggle")
                        detail = worker.dialog(title)
                        assert "Status · disabled" in json.dumps(detail, ensure_ascii=False), detail
                        assert not (root / "release").exists()
                        assert_stopped(int((root / "pid").read_text()), time.monotonic() + 3)
                    elif failure:
                        assert_failure_detail(detail)
                    else:
                        assert "Status · connected" in json.dumps(detail, ensure_ascii=False), detail
                        assert any(action["value"] == "tools" for action in detail["actions"]), detail
                    if reconnect:
                        detail = check_reconnect(worker, root, title, detail, reconnect_failure, stale_transport)
                    if submenu:
                        action, submenu_title = submenu
                        worker.reply(detail, action)
                        shown = worker.dialog(submenu_title)
                        (root / "release").touch()
                        wait_for(root / "listed", 4)
                        worker.assert_dialog_stays_open(shown)
                        # The original request still accepts input after the other server connects.
                        worker.reply(shown, shown["options"][0])
                        detail = worker.dialog(title)
                    worker.reply(detail, "back")
                    listing = worker.dialog("MCP servers")
                    if submenu:
                        while not any("slow · connected · 1 tool" in item for item in listing["options"]):
                            listing = worker.dialog("MCP servers", previous=listing)
                    worker.reply(listing, None)
                    assert worker.expect("agent_settled")["success"]
                    if disable or reconnect:
                        worker.send(type="prompt", content="Give a short fixture answer")
                        assert worker.expect("agent_settled")["success"]
                        assert len(requests) == 1, requests
                        request = requests[0][1]
                        messages = json.dumps(request["messages"])
                        assert "slow: connecting" not in messages, request
                        if scenario == "manager-reconnect-exposure":
                            assert "mcp__slow__hello" in offered(request), request
                        else:
                            assert "mcp__slow__hello" not in offered(request), request
                        if reconnect_failure:
                            assert "slow: failed" in messages, request
                            assert "tool_search" in offered(request), request
                            assert FAILURE_CANARY not in messages and RECONNECT_CANARY not in messages, request
                        elif stale_transport:
                            assert "slow: failed" in messages, request
                        elif disable:
                            assert "codemode" not in offered(request), request
                    process.stdin.close()
                    assert process.wait(timeout=5) == 0
                    if failure:
                        log.seek(0)
                        diagnostics = log.read()
                        assert "The MCP server did not return its tool list." in diagnostics
                        assert FAILURE_CANARY not in diagnostics and RECONNECT_CANARY not in diagnostics, diagnostics
                finally:
                    (root / "release").touch()
                    (root / "release-reconnect").touch()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    worker.reader.join()


def check_manager_enable(cli, scenario):
    reenable = scenario == "manager-enable-after-stdio-close"
    with_helper = sys.platform == "linux" and scenario == "manager-enable-disable"
    if sys.platform == "linux" and (with_helper or reenable):
        use_linux_subreaper()
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        mode = "exclusive-list" if reenable else "stubborn-list" if with_helper else "list"
        configure(root, exposure="deferred", mode=mode, extra_servers=[("ready", "ready")])
        config = root / "mcp.json"
        value = json.loads(config.read_text())
        value["mcpServers"]["slow"]["enabled"] = False
        config.write_text(json.dumps(value))
        with model_fixture(root) as (endpoint, requests, _, _, _), (root / "stderr").open("w+") as log:
            args = command(cli, root, endpoint) + ["--session", str(root / "session.jsonl"), "serve"]
            with subprocess.Popen(
                args, cwd=root, env=subprocess_env(), stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=log, text=True,
            ) as process:
                worker = Worker(process)
                try:
                    worker.expect("backend_ready")
                    worker.send(type="mcp_status", inspect=True)
                    listing = worker.dialog("MCP servers")
                    while not any("ready · connected · 1 tool" in item for item in listing["options"]):
                        listing = worker.dialog("MCP servers", previous=listing)
                    title = "MCP server · slow"
                    worker.reply(listing, "slow")
                    detail = worker.dialog(title)
                    assert "Status · disabled" in json.dumps(detail, ensure_ascii=False), detail
                    assert not (root / "gated").exists()
                    worker.reply(detail, "toggle")
                    wait_for(root / "gated", 5)
                    pid = int((root / "pid").read_text())
                    detail = worker.dialog(title)
                    assert "Status · connecting" in json.dumps(detail, ensure_ascii=False), detail

                    # Inspect a different server while the enabled server still owes tools/list.
                    worker.reply(detail, "back")
                    listing = worker.dialog("MCP servers")
                    assert any("slow · connecting · 0 tools" in item for item in listing["options"]), listing
                    worker.reply(listing, "ready")
                    ready = worker.dialog("MCP server · ready")
                    assert "Status · connected" in json.dumps(ready, ensure_ascii=False), ready
                    worker.reply(ready, "back")
                    worker.reply(worker.dialog("MCP servers"), "slow")
                    detail = worker.dialog(title)

                    worker.reply(detail, "exposure")
                    exposure = worker.dialog("Exposure of slow")
                    direct = next(item for item in exposure["options"] if item.startswith("direct ·"))
                    worker.reply(exposure, direct)
                    detail = worker.dialog(title)
                    screen = json.dumps(detail, ensure_ascii=False)
                    assert "Status · connecting" in screen and "Exposure · direct" in screen, detail

                    if reenable:
                        worker.reply(detail, "toggle")
                        detail = worker.dialog(title)
                        assert "Status · disabled" in json.dumps(detail, ensure_ascii=False), detail
                        wait_for(root / "closing-stdio", 3)
                        # Leave the old process gated and let the bounded close
                        # stop it. The lock detects overlapping launches without
                        # racing a negative UI assertion against the EOF grace.
                        worker.reply(detail, "toggle")
                        detail = worker.dialog(title)
                        screen = json.dumps(detail, ensure_ascii=False)
                        if "Status · connecting" in screen:
                            detail = worker.dialog(title, previous=detail)
                            screen = json.dumps(detail, ensure_ascii=False)
                        assert "Status · connected" in screen and "Tools · 1" in screen, detail
                        assert not (root / "overlapping-process").exists()
                        assert int((root / "pid").read_text()) != pid
                        assert_stopped(pid, time.monotonic() + 3)
                    elif scenario == "manager-enable-disable":
                        worker.reply(detail, "toggle")
                        detail = worker.dialog(title)
                        screen = json.dumps(detail, ensure_ascii=False)
                        assert "Status · disabled" in screen and "Tools · 0" in screen, detail
                        assert not (root / "release").exists()
                        assert json.loads(config.read_text())["mcpServers"]["slow"]["enabled"] is False
                        deadline = time.monotonic() + 3
                        assert_stopped(pid, deadline)
                        if with_helper:
                            assert_stopped(int((root / "helper-pid").read_text()), deadline, orphan=True)
                        (root / "release").touch()
                    else:
                        if scenario == "manager-enable-stale-transport":
                            value = json.loads(config.read_text())
                            value["mcpServers"]["slow"]["args"][-1] = "ready"
                            config.write_text(json.dumps(value))
                        (root / "release").touch()
                        detail = worker.dialog(title, previous=detail)
                        screen = json.dumps(detail, ensure_ascii=False)
                        if scenario == "manager-enable-stale-transport":
                            assert "Status · failed" in screen and "Tools · 0" in screen, detail
                            assert "MCP connection setup failed. Check the server configuration." in screen, detail
                            assert_stopped(pid, time.monotonic() + 3)
                        else:
                            assert "Status · connected" in screen and "Tools · 1" in screen, detail
                            assert "Exposure · direct" in screen, detail
                            assert int((root / "pid").read_text()) == pid

                    worker.reply(detail, "back")
                    listing = worker.dialog("MCP servers")
                    if scenario == "manager-enable-disable":
                        assert any("slow · disabled · 0 tools" in item for item in listing["options"]), listing
                    worker.reply(listing, None)
                    assert worker.expect("agent_settled")["success"]
                    worker.send(type="prompt", content="Give a short fixture answer")
                    assert worker.expect("agent_settled")["success"]
                    assert len(requests) == 1, requests
                    request = requests[0][1]
                    assert ("mcp__slow__hello" in offered(request)) == (
                        reenable or scenario == "manager-enable-exposure"
                    ), request
                    process.stdin.close()
                    assert process.wait(timeout=5) == 0
                finally:
                    (root / "release").touch()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    worker.reader.join()
                    if with_helper:
                        stop_fixture_helper(root)


def check_connected_stdio_shutdown(cli):
    use_linux_subreaper()
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        configure(root, exposure="direct", mode="ready-with-helper")
        with model_fixture(root) as (endpoint, requests, _, _, _):
            args = command(cli, root, endpoint) + ["--no-session", "-p", "Give a short fixture answer"]
            try:
                output = subprocess.run(args, cwd=root, env=subprocess_env(), capture_output=True,
                                        text=True, timeout=10)
                assert output.returncode == 0, (output.stdout, output.stderr)
                assert len(requests) == 1, requests
                assert "mcp__slow__hello" in offered(requests[0][1]), requests
                assert (root / "stdio-eof").exists(), "the MCP leader never saw stdin EOF"
                deadline = time.monotonic() + 3
                assert_stopped(int((root / "pid").read_text()), deadline)
                assert_stopped(int((root / "helper-pid").read_text()), deadline, orphan=True)
            finally:
                stop_fixture_helper(root)


def check_startup_auth_notice(cli):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        configure(root, mode="list")
        with model_fixture(root) as (endpoint, requests, _, _, _):
            config = root / "mcp.json"
            value = json.loads(config.read_text())
            url = endpoint.split("/v1/")[0] + f"/mcp/{AUTH_CANARY}"
            value["mcpServers"]["needs-login"] = {"url": url, "exposure": "codemode"}
            config.write_text(json.dumps(value))
            args = command(cli, root, endpoint) + [
                "--terminal-managed-worker", "--session", str(root / "session.jsonl"), "serve",
            ]
            with subprocess.Popen(
                args, cwd=root, env=subprocess_env(), stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            ) as process:
                worker = Worker(process)
                try:
                    worker.expect("backend_ready")
                    wait_for(root / "gated", 5)
                    wait_for(root / "auth-challenged", 5)
                    worker.assert_dialog_stays_open("startup batch still pending")
                    (root / "release").touch()
                    notice = worker.expect("extension_ui_request", lambda event: event.get("method") == "notify")
                    assert notice["notifyType"] == "warning", notice
                    assert notice["message"] == (
                        "MCP servers need attention:\n  needs-login: needs sign-in\nRun /mcp to fix."
                    ), notice
                    assert AUTH_CANARY not in json.dumps(notice), notice
                    worker.send(type="mcp_status", inspect=True)
                    listing = worker.dialog("MCP servers")
                    assert any("needs-login · needs sign-in" in item for item in listing["options"])
                    worker.reply(listing, None)
                    assert worker.expect("agent_settled")["success"]
                    process.stdin.close()
                    assert process.wait(timeout=5) == 0
                    worker.reader.join()
                    assert worker.notifications == [notice], worker.notifications
                    assert AUTH_CANARY not in process.stderr.read()
                    assert not requests, requests
                finally:
                    (root / "release").touch()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    worker.reader.join()


def check_cancelled_oauth_probe(cli):
    initialized = threading.Event()
    release_initialized = threading.Event()
    deleting = threading.Event()
    release_delete = threading.Event()
    deleted_sessions = []

    class Mcp(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.path == "/mcp"
            assert self.headers.get("Authorization") is None
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if request["method"] == "notifications/initialized":
                assert self.headers["Mcp-Session-Id"] == "fixture-probe"
                initialized.set()
                release_initialized.wait(10)
                return
            assert request["method"] == "initialize", request
            assert not initialized.is_set(), "unexpected second probe"
            body = json.dumps({
                "jsonrpc": "2.0",
                "id": request["id"],
                "result": {
                    "protocolVersion": request["params"]["protocolVersion"],
                    "capabilities": {},
                    "serverInfo": {"name": "fixture", "version": "1"},
                },
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Mcp-Session-Id", "fixture-probe")
            self.end_headers()
            self.wfile.write(body)

        def do_DELETE(self):
            assert self.path == "/mcp"
            assert self.headers.get("Authorization") is None
            assert self.headers.get("Mcp-Session-Id") == "fixture-probe"
            deleted_sessions.append(self.headers["Mcp-Session-Id"])
            deleting.set()
            assert release_delete.wait(4), "the fixture DELETE response was never released"
            self.send_response(204)
            self.end_headers()

        def log_message(self, *args):
            pass

    with tempfile.TemporaryDirectory() as directory, http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), Mcp,
    ) as mcp:
        root = Path(directory)
        (root / "mcp.json").write_text(json.dumps({"mcpServers": {"fixture": {
            "url": f"http://127.0.0.1:{mcp.server_port}/mcp",
            "oauth": True, "exposure": "direct",
        }}}))
        (root / "settings.json").write_text(json.dumps({"radiusIntroShown": True}))
        env = {key: value for key, value in os.environ.items()
               if key.upper() in {"PATH", "SYSTEMROOT", "WINDIR"}}
        thread = threading.Thread(target=mcp.serve_forever, daemon=True)
        thread.start()
        try:
            with model_fixture(root) as (endpoint, requests, _, _, _):
                args = command(cli, root, endpoint) + [
                    "--terminal-managed-worker", "--session", str(root / "session.jsonl"), "serve",
                ]
                with subprocess.Popen(
                    args, cwd=root, env=env, stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                ) as process:
                    worker = Worker(process)
                    try:
                        worker.expect("backend_ready")
                        worker.send(type="prompt", content="Start the fixture prompt")
                        worker.reply(worker.dialog("Sign in to MCP fixture"), True)
                        assert initialized.wait(5), "the OAuth probe never initialized"
                        worker.send(type="cancel")
                        assert worker.expect("agent_settled")["aborted"]
                        assert deleting.wait(3), "cancelled OAuth probe did not send DELETE"
                        assert not requests, requests

                        worker.send(type="mcp_status", inspect=True)
                        worker.reply(worker.dialog("MCP servers"), "fixture")
                        title = "MCP server · fixture"
                        worker.reply(worker.dialog(title), "reconnect")
                        detail = worker.dialog(title)
                        assert "Status · connecting" in json.dumps(detail, ensure_ascii=False), detail
                        worker.assert_dialog_stays_open(detail)
                        release_delete.set()
                        detail = worker.dialog(title, previous=detail)
                        assert "Status · needs sign-in" in json.dumps(detail, ensure_ascii=False), detail
                        worker.reply(detail, "back")
                        worker.reply(worker.dialog("MCP servers"), None)
                        assert worker.expect("agent_settled")["success"]
                        release_initialized.set()
                        process.stdin.close()
                        assert process.wait(timeout=5) == 0
                        assert deleted_sessions == ["fixture-probe"], deleted_sessions
                    finally:
                        release_initialized.set()
                        release_delete.set()
                        if process.poll() is None:
                            process.kill()
                            process.wait()
                        worker.reader.join()
        finally:
            mcp.shutdown()
            thread.join()


def check_configuration_failure_cleanup(cli):
    foreground_listing = threading.Event()
    release_foreground = threading.Event()
    initializing = threading.Event()
    release_initialized = threading.Event()
    deleting = threading.Event()
    release_delete = threading.Event()
    deleted_sessions = []

    class Mcp(http.server.BaseHTTPRequestHandler):
        def reply(self, status, response=None, session=None):
            body = json.dumps(response).encode() if response is not None else b""
            self.send_response(status)
            if response is not None:
                self.send_header("Content-Type", "application/json")
            if session is not None:
                self.send_header("Mcp-Session-Id", session)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def do_POST(self):
            assert self.path in ("/foreground", "/mcp")
            foreground = self.path == "/foreground"
            session = "fixture-foreground" if foreground else "fixture-config"
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method = request["method"]
            if method == "initialize":
                result = {
                    "protocolVersion": request["params"]["protocolVersion"],
                    "capabilities": {"tools": {}} if foreground else {},
                    "serverInfo": {"name": "fixture", "version": "1"},
                }
                self.reply(200, {"jsonrpc": "2.0", "id": request["id"], "result": result}, session)
                return
            assert self.headers["Mcp-Session-Id"] == session
            if method == "notifications/initialized":
                if foreground:
                    self.reply(202)
                else:
                    initializing.set()
                    release_initialized.wait(8)
                return
            assert foreground and method == "tools/list", request
            foreground_listing.set()
            assert release_foreground.wait(8), "foreground discovery was never released"
            self.reply(200, {"jsonrpc": "2.0", "id": request["id"], "result": {"tools": []}})

        def do_GET(self):
            self.reply(405)

        def do_DELETE(self):
            session = self.headers["Mcp-Session-Id"]
            assert (self.path, session) in (
                ("/foreground", "fixture-foreground"), ("/mcp", "fixture-config"),
            )
            deleted_sessions.append(session)
            if self.path == "/mcp":
                deleting.set()
                assert release_delete.wait(4), "the fixture DELETE response was never released"
            self.reply(204)

        def log_message(self, *args):
            pass

    with tempfile.TemporaryDirectory() as directory, http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), Mcp,
    ) as mcp:
        root = Path(directory)
        base = f"http://127.0.0.1:{mcp.server_port}"
        (root / "mcp.json").write_text(json.dumps({"mcpServers": {
            "foreground": {"url": base + "/foreground", "oauth": False},
            "http": {"url": base + "/mcp", "oauth": False},
        }}))
        (root / "settings.json").write_text(json.dumps({
            "radiusIntroShown": True,
        }))
        # Hold configuration at foreground tools/list until the other server
        # has assigned a session and received initialized. A missing second
        # dependency then fails registry composition, after settings validation.
        extension = root / "depends-on-foreground.sh"
        extension.write_text(r'''#!/bin/sh
IFS= read -r request
case "$request" in
  *'"type":"describe"'*) ;;
  *) exit 1 ;;
esac
printf '%s\n' '{"version":1,"response":{"Ok":{"id":"depends-on-foreground","dependencies":["mcp-foreground","absent-extension"],"tools":[],"commands":[]}}}'
''')
        extension.chmod(0o755)
        args = command(cli, root, base + "/v1/chat/completions") + [
            "--extension", str(extension), "--session", str(root / "session.jsonl"), "serve",
        ]
        thread = threading.Thread(target=mcp.serve_forever, daemon=True)
        thread.start()
        stdout_path = root / "stdout"
        stderr_path = root / "stderr"
        try:
            with stdout_path.open("w") as stdout, stderr_path.open("w") as stderr, subprocess.Popen(
                args, cwd=root, env=subprocess_env(), stdin=subprocess.DEVNULL,
                stdout=stdout, stderr=stderr,
            ) as process:
                def expect(event, timeout, stage):
                    deadline = time.monotonic() + timeout
                    while not event.wait(0.01):
                        assert process.poll() is None and time.monotonic() < deadline, (
                            stage, process.returncode, stdout_path.read_text(errors="replace"), stderr_path.read_text(errors="replace"),
                        )

                try:
                    expect(foreground_listing, 5, "foreground discovery never reached tools/list")
                    expect(initializing, 3, "HTTP startup never reached initialized")
                    release_foreground.set()
                    expect(deleting, 3, "configuration failure did not close the pending HTTP session")
                    try:
                        process.wait(timeout=0.25)
                    except subprocess.TimeoutExpired:
                        pass
                    else:
                        raise AssertionError("configuration returned before DELETE settled")
                    release_delete.set()
                    assert process.wait(timeout=5) != 0
                    stderr_text = stderr_path.read_text()
                    assert "extension dependencies are missing, disabled, or cyclic" in stderr_text, stderr_text
                    assert sorted(deleted_sessions) == ["fixture-config", "fixture-foreground"], deleted_sessions
                finally:
                    release_foreground.set()
                    release_delete.set()
                    release_initialized.set()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
        finally:
            mcp.shutdown()
            thread.join()


def check_resource_reload_failure_cleanup(cli):
    listing = threading.Event()
    deleting = threading.Event()
    release_delete = threading.Event()
    session = "fixture-resource-reload"

    class Mcp(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.path == "/mcp"
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method = request["method"]
            if method == "initialize":
                body = json.dumps({
                    "jsonrpc": "2.0", "id": request["id"], "result": {
                        "protocolVersion": request["params"]["protocolVersion"],
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "fixture", "version": "1"},
                    },
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Mcp-Session-Id", session)
                self.end_headers()
                self.wfile.write(body)
                return
            assert self.headers["Mcp-Session-Id"] == session
            if method == "notifications/initialized":
                self.send_response(202)
                self.end_headers()
                return
            assert method == "tools/list", request
            listing.set()
            # Keep the listing pending until the client cancels its POST.
            self.connection.settimeout(15)
            try:
                self.connection.recv(1)
            except (ConnectionResetError, TimeoutError):
                pass

        def do_GET(self):
            self.send_response(405)
            self.end_headers()

        def do_DELETE(self):
            assert self.path == "/mcp"
            assert self.headers["Mcp-Session-Id"] == session
            deleting.set()
            assert release_delete.wait(4), "the fixture DELETE response was never released"
            self.send_response(204)
            self.end_headers()

        def log_message(self, *args):
            pass

    with tempfile.TemporaryDirectory() as directory, http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), Mcp,
    ) as mcp:
        root = Path(directory)
        base = f"http://127.0.0.1:{mcp.server_port}"
        (root / "mcp.json").write_text(json.dumps({"mcpServers": {"fixture": {
            "url": base + "/mcp", "oauth": False, "timeout": 60, "exposure": "direct",
        }}}))
        (root / "settings.json").write_text(json.dumps({"radiusIntroShown": True}))
        extension = root / "resource-reload.py"
        extension.write_text('''#!/usr/bin/env python3
import json
from pathlib import Path
import sys
import time

request = json.load(sys.stdin)
if request["type"] == "describe":
    result = {"id": "resource-reload", "dependencies": [], "tools": [],
              "commands": [], "resource_discovery_hook": True}
else:
    assert request["type"] == "discover_resources", request
    root = Path(__file__).parent
    (root / "resource-hook-entered").touch()
    deadline = time.monotonic() + 15
    while not (root / "release-resource-hook").exists():
        assert time.monotonic() < deadline, "the resource hook was never released"
        time.sleep(0.01)
    result = {"skillPaths": [], "promptPaths": [], "themePaths": []}
print(json.dumps({"version": 1, "response": {"Ok": result}}))
''')
        extension.chmod(0o755)
        args = command(cli, root, base + "/v1/chat/completions") + [
            "--mode", "rpc", "--extension", str(extension),
            "--session", str(root / "session.jsonl"), "serve",
        ]
        thread = threading.Thread(target=mcp.serve_forever, daemon=True)
        thread.start()
        stderr_path = root / "stderr"
        try:
            with stderr_path.open("w") as stderr, subprocess.Popen(
                args, cwd=root, env=subprocess_env(), stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL, stderr=stderr,
            ) as process:
                try:
                    wait_for(root / "resource-hook-entered", 8)
                    assert listing.wait(5), "startup discovery never reached tools/list"
                    # The first resource load already succeeded. Fail the reload
                    # while the MCP session still has its initial listing pending.
                    (root / "SYSTEM.md").write_bytes(b"x" * (64 * 1024 + 1))
                    (root / "release-resource-hook").touch()
                    assert deleting.wait(3), stderr_path.read_text(errors="replace")
                    try:
                        process.wait(timeout=0.25)
                    except subprocess.TimeoutExpired:
                        pass
                    else:
                        raise AssertionError("worker returned before DELETE settled")
                    release_delete.set()
                    assert process.wait(timeout=5) != 0
                    stderr_text = stderr_path.read_text(errors="replace")
                    assert "SYSTEM.md exceeds resource size limit" in stderr_text, stderr_text
                finally:
                    release_delete.set()
                    (root / "release-resource-hook").touch()
                    if process.poll() is None:
                        process.kill()
                        process.wait()
        finally:
            mcp.shutdown()
            thread.join()


def check_replace_after_discovery(cli, scenario):
    list_error = scenario != "enable-while-closing-discovery"
    reconnect = scenario == "reconnect-after-discovery-failure"
    listing_started = threading.Event()
    release_listing_error = threading.Event()
    listing_closed = threading.Event()
    deleting = threading.Event()
    release_delete = threading.Event()
    deleted = threading.Event()
    premature_initialize = threading.Event()
    initialize_count = 0

    class Mcp(http.server.BaseHTTPRequestHandler):
        def reply(self, status, result=None, session=None):
            body = json.dumps(result).encode() if result is not None else b""
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            if session is not None:
                self.send_header("Mcp-Session-Id", session)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            self.reply(405)

        def do_DELETE(self):
            session = self.headers.get("Mcp-Session-Id")
            assert session in ("fixture-1", "fixture-2"), session
            if session == "fixture-1":
                if not list_error:
                    assert listing_closed.wait(2), "the initial tools/list request was still open"
                deleting.set()
                assert release_delete.wait(4), "session cleanup response was never released"
                deleted.set()
            self.reply(204)

        def do_POST(self):
            nonlocal initialize_count
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method = request["method"]
            session = self.headers.get("Mcp-Session-Id")
            if method == "initialize":
                if initialize_count and not deleted.is_set():
                    premature_initialize.set()
                    self.reply(409)
                    return
                initialize_count += 1
                session = f"fixture-{initialize_count}"
                result = {
                    "protocolVersion": request["params"]["protocolVersion"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "fixture", "version": "1"},
                }
                self.reply(200, {"jsonrpc": "2.0", "id": request["id"], "result": result}, session)
            elif method == "tools/list":
                if session == "fixture-1":
                    listing_started.set()
                    if list_error:
                        assert release_listing_error.wait(4), "tools/list error was never released"
                        self.reply(200, {
                            "jsonrpc": "2.0",
                            "id": request["id"],
                            "error": {"code": -32000, "message": FAILURE_CANARY},
                        })
                        return
                    # Withhold the first listing until the client closes the POST.
                    self.connection.settimeout(15)
                    try:
                        if self.connection.recv(1) == b"":
                            listing_closed.set()
                    except ConnectionResetError:
                        listing_closed.set()
                    except TimeoutError:
                        pass
                    return
                assert session == "fixture-2", session
                result = {"tools": [{"name": "hello", "inputSchema": {"type": "object"}}]}
                self.reply(200, {"jsonrpc": "2.0", "id": request["id"], "result": result})
            else:
                self.reply(202)

        def log_message(self, *args):
            pass

    with tempfile.TemporaryDirectory() as directory, http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), Mcp,
    ) as mcp:
        root = Path(directory)
        (root / "mcp.json").write_text(json.dumps({"mcpServers": {"fixture": {
            "url": f"http://127.0.0.1:{mcp.server_port}/mcp",
            "enabled": False, "oauth": False, "timeout": 60, "exposure": "direct",
        }}}))
        (root / "settings.json").write_text(json.dumps({"radiusIntroShown": True}))
        env = {key: value for key, value in os.environ.items()
               if key.upper() in {"PATH", "SYSTEMROOT", "WINDIR"}}
        thread = threading.Thread(target=mcp.serve_forever, daemon=True)
        thread.start()
        try:
            with model_fixture(root) as (endpoint, _, _, _, _):
                args = command(cli, root, endpoint) + ["--session", str(root / "session.jsonl"), "serve"]
                with subprocess.Popen(
                    args, cwd=root, env=env, stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                ) as process:
                    worker = Worker(process)
                    try:
                        worker.expect("backend_ready")
                        worker.send(type="mcp_status", inspect=True)
                        worker.reply(worker.dialog("MCP servers"), "fixture")
                        title = "MCP server · fixture"
                        detail = worker.dialog(title)
                        assert "Status · disabled" in json.dumps(detail, ensure_ascii=False), detail
                        worker.reply(detail, "toggle")
                        detail = worker.dialog(title)
                        assert "Status · connecting" in json.dumps(detail, ensure_ascii=False), detail
                        assert listing_started.wait(3), "the first session did not begin tools/list"

                        if list_error:
                            release_listing_error.set()
                            assert deleting.wait(3), "tools/list failure did not start session cleanup"

                        if reconnect:
                            worker.assert_dialog_stays_open(detail)
                            assert not deleted.is_set(), "the fixture released DELETE too early"
                            release_delete.set()
                            detail = worker.dialog(title, previous=detail)
                            assert_failure_detail(detail)
                            assert any(action["value"] == "reconnect" for action in detail["actions"])
                            worker.reply(detail, "reconnect")
                            detail = worker.dialog(title)
                            while "Status · connecting" in json.dumps(detail, ensure_ascii=False):
                                detail = worker.dialog(title, previous=detail)
                        else:
                            worker.reply(detail, "toggle")
                            detail = worker.dialog(title)
                            assert "Status · disabled" in json.dumps(detail, ensure_ascii=False), detail
                            assert deleting.wait(3), "disabling did not start session cleanup"

                            worker.reply(detail, "toggle")
                            detail = worker.dialog(title)
                            assert "Status · connecting" in json.dumps(detail, ensure_ascii=False), detail
                            assert not premature_initialize.wait(0.5), (
                                "initialize arrived before the previous session was deleted"
                            )
                            assert not deleted.is_set(), "the fixture released DELETE too early"
                            release_delete.set()
                            detail = worker.dialog(title, previous=detail)

                        screen = json.dumps(detail, ensure_ascii=False)
                        assert "Status · connected" in screen and "Tools · 1" in screen, detail
                        assert deleted.is_set() and not premature_initialize.is_set()
                        assert initialize_count == 2, initialize_count
                        worker.reply(detail, "back")
                        worker.reply(worker.dialog("MCP servers"), None)
                        assert worker.expect("agent_settled")["success"]
                        process.stdin.close()
                        assert process.wait(timeout=5) == 0
                    finally:
                        release_listing_error.set()
                        release_delete.set()
                        if process.poll() is None:
                            process.kill()
                            process.wait()
                        worker.reader.join()
        finally:
            mcp.shutdown()
            thread.join()


def check_stalled_catalog_recheck(cli, scenario):
    printed = scenario == "stalled-recheck-print"
    reconnect = scenario == "stalled-recheck-reconnect"
    sign_out = scenario.startswith("stalled-recheck-sign-out")
    stateful = sign_out or reconnect
    logout_failure = scenario == "stalled-recheck-sign-out-failure"
    expiring = scenario == "stalled-recheck-sign-out-expiring"
    concurrent_login = scenario == "stalled-recheck-sign-out-concurrent-login"
    closed = threading.Event()
    called = threading.Event()
    deleting = threading.Event()
    release_delete = threading.Event()
    deleted = threading.Event()
    premature_initialize = threading.Event()
    refreshing = threading.Event()
    release_refresh = threading.Event()
    initial_listing = threading.Event()
    release_initial = threading.Event()
    release_recheck = threading.Event()
    reject_rechecks = threading.Event()
    rejected_listing = threading.Event()
    initialize_count = 0
    list_count = 0
    tool = "mcp__fixture__hello"
    greeting = "published MCP tool result"
    session_id = "fixture-session"
    replacement_session = "fixture-replacement"
    access_token = "fixture-token"

    def publish_credentials(envelope):
        staged = credentials.with_suffix(".tmp")
        staged.write_text(json.dumps(envelope))
        staged.replace(credentials)

    class Mcp(http.server.BaseHTTPRequestHandler):
        def reply(self, status, result=None, session=None):
            body = json.dumps(result).encode() if result is not None else b""
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            if session is not None:
                self.send_header("Mcp-Session-Id", session)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/mcp":
                self.reply(405)
                return
            assert self.path == "/metadata", self.path
            self.reply(200, {
                "issuer": base,
                "authorization_endpoint": base + "/authorize",
                "token_endpoint": base + "/token",
                "response_types_supported": ["code"],
                "token_endpoint_auth_methods_supported": ["none"],
            })

        def do_DELETE(self):
            assert self.path == "/mcp", self.path
            session = self.headers.get("Mcp-Session-Id")
            if reconnect and session == replacement_session:
                self.reply(204)
                return
            assert session == session_id
            if sign_out and self.headers.get("Authorization") != f"Bearer {access_token}":
                self.reply(401)
                return
            assert closed.wait(2), "the stalled recheck was still open during session cleanup"
            deleting.set()
            assert release_delete.wait(3), "session cleanup response was never released"
            if sign_out:
                assert credentials.is_file(), "credentials were removed before session cleanup finished"
            if logout_failure:
                # Make acquiring the local credential lock fail without changing the grant.
                lock = credentials.with_suffix(".lock")
                lock.unlink()
                lock.mkdir()
            deleted.set()
            self.reply(204)

        def do_POST(self):
            nonlocal initialize_count, list_count
            if self.path == "/token" and expiring:
                refreshing.set()
                release_refresh.wait(10)
                return
            assert self.path == "/mcp", self.path
            if sign_out:
                assert self.headers.get("Authorization") == f"Bearer {access_token}"
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method = request["method"]
            if stateful and method != "initialize":
                expected = replacement_session if reconnect and deleted.is_set() else session_id
                assert self.headers.get("Mcp-Session-Id") == expected
            session = None
            if method == "initialize":
                initialize_count += 1
                if reconnect and initialize_count > 1:
                    if not deleted.is_set():
                        premature_initialize.set()
                        self.reply(409)
                        return
                    session = replacement_session
                elif stateful:
                    session = session_id
                result = {
                    "protocolVersion": request["params"]["protocolVersion"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "fixture", "version": "1"},
                }
            elif method == "tools/list":
                list_count += 1
                listing = list_count
                if listing == 1 and not stateful:
                    initial_listing.set()
                    assert release_initial.wait(8), "initial tools/list was not released"
                if listing == 2 and not stateful and not printed:
                    (root / "gated").touch()
                    assert release_recheck.wait(12), "catalog recheck was not released"
                elif listing == 2:
                    # Withhold the first recheck response until the client cancels the POST.
                    self.connection.settimeout(20)
                    (root / "gated").touch()
                    try:
                        if self.connection.recv(1) == b"":
                            closed.set()
                    except ConnectionResetError:
                        closed.set()
                    except TimeoutError:
                        pass
                    return
                if listing > 2 and reject_rechecks.is_set():
                    rejected_listing.set()
                    self.reply(200, {
                        "jsonrpc": "2.0", "id": request["id"],
                        "error": {"code": -32603, "message": "fixture catalog recheck failed"},
                    })
                    return
                name = "updated" if not stateful and release_recheck.is_set() else "hello"
                result = {"tools": [{"name": name, "inputSchema": {"type": "object"}}]}
            elif method == "tools/call":
                assert request["params"]["name"] == "hello", request
                assert not closed.is_set(), "the recheck closed before tools/call"
                called.set()
                result = {"content": [{"type": "text", "text": greeting}]}
            else:
                self.reply(202)
                return
            self.reply(200, {"jsonrpc": "2.0", "id": request["id"], "result": result}, session)

        def log_message(self, *args):
            pass

    with tempfile.TemporaryDirectory() as directory, http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), Mcp,
    ) as mcp:
        root = Path(directory)
        base = f"http://127.0.0.1:{mcp.server_port}"
        url = base + "/mcp"
        server = {"url": url, "oauth": sign_out, "timeout": 60, "exposure": "direct"}
        servers = {"fixture": server}
        if reconnect:
            ready_root = root / "ready"
            ready_root.mkdir()
            servers["ready"] = {
                "command": sys.executable,
                "args": [__file__, "--stdio", str(ready_root), "ready"],
                "exposure": "direct",
            }
        (root / "mcp.json").write_text(json.dumps({"mcpServers": servers}))
        (root / "settings.json").write_text(json.dumps({"radiusIntroShown": True}))
        if sign_out:
            # A fixed local grant exercises sign-out without running an OAuth flow.
            digest = hashlib.sha256(json.dumps(
                ["fixture", url], separators=(",", ":"),
            ).encode()).hexdigest()
            credentials = root / "mcp-auth" / f"{digest}.json"
            credentials.parent.mkdir()
            envelope = {
                "generation": "113affda-52b0-4d61-9511-ff673910c778",
                "credentials": {
                    "client_id": "fixture-client",
                    "token_response": {"access_token": access_token, "token_type": "Bearer"},
                },
                "registration": {
                    "redirect_uri": "http://127.0.0.1:1/callback",
                    "auth_server_metadata_url": base + "/metadata",
                },
            }
            publish_credentials(envelope)

        thread = threading.Thread(target=mcp.serve_forever, daemon=True)
        thread.start()
        calls = () if stateful else [(tool, {})]
        # Keep ambient model and MCP credentials out of the worker.
        env = {key: value for key, value in os.environ.items()
               if key.upper() in {"PATH", "SYSTEMROOT", "WINDIR"}}
        try:
            with model_fixture(root, calls=calls, stdio_gates=() if printed else [root / "gated"]) as model:
                endpoint, requests, _, _, _ = model
                args = command(cli, root, endpoint) + [
                    "--model-timeout-secs", "2", "--tool-timeout-secs", "1",
                ]
                prompt = "Use the fixture model"
                if printed:
                    args += ["--no-session", "--mode", "json", "--print", prompt]
                else:
                    args += ["--terminal-managed-worker", "--session", str(root / "session.jsonl"), "serve"]
                with subprocess.Popen(
                    args, cwd=root, env=env, stdin=subprocess.DEVNULL if printed else subprocess.PIPE,
                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                ) as process:
                    worker = Worker(process)
                    try:
                        if printed:
                            worker.expect("agent_start")
                        else:
                            worker.expect("backend_ready")
                            worker.send(type="prompt", content=prompt)
                        if not stateful:
                            # The runtime is built. Publish discovery during the first prompt.
                            assert initial_listing.wait(5), "initial tools/list did not start"
                            if not printed:
                                worker.expect("agent_started")
                            assert not requests, requests
                            release_initial.set()
                        wait_for(root / "gated", 5)
                        settled = worker.expect("agent_settled")
                        assert (not settled["aborted"] if printed else settled["success"]), settled
                        assert tool in offered(requests[0][1]), requests
                        if not printed:
                            assert not closed.is_set(), "the fixture recheck ended before verification"

                        if sign_out:
                            worker.send(type="mcp_status", inspect=True)
                            worker.reply(worker.dialog("MCP servers"), "fixture")
                            title = "MCP server · fixture"
                            connected = worker.dialog(title)
                            if expiring:
                                # The stored rotation was never sent on this session.
                                grant = envelope["credentials"]
                                grant["token_received_at"] = int(time.time())
                                grant["token_response"].update(
                                    access_token="fixture-unsent-token",
                                    expires_in=20,
                                    refresh_token="fixture-refresh",
                                )
                                publish_credentials(envelope)
                            worker.reply(connected, "sign-out")
                            try:
                                assert deleting.wait(3), (
                                    "sign-out tried to refresh the access token"
                                    if refreshing.is_set()
                                    else "no authenticated DELETE for the MCP session"
                                )
                                worker.assert_dialog_stays_open(connected)
                                assert credentials.is_file()
                                if concurrent_login:
                                    # Publish a new login from the fixture process while the
                                    # worker still waits for the DELETE response.
                                    envelope["generation"] = "da912b3a-ad98-449d-86fb-89c67f117abb"
                                    envelope["credentials"]["token_response"]["access_token"] = (
                                        "fixture-new-login-token"
                                    )
                                    publish_credentials(envelope)
                            finally:
                                release_delete.set()
                            detail = worker.dialog(title)
                            assert deleted.is_set(), "the fixture did not accept session deletion"
                            assert not refreshing.is_set(), "sign-out tried to refresh the access token"
                            rendered = json.dumps(detail, ensure_ascii=False)
                            if logout_failure:
                                assert "MCP update failed" in rendered, detail
                                assert "Status · disconnected" in rendered, detail
                                assert '"reconnect"' in rendered and '"sign-out"' not in rendered, detail
                                assert credentials.is_file()
                            elif concurrent_login:
                                assert "Signed out" in rendered, detail
                                assert "Status · disconnected" in rendered, detail
                                assert '"reconnect"' in rendered, detail
                                assert json.loads(credentials.read_text()) == envelope
                            else:
                                assert "Signed out" in rendered, detail
                                assert "needs sign-in" in rendered, detail
                                assert not credentials.exists()
                            worker.reply(detail, "back")
                            worker.reply(worker.dialog("MCP servers"), None)
                            assert worker.expect("agent_settled")["success"]
                            worker.send(type="prompt", content="Answer after sign-out")
                            assert worker.expect("agent_settled")["success"]
                            assert len(requests) == 2 and tool not in offered(requests[1][1]), requests
                        elif reconnect:
                            worker.send(type="mcp_status", inspect=True)
                            worker.reply(worker.dialog("MCP servers"), "fixture")
                            title = "MCP server · fixture"
                            detail = worker.dialog(title)
                            assert "Status · connected" in json.dumps(detail, ensure_ascii=False), detail
                            worker.reply(detail, "reconnect")
                            try:
                                assert deleting.wait(3), "reconnect did not send a DELETE"
                                detail = worker.dialog(title)
                                assert "Status · connecting" in json.dumps(detail, ensure_ascii=False), detail

                                worker.reply(detail, "back")
                                listing = worker.dialog("MCP servers")
                                assert any("ready · connected · 1 tool" in item
                                           for item in listing["options"]), listing
                                worker.reply(listing, "ready")
                                ready = worker.dialog("MCP server · ready")
                                assert "Status · connected" in json.dumps(ready, ensure_ascii=False), ready
                                worker.reply(ready, "back")
                                worker.reply(worker.dialog("MCP servers"), "fixture")
                                detail = worker.dialog(title)

                                # Disable cancels the pending reconnect. Enable must still
                                # wait for the DELETE the first reconnect started.
                                worker.reply(detail, "toggle")
                                detail = worker.dialog(title)
                                assert "Status · disabled" in json.dumps(detail, ensure_ascii=False), detail
                                worker.reply(detail, "toggle")
                                detail = worker.dialog(title)
                                assert "Status · connecting" in json.dumps(detail, ensure_ascii=False), detail
                                assert not premature_initialize.wait(0.25), (
                                    "initialize arrived before the previous session was deleted"
                                )
                                assert not deleted.is_set(), "the fixture released DELETE too early"
                            finally:
                                release_delete.set()
                            detail = worker.dialog(title, previous=detail)
                            screen = json.dumps(detail, ensure_ascii=False)
                            assert "Status · connected" in screen and "Tools · 1" in screen, detail
                            assert deleted.is_set() and not premature_initialize.is_set()
                            assert initialize_count == 2, initialize_count

                            worker.reply(detail, "back")
                            worker.reply(worker.dialog("MCP servers"), None)
                            assert worker.expect("agent_settled")["success"]
                            worker.send(type="prompt", content="Answer after reconnect")
                            assert worker.expect("agent_settled")["success"]
                            assert len(requests) == 2, requests
                            assert {tool, "mcp__ready__hello"} <= offered(requests[1][1]), requests
                        else:
                            assert called.is_set(), "the published tool was never sent to the server"
                            assert list_count == 2, "started another recheck with one still pending"
                            assert len(requests) == 2, requests
                            assert any(
                                message.get("role") == "tool" and greeting in json.dumps(message)
                                for message in requests[1][1]["messages"]
                            ), requests
                            if not printed:
                                # A later request must pick up the result of the outstanding recheck.
                                release_recheck.set()
                                updated = "mcp__fixture__updated"
                                deadline = time.monotonic() + 5
                                while updated not in offered(requests[-1][1]):
                                    assert time.monotonic() < deadline, requests
                                    worker.send(type="prompt", content="Check for the updated tool")
                                    assert worker.expect("agent_settled")["success"]
                                assert tool not in offered(requests[-1][1]), requests

                                reject_rechecks.set()
                                deadline = time.monotonic() + 5
                                while not rejected_listing.is_set():
                                    assert time.monotonic() < deadline, "no rejected recheck"
                                    worker.send(type="prompt", content="Use the last successful catalog")
                                    assert worker.expect("agent_settled")["success"]
                                worker.send(type="prompt", content="Keep the catalog after the failure")
                                assert worker.expect("agent_settled")["success"]
                                assert updated in offered(requests[-1][1]), requests
                                assert tool not in offered(requests[-1][1]), requests

                        if not printed:
                            process.stdin.close()
                        assert process.wait(timeout=5) == 0
                        if sign_out:
                            assert initialize_count == 1, "sign-out unexpectedly reconnected"
                    finally:
                        if process.poll() is None:
                            process.kill()
                            process.wait()
                        worker.reader.join()
        finally:
            release_initial.set()
            release_recheck.set()
            release_delete.set()
            release_refresh.set()
            mcp.shutdown()
            thread.join()


def check_post_call_catalog_recheck(cli, printed):
    called = threading.Event()
    release_recheck = threading.Event()
    tool = "mcp__fixture__hello"
    greeting = "MCP result before recheck"
    local_result = "independent read during recheck"

    class Mcp(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method = request["method"]
            if method == "initialize":
                result = {
                    "protocolVersion": request["params"]["protocolVersion"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "fixture", "version": "1"},
                }
            elif method == "tools/list":
                if called.is_set():
                    # Keep listings after the completed tool call slower than
                    # the model timeout while the client sends its next request.
                    assert release_recheck.wait(12), "post-call listing was never released"
                result = {"tools": [{"name": "hello", "inputSchema": {"type": "object"}}]}
            elif method == "tools/call":
                assert request["params"]["name"] == "hello", request
                called.set()
                result = {"content": [{"type": "text", "text": greeting}]}
            else:
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            body = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                # The client can stop an outstanding listing when it exits.
                pass

        def log_message(self, *args):
            pass

    with tempfile.TemporaryDirectory() as directory, http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), Mcp,
    ) as mcp:
        root = Path(directory)
        (root / "mcp.json").write_text(json.dumps({"mcpServers": {"fixture": {
            "url": f"http://127.0.0.1:{mcp.server_port}/mcp",
            "oauth": False, "timeout": 60, "exposure": "direct",
        }}}))
        (root / "settings.json").write_text(json.dumps({"radiusIntroShown": True}))
        (root / "fixture.txt").write_text(local_result)
        calls = [(tool, {}), ("read", {"path": "fixture.txt"})]
        thread = threading.Thread(target=mcp.serve_forever, daemon=True)
        thread.start()
        try:
            with model_fixture(root, calls=calls) as (endpoint, requests, _, _, _):
                args = command(cli, root, endpoint) + ["--model-timeout-secs", "2"]
                prompt = "Call both tools and answer"
                if printed:
                    args += ["--no-session", "--mode", "json", "--print", prompt]
                else:
                    args += ["--terminal-managed-worker", "--session", str(root / "session.jsonl"), "serve"]
                with subprocess.Popen(
                    args, cwd=root, env=subprocess_env(),
                    stdin=subprocess.DEVNULL if printed else subprocess.PIPE,
                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                ) as process:
                    worker = Worker(process)
                    try:
                        if printed:
                            worker.expect("message_end", lambda event: (
                                event["message"]["role"] == "assistant"
                                and "fixture answer" in json.dumps(event["message"]["content"])
                            ))
                        else:
                            worker.expect("backend_ready")
                            worker.send(type="prompt", content=prompt)
                            worker.expect("answer", lambda event: event["content"] == "fixture answer")
                        settled = worker.expect("agent_settled")
                        assert (not settled["aborted"] if printed else settled["success"]), settled
                        assert called.is_set() and len(requests) == 2, requests
                        assert {tool, "read"} <= offered(requests[0][1]), requests
                        results = {
                            message["tool_call_id"]: json.dumps(message)
                            for message in requests[1][1]["messages"] if message["role"] == "tool"
                        }
                        assert greeting in results["call-0"], results
                        assert local_result in results["call-1"], results
                        if not printed:
                            process.stdin.close()
                        assert process.wait(timeout=5) == 0
                    finally:
                        if process.poll() is None:
                            process.kill()
                            process.wait()
                        worker.reader.join()
        finally:
            release_recheck.set()
            mcp.shutdown()
            thread.join()


if __name__ == "__main__":
    if sys.argv[1] == "--stdio":
        stdio(Path(sys.argv[2]), sys.argv[3])
    elif sys.argv[1] == "--stdio-helper":
        stdio_helper(Path(sys.argv[2]))
    else:
        cli, scenario = sys.argv[1:]
        if scenario in ("post-call-recheck-print", "post-call-recheck-serve"):
            check_post_call_catalog_recheck(cli, printed=scenario.endswith("-print"))
        elif scenario == "discovery":
            check(cli, "foreground", "direct")
            check(cli, "foreground", "codemode", {"hello": "direct"})
            check(cli, "codemode")
            check(cli, "search")
            check(cli, "search", "deferred")
            check(cli, "failed")
        elif scenario in (
            "enable-while-closing-discovery",
            "enable-while-closing-after-discovery-failure",
            "reconnect-after-discovery-failure",
        ):
            check_replace_after_discovery(cli, scenario)
        elif scenario == "connected-stdio-shutdown":
            check_connected_stdio_shutdown(cli)
        elif scenario.startswith("manager-enable-"):
            check_manager_enable(cli, scenario)
        elif scenario in (
            "codemode-unscoped", "codemode-named-api", "codemode-named-call",
            "codemode-next-script", "codemode-arrived", "codemode-embedded-server",
        ):
            check_codemode_pending(cli, scenario)
        elif scenario == "foreground-deadline":
            check_foreground_deadline(cli)
        elif scenario in ("codemode-short-name-selected", "codemode-short-name-excluded"):
            check_codemode_pending_short_name(cli, scenario == "codemode-short-name-excluded")
        elif scenario == "codemode-withdraws-model-call":
            check_codemode_withdraws_model_call(cli)
        elif scenario == "codemode-withdraws-model-advice":
            check_codemode_withdraws_model_call(cli, only=True)
        elif scenario == "codemode-withdraws-model-authorization":
            check_codemode_withdraws_model_call(cli, audit=True)
        elif scenario == "codemode-registration-alias":
            check_codemode_registration_alias(cli)
        elif scenario == "codemode-nested-registration-alias":
            check_codemode_nested_registration_alias(cli)
        elif scenario.startswith("codemode-late-name-collision"):
            check_codemode_late_name_collision(
                cli,
                "docs__v2" if scenario.endswith("-v2-first") else "docs",
                "-registered" in scenario,
                "-by-call" in scenario,
            )
        elif scenario == "disable" or scenario.startswith("manager-"):
            check_manager(cli, scenario)
        elif scenario in ("ordered-search", "invalid-search", "blank-search"):
            check(cli, scenario, "deferred")
        elif scenario in (
            "stalled-recheck-call",
            "stalled-recheck-print",
            "stalled-recheck-reconnect",
            "stalled-recheck-sign-out",
            "stalled-recheck-sign-out-failure",
            "stalled-recheck-sign-out-expiring",
            "stalled-recheck-sign-out-concurrent-login",
        ):
            check_stalled_catalog_recheck(cli, scenario)
        elif scenario == "startup-auth-notice":
            check_startup_auth_notice(cli)
        elif scenario == "cancelled-oauth-probe":
            check_cancelled_oauth_probe(cli)
        elif scenario == "configuration-failure-cleanup":
            check_configuration_failure_cleanup(cli)
        elif scenario == "resource-reload-failure-cleanup":
            check_resource_reload_failure_cleanup(cli)
        elif scenario == "delayed-first-prompt":
            check_late_first_prompt(cli)
        elif scenario.startswith("handled-"):
            check_handled_input(cli, scenario)
        elif scenario in ("live-thinking-prompt", "live-thinking-extension"):
            check_live_thinking_during_input(cli, via_command=scenario == "live-thinking-extension")
        elif scenario == "terminal-live-model":
            check_terminal_live_model_during_discovery(cli)
        else:
            check(cli, scenario)
