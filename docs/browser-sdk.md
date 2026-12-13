# Browser SDK (experimental)

`crates/browser-sdk` exposes the existing Rust `AgentSession` to a web page via
`wasm-bindgen`. The browser SDK sends text and image prompts through a
host-provided gateway on a secure origin or localhost. Sessions use Fetch,
localStorage and Web Locks. The core fixture has been exercised in Chrome and
Safari on localhost.

## Build and use

Install Rust 1.89, its `wasm32-unknown-unknown` target, and
`wasm-bindgen-cli` 0.2.130. Build from the repository root:

```sh
RUSTFLAGS='--cfg getrandom_backend="wasm_js"' cargo +1.89.0 build --locked --manifest-path crates/browser-sdk/Cargo.toml --target wasm32-unknown-unknown
wasm-bindgen --target web --out-dir ./browser-sdk-pkg crates/browser-sdk/target/wasm32-unknown-unknown/debug/pi_rs_browser_sdk.wasm
```

Serve the generated directory from a web server and import its JavaScript module:

```js
import init, { BrowserSession } from './browser-sdk-pkg/pi_rs_browser_sdk.js';
await init();
const session = await BrowserSession.open('chat-1', gatewayUrl, 'model-name', token, 120000);
try {
  const pending = session.prompt('Hello');
  // A UI cancel button may call session.cancel() while pending is active.
  console.log(await pending);
  console.log(JSON.parse(session.messages()));
  // After reopening an interrupted session, await session.resume() to continue it.
} finally {
  // Cancel and await a pending prompt before closing. close waits for lock release.
  await session.close();
  session.free();
}
```

The final argument sets the per-model timeout in milliseconds; zero uses the
native default. Only one prompt may run at a time. `cancel()` aborts the active
run and Fetch request; it does not erase committed session records. `close()`
requires an idle session and releases its origin-scoped Web Lock. Failure to
acquire the lock causes `open` to fail, so cooperating tabs cannot concurrently
mutate the same session. Call `close()` before reopening; `free()` alone cannot
wait for lock release. Page termination also releases the browser lock.

Each journal record is committed by replacing a localStorage value before the
operation returns. A later `open` validates and restores that journal. Call
`resume()` to continue an interrupted run without adding a new user prompt. An
interrupted model request can be sent and charged again. The current gateway
protocol does not supply an idempotency key. Storage errors and corrupt records
fail the operation instead of silently starting a new
session. Browser storage quotas, user deletion, private browsing, and the
browser's persistence policies apply. Other same-origin code can access this
storage; the session may contain sensitive conversation text. The bearer token
is held in memory and is not written to the journal. The application controls
the gateway URL and credentials and must arrange CORS; Fetch omits ambient
cookies and rejects redirects.

## Export the selected branch

Call `session.export_branch_jsonl()` on an idle, open session to get a Pi v3
JSONL string. The result contains the selected branch, including history
before compaction. The caller can use the string to create a download. The
call leaves localStorage unchanged and fails while another operation owns
the session.

## Live session events

Call `session.subscribe(listener)` while the session is idle and before
starting the run. The synchronous callback receives future events, and the returned
function unsubscribes:

```js
const unsubscribe = session.subscribe(event => {
  if (event.type === 'text_delta') appendText(event.delta);
});
try {
  await session.prompt('Hello');
} finally {
  unsubscribe();
}
```

Events report run start, settlement and failure, committed journal entries,
text and reasoning deltas, tool-call generation and session closure. Delivery
is asynchronous and bounded. A `lagged` event reports the number of skipped
updates. After a run settles, `messages()` provides the committed transcript.
Listeners receive no replay, and their exceptions do not interrupt the run.
Unsubscribe when a host view is removed or close the session to end delivery.

## Host-supplied provider connections

Use `open_with_fetch` to give one session a provider adapter that implements its
gateway protocol. The adapter receives a Fetch `Request` and returns a
`Response` or a promise for one. It can translate to a provider API, forward to
a gateway, or run a browser-local model.

```js
const fetchForModel = async request => {
  const input = await request.json();
  const result = await callProvider(input, request.signal); // Host adapter
  return Response.json(result); // { text, calls? }
};
const session = await BrowserSession.open_with_fetch(
  'chat-1', new URL('/model-gateway', location.href).href,
  'model-name', '', 120000, fetchForModel,
);
```

The SDK supplies the normal POST body, optional bearer header, and abort signal
to the adapter. Pass that signal through to any underlying request or model run.
The callback is retained in memory for the session. The SDK's body and response
limits still apply at the callback boundary. The adapter controls its own
provider calls and must arrange CORS, enforce any provider-specific limits,
and keep service credentials at the backend for production use. Browser
sign-in flows and native provider clients require a backend or host integration.
`open_demo_with_fetch` provides the same adapter hook with the demonstration
tool enabled. See the [browser preview adapters](../examples/browser-preview/tachyon-gateway.mjs)
for working examples of OpenAI Responses, Tachyon Model Gateway, Ollama, and a
browser-local model.

## Image prompts

Pass a JavaScript array of image objects to `prompt_with_images(text, images)`.
Each object has a `mimeType` of `image/png`, `image/jpeg`, `image/gif`, or
`image/webp`, and `data` containing standard base64 without a data URL
prefix. You can pass an empty text string to send images alone.

```js
await session.prompt_with_images('What is in this image?', [
  { mimeType: 'image/png', data: pngBase64 },
]);
```

The SDK validates attachments and stores them with the user message in the
localStorage journal. `messages()` and requests to the gateway represent
the message as `{ role: 'user_with_images', content: text, images }`.
The gateway must map it to an image-capable provider request. Image data
counts toward browser storage quotas and the 8 MiB Fetch request limit,
including when the history is sent again. Use a gateway that can apply any
model-specific image resizing. The [browser preview](../examples/browser-preview/README.md)
offers image attachments for its OpenAI Responses connection.

## Session tree

`JSON.parse(session.tree())` returns `{ headId, entries }` for an idle session.
The entries include inactive branches in journal order. Each entry has a string
`id`, a string or null `parentId`, a timestamp or null, and a pi-rs journal
`event`. The creation record is the root, and the current head may be a
bookkeeping entry. Checkout records are absent from the tree.

Pass an entry ID to `await session.navigate_tree(id)` to select a branch in the
same session. Selecting an earlier user message moves to its parent and returns
the original text for editing. Selecting the current head leaves the branch in
place. Selecting another entry makes it the head and returns `undefined`.
`messages()` then reads the selected branch. A later prompt can create a sibling
branch while the old branch remains available in the tree. The selected head
and all branches persist when the session reopens.

Navigate while the session is idle. A call rejects if the session is busy or
closed, or if the journal cannot navigate to the chosen entry.

`await session.set_label(id, 'checkpoint')` bookmarks a tree entry, including an
entry on an inactive branch. A labeled entry includes `label` and, when known,
`labelTimestamp` in `tree()`. Pass an empty string or omit the second argument
to clear the label. Labels are session-wide and survive reopening. Setting a
label leaves the active conversation on the same branch.

Use `await session.navigate_tree_with_summary(id, instructions?, replaceInstructions?)`
to ask the current model to summarize the branch being left before switching.
The result has `editorText` when an earlier user message was selected and
`summaryEntryId` when a summary was created. Look up that entry in `tree()` to
read the summary or label it. Instructions supplement the default prompt unless
the third argument is `true`. Ordinary `navigate_tree(id)` performs no summary.
Summarization sends the abandoned conversation to the session's gateway and
may incur provider charges. Call `cancel()` to abort the request. Failure or
cancellation leaves the conversation on its original branch, and model-attempt
records may remain in the journal. Gateways must report incomplete upstream
responses as errors.

`await session.fork(id, newKey)` creates a separate session from the path
before a selected user entry and returns its text for editing. Pass `'at'` as
the third argument to include the selected entry and receive `undefined`. The
source session stays open with its active branch. The new key must be unused.
After the call resolves, open it with `BrowserSession.open(newKey, ...)` and
provide its gateway and credentials. Use `open_demo` when the fork needs the
demo tool.

A fork commits the complete selected path in one storage write while holding
the destination Web Lock. It has a new session identity, with record IDs
scoped to the fork.
Invalid selections, occupied keys and quota errors reject. The browser store
rejects snapshots that require auxiliary record metadata.

## Host tool results

A trusted browser application can register JavaScript callbacks when it opens a
session. Pass the same tool declarations when reopening a session and provide a
scoped Fetch adapter as the final argument if needed.

```js
const session = await BrowserSession.open_with_tools(
  'chat-1', gatewayUrl, 'model-name', '', 120000, [{
    name: 'sample_image',
    description: 'Return a fixed image from the host',
    parameters: JSON.stringify({ type: 'object', additionalProperties: false }),
    execute: (_args, _signal, _operationId) => ({
      content: [{ type: 'image', mimeType: 'image/png', data: pngBase64 }],
    }),
  }], fetchForModel,
);
```

Supply each argument schema as a JSON string in `parameters`. The model sees the
parsed schemas. The SDK validates arguments against those schemas and invokes a
callback only for a completed tool call. A callback
receives the validated JSON arguments, an `AbortSignal`, and the journal's
stable operation ID. On cancellation or timeout the SDK aborts the signal and
discards a late result. Callbacks should stop promptly on abort.

An interruption, exception, rejected promise, or unusable result after
dispatch leaves the outcome uncertain. The SDK records a generic diagnostic
for callback errors. Once the
application confirms what happened, call
`session.reconcile_tool(operationId, succeeded, evidence)` while the session
is idle and then call `resume()`. Use the operation ID passed to the callback
or recorded in `tree()`. Reconciliation requires a currently registered host
tool on the selected branch and nonblank evidence of at most 16 KiB. The
evidence is stored in the journal and becomes the tool result sent to the model.
Subscribers receive the committed `tool_reconciled` entry through
`entry_appended`.

Each callback may return or resolve to `{ content, isError? }`. Set
`isError: true` to report a known failure. Supported content
blocks are `{ type: 'text', text }` and `{ type: 'image', mimeType, data }`.
Images use the same MIME types and base64 encoding as image prompts. The SDK
accepts up to 32 tools, 64 KiB of combined declaration text, and 1 MiB per
serialized tool result. The result is committed in the session journal and
exposed in the `entry_appended` event. The model request carries a
`role: 'tool'` message with `is_structured: true` and a JSON string in
`content` that contains `data.content`. The gateway translates those blocks
for the provider. For image results it needs a model and API that accept
tool images.

## Gateway protocol and current limits

The configured URL receives a JSON POST containing the serialized pi-rs
`ModelRequest`: `model`, `messages`, `tools`, and `max_output_tokens`. When a
nonempty token is provided the request includes `Authorization: Bearer …`.
The gateway returns a successful JSON response `{ "text": "..." }`. It may also return `calls`, an array of `{ "id", "name", "arguments" }` objects, where `arguments` is a JSON string. The agent executes calls against the tools registered for the session. The
gateway translates to a provider's API. Errors omit response bodies and
request URLs. With a single JSON response, text is available once the whole
response arrives.

For live delivery the gateway can instead set
`Content-Type: application/x-ndjson` and emit one JSON object per line:

```json
{"type":"reasoning","delta":"Thinking through the steps"}
{"type":"text","delta":"Hello"}
{"type":"text","delta":" there"}
{"type":"complete"}
```

A stream can also emit `tool_call_delta` objects with a zero-based `index`
and optional `id`, `name`, and `arguments` fragments. The terminal
`complete` object may include `calls` in the same format as the JSON
response and `usage` with `input_tokens` and `output_tokens`. The SDK
delivers deltas as it reads them and accepts completed tool calls only after
verifying the newline-terminated completion frame and the end of the stream.

Normal sessions have no built-in tools. `BrowserSession.open_demo` registers
the side-effect-free `add_numbers` demo tool. The browser SDK supports
host-supplied tool callbacks and delegates provider connections to the
host or gateway. Native extension loading, filesystem tools, and process
access require a native host. The browser
Fetch adapter enforces an 8 MiB request body and a 16 MiB response limit.
Integration tests use a local mock gateway and isolated session adapters. They cover page reload and resuming
an interrupted run with `resume()`. Chrome tests also cover image prompts, live events and branch navigation. The build flags select browser randomness for the
single-threaded `wasm32-unknown-unknown` target.

## Browser-local model demo

See [the browser preview](../examples/browser-preview/README.md) for a runnable
demo that executes a small model with WebGPU and exercises the demo tool.

## Test in another browser

After generating the bindings, start the SDK integration fixture in manual
mode and open the printed loopback URL in the browser you want to test:

```sh
node crates/browser-sdk/tests/browser-sdk.cjs ./browser-sdk-pkg --manual
```

The page reports its result to the runner, which also checks the mock gateway's
requests. The fixture covers Fetch, cancellation, Web Locks across frames,
and restoration and resumption across a page reload.
