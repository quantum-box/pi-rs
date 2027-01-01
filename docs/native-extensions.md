# Native Rust extensions

The CLI and terminal compose Rust implementations of the public `Extension`
trait. A host can use the same implementations through Cargo dependencies, or
load an explicitly selected Rust executable through the native process protocol.

## Bundled extensions

| Extension | Entry point | Behavior |
| --- | --- | --- |
| Plan mode | `/plan <plan>`, `/plan accept`, `/plan discard` | Restricts planning to declared read-only tools and persists the accepted plan |
| Branch review | `/review <task>` | Runs a read-only child session and records its result in the parent |
| Notes | `/notes <text>` | Stores bounded session notes and includes them in subsequent model context |
| TODO list | `/todo <JSON array>`, `update_todos` tool | Maintains a checklist with `pending`, `in_progress`, and `completed` states |
| Project instructions | `--project . --skill <name>` | Loads the project's AGENTS.md hierarchy and selected skills |
| Workbench context | `--instruction <text>` | Adds a host instruction and preserves versioned tool/compaction counters |

Ports of upstream Pi's example extensions live in the
[extension pack](../crates/extension-pack/README.md). They are off until
selected by name, for example `--extension permission-gate`.

Notes and TODOs are enabled by the terminal. In one-shot CLI mode, add
`--extension notes` or `--extension todo`. `/notes` and `/todo` without an argument
show their saved state. `/extensions` lists the bundled terminal extensions.
`--disable-extension <id>` removes an optional extension from composition.
The TODO extension's ID is `todo-list`, while its CLI selector is `todo`.
Command discovery distinguishes built-in, inline, and file-backed owners;
see [extension command provenance](extension-command-provenance.md).

All state changes use the existing journal. Reopening a session restores its
state, and checking out an earlier record restores the state at that branch.
A failed TODO update preserves the prior list. A successful update and its
extension state are committed with the same tool-result record.

Extension commands can persist branch-local custom entries without sending
them to the model. Opt in with `supports_command_entries` and return an
`ExtensionCommandOutput` from `command_output`; its optional `state` updates
the extension state and its `entries` contain typed JSON data. Entries appear
as Pi-style `custom` entries in RPC and follow the active branch across checkout
and restart. An SDK host can also call `AgentSession::append_custom_entry`.
[`bookmark_entry.rs`](../crates/extensions/examples/bookmark_entry.rs) shows an
executable extension. Session-owned resource discovery callbacks can also call
`ToolHost::append_entry` immediately and read active-branch entries through the
host. Terminal and RPC workers also offer both operations during `session_start`.
Executable extensions opt in with `lifecycle_host_calls` and can use
`list_custom_entries` and `append_entry` in the same callback. Each write is
committed before acknowledgement. When RPC replaces a session worker,
it streams startup entries before acknowledging the transition. A duplex
callback receives the original reason (including `new` or `fork`), even
without `session_transition_reasons`. The legacy translation to `resume`
applies only to detached v1 callbacks.

During an active turn, the observing `turn_end` callback can call
`ToolHost::append_entry` after the assistant and tool results are saved.
Executable extensions opt in with `lifecycle_host_calls` and receive
`has_custom_entries` for this callback. The entry is saved on the active
branch without adding model context. Each successful write emits one
`SessionEvent::Record` to SDK subscribers before acknowledgement. The write
must be admitted while the callback is live and before its deadline. A later
callback error or cancellation leaves admitted, committed entries intact.
Custom entry data must fit the native journal's JSON nesting limit, which
includes the enclosing record and event. An entry that exceeds the limit is
rejected before it is written.

Other callback and tool paths do not yet all expose these operations. See
the [native parity details](native-parity.md#active-run-native-custom-messages).

Commands can also add messages to the next model context. Implement
`supports_command_effects` and return `ExtensionCommandEffects` from
`command_effects`, containing ordered `Entry` and `Message` actions. A
`CustomMessage` carries a custom type, text or image content, a `display` flag,
and optional details. Content reaches the model regardless of `display`;
details remain extension metadata. The terminal displays messages whose flag is
true. SDK hosts can use `AgentSession::append_custom_message`. Executable
extensions opt into this protocol with `command_effects` in their descriptor;
older extensions continue to use `command_output`. Use a `TriggerMessage`
action to request a model turn after the command's effects have been applied;
multiple trigger actions in one command produce one turn. SDK hosts can call
`AgentSession::extension_command_and_run` for commands that may request a turn;
the synchronous command API rejects those requests. An idle SDK host can also
call `AgentSession::send_custom_message(message, true)` to start a model turn,
or pass `false` to save the message without a turn. Native tools and supported
callbacks can call `ToolHost::send_message` with steering, follow-up, next-turn,
trigger-turn, or after-turn delivery. Supported callbacks and recovery behavior
are listed in the [native parity details](native-parity.md#active-run-native-custom-messages).
Use `ExtensionCommandAction::SendUserMessage` with an
`ExtensionUserMessage` to submit an idle prompt with user role. Its content
can be text or text and image blocks. The SDK runs it through
`AgentSession::extension_command_and_run` or `invoke_registered_command`.
Workbench also supports this command action in the terminal, print, JSON,
and RPC modes.

A command that returns only user inputs can opt into running during an active
Workbench turn with `command_accepts_active_input`. For an executable
extension, list the command names in the descriptor's `active_input_commands`.
Every active submission must set `deliver_as` to `Steer` or `FollowUp`.
The command uses that delivery for each input. RPC clients invoke the
command with `prompt` and may omit `streamingBehavior`. The input hook sees
`InputSource::Extension`, and the session owner checks that the command
still belongs to the originating run before writing the queue.
Native tools can call `ToolHost::send_user_message` during a run. Executable
tools receive the optional `has_user_messages` duplex capability and send
a `send_user_message` frame with a `message` object. Its wire fields are
`content` and optional `deliverAs`. Successful active host calls acknowledge
either a durable queue entry or an input handled by an input hook.

To render a displayed message in the terminal, advertise its type through
`custom_message_renderer_types` and implement `render_custom_message`. The
first extension in load order for that type receives the message including
its details, the expansion state, the configured output padding and the
host's expand-key label. Return `RenderedCustomMessage` with styled rows,
horizontal padding and an optional background theme role. The terminal
applies its active theme and wraps the rows to fit. The callback runs off the
terminal paint path with a one-second deadline. A missing or failed
renderer leaves the default transcript presentation in place.

In-process Rust extensions that need the message's journal timestamp implement
`render_custom_message_with_context`. The context supplies the same layout
options and an optional timestamp string. Workbench uses the displayed record
for immediate and delivered messages, both live and after reopening. A record
without a stored timestamp passes `None`. Executable renderers and callbacks
that only need layout options continue to use `render_custom_message`.

This renderer uses the standard transcript fallback for messages without a
timestamp or with block content.

```rust
use pi_rs::{
    ContextContent, CustomMessage, CustomMessageRenderContext, Extension, ExtensionResult,
    RenderedCustomMessage, UiComponentSpan,
};

struct NoticeRenderer;

#[async_trait::async_trait]
impl Extension for NoticeRenderer {
    fn id(&self) -> &str {
        "notice-renderer"
    }

    fn custom_message_renderer_types(&self) -> Vec<&str> {
        vec!["notice"]
    }

    async fn render_custom_message_with_context(
        &self,
        message: &CustomMessage,
        context: &CustomMessageRenderContext<'_>,
    ) -> ExtensionResult<Option<RenderedCustomMessage>> {
        let (Some(timestamp), ContextContent::Text(text)) = (context.timestamp, &message.content)
        else {
            return Ok(None);
        };
        Ok(Some(RenderedCustomMessage {
            lines: vec![
                vec![UiComponentSpan {
                    text: timestamp.into(),
                    color: Some("dim".into()),
                    ..Default::default()
                }],
                vec![UiComponentSpan {
                    text: text.clone(),
                    ..Default::default()
                }],
            ],
            padding: context.options.output_pad,
            background: Some("customMessageBg".into()),
        }))
    }
}
```

Rust SDK hosts can obtain the renderer snapshot through
`AgentSession::custom_message_renderers`. Call `render_with_context` with
`record.timestamp.as_deref()` for the record being displayed, or call
`render` when only the message and layout options are available. The host
sets the deadline and applies its palette to the styled rows. RPC and HTML
exports retain the original custom-message content. Pi extensions can return
arbitrary interactive TypeScript components.

For UI-only custom entries, use `custom_entry_renderer_types` and
`render_custom_entry`. Entry data remains outside model context. An entry
with no renderer, or whose first render returns no content, stays out of
the terminal transcript. Renderer failures show an error row. SDK hosts
can render journal entries through `AgentSession::custom_entry_renderers`.

To customize normal message Markdown for display, return `true` from
`handles_markdown_transform` and implement `transform_markdown`. The context
identifies user, assistant, or assistant thinking text and supplies the
available content width and streaming status. A restored message includes
its journal record ID and timestamp when available. Returning `None` keeps
the current text for the next extension. The terminal runs these hooks in
extension load order and renders the result with its Markdown theme. Embedded
views can obtain the same chain through `AgentSession::markdown_transformers`.
The callback receives only display text and context. The session journal and
provider request continue to use the original message.

Executable hosts advertising `command_failure_classification_v1` accept the
`command_effects_classified_v1` request. Its successful protocol envelope
contains a typed `Ok` effects value or an `Err` containing `Callback` or
`Transport`. An outer protocol error is a host or dispatch failure. A host
without this capability receives the existing command request; its untyped
errors remain failures because their origin is unknown. The standard extension
server advertises the capability and propagates typed errors from extensions it
hosts, including executable extensions.

## Render tool calls and results

A Rust tool can implement `Tool::tool_renderers` to provide separate call
and result callbacks. An extension can wrap or replace renderers for any
tool by implementing `Extension::resolve_tool_renderers`. Call `next()`
to keep the rest of the chain, which follows extension registration order
and ends with the registered tool's callbacks and the embedding
application's defaults for unspecified sections. Return `None` to stop resolution and use the host's ordinary presentation.

A Rust host can snapshot the chain with `AgentSession::tool_renderers` and
resolve it before rendering. Supply a `ToolRenderContext` with the current
arguments, result and view state. Callbacks return semantic theme roles
and styled rows for the host to lay out. The call renderer runs before
the result renderer. Each has its own deadline and fallback. The host also owns
the tool panel framing and image display. These callbacks do not execute
tools or change their recorded results.

Executable extensions can supply renderers on their own tool definitions
using `Tool::tool_renderers`. Each advertised tool can include a
`tools[].renderers` object in `Describe` with `shell` (`default` or `self`),
`call` and `result` (booleans). The host sends a v1 `render_tool_section`
request with `section` (`call` or `result`) and a camel-case `context`.
The successful response envelope contains styled rows or `null` for
fallback. Keep advertised sections stable across flag configurations
because the initial capability check runs before configured flags take
effect. Return `null` when a callback should opt out for a particular call.

Call and result requests run in separate processes, so executable renderers
should use the supplied context for their inputs.

Workbench uses these callbacks for journaled tool calls and their committed
results, including when a session is resumed. It runs the callbacks off
the terminal paint path and supplies expansion state, viewport width and
the configured output padding. The active theme maps the returned
semantic roles. Each section can fall back to the standard presentation.
While a call streams, the call renderer receives the current parsed arguments
with `argsComplete: false`. Execution progress uses the newest content and
details with `result.isPartial: true`. The terminal coalesces updates while
drawing and replaces partial output when the journal commits a final result.

## Wrap or replace another tool's renderer

Native extensions can declare an ordered set of `ToolRendererOverride`
entries through `Extension::tool_renderer_overrides`. Each entry has an
extension-local ID and an exact or prefix tool-name selector. Selectors
also match historical tools that are no longer registered. The first
matching entry takes precedence and can inherit the shell or either
section from the rest of the chain. A `replace` section renders on its
own. A `wrap` section receives styled rows from the next callback, when
one exists. Missing or invalid wrapper output leaves valid downstream rows
in place. Each section shares a deadline across the whole chain, so a
downstream timeout can end the section before an outer wrapper runs.
The original tool result and its journal are unaffected.

An executable advertises these declarations in the optional
`tool_renderer_overrides` array of its `Describe` response. Keep IDs,
selectors, sections and modes stable across flag configurations. Each
declaration provides
`id`, `selector` (a `kind` of `exact` or `prefix` with a string `value`),
and optional `shell`, `call` and `result` fields. A declaration can set
`shell: "self"` by itself to remove the panel background and padding. Each
section keeps its inherited renderer or uses the standard rows. The shell
choice applies even when authorized edit arguments are unavailable to renderer
callbacks. `call` and `result` use `wrap` or `replace`. The host sends `render_tool_override` with the
declaration `id`, the `section`, the current `context`, and `next` rows
or `null`. The callback returns styled rows or `null` in the v1 response
envelope. A missing downstream callback leaves the Workbench's ordinary
tool presentation as the fallback. In-process extensions can use the
resolver method for arbitrary name predicates and callback composition.

## Customize the header and footer

Extensions can send `UiRequest::SetHeader` and `UiRequest::SetFooter` through
`ExtensionUi`. Each takes `lines` of styled `UiComponentSpan` rows. The
executable protocol accepts the same requests as `setHeader` and `setFooter`.
A missing or null `lines` restores the built-in section. An empty array hides
it. Updates do not open a dialog or wait for terminal input.

Workbench uses the active theme and available width to display the rows in
regular and fullscreen terminals. The header uses the startup banner slot.
The footer replaces the working directory and model/usage rows. An extension
can supply updated rows from terminal session and selection callbacks. These
callbacks can publish UI updates without waiting for input. Overrides reset
when switching sessions or replacing the extension worker.

For a dynamic header, implement `Extension::header_renderer` and send
`UiRequest::SetHeaderRenderer { enabled: true }` from a terminal presentation
lifecycle callback, such as `SessionStart`. The host mounts the returned
`HeaderRenderer` and calls it with the current column count and effective
theme palette. Send `UiRequest::InvalidateHeaderRenderer` from a presentation
callback when the renderer's data changes. Only the owner can invalidate a
mount. A repeated setter replaces the existing mount, and either disabling
the renderer or clearing the static header restores the built-in banner.

For a dynamic footer, implement `Extension::footer_renderer` and send
`UiRequest::SetFooterRenderer { enabled: true }`. Its read-only context adds
`gitBranch`, `extensionStatuses`, and `availableProviderCount` to the width
and theme. The branch is null outside a Git repository and `detached` for a
detached HEAD. Statuses come from `SetStatus` and each text is capped at
1 KiB. The count is the number of distinct providers in the current model
scope, or in the available model snapshot without a scope. Rendering
does not trigger model discovery. Only the count is projected from that
snapshot. Branch, status and count changes request a new render automatically.
Use `InvalidateFooterRenderer` when the owning renderer's own data changes.

Executable extensions use `setHeaderRenderer`, `invalidateHeaderRenderer`,
`setFooterRenderer`, and `invalidateFooterRenderer`. The existing v1
render protocol sends `render_header` or `render_footer` with the read-only
`context`. Return styled rows, an empty list to hide the section, or null
for built-in rows. Each section admits one render at a time with a 500 ms
deadline from worker admission and a 16-row limit. The terminal uses built-in
rows while it waits for a render for the current mount, width, theme, and
footer data. Replacing or clearing a section cancels its pending render. The
worker waits for a cancelled executable to exit before admitting another
render for that section or shutting down the extension. Session changes and
reload release both mounts. Pi's TypeScript factory also supports arbitrary
interactive components and a branch-change subscription. Native footer
renderers receive a fresh snapshot when the branch changes.

## Customize editor widgets

Use `UiRequest::SetWidget` for static text or implement
`Extension::widget_renderer(key)` and send `UiRequest::SetWidgetRenderer`
from a terminal presentation lifecycle callback such as `SessionStart`.
Choose `WidgetPlacement::AboveEditor` (the default on the wire) or
`WidgetPlacement::BelowEditor`.

```rust
host.ui(UiRequest::SetWidgetRenderer {
    key: "progress".into(),
    enabled: true,
    placement: WidgetPlacement::BelowEditor,
}).await?;
```

`WidgetRenderer` receives a read-only `WidgetRenderContext` with the current
terminal column count and effective theme. Its styled rows use the same
semantic theme roles as header and footer renderers. The terminal requests
fresh rows when the width or theme changes. The owning extension can also
send `UiRequest::InvalidateWidgetRenderer { key }` when its data changes.
The terminal retains the current rows for the same width and theme during
refresh. Invalidation during a render queues one follow-up, and the current
render can still publish its result.
Empty rows or `None` hide the widget. Renders have a 500 ms deadline and a
16-row limit.

Static and dynamic widgets share keys, registration order, and the 64-widget
limit. Setting a key again replaces it and appends it at the selected
position. Either `enabled: false` or `SetWidget { lines: None, .. }` removes
the keyed widget from either position. Replacement, removal, session changes,
and reload cancel outstanding renders and release the mounted renderer. An
in-process renderer can use `Drop` to release resources owned by the mount.
Replacement waits for render cleanup and releases the old mount before
calling the new factory. If the factory returns no renderer, the request
returns an error and the key stays empty. Cancellation before installation
returns an error and drops any new renderer. A widget already retired for
replacement stays removed. A static update for a new key beyond the limit is
ignored with a terminal diagnostic, and the extension callback continues.

Executable extensions use `setWidgetRenderer` with `widgetKey`, `enabled`,
and optional `widgetPlacement`, or `invalidateWidgetRenderer` with
`widgetKey`. The host sends `render_widget` over the existing v1 render
protocol, with `key` and `context`. Each executable render runs in a fresh
process, so render state must be available across process invocations. The
host cancels and reaps active renders on unmount. As with the native header
and footer, this API provides asynchronous styled rows and explicit
invalidation. Pi's TypeScript components also have direct access to the TUI.

## Customize the working indicator

`SetWorkingMessage` changes the working text during an agent turn.
`SetWorkingVisible` hides or shows that text and its indicator. Use
`SetWorkingIndicator` to set `options.frames` and `options.intervalMs`.
One frame gives a static indicator, and an empty array hides just the
indicator. Omit `message` or `options` to restore the terminal default.
Executable extensions use `setWorkingMessage`, `setWorkingVisible`, and
`setWorkingIndicator` with the same fields.

Both terminal modes render custom frames as single-line text in the active
border theme. Retries, summaries, and standalone shell runs keep their own
status. Overrides apply across turns and reset with the extension worker or
a new session.

## Customize the collapsed thinking label

Send `SetHiddenThinkingLabel` (wire method `setHiddenThinkingLabel`) to
change the label for collapsed thinking blocks in the visible transcript,
including streamed thinking. A blank or whitespace-only label removes the
block from the view. Omit `label` to restore `Thinking...`. The override
uses the theme's thinking style, wraps to at most 16 terminal rows and
resets with the extension worker or session.

## Paste into the main input editor

`PasteToEditor` (wire method `pasteToEditor`) inserts `text` at the cursor
in the prompt draft as one undoable edit. Workbench handles it the same way
as a terminal or text clipboard paste. It normalizes line endings and tabs
and collapses long pastes to a visual marker. `GetEditorText`, draft
submission, and the external editor receive the full text.

## Register main-editor completions

Use `host.ui(UiRequest::SetAutocompleteCallback { .. })` to install a
dynamic provider from a callback with UI access. Return `true` from
`Extension::handles_autocomplete` and implement `Extension::autocomplete`.
Qualify the provider key with your extension ID. Supply the loaded extension
ID and the trigger characters when mounting. Tab also queries providers
without a trigger. An omitted extension releases the key. Acknowledgements
are `UiResponse::Confirmed(true)` when the terminal accepts the operation and
`Confirmed(false)` when the registry is full or the capability is unavailable.

```rust,ignore
let registered = host.ui(pi_rs::UiRequest::SetAutocompleteCallback {
    key: "my-extension:issues".into(),
    extension: Some("my-extension".into()),
    triggers: vec!['#'],
}).await?;
assert_eq!(registered, pi_rs::UiResponse::Confirmed(true));
```

- `GetSuggestions` receives the draft, including text after the cursor.
  Return `Suggestions` with items and the prefix immediately before the cursor.
- `ApplyCompletion` receives the chosen item and prefix. Return an `Edit`
  with a range in the original draft and a cursor offset in the resulting text.
  Offsets are UTF-8 byte offsets. The host preserves the text outside the range
  and records the edit as one undo step. A full-draft replacement uses the
  entire original byte range.
- Return `None` to delegate unchanged. Return `Next` to receive
  `AfterNext` with the original call and the downstream result.
- Return `Delegate { call, state }` to change the arguments to the lower
  provider. The supplied call can change the draft, cursor, and force option
  for suggestions, or the draft, cursor, item, and prefix for application.
  The host reruns the built-in and catalog fallback against those arguments
  if no lower callback handles them. `AfterDelegate` receives the original
  `call`, the actual `delegatedCall`, the downstream `result` or null, and
  your serializable `state`. Return another `Delegate` to call the same lower
  chain again.
- From `AfterDelegate`, return `None` to forward the lower result unchanged.
  The host applies a forwarded edit to the delegated draft and projects
  its resulting text and cursor onto the original editor. An explicit edit
  from the wrapper uses original draft offsets. Return `Empty` to suppress
  suggestions. A forwarded null remains empty even if the original input
  would have matched the built-in fallback.

When a wrapper returns suggestions and delegates application, the terminal
follows Pi's `CombinedAutocompleteProvider.applyCompletion` on the original
line and cursor with the returned prefix and selected item. This includes
virtual prefixes, UTF-16 prefix lengths, and quoted-path handling. A forwarded
application uses the draft, cursor, item and prefix supplied to that call.
Built-in command suggestions and selections passed to a callback use Pi's
bare command names because Pi's application adds the slash. An unchanged native
built-in or catalog result retains its native display and insertion behavior. The editor retains its text if the result would contain an unpaired
UTF-16 surrogate. With collapsed pastes, the default application remaps
the original pasted payloads into a forwarded draft before calculating
coordinates on its visible markers. A marker is atomic, so a prefix that
reaches into it clips at the visible span. When the forwarded draft lacks
an unambiguous ordered placement for the original payloads, the delegated
default returns no edit. A callback can still return an explicit edit.

Enter submits only if the returned prefix starts with `/` and the editor is
in a slash command-name context.

The last registered callback runs first. Updating an existing key preserves
its position. A draft encodes the lines joined with newline characters and
a UTF-8 byte cursor. This preserves the supplied line and column without
relying on JavaScript's UTF-16 offsets.

The terminal cancels pending suggestion requests on draft changes, replacement
requests, Escape, release, or extension UI reset. After selection, it queues
subsequent editor input until application completes or falls back, so typing
during a native apply call edits the applied draft. It checks the request ID and the
draft before using a result. A failing or expired callback delegates when
there is time left in the request budget. The native host bounds callback
latency to 300 ms per invocation and one second per request, with at most
128 callback invocations.

A native executable advertises `autocomplete_hook: true` in its description
and handles the version-1 `autocomplete` request with `key` and `call`
fields. For example, the get-suggestions call is
`{"method":"getSuggestions","draft":{"text":"#2","cursor":2},"force":false}`.
Transport replies use the existing response envelope. Return `null` to pass,
`{"type":"next"}` to request the continuation, or a typed
`suggestions` or `edit` result. A rewritten continuation uses
`{"type":"delegate","call":{"method":"getSuggestions","draft":{"text":"/hotk","cursor":5},"force":false},"state":{"step":1}}`.
Each stage can run in a fresh process. Pass state needed for a continuation
in its reply, or store longer-lived state outside the request process.

Use `SetAutocompleteProvider` for a bounded catalog with `trigger` and
`items`. Each item has a `value` and can carry a display label and
description. Catalogs are tried newest first below the callback chain and
above built-in completion. Slash catalogs store names with a leading `/`.
A callback delegating to a slash command receives the bare name, so default
application inserts a single slash even on a later line. Pass `provider: None` to release a catalog. The
terminal accepts up to 32 callbacks and 32 catalogs with up to 256 items
each. Both registration requests use the native executable UI channel and
acknowledge capacity failures with `Confirmed(false)`. A successful catalog
update or release retains the legacy null response. Catalog triggers and
Pi’s default `#` trigger enter the dynamic chain in both terminal modes.
Headless RPC returns `Confirmed(false)`. Embedded presentation hosts can
track their own registrations and supply a fallback for each forwarded
input through `AgentSession::autocomplete_chain_with`.

## Customize the native editor

Rust extensions send `SetEditorComponent` with a `UiEditorComponent`.
Native executables use the following request.

```json
{
  "method": "setEditorComponent",
  "component": {
    "placeholder": "Write a prompt",
    "keybindings": [{"key": "f6", "action": "deleteCharBackward"}]
  }
}
```

The main editor keeps its draft and any open dialog keeps focus.
Omit `component` to restore the default. In callbacks that support UI replies,
`GetEditorComponent` returns the current descriptor or null. The native terminal
keeps its keyboard, submission and autocomplete handlers. The descriptor uses
the fixed actions in `UiEditorAction`.

## Share SDK extension events

An embedding host can share a `pi_rs_extensions::ExtensionEventBus` with its
Rust extension instances. `on` registers a listener and returns an owned
subscription. Drop the subscription to remove that listener. The same bus
can be reused while a host replaces extension instances. `emit` delivers a
JSON value to listeners in registration order and returns callback errors.
The native bus calls synchronous handlers on the emitting thread. It does
not route events across executable extension processes.

## Observe extension UI prompts

Opt in with `handles_lifecycle` and `handles_ui_prompt_lifecycle` to observe
`ui_prompt_start` and `ui_prompt_end` while tools wait on a native interactive
or SDK host. The payload has a prompt kind and optional opening title.
Simultaneous prompts within one tool turn share the same pair of events.
Cancellation ends the prompt even if the response is discarded. The UI
does not wait for extension observers to finish. Notifications, status, and
editor reads do not produce these events.

## Write another extension

Add the extension crate to the host's Cargo dependencies, implement
`pi_rs::Extension`, and register it before constructing the agent:

```rust
use std::sync::Arc;
use pi_rs::{Registry, Result};
use pi_rs_extensions::{Notes, TodoList};

fn registry() -> Result<Registry> {
    let mut registry = Registry::default();
    registry.register(Arc::new(Notes))?;
    registry.register(Arc::new(TodoList))?;
    Ok(registry)
}
```

The public API supports tool registration, commands, request-context hooks,
pre-tool decisions, post-tool state, state migrations, and compaction hooks.
Use stable extension IDs and explicit state versions. Let the host select the
allowed tools and register policy extensions before tools.

For successful or failed text results, opt in with `handles_tool_result` and
implement `tool_result_patch` to change output or details. Implement
`tool_result_patch_v2` to also change `is_error` independently. Omitted fields
retain their previous values, and handlers see earlier handlers' changes.
Patched output is passed verbatim to the model, while details stay outside model
context. This works for executable extensions. Existing patch hooks continue to
work; older executables receive a lossy legacy projection of patched failures,
which cannot represent failure details. The same projection applies to nested
host-call responses sent to older executables; current executables receive the
full result. Tool messages carry `is_error` independently of their text; older
context-hook executables retain the original status by tool-call ID and retain
structured provenance when content is unchanged. Their rewritten content has
unknown provenance and follows legacy structured-envelope detection. Tool
message `is_structured` marks known structured or plain results. Older serialized
messages without the flag also use legacy detection, so images remain subject
to normal filtering and extraction. Patches to
non-text outcomes are reported as hook errors; use the full-outcome hook for
those results.

Extensions can intercept user-entered `!` and `!!` shell commands by opting in
with `handles_user_bash` and implementing `user_bash`. The event includes the
command, working directory, and whether the output is excluded from model
context. Return `None` to let the next handler or local shell run, or return
`Some(UserBashResult)` to supply the output and exit status. The first result
wins; errors stop execution. Cancellation also interrupts a running handler.
The same API works for executable extensions. For streaming operations, opt in
with `handles_user_bash_operations`, select commands in `user_bash_operations`,
and implement `execute_user_bash`. Send combined output bytes over its bounded
channel and return the exit code. The host streams sanitized UTF-8, applies the
normal shell output limits, retains truncated output in a file, and propagates
timeout and cancellation. Handlers are checked in registration order, whether
they supply a result or operations. See
[`streaming_shell.rs`](../crates/extensions/examples/streaming_shell.rs) for
a separately built executable example.

When embedding the coding tools, `ShellConfig::with_spawn_hook` customizes the
model-invoked shell tool's command, working directory, and environment after
the command prefix and session variables are applied. The hook is an in-process
Rust callback and is not applied to user `!` commands. Use
`with_session_environment(false)` to omit the tool's Pi session metadata.
Custom user-shell operations receive the configured command prefix at execution
time while the event and recorded transcript retain the original user command.

Native extensions can call `pi_rs_extensions::exec_command` to execute a
program directly with literal arguments, separate stdout and stderr, an optional
working directory and timeout, cancellation, and a combined output cap. It
returns the exit code, termination and truncation status. The helper is available
to in-process and separately built executable extensions. It does not invoke a
shell; request one explicitly when shell syntax is needed.

```rust,ignore
let result = pi_rs_extensions::exec_command(
    "git",
    &["status".into(), "--short".into()],
    &workspace,
    &pi_rs_extensions::ExecOptions {
        timeout: Some(std::time::Duration::from_secs(10)),
        cancellation: Some(cancel.clone()),
        ..Default::default()
    },
).await?;
```

To observe model or thinking-level changes, implement `handles_lifecycle` and
`handles_model_selection` and handle `LifecycleEvent::ModelSelect` and
`LifecycleEvent::ThinkingLevelSelect`. Terminal and RPC selection commands
deliver the new and previous values after the journal is updated, including
changes to the active model's per-model thinking setting. Model events identify
whether a model was explicitly set or selected by cycling; reselecting the same
value does not emit an event. Owned SDK hosts can await
`AgentSession::set_model_with_hooks` and provide model descriptors for the
event; the existing synchronous `set_model` does not invoke asynchronous hooks.
Pi v1.5.0 declares a `restore` source but its session restoration path does not
emit a model selection event.

To run an extension callback for a submitted user prompt or an idle custom
trigger, automatic threshold compaction of prior conversation runs first. A summary failure or compaction veto still allows handlers to run; cancellation stops preflight.

Opt into `handles_before_agent_start`. In Rust, implement
`before_agent_start` for a custom message or an exact prompt replacement.
Implement `before_agent_start_with_prompt_options` to also receive the ordered
section bodies and return edits in `BeforeAgentStartPromptResult::system_prompt_options`.
The default implementation calls `before_agent_start`. Each handler sees
earlier handlers' edits in extension load order.

Executable extensions advertise `before_agent_start_hook` and receive the
`before_agent_start` protocol request. The event identifies the starting
message and carries the resolved system prompt. For structured section editing,
also advertise `"before_agent_start_prompt_options_v1": true` in the v1
`describe` response. Rust executable extensions advertise it by returning
`true` from `supports_before_agent_start_prompt_options` alongside the
`handles_before_agent_start` opt-in. In-process Rust extensions only need the
existing handler opt-in. A missing or false executable capability uses the
original request and result fields. With the capability enabled, the host sends
available section bodies in `event.systemPromptOptions.sections` and accepts
edits in the response's `systemPromptOptions.sections`. When there are no
editable sections, the request's `sections` is an empty object.
The response `{"systemPromptOptions":{"sections":{"rules":"New guidance","skills":null}}}`
replaces the rules text and removes the skills section. Names must begin with
a lowercase ASCII letter and may contain lowercase ASCII letters, digits,
underscores and hyphens. The preamble is reserved. Replacements keep their
position, new sections appear in insertion order, and an empty body restores
the base value for that section.
An exact `system_prompt` override still takes precedence and applies after
request context hooks. An empty exact override clears the prompt text.
The native options expose section text. Tool loadout, context sources, skills
discovery and other prompt-builder settings are configured separately.
An opaque SDK prompt is retained as a preamble with room for added sections.
Returned messages follow the starting input and the next-turn messages queued
by the end of preflight. Cancellation interrupts delivery while a returned
message's lifecycle hook is running. Handler failures are reported while
subsequent handlers can still contribute within the shared deadline.
Until the first turn request is journaled, the SDK's `resume()` and native CLI
recovery reuse the saved plan and run ID on the selected branch. SDK hosts
using `run` or `run_with_events` can also resume with the saved run ID and no
new input, keeping their per-run observer.

Extensions that implement `handles_lifecycle` also receive `agent_settled`
after `agent_end` when a run has finished its retries and automatic compaction.
Its `aborted` field distinguishes cancellation from completion or failure.

For an actionable callback before settlement, opt into
`handles_agent_before_settle` and implement `agent_before_settle`.
Handlers run in extension load order. Each can replace the proposed entries
or continuation flag independently. The preview includes journal record IDs
for projected messages and the next queued batch. Proposals can append
custom entries, custom messages, context edits, or compaction summaries.
The host validates the full list before writing its plan or any of its
entries. A continuation runs within the original run's request and token
limits. Cancelling during delivery of this callback preserves valid entries
and suppresses continuation.

Use `handles_turn_end_boundary` and `turn_end_boundary` for structural
changes to the completed turn. The callback sees the assistant record and
tool-result IDs before observational `turn_end` delivery. It uses the same
draft types and ordered validation as settlement. Continuing shares the
existing turn loop with tool results and queued input, so a natural next
provider request also satisfies the decision.

Executable extensions negotiate the callback capability in their description.
`AgentSession::resume` recovers a saved plan under the original run ID,
including proposals interrupted partway through persistence. Hosts that drive
`Agent` directly can inspect `Session::pending_extension_boundary_run` to
select the run ID for explicit recovery.
Tree navigation and forks can select the completed proposal as a unit.
Forks retain the applied entries and start with their own run lifecycle.

Before a model request, an extension may opt into `context_with_system` to
transform the complete message list, including system messages. All ordinary
`before_request` hooks run first; these hooks then run in registration order.
Changes apply only to the current request and do not rewrite the session.
Executable extensions opt in through the same Rust trait and receive the
`context_with_system` protocol request with `messages` and branch-local `state`.
If a handler removes the leading system message, the host reports a non-fatal `context_with_system` extension error
attributed to that handler. Later handlers and the model still receive the
transformed messages, as in Pi v1.5.0.

An extension can also add temporary skills, prompt templates, and themes:

```rust,ignore
fn handles_resource_discovery(&self) -> bool { true }

async fn discover_resources(
    &self,
    event: &pi_rs::ResourceDiscoveryEvent,
    _state: Option<&pi_rs::ExtensionState>,
) -> pi_rs::ExtensionResult<pi_rs::DiscoveredResources> {
    Ok(pi_rs::DiscoveredResources {
        skill_paths: vec!["resources/skills".into()],
        prompt_paths: vec!["resources/prompts".into()],
        theme_paths: vec!["resources/themes".into()],
    })
}
```

Relative paths are resolved from the event's working directory, matching Pi;
absolute paths, home-relative paths, and local file URLs are also supported.
The callback runs after
session start and on `/reload`, with the active branch's extension state. Paths
are temporary, remain available when automatic discovery is disabled, and do
not override an existing resource with the same name. SDK hosts can call
`Registry::discover_resources` and integrate the returned paths into their own
resource loader.

[The execution contract](extensions.md) describes hook ordering, cancellation,
reconciliation, and durable state. [The standard implementations](../crates/extensions/src/lib.rs)
and [the plan-mode extension](../crates/plan-mode/src/lib.rs) provide working
examples. A newly written in-process extension is included when its Rust host is rebuilt.

## Load a separately built Rust extension

The example exports a custom `project-notes` extension through the versioned
native protocol. Build it once, then select its executable:

```sh
cargo build --locked -p pi-rs-extensions --example project_notes
cargo run --locked -p pi-rs-coding-agent --bin pi -- \
  --extension ./target/debug/examples/project_notes
```

Its commands can also run through the one-shot interface:

```sh
target/debug/pi --session /tmp/project-notes.jsonl \
  --extension ./target/debug/examples/project_notes \
  extension project-notes set 'Keep the public API compatible'
```

The entry point calls `serve_extension(Arc::new(MyExtension))`. The host obtains
the tool descriptions, command names and dependency IDs, then forwards context,
request, tool, compaction, command and migration hooks. Tool calls retain the
host's operation ID and execution classification. The session supplies the
previous extension state on each request. Each hook runs in a fresh process;
put durable state in `ExtensionState`.

Protocol version 1 uses a bounded JSON request and response on stdin/stdout.
Write diagnostic logs to stderr. Requests and responses are limited to 4 MiB,
and the host stops a request after 30 seconds. Unknown outcomes retain the
operation's reconciliation requirement. Load only executables you trust with
the permissions and environment of the local CLI.

Current executables also advertise bidirectional host calls through protocol v2.
A tool can override `invoke_with_host` or `invoke_transaction`, inspect
`host.tools()` and call `host.call(name, arguments)` or `host.call_batch(calls)`.
Batches preserve result order and allow host-approved parallel reads. Every
nested call keeps the host's validation, policies, journal and cancellation.
Protocol-v2 frames are bounded to 4 MiB, and invocation follows the host's
configured tool deadline. Metadata and other hooks retain protocol v1.

A working host-call example is available with the standard extensions.

```sh
cargo build --locked -p pi-rs-extensions --example parallel_read
pi -e ./target/debug/examples/parallel_read
```

The `parallel_read` tool accepts a `paths` array and reads those files through
the host's registered `read` tool.

## Run beside an open terminal session

Upstream extensions live as long as their session, so they can watch a file or a
socket and call `pi.sendUserMessage`, `ctx.abort` or `pi.setModel` at any time. A
native executable does this in a session service. Return `true` from
`handles_session_service` and implement `session_service`:

```rust,ignore
async fn session_service(&self, mut host: SessionServiceHost) -> ExtensionResult<()> {
    while let Some(event) = host.events.recv().await {
        if event["type"] == "session_opened" {
            let _ = host.actions.send(SessionAction::SendUserMessage {
                id: json!(1),
                content: "Say hello".into(),
            });
        }
    }
    Ok(())
}
```

The terminal starts one process per open session and ends it when the session
closes or changes. `events` first carries `session_opened` with `path`,
`running`, `provider`, `model` and pi-rs's own `executable`, then the events of
RPC mode, `model_changed` and `dialog_answered`. When `events` ends, return; the
process is killed half a second later.

| Action | Upstream | Effect |
| --- | --- | --- |
| `SendUserMessage` | `pi.sendUserMessage` | Starts a turn, or steers the running one |
| `Abort` | `ctx.abort` | Stops the running turn |
| `ListModels` | `ctx.modelRegistry` | Answers with the available models |
| `SetModel` | `pi.setModel` | Changes the model between turns |
| `SetStatus` | `ctx.ui.setStatus` | Shows a text in the footer |
| `AnswerDialog` | none | Answers an open question, unless someone already did |

Actions with an `id` are answered by an `action_result` event with that `id` and
a `result` or an `error`. Messages sent this way reach `input` hooks with the
source `extension`. Print, JSON and RPC mode start no session services.

Hooks of an executable find the file of the calling session in `PI_SESSION_FILE`
(`SESSION_FILE_ENV`), the counterpart of `ctx.sessionManager.getSessionFile()`.

## Watch a command in the background

The `monitor` example ports Claude Code's `Monitor` tool behavior. Build and
load it in the interactive terminal:

```sh
cargo build --locked -p pi-rs-extensions --example monitor
pi --extension ./target/debug/examples/monitor
```

The `monitor` tool accepts `action=start` (default) with `command`,
`description`, and `timeout_ms`, `action=stop` with `id`, or `action=list`.
The session service starts the shell command, batches its stdout/stderr lines
and sends them to the running session as extension user messages. A watch ends
when the command exits, at its deadline (default 5 minutes, at most 30
minutes), or when stopped; at most 16 watches run at once. This depends on the
terminal session service, so print, JSON and RPC modes do not run monitors.

## Vote on project trust at terminal startup

On macOS, a user can admit a specific executable to answer a terminal's
initial project trust prompt. Follow the [admission and digest instructions](native-parity.md#native-project-trust-on-macos)
in the user settings. The host considers the hook only if the project needs
trust and the user's flags, saved decisions and default policy leave it open.

Call `project_trust::serve` in place of `serve_extension` with your usual
`Arc<dyn Extension>`. The callback receives the canonical `event.cwd` and
`event.mode` (`"interactive"`). This example leaves the decision to the next
hook or the user.

```rust
use pi_rs_extensions::project_trust::{self, Decision, Vote};

project_trust::serve(extension, |_event| {
    Ok(Vote { trusted: Decision::Undecided, remember: false })
})?;
```

Return `Decision::Yes` or `Decision::No` for a decision. Set `remember` to
`true` to request persistence for that directory. Startup runs a verified
copy in the macOS sandbox with a cleared environment. The hook has no
session, tool host or workspace file access. Keep ordinary callbacks
compatible with a relocated executable, and renew the digest after rebuilding.

The [company policy example](../crates/extensions/examples/project_trust.rs)
declines configuration in a directory named `incoming` and abstains elsewhere.
Build it with `cargo build -p pi-rs-extensions --example project_trust` and
use `company-policy` for its registered ID.

## Register tools at runtime

Opt in with `supports_tool_registration_on_start` and call
`host.register_tool(Arc::new(tool))` from `lifecycle_with_host` during
`session_start`. To publish from an idle slash command, opt in
with `supports_dynamic_tool_commands` and implement
`command_effects_with_tool_registration`. Registration takes effect when the
host accepts it. `host.tools()` and the SDK inventory can then see the tool.
The callback's registration scope closes when the callback returns or times
out.

The host validates the tool name and object schema, rejects conflicts with
other extensions and applies its active tool selection. The tool may replace
an earlier registration from the same extension. Registration lives in
memory. Recreate the definitions on a full reload as needed.

Executables built with `serve_extension` use the same methods. Implement
`resolve_tool` so a later process can reconstruct a dynamically named tool
from its name. The binary checks that the resolved definition matches the
registration before publishing it. Keep the executable behavior stable for
that name across process invocations, or use the extension state supplied
with execution. On the wire, executables advertise
`dynamic_tool_registration_v1` for startup or `dynamic_tool_commands_v1` for
idle commands. The host sets `has_tool_registration` when it accepts a
`register_tool` frame containing the same tool object used by `Describe`.
The `command_with_tool_registration_v1` request returns the classified
command result.

## Create and install a native package

```sh
pi init-extension ./my-extension
pi install ./my-extension
pi --session /tmp/native.jsonl extension my-extension set 'Project guidance'
pi list
pi update ./my-extension
pi remove ./my-extension
```

The generated Cargo binary implements the native extension protocol. For work
against a local pi-rs checkout, pass `--dev-path /path/to/pi-rs` to
`init-extension`. Installation builds a release binary into the agent package
cache and validates its descriptor before adding it to settings. Installed
extensions load in the CLI, terminal and RPC runtime. Reload the terminal after
changing installed packages.

Sources can be local binaries, local Cargo packages, `cargo:crate@version`, or
`git:https://host/repository.git@ref` (`#ref` also works). `install -l` and `remove -l` select
project settings. Project packages load only after the project is trusted.
Removal updates settings and retains the build cache.

Packages may declare `extensions`, `skills`, `prompts`, and `themes` in
`[package.metadata.pi]` or the `pi` object of `pi-package.json`. Extension names
select compiled binaries. Resource paths select files or directories under the
package root, with glob patterns, `!`/`-` exclusions and exact `+` re-inclusions. Without declarations, the conventional `skills`, `prompts`,
`themes` and `extensions` directories are discovered. An empty list disables
that resource kind. A settings package entry may additionally restrict these
resources with `{ "source": "...", "skills": ["skills/example"] }`.

Native executable tool descriptors also advertise `can_poll`. The process
protocol forwards polling by tool name, stable job reference and original
operation ID. Existing executable descriptors default this capability to false.

## Deferred tool discovery

`pi_rs_extensions::tool_search::ToolSearch` accepts `SearchDocument` values for
registered tools that should be discovered on demand. It hides those schemas
until `tool_search` finds a match. Ranking uses names, descriptions, schema
property descriptions and namespace text. Loaded names are stored in extension
state, so they follow checkout, fork and resume.

The local MCP integration creates this extension for `deferred` tools. Exact
`toolExposure` entries take precedence over wildcard entries. A CLI tool
allowlist without an MCP namespace keeps those MCP tools discoverable while
omitting their schemas from the initial model request.

Stateful native tools may implement `invoke_with_state` to receive their owning
extension's current branch state. The default delegates to `invoke`, preserving
existing tools. The executable protocol forwards the same optional state.

## Native interaction

Tools can inspect `host.has_ui()` and call `host.ui(request).await` inside
`invoke_with_host`. `UiRequest` supports selection, confirmation, text input,
multiline editing, notifications, status entries, positioned widgets, window
titles and editor text. Dialog requests can carry an optional millisecond
`timeout`. Cancelled dialogs return `UiResponse::Cancelled`.

```sh
cargo build --locked -p pi-rs-extensions --example interactive_review
pi -e ./target/debug/examples/interactive_review
```

Ask the agent to call `interactive_review` to exercise the dialogs. The native
executable exchanges correlated UI frames with the host. RPC clients receive
`extension_ui_request` and answer with `extension_ui_response`. Embedded Rust
applications install their own `ExtensionUi` on `SessionBuilder` or `Registry`.

Set `autoload` to `false` in a package declaration to load only explicitly
selected resources. When a trusted project uses this declaration for a package
already selected by the user, its patterns apply as ordered changes to that
user selection. For example, a project can remove one prompt with
`"prompts": ["-prompts/example.md"]` and retain the other user-selected resources.

Model-generated manual and automatic threshold compactions emit
`session_compact` after the compacted record is committed, or
`session_compact_failed` if summary generation or commit fails. These events
are delivered to extensions that opt into session lifecycle notifications.
Direct SDK compaction with a supplied summary remains synchronous and does not
emit these asynchronous lifecycle notifications.

`agent_settled` follows a terminal run result; a run waiting for an external
operation or reconciliation emits `agent_end` but does not claim settlement.
After the operation is resolved and the run continues to a terminal result,
the extension receives `agent_settled`.

Extensions may also opt into `tool_execution_start`, `tool_execution_update`, and `tool_execution_end`
with both `handles_lifecycle` and `handles_tool_execution_lifecycle`. Events
include the tool call ID, name and arguments or the final native outcome;
end events indicate errors and include execution duration when the tool ran.
Nested tool calls include their parent tool-call ID. Executable extensions
advertise this capability with `tool_execution_lifecycle_hook`. A tool using
`invoke_with_host` may call `host.report_progress(partial_result).await` to emit
ephemeral update events during execution. Progress is limited to 1 MiB per
update and is not journaled. The bounded progress queue returns an error when
full so a slow observer cannot indefinitely block a tool. The v2 executable protocol negotiates support;
new executables work with old hosts, where progress is ignored. The built-in
shell tool publishes bounded cumulative output snapshots while it runs; slow
observers can receive coalesced updates. Parallel calls currently emit end
notifications in journal order after the batch settles; completion-order
notifications and progress from other built-in tools remain open.
Observers opt into updates separately with `handles_tool_execution_updates`
(`tool_execution_update_hook` for executable extensions), so older observers
continue to receive only event types they understand.

Executable extensions built with the current SDK advertise
`pi_lifecycle_fields` and receive Pi's camelCase lifecycle and tree fields,
such as `previousSessionFile`, `entryId`, and `turnIndex`. Older executables
that do not advertise this capability continue receiving the previous
snake_case fields. New executables accept either format, and return tree
decisions in the format requested by the host, so older hosts remain usable.

## Recording external model usage

A session-owned extension callback or tool can call
`ToolHost::append_usage(UsageRecord { kind, provider, model, usage, note })`.
Use it for model usage incurred outside the current session's messages, such
as a subagent's separate run. `RecordedUsage` separates uncached input,
output, cache reads and cache writes, and preserves the supplied total and
cost breakdown. The call completes after the usage entry is committed.
Use `supports_usage_records()` to check availability from a callback.

Executable extensions using the duplex protocol receive `has_usage_records`
when the host supports the call. Send an `append_usage` frame with a `record`
field and wait for the ordinary result acknowledgement. The record uses Pi's
field names, including `cacheRead`, `cacheWrite`, and `totalTokens`. Commands
can return a `Usage { record }` action through the ordered command-effects API.

The entry follows the active branch and stays out of model context. Session
statistics, the terminal footer and the `/session` model breakdown include the
recorded usage. Set `kind` to describe the source. The `cache_warm` kind uses
the terminal's cache warming notice.
