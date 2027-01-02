# Pi native feature parity

The reference is Pi v1.5.0, commit
`f9a26365568127461c47a07a37dcb42c140a3ac5`.

Automatic user and trusted-project prompt discovery scans visible Markdown files
directly in each `prompts` directory and honors its ignore files, matching Pi.
Nested or hidden prompt files can still be selected explicitly.
The requested compatibility is equivalent functionality implemented in Rust.

Markdown headings are separated from a following block by one blank line. A
final heading has a trailing blank line when the source contains a trailing
Markdown space token, matching Pi.

As in Pi, blank lines between blocks depend only on the Markdown source, not on
how long a redraw takes. A very large message uses the ordinary rendering path
on every redraw.

[Reference CLI](https://github.com/earendil-works/pi/blob/f9a26365568127461c47a07a37dcb42c140a3ac5/packages/coding-agent/docs/cli.md)
· [Reference terminal](https://github.com/earendil-works/pi/blob/f9a26365568127461c47a07a37dcb42c140a3ac5/packages/coding-agent/docs/usage.md)
· [Reference extensions](https://github.com/earendil-works/pi/blob/f9a26365568127461c47a07a37dcb42c140a3ac5/packages/coding-agent/docs/extensions.md)

Full parity is in progress. Each row lists the implemented surface and the
remaining acceptance work for that surface.

Hidden thinking runs display a themed `Thinking...` label. In fullscreen mode,
clicking a thinking run toggles it independently, including while it streams;
changing the global visibility setting clears individual overrides. Regular
mode uses the global visibility setting and does not handle transcript clicks.

Single-line extension input dialogs remove pasted line breaks and expand tabs
to four spaces, while multiline editor dialogs normalize CRLF and CR to newlines.
The native one MiB response limit applies after paste sanitization and expansion.

Visible thinking blocks render Markdown with the thinking text style and
preserve the Markdown theme's explicit colors. As in Pi, Mermaid fences in
thinking remain code rather than being transformed into diagrams.

During live assistant and visible thinking output, the terminal reuses a
bounded set of completed Markdown paragraph rows across appends and
unchanged redraws. Each draw checks the current block boundaries, and the
active tail still renders from source. Reference definitions, footnotes,
extension replacements, and a fallback from the frame budget use the ordinary
rendering path. Reused rows follow the same width and theme as freshly
rendered paragraphs.

OpenAI Responses streams both reasoning text and reasoning summary text as
thinking deltas. Completed reasoning items retain their summary when present,
otherwise their content or streamed text, in the completed turn metadata.
The native RPC stream preserves reasoning item boundaries and final text.
The additive enriched model stream carries those boundaries through the built-in
workbench and budget wrappers; third-party wrappers using the legacy stream
continue to receive deltas without item boundaries.

Chat Completions providers configured with `requiresThinkingAsText` retain
streamed reasoning and replay it as text before the answer for the same model.

Gemini streaming retains the first nonempty, bounded response ID for the turn
and reports it before completion so a handled interruption can record it.
Gemini sends failed tool results in `functionResponse.response.error` and
successful results in `functionResponse.response.output`, matching Pi.

Endpointless API keys in Pi's `auth.json` are accepted for custom providers
declared in `models.json`. The saved key takes precedence over the profile key
and is used only for endpoints declared by that profile; keys with an explicit
endpoint remain bound to that endpoint.

With terminal stdin and stdout, `pi --mode text` opens the same interactive
terminal as `pi`. Use `--print` for one-shot text output on a terminal.
Redirecting either stream selects non-interactive text output unless JSON or
RPC mode is requested.

`--resume` and `-r` open the session selector without consuming a following
prompt. The picker uses the controlling terminal, keeping standard input and
output available to print, JSON, and RPC modes. The native `--resume=PATH`
form opens a specific session; `--session PATH` is the Pi-compatible spelling.
Invalid `--thinking` values produce a warning and leave the previous valid
selection or configured default in place. Repeated values use the last valid
selection, including when an invalid value follows it.

`httpIdleTimeoutMs` accepts Pi's numeric strings and case-insensitive `disabled`
with ECMAScript whitespace, and defaults to five minutes. It applies to model HTTP response
headers and individual body reads; `0` or `"disabled"` disables this idle
deadline. `/settings` can change it. The separate `--model-timeout-secs` bounds
the entire model operation and defaults to 2,147,483 seconds.

Model discovery and model/codemode HTTP clients, Radius OAuth and session
sharing, OpenRouter OAuth, and MCP HTTP connections honor `httpProxy`, the
HTTP(S) proxy environment variables, and `no_proxy`/`NO_PROXY` domain, wildcard,
and port exclusions. MCP OAuth discovery, explicit metadata, dynamic registration,
authorization-code exchange, refresh, login, scope upgrades, and reconnects use
the same settings. A loopback CLI test exercises the actual workbench `httpProxy`
adapter and `no_proxy` for discovery, explicit metadata and dynamic registration.
Client-level loopback tests also cover code exchange and refresh through a CONNECT
proxy and through a supplied `NoProxy` exclusion; no browser or live credentials
are used. To prevent proxy DNS exemptions from bypassing address checks,
OAuth requests and redirects to a configured proxy hostname are rejected, even
when `NO_PROXY` selects a direct connection. Embedders using the original
`HttpOptions` without proxy hostname information apply DNS filtering to proxy
hostnames too; `HttpOptionsWithProxyHosts` enables private DNS proxy hosts.
Lowercase environment variables take precedence, and explicit
environment values take precedence over the setting. Proxy URL credentials are
not displayed in the settings list. Workbench-configured reqwest proxies use
CONNECT for HTTP as well as HTTPS origins, matching Pi. Externally supplied
authenticated forward-only proxies retain forward behavior. Proxy decisions are captured per request and route-specific connection pools prevent
credentials from following a request onto another route. Caller-provided forward
proxy authorization is bound to the first route across redirects. Caller-provided proxy
authorization is removed for direct and local-socket requests, and passed only
to the selected proxy for CONNECT. It overrides configured basic authentication;
configured proxy-specific headers retain their existing precedence. HTTP/3 rejects matched proxy routes rather
than bypassing them. Other network surfaces need integration.

The `/settings` list remains open after a change, preserving its search and
selected item so several values can be changed in succession. Enter activates
the selected setting; Space also activates it when the search is empty. Closing
or saving a JSON editor returns to the list, and Escape closes the list.
The settings list shows up to ten rows and scrolls around the selection,
with a position indicator when more settings match.
When a custom autocomplete item limit is outside the presets, the next change
selects the first preset, matching Pi's settings selector.
Steering and follow-up delivery modes can be changed from this list even while
the model is streaming; the active session and the global defaults both update.
The list shows the session's selected mode when reopening an existing branch.
TUI mode changes take effect immediately, including during streaming, without
closing the settings list. Quiet startup, share destination, default project
trust and fullscreen wheel speed can also be cycled directly in the list.
The fullscreen wheel speed configured when the list opens remains in its
cycle until the list closes, matching Pi's selector. A selection is saved to
user settings and takes effect immediately in the picker and fullscreen
renderer, even when a trusted project specifies a different speed. Reopening
the picker starts from the merged settings while the fullscreen renderer keeps
the last selection. Reloading settings or replacing the session, including
fork and clone, reapplies the merged settings to the renderer. Entering
fullscreen also starts scrolling from the merged settings, while an open
settings list retains its current selection.
The Settings search field supports cursor movement, insertion and deletion
within the query. Cursor movement preserves the selected row. Editing the
query resets selection to the first matching row.

The theme submenu previews the highlighted theme, restores the original on
cancel, and configures either a single theme or separate light/dark themes for
automatic terminal-appearance switching.
The per-model thinking submenu discovers models and their supported levels off
the terminal thread, saves or clears individual overrides, and preserves other
user and trusted-project settings. Changes for the active model update the
session; when an agent run is in progress, they take effect after that run.
While supported levels load, up to 1024 keyboard or paste events are retained
for the level selector; the configured picker cancellation key cancels loading
and discards that typeahead.
Saving a default model writes Pi's `defaultProvider` and literal `defaultModel`
together. If a saved model falls outside a nonempty model scope, it is added to
that scope and to a configured `enabledModels` list. Legacy qualified defaults
without `defaultProvider` are still accepted. When the selected built-in
provider needs a model and no saved, explicit or scoped selection applies,
pi-rs prefers Pi's default model if it is in the effective catalog. It uses
the first available entry when that default is missing. When no model, provider,
endpoint or inline credential is specified and no scope or saved default
selects the model, startup considers authenticated models in Pi's provider
preference order. Automatic selection uses the known catalog and existing
endpoint bindings, without refreshing OAuth or invoking credential commands
to choose a model. Native Ollama remains the fallback when the known catalog
has no authenticated model. Cycling models shows
the selected display name and the active thinking level for reasoning models. Consecutive notices
reuse the trailing status in both fullscreen and regular mode, before it enters
scrollback. The tool-output, thinking-visibility, and thinking-level shortcuts
report the new state using the same status row, as in Pi.
During a streamed prompt, model cycling, the Ctrl+L model picker, and
the /model command can select the model for the next request. Ctrl+S in the
picker also saves the accepted choice as the default. /thinking can select
or save a reasoning level while the prompt streams. These controls acknowledge
a prepared selection without changing the request in flight. A queued follow-up uses the
new route and effort. Cycling models uses the destination's scoped or per-model
thinking level, then the global default, then the current level. The worker
commits the selection before the next request,
or at settlement when the current prompt finishes without a follow-up. pi-rs
uses the accepted model's configured image resize profile for new clipboard
pastes and queued attachments. Regular and fullscreen PTY comparisons against
Pi v1.6.0 held the first model response open while exercising the pickers,
direct commands, and Save as Default. The queued follow-up used the newly
selected model or thinking level, and only saving changed the global default.
Model scopes (`--models` and `enabledModels`) add all available providers that
match an unqualified model ID and warn about the ambiguity. Within a provider,
pi-rs uses the first case-insensitive match in catalog order. For Qwen Token
Plan, an exact spelling takes precedence so a relay can route two IDs that
differ only by case. A literal ID containing glob characters takes precedence
over glob expansion across providers, with an optional thinking suffix applied
to the selected models. Bare partial scope matches are ranked across the
available catalogs. If the winning ID is
shared, all matching providers are included and a warning names them.
The native exact display-name shortcut remains available for scopes.
With no explicit provider or endpoint, a known `--model` ID can select the only
authenticated matching provider across catalogs, including a gateway model
whose literal ID starts with another provider's name. Unqualified partial IDs
and display names also search the known catalogs. Pi ranks whole and partial
display-name matches together. When the matches span providers, configured credentials narrow the matches before Pi's alias and
model ID ordering is applied. A best model ID shared across eligible
providers requires an explicit provider. Bedrock environment
credentials count during provider selection. When no matching provider has
visible credentials, a configured default Bedrock provider can use the SDK
credential chain. An inline key does not
break a tie using stored authentication. Unknown IDs can still select local
or custom models through the native fallback.

| Surface | Implemented in Rust | Remaining work |
| --- | --- | --- |
| Agent runtime | Streaming, ordered tools, cancellation, steering, follow-up, recovery, usage | Provider-specific thinking and complete multimodal event handling |
| Terminal | Default `pi` startup, Unicode multiline editor with word-aware wrapping, visual movement, character jumps and kill ring, text/image clipboard paste, fullscreen transcript search and semantic prompt jumps, configurable scrolling and scrollbar, mouse text selection with clipboard copy, exit transcript or resume hint, prompt history, Markdown, aligned tables, links, syntax highlighting and native Mermaid diagrams, configurable transcript padding and hardware or software cursor, optional regular-screen clear on shrink, tool panels and collapse, visible thinking blocks and model progress, file completion, external editor, user keybindings for editor and selectors, model and thinking default selection, cancel, double-Escape navigation and tree filters | Remaining Markdown and diff layout fidelity, remaining application actions and visual clipping verification in iTerm2 |
| CLI modes | Interactive, `--print`, `--mode json`, `--mode rpc` commands with streamed message, turn, and tool lifecycle events, `--mode acp` ([ACP](acp.md), a pi-rs extension), existing subcommands | Full Pi argument, session response, and event compatibility |
| Local tools | Text and image read, paging, write, batch/legacy exact edits with diff output and file mutation locks, configurable Bash and Windows PowerShell with session metadata and Pi-style exit and truncation text, structured read, search, listing and shell truncation details, grep, find, ls, concurrent user shell and model execution | Complete output/error/truncation parity |
| Sessions | Project-grouped journals, saved working directory, names and labels, searchable resume/tree/fork selectors and toggleable label timestamps, optional model-generated branch summaries, parent-session grouping, independent branch clone, native and upstream JSONL import, HTML/JSONL export, clipboard copy, Radius and GitHub Gist share, compaction, read-only child review | Remaining upstream message variants and display fidelity, remaining tree layout and navigation hooks |
| Model access | Ollama, OpenAI-compatible Chat Completions, OpenAI and Codex Responses, Anthropic Messages, Google Gemini Generate Content, Radius Pi Messages, and Amazon Bedrock Converse streaming. The searchable chat catalog includes pinned first-party and gateway models. Named profiles support model-specific APIs and endpoints, scoped cycling, branch-local model and thinking choices, catalog costs, usage estimates, and retry settings. | Provider-specific transport and configuration limits are recorded in the model checkpoints below. |
| Authentication | Host-supplied tokens, credential commands, endpoint-bound API keys, and Pi-compatible OAuth storage. Native sign-in supports Anthropic, Radius, OpenRouter, ChatGPT, OpenAI Codex, GitHub Copilot, Kimi Code, Meta, and xAI. Expiring subscription credentials can refresh or mint a replacement key when the provider supports it. | Live sign-in, refresh, and inference coverage is recorded in each provider checkpoint. |
| Native extensions | Rust tool, prompt input, direct process execution, command-created branch-local custom entries and model-context messages, durable custom messages from native tools and supported callbacks during runs or while idle, user-shell result replacement and streaming operations, in-process shell spawn hooks, injectable model read, write, edit, shell, grep, find and ls operations, model and thinking selection, context and full-system context hooks, policy, command, state/migration, compaction, resource discovery and agent/turn lifecycle hooks; standard notes/TODO/plan/review; separately built executable loading, typed command-line flags, scaffolding and native package distribution; correlated dialogs, notifications, status, editor access, positioned static and dynamic widgets, styled modal components and custom message and entry renderers | Remaining Pi events and selection paths, custom entries and messages from all callbacks, other renderers, resource provenance in other surfaces and general component render callbacks |
| Project resources | Hierarchical AGENTS/CLAUDE and override files, trust persistence and prompt, user/trusted-project settings, skills discovery and forced invocation, argument-aware prompt templates, package resources and reload | Complete settings editor UI and remaining validation diagnostics |
| MCP | Existing AIP read-only Linear host integration; local MCP stdio and streamable HTTP clients; user/trusted-project configuration; namespaced tools, resources, URI templates and prompts with per-server resource pagination; deferred tool discovery, codemode exposure and task polling; environment/command credentials; OAuth PKCE login/logout, private credential persistence, refresh, first-use consent, configured clients and interactive scope upgrades; automatic selection of configured hosted client metadata; add/remove/list commands; tool catalog notifications; per-request model-provider bearer forwarding | Live acceptance with a hosted pi-rs client identity |
| Codemode | Bounded QuickJS execution, journaled native tool calls, parallel reads, transactional branch-local store, discovery, text/image output and console capture, classifier and image model calls via System One and OpenRouter, catalog and durable usage | Additional non-chat provider APIs, complete chat-model catalog, provider retries and remaining execution-limit fidelity |
| Themes | Pi theme schema, system/dark/light themes, indexed/hex/OKHSL/OKLCH colors, variables, user and trusted-project loading, `/theme`, `/reload`, live custom-file reload and VT appearance notifications on Unix and Windows | Real Windows Terminal acceptance and remaining palette synchronization |
| SDK | Public Rust agent/session/model/tool/extension interfaces, owned session builder, exact-identity model catalog and recovery, client factories with granted `models.json` routes and `auth.json` API keys, offline model availability and host-driven catalog rebuilds, local and remote coding/read-only tool factories, host-granted prompt, context, skill, template, theme and package snapshots, host-approved local/Git/Cargo package preparation and idle registry/resource reload with provenance, extension composition, controls, bounded subscriptions for run settlement, streaming content, tool calls and progress, compaction and retry events, in-memory/persistent forks, JSONL export, compaction, idle custom-message turn triggering and lifecycle shutdown. [Embedding guide](sdk-embedding.md) | Hosts supply settings and initiate package discovery, installation, and reload. OAuth acquisition and refresh stay with the host. npm sources are unsupported. Full Pi SDK API and event coverage remains open. |
| Browser SDK | Experimental Rust `AgentSession` with text and image prompts via a Fetch gateway or host-supplied session adapter; Web Locks and localStorage recovery; live gateway events; tree navigation, labels, summaries and forks; host tool callbacks with text and image results | Native tools and extensions, built-in provider clients, live-provider acceptance and broader browser coverage |
| Packages | Native Cargo/git/local install, remove, update, list, per-source build cache, dependency builds and filtered resources | Remaining native source/filter edge cases |

Package list emits native JSON events for every configured entry in user then
trusted-project order, including duplicates, with `scope` and `filtered` fields.
Transient `-e` sources are excluded, as in Pi's configured-package list.
A failed remote package install during startup or reload emits a diagnostic
and allows the session to continue, including for transient `-e` sources.
A failed transient refresh reuses its cached package when available.
Explicit install and update commands propagate the failure. Standalone Radius
share preparation requires a complete runtime, and uncached local `-e`
sources still require successful native validation.


Local package `file://` sources ignore URL query and fragment components and
reject malformed path escapes and encoded separators, as Pi does.

ChatGPT plan credentials respect `auth check --no-refresh` and the explicit
minimum lifetime for bearer-token export. A refreshed credential is saved
before a short lifetime is reported, preserving refresh-token rotation. In a
live check with an expired saved credential, an instrumented local build marked
its own successful refresh persistence before returning `READY` from a text
inference. The saved access and refresh values both changed and the expiry was
in the future afterward. The probe preserved credentials on authorization
failure; its successful refresh path was otherwise unchanged. New-account
browser login, other account configurations and broader live acceptance remain
open.
The ChatGPT plan can also use Pi's flat OAuth entries in `auth.json`. Refresh
preserves Pi's field names, millisecond expiry and rotated token, without
creating a native account record. If Pi refreshes that same account while
pi-rs waits for the auth lock, pi-rs reuses the currently stored token when
its lifetime is sufficient. Saved plan credentials are bound to OpenAI's
official endpoint. Live refresh of an imported Pi entry is unverified.

`pi mcp add` accepts stdio commands with or without a preceding `--`.
pi-rs passes the arguments after the executable verbatim, including a
literal `--` immediately after it. The command accepts `--cwd` for stdio
servers, repeated `--header` for HTTP servers, and `--description` for
either transport. HTTP headers can be combined
with `--bearer-token-env-var` unless an Authorization header is already present.
`--env` is restricted to stdio and requires nonempty names; bearer-token
environment variables apply to HTTP servers.
HTTP `mcp add` also accepts `--oauth-client-id`, `--oauth-client-secret`,
`--oauth-callback-port`, `--oauth-client-name`, and
`--oauth-client-registration`. pi-rs requires a client ID when a client secret
is supplied and disallows mixing OAuth settings with an Authorization header.
The secret option is saved as supplied in `mcp.json`. Quote a reference such
as `'${CLIENT_SECRET}'` or use `!command` to resolve the secret during login
without storing its value in that configuration file.

Local package sources expand `~` using a nonempty `HOME` or the platform
home-directory fallback, including `~` on Windows. On Unix an explicitly
empty `HOME` remains empty. Relative home values resolve from the source
settings scope, matching Pi. On Windows, local package sources and resource
filters accept Git Bash/MSYS, Cygwin, and WSL drive spellings such as `/c/...`,
`/cygdrive/c/...`, and `/mnt/c/...`.

Package resource filters expand home-relative paths and local `file://` URLs
before matching, including exact `+` and `-` overrides, as in upstream Pi.
Positive extglobs such as `prompts/@(review|triage).md` work in package filters
for bounded ASCII patterns and paths. Each hidden component requires a literal
leading dot in the matching branch. A manifest exclusion such as
`!bin/.@(restored|other)` can exclude an explicitly listed hidden executable.
The manifest override `+bin/.restored` restores it at its source position
during default loading and at the end of the manifest list when extension
settings filters are present. Package settings filters also support a single
negated group with literal alternatives and a supported suffix, such as
`prompts/!(review|triage).md`. Exact path and
force-inclusion rules still apply. With `autoload: false`, a path takes its
position from the first matching pattern and its enabled state from the
last matching pattern. Unmatched paths remain available to a lower-scope
declaration, matching Pi's ordered package delta.

An invalid file URL in a package settings filter reports an error when
reached against an available native or Pi manifest diagnostic candidate. For a local directory
package it stops the current declaration at that resource type, retaining
earlier resources and processing later declarations. Remote errors propagate.
Startup theme discovery uses cached candidates when available. Single-file
sources load only the selected executable and bypass package filters, as in Pi;
the native executable must pass protocol validation. Other resource filter
paths still treat invalid URLs as non-matches.
Pi-only extensions, skills and prompts are scanned only for filter diagnostics;
they are not loaded as native resources. Diagnostic scans are bounded and fall
back to native candidates on cycles, excessive traversal, unsafe ignore files,
unsupported absolute/parent globs, potentially traversed directory symlinks,
or unsupported
extglob forms. Diagnostic
extglob discovery supports bounded ASCII positive groups and a single negated
group with literal alternatives and a supported suffix; complex negation,
suffixes ending in wildcards, extglob overrides, non-ASCII
paths, and combinations with classes, braces, or globstars fall back, so errors
can still be missed in those
cases. Package resources are evaluated in settings order, with project sources
first.

Diagnostic manifest globs expand bounded numeric and same-case ASCII letter
brace ranges, including descending ranges, signed steps and padded numbers,
and include the starting directory for a trailing directory globstar. Complex,
invalid or oversized brace expansions fall back to native candidates.

Pi JSONL imports retain a UUID session ID through native export and reopen,
including for model request affinity. Pi also permits non-UUID custom IDs;
custom IDs are preserved across native export and reopen and used for
model request and cache warming affinity. A separate internal UUID continues to
identify sessions for existing SDKs and hosts; forks receive a fresh UUID and
external ID. RPC state, session statistics, resume search, share headers and
model-shell metadata project the external ID. Empty IDs omit affinity headers.
Nonempty IDs use Fetch-compatible Latin-1
header bytes and whitespace normalization. Unrepresentable or invalid values
fail before dispatch when an affinity default is needed; explicit headers win
without validating an unused default. An ID containing NUL is omitted from the
child process environment. Internal UUIDs remain accepted for native session
lookup.
The read-only importer skips malformed JSON lines and falsy JSON values
(`null`, `false`, zero, and the empty string) when the first truthy entry is
a Pi session header with a string ID. Session ID lookup uses the same rule
within its existing scan limit.
Invalid UTF-8 in Pi sources is decoded with replacement characters before
parsing each line. Native import requires valid UTF-8, JSON, and journal records.
`--continue` selects an existing native journal without a host binding.
Pi imports retain their entry-size, version, and reference validation.
[Pinned Pi JSONL parser](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/session-manager.ts#L619-L688)

Fullscreen selector lists accept mouse wheel navigation and click selection,
including settings and scoped models. Dragging does not activate an item and
mouse interaction preserves theme previews and keyboard remapping.

Input hooks identify command-line print and JSON prompts as `interactive`, as
Pi does, while RPC and extension-originated submissions retain their own source.
Pi-style `--mode json` emits the session header and agent events without an
additional native `answer` record; native `run` output retains that record.
Committed custom entries from `session_start` emit `entry_appended` after the
header, as each append commits, with one event per entry. Lifecycle errors
go to stderr. Existing session entries and shutdown entries stay out of the
JSON lifecycle stream.
[Upstream JSON startup ordering](https://github.com/earendil-works/pi/blob/496964a41c7ae7b47de8ba9a5b6333b64b538b70/packages/coding-agent/test/suite/print-mode-session-start-events.test.ts)
An input hook failure is reported without discarding earlier transformations or
preventing later hooks from processing the input. Invalid replacement images
still fail validation before submission.

Known text-only chat models receive Pi's image-omission placeholders for user
and tool images. Unknown model capabilities leave image handling to the
provider, and the explicit image-blocking setting retains precedence.
Local image reads report `details.imageUnsupportedByModel` in JSON and RPC
when the selected model cannot receive an image. The terminal displays the
warning in collapsed and expanded results, as in Pi 1.6.0. The saved result
retains the image for a later vision model, and the warning stays out of
model-facing text. The SDK's boolean image-support option retains its text-note
behavior for existing callers.

OpenAI Responses `max_output_tokens` incomplete events preserve the streamed
partial response and report the `length` finish reason. Across model providers,
tool calls in a length-limited response are never executed. When a recoverable
length stop has an older prefix to compact, native omits the attempt and tries
one compact-and-retry recovery; otherwise, it records failed tool results and
the model may request the tools again. Other incomplete reasons remain errors.
Truncated compaction and branch summaries are rejected before changing the
conversation branch.
Model-generated compaction summaries include Pi-style `read-files` and
`modified-files` sections for projected `read`, `write`, and `edit` calls in
the summarized prefix, including native nested calls and Pi JSONL
`toolResult.nestedCalls` from verified imports of visible tool results,
including results kept by a prior compaction, even when a later edit omits
the compacted-away assistant.
Only nested calls with a recorded, nonempty string `arguments.path` contribute,
regardless of the completeness flag or call status. Modified files are
excluded from the read-only list. Paths are deduplicated and sorted using
JavaScript string order. Verified nested calls on attributable and
unattributed Pi tool results contribute file paths as historical metadata.
Unattributed results keep their historical label. Compaction uses their
nested paths solely for the file lists. Manual compaction verifies the selected
import conversions before extension migration for both generated and
caller-supplied summaries. A Pi session header identifies imported history.
In a native session, a standalone Pi source beside a native result is
unverified metadata. The generated file lists are retained as compaction
`details` on metadata-capable stores and carried forward across compactions.
Caller-supplied summary text is preserved subject to legacy compaction hooks.
Extension-provided summaries and their details are preserved as supplied.
If appending the complete file listing would exceed the native 64 KiB summary
limit, native omits the listing from the summary but retains it in `details`
on metadata-capable stores. Generated file details are bounded to at most 4 MiB
of encoded JSON, using the actual encoded record envelope to honor the active
store's record limit; modified files are retained first. If entries do not fit, the native metadata carries
`nativeFileDetailsTruncated: true` across reopen and later compactions. Pi's
projected `details` contains only the retained paths. A legacy hook that edits a generated summary retains
the native file history across journal reopen; Pi exports still expose it as a
hook-originated compaction.
For the Cerebras Chat Completions provider, a fully received, empty HTTP 400
response is treated as context overflow, matching Pi's bodyless-error rule.
Other providers and nonempty 400 bodies retain their normal classification;
incomplete or timed-out bodies do not qualify as empty. Existing HTTP 413
handling is unchanged.
Native extensions can opt into a pre-summary compaction hook for manual,
threshold, and supported overflow compaction. A supplied summary bypasses the summary model, carries
optional details and usage into the journal, and emits the normal lifecycle
notification; cancellation leaves the branch unchanged. The Durable Rust host
exposes input kind and data on the selected user occurrences in
`before_compact`. The default summary request uses the model-visible content.
Executable extensions negotiate this hook before receiving the new request. Existing post-summary
compaction hooks continue to run. The detailed compaction lifecycle callback and
negotiated executable protocol carry the `overflow` trigger; legacy lifecycle
callbacks receive `threshold` so their closed Rust enum remains source compatible.
An extension-provided summary does not consume
a model request, so threshold compaction can use it even when only the turn's
final model request remains. A declined optional hook preserves that request and
does not emit a failed-compaction event. Unlike Pi, the native hook must retain at
least the prepared recent context and uses native numeric journal IDs; cuts that
split a user message from its legacy image records or a tool call from its
result are rejected. Later legacy hook changes can retain more history, but
cannot move an extension-provided boundary forward. Native summary size and
timeout limits still apply. Custom `SessionStore` implementations that do not
support atomic record metadata reject new pre-summary extension compactions
rather than silently dropping their metadata. Legacy compaction hooks continue
to work on those stores with their previous metadata-free behavior.
An unsupported metadata append is rejected before any write, so the existing
session remains usable. When a completed model summary is recovered, usage is
settled with its original request ID and metadata before compaction is committed;
the host must make settlement idempotent per request ID. A failed settlement
leaves the summary available for retry instead of silently closing the run.
SDK `resume()` also finds a recoverable summary on the latest branch run after
reopening, and resumes that run instead of starting an unrelated one. It also
recognizes interrupted compaction markers before a summary is complete, and
recognizes a durable overflow or length stop before its marker is written. It
restores the branch model before checking the interrupted request's model and
its recorded provider. A temporary trigger branch is resumed through its
recorded handoff before queued triggers on the selected branch run.
Queued steering and other deferred context are held until interrupted
compaction is resolved; an unresolved request leaves them queued.
SDK recovery defers session-start callbacks until recovery succeeds. It
settles known and unconfirmed usage on the recorded physical route or the
restored model before requiring reconciliation for an interrupted extension
callback or an incompatible extension configuration. A compatible saved
summary can be reused before post-summary hooks start. For an in-flight
silent-overflow summary on a temporary trigger branch, recovery can settle
usage and record the skip before callbacks run. An interrupted hard-overflow
summary request is settled as unconfirmed before reconciliation and is
never automatically resent.
Public startup and prompt paths also reject an unresolved recovery before
callbacks or queued triggers run. For an ambiguous silent-overflow summary,
resume retains the answer, settles any started summary request as unconfirmed
when its outcome is unknown, and records a durable skip before accepting more
work. Failed settlement leaves recovery pending for retry.
The low-level agent similarly rejects a new run or direct queued-input
delivery until the interrupted run has been resumed or reconciled.
Ordinary silent-summary model or budget failures also record the skip before
returning the answer. A saved summary's incurred usage is settled even when
the restored run budget prevents further work.
Saved summary usage is settled even when current request limits or the
auto-compaction setting prevent replay. A run-wide SDK abort during a temporary
trigger's silent summary settles the request and records the compaction skip
even when the settled usage exceeds the output allowance. The saved answer
stays on the trigger branch. If settlement fails, `resume()` retries it on
that branch, including after an explicit checkout of the cancelled child,
and returns cancellation after recording the skip. The trigger stays
cancelled. Cancellation during a silent summary on the selected branch
leaves its durable operation available for recovery.
Explicit overflow recovery also settles durable failed, cancelled, truncated,
empty, or oversized summary completions before deciding whether they can be
reused; uncertain work still requires reconciliation rather than a resend.
Saved silent-overflow recovery runs before checking the current auto-compaction
setting or model window. A resumed run restores request and output limits from
its journal. Missing or unconfirmed usage reserves the request's full output
allowance, except for unconfirmed failures with a validated response retry
marker. A replayed reply or summary is charged once.
If cancellation arrives before silent recovery begins, it returns cancellation
without delivering queued steering or marking the saved operation complete.
Overflow recovery remains partial: when an
interrupted operation may have invoked an extension hook or sent an unconfirmed
summary request, native does not repeat the ambiguous operation. Retry-required
recovery reports that reconciliation is needed; for a completed silent-overflow
answer, native preserves the answer and skips the ambiguous compaction. An
automatic reconciliation workflow, full Pi preparation payload and all
provider overflow classifications remain gaps.

Native extensions can opt into tool execution start, update and end events,
including nested call ancestry, partial results, final outcomes and elapsed
execution time. Rust tools with a host can emit bounded progress while running;
the built-in shell tool emits bounded cumulative output updates. Other built-in
tool progress and completion-order notifications remain open.

### Azure OpenAI checkpoint

Azure exposes the 48 chat models from Pi AI v1.6.0 and chooses Responses or
Chat Completions per model. Catalog pricing includes the long-context tier
above 272,000 input tokens where the Pi catalog declares it. Configure the account with `AZURE_OPENAI_BASE_URL`
or `AZURE_OPENAI_RESOURCE_NAME` and authenticate with `AZURE_OPENAI_API_KEY`
or a saved key. An explicit `models.json` provider base URL takes precedence
over the environment. `AZURE_OPENAI_API_VERSION` configures the Responses
query parameter, and `AZURE_OPENAI_DEPLOYMENT_NAME_MAP` replaces the wire
model name while preserving the catalog ID. Responses uses an `api-key`
header. For Chat Completions, Pi 1.6 sends the API key as `Authorization: Bearer`
to `/openai/v1/chat/completions`. This is an accepted Azure v1 authentication
form for Foundry models. [Microsoft Foundry endpoint authentication](https://learn.microsoft.com/en-us/azure/ai-studio/ai-services/concepts/endpoints).
Model discovery on named Responses relays uses the same API key, version
and URL prefix. A positive output budget under 16 tokens ends the run before
an Azure Responses request is sent. The bundled
o-series entries support low, medium and high effort. Named Azure relays
inherit the bundled effort map for matching model IDs unless configured with
their own. Azure reasoning models without either map, including Daybreak, use
Pi's default off, minimal, low, medium and high levels. With thinking off and no
explicit model mapping, the original GPT-5 reasoning models and o-series
leave effort unset so Azure can apply its default. This differs from Pi's
`none` fallback and follows [Azure's model support documentation](https://learn.microsoft.com/en-us/azure/foundry/openai/how-to/reasoning).
Live Azure inference has not been verified.

### Meta Responses API-key checkpoint

The `meta` provider includes Pi 1.6.0's seven Muse models. Muse Ember supports
images, reasoning through `max`, up to 524,288 output tokens and catalog
pricing tiers above 200,000 input tokens. The provider uses the Responses
adapter and `META_API_KEY` on the official endpoint. Saved and configured
credentials retain precedence and remain bound to their endpoint. Existing
Pi-compatible Meta subscription OAuth credentials can supply the inference key;
when it expires or has less than five minutes remaining, the identity token is
used only at Meta's fixed key-mint endpoint, and the new 24-hour key is stored
under the auth lock. Concurrent refreshes recheck the stored expiry. OAuth
credentials are accepted only for the official Meta Responses endpoint, and
redirects are disabled for the mint request. `/login meta` starts Meta's
device flow, displays the verification URL and code, and saves credentials
only after key minting succeeds; `/login meta api-key` retains manual API-key
entry. Device and mint destinations are fixed, redirects are disabled, and a
changed credential aborts the final save. Verification links must use HTTPS;
unlike Pi, HTTP verification links are rejected. Live Meta account login,
key minting and inference have not been verified.

### xAI Responses checkpoint

The native xAI provider uses the pinned Pi Responses catalog and
`XAI_API_KEY`, with model-specific thinking levels and a provider identity
separate from OpenAI and ChatGPT. `/login xai` and `pi login xai` also support
Pi's xAI subscription device authorization, pending and slow-down polling,
Pi-compatible credentials, five-minute expiry skew, and refresh-token rotation.
The terminal's device-code prompt can open the verification URL and copy the
code on confirmation while polling continues; cancellation discards the action.
`/login xai api-key` retains manual API-key entry. OAuth credentials are accepted
only for the official xAI Responses endpoint; token requests use the fixed xAI
authorization host, disable redirects, and never print response bodies. Refresh
is serialized and persisted even if the requesting task is cancelled. The
terminal retains an in-progress credential commit when cancellation arrives.
The adapter supports streamed Responses events and tool calls through the shared
Responses implementation. Loopback fixtures do not replace live login, refresh,
or inference acceptance with an xAI subscription.

### Qwen Token Plan checkpoint

The four Qwen Token Plan catalogs follow [Pi's selection rules](https://github.com/earendil-works/pi/blob/e679abd353e314fbc393b855faf21b36a4f2dbb1/packages/ai/catalog/providers/qwen-token-plan.ts)
with the December 15, 2026 models.dev v2 snapshot. Each Team region lists
19 chat models and each Individual region lists 13, including `qwen4-max`.
If a saved default names the retired `qwen4-max-preview`, or a Team model
removed in this snapshot, startup selects an available model on an official
endpoint. On a custom relay, startup, RPC `new_session`, and session resume
use the same catalog rule for saved bundled and retired IDs, including a
previously advertised spelling of a bundled ID. The exact saved ID takes
precedence. A single case-insensitive match on the same route
supplies the request spelling. If a confirmed list has no exact match and
the folded spelling is absent or ambiguous, selection falls back to an
available model or reports that none is available. An exact scoped ID can
select a specific advertised variant.
If discovery fails before a list has been confirmed, the saved ID and its
settings remain available. The list governs the provider's URL and
authorization. A model-specific route or authorization in `modelOverrides`
can keep the saved ID available independently.

Saving a relay selection as the default stores its original ID. A session
also records the selected ID and thinking level. Resume checks that
selection against the relay catalog when probes are allowed, including when
the previous request used a different model or a different spelling. On the
same relay route, overrides for the advertised ID take precedence field by
field, with the saved ID supplying missing model metadata. Request headers
and credentials follow the advertised ID's route. For an imported Pi branch,
pi-rs records the saved ID and thinking level before requesting a reply
through the relay alias. Later resumes can
resolve the current relay spelling and reuse the saved ID's overrides. A
thinking level change during a request in interactive or RPC mode preserves
the saved ID even if the request fails
before recording an assistant reply. Image resizing and tool execution keep
using the advertised model's effective settings. When
the history has no recorded thinking level, restoration can use the saved
model's configured level. Explicit RPC
selection uses the advertised ID's
own settings. A scope that excludes the saved model can select another model.
When a confirmed Qwen relay listing drops the implicit provider default,
startup and RPC `new_session` select an available scoped model or fall back
to the provider's relay catalog. If the listing supplies a single spelling of
the implicit default on the same route, requests use that spelling and retain
the original model's settings as a fallback. Before a list is confirmed, startup
can still use the bundled default. An explicit `--model` keeps its selection.
Code Mode reports the selected relay model's input types and limits using
the same route as inference, including after a live model switch. When the
terminal switches to a model with updated OpenRouter limits, Code Mode uses
the captured limits once the worker applies the selection.
RPC `new_session` uses
the latest successful relay catalog discovered by `set_model` or
`get_available_models` within the same workspace, endpoint, and model,
authentication, and proxy configuration. Reloading changed model or
authentication configuration, including an API key change at the same URL,
invalidates the old list and its advertised spelling. Changing `httpProxy`
also invalidates the previous catalog, including when switching to a session
in the same directory. The next session selection fetches a fresh list when
it needs that relay, and earlier lookups cannot publish against the changed
configuration. Scoped cycling in the terminal and RPC skips models absent
from the latest applicable Qwen relay or Ollama listing, including bundled
models. A transient lookup failure keeps the last confirmed list. Without a confirmed
list, cycling uses the scope resolved from configured and bundled models.
Cycling in either direction follows scope order and stays on the current
model when it is the sole candidate. If a Qwen relay lists one matching ID
with different casing, cycling uses that spelling when both IDs share the
listing's route. The scope position and thinking suffix still apply. An exact
model ID ending in `:low` remains distinct from a thinking suffix on a
different choice. As in [Pi's scoped cycling](https://github.com/earendil-works/pi/blob/1611429a23604ce4db5ec4c977dfbd5397b528c1/packages/coding-agent/src/core/agent-session.ts#L2820-L2832),
refreshing the list filters the resolved scope. A suffix that was resolved
as a thinking level does not become part of a different model's ID when
that ID appears in a later listing. The advertised ID's settings
take precedence, with the original ID's settings as a fallback. When a live
selection takes effect, image reads and queued images use that selection's
resize limits during the same run. An explicit selection clears the alias.
A model definition in `models.json` or a model-specific endpoint or
authorization keeps the scoped choice available. A literal scoped ID can
select a retired model whose authorization comes from `modelOverrides`.
If the relay confirms retirement, the first available scoped model takes
precedence over the provider fallback. A literal ID in `--models` or
`enabledModels` can select its configured model-specific URL and settings.
Literal matching prefers the exact spelling and accepts a case-insensitive
match when no exact spelling exists. At startup and in RPC `new_session`,
an exact ID advertised by the relay uses its own URL and settings, even if a
differently cased configured model has a separate URL and the relay advertises
only one spelling. The automatic relay fallback uses the provider URL and
authorization.
When discovery remains unavailable, RPC `set_model` can return to a retired
relay model retained at startup or in the scope.
Retired IDs used on custom relays keep their previous request and thinking
settings. At startup and in RPC `new_session`, Pi's thinking-level clamp
selects the first supported higher level when the requested level is
unavailable, then searches lower levels if needed. For the retired
`qwen4-max-preview` on a custom relay, a saved per-model `high` becomes
`xhigh` and a scoped `:low` remains `low`. Model listings show the relay
compatibility metadata for advertised retired IDs without adding entries.
For scoped discovery on a custom Qwen relay, `--model provider/id` looks for
both the short `id` and the literal `provider/id`, with exact matches taking
precedence over case-insensitive matches. A matching configured model or
known ID with model overrides keeps its request settings.
Metadata-only `modelOverrides` entries refine request settings for the exact
selected ID. When selection finds a retired ID in the relay catalog, it uses
the advertised spelling. Overrides that supply model-specific authorization
can also identify a separate route.
An exact advertised spelling uses its own settings even when a differently
cased configured model uses the same URL. An exact bundled ID keeps its URL
and request settings when discovery fails or a differently cased definition
uses another route. A single advertised alias can provide the relay spelling
for a bundled ID on the same route. The selection keeps the bundled limits
and capabilities, and the session records the original ID so a resume can
resolve the current relay spelling. If a scoped `--model` uses the relay's
catalog at startup, a session switch or `new_session` can refresh its spelling
on the original endpoint. A proxy change triggers this lookup even if the
model scope names only other providers. The original ID is used when the
list has that exact spelling or offers no unique match on the same route.
A case-insensitive configured match has precedence over the advertised
spelling when both use the same route.
An explicitly supplied retired ID keeps its command-line spelling when neither
form matches a configured model, an advertised model, or an override with
model-specific authorization. Model overrides and per-model thinking settings
apply to the selected ID. If a retired short ID resolves to a differently
cased spelling on the same relay route, session refresh matches against the
original command-line spelling. Request metadata follows the exact ID
selected for each request.
For a reference without an exact match, conflicting endpoints or authorization,
including authorization from `modelOverrides`, require an exact model ID.
Multiple configured or advertised spellings also require an exact ID. The
CLI supports partial IDs and display names after checking literal IDs. If the
complete reference has no match, a valid thinking suffix is parsed and the
same lookup runs on the base ID. If neither ID resolves on a Qwen relay,
[Pi’s custom model fallback](https://github.com/earendil-works/pi/blob/1611429a23604ce4db5ec4c977dfbd5397b528c1/packages/coding-agent/src/core/model-resolver.ts#L513-L518)
keeps the suffix in the model ID when `--thinking` is explicit. For example,
`--model relay-only:low --thinking off` sends `relay-only:low`. Omitting
`--thinking` sends `relay-only` and requests `low`.
These rules also apply with an explicit `--provider`. The explicit
`--endpoint` flag takes precedence over model URLs. A CLI key is bound to
the resolved endpoint before discovery and is held back while the route is
ambiguous.
User catalog entries keep their configured IDs. The international providers
default to QwenCloud, and the China providers default
to Qianwen AI Platform. Both regions still recognize their former Aliyun host
when explicitly configured. An API key saved with an endpoint stays scoped to
that endpoint. A Pi auth entry without an endpoint follows the named provider's official
routes.

The Team providers prefer `QWEN_TOKEN_PLAN_TEAM_API_KEY` and
`QWEN_TOKEN_PLAN_TEAM_CN_API_KEY`. The Individual providers prefer
`QWEN_TOKEN_PLAN_INDIVIDUAL_API_KEY` and
`QWEN_TOKEN_PLAN_INDIVIDUAL_CN_API_KEY`. Each also accepts its region's
original variable as a fallback. Chat requests keep the system role and use
Qwen's `enable_thinking` switch, with `reasoning_effort` where the selected
model supports it. Models with a separate toggle can turn thinking off
even when the effort list omits `none`. Qwen 3.6 and 3.7 use
`thinking_budget` when thinking is enabled, leaving room for the answer.
Effort models omit the budget field. Kimi models without a bounded budget
range also omit the field.
For models declaring strict-mode support, unconstrained and preferred fallback
tools use `strict: false`, while successfully prepared strict tools use
`strict: true` with the transformed schema.
Loopback CLI coverage does not replace live Token Plan acceptance.

### Xiaomi MiMo checkpoint

Xiaomi's pay-as-you-go endpoint and its China, Amsterdam and Singapore token
plan endpoints use distinct Pi v1.5.0 catalogs and credentials. Their chat
requests use enabled/disabled thinking and replay reasoning content through
tool turns. Loopback CLI coverage does not replace live Xiaomi acceptance.

### Ant Ling API key checkpoint

The [bundled Ant Ling entries](../crates/coding-agent/assets/builtin-chat-models.json#L464)
were generated from the five Ling 3.x models in the `bailing` provider snapshot
of the [models.dev API](https://models.dev/api.json). The
[Pi generator at `db79712854`](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/ai/catalog/providers/ant-ling.ts)
reads that provider and maps reasoning to a binary toggle. The
[published catalog revision pinned by that commit](https://pi.dev/api/models/revisions/sha256-57ce6dc1e9af675259fcdf681bc08deedb0a5f8daf9b16d2eaf596849b864b65?types=chat,image,classifier)
still contains `Ling-2.6-1T`, `Ling-2.6-flash`, and `Ring-2.6-1T` with the old
`ant-ling` format. In that published snapshot only Ring reports reasoning,
with `high` and `xhigh` levels.

The [Pi startup resolver](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/model-resolver.ts)
prefers `Ling-3.1-flash` for Ant Ling and falls back through authenticated
models when a saved default is missing. pi-rs applies that fallback to those
three former bundled IDs when absent from the effective catalog, without
rewriting settings. Explicit model selections and custom model entries take
precedence. The resolver also prefers `@cf/zai-org/glm-5.3` for Workers AI and
`workers-ai/@cf/zai-org/glm-5.3` for AI Gateway.

The official chat endpoint uses `ANT_LING_API_KEY` and accepts `thinking.type`
set to `enabled` or `disabled`. Following
[Pi's startup clamp](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/sdk.ts#L269-L277),
an omitted thinking level starts at `medium` and clamps to `high` for the bundled
models. The alternative level is `off`, and legacy custom
`thinkingFormat: ant-ling` uses the same wire toggle. Live acceptance with an Ant
Ling account remains open.

### Baseten decision models

Codemode exposes Baseten's bison-1, groundhog-1, elephant-1, mammoth-1,
and joey-1 as classifiers through `models.classify()`. Their
`decision-models/baseten-…-latest` IDs use
`https://inference.baseten.co/v1/systemone` and `BASETEN_API_KEY` or the saved
official Baseten provider key. Images go into the request state as data URLs
without the TypeSafe opt-in header. Custom endpoints retain the wire format
and require credentials scoped to their own route. Without a provider
`baseUrl`, a single URL explicitly shared by all configured models binds the
provider key and headers to the matching chat, classifier, and image routes.
When model-level URLs are used, differing URLs or an omitted URL leave the
shared credentials unbound. Official Baseten routes can still use
`BASETEN_API_KEY`.

The entries follow [Pi commit `1a6fcaeb09`](https://github.com/earendil-works/pi/commit/1a6fcaeb09e7f809daa6f35855515780cd24239f)
and the [published Pi classifier catalog revision](https://pi.dev/api/models/revisions/sha256-3eedf0d8fcb16b2b3ef4ff8ac176e96daff98e9260638841025afbd5b020eb3a?types=classifier).
Bison has a 135,168-token input window. The other four have 16,384-token
input windows.

### OpenCode Zen and Go

The pinned Pi CLI defaults to Kimi K2.6 for Zen and Kimi K3 for Go.
Codemode exposes `jev-1.14`, `gemini-decision-1`, and
`gpt-6-luna-decision` for both providers. Zen also exposes `jev-1.13` and
`jev-1.13-free` with 64,000-token context windows. All eight entries accept
text and images and use `OPENCODE_API_KEY` on their respective System One
endpoints. Images travel as data URLs in the state without the TypeSafe image
opt-in header. Gemini Decision 1 preserves MIME types in mixed requests with
PNG, JPEG, WebP, HEIC, HEIF, GIF, BMP, and TIFF images. Go requests use the Go
subscription endpoint. When model-level URLs identify a single custom Go
endpoint, configured provider keys and headers
stay bound to it. The environment key applies to the official endpoint.
The bundled metadata follows [Pi commit `f6b8d974f`](https://github.com/earendil-works/pi/commit/f6b8d974f)
and its [models.dev v2 catalog source](https://models.dev/experimental/v2.0/api.json).

OpenCode Zen and Go expose 83 and 34 bundled chat models, respectively,
using `OPENCODE_API_KEY`. The model selects the Messages, Gemini, Chat
Completions or Responses route. Session requests include `x-opencode-session`
unless configuration supplies the header explicitly. Endpointless saved keys
apply to the official routes for the corresponding provider. Gemini prepared
requests also accept an empty tool list. Zen's Gemini 4 Hydrogen and Neon
send the documented `XHIGH` level when selected. Pi v1.6.0 publishes that
catalog mapping but its Google client rejects it before sending a request.
Zen and Go use per-reply effort on
the Anthropic models marked `supportsMidConvoEffort` in that catalog. Native
requests include Anthropic's thinking block binding with
`prefix_mismatch_behavior: drop_block`. Live inference with a Zen or Go
account has not been verified.

### Vercel AI Gateway checkpoint

Vercel AI Gateway exposes 309 bundled chat models using
`AI_GATEWAY_API_KEY`, including the Claude Fable 5.2 variants and updated
model prices and limits. Model-specific reasoning and empty-signature rules
apply on the Messages route. Messages accepts configured per-model
temperature when the model supports it, thinking is disabled or absent, and
the route does not manage effort through the transcript. Its 28 bundled
System One classifier entries use endpoint-scoped credentials and are
available to Codemode. Live Vercel authentication and inference were unverified.

### Mistral checkpoint

Mistral exposes 35 bundled chat models using `MISTRAL_API_KEY` and the
`mistral-conversations` transport. The bundled default is
`mistral-medium-latest`, matching the pinned Pi startup preference. An
explicit or saved model still takes precedence. DeepSeek V4.1 Flash 1017 supports images
with the catalog's resize limits. Ministral 3 3B has a 131,072-token output
limit. Mistral Large (latest) uses the updated pricing and a 1,048,576-token
context window with low, medium, and high reasoning effort. The transport
sends each model's reasoning control,
replays streamed thinking and text on the same route, and pads short tool ID
hashes to nine characters for [Mistral's validator](https://github.com/mistralai/mistral-common/blob/main/src/mistral_common/protocol/instruct/validator.py).
Tool errors and supported images are encoded in the tool message. In a
session, routing and cache hints include `x-affinity` and
`prompt_cache_key`. Parallel continuations need a tool ID or index when the
stream does not uniquely identify the target call. Live Mistral account
inference has not been verified.
 Streams that omit both the
tool index and call ID are rejected when multiple invocations fit the same
fragments.

### Kimi Code API key checkpoint

The native `kimi-coding` provider uses Pi's coding endpoint, `KIMI_API_KEY`,
and the six Pi 1.6 Kimi chat models. K3, K3.1 Pro and K3.1 Pro HighSpeed
advertise a 1,048,576-token output limit, and K3 256K advertises 262,144.
Image limits, prices, context windows and reasoning settings remain
model-specific. The high-speed coding model uses its DeepSeek-style thinking
switch. Subscription OAuth supports device login, refresh, and Pi-compatible
credential storage. A caller can wait for refresh for up to Pi's 15-second
deadline. After the deadline the worker cannot start a new attempt. An admitted
request can still persist a rotated credential after timeout or cancellation. Live Kimi acceptance remains
open.

On terminals without OSC 8 support, openable Markdown links retain the
underlined label and print the target when it differs from the displayed text.
Unresolved links display the label without link styling and print the target
under the same rule.

MiniMax and MiniMax CN use their separate Pi v1.5.0 Messages endpoints and
`MINIMAX_API_KEY` / `MINIMAX_CN_API_KEY` credentials. Their bundled catalogs
include M3 and M3.1-Flash. Pi also lists M2.7 on these endpoints, but MiniMax's
current regional Messages, OpenAI-compatible and standard API references list
only M3 and M3.1-Flash as supported, so direct M2.7 entries are withheld. Both
regional model-list FAQs say existing pay-as-you-go users can access M2.7 until
November 18, 2026, and that subscription requests have routed to M3.1 Flash
since October 19, 2026; their retired-model tables already list M2.7 as retired.
The references do not specify a currently supported direct M2.7 route. See the
[international model list](https://platform.minimax.io/docs/faq/models) and
[China model list](https://platform.minimax.cn/docs/faq/models).

Budgeted Messages requests use Pi's default level budgets or the selected
`thinkingBudgets` override and summarized thinking display, subject to the
native output ceiling. Overrides must be integers of at least 1,024 tokens;
only the selected level is validated. Pi's simple API treats its requested
maximum as an answer budget and adds thinking tokens (bounded by model and
context capacity). In pi-rs the adapter receives only the hard ceiling: the
smaller of the per-request limit and remaining run budget, possibly lowered by
a context extension. Expanding it would exceed a host or extension limit;
there is no separate answer budget and headroom to expand. Raising both
`--max-output-tokens` and `--output-budget` permits a larger thinking budget
within those limits.
Adaptive Messages requests also explicitly request summarized thinking, as Pi
does, including for providers whose default display differs.

The interactive `/hotkeys` view groups navigation, editing, application and
fullscreen actions. It displays effective user-configured bindings in readable
form, including multiple keys and explicitly unbound actions.

## Run limits

As in upstream pi, the CLI does not cap model requests or cumulative output
tokens per run unless `--max-requests` or `--output-budget` is given. The
per-request output limit still applies. Without `--max-output-tokens`, it is the
model's `maxTokens` (16384 for a custom model that does not declare one), as in
upstream pi, so a reasoning model can finish a compaction summary. pi-rs
additionally holds that default to 16384 or a quarter of the context window,
whichever is smaller; a model with no known limit keeps 2048.
SDK hosts keep the bounded `Limits::default()` (12 requests, 8192 output
tokens), an intentional difference for embedded use.

## RPC support

RPC startup ignores ordinary positional messages and accepts prompts through
stdin. The root CLI rejects `@file` arguments in RPC mode before loading
settings or displaying help and prints Pi's diagnostic to stderr.
Version and session export still take precedence over the attachment check.

Completed tool-call JSON parsing and incremental argument previews live in the
portable `pi-rs-tool-arguments` crate, shared by the SDK and terminal/RPC
frontends. The standalone crate is compile-checked for
`wasm32-unknown-unknown`. The [experimental browser SDK](browser-sdk.md)
supports text and image prompts through a gateway. Tool argument previews
retain the existing native parser's documented differences from Pi's
streaming parser.

RPC `extension_error` events include Pi's `extensionPath` and `error` fields
alongside the native `extension` and `message` fields. `extensionPath` is the
executable's resolved source path when available; embedded extensions without
a source path use their registered ID. This also applies to cache warming and
resource-discovery hook errors, including startup discovery.

The native JSONL interface supports `prompt`, `steer`, `follow_up`, `abort`,
`get_state`, `get_messages`, `new_session`, `set_model`, `compact`,
`get_session_stats`, `set_session_name`, `export_html`, `get_available_models`,
`cycle_model`, `set_thinking_level`, `cycle_thinking_level`,
`get_available_thinking_levels`, `switch_session`, `fork`, `clone`,
`get_fork_messages`, `get_entries`, `get_tree`, `get_last_assistant_text`, `get_commands`,
`edit_context`, `bash`, `abort_bash`, `clear_queue`, `set_steering_mode`,
`set_follow_up_mode`, `set_auto_compaction`, `set_auto_retry`, `abort_retry`, and `shutdown`. Responses carry the request ID and a
success flag. Prompt acceptance follows input and command validation. Explicitly
empty or whitespace-only text reaches input hooks before native
empty-input validation, allowing a hook to handle or replace it. Unhandled empty
input remains invalid; unlike Pi, a busy `prompt` without `streamingBehavior`
is rejected before its hook runs. A prompt that runs an extension command returns `handled`.
Idle extension commands
take precedence over valid attached images in RPC; the
attachments are not sent to the model even when the command triggers a turn.
When an idle RPC command callback reports an identifiable error, native emits
an `extension_error` with Pi's `command:<invocation>` path and returns `handled`.
The native extension ID remains in `extension`, and executable extensions also
include `nativeExtensionPath`. Executables advertise typed command failure
support; legacy executable `Err` responses remain prompt failures because they
cannot distinguish callback failures from dispatch failures. Executable transport
and protocol failures, state migration, action validation, and journal failures
remain prompt errors. Native in-process extensions report command callback errors
as strings and do not distinguish a transport error unless they override the
classified callback.
RPC checks the shape of image blocks before command dispatch, but decodes and
resizes a slash prompt's images only after no extension command matches, as in
Pi. A handled command discards its images. An idle command that triggers a
model turn reports `handled` before that turn completes, as in Pi. During an
active model run, including one resumed from the input queue after an abort,
RPC `prompt` dispatches a registered extension command before input hooks and
queue handling, with or without `streamingBehavior`. The response follows the
callback and acceptance of its effects. Direct `steer` and `follow_up` reject
registered commands. Commands that opt into active user input can submit literal
user messages with explicit `Steer` or `FollowUp` delivery. The command's delivery
choice governs each message, including when the RPC request supplies
`streamingBehavior`. The input hooks receive the extension source before the
session owner checks admission once for the command and records its prepared
queue entries in order. Once the run is recorded, opted-in
input commands can submit input while the start hooks are pending. Other
commands become eligible after those hooks finish for both text and image
prompts, even when RPC has already acknowledged the image prompt. A terminal
run record closes command admission before the idle `agent_end` hook starts.
Other commands can steer with an explicit custom message (`TriggerMessage`)
or add context after tool results (`Message`). When a run would otherwise
finish successfully, steering accepted by the final
input drain can continue that run. Native binds each command to the model run
active at submission, including when one RPC operation drives multiple runs.
It rechecks the run and compaction state after migration, before invoking the
command callback, and rejects unapplied effects when the originating run
has ended or was cancelled, or when the command overlaps session compaction.
Aborting the run cancels an executable command's process and causes its RPC
prompt to fail even if the command returned no effects. Synchronous Rust
callbacks may finish after abort, and their results are discarded.
Once the session owner starts applying accepted effects, it finishes that
batch and returns its actual result. An abort arriving during that write
does not report a completed command as cancelled.
State writes require settled tools and an unchanged extension state.
Commands submitted during other busy operations retain the native admission
rules. While manual compaction is pending, ordinary RPC prompts are rejected
before input hooks, including prompts with `streamingBehavior`. A normal model
turn returns `started` before completion. Wait for `agent_settled` to know the
run is idle.
RPC `get_state` keeps `isStreaming` true during an active run's automatic retry
wait and clears it when the run settles. Manual compaction reports
`isCompacting: true` and `isStreaming: false`.
In JSON and RPC, a failed model attempt that will be retried emits
`agent_end` with `willRetry: true` before `auto_retry_start`. The next
attempt emits its own `agent_start` at dispatch. Each `agent_end` carries the
messages from that attempt. When request preparation schedules a retry before
dispatch, RPC closes any preceding tool turn and emits the preparation failure
in its own turn. The failure response has empty text and zero usage. Its
`turn_end` has no tool results, and `agent_end.messages` contains only that
response. If request preparation fails without scheduling a retry, RPC emits
the same failure response before `agent_end`, even when the preceding tool
turn still needs to close. The tool turn retains its original assistant
message and tool results. If an `agent_before_settle` boundary runs, the
failure and its `agent_end` are published before the hook's entries. A
continuation emits a fresh `agent_start`. A turn triggered from an
`agent_settled` extension callback has its own `agent_start` and `agent_end`,
with the result of that run. If an abort interrupts the next run before
`agent_start`, the preceding run's `agent_end` keeps its own result and
`agent_settled` reports the abort. RPC publishes `agent_settled` after the
worker finishes the chain. Rejected prompts before
`agent_start` do not start a turn. Further preparation failures while waiting
emit `auto_retry_start` for each scheduled retry.
pi-rs acknowledges `abort_retry` when the backend handles the command. The
cancelled wait emits `auto_retry_end` and allows the usual settlement boundary
to run. An explicit `abort` prevents
continuation and publishes `agent_settled.aborted: true`. The interface emits
native journal events alongside Pi-style
message start, update and end events, including indexed text and reasoning
blocks, tool calls, tool results and turn boundaries.
JSON and RPC `tool_execution_end` events and tool result messages include
`durationMs` for dispatched tools. The native journal stores this measurement
as presentation metadata so RPC history can reproduce it. Results rejected
before execution omit the field.
`toolcall_start` includes the ID and tool name available at that point.
JSON and RPC emit `tool_execution_start` before preparation and authorization,
including for rejected attempts. As in Pi, unparseable or non-object arguments
appear as an empty object. The native `ToolStarted` journal record is reserved
for dispatch.
JSON and RPC `message_update` events include Pi's top-level `usage` object.
Its counters start at zero and use the reported totals once the provider
finishes. Providers that report usage incrementally in Pi can therefore expose
nonzero counts earlier there. `--mode json --trace` and `--mode json run`
retain cumulative `message` and `assistantMessageEvent.partial` snapshots.
Native RPC and default `--mode json` send Pi's event shape without them, so the
output grows with the reply instead of with its square. In that shape a
redacted thinking block is marked by `redacted: true` on `thinking_start`,
which keeps the
[#400 redaction contract](https://github.com/quantum-box/pi-rs/pull/400).

Native RPC and default `--mode json` omit both cumulative fields. To migrate a
consumer that reads them, build live previews from indexed
`assistantMessageEvent` deltas and use `message_end.message` as the
authoritative completed message. Consumers that need cumulative snapshots can
use `--mode json --trace` or `--mode json run`. Fragmented provider IDs or names
can be incomplete in `toolcall_start`; the final call is authoritative.
Failed live assistant messages include a fixed `errorMessage` based on the
native failure classification, including cancellation and retryable failures.
Unlike Pi, native live failures do not retain provider error text in the journal
or include it in that field, and historical message snapshots do not reconstruct
every failed live attempt. Imported Pi records preserve their original error text.
Other error and retry notifications retain their own diagnostics.
Tool-call deltas expose
incremental argument previews, including nested objects, arrays and partial
strings. The fullscreen and regular terminals also show the prepared tool and
its partial path, command or pattern while the model streams it. Completed
calls are still validated before execution. `get_messages` returns
Pi message roles and blocks, with a correlated partial assistant message
during streaming. Completed unsigned Anthropic responses retain bounded text
and tool-call block order across session reopen when the stored layout matches
the current message; provider continuation still uses its existing representation.
Set `includeNative: true` to include the native model projection in `nativeMessages`. The `steer` and `follow_up` commands
can queue input before the next prompt without starting the model. The same
queue accepts prompts with `streamingBehavior` during a turn, expands prompt
templates and skills, and emits `queue_update` as inputs are saved or consumed.
If the preceding model turn settles successfully while the new prompt's input
hook is still running, the prepared prompt can start the next turn and reports
`started` when it is delivered in that turn's first input batch and the turn
begins. It reports `queued` if an earlier steering batch leaves it pending.
A concurrent prompt accepted as `queued` during an RPC input hook can start a
turn automatically if the hook handles the original prompt without starting
the model, including when the concurrent hook finishes after the worker returns
to idle. Clearing the inputs that scheduled a continuation cancels that
continuation. A pending `clear_queue` applies before a later prompt can
start a new turn, including when the preceding prompt settles while the
clear is waiting behind an input hook or a queue mode change. Consecutive
session snapshot reads, command catalog reads and thinking-level reads that
need no model discovery can run between the mode application and the clear.
Their replies keep request order and precede the clear response. A deferred
`get_state` in that sequence sees the applied mode and the pre-clear queue.
Successful RPC steering and follow-up mode changes omit `data`, matching Pi.
Native applies mode changes in order and persists their settings in the same
order. Unlike Pi's asynchronously queued settings save, native reports a mode
request's settings-write result; a write failure can leave the live mode changed.
At most 32 accepted mode changes may be awaiting application or persistence in
one worker. Invalid mode values and changes rejected because this capacity is
full receive errors without waiting for earlier accepted writes, so their
responses can precede those writes' responses. The rejected changes do not take
effect, and a client may retry after pending writes finish. Pi's handler forwards
the mode without native's enum validation. This bound applies
to mode changes, not to all RPC input. Shutdown waits for accepted mode writes
while abort and extension UI responses remain available. After the worker
reports startup complete, shutdown or stdin EOF starts a five-second input
grace if an unacknowledged prompt, steering input, follow-up input, or clear
precedes an unapplied mode in worker dispatch order. When this grace expires,
RPC lets settings writes for previously applied modes finish before stopping
the worker for that input. Stdin EOF also starts a
five-second drain for pending clears, including deferred clears. On either
exit path, the deadline ends once the input wait and any EOF clear have
finished, provided RPC has yet to begin an explicit shutdown. If the mode has
applied and only its settings write is pending, a later input that blocks
another mode gets a fresh five seconds. Pi's JSONL reader dispatches lines
without waiting for earlier command handlers and does not promise FIFO
ordering for all RPC responses.
Queued input is acknowledged after it is saved. The `get_entries` and
`get_tree` responses use Pi entry types, string IDs, parent links, and a leaf
ID. Session records used internally for run recovery are omitted from this
view. `get_entries` compares `since` to string IDs without coercion and uses
JavaScript string conversion in the not-found diagnostic. Idle sessions and
active prompts return the same cursor error text and preserve the request ID.
Set `includeNative: true` for the native entries or tree and the native
leaf ID. Newly committed entries are emitted as `entry_appended` with those
same IDs. Full malformed-JSON preview fidelity and additional session events
remain in progress.

The experimental Durable companion RPC accepts optional `durableInputEntry`
metadata on `prompt`, `steer` and `follow_up`. Its `kind` is a nonempty
string and may start with `pi.`, following Pi Durable's input admission rules.
History returns the metadata on the user message entry. The model receives
the user content.

`get_commands` identifies discovered skills and prompt templates with their
extension source, temporary scope, resolved file path, and executable base
directory. Resource provenance in other surfaces remains in progress.
Discovered resources identify inline and built-in extensions separately as
`extension:inline:<id>` and `extension:builtin:<id>`.
Extension-provided relative paths resolve from the session working directory.
The loader accepts home-relative paths and local file URLs and resolves dot
segments before checking whether a resource exists. A missing resource is reported
without preventing other discovered resources from loading.

Completed tool arguments repair invalid string escapes and unescaped control
characters as Pi does. For local coding tools, malformed JSON (including
incomplete documents) and non-object values produce Pi-style tool errors
containing the original argument text. Native limits the echoed text to a
64 KiB preview so oversized inputs retain the parsing diagnostic. These errors
carry empty details and appear in JSON and RPC result events and reopened
session messages. For a failed repair, Pi's syntax positions refer to the
repaired text. The journal keeps the original model response, used for the
`Received arguments` preview. Subsequent model requests use the repaired object for valid calls.

When all sibling timestamps are valid, `get_tree` sorts them in chronological
order and retains append order for the same instant. This includes imported timestamps with UTC offsets and ISO year, year-month, and date forms
interpreted at UTC midnight as in Pi, including day overflow within 1–31.
For mixed invalid dates, the comparator is not transitive, so
chronological order and equal-instant append order are not guaranteed. The
native implementation reproduces Node 22/24 V8 natural runs, insertion,
run-stack collapse and galloping merges. Mixed lists of 3–10,000 entries were
compared with Node 22.23.4 and 24.22.1; other JavaScript engines and versions
may behave differently. Other JavaScript date parsing edge cases
remain open. Entries whose parent is missing or points to themselves appear as
roots.

An image prompt acknowledged as started remains in the conversation if
extension migration fails. If abort or shutdown arrives during extension
migration after RPC acknowledges a prompt as started, the conversation retains
one copy of the prompt with its input transformation and any completed message
edits, followed by its saved startup supplements. If a message hook is
interrupted after admission, RPC delivery keeps edits completed before the
abort and saves the remaining admitted messages. `agent_end.messages` lists
the input followed by its supplements. An admitted extension image retained
after a preflight
migration failure appears between `agent_start` and `agent_end`, followed by
`agent_settled`. The migration diagnostic is preserved. Settlement reports
`aborted: true` when a run abort overlaps the failure.

When resuming queued prompts, RPC delivers one steering batch if steering
is pending, or one follow-up batch otherwise. RPC emits each message's start
and end in queue order after `agent_start`, with one `turn_start` for the
batch. Text and image messages both appear in `agent_end`.
If cancellation precedes the start of a resumed run, RPC delivers the
messages already committed to the session before `agent_settled`.
Steering accepted during the final input drain continues the current run
while another model request has both a request slot and an output allowance.
The usual post-response queue check also delivers follow-ups while both
budgets permit another request. The agent rechecks pending inputs after the
next tool catalog refresh, so `clear_queue` can still withdraw a follow-up
before delivery. If either budget is exhausted, steering and follow-up input
stay queued for the next run. Follow-ups accepted during the final input
drain also stay queued for the next run.
Cancelling a resume after its first message commits still lets the next
queued input resume. An explicit abort during prompt preparation can resume
newly accepted steering without retrying the interrupted prompt. Shutdown
leaves that steering in the queue.

RPC `abort` requests accepted during an active prompt wait for it to settle.
Each success response preserves its request ID and omits `data`. Multiple
waiting responses follow `agent_settled` in arrival order when the prompt
started or an automatic resume committed a queued input. A preflight failure
can finish without an `agent_settled` event. An `abort` received during the
`agent_settled` lifecycle hook responds immediately, before that event and
before responses already waiting for settlement, matching Pi.
Once the worker becomes idle, an `abort` waits if its operation's settlement
event has not yet reached the controller. The event and earlier waiting
responses precede it. An `abort` after the event responds immediately. The controller reads
the current worker's shared lifecycle state when accepting each abort, including
before buffered worker events arrive. Automatically resumed steering and
follow-up inputs mark their preparation and model run active as well. A prompt
or compaction reserved during startup resource discovery keeps its own operation
ID when a discovery hook starts a trigger first. The reserved request stays busy
through the trigger's settlement until its own completion, and compaction
responses are matched to the operation that produced them. Abort requests and
cancellation commands identify the corresponding operation, so a prior settlement cannot
acknowledge or cancel a later run. Native shutdown
and stdin EOF wait for accepted abort responses before stopping the worker.
An explicit RPC shutdown gives pending prompts, queued inputs and concurrent
commands up to five seconds to reply. Stdin EOF gives pending `clear_queue`
requests the same grace period, including during `session_start` and while
waiting for mode application. Shutdown interrupts a pending direct MCP
discovery wait or catalog preparation so queued inputs can reach the journal
owner during that grace period. A pending input hook can still acknowledge a handled
prompt. Shutdown during preparation cancels the prompt before RPC acknowledges
it as started or emits `agent_start`. For image prompts, message hooks finalize the
text before the initial run checkpoint. Pi edits the message during the run.
Native needs the edited text earlier to avoid persisting the original in the
recovery journal. Preflight and recovery use this edited prompt with its original
attachments. A run interrupted before its first model request can resume from
this checkpoint even without a saved preflight plan or compaction record.
With `--no-extensions` and no explicit extension, an RPC connection that only
sends `get_messages` leaves the pending preflight dormant. Like Pi,
`get_messages` reads the conversation without starting generation. The saved
text and images appear in history once the user message commits. A `prompt`
starts the worker, which resumes the checkpoint before processing the new input.
Resuming the checkpoint skips the completed edit. RPC acknowledges
a prepared image prompt before the `agent_start` hook and emits the initial
message after the `agent_start` notification. The edited image prompt stays in
the session if the hook or extension state migration is interrupted. A trigger
queued by a finishing run stays pending during the shutdown grace period. On
shutdown or stdin EOF the worker cancels
unfinished command callbacks and drains replies for commands already handed to
the journal owner. Both exit paths forward committed usage entries from
shutdown hooks, including when stdin closes with no input replies outstanding
or shutdown cancels a pending session switch.
RPC forwards buffered replies and reports missing replies as errors before
acknowledging shutdown. This includes accepted `clear_queue` requests, even
with duplicate or omitted request IDs. The normal worker shutdown deadline
still applies. When replacing a session, RPC forwards the outgoing session's
buffered `entry_appended` events in commit order, including usage recorded by
its shutdown hook, before the successful transition reply.

RPC manual compaction emits `compaction_start` and `compaction_end` before
the command response. Failures use Pi's event diagnostic, and cancellation
reports `aborted: true` without `errorMessage`. A pending `abort` response
follows the compaction response. Successful results include native before
and after context token estimates, with provider usage and compaction details
when recorded.

Unknown RPC commands return `Unknown command: <type>` and preserve the
request ID and original type when present. Object, array and numeric types use
JavaScript string conversion in the diagnostic, including null array elements.
Non-null JSON values without a command type also return `Unknown command:
undefined`, as in Pi. Native rejects a top-level `null` as a parse response;
Pi instead attempts to access command properties on it.
RPC `set_model` rejects non-string `provider` and `modelId` fields using Pi's
diagnostic conversion. Missing `provider` still selects within the current
provider as a native extension.
RPC `set_session_name` uses Pi's diagnostics for missing, null, non-string,
and empty names.
The echoed JSON value retains Rust's parsed integer precision, which can differ
from JavaScript for integers outside the safe range; out-of-range JSON numbers
such as `1e400` are rejected by the native parser.
Malformed JSON produces a `parse` response with a
parser diagnostic. When the native parser reaches an unfinished numeric fraction,
exponent, or leading minus at the end of a record, it uses Pi's V8 wording and
UTF-16 position. Earlier
errors, including lone surrogates and out-of-range numbers, retain their own
diagnostics. Unescaped string control characters reached
by the parser use Pi's V8 wording and UTF-16 positions, including controls after a lone
surrogate in the same string. For records up to 1 MiB, a diagnostic-only retry
also recognizes controls after a surrogate in another string when it is the
next parser error. Larger records, retry depth or number-range failures, and
other unmapped errors retain the Rust JSON parser's wording.
JSON and RPC use Pi 1.6.0's shared `compaction_start` and `compaction_end`
events for both manual and automatic compaction. For automatic compaction,
`reason` is `"threshold"` or `"overflow"`.
Native threshold compaction can run before a model request, so its events
can precede `agent_end`. Pi 1.6.0 runs threshold compaction after the
agent attempt ends. Native completion follows the compaction hooks and
carries the committed summary, context token estimates and any recorded
usage or details. Failed or cancelled attempts
also close the pair. Recovering a completed overflow summary after reopening
emits the pair around its durable commit. An optional extension-only attempt
that produces no compaction emits no pair. RPC state reports `isCompacting` during the attempt.

Model-list discovery runs independently of the RPC input loop, so a slow model
endpoint does not block cancellation or other commands. Concurrent discovery
requests are bounded and retain their individual response IDs.

RPC model values expose Pi's `input` modality list for configured models in
state, selection, cycling, and discovery responses. Discovery and selection
responses for dynamic models derive the list from a reported image capability.
Known dynamic capabilities are retained for subsequent state and cycling
responses in the same RPC session. When capability data is unavailable, the
list is omitted rather than guessed. Configured model definitions default to
text input, while partial overrides inherit the existing model's modalities.
Concurrent discoveries return their own capability data; older completions do
not overwrite newer cache results or restore models removed from a complete
catalog. Cached capabilities are scoped to the
provider, model, endpoint, adapter, profile, and credential identity. The
cache has bounded entries and scope watermarks; eviction prevents older
in-flight results from reviving discarded state. Credentials requiring
external resolution and dynamic model or discovery request headers disable
capability reuse, because their effective account cannot be safely identified
without executing them again. The native `images` field remains available for
existing clients.

`set_model` checks the exact model ID against the selected provider's
configured or discovered catalog before saving the selection. A missing
provider or model reports `Model not found: <provider>/<model>`. Existing
native clients can omit `provider` to select within the current provider.

RPC `export_html` defaults to `pi-session-<session-basename>.html` in the
invocation directory. An explicit output path selects the destination
independently of its extension and can replace a previous export. The
destination is written atomically, and the active session file is protected
from being replaced by its own export. RPC waits for worker startup before
taking the session snapshot, including when a later command starts a worker.
The native renderer includes usage recorded by startup hooks.

Native SDK HTML export requires a host-selected destination and atomically
creates a new file. Both the owned SDK session and shared journal exporters
return `AlreadyExists` if the destination exists at publication.

Native HTML exports show token counts and cost using the journal's usage
accounting, including recorded cache warming, tool and summary usage. The
header covers the selected branch, including its compacted history. Pi's
export can display all branches and reports session-wide totals. If the native
journal lacks pricing for any usage on the exported branch, the cost is unknown.
Pi imports retain the recorded total and sum priced components from older
records that omit it.

Cancelled model turns with streamed text remain visible in RPC `get_messages`
after settlement and session reopen. Marked partials have stable entries in
`get_entries` and `get_tree`; `edit_context` can replace or omit their displayed
content without adding it to model context. This display-only editing differs
from Pi's general context-edit projection. Shared Pi transcripts reimport aborted
messages as failed assistant records; resume does not treat them as completed
answers, and the agent excludes both their original and edited content from later
model requests, generated branch summaries, and local
or hosted review prompts. `conversation_at` remains a display/history snapshot;
model-bound callers use `model_conversation_at`. Compaction and tree extension
hooks receive raw journal records, which can include cancelled partials; an
enabled extension controls how it uses those records. Interrupted summaries
remain private from the RPC message projection; older
journals without a turn marker retain their prior history projection. Native
history retains text only, so interrupted thinking and incomplete tool-call
blocks are not reconstructed after reopen.

`get_last_assistant_text` and the terminal copy actions use the active
transcript. They skip assistant replies without visible text after an
interruption, error, tool call, or token limit. A partial reply with visible
text remains eligible. A normally completed reply remains the latest reply even
when it has no text, matching Pi v1.6.0. The selected message's text blocks are
concatenated and trimmed. The RPC response omits `text` when the result is empty
or the transcript has no eligible assistant message.

`clone` requires a visible session leaf and returns `cancelled` on success.
`fork` also returns the selected user text. Pass `includeNative: true` on
either command to receive the new `sessionFile` in the same response. The
path is also available via `get_state` after the transition.

`get_state` omits an unset session name. For `--no-session`,
`get_state` and `get_session_stats` omit the session file unless the request
sets `includeNative: true` to inspect the temporary journal.

Each accepted RPC `set_session_name` request appends a session-info entry and
emits `session_info_changed`, including when the normalized name is repeated.
During model streaming, the RPC worker routes name updates through the core
input channel. The session owner commits the change before the RPC
acknowledgment, and a subsequent state query can read it during the same turn.
Session lifecycle extensions receive the committed name change without waiting
for the model turn to finish. A rename before the first prompt also loads and
notifies explicitly selected and discovered native extensions.

The Rust SDK's cloned session controls expose `set_session_name` during
active operations. Subscribers receive `SessionInfoChanged` after the name
is committed, and lifecycle extensions are notified while the operation is
still active. The owned SDK method `set_name_with_hooks` delivers the same
notification while idle.

The message snapshot preserves imported Pi roles, timestamps, and extension
message details. Context edits replace the affected content in the snapshot.
Imported Gemini conversations carry signed text, thought, and function parts
into continued requests. Tests covered a live partial, a typed tool result,
and a resumed signed Gemini tool conversation.

Native tool failures and skipped calls projected from untyped outcomes include
Pi's empty `details` object in result events and messages. Typed tool results
retain the details supplied by the tool.

## Verification

- Run `cargo test --locked --workspace --all-features`.
- Run `cargo clippy --locked --workspace --all-features --all-targets -- -D warnings`.
- Exercise the terminal in a real PTY, including Unicode input, a tool call,
  notes persistence, cancellation, and restoring the terminal on exit.
- Compare each remaining surface against the pinned reference before marking
  that row complete. Existing core acceptance is recorded in [acceptance.md](acceptance.md).

Pull requests run the Linux tests of the crates that
[`pr-test-plan.sh`](../.github/scripts/pr-test-plan.sh) selects, split across six
runners. When `pion-refs.yml` has saved pion's compiler records for the merge base,
only the unit tests that refer to the change run, plus every integration test (they
start built executables, which references do not show). Otherwise every test of the
selected crates runs. Pushes to `main` run the whole workspace on Linux, macOS and
Windows, each built once and split the same way.

### Terminal test runner

The Unix PTY harness follows the selected Rust toolchain's libtest CLI for
`--fail-fast`. Rust 1.89.0 rejects the unknown flag. Toolchains that register it
require `-Z unstable-options`, which stable libtest permits when
`RUSTC_BOOTSTRAP` is set to a valid Unicode value. The harness probes host
libtest during the build, with host compiler settings during a cross build.

On macOS, kqueue records fixture process exit order. Linux uses pidfd and
epoll when the kernel and execution environment allow them. The runner orders
completed cases by their wrapper timestamps when all have one. Otherwise it
uses the observed exit order when available and falls back to reporting
untimed exits before timestamped completions. Cases remain in the runner's
process group. A case receiving an individual signal pauses until the runner
cleans up its descendants, then exits with the original signal.

### Native SDK tool inventory

Hosts can query model-facing names, nested-call names and declared script output
schemas separately. The [SDK inventory notes](sdk-tool-inventory.md) describe
the native exposure rules and the distinction between the configured registry
and a per-request refresh. The scheduler uses the same registry schema query.

### Native SDK tool renderers

Rust embedding hosts can resolve call and result renderers for owned,
built-in, and historical tools with `AgentSession::tool_renderers`.
Extension resolvers wrap the next renderer in registration order. The base
combines the registered tool's callbacks with host defaults. A callback receives
arguments and tool presentation state and returns styled rows that the host
can theme. Missing or failed sections fall back independently. Pi returns
live TUI components with local state and invalidation callbacks. Native
hosts own framing, image handling, component state and redraws. Executable
extension tool definitions can supply both sections through stateless
process requests. Workbench applies them to journaled calls and committed
results, including restored transcript entries. Expansion and viewport
changes rerender the active presentation with the host theme. Live tool
calls render progressively parsed arguments and execution updates render
partial content before the committed result.

Like Pi's [handler lookup](https://github.com/earendil-works/pi/blob/9fc4b72cf86c6892f46a59965e93e4f67f563bfd/packages/coding-agent/src/core/agent-session.ts#L4630-L4632),
`AgentSession::has_extension_handlers` and `Registry::has_extension_handlers`
query declared subscriptions by exact event name without invoking handlers.
Pi stores per-event callbacks. Rust uses the extension's opt-in flags,
including grouped lifecycle events. The query excludes implicit legacy
methods without flags and SDK broadcast receivers. Tool progress requires
all three opt-ins on one extension, matching lifecycle dispatch.

Rust SDK hosts can opt in to live `tool_execution_update` payloads with
`AgentSession::subscribe_tool_progress()`. Direct and control-triggered runs
forward the scheduler's partial results, including parent call IDs for nested
tools. The Rust update also carries the journal operation ID so a delayed
receiver can distinguish repeated provider call IDs. This extra identity is
local to the SDK. Pi's [extension event fields](https://github.com/earendil-works/pi/blob/9fc4b72cf86c6892f46a59965e93e4f67f563bfd/packages/coding-agent/src/core/agent-session.ts#L1453-L1461)
and the native JSON and RPC projections stay unchanged.
The bounded stream reports lag and closes with the session. Final tool
results stay on the existing record stream. The JavaScript browser wrapper
continues to return completed prompt and resume results.
[Pinned Pi event dispatch](https://github.com/earendil-works/pi/blob/bf3f6a2228710cf457604f74b0aceb7bcc8a6b9e/packages/coding-agent/src/core/agent-session.ts#L1209-L1213)


### SDK response retry attempt

Pi exposes the current response retry attempt separately from whether the
session is waiting in backoff. The Rust SDK provides both through
`SessionControl::retry_attempt()` and `SessionControl::is_retrying()`. The
attempt is one-based, remains available while the retried response runs, and
returns to zero after success, failure or cancellation. Compaction and branch
summarization report their own retries through the existing event APIs.

### SDK session activity

Rust hosts can read `SessionControl::is_streaming()` and `is_idle()` while a prompt owns the
journal. Streaming begins with the agent run, continues through run preparation,
model and tool work, retry backoff, and post-run continuation, and clears before
the settled lifecycle hook. Idle status also accounts for manual and automatic
compaction and tree transitions.
[Pi session activity](https://github.com/earendil-works/pi/blob/f7513e1fb8cd193ca30cecce3be3b79b17a89d42/packages/coding-agent/src/core/agent-session.ts#L1570-L1578)

Rust hosts can await the same activity through `AgentSession::wait_for_idle()`
or a cloned `SessionControl::wait_for_idle()`. The latter can run in a second
IPC command while the prompt owns the session. A call made while idle returns
immediately. A waiter already waiting on a run or tree transition resumes
after its settlement callbacks. A waiter registered during tree navigation
also waits for a turn started by the `session_tree` handler to settle.
[Pi tree navigation](https://github.com/earendil-works/pi/blob/fd7752ffdf7d5bae8bbac2c57b529484b25c8d4b/packages/coding-agent/src/core/agent-session.ts#L4377-L4396)
Manual compaction clears its busy status
before publishing the terminal event, then releases existing waiters after
publication and before any failure callback finishes. Several waiters can observe the same settlement, including
when the operation is cancelled or its future is dropped.
[Pi idle waiter and settlement](https://github.com/earendil-works/pi/blob/c37506648/packages/coding-agent/src/core/agent-session.ts#L1147-L1188),
[waitForIdle API](https://github.com/earendil-works/pi/blob/c37506648/packages/coding-agent/src/core/agent-session.ts#L2686-L2705),
[manual compaction boundary](https://github.com/earendil-works/pi/blob/c37506648/packages/coding-agent/src/core/agent-session.ts#L3121-L3154).

### SDK run settlement events

Rust `AgentSession::subscribe_run_settlement()` exposes Pi's public
`agent_settled` boundary, including `aborted` and the native `run_id`. The
notification follows settled extension callbacks and precedes any new run
triggered by those callbacks. Retries and continuations within the same run
share the terminal notification. The subscription is separate from the legacy
`SessionEvent` stream. It covers SDK runs that reach a terminal boundary with
resolved tool operations. The idle waiter also covers standalone operations
and the release of abandoned futures. Hosts using the Browser or Tauri
fixtures can expose settlement through their own adapter.

A run-wide `abort()` during `before_agent_start` publishes an aborted
settlement for a recorded SDK run. Rust preserves cancellation of the pending
hook and stops before dispatching a model request. Cancelling only the backoff
with `abort_retry()` produces `aborted: false` on the SDK settlement stream,
in the extension settled hook, and in RPC. When the settlement boundary does
not start another activity, the SDK prompt returns `Error::Cancelled`.
[Pi startup abort](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L1190-L1194),
[Pi retry abort](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L4054-L4059).

Pi processes actions deferred by settled handlers after publishing settlement,
including after an abort. The owned Rust SDK keeps its current operation
cancelled and retains triggers in the journal for a later operation. The
aborted run publishes its settlement before the idle waiter is released, with
its queued triggers still pending. If the aborted run is itself an undelivered
trigger, its ID stays pending for startup. The SDK releases idle waiters and
defers the trigger's settlement until it reaches a terminal boundary.
[Pi settlement dispatch](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L1166-L1188)

The Rust SDK's durable run IDs also support replay. A call that only returns
a completed run's saved reply skips settlement publication, even when an
idle `resume()` uses a fresh ID or a hook queues a next-turn message.
Processing a queued follow-up, finishing an interrupted turn, or running
overflow compaction on a saved answer can publish a settlement. Returning
the answer again without additional work emits no further notification.
[Pi prompt and continuation boundary](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L2029-L2048)

### SDK compaction events

The SDK's `SessionControl::is_compacting()` mirrors Pi's live status for manual
and automatic compaction and for tree navigation. Host tasks can read it
without holding the journal or subscribing to events. It includes summary
backoff and clears on cancellation or when a pending future is dropped. A
tree transition clears its status before notifying its completion callbacks.
[Pi session status](https://github.com/earendil-works/pi/blob/7cf495dd7a90b837afe3ca5eaf35180f561e4b8f/packages/coding-agent/src/core/agent-session.ts#L1753-L1759)

A host can call `SessionControl::abort_compaction()` from another task or
Tauri command while manual or automatic compaction is preparing its commit.
An aborted manual request returns cancellation. Aborting an optional threshold
summary lets the active prompt proceed within its remaining limits, including
after an interrupted extension continuation is reopened. The continuation
retains its prepared virtual-model route when the selection is still current.
Resume requires a recorded optional skip. A cancelled summary without that
record, including an older journal or a required compaction, stays cancelled.
Aborting overflow recovery ends that recovery attempt. A subsequent activity
requested by an extension can proceed in the same run. If the provider already
produced a successful answer, the answer stays available. If compaction cancellation
coincides with a summary model preparation error, the SDK records the skipped
recovery and returns that answer. Cancellation after the summary model reports
an error or a truncated answer also skips recovery once usage settlement succeeds.
A failed retention checkpoint reports the original journal error, even if the
host requests cancellation during the write. Settlement failures and hard
budget errors still propagate. Branch summaries use separate cancellation.
[Pi compaction cancellation](https://github.com/earendil-works/pi/blob/8d3d0b452c1f4fabe4bdd277df1a5dc616523fc2/packages/coding-agent/src/core/agent-session.ts#L3157-L3170)

The native SDK exposes live manual, threshold, and overflow compaction on
`AgentSession::subscribe_compaction()`. Manual start precedes compaction
preparation. Automatic start follows the native eligibility checks. A successful
end follows the committed compaction and its lifecycle callbacks. Failed and
cancelled model summaries publish their end before failure callbacks, with an
error message for failures.
Successful overflow recovery reports whether the turn proceeds to a new
attempt. If that turn still overflows, the exhausted recovery reports a failed
end without starting another compaction. These events follow
[Pi's public session events](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/coding-agent/src/core/agent-session.ts#L210-L251).

Summary retries use the session retry settings and host request and output
budgets. Context overflow stays on the compaction recovery path. Scheduled,
attempt start, and finished notifications are part of the compaction stream.
Cancelling or dropping a running compaction future completes the retry and
compaction notifications. Once the compaction is committed, the end carries its
saved result even if a lifecycle callback has not finished. The Rust result carries the native journal entry and its
retention boundary. Native recovered summaries are observable when they are
committed after resume. The regular session stream continues to publish its
existing journal records and run events.

### SDK assistant content streaming

Native Rust hosts can opt in to ordered, indexed text and reasoning starts,
deltas, and ends through `AgentSession::subscribe_assistant_content()`. Model
request UUIDs distinguish attempts when a retry reuses an item index. The
subscription includes image prompts and control-triggered runs and delivers
only item events supplied by the provider. The journal remains the source of
committed assistant content. The JavaScript browser wrapper exposes completed
prompt and resume results.
[Pinned Pi assistant event forwarding](https://github.com/earendil-works/pi/blob/bf3f6a2228710cf457604f74b0aceb7bcc8a6b9e/packages/agent/src/agent-loop.ts#L424-L449)

### SDK model tool-call streaming

Pi forwards `toolcall_start`, `toolcall_delta`, and `toolcall_end` during
assistant message updates. Pi uses positions in the partial message content
array. The Rust SDK exposes the same position as `contentIndex` and retains
the existing provider `index` and request UUID. For Anthropic Messages and
OpenAI Responses, block starts establish positions. The Gemini adapter
groups contiguous text or thinking parts, the Bedrock adapter counts wire
blocks as they open, and Pi Messages supplies the position directly. Text, thinking, and
tools share the same occupied positions, including provider blocks that open
without a visible text fragment. The tracker compresses adjacent positions and
legacy hints into runs. Sparse layouts retain their exact positions throughout
the request attempt, with tracking memory proportional to the number of runs.
Custom models with only unindexed fragments use contiguous runs of the
same kind because they supply no block boundaries.

The SDK publishes authoritative raw arguments at the provider block boundary
for Anthropic Messages, OpenAI Responses, Gemini, Bedrock, and Pi Messages, or
on successful model completion when only the terminal call list is available.
The dedicated `subscribe_model_tool_calls()` stream has its own buffer. A receiver
added during a model attempt receives future updates in that attempt. The SDK
tracks the layout from the start of the attempt so positions include blocks
that arrived before subscription. Direct `Agent` runs outside the SDK event scope
omit that tracking, including when called from an SDK model. A nested SDK
session publishes to its own stream. Failed or aborted attempts can leave
blocks open, and model block completion carries display data independently of
subsequent execution.

For OpenAI Responses function calls, `function_call_arguments.done` sets the
provisional arguments. Later deltas can still extend them until a valid
`output_item.done` finalizes the call. Once finalized, the item snapshot
is authoritative for SDK End, model completion, and provider replay, even
if the terminal response repeats different arguments. A missing, null, or
empty item argument field uses the accumulated bytes when they form complete
JSON. Otherwise, the terminal fallback remains available. Other non-string
item values are invalid. Corrections that replace earlier bytes have no
append-only delta. Legacy stream consumers
can read the final value from `ModelEvent::Complete`.

For servers that omit a valid item snapshot, pi-rs also accepts arguments
from a successful terminal response when they extend incomplete fragments
or match an existing complete argument snapshot. This fallback compares
JSON decimal values exactly and rejects contradictory complete snapshots.
An output-token limit still marks the turn as truncated, so the agent
declines to execute its tool calls.
[Pi event contract](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/ai/src/types.ts#L842-L866)
[Pi Responses block indexing and finalization](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/ai/src/api/openai-responses-shared.ts#L595-L619)
[Pi retry handling](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/coding-agent/src/core/agent-session.ts#L3985-L4023)
[Pi Gemini function-call events](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/ai/src/api/google-generative-ai.ts#L214-L229)
[Pi Bedrock block closure](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/ai/src/api/bedrock-converse-stream.ts#L785-L803)
[Pi Messages tool closure](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/ai/src/api/pi-messages.ts#L280-L289)

The OpenAI adapter treats empty or malformed item arguments as provisional and
uses the terminal response when it supplies the arguments. Anthropic validates malformed
tool arguments before accepting a successful response, while a subsequent
provider error retains its retry classification.
[Pi Responses item closure](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/ai/src/api/openai-responses-shared.ts#L815-L828)
[Pi Anthropic block closure](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/ai/src/api/anthropic-messages.ts#L964-L973)

### Executable cross-tool renderers

Executable extensions advertise ordered exact and prefix matches for tool
names, including historical calls without a registered tool. A matching
declaration can replace a call or result callback, or receive and wrap the
next callback's styled rows. Omitted sections inherit the remaining
renderer chain. Pi's in-process resolvers also accept arbitrary predicates
and can wrap live TypeScript components. The native executable protocol
passes styled rows through isolated process requests.

### Native extension header and footer

In-process Rust and executable extensions can set, hide or reset the
session header and footer using bounded styled rows. Both terminal modes
use the active theme. Fullscreen layout and mouse offsets include the
actual header height, and footer rows leave room for the editor. Reload
and session transitions reset the overrides. Native extensions can also
mount bounded header and footer renderers from terminal session and selection
callbacks. Both receive the available width and effective theme palette. The
footer also receives the local Git branch, visible extension statuses and the
available provider count. These fields are snapshots, with a fresh render on
change. The provider count follows the active model scope or the available
model snapshot. Each section shares one mount between its static and dynamic
setters, and only its owner can explicitly invalidate its renderer. The
terminal displays only rows for the current mount and layout. Each worker
admits one render per section at a time and waits for executable cleanup
before releasing the slot. An in-process renderer panic completes the render
request with the built-in fallback. The same section can render again after a
replacement is mounted. Pi also allows arbitrary live TypeScript components
and branch-change subscriptions.

### Native extension theme discovery

Extensions can query `getAllThemes` and receive `UiResponse::Themes`. The
terminal worker snapshots its resolved theme files at startup and refreshes
the catalog after resource discovery. Session start can query the base catalog,
then later calls see the additional discovered files. Headless RPC returns an
empty list locally, as Pi does. It does not ask the RPC client for a reply.

The list puts `system` first and sorts other names by the host locale. The first
valid source wins for duplicate names. Embedded themes and paths that cannot be
represented in UTF-8 omit their file path. The snapshot skips invalid files, includes explicit `--theme` paths and
uses the native theme resource read limits. Theme selection and the catalog
both accept a UTF-8 BOM.
[Pi theme listing](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/modes/interactive/theme/theme.ts#L403-L434)

The read-only `getTheme` request accepts an exact name and returns
`UiResponse::Theme` with its resolved colors, dim roles, and optional source
path. Named file and embedded palettes use the same snapshot and precedence
as the catalog. A refresh loads updated file palettes. Looking up a name
does not scan directories or open paths supplied by the extension. Unknown
names and headless RPC lookups return JSON null. Headless RPC handles the
request locally.

The terminal supplies the generated `system` palette from its current
color reports, including the grayscale fallback while initial reports are
pending. Colors preserve the native renderer's RGB, ANSI index, and
terminal-default reset behavior. Faint styling is carried as dim roles,
whereas Pi's JavaScript color accessor approximates the resulting colors.
The request returns palette data and leaves the active theme selection intact.
[Pi named theme lookup](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/modes/interactive/theme/theme.ts#L557-L574)
[Pi RPC extension UI](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/docs/rpc-extension-ui.md)

The `setTheme` UI request accepts an exact, case-sensitive name from the scoped
theme catalog or a resolved palette returned by `getTheme`. The worker resolves
named selection and lookup against the same snapshot. Reload refreshes that
snapshot from the resolved theme files, and the terminal supplies the live
`system` palette.
The terminal must claim the request from the worker before it can change the
palette or settings. Callback cancellation or a disconnected executable before
the claim prevents both changes. A granted claim authorizes the active terminal
to finish even if the caller cancels while waiting for its response. The terminal
answers theme requests during model and thinking-level selection callbacks.
Final selection callbacks during exit can still read themes. Theme changes return
`{success: false, error: "UI not available"}` once the terminal is restored.

A successful named selection applies the theme and saves the name in user
settings when it differs from the current setting. On `/reload`, the terminal
reads the saved setting again and honors any explicit `--use-theme` override.
A named load failure applies the live `system` fallback and returns
`{success: false, error}`,
as in Pi, without writing settings. A native settings write failure or an
invalid supplied palette returns failure and preserves the active theme.
A supplied palette ignores its path, survives passive terminal and resource
refreshes even while a picker is open, and is discarded on session rebind or
reload. If the configured theme fails to load during reload, a discarded
palette is replaced with the live `system` theme. `getActiveTheme` exposes
the current palette, corresponding to Pi’s extension UI `theme` property.
Headless RPC returns
`{success: false, error: "UI not available"}` locally.
[Pi theme setting](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L2874-L2891)
[Pi fallback](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/modes/interactive/theme/theme.ts#L703-L722)

### Native extension working indicator

Native extensions can change the working message, hide the working display,
or supply static or animated indicator frames. Regular and fullscreen modes
use their existing editor border and keep the elapsed time and cancel hint.
Pi accepts styled terminal strings in custom frames. Native frames use plain
text in the active border theme. Retry, summary, and shell status are retained.

### Native extension collapsed thinking label

Extensions can override the themed `Thinking...` label for past and
streaming thinking blocks in both terminal modes. A blank label suppresses
the block and spacing while collapsed. Changes preserve each block's
expansion state and the recorded thinking content. Native labels are
limited to 16 rendered rows.

### Native extension editor paste

The native terminal handles Pi's `getToolsExpanded` and `setToolsExpanded` UI
methods. The getter returns the current session's boolean state. Changing it
applies the same rendering and status update as the terminal shortcut and does
not save a setting. An embedded SDK host supplies its own UI implementation.

Native `pasteToEditor` inserts literal text into the prompt draft without
dispatching key events. The main editor applies the same behavior to
extension, terminal, and text clipboard pastes. Pastes over ten lines or 1000
UTF-16 code units display a Pi-style marker. The full draft is available to
editor reads, submission, and external editing.

### Native custom message renderers

Native Rust and executable extensions can match a visible custom message by
type and format its details differently in collapsed and expanded views. The
first registration in load order wins. The terminal supports themed rows and
fallback rendering for missing, failed or slow callbacks. This presentation
does not alter the messages stored in the journal or sent to the model. SDK
hosts can reuse the callbacks with their own palette. In-process Rust
renderers can read the displayed journal record's timestamp for both live
and reopened messages. Older records without a timestamp pass `None`.
Executable renderers continue to receive the message and layout options
through the existing protocol. Native inline images retain their existing
rendering. The native API uses styled rows. Pi also supports arbitrary
components and additional renderer hooks. A separately built extension was
exercised in the fullscreen and regular macOS terminal modes for live
delivery, expansion, fallback, journal preservation and restored history.

### Native custom entry renderers

The terminal and Rust SDK can render branch-local custom entries without
sending entry data to the model. The first registered renderer for each
type wins. The terminal applies the active theme, leaves unregistered and
initially empty entries out of the transcript, and shows an error row for
failed renderers. Entry renderers share the native styled-row format. The
terminal retains up to 4,000 custom-entry candidates separately from
ordinary transcript history and gives already visible entries priority.

### Native Markdown transformers

Normal user Markdown, including user text that follows a skill block, and
assistant text and visible thinking use the native extension chain in
load order. Hooks see content width after transcript padding. Assistant
text and thinking use the journal's aggregated blocks with outer whitespace
trimmed for the callback. Restored messages provide the Rust journal record ID
and timestamp, while live text
reports its current streaming state. A failed hook leaves the preceding
Markdown for later hooks. Asynchronous terminal callbacks let the original
text render while a transformation is pending. Regular and fullscreen
terminals use the same display path, and SDK hosts can apply the chain to
their own views. The terminal allows one second per callback and skips inputs
or replacements over 256 KiB. The terminal's Markdown renderer processes
Mermaid blocks after the extension chain. The persisted message and model
context retain their original content.

Extensions can also opt in to the fallback Markdown of visible custom
messages. Rust extensions implement `handles_custom_markdown_transform` and
`transform_custom_markdown` with a dedicated `CustomMarkdownTransformContext`.
The normal Rust hook and its message type enum keep their existing signatures.
Executable extensions advertise `custom_markdown_transform_hook` and receive
the existing `transform_markdown` request with `messageType: "custom"`.
The opt-in is independent of the existing user, assistant and thinking hook.
The terminal first tries the renderer registered for the custom type. When it
falls back to Markdown, the same bounded chain receives the joined text blocks
and content width. Live callbacks omit journal metadata. Reopened history
supplies the journal ID and timestamp. The fallback body keeps the custom
message theme. The journal and model context retain the original content.

### Terminal and native-extension checkpoint

The current implementation passed 41 workspace tests with all features, plus
Clippy for all targets with warnings denied. A PTY check exercised Japanese
input, streamed output, a real local `read` tool call against a fixture file,
notes persistence, and terminal restoration. A separately compiled Rust
`project_notes` executable was loaded twice, retained its journaled state, and
supplied that state through its request hook to a loopback model fixture.
These checks cover the native integration paths. Live provider sign-in and the
remaining feature rows above still need their own acceptance checks.

### Faithful terminal checkpoint

Markdown lists preserve the reference spacing between items in loose lists
with direct text paragraphs, including nested lists, and between block-only
items separated by blank lines, including within blockquotes. Tight lists remain
compact; blank lines inside fenced code do not loosen the enclosing list. Other block-only looseness and
layout cases still need comparison.

Markdown links use OSC 8 on terminals that advertise support, with a text-and-URL
fallback on unknown terminals and screen. `PI_HYPERLINKS=1` or `0` overrides
automatic detection; tmux is probed for its `hyperlinks` terminal feature.
Alacritty can advertise OSC 8 using an `alacritty` prefix in `TERM` or a
nonempty `ALACRITTY_WINDOW_ID` when it uses `TERM=xterm-256color`, matching Pi
v1.6.0 even when `TERM_PROGRAM` is unset.
Empty terminal-identification environment variables do not advertise OSC 8
support or indicate a tmux session.
On hyperlink-capable terminals, destinations beyond Pi's 8,192 UTF-16 unit
limit retain their visible link text without OSC 8. Wrapping therefore cannot
repeat a very long destination on every line.
[Pinned Pi hyperlink limit](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/tui/src/terminal-image.ts#L795-L815)
Bare HTTP and HTTPS URLs, `www.` links and email addresses use the same
terminal-dependent behavior. FTP URLs and other unsupported schemes render as
ordinary text. Bare URLs stop before CJK punctuation while explicit links
retain it in their destination. Markdown
delimiters inside bare links are treated as URL text before inline formatting,
while explicit links and code spans retain their normal interpretation.
Bare email links support ASCII dot-atom and quoted local parts, including
apostrophes, with URI-sensitive characters percent-encoded in the destination.
Unlike Pi, an unsupported Unicode local part or internationalized domain is
left unlinked rather than linking a fragment that names a different recipient.
Bare strings that are both a complete email address and a `www` URL are also
left unlinked; explicit Markdown links select the intended destination.
Domain literals are not recognized as bare email links.
Wrapped link fragments are closed on every rendered line, and control characters
in destinations cannot enter terminal escape sequences. Fullscreen clicks on
visible links launch the platform handler without a shell; dragging selects text
instead, and clipped or scrolled link positions are not activated.

The terminal now uses Pi v1.5.0 theme assets and schema, with attribution in
`crates/coding-agent/assets/NOTICE`. It renders Markdown, highlighted code, shaded
user/tool panels, collapsed tool output and separately styled reasoning.
`Ctrl+O` and `Ctrl+T` toggle tool output and reasoning. Reasoning received from
the provider is journaled for restoration and remains absent from ordinary
non-trace CLI output.

Collapsed tool output follows the built-in limits of upstream pi: no body for a
successful `read` (a failed one shows 10 lines), the last 5 screen rows for
`bash` and `powershell`, the last 20 screen rows for user `!` and `!!` commands,
the first 15 lines for `grep`, and 20 for `find` and `ls`. Failed `read` and
`edit`/`write` keep upstream's 10 lines; other tools show at most
`collapsedLines` source lines (default 5, clamped to 0-100). A hint reports
the hidden count and uses the configured `app.tools.expand` binding. Call
headings are not truncated. Unlike upstream, `write` does not preview the
written content, and `read` keeps the ordinary `read <path>` heading for skill,
documentation and context files. Custom result renderers receive `expanded` as
in upstream, and the host additionally caps their rendered rows when collapsed
so a renderer that ignores `expanded` cannot flood the transcript; upstream
leaves custom renderers to honour `expanded` themselves.

User settings and keybindings use the existing `~/.pi-rs` agent directory (or
`PI_RS_HOME` / `PI_CODING_AGENT_DIR`). Pi v1.7's `--agent-dir <dir>` overrides
both environment variables, accepts relative, home-relative and file URL paths,
and selects the last global occurrence before `--`. Native requires a separate
directory argument and rejects a global `--agent-dir=...`. In `mcp add`, both
spellings pass through after the stdio command, with or without a `--`
separator. Without the flag, the native
`PI_RS_HOME` precedence and default directory remain unchanged. The resolved
profile is inherited by children and included in terminal resume commands.
[Pi v1.7 agent-dir parsing](https://github.com/earendil-works/pi/blob/2126569de40d5595dd3f41f7af126001f04c1de0/packages/coding-agent/src/cli/agent-dir-arg.ts)
`/theme <name>` persists the selected
theme. `/reload` reloads settings, context, skills, prompts, native extensions, MCP,
keybindings and themes. Invalid keybinding files fall back to defaults and show a warning at startup and reload; a later valid reload applies the new bindings without another warning. Remaining application key actions are tracked above.

Scrollable native custom dialogs use `tui.select.pageUp` and
`tui.select.pageDown` in regular and fullscreen terminals. An extension action
bound to the same key takes priority over scrolling.
[Upstream selection paging](https://github.com/earendil-works/pi/commit/3bae85274a9ea64d035a8a35753c93031489b659)

In fullscreen mode with `fullscreenCopyOnSelect` disabled, the configured
`app.message.copy` shortcut copies the active mouse selection before falling
back to the last assistant message. The fallback reads a session snapshot, so
it remains available while a model turn owns the journal lock.

### Session checkpoint

Session names, labels and working directories are optional journal entries, so
existing v1/v2 journals continue to load. Branch copies receive a new session ID
and remapped record references, and preserve settled tool results. Managed
host-bound sessions remain protected from local import and fork.

The CLI now exposes `--name`, `--session-dir`, `--resume [file]`, `name`, `label`,
`clone`, `fork`, `export`, `import`, `copy` and `share`. The corresponding terminal
commands include searchable `/resume`, `/tree`, `/fork`, `/model` and `/theme`
selectors. Export refuses to overwrite an existing file. `share` currently uses
the authenticated GitHub CLI to create a secret gist and only uploads when that
command is invoked. Native JSONL imports preserve the complete journal. The upstream Pi JSONL import is covered in the later import checkpoint.

The checkpoint passed 63 workspace tests. Its PTY fixture exercised streamed
reasoning, a local read tool, theme and session-name persistence, native branch
cloning, HTML/JSONL exports, model discovery/selection and terminal restoration.

### Resources checkpoint

Native SDK hosts can explicitly load skill metadata snapshots from granted files
and format the visible skills with Pi's reader hint and XML escaping. Relative
paths require an explicit absolute base; parent components and non-UTF-8 paths
are rejected so rendering cannot change the file selected by the host. Hidden
model-invocation skills remain in the snapshot for explicit use. Reads follow
symlinks and do not grant later file access; no directories, packages or settings
are discovered implicitly. Hosts can explicitly grant recursive directories;
scans read local ignore files, skip hidden entries and node_modules, and stop at
an unignored SKILL.md. Directory grants authorize enumeration and ignore-file
reads and discovered skill-file contents throughout the granted subtree, including symlink targets outside it; they
are not a sandbox. Scans bound file, entry, ignore-byte, ignore-line and depth
counts. Each file is capped at 256 KiB. Read, ignore, parse and duplicate-name
errors fail the entire load, unlike Pi's per-file warnings and continuation.
Hosts own skill invocation and must authorize each later file read independently.

Native SDK hosts can load prompt template snapshots from explicitly granted `.md`
files or direct children of explicitly granted directories. No directories,
settings, or packages are discovered implicitly. Directory scans are bounded,
non-recursive and sorted, including hidden `.md` files and symlinks to files. The
snapshot retains source paths, frontmatter description and argument hint, and
Pi-style fallback descriptions. The SDK strips a leading BOM before detecting
frontmatter. It also strips a single BOM at the start of the fenced YAML stream.
Anchor normalization, tab recovery, and scalar span checks use that same UTF-8
stream and byte offsets. A BOM inside a quoted value remains part of that value.
For supported
unindented `description` and `argument-hint` keep-chomp scalars at the closing
fence, its newline adjustment covers trailing ASCII-space-only lines. That
adjustment has limited support for escaped keys and tags before the scalar marker.

When libyaml rejects a leading content tab in an implicitly indented literal or
folded scalar, the SDK can infer an equivalent explicit indicator from the
scanner's block tokens and retry validation. The first content line must start
with spaces, followed by the tab, and be deeper than its parent. For indentation
greater than nine spaces beyond the parent, the SDK reduces the prefix in the
scalar's verified source span while preserving its content and end boundary.
If the first scratch scan cannot find the edits, the SDK can retry once with
substitutions limited to candidate scalar content. This preserves unrelated
tab separators in flow collections. The same token and source span checks
apply to both scans. Tabs in indentation and over-indented leading blank lines
remain errors. The SDK validates the complete repaired frontmatter with serde_yaml.

The SDK can also recover a whitespace-only block that starts with a tab at
its nonzero parent indent. It verifies libyaml's failure position and lifts
the whitespace under an explicit indent of one when the run ends at
unindented input, a comment after the tab run, or the fence. A comment
ends the run at its marker and the scalar retains whitespace under its
original chomp mode. On a separate comment line, only spaces beyond the
parent indent contribute to the scalar. For a same-indent sibling, Pi consumes
the spaces before its token and the SDK resumes scanning it at column zero.
The SDK checks the rewritten scalar's
complete span and validates the document. Recovery applies when that block
accounts for the frontmatter's tab-indentation failure. One same-indent
block can appear before, after, or between batches of space-indented blocks.
Each transition checks the repaired token spans and the next scanner error.

A bare document-root block scalar can start at column zero with text or a
tab. The SDK verifies the root scalar event and scanner marks before lifting
the content and keeps document boundaries visible to the final parse. Block
scalar headers require whitespace before a trailing comment. The SDK checks the
separator in the same scalar event pass that supplies metadata adjustments.

After validation, the SDK uses libyaml scalar events for two metadata
corrections. Untagged core numeric scalars such as `0123` and `1e999` do not
supply a string description or argument hint, including when used through a
value alias. Untagged binary literals and signed octal or hexadecimal
literals used as these fields or their value aliases retain their original
string spelling. Metadata keys may also be aliases, including explicit keys
and aliases separated from the following colon. Each alias uses the latest
preceding declaration of its anchor, including after a scalar or collection
anchor is redefined. Before validation, the SDK gives redefinitions distinct
local names to avoid serde_yaml alias ID collisions. It preserves the original
name width when an unused name of that width is available. It rewrites only
verified libyaml anchor and alias tokens and rejects a rewrite that changes how
libyaml parses the document, for example at its implicit key length limit.
After tab recovery, it applies the same rules to the repaired validation input
before parsing the whole document.
Malformed original YAML retains serde_yaml's syntax diagnostic. The SDK
retains its earlier behavior for the ambiguous `*key:` spelling that Pi
rejects. Duplicate keys after alias resolution, non-ASCII anchor names, tagged
keys and keep-chomp scalars under alias keys can also differ from Pi.
For literal and folded
keep-chomp metadata, the SDK uses the original scalar span to count breaks
in ASCII-space-only values. Clip-chomp and strip-chomp treat wholly blank
block values as empty even when explicit indentation is present. It also
removes an extra fence newline when the validated value differs from the
original decoded value by that newline
alone. These corrections cover escaped metadata keys, indentation and value
aliases. Explicit string tags may precede the block marker on the same line
or on an earlier line, with comments between them. Explicit binary scalars
count as non-string metadata, including through value aliases. For binary
classification, a verbatim tag URI must match without decoding percent escapes.
The SDK applies these corrections after validation and does not decode binary data.
Other explicit tags and some numeric spellings can still differ from Pi.

When recovering tab-indented content for a bare document-root string, the SDK
validates NEL, LS and PS as scalar content, following YAML 1.2. The recovery
applies to untagged and explicit string roots. The original source retains
these characters, and the validator still checks the complete YAML document.
The existing libyaml behavior applies elsewhere, including metadata values and
other tagged roots.

The SDK preserves serde_yaml's recursion limit: deeply nested frontmatter and
cyclic aliases are rejected even when Pi can load them. Unlike Pi, it also
rejects raw NUL characters, which are outside YAML's permitted character set;
escaped NUL in a double-quoted scalar remains valid. Unlike Pi's YAML parser,
libyaml accepts `*k: value` as an implicit block mapping entry when `k` is a
defined anchor.
These limits and the existing alias-key behavior apply to the whole
frontmatter, including fields other than the two metadata fields.
Reads follow symlinks, are bounded, and fail atomically on unreadable, malformed,
duplicate-name or missing files; Pi reports warnings and can continue. Expansion
and automatic command registration remain the host's responsibility.

Skill frontmatter treats non-string names as absent and falls back to the
parent directory. Only the boolean `true` disables model invocation;
other types leave a skill with a valid description available. Non-string
descriptions are rejected with a diagnostic. Prompt templates use the same
type-aware frontmatter parsing.

Project configuration follows a stored trust decision, with an interactive
trust selector and explicit `--trust` / `--no-trust` overrides. Context files
remain readable independently of project trust. `/skills`, `/prompts`,
`/skill:name`, prompt argument expansion and `/reload` are available.

#### Native project trust on macOS

On macOS, the initial terminal startup can dispatch `project_trust` to
explicitly admitted native extensions. The closest saved decision, including an
ancestor's denial, is a host decision. Explicit host overrides take precedence
over saved decisions, followed by user-level `defaultProjectTrust`. The
[upstream resolver](https://github.com/earendil-works/pi/blob/58df9e537e2fec8cba866027a93aecbaa629fcf8/packages/coding-agent/src/core/project-trust.ts)
dispatches its handlers before reading stored decisions. pi-rs
reserves the event for an unresolved `ask` in a workspace with trust-requiring
resources. CLI help and model listing, print and RPC, package commands, terminal
session switches, and managed workers use their existing trust paths. Reported
terminal resume commands also use the host trust path and require fresh
approval when the resume policy calls for it. Initial terminal launches with
extension CLI flags skip preflight because flag discovery may already have
started a registration.

Add the executable's literal relative path to `extensions` in the user
`settings.json` and admit the same path, registered ID, and lowercase SHA-256
under `projectTrustExtensions`. This example admits
`$PI_RS_HOME/extensions/company-policy`.

```json
{
  "extensions": ["extensions/company-policy"],
  "projectTrustExtensions": [
    {
      "path": "extensions/company-policy",
      "id": "company-policy",
      "sha256": "<64 lowercase hex digits of the executable>"
    }
  ]
}
```

Replace the placeholder with the digest from `shasum -a 256` for that file.
Each admitted executable is a regular, user-owned file directly in the user
extension directory. The source must be executable, match the pin, and pass
the normal configured extension filters. Admission rejects linked files and
overlapping workspace and agent roots. It never searches project, package,
transient CLI, or extension-discovered sources. `--no-extensions` and the
matching `--disable-extension` ID suppress the hook. Enabled candidates run in
user `extensions` order. Automatic user-layer extension and package discovery
excludes targets that resolve into an unresolved or denied workspace. Cached
package roots and candidate executables are checked too. Automatic user-package
Cargo preparation and uncached remote installs wait for project trust during
terminal activations and their managed workers. Manual approval or switching
from a denied project to a trusted session resumes deferred preparation
before the terminal starts its extension worker. After `/resume`, these
commands run from the admitted destination so Cargo discovers that session's
configuration even if the CLI originally started in a different directory.
When user packages are configured, a project or ancestor `.cargo/config`,
`.cargo/config.toml`, [`rust-toolchain` or `rust-toolchain.toml`](https://rust-lang.github.io/rustup/overrides.html#the-toolchain-file)
also requires a trust decision, even without `.pi`.
As with `.agents/skills`, the global home is excluded from
this scan. This extends [Pi's resource check](https://github.com/earendil-works/pi/blob/25340f2f7705d7c2032de3c85ba65dc0d25359f5/packages/coding-agent/src/core/trust-manager.ts)
to cover automatic native builds.

Print and RPC retain user-package preparation for external sources. For an
untrusted project, automatic Cargo commands run from the filesystem root
with a private `CARGO_HOME` for the install. This keeps the launch directory,
its ancestors and the user's Cargo configuration out of
[Cargo's configuration search](https://doc.rust-lang.org/cargo/reference/config.html#hierarchical-structure).
If the root contains `.cargo`, metadata and build commands stop.
A toolchain override file at the root also stops automatic Cargo
commands, including registry installs.
[Registry installs](https://doc.rust-lang.org/cargo/commands/cargo-install.html#configuration-discovery)
use Cargo's user-level configuration lookup in that private home. Offline
preparation can reuse an external registry index, downloaded crates and Git
databases. The private home excludes the user's Cargo configuration files,
credential files, extracted sources and build outputs. An offline build that
depends on a source replacement in the user's Cargo config needs an explicit
install or a trusted project.

Before automatically building external user packages from local or Git
sources for an untrusted project, the CLI checks the workspace root, local
manifests and target source paths reported by
[`cargo metadata --no-deps`](https://doc.rust-lang.org/cargo/commands/cargo-metadata.html).
Starting with [Cargo's selected packages](https://doc.rust-lang.org/cargo/commands/cargo-build.html#package-selection),
the CLI follows declared normal and build path dependencies, including
top-level workspace patch and replacement paths. A dependency on one
member of another workspace does not select its siblings. The release
build excludes [development dependencies](https://doc.rust-lang.org/cargo/reference/specifying-dependencies.html#development-dependencies)
and test, benchmark and example targets. Inspection does not fetch registry
crates for other platforms or tests. A local path in this scan resolving
into the denied project stops preparation before compilation, even for
optional or platform-specific dependencies. Cargo must be able to read
metadata for each visited workspace. If a workspace cannot be loaded
(for example, a member's test fixture is missing), automatic preparation
stops even if a parent crate could build that library alone. This check
does not sandbox build scripts from an approved source. Explicit package
management and the Rust SDK retain their own permission rules.

On macOS, terminal startup pins
the workspace when it can dispatch an admitted voter or uses a remembered
native vote, even when fresh voting is disabled. If a searchable destination
cannot be opened for reading, a valid inherited native vote can still use a
metadata identity for that destination. Session switches use the destination's
trust policy and skip fresh voting. Host policy and an empty voter list can
resolve startup without opening the workspace directory for reading. Implicit
approval for an empty project carries a metadata identity into settings and
resource loading. Scoped reads of project settings and `.pi/mcp.json` start
from a verified directory handle, including worker bootstrap and reloads.
Resolving a settings symlink
back through the workspace path returns to that handle, including absolute
links and relative links that leave and re-enter. Each path component uses its
parent directory's case policy. External targets retain
ordinary filesystem resolution, and a single lookup follows at most 40 links.
This binds the workspace path, while independent mount aliases and external
targets remain part of the surrounding filesystem. If the directory is
searchable but cannot be opened for a configured voter, startup offers manual
approval.
Explicit CLI extension and package requests retain their separate authorization.

Voter errors and undecided votes fall through to the next voter. If all abstain
or fail, the existing trust selector appears. The first yes or no wins, and
only a decisive vote with `remember: true` is saved. Native remembered votes
are stored with the directory identity in `native-project-trust.json`. The
shared `trust.json` keeps its path-based boolean format and takes precedence on
an identical path. A malformed or unreadable native vote file contributes no votes. Legacy
ancestor decisions and the normal host default or selector still apply. A
malformed legacy file remains an error. If an admitted extension asks to
remember its vote and the native store is malformed, the host reports the
problem and shows the manual selector without applying the vote. Manual choices
are saved separately in `trust.json`.
A stale native vote is ignored after directory replacement. A host decision
recorded during preflight takes precedence. The terminal preserves the
session's original workspace spelling for relative links. It checks the
canonical workspace identity for settings, packages, resources and worker
bootstrap, including when a workspace alias changes.

The macOS host invokes a verified copy inside the system sandbox with owner-only
scratch and a cleared environment. The child receives the canonical workspace
path and terminal mode. The profile denies workspace reads and grants no
general network or filesystem writes. Its execution allowlist contains the
copied executable and Bash for script voters. The launch closes inherited
descriptors on exec and rejects launch when descriptor coverage or scratch
ownership cannot be established. Startup waits for voter cleanup after
cancellation. Cancellation is checked under the trust-file lock and again
before publishing a remembered vote. Platforms without this sandbox use the
existing selector.

An admitted v1 executable receives its ordinary `describe` request augmented
with `"project_trust":{"type":"project_trust","cwd":"…","mode":"interactive"}`.
Rust extensions can use [`pi_rs_extensions::project_trust::serve`](native-extensions.md#vote-on-project-trust-at-terminal-startup)
to register the callback and keep the regular native protocol.
Its ordinary `Describe` result may include
`"project_trust":{"trusted":"yes","remember":true}`. Supported votes are
`"yes"`, `"no"`, and `"undecided"`. Omitting the field also abstains.
`"project_trust_error":"…"` reports a hook error alongside a valid registration.
A process or protocol failure preserves the trust fallback and skips the failed
registration for that terminal launch. No second `Describe` is sent. The host
defers preparation of an explicit local package that includes a failed voter
for that launch, so the terminal can still offer the trust selector. The host
reuses valid registrations during package validation and forwards them to the
terminal worker with the existing settings snapshot and resolved trust flag.
The worker rechecks the pin on the opened source file and retains those verified
bytes with the registration. Each ordinary callback launches a fresh private
copy, while the configured path serves as provenance. Voters must be able to run
from a relocated executable. Ordinary callbacks have the existing native
extension privileges. The startup guards rely on the OS filesystem and process
boundary, including trusted ownership of the agent and scratch roots. They
provide no containment against an actor that can already act as the terminal
user. Restart the terminal after changing a voter's executable or admission.

#### Skill discovery and invocation

As in Pi v1.5.0, the project `.agents/skills` trust check scans ancestors to
the filesystem root, excluding the global home directory. Discovery stops at the
first `.git` boundary, so an undiscovered skill above it can still prompt trust.
Explicit skill invocation sends Pi's `<skill>` block with the source location,
relative-reference directory and body. Frontmatter is removed, and optional
user text follows the block.
The TUI displays a folded skill panel with the configured tool expansion key.
User text remains visible below the panel, including when a session is reopened.
In fullscreen mode, clicking a skill panel toggles that panel independently.
HTML exports also fold the skill body and keep user text and images outside
the fold. Skill content, conversation messages, and branch and compaction
summaries render as Markdown.
Raw HTML is escaped, and Markdown images leave their alt text without loading
external image sources.
HTML exports show aborted and failed model requests and preserve any partial
answer. Imported Pi assistant errors retain their original message text.
When a Pi compaction includes a resolved system prompt, imports restore that
snapshot before replaying later system updates and resolve its tool names
against the current native registry. Earlier imports recover the snapshot
from the preserved Pi entry when reopening the journal. RPC message snapshots
include the active compaction's saved system message before the summary and
retain later system updates in transcript order.
Native compaction entries projected to Pi RPC and Radius share JSONL include
their saved system message and tool declarations. Reimport preserves the
effective section order, including sections removed and later re-added.
Pi's JavaScript object enumeration can reorder integer-like section names;
their relative order is not guaranteed when the JSONL is opened in Pi.
HTML exports fold the initial recorded system prompt and subsequent updates,
including changed sections and available, added, or removed tools. Tool
parameters expand to show types, required flags, and descriptions.
User shell executions appear in HTML exports even when excluded from model
context. The first ten output lines stay visible, with the rest folded.
Prompt-template arguments open quotes only at the start of a token. Apostrophes
inside words and unmatched opening quotes stay literal. Inside a quoted token,
a backslash escapes its matching quote, while other backslashes stay literal.
Quoted empty values keep their positions, and JavaScript whitespace separates
unquoted arguments. Positional arguments, defaults and slices use Pi's
placeholder syntax and expand only once.
[Pi's prompt-template argument parser](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/prompt-templates.ts#L25-L76)
Each directory contributes its first readable context file in Pi order
(`AGENTS.override.md`, `AGENTS.md`, `AGENTS.MD`, `CLAUDE.md`, `CLAUDE.MD`).
Context files are loaded from outer directories toward the workspace, and a
UTF-8 BOM at the start of a file is removed.
In a nested linked Git worktree, the worktree root's context file shadows
the main repository's context file of the same name.

The local CLI's coding profile can read and write absolute paths, including
personal skill files outside the working directory. Embedded users of
`CodingTools::new` retain the existing workspace-scoped profile; the CLI selects
`CodingTools::local`. A regression test covers that distinction. The resource
PTY check covered granting project trust, advertising a discovered skill and
expanding a quoted prompt argument before the model request.

### Local MCP checkpoint

As in Pi, an MCP connection advertises filesystem roots and answers
`roots/list` with its resolved workspace's file URI and directory name. A
server's stdio launch directory can be overridden independently. The roots
response contains the workspace location and no file contents. The default
initialize handshake offers protocol version `2025-11-25`, as in Pi 1.6.0.

MCP server `notifications/message` entries append to `mcp.log` in the agent
directory with the timestamp, configured server name, severity and logger.
Multiline continuation lines are indented. The log rotates to `mcp.log.1`
after 5 MiB, as in Pi. Native writers serialize appends and rotation across
processes, escape control characters, and bound each record to 256 KiB. On
Unix, the client restricts existing log files to the current user before
appending. The client bounds the time spent waiting for a log write so a
busy or unavailable log does not hold up server requests.

As in Pi, stderr from a stdio server is read through a pipe and is not shown
while the server works. When the server fails to connect, Pi adds the last
2,000 characters to the connection error. pi-rs keeps server-supplied text out
of its connection errors, so it appends the same tail to `mcp.log` with the
logger name `stderr`.

`pi mcp list --json` emits one JSON document with server state, source,
transport, tool names, per-tool exposure overrides, and resource capability.
Invalid entries are reported in `errors`. Both forms of `pi mcp list` report
a non-boolean `autoEnableCodemode` with its configuration file path, keep
listing the servers, and exit with a failure status. Both forms also
report malformed files and non-object `mcpServers` roots while continuing to
list servers from the other scope. Enabled connection failures also cause a
nonzero exit. An invalid trusted project override currently fails the merged
configuration as a whole, preserving pi-rs's existing override validation.
Unlike Pi, JSON transport descriptions omit stdio arguments and URL paths,
credentials, queries and fragments; failure messages are generic so these
reports do not expose configured credentials through connection errors.

`pi mcp login NAME` uses the effective HTTP server and OAuth settings from
the user configuration and the trusted project. `--local` requires a full
project definition. OAuth can be implicit for an HTTP server without an
Authorization header or provider authentication. An explicit
`"oauth": false` disables OAuth and must be changed before signing in.

MCP server `timeout` accepts fractional seconds. Native request deadlines
range from 1 ms to one hour. A legacy explicit zero keeps the one-second
timeout, and an omitted timeout defaults to 60 seconds. Logout accepts the
same fractional settings when it selects an HTTP server.

The MCP context includes a one-line server summary. A nonblank configured
description takes precedence over initialization instructions. Like Pi, the
summary skips blank lines and headings ending in a colon when a descriptive
line follows, and keeps the first heading if there is no descriptive line.

MCP tool names that exceed 64 characters after sanitization use Pi's
eight-digit SHA-256 suffix. Sanitization replaces each UTF-16 code unit outside
the allowed ASCII characters with one underscore. For short names that
normalize to the same spelling, pi-rs retains its original tool-only hash to
keep existing scripts working. When catalogs are published together, literal
short names take priority over generated aliases for newly registered tools.
If two new tools produce the same literal name, the first in registration order
keeps it. Conflicting tools use the server and tool hash, retrying with a counter
if necessary. Once published, each name stays bound to its server and remote
tool for the life of the runtime, including across catalog updates, withdrawal
and reconnection. A background connection uses an alias when its preferred
name is already reserved or belongs to an existing extension. A resource or
prompt helper and a server tool with the same spelling have separate reservations.
The registered script namespace keeps the full normalized server name.
Codemode uses that owner for `api`, `describeNamespace`, and scoped
`searchTools` calls. A server named `docs__v2` stays separate from a
`v2__search` tool on `docs`, even when the names share a prefix.
[Pi MCP tool ownership](https://github.com/earendil-works/pi/blob/db59616a6ff116e36e8d43dd711b887f04769428/packages/coding-agent/src/extensions/mcp/index.ts#L412-L451).
[Pi MCP naming](https://github.com/earendil-works/pi/blob/fd7752ffdf7d5bae8bbac2c57b529484b25c8d4b/packages/mcp/src/naming.ts#L9-L35).

`--timeout SECONDS` bounds discovery, sign-in, and preparation to save
(default 300 seconds). Before publishing credentials, login locks the
configuration files against concurrent pi-rs writers and rechecks the
selected server's authentication settings. Once credential persistence
starts, it can finish even if the deadline passes. Login leaves
`mcp.json` unchanged.

`pi mcp logout NAME --local` requires a server defined in the trusted project
configuration and removes credentials for that server URL. A partial project
override retains the global server's scope and does not satisfy `--local`.
Credentials are keyed by server name and normalized URL, so a project server
with the same name and URL as a global server shares its credentials.

`pi mcp add`, `pi mcp remove`, `pi mcp list` and `/mcp` use user-level
`mcp.json` and trusted project overrides. `pi mcp add` validates HTTP URLs before
writing, including when replacing a server. Native applies its existing
transport policy at that point, allowing HTTPS and loopback HTTP without
embedded credentials. `pi mcp remove` reports the selected file and suggests
`--local` or its omission when the other file defines the requested server. The native client uses rmcp 3.9 for
stdio and streamable HTTP. It exposes namespaced server tools and resource
listing/reading. Configuration can reference environment variables or bounded
credential commands. Server processes are isolated into process groups/jobs,
and the CLI closes connections after each run.
For agent runs, MCP servers connect in the background and enable their
discovery tools from configuration. Direct tools, including per-tool direct
overrides and servers registered while the first prompt starts, share a
deadline capped by ten seconds and the model timeout. The deadline starts when
a prompt will run the model, after command dispatch and input hooks.
Native reconciles the current registrations before waiting and again when they
change during the wait. It cancels withdrawn or superseded attempts, including
connections still waiting for discovery. A replacement starts after cleanup of
the previous connection. Completed connections for unchanged servers remain
available for publication. Current attempts share the original deadline,
including time spent waiting for cleanup.
If worker prompt preparation starts a declared connection that fails, its
automatic retry is deferred to a later prompt, even if another server's
declaration changes during the current wait.
A model selected in the terminal during initial discovery uses the discovered
tools and supplies the shell context when the next model request starts.
Once a server publishes tools, model requests and tool dispatch use the last successful
catalog while automatic `tools/list` rechecks run in the background. Each server
has at most one outstanding recheck, bounded by its request timeout and ten
seconds. A completed successful recheck can update the catalog at the next model
or dispatch boundary. A failed recheck leaves the catalog available for retry at
a later boundary. A list-change notification makes the catalog eligible for a
recheck. For a dropped transport, a call to that server or an explicit refresh
can reconnect. An explicit refresh waits for the resulting list. Signing out
cancels the server's outstanding recheck and closes its connection before
reporting success.
The MCP manager is available during startup. Late tools appear on subsequent
requests.
Native extension dependencies, explicit CLI diagnostics, and Radius share
preparation retain foreground discovery.
Model prompts and the open MCP manager reflect connecting and failed attempts.
The manager retains the current screen and selection through discovery updates.
Failure details identify the connection stage or local I/O issue without
including transport URLs, credentials, or server-provided error bodies.
Enable and Reconnect start connections in the background. A replacement
connection waits for cleanup of the same server's previous session, including
the bounded HTTP DELETE attempt after pending replies drain. If the manager's
wait expires, it reports the delay and a later reconnect can wait for the
same cleanup. The manager shows a background HTTP tool discovery failure
after session cleanup. Users can manage other servers during the wait and
connection. The
manager shows the connection progress and the latest failure. Exposure
changes saved in the manager apply to the pending connection. The catalog checks the current
configuration before adopting the connection. Disabling a pending server
cancels its connection attempt and removes it from the model's catalog.
For stdio, cancelling a handshake joins the child before cleanup completes.
Closing a stdio connection gives the server stdin EOF and drains stdout
during its shutdown grace period. Native then terminates any remaining
members of its process group or job and waits for the direct child. The
same cleanup runs before respawning after a protocol rejection. On
Unix, the adopting process reaps orphaned descendants. Runtime configuration
errors and worker startup resource reload errors cancel pending discovery and
wait for cleanup before returning. Cleanup includes a bounded DELETE for an
assigned HTTP session.

Native gives the outstanding catalog up to ten seconds
(capped by the model timeout) after argument preparation and authorization for
`tool_search` or a script host that needs a complete catalog. Blank search
queries skip this wait, using the query after extension changes. When discovery
needs a catalog refresh, earlier calls settle first and following calls run
afterward. With no pending startup or unapplied publication, `tool_search`
can run alongside other parallel reads.
A later `tool_search` in the same model reply can discover tools that Codemode
published. The search results become model-callable on the next request.
Native Codemode starts while MCP servers connect. Reading a member or
performing a calculation does not start a wait. As in
[Pi's discovery helpers](https://github.com/earendil-works/pi/blob/e89292e28adaaff5d033bd1e0bbc4d258d65dcc9/packages/codemode/src/discovery.ts),
`api`, `searchTools`, `describeTool` and `describeNamespace` can wait for
the named servers. A search across servers uses the tools already available.
`api({query: "..."})` also lists servers it could not search yet. `ALL_TOOLS`
remains a snapshot of the tools visible at script startup. Those names are
own properties of `tools`. Namespace views also enumerate startup members
whose paths split unambiguously. Discovering more names during a script
leaves the startup list and membership unchanged.
When shortening a tool name to the provider's length limit removes its namespace
prefix, the alias stays associated with the server that published it. After
discovery, scripts can call it by that exact registered name.
Disabling the built-in tool search leaves script-only and deferred tools
available to nested calls without adding their schemas to model requests.
An exact tool name listed in `ALL_TOOLS` or returned by discovery routes to its
registered owner without waiting for other possible owners. `describeTool` and
`api` can also look up that exact name without waiting for another server.
Later discovery replies omit late-arriving tools whose publication was
withdrawn, including when the server is retired. A retired attempt that the
script has seen settle no longer appears as connecting. A callable bound to a
published name still requires that exact name in its captured owner's callable
catalog.
When a server publishes an unshortened tool name shared by another server,
that name stops selecting either owner. This also applies when the other
server's tools were registered before the script started. Calls to withdrawn
tools reject through saved functions and through fresh lookups of the exact
published name. A later model call in the same reply rejects a withdrawn
name before authorization. The scheduler rechecks direct and nested calls
immediately before dispatch. A nested call still waiting for authorization
can be withdrawn by concurrent discovery in the same script.
Discovery and loose alias matching omit withdrawn tools,
while the current script's startup exports remain a snapshot. A call that
publishes the competing server updates loose alias matching even if that call
rejects. The next script starts with the updated selection. Tools selected by
their own published names remain callable.
The exact name takes precedence over generated and loose aliases in flat
lookups and within the selected owner in dotted lookups. For example, a
published `toString` tool is callable as `tools.mcp.docs.toString()` even
through a namespace saved before discovery. This call can also wait for the
server during initialization. Discovery exposes exact child members such as
`tools.mcp.docs.lookup.toString()` in the current script, including through a
saved reference to the `lookup` namespace. Tool functions retain inherited
methods such as `.apply()`, `.call()`, and `.bind()`. A loose dotted member
also prefers a unique discovered tool from that owner over a loose startup
alias, including through a namespace obtained before discovery. A loose alias
that matches tools from multiple servers is ambiguous at either `tools` or
`tools.mcp`. Both views resolve a unique loose alias from the tools currently
visible to the script, including names learned through discovery. An alias
without a `__` separator matches the whole name in these views. A withdrawn
publication stops contributing to the match. An unresolved flat callable uses
the published owner if that exact name has been discovered by the time it is
called.
For an unresolved flat name such as
`mcp__docs__v2__update` that could belong to both `docs` and `docs__v2`, native
checks the nested-call limits before waiting for either catalog, then compares
the original declarations from both before dispatch. Renaming a duplicate
during registration cannot turn an ambiguous pending call into a unique one.
A registered alias that matches another server's original declaration is also
ambiguous until the script discovers its published owner.
Native rejects incomplete or ambiguous matches. Unresolved dotted
members appended to a flat tool prefix use the same comparison. A folded
member match across competing pending server boundaries requires an exact
flat key. If `docs` exposes `v2__up_date` and `docs__v2` exposes `update`,
`tools.mcp__docs__v2__upDate()` reports an ambiguous namespace. Each exact
flat key calls its registered owner. If only one server has a folded match,
the absent exact key remains unavailable. This also keeps a withdrawn key
distinct from a surviving case variant. Crossing an embedded `__` in a
server name through a flat tool prefix requires the server's exact spelling.
When `docs__v2` is the only candidate,
`tools.mcp__docs__v2.update()` can call its
`update` tool while the server is connecting or after it has published.
Selecting a server namespace explicitly keeps that server for nested members.
An `api()` selector such as `mcp.search._lookup` waits only for the named
server, even when the flattened name could also belong to `search_`. For a
server selected explicitly, discovery and dotted calls match an exact member
name from before registration renaming ahead of a loose match to a published
name. This rule applies while discovering the server and in later scripts
after its catalog is registered. For a server whose name contains `__`, select
the exact server key first. Both `tools["mcp__docs__v2__items"]["_lookup__item__status"]`
and `tools["mcp__docs__v2__items"]._lookup.item.status` resolve the same old
member before and after registration when the server namespace is selected.
If the exact server key is also a partial path under a shorter pending server,
it uses flat resolution when both servers were pending at startup and the
startup catalog had no server declaration at or below that key. For example,
`tools.mcp__docs__v2.update()` compares both pending owners when `docs` and
`docs__v2` overlap and the tool key has yet to be published to the script.
Members appended to a flat prefix keep using flat lookup across embedded
boundaries. If a server key ends in a segment that matches a property of
`Object.prototype`, use the complete top-level key, as in
`tools["mcp__docs__constructor"].lookup()`. To disambiguate, use
`describeNamespace("docs__v2")` and call the exact tool key it returns.
Members of a selected namespace stay within its owner. A callable pending
prefix keeps inherited methods such as `valueOf` and `toString` until a
matching child is visible to the script. Before discovery, use the complete
tool key, as in `tools["mcp__docs__v2__valueOf"]({})`.
A visible old member path can include inherited properties such as
`toString`, `call`, `bind`, or `apply`. A callable tool at the parent path keeps
its function methods, and a joined member key can still select its child.
The exact flat tool name calls the owner that published it.
Awaiting, serializing, or coercing a namespace view does not call its tools.
Use the exact flat tool name for members named `then` or `toJSON`, such as
`tools["mcp__docs__v2__then"]({})`. A pending server with a dedicated namespace
view supports explicit `toString()` and `valueOf()` tool calls before discovery.
Exact namespace names take precedence over aliases, including when the selected
server's connection has already failed. Failed attempts participate in namespace
lookup only when the server or one of its tools is configured for Code Mode or
deferred exposure. Native accepts a case-insensitive namespace only when it
identifies one server. Calls use normal
nested tool authorization and dispatch. Missing members and failed connections
reject the call. Each wait is bound to the connection attempt
captured at script startup. Cancellation stops a wait. Reconnect, reload, and
shutdown discard superseded attempts.

Live Code Mode scripts can wait for an MCP server that was connecting when
the script started. Durable scripts use the catalog and namespace records
saved at admission. Replay keeps the original JavaScript bootstrap and its
fingerprint, so a later live connection or an updated list of tools cannot
change a recorded script's discovery results.

After initial discovery settles, the terminal
reports sign-in requirements from the initial attempts once and points to
`/mcp`. The MCP manager reports sign-in requirements from reconnects. The
manager and the worker's next sign-in check can use the challenge.
In the terminal, `/mcp` now opens a server list with each server's status,
scope, tool count and exposure. Select one to inspect its description and
the announced tools with their effective exposure. The view reflects the
configuration loaded by the running session. Reconnect restarts the selected
server and updates the available tools in the current session. The previous
tools are withdrawn if reconnection fails. If the selected server changed
on disk, reload the session before reconnecting. Terminal and loopback model
checks covered a stale tool being replaced, a failed restart withdrawing that
tool, and a later retry restoring access. Enable and Disable update the
configuration scope shown for the server and take effect in the current
session. The project-only action adds an override for a global server in a
trusted project. Exposure changes between codemode, deferred and direct
save to the server's effective configuration scope and update the model's
tool declarations without restarting the connection. Per-tool overrides
retain precedence. Extension-registered servers retain their extension scope
and their extension controls their enabled state and exposure. The manager offers Sign in for a server requiring OAuth
and Sign out for a live OAuth connection. Sign-in opens the browser, checks
the applied configuration before saving credentials, and reconnects the
server. If HTTP tool discovery fails after sign-in, the manager waits for
session cleanup before reporting the failure.
If a legacy HTTP `initialize` response supplies a session ID in its JSON
response headers and the body is cut short, native attempts to close that
session before returning the initialization error. Cancelling the initial
OAuth challenge probe leaves its session cleanup tracked, so a reconnect
waits for that cleanup too.
Sign-in can validate a read-only trusted project without creating
a project lock file there. Sign-out cancels pending tool discovery, removes the
server's live tools, and closes its connection before clearing its stored OAuth
credentials. A credential-store error leaves the server disconnected.
The sign-in panel shows the authorization URL and can accept
a pasted redirect URL if the browser cannot reach the loopback callback.
Both routes validate the callback origin, path and OAuth state. Loopback
tests covered nonstandard metadata discovery, browser and pasted callbacks,
a rejected state, sign-out and a reconnect failure after sign-in. Hosted
OAuth with a pi-rs client identity still requires live acceptance.

Trusted project overrides of a global MCP server reject unknown fields and
invalid values before applying any part of that override, so a typo or
`enabled: null` cannot silently enable a server.
Pi ignores invalid overrides and reports a diagnostic; native fails the
configuration load. Native additionally permits `oauth` in an override for its
existing OAuth controls, alongside Pi's `enabled`, `exposure`, and
`toolExposure`. Explicit project nulls are rejected; inherited global optional
`enabled`, `exposure`, and OAuth nulls retain native's absent-value behavior, while
non-null settings are validated. Project `auth.provider` remains forbidden.

Pi renders no MCP Apps, and neither does the pi-rs terminal. As an extension
beyond Pi, a program that shows them, such as pi-rs-tachyon on a phone, starts
pi with `PI_RS_MCP_APPS=1`. pi-rs then offers servers the
`io.modelcontextprotocol/ui` extension, and the details of a tool result name
its page under `piRsMcpApp` (`server`, `tool`, `resourceUri`, and `resultMeta`,
the result's `_meta` for the page); the model never reads them. `pi mcp app NAME` answers a page: it takes one JSON request on
stdin (`open`, `call` or `read`) and prints one JSON answer, reaching the server
that the folder configures at that moment under the same trust. A call to a
tool without `readOnlyHint` is answered with `confirmation_required` until the
request says `confirmed`. With or without the variable, tools whose
`_meta.ui.visibility` leaves out `model` are not offered to the model.

Resource and template listings omit MCP App `ui://` entries and entries whose
MIME profile starts with `mcp-app`, along with listing icons and `_meta`, matching
pinned Pi's prefix regex. This also hides non-App profiles such as
`mcp-app-extra`; the MCP Apps specification identifies `mcp-app` itself, so this
is a known Pi-fidelity limitation rather than exact profile matching. Native
resource tools remain namespaced per server and aggregate that server's pages.
If a resource or template omits its name, native uses its URI or URI template
in full and paged listings, matching Pi. Explicit empty names are preserved.
Tool and resource discovery treat an empty next cursor as the end of the list.
Full listings stop with an error on a repeated cursor or a continuation beyond
1,000 pages, matching Pi. Native also applies the bound to its prompt listings
and omits opaque cursor values from duplicate-cursor errors.
Within the existing initialization deadline, HTTP connections retry after
250 ms and 1 second on transient network errors, HTTP 408, 429, and 5xx
other than 501. Remote resource reads and listings, including paged listings
and templates, retry once on those HTTP statuses. Cancellation interrupts the
resource retry wait, and ordinary tool calls are sent once on these failures.
The client accepts numeric request IDs echoed as strings in streamed HTTP
responses. Matching progress tokens can also be echoed as canonical decimal
strings, as in Pi. Leading-zero strings remain distinct tokens.

For stdio and streamable HTTP tool calls, progress notifications matching the
request's MCP progress token renew its idle timeout. The live tool result shows
the server's message or `Progress N[/total]` when no message was supplied.
Progress for another request does not extend the deadline. The CLI can cancel
an active tool call even while progress is arriving. Resource requests retain
their fixed deadlines.

Loopback fixtures verified stdio discovery and tool execution, HTTP bearer
headers, resource reading, and the model/tool/model round trip. Credentials
were absent from captured CLI output.

As in Pi 1.6.0, HTTP 404 on a tool request carrying an MCP session ID triggers
one new handshake and one retry. Loopback checks cover reusing the original
arguments and native operation ID, stopping after a second 404, and sending
only one tool request on HTTP 503.

For MCP 2026-07-28, set `"protocol": "2026-07-28"` in the server entry
to start with `server/discover`. The existing pi-rs spelling
`"protocolVersion": "2026-07-28"` still works. When both fields are supplied,
a non-null `protocolVersion` wins, including when its value is unsupported.
With neither field set, or with `"protocol": "auto"`, native sends
`initialize` first. It tries `server/discover` after a matching JSON-RPC
rejection, an invalid result in a matching initialize response, a valid
initialize result selecting the stateless revision, or HTTP 400 on the
initialize POST. Other HTTP failures, broken connections before a rejection,
unmatched replies, and request timeouts do not select discovery. HTTP
discovery reuses the client and its proxy and authentication configuration
with a fresh MCP transport and no legacy session ID. For stdio, discovery
first uses the same process. If that attempt fails with a rejection or
connection loss, an omitted protocol setting permits one fresh process.
Before restarting, native closes the previous process's stdin and gives it
a bounded grace period, then terminates its group or job and waits for the
direct child. Explicit `"auto"` and a discovery timeout suppress this restart. Each
discovery attempt sends one request for 2026-07-28, even if a -32022 rejection
lists the same revision in `data.supported`. A JSON-RPC rejection can trigger
the implicit stdio restart. A successful discovery response listing only
other revisions does not trigger a restart after a definite stateless signal.
The first native request keeps ID 0 for older stdio servers. Discovery on
the same process continues with the next small ID. On HTTP, server requests
on that request's SSE stream retain their association after ID translation.
SEP-2260 still rejects restricted requests on unrelated streams. Stdio
continues to use rmcp's pending-request check because it shares one stream.
Cancellation preserves the sender's request ID space on both transports.
Only canonical unsigned decimal strings such as "0" and "8" can match
numeric client IDs. Server-originated request IDs retain their exact types
and spelling, including leading zeroes or signs.
In stateless discovery, native handles inbound cancellations as Pi does.
It looks up server-originated requests by exact ID and subscriptions by
normalized client ID. A matching cancellation can end both operations.
Stdio client cancellations send the original outbound wire ID. Modern HTTP
cancellations close the corresponding response stream.
[Pinned Pi receive behavior](https://github.com/earendil-works/pi/blob/c4031cfac9e6cea7141c73dc2548c5c2eef301fd/packages/mcp/src/client.ts#L903-L907).
Native accepts the upstream legacy revisions and retains 2025-01-01 for
existing servers that advertise it. An initialize result selecting any
other unrecognized revision fails before `notifications/initialized`.
Native
keeps its 10-second timeout cap per stdio startup attempt and across the
HTTP startup sequence, along with its existing HTTP retry policy.
[Pinned Pi negotiation](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/mcp/src/client.ts#L352-L389)
and [stdio restart](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/coding-agent/src/extensions/mcp/runtime.ts#L357-L392).

Legacy stdio servers
can send tool-list notifications after the default initialize handshake.
Unchanged notified catalogs are reused for up to 30 seconds. Legacy HTTP
servers and connections without an acknowledged subscription keep polling at
model request boundaries. Loopback checks covered notifications on both
transports and changes discovered through legacy HTTP polling.

For a retired connection, pi-rs cancels its rmcp service and gives cleanup up
to five seconds once it holds the service lock. Catalog refresh closes old
connections in the background. On Windows, both stdio launch paths use a
kill-on-close Job Object for the process tree. Upstream Pi's stdio transport
closes its local output pipes after about 2.5 seconds by default and uses a
Windows process-tree cleanup hook at host exit.
[Pi close deadline](https://github.com/earendil-works/pi/commit/11fa0516c3abbc78c00f62109d44adcc3277aa4b)
[Pi Windows cleanup](https://github.com/earendil-works/pi/commit/06034b15523137598092473f9b1847827dad9357).

OAuth HTTP calls that receive a typed 403 scope challenge can request consent
in the terminal or RPC UI. After consent, the browser requests the union of
the existing and required scopes with the saved client and callback. The
connection rebinds to the new credential generation and retries once with
the original operation ID. Declining keeps the existing credentials, and a
grant with insufficient scopes leaves the previous credential file in place.
Headless runs report the required scopes for an explicit login. Initial
discovery uses the scopes granted through `pi mcp login`.

Loopback RPC and PTY checks covered consent, decline, scope union, one retry,
and credential generation changes. The existing OAuth and live catalog checks
passed with the same implementation.

Servers that return JSON-RPC Method not found for `resources/templates/list`
produce an empty template list, including when a page cursor is supplied.
Other template errors remain visible.

### Remote model read operations

Native hosts can inject asynchronous `ReadOperations` through
`CodingTools::local(...).with_read_operations(...)` or create an independent
model-facing tool with `create_read_tool`. Access, optional image detection,
and file bytes come from the backend. Filename variants are probed in order
only when access returns an `Error::Io` with `NotFound`; other failures stop
resolution. When the first selected line exceeds the output byte limit, the
shell hint uses the selected candidate's spelling. Model read pagination, image
conversion, output limits, and cancellation remain host-owned. Backends may provide a
seekable reader through `open_file` to avoid buffering the complete file; the
local operations adapter uses this path and checks image size before decoding.
Backends that provide only `read_file` still return a complete in-memory buffer.
Dropping an operation future must cancel backend work. Blocking reader methods
must themselves return in bounded time; cancellation stops scans between reads
and is checked between image processing phases. The factory uses unrestricted Pi
path semantics and the backend enforces its own access policy. Scoped
`CodingTools::new` rejects
custom operations because local canonicalization cannot establish remote
symlink boundaries. This injection does not affect attachments or other tools.

Injected read, write, and edit tools resolve `~` using an explicitly configured
absolute backend home, never the host home. Use `CodingTools::with_remote_home`
or `RemotePathOptions` with the standalone factories. If no backend home is
configured, home-relative paths fail before invoking backend operations. Local
tools retain their existing host-home behavior. Backends remain responsible for
access control and their own path namespace.


### Remote model write operations

Native hosts can inject async `WriteOperations` through
`CodingTools::local(...).with_write_operations(...)` or create a standalone
model-facing write tool with `create_write_tool`. The backend creates parent
directories and writes content; the host validates model arguments and keeps a
mutation lock until each in-flight backend operation settles, even when the
caller drops its future. Local filesystem adapters use the canonical path and
share the local edit lock; remote locks are scoped to the backend instance and
backend-supplied resource identity within this process. Backends must map all
aliases to the same identity to serialize them. Cancellation is observed
between operations.
The backend is responsible for its access policy and must not return before its
write has settled. Scoped profiles reject custom operations because local path
checks cannot verify remote symlinks. These local locks coordinate participating
pi-rs operations; they are not a security boundary. The resolved target is a
pathname, not a pinned directory or file handle. An external process can
replace the target or a parent component after resolution and redirect an
operation under the old lock. Existing unrestricted local tools have the same
class of pathname race. Defending against hostile concurrent filesystem changes
requires handle-relative traversal, no-follow checks and a handle-relative
replacement protocol across supported platforms. `LocalWriteOperations` is a
basic Pi-style filesystem adapter. It checks file type before and after opening
and uses nonblocking Unix opens to reject FIFO substitutions; the default local
tool retains its atomic-write behavior.

### Remote model edit operations

Hosts can inject `EditOperations` using `with_edit_operations` or construct an
unrestricted model-facing tool using `create_edit_tool`. The backend provides
access, file bytes and writes; matching, validation, diffs and cancellation
checks remain host-owned. Backend reads return the whole file in memory. An
backend compare-and-replace operation can atomically reject an external change.
Injected edits require this capability by default. Hosts can explicitly enable
`allow_non_atomic_fallback` for Pi-compatible reread-then-write behavior; that
fallback leaves a race with outside writers between the check and write. The
injected local edit adapter requires this opt-in: it uses atomic file replacement
and preserves permissions, but cannot provide atomic comparison. The default
built-in local edit retains its existing behavior.
Local adapters bind operations to the canonical target used for their shared
filesystem lock, so retargeting the original symlink while waiting cannot redirect
the mutation. For missing files, native also queues possible case aliases on local
volumes and remote backends. Each path component is compared independently,
so an opaque parent directory does not change filename matching. Case folding
is only for scheduling. The backend still selects the actual file.
Remote edits reserve candidate paths and any available resource
identities before checking access. If identity lookup fails for an alternative
spelling, the edit still reserves its path and checks backend access in turn.
A later write to a reserved path or identity waits for the edit.
The operations must use the same backend `Arc` allocation and map aliases to
the same resource identity. Unrelated identities can proceed after the edit
has registered its candidates. Distinct backend objects have separate queues. Locks remain held until in-flight
operations settle, including after a caller drops its future. The backend must
enforce its own access policy, and scoped profiles reject custom operations.

### Remote model shell operations

Native hosts can supply streaming `BashOperations` with
`CodingTools::local(...).with_bash_operations(...)` or create an independent
model-facing bash tool with `create_bash_tool`. The configured command prefix,
spawn hook, working directory, timeout and cancellation reach the backend.
Injected remote backends receive an empty environment by default; the spawn hook
can add selected values, or `ShellConfig::with_remote_environment(true)` opts
into host environment and session metadata inheritance. The built-in local adapter
continues to inherit the local environment. Model output, progress, truncation, timeout handling and
programmatic output remain host-owned. Backends enforce their own access policy
and must stop work when cancelled or dropped. Scoped `CodingTools::new` rejects
custom operations. User-shell extension operations remain separate.

`create_local_bash_operations` exposes the local execution backend for hosts
that wrap shell operations.
The local model-facing bash paths report Pi's missing-working-directory
diagnostic before attempting to spawn a command.

Native hosts can inject backends with the standalone `create_grep_tool`,
`create_find_tool`, and `create_ls_tool` factories in the corresponding
`pi_rs_remote_*` crates, or use `create_remote_read_only_tools` for one shared
backend. Rust's `GrepOperations` delegates the search to the injected backend.
Pi's `GrepOperations` customizes path probing. Remote search in Pi requires an
execution override.

When both operations are installed on one `CodingTools`, its read tool can page
the host-side full-output transcripts produced by its shell tool. Independent
factories can share a session-scoped `ShellOutputStore` via
`create_bash_tool_with_shell_outputs` and `create_read_tool_with_shell_outputs`.
A candidate can bypass the read backend when it matches a published host path
before the backend's lexical path resolution. Keep the store within one trust
boundary.
Shell progress checks that the spill name still identifies the open file and
that its size matches the output received so far. Final results perform the
same check after syncing the file. These checks describe the name at the time
of observation. If saving or verifying the spill fails, native shell tools
retain the bounded output and report the spill error where the tool supports
that metadata. A failed spill can leave a partial file in the temporary directory.

### Image and file-tool checkpoint

Local write and edit operations support text files larger than 4 MiB. New
files follow the process umask and edits preserve existing permissions. File
mutations run off the async runtime and check cancellation while holding the
per-file lock, including immediately before committing the replacement.
Lock acquisition also observes cancellation while another writer is active.
The built-in local `write` uses atomic replacement. Unlike Pi's in-place write,
it can replace a read-only file when the parent directory permits replacement,
requires permission to create and replace entries in that directory, and leaves
other hard links pointing at the old file. A permission preflight alone cannot
bind the check to the file that a later pathname replacement will affect.
On Unix, unrestricted `write` reports Pi's `EISDIR` open diagnostic for
directory targets and `EEXIST` or `ENOTDIR` mkdir diagnostics for file
components in parent paths. These diagnostics name the requested path, including
when a symlink leads to the directory or file. RPC user shell commands accept empty and whitespace-only scripts. User shell
output strips terminal escape sequences and control characters before streaming
and saving the transcript.

For text reads, Pi exposes the displayed page as both text content and a
`structuredContent` string. Native agent tool-result events receive this string
through operation-correlated transient metadata, including continuation and
truncation notices. The journal, SDK observers, result hooks, direct calls and
programmatic calls retain their existing `Outcome` variants, and the public
`Notification` variants are unchanged. In-process partial patches preserve
the structured value when they only update metadata, and discard it when they
explicitly replace output, including with the same text. Custom host hooks may
opt in to reporting output-field presence; native executable extensions negotiate
that capability and forward the field-presence result across the process boundary.
A duplex host remains available for nested calls even if it cannot send custom
messages. Single-shot and duplex presence responses allow only the fixed wrapper
overhead; the underlying outcome and nonterminal frames still obey their original
limits. Older executables and opaque overrides remain conservative when field
presence is unavailable. Image reads use the same transient event path to project
Pi's image structured result with its MIME type, encoded data and displayed note;
image omission results project the note as a string. Existing image and event
size limits remain in force; attachment-reference results are not synthesized.
Structured image outcomes accept metadata-only result patches without losing
content or the transient structured value; explicit text replacement discards
both. Changing the error status of a non-object structured payload remains
unsupported.

The read tool runs file I/O and image decoding off the async runtime.
Cancellation returns promptly and stops the text scan between buffers, even
while scanning a single long line. Directory listing runs off the async
runtime and checks for cancellation during enumeration and metadata reads.
It sorts lowercased filenames with Unicode collation, using the process
locale for language-specific ordering before applying the entry limit.
Unrestricted local `ls` on Unix orders collation ties by the original filename
bytes, matching Pi's stable sort over Node's byte-sorted directory scan. The
same order applies whether or not a limit cuts the listing short. Unrestricted
Windows, scoped local and injected listings keep their scan order for ties.
On Unix, an unrestricted directory listing denied by the operating system
reports Pi's `EACCES` scandir message with the requested absolute path.
Local and injected `ls` select the locale in Node's environment order:
`LC_ALL`, `LC_MESSAGES`, then `LANG`, including an explicitly empty value.

`read` returns bounded PNG image content for PNG, JPEG, GIF, WebP, BMP and TIFF
inputs. It preserves alpha, avoids upscaling and reduces large images before
serialization. The Ollama-compatible adapter forwards image tool results as
image content blocks in a following user message, keeping the original tool
call/result pairing. The TUI displays an image placeholder rather than base64.
Kitty and iTerm2 terminals display supported images inline.

`edit` accepts both batch and legacy single replacements, emits a unified diff,
and serializes cooperating file mutations across processes. The Windows coding
profile selects PowerShell. Local PowerShell launches default
`POWERSHELL_TELEMETRY_OPTOUT` to `1` after the spawn hook. An existing value,
including an empty string, is preserved. This default does not affect Bash
or injected remote backends. Windows CI exercises PowerShell output, timeout
and descendant-process cleanup.

On Windows, each shell configuration reuses an absolute Bash or PowerShell
path while the file exists. A missing executable triggers a new lookup.
Cloned tools share the lookup, with separate results for the two shells.
Relative `shellPath` values still resolve against each launch directory.
Unix shell resolution is unchanged.

`grep` and `find` run off the async executor and observe cancellation during
directory traversal. `grep` also checks cancellation between file reads, even
when a file produces no matches. Local `grep` and `ls` report the resolved
absolute path when the target is missing, and `grep` clamps a zero match limit
to one as Pi does. Grep honors requested context beyond 1,000 lines and
still applies the 50 KiB output limit with truncation metadata. Unrestricted
local `grep` also accepts match limits above 100,000. Context searches spool
match positions and accounting records to temporary storage, keeping output
and match bookkeeping memory bounded while counting every selected result.
Temporary-storage failures are reported as I/O errors. Scoped tools retain
their 100,000-match ceiling. Unrestricted local grep accepts numeric limits,
clamps them to at least one and uses Pi's numeric comparison and notices.

### Model-selection checkpoint

The public Rust `ModelCatalog` supports Pi-style synchronous inspection of
configured models by exact provider and model identity. Hosts can list model
descriptors, find an exact pair even when it has no metadata, or find a provider
and list its registered models. The Rust catalog reflects the host's immutable
registration snapshot. Reads expose descriptive metadata and perform no config
I/O, credential resolution, provider probes, or route fallback. Hosts publish a
new snapshot when definitions change. Providers appear once they have a
registered model.

Native hosts can build a `ModelCatalog` from explicitly authorized provider,
endpoint, protocol and model definitions through `ModelClientFactory::catalog`.
Optional metadata describes entries. A missing credential or invalid entry
fails the catalog as a unit. SDK hosts that want Pi-style fallback can pass an
authorized default to `ModelCatalog::session_builder_with_fallback`. It
restores an exact authorized historical model first and reports a missing
provider-qualified model through `AgentSession::model_fallback` when it
commits the supplied default. The host chooses the default and may keep
using the exact-only builder. Automatic provider discovery, credential
refresh, and selection for provider-less legacy history remain host-owned.


Native SDK hosts can construct OpenAI-compatible chat, OpenAI Responses,
ChatGPT Responses, Anthropic Messages, Gemini and Amazon Bedrock ConverseStream
clients from an explicitly supplied credential snapshot, provider identity and
endpoint, then register them in a host-owned model catalog.
The factory does not perform implicit credential or model discovery, OAuth
refresh, proxy discovery, model metadata probes, or network I/O at construction. Gemini
uses a base URL and appends model-specific streaming paths. Hosts own endpoint
policy and existing clients outlive replacement of the credential snapshot.
Unauthenticated chat clients require a separate explicit factory method. Typed
clients let hosts supply provider/model configuration; the factory does not
automatically infer that configuration.

Bedrock sends an authorized API key or bearer token using the bearer auth
scheme. The generic catalog constructor obtains the region from a regional
AWS Runtime hostname. A host with a custom Runtime endpoint supplies the
region through the typed `bedrock_client` factory. The explicit endpoint, region
and credentials take no input from AWS environment variables or profiles. This
path uses a direct transport without proxy discovery. The AWS SDK still supplies its standard transport metadata. Hosts that use a
rotating credential provider can supply their own AWS SDK configuration through
`Bedrock::from_sdk_config`.


`/thinking`, Shift+Tab and `--thinking` select a reasoning effort. Selection is
persisted with the active session branch alongside the model. The picker and
cycling use the selected model's levels from its catalog, configuration, or
provider discovery when available, with adapter-specific defaults as a
fallback. At startup the CLI clamps to known levels and preserves the requested
effort for Chat Completions when levels are unknown. The default local Ollama
mapping sends off as `reasoning_effort: none` and maps `xhigh` and `max`
to `high`.

The model and thinking selectors accept Ctrl+S to save a startup default.
`/settings` currently edits tool-output and thinking-block visibility and saves
model/thinking defaults. `/settings-json` displays the resolved settings.

### Native SDK saved API keys

`pi_rs_coding_agent::auth_factory::AuthFileReadGrants` reads a Pi-format
`auth.json` into an owned `HostAuthSnapshot` for the native model client
factory. The caller supplies one absolute file path and exact provider and
endpoint grants. An endpointless entry is usable only on granted routes. A
pi-rs entry with a saved endpoint must also match that endpoint. File contents
can supply variables for key expansion, including Pi's `$$` and `$!` escapes.
Closed braced references with invalid names are preserved verbatim. A missing
closing brace leaves the opening dollar sign literal and scanning continues.
The pi-rs `literal` flag preserves the key verbatim.

Each load reads the file afresh and leaves existing clients and snapshots
usable. The caller owns the lifetime of each client and should load the file
off the UI thread. A saved empty API-key string leaves only its route
unconfigured, including when `literal` is set. This matches upstream Pi's
treatment of an empty stored key as unavailable for authentication. Unresolved
variable or command references and OAuth entries also leave the route
unconfigured. The SDK rejects the entire new snapshot if an applicable API key
has the wrong JSON type or violates SDK key validation, including nonempty keys
with whitespace or control characters. The SDK host controls ambient environment
access, OAuth, and any credential writes.

For SDK reloads, the host loads one immutable credential snapshot and builds a
complete replacement with `ModelClientFactory::catalog` before publishing it.
This preserves the last valid catalog on a read or build failure, following
Pi's snapshot retention on auth reload errors. A replacement changes future
lookups. Retained clients keep their original credentials and exact routes.
The SDK rebuild is explicit and performs no provider discovery or OAuth
refresh. See [the embedding guide](sdk-embedding.md#reload-saved-keys-and-model-routes).

### Native SDK model availability

Pi's model registry exposes `getAll` for known models and `getAvailable` for
its current availability snapshot. Native hosts that supply model
definitions can use `ModelClientFactory::catalog_availability` to obtain a ready catalog
and an ordered list of model identities missing an exact provider/endpoint
credential binding. This covers local configuration for a picker. Provider credential
validation and availability refresh remain with the host. The strict
`ModelClientFactory::catalog` build continues to require every binding.
[Pinned Pi model registry](https://github.com/earendil-works/pi/blob/82edea440bb6a49224ea92cad8bf2fdd1caee2f1/packages/coding-agent/src/core/model-registry.ts#L64-L85)

For file-backed pickers, `ModelFileReadGrants::snapshot_availability_with_api_keys`
uses the same granted declarations and override selection as the strict
loader. The result pairs an ordinary snapshot of ready clients with exact
model identities missing credentials after applying host binding and
opted-in file key precedence. Ready models retain their file-based thinking
bindings. Pi queries its current availability snapshot. Native availability
here describes local bindings and client construction.

### Native SDK model file catalogs

Embedded hosts can build an immutable catalog with
`pi_rs_coding_agent::model_file::ModelFileReadGrants`. An explicit file path and
exact provider, API, and declared base URL grants select custom chat models
from a Pi-format JSON object with a required `providers` object. Line comments
and trailing commas are accepted. Provider fields
are inherited unless the model
overrides them. The grant supplies the actual request endpoint and the model
factory supplies its exact credential. Repeated chat IDs on the same exact
granted route use the last declaration, with no metadata or thinking settings
carried over from the earlier declaration. `modelOverrides` apply to the
selected declaration, including partial prices and per-key `thinkingLevelMap`
overrides. A zero token limit on any granted declaration or its selected
override fails the load before it can be hidden by a later value.
[Pi model composition](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/coding-agent/src/core/provider-composer.ts#L305-L345).
If a repeated chat ID has a granted declaration and another on a different
or ungranted route, the entire load fails, regardless of order. Standalone
ungranted declarations remain outside the catalog. This applies to both
`load` and `snapshot`. Direct catalog registrations still reject duplicate
identities. An explicit map exposes Pi's ordered
selectable levels through `ModelCatalog::thinking_levels`. Null entries
disable levels, extended levels require a mapping, and a non-reasoning model
with a map exposes only `off`; binding rejects an explicit off string that cannot be sent. Declarations without a map retain `None`.
The ordinary loader still constructs a default client per granted route.
Hosts can opt into per-model wire settings through
`ModelFileReadGrants::snapshot` and `ModelFileSnapshot::bind_thinking`.
The snapshot retains exact routes and the resolved host or explicitly
granted file credentials. Each binding clones the authorized adapter and
uses only the selected model's effort map and the thinking-related
compatibility fields. Headers and other transport options stay under host
control. Codex Responses declarations use the Codex transport.
The SDK defaults to SSE and uses a host-supplied OAuth access token on the
exact `openai-codex` route. The typed client lets hosts select another Codex
transport. ChatGPT plan clients use the separate `openai-responses` API.

| Snapshot route | Effort handling |
| --- | --- |
| OpenAI-compatible Chat Completions | Sends the exact string through the native format. Standard chat omits unmapped `off`. OpenRouter and string-thinking default to `none`. Provider toggles and templates can only send custom labels when their format has an effort field or a template variable. Unknown formats and incompatible mappings return `UnsupportedMapping`. |
| OpenAI Responses, Codex Responses, ChatGPT plan | Sends nested `reasoning.effort`. For `off`, the explicit string is literal and the default is `none`, without a reasoning summary. The GitHub Copilot off path omits the field and rejects an explicit off mapping. ChatGPT plan keeps its existing endpoint restriction. |
| Anthropic Messages | Adaptive models declared with `compat.forceAdaptiveThinking` send `output_config.effort`. Budgeted thinking uses token budgets and rejects explicit active effort strings. An available unmapped `off` selects the native disable control; explicit off mappings are rejected. |
| Google Gemini | Resolves case-insensitive known Google effort names through the adapter's discrete-level or budget control. An available unmapped `off` uses the native disable control; explicit off mappings are rejected. Active selections require a supported model family and an effort that the family supports. An active level cannot map to `off`. |
| Bedrock Converse | Uses adaptive Claude `output_config.effort`, nested GPT `reasoning.effort`, or the explicit flat `reasoning_effort` field for GPT-OSS and other models that use a declared effort map. Budgeted Claude thinking rejects explicit effort labels. Models declared non-reasoning omit the reasoning fields. Bedrock file snapshots require a supported regional Runtime endpoint. |
| Pi Messages | Upstream and native wire send the canonical Pi level in `options.reasoning` and omit it for `off`. A distinct active provider label and any explicit off mapping are rejected. Supporting such a label would require a negotiated Pi Messages wire field. |

For other provider-specific formats, the next step is to add the missing
adapter setting and test its payload before allowing a file binding to use it.
For example, budget-only Anthropic models would need a typed budget policy
rather than a string effort, and new Gemini discrete levels need matching
model-family and wire-enum support. The file snapshot does not probe for
capabilities or validate the provider's acceptance of opaque effort labels.
[Pinned Pi API adapters](https://github.com/earendil-works/pi/tree/c863bdf19c4b18af6491935248972e763e10ef33/packages/ai/src/api)

The native SDK supports `NativeModelApi::PiMessages` and `api: "pi-messages"`
model declarations, including a host-authorized `radius` route. The SDK grant
contains the complete Messages request URL, which upstream derives by
appending `/messages` to the model base URL. The model file's declared base URL
selects the grant. Both host credential kinds and explicitly granted file keys
use the bearer scheme. SDK clients share the CLI's transcript encoding,
SSE decoding and endpoint-scoped replay. SDK construction and preparation are
offline and do not use the CLI's on-disk context fingerprint key. Inference
uses the granted endpoint directly with redirects and
implicit proxies disabled. The host supplies any refreshed credential and
catalog metadata. Radius account discovery, OAuth refresh and environment
defaults belong to the CLI. Loopback coverage exercises both credential
kinds, ambient configuration isolation and redirect rejection.
[Pinned Pi Messages API](https://github.com/earendil-works/pi/blob/b882d08f34f8/packages/ai/src/api/pi-messages.ts)
[Pinned Radius provider](https://github.com/earendil-works/pi/blob/b882d08f34f8/packages/ai/src/providers/radius.ts)

Hosts may resolve saved key variables with
`AuthFileReadGrants::load_with_variables`. The resolver receives the exact
route and variable name after checking saved inline values, and the loader
never consults process environment variables itself. Catalog and key reloads
produce independent snapshots.

The optional file-key loader can use a provider's configured API key when the
host grants the same route for file keys. Credentials already bound in the
factory take precedence. Host-supplied variable values are resolved once per
eligible route, and key commands remain outside this factory.

### Regular terminal checkpoint

`--tui-mode regular` (or `tuiMode` in settings) keeps completed messages and
overflowing live text in normal terminal scrollback. If later Markdown
changes a line above the viewport, regular mode rebuilds the transcript.
Matching rows are retained when the turn completes. The bounded Markdown
fallback preserves blank runs from a top-level paragraph to the next visible
block, including gaps with repeated or unused reference definitions and
comment-only blocks. The fallback uses the comment ranges from the render
parser, so long comments and gaps around display math preserve their spacing
without reparsing the gaps. An indented comment immediately following
paragraph text retains its line break in both paths.
After the render deadline, those gaps keep their blank rows and display math
uses its original source, including delimiters.
A complete image can move to scrollback with following live text. A partially
visible image uses the active crop until all of its reserved rows leave the
visible body.
iTerm2 history output uses screen-sized bands for images taller than the
terminal. This path was checked with synthetic placement commands and crops.
Resizing during a live turn rebuilds the transcript and composites any
picker or dialog over the visible body. Popup rows do not enter scrollback.
The fullscreen default remains available. Both
modes passed the same PTY sequence for project trust, quoted prompt expansion,
model/thinking selection, settings, tools, exports and terminal restoration.
Display options, theme changes and terminal resizing now redraw the retained
history in regular mode. Full redraws clear the viewport and scrollback before
replaying the transcript, matching the reference renderer.

Ctrl+P / Ctrl+Shift+P cycle discovered models. Custom session-action bindings
and Ctrl+X copying use the same journal operations as their slash commands.
The checkpoint passed 76 workspace tests and all-target Clippy.

### Owned SDK checkpoint

Native SDK hosts can expand slash commands against an already loaded
`&[PromptTemplate]` with `template_resources::expand_prompt_template`.
The SDK and CLI share exact, case-sensitive name matching and Pi-style quoted
arguments, defaults, slices and non-recursive insertion. The SDK uses the first
match in the supplied slice, and the CLI keeps its existing resource ordering
and skill dispatch precedence. The Rust helper returns `None` for a non-match,
so hosts can handle the original input according to their own dispatch policy.
A matched empty body returns `Some(String::new())`. The helper only uses the
in-memory snapshot. Hosts control resource grants and submission.
[Pi prompt-template command expansion](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/prompt-templates.ts#L321-L341)

`SessionBuilder` and `AgentSession` own a model, registry and journal across
multiple prompts. `SessionControl` supports steering, follow-up input and abort
from another task. Subscribers receive bounded, owned events without blocking
the agent loop. The API also exposes extension commands, compaction, summary,
checkout and in-memory forks. Explicit asynchronous close releases shared
extensions after the last fork closes. Managed host-bound sessions continue to
use the existing host API.

For shutdown, `SessionControl::request_shutdown` permanently cancels current and
subsequently registered runs; the owner still awaits the operation and calls
`close` to finish cleanup. Ordinary `abort` remains limited to the active run.
This is a native embedding control rather than an upstream Pi API.

SDK tests cover follow-up consumption, abort during a model stream, shared
connection lifetime and retaining an independent fork history.
The Tauri mock fixture also accepts a host-built session, including a persistent
journal and host-supplied system prompt. Its close operation survives cancellation
of the requesting IPC call, shares its result with later callers, and releases its
session after completed shutdown. It does not provide resource discovery or live
session replacement.

Owned SDK sessions expose configured extension command names, collision-resolved
invocations, descriptions, and source provenance for host command pickers. Hosts
combine these with their own built-in commands, skills and prompt templates, and
explicitly route an invocation through `invoke_registered_command`; unlike Pi,
`prompt` does not dispatch slash commands. Source paths are lossy UTF-8 display
strings. The list does not reflect temporary per-request registry refreshes.

Owned sessions restore the registered model client as well as the model name
when reopening, navigating branches, or forking. Context-window queries and
idle input hooks use that branch's client too. Register clients for historical
model names with `SessionBuilder::branch_model` or
`AgentSession::register_branch_model`; an unavailable client is reported
instead of sending to a different one. An embedding host can opt into
`SessionBuilder::historical_model_resolver` for provider-qualified selections.
The synchronous resolver receives the historical provider and model, resolves
the effective endpoint and credentials from trusted host configuration, and
returns an exact client, a different provider/model client, or unavailable.
For a fallback the SDK commits the chosen identity, clears the thinking level,
and exposes both identities through `AgentSession::model_fallback`. The SDK
rejects a fallback before committing if that provider/model already has a
different client. An existing matching client must be the same `Arc`. A
revocation during startup resolution aborts construction before the journal
records a replacement selection. A revocation during the write fails
construction and blocks publication of the entire staged client set. A
selection already written to disk requires a new authorized registration
before dispatch. Conflicting in-flight registrations are rejected before the
journal write. The SDK cannot verify an opaque
client's endpoint; the host must enforce endpoint-bound
credentials. Unqualified legacy selections never invoke the resolver, and
existing exact registrations take precedence. The resolver runs on session
construction and before checkout, tree navigation and forks; forks retain the
resolver for later navigation. It resolves before transition hooks and file
publication. Fallback checkout and tree navigation persist the destination and
replacement selection in one record, including for a branch summary. The
fallback clears thinking and a competing registration cannot be overwritten.
If a host revokes clients during a successful transition write, the SDK emits
the committed record and reports the successful transition, while subsequent
dispatch fails closed until an authorized client is registered. Persistent
forks resolve pending handoffs from the complete source journal before selecting
their branch and validate their complete snapshot before
publishing and retain the locked published file handle.
Failures before publication remove the temporary snapshot and do not replace a
destination. As with existing journal export, a directory-sync failure after
the atomic publish can leave the complete destination in place; callers should
inspect it before retrying.
Construction fallback commits a single native selection record even after an
imported Pi source, using a distinct timestamp so older projections retain the
change. Older journals remain readable; journals containing the new transition
records use journal version 4, which version 3 readers reject rather than
silently ignoring the fallback selection.
Hosts can also explicitly call
`set_model` or `set_model_with_hooks` to select another client. The hook-aware form installs the replacement after
recovery and before startup hooks and any turns they trigger.
If a startup-triggered turn fails after that replacement, the model-selection
notifications are still delivered before the failure is returned.
Checkout, tree navigation, and persistent fork validate the destination model
before tree hooks, changing the journal, or creating a file. Hosts can identify
the initial client with `SessionBuilder::provider`, register exact historical
identities with `provider_branch_model` or `register_provider_branch_model`,
and select them with `set_provider_model`. A provider-qualified selection uses
only its exact registration, even if a name-only client exists. Older selections
without a provider use only name-only registrations, so hosts must explicitly
resolve ambiguous legacy identities. The SDK does not discover credentials or
endpoints; the host constructs and registers clients under its own policy.
`set_model_with_hooks` uses the descriptor's provider when present, including
when replacing an unavailable startup model. Failed journal writes or a busy
journal do not replace the previously registered client.

Embedded hosts can use `coding_factories::create_coding_tools` and
`create_read_only_tools` to register Pi's ordered coding or read-only tool sets
without registering every built-in tool. The factories use the unrestricted
local profile. The corresponding `coding_tools_from` and `read_only_tools_from`
functions select from a host-configured `CodingTools`, preserving its file-tool
scope and options. A local coding set's shell runs with the host process's
permissions and is not sandboxed, including with a scoped file profile; hosts must
apply their own shell policy. For injected file operations, `injected_file_tools_from` yields
read, edit and write without a shell. It requires all three operations to use
the same backend `Arc`, which also lets injected edit and write share their
mutation lock. Hosts must ensure the backend enforces the intended access policy.
`coding_tools_from` accepts an injected shell only when read, write, edit and
non-local bash use the same backend `Arc`; hosts must ensure that all four
operations actually target the same environment and enforce its access policy.
For a working directory that exists only on the backend,
`create_remote_coding_tools` builds the set without looking up or canonicalizing
the directory on the host. Its path options configure the backend home for `~`;
without a configured home, home-relative file paths fail. Its read and shell
tools share a host-side transcript capability, as in the standalone factories.
`coding_tools_from_with_local_shell` explicitly adds a host-local, unsandboxed
shell to injected file tools and rejects a separately injected shell. Partial or
independently allocated injected backends are rejected. `read_only_tools_from`
rejects custom read operations because it selects local grep, find, and ls.
To use all four tools on one remote workspace, `create_remote_read_only_tools`
accepts one `Arc` whose backend implements read, grep, find, and ls operations.
Its working directory and optional backend home are absolute paths in that
backend's namespace. Local tools and injected `find`, `grep`, and `ls` share
file URL validation: malformed UTF-8, percent escapes and encoded path separators
are rejected before backend calls; query and fragment escapes are not path
escapes. On Unix encoded backslashes remain literal filename characters. On
Windows valid IDN UNC hostnames are decoded to Unicode before backend dispatch,
matching Node's `fileURLToPath` for valid hosts. For malformed punycode, Node
versions differ: Node 24 retains `xn--bad-` literally and rejects
`xn--bad-.☃`, while Node 22 decodes those hosts to `bad` and `bad.☃`.
Native follows the Node 24 behavior for these cases, including percent-encoded
ASCII or UTF-8 host input, and remains stricter than Node 22 for the mixed
non-ASCII case. Valid Unicode host normalization still applies. Backends enforce access controls and search semantics,
including matching, ignore rules, and ordering. A set is an `Extension` and can
be registered directly with `Registry`; overlapping sets have duplicate tool names.

### SDK virtual models

Native extensions declare virtual models with `Extension::virtual_models`.
Rust hosts list them through `AgentSession::virtual_models` and commit a
provider-qualified selection and thinking level with
`AgentSession::select_virtual_model`. The selected identity remains visible
through tool continuations, retries, compaction, checkout, forks, and native
reopen. Each agent request routes to a physical identity. The completion records
that physical model and context checks use its capacity. Length-stop recovery
uses the routed model's output ceiling.

The router receives the request reason, model-visible messages, the selected
thinking level, the previous physical reply, retry information, and its JSON
state on the current branch. When SDK resume finds a pending provider retry, the
router receives the recorded failed target and failure classification.
On resume, the SDK counts validated scheduled failures toward the model-request
limit. For those failures, unconfirmed usage leaves the same output budget as
an uninterrupted retry. This also applies after dispatch if the SDK reopens
a saved length-limited response before compaction. Measured and estimated
usage still count. After a recorded optional threshold compaction skip,
SDK resume preserves the pending response retry number for both physical and
virtual models, including when steering queued during backoff was delivered
in the same run before the resend. Each automatic retry of model preparation
or a provider response can accept one steering batch and leaves follow-ups
queued. Before delivery, the journal records the selected queue entries and
retry attempt. SDK resume completes the saved batch from the entries still
queued, including when model preparation failed before any provider request
was recorded. Scheduling another preparation retry closes the previous batch
before backoff begins. A resume during that backoff retains the new retry
number and selects from the current steering queue. Older checkpoints without
an attempt number still preserve which queue entries belong to the batch.
Inputs accepted after selection remain queued until the next request boundary. Journals written without a
batch checkpoint retain their legacy replay behavior. Summary requests still
count toward the run's request and output limits. After `abort_retry`,
`agent_before_settle` can request another activity. A host abort also stops
any continuation proposed during that hook. If request preparation fails
before the resend, RPC publishes already committed steering messages after
`auto_retry_end`. If the resend itself fails, RPC emits that attempt's
`agent_end` before `auto_retry_end`. A subsequent activity gets its own
`agent_start` and `agent_end`. RPC publishes boundary drafts through
`entry_appended`.
Context-only messages sent through the host during the final drain or the
settled hook emit `message_start` and `message_end`.

A saved settlement plan can resume a continuation with an unanswered model
request. The journal writes `ModelRequested` before calling the adapter, so
recovery can issue the request again when there is no saved completion. A saved
reply is replayed from the journal. See
[journal recovery](extensions.md#persistence-and-recovery).

An older physical-model skip
without request IDs or a callback can recover a single tool-free summary
between a validated response retry marker and the skip. This covers a
cancelled completion or a retryable completion with partial text and no
turn-partial marker. With an empty retryable completion, additional
dispatches, or a new run start in that interval, resume leaves the retry
unrestored. For a retry marker without an attempt number, the saved
before-agent-start plan bounds the search for earlier retries and excludes
pre-start summary attempts. A retryable completion with no text within the
response turn can make the count ambiguous unless the journal identifies it
as a summary or records a validated retry marker.
A successful routing decision can update that state before dispatch. The SDK stores changes as `pi.virtual-model-state`
custom entries, so checkout restores older state and forks inherit only their
ancestor state. Compaction and branch summaries route as direct requests and
skip router state. A summary supplied by an extension requires no routing.
SDK resume can reuse a stored overflow summary under its original virtual
model selection and settle that request on the recorded physical client. With
router extensions registered, reuse requires the recorded router extension
configuration and a journal that was interrupted before post-summary
compaction hooks started. Forks that could still resume the saved summary
must retain its hook-start marker on the selected path. A fork after a new user
turn carries the marker for a retained summary even if the hooks started on
another branch. The marker still guards recovery if a later checkout or fork
selects the summary again. Other registered extension configurations remain
subject to reconciliation.

A virtual declaration contains display metadata and a Rust router. The route
names an exact physical model from the host's `ModelCatalog`; a host can
also supply a resolver for per-request thinking levels. Opaque client
construction and credentials remain entirely host-owned. The Rust entry
points are available to embedded hosts using `AgentSession`, including a
host-built Tauri session. The browser JavaScript facade and terminal model
picker expose their existing host-specific catalog APIs.
[Pi virtual model example](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/examples/extensions/jev-router.ts)
[Pi virtual model regression tests](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/test/suite/virtual-models.test.ts)

### Persistent runtime checkpoint

Terminal and RPC prompts now reuse a runtime rather than rebuilding model and
MCP clients for every input. Journal locks are released while idle, so session
inspection and naming remain usable. Model/thinking changes, new sessions,
extension commands, compaction and review can use that runtime; `/reload`
rebuilds it for changed configuration.

A stateful MCP fixture retained counter values 1, 2 and 3 across prompts, a
notes command and cancellation, using one server process. A separate RPC
fixture retained its connection across `new_session`, verified idle abort,
and shut down cleanly. Fullscreen and regular-mode PTY regression checks pass.

### Native package checkpoint

`init-extension`, `install`, `remove`, `update` and `list` manage native Cargo,
git and local packages. Builds are cached, serialized per source and validated
before settings change. User and trusted-project declarations support resource
filters. Packaged extensions, skills, prompts and themes load through the
normal terminal/CLI/RPC resource paths.

Upstream Pi uses the `npmCommand` argv array for npm package lookup and
installation. Native package management uses Cargo and Git for native builds
and checks executable extensions against the native protocol. Native settings
edits preserve `npmCommand` as an unknown key, and package operations ignore
it in user and project settings. A configured `npm:` source in an active
settings scope makes native `list`, `update`, and package discovery report an
unsupported-source error. SDK resource snapshots accept grants for
individual files and resource-specific directories. The host acquires
packages and selects which resource paths to grant.
[Pinned Pi settings schema](https://github.com/earendil-works/pi/blob/524f015b3c951abc4b853ffe4ebd879a9aedd43f/packages/coding-agent/src/core/settings-schema.ts#L301-L305)

Local package theme manifests are read again when resources are resolved, so
packages indexed by older versions gain their declared themes without a build.
An explicit Pi `package.json` resource list contributes themes only and prevents
previously cached native resources from being loaded. Unreadable local manifests
are skipped instead of falling back to cached resources.
Positive package prompt and theme path globs resolve parents in their literal
prefix before matching. For theme filesystem paths containing an asterisk or
question mark, bracket classes, brace alternatives and extglobs can also start
the pattern portion. A parent component in that portion prevents theme
discovery for that entry. Positive theme path globs also collapse dot
components and repeated separators. On Windows, a path rooted without its own
volume uses the package's drive or share. Theme matching expands home-relative
paths and file URLs. For file URLs, glob detection and the parent check use the
decoded path segments before URL normalization. The query and fragment do not
participate in matching. An unusable positive file-URL glob is skipped on its
own. Native filesystem-pattern validation still applies to other entries.
A positive theme glob starting with `~/` uses a
literal `~` directory at the package root when present and expands against
the home directory otherwise. Windows applies the same rule to `~` and recognizes Git Bash/MSYS,
Cygwin, and WSL drive spellings before detecting volume-relative paths.
Theme glob scans stay inside the package and honor its ignore rules. A positive
theme glob skips files with a dot-prefixed component below the package root.
An explicit file entry can name a hidden file, including a file named `.json`,
or a file under a hidden path, subject to manifest exclusions and exact
overrides. Directory discovery skips dot-prefixed descendants even when an
ignore rule would re-include them. Name a hidden child directly to include it.
An explicit directory can itself be hidden. For names containing literal
bracket, brace or extglob punctuation, native discovery starts applying ignore
rules at the named directory, so an ignore rule above it does not block the walk.
In native and SDK theme manifests, source entries without an asterisk or
question mark treat extglob, bracket and brace punctuation as part of the
literal path, as in Pi. Literal delimiters may be unpaired. Manifest exclusions
and settings filters still use glob matching.
Explicit theme file paths resolve dot components against the package root before
file lookup and override matching, without resolving symlink targets during
normalization. Named theme directories also resolve dot components before
discovery. Explicit directories with literal glob punctuation are enumerated
using filesystem lookup. On Windows, a named directory selects only the
directory resolved by filesystem lookup, including on case-sensitive volumes.
Manifest overrides and package settings filters can match an explicitly listed
external theme by its package-relative path on the same filesystem root. On
Windows, the common ancestor is compared without case. UNC share comparison
accepts both ordinary and verbatim prefixes and preserves the relative suffix.
Across drives or shares, use an absolute path for a path-specific filter.
Prompt path globs retain bounded traversal, and a parent after an unresolved
glob component does not widen the search.
When an in-progress package command is cancelled, the host requests termination
of its process group (or Windows job) while the direct child is still owned. The
host retains the child identity until inherited output pipes close, including when
the parent has already exited. This does not impose a deadline on all share
context preparation or cover processes that detach or close their inherited pipes.

### System prompt checkpoint

The native default uses Pi's coding-assistant preamble and separate tool,
rule, project-context, skills and working-directory sections. The prompt names
only registered tools. Skill discovery is exposed to the model when a usable
file-reading tool is registered; manual skill invocation remains available.
Explicit `--system-prompt` content takes precedence over project SYSTEM.md.
Skill metadata is XML-escaped and relative-path guidance matches native skill
loading. Prompt templates accept Pi string `argument-hint` frontmatter; native multi-match
completion displays the hint before the description and inserts only the command
name. Built-in and skill candidates take precedence over same-named templates. Completion
descriptions use Pi's single-line normalization, selected and muted theme roles,
and narrow-width visibility. The native editor opens command-name completion
while typing a leading slash. Tab also opens completion. The editor handles
cursor movement when a completion list is visible.
Prompt template parsing strips one leading BOM and applies ECMAScript trim to
the body after frontmatter. When no explicit description is present, the first
nonblank line uses ECMAScript whitespace rules and the first 60 UTF-16 code
units, as in Pi.
If the cutoff splits a surrogate pair, RPC `get_commands` preserves the unpaired
UTF-16 unit as a `\ud83d`-style JSON escape, as Pi does. Native display uses
U+FFFD for the unpaired unit because its strings contain valid UTF-8; actual
U+FFFD characters remain distinct. Prompt bodies and explicit descriptions are
not truncated.
Declared `SKILL.md` files with missing descriptions report both the
description problem and any invalid name diagnostics; unreadable skill files
also report their source path. Empty-description checks use ECMAScript whitespace
semantics, including U+FEFF and excluding U+0085. Tests cover these diagnostics,
reader gating and custom-prompt precedence.

Skill and prompt-template files decode malformed UTF-8 with replacement, as Pi
does, so an invalid byte does not hide an otherwise usable resource. The native
64 KiB resource limit and existing resource trust rules remain in force; source
files are not rewritten. Tests cover discovery, invocation and the size limit.
Skill invocation uses the same replacement decoding as discovery. Skill and
prompt frontmatter each strip one leading BOM and use ECMAScript whitespace
when trimming a delimited body, matching Pi.
Skill discovery keeps the selected symlink path for the skill name, displayed
location and relative references. Canonical paths are still used to deduplicate
aliases to the same file.

The Radius introduction plays on the first unobstructed fullscreen start and
remembers `radiusIntroShown` in user settings. Remove the setting to show the
intro on a later fullscreen start. `/radius` replays it. The confirm key or a
click opens the existing Radius sign-in methods when Radius has no configured
credential. With credentials, confirm dismisses the intro. The cancel and
clear bindings play the rewind, and a second dismissal returns immediately.
Regular terminal mode does not claim the first fullscreen introduction.
Startup extension prompts take priority. If the settings file is locked, the
terminal stays responsive and retries saving the marker while the session
remains open. Native draws the morph in half-block cells over the current
theme background. [Pinned Pi Radius intro](https://github.com/earendil-works/pi/commit/cc2a1db9)

Confirming a theme from settings requests fresh terminal colors, including
when reselecting a fixed theme. A preview uses the last reported colors.

Custom theme files are now watched while the terminal is running. Valid edits
redraw the active view. Invalid edits retain the last valid colors and show one
diagnostic per changed file contents. A PTY check covers live updates and
terminal restoration. System appearance discovery queries terminal foreground and background colors
using OSC 10 and 11 and updates light/dark theme selection as replies arrive.
Like Pi, the system theme and automatic light/dark pairs subscribe to
terminal appearance notifications. Fixed themes still request the initial
terminal colors, and switching back to an automatic theme refreshes them.

Live Kitty 0.41.1 verification used a macOS fullscreen session through a PTY
relay to an isolated Linux display. Changing Kitty's background from dark to
light triggered a fresh foreground, background and 16-entry ANSI palette
query in both the system theme and a light/dark pair. The updated colors
changed the rendered header in each case. A fixed dark theme retained its
header color and received only its initial query. A live Pi v1.5.0 comparison
in the same terminal confirmed the subscription and query counts for the
light/dark pair and fixed theme.

System theme accent and syntax roles use Pi's fallback ANSI palette slots.
Neutral fallback roles use terminal-default foreground with Pi's dim
attribute. The terminal palette is queried with OSC 4 and applied after all 16 colors
arrive. Requeries retain the last complete palette until a complete replacement
arrives, including after an appearance notification or incomplete reply. Color
requests are serialized and coalesced until the preceding device-attributes
(DA1) marker arrives, including when all color targets have answered. If a
refresh is waiting and DA1 does not arrive within two seconds, stale replies are
quarantined and the refresh stays queued until the old marker arrives. This
keeps stale responses out of a later query but means a terminal that never sends
DA1 cannot refresh colors during that session. After an external editor or
suspend hands terminal ownership away, further color queries are disabled for
the session: another owner may consume the old DA1 or leave an unrelated one.
When a terminal handoff has disabled queries, a changed appearance report
clears the old colors and uses the reported light/dark mode with the ANSI
fallback. The first report after switching back to automatic mode does the
same in that state. Repeated reports in continuous automatic mode retain the
colors because a terminal's colors can intentionally differ from the OS
appearance.
The first appearance report received during the initial color query is treated as
the startup status report, not a color change; the protocol
does not distinguish this report from a simultaneous notification.
These restrictions differ from Pi's behavior. The boundary assumes the terminal sends each query's color responses before its
DA1; arbitrary reordering or unrelated DA1 replies cannot be disambiguated,
because these protocols contain no request identifiers.
When appearance notifications are enabled again, the first report before the
associated color query's DA1 can answer the explicit appearance probe. The
already requested color query handles that report. Later notifications can
request fresh colors, including on terminals that ignore the probe.
On an appearance notification, the last reported foreground, background, and
complete palette remain in effect until replacement replies arrive, as in Pi.
The reported appearance is used when no background is known.
`/reload` applies changes to the saved theme. An explicit `--use-theme` or a
theme chosen during the session takes precedence over the reloaded setting.
When the background is unknown, the system theme retains ANSI-indexed colors
even if the palette is available, matching Pi's fallback. With a known background,
the system theme generates Pi's OKHSL color families and contrast-solved roles,
using a complete terminal palette when available. At interactive startup the
system theme stays grayscale until all color targets reply, the color query's
device-attributes marker arrives, or its 100 ms initial timeout, then uses the
available colors. The startup session selector does not issue color or appearance
queries: it can hand off directly to RPC, print mode, or the shell, where delayed
responses would otherwise leak as input. It uses the available fallback theme.
In interactive mode, foreground, background and complete palettes are collected
per query. A 100 ms timeout applies the partial snapshot; a later DA1 or the
final color response applies the cumulative snapshot once, matching Pi's color
aggregation while retaining the serialized DA1 safety policy described above.
Explicit `/reload` requests fresh terminal colors for the active theme,
including fixed themes. The same serialization and terminal handoff rules
apply.
Custom
OKHSL and OKLCH colors accept Pi's case-insensitive syntax and hue units,
validate component ranges, and gamut-map OKLCH colors.

Markdown tables now calculate Unicode-aware column widths, preserve alignment,
wrap cells, and use a stacked layout when a terminal cannot fit the columns.
Link destinations and strikethrough formatting are rendered. Single-tilde
pairs remain literal. Inline runs containing double tildes use the pinned Pi
Marked lexer and its strict deletion tokenizer, including escaped delimiters,
code-span crossings, list continuation indentation, table cell boundaries, and
inline or reference link destinations. The lexer is
resource bounded across the entire terminal frame, including reference-definition
preparation; oversized documents, runs or reference sets fall back without
strikethrough.
Automatically detected links in lexer output retain native recipient and
ambiguous-address guards; explicit links retain their chosen destinations.
Table tests cover Japanese text and narrow terminal widths.

The core Session and owned SDK also support no-overwrite JSONL export and
persistent branch forks. Forks receive a fresh session identity and can be
reopened independently. CLI import/export/fork now use the same atomic snapshot
publication path. Tests verify independent continuation and refusal to replace
existing files.

### Tool selection checkpoint

The CLI, TUI and RPC use the native default read/shell/edit/write selection.
`--tools`, `--exclude-tools`, `--no-tools`, `--no-builtin-tools`, and
`defaultTools` control advertised and executable tools. Allowlist patterns,
exact `+name`/`-name` changes, MCP namespace selection and exclusions are
supported. `--tools` and `--exclude-tools` match both the published MCP name and the
unshortened name for tools over 64 characters, including server-wide patterns
such as `mcp__<server>__*`. Exact `+` and `-` modifiers use the last spelling
specified. For shorter names that collide across servers or extensions, only
the published spelling selects the tool. If two overlength names coincide,
select by published name. Late Codemode discovery checks for this ambiguity
across all published servers with current configurations. Exact and wildcard exclusions also match the shared
unshortened name when tools on one server collide after normalization and need
shortening. Published names and each owner's individual and shared exclusion
keys survive catalog changes during the session. This includes names published
before UTF-16 normalization and their earlier collision suffixes.
`tool_search` ranks shortened names using their normalized unshortened names as
additional search terms, including the shared spelling of colliding tools. Exact
MCP name queries use Pi's UTF-16 normalization and return the registered name
for the next model call. Codemode uses the same normalization for registered
MCP tools in new runs. Durable Codemode saves the registered namespaces and
search names at admission and reuses them on replay. Checkpointable
registrations forward the original name supplied by the underlying tool.
When a tool or external host provides only the published name, Codemode
searches by that name and the other catalog text. Startup snapshots from
earlier versions retain their original search behavior.
Existing legacy `read_text`/`count_lines` integrations remain available, and
`count_lines` retains its explicit command-policy flag.

MCP resource discovery now includes parameterized URI templates. Servers can
also expose prompt discovery and prompt expansion through namespaced tools.
An authenticated HTTP fixture verifies all three operations through a model
tool roundtrip. Server/tool exposure overrides apply to these synthetic tools.

A text response that reaches the provider output limit is retained with its
`length` finish reason and a visible limit notice. Tool calls in such a
response are not dispatched: each gets a failed result, and the model may
request it again. CLI regression tests verify that text and provider metadata
survive the output limit, and that Chat Completions and Anthropic Messages runs
continue after a tool call was cut off.

MCP tasks now persist their remote job reference before polling for a terminal
result. Polling cancellation and timeout retain that reference, and resuming
checks the accepted job without repeating its original invocation. An HTTP
fixture verifies one dispatch and two status checks. The owned SDK test also
cancels polling, exports and reopens the session, and verifies one dispatch
across both runs. Host-owned pending operations retain their reconciliation
contract.

The CLI task fixture also sends SIGINT during polling and resumes from the
saved journal in a new process. The remote task is dispatched once across both
processes. Connection identity normalizes the workspace path and includes
resolved credentials, so a resumed task cannot silently move to another
configured identity.

System prompt arguments accept literal text or existing files resolved from the
workspace. Repeatable `--append-system-prompt` values preserve their order in
both one-shot CLI and persistent RPC. Explicit append arguments replace
discovered `APPEND_SYSTEM.md`; an explicit base prompt likewise takes
precedence over `SYSTEM.md`. UTF-8 BOMs are removed from prompt files.
Native `-e` and `-n` aliases select
extensions and session names.

### Deferred discovery checkpoint

MCP `deferred` exposure now hides tool schemas until `tool_search` loads a
match. A native BM25 ranker uses names, descriptions, schema fields and server
metadata. As in Pi 1.6.0, `tool_search` and Codemode `searchTools` index
reachable local schema references once. `describeTool` follows local input
schema references and bounds recursive and oversized declarations. Neither
operation fetches external schemas. Native resolution also accepts RFC 6901
array indices, empty keys and encoded separators. The declaration retains
supported input types stated alongside a reference. A depth bound limits
reference chains while allowing independent fields to reuse a definition.
Selection state follows the journal branch and survives reopening.
An exact `toolExposure` name takes precedence over wildcard patterns. Among
matching patterns, the first in the configuration wins. CLI allowlists
without MCP names keep MCP discovery available without declaring all schemas.

As in Pi, native MCP checks property names throughout the server's input
schema. Names in object-valued `properties` maps must be 1–64 ASCII letters,
digits, underscores, dots or hyphens. Literal data under `const`, `enum`,
`default` and `examples` is skipped. An ineligible direct tool remains
callable through Codemode and can activate a registered tool that supports
Codemode calls. The workbench reports newly demoted direct tools and labels
them in the MCP manager. `tool_search` filters ineligible tools even when they
were loaded earlier on the branch. Native tool loadouts record whether the
registered implementation supplied an MCP input schema. Replay checks known
MCP schemas at every boundary, including for shortened tool names. Pi imports
and older native loadouts omit ownership. Replay treats a legacy declaration
as MCP when its full definition matches a currently registered MCP tool.
An identical former custom definition cannot be distinguished in old data.
With no match, the usual replay rules keep the saved declaration. This can
retain an ineligible older MCP schema whose origin cannot be determined.
Existing journal entries remain intact. Scripts retain the original schema and
use the same validation, authorization and MCP connection. Hidden and excluded
tools keep their existing restrictions.
[Pinned Pi input-schema check](https://github.com/earendil-works/pi/blob/946bb7ae1558ce1fc7b2f9d85105254ea23b2beb/packages/mcp/src/input-schema.ts)
· [Pinned Pi MCP ownership](https://github.com/earendil-works/pi/blob/946bb7ae1558ce1fc7b2f9d85105254ea23b2beb/packages/coding-agent/src/extensions/mcp/index.ts#L392)
· [Pinned Pi tool search](https://github.com/earendil-works/pi/blob/946bb7ae1558ce1fc7b2f9d85105254ea23b2beb/packages/coding-agent/src/extensions/tool-search/tool.ts#L63)

Tools receive only their owning extension state through an optional invocation
hook; existing implementations continue through the original hook.

The core now supplies an orchestrating `ToolHost` for nested calls. Nested
operations retain individual journal records, use the same validation and
policies, and preserve uncertainty after cancellation. Tests cover denied and
invalid calls, concurrent reads and blocked replay after interruption. This is
the execution boundary for the pending codemode sandbox.

### Codemode OpenAI Decisions checkpoint

Codemode accepts configured `pi-classifier` models and uses Pi's
`POST <baseUrl>/classify` protocol, including image blocks, bounded response
probabilities, provider usage and the classifier retry policy. Native endpoint
credential binding and image validation apply. Radius classifier models are
discovered from the active account's gateway configuration during available-model
lookups and explicit resolution. They advertise `pi-decision` and append
`/decision` to the gateway catalog's `baseUrl`, preserving its path prefix.
Discovery and dispatch share the active gateway credential, and the catalog
base must match that gateway's origin. Discovery and dispatch reject redirects.
Each discovered decision sends one POST. A failed POST returns an error without
retrying or trying a legacy route. Unfiltered and offline lists use the
matching cached catalog when the current account can be identified without
running a credential command.

Codemode also accepts explicitly configured `pi-decision` classifiers with a
provider or model `baseUrl`. This API posts the model and classifier context to
`<baseUrl>/decision` and preserves typed answers, usage, and an optional response
ID. Terminal HTTP errors include bounded diagnostics from the decision error
envelope with echoed request credentials redacted. With cookies, non-Bearer
authorization, or sensitive custom headers, diagnostics retain the HTTP status
and recognized error codes. When a server requests a retry delay above the
60-second cap, the terminal error includes the delay rejection and the same
sanitized HTTP diagnostic.
Cancellation covers credential loading and the HTTP operation.
Provider-level `api: "pi-decision"` and profiles
that only declare operations with a model-level `pi-decision` keep their defaults
off bundled chat and the remaining bundled operations. A mixed profile with a
provider-level `pi-decision` requires each chat model to declare a supported chat
API and its own `baseUrl`. Without a provider discovery endpoint, the catalog
lists model-scoped chat routes, including Azure, and omits bundled models with
no route.
Azure environment defaults apply to chat. The decision profile's
credentials and headers stay on its operation routes.
The legacy `pi-classifier` API keeps its `/classify` route. Explicitly
configured Pi Decision classifiers use the existing endpoint-bound credentials
and headers, HTTP limits, and classifier retry policy. A built-in provider name
supplies neither an implicit decision URL nor ambient credentials for it. An
explicitly configured Radius classifier with the same ID takes precedence over
discovery, including a legacy `pi-classifier` entry for `/classify`.
[Pinned Radius discovery](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/ai/src/providers/radius-config.ts#L87-L102)
· [Pinned Pi Decision protocol](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/ai/src/api/pi-decision.ts#L151-L178)

Codemode also accepts explicitly configured `pi-decision` classifiers with a
provider or model `baseUrl`. This API posts the model and classifier context to
`<baseUrl>/decision` and preserves typed answers, usage, and an optional response
ID. Terminal HTTP errors include bounded diagnostics from the decision error
envelope with echoed request credentials redacted. With cookies, non-Bearer
authorization, or sensitive custom headers, diagnostics retain the HTTP status
and recognized error codes. When a server requests a retry delay above the
60-second cap, the terminal error includes the delay rejection and the same
sanitized HTTP diagnostic.
Cancellation covers credential loading and the HTTP operation.
Provider-level `api: "pi-decision"` and profiles
that only declare operations with a model-level `pi-decision` keep their defaults
off bundled chat and the remaining bundled operations. A mixed profile with a
provider-level `pi-decision` requires each chat model to declare a supported chat
API and its own `baseUrl`. Without a provider discovery endpoint, the catalog
lists model-scoped chat routes, including Azure, and omits bundled models with
no route.
Azure environment defaults apply to chat. The decision profile's
credentials and headers stay on its operation routes.
The legacy `pi-classifier` API and automatic Radius discovery keep their
`/classify` route. Pi Decision uses the existing endpoint-bound credentials
and headers, HTTP limits, and classifier retry policy. A built-in provider name
supplies neither an implicit decision URL nor ambient credentials for it.
Decision usage keeps provider-reported totals even when no token counts were
reported. Optional reasoning and image output counts are included when the
provider supplies them, including explicit zero. Local cost estimates use
the separate image output rate when the model declares one.
[Pinned Pi Decision protocol](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/ai/src/api/pi-decision.ts#L16-L46)

In `models.json`, `imageModelOverrides` and `classifierModelOverrides` apply
after `models` definitions and match the provider, model type, and ID.
`modelOverrides` continues to apply to chat. A definition adds or replaces the
entry of its type and ID. A replacement uses its explicit model API first
and then inherits the previous entry's API before using the provider default.
A routed replacement uses the model URL, then the provider URL, then the
previous entry's URL. In a Pi-only operation profile, a metadata-only
replacement retains its bundled route. A bundled replacement that supplies
model headers can use a configured provider URL while keeping its inherited
API. User model headers and override headers in these profiles require a
configured route. The provider key and headers bind to the provider URL.
Without a provider URL, distinct models can share credentials through a
common configured base. A model inherits those credentials only if all
declarations of its type and ID use the same operation API and resolve to
the same request endpoint. Different base URLs can share credentials if all
configured routes for the provider use the same operation API and resolve
to the same request endpoint. The available-model list checks credential
inheritance per model, including for models that share an endpoint.
Overrides merge partial cost rates and nested input
limits, and support image `output` or classifier `contextWindow` and `compat`.
Model override headers take precedence at the configured endpoint. Pi-only
provider defaults and override headers stay off the remaining bundled routes.
Automatically discovered Radius and llama.cpp models receive override metadata
with their existing routing and authentication. Account-specific Copilot
classifier hosts receive the bundled client headers.
[Pi provider composition](https://github.com/earendil-works/pi/blob/f19bfccfb24ca3a6055900b4a1ab40e9d0ee8a20/packages/coding-agent/src/core/provider-composer.ts)

Codemode supports OpenAI Decisions classifier models, including the pinned
GPT-6 Luna catalog, image input, named answer conversion, usage pricing tiers,
and the Decisions-specific 504 retry exclusion. Native image validation and
endpoint-bound credentials continue to apply. Classifier usage splits cached
reads and writes out of the reported input total, as in upstream Pi. GPT-6 Luna
prices both cache categories at the input rate in the standard and long-context
tiers. Calculated costs carry `totalFromProvider: false`. Loopback responses
cover cache reporting. Live authenticated usage was unverified.
An OpenAI key explicitly saved for `/v1/responses`, including by the provider
key UI, does not authorize `/v1/decisions`; use an endpointless Pi auth entry or
`OPENAI_API_KEY` for the official Decisions endpoint.

Codemode reserves its four concurrent model-call slots for classifier and image
inference; model discovery and resolution remain available while those slots are full.

### Native codemode checkpoint

When the model directly calls an undeclared tool it can reach through Native
Codemode, the tool result can show the script call to use, such as
`await tools.mcp__docs__search(args)`. The example uses a property exposed by
the native sandbox, including exact bracket access when a normalized alias
would be ambiguous.

For a missing direct call, registered tools in the effective declaration set
can supply a diagnostic through `Tool::direct_call_error`. The set combines the
current tool selection, including advisors loaded by an earlier call in the
same reply, with declarations added to the original request. An active
advisor can still supply a diagnostic when an SDK hook omits it from that
request. Every eligible advisor receives the same loadout, and the first
diagnostic in tool-name order wins. If an advisor panics, the session reports
a `direct_call_error` extension error and continues to the next advisor. The
usual unavailable result is used if no advisor answers. When search refreshes
the MCP catalog during a reply, both declarations and the callable tool list use
the refreshed catalog. If a script publishes a namespace, its callable tools
also inform later diagnostics in the same reply. The tool search projection
uses its saved load state with the newly published candidates, even before a
`tool_search` call. Both lists omit MCP tools withdrawn during the reply. An
undeclared call to a withdrawn tool receives the standard unavailable result.
Codemode leaves tools in the effective declaration set to other advisors or
to the default missing-tool diagnostic.

Native `tool_search` and `codemode.mode = "only"` apply their pure declaration
changes in registration order. If Codemode runs after search in only mode,
the discovered tool stays script-only and can still get a script hint. When an
SDK request hook adds `codemode`, only mode also applies if the addition came
before Codemode's request hook. If SDK hooks remove Codemode before its hook
and restore it afterward, only mode leaves the other declarations intact.
The session records the inputs the hook saw with the model reply, including
an empty set when Codemode was absent. Diagnostics use those recorded inputs
and the current committed tool selection without rerunning SDK hooks. Replies
without a recorded input set use the current declaration projection. Direct
dispatch uses the declarations from the original request.
[Pinned coding-agent loadout](https://github.com/earendil-works/pi/blob/219c7ed4504087d6fcc0e43ab0a2f56ed4868f86/packages/coding-agent/src/core/agent-session.ts#L746-L770)

Model catalogue search checks provider and ID argument types before dispatch,
including the sandbox's JSON conversion of omitted and non-finite values.
Tool discovery also validates string queries and names, string namespace
filters and positive integer search limits after the same JSON conversion.
The default limit is eight. Higher limits can return the whole matching
catalogue.

`api("name")` looks up a tool or namespace in the script's callable catalog.
It also accepts several names or `{ namespace: "name" }`. As in Pi, a
nested object with fields and a TypeScript identifier as its schema title can
appear as a named output type. Each answer emits one declaration for a title
and inlines conflicting shapes. Native Codemode also inlines reserved titles
and titles that would shadow `Promise`, `Record`, or `Array` in the generated
declarations. Titled roots and titles with invalid identifier characters render
inline. Request-time help and discovery signatures use the exact callable
key, with bracket notation for names that cannot be written as a dot property.
Signatures show the call syntax with TypeScript types for arguments and results.

Codemode scripts can use the unique case- and punctuation-insensitive
spelling of a tool or model helper. For example, `tools.WebSearch` calls
`web-search` and `models.Classify` refers to `models.classify`. The host
still receives the registered tool name. The same lookup works in nested
namespaces such as `tools.MCP.Docs.ListUsers` for `mcp__docs__list_users`.
Each namespace segment prefers the exact spelling even when a script mixes
`.` and `__` in one access. If both `docs_v2` and
`docsv2` exist, `tools.mcp.DocsV2` reports the ambiguity before any tool runs.
For example, `tools.mcp.docs_v2__Lookup()` uses the same server as
`tools.mcp.docs_v2.Lookup()`. An exact flat key from `ALL_TOOLS` calls
the tool registered under that key. Server selection includes registered
servers whose tools all have shortened names. If the selected server has no
published member at that path, use the exact key shown by its namespace
declarations.
Namespaces are frozen views and do not add entries to `ALL_TOOLS` or to
membership checks. A missing or ambiguous member reports suggestions before
dispatch. pi-rs retains exact registered keys and rejects an ambiguous
underscore alias even when Pi would use the first registration. Three or
more adjacent underscores can hide the boundary between server and tool.
Use the exact flat key from `ALL_TOOLS` for such names. For example,
`tools.mcp__wiki___search` remains callable, but `tools.mcp.wiki.search`
does not guess whether `wiki_` or `wiki` owns it. Native MCP registrations
also carry the server name, so a server named `docs__v2` is never exposed
as a child of `docs`. Use the exact flat key for names that cross such a
server boundary, including matches that differ in case or punctuation.
The exact flat key is also required for a server with a leading or trailing
underscore. A unique flat alias such as `Web__Search` still resolves to
`web-search` alongside `web__status`, but
requires an exact name if `web__search` also exists. An exact namespace also
takes precedence over a loosely matching tool here. For example,
`tools.mcp.changes.update.preview()` stays under `update` even when
`up_date` is callable in the same group.
[Pi member and namespace tests](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/codemode/test/sandbox.test.ts#L421-L507)

Durable Code Mode retains the VM fingerprint for existing scripts. Startup
records the discovery behavior for new runs. These runs use their saved
namespace declarations on resume, including server names that contain `__`.
Older snapshots without that setting retain their original namespace
normalization and discovery answers even when the VM fingerprint is identical.
Discovery on resume uses the saved tool catalog.

Exact tool and namespace names take precedence over normalized names. Selectors
with an explicit `mcp__` prefix stay within MCP. `api()` resolves a name to
a tool lookup or a namespace before waiting and keeps that choice when
rendering. A server-qualified tool lookup keeps its original server
candidates while those connections settle. A selector such as
`api("mcp.docs_v2.Lookup")` looks up the member only within the selected
server. `api()`,
`describeNamespace()` and namespace-filtered `searchTools()` group MCP tools
by their registered server namespace, including when the server name contains
`__` or the registered tool name is shortened.
`describeTool()` accepts aliases that identify exactly one callable. Native
output declarations preserve representable sibling constraints in compositions
and local references. Object and array keywords constrain their own JSON kinds
within a composition. When an object declares both fixed fields and a schema
for additional keys, its string index also includes the fixed field types and
`undefined`. MCP tools describe the result envelope, including `McpContent[]`
and the server's optional
`structuredContent` schema. Local references in that schema resolve within
`structuredContent`, including URI-encoded JSON Pointer fragments. Native
Codemode reuses identical rendered bodies across copied schemas. Native scripts can use
`searchTools(query, {namespace, limit})` for ranked results or
`api({query, namespace, limit})` for their signatures. The namespace and
limit are optional. Pi can also summarize large catalogs and search for an
unrecognized string selector. Native `api()` still treats a string as a name.
`describeTool()` and `describeNamespace()` retain their existing response
shapes and render known result schemas inline.
Tools without output metadata and request-time inline declarations still use
`Promise<unknown>`.
[Pinned Codemode discovery](https://github.com/earendil-works/pi/blob/946bb7ae1558ce1fc7b2f9d85105254ea23b2beb/packages/codemode/src/discovery.ts)
· [Pinned MCP result schema](https://github.com/earendil-works/pi/blob/946bb7ae1558ce1fc7b2f9d85105254ea23b2beb/packages/mcp/src/result-schema.ts)

The native `codemode` tool accepts `{ "code": "..." }` and runs JavaScript in a
fresh QuickJS context. Scripts can call registered tools through `tools`, use
`searchTools`, `describeTool` and `describeNamespace`, emit `text` or `image`,
and retain JSON values with `store` / `load`. Store changes commit with a
successful tool result and follow journal branches. Failed scripts retain
partial output without committing their store. Filesystem, network and Node
APIs are absent from the script context. Unfiltered model discovery does not
read `auth.json`; availability checks and model calls still load credentials
and report authentication-file errors. Memory, stack and output have explicit
bounds. Execution has no default deadline; a first-line `timeout_ms`, an
explicit CLI/SDK tool timeout, or cancellation can stop it, including while
waiting for a worker. Like Pi, a script awaiting an unresolved promise fails
as soon as it has no pending host calls or JavaScript jobs, even without a
configured deadline. Worker admission waits at most 60 seconds even
when execution has no deadline; a shorter script or host deadline and
cancellation stop the wait sooner. An admission failure reports the wall time
and that the script did not start. As in Pi 1.6.0, it reports the configured
deadline when a script times out or the shared worker count when the pool
stays busy for 60 seconds. The same absolute deadline applies while the
admitted job is queued in the blocking executor. Expiry at that stage returns
without waiting for the queue to drain and releases the reserved slot. Once
execution starts, it keeps its slot through shutdown and output formatting.
Caller cancellation while formatting is queued returns immediately and releases
the reserved slot. An active formatter keeps the slot until it exits.
Unpublished transcripts are removed. A deadline interrupt in QuickJS and a
timeout awaiting a tool report the effective timeout in milliseconds. Nested
calls receive cancellation when execution settles, before formatting. Error
replies preserve partial text and inline images within the output limits and
discard uncommitted store writes. Text-only errors retain the existing failed
outcome. An explicit host timeout remains the Codemode execution budget. The
native session scheduler gives direct Codemode calls up to 250 ms after that
budget to finish shutdown and publish a reply. If the reply remains pending,
the scheduler records an unknown outcome for reconciliation. Caller
cancellation still takes priority. Other tools and programmatic calls retain
their existing scheduler deadlines.
[Pinned Codemode worker deadline](https://github.com/earendil-works/pi/blob/b882d08f34f8/packages/codemode/src/runtime/execution.ts)
[Pinned coding-agent result formatting](https://github.com/earendil-works/pi/blob/b882d08f34f8/packages/coding-agent/src/extensions/codemode/execute.ts)

Native Codemode publishes an empty parent progress snapshot at startup, then
reports nested tool calls in dispatch order with stable script-local IDs,
bounded argument and error previews, and durations on completion. Parallel
calls update their original positions. The first 64 calls are tracked, and
further calls are counted without changing dispatch. Script return, timeout,
and caller abort mark still-running calls cancelled in the settlement snapshot.
The terminal shows recent call states. RPC and JSON attach the snapshot as
`codemodeProgress` on the parent's `tool_execution_end` event. The snapshot
is transient and leaves tool-result messages, journal records, model output,
and the store transaction intact. The scheduler bounds complete progress
events and omits large parent arguments. Codemode gives extension observers a
single 250 ms maximum budget and stops those callbacks when the tool returns.
Ordinary tools still drain accepted updates. Queued Codemode events reach
presentation consumers, and caller abort preserves the latest omission count
even if the script cannot publish its final snapshot. The snapshot covers
`tools.*` and `models.generateImages`. Image rows show the provider and model
ID and the mapped success, error, or cancellation status. Completed calls
include their elapsed time. Classifier and catalogue calls still use their
existing reporting.
[Pinned Codemode nested tool lifecycle](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/extensions/codemode/execute.ts#L514-L550)

`PI_CODEMODE_MAX_WORKERS` is re-read when
admitting or releasing workers, allowing embedders to change the limit while
running. Positive integer values accept Pi's numeric forms, including
JavaScript whitespace, decimal notation and radix prefixes. Reducing the limit does not interrupt
existing workers; native retains its 1,024-worker ceiling and uses the default
of two for invalid or larger values. Waiting counts toward the script deadline,
and a cancelled waiter does not release another script's worker. In the Rust
SDK, `Codemode.timeout` remains a `Duration`;
its default `Duration::MAX` means no deadline, while other values set a limit.
`Limits::default().tool_timeout` remains 30 seconds; passing `Limits` explicitly
to `SessionBuilder::limits` enforces that timeout for Codemode too. Direct
`Agent` users retain their configured timeout unless they explicitly opt out
through the registry. Nested tools retain their own limits. Large text output
is saved to a local file. Like Pi 1.6.0, the preview counts UTF-16 code units
in script output and keeps the status header and image locations outside
the preview budget. When a head or tail boundary falls inside a supplementary
character, the preview omits that whole character and the saved output keeps it.
The native full transcript also records the status header and image locations.
If the native result size limit omits inline image locations, a transcript
includes every location.

The Codemode inline budget gives each tool namespace a turn to include
its least expensive remaining declaration. The estimate uses one token per
four UTF-16 code units, rounded up per declaration, matching Pi's selection
rule. The native declarations retain their existing text format.

MCP tools default to codemode exposure. `--exposure direct`, `deferred`,
`codemode` and `hidden` select another mode when adding a server. The root
`autoEnableCodemode` MCP setting controls automatic activation. Explicit tool
exclusions also prevent script access. Codemode receives the MCP call result,
including `content`, `structuredContent`, and `isError` when a server returns
a tool error. Connection and transport failures reject the script's call.
The client's tool result omits the server's top-level `_meta`. Direct calls
send text, embedded text resources, and resource links in the model-facing view.
When a result contains multiple resources, text resources keep their URIs.
Embedded images use the provider's existing image path and respect the active
image policy. Saved resource reads and tools with embedded image resources
retain their images after a server is removed or a public name changes owner.
The runtime records the published reader name in journal metadata for a
structured result from the registered MCP resource reader, including short
names and collision aliases. The result and hook details retain their ordinary
byte limit. The MCP adapter discards server-supplied values in the reserved
reader field. Extension results keep their application fields, including
objects that resemble older reader origins. Public SDK messages and model
requests keep the existing message format.

Workbench uses recorded reader provenance in live requests, resumed sessions,
and cache warming replays. Context hooks can reserialize equivalent arguments,
including reordering JSON object keys, without losing the origin of an unchanged
result. Call IDs, tool names, arguments, and results identify the matching
occurrence. Identical pairs with conflicting origins retain their original
payload. When the runtime reuses measured context usage, it projects trailing
tool results in conversation order before estimating their tokens. Prepared tool
dispatch matches the original conversation by position and counts the projected
messages in the reservation request when preparation preserves their order.
Context edits that invalidate measured usage trigger a fresh estimate of the
effective request.

Earlier journals with reader metadata still project their saved reads. A result
that predates the structured flag can use its legacy reader name and matching
response shape to restore its contents. For native structured results with no
recorded reader provenance, Workbench retains the original resource payload,
including any nested origin wrapper or bare reader field. For stores without
record metadata, the origin is available until the session is reopened. A
current tool's name may have belonged to an extension when the historical result
was produced.

For results containing resource links the native client reserves
`piRsLinkSource` on the result envelope for the original server and member.
It replaces any value supplied by the server and leaves `content` and
`structuredContent` unchanged. The journal retains the link source for model
projection. Codemode omits a link source identified by the adapter's recorded
`piRsMcpProjection` marker or by the origin wrapper on the field itself.
Omitting a link origin can remove a suggested reader. Codemode keeps fields
without a valid marker, including application fields in namespaces beginning with
`mcp__`. The model sees a read command only when the recorded pair matches
the assignment of the public tool name and its reader is visible.
Assignments survive removal during the current session. Older journals
and reused names keep the link without suggesting a different reader.
The model still receives distinct structured content
alongside text blocks. When a local shell tool is available, embedded non-image binary
resources can be saved to private temporary files. Text beyond 20 KiB shows
its beginning and end with a link to the full text when an available local
tool can read it. Output remains inline when a file cannot be used. Repeated
projections reuse files, and the CLI cleans its temporary files on normal
shutdown. The native limit on the size of each tool result still applies. Formats marked as
images that the provider cannot attach stay subject to the native image policy.

Programmatic shell calls return output,
exit status, truncation and elapsed time, including nonzero exit statuses.
Nested calls retain their own validation, policy checks and journal entries.

CLI fixtures verify file read/write and shell execution through scripts,
private-store persistence across processes, and default MCP discovery and
execution. Tests cover rollback, interruption, memory/stack limits, output
truncation and parallel script calls through the core execution host. The
first-line `@options` parser accepts indented directives and zero output tokens,
rejects unsupported or invalid fields and misplaced directives, and preserves
script line numbers. Compatible OpenAI Responses providers use Pi's raw
JavaScript grammar, with the same code field used internally and by providers
that use JSON function arguments. The parser trims JavaScript whitespace and
uses the same Pi-compatible JSON syntax diagnostics as settings and RPC.
Unknown fields are diagnosed in JavaScript object key order, with numeric
array indices first.
Non-chat model APIs and remaining execution-limit differences remain open.

Classifier results include their API and invocation timestamp even if the
request fails early or is cancelled, as they do on successful requests.

Classifier retry delays use Pi's numeric-prefix parsing for `Retry-After` and
`Retry-After-Ms`, including decimal and exponent forms. Values that overflow
when converted to milliseconds use the usual backoff. The 60-second
server-delay cap applies to finite values. Retry dates accept the obsolete
RFC 850 form with JavaScript's two-digit year interpretation. The asctime
form uses local time unless the header specifies GMT or UTC. It follows Pi's
handling of clock changes and inconsistent weekday names.

### Resource selection checkpoint

`--no-skills`, `--no-prompt-templates`, `--no-context-files`, `--no-themes`,
`--no-extensions` and `--no-mcp` control automatic resource loading. Explicit
`--skill`, `--prompt-template`, `--theme` and `--extension` entries remain
available. Skills accept file or directory paths without `--project`; the
existing named project-skill mode remains supported. Native built-ins can be
selected with `builtin:codemode`, `builtin:tool-search` and `builtin:mcp`.
Repeated project-approval flags follow Pi's last-option-wins behavior, including
the `-a` and `-na` aliases; flags after `--` remain prompt text.
For root help and version requests, Pi-compatible argument diagnostics are
reported before metadata; version takes precedence over help, and export takes
precedence over help. Metadata scanning follows Pi's value ownership for its
options, including values that begin with a dash. Native subcommands retain their
own Clap parsing and help, while native-only attached values and short-option
clusters continue to be accepted. For root `--export`, the last export input and first positional message select
the input and HTML output, including when help is present; native option
validation runs before writing. As a deliberate safety difference from Pi, an
export destination cannot overwrite any explicitly supplied export input, even
one replaced by a later option; aliases and symlinks are checked as well. A
missing or empty final export input is rejected
rather than falling back to an earlier input. Other invocations without root metadata keep
their existing native argument parsing.
These selections propagate to persistent CLI workers. The settings editor,
remaining CLI aliases still require parity work.

### Legacy settings migration

User and trusted-project settings migrate Pi's legacy keys before merging.
`queueMode` becomes `steeringMode`, the legacy `skills` object becomes skill
paths and `enableSkillCommands`, and boolean `websockets` selects Codex
`transport` of `websocket` or `sse`. Explicit modern keys win within their
layer. Trusted project settings retain their usual precedence. Configured
skill paths remain relative to their settings file. Loading does not rewrite
the original files. Regression tests cover skill discovery, queue selection,
transport, precedence, and trust.

### Upstream session import checkpoint

The import command reads native journals and Pi v1–v3 JSONL snapshots without
modifying the source. It retains original entries alongside native events,
including branch topology, completed tool results, reasoning, usage, names,
labels, compaction boundaries and branch-local codemode store values. User and tool-result images reach the model
adapter as image content. Previously completed tools remain recorded results;
unfinished imported calls remain uncertain and require reconciliation. When a later assistant message reuses an unfinished call ID, ambiguous results
are retained as separate, labeled historical content and neither operation is
resolved automatically. This intentionally differs from Pi’s ID-only result
pairing because it cannot establish which operation produced the result.
A source entry with a missing parent is recovered as a separate native branch;
its original parent ID remains in the retained source entry, while RPC presents
it as a root. Missing ancestors may contain unrecoverable state or tool calls;
orphan tool results and compactions involving orphaned branches are still rejected.
Forward parent references and missing or forward compaction boundary IDs are
also rejected. Pi v1 keeps its positional boundary migration, and RPC exposes
the verified boundary as a projected entry ID. When a compaction names an
earlier boundary on a complete sibling branch, Pi restores its system
checkpoint, summary and descendants with no pre-compaction messages. Native
import does the same and retains the original
boundary and usage in a full export. A fork or Pi RPC projection uses the
compaction's own ID as the boundary, so the result is independent of the
sibling branch.

Pi labels and context edits whose target IDs are absent from the whole source
remain inert. The original source nodes are preserved in the native journal,
and the RPC projection keeps their target IDs unbound. Branch forks retain
these context edits and rebuild labels only for retained targets. Forward
references and context edits that target another branch are rejected.
Context edits are projected onto future model context while the imported raw
entries remain available. Imported system messages appear as `[system]` in the
default session tree, where their text can be searched and copied.
Remaining specialized message variants and system
prompt checkpoints still need parity work. Images currently appear as
attachment notices in the terminal.

### Model scope checkpoint

`--list-models [search]` lists models from available providers, with fuzzy
filtering and JSON output support. Account-backed listings use configured and
cached catalog data without refreshing or saving sign-in credentials.
`--models` selects an ordered, deduplicated scope across available providers
using exact IDs, case-insensitive globs or fuzzy matches. Patterns can qualify
the provider. The terminal picker and cycling use that scope. Known thinking
suffixes such as `:high` can set a model's thinking level, and Ollama tags such
as `:4b` remain intact. An explicit `--thinking` overrides the startup suffix.

### Context editing checkpoint

The core and owned SDK can replace or omit a user, assistant or tool-result
message from future model context. Edits are journal entries and follow the
active branch. Original messages, execution outcomes and usage remain intact.
Forks remap edit targets. Tool calls and results omitted by an edit are removed
as pairs before sending context to a provider.

Native entry points are `context-edit <id> <text>`, `context-edit <id> --delete`,
`/context-edit`, `/context-delete` and the RPC `edit_context` request with a
`target` record ID and `replacement`. Pi `context_edit` entries use the same
projection when imported, including text and image replacements. Assistant
replacement thinking retains its signature and redaction flag and is replayed
in block order to the original provider, API and model after tool-pair repair.
Provider replay stays private to the adapter; native and executable request
hooks and request notifications receive portable copies. Host-tracked hook
wrappers invalidate replay whenever a hook obtains general mutable access to
assistant messages, irrespective of the hook's reported status or the resulting
values. Narrow tool and system-content accessors, plus tracked insertion and
removal of user messages, retain replay for untouched assistant messages.
Tracked insertions are rejected if they would split an assistant tool call from
its results, including parallel results. Executables can
negotiate the versioned context protocol and return a payload-free unchanged
response; the host retains its original request in that case. Executables set
`context_provenance_v1` for payload-free unchanged responses. Executables also
advertising `context_safe_patch_v1` receive `context_v3`, `before_request_v3`
and `context_with_system_v3` and can return `{"change":"safe_patch","patch":...}`.
The v2 protocol supports unchanged or full replacement responses; full
replacements use `{"change":"changed","value":...}`. A safe patch can replace tools or the
leading system text and apply indexed user-message insertions or removals. The
host validates it on a detached copy before applying tracked operations; it
cannot replace or remove an assistant. An unchanged response cannot carry a
value. Full replacements and legacy protocol responses are treated as changed.
Native extension hook signatures use the tracked wrappers.
Edited Anthropic, Google and OpenAI Responses thinking requires the recorded
endpoint binding; chat-completions replay is also bound to the configured
provider. Older and imported histories without that binding omit edited thinking
rather than send it to an unverified destination. Legacy unedited chat-completions
replay without a provider binding stops with an explanatory error when its
endpoint and model match the request; editing or removing the affected assistant
context or starting a new session clears the ambiguity. Google text and tool-call signatures remain attached to their blocks.

### Multimodal input checkpoint

The CLI accepts `@file` arguments for text and supported images, using the same
image decoding and size limits as the local read tool. File text precedes the
prompt, empty files are skipped, UTF-8 BOMs are stripped from text files, and
malformed UTF-8 in text attachments is decoded with replacement characters.
Attachment file tags contain the literal resolved filename, including `&`,
quotes and angle brackets, matching Pi's model-visible prompt text. Text and
image tags retain the resolved symlink name used to request the attachment.
The native reader follows the link to read its contents and keeps its existing
input limits.
For CLI attachments, image detection does not infer a format from the file
extension. Malformed PNG headers and animated PNGs detected within the first
4,100 bytes are treated as text. JPEG, GIF, WebP and BMP content detection
also follows Pi; unsupported image formats are treated as text.
Image tags contain only conversion or resize hints, or the image omission
notice if processing fails. Conversion hints are retained when automatic
resizing is disabled. Successful images are sent as separate image content.
The TUI, print and JSON modes send separate positional messages as
successive turns in the same session. Attachments belong to the first turn.
The TUI remains available for input after the startup turns. Text output
prints the final answer, and JSON emits each turn. Piped stdin is decoded as
UTF-8 with replacement, trimmed, and concatenated before the attachment text
and initial prompt, without an added separator.

Print and JSON modes also accept an empty invocation. Text mode emits the
last assistant message's text blocks if it is the final message of the
selected session. JSON mode emits the session header without starting a turn
and takes precedence over `--print`.

When the final text-mode answer reaches the provider's output limit, the CLI
prints the partial answer and exits with status 1. An earlier truncated turn
does not determine the exit status of a later successful answer. JSON mode
reports the stop reason in its message events.

The owned SDK exposes `prompt_with_images`. Idle RPC `prompt` requests accept
image blocks, including image-only input. Image-bearing input is committed as
one journal entry, restored across sessions and preserved in forks. Invalid
image encodings and oversized input are rejected before that entry is written.
CLI, RPC and a real terminal
fixture verify the new input paths.

RPC user `message_start` and `message_end` events and reconstructed native user
messages use Pi's ordered content blocks: a text block first, including for
image-only input, followed by image blocks. Unedited imported Pi messages retain
their original representation; native model-facing messages are unchanged.

### Multimodal tool event checkpoint

Live JSON/RPC tool completion events and reconstructed RPC tool messages
preserve the order of native text and image content blocks. Details remain
separate; extra native structured fields and attachment references are retained
as `nativeData` and `nativeAttachments`; additional legacy envelope fields are
preserved as `nativeEnvelope`. `structuredContent` is also exposed directly
on the projected result even when content cannot be projected. Image blocks
retain their MIME types in event content; the separate provider-facing image
guard still applies. Malformed, unknown or oversized blocks are kept with their
original indexes in `nativeRejectedBlocks`, without moving
supported blocks out of order. Plain text that happens to look like JSON and
results with no recognized blocks retain their previous representation.
The native provider-facing tool envelope is unchanged. Focused tests cover
interleaved images, metadata, plain text and imported tool results.

Image-bearing steering and follow-up messages now use the same durable queue as
text input. The owned SDK exposes `steer_with_images` and
`follow_up_with_images`; RPC accepts images while a response is running.
Steering is applied before follow-ups at the next response boundary. Queued
images survive cancellation and reopening, and their IDs prevent duplicate
consumption. Existing text-only `QueuedInput` callers continue through the
extended queue representation.

Package resource filters distinguish glob patterns from exact `+path` and
`-path` overrides. Exclusions apply before exact inclusions, and exact
exclusions take precedence regardless of array order. Skill-directory paths
resolve to their SKILL.md resource. Manifest directory roots still expand to
their declared resources, and filters remain limited to that declared set.
Settings filter globs require an explicit leading dot to match a hidden path
component. A visible basename can still match independently of its hidden
parent path. Native manifest discovery and brace combinations outside the
bounded expansion retain native glob matching. For a theme with a relative
path outside its package, the relative path, absolute path and basename use
the same bounded brace expansion and segment matching. Braces and commas in
balanced dollar-prefixed groups are literal. Each expanded pattern resolves
ordinary segments followed by `/..` before matching. Supported extglobs are
matched within their own components, including after leading parent components
and inside brace alternatives. Matching a hidden component requires a literal
leading dot in the matching branch. A parent component can match `..` and its
literal bracket or extglob spellings. Windows drive and UNC roots in absolute
external globs are compared without case, including equivalent verbatim roots.
Settings filters treat an unclosed character class as literal text and ignore
ordinary glob patterns that start with `#`. Exact overrides can select a path
containing `#`.
Each leading `!` after the filter exclusion prefix toggles glob negation.
The resulting glob is evaluated against relative paths, absolute paths and
basenames, as in Pi.

### Resource discovery checkpoint

Native executable extensions are discovered in user and trusted-project
extension directories, and configured files or directories resolve from their
own settings directory. Settings entries are trimmed before literal lookup.
A configured skill path that exists after lexical resolution takes precedence
over glob expansion, including when a missing component with brackets is
removed by a parent segment. CLI and configured skill globs expand the
pattern that remains after resolving parent segments.
CLI and settings positive globs resolve parent segments in the literal prefix before
walking the filesystem. This applies to relative and absolute paths, including
Windows paths rooted on the base directory's volume. The suffix beginning at
the first unresolved glob component keeps its spelling. During expansion a
pattern component matches directory names even when a directory exists with
the pattern's literal spelling. Glob expansion treats an expanded home
directory as a literal prefix. If a path climbs above that directory,
the remaining home components are still literal. On Windows, resource paths
also accept absolute paths with a verbatim prefix.
Explicit CLI skill globs use the literal-prefix precedence described below.
Explicit CLI prompt globs resolve `..` lexically before
following symlinks. Resolution can pass through missing literal directories
and through existing directories whose names contain glob metacharacters.
Surviving pattern components still match as globs. The first unresolved
pattern and the rest of its suffix keep their original spelling.
CLI resource paths resolve from the working directory and expand home-relative
paths such as `~//path` from the home directory. Skills, prompt templates and
themes use the same scoped discovery. Explicit CLI paths take precedence,
followed by project resources and user resources. Canonical paths prevent
duplicate loading through aliases.

Resource exclusions and exact inclusion overrides apply to configured roots
and discovered paths. Built-in extension overrides retain separate user and
project layers, so a project override can re-enable a user-disabled built-in.
Theme discovery uses the filtered resource list and preserves live reload.
Fixtures verify automatic and configured native extensions, trust gating,
explicit overrides, project template precedence and live theme updates.

### CLI export and transient credentials

Interactive `/export <path>.jsonl` writes the complete native journal, including
messages and other records on branches that are not currently selected. It is
not an upstream Pi branch-only JSONL export; review the entire file before
sharing it. Selected-branch content can itself include sensitive information.
The Core and SDK `export_jsonl` methods also publish complete native journals.
`AgentSession::export_branch_jsonl()` and the browser SDK's
`export_branch_jsonl()` return the committed selected branch as Pi v3 JSONL.
They reuse the native share entry projection, retain imported Pi IDs and leave
the destination to the host. Legacy image sidecars are combined with their
user messages on the selected branch. When a private extension-state checkpoint
is the compaction boundary, the export advances the boundary to the first
emitted entry in the retained history, or to the compaction itself when none
precede it. The export retains recorded summary billing and infers legacy
model summary billing only from a matching completion on the selected branch.
Extension usage entries on the selected branch carry their recorded provider,
model, kind, token counts, cost and optional note.
[Pi branch serializer](https://github.com/earendil-works/pi/blob/f7513e1fb8cd193ca30cecce3be3b79b17a89d42/packages/coding-agent/src/core/session-export.ts#L8-L44).

`--export <input> [output]` exports native or imported Pi sessions to HTML and
exits. The default destination is `pi-session-<input-basename>.html` in the
invocation directory. An explicit destination can use any extension and replace
an existing output file. The source session is protected from replacement.
HTML exports embed validated user and tool images as data URLs under an
image-only data policy.

`--api-key` overrides the model credential for the current process, including
model discovery and persistent CLI/RPC workers. The credential remains
process-local. Regression tests verify the selected bearer header and check
that session records and command output contain no key value.

### Repeated CLI modes and session references

Repeated `--list-models` options use the last filter. The standalone option
leaves `@file` attachments and dash-prefixed arguments for normal argument
handling. Use `--list-models=FILTER` to pass a literal filter beginning with
`@` or `-`, as a native extension.

Repeated `--mode`, `--tui-mode`, `--session`, `--session-id` and `--fork`
options use their last value, as in Pi v1.5.0. Invalid mode values are still
rejected even when a later value is valid. Native session-option conflicts and
session ID validation remain in force, and arguments after `--` remain prompt
text. Parser regressions cover these cases; a CLI fixture verifies that only
the last named session is created.

Session storage uses the first nonempty value from `--session-dir`,
`PI_CODING_AGENT_SESSION_DIR`, and the `sessionDir` setting. The selected
path expands `~` and `~/…` to the home directory, using the OS account
home when the environment does not override it. On Unix, an explicitly
empty `HOME` makes `~/sessions` relative to the invocation directory and
a bare `~` selects default session storage. Dot components in an expanded
`~/…` path are normalized before following filesystem links.
Local `file://` URLs convert to filesystem paths. Other relative paths
resolve from the invocation directory. Creation and `--continue` use
the same directory, as in
[Pi's session startup](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/coding-agent/src/main.ts#L741-L751).

Older pi-rs versions could save `~/sessions` under a literal `~` directory
inside the invocation directory. Existing journals stay where they were
written. From that original directory, use
`pi --session-dir './~/sessions' --continue` to resume the latest old
session, or pass a specific journal's absolute path to `--session`.
To consolidate storage, close the session, copy its JSONL journal into
the expanded home directory without overwriting any existing file, and
verify the copy opens before removing the original.

Root CLI invocations report Pi-style argument diagnostics whether or not
help or version was requested. A bare `-` reports `Unknown option: -` before
startup or export. Options that consume it as a value and the `--` delimiter
preserve it literally. A missing value for a Pi long option with no
dedicated parse error is reported along with any unrecognized long options,
in their first-occurrence order after checking registered extension flags.
Model listing reports these diagnostics on stderr and still lists the models.
Native subcommands retain their own argument diagnostics, and an incomplete
final export leaves any earlier input and the destination untouched.

Repeated `--tools` and `-t` selections use the last value. Each selection is
checked for mixed names and modifiers or wildcard modifiers, including an
invalid selection followed by a valid one.

### Terminal cell widths

Terminal wrapping, cursor placement and clipping reserve two cells for a
regional-indicator grapheme, including an indicator with a combining mark.
A complete flag occupies two cells even when Markdown styling splits it over
multiple spans. Mermaid and display math use the same cell widths for their
internal layout and the terminal fit check.

Upstream Pi #13078 enlarges its non-ASCII width cache. Native drawing gets the
cell count directly from styled rows of printable ASCII and common Japanese
characters that fit the terminal width. Other rows use grapheme-based clipping.

### Regular-mode redraw checkpoint

Regular mode replays committed entries when visibility settings, theme colors
or terminal dimensions change. It also restores the view after an external
editor exits. The normal append path retains existing scrollback. A PTY fixture
verifies hide/show of existing thinking content, resizing, live theme changes
and terminal restoration. History eviction keeps the pending-entry boundary
consistent, so new messages continue to appear after the transcript limit.

### Inline terminal images checkpoint

Kitty and iTerm2 image protocols render user attachments and expanded tool
results in both terminal modes. Image normalization shares the local read
implementation, preserves alpha and avoids upscaling. Kitty uploads are reused
on redraw and resize. Fullscreen exit releases owned images, while regular
mode retains them in scrollback. Unsupported terminals retain text notices.
Empty terminal-identification environment variables do not enable image
protocols or imply an active tmux session, matching Pi's detection behavior.
`PI_IMAGE_PROTOCOL` is case-insensitive, and `TERM=xterm-kitty` alone does not
override another terminal's image protocol.

`terminal.images` forces `"kitty"` or `"iterm2"`, or disables both protocols
with `false`. Other values use `PI_IMAGE_PROTOCOL` and terminal detection.
Both terminal modes read the setting at startup and on `/reload`. When the
protocol changes, pi-rs releases its Kitty uploads or erases the old iTerm2
image cells before redrawing. Regular-mode scrollback is purged for iTerm2
cleanup only when the regular screen has displayed iTerm2 images. The purge
and transcript redraw share one frame, so an exit during reload preparation
preserves the existing regular transcript. The selected protocol also controls
Kitty's optimized image dimensions.
`terminal.showImages` independently controls visibility. Changes made in
fullscreen apply to the regular transcript when returning to it, and retained
attachments can be shown again after a settings change or resize.

A PTY fixture verifies both protocols, user and tool images, cached redraw,
cleanup and terminal restoration. Protocol bytes were checked without a GUI
terminal image comparison. Partially clipped image blocks are skipped, and
regular-mode images appear when the current turn commits.

### Shell output checkpoint

Shell tools merge stdout and stderr as they arrive, retain the last 2,000 lines
or 50 KiB for model-facing results, and publish complete truncated output to a
temporary file. Codemode receives up to 1 MiB, with beginning and end retained
when larger output is omitted, and a `full_output_path` for recovery. UTF-8
boundaries remain intact. Nonzero exits continue to return structured status to
scripts and errors to direct callers.

Unrestricted local Bash and PowerShell use Pi's separate diagnostics for
nonpositive timeouts and timeouts above 2,147,483.647 seconds. Fractional
explicit timeouts retain output already received. Shell execution
has no separate default timeout, while the caller's configured tool deadline
continues to apply. A shell that exits while descendants hold its output pipes
returns after both pipes close or 100 ms without further output. Output from
an active descendant resets that idle period. Unlike Pi, pi-rs also caps the
post-exit drain at two seconds to bound continuously writing descendants.
Paused-clock tests exercise that cap with ready readers and with output
backpressure. Gated real-process fixtures check both shell paths across
three idle windows, including stdout and stderr after exit, explicit
timeout and process-group cleanup. A separate paused-clock fixture verifies
the cancellation and timeout results after reaping the shell while a writer
in another process group keeps supplying stdout and stderr. The test
synchronizes each write and reaps the detached writer during cleanup.
Unit and CLI fixtures also cover line and byte limits, file recovery and
Unicode boundaries.

If a local model shell exits before its timeout while background processes
hold the output pipes open, the diagnostic includes the shell's exit code
and elapsed time rounded to a tenth of a second, as in Pi 1.6.0.

### Text paging checkpoint

Unrestricted local `read` accepts JavaScript numbers for `offset` and `limit`.
Fractional values and negative slice endpoints select the same lines as Pi,
and continuation notices use the original numeric bounds. Negative endpoints
count lines and rewind the same file while keeping memory bounded. Scoped and
injected read tools retain positive integer paging parameters.

Text reads now scan files with bounded memory, including files larger than
4 MiB. Unrestricted local reads with integer offsets and nonnegative integer
limits scan regular files up to the size observed when opened, as in Pi. Files
that report a size of zero are read to EOF. The snapshot bound also applies to
the total lines used in continuation notices. Pages retain complete lines and
UTF-8 boundaries, report the next
`offset`, reject offsets beyond the file, and explain when a single line
exceeds the byte limit. Explicit line limits report remaining lines. Image
normalization and the separate write-size limit retain their existing bounds.

### Image read omission checkpoint

Image reads that cannot be decoded, converted or resized return Pi's text
notice explaining why the image was omitted, including for injected read
operations. Programmatic callers receive that text rather than an image.
Unsupported inline formats such as BMP are converted to PNG even with image
resizing disabled; conversion and resize failures have distinct notices.
Conversion preserves image orientation; resizing operates on decoded pixels
without applying the source byte limit to an intermediate encoding. Supported
inline formats pass through without decoding when resizing is disabled.
The native 20 MiB source limit, cancellation and filesystem errors remain
separate failures. When an injected backend only implements `read_file`, its
whole response is buffered before the 20 MiB check; bounded transfer requires
the optional streaming `open_file` operation. The 6 MiB limit when resizing
is disabled still applies to the source and converted output.

### RPC navigation checkpoint

RPC clients can discover and cycle endpoint models, set or cycle thinking,
inspect native entries and the session tree, retrieve forkable user messages,
and clone, fork or switch sessions. Selection restores with the chosen branch.
Forking returns the selected user text and starts its copy before that message.
Source journals remain intact. When replacement preparation or startup fails,
RPC rejects queued session reads and writes before processing later commands
for the source session. `get_entries` accepts a native record ID in `since`.
Entries and tree nodes retain the native journal schema.

The native `AgentSession::fork_messages` SDK method and RPC
`get_fork_messages` use the same journal projection, matching Pi's all-branch
fork picker. They use the source ID for each imported user entry, retain text
from mixed text and image inputs, and omit empty and image-only entries. The
SDK uses a numeric journal ID for `fork_with_hooks`; RPC preserves its
string `entryId` format.

During an RPC prompt, `set_thinking_level` records each effective change in
the session journal before the success response, including while waiting for
a tool, initial MCP discovery, or a turn-end hook. The extension hook starts
asynchronously. The session records usage from this hook while the first prompt
waits for direct MCP discovery. A change committed during that wait sets the
thinking level at prompt start and the shell tool's `PI_REASONING_LEVEL`.
An in-flight model request and its response metadata keep the original level.
The next model request, including a follow-up within the same run, uses the new
selection.
For a live llama.cpp router selection, the response reports the worker's
effective level in `data.level`. The change event and state use that same
level, even if the router's capabilities changed during selection.
RPC selection leaves the global default alone and retains native validation
for invalid input and model-specific clamping.

`get_available_thinking_levels` reports the same model-aware levels as the
terminal controls, including adapter defaults where needed. Full upstream
RPC message and event schema parity remains open.

### Session reference checkpoint

`--session-id` opens or creates a named journal in the workspace's session
storage. `--session` and `--resume` resolve stored filename or native UUID
prefixes, with ambiguity checks. `--fork` reads a native or imported Pi snapshot
and creates an independent session in the current workspace. For histories with
only inert messages and metadata, all branches are retained as in Pi. Histories
with executable operations, queued work or other unverified records retain the
existing selected-branch copy, including its prior handling of pending queues
and recovery. Source reads stay read-only and existing destinations remain protected.

The named ID is a storage alias. Native journals retain their UUID identity.
Aliases allow 1–128 ASCII letters, digits, dots, underscores and hyphens, with
an alphanumeric first and last character. Argument conflicts are checked before
opening a session. RPC restoration shares the CLI's model/scope selection logic.

### Session selector checkpoint

The resume selector supports renaming with Ctrl+R, deletion with Ctrl+D and an
explicit confirmation, and threaded, recent and fuzzy ordering with Ctrl+S.
Session-specific keybinding overrides apply inside the selector. Active and
managed sessions are protected from deletion. Renaming the active session
updates its title. Editor Ctrl+D behavior remains separate from selector
controls. See the [threaded resume selector](#threaded-resume-selector-checkpoint)
for parent and child ordering.

### Terminal editor and picker key parity

The default editor bindings accept Shift+Backspace and Shift+Delete as
character-deletion aliases. They apply to the draft and single-line inputs.
Tree search uses the backward alias. User overrides replace the defaults for
the corresponding action.
[Pi editor defaults](https://github.com/earendil-works/pi/blob/48187a1594389a8be936aa0f9229c82962ae3258/packages/tui/src/keybindings.ts#L116-L123)
· [Pi tree search](https://github.com/earendil-works/pi/blob/48187a1594389a8be936aa0f9229c82962ae3258/packages/coding-agent/src/modes/interactive/components/tree-selector.ts#L1078-L1083)

In `/resume`, Up and Down stop at the list boundaries. The search field
supports editing at the cursor, paste and undo. Cursor movement leaves the
highlighted session in place. A changed, nonblank query highlights the best
match. Session actions retain precedence over editing shortcuts, including
Ctrl+D opening the selected session's deletion confirmation. In a short
terminal the picker keeps the search field, caret and selected row visible.
The regular screen reserves those rows before placing above-editor widgets.
The reservation also keeps the deletion prompt and rename field visible as
focus moves away from the list. The picker omits the count and key hints
as needed.
[Pi session picker](https://github.com/earendil-works/pi/blob/48187a1594389a8be936aa0f9229c82962ae3258/packages/coding-agent/src/modes/interactive/components/session-selector.ts#L589-L665)

With configured scoped models, `/model` starts with that ordered list. The
effective Tab binding switches between scoped and all models while preserving
the query and caret. The accent color marks the active scope. This switches
the visible list without changing the scope used for model cycling, its
thinking overrides, or saved settings. If a typed search has no matches
in scope, Tab preserves the query and shows matching rows from the full
catalog. Saving a new default there adds it to the enabled models.
A qualified native model query supplied to the slash command can
open the all-model list when its provider has a match there and none in
scope. In `/scoped-models`, Ctrl+C with a nonempty query clears the query and
clamps the selected row to the restored list. Ctrl+C on an empty query closes
the picker. If model discovery fails, the picker uses the running scope and
any cached catalog. An OpenRouter search with cached matches opens while
discovery runs. An unqualified search ranks visible matches across providers.
A provider-qualified OpenRouter search without cached matches
waits for a pending account catalog refresh before falling back to a custom
ID. Refresh preserves the current query, caret, visible scope and selected
model when it is still visible. If the refreshed scope has no matches, Enter
leaves the picker open and Tab switches to the all-model list. In
`/scoped-models`, catalog updates preserve the search, caret, highlighted model
when it remains visible, and session-only toggles. Account refreshes resolve
the current scope patterns again, so newly available matches join the scope.
A scope with zero available matches stays active. The scope picker displays
unavailable entries with strikethrough and an `[unavailable]` label. Enter removes
the highlighted unavailable entry from the session scope. Ctrl+S saves the
remaining patterns and IDs, including thinking suffixes, even if they cover
every model in the current snapshot. When patterns overlap, the first
matching pattern supplies the thinking level. Editing an unrelated row
keeps those overlapping patterns available for future catalog matches.
Enabling every model clears the scope when the selection consists of exactly
the available catalog and no retained pattern sets a thinking level. A
thinking level shadowed by an earlier pattern stays available to future
matches. Saving an unrestricted selection removes the user-level
`enabledModels` setting. A bulk action with no search
matches leaves the scope intact. Ctrl+P cycles through scoped models
that are still available in the refreshed OpenRouter catalog, even if the
scope picker was never opened.
If a relay adds an ID whose spelling matches a selected model plus its
thinking suffix, the new ID stays unchecked. A missing original model
appears once as unavailable. When a display name or a thinking
suffix would select a different ID on restart, saving uses the originally
selected IDs for that pattern, following [Pi's row ID persistence](https://github.com/earendil-works/pi/blob/1611429a23604ce4db5ec4c977dfbd5397b528c1/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L5816-L5823).
The current session keeps its thinking level. When both rows share the
same pattern key, saving keeps their positions in the cycle. Unrelated
patterns retain their wildcards and thinking levels.
In a short terminal the search field,
caret and selected row take precedence over error feedback and key hints. Confirming or saving a
row uses its exact provider and model ID, including tags that resemble
thinking levels. Tab after `/model ` completes provider-qualified IDs from
the current scope or, when unrestricted, the available catalog, including IDs
discovered at startup. Typing filters search text prepared from the current
snapshot without triggering discovery. Argument ranking includes the bare
model ID, provider, name and label, with Pi's rank penalty. Enter in the
argument menu inserts the selected ID. A subsequent Enter submits the
command. Background catalog and credential updates refresh open model
suggestions without changing the draft, and keep the selected model when
its ID is still available. A credential-only reload preserves the session
scope resolved from an explicit --models flag, which Pi uses for argument
completion and exact matching. Confirmations during an extension's
catalog refresh leave the request and the selected ID in place. Escape and
Ctrl+C cancel a pending refresh of an open model argument menu, including
after editing the argument, and keep the draft and any running response.
During the first lookup, before a menu has opened, the keys use their
normal editor bindings. If the catalog refresh returns no candidates, the
next confirmation leaves the draft in place. Pasting a full command
leaves it ready to submit as written.
Native model suggestions are also available when an extension delegates to
the combined autocomplete provider.
[Pi model argument completion](https://github.com/earendil-works/pi/blob/f19bfccfb24ca3a6055900b4a1ab40e9d0ee8a20/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L885-L905)
· [Pi autocomplete confirmation](https://github.com/earendil-works/pi/blob/f19bfccfb24ca3a6055900b4a1ab40e9d0ee8a20/packages/tui/src/components/editor.ts#L2525-L2550)
[Pi cached model picker](https://github.com/earendil-works/pi/blob/48187a1594389a8be936aa0f9229c82962ae3258/packages/coding-agent/src/modes/interactive/components/model-selector.ts#L157-L162)
· [Pi row confirmation](https://github.com/earendil-works/pi/blob/48187a1594389a8be936aa0f9229c82962ae3258/packages/coding-agent/src/modes/interactive/components/model-selector.ts#L410-L428)
· [Pi model scope toggle](https://github.com/earendil-works/pi/blob/48187a1594389a8be936aa0f9229c82962ae3258/packages/coding-agent/src/modes/interactive/components/model-selector.ts#L96-L112)
· [Pi model scope styling and selection](https://github.com/earendil-works/pi/blob/48187a1594389a8be936aa0f9229c82962ae3258/packages/coding-agent/src/modes/interactive/components/model-selector.ts#L253-L281)
· [Pi scoped model search](https://github.com/earendil-works/pi/blob/48187a1594389a8be936aa0f9229c82962ae3258/packages/coding-agent/src/modes/interactive/components/scoped-models-selector.ts#L391-L400)

### Native reload checkpoint

A rebuilt Rust extension is reloaded through `/reload`, including its changed
tool definitions. Journaled extension state remains available after the worker
and registry restart. A PTY fixture built two versions of a Rust executable,
invoked each version's tool through a model round trip, and verified that the
same saved notes reached both requests.

### Literal paths in file tools

Native `read`, `write`, `edit`, `ls`, `grep` and `find` preserve a leading
`@` in path arguments. For example, `@types/global.d.ts` resolves under
`@types`, distinct from `types/global.d.ts`. Injected remote operations
receive the resolved literal path and continue to apply backend access
policy. Scoped native tools keep their workspace and traversal checks.
The opt-in Durable `read`, `write` and `edit` tools share the workbench
implementations.

In CLI arguments, the first `@` still marks a file attachment. Use
`@@types/global.d.ts` to attach a file whose path starts with `@`.
As in Pi, a bare `@` is an attachment with an empty path, even after
the prompt. The native reader rejects the resulting workspace directory
because attachments must be regular files.
[Pi attachment argument parsing](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/cli/args.ts#L289-L292),
[Pi attachment file processing](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/cli/file-processor.ts#L24-L32)
and [Pi tool path normalization](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/core/tools/path-utils.ts#L40-L54).

### Streaming search checkpoint

Unrestricted local built-in tools coerce model arguments to their declared
string, number and boolean types before schema validation. Optional null fields
are treated as omissions, and edit batches also normalize replacement fields.
Scoped tools and injected operations retain their argument handling.
Schema rejections for these local built-ins report Pi-style field diagnostics
and the received arguments. For oversized diagnostics, native reports up to
32 issues and limits the argument preview to 64 KiB, with omission notices.
Edit preparation also reports Pi's messages for
empty edit arrays and empty replacement targets. These failures produce a tool
error result before dispatch.

`grep` streams files with the native ripgrep libraries, supports surrounding
context lines, bounds long displayed lines at 500 UTF-16 units, and reports
match and byte limits. The unrestricted local tool uses ripgrep's context
events as in Pi 1.6.0. When the context exceeds the native searcher's 64 MiB
buffer, it indexes matches on disk and streams the selected context from the
same open file.

Unrestricted local `find` and `ls` accept Pi's numeric limit schema and interpret
JSON numbers as JavaScript doubles. As in Pi 1.6.0, `ls` rounds its limit down
to a whole number and uses at least one entry. Notices and details use the
effective limit. Local `find` applies the same rounding, passes the
effective limit plus one through fd-style numeric parsing, and reports a limit
only when an extra result exists. Values outside fd's host-sized integer range
produce fd-style errors before checking the search path. These diagnostics
retain error status and reach the model without an added failure prefix.
Generated local tool errors carry Pi's empty `details` object in JSON and RPC.
Scoped tools retain their positive
integer schema and 100,000-entry cap. Their incremental output formatter retains at most 50 KiB
plus one byte while counting the complete output. Directory enumeration and
locale sorting still retain all directory entries in memory. `find` uses the
serial walker's sibling-sorted depth-first traversal, which has the same
component-wise `Path` order as sorting selected full paths; it no longer retains
the selected result list. The walker itself buffers directory entries for
sorting, so its total traversal memory can grow with directory size.

`find` uses a 1,000-result default and reports result limits. `ls` sorts names
case-insensitively, identifies linked directories, reports entry limits and
labels empty directories. Head truncation preserves complete lines where they
fit. Fixtures cover large-file search, Unicode and literal patterns, context,
empty directory output and continuation notices.

Unrestricted local `find` matches all eligible entries when `pattern` is empty,
including when removing leading `./` segments leaves it empty. It uses the same
ignore rules, search root, and output limits as an explicit `*` pattern. Scoped
`find` continues to treat the empty pattern as a glob that matches no entries.
[Pi's local find implementation](https://github.com/earendil-works/pi/blob/c11a73bfba1310dc4075ad836254ea87003f409b/packages/coding-agent/src/core/tools/find.ts#L205-L248)

Single-file `grep` preserves the requested file name in its output when the
path is a symbolic link, while workspace boundary checks still use the resolved
target. For explicitly named binary files, NUL bytes are treated as line
breaks while searching, matching Pi's ripgrep invocation; directory traversal
continues to skip binary files. Context still comes from the original file, as
in Pi. Focused checks compare both linked and ordinary files, including context
lines.

Unrestricted `grep` anchors path-containing glob overrides at the selected
search directory, including when that directory is a symlink. It removes
leading `./` components, including after `!`, as current Pi does. Basename
globs, negated globs, and explicit file arguments retain ripgrep's matching
behavior. Directory results use Pi's slash-normalized relative paths and its basename fallback for paths
starting with `..`; a single-file result retains the requested basename.
The scoped native profile intentionally keeps its workspace-relative glob
interpretation. On Unix, scoped `grep` preserves literal backslashes in file
names so its results can be passed to `read`; unrestricted Pi-compatible grep
normalizes them as Pi does. Both profiles normalize Windows path separators.
Offline fixtures cover Pi's directory-rooted glob cases and exercise
`grep`-to-`read` for a Unix filename containing a backslash.

### Published native package checkpoint

Cargo registry installs discover the compiled package source from Cargo's JSON
artifact report and retain its declared skills, prompts and themes in the Pi
package cache. Clearing Cargo's source cache does not remove those resources.
Snapshots are content-addressed and bounded to 128 MiB and 20,000 files.

Installed executables use separate generations. A failed update retains the
previous index and executable, while successful updates keep build-cache reuse.
Fixtures cover a local sparse registry, version and resource discovery, resource
use after Cargo cache removal, and a failed Rust rebuild followed by continued
use of the previous executable.

### Codemode image output checkpoint

Untruncated script output preserves interleaved text and images, including in
expanded terminal tool panels. Repeated image bytes share one saved file. Large
images can remain inline within a bounded 7 MiB result budget; omitted images
carry a visible notice and retain their file references. Other native tools keep
their existing default result limit through a source-compatible tool hook.

Image-save and full-output-save failures report diagnostics while preserving a
successful script's state commit. Truncated text retains its beginning and end,
a token-count notice and a full-output file when saving succeeds. A real PNG
fixture verifies large images from MCP through a script, ordered content,
multimodal forwarding and durable private state.

Local CLI tool deadlines are optional through `--tool-timeout-secs`. Without an
explicit deadline, scripts and their nested tools can continue beyond 30 seconds,
up to an internal ceiling of about 24 days. Embedded agents retain their existing
host-controlled deadline defaults. A CLI fixture verifies a 31-second nested
shell call and successful continuation of the script.

### Transient package checkpoint

`-e` accepts native package directories, Cargo sources and Git sources for the
current invocation. Their declared extensions, skills, prompts and themes stay
available when automatic resource loading is disabled. Package declarations
remain absent from settings. Startup and reload refresh transient packages,
retaining a cached installation if the source temporarily becomes unavailable.

Git sources accept `@tag`, `@branch` and branch names containing slashes, while
retaining existing `#ref` syntax. Transport usernames remain part of the URL.
A CLI fixture verifies pinned tags, branch selection, local changes, resource
loading with automatic discovery disabled and cached offline startup.

### Cross-workspace selector checkpoint

The resume selector switches between current-workspace and all stored sessions
with Tab. Ctrl+N filters named sessions and Ctrl+P displays their storage paths.
User keybinding overrides apply to both new named actions. Managed sessions
remain outside the selector. Session renaming and confirmed deletion retain
their existing controls.

RPC stores the working directory when creating its initial journal and restores
workspace settings and trust when switching sessions. Missing working directories
leave the previous selection intact. PTY fixtures verify both terminal modes,
remote-workspace resumption, filters, path display and terminal restoration.

The Rust 1.89 CI matrix passed formatting, all-target Clippy and workspace tests
on Linux, macOS and Windows at commit `706a249`. Subsequent changes receive the
same matrix on main.

### SDK extension event bus

`pi_rs_extensions::ExtensionEventBus` provides an in-process Pi-style channel
bus for native SDK hosts and extensions. One subscription can be removed
without affecting other listeners, and the host can clear the bus. The
embedding host shares the bus and owns subscription lifetime. Rust handlers
run synchronously with JSON values, and failures are returned to the emitter.
Executable extensions use a separate process protocol.

### Native extension host calls

Native executables built with the current `serve_extension` can discover and
invoke host tools through protocol v2. Nested calls pass through the agent's
normal policies, argument validation, journal and cancellation. `ToolHost`
provides ordered batches so compatible reads can execute together. Existing
protocol-v1 executables continue to load through their original interface.

The `parallel_read` example demonstrates a Rust executable reading several files
through that host interface. A CLI fixture verifies the model-to-extension-to-host
round trip and individual journal entries. A cancellation fixture verifies that
the native process and nested shell stop before a delayed side effect. Frames
are bounded to 4 MiB. Native invocation uses the host's tool deadline, while
legacy metadata hooks retain their existing bounded execution.

### Runtime tool registration

An extension can publish a tool during `session_start` or from an idle
extension command. Like Pi's `/add-echo-tool` example, the callback and the next model
request can see the new tool without reloading the extension. The Rust SDK
reports the tool's owner, source and active status through its normal inventory
APIs. The command and startup paths work through the terminal, RPC and the
embedded Rust session.

The host applies its normal name and input-schema checks and tool selection.
An extension can replace its own tool by name. Native pi-rs rejects a name
owned by a different extension. Native tool loadouts and the terminal's
tool listing use the Rust tool description. Executable extensions negotiate
runtime registration through the versioned native protocol and resolve each
invocation by name, since a later request can run in a different process.
A full reload can register tools again during its startup callback. The tool
definitions live in the registry instead of the session journal.
[Pi dynamic tools example](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/examples/extensions/dynamic-tools.ts)

### Markdown presentation checkpoint

Terminal Markdown keeps the code block height stable while a closing fence
streams in. A short final run of matching backticks or tildes is hidden in
the last unclosed block, including in quotes and lists. The same characters
remain visible as code when a complete closing fence follows. The renderer
applies this after Markdown transformers and before Mermaid parses or caches
the diagram. Hooks, journals, and model context retain the original text.
[Pi closing fence rendering](https://github.com/earendil-works/pi/blob/b6489a01dea6a2558f2f9af1f2b18953902a3818/packages/tui/src/components/markdown.ts#L180-L203)

Terminal Markdown expands tabs to three spaces before parsing, matching Pi.
This applies to block marker indentation, reference definitions, and inline and
fenced code.

Terminal Markdown hides HTML comments in prose, quotes, and lists, matching Pi
v1.6.0. Comment-only blocks do not leave extra blank rows. Visible text after a
block comment keeps its row and any preceding blank line inside a list. Other
literal HTML and comment markers inside code remain visible. Indented comments
that continue a paragraph retain its indentation and inline formatting.

Level-one headings use underlining, lower-level headings retain their markers,
and code blocks show language-labelled fences with indented syntax highlighting.
Code blocks are separated from following blocks; syntax tokens use the active
theme's syntax roles, and unknown languages use its plain code-block color.
Paragraphs are separated from following code blocks as well. TypeScript and
TSX fences use Syntect's JavaScript grammar as a fallback, so shared syntax is
highlighted but TypeScript-specific tokens can differ from Pi's highlighter.
Fenced code displays the full info string on the opening row, including options
such as `rust title="demo"`. As in Pi, syntax highlighting uses a recognized
language name and falls back to the plain code-block color when the full info
string is unrecognized. Long fence labels wrap at word boundaries, including
labels containing search-only U+0085, which remains searchable and is omitted
from terminal output. Whitespace removed by wrapping remains in the search
corpus when it separates U+0085 from adjacent words. ANSI sequences in fence
labels do not contribute display columns or search text. Pi-rs translates
SGR styles and colors and supported OSC 8 links to styled spans, including
across wraps. OSC 8 links retain their BEL or ST terminator and up to 256
UTF-8 bytes of parameters. Longer parameter strings are omitted while the
destination remains clickable, bounding the data repeated on each wrapped row.
Upstream repeats the full parameters on every row. Literal SGR RGB colors remain truecolor in indexed mode, while theme RGB
colors use the terminal's configured color mode. A grapheme split by an ANSI
sequence takes its first code point's style. Screen clearing, window titles,
APC, and incomplete escapes in streamed labels are suppressed. Pi-rs keeps its existing
Mermaid detection on the parser-decoded first word, including
character references such as `mermaid&#32;title=demo`. Pi currently checks
the undecoded info string.
[Pi fence renderer](https://github.com/earendil-works/pi/blob/915ef5596ecd4e3c39f6837c9760a08c6d2fccf1/packages/tui/src/components/markdown.ts#L647-L667)
[Pi Mermaid detection](https://github.com/earendil-works/pi/blob/915ef5596ecd4e3c39f6837c9760a08c6d2fccf1/packages/coding-agent/src/modes/interactive/components/mermaid.ts#L16-L18)
[Pi syntax highlighting](https://github.com/earendil-works/pi/blob/17641b3082a01a55ce03cc9b3096b8aa70a0928a/packages/coding-agent/src/modes/interactive/theme/theme.ts#L936-L954)

Empty fenced blocks retain one content row.
`markdown.codeBlockIndent` sets the terminal prefix on transcript message code rows,
including code nested in a quote or list. The default is two spaces and an
empty string removes the prefix. Fences retain their own layout and theme role.
Native wrapping repeats the prefix on continuation rows and clips it on narrow
terminals to leave space for code.
Tilde-fenced code keeps its source indentation after container markers are
removed, matching Pi. Backtick fences strip their opening indentation.
Wrapped list content keeps its indentation. Quotes render borders and quote
styling on every continuation line, including nested quotes and narrow terminals.
User messages also render Markdown, retaining their original ordered and
unordered list markers and escaped punctuation. Task-list markers and wrapped
continuations use Pi's bracketed form and indentation.
Recursive quote rendering stops at 32 levels and preserves deeper content as text.
Horizontal rules use the reference 80-column maximum.
Top-level horizontal rules separate following blocks with one blank line and
do not add a trailing blank line at the end of the rendered message.
A paragraph is separated from a following paragraph, heading, or quote by one
blank line, including inside block quotes. Tight list items keep these blocks
compact. Paragraphs preserve source indentation on their first line and after
soft and hard line breaks.
Source-level blank blocks are retained after visible blocks and between link
reference definitions. List items retain block separators and continuation
indentation for code and quotes. A pinned Pi fixture checks these layouts,
including duplicate definitions and narrow quotes. Inventory and rendering
have native work limits; inputs that exceed them use the existing bounded
renderer and can differ in spacing from Pi.
Nested list spacing follows source block boundaries. The indentation of a
heading, quote, or thematic break within an item does not add a blank row.
Source soft breaks produce separate rows in paragraphs, quotes, and list items,
with list continuation prefixes, matching Pi. Prose wraps at words and CJK
graphemes and preserves inline styles across the wrap. Thematic breaks within an item
use its continuation indentation and available width. List continuation rows
retain extra source spaces after stripping the applicable marker indents.
Numbered child lists can interrupt item text at any valid starting number.
The renderer keeps original user-message markers and counts assistant lists
from the first marker. The parser repair preserves byte offsets and falls
back to its standard list parsing when it exhausts the scan budget.
Tab-indented continuations and ambiguous list marker and rule syntax can
still differ.
If nested-math scanning exceeds its resource limit, reference links may remain
unresolved rather than use a definition from unverified math content.
Top-level tables are separated from a preceding rendered block by a blank line.
Inline and display LaTeX use a native port of the pinned Pi terminal renderer,
including fractions, operators, scripts and matrix environments. Math can occur
in list items and quotes; unsupported or incomplete expressions retain their
source. Oversized or deeply nested expressions and exhausted rendering budgets
fall back to source text. These limits are intentional native safeguards and
may preserve an expression that Pi would render. A pinned reference fixture
checks 3,474 expression renderings; Markdown tests cover delimiters, code,
links, list indentation, streaming and narrow display widths.

Unit tests cover these layouts and Unicode widths. A PTY fixture verifies both
terminal modes, heading decoration, code fences, nested quotes and clean exit.

### Edit diff presentation checkpoint

Edit tool panels retain unified hunk information, show original and updated line
numbers, and highlight changed words for one-line replacements. Added, removed
and context lines use their dedicated theme colors. Tabs expand to three spaces,
and word comparison follows Pi's `diffWords` token grouping and whitespace
deduplication. After tab expansion, the common leading whitespace is kept
on both rows before the word comparison. This keeps the indentation visible
and free of inverse styling when a word is inserted at the start of a line,
matching [Pi at `9fc4b72cf`](https://github.com/earendil-works/pi/blob/9fc4b72cf86c6892f46a59965e93e4f67f563bfd/packages/coding-agent/src/modes/interactive/components/diff.ts#L25-L40).
Numbered diff gutters use JavaScript's whitespace and line-terminator rules,
including its treatment of BOM and U+0085.
Completed edits show the full bounded numbered diff in the call panel,
separated from the title by a blank row. Tool expansion leaves this diff
layout intact, as in Pi v1.5.0.
Comparison has a shared 100 ms budget per render; oversized or unfinished
comparisons retain line-level highlighting. The Rust word-diff implementation
derives from jsdiff 8.0.4; its BSD license is in
`crates/coding-agent/src/ui/diff/JSDIFF-LICENSE.txt`.

A PTY fixture runs an actual file edit and verifies numbered output and inverse
word highlighting in fullscreen and regular mode.

The local built-in `edit` also shows a pre-execution preview in the interactive
terminal using Pi's numbered diff and tool panel theme roles. Upstream computes
its preview asynchronously when call arguments are complete. pi-rs computes the
preview for a standalone edit after argument normalization and authorization,
after preceding sequential tools have run. The live heading uses the authorized
path, including any extension rewrite, and keeps it when the tool finishes.
Custom call and result renderers receive the same normalized, authorized
arguments used for execution. The result renderer receives the committed
result, including any result hook changes. When the authorized preview arrives,
the frontend drops earlier call rendering and uses the standard heading with
the authorized path while waiting for the custom renderer. A worker with an
edit renderer retains at most 64 recent calls and 8 MiB of encoded authorized
arguments. If the arguments exceed the budget or leave the cache, the standard
heading and result use the authorized path and committed output. A shell
override applies independently of the argument cache. A declaration with
`shell: "self"` alone uses the standard rows without panel background or
padding during the authorized preview, after completion, and on redraw.
Reopened history uses the recorded invocation.
The preview reads the authorized target without write access and uses the same
replacement and numbered diff logic as execution.
[Pi edit renderer](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/core/tools/renderers/edit.ts#L173-L233)
Arrays, single objects,
JSON-encoded edits and legacy oldText/newText arguments use the same normalization
as execution. A readable, read-only file can therefore show a diff before execution
reports the permissions error. Fully formed calls with match errors show the
diagnostic in the call panel. When local lookup selects an alternate spelling,
the preview and execution report that spelling in their diagnostics.

The bounded diff appears with either `expandTools` setting in regular and
fullscreen terminal modes, including new edits in an OSC 7577-restored session.
A standalone edit waits for the frontend to flush preview rows to the visible
transcript or to regular terminal scrollback. Regular mode flushes a fresh
preview even if its rows match rows already in scrollback. During normal
fullscreen transcript display, the frame shifts to an awaiting preview if
later planned calls would otherwise push it out of view. The frame reserves
transcript rows for the authorized heading together with the diff, diagnostic,
or omission notice. When a custom call renderer supplies the heading, the
live frame skips leading spacers if needed to show the heading and makes
room for both change markers
when three or more rows fit. A live fullscreen frame uses the standard heading
when the custom call renders only blank rows. Settled calls use the full custom
rendering. In a short frame the standard heading can show just the end of the
authorized path, and the diagnostic or notice can be clipped to the rows below
it. The frontend acknowledges the frame when at least one nonblank heading or
preview row remains visible. If the terminal dimensions change between layout
and the post-flush check, the frontend schedules another frame and defers
acknowledgement. With the transcript in focus, a one- or two-row fullscreen
frame reserves its rows for input and leaves the edit waiting for a larger
frame, timeout, or cancellation.
If the diff exceeds the space beneath its heading, the live frame shows a
numbered excerpt including both additions and deletions when present. If
the wrapped rows would hide the first changed text of a replacement, the excerpt
preserves the line numbers and shows the change within the available columns.
This applies when a long word moves to a continuation row, including on the
first removed and added rows of a multiline replacement. When a diff contains
only additions or only deletions, the excerpt shows the start of the changed
text beside its line number.
The preview and execution result share the 50 KiB numbered diff limit and retain
both kinds of changes when present. When one side uses less of the byte budget,
the other side can use the remainder. If two clipped change rows share a long
prefix that would hide their first difference, the excerpt starts near that
difference. The user's scroll position is preserved. A picker,
dialog, or active fullscreen transcript search lets a covered edit proceed
after the frontend draws the current view. Fresh scrollback rows can still show
the preview in regular mode. If the frontend does not respond within two seconds,
the worker reports the preview as omitted and proceeds. Cancellation during the
wait prevents dispatch.
Nested edits use their execution result for the diff, so preview computation and
drawing do not consume the parent script's deadline. Upstream Pi shows nested
calls in their parent's row. The standard rows use a numbered diff supplied by a
successful result. If a hook removes the diff, the rows retain a preview only
when its full numbered diff matches execution before hooks for the same
operation. A verified numbered diff can stand in for the unchanged built-in
patch when the patch has no end-of-file newline markers. This also applies to
a byte-limited patch when the numbered excerpt includes all the changed rows
that survived in the patch. When reopening history, the standard renderer
uses the completed edit's standard status to identify its executed path when
available. It checks the first line of the result text or the first text block
in a structured result, and falls back to the recorded path. It compares the
patch headers, line positions, and row text with the saved numbered diff. It
shows matching rows once, including when the patch ends at the output limit.
It retains patches with extra or changed rows, different file headers, or end-of-file
newline markers. During live execution it also retains any patch rewritten by a
result hook. Result text stays visible alongside the numbered diff, including
structured result content and text added by result hooks. The numbered panel
replaces a standalone standard completion status when its heading already
names the executed path. Use Ctrl+O to expand result text and retained patch
lines hidden by the ordinary tool output limit.
[Pi tool event handling](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L3866-L3909)
An identical preview and execution error appears once with either a call-only
or a result-only renderer. As in [Pi's edit renderer](https://github.com/earendil-works/pi/blob/fd7752ffdf7d5bae8bbac2c57b529484b25c8d4b/packages/coding-agent/src/core/tools/renderers/edit.ts#L97-L105),
the comparison joins all text blocks with newlines. The standard rows show
an exact match once, keep the full result when it adds detail and preserve
the image attachments. Directory
edits and invalid UTF-8 use the same diagnostic before and after dispatch,
so the standard rows show it once.
A rendered final result replaces the preview diagnostic. The standard rows keep the diagnostic
with a shell-only override. Inactive or replaced tools, tools excluded from the current turn
(including read-only plan mode), RPC, JSON and print modes, and resumed history
do not compute live previews. Preview computation runs in a separate child process with a five-second
deadline, independent of the pre-tool hook timeout. On timeout the worker can
report the omission while the preview supervisor terminates and reaps the child.
One preview process runs at a time per terminal worker. The child watches its
input pipe so it exits when the worker dies. The slot is held until the child
is reaped after timeout, cancellation, or a dropped request.
Linux limits the child's address space to 2 GiB. Windows uses a job with a
256 MiB process commit limit. On macOS the child samples peak resident memory
every 10 ms and exits above 256 MiB. That sampled threshold can be exceeded
between checks, and separate workers can still run previews concurrently.
The terminal reports when a preview is omitted because the process is busy,
exceeds the deadline, or cannot start or complete, including after completion
and when a custom tool renderer is active. Unlike upstream, a slow
preview may therefore be omitted. There is no additional file-size limit.
Validation errors rejected before authorization appear as execution diagnostics.

PTY checks cover all eight previews of a batch in short regular and fullscreen
terminals, a preview reaching scrollback under the settings picker, and a single
diagnostic for a directory edit in regular mode. They also cover fast
sequential edits in regular and restored fullscreen sessions and edits
redirected by an authorization hook with both standard and custom headings.
These fixtures suppress the final diff to exercise the preview. A shell-only
override fixture also checks that the matching diff remains visible on
success in both terminal modes. The result-only renderer fixture observes the
live error before releasing the result hook, then checks for a single settled
diagnostic in both modes. Seven-row fullscreen fixtures keep a two-line draft and the
filename visible during a failed match or a diagnostic that wraps at 28
columns. They verify that the edit proceeds after the diagnostic frame.
Another seven-row fixture checks that the redirected path and both sides of
a replacement appear alongside the two-line draft.
The fullscreen picker test serves a local model list
while the fixture holds the tool calls, then verifies that both a standalone
edit and a short-deadline Codemode edit finish with the picker open.
A worker protocol check holds the frame acknowledgement to verify that the
file has not changed and that cancellation prevents mutation. A PTY fixture
holds the same acknowledgement to check long additions and long deletions
before mutation, after execution, and after expanding output in both terminal
modes. A short fullscreen fixture checks that both changed endings of a line
with a long shared prefix appear before mutation.

### Terminal input and redraw checkpoint

Prompt drafts and single-line editor inputs keep the newest 1,000 undo
snapshots. After the limit, each new snapshot evicts the oldest. Undo restores
the saved text and cursor in reverse order, including collapsed paste state
where applicable. [Pinned Pi undo stack](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/tui/src/undo-stack.ts#L1-L27).

Submitted-prompt history retains the 100 most recent distinct prompts. Repeating a prompt
moves it to the most recent position. Reopening a session or navigating the
session tree re-adds the visible branch's prompts in order. Earlier entries
remain available until the history reaches its limit, matching
[Pi’s editor history behavior](https://github.com/earendil-works/pi/commit/06a20368a74233e21725511a3268742e3dea65c3).

Unix terminal input uses the level-triggered reader to retain input when resize
notifications arrive alongside key events. A committed PTY regression exercises
16 resize/input sequences and verifies terminal restoration. Terminal mode
checks ignore the kernel's transient `PENDIN` typeahead flag while comparing
all persistent settings.

Display updates coalesce over 16 ms. In a local 100-character input fixture,
fullscreen redraws decreased from 100 frames to two. Kitty and iTerm2 image
fixtures passed all four mode/protocol combinations on three successive runs.
Markdown, edit output, regular-history redraw and session selectors also passed
their PTY regressions.

### Clipboard attachment checkpoint

Ctrl+V pastes clipboard images or text into the terminal draft. Windows uses
Alt+V for this action. Clipboard reads run off the UI thread and report progress.
Images use the same bounded PNG preparation as local file reads, retain alpha,
and can be sent alone or with text as a prompt, steering input or follow-up.
Prompt-template and skill expansion retain draft images. Ctrl+C clears an idle
draft, including its attachments. With the text field empty, Backspace removes
the last attached image. Repeat events reported by the terminal only edit
text. User keybindings can override these actions.

Tests cover pixel validation, alpha preservation, draft delivery and image-only
input validation. Native drafts hold the prepared image in memory. Pi v1.5.0
writes the pasted image to a temporary file and inserts its path in the editor.

On macOS, Ctrl+V read a populated system pasteboard and sent an image-only
prompt to a loopback model in regular and fullscreen mode. The model received
the original 320×480 PNG dimensions, both modes exited cleanly, and the pasteboard
contents were restored after each run. PTY captures verified the cropped Kitty
placements and the cropped PNG dimensions from the iTerm2 protocol in both
modes.

Fullscreen redraws retain Kitty image data while clearing the text viewport.
If regular mode purges scrollback to rebuild the transcript, it uploads the
images again. Kitty can discard stored image data when the screen is erased,
even after pi-rs removes the placements. Placements use the visible source
rectangle and distinct IDs for the active view and committed transcript.

A Kitty 0.41.1 window in an isolated Linux X11 session displayed the macOS
pi-rs process through a terminal relay. Ctrl+V read the system pasteboard and
the loopback model received the 320×480 PNG in both modes. At 72×20 cells,
pixel checks verified the visible lower portion of the image after fullscreen
redraws settled and after regular mode purged and rebuilt the transcript.
The iTerm2 visual check remains open.

### Edit matching checkpoint

File edits preserve UTF-8 BOMs and untouched line endings in files that mix
LF, CRLF and lone CR. To choose the style for inserted breaks, Pi uses the
first LF or CRLF at or after the replacement's start, falling back to the
preceding LF or CRLF. When the file has no LF, it uses CR if one is present
and LF otherwise. If a splice would merge a lone CR and LF into one break,
the edit keeps both breaks so the written file matches the diff.
Matching first uses exact text, then Pi-compatible Unicode normalization,
quote/dash handling and trailing-space normalization. If fuzzy matching is
needed, only touched line blocks are rewritten from the normalized view.
Overlapping touched line blocks form one replacement, so inserted breaks
within that block use the style selected at its start. Other line content
retains its original characters and whitespace. Fuzzy trailing-space
matching follows ECMAScript `trimEnd`: U+FEFF is trimmed, while U+0085 is retained. A missing
U+0085 in an edit target therefore cannot cause a fuzzy match and file rewrite.
Local and injected edit regressions verify that this mismatch leaves the file
or backend untouched.

Batch input accepts arrays, a single edit object or a JSON-encoded array/object.
Legacy replacements can accompany a batch. All replacements match the same
original snapshot. Ambiguous normalized matches, overlapping replacements and
no-op edits fail before publication. CLI fixtures verify these input forms,
line endings, unchanged lines and failure atomicity through real tool calls.

### Resource glob checkpoint

Pi-rs extends Pi's explicit CLI resource paths with glob and brace patterns
for skills, prompts, themes and executable extensions. Matching directories
contribute their supported resources.
Configured positive patterns expand from their settings directory and coexist
with exact paths and exclusion overrides. Configured theme paths resolve dot
components before following symlinks. Overrides match the resulting alias path,
and theme precedence uses the real path. CLI selections still load when their
automatic discovery is disabled.

A CLI fixture combines a relative workspace, `--project`, explicit skill and
native-extension globs, prompt brace expansion and settings-based patterns.
Legacy named project skills remain distinct from explicit skill paths. Empty
required patterns report an error before starting a model request. Missing
literal CLI prompt templates, including local file URLs, report the resolved
path as a warning and leave other templates available.

### Argument preparation checkpoint

Rust tools can implement `prepare_arguments` before schema validation and
policy authorization. Normal and nested invocations use the same path. Raw
arguments remain in the journal. Preparation has cancellation, deadline and
size bounds, and pending-job authorization uses the prepared value too.
Native executable descriptors negotiate this hook while older binaries retain
their existing behavior. The edit tool uses it to advertise its canonical batch
schema while accepting supported legacy forms.

Tests cover normalized inputs reaching policy hooks, raw-history preservation,
a preparation timeout without dispatch, old executable descriptors, native
host calls, cancellation and codemode regression.

### Native extension UI checkpoint

Rust tools can use `ToolHost::has_ui` and the asynchronous `ToolHost::ui`
interface. Embedded applications supply an `ExtensionUi` through the registry
or `SessionBuilder::ui`. Native executable extensions use the same correlated
host protocol for select, confirm, input and multiline editor dialogs, notices,
status entries, above/below-editor widgets, window titles and editor text.
Widgets appear in registration order within each position; replacing or moving
a widget places it last at its destination, as in Pi.
String-array widgets show at most ten input lines and a truncation notice, as in
Pi. Native widgets retain the existing 64-widget and 128-line request limits,
and their text styling can still differ. Native `SetWidgetRenderer` mounts a
keyed styled-row renderer with the current terminal width and effective
theme. Resize, theme change and explicit owner invalidation refresh its
rows. Same-layout refreshes retain the previous rows while rendering, and
invalidation during a render schedules a follow-up. Dynamic and static
widgets share ordering and replacement semantics.
Replacement or deletion cancels the old render and releases its mount.
A replacement factory runs after cleanup. A failed factory leaves the key
empty. Static overflow reports a terminal diagnostic and lets the native
callback continue.
The terminal discards stale results and bounds dynamic renders to 16 rows
and 500 ms. Native rendering runs asynchronously through the presentation
host. Upstream calls a TypeScript component factory with live TUI and theme
objects, calls `render(width)`, and optionally calls `dispose()` on removal.
The native executable protocol uses one process per render.
[Pi widget implementation](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L2645-L2698)

In fullscreen, both placements stay
beside the editor while the transcript scrolls. Transcript search, selection,
scrollbar geometry, and image clipping use only transcript rows. The dock clips
widgets to make room for the editor and transcript. While search or a picker
has focus, the layout reserves room for its controls before fitting the widgets.
[Pinned Pi fullscreen layout](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/modes/interactive/chat-viewport.ts#L21-L44)
`interactive_review` is a runnable Rust example.

The TUI renders dialogs in fullscreen and regular modes. Escape cancels a
dialog, and abort or timeout removes outstanding requests. RPC forwards
`extension_ui_request` events with Pi field names and accepts
`extension_ui_response` with `value`, `confirmed` or `cancelled`. These transient
interactions are independent of durable tool outcomes.

The native terminal accepts a declarative `setEditorComponent` descriptor
with an optional single-line `placeholder` and up to 32 `keybindings`.
Bindings map a key to one of the native movement, deletion, or undo actions
in `UiEditorAction`. They apply when the main editor owns input. Unmapped keys
and application and completion bindings continue through the host. Reset by
omitting `component` or sending `null`. A response-capable interactive callback
can use `getEditorComponent` to read the descriptor or receive null for the
default. Headless RPC treats both requests as local no-ops.

Native extensions can register dynamic autocomplete callbacks or a bounded
catalog in both terminal modes. Callback registrations acknowledge acceptance
and can be released by key. Typing a trigger token or requesting Tab completion
runs asynchronous `GetSuggestions`; selection runs `ApplyCompletion` against
the original draft. Older responses are discarded on edits and release.
The last registered callback wraps earlier callbacks and the native fallback.
`Next` continues with the same input. `Delegate` can forward rewritten
lines and cursor, force, item, or prefix, and `AfterDelegate` can repeat the
lower call or replace its result. The terminal calculates built-in and catalog
fallback for the forwarded snapshot and keeps a delegated null distinct from
falling through on the original snapshot. For a non-forced delegated lookup,
the combined provider can return slash-command candidates on the cursor's
current line. The editor opens its native slash menu on the first line.
Application of a callback's suggestions uses Pi's combined provider semantics
on the supplied draft and cursor, including virtual prefixes. Built-in slash
candidates passed to a callback carry bare command names, which the combined
application prefixes with a slash. Quoted built-in directory
candidates carry slash-terminated labels, so forwarded application leaves the
cursor inside the closing quote for continued completion. Unmodified native
built-in and catalog results retain their native display and insertion behavior. Native UTF-8 drafts retain their
text if the upstream operation would split a UTF-16 surrogate pair. The
dynamic default remaps intact paste payloads into forwarded drafts, computes
against their visible markers, and projects the edit back into expanded text.
Bounds at the markers protect the pasted payload even when a virtual prefix
reaches into a marker. An ambiguous placement yields no delegated default
edit. A virtual prefix must start with
`/` for Enter to submit a command. Static and default `#` triggers enter the same callback chain. Confirmed application serializes later input
behind the selected edit. Static catalog registration acknowledges rejection
with false and retains null for success. The executable protocol carries
serializable continuation state across fresh request processes. Native
callbacks use UTF-8 byte offsets and can express a full editor replacement
as one edit. The terminal keeps its native built-in insertion conventions.

Replacement and restoration use the existing draft buffer and callbacks.
Expanded paste text, cursor, undo history, autocomplete, and open dialog
ownership survive the change in both terminal modes. Reload and session rebind
clear the descriptor. Pi's upstream API accepts a runnable `EditorFactory`
with its own rendering, input handling, and host objects. The native API
supports only the descriptor above.
[Pinned Pi editor replacement](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L3074-L3153)
[Pinned Pi editor factory](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/extensions/types.ts#L150)

Workspace tests and real executable fixtures cover correlated responses,
multiline editing, cancellation and request timeouts. PTY fixtures cover both
terminal modes and restoration. Existing image, Markdown, diff, session,
resource and native host-call fixtures continue to pass. Custom terminal
components and the remaining extension events are still tracked above.

### Settings validation and editing checkpoint

`/settings` offers the existing display toggles and a native multiline JSON
editor for implemented model defaults, resource lists, native packages, tool
selection, trust defaults, terminal mode and codemode settings. Ctrl+S validates
and saves, Escape discards the edit. Invalid values keep the editor open and
show the failing settings path. The selected setting includes an explanatory
hint below the searchable list. Values stay in the same column as the list
is filtered. On narrow terminals, short rows can use less padding to keep
their values visible. The selected row uses Pi's arrow and accent color, and other
values use the muted theme color. Unrecognized extension-owned keys survive
updates. Runtime/resource changes take effect on reload or the next startup,
and theme changes apply immediately.

The local settings editor remains open when an outstanding model response
finishes. Settings, theme and hotkey commands are handled before streaming
input is queued. Tests cover schema diagnostics and dialog error layout.
The terminal lists shared settings in Pi's order and uses Pi's labels and
boolean values for those rows. Native controls and JSON editors remain
available after the shared settings. The Transport row cycles through SSE,
WebSocket, cached WebSocket, and automatic selection in Pi's order. It updates
the next request in a running Codex session, including sessions that
resolve their credentials at request time, and retains the normal settings precedence. Native providers without multiple transports retain their existing
connection behavior. HTTP idle timeout edits apply to subsequent provider
requests in the running session, including Codemode classifier and image calls,
without interrupting an active turn. `collapseChangelog` controls how native
release notes appear when starting with no session messages after an update.
The first launch records a baseline without displaying notes, and `/changelog`
always shows the full bundled notes. The parser accepts a version heading on
the first line, including files with a UTF-8 BOM. The native version marker lives in
`pi-rs-changelog.json` in the agent directory, separate from upstream Pi's
version marker.

The terminal also shows **Extension Updates** when it starts with no session
messages and successfully loads an updated native package. Each package records
a silent baseline on first launch. Later notices show version headings above
the last seen version and up to the installed package version. The numeric
major, minor and patch determine ordering, so a prerelease suffix or a Git
revision alone does not repeat a notice. Packages are tracked by source and
scope, with project baselines kept per workspace. The same native marker file
stores the package baselines. `collapseChangelog` shows one line per changed
package, and `/changelog` displays the bundled pi-rs notes.

Native packages can put `CHANGELOG.md` at the package root or set a relative
`changelogPath` in the package's `pi` metadata, including
`[package.metadata.pi]` in Cargo.toml. An empty path opts out. A usable
changelog must be a UTF-8 regular file of at most 1 MiB whose resolved path is
inside the package root. The installed version comes from the native package
index, which uses Cargo metadata for Cargo builds and the manifest version for
other packages. A package needs at least one enabled executable in the
terminal worker's registry. Standalone executables and packages that only
supply skills, prompts or themes do not produce these notices.
Upstream Pi removed installation telemetry, the `enableInstallTelemetry`
setting, and its `PI_TELEMETRY` override in [484da3a86][pi-remove-telemetry].
Native pi-rs preserves the legacy key when editing shared settings and keeps
its changelog state local. The key and environment variable have no effect in
pi-rs. Upstream Pi now applies its client attribution to supported provider
requests independently of telemetry. Native pi-rs uses provider-specific
and host-configured headers independently of the legacy field. It does not
inject upstream Pi attribution by default.

[pi-remove-telemetry]: https://github.com/earendil-works/pi/commit/484da3a8696b4726ddfe9677d3ba98bbd64b076c
The Warnings submenu includes the default-on
Anthropic extra-usage warning. The terminal shows it once when the active model
uses Anthropic subscription OAuth or a configured subscription token on the
official endpoint. The warning check uses configured credentials without
executing credential commands or refreshing tokens.
Unlike upstream's permissive settings loading, pi-rs validates implemented
settings. When several values in a file are invalid, the diagnostic lists the
settings file and affected JSON paths, including nested package fields and
invalid HTTP idle timeout strings. Integer-equivalent JSON number forms
such as `2.0` apply the same editor padding and select the same preset as
`2`. It omits the rejected values and preserves
the file. If the editor cannot fit the diagnostic, Page Up and Page Down show
the other pages without discarding the edit.

Like Pi, user and trusted-project `settings.json` files may start with a UTF-8
BOM when loaded or updated. Malformed or unreadable user and trusted-project
settings are reported and the other scope remains available. Syntax warnings
show the path once and use the same Pi-compatible JSON syntax diagnostics as
RPC, including UTF-16 positions where available. Settings updates
do not overwrite malformed files. Invalid implemented setting values remain
errors; updates preserve unknown keys. On reload, a failed scope retains its
previous in-memory values while valid changes in the other scope take effect.
When a worker restarts, it reads valid external settings changes as before;
the frontend keeps its own snapshot until it reloads or changes sessions.

`defaultTools` follows Pi's layered selection: project modifiers extend the
user selection, while project plain-name lists replace it. Mixed plain names
and ordered modifiers in settings resolve before CLI tool selection.

The interactive `/debug` command and global Ctrl+Shift+D shortcut write
`pi-debug.log` in the agent directory,
including styled transcript and widget lines, terminal dimensions, and the
current Pi-format session messages. It is available while a response is
streaming, and the slash-command completion includes it.

A real PTY fixture covered both modes while a model response was outstanding,
then exercised invalid input, correction, cancellation and preservation of an
extension-owned setting. The existing native-dialog and resource fixtures also
passed after the settings changes.

### User shell execution checkpoint

The terminal accepts `!command` and `!!command`. Both stream output and retain
a typed shell record. The double-prefix form excludes that record from future
model context. Shell commands run directly without a model request. Nonzero
exits retain output and the exit code. Escape cancels the command and reaps its
process group or Windows job. Timeouts retain a cancelled result.

RPC supports `bash`, streamed `bash_execution_update` events correlated with
the caller's ID, `abort_bash`, and `isBashRunning` in `get_state`. One user
shell can run concurrently with the agent. RPC returns the shell result when
the command finishes. During an active run, completed shell results enter the
journal at settlement, after the assistant and tool records. `abort` and
`abort_bash` target the model run and user shell independently. In the
terminal, Escape interrupts the model first when both are active. Native and
imported Pi shell records keep context-exclusion flags.

The working status shows a configured interrupt key when it can reach the
draft. Fullscreen selection copy takes precedence when its binding applies
and there is text to copy. Search, pickers, and dialogs can also take focus
before the draft.

RPC and both terminal modes passed fixtures covering streamed UTF-8 output,
nonzero exits, included/excluded model context, cancellation, process cleanup
and durable restoration. A held model response verified concurrent execution,
independent cancellation and the deferred journal append. Core tests cover
exclusion after reopening the journal, and shell tests cover partial UTF-8
chunks and timeouts.

### Clipped Kitty image checkpoint

Fullscreen Kitty rendering now places the visible portion of an image when its
upper or lower rows lie outside the viewport. Source-row rounding follows the
pinned Pi renderer. Image data remains cached across scroll and resize, and
placements are cleared independently of cached uploads. iTerm2 retains its
whole-image rendering behavior.

Fullscreen transcript search temporarily hides Kitty and iTerm2 placements that
overlap the search box in both rows and columns, matching Pi v1.6.0. Images
beside the box stay visible. Closing the box redraws the hidden placements,
reusing cached Kitty uploads.

Unit tests and a PTY fixture cover upper/lower clipping, scrolling, cached resize
and terminal restoration. The existing Kitty/iTerm2 fixture passed both modes.
Regular-mode active-region images and iTerm2 partial-image behavior remain open.

### Package autoload checkpoint

A native package declaration with `autoload: false` writes only paths matched
by its ordered patterns. A project delta is evaluated before each matching user
declaration, and its explicit enabled or disabled paths take precedence.
Unmatched paths can be supplied by the user declarations. The delta resolves
against the first usable cached user source, falling back to the first declared
source when none is cached. This native fallback can apply a project delta to a
later revision after an earlier revision fails to install.
An ordinary project declaration replaces the matching user selections. Native Git and
Cargo caches remain per source revision; for layered declarations, matching
relative resource paths share first-writer precedence across those caches.
Resources present only in another cached revision can therefore remain visible.

Unit and CLI fixtures cover standalone explicit selection, exclusions, ordered
re-inclusion, inherited user filters and an ordinary empty-array replacement.
The existing Git revision, transient reload and offline-cache fixture passes.

### Per-model thinking defaults checkpoint

Model-specific `modelThinkingLevels` settings apply at startup and during TUI
and RPC model changes. Explicit command-line thinking and scoped-model suffixes
retain their precedence. Restoring a session for a different explicitly chosen
model uses the chosen model's default. Matching saved session selections remain
intact. The native `max` level remains valid in settings.

CLI/RPC fixtures cover default selection, explicit overrides, model scopes,
session restoration and model switching. Settings-editor regressions pass.

### Terminal suspension checkpoint

On Unix, Ctrl+Z restores normal terminal settings before suspending the
foreground process group. Continuing the job restores the TUI, draft and image
rendering. The previous SIGINT disposition is restored after continuation.
An external SIGTSTP uses the same restore and resume path while the TUI owns
the terminal, matching Pi v1.6.0. The previous SIGTSTP disposition is restored
when another program takes over the terminal.
Suspension can interrupt the terminal's wait during `/reload`. Package
preparation resumes with the foreground job.
Windows and WSL use Pi's Ctrl+Q follow-up, Alt+P reverse-model and Alt+V paste
bindings. On Linux, WSL detection uses nonempty WSL environment markers and
falls back to the kernel signature in `/proc/version` for service-launched
terminals. WSL also keeps Ctrl+V for image paste and supports Unix suspension.
Windows uses Ctrl+Z for undo; WSL uses Alt+Z so Ctrl+Z remains suspend.
Both use Ctrl+F for fullscreen transcript search and their prompt-jump
defaults omit the redundant Ctrl+Shift variants, matching Pi.
Transcript search normalizes ECMAScript whitespace in queries and rendered
graphemes, including U+FEFF. U+0085 is retained in search-only input and
rendered-text metadata, so it remains distinct from both whitespace and an
absent character. Its zero-width matches can be navigated, although they have
no visible cell to highlight. Terminal output still removes U+0085 and other
unsafe control characters.

A committed isolated-process-group PTY test covers resize input and suspension.
A separate fixture covers both screen modes, SIGINT while suspended, resumed
draft contents and terminal restoration on exit.

### Clipboard file-list checkpoint

File lists on the clipboard take precedence over image/text representations.
Pasting inserts one path per line into an ordinary draft and shell-quoted paths
into a `!`/`!!` command, with whitespace around adjacent text. Paths with control
characters and oversized lists are rejected before insertion. Windows uses
PowerShell quoting, and Unix uses POSIX shell quoting.

Tests cover file-list insertion, surrounding text, shell quoting, validation and
existing image/text draft behavior. In both regular and fullscreen modes, a
macOS pasteboard containing two file URLs, PNG data and plain text inserted the
two paths in order, with spaces around adjacent draft text. Pi v1.5.0 chose the
same paths from the same fixture. Each run restored the original pasteboard.

### WSL clipboard fallback

WSL uses the shared keybinding detector, including the kernel signature when
interop environment variables are absent. Explicit clipboard paste checks for
native file lists and images first, then tries the Windows clipboard for
screenshots. Windows PNGs go through the same resize setting and model image
profile as native clipboard images. Native text takes precedence over a
Windows text read when no image is available. Bracketed terminal paste keeps
its existing path.

On WSL, copy tries native Wayland and X11 commands only when their respective
display variables are set. If native copy is unavailable, it can use OSC 52
in Windows Terminal, then PowerShell over interop. PowerShell reads text from
a private UTF-8 temporary file so Unicode survives the Windows console code
page. Headless WSL and remote WSL terminals can also receive copy
via OSC 52. Terminal copy requires a TTY and caps the encoded payload at
100,000 bytes.

The WSL bridge limits translated paths to 4 KiB, text to 1 MiB, PNG data to
50 MiB, and decoded image allocation to 128 MiB. Path translation times out
after one second, and clipboard subprocesses time out after five seconds.
Timeout or cancellation kills the process group. A successful native writer
can leave its clipboard owner running. Fake-command tests exercise the byte
streams, fallback order, cleanup, timeouts, and payload limits. Real Windows
Terminal verification is deferred.

### Durable queue controls checkpoint

The core session exposes pending inputs, durable queue clearing and separate
steering/follow-up modes. A mode can consume all pending messages or one per
safe boundary. Existing embedded callers retain the previous all-at-once
default. Queue removals and mode choices follow branch history and survive
reopening or forking. The owned SDK exposes these operations while idle and
counts both buffered and journaled pending inputs. Text-only queued messages
now use the same size bound as image-bearing messages.

Tests cover one-at-a-time consumption, cleared messages, historical forks and
SDK queue removal. Active controls are covered in the following checkpoint.

### Active queue controls checkpoint

The core accepts `AgentInput` messages and acknowledged queue controls while a
model connection, response stream or tool execution is waiting. The owned SDK
exposes these controls on `SessionControl` during a prompt and on `AgentSession`
while idle. Its final input drain is synchronized with late control submissions.

RPC supports queue clearing and steering/follow-up mode changes during a run.
Clearing returns the removed text and native image-bearing messages. Mode
changes update the active branch and user defaults. New native frontend sessions
default to one-at-a-time delivery. Existing core embeddings retain all-at-once
behavior unless configured otherwise.

Alt+Up restores queued messages in the TUI, with Alt+Q on Windows/WSL. The
status reports the number restored or an empty queue. Steering precedes
follow-up text, and restored messages precede the current draft. Native image
attachments are retained. An empty queue leaves the draft and cursor intact.
Escape restores the queue before stopping the active run. An RPC abort retains queued
messages and continues them without repeating the interrupted request first.
Compaction queue handling is covered below. Review queue handling is covered below.

RPC fixtures verify acknowledgements while HTTP/model and shell-tool execution
are pending, one-at-a-time delivery, persisted defaults on a new session and
continuation after abort. Both terminal modes pass queue-restoration checks.
Core and SDK tests cover active controls, branch history and idle operations.

### Compaction queue checkpoint

Explicit and automatic compaction accept queue controls while awaiting their
summary response. SDK and frontend callers use the same acknowledged control
channel, and late SDK controls are drained before the operation closes. Existing
callers of `Agent::summarize` keep the original interface. The opted-in
durable TUI shows deferred inputs alongside the ordinary queue in up to eight
dimmed preview rows, with steering before follow-ups. Alt+Up, or Alt+Q on
Windows/WSL, restores ordinary queued inputs and pending deferred inputs
whose withdrawal the companion confirms for the current connection. With
deferred inputs enabled, queue editing requires a companion that advertises
protection for activated deferred inputs. After a reconnect, companions that
preview deferred inputs show those pending inputs as read-only. The current
companion leaves activated inputs queued while their run can still place them.
If Esc ends that run, its activated inputs that were still waiting are moved
into the editor with the ordinary queue. Any parked batch left by an earlier
interrupt can be recovered with the dequeue shortcut, including after
reopening the same conversation. Each dequeue takes at most one parked batch.
The companion saves the withdrawal until the terminal confirms receipt, so a
lost reply can be recovered with `/recover-withdrawn`. The editor waits for an
explicit send. After clearing the queue, the same conversation can navigate
its tree and generate a branch summary. With deferred inputs enabled, the TUI
restores the ordinary queue on Esc only if the companion advertises
`durableAbortRestorePreservesActivated: 1`. Earlier companions without parked
recovery leave activated inputs in the conversation.
The TUI and companion reject a mixed withdrawal if the queued inputs and
the draft present when the shortcut was pressed would exceed the 4 MiB RPC
request limit. This preserves the queue and editor draft. Esc still stops the
run. When a client omits the draft size, the companion measures the queued
inputs against an empty draft. Use `/recover-withdrawn next` to restore one
parked input when a whole batch cannot fit, with other inputs staying queued.
`/recover-deferred` is a TUI command when launched with
`--resume-deferred-compaction-inputs`.
When both sides support withdrawal recovery, the opted-in TUI requests that the
companion save one unconfirmed withdrawal per conversation, up to 16 MiB, in
the same database transaction as the withdrawal. A scoped request still saves
withdrawn ordinary inputs if the compaction settles before the request arrives.
If the reply is interrupted, `/recover-withdrawn` restores the withdrawn
ordinary queue entries and the original deferred text and images to the editor
in that conversation. If a saved draft exceeds the RPC limit,
`/recover-withdrawn next` restores one input that fits. If even one legacy input exceeds the current request limit,
an empty editor can open it for editing. Shorten the text to fit. When the text
field is empty, Backspace (or the configured backward-delete key) removes the
last attached image. After sending or clearing the draft, run the command again
for the remaining inputs. Moving through the same conversation with `/tree`
keeps unsent text and images. A successful fork carries ordinary draft text
and images into the new session and drops only content withdrawn from the
source. If a clipboard read is in progress, confirm the fork again after the
paste finishes. Pasted images stay in the editor until an explicit send. A
failed fork keeps the draft and any pending confirmation in the source
conversation. The companion removes each restored input or the whole draft
after the TUI confirms receipt.

Once the companion accepts a deferred input, the original text is available in
the submitting terminal's prompt history while compaction continues. When that
same submission reaches the transcript, it keeps its existing place in prompt
history. On reconnect, pending previews leave prompt history unchanged.
Committed messages populate history as usual. [Upstream compaction queue history](https://github.com/earendil-works/pi/blob/f19bfccfb24ca3a6055900b4a1ab40e9d0ee8a20/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L5105-L5110)

As in upstream Pi, sending a draft starts a new undo history. This applies to
ordinary prompts, queued inputs and restored drafts as soon as the TUI sends
the request, including while it awaits acknowledgement. When the companion
refuses a submission, its text and images return alongside any newer draft
content and form the starting point for undo. Withdrawn text and images keep
their source conversation when restored. Later text edits can be undone.
A pending draft blocks further recoverable withdrawals until confirmed.

SDK and RPC fixtures verify clearing pending input during a blocked summary,
cancelling that summary, and completing a later compaction without restoring the
removed message. Workspace tests and all-target Clippy pass.

### Review queue checkpoint

Independent child reviews accept parent queue controls while the reviewer is
waiting. Input and removals stay in the parent journal and do not enter the
reviewer's frozen snapshot. Cancelling and resuming a review retains its existing
identity and budget. Pending parent messages continue after a successful review
or compaction, in addition to the existing continuation after an abort.

A native worker fixture verifies parent-only queue records, prompt isolation,
review cancellation/resume and follow-up execution on the parent. Workspace
tests and all-target Clippy pass.

### Session tree navigation checkpoint

The tree selector orders records by ancestry, marks the active head and indents
forks. Alt+Left/Right folds, unfolds or moves through parent/child records.
The active branch is listed first at each fork and marked along its path.
Branch connectors and gutters are rebuilt from the visible tree after filtering,
so descendants attach to their nearest visible ancestor. Deep trees pan
horizontally to keep the selected entry visible while retaining the selection
gutter; clipping skips partially visible wide characters at either boundary
while preserving theme styling.
The tree centers the selected row when possible. It shows up to half the
terminal height, with a five-row minimum when space allows, and uses the
visible row capacity for page movement.
Searching includes records inside folded branches. Shift+L edits or removes a
record label and returns to the current search, filter, and label-time setting.
The terminal cursor follows the focused tree search or label input, including
wide characters, so input methods anchor to that field as in Pi 1.6.
Label edits made during a response are saved by the active session worker.
Direct `/checkout` releases its journal lock before restoring the view.
After tree navigation, the selected user message fills an empty editor. A draft
already in the editor keeps its text and any native image attachments. While
a response streams, `/tree` and its shortcut read the committed journal without
interrupting the response. Confirming another branch restores queued prompts
and images to the editor, stops the response, and navigates after the worker
settles. An active compaction prevents navigation. Label edits remain subject
to the native journal's exclusive write lock.

Unit tests and fullscreen/regular PTY fixtures cover branch navigation,
folding, search, labels, checkout and terminal restoration. Session and queue
selector regressions pass. Tree rows show themed user and assistant roles, tool calls, shell commands,
custom messages, branch summaries, and compaction token counts. Selected
content is bold, and labels and their optional local timestamps have separate
theme roles. Native record IDs remain searchable for direct checkout. Custom
messages and imported compaction summaries can be copied from the tree.
Copying an imported assistant failure with empty content uses its original
error message, including line breaks.
The all-entries filter shows thinking-level changes as separate bookkeeping
rows, including imported changes made before a model was selected.
Message preview and navigation gaps remain in the Sessions row.

### Package identity checkpoint

Cargo version suffixes and Git revisions no longer create separate configured
identities for the same source. Installing a replacement preserves resource
filters. Project and transient declarations override the corresponding user
package even when they select another revision. Removal accepts an unversioned
source and leaves cached artifacts intact.

Missing local paths retain their resolved identity for listing and removal. Dot
segments in local declarations are resolved before comparing symlinks. A path
such as `./link/../package` selects `./package` from the declaration's base.
Installing a missing source fails before settings change. CLI fixtures cover
version replacement, cross-scope revision overrides, inherited resource deltas,
deleted-source cleanup and the existing transient/offline behaviors.

Package updates reconcile both user and trusted-project declarations even when
the project shadows a different revision of the same source. A project
`autoload: false` declaration with a matching user package applies resource
filters to the user install, so `pi update` updates the user source and skips
the project declaration. Project declarations without a matching user package
remain eligible for update. This follows [upstream package update selection](https://github.com/earendil-works/pi/blob/153cf33133cc682c5a8cfb1c0965d36a4e82d7a0/packages/coding-agent/src/core/package-manager.ts#L1196-L1214).
Exact duplicate sources share a cache and update once. Startup refreshes
transient command-line packages.

The native TUI checks configured, installed, unpinned Git packages once at
startup and displays the upstream warning and `pi update --extensions` hint.
[Upstream's non-interactive SSH fix](https://github.com/earendil-works/pi/commit/f083a529f37e3db148c1a38d1a7b6bcf97ceedad)
applies to its package availability check. The native check compares the
cached commit with the declared remote's `HEAD`, matching native installs.
It uses the user and trusted project settings after the startup trust decision.
Project package deltas follow resource resolution to the first usable matching
user checkout, even if that checkout is pinned. Other selected user checkouts
remain eligible when they are installed and unpinned. The notification checks
each cached source once and reads its manifest without scanning the package's
resource directories. The entire `packages` directory can be a symlink.
The index and individual checkouts must remain under its resolved root.
The check honors offline mode and skips transient, local, Cargo,
pinned and invalid cache entries. Git probes use a ten-second
overall deadline, at most four concurrent checks, and non-interactive Git and
SSH. They require a matching cached origin and use the declared transport
without Git configuration rewrites or HTTP redirects. HTTP(S) probes inherit
the standard proxy environment variables. Private remotes that require Git
credential helpers or custom SSH configuration may be skipped.
The notification shows repository names. Probe failures are silent. Session
switches, trust changes, reload and exit cancel pending checks. The explicit
update command, SDK and RPC retain their existing behavior.

### MCP reconnect checkpoint

Closed MCP transports reconnect before the next tool or resource request. The
connection is serialized during replacement and checked against its original
configuration and credential identity. Explicit shutdown prevents reconnection.
A failed in-flight operation is not replayed, preserving side-effect safety.
Remote task polling retains its persisted job reference across reconnection.

A stateful stdio fixture exited after each response and returned counter values
1, 2 and 3 across three prompts in one agent process, with exactly three server
starts and three mutations. Rust 1.89 workspace tests and all-target Clippy passed.
Live tool-list updates still require separate implementation and verification.

Git package identity now unifies SSH and HTTPS declarations for the same host
and repository path, including default ports and `.git` suffixes. Revision and
transport changes preserve per-package resource filters and scope precedence.
Explicit non-default ports and case-sensitive repository paths remain distinct.
Regression tests cover transport aliases, ports, revisions and missing local
sources. Pi treats the first `@` in a Git repository path as a ref separator.
For compatibility with existing native declarations, pi-rs retains its prior
last-`@` interpretation when several occur and warns during installation. Use
the native `#ref` separator to disambiguate, for example
`git:https://host/team/repo#feature@v2` or
`git:https://host/org@team/repo#stable`. Both forms preserve repository identity
and resource filters. URL userinfo is not treated as a ref, and credential-helper
requirements remain unchanged. Package diagnostics and list output redact URL
userinfo, including before a configured source is validated; saved declarations
and internal identity matching are not rewritten.

Captured Git package commands disable terminal prompts and default to SSH batch
mode, as in the Pi 1.6 interactive UI. An explicit `GIT_SSH_COMMAND` takes
precedence. Authentication-related failures suggest a credential helper or SSH
agent and retain the native redaction of subprocess output for sources with
URL userinfo. The native package CLI also uses captured output.

An explicit native package resource manifest limits loading to its declared
resource types, including when a declared array is empty. A manifest containing
only metadata retains automatic directory and native executable discovery.
Cached local, Git and Cargo package resources are filtered against the current
cached-root manifest before loading. A present `pi` value must be an object, and
every resource field must be a string array. Local and Git manifests are checked
before their Cargo build. A Cargo manifest without Pi metadata falls back to
`package.json` resource declarations; competing present manifests are validated.
Registry packages are different: `cargo install` builds
the crate (including build scripts) before pi-rs obtains and validates its source
manifest. Installing a registry package therefore requires trusting its build;
validating before that build needs a separate source acquisition and resolution
design that preserves Cargo's selected version, registry and integrity checks.

### MCP form elicitation checkpoint

MCP form requests now use the active tool call's native interaction surface.
The JSON editor includes schema defaults, validates JSON and schema constraints,
and keeps invalid input available for correction. Responses retain the server's
request correlation. Cancelling the form returns cancellation, and noninteractive
hosts decline the request. The interaction binding is released after each call
or interruption. URL-based elicitation remains outstanding.

A stdio server requested a form during an actual tool call. Verification covered
defaults, malformed JSON, constraint violations, successful values, cancellation
and noninteractive decline. Existing HTTP resources, URI templates, prompts,
remote task polling and task resumption passed their regression fixtures.
Workspace tests and all-target Clippy passed on Rust 1.89.

The native `find` tool excludes dependency and Git metadata directories during
normal traversal while allowing an explicitly selected dependency root. File
search no longer silently stops after visiting 100,000 filesystem entries. Its
configured result and output limits continue to apply. Focused coding-tool tests
cover the traversal exclusions and explicit-root behavior.

### MCP live-definition checkpoint

Persistent frontends refresh MCP definitions at the start of each new prompt.
The transport and remote state stay in place. Registry replacement validates
all replacement schemas before publishing and preserves extension order, UI
bindings and tool-selection rules. Deferred search metadata and the generated
system prompt are rebuilt together with the callable tool registry.

Direct and deferred fixtures added and removed tools, then changed a surviving
tool's argument schema across three prompts. Each model request and dispatched
call used the current definition, with one server process throughout. Existing
reconnection and form-elicitation fixtures passed after the change. Workspace
tests and all-target Clippy passed on Rust 1.89. Changes during an active model
turn are applied at the next prompt boundary.

### MCP error-response checkpoint

As in Pi, a JSON-RPC error returned by an MCP server is a failed tool call. The
model receives the error and the run continues, including when Codemode made the
call. Pi also reports lost responses as failures. Native keeps timeouts,
disconnections, transport failures and responses dropped by HTTP session
recovery as unknown outcomes, because the server may have run the request. Those
stop the run for reconciliation.
[Pinned MCP client](https://github.com/earendil-works/pi/blob/99807607b652/packages/mcp/src/client.ts)
[Pinned tool error handling](https://github.com/earendil-works/pi/blob/99807607b652/packages/agent/src/agent-loop.ts)

### Imported system-instruction checkpoint

Upstream system messages now become typed journal checkpoints. Resuming replays
added instruction text, ordered named-section replacements and removals, and
tool-set changes on the selected branch, including across compaction. JSON
object order is preserved during import so named sections retain their declared
order. Tool declarations resolve to current enabled native implementations and
schemas. An imported declaration cannot enable an unavailable or disabled tool.

On ordinary turns, models that support mid-conversation instructions receive
the original system prompt followed by checkpoint updates at their conversation
positions, with named sections rendered as replacements or removals. Imported
compaction snapshots supply the leading prompt and tool declarations before
retained messages. Native compaction keeps checkpoint positions among retained
messages when it has no snapshot. A checkpoint inside a tool batch follows its
results to preserve provider tool-call pairing. Models without that capability
receive the fully resolved leading prompt. Extension
message hooks see the ordered checkpoints. Edits to other messages preserve
checkpoint placement. If a hook edits system messages on a route that needs
one prompt, the adapter joins the hook's current system text in order.

Tests cover branch restoration, section order, replacement/removal, current tool
schemas and permission boundaries. A CLI import-and-resume fixture checked
Anthropic Messages, Responses, and Chat Completions requests, and retained
the original source file. Workspace tests and
all-target Clippy passed on Rust 1.89, along with direct/deferred live MCP updates
and form elicitation after the serialization change. A local qwen3.5:4b CLI call
also returned the requested `OK` response.

### MCP browser elicitation checkpoint

URL-based requests require an explicit confirmation before invoking the native
browser launcher, followed by confirmation that the browser step is complete.
Declining the first prompt, cancelling completion, and noninteractive operation
return their corresponding protocol actions. Accepted URLs use HTTPS or local
loopback HTTP, and browser invocation passes the validated URL as an argument.

A stdio fixture verified all response paths and the exact launcher arguments
using an isolated replacement launcher, without opening a real browser. Form
elicitation regressions, workspace tests and all-target Clippy also passed.

### MCP OAuth checkpoint

Embedding hosts can pass the same `mcp::HttpClients` to
`mcp_auth::login_configured_with_http_clients` and
`mcp::McpExtension::connect_with_http_clients`. The optional factory creates
separate reqwest builders for the resource, OAuth operations with checked
redirects (registration), and OAuth requests that must stop at redirects. It covers explicit metadata,
registration, code exchange and refresh, and survives reconnects and scope
upgrades. MCP applies its own redirect and timeout settings, OAuth resolver
and configured proxies after the host supplies each builder. Hosts should
pass proxies and their host names in `HttpClients.options`. The OAuth
resolver cannot infer proxy host names from a builder. A factory without
explicit options uses the existing environment proxy rules. The previous
options-only APIs keep their default builders.

Pi's JavaScript embedding API accepts a fetch function. The Rust hook
customizes reqwest builders and does not replace individual responses or
the interactive sign-in flow. Loopback tests exercise both paths. Hosted
sign-in still requires a test account.

Native HTTP MCP connections now support public-client OAuth authorization.
`pi mcp add NAME --url URL --oauth` configures a server, and `pi mcp login NAME`
starts discovery, dynamic client registration and a browser-based PKCE flow
with a loopback callback. `--client-id` selects a pre-registered public client,
and repeated `--scope` options select scopes. Pass `--local` to log in to a
project-scoped definition.
`pi mcp logout NAME` removes the saved credentials. In the interactive MCP
manager, sign-out attempts HTTP session deletion with the last token sent on
that connection and clears the saved grant only if its generation still matches
the connection.

Login publishes a single credential file using a synced temporary file and
atomic replacement inside the user agent directory. A process interrupted
before replacement leaves the prior credential file readable. After
replacement, readers see the new credential generation. Unix also syncs the
containing directory after replacement or logout and uses owner-only
credential file permissions. On Windows the credential file inherits the
agent directory's access controls. A power failure can affect filesystem
durability, and a provider-side token rotation followed by a local failure
can require signing in again.

Login and refresh hold a process-safe credential lock until a blocking write
finishes, including when its async caller is cancelled. OAuth requests use
the authorized resource URL, and the transport checks that its credential
generation is still current under the same lock when admitting a request.
A later login or logout applies to new requests and leaves an already
admitted request running. Both expiring and rejected access tokens can
refresh through the MCP SDK. CLI output omits credential values.

Local OAuth and MCP fixtures verified dynamic registration, pre-registered
clients, PKCE verification, rejection of an incorrect callback state,
authenticated tool calls, token rotation, cross-process reuse, logout and login
replacement. Store tests cover stale connections, locking, file permissions,
failed oversized writes and recovery from a damaged store. These are fixture
checks with an isolated browser launcher. Interactive scope upgrades for typed
403 challenges are described in the MCP checkpoint above.

### Confidential MCP client checkpoint

`pi mcp login NAME --client-id ID --client-secret-env VARIABLE` authorizes a
pre-registered confidential client. The command line carries the environment
variable name. Its value is saved with the tokens in the private credential
file. Client secrets returned by dynamic registration are also retained.
Restored connections configure the saved client authentication and redirect
URI after the SDK verifies the authorization server issuer.

Local fixtures passed both `client_secret_basic` and `client_secret_post`,
including browser authorization, separate-process restoration, proactive and
rejected-token refresh, logout, re-login and concurrent configuration edits.
Existing public-client fixtures also passed. Store tests preserve registration
metadata across refresh and accept older files that have no registration field.
The fixtures use a replacement browser launcher and a local authorization
server. The MCP checkpoint above describes interactive upgrades for typed 403
scope challenges.

### MCP client metadata registration checkpoint

`pi mcp login NAME --client-metadata-url HTTPS_URL` uses a hosted client metadata
document when the authorization server advertises support. Otherwise the
client performs dynamic registration, including persistence of any returned
client secret. Explicit client-ID and metadata-URL options are mutually
exclusive. Existing public and confidential login APIs remain available.

Local authorization fixtures verified URL-based client IDs, restoration and
refresh, invalid metadata URLs, conflicting options, and fallback to
confidential dynamic registration. The hosted document is supplied by the
caller and interpreted by the authorization server. Browser interaction was
verified with the isolated test launcher.

### Active terminal-image checkpoint

Regular terminal mode now paints images while an agent turn is still active.
Kitty committed-history and active-region placements use separate placement
IDs, and active redraws delete only the active placements. Visible-row counts
stop at image boundaries so cropped images do not cover following widgets.
The implementation follows the [Kitty placement deletion protocol](https://sw.kovidgoyal.net/kitty/graphics-protocol.html).
Image IDs stay in the positive signed 32-bit range so Konsole can parse
uploads, placements, and deletions.

PTY fixtures verified blocked model turns with user and tool images for Kitty
and iTerm2, transition into committed history, draft edits, resize reuse and
terminal restoration. Fullscreen Kitty clipping and existing image fixtures
also passed. Workspace tests and all-target Clippy passed on Rust 1.89.
Partial iTerm2 images are covered by the following checkpoint.

### Clipped iTerm2 image checkpoint

iTerm2 images render their visible source rows when clipped at either viewport
edge. The renderer waits until the last visible image row before drawing, then
restores the cursor and retains the reserved row count. PNG cropping preserves
transparency and uses a bounded 4 MiB cache for repeated viewport positions.
Full committed images retain their original encoded payload.

Pixel-level unit tests verified upper/lower crops, alpha and cache reuse. PTY
fixtures decoded the actual emitted PNG data while exercising both terminal
modes, scrolling, resize and terminal restoration. Existing Kitty crop, active
image and inline-image fixtures also passed, along with workspace tests and
all-target Clippy on Rust 1.89. Further cell-metric and aspect-ratio fidelity
work remains in the terminal surface.

Konsole 25.04.2 also displayed the iTerm2 OSC 1337 protocol in both modes.
Screenshots of the macOS pi-rs process relayed to Konsole in an isolated Linux
display matched the visible bands of the 320×480 pasteboard PNG. Fullscreen
sent a 320×208 crop and regular mode sent the full image for viewport
clipping. Visual acceptance in the iTerm2 application remains open. The
remaining check is to paste an image taller than the viewport, scroll it
through both edges in fullscreen and regular mode, and verify that the image
does not cover the editor or leave pixels behind after redraw and resize.

### Image cell-sizing checkpoint

Image cell sizing now follows the pinned Pi calculation, including small-image
upscaling, width/height bounds and Kitty's lower-distortion rounding. Default
image height follows the cell aspect ratio instead of shrinking to terminal
height. Native terminal pixel dimensions determine fractional cell sizes when
available, with the reference 9×18 fallback. Regular layouts invalidate when
cell dimensions change even if the row and column counts stay fixed.

A comparison matrix matches both reference rounding modes, including fractional
cell sizes. A PTY fixture changed pixel dimensions while preserving the character
grid and verified image placement dimensions, retained draft input, PNG reuse
and terminal restoration. Existing clipping and active-image fixtures passed
for both protocols. Workspace tests and all-target Clippy passed on Rust 1.89.
Unix terminal-reported CSI cell-size responses are covered by the following checkpoint. Windows response handling is covered by the following Windows checkpoint.

### Unix terminal-response checkpoint

The Unix input reader now separates terminal replies from keyboard input. Its
key decoder is adapted from the existing Crossterm 0.29 implementation, with
the original MIT notice in `assets/CROSSTERM-LICENSE`. Startup, resize and resume
request CSI cell dimensions. Valid replies update image layout, while malformed
replies are consumed without entering the draft.

Unix terminals can also report appearance changes through mode 2031. The
reader consumes CSI 997 reports and updates light/dark theme pairs. Fixed
themes and saved theme settings are preserved. Exit and suspension disable
notifications, and resume enables them again.

Tests cover the inherited keyboard decoder, split Unicode and replies, Alt and
control keys, literal bracketed paste and Escape handling. PTY fixtures verified
cell queries, theme-pair updates, fixed themes, invalid reports, queue controls,
settings editing, shell execution, images, resize, suspend and terminal cleanup.
Workspace tests and all-target Clippy passed on Rust 1.89.


Recognized OSC 10/11 color replies and OSC 4 replies with a complete palette
header remain buffered across input timeouts, matching Pi's slow-terminal
behavior. BEL or ST terminates the response; CAN, SUB or a new escape sequence
abandons an incomplete response. Ambiguous Alt+] prefixes recover as keyboard
input after 50 ms without a new fragment, matching Pi's sequence timeout. For bounded memory, pi-rs discards an OSC color payload over
256 bytes until its terminator or cancellation, an intentional native limit.
An unterminated recognized reply can absorb ordinary text until it ends or is
cancelled; timeout alone cannot distinguish a delayed reply from that text.

### Windows terminal-response checkpoint

The Windows reader now handles console input records directly, preserving
Crossterm's native key, modifier, Unicode-surrogate, mouse and focus mappings.
Synthetic records without physical key information pass through the shared VT
decoder before key mapping, which preserves response ESC characters. CSI cell
size and appearance reports therefore use the same layout and theme-pair path
as Unix. Native resize records use the visible window dimensions, excluding
scrollback. Exit disables appearance reporting on both platforms.

Regression cases cover synthetic cell and appearance reports, native Enter
press/release, repeated response characters, Unicode surrogate pairs and literal bracketed paste. The input
module and its tests pass Windows-target compilation and Clippy independently.
Native Windows execution is checked by the repository's CI matrix. Interactive
verification in a real Windows Terminal remains outstanding.


### Compaction focus and RPC completion checkpoint

`/compact <instructions>`, `compact --instructions`, RPC `compact` with
`customInstructions`, and the native SDK's `summarize_with_instructions` now
pass the requested focus into the tool-free summary request. Existing summary
APIs retain their behavior. Focus text does not become a user-history entry.

RPC compaction replies after the summary checkpoint is committed, with
`summary`, `firstKeptEntryId` and `tokensBefore`. The token count uses the native
runtime's character-based estimate described in the token-estimation checkpoint. Compaction errors,
cancellation and unexpected worker exit return failed responses. The worker
stays busy until that response, and `get_state` reports compaction separately
from streaming. Queue controls retain their existing behavior.

A native SDK regression verifies the summary request and committed history.
Loopback Ollama-adapter checks exercised deferred RPC completion, Unicode
focus text, state, invalid arguments, model failure, cancellation, single
responses and atomic checkpoints. Fullscreen and regular PTY checks exercised
focused compaction and terminal restoration. The direct CLI path and existing
RPC user-shell checks also passed. These checks do not cover the remaining
automatic-compaction settings or full provider token accounting.


### Live automatic-compaction control checkpoint

`compaction.enabled` is loaded from user and trusted-project settings, defaults
to true, and is reported by RPC `get_state` as `autoCompactionEnabled`.
`set_auto_compaction` validates its boolean argument, preserves unrelated user
settings and nested compaction fields, and updates the running worker without
waiting for an active model call to finish. `/settings` exposes the same live
switch. Changes persist across restarts.

The core session exposes a shared `AutoCompactionControl`. Native SDK controls
can change it while a run is active. Forked SDK sessions copy the current value
into an independent switch. Existing `Limits` construction remains unchanged.
Disabling automatic compaction preserves context-limit checks and manual
summaries. Enabling it again permits the existing bounded automatic-summary
path to proceed.

Core and SDK regressions cover the context limit, recovery after re-enabling,
cloned controls, fork isolation and closed-session handling. Loopback
Ollama-adapter checks cover live RPC changes during a held model request,
settings persistence, field preservation, validation and manual summaries.
Both terminal layouts were exercised with a model request still running.
Unloaded-model context-window discovery
and broader provider recovery behavior remain open.


### Loaded-model context discovery checkpoint

Models can provide their effective context capacity through the optional async
`Model::context_window` method. The default remains unknown for existing model
implementations. The agent uses discovered capacity when `Limits.context_window`
is absent and preserves an explicit limit when supplied. Metadata waits honor
cancellation and the model timeout. The host budget adapter forwards this
capability to the wrapped model.

Ollama reads the matching loaded model's `context_length` from `/api/ps`,
including model-name aliases with `:latest`. Requests retain the configured
proxy prefix and bearer authentication. Responses are bounded to 1 MiB and a
250 ms timeout. Missing, malformed or unavailable metadata falls back to an
unknown capacity. Unloaded models still require an explicit limit until their
running capacity becomes available. The reported field is documented in the
[Ollama running-model API](https://github.com/ollama/ollama/blob/main/docs/api.md#list-running-models).

Core tests cover automatic compaction with discovered capacity, explicit-limit
precedence and cancellation during discovery. Loopback Ollama-adapter checks
cover an initially unloaded model, authenticated proxy paths, runtime capacity,
explicit overrides, malformed/oversized replies, unavailable endpoints and
metadata timeouts. Existing chat-only fixtures retain their inference checks
and now reject unsupported metadata requests explicitly.


### Configured compaction token policy checkpoint

Explicit `compaction.reserveTokens` and `compaction.keepRecentTokens` settings
now reach the agent. Each field resolves independently through
`compaction.modelOverrides["ollama/<model>"]`, then the ordinary setting, then
the reference defaults recorded below.
Values are validated as non-negative JavaScript-safe integers. Zero is valid,
and unrelated settings remain preserved.

A configured reserve can start compaction before the hard context limit is
reached. Manual TUI, RPC and CLI summaries use configured token retention;
CLI `--keep-turns` remains an explicit override. Configured recent-token retention initially selected complete conversation
turns. The checkpoint below adds message boundaries within a turn while
keeping tool calls with their results. A soft threshold only starts a
summary when an older prefix exists and enough request budget remains. A run
makes at most one attempt between two responses, and can compact again after
the next response. Native SDK controls expose the same optional token settings,
and forks receive an independent copy.

Within-turn boundaries and omitted-field defaults are covered by the following
checkpoints. Low-level hosts can still supply their own optional token policy.
`/settings` exposes the compaction object for editing, with reload/startup
application for token-policy changes.

Core tests cover early reserve pressure, retained recent turns and shell
output within its real conversation turn. Settings
tests cover per-field model overrides, zero, invalid numbers and malformed
model overrides. The RPC fixture exercises model changes, early compaction and
preserved user settings through the normal worker path.


### Within-turn compaction boundary checkpoint

Configured token retention can now start at a user or assistant message within
a turn. Tool-result entries are never selected alone. When trailing tool
results meet the retention target, their assistant call remains with them.
Adjacent non-context records are kept with the selected boundary, and the
existing compaction entry records that boundary for reopening and branch replay.

Context projection retains source IDs through edits and tool-pair repair.
Summary requests use the currently projected prefix, so an edit or deletion
recorded after the selected boundary still applies. For a split turn, the
summary prompt includes the initiating request and asks the model to preserve
what is needed to interpret the retained messages. Extension hooks can retain
additional whole turns, while dropping unsummarized context remains rejected.

Automatic compaction, manual RPC/TUI compaction and CLI compaction use this
boundary when token retention is configured. Explicit `--keep-turns` and the
existing SDK methods retain their turn-count behavior. The SDK also exposes
`summarize_configured` for token-based selection.

Core tests cover a trailing tool result, late context edits, source preservation,
reopening and the retained assistant/tool pair. SDK tests cover retaining an
assistant inside a turn. Loopback checks exercise automatic and manual RPC
compaction, model overrides, CLI turn-count overrides and completion responses.
Token-estimator differences remain open. Reference default values are covered
by the following checkpoint.


### Reference compaction defaults checkpoint

The local workbench now defaults to `reserveTokens = 16384` and
`keepRecentTokens = 20000`, matching Pi v1.5.0. Resolution is independent for
each field, with a model-specific value taking priority over the ordinary
setting and built-in default. Explicit zero remains zero. Missing values are
resolved in memory without rewriting user settings. The native SDK exposes
`CompactionTokens::pi_defaults()` for hosts choosing this standard policy.

The compaction settings editor displays the resolved defaults when no
compaction object exists. A manual summary with no projected prefix returns
`Nothing to compact (session too small)` before any model request. Automatic
threshold handling also checks for actual projected history before attempting
a summary, so metadata-only prefixes do not trigger empty summaries on small
context models. Explicit `--keep-turns` and SDK turn counts still select their
requested retention.

Tests cover per-field fallback, model overrides, zero values, small-session
summary rejection, and short prompts with a context smaller than the default
reserve. Loopback checks cover the CLI/RPC default path, a skipped summary,
explicit CLI override and preservation of the settings file. Both terminal
layouts display the defaults without creating a settings file.


### Character-based token estimate checkpoint

The core now estimates visible text with Pi's UTF-16-length / 4 rule and a
fixed 1,200-token image budget. User images are independent of their Base64
length. Assistant calls include their names and normalized JSON arguments.
System prompts and advertised tool schemas are included in request estimates.
Shell entries count their command and output, excluding presentation wrappers.

Native request budgeting and configured retention retain the original estimator;
Pi-compatible session reporting uses a separate projection-based estimate.
Native structured tool images in request estimates use the same extraction
routine as the Ollama encoder, so inline image bytes do not become text-token
estimates. The encoder retains its existing text and image output shape.

Reference comparisons matched empty/ASCII/Japanese/emoji text, user images and
tool-call examples. Tests also cover image-size independence and existing
provider image output. Loopback checks exercised configured compaction,
explicit limits, loaded-model discovery and fallback behavior. Test context
budgets were updated to continue exercising the same boundaries with the new
estimator. Provider-usage anchoring is covered below. Provider-specific reasoning
accounting remains open.


### Measured context usage checkpoint

Context estimates now use the latest visible assistant message with nonzero,
successful measured usage, then add character-based estimates for subsequent
messages. Native input totals include cached input; cache counters are not
added again. A nonzero raw provider prompt total takes precedence when supplied.
The public `ContextUsageEstimate` reports the measured portion, trailing portion
and source record as well as the total.

For native budgeting, later context edits, compaction, system checkpoints or
model-selection changes invalidate an older measurement. The Pi-compatible
session report instead follows the Pi projection and its invalidation rules.
Branch checkout and file
reopening reconstruct the appropriate measurement from that branch. Estimated,
zero-usage and failed responses do not create measured anchors.

Automatic compaction uses the native measured estimate when available, including
cases where a short text response consumed a large provider context. Summary requests retain
prefix-specific character estimates rather than borrowing usage for the whole
conversation. The compaction record and RPC response report Pi-compatible
`tokensBefore`, independently of the native retention budget.

Native request budgeting uses adapter-specific message estimates. Anthropic,
Bedrock, and other adapters that extract tool images use a fixed image
allowance. Anthropic counts the remaining text envelope and any error-image
caption. Its request fingerprint changed so old measurements use a fresh
estimate. Matching provider replay blocks,
including reasoning and signatures, are included only when the adapter actually
replays them. Bedrock freezes inspectable SDK credentials or bearer tokens,
region and endpoint before reusing a measured baseline; opaque SDK clients or
custom transports fall back to fresh estimates. A measured baseline is combined with provider-aware estimates of subsequent
messages and any additional replay content. Request hooks that change the
model, messages or tools invalidate the measured baseline; that fact is recorded
with the request so it remains effective after reopening. A fingerprint also
requires the effective adapter identity, image policy, model, system messages
and tool schemas to match the measured request. Secret-bearing adapter and
header identities use a persistent HMAC key protected by owner-only file
permissions on Unix and user-scoped DPAPI on Windows. If protected key storage
is unavailable, the measured baseline is not reused. Deferred workbench providers
resolve credentials and headers before the capacity check and use the same
resolved adapter for dispatch; the AIP budget wrapper preserves preparation and
its budget settlement. Radius also freezes the catalog-selected route
for that request, so replay is counted only when that route will replay it.
Adapters that cannot prove a stable identity and older requests without the
markers use a fresh estimate. The estimator remains a heuristic rather than a
provider tokenizer or a strict upper bound.

Tests cover trailing input, edits, compaction, model changes, checkout, reopening,
zero usage and cached-input accounting. Loopback Ollama checks verify early
compaction from usage, measured RPC counts and fallback counts after an edit.
Complete native prompt checkpointing remains open.

### Tool argument token estimates

Pi estimates assistant tool-call arguments using JavaScript `JSON.stringify`
after parsing them. Native estimates now count JavaScript binary64 number
rounding and exponent formatting as well as UTF-16 string units, including in
imported assistant messages. To retain the correct binary64 value when imported
JSON is first read, the shared `serde_json` parser enables `float_roundtrip`.
This also changes decimal floating-point parsing throughout binaries that use the
core crate, including model configuration, provider responses, tool arguments,
and reserialized provider requests. Pi likewise parses JSON decimals as
JavaScript numbers. Native integer values retain their existing exact integer
representation, even above 2^53, and other native consumers may observe more
accurate decimal rounding. Previously persisted rounded values cannot recover
their original decimal representation. Regressions cover exponent cutoffs,
integers beyond 2^53, negative zero, nested values and escaped Unicode against
Node 24, as well as tool execution and an Anthropic loopback request. Inputs
that Rust's JSON parser rejects, such as non-finite numeric overflow, retain the
existing raw-input fallback, so complete JavaScript JSON parsing and
token-estimator parity remain open.

### Directory listing limits checkpoint

Directory listings now use the reference's combined notice when both the entry
limit and 50 KB output limit are reached. The byte limit retains whole output
lines, including an entry ending exactly at 50 KB, and the limit-only notice
matches Pi's wording and punctuation. Listing
stops reading entry metadata after the requested number of successful entries,
and a file supplied as the directory reports `Not a directory`.

The boundary regression creates 301 long filenames and verifies entry-only,
byte-only and combined limits. The same cases were executed against the pinned
Pi distribution, which returned the same 254 retained lines and notices. A
second fixture verifies 256 entries ending exactly at the byte boundary. This
covers listing limits. Locale fixtures also cover folded filename ties and
which entry survives a one-entry limit. Other local-tool output/error parity
remains open.

### Shell partial-line notice checkpoint

Completed local and injected remote model shell calls expose Pi's separate
`structuredContent` in tool events: bounded full output, truncation state,
exit code, rounded wall time and the full-output path when truncated. Text sent
to the model remains the display result; nonzero exits retain their error flag
and truncation details. Timeout and cancellation remain error results without
structured content. A text-replacing extension patch drops the now-stale
structured value; metadata-only in-process patches preserve it. Executables
advertising `structured_text_result` receive the structured outcome and
preserve that distinction through the returned outcome. Older executable
protocols receive a compatible text result; any returned replacement drops
the structured value because those protocols cannot distinguish a same-text
replacement from a metadata-only update. Legacy failure replacements retain
existing error details.
Duplex native-extension frames have a symmetric 16 MiB bound so escaped
structured shell output can cross the process boundary; oversized frames are
rejected, and the separate shell-stream protocol retains its 4 MiB bound.
Single-shot responses use the same 16 MiB allowance for negotiated structured
result hooks and retain the 4 MiB bound for other requests. Duplex call batches
are checked against the existing 4,096-call limit before their arguments are
materialized. A streaming preflight measures each argument's compact JSON size
against the existing 1 MiB limit. Oversized calls are skipped individually;
other calls remain ordered and participate in the shared nested-call budget.
Shell-progress and SDK host wrappers forward prevalidated positions; the
duplex host proxy advertises this support only when its underlying host opts in
to charging every position against its ordered call budget. A peer or custom
host without that capability rejects a batch containing an oversized call
rather than bypassing its call budget. The default in-process `ToolHost`
implementation applies the same fail-closed rule to direct callers.

For a byte-truncated final shell line, the displayed line size follows Pi's
streaming accumulator: a trailing newline resets the current-line byte count
to zero, while an unterminated line retains its UTF-8 byte count. A long line followed only
by blank lines keeps its final UTF-8 characters and any blank lines that fit
in the display limit. The notice gives the number of the first displayed line.
Regressions cover chunked multibyte output, trailing whitespace, and both
progress snapshots and completed results, using upstream
`780bf31fcaeb252fa9b68df3964c735eae75bde3` as the reference.

### Shell full-output save failures

When Bash or PowerShell cannot save a full-output file, the native shell
runner continues draining and preserves the command outcome. Model-facing
text retains its bounded preview and reports the save error. The tool's
truncation details use `fullOutputError` instead of a file path, and a
truncated structured result uses `full_output_error`. For the completed
result, pi-rs uses Rust's checked `File::sync_all` and verifies that the retained
path identifies the original file at the expected size. Pi waits for Node's
stream close event and reports errors from that event. Rust's standard file
drop has no error result. A path in a live progress snapshot refers to a spill
that is still being written.

User-initiated shell execution keeps its bounded output and exit status and exposes
`fullOutputError` in the RPC completion and shell history when truncated
output could not be saved. Native execution, extension streaming operations,
and extension-supplied results use the same projection. Successful spills
provide the file path. Small output has no save error, including when raw
terminal control bytes triggered an unsuccessful spill attempt.

Native journal metadata stores up to 4 KiB of save failure detail. Older
stores without metadata support still record the original shell execution,
and imported Pi history can read the detail from its source entry. The Rust
`BashExecution` and `UserBashResult` fields retain their existing shape.
[Pi shell output accumulator](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/core/tools/output-accumulator.ts)
[Pi user shell executor](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/core/bash-executor.ts)
[Pi session recording](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/core/agent-session.ts)
[Pi RPC shell completion](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/modes/rpc/rpc-mode.ts)

### Grep context and line-limit checkpoint

Invalid regular expressions in unrestricted local `grep` include the `rg:`
prefix used by Pi's ripgrep diagnostic. Unsupported look-around and
backreferences include ripgrep's PCRE2 suggestion.
Malformed `glob` filters report the original glob with ripgrep's diagnostic
before regex compilation. Unrestricted local `grep` and `ls` report the
requested path as missing when an intermediate component is a regular file.

Unrestricted local grep emits each matching or context line once, keeps
embedded carriage returns, and stops at the last real line of each file.
Numeric match limits are floored and clamped to at least one. The notice
is reported only when another match exceeds that effective limit, including
in a different file. An extra match within the last selected match's trailing
context uses the context marker. Long lines use Pi's 500 UTF-16-unit cutoff
without splitting a surrogate pair. Match counting continues after the 50 KB
output limit, so byte and line totals cover all selected output.
Scoped tools retain their existing per-match context blocks and line truncation.

Regressions cover overlapping context, the final selected match's context,
exact and exceeded limits, CRLF and embedded CR, and surrogate boundaries.
The published Pi 1.6.0 tool produced the same representative results.

### Find traversal and glob checkpoint

Native `find` now includes directory matches (with a trailing slash), hidden
entries and symlinks without following symlink targets. It follows the reference
CLI's ignore-file behavior instead of unconditionally excluding `node_modules`
and `.git`. Git ignore rules also apply outside repositories. Basename patterns
use smart case. Unrestricted local `find` anchors relative path patterns at the
search root, strips leading `./` segments and uses explicit `**/` to match
nested paths, as in Pi 1.6.0. Windows patterns accept backslash separators.
Scoped `find` retains its implicit `**/` prefix. Native results use forward
slashes and deterministic traversal order.
Unrestricted local `find` uses fd's diagnostics for missing or non-directory
search roots and invalid glob patterns. Search-root validation comes first.

Result and byte limits use the reference CLI's combined notices and complete-line
50 KB cutoff. Tests cover directories, case-sensitive uppercase patterns,
case-insensitive lowercase patterns, path globs, ignored dependencies outside a
repository, symlinks and result-limit notices. A six-call CLI model/tool/model
round trip produced exactly the same results as the pinned Pi tool for the same
fixture. Workspace tests and all-target Clippy passed. Full structured tool details and
remaining native search edge cases still require acceptance work.

### Local image reads

Local `read` preserves supported image bytes and MIME types when they fit Pi's
default image limits, and applies model-specific limits when configured. Its
text result reports the MIME type and, when dimensions change, the coordinate
scale back to the original image. The local read tool allows enough result
space for Pi's default inline image payload; scoped hosted tools retain their
existing tighter output bound.

### Local file-path input checkpoint

Unrestricted local tools pass failures to the model and JSON/RPC clients
as error-marked text with the tool's diagnostic. Direct and programmatic calls
keep their native outcome representation.

The file tools preserve a leading `@`, spaces and the spelling of new names.
They expand home-directory paths and file URLs. On Unix, local file tools use
the home directory of the process's effective user ID when both `HOME` and
`USERPROFILE` are unset, using the same account lookup as package resolution.
Windows input also accepts drive paths written in Git Bash, Cygwin and WSL form,
with case-insensitive `mnt` and `cygdrive` prefixes as in Pi. Dot segments resolve
before file lookup. The workspace-scoped profile retains its canonical-path and
parent traversal checks.

As in [Pi's path resolver](https://github.com/earendil-works/pi/blob/ffb491c4f7041999b8d01fed3483b2e57d4e5835/packages/coding-agent/src/core/tools/path-utils.ts),
`read`, `edit`, `ls`, `grep`, `find` and CLI attachments try the spelling as
written first. The next candidates use screenshot AM/PM spacing, NFD accents,
curly apostrophes and the combined NFD/apostrophe spelling. The same sequence
with Unicode spaces changed to plain spaces comes last. Only the supplied name
varies, including the path of a file URL. The home and workspace directories
do not vary. Multiple spellings of the same resolved path are checked once.
A missing entry permits a fallback. An inaccessible entry, an invalid parent
or a dangling local symlink stops the search. The tool reports the selected
name or the original spelling if none exists. `write` uses the supplied name.
Local `edit` checks for cancellation during candidate registration and lookup.
A filesystem probe already in progress can finish before the registration lock
or mutation reservation is released. Cancellation stops further candidate probes.
Local edits reserve all candidates before lookup. On Unix, edits to distinct
existing names can check their exact candidates in parallel when only the
folded keys for unresolved alternates overlap. Trying an alternate waits for
the full reservation.

Remote edits reserve candidate names before choosing a target. While a
backend cannot yet supply a resource identity, case variants on that backend
wait for each other. Aliases with different names require a shared identity.
A published shell log is readable by its exact path. If the injected reader
denies access to another spelling, the denial stops the search.

Plain settings paths and configured package sources trim surrounding
ECMAScript whitespace before resolving paths, including lexical parent segments.
The CLI resolves local resource paths, including extension package paths, before
trimming the resulting absolute paths. Leading whitespace in relative filenames
is preserved, and trailing whitespace decoded from CLI file URLs is trimmed.
Settings file URLs retain whitespace decoded from their path. Paths returned
by extension resource discovery trim ECMAScript whitespace. Project checks and
resource loading cover the same settings literal. Native resource globs
preserve their spelling when no literal exists.
Explicit SDK grants and significant trailing spaces in Windows verbatim SDK
package sources retain their spelling. Resources and package manifests do
not use the tools' fallback search.

Tests cover exact and alternate names, file URLs, Windows drive forms,
attachment resolution, injected operations and overlapping edits and writes.
A five-call CLI tool round trip matched the pinned Pi read tool for the same
mention, file URL, screenshot-spacing, apostrophe and NFD inputs. Workspace
tests and all-target Clippy passed. Windows path conversion is unit-tested; interactive Windows acceptance remains
open alongside the other platform-specific checks.

### Agent-level retry checkpoint

The local workbench now uses Pi's agent retry defaults for retryable model
failures: three retries, 2-second exponential backoff and a 60-second delay cap.
`retry.enabled`, `maxRetries`, `baseDelayMs` and `maxAgentDelayMs` are validated
settings. Low-level hosts retain opt-in retry behavior through `RetryControl`;
SDK controls can configure retries or abort the active retry wait, and forks
receive independent copies of the settings.

Each attempt stays within the existing model-request bound. Failed partial
responses remain in diagnostic history and are omitted from the next request.
Usage settlement failures remain outside the retryable provider outcome, for
both completed and failed responses.
Inputs received during backoff remain queued. After cancelling a retry wait,
low-level `Agent::run` and `Agent::run_correlated` callers control the next
prompt. The owned SDK session and the shared RPC and terminal worker start a
new activity for queued input within the current run. The first request of
that activity selects queued input even if an earlier queued input was already
delivered to the failed activity. RPC emits
`auto_retry_end` before the next `agent_start` and emits `agent_settled` once
after the final activity. Cancelling the entire run stops its active
activities. Retry control state is cleared when the waiting future is dropped.

RPC supports `set_auto_retry` and `abort_retry`, with `auto_retry_start` and
`auto_retry_end` events. The terminal displays the retry wait, attempt count and
error. The initial OpenAI Responses (including Azure), OpenAI-compatible Chat
Completions, and Anthropic Messages HTTP requests honor `retry.provider.maxRetries`
(default 0), `maxRetryDelayMs` (default 60000, 0 disables the ceiling), and
`timeoutMs` (to receive response headers on each attempt). They honor
`x-should-retry`, `Retry-After-Ms`, and `Retry-After` before accepting a response
stream. As in Pi 1.6, this opt-in
policy uses HTTP retry hints and status before processing the error body. The
agent still uses the final provider error to distinguish quota exhaustion and
other permanent failures. A server delay above the ceiling stops the provider
retry and can trigger the agent's separately configured retry. Native reports
the requested delay and ceiling without echoing the provider body. This policy
also loads legacy
`retry.maxDelayMs` when the replacement is unset.

The Codex HTTP stream applies the same configured attempt count, deadline, and
delay ceiling using Codex's own policy. It uses exponential backoff from one
second and handles numeric or HTTP-date retry delays before accepting the stream.
Native keeps its bounded, redacted error handling and stops immediately for
permanent quota errors, context overflow, and oversized requests. Codex
WebSocket timeouts and summary-specific retry policy remain open.

Google Gemini and Vertex AI honor the configured retry count for HTTP 408,
409, 429, and server errors, using exponential backoff. Pi 1.6's Google adapters
receive no retry headers from the SDK and leave transport errors and
`retry.provider.timeoutMs` outside this policy.

Tests cover recovery, request and retry caps, queued input, wait cancellation,
dropped-wait cleanup and usage-settlement failures. Loopback RPC checks verify
503 recovery, exponential delays, aborting backoff and preserving settings when
disabling retry. A PTY check verifies the retry phase and attempt display,
recovered output and terminal restoration. The complete workspace test suite
and all-target Clippy also pass.


Native SDK hosts can query automatic retry settings and the active backoff
through a cloned `SessionControl`. Toggling automatic retries preserves
the configured count and delay. `abort_retry()` cancels the current backoff.
The SDK publishes the attempt and outcome through `SessionEvent::Retry`.

### Retry settings UI checkpoint

`/settings` includes an Auto-retry toggle that persists the enabled flag and
updates an already-running backend. The retry object also has a JSON editor
showing Pi defaults when no explicit object exists. Advanced edits apply on
reload/startup, as indicated by the editor title. Existing provider settings and
unrelated user keys survive a toggle.

PTY checks cover fullscreen and regular layouts, disabling retry before a 503
response, opening the retry editor and restoring the terminal. Settings tests
cover Pi defaults, explicit zero values, integral JSON numbers and invalid
retry settings. Workspace tests and all-target Clippy pass.

### RPC command discovery checkpoint

`get_commands` returns enabled extension commands, prompt templates and skills,
including source kind, descriptions when available and native source metadata.
The worker serves this read-only catalog during an active model request. A
worker startup failure produces a correlated error response. Discovery finishes
before a following request can replace its worker.

The native registry resolves duplicate names with Pi's occurrence suffixes and
avoids collisions with literal suffixed names. The same resolved names execute
through RPC prompts, print mode and the TUI before model invocation. Existing
explicit extension commands remain available. The TUI forwards unknown names
for worker validation and does not send them to the model.

Core tests cover collisions, disabled extensions and dispatch to the correct
owner. Loopback checks cover the catalog during an active model request, native
command execution, prompt and skill expansion, print mode and startup failures.
A PTY check covers native command execution and rejection of an unknown command.
Workspace tests and all-target Clippy pass. Remaining work includes complete package source identity, command
execution during an already-active model turn and further extension event/UI
parity.

### RPC session statistics checkpoint

`get_session_stats` now returns user, assistant, tool-call and tool-result counts
from the complete durable session, including alternate branches and compacted
history. Message counts use Pi entry types and roles, including after import.
Hook and system messages contribute to the total without counting as user
messages, and standalone custom entries are excluded. Nested tool operations
do not inflate model-visible tool counts.
Measured requests are counted once, and assistant or imported summary usage is
used when there is no separate measured request record. Input, output,
cache-read and cache-write totals are exposed separately without counting cached
input twice.

Import retains cached usage on assistant and tool-result messages and standalone usage,
compaction and branch-summary entries. An explicit context window also enables
`contextUsage`; after compaction, its token count remains unknown until a fresh
measured response is available. Unknown cost is returned as null; preservation of reported costs is covered
below. Live statistics are covered below. Complete message-variant counting and
provider pricing remain open.

Interactive restore skips the transcript card and cost notice for an imported
Pi `branch_summary` with an empty string. The original entry, its branch
position and billed usage remain in the journal. This also applies after a
native export and reopen.
[Pinned Pi summary projection](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/session-manager.ts#L458-L460)
[Pinned Pi transcript restore](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L4371-L4383)

Tests cover an imported multi-branch session with assistant, tool-result,
standalone and summary usage. A loopback RPC test covers message and tool counts,
cache accounting, summary usage deduplication and unknown post-compaction context.
The complete workspace tests and all-target Clippy pass.

### Rust SDK session statistics

`AgentSession::session_stats()` follows Pi's `getSessionStats()` by combining
the external session ID, SDK-managed file path, durable totals across the
session, and context usage for the current branch. The SDK uses the host's
configured context window and reads the journal once without contacting a
provider. Its totals retain the native UUID and journal accounting. Workbench
RPC uses projected Pi message counts and adds usage from native model
operations. [Pinned Pi implementation](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/agent-session.ts#L4363-L4415)


### Imported extension entries

Pi JSONL custom entries and custom messages retain their type, optional data
and details, display flag, and ordered text/image content in the native journal.
Imported custom messages remain model context and support branch-local context
edits. RPC session entries keep the original Pi representation without
duplicating the converted journal records. Codemode store entries also continue
to restore their branch-local state.
Legacy `custom` and `hookMessage` message records likewise retain their display
metadata and enter model context without being rendered as user prompts.
Imported message-form branch summaries use Pi's summary context framing while
retaining their original RPC representation and branch reference.
When checkout or a branch summary inherits a valid SDK-cycled selection,
Workbench restores its recorded thinking level and emits it as a
`thinking_level_change` entry in RPC history and Pi-format JSONL exports.
Missing or malformed bindings use the branch default on restore and emit
`off` in RPC history and Pi-format exports.
Message-form compaction summaries are displayed as summaries and framed for
model context without performing another compaction or removing earlier entries.

Imported failed or aborted assistant messages retain their original transcript
and failure status. Incomplete tool calls in those messages are not executed,
and their partial output is excluded from subsequent model requests, matching
Pi's treatment of unsuccessful responses.

### Reported session cost checkpoint

Model metadata can retain an optional USD total, preserving old journals that
omit it. Pi imports preserve the reported total for assistant and tool-result
messages, standalone usage, compaction and branch summaries. Session statistics
sum each measured request once across all branches and exclude duplicate
imported usage completions before or after their tool result. When a Pi
source supplies only cost components, statistics recover their sum after
verifying the conversion against that source with the same duplicate filter.
Other verified costs remain in the subtotal. Missing prices,
invalid negative prices or unconfirmed usage keep the total unknown. An empty
session has zero recorded cost.

Tests verify reported costs across branches and compaction, file reopening,
missing costs and invalid costs. The same fixture returns USD 0.9375 from both
the pinned Pi statistics implementation and the native RPC. The complete
workspace tests and all-target Clippy pass. Provider price
catalogs, automatic native pricing and detailed cost provenance remain open.

### Imported session names

Session and owned SDK name reads trim ECMAScript whitespace from the latest
stored name, as Pi does, including names imported from external JSONL. A
whitespace-only name clears the title. The latest imported Pi `session_info`
also clears the title when it omits `name`, even after checkout to an earlier
branch. Native working-directory updates leave the title in place. Name reads
preserve internal line breaks and leave the journal intact.
[Pinned Pi session name lookup](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/session-manager.ts#L1339-L1350)

### SDK model-facing tool selection

An owned Rust session exposes `active_tool_names` and `set_active_tools` for
the configured model-facing tool selection. Native branch checkpoints preserve
their recorded loadout. The runtime intersects that loadout with the selected
registry tools and uses current schemas. A selected tool can therefore be absent
from a request on a restored branch. Request-time registry hooks can also
change the advertised list.

The setter requires mutable ownership and an available journal, so hosts apply
it to future runs. Pi can apply a selection on the next turn of an active run.
Native registry validation rejects unknown names without replacing the previous
selection. Native nested orchestration can call registered tools regardless of
selection. In Pi, inactive callable tools must have `codemode` or `deferred`
exposure.

### SDK queued input inspection

Pi exposes the pending steering and follow-up text and each queue's delivery
mode. The Rust SDK exposes `AgentSession::queue_snapshot` and
`SessionControl::queue_snapshot`, returning the selected branch's committed
IDs, kinds, text and images alongside both queue modes. A cloned control reads
the snapshot during a model response or an extension callback, even while the
owner holds the journal. Inputs waiting in the control channel appear when
committed. The individual owned queue accessors also remain available.

Clearing through idle `AgentSession::clear_queued_inputs` or active
`SessionControl::clear_queued_inputs` publishes `SessionEvent::QueueUpdated`
with empty steering and follow-up lists after the clear record, if one was
needed. A successful clear publishes the snapshot even when the queue was
already empty. A failed journal write publishes no clear update. This follows
[Pi's clear-then-notify order](https://github.com/earendil-works/pi/blob/4fcd17e92adaf1595e206768dbbd2904b1147595/packages/coding-agent/src/core/agent-session.ts#L2627-L2640).

### SDK statistics checkpoint

`Session::statistics` and `AgentSession::statistics` expose the same typed,
serializable totals used by RPC, including session identity. The aggregation
lives in the core crate so embedded clients and the workbench share it.
`Session::context_usage` accepts a known window; the owned SDK's asynchronous
`context_usage` resolves an explicit window or queries the model with a timeout.

SDK tests cover measured usage and cost, session identity, fork totals,
post-compaction unknown context, explicit-window precedence, provider discovery,
closed sessions and discovery timeouts. Existing RPC statistics and cost checks,
the complete workspace tests and all-target Clippy also pass. Additional resource/model/auth factories
and the other SDK equivalents remain open.

### Live RPC session snapshots checkpoint

State, messages, statistics, entries, tree, fork candidates and last-assistant
queries can read an active run. The backend publishes committed records to an
independent snapshot, so these queries do not acquire its journal lock. Snapshot
responses are correlated and finish before a following request can replace the
worker. State responses include session identity, message count and queued-input
count while the model runs.

`Session::snapshot` reads a bounded complete-record prefix without creating,
repairing or changing its source. Normal writable opening still repairs an
incomplete tail. `Session::current_messages` exposes current projection including
pending tool calls; the settled-history API retains its existing checks.

Core tests cover incomplete tails, malformed and missing files, preservation of
writer locks on Unix and pending-tool projection. Platform file-lock rules still
apply to direct file snapshots; active RPC reads use the backend snapshot.

A loopback RPC check keeps the model response pending, queries all seven read
operations, then repeats message/statistics/tree reads while a shell tool runs.
It verifies pending calls are visible and final results appear after completion.
Existing cost, statistics, retry and command-discovery RPC checks also pass,
along with the full workspace tests and all-target Clippy.

### In-flight MCP catalog checkpoint

The agent can refresh its registry and system prompt at model-request boundaries
and refresh again before tool dispatch. The local MCP host re-lists definitions
on the established connection, atomically replaces the server extensions and
search index, and reapplies tool selection and exposure settings. This polling
also detects changes from servers that do not deliver list-change notifications.

Added tools and changed schemas are available within the same run. Removed tools
are rejected before dispatch, even when a model response was based on the older
catalog. If a refreshed schema makes a previously advertised tool ineligible,
dispatch skips stale direct calls from that response. The tool stays registered
under its original name for Codemode and keeps its existing connection.
Read-only child profiles retain their fixed capability set and do not
inherit the refresher. Refresh waits obey model timeouts and cancellation.

Core tests cover same-run advertising and dispatch updates, removal between
request and dispatch, fixed read-only profiles and cancellation. Interactive
OAuth upgrades for typed 403 scope challenges are described above;
push-notification optimization remains open.

Loopback runs verify a direct tool replacement, a same-name schema change,
explicit exclusion of an added tool, and deferred discovery of a replacement
within one turn. Each run uses one MCP initialization. Existing codemode,
resource-template, prompt, authentication-header and redaction checks also pass.

The full workspace tests and all-target Clippy pass. Cancellation after a model
response also settles its unstarted tool operations before returning.

### Parent-session provenance checkpoint

RPC `new_session` retains its optional `parentSession` path in durable native
metadata. A parent reference does not add conversation messages or read or
modify the referenced file. Invalid field types are rejected before the active
session changes. New sessions without a parent remain independent.

The core exposes `parent_session` and `set_parent_session`, native JSONL export
and snapshots retain the reference, local summaries include it, and upstream
Pi header imports preserve `parentSession`. Tests cover reopening/export,
invalid RPC input, unlinked sessions and old imports without parent metadata.
A CLI RPC smoke check covers creation and persistence through normal commands.

CLI, terminal and RPC fork/clone operations record their immediate source as the
parent, replacing inherited ancestry metadata when a child is forked again.
This preserves the copied conversation while retaining the correct origin path.

Selected-branch forks resolve labels across the source journal, including
updates and clears made on other branches, and retain the latest label timestamp.
Imported Pi label entries are removed from the copied path and retained labels
are recreated; compaction boundaries and retained record metadata are remapped.
New Pi imports record conversion provenance. A native journal ID for an
imported Pi model change selects the verified converted position in checkout,
tree navigation, and at-entry forks. Forking rejects ambiguous legacy ownership
or inconsistent provenance when it cannot safely reconstruct the selected history.
Provenance replay also rejects a source that branches before its parent source's
conversion completes, or declares a conflicting existing Pi parent. Genuine
orphans and parents removed when forking labels remain supported.
Interactive and startup branch forks retain imported conversion provenance and
compaction metadata when saving and reopening the fork.

### Session-name validation checkpoint

CLI `--name`, the native `name` command and RPC `set_session_name` reject empty
or whitespace-only names before changing the journal. RPC startup now applies
`--name`, matching the other execution modes. Shared core normalization collapses
runs of CR/LF to one space and trims ECMAScript whitespace, including the BOM,
while preserving U+0085. The SDK can still clear a name explicitly.

The pinned reference's in-memory session manager confirms the normalization
cases. Tests cover rejected inputs leaving existing records unchanged, Unicode
names, line-break handling, explicit clearing and reopened sessions. A CLI/RPC
smoke check verifies startup naming, error responses and a subsequent valid rename.

### Empty-label compatibility checkpoint

Empty label strings now clear the bookmark through the core, SDK and CLI paths,
matching Pi. The label projection also treats empty strings in previously saved
or imported records as removals. Whitespace-only labels retain their content,
as in the reference. Invalid targets leave the journal unchanged.

Core tests cover writes, replay of legacy empty-string entries and invalid
targets. The pinned reference confirms empty versus whitespace label behavior.

A CLI/RPC smoke check verifies removal and whitespace labels in the session tree.
The full workspace tests and all-target Clippy pass.

### Durable history timestamps checkpoint

New native journal entries carry UTC timestamps with millisecond precision.
Previously saved records without timestamps still load without synthesized
dates. Pi imports preserve source timestamps, including absent timestamps,
and JSONL export and snapshots retain them. Forks timestamp their new session
header while preserving the copied history's original timestamps.

RPC tree nodes expose `labelTimestamp` when the latest nonempty label has a known
timestamp. Clearing a label removes it, and an undated label update does not
reuse a previous change's timestamp. Core and importer tests cover these cases.

A CLI/RPC check verifies persisted UTC timestamps and label timestamp removal.
The full workspace tests and all-target Clippy pass.

### Session discovery ordering checkpoint

Resume candidates are sorted by the latest user/assistant activity rather than
file modification time. Pi imports honor the message's numeric timestamp before
the enclosing entry timestamp. Metadata-only changes do not reorder a session.
When conversation times are absent, discovery falls back to the session header
and then the file modification time.

`--continue` follows the reference's separate rule: use the most recently
modified valid session belonging to the current working directory. Newer files
from other workspaces and malformed journals are skipped. Tests cover both
ordering rules, imported message timestamps and metadata updates. A CLI smoke
check verifies continuation in a shared session directory. Full workspace tests
and all-target Clippy pass.

### Resume transcript search checkpoint

The resume picker searches session names, IDs, working directories and all
user/assistant text across saved branches. Space-separated tokens must all
match. Quoted phrases normalize whitespace. `re:` queries use a case-insensitive
native regular-expression engine with a bounded backtracking limit, including
lookaround support. Invalid expressions produce no matches. Remaining JavaScript
regular-expression edge compatibility has not been declared complete. In
patterns without bracket expressions or explicit native dotall flags, `.`
excludes JavaScript's four line terminators in both regex engines. JavaScript
UTF-16 code-unit matching for supplementary characters remains different.
In patterns without bracket expressions that the linear regex engine accepts,
`\d`, `\D`, `\w`, `\W`, `\b`, and `\B` use JavaScript's ASCII classes
and word boundaries. Single-shorthand bracket expressions such as `[\d]`,
`[^\w]`, and `[\D]` also use those ASCII classes, including their negations;
shorthands outside complex brackets are translated independently by the linear
engine. Patterns without brackets or word boundaries that require
lookaround or backreferences use ASCII digit and word shorthand classes in the
bounded engine. Advanced patterns with brackets or word boundaries retain the
engine's previous Unicode classes and boundaries. Mixed bracket expressions and
other Unicode case folding differences remain open. The native engine matches
Unicode scalar values rather than JavaScript's non-Unicode UTF-16 code units:
for example, `^[\D]$` matches an emoji natively but not in Pi.

Name and working-directory fields support Pi's fuzzy alignment and letter/digit
swap. Message text and IDs use literal matching. Relevance sorting uses the same
match tiers and alignment scores, preserving recent order for ties. Lowercase
transcript text is cached and phrase normalization is lazy.

Workspace filtering now checks the session's recorded working directory,
including when multiple workspaces share a session directory. Session titles
use the first saved user message when no name exists. Tests compare reference
queries and scores and cover field boundaries, phrases, invalid expressions,
Unicode and shared-directory filtering. A real PTY check searches transcript
text, opens the selected session and verifies terminal restoration. Full
workspace tests and all-target Clippy pass.

### Threaded resume selector checkpoint

The resume picker defaults to parent-session groups and cycles through threaded,
recent and relevance order. Groups and siblings follow their newest descendant's
activity. Thread branches show the parent/child relationship. Search switches to
a flat relevance-sorted list in threaded mode, while recent mode preserves the
incoming order. Scope and named-only filters apply before grouping.

Missing or filtered-out parents leave their children visible as roots. Cyclic
parent references are broken for presentation without modifying stored history.
Tests cover grouping, descendant ordering, filters, search flattening and sort
cycling. PTY checks verify branch rendering and all three modes, and repeat the
transcript-search/open-session check. Full workspace tests and all-target Clippy
pass.

### Resume row presentation checkpoint

Resume rows now show message count and relative activity age, right-aligned
beside the session title. Long titles truncate by grapheme and display width,
including Japanese and combining characters. Control characters in titles
become spaces. The current session uses the accent color, named sessions use
the warning color, and selected titles are bold.

All-workspace view includes the working directory; the path toggle adds the
session file path. Home prefixes shorten to `~`. The list keeps the selected
row near its center and shows position when scrolling. Empty local results
suggest switching scope with Tab. Tests cover alignment, Unicode truncation and
the reference age units; real PTY search and threaded-selector checks pass.

Full workspace tests and all-target Clippy pass.

### Read boundary checkpoint

A final newline no longer consumes the 2,000-line truncation allowance. An
explicit 2,000-line request still reports the remaining final empty line, while
an unrestricted read or 2,001-line request preserves the complete content.
The line/byte boundary uses the reference's continuation classification.

Oversized-line guidance now uses the original requested path, the reference
KB/MB size formatting and the same bounded shell-read suggestion. Streaming
line counting and bounded retained buffers remain in use. Four normal CLI tool
calls compare their model-visible output exactly against the pinned reference,
covering terminal newlines, explicit limits, oversized lines and combined
line/byte limits. Regression tests cover the same boundaries.

Full workspace tests and all-target Clippy pass.

### Streaming UTF-8 read checkpoint

The text reader now counts decoded UTF-8 bytes throughout a line, including
replacement bytes beyond the retained prefix. The decoder preserves BOMs and
handles code points and malformed subsequences spanning read-buffer boundaries.
Displayed text remains bounded, and an oversized line's full decoded size is
reported. Size rounding follows Pi's one-decimal KB/MB values at half ties.

CLI tool calls compare exactly with the pinned reference for malformed input,
BOMs, split and incomplete sequences, offset continuation and rounding, as well
as the earlier newline and truncation boundaries. Focused tests exercise a
small streaming buffer and verify the complete decoded byte count.

Full workspace tests and all-target Clippy pass.

### Missing read path diagnostics

An unrestricted local `read` of a missing path now reports the resolved path
in Pi's `ENOENT: no such file or directory, access '…'` diagnostic. This also
identifies the requested file when a parent directory is missing. On Unix, a
non-directory parent reports Pi's `ENOTDIR` access diagnostic with the requested
path. An inaccessible file or parent reports the requested path in Pi's
`EACCES` access diagnostic. Other I/O errors and restricted workspace path
checks retain their existing behavior. A directory read reports Pi's Unix
`EISDIR` diagnostic, and an out-of-range offset preserves Pi's message without
a configuration-error prefix.

### Write and edit result checkpoint

The model-facing `write` and `edit` success messages now match Pi and preserve
the requested path spelling. On Unix, unrestricted local `edit` checks read and
write access before replacing the file and reports Pi's `EACCES` diagnostic.
On Windows, a read-only file attribute is rejected before matching edits.
As with Pi, this check does not prevent external permission or pathname changes
afterward. The edit result journals its bounded unified patch
and first changed line separately from model-facing text. The terminal uses
that patch for its diff presentation, and programmatic text callers receive the
success text. Successful imported text results preserve their original details.

The native `SucceededWithDetails` outcome serializes details durably while
excluding them from the model conversation. The existing tool output limit
also applies to the serialized detail payload. Native edits retain their
existing file mutation locking, atomic replacement and line-ending behavior.

A normal CLI write/edit round trip verifies exact success text, changed bytes,
first changed line and patch against the pinned reference for a BOM/CRLF file.
The patch remains outside the subsequent model request. Remaining display and
patch edge cases are tracked under local tools and terminal parity.

Workspace tests, the imported-details regression and all-target Clippy pass.

### Numbered edit diff checkpoint

Native edit results preserve a numbered display diff alongside the unified
patch. Unified hunk headers use Pi's explicit line counts, including for a
single line and zero-length ranges. Both edit diff formats use Pi's line
alignment, including its choice between repeated lines. Large or difficult edit
comparisons that exceed the alignment search budget use the existing native
diff algorithm. The display diff uses old-file numbers for
deletions and context, new-file numbers for insertions, and four context lines
on either side of a change. Omitted ranges appear as ellipses. The terminal prefers the numbered
diff, preserves each line’s original gutter (including empty line numbers),
and uses the existing word highlighting for single-line changes. Added, removed
and context rows use the corresponding Pi theme roles. Numbered rows wrap at
word and CJK grapheme boundaries, with the diff coloring and inverse highlights
carried into subsequent rows. Long words split at grapheme boundaries.
Previously stored unified patches still render through the existing path.
Both diff formats exclude the original file's preserved UTF-8 BOM and retain
any leading U+FEFF inserted by the replacement. A local edit regression
checks the numbered diff, patch, first changed line, and written CRLF bytes
for files with and without an original BOM.

The CLI comparison checks exact numbered and unified diffs for two separate
changes in a BOM/CRLF file. A PTY check reopens the journal, renders the numbered
diff and expands the later hunk.

Workspace tests, the numbered-rendering regression and all-target Clippy pass.

### Edit diagnostics checkpoint

Missing, duplicate, overlapping, empty and unchanged replacements report the
requested path and the applicable original edit indices. Duplicate diagnostics
count every non-overlapping match in normalized text. A failed lookup is reported
before an occurrence check. The batch switches to fuzzy matching when at least
one target requires it and matches. Whitespace-only targets require an exact
match.

The local CLI compares the diagnostic text with Pi inside the native tool
failure envelope and verifies rejection before file writes.

The nine-case CLI comparison, successful edit regression, workspace tests and
all-target Clippy pass.

### CLI short aliases checkpoint

The CLI accepts Pi's `-v`, `-nt`, `-nbt`, `-xt`, `-ne`, `-ns`, `-np`, `-nc`,
`-a` and `-na` forms plus `--approve` and `--no-approve`. Approval uses the native
trust controls and their conflict validation. Version output is shared with
`--version` and `-V`.

Upstream [main.ts](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/src/main.ts)
prints the package version from [config.ts](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/src/config.ts).
pi-rs adds `+dev.<12 hex digits>` to the CLI version for Git builds whose
commit lacks the matching `vX.Y.Z` tag. The hash is captured at build time.
Tagged releases and archives without Git metadata use the package version.
The terminal, changelog and protocol version fields keep their existing values.

The [release procedure](releasing.md) follows upstream
[release.mjs](https://github.com/earendil-works/pi/blob/main/scripts/release.mjs)
and [sync-versions.js](https://github.com/earendil-works/pi/blob/main/scripts/sync-versions.js)
for version selection, coordinated dependency updates and changelog rotation.
pi-rs includes the release commit in the change pull request and tags the
merged commit after verifying its release files, so protected `main` needs no
separate release pull request.

Multi-character aliases are recognized at option positions before native
argument parsing. At the top level, built-in and extension flags can follow or
appear between prompt arguments. Use `--` before prompt arguments that look
like flags. Option values and prompt arguments retain their original spelling.
Tests cover clustered short options, nested command options and literal values. A real CLI check
verifies tool filtering, resource discovery, approval and the literal prompt
delivered to a loopback model.

Workspace tests and all-target Clippy pass.

### Qualified Ollama model selection checkpoint

`--provider ollama` selects the existing Ollama adapter and validates the
provider name. The provider travels through runtime creation, discovery, the
RPC model response and worker startup. Model references accept the
`ollama/` qualifier in CLI selection, model scopes, listing filters and the
terminal model command. Other namespaces remain part of the model ID.

An available catalog gives literal model tags priority over thinking suffixes.
Direct startup without a catalog uses the existing suffix syntax and makes no
discovery request. Resolved IDs are passed literally to the hidden worker, so
a tag or namespace is interpreted only once. When changing workspaces,
a transient Ollama discovery failure, including a disconnect before headers
or during the response body, can preserve scoped IDs from the latest successful
list for the same endpoint, connection profile, and proxy setting. A new
session in the same workspace rebuilds its scope from the latest successful
list, including lists fetched through RPC. A proxy change during a session
switch triggers fresh discovery for scoped Ollama models even in the same
directory and after an initial lookup failure. This also applies when the
route's authentication settings prevent catalog caching. If discovery triggered
by this proxy change alone fails, the next switch in the same directory retries
only Ollama. Scoped RPC cycling uses the resolved scope without fetching a
model list. It can query native thinking capabilities through `/api/ps`.
An authentication failure during workspace discovery discards the prior list.
A successful response replaces it, including an empty model list. Older results
cannot restore discarded IDs.

CLI and RPC loopback checks cover provider validation, qualified discovery,
thinking suffixes, and literal tagged IDs through a worker. Workspace tests
and all-target Clippy pass.

### Model scope resolution checkpoint

Startup uses `enabledModels` when a CLI model scope is absent. CLI scope
patterns take precedence. Exact catalog IDs beat partial matching, including
literal brackets and thinking-like tags. A partial ID selects the latest
matching alias before dated versions. Globs can match both bare and qualified
IDs, respect slash boundaries, and retain all matches in catalog order.

Model cycling leaves the current selection intact for lists with fewer than
two choices. If the current model is outside the list, forward and backward
cycling start from the first slot, as in Pi.

The Rust SDK exposes the active branch's effective level with
`AgentSession::thinking_level()`, matching Pi's `AgentSession.thinkingLevel`.
It checks the session's exact registered client binding before reporting the
selection and uses `off` when the branch has no explicit level.
`AgentSession::thinking_options(&catalog)` also returns the active model's
reasoning flag and display choices, following Pi's
[session methods](https://github.com/earendil-works/pi/blob/c37506648fd2a4327296e577ec7b4fd19d173840/packages/coding-agent/src/core/agent-session.ts#L2899-L2913)
and [default levels](https://github.com/earendil-works/pi/blob/c37506648fd2a4327296e577ec7b4fd19d173840/packages/ai/src/models.ts#L1312-L1325).
Native hosts can supply their own ordered list, including an empty list,
which takes precedence. Missing reasoning metadata remains unknown. Only
the exact provider and model from the supplied snapshot can supply choices.
Display defaults leave the catalog and explicit client binding policy unchanged.
The SDK also supports standalone thinking changes on the active
provider-qualified model. Hosts supply the ordered capabilities, clamp policy,
and an explicitly identified client. An effective change journals the exact
binding and emits the thinking selection hook. Like Pi's
`thinking_level_changed`, the dedicated Rust SDK subscription publishes the
committed effective level before selection hooks, including on model switches
that change the level. Native journals preserve a binding ID so hosts can
restore distinct clients for repeated selections at the same level. The SDK
leaves global defaults to the host. Native RPC retains its host-managed
capability and provider resolution.
[Pi thinking-level change notification](https://github.com/earendil-works/pi/blob/9fc4b72cf86c6892f46a59965e93e4f67f563bfd/packages/coding-agent/src/core/agent-session.ts#L2858-L2879)

Native RPC clamps thinking to the selected model's supported levels. A
non-reasoning model supports only `off`. If clamping leaves the effective
level unchanged, no thinking selection callback is queued. Native RPC
acknowledges an effective change after queueing its extension notification,
including during streaming. Native selection callbacks run in
mutation order, so a subsequent model callback waits for earlier thinking
callbacks. The model notification's 15-second completion guard starts on
dispatch, and the lifecycle runner's shorter callback budget still applies.
Expiry reports an RPC error even though the selection is already committed. Normal shutdown and session replacement allow up to 15 seconds for
accepted notifications to drain before the shutdown hook. Interruption or
drain expiry cancels the remaining notifications and reports why. Pi starts
the thinking notification before the model notification and allows
asynchronous extension handlers to overlap.
[Pinned Pi thinking-level implementation](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/agent-session.ts#L2782-L2857)

Scope diagnostics warn about unmatched patterns and invalid thinking suffixes.
The resolver keeps valid candidates and falls back to normal model selection
when every pattern misses. Pattern order and the first occurrence of each
model determine cycling order and thinking settings. Listing filters match
multiple whitespace- or slash-separated terms against provider and ID.

Catalog-backed model references share the partial resolver. Direct startup
uses the literal/suffix fallback when it has no catalog. The available
catalog currently comes from the configured Ollama-compatible endpoint.

The pinned reference comparison, CLI/RPC checks, workspace tests and all-target
Clippy pass.

### Ollama model catalog presentation checkpoint

`--list-models` uses Pi's provider, model, context, max-out, thinking and images
columns. Native Ollama metadata supplies the architecture context limit and
capability flags. A running context window provides a fallback for loaded models.
Unavailable values, including max output when it is unreported, display as `?`.
JSON listing and RPC model discovery expose known fields and retain model IDs.

The adapter confirms native service metadata through `/api/ps` before looking
up selected rows through `/api/show`. Metadata calls share a two-second bound
after that probe and use bounded response buffers. A compatible relay can
return its existing ID-only catalog. Scoped discovery only looks up selected
models. [Ollama show-model details](https://docs.ollama.com/api-reference/show-model-details)

Loopback checks cover table, JSON and RPC output, unknown values, native
metadata fallback, search misses and authorization forwarding. Local Ollama
listing verifies both installed Qwen models. Full workspace tests and all-target
Clippy pass.

### Model-aware thinking controls checkpoint

Ollama discovery reads the advertised `thinking.values` alongside capability
flags. Boolean controls appear as `off` and `high`, and advertised names are
available in the terminal and RPC. Models reporting only `off` skip cycling.
An explicit null in `thinkingLevelMap` excludes that level, including
`off` for models that require reasoning. The terminal shows the new level
after cycling or reports that the model does not support thinking.
Explicit selections clamp to the next supported higher standard level, then
the nearest lower one, as in Pi. Services without level metadata use the
standard fallback menu. The provider chooses its default when no level is
requested. [Ollama thinking controls](https://docs.ollama.com/capabilities/thinking)

The selected model's metadata is reused by the frontend. A resolved named
level reaches the worker and request without the legacy effort remapping.
The CLI accepts the standard thinking flags; the terminal and RPC accept
additional advertised names.

Loopback checks cover toggle, off-only and named controls, model switches,
clamping and worker transmission. A real PTY check with local Qwen verifies
the available levels, selection persistence and terminal restoration.
Workspace tests and all-target Clippy pass.

### Google thinking budgets checkpoint

Gemini 2.5 token-budget thinking uses Pi's model-specific defaults or the
selected `thinkingBudgets` setting, independently of `maxOutputTokens`.
Turning thinking off sends a zero budget when the model supports it. For a
discrete-level model that cannot disable thinking, an omitted level uses its
lowest supported mapped level without requesting thought output. Model
thinking-level mappings are resolved before selecting a budget or discrete
Google effort, including MINIMAL for Pro models. Bundled Google models retain
Pi v1.5.0 thinking maps, including unsupported levels and disabled fallbacks.
Configured reasoning models outside known families use the selected budget, or
-1 for an enabled level and zero when disabled. The configured budgets also enter
the protected request identity, so changing them invalidates a prior context
estimate. A loopback fixture checks the configured budget on the actual request;
live Google service limits and acceptance have not been verified.

### Terminal session navigation checkpoint

With an empty draft, two interrupts within 500 ms open the session tree by
default. The `doubleEscapeAction` setting selects the tree, the fork picker,
or no action. During a running request the interrupt still cancels it. An idle
interrupt clears an unsubmitted shell command.

The tree opens with `treeFilterMode` and supports the reference's direct filter
bindings and forward/backward cycling. Its filters separate user messages,
tool results, labeled records and bookkeeping. When a filter hides the current
selection, the picker selects its nearest visible ancestor when available.
Both defaults can be changed in `/settings`. The native `all` view includes
journal bookkeeping. A PTY fixture exercised all three interrupt settings,
filter shortcuts and settings persistence, and the existing branch navigation
fixture verified folding, label editing, checkout and terminal restoration.

### Standalone package resource picker

`pi config` opens the terminal picker for configured package resources in the
active agent profile. It groups resources by package and kind, including
disabled resources. Typing filters the list by name, package, kind, or path.
When packages share a resource file, including through symbolic links, the picker
shows the declaration that wins at startup. Theme edits apply to every path in
that package that resolves to the selected theme. A disabled top-level theme
still takes precedence over lower-priority aliases. The picker uses the configured
theme in startup resource order and the configured selection keys. Space or
Enter writes an individual package filter immediately. Escape or Ctrl+C closes
the picker. Upstream uses a fixed minimum list height. The native compact view
puts the package on each resource row. The selected row carries its package
context at every height. The picker asks for a resize or a narrower search
when clipped labels would make an edit ambiguous.

With project trust, Tab switches scope and `pi config --local` starts in
project scope. Project overrides cycle through inherited, load, and unload.
The cycle uses the first remaining declaration in startup order after removing
the individual override. This includes other project packages and directly
registered global extensions. The selected resource keeps focus by kind and
resolved path when its winning package changes and it still matches the search. A project
delta uses the last matching pattern, including a glob after an exact selector.
The picker shows the resulting load state and identifies when a project filter
applies to the package as a whole. Upstream also loads resources using the last
match in a delta, while its picker derives the override marker from exact
entries. Autoloading declarations use
the include, exclude, force-include, and force-exclude stages in both hosts.
Returning to inherited removes the individual override. An empty override-only
project entry is removed unless it shadows an earlier declaration of the same
source. An empty allowlist remains the inherited baseline
for individual resources in that declaration, keeping siblings and future
resources disabled when the last exact override is removed. Upstream can remove
the filter property in that case, enabling the other resources. `--approve` and
`--no-approve` apply to this invocation and leave the saved trust decision alone.

The native picker inspects local directories and installed package caches.
Package installation and updates remain explicit operations. The picker opens
before session or model setup and requires terminal stdin and stdout.
Standalone resource paths are managed through settings. The picker follows
native package manifest and executable rules, including theme-only discovery
from explicit Pi `package.json` resource lists. Single-file native extensions
bypass package filters, as direct local files do upstream. An earlier package
declaration can still claim that path. Global mode writes the active profile's
`packages` array. Project mode writes the approved workspace's
`.pi/settings.json` package filters. The picker refuses to save through a symbolic link at
`settings.json` or its lock path and displays an error. Upstream writes
through a linked settings file. Filters for Cargo-built extensions use the
native exact selectors `+cargo-bin:<filename>` and `-cargo-bin:<filename>`,
which remain valid across installation generations, including when a local
package contains the active profile's cache.
[Pi config entry point](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/package-manager-cli.ts#L971-L1053)
· [Pi resource selector](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/modes/interactive/components/config-selector.ts)

### Offline startup and native package update checkpoint

Native bare `pi update` and `pi update --extensions` reconcile configured
packages. `pi update <source>` updates a single source. Upstream bare
`pi update` targets the Pi installation and skips extension updates.
Its global `selfUpdateCommand` setting and `PI_SELF_UPDATE_COMMAND`
environment variable customize the JavaScript installation step.
Install or update the pi-rs binary through its original installation method.
The upstream preservation of a Bun launcher shebang applies to its JavaScript
install and has no native launcher to update.

Shared settings can contain Pi's legacy `enableInstallTelemetry` and the
analytics metadata keys `enableAnalytics` and `trackingId`. pi-rs preserves
these fields and keeps changelog state local. Explicit model diagnostics,
OAuth, and package downloads follow their own configuration.

`--offline` and `PI_OFFLINE=1` suppress automatic Cargo registry and Git package downloads,
including refreshes of temporary packages, and reuse the installed resources.
Uncached remote packages are skipped with a diagnostic.
A transient Git source pinned to a commit reuses its cached checkout when
HEAD matches the pin. An initial install accepts an abbreviated commit within
the cloned history. Local packages can
build with Cargo's offline dependency resolution.

Offline startup also skips automatic model catalog and capability probes for a
remote endpoint. Loopback Ollama discovery, explicit model listing and model
requests remain available. Remote wildcard model scopes fall back when a
catalog is unavailable.

A fixture verified the update flag, cached Git resource loading and skipped
uncached installations with a sentinel Git executable. It also verified RPC
startup without a remote catalog and model listing against local Ollama.

Interactive startup with a configured model scope resolves its initial model
scope from locally known catalogs and refreshes live provider catalogs in the
background after the terminal is ready, matching upstream
[interactive mode](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/modes/interactive/interactive-mode.ts)
and its
[model catalog refresh](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/modes/interactive/model-catalog-refresh.ts).
When local catalogs cannot resolve the scope, or the route needs a relay
catalog, startup keeps the synchronous live lookup.

The tree's copy binding copies the full selected text and keeps the tree open.
Shell entries copy their command, and structured tool results copy their text
blocks. Selecting the current head is a no-op. A PTY fixture exercised full
Unicode clipboard text.

The fork picker lists original nonempty user text from all journal branches
in journal order and preselects the last entry. Empty and image-only inputs
are omitted from the picker.
Selecting an entry forks immediately before it and restores its original text
and images in the editor. Explicit numeric `/fork` IDs can still select native
user records, including image-only inputs. Imported picker entries use the
journal ID of the source entry.

### Branch summary checkpoint

Pi exposes `abortBranchSummary()` for the tree preparation hook and branch
summarization. Native hosts can use `SessionControl::abort_branch_summary()`
while the owned session navigates the tree. It targets preparation up to the
commit boundary. The SDK reports cancellation as `Error::Cancelled` and
retains the selected branch and any extension writes already committed.
[Upstream cancellation and navigation](https://github.com/earendil-works/pi/blob/8d3d0b452c1f4fabe4bdd277df1a5dc616523fc2/packages/coding-agent/src/core/agent-session.ts#L4269-L4396)

Selecting a different tree position offers checkout without a summary, model
summarization, or summarization with custom instructions. The
`branchSummary.skipPrompt` setting selects direct checkout, and
`branchSummary.reserveTokens` controls context reserved for the summary request.
The request uses only the abandoned part of the conversation, has no tools,
and honors cancellation, agent retry settings and the configured output budget.

A single journal record attaches the completed summary at the chosen position.
It preserves the abandoned branch and does not replace retained context.
Cancelled or failed requests leave the original position active. Summaries
survive reopening, branch cloning, Pi JSONL import and HTML export. Read
and modified paths are sorted and deduplicated, including paths from prior
summaries and nested native tool calls. Native extension hooks for tree
navigation remain separate parity work.

A loopback model and PTY verified custom instructions, common-ancestor
exclusion, a tool-free request, atomic attachment, cancellation and terminal
restoration. A second fixture covers a retryable HTTP 503 and cumulative file
metadata. The journal test checks the summary's parent and branch replay.

### Interactive model scope checkpoint

`/scoped-models` opens the available provider catalogs and lets the user search,
toggle and reorder the models used by Ctrl+P. Enter toggles a model. Ctrl+A
and Ctrl+X operate on the current search results, and Ctrl+P within the picker
toggles the provider. Changes apply immediately for the running session. Ctrl+S
persists the ordered selection in `enabledModels`.

The PTY fixture verified that changing the scope leaves the settings file
alone until saving, preserves the chosen order for cycling, and selects the
first configured model after restarting. The native picker lists models present
in the available catalog. Pi can also show configured entries that have no
catalog match.

### Startup visibility checkpoint

`quietStartup: true` suppresses the terminal startup header and key hints.
`"header"` keeps them and suppresses the model scope details. `--verbose`
restores both. The fullscreen layout reuses the header row when quiet startup
is enabled. A PTY fixture covers all three settings and the flag override in
fullscreen and regular modes.

### Native Anthropic provider checkpoint

An Anthropic fallback marker before output is accepted; a fallback after any
text, thinking, or tool block fails the attempt, as in Pi.

`--provider anthropic` or an `anthropic/<model>` reference selects the native
Messages API. The standard endpoint reads `ANTHROPIC_API_KEY`. An explicit
`--api-key` or host-provided model token can be used with a custom endpoint.
The token is excluded from output and session records. One provider is
selected per invocation.

The Rust adapter supports paginated catalog discovery, reported context
and output limits, image inputs, text and tool-call streaming, tool results
and cache-aware token usage. It translates request and stream errors into
the existing agent error categories. The journal records the selected
provider separately from the model ID and accepts older records.

Structured Anthropic tool results send images as Messages API image blocks.
For errors, the result remains text and the captioned images follow all tool
results in that user turn. The native tool-result text envelope is retained,
with attached image data represented by a placeholder. Plain-text results
and results with invalid supported image data keep their original bytes.
Request fixtures covered successful and
failed results, system-update ordering, and image budgets. Live authenticated
tool-image requests were unverified.

A loopback fixture verified pagination, authentication, image input, a real
native read tool round trip, usage and RPC. Live account sign-in and provider switching within a running session remain open.

### Anthropic thinking checkpoint

Claude models that disallow temperature in the Pi 1.6 Messages catalog omit a
configured temperature in native requests. A published Pi fixture verified
all seven marked models and an older Claude model that accepts temperature.

Budgeted Anthropic Messages requests use Pi's interleaved-thinking beta by
default. An explicit `anthropic-beta` header overrides the optional defaults,
including for OAuth. Adaptive and disabled thinking do not add the interleaved beta.
Embedders can opt out of interleaving or request omitted thinking text while
retaining its replay signature. Loopback requests verified the header and
payload. Live authenticated interleaved thinking was unverified.

Anthropic Messages uses per-reply effort for Anthropic and OpenRouter catalog
models marked `supportsMidConvoEffort`. The top-level effort stays low while
system messages set the historical and active reply
levels. Adaptive thinking drops signed blocks whose cached prefix no longer
matches. Explicit off omits effort messages and block binding on models that
can disable thinking. For models with an explicit null off mapping, an unset
level uses Pi's default high effort. Sessions retain effort and signed
thinking with route-scoped replay. RPC exposes the effort level. Native
requests include the betas required for managed effort even when a profile
provides a custom beta header. Loopback
tests exercised a level change, disabled thinking, and the default effort.
Live authenticated managed-effort requests were unverified.

The direct Anthropic catalog includes Claude Fable 5.2 from Pi v1.6.0.
The model accepts text and images, has a one-million-token context window
and a 128,000-token model output limit, and adds xhigh and max to its standard
effort levels.
Native Messages uses the catalog's Pi 1.6.0 capability flags for
mid-conversation system checkpoints and inline tool changes.
The catalog includes Pi's model-specific pricing, prompt-cache lifetimes,
and image limits. The direct Anthropic catalog uses Pi v1.6.0's ordered
server-side fallback targets for Fable 5 and Fable 5.2. Models can set or clear
`compat.allowedFallbackModels` in `models.json`. Requests omit the fallback
field for an empty list and retain the required fallback beta alongside custom
betas when candidates are present. Pi sends only the declared model ID for
each candidate to the selected endpoint. Native applies the fallback price
when the returned model ID and current provider both match a declared
candidate, and retains the requested model for continuation. A fallback after recognized response content
fails as in Pi. Loopback tests covered the beta header, target order, and
fallback billing. Live Fable 5.2 inference and server-side fallback were
unverified.

Anthropic Messages threads are used for cached session requests on the official
endpoint. Profiles can override support with `compat.supportsMessageThreads`.
The native adapter scopes an in-memory continuation to the session,
authenticated route, fixed request settings and replayed message prefix. A
continuation sends the new messages and keeps the server's system prompt and
tools. A missing, already continued, or mismatched thread retries once with
the full transcript in a new thread. A server that rejects threading receives
the full transcript without the thread field and keeps the threads beta.
After a successful resend, later requests on that session and route keep the
beta and omit the thread field. An endpoint that explicitly rejects the beta
also omits the automatically added beta on that route and session. Each
rejection gets at most one resend and records its reason before resending. Cache warming uses a full request
with the same cache and beta options without reading or updating the thread.
Summary requests use the full transcript. Replies from a fallback model do not supply continuation
state. An alias resolving to its dated release can still be continued. OAuth
continuations compare the canonical wire names for tools while keeping local
tool names in session replay. Loopback exercised creation, continuation after
an OAuth tool call, and both forms of retry. Live authenticated Anthropic
threads were unverified.

Native Anthropic streams expose individual text and thinking block boundaries,
and show redacted thinking as `[Reasoning redacted]` while retaining its opaque
payload for provider replay. Live Pi RPC thinking-start partial messages include
the redacted flag without a synthetic delta. Unlike Pi, they omit the opaque
thinking signature. Legacy model and agent observers continue to receive the
placeholder delta. RPC `get_messages` reconstructs signed Anthropic block order
from validated replay, retains the redacted flag, and omits opaque signatures
from history. For unsigned responses, validated display-layout metadata preserves
block order in RPC history, entries, and shared sessions. If layout metadata is
unavailable or does not match the message, projection falls back to aggregated text.
Unlike Pi, the native agent has separate 1 MiB cumulative budgets for reasoning
deltas and provider-supplied finalized reasoning. When the finalized budget is
exceeded, block-end notifications contain only that block's observed deltas;
the response can still complete and retain its provider replay. Provider metadata
and replay are not covered by these notification budgets.

The native Anthropic adapter reads the model's advertised thinking mode and
effort levels. It selects adaptive effort or a bounded manual thinking budget
and reports thinking progress even when the provider omits visible text.
Unsupported levels follow the shared model-aware controls.

Signed and redacted blocks are retained in the original assistant block order
for the same provider and model. Tool continuations replay those blocks along
with the tool use and result. Assistant context edits replace the original
replay with the edited block sequence, preserving signed and redacted thinking
and excluding tool calls removed by repair. Native executable context hooks
receive the portable messages and retain replay for unchanged turns.

A loopback fixture verified adaptive effort, signed and redacted block replay
through a real tool call, and replay after reopening the journal. Pi JSONL
imports also recover signed blocks from native Anthropic Messages history.
Live account verification remains separate work.

### Live provider selection checkpoint

The terminal model picker searches the available Ollama, Anthropic, and Google catalogs.
An exact, unambiguous `/model` reference selects that model. A qualified
reference checks the named provider for the ID after the slash, then for the
full literal ID. The exact lookup stays on that provider. Fuzzy queries
open the model picker with the search field filled in. A qualified query
initially highlights the best fuzzy match on that provider. Explicit
thinking suffixes and provider-qualified custom IDs with no match on the named
provider retain native direct selection. A newer model
choice supersedes pending model selection from catalog discovery.
RPC `set_model` accepts the provider and model ID. The worker reconnects for
the next prompt and keeps the current session. Reopening a session
restores the recorded provider when its connection is available and the CLI
has no explicit provider, model, or endpoint override.

`--models` and `enabledModels` accept ordered model patterns across providers,
including provider-qualified globs and per-model thinking suffixes.
`/scoped-models` edits this order, and Ctrl+P and RPC `cycle_model` follow it.
If the current model is outside the available choices, forward cycling selects
the first choice and reverse cycling selects the last, even for a single choice.
RPC returns `null` if the list is empty or its sole entry is already active.
A configured scope with zero available matches remains active for both controls.
RPC `get_available_models` returns the available catalogs independently of
the cycling scope. An explicit Qwen relay model outside that scope also
refreshes its advertised spelling on a workspace or proxy change, provided
its configured route still matches. A listing still running when its workspace or model
configuration changes is retried against the current configuration under the
same request ID. An idle session transition can wait for a pending listing
before running its `session_before_switch` hook and resolving its model
selection. RPC `abort` and `shutdown` can cancel the transition during that
wait. This includes shutdown queued behind a transition while a mode change
is being saved or during startup. If a listing answers while `get_commands`
pauses startup dispatch, a shutdown already accepted behind the switch
can still cancel it before the switch hook starts. During startup,
RPC can hold the reply until it has routed the input accepted when it observed
the listing's completion, within the startup drain boundary once that boundary
is set. Later input does not extend the wait. If a worker query such as
`get_commands` pauses input dispatch, the listing can reply before that
boundary is reached. A shutdown already queued at startup behind a switch
can still hold the listing reply beyond the drain. A preceding
`cycle_model` can already use the completed catalog. After startup, RPC
applies and answers completed listings without waiting for unread input,
including while a normal shutdown is in progress.
Explicit shutdown can exit before unfinished listings complete. When a
shutdown queued at startup cancels a switch that is waiting for the catalog,
the listing reply can remain pending until exit. Stdin EOF drains accepted
listings. RPC rejects session switches during active operations even
while a listing is pending.
Account-backed routes use configured and cached catalog data and retain
models discovered at startup. GitHub Copilot listings reread
the saved subscription or API key. Concurrent listings serialize reads and
snapshot updates, with a single 100 ms wait budget per caller.
Read-only stores use the checked configuration snapshot. On read failure they
reuse the last readable snapshot, initially the startup state. Radius checks
the current account before reusing its catalog, so a busy sign-in store can
temporarily omit the OAuth catalog. Local and API key routes retain live discovery.
Loopback tests exercised all three providers in one session and a PTY verified
provider toggling, reordering, and persistence.

User-level `models.json` supports `providers.ollama`, `providers.anthropic`, and `providers.google`
connection profiles with `baseUrl`, `api`, and `apiKey`. Profile keys can be
literal strings or refer to environment variables. The active provider's
`--endpoint` takes precedence over its profile. A runtime key stays with its
original provider and endpoint. A profile key is used only for that profile's
endpoint. Named custom providers, per-model overrides and credential
commands remain in progress.

Native `models.json` accepts the same optional UTF-8 BOM, `//` line comments,
and trailing commas as Pi. Quoted strings retain their contents. Unlike Pi’s
normalizer, native rejects bare or repeated commas in empty containers instead of
repairing malformed JSON; strict credential and granted SDK reads reject them too.

If the CLI's user-level `models.json` is malformed or unreadable, model listing
and session startup warn and use the built-in catalog. Reload uses that fallback
only when active, scoped, and original selection routes retain their endpoints,
adapters, and effective authorization. Workers check the parent profile revision
and fallback status before using its selection or inline key. Unscoped listing
ignores saved model and provider selections during fallback, while explicit
provider routes still require validation. An explicit built-in model can
override an unavailable saved provider and scope. Saved defaults and
enabled-model scopes require a confirmed route during fallback because the
discarded profile may have overridden a bundled ID. Retired saved defaults
follow the same confirmation rules.
Use `--model` to select a built-in route, or `--endpoint` to
confirm a route for a saved model even when the server has no catalog. An
unauthenticated catalog request to the selected loopback Chat Completions
endpoint can also confirm an exact ID outside the bundled catalog. Repeating a
saved provider with `--provider` alone leaves its route unconfirmed. An explicit
`--models` scope takes precedence over the saved default. Listing on an explicit
endpoint and discovery needed to resolve its scope use the ordinary endpoint-bound
credentials and offline rules. A scope already resolved against confirmed choices
skips discovery, including literal model IDs with bracket characters. Fallback
suppresses auxiliary model probes. With both
`--provider` and `--endpoint`, fallback preserves the full model namespace.
In the TUI, `/model` accepts an exact discovered or scoped model ID such as
`company/private-model` on its confirmed route. When profiles change, the TUI
rebuilds its configured catalog and retains discovered IDs whose catalog and
model routes are unchanged. Explicit provider qualification takes precedence,
followed by unambiguous literal IDs, including IDs that end in a thinking
suffix. Before parsing a thinking suffix, `/model` checks configured IDs even
with an empty picker cache. A literal ID shared by multiple providers requires
qualification.
An unmatched ID with an unknown provider prefix still triggers an error.
Credential-management commands and the host-granted SDK model file loader retain
strict file handling.
[Pi's model file loader](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/model-config.ts#L169-L199)

Loopback RPC and PTY checks switched providers in one session, verified
conversation continuity and credential isolation between the endpoints,
and reopened a session with its saved provider.

### Provider API-key authentication checkpoint

Native SDK hosts may build immutable in-memory credential snapshots keyed by exact
provider and endpoint strings. Secrets have redacted debug output; clients must be
constructed explicitly by the host, which remains responsible for endpoint and
redirect authorization. Replacing a snapshot does not revoke existing copies or
clients. Unlike Pi's auth storage, this focused API performs no file, environment,
command, OAuth, or automatic credential discovery.

Use `/login` to select a provider or `/login <provider>` to open its masked
input directly. `/logout` removes a saved key. Keys are saved atomically in
the user agent directory's `auth.json`, bound to the endpoint selected when
the key was saved. Pi-style API-key entries without an endpoint apply to the
provider's default endpoint. The runtime override takes precedence, followed
by a saved key, a matching `models.json` profile, and the provider's environment
credential. `/reload` refreshes the saved-key view.

Both terminal modes passed key masking, invalid input, cancellation, restart,
and logout checks against a loopback Anthropic endpoint. The saved file used
mode 0600 on Unix, and the transcript and terminal output excluded the key.

### Google Gemini checkpoint

Use `--provider google --model <id>` or `--model google/<id>`. Google uses
the Generate Content REST API. Its `--endpoint` or `models.json` `baseUrl`
is an API base such as `https://generativelanguage.googleapis.com/v1beta`.
The official endpoint can use `GEMINI_API_KEY`. Custom endpoints can use a
matching profile key, saved key, or explicit `--api-key`.

The direct Google catalog includes Pi AI 1.6.0's 26 chat models. Gemini 4
Carbon, Hydrogen and Neon are in both Google catalogs. Gemini Robotics-ER 2
Preview joins the Vertex catalog and uses a dynamic thinking budget by default.
Pi AI 1.6.0 lists xhigh for Hydrogen and Neon, but its Gemini adapter rejects
that mapping before sending a request. The native CLI follows the same
validation. Live calls to these model additions were unverified.

The adapter discovers chat models through the paginated Models API and
streams text, thought summaries, and tool calls. It encodes image inputs and
tool results, records measured usage including thought tokens, and preserves
ordered signed response parts for the same model across tools and journal
reopening. Gemini 2.5 and newer model families use their budget or level
controls. Host-prefixed Gemini IDs use the same version checks for thinking,
tool call IDs, and tool-result images as in current Pi. The adapter folds
nonempty system updates into `systemInstruction`. Consecutive tool results
and their follow-up image turn on Gemini 2.5 stay together. A response ending
in `CONTINUATION` or `MAX_TOKENS` keeps its text, drops unfinished tool calls,
and ends with a length stop. The native adapter does not consume continuation
tokens.

Loopback checks covered these paths and a PTY showed thinking, generation,
and the final answer. [Generate Content API](https://ai.google.dev/api/generate-content?hl=en)
· [Thought signatures](https://ai.google.dev/gemini-api/docs/generate-content/thought-signatures?hl=en)

### Google Interactions

A custom `models.json` provider can set `api` to `google-interactions`,
`baseUrl` to `https://generativelanguage.googleapis.com/v1beta`, and list
its models explicitly. Workbench uses the existing key configuration for
that provider. Hydrogen and Neon support low through xhigh, Carbon supports
low through high, and Gemini 3.5 Flash-Lite supports minimal through high.
An omitted or out-of-range level for these models clamps as in Pi. Other
models can declare their levels through `thinkingLevelMap`.

The Rust Google adapter also accepts a caller-supplied bearer access token
through `Google::new(base_url, token)?.with_interactions(true)?` for Pi's
`interactions:createPerUserQuota` route. Both auth routes were exercised
against loopback with synthetic credentials.

Requests use `store: false` and replay text, image inputs, local function
calls and results, and thought signatures scoped to the same model and
canonical POST URL. Unsigned history inserts Google's sentinel before the
first unsigned call in each assistant message. Workbench subscribers receive
tool-call positions and end events at the provider's step boundary.
Background or stored interactions, server-side tool output, generated media,
and constrained sampling are outside this slice. Block-level context edits
fall back to text and local calls without signed Interactions steps.

[Pi Interactions source](https://github.com/earendil-works/pi/blob/e456b5e5da54effd788ba16e93c68b6835f8879a/packages/ai/src/api/google-interactions.ts)
· [Google Interactions overview](https://aistudio.google.com/docs/interactions-overview)
· [Google streaming guide](https://aistudio.google.com/docs/streaming)

### Google AI Ultra plan

Workbench opts in when `PI_GOOGLE_AI_ULTRA_CLIENT_ID` and
`PI_GOOGLE_AI_ULTRA_CLIENT_SECRET` point to its own Google-approved Desktop
OAuth client. Use `pi auth login google-ai-ultra` or `/login google-ai-ultra`.
The catalog matches Pi's Gemini 4 Hydrogen, Neon and Carbon and Gemini 3.5
Flash-Lite. Hydrogen is the provider default. Select the plan explicitly with
`--provider google-ai-ultra` or choose one of its models in the model picker.
The app configuration variables follow Workbench's usual environment
inheritance for local child processes.

The browser flow uses a loopback callback, PKCE, state, and an OpenID Connect
nonce. Google binds the refresh token to a DPoP key generated at sign-in.
Workbench saves the credential in its private `auth.json` and refreshes it
before expiry. A client ID change requires signing in again. For a remote
terminal, use `pi auth login google-ai-ultra --no-browser` and paste the full
redirect URL. The prompt masks the redirect to keep the authorization code
out of terminal scrollback. `pi auth logout google-ai-ultra` removes the local
credential.

Model requests use the app's `app/version` User-Agent and send the access
token directly to Google's per-user quota endpoint. Workbench reserves these
credentials for that route. Configure a separate Gemini API key for paid usage.
Short per-minute throttles follow the HTTP retry policy. An exhausted monthly
allowance or unavailable model ends the request. When Google provides a reset
interval, the error includes it.

Native Rust SDK hosts can enable the `google` feature and use
`pi_rs::google::oauth::GoogleAiUltraClient` with their approved client ID and
secret. Bind `127.0.0.1` on an ephemeral port with the `/oauth2callback` path,
start the login, open its authorization URL in the system browser, and pass
the final callback URL to `finish`. Store the resulting credential privately.
Under the credential store's lock, reload the credential, check
`matches_credential`, and check `needs_refresh`. When refresh is due, call
`refresh` and save the result atomically before using the new access token.
Create the model adapter with `Google::new_ai_ultra(credential.access(),
"your-approved-app/1.0")`. `pi_rs::google::ai_ultra_models()` exposes the fixed
catalog without a network request.

Google's published pilot runs through January 9, 2027 and lists approved apps,
including Earendil's Pi. Using pi-rs with real accounts requires separate
approval for the app and a personal Google Account with an eligible Ultra
subscription. Google applies the Gemini API Unpaid Services terms to these
requests. Live Google eligibility and inference require an approved test app
and account. [Google pilot guide](https://aistudio.google.com/docs/google-ai-plan-in-other-apps)
· [Google Desktop OAuth and DPoP](https://developers.google.com/identity/protocols/oauth2/native-app)
· [Pi provider](https://github.com/earendil-works/pi/blob/19c74a4721814d4e125d0bc8511e5df250456e0c/packages/ai/src/providers/google-ai-ultra.ts)

### Native extension providers & Google Antigravity CLI (`agy`)

Following upstream Pi's `pi.registerProvider()` boundary
(`packages/coding-agent/docs/custom-provider.md`), native Rust extensions can
register custom model providers through `Extension::providers()`
(`ExtensionProvider` / `ExtensionModel` in `pi-rs-core`). Registered providers
participate in startup model selection, `/model`, and `--list-models` only when
their extension is enabled, keeping `pi-rs-core` and `pi-rs-coding-agent` free of
provider-specific harness code. Provider streams can also emit
`ExtensionStreamNotice` (`Progress`, `ExternalToolStart`, `ExternalToolEnd`),
which Workbench forwards as `model_progress` and
`provider_tool_start` / `provider_tool_end` events and renders in the TUI as
`<provider>:<tool>` entries.

Upstream Pi has no built-in `agy` provider or extension (and removed its direct
Gemini CLI / Antigravity OAuth providers). In pi-rs, the opt-in
`--extension agy` pack entry (`crates/extension-pack`) registers the `agy`
provider alongside the `/agy` command (`/agy <prompt>`, `/agy models`,
`/agy status`) and `agy` delegation tool. The provider drives the unmodified
official Google Antigravity CLI (`agy`) binary in
`--input-format stream-json --output-format stream-json` mode (writing each
prompt over `stdin` to avoid `argv` size limits) so users signed in with
`agy login` (including personal Google AI Pro/Ultra accounts) can select
Antigravity models under `--extension agy --provider agy` or `/model` without
extracting OAuth tokens. Subsequent turns in the same session reuse `agy`'s
`conversation_id` via `--conversation` while forwarding all unseen user
messages and any updated system instructions; fresh or switched sessions
include system instructions, assistant tool calls, and tool results in the
reconstructed history. Selecting a thinking level on an effort-suffixed model
(such as `gemini-4-neon-high`) maps to the corresponding suffixed model ID
instead of passing a conflicting `--effort` flag. Tool steps emitted by `agy`
(`step_type: "tool"`) render live in the TUI as `agy:<tool>` entries, and
headless permission denials (`denied_actions`) are surfaced when `agy` returns
an empty response.

### Interactive MCP sign-in checkpoint

When a configured OAuth server requires sign-in, the terminal or RPC frontend
can confirm browser authorization before the first prompt uses that server.
The terminal also offers sign-in through `/mcp`. Accepted credentials use
the existing private store, and the tool catalog is available to the current
turn after authorization. Declining continues without the server. If the
first prompt is interrupted while the HTTP initialized notification awaits
a response, the pending request is cancelled. An interrupted, failed, or
timed-out HTTP handshake gets a bounded close attempt for a session ID
reported by the transport. If cancellation interrupts the JSON
`initialize` body, pi-rs can also close the session using the valid ID from
the HTTP 200 response headers. This early DELETE uses the configured
endpoint and authentication. The negotiated protocol version is unavailable
until the response body has been decoded.
`/mcp` Reconnect waits for cleanup after interruption or failure in the
handshake, tool discovery, or configuration validation.
Print mode and `pi mcp list` keep their noninteractive behavior.

Loopback checks covered rejection without a browser launch, initial consent
through both terminal and RPC, tool execution during the same turn, and
credential reuse in a fresh process. HTTP servers can also trigger sign-in
with a Bearer challenge when OAuth has not been configured explicitly. A
fixture exercised challenge-specific metadata and scope, and confirmed the
credential was usable after restart without editing `mcp.json`.

The `oauth` field also accepts an object with a pre-registered client,
environment or command-backed secret, explicit scopes, a fixed loopback
callback port and path, and an authorization metadata URL. Dynamic
registration accepts `clientName`. A hosted `clientMetadataUrl` can be used
when the server supports it. The explicit `cimd` mode requires this URL
for the Rust client identity. Existing boolean OAuth settings still work.

### Native prompt input hooks

Rust extensions opt in with `Extension::handles_input` and implement
`Extension::input`. The hook receives the original text, image attachments,
input source, and the extension's saved branch state. Hooks run in
registration order before skill and template expansion. `InputAction::Handled`
ends submission without a model turn. `InputAction::Transform` can change the
text and optionally replace the images. Leaving the images unspecified keeps
the previous attachments.

Terminal, RPC, print and the SDK's prompt methods use this path. Terminal
and RPC queues also run the hook and expand templates before saving input.
The hook receives the delivery behavior during an active turn. Queued hooks
run independently of cancellation and dialog replies. The executable
protocol advertises the hook during discovery and continues to load
extensions built without that capability.

### Model declarations and overrides

A supported provider's `models.json` profile can declare models by ID and
display name. The catalog merges declared and discovered IDs, and still
offers declared models if discovery fails. Display names can be selected
directly or matched by scoped model patterns. Overrides apply by ID without
adding entries to the catalog.

Declared reasoning and image capabilities appear in model discovery.
`contextWindow` supplies the context limit unless the CLI overrides it.
`maxTokens` sets the output allowance of each request (see Run limits). The terminal's model
picker reloads the file, and a key supplied for the original connection
stays bound to its endpoint when the file changes.

Loopback checks covered aliases, model overrides, unavailable discovery,
actual request limits, and updated configuration in a real terminal picker.

### Compatible model sampling

The core exposes strict tool-schema conversion and a tool declaration type
matching the current Pi schema subset. The native agent records the actual
strict-or-fallback decision before dispatch, normalizes a copy of strict tool
arguments, and records authorized arguments before executing tools. Request
hooks may change an advertised schema or description. Normalization follows
the advertised schema, and execution and recovery use the registered tool
contract. Pending strict calls are polled using the recorded arguments and
require a stable backend recovery identity. Grammar tool execution remains
unsupported.

The OpenAI Responses SDK can send explicitly supplied tool declarations with JSON
Schema constraints when its caller supplies the model's
strict capability through prepared dispatch. Declaration-aware stream-only
methods reject an effective strict decision before model dispatch because they
cannot return that decision; preferred constraints may stream when they fall
back to unconstrained sampling. Deferred preparation can resolve credentials,
including running configured credential commands or refreshing credentials,
before this rejection; authentication side effects are outside this guarantee.
Callers must retain prepared decisions and normalize a copy of strict arguments
before validation. Legacy model implementations reject required constraints and
can fall back for preferred constraints.
Native tools can declare a constraint when registered; the registry retains
that declaration alongside the registered tool definition. As in Pi, the
native `read`, `write`, `edit`, and `bash` tools request preferred JSON Schema
constraints, including with injected backends. Required constraints fail when
the provider cannot apply them, while preferred constraints can fall back.
The Responses SDK can also prepare a request once and inspect the effective
strict-or-fallback decision bound to its wire tools before dispatch.
Workbench and AIP prepared-dispatch wrappers preserve that decision, routing,
and budget the transformed tool schemas. Versioned snapshots bind the decision
to its request and authorized tool arguments to their operation for recovery.
The Anthropic SDK also supports explicitly prepared JSON Schema tool declarations
when the caller enables `with_strict_tool_support(true)` for the selected model.
Unknown capability defaults to unsupported; required constraints fail, while
preferred constraints fall back. The adapter applies Anthropic's strict keyword
limits, binds the effective decision and transformed schemas to the prepared
dispatch, and exposes raw model tool arguments for caller normalization. The
workbench enables it for bundled direct Anthropic catalog models, and resolves
`compat.supportsStrictTools` through provider, model and model override settings;
unknown and compatible models default to false. Resolved and deferred clients
forward prepared requests with their effective decisions, transformed reservation
schemas, configured headers, session affinity and summary cache policy. If a
before-request hook changes the selected model, Anthropic prepared dispatch
uses a frozen map of catalog and profile capabilities for models on the same
route. An explicit endpoint applies to both the selected and rewritten model
when comparing routes. An uncatalogued selected model uses its provider capability or the
unsupported default; a rewrite to an unknown model or a model configured for
another route fails closed. A partial model override alone does not establish a
routable model for a rewrite. Direct Anthropic declaration-aware streams reject
strict decisions that only prepared dispatch can retain; preferred fallback
streams use their resolved unconstrained wire schema. A model capability
map with no strict-capable entries keeps the same Anthropic model fingerprint
as a client without a capability map.
Existing usage anchors for constrained Anthropic requests can still be invalidated:
the native agent records a separate prepared-tool configuration hash, and the
new fallback projection can change the wire schema even with strict disabled
(for example, it drops root annotations and adds missing defaults). The current
hash also conservatively invalidates older anchors when the schemas happen to match.
Unlike Pi v1.5/current, it does not retry a rejected
preferred strict request without strict mode: changing the wire decision after
preparation would invalidate the recorded decision. Current Pi also remembers a
strict-limit rejection for the session and sends subsequent preferred tools
non-strict; this prepared path does not implement that session memoization.
Provider errors are returned until a safe decision-bound fallback is available.
Root combinators fall back for preferred constraints or fail when required,
since dropping them from a strict schema would change its meaning.

The Chat Completions adapter also resolves explicitly supplied JSON Schema
constraints for declaration-aware and prepared dispatch. It enables strict mode
only when `supportsStrictMode` is explicitly true, preserves `strict: false`
for unconstrained or preferred fallback tools when supported, and omits the
field otherwise. Required constraints fail before model dispatch when unsupported
or unsafe to normalize. Prepared session and summary dispatch, including through
resolved and deferred Workbench clients, bind decisions and budget estimates to
the transformed wire schemas. Declaration-aware session and summary streams use the same prepared
decision resolution through Client, WorkbenchModel, and context-prepared
WorkbenchModel for both Chat Completions and Responses, but reject strict
decisions and direct callers to prepared dispatch. Session dispatch applies the
configured prompt-cache policy and external session key; summary dispatch suppresses automatic cache controls,
prompt-cache keys, and retention. Callers must normalize strict arguments
before validation. Workbench resolves strict support for the final request model
after request hooks, using its provider and model overlays; an unknown rewritten
model on the same route is treated as unsupported, and a different adapter or
endpoint is rejected. A prepared context is bound to its request model. Direct
SDK capability settings apply to the client endpoint and must be valid for every
model the caller dispatches through it. Chat Completions models with
`compat.supportsOpenAIGrammarTools` send custom grammar declarations and map
streamed input onto the required string argument. Replay preserves historical
function arguments when a single string cannot represent them. Models without
the capability use ordinary function tools. Workbench resolves grammar support
for the final request model after request hooks, including Responses and Codex.
No provider-side strict-limit retry is implemented on this path.

Workbench defaults to strict-tool support for the selected ChatGPT plan model,
matching Pi's Codex Responses adapter. `compat.supportsStrictMode` can override
that default. The Responses adapter explicitly sends `strict: false` for
unconstrained calls on official OpenAI and ChatGPT plan routes so the server
preserves the recorded decision. Compatible endpoints that lack strict-field
support continue to omit it.

Responses-compatible endpoints that reject `max_output_tokens` can set
`compat.supportsMaxOutputTokens: false` at the provider or model level, or in
`modelOverrides`. Dispatch then omits the field. A conservative local size
guard stops runaway visible output. The agent applies reported usage
including hidden reasoning when available. When the provider omits usage,
Pi's estimate of the visible output applies before accepting the completion.

Grammar declarations on this SDK path currently fall back to function tools.
Responses accepts initial and finalized argument fragments that extend the
streamed text. Unlike Pi, it rejects a non-monotonic replacement of earlier
tool arguments rather than revising already emitted deltas.
As a temporary safety difference, strict-schema resolution
falls back or fails for dynamic references or nested Schema dialects that the
argument normalizer cannot safely evaluate.

The chat-completions and OpenAI Responses adapters apply `samplingParams` and the effective
thinking level's `samplingParamsByThinkingLevel`. Model overrides merge
per level and per field. `thinkingLevelMap` can disable unsupported levels
and send an explicit value for a supported level. Request fields owned by the
agent, including the conversation, tool definitions, streaming and token
limits, are protected from sampling overrides.
This is a deliberate difference from Pi v1.5.0, which permits arbitrary sampling
fields to replace managed request fields. Pi-rs rejects such fields when configuring
the affected Responses model, preserving its streaming, conversation, tool, and
output-limit guarantees without blocking other models from loading. Responses
sampling can still set `tool_choice`, `parallel_tool_calls`, and `max_tool_calls`.

The loopback fixture exercised level clamping, the actual request payload,
and clearing the previous model's sampling configuration when switching
models on the same connection.

Native SDK hosts can opt into the same validated sampling merge for exact
file-granted OpenAI Chat Completions bindings with
`ModelFileSnapshot::bind_thinking_with_sampling`. Binding uses the selected
Pi level as the sampling key and the separate mapped effort for the wire.
The host retains authority over the endpoint and credentials. SDK sampling
rejects gateway routing and fallback controls before dispatch.

### Named model providers

A custom provider in `models.json` uses its own ID, base URL, models and
credentials. Its `api` selects one of the installed adapters
(`openai-completions`, `anthropic-messages`, `google-generative-ai`, or
`pi-messages`).
Select it with `--provider`, a qualified `--model provider/id`, RPC
`set_model`, or the terminal's model picker. Named providers participate
in scopes, saved model selection and the masked API key controls.

The RPC and terminal fixtures used two providers with the same model ID
and different local endpoints and authentication schemes. They covered
switching, credentials bound to each connection, journal restoration,
and provider identity in the transcript.

### Provider and model request headers

The compatible adapters apply provider headers, then declared model headers
and model overrides. Header names match case-insensitively. A provider can
enable `authHeader` to also send its key as a bearer token. Header values
can refer to environment variables, and credentials stay bound to the
configured connection. The terminal reloads these settings when opening
the model picker and replaces its worker when the profile changes.

Loopback checks exercised native and custom authentication headers, model
override order, endpoint isolation, redacted errors and a live terminal
worker reload.

For Chat Completions routes, `compat.openRouterRouting` becomes the
request's `provider` object. This includes data-collection and zero-retention
preferences. `compat.vercelGatewayRouting` sends the configured `only` and
`order` lists in `providerOptions.gateway`. Model settings override the
provider defaults for each routing field they specify. Local fixtures verify the request fields.
Live gateway routing was unverified.

### Native model request User-Agent

Upstream `ad224e730` and the `identity.ts`, `client-identity.ts` and
`pi-user-agent.ts` implementations at `f6ff88b3` append `ClientIdentity.client`
in detailed and short mode. The Rust SDK uses `pi-rs/<version> (<os>; rust; <arch>)`
or `pi-rs`, with the default trailing token `pi-rs-sdk`. The CLI uses its
own package version and `pi-rs-cli`. Native Durable OpenAI, Anthropic, Gemini
and Ollama adapters default to the Durable package version and
`pi-rs-durable`. A custom value is sent as supplied. An empty client token
omits the suffix in both generated forms.

SDK callers configure the fallback with `with_client_identity` on the
native Chat Completions, OpenAI/Azure Responses, Anthropic Messages and
Google model adapters. This preserves existing request and model trait
signatures. The existing case-insensitive headers, including model and
caller values, take priority. An omitted header falls back to the adapter
identity. Google AI Ultra uses its approved `app/version` value. Browser
WASM leaves the User-Agent to the browser. Codex/ChatGPT subscription
transports, Pi Messages, provider-specific fixed headers, and attribution
retain their existing behavior. This does not add identity options to the
separate image and classifier transports.

Bedrock ConverseStream appends `pi-rs/<version>` or `pi-rs` and the optional
client token to the AWS Rust SDK's `User-Agent`. `Bedrock::with_client_identity`
also accepts a custom visible ASCII suffix. An empty custom value adds no
suffix. Bedrock uses the SDK's existing platform metadata and leaves
`x-amz-user-agent` and configured app names to the AWS SDK. It appends the
suffix only when the request has a single `User-Agent` that matches the
SDK-generated value. Headers passed to `Bedrock::with_headers` take precedence.
A caller-configured SDK interceptor can also supply a different value. Upstream
uses the AWS JavaScript SDK's `customUserAgent` setting, which escapes generated
tokens.

### Merging SDK request headers

Upstream Pi at `219c7ed4` exports `mergeHeaders`. The Rust SDK exposes
`pi_rs::merge_headers(base, overrides)` with optional borrowed
`ProviderHeaders` maps. Each override replaces every case variant of its
HTTP field name, in insertion order. The last spelling and value win.
A `None` value is retained as JSON `null` so that the caller can suppress a
default before building wire headers. Only two absent maps produce `None`.
The helper does not mutate its inputs or send a request.
Rust treats every valid HTTP field name as a map key. In particular, a
`__proto__` override keeps its supplied value. This intentionally differs
from assigning that property on an ordinary JavaScript object, where the
assignment can drop the field.

### Session sharing destinations

`/share` and `pi share` honor `sessionShareDestination`. The default
`auto` uses Radius with a nonblank `RADIUS_API_KEY` or with saved OAuth
for the configured gateway when the share endpoint has the same origin.
If credential lookup succeeds but finds no applicable credential, `auto`
selects a secret Gist. A cross-origin `PI_RS_RADIUS_SHARE_URL` override
skips the OAuth lookup and also selects Gist when no API key is set.
If the same-origin OAuth lookup reports an unresolved token refresh,
sharing stops and asks for a new sign-in. Credential lookup errors and
failed uploads never trigger a second destination. Set `radius` to
require Radius and receive an error if no credential applies.
Radius receives the current branch as Pi v3 JSONL with organization
visibility. Gist returns both the Pi viewer link and the Gist URL. The
terminal shows upload progress and accepts Escape to cancel.

Radius accepts `RADIUS_API_KEY` and a saved OAuth credential for the
gateway. The `PI_RS_RADIUS_SHARE_URL` environment override can point to a
configured artifact endpoint. Radius exports append the runtime system prompt
and active tool schemas in a trailing `pi.share` JSONL entry when presentation
metadata is available. Sharing leaves this metadata out of the journal.
Interactive `/share` can upload without it. Standalone `pi share` requires
successful runtime reconstruction for Radius.

### Streamed tool call arguments

Chat-completions, Anthropic Messages and Gemini model streams expose tool
call fragments before the response completes. RPC emits `toolcall_start`
and `toolcall_delta` with stable assistant content indexes, then
`toolcall_end` with the completed call. JSON trace mode emits the native
`tool_call_delta` records. The Rust SDK exposes
the same transient fragments through its event subscription. Partial
arguments populate the snapshot once the accumulated JSON is a valid
object. Dispatch still uses the completed, journaled assistant response.

A loopback server held the final argument fragment until the RPC client
observed the first one. The fixture covered stable indexes after
reasoning, final arguments and tool output, and abort before completion.

### Provider sign-in from the CLI

`pi auth login <provider>` requires a terminal and uses provider IDs or
display names. It prefers account authorization where supported.
`--api-key` prompts without echoing the credential, and saves it for the
configured endpoint. Bedrock also offers an AWS profile or the existing
credential chain. Vertex also offers ADC or a service account file.
Cloudflare routes with account or gateway placeholders prompt for the
identifiers and reject values that conflict with a configured gateway route.
Fixed Cloudflare endpoints prompt for the API key only.
`--no-browser` selects copy-code or device authorization for Anthropic,
Codex and Radius respectively. Other account flows print their sign-in
instructions without opening a browser. GitHub Copilot asks for an Enterprise
domain before starting device authorization. An empty answer uses github.com.
The OpenAI subscription continues to
use pi-rs's separate `openai-chatgpt` provider identity. Its CLI sign-in
also accepts the full redirect URL from a browser on another device after
checking the same callback URL, state, and client ID as loopback sign-in.
Saved credentials are applied when the next command loads the model configuration.
Local terminal and CLI fixtures cover masked key input, command parsing, and
cancelling a pending browser sign-in with Ctrl-C.
Real OAuth sign-in and inference were unverified.

### Provider credential logout

`pi auth logout <provider>` removes the saved key or OAuth entry from
`auth.json` under the shared lock. It accepts provider IDs, built-in display
names, and the `name` configured in `models.json`. A stored extension
credential can be removed by exact ID even when its extension is not loaded
or `models.json` cannot be read. An exact stored ID or configured provider ID
takes precedence over a display name. Ambiguous display names require an
explicit ID. Environment and model-file credentials are
unchanged. Native ChatGPT plan revocation and Radius gateway isolation still
apply. A malformed ChatGPT plan credential can be removed locally when it
cannot be used for revocation. Tests use local credentials without calling
live OAuth endpoints.

### Radius OAuth

`pi login radius` signs in through a local browser callback with PKCE
and state validation. Browser sign-in is the default in the CLI and
in the terminal's `/login radius` picker. It listens on
`127.0.0.1:1456` and asks the OS for a free port on that same address
when port 1456 is already in use. The browser request and token exchange
use the chosen redirect URI. If the browser cannot reach the listener,
paste the full redirect URL into the masked terminal prompt. pi-rs
requires the URL to match the callback origin, path, and state, with a
single code or error parameter. Use `--device-code` to sign in from
another device. The dialog uses the message-copy shortcut (Ctrl+X by
default) to copy the complete authorization URL even when it does not fit
on screen. Native copy runs in the background with a five-second deadline.
For remote terminals (including Windows), or when native copy fails, the
TUI sends OSC 52 in its normal frame output while the dialog is active.
The dialog reports `OSC 52 sent` when that is the only available route.
Submitting the redirect or dismissing the dialog drops any copy work or
terminal request still pending and prevents delayed terminal output.
Escape cancels the TUI flow before credential saving begins.
Once saving starts, the TUI waits for the actual result. `pi logout radius`
and `/logout radius` clear the gateway's saved credentials.

Upstream Pi offers Radius an optional app callback catcher through
`AuthInteraction.catchRedirect`. In the pi-rs Tauri and browser SDKs,
the embedding application owns authentication and supplies the authorized
route or gateway credentials. The built-in Radius browser flow belongs
to the native CLI and TUI.
[Pinned Pi Radius OAuth](https://github.com/earendil-works/pi/blob/fc3d954ebf0c8de7442e6286dbaadc43d0604263/packages/ai/src/auth/oauth/radius.ts)

Credentials are private and bound to the configured `PI_RADIUS_GATEWAY`
origin. New sign-ins and refreshes record the origin without a trailing
slash, as upstream does. Native also accepts its legacy spelling with one
trailing slash. Radius sharing refreshes expiring credentials, serializes
concurrent refreshes and saves rotated refresh tokens. A local OAuth
fixture exercised both login methods, a rejected callback, cancellation,
concurrent refresh, endpoint isolation, authenticated share and logout.
Bearer-token export checks its requested minimum validity after refresh; a
token that falls short is persisted before the command fails, preserving any
rotated refresh token. Ordinary model, MCP and sharing requests accept a
successfully refreshed token without imposing that export requirement.
Normal Radius access refreshes credentials within five minutes of expiry,
matching the upstream OAuth resolver's minimum refresh window.
Before sending a refresh, native writes and syncs a keyless pending entry
containing no token; on Unix it also syncs the parent directory. The outcome
after power loss depends on the platform and filesystem, and equivalent
directory durability has not been verified on Windows. If the exchange fails, returns no
replacement refresh token, or its outcome is otherwise unknown, native fails
closed and requires a new Radius login instead of retrying the old token. This
is an intentional difference from upstream; it can require login even if no
request reached the server. A pending entry also prevents `auto` sharing from
silently falling back to Gist, while an explicit Radius API key still takes
precedence. A saved replacement whose requested lifetime is too short remains
saved as described above.

The pending representation is readable by pinned Pi v1.5.0 as a keyless
API-key entry, so that version's locked OAuth resolver does not reuse the old
refresh token. It does not protect tokens already copied into another process,
non-cooperating writers, storage rollback, or a compromised auth lock. After
a process crash leaves the auth lock, stop all Pi and pi-rs processes before
removing the stale lock directory beside the resolved credential file. Then
sign in to Radius again or explicitly log out. Never remove a lock held by a
live process.
If a caller cancels while a Radius refresh is queued at the refresh barrier,
the exchange is discarded. Once admitted, it continues through credential
persistence even if the caller is cancelled. Admission can precede the actual
network request. Standalone Radius share owns its refreshes in the CLI process
during both MCP preparation and upload authorization. It seals queued work
on interruption or when the phase ends, waits for admitted exchanges through
their final write, and reports a failed write even if MCP reports a generic
authentication error.
The [pinned upstream OAuth resolver](https://github.com/earendil-works/pi/blob/f9a26365568127461c47a07a37dcb42c140a3ac5/packages/ai/src/auth/resolve.ts)
also completes and persists an admitted refresh despite caller cancellation.
Upstream admits it under the credential-store lock and bounds the exchange to
15 seconds; pi-rs uses its refresh barrier and a 30-second request timeout.

### Pi Messages connections

A named provider with `api: "pi-messages"` posts Pi transcript context
and request options to the gateway's `/messages` endpoint. It streams
text, thinking and tool input, reports provider usage and response
identity, and carries signed response blocks forward on the same
connection. Changing endpoints excludes the opaque replay data.

A loopback fixture covered tool calls and results, streamed reasoning,
cache and cost accounting, signed history across process restarts and
credential and signature isolation on endpoint changes.

### Radius model discovery

The `radius` provider loads the gateway's authenticated model catalog
and uses its model endpoint on the same origin. The catalog supplies
display names, context and output limits, image support and thinking
levels. It can use a saved Radius OAuth credential, `RADIUS_API_KEY`,
or an explicitly configured model key. The in-process catalog is scoped
to the credential used to fetch it. A cross-origin model endpoint is
rejected before any credentials are sent there.

Local acceptance covered both authentication methods, model filtering,
inference against the catalog route, the advertised output cap and
rejection of an unrelated endpoint. The built-in gateway ships the
39 public chat models from Pi 1.6. An authenticated catalog replaces that
baseline and is cached privately for the gateway and credential. Offline
startup and transient discovery failures can use the matching cache.
Successful empty catalogs remain authoritative. Live authenticated Radius
discovery for this release was unverified.
[Pi AI 1.6.0 distribution](https://www.npmjs.com/package/@earendil-works/pi-ai/v/1.6.0)

When selecting a default model, the native client prefers `deepseek-v4.1-flash`
when it appears in the effective Radius catalog. Otherwise it selects the first
available model from that catalog. Explicit model selections take precedence.
[Pi's provider default](https://github.com/earendil-works/pi/blob/19c74a4721814d4e125d0bc8511e5df250456e0c/packages/coding-agent/src/core/model-resolver.ts#L26)

The bundled and account-scoped Radius catalogs retain advertised prices and
image input limits. JSON model listings and RPC model discovery expose those
fields when available. Partial explicit settings override matching fields.
Current-model RPC responses reuse discovered metadata when the discovery
credential can be identified. Missing or
invalid optional metadata leaves the model available, including when loading
an older cache.
Radius applies catalog resize limits to outgoing images after resolving the
account and route. When discovery is unavailable, the matching account cache
or the official gateway's bundled profile supplies the limits. Initial image
preparation uses the normal attachment limits and explicit resize settings.
`images.autoResize` controls both stages. Live authenticated Radius image
requests were unverified.

### Single-shot JSON event stream

`--mode json` emits the Pi session header followed by agent, turn,
message and tool lifecycle events. It shares the RPC projection for
text, reasoning and fragmented tool arguments. Existing native record
metadata and the final `answer` remain available. The full request
trace stays behind `--trace`.

Pi-style JSON `message_update` events carry `usage` and `assistantMessageEvent` without
the repeated `message` and `assistantMessageEvent.partial` snapshots. Consumers
can build previews from indexed deltas and read the full message from
`message_end.message`. For snapshot consumers, `--trace` in JSON mode or
`--mode json run` retains the detailed shape. Native RPC sends the same delta
shape as default JSON mode. Rust SDK and extension callback events keep
their existing in-process contracts.
[Upstream JSON and RPC event contract](https://github.com/earendil-works/pi/blob/496964a41c7ae7b47de8ba9a5b6333b64b538b70/packages/coding-agent/docs/json.md)

Visible reasoning is a transient model and SDK event. Print mode still
writes the answer as text. Loopback tests covered the JSON header,
reasoning before text, tool events, settlement, and the legacy answer.

### MCP provider authentication

An HTTP server in user `mcp.json` can set
`"auth": {"provider": "radius"}` (or name another installed provider).
The transport resolves that provider's bearer on each request. Updated
stored keys and Radius OAuth refreshes apply without an MCP credential
copy. A server using provider authentication signs in through the
provider's login controls.

Forwarding is limited to the configured HTTPS or loopback endpoint.
Project MCP files cannot request forwarding. The local fixture covered
key rotation on an existing connection, a Radius refresh, refusal of
project forwarding and a redirect that received no token.

### Command-backed model credentials

User model profiles can use `!command` for an API key or a request
header, including a model override. Endpoint-bound keys in `auth.json`
also support commands and environment references. Commands from
`auth.json` cache their first result for the process lifetime, including
failures. Model profile keys and headers resolve at request time. The
workbench bounds command execution and output. A key entered through
the masked terminal login stays literal.

The RPC fixture kept the stored key stable while refreshing the header
from its command on each request. A separate check verified that failed
stored commands stay unresolved, and endpoint overrides receive only
their explicitly supplied credentials.

### Queued SDK input hooks

Rust SDK controls run the same registered input hooks as direct prompts.
A hook can handle or transform steering and follow-ups, preserving
attachments unless it replaces them. Active submissions include their
delivery mode. Queue controls keep their order with submissions while
cancellation remains independent of input preparation.

The SDK tests cover handled and transformed queued input, image
attachments, fork and checkout state, delivery mode during a run and
clearing the resulting queue.

The Rust SDK accepts an explicit input source through
`AgentSession::prompt_with_source`, `SessionControl::steer_with_source` and
`SessionControl::follow_up_with_source`. As in Pi, input hooks see that
source before they handle or transform the input. The source is transient
hook metadata. Committed input, attachments, queue modes and notifications
follow the existing SDK paths. Pi defaults host input to interactive. The
existing Rust SDK methods and submissions in a session's callback scope use
`InputSource::Extension`.
[Pi prompt input](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L2281-L2298) ·
[Pi steering and follow-ups](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L2412-L2471)

### Extension user input

An extension command can return `ExtensionCommandAction::SendUserMessage` to
start a model turn from text or text-and-image blocks. The command path is
available in the owned Rust SDK, Workbench terminal, print and JSON modes, and
RPC. The host normalizes text blocks with newlines, runs input hooks with
`InputSource::Extension`, and journals the result as a user message.
A handled input does not start a turn. An idle command can submit one initial
user message. For image-bearing input, Workbench saves the text and original
images with the run marker in the native journal so an interrupted preflight
can resume. The copy is retained in native JSONL and stays outside the
transcript. Stores without record metadata write a separate recovery record
before the run marker. That record is enough to resume the same pending run.
Workbench passes the original images to `before_agent_start` and saves the
hook results before preparing images. With `images.autoResize` enabled,
Workbench uses the selected model's resize profile when available and Pi's
defaults otherwise.
The saved hook results and prepared input are reused on resume. If extension
state migration fails during run startup, Workbench records the admitted
image prompt with its message lifecycle edits. If migration fails before
automatic pre-start compaction, Workbench prepares the saved original input
with the current model's resize profile. The preflight hook has yet to run at
that boundary, so queued next-turn messages remain pending. If a preflight
plan was already saved for an accepted direct RPC image prompt or an
extension image prompt, Workbench records that plan's queued next-turn messages
and hook messages in that order after the image prompt. If abort interrupts
delivery, Workbench retains any remaining admitted messages from the journal
without running more message hooks. Edits already committed remain in place.
Migration retries and session resume use the same IDs to deliver each message
once. The messages remain in the conversation for `get_messages` and
subsequent turns. RPC emits `message_start` and `message_end` for each newly
delivered startup supplement after `agent_start` and `turn_start`. The
`agent_end.messages` array follows delivery order for both text and image
prompts. If a recovered preflight is aborted after the starting input was
committed, RPC sends the run's start and settlement events before replying to
`abort`, including any supplements delivered during recovery. Previously
delivered messages stay in history and keep their original journal IDs.
[Upstream initial message events](https://github.com/earendil-works/pi/blob/569f35024161e31e59ad2f7d716e66a6187b6d90/packages/agent/src/agent-loop.ts#L119-L131)

A later switch
during `agent_start` can change the model used for the first request while the
request and transcript keep the prepared images. When a run is cancelled during
replay of a prior `turn_end`, automatic pre-start compaction, or
`before_agent_start`, Workbench prepares the admitted images for the selected
model and records the result. A run-wide abort during pre-start compaction
still records the admitted input if a hard summary budget error takes
precedence or extension migration fails. RPC publishes the aborted preflight
after verifying that the admitted input was committed. Cancelling during image
preparation takes effect after the prepared input is saved and before the first
turn request. Cancelling during `agent_start` records the prepared extension
input or retains the direct RPC attachment accepted at the start gate. For
these cancelled image prompts, RPC emits `agent_start` and `turn_start` before
the user message notifications, then sends
`agent_end` and `agent_settled` before acknowledging the abort. Workbench omits
each image that fails preparation and appends the reason to the user text.
The terminal draws committed user text and images using the same content for
live display and replay.

A Workbench extension can opt specific commands into execution during an
agent run through `command_accepts_active_input`. These commands read a
snapshot of extension state and return user input effects with explicit
`steer` or `followUp` delivery. The worker acknowledges them after the
session owner records the queue entries or the input hooks handle the messages.
For both RPC and interactive Workbench commands, the owner validates the
originating run and compaction revision before recording each queue entry.
The same delivery modes are available to model-invoked tools through
`ToolHost::send_user_message` on the native agent. Workbench keeps the original
queued attachments until delivery and applies `images.autoResize` using the
delivery model's profile. It prepares the images once before the message-start
hook. The transcript and request use those images even if the hook switches
models. Terminal command lookup trims leading and trailing Pi whitespace.
An unmatched draft keeps its original whitespace, including indentation and
spaces within a path. The executable protocol advertises `active_input_commands`
and negotiates the tool host call with `has_user_messages`. The browser SDK
does not load native executable extensions.

Extension input is literal. Pi lets any active command call `sendUserMessage`
with explicit delivery. Rust requires the command to opt in and limits it to
user input effects during a run. Pi also provides opt-in prompt-template,
skill, and slash-command expansion, and supports user-input sends from
additional lifecycle callbacks. Those surfaces remain open in Rust.
[Pi sendUserMessage implementation](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/core/agent-session.ts#L2613-L2652) ·
[Pi preflight image preparation](https://github.com/earendil-works/pi/blob/fd7752ffdf7d5bae8bbac2c57b529484b25c8d4b/packages/coding-agent/src/core/agent-session.ts#L2057-L2088) ·
[Pi queued image delivery](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/core/agent-session.ts#L1226-L1231) ·
[Pi terminal submission](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L3448-L3453) ·
[Pi live user messages](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L3760-L3767)

### Active-run native custom messages

A native tool or supported extension callback can call `ToolHost::send_message`
with `Steer`, `FollowUp`, `NextTurn`, `TriggerTurn`, or `AfterTurn`. These
correspond to Pi's default steering, `deliverAs: "followUp"`,
`deliverAs: "nextTurn"`, `triggerTurn: true`, and `triggerTurn: false`,
respectively. `TriggerTurn` queues steering during an active run. The last mode adds context after the
current assistant turn and its tool results without itself starting another
model request. `SessionControl` exposes the same active-run delivery modes;
`AgentSession::queue_custom_message_next_turn` also works while idle.

Messages are journaled before the host acknowledges them. Their type, content,
visibility and details survive reopening, and a single delivery record both
consumes the pending item and adds it to context. Steering and follow-ups share
FIFO order and queue modes with user input. Clearing the queue removes those
two modes but retains next-turn messages. Executable extensions negotiate the
host-call capability and report it unavailable with older hosts.

The SDK supplies a message host to initial input hooks and to `SessionControl`
input hooks while idle or during a run. Idle host sends are acknowledged after
journaling, and trigger messages start a run through the shared session owner.
Directly awaited control calls from an idle input callback use a bounded
callback-scoped child lane. To await a control call in a spawned task, capture
`SessionControl::scoped()` inside the callback and move the returned control
into that task. Scoped controls and message hosts expire when their individual
extension callback finishes, including initial-prompt input hooks. Host scopes
are bound to their session owner, so nested sessions cannot write to the
caller’s journal. Ordinary control clones used by independently spawned tasks
enter the normal FIFO queue.
Native extensions can declare MCP servers during loading. Workbench connects
them through its existing MCP catalog. Explicit configuration takes precedence
over extension declarations in the same normalized namespace. Provider
tokens and host credential references require explicit configuration. Embedded hosts can
read the declarations and choose a connector. The SDK can register and
unregister a server for a loaded extension and awaits `mcp_servers_change`
handlers with the updated declaration list. Only the owner can replace or
remove a registration. The SDK reports notification and follow-up errors
through its session events after applying the registration change. The executable protocol negotiates that event
independently of ordinary lifecycle events.
Lifecycle handlers that opt in to the MCP registry host can read, register
and remove declarations during their callback. The host binds operations to
the running extension and delivers the resulting snapshots in mutation
order. An executable negotiates this access through
`mcp_registry_host_calls` and the duplex capability advertisement. SDK forks
have their own snapshot of the active MCP registrations.
Workbench reconciles these declarations at its next catalog refresh, before
preparing the next model request. Workbench waits for the previous connection's
cleanup before starting a replacement for a changed definition. This also
applies after withdrawal and re-registration with a spelling that shares the
same normalized namespace, such as `docs-v2` and `docs_v2`. A manager reconnect
uses the current declaration while the previous connection closes. Workbench
retires the connections and tools for removed declarations. A model reply keeps
the tool identities advertised to its request. A retired endpoint cannot
receive a queued call, and its replacement appears on the next request.
MCP inspection shows
the current declarations with cached connection status. An explicit
Workbench refresh retries a disconnected declaration. Configured namespaces
retain their precedence across refreshes.

Native extensions can subscribe to `before_provider_headers` and add, replace
or delete configured headers before a turn request is sent. A null value or
removing a key deletes an editable header. Changes run in registration order
and are frozen before model estimation and tool preparation, so retained
context identity reflects the headers the adapter will use. Workbench merges
session affinity defaults before this hook. Managed authentication, host and
connection framing headers, and configured values marked sensitive stay under
host control. This includes profile headers Workbench marks sensitive and
configured Bedrock values when the caller supplied an opaque signer. Turn
edits do not carry into compaction requests.
Invalid or failing edits leave the previous header set intact. Executable
extensions advertise `before_provider_headers_hook` and respond with the
edited header map.

Native extensions can subscribe to assistant `message_start`,
`message_update`, and `message_end` through the message lifecycle callback.
The stream notifications use native text, thinking and tool-call fragments
and arrive before the corresponding public notifications. A completed
`message_end` may replace text within the response limit while retaining the
assistant role and the provider's tool decisions. Edits are reflected in the
model's retained reply, journal and final RPC message. Native provider replay
retains opaque reasoning, tool data and empty signed placeholders while
replacing its visible text. Signatures on replaced visible text are not
reused. Display layout is rebuilt after an edit, and context estimates use the
edited text while billing retains measured usage. Failed and aborted
attempts receive transient start and end notifications when needed. Executable extensions advertise
`message_lifecycle_hook`. Summary requests stay outside the hook.

User prompts emit `message_start` and `message_end` before delivery, including
image prompts, steering and follow-ups in the SDK and Workbench. A
`message_end` edit changes the text sent to the model and saved in the journal.
Native edits retain the input ID, message role and validated attachments.
Consuming a queued input and saving its final text share one journal record.
If cancellation arrives during a message callback, that delivery can finish
and subsequent inputs remain queued. An interruption before the journal
append can replay callbacks for an undelivered input. Initial text callbacks
run before the model turn starts. Multimodal prompts are staged before the
correlated run and emit their callbacks at staging time. Inputs already ready
at run start use the initial extension registry. Turn-time delivery uses the
registry refreshed for that turn.
Rust hosts applying queued inputs outside a run can await
`Agent::apply_queued_inputs_with_lifecycle` to dispatch these hooks.

Model-facing tool results emit `message_start` and `message_end` after
tool-result transformations and before the completed result is saved. The
same record carries the edited text and the tool's state update. A text edit
retains the call ID, error status, details and attachments, including non-text
blocks in a structured result. Native `tool_execution_end` follows the
journal commit. Callbacks run for scheduler results and terminal polls.
Programmatic results, canceled cleanup, and administrative reconciliation
keep their existing native journal paths.

The custom message lifecycle callback receives messages entering a
model turn through trigger, next-turn, steering and follow-up delivery.
`message_end` may revise text, display and details while preserving the
custom type, attachments and signed blocks. Edits are saved with the same
durable queue delivery ID. Idle and after-turn appends send the ordinary
session notification to subscribers.
Executables negotiate `custom_message_lifecycle_hook` independently of the
ordinary `message_lifecycle_hook`.

Native extensions can subscribe to `after_provider_response` to observe the
HTTP status and normalized headers from an agent turn. The OpenAI Responses,
OpenAI-compatible chat, Anthropic Messages, Google Gemini, Ollama and Pi
Messages adapters
await these callbacks in registration order before reading either a success or
error body. This includes HTTP errors the native transports receive directly.
Callback failures are reported as extension diagnostics. The
callbacks share up to five seconds and at most half the remaining model time. The
response remains under the adapter's control. Executable extensions advertise
`after_provider_response_hook` and receive an `after_provider_response`
request with `event.status`, `event.headers`, and their branch state. Response
metadata is ephemeral. Credential headers, cookies, sensitive header values and
reflected configured credentials are withheld. The Bedrock adapter captures
successful ConverseStream HTTP status and raw Smithy headers, including custom
gateway fields. It services the hook as soon as the SDK reports those headers,
even if the SDK waits for the stream before returning. HTTP errors follow Pi's
Bedrock behavior and produce no callback. Custom transports opt in by reporting metadata.
Summary and catalog requests remain outside the turn hook.

Native `provider_stream_event` callbacks see parsed events from OpenAI
Responses, Codex Responses over SSE and WebSocket, OpenAI-compatible chat,
Anthropic Messages, Google Gemini and Vertex AI, Ollama and Mistral
Conversations, and Pi Messages before those transports normalize them into
model events.
Events include the provider, API, requested model and parsed data. Callbacks
run in registration order and their results cannot rewrite the stream. The
observer copy withholds known reflected credentials and authentication fields
and is never persisted. Executable extensions negotiate
`provider_stream_event_hook` and receive `provider_stream_event` requests.
Repeated callback failures produce one diagnostic per observer and request,
and a timeout ends that observer's participation in the remaining frames.
Stream callbacks share up to one quarter of the model request timeout across
all frames. Bedrock also exposes the parsed ConverseStream wire frame under
its event or exception name. It preserves the raw JSON fields that Smithy
would otherwise discard. Observation buffers are bounded separately from the
SDK's stream decoder, which remains authoritative.

Provider-request and context-with-system hooks and the normal scheduler's tool-call and tool-result hooks also receive a host.
Lifecycle hosts are available for active `agent_start`, `turn_start`, `turn_end`,
and ordinary and truncated-tool execution events; settled `agent_end` and
`agent_settled`; and SDK-owned session and model-selection notifications,
including active control rename, pre-navigation `session_before_tree` and
post-navigation `session_tree` notifications. SDK and workbench transition
checks, workbench resource discovery, and user-bash replacement, operation
selection, and streamed execution hooks also service messages through the
session owner. Streamed output and message calls share the negotiated process
channel. A workbench discovery or shell callback can schedule a triggered run
before the next user operation. Idle callbacks append messages without starting
a model turn, except `NextTurn`, which is queued, and
`TriggerTurn`, which starts a separate run. A trigger's queued message UUID is
also its run ID. Reopening a session resumes an interrupted triggered run with
that same ID and does not redeliver its message or repeat a recorded answer.
Reentrant sends are serviced by the journal owner while the callback waits.

Pi awaits each `agent_start` handler in extension order before proceeding.
In pi-rs, each active `agent_start` handler can use its host for plain and keyed
messages while the callback is live. Return, timeout, or cancellation expires
that host and rejects requests the journal owner has yet to admit. Once admitted,
a send receives the journal write's outcome. MCP change callbacks delivered
after `agent_start` continue to use their shared message host.
[Pi agent event dispatch](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/agent-session.ts#L1371-L1376)
[Pi extension runner](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/extensions/runner.ts#L1108-L1136)

Separately built extensions negotiate the individual callback capabilities.
Messages queued by `session_before_tree` are session-wide: they survive a
checkout, reopening, and an exported fork, and are consumed once across branch
switches. If a tree-triggered run was started on another branch, recovery uses
a journaled temporary handoff to resume there, then restores the selected branch
on success, failure, or cancellation. Reopening repairs an interrupted handoff.
A trigger accepted by an `agent_settled` hook during a handoff starts a
separate run on the same temporary branch after the hook finishes and any
parent settlement is published. The SDK queues buffered steering and follow-up
input on its original branch before each handoff checkout, including recovery
after the caller drops a run future. Submissions still in an input hook, waiting
for the idle session owner, or waiting for channel capacity receive a
branch-change error if the handoff proceeds before admission. A resumed replay
of a saved reply still drains the hook's triggers. The SDK publishes settlement
for those new runs and suppresses the replay's duplicate.
The native drain carries only the triggers queued by the settled hook and
runs them in journal order. If a hook queues A and B and A's settled hook
queues C, native runs A, B, C. Pi awaits each deferred action through its own
settlement before advancing, so Pi runs A, C, B. If A was delivered and
settles after an ordinary provider reply failure, the native drain still
runs B and C without restarting A. Abort, pre-delivery errors, and unresolved
work retain their usual stop behavior. Startup resumes an undelivered trigger
on its temporary branch with the same ID after cancellation or an interruption
between its entry checkout and first run record. Recovery includes inputs saved
on that branch during the handoff. If a child saved its reply before an
automatic silent-overflow summary was interrupted, SDK resume checks the
temporary branch's model against the request's recorded identity, settles the
unconfirmed summary using its recorded route, and returns the saved reply.
The selected branch is restored after recovery. A later checkout to one of
those inputs honors the trigger's recorded delivery on that branch.
Pending ordinary triggers remain local to their journal branch. Journal failures
entering or restoring a handoff reach the caller, and reopen repairs the
interrupted handoff. If the entry checkout failed to persist, reopening restores
the selection and leaves the trigger on its original branch for manual recovery.
[Pi provider failure handling](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/agent/src/agent.ts#L533-L557)
[Pi settled callback ordering](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L1166-L1188)
[Pi run completion](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L2029-L2048)

The current branch's operations must be settled before the handoff. Branch
extension state is refreshed at both boundaries. If the originating branch
selected a different model, the host must register its model instance with
`SessionBuilder::branch_model`, `AgentSession::register_branch_model`, or
`Registry::register_branch_model`; otherwise recovery reports an error without
running the wrong model. The workbench resolves recorded provider/model selections
from its current configuration and registers them per session for recovery,
including each model's effective output and context limits and per-model
compaction tokens. Hosts that register provider models can supply their limits
and compaction tokens alongside the client; otherwise the current agent limits
and live session compaction settings apply. Handoff-specific tokens do not alter
the selected branch's live compaction settings. Cross-provider recovery requires an exact provider/model registration; absent
credentials or configuration leave the trigger pending with an error. Journals
do not distinguish two runtime instances with the same provider and model name. Immediate idle messages remain on the branch where
they were sent.

Focused tests cover queue and tool-result ordering, callback reentrancy,
initial and streaming input, provider-request delivery, session start and
settled boundaries, process protocol metadata, and reopening before the next
prompt. Tests also cover multiple triggers, idle and active delivery, waiting and
undelivered cancelled runs, replayed `agent_start` callbacks, separate SDK run
brackets, and restarts before run creation, before and after message delivery,
and after the answer was recorded. During a run, `agent_start`, `turn_start`,
`turn_end`, `before_request`, and `context_with_system` callbacks can call
`send_message_with_key`. Keys are scoped by run, extension, callback phase and
turn; request hooks use a journaled invocation ID and distinguish abandoned
preparations and completed attempts. Recovered
live and recovered tool-result hooks scope keys by operation and extension. The extension
must supply a stable key unique for each logical send within that callback.
Identical keyed replays reuse the journal entry even when callback order
changes; reusing a key with different content fails the run instead of retrying
indefinitely. Executable extensions negotiate keyed-message support.
Observing `turn_end` callbacks can also persist unkeyed branch-local data with
`ToolHost::append_entry` after the assistant and tool results are durable.
Executable callbacks use `lifecycle_host_calls`. Writes and usage records
are serviced in request order and published after commit. The terminal and
RPC use the same journal writer. Read saved entries through the session
journal or an entry-enabled callback. If recovery reruns an unfinished
callback, another unkeyed append from that callback creates another entry.
[Upstream plan-mode handler](https://github.com/earendil-works/pi/blob/3bb36e890c0b1935567684a550ab48b83f1cba36/packages/coding-agent/examples/extensions/plan-mode/index.ts#L257-L265)

The journal records completion of turn-end callbacks and application of deferred
context. Recovery reruns an unfinished callback before returning an existing
answer or advancing the tool turn, then applies deferred context once. Journal
version 3 identifies turns that use these boundaries. New records appended to a
version 1 or 2 journal use at least version 3; earlier records retain their
original version. An older assistant record
without a completion marker is treated as already observed: older journals
cannot distinguish a completed callback from one interrupted before completion.
Before a new run starts, unfinished earlier turn boundaries are resolved and
their deferred messages are applied; legacy deferred messages are applied
before the next request without replaying the legacy callback.

Exactly-once recovery is not possible for unkeyed callback sends when a process
stops between sends or the callback takes a different path. Ordinary Pi-style
unkeyed sends remain accepted on recovery; re-executing a callback can append a
message again. Extensions that can supply stable keys may use them for
recovery-safe delivery and must not switch an interrupted run's sends from
unkeyed to keyed: older journals do not contain enough information to match
those identities. Journals produced by earlier versions of this draft did not
scope keyed sends by request invocation, turn, or recovered tool operation; interrupted runs from
those versions cannot be migrated without potentially duplicating a send.
Automatic trigger
runs retain their own SDK run events and do not replace the initiating run's
result.

The pinned Pi [`_prepareRun` implementation](https://github.com/badlogic/pi-mono/blob/f9a26365568127461c47a07a37dcb42c140a3ac5/packages/coding-agent/src/core/agent-session.ts#L1941-L1982)
places the starting user or custom message before pending `nextTurn` messages,
even when the latter were queued earlier. The native scheduler follows that
order; it is covered for both user and custom starting messages. Host-aware
`before_tool` policies can opt in with
`handles_before_tool_host`; separately built extensions negotiate this support.
Model-generated summary compaction, synchronous SDK `compact()`, and the
asynchronous `compact_with_hooks()` SDK alternative run host-aware before/after
hooks. Synchronous SDK `compact()` blocks its caller while a separate runtime
services those hooks and triggered turns; callbacks that need work scheduled on
the caller's blocked executor should use `compact_with_hooks()` instead. Legacy
synchronous compaction hooks keep their signatures but execute on that worker
thread when called through SDK `compact()`. Cooperative asynchronous hooks are
bounded by the tool timeout; a legacy hook that blocks its worker thread cannot
be preempted. Tasks spawned on the private runtime do not outlive the call;
extensions needing longer-lived tasks should use the async API. Queue controls
submitted reentrantly during compaction hooks are serviced by the session owner.
Async `session_compact` and
`session_compact_failed` notifications can send through the session owner.
Manual preparation failures also emit `session_compact_failed`; its error
message identifies manual versus automatic threshold compaction, and aborted
events omit the error message. Native compaction retains its existing
preflight, error types, and extension replacement behavior. Manual and threshold
compaction accept extension-provided summaries before model generation.
Supported overflow recovery also invokes the hook. Length-stop recovery
validates the compaction prefix before recording that recovery has started.
SDK resume with extensions can replay the saved length-stop reply before that
marker exists. Resume retries unconfirmed usage settlement with the original
request ID. For a failed run with recorded settlement, SDK resume returns a
persistent prefix validation error before restarting only when the saved reply
still qualifies for compact-and-retry under the current limits. Spending the
remaining run output allowance on the saved reply skips compact-and-retry.
A saved length reply without tool calls can finish the turn when prior requests
have used all the model request slots, provided the reply fits the current
output allowance. Ambiguous interrupted requests or hooks are not automatically
repeated.
For host-bound workbench sessions, resource discovery
uses the state-only API and session transitions require the owning host. The
state-only `Registry::discover_resources` and `session_transition_cancelled`
APIs do not have a session owner; hosts that need message delivery use their
session-owned counterparts.
Discovery callbacks invoked through `Registry::discover_resources_in_session`,
and transition callbacks invoked through `session_transition_cancelled_in_session`,
can also use `ToolHost::append_entry` to persist branch-local custom entries.
Both in-process and executable extensions receive this capability. The callback
is acknowledged after the entry is committed; the entry does not enter model
context.
Idle session start, shutdown, and name-change notifications delivered through
the session-owned lifecycle API also support custom entries. Single-command
workbench startup and shutdown use this path. The owned SDK also exposes entry
access to scoped startup and idle input callbacks through their session owner.
Terminal and RPC workers also expose both operations to `session_start`
callbacks. When RPC has configured extensions, it starts their worker before
the first session read. Each request uses the current branch, and a write
holds the journal lock only while the worker commits it. When RPC replaces a
worker for `new_session`, `switch_session`, `fork` or `clone`, it publishes the
destination's startup `entry_appended` events in order after resource
discovery releases its journal writer and the worker verifies the journal ID
captured during preparation. The events precede the command response and the
next session read.
If a replacement command returns an error or the destination worker fails
to start, RPC keeps or restores the previous selection, suppresses destination
events and rejects destination requests accepted through the failure boundary.
Cancellation requests still reach running shell or model operations on a
surviving source worker.
As in Pi, shutdown of the source precedes activation of the destination.
If the source worker has already shut down, the next request that needs
a worker starts a fresh one on the restored session. Its startup hooks
run once for that worker. A new usage report from a hook counts as new
work. Reading the restored journal alone does not replay hooks or writes.
Aborting during startup cancels accepted prompts and compactions waiting for
dispatch, including those still in the stdin queue at readiness.
`abort_bash` also cancels earlier `bash` requests buffered during startup or
replacement preparation, including when a replacement completes without
starting a worker.
Existing terminal UI actions remain available. Managed journals stay with their host. Persistent workers do not
offer this entry access on shutdown or name changes.
These callbacks can read active-branch custom entries, optionally filtered
by type, including entries appended earlier in the callback. Responses over
8 MiB are rejected. An executable
request already dispatched when its callback ends can still commit; queued
requests are rejected after closure.
A trigger requested by a session shutdown callback remains queued for the next
session start because the closing session cannot start another run.
Command effects return their actions as before. Both immediate messages and
delivered queued messages use the [native custom message renderer](#native-custom-message-renderers)
live and on session reopen. The fallback uses Pi's `[type]` label and
custom-message theme, with text blocks joined by newlines for Markdown
rendering. Hidden messages and their details remain undisplayed. Native inline
images appear when terminal graphics are enabled.

### Native system prompt model identity

Print, RPC, and terminal runs use the model ID and provider bound to each
request. The native prompt has a named `model` section before `cwd`, including
when a custom preamble is configured. The section uses the catalog display name
when present, includes the ID when it differs, and XML-escapes the metadata.
Selection changes take effect at the next request boundary. A request hook that
rewrites the model ID gets the new identity on the same provider route. Hooks
that append to the leading system message preserve the generated identity and
their added instructions, including when the provider needs a single system
message. Built-in project and CLI instructions and MCP guidance preserve
identity when the imported leading system entry contains only tool
declarations. Native extensions can use `append_system_content` during either
request hook stage to append to an empty leading system message. Pruning
unrelated messages in the same hook preserves the model checkpoint.

Native sessions record generated model section changes on the active branch,
including sessions resumed from imported Pi system transcripts. Providers
with mid-conversation support receive each update at its original request
boundary. Other providers receive the current identity in the leading system
prompt. The base prompt and tool loadout continue to follow runtime
configuration. The native journal retains these checkpoints for recovery.
Pi RPC snapshots and Pi JSONL exports omit them.

`before_agent_start` receives the selected model section. An explicit replacement
or removal of that named section controls the current run and suppresses
automatic updates for it. A full-prompt override is returned verbatim after
request hooks. A request hook that replaces system text has authority over
that text. Appending to the leading system message while retaining the other
system messages preserves automatic model updates. SDK hosts can opt into
generation by composing a structured prompt and providing model display
metadata. An opaque SDK prompt supplied as text stays verbatim. The native idle
share preview and branch-summary instructions use their existing prompt sources.

### Native extension run preflight

Native and executable `before_agent_start` handlers get the initial user
prompt and its images or the idle custom trigger, in extension load order.
The current system prompt reflects earlier handlers' ordered section edits and
exact full-prompt replacements. Named section edits are supported for CLI
prompts and imported journal checkpoints. A handler can also add sections to
an opaque SDK prompt.
Returned custom messages enter the run after the initial message and next-turn
messages queued by the end of preflight, including arrivals during handlers.
If a custom message hook is interrupted during a fresh text prompt, the user
message remains in the journal. The interrupted hook's message is not marked
as delivered. Recovery of an already accepted input and image admission
retain the saved preflight messages.
The final prompt override applies after request context transforms. A recorded
preparation plan retains the run-local prompt edits and deduplicates its appended
messages when the run resumes before its first turn request is journaled.

Native checks the prior conversation for automatic threshold compaction before
invoking the hook for a new user or custom trigger. This follows the order in
[Pi's pinned `_prepareRun`](https://github.com/earendil-works/pi/blob/e679abd353e314fbc393b855faf21b36a4f2dbb1/packages/coding-agent/src/core/agent-session.ts#L2052-L2064).
The new starting message and the hook's prompt override are excluded from the
summary. The saved prior-history token estimate also excludes the incoming
image prompt when the SDK has already journaled it. A prior assistant older than the latest
compaction cannot trigger this check. Provider failures, extension vetoes,
and an insufficient local summary allowance leave preflight runnable. Adapter
cancellation, an explicit adapter budget failure, or a summary that exceeds
its allowance stops the run. If the cancelled summary was dispatched, usage
settlement runs before preflight returns cancellation. Journal failures, including
writes requested by the failed-compaction hook, and usage settlement failures
also stop it. RPC acknowledges direct image prompts after compaction and
`before_agent_start`, ahead of the native `agent_start` hook. Native text prompts
wait for that hook before acknowledgement. An extension command acknowledges
handling the prompt separately from starting its run. A cancelled startup
can still publish the notifications for an admitted extension image input
that the worker committed to the journal. Upstream reports startup after
preparing the run and before calling the agent.
[Pi's pinned run startup](https://github.com/earendil-works/pi/blob/e679abd353e314fbc393b855faf21b36a4f2dbb1/packages/coding-agent/src/core/agent-session.ts#L2003-L2033).
If a run is interrupted during pre-start compaction, recovery settles the latest
dispatched summary attempt using its recorded usage and metadata. It compares
measured output with that attempt's recorded allowance and fails the run on a
confirmed overrun. Earlier attempts have already been settled before retrying.
Otherwise, recovery skips the interrupted attempt and resumes preflight on the
same run. A committed compaction is retained on resume. An explicit resume
with the same run ID requires the branch that contains its preflight
checkpoints, including summary requests and results.

A threshold summary that fails between the model requests of a run, for example
by reaching its output limit, is reported and skipped in the same way: the run
continues with its unsummarized history, as in upstream pi's
`_runAutoCompaction`. It still stops the run when the pending request does not
fit the context window.

A run can compact at its threshold as many times as it needs, as in upstream
pi's `_compactBeforeNextAssistantResponse`. Native makes at most one attempt
between two responses, whether it succeeds or is skipped, and stops the run if
the request still does not fit afterwards. Resuming an interrupted run follows
the same rule.

The native pre-start check covers configured threshold compaction. Explicit
overflow and length-stop recovery use the existing turn recovery paths, and
request preparation still enforces the context limit after hooks and input
delivery. Rust and executable extensions can edit named prompt sections or provide
a full text override.

Rust extensions can opt into the additive `before_agent_start_with_prompt_options`
callback to read section bodies and return a patch. Executable extensions
advertise `before_agent_start_prompt_options_v1` to exchange
`systemPromptOptions.sections` through the v1 request and response. Upstream
exposes the full mutable prompt builder, including tool selection.

### Rust extension lifecycle observation

Rust extensions can opt into `agent_start`, `agent_end`, `turn_start`
and `turn_end`. Completed turn events contain the journaled assistant
and tool messages with their record IDs. Model retries stay within the
same turn. Agent end events include the durable run result, including
failure and cancellation. A bounded observing hook reports errors
without changing the model or tool result.

The native executable protocol advertises lifecycle support during
discovery. An independently built Rust extension verified turn order
across a retry and a tool call, successful and failed runs, and a
non-fatal callback failure.

### Native UI prompt lifecycle

Native tools that wait on an extension UI emit Pi's `ui_prompt_start` and
`ui_prompt_end` to opted-in Rust and executable observers. Overlapping
prompts in a turn keep the first kind and title. A cancellation or dropped
UI future closes the interval. The payload omits input values and replies.
The native callback uses the turn's extension-state snapshot and runs
without a session host. Tool-owned prompts work through the terminal, RPC,
or embedding UI. An ordered, bounded queue per run skips entire pairs when
saturated so the UI can continue. The run drains queued observations for
up to one second before settlement, cancels remaining dispatch, and reports
observed callback failures.

### Native actionable settlement

Native in-process and executable hooks can propose structural changes after
`agent_end` and before `agent_settled`. Later handlers see the preceding
proposals and the latest valid preview. The native journal stores the
validated plan before its entries so reopening can finish the uncommitted
suffix under the original run ID. Edited entries affect future model context
and retain their raw history. The native callback uses journal record IDs
and the host's typed message projection. A requested continuation consumes
the existing run budget. Cancellation during the hook commits any valid
proposals and stops the continuation.

The actionable `turn_end` callback runs after the assistant and tool
results are durable and before the observing lifecycle callback. It carries
the assistant message and tool-result record IDs. Its plan survives reopening
and can require one more provider request. A tool result or accepted queued
input that already starts the next request satisfies that decision.

### Native modal components

A Rust extension can request a custom modal component with styled
text spans, theme color roles and key actions. The terminal wraps and
scrolls the content in both display modes. Extensions receive the
selected action value and can open a new view with updated content.
Escape and Ctrl+C cancel the current component. RPC clients receive
the same component payload and submit a declared action value.

An independently compiled native extension verified scrolling, key
actions, component updates, cancellation and terminal restoration in
both display modes, as well as the correlated RPC responses.


### Local bug report export

`/bug [description]` opens the same consent picker in regular and fullscreen
terminals. The first option exports metadata and diagnostics. A separate
choice adds the current branch's native `session.jsonl`, including messages
and tool data. Escape or Cancel closes the picker without creating a report.
The ZIP is written to the directory where Pi was launched as
`pi-bug-report-<id>.zip`. A resumed session's working directory does not
redirect the export. The terminal displays the archive path and report ID.
Publication preserves existing files. On Unix the archive is owner-only.

`report.json` allows the optional user description, report and session IDs,
creation time, build version, platform, architecture and transcript flag.
`diagnostics.json` includes branch counts and typed model failures. Configured
credentials, raw settings and environment values, endpoints, arbitrary error
text and crash logs are outside that allowlist. A description or explicitly
included branch can itself contain sensitive text, including command output
and file contents. Review an archive before sharing it. The export leaves the
source journal untouched and respects managed-session export boundaries.

Pinned upstream Pi also offers a description editor, a model-generated
summary when the transcript is omitted, and authenticated upload to its
developer-report service with ZIP fallback. Upstream records successful
delivery in session provenance and can clear exported crash records. The
native command implements the local ZIP option with an inline description.

### Radius share presentation metadata

Terminal `/share` appends Pi's `pi.share` entry with the session's system prompt
and active tool schemas to Radius uploads. Idle and in-flight shares use the
worker's session state; request-only `context_with_system` transformations do
not replace the shared prompt, matching Pi's `session.state` export. Pi v1.5.0
exposes interactive `/share`; the standalone `pi share` command is a pi-rs
extension. Standalone share keeps the journal lock without implicitly repairing
or creating the journal. An incomplete journal or pending handoff recovery is
reported before upload; an explicit `--name` still updates the session name.
The snapshot is matched to the session and head before upload, and a changed
session requires a retry. Idle refreshes accept a disk snapshot only when it
extends the worker's retained journal, preventing a delayed read from rewinding
its entry projection. If a request's journal entry and context are not yet
paired, the upload proceeds without metadata. Refreshed runtime prompts and
tool catalogs remain selected after the run settles; summary requests do not replace
the active context. The metadata is not written to the journal, and the 128 MiB share limit includes
it. Gist sharing continues to export HTML. Standalone `pi share` builds an
idle runtime against an in-memory copy of the source journal. It uses the
branch's effective system prompt and the runtime's active tool catalog.
Missing model credentials, pending project trust, enabled MCP discovery
failures, and failed extension preparation stop the command before upload.
Interactive Radius sharing can still upload when runtime metadata is
unavailable.

Standalone preparation has a 60-second deadline for runtime setup and
discovery. Ctrl-C and the deadline stop preparation and prevent upload.
Completed runtime setup is followed by session shutdown and connection
cleanup. Active package commands, stdio MCP servers and MCP credential
commands are terminated and reaped on interruption. On Unix, process-group
cleanup covers descendants that remain in an active owned group. Native
executable requests use process groups on Unix and Job Objects on Windows. Filesystem calls, owned process cleanup and admitted
credential writes can extend the elapsed time past the preparation deadline.
Idle journal reads run on a detached thread, while active shares use the in-memory
snapshot; only one read can be outstanding. Journal preparation runs outside worker
locks and validates the captured version before publication. Transient streaming
events do not invalidate it, and prompt and tool metadata are retained by
reference while the worker locks are held. Preparing metadata does not block
the terminal event loop; extension dialogs remain interactive. PTY and loopback checks covered idle and
in-flight sharing; live Radius acceptance remains open.

### SDK and native extension classification

Like upstream `ctx.modelRegistry.classify()`, Rust SDK callers and native
extension hosts can classify without a chat turn. `AgentSession::classify`,
`Registry::classify`, and `ToolHost::classify` use the host-installed classifier
and return Pi-shaped typed answers with `stop`, `error`, or `aborted`.
Workbench installs the same backend used by Codemode, preserving configured
provider authentication, image policy, retries, and cancellation. Pi Decision
requests forward the optional `sessionId` from both the SDK and
`models.classify(model, context, { sessionId })`. Workbench discovers llama.cpp
router classifiers when the classification backend is enabled, including when
Codemode is disabled. SDK
embedders install a classifier explicitly. The executable extension wire
protocol and browser JavaScript wrapper have no classification method.
[Upstream registry classification](https://github.com/earendil-works/pi/blob/9f9eb42d977966e375cc42ec8cf432b32012dab3/packages/coding-agent/src/core/model-registry.ts#L172).

### Native Codemode model operations

Codemode lists classifier and image entries using `models.getModelsOfType`,
`models.getAvailableOfType`, and `models.getModelOfType`. Scripts invoke System
One classifiers with `models.classify` and OpenRouter image models with
`models.generateImages`. Model credentials remain in the native host and
provider responses enter the same journal as other nested tool calls.
Pass `{ aspectRatio: "16:9", size: "2K" }` as an optional third argument to
`models.generateImages`. Codemode resolves the model and checks the input
before validating options. It trims non-empty strings and rejects unknown
keys. OpenRouter chat completions receives `image_config.aspect_ratio` and
`image_config.image_size`. The dedicated image route receives top-level
`aspect_ratio` and `resolution`. Omitted, null, or empty options add no fields.
The provider determines supported ratios and sizes and can return a normal
image error result.
[Pinned Pi validation](https://github.com/earendil-works/pi/blob/c863bdf19c4b18af6491935248972e763e10ef33/packages/coding-agent/src/extensions/codemode/execute.ts#L261-L290)
· [Pinned OpenRouter mapping](https://github.com/earendil-works/pi/blob/c863bdf19c4b18af6491935248972e763e10ef33/packages/ai/src/api/openrouter-images.ts#L165-L181)

Codemode also lists and runs GitHub Copilot's `microsoft-decision-1` classifier
from Pi 1.6.0 via `/v1/systemone`. A saved Copilot subscription, a key saved
for the official Copilot chat endpoint, or `COPILOT_GITHUB_TOKEN` makes it available. Discovery does not refresh the
subscription or filter this classifier by the subscription's chat model list.
Requests with a saved subscription use the token's official individual,
business or enterprise Copilot host. A saved Enterprise domain also scopes
the account's classifier route, just as it scopes the chat route.
An unversioned custom base also uses
`/v1/systemone` relative to its configured path. Native also accepts an
explicit versioned base or classifier endpoint. Custom endpoints need their
own scoped credentials. Live Copilot classifier requests were not verified.
Native
`models.json` also accepts configured entries with `type: "classifier"` or
`type: "image"` for supported endpoints.
Cloudflare Workers AI System One includes six bundled classifiers and supports
the `/run` request and response envelopes. Clef 2 (`@cf/cloudflare/clef-2`)
accepts up to 32 PNG, JPEG, or WebP images per request. The other bundled Clef
models accept up to four. System One checks `inputLimits.images.maxPerRequest`
before sending the request. System One treats whole-number JSON forms such as
`2`, `2.0`, and `2e0` as the same limit. For these four IDs, pi-rs uses the
bundled limit when a classifier configured for the Workers AI System One API
omits it.
A smaller configured value takes precedence, and a larger value is capped at
the bundled limit. The catalog reports the effective limit, including the
local safety ceiling of 32 images for System One classifiers that accept
images. The bundled limits apply under the `cloudflare-workers-ai` provider
and to the official Workers AI endpoint under a custom provider name. At the
pinned upstream revision, System One reads
the limit directly from the supplied model metadata.
[Upstream System One image limits](https://github.com/earendil-works/pi/blob/569f35024161e31e59ad2f7d716e66a6187b6d90/packages/ai/src/api/system-one-shared.ts#L133-L145)
The official endpoint uses an explicit account ID from stored credential metadata or
`CLOUDFLARE_ACCOUNT_ID`; Pi does not discover accounts over the network.
Endpoint-scoped credentials supply a stored account only when it reconstructs
their exact official classifier endpoint.
Configured official URLs can include `{CLOUDFLARE_ACCOUNT_ID}` or a concrete
account ID; placeholder expansion is restricted to the official account path.
Custom endpoints retain endpoint-scoped credential and header rules.
If a Cloudflare provider has no base URL and its configured models all name
the same endpoint, provider credentials and headers bind to that endpoint;
ambiguous model endpoints do not inherit them.
Codemode validates classifier and image model arguments before dispatch: invalid
model references and malformed contexts reject the script promise, while an
actual provider failure remains a structured model result. Classifier state
must be an object, and native request validation enforces that independently.
The configured model is resolved before context validation, without loading
credentials or making a provider request for the lookup.
Unknown and wrong-type errors identify the provider and model. Contexts are
validated after JSON serialization, so sparse array slots are rejected as null.
Classifier and image usage is included in the script result, terminal token
total, and RPC session statistics. The TypeSafe and OpenRouter non-chat
catalogues are projected from the published
[Pi AI v1.6.0 package](https://www.npmjs.com/package/@earendil-works/pi-ai/v/1.6.0).
The GitHub Copilot classifier in that release still requires support for
Copilot's authenticated System One route.

### Cloudflare Workers AI chat checkpoint

Cloudflare Workers AI exposes the 20 chat models from Pi AI v1.6.0 via Chat
Completions, including Inkling 2 Small.
`CLOUDFLARE_ACCOUNT_ID` selects the account and `CLOUDFLARE_API_KEY` authorizes
requests. Terminal `/login cloudflare-workers-ai` prompts for a masked API
key and the account ID for routes derived from login or environment settings. Pi-format saved credentials may declare an account through their
`env` field. A stored account scopes the key to that account's chat route.
An unscoped saved key works only on official Workers AI routes. Credentials
and headers inferred from classifier-only model URLs apply to those operations.
When the inferred URL is on the configured official account, its provider
credentials also apply to chat. Live Workers AI inference has not been verified.

### Cloudflare AI Gateway

Cloudflare AI Gateway includes the 63 chat models from Pi AI v1.6.0. New
entries route Claude Fable 5.2 to Messages, Inkling 2 Small to Chat
Completions, and GPT-6.2 Astra and Sol to Responses. It uses
the account and gateway identifiers in `CLOUDFLARE_ACCOUNT_ID` and
`CLOUDFLARE_GATEWAY_ID`, or their equivalents in a Pi-format saved
credential. `CLOUDFLARE_API_KEY` supplies the gateway token. The model's API
selects the Chat Completions, Messages, or Responses path. All three send
`cf-aig-authorization` for gateway authentication, and saved keys remain
scoped to their account and gateway. A concrete provider `baseUrl` can
supply missing route identifiers for an imported key when the configured
route agrees with any saved or environment identifiers. Terminal
`/login cloudflare-ai-gateway` prompts for a masked API key, account ID, and
gateway ID for routes derived from login or environment settings. Those
routes can be changed by signing in again. The two Cloudflare sign-in flows
store Pi-compatible credentials for official routes. A fixed endpoint uses
masked key entry and binds the stored key to that endpoint.

The published Pi AI package and local fixtures cover each route and
authentication header. Live gateway authentication was unverified because
no gateway credentials were available.

### llama.cpp classifiers

A `models.json` provider can declare an entry with `"type": "classifier"` and
`"api": "llama-cpp-classify"`. Set the provider or model `baseUrl` to the
llama-server URL. A trailing `/v1` is optional. The adapter accepts text
classification questions and uses llama-server's tokenizer, chat template
and next-token probabilities, including deeper readouts when necessary.
It shares the classifier HTTP retry policy. An API key is optional, and
configured keys and headers are scoped to their server. Tokenizer results are
cached within a classification call. A local llama-server 1.0.0 run verified
the configured classifier through Codemode against the published Pi adapter.

Native snapshots the router catalog at Codemode startup from the Pi-format
`llama.cpp` API-key entry in `auth.json` or from `LLAMA_BASE_URL`. A saved URL
takes precedence, and the optional key is scoped to its configured router.
Discovery and requests to a configured plain HTTP loopback router connect
directly for chat and classification. HTTPS router traffic and standalone
model routes follow the configured proxy policy.
Single-model servers can be registered explicitly. Automatic discovery
requires the router catalog, as in Pi.
Loaded and sleeping models appear first. When the router confirms autoload,
unloaded models without a reported failure can also appear as classifiers.
Discovery uses Pi's source ranks and labels for presets, models-directory
files, Hugging Face cache entries, and a preset's own repository or draft.
The router's entire catalog establishes source relationships, including
presets that cannot currently be selected. Models in the same loaded state
sort by ascending source rank and then ID. Cached results keep their order
and source metadata offline. A generated label that would exceed the catalog's
byte budget uses the generic Hugging Face cache label and keeps its source rank.
Models advertising `decisions` output use `/v1/systemone`; other models use
next-token classification. Explicit model entries take precedence and inherit
the router's credentials or keyless access only when their operation endpoint
matches the configured router.
The last successful catalog is restored when the same router and credential
are used offline or the router's `/models` request fails. As in Pi, a
successful model listing with an unavailable `/props` response is cached with
autoload treated as disabled. The cache contains classifier metadata and
a scope fingerprint. It stores no raw credential or endpoint.
When a refresh omits the runtime and configured context windows, it reuses
a cached runtime window. A newly reported training window takes precedence
over a cached estimate.
Offline discovery uses a configured literal key or a keyless router without
resolving credential commands.

The same configured router supplies the native chat provider when no explicit
llama.cpp chat profile is present. Its OpenAI-compatible chat endpoint uses
the same server prefix and the router's optional key. Router credentials are
bound to the generated endpoint. Legacy credentials without a router or
endpoint binding apply only to explicit provider profiles. Native discovery
admits decision models with text output and filters decision-only models.
The CLI lists router context limits, image input support, labels, and ranks.
Generated router models use discovered image support when no model profile
supplies a capability.
Chat uses the discovered context and output limits as defaults, with explicit
context and output settings taking precedence. The output allowance fits the
space remaining after the prompt. For prepared tool requests, this uses the
effective reservation and matching measured usage when available. If the
allowance shrinks, the runtime prepares the dispatch once more with that limit.
When a worker switches models, it loads limits
for the selected router and model if they are missing from its catalog. Live
selection keeps the worker's controls responsive while it waits for discovery.
Live refreshes and asynchronous model lists keep new metadata in memory.
Explicit CLI discovery and idle model selection can update the shared cache.
Loaded and sleeping chat models, including models that also output decisions,
get a bounded same-router `GET /props?model=…&autoload=false` probe. The catalog
uses the sleeping model's cached router properties and issues no load or wake
command. Templates reporting recognized `reasoning_effort_levels` offer `off`
and exactly those active levels. Requests send `enable_thinking` and the chosen
`reasoning_effort` in `chat_template_kwargs`. Off sends `"none"` only when the
template advertises it. With no recognized active levels, a template containing
`enable_thinking` still offers `off` and `medium` and sends `enable_thinking` and
`preserve_thinking`. Templates with neither recognized active levels nor an
`enable_thinking` marker expose no thinking control. Decision-only models skip
template discovery. An unloaded chat model is listed only when router autoload
is confirmed and its status has no failure. It reuses previously observed
thinking for the same router, credential, and model without a model-specific
probe. If a request hook rewrites the model, the resulting request uses the
final model's confirmed template settings. Unknown models on the same router
receive no auto-detected thinking kwargs. Native discovery caps the template
probe batch at two seconds and still publishes available
model metadata when a probe fails or exceeds the time limit. Read-only
refreshes retain the last known capability in memory for the same router,
resolved credential, and model, with
the matching shared snapshot as a fallback. If the model list request fails,
the matching in-memory catalog remains available. A newer matching shared
snapshot takes precedence. A successful plain-template probe clears thinking
support. Writable refreshes reconcile failures with the latest
matching snapshot at publication, preserving concurrent successful observations.
Worker configuration, thinking level queries and idle model selection refresh
known models, so a loaded model can gain thinking support after starting in
sleep. During a live TUI switch, the worker applies the requested level after
refreshing the selected router and reports the effective level back to the TUI.
Routine
refreshes keep the result in memory. Offline selection uses the
credential-scoped cache without probing.

#### Interactive router management

`/llama` appears in command completion as `Manage llama.cpp router models`.
It opens a searchable picker for the router configured through
`LLAMA_BASE_URL` or the saved llama.cpp entry in `auth.json`. The picker uses
the configured prefix and bound bearer credential when present. Loaded and
sleeping models appear first, followed by other states in source rank and ID
order. The list includes unloaded and failed entries with the same preset,
models-directory and Hugging Face cache labels as chat discovery.

Selecting an unloaded row offers to load it. Selecting a loaded or sleeping
row offers to unload it. Confirmation sends a single `POST /models/load` or
`POST /models/unload` with the selected model ID. The router may evict models
under its configured capacity or memory limits when loading the selected
model. Workbench sends unload requests only for the explicitly confirmed model.

A load completes when the catalog reports `loaded`, or when the selected
model is absent from the catalog and its latest router status event reports
`loaded`. An unload completes when the model is absent or `unloaded`.
`--model-timeout-secs` bounds the change request and status polling together.
The picker reports a timeout and refreshes the catalog. The router can still
finish an accepted operation. Router failure status and exit codes appear in
the picker. **Refresh status** and **Retry** fetch a fresh catalog. Escape
before confirmation returns to the catalog. During a request it stops
waiting locally. The native picker keeps its refresh, retry, and stop
controls independent of the selected chat model.

**Download GGUF by repository** accepts `owner/repo` or
`owner/repo:quant`. **Search Hugging Face** submits a public GGUF search
and opens the selected repository in the same editable input. A separate
confirmation starts the router download with `POST /models` and the exact
model ID. The picker follows selected-model SSE events and polls catalog status.
Catalog polls read the selected model's `status.progress`, including after an
SSE disconnect. Workbench also accepts the older model-level `progress` when
the status has no progress object. A poll reports a single set of file totals.
Workbench records the catalog before starting the download and reloads it on
completion. If a bare repository ID disappears, a single newly completed
cache row for that repository can confirm completion. This includes a
previously incomplete quantization that finished after the download resumed.
An unchanged partial file or a sibling already downloading before the request
cannot confirm it. For an explicit quantization, the repository must match
exactly and the tag can differ in letter case.
Only a single matching cache entry that became complete after the request
can confirm a missing ID. Requests and SSE events use the original model ID.
Escape opens a stop confirmation for the current download. Workbench checks
the exact model ID in a fresh catalog and sends `POST /models/unload` only
while that row is `downloading`.
The router retains partial files when it pauses a download. Workbench
recognizes the stopped SSE result or the `incomplete` row after a confirmed
stop. An `incomplete` row on its own is reported as incomplete.

The router uses its own Hub access to fetch files. The optional `HF_TOKEN`
environment value authenticates search on `https://huggingface.co` and stays
separate from router credentials. Native search runs on submit. Live search
as you type, Hub token file discovery, repository details, quantization
recommendations and sizes, and gated-repository prompts remain upstream-only.
Enter a known quantization in the repository field.

Like Pi, the explicit command can contact the router in offline mode. Public
Hub searches require online mode. Plain HTTP loopback requests connect directly.
HTTPS requests use the configured proxy settings. Redirects are disabled.

[llama.cpp router API](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md#router-mode)

A llama-server 1.0.0 router run discovered an unloaded preset and exercised
autoload and classification via Codemode. An authenticated run verified saved endpoint and
key precedence. The native score and confidence matched Pi 1.5.0. The System
One route was checked with a loopback catalog fixture.

### OpenRouter image result checkpoint

Codemode's non-chat model catalogue exposes declared image input limits and
classifier compatibility metadata. The pinned OpenRouter image entries retain
Pi's image resize profiles, while model request headers remain private.
Native descriptors also omit endpoint URLs, which can contain private path
components; unlike Pi, scripts cannot inspect `baseUrl` in these entries.

Image results record their API and creation timestamp even when request
validation fails. Response IDs and measured usage survive malformed choices,
and accepted text and images survive an error in a later image block. Empty
choices succeed. When image generation returned image blocks and the script
emitted no image, Codemode tells the model to pass each generated block to
`image(block)`. This also applies when a script fails after generation.
The note follows the script's output budget, as in Pi. When the budget is
zero, it appears in the saved full output.
Usage estimates identify their total as locally calculated.
The published OpenRouter catalog marks 56 of the 73 bundled image models as
`/images`-only. Native sends these to `POST /images` with the prompt, optional
references, aspect ratio and resolution. It accepts inline base64 images with
an explicit media type and publishes the images only after all inline blocks
validate. Provider-reported cost survives a cost-only response or invalid image
output. The pinned catalog includes the published `imageOutput` rate for 65
of its image models. When a split is reported, its image tokens are priced
separately within the existing output total. Native keeps configured `openrouter-images` entries on
`/chat/completions` and accepts Pi's `openrouter-chat-images` spelling for that
route. Configured entries can select `/images` with
`openrouter-image-generation`.
[Upstream OpenRouter routing](https://github.com/earendil-works/pi/blob/496964a41c7ae7b47de8ba9a5b6333b64b538b70/packages/ai/catalog/sources/openrouter.ts)
· [Upstream image usage](https://github.com/earendil-works/pi/blob/496964a41c7ae7b47de8ba9a5b6333b64b538b70/packages/ai/src/api/openrouter-images-shared.ts)

Codemode tool results and native operation history retain optional image,
reasoning and one-hour cache-write token counts. Combined cost is marked
provider-reported only when each component was reported. RPC tool messages
expose the combined usage, and session statistics count the recorded nested
operations once. `/session` includes the operation usage for the selected
branch.
[Upstream usage aggregation](https://github.com/earendil-works/pi/blob/496964a41c7ae7b47de8ba9a5b6333b64b538b70/packages/coding-agent/src/core/usage-totals.ts)
Non-data URLs and structurally incomplete data URLs are ignored. Unlike Pi,
pi-rs validates generated image MIME types and base64 before exposing them and
retains its response-size limit. Provider-level operation headers are bound to
the provider endpoint, including for classifiers; model headers apply to their
own endpoint. Codemode sends image generation once, including when OpenRouter
returns HTTP 429 with retry headers. A script deadline or caller cancellation
closes the in-flight response. Loopback checks cover those paths, the 7 MiB
provider response cap, and a zero-token text preview that retains the image and
spills the generated text to a file. No live OpenRouter account was used.
[Pinned OpenRouter image request](https://github.com/earendil-works/pi/blob/8d9408574325a12e2e34898bb8fa22784120e479/packages/ai/src/api/openrouter-images.ts#L68-L85)
[Pinned Codemode image calls](https://github.com/earendil-works/pi/blob/8d9408574325a12e2e34898bb8fa22784120e479/packages/coding-agent/src/extensions/codemode/execute.ts#L792-L810)

### Radius image generation

Codemode lists Radius image models from the authenticated gateway catalogue
and ignores unknown input and output modalities. Before the first catalogue
is available, the default Radius gateway uses the bundled image models.
A fetched or cached catalogue replaces that fallback, including when it has
no images. Custom gateways use their own catalogues. The local cache is bound
to the gateway and account and supports offline listing. The bundled image
snapshot comes from the default gateway's public `/v1/config`. Offline
availability listing requires a known account identity. General listing can
show the public fallback when a configured credential command is unresolved,
without running the command or reading that account's catalogue cache.

Generation sends a single `POST <baseUrl>/image` with the declared model,
ordered input blocks, and supplied image options. Native Codemode also accepts
a string `sessionId` and an object `metadata` in the third argument and passes
them to Pi Image. The authenticated route uses the same origin check as Radius
chat and decision discovery, and the request is never retried or redirected.
Responses preserve ordered text and image blocks, the response ID, and usage,
including a provider-reported cost without token counts. Native Codemode
validates image MIME types and base64 and rejects malformed output without
publishing a partial image result.
[Pinned Pi Image protocol](https://github.com/earendil-works/pi/blob/2126569de40d5595dd3f41f7af126001f04c1de0/packages/ai/src/api/pi-image.ts)

### Chat model connection and compatibility

Codemode's chat-model catalogue includes declared input modalities, reasoning
capability, thinking-level mappings and maximum output tokens when that
metadata is available.

Configured chat models can select their own endpoint and request headers.
Startup credentials remain bound to the original provider and endpoint after
a model switch. Provider, model, and override compatibility settings can
select the token-limit field, message roles, streaming usage and finish
handling, and provider-specific thinking fields. Textual assistant reasoning
is replayed only to the model and endpoint that produced it when the receiving
adapter requires that field.

For Chat Completions, `compat.vllmPriority` supplies the numeric top-level
`priority` request field, including zero and negative values. Custom model settings
override provider settings; provider settings override bundled model defaults.
Model overrides apply afterward, and explicit
`samplingParams.priority` takes final precedence. Focused loopback tests cover
these configuration paths; no live vLLM server was used.

For reasoning-enabled Chat Completions models, `compat.thinkingTokenBudgetField`
selects `thinking_token_budget`, `thinking_budget`, or `thinking_budget_tokens`;
`supportsThinkingTokenBudget: true` selects `thinking_token_budget` by default.
Custom model compatibility overrides provider values, while provider settings
override bundled model defaults. The selected thinking level uses
Pi's default or configured `thinkingBudgets`, capped to leave 1,024 tokens for
the answer within the host's output limit. Off and non-reasoning models omit the
field. Discovered Ollama reasoning capability is carried through the RPC and
interactive worker to the request, even when discovery omits explicit thinking
levels. Both `chatTemplateArgs` for Baseten and `chatTemplateKwargs` for
`chat-template` can resolve `thinking.budget` using the same cap.
`chatTemplateKwargs` accepts scalar literals, null, and Pi's three thinking
variables. An explicitly configured template can use a selected budget for a
pi-rs custom model with unspecified reasoning capability. The variable is omitted when thinking is off
or no budget fits. Loopback tests cover the
top-level field and a Baseten template argument. Live compatible-server
verification remains open.

Loopback RPC checks exercised model and endpoint switching, header and key
isolation, reasoning replay, stream completion and reported usage and cost.

Chat Completions combines system instructions at the start of the request by
default. Models that declare `compat.supportsMidConvoSystemMessages` keep
later system instructions in place. The catalog preserves this capability
from Pi for applicable models, and provider or model configuration can override it.

The bundled chat catalog includes chat-completions entries for Cerebras,
DeepSeek, Fireworks, Groq, Hugging Face, Moonshot AI and Moonshot AI CN,
OpenRouter, Together, Z.AI, and Z.AI Coding CN. It preserves their context,
output, image and thinking capabilities from the pinned Pi AI release.
User models and overrides take precedence. The CLI lists available providers
together, and `--provider` can restrict the list to one. Built-in environment
keys and endpoint-bound saved credentials stay off user-configured relays.
Baseten and NVIDIA's bundled chat-completions catalogs include model-specific
compatibility, NVIDIA polling headers and Baseten's thinking template. The
native catalog includes 18 Baseten, 10 NVIDIA NIM and 112 Hugging Face Router
entries.
Together has a separate, newer catalog snapshot. Baseten and Together expose
Kimi K3.1 Pro with image input. Baseten lists a 262,144-token output maximum,
and Together lists 1,048,576 for both Kimi K3 and K3.1 Pro. Hugging Face uses the system instruction role.
Users can configure additional NVIDIA deployments by ID. Catalog entries that
use other upstream APIs still need their own adapters. Live inference on the
updated catalogs was unverified.

### Nix model catalog revision b7931392

The native offline catalog applies the model identities and supported metadata
changed between Pi's Nix revisions `16e033d6` and `b7931392`. Chat changes
include new models and aliases, price and token-limit updates, DeepSeek
system-message support, and Groq strict-tool compatibility. Existing native
model entries and metadata outside that delta retain their separate sources,
including Together's catalog and the Bedrock Nova cache-write estimate.
Radius applies this delta to its offline fallback. The authenticated Radius
catalog controls account-specific model availability and upstream routing.

OpenRouter lists the two Perplexity Decider free aliases as System One
classifiers with images in state URLs. Vercel lists Liquid d1.3 Ultra,
SubQ Snap 1.2 and Drex Max v1.2. The upstream removals apply to bundled
entries, including OpenRouter's legacy `openai/gpt-image-1` image model.
Explicit user models can still supply those IDs. Baseten decision models,
the OpenCode Zen and Go classifier additions, and the Zen JEV image
metadata were already present. The Rust SDK's classifier backend and
Codemode resolve the same native operation catalog. The CLI's
`--list-models` lists chat models.

[Pi Nix catalog revision](https://github.com/earendil-works/pi/blob/b31a891949ca4a3dbac8cf6bf39c8cc647d64800/nix/model-catalog.json)
· [Pi System One transport](https://github.com/earendil-works/pi/blob/b31a891949ca4a3dbac8cf6bf39c8cc647d64800/packages/ai/src/api/typesafe-system-one.ts)

### OpenRouter account catalog

Interactive startup, the model and scope pickers, a successful OpenRouter login
and `pi update --models` refresh the configured OpenRouter account's
`GET /models/user` list. Only chat models are filtered. The provider's input
window, output limit and prices override the bundled values. Local model
definitions and explicit overrides retain their usual precedence. When a model
is selected during a reply, the terminal worker applies the same account
catalog snapshot as the parent. Cycling models during a reply uses the account
catalog and scope of the pending or most recently accepted model selection.
Terminal and RPC cycling check candidates against the cached catalog for the
account each candidate would use, while keeping explicit local model definitions
eligible. RPC cycling skips excluded candidates and continues in scope order.
It uses the existing snapshot for these checks and restores the matching catalog
when it selects a model on that account. RPC `set_model` checks the confirmed
destination catalog before recording the selection or probing `/models`.
Locally defined models remain eligible, and routes without a confirmed
account catalog use their ordinary model list.
A refresh that completes during a reply still allows steering and follow-up
input in the active session. Before sending, the terminal checks the queued
message against the 8 MiB serialized size limit,
including any resized attachments. The draft and its original attachments stay
in the editor if validation or sending fails. Image and decision models use
their existing operation catalogs.

The built-in OpenRouter provider accepts its standard and documented
[US and EU regional API origins](https://openrouter.ai/blog/announcements/us-in-region-routing/)
for chat completions and messages. A key explicitly bound to a single endpoint
remains bound there. Interactive catalog refreshes use the command-line key
when its chat endpoint resolves to the same `/models/user` URL, including the
region and base path. When the connection comes from `models.json`, the next
chat request on that route and the next eligible catalog refresh after
`/reload` use the reloaded base URL and its applicable credential. The session
applies a completed refresh only when the OpenRouter route still uses the
same catalog URL and credential source as the request. Command-line keys,
environment keys and credential commands
use session-only catalogs. `pi update --models` can publish OpenRouter results
obtained with a literal key or login from the agent directory's configuration.

The native workbench starts from its pinned model snapshot. It does not download
a newer pi.dev catalog during refresh. The shared `openrouter-models.json`
records the catalog URL digest, format version, credential source,
configuration file metadata, and recognized model IDs with normalized limits
and prices. It contains no keys or key fingerprints. RPC, print mode,
`--list-models` and offline startup reuse the snapshot when its route and
configuration match. Readers ignore older snapshots without source metadata.
Shared publication holds the auth lock and checks that the OpenRouter login
and models file still match the request. A snapshot backed by a literal
models.json key stays valid while that key remains the selected source.
When pi-rs rewrites auth.json for another provider, it carries a login-backed
snapshot forward if the OpenRouter entry is identical. Edits outside the
shared write path invalidate login-backed snapshots when the file metadata
changes.

When interactive startup needs an OpenRouter default, it can refresh using an
already available key before choosing the model. For unscoped automatic selection
in a fresh session without a snapshot, the workbench refreshes only when its
first candidate is OpenRouter. It keeps the same provider preference order if the list removes that
candidate. Startup leaves credential commands to the usual request or catalog
refresh paths. On a model change, the workbench rechecks the catalog URL and
authorization. A model-specific route or authorization can suspend the account
filter. The resulting scope update refreshes OpenRouter choices and preserves
the existing choices and thinking levels for other providers. For an already
scoped Qwen relay, the update uses the resolved model IDs to recover their
positions. A later listing cannot turn a literal tag into a thinking level
or turn a thinking level into a new model ID. Cycling checks the current
listing and skips missing IDs. A separately scoped base ID keeps its own
level. Returning to the original account can restore its matching snapshot
from memory or disk.
When that snapshot excludes a scoped cycle candidate, the workbench resolves
its original scope pattern with the destination OpenRouter catalog and the
other providers' current catalogs before advancing. An unqualified pattern can
select a model from another provider. A pattern that already selected a Qwen
relay model keeps that choice when the account changes, even if another
relay has since advertised the same pattern as a literal ID. When an
account changes or the terminal refreshes OpenRouter, patterns without
a prior relay selection can use the latest listing for an exact or partial
match from any relay. The workbench records each pattern's matches before
deduplication, so shared display names and changes in catalog order do not
reassign an existing relay selection. The enabled rows in `/scoped-models`
follow the resolved session order used by Ctrl+P. Toggling an unrelated
row preserves the selected relay ID and its thinking level. If a model
is unavailable, the picker shows its unresolved pattern once, including
any thinking suffix. Removing that row removes the saved selection.
If the replacement resolves to a relay model already in scope, that model
keeps its own position and thinking level. New matches enter the refreshed
scope in pattern order, so subsequent RPC and terminal cycles continue
from the selected model.

A missing key or an HTTP 401, 403 or 404 restores the bundled list. Relays
can still supply models through ordinary `/models` discovery. An HTTP 404 from
`/models/user` leaves an unfiltered discovery request in flight, including
during a retry. Removing a previously applied account filter restarts
ordinary discovery in the interactive session, including at startup with the
pickers closed. The result restores matching relay-only IDs to the active
model scope. Other
failures leave the previous list available. A cancelled picker cannot publish
its own pending refresh.

[Pi account catalog](https://github.com/earendil-works/pi/blob/569f35024161e31e59ad2f7d716e66a6187b6d90/packages/ai/src/providers/openrouter-user-models.ts)
· [Pi refresh behavior](https://github.com/earendil-works/pi/blob/39772829d0497edf3254d6a806b950dc61442084/packages/coding-agent/docs/providers.md#openrouter)

### Together catalog

Together bundles 23 tool-capable, nondeprecated chat models from the
`togetherai.models` snapshot checked on December 3, 2026. The v2 catalog excludes
Prism Ternary Bonsai 27B and lists a 262,144-token output limit for Inkling 2
Small. [models.dev v2 catalog](https://models.dev/experimental/v2.0/api.json)

Pi's Together generator at `496964a41c` filters out deprecated entries and maps
the active reasoning models to binary thinking.
[Together mapping](https://github.com/earendil-works/pi/blob/496964a41c7ae7b47de8ba9a5b6333b64b538b70/packages/ai/catalog/providers/together.ts)

Together keeps Kimi K3 as its default. Requests use `reasoning.enabled` for
thinking, with `off` and `high` as the available levels. If a previously bundled
Together ID is absent from the official catalog or a successfully loaded
catalog on a custom endpoint, saved defaults and resumed sessions use the
existing retired-model fallback. Custom endpoints without a loaded catalog
retain saved IDs. Switching to a different workspace refreshes the custom
catalog for a saved retired default when endpoint probes are allowed. A replacement
from that catalog can become the new workspace default even when the launch
workspace used another provider. Advertised, explicitly configured, and bundled
models whose effective route matches that endpoint are eligible for its fallback;
configured and advertised models retain preference over other bundled entries. The
configured model ID owns case variants when choosing the effective route, so a
separately routed model cannot reappear through the relay under another spelling. The
automatic workspace refresh connects directly to a loopback relay in offline
mode. Ordinary inference and user-requested discovery honor proxy settings in
both modes. The fallback applies to
`deepseek-ai/DeepSeek-V4-Pro-0813`, `MiniMaxAI/MiniMax-M3`,
`openai/gpt-oss-120b`, `Prism-ML/Ternary-Bonsai-27B`, and `thinkingmachines/Inkling`. The former IDs still
participate in case-insensitive exact CLI selection and normal credential
precedence. A saved ID that matches an explicitly configured retired model
uses that model's configured spelling and route. Startup leaves the settings
file as written.

### Google Vertex AI

The native Google Vertex AI provider includes the 17 chat models from Pi AI
1.6.0 and uses the Vertex publisher model endpoint. The Express API route
accepts `GOOGLE_CLOUD_API_KEY` or a saved key. Vertex projects can use
Application Default Credentials through the installed Google Cloud CLI,
including Pi-format saved project, location, and service-account file settings.
ADC attaches only to the official endpoint. Use `GOOGLE_CLOUD_PROJECT` or
`GCLOUD_PROJECT`, and `GOOGLE_CLOUD_LOCATION` to configure it without a saved
credential. Google-authenticated calls use the quota project from the credentials
file when it supplies one. Vertex SDK clients scope signed replay to their
Vertex endpoint by default. Explicit provider replay scopes remain available.

Native ADC discovery checks the explicitly configured file or the local gcloud
credentials file. Terminal `/login google-vertex` offers a masked API key,
ADC, or a service account file. The last two save the project and location
in a Pi-compatible credential entry. Both file-based methods check that a
credentials file exists before replacing the saved credential. An environment API key still
takes precedence over ADC, and ADC uses `GOOGLE_APPLICATION_CREDENTIALS` when
it has no saved credentials file, following Pi. Metadata-only ambient credentials remain
unsupported. Loopback tests cover Express and project-scoped routes. No real
Google Cloud credential was available for acceptance testing.

### OpenAI Codex

The direct OpenAI and Codex catalogs include [Pi's GPT-6.3 Astra entry](https://github.com/earendil-works/pi/blob/e679abd353e314fbc393b855faf21b36a4f2dbb1/packages/ai/catalog/providers/openai-codex.ts).
Its 272,000-token context and 128,000-token output limits also apply to
the Azure entry. The Azure model still requires a configured deployment.
Both direct routes support tool search and additional tools. Codex maps
`minimal` to `low`. Neither direct route offers `off` for this model.
Codex models advertising mid-conversation effort use configuration updates
before earlier replies and for the current reply. This includes switching
thinking off when the model maps that setting to `none`. The request keeps
its top-level reasoning effort stable for prompt-cache reuse. System text is
sent at the beginning of the ordered input, using the model's instruction
role. This keeps the system prefix stable as turns are appended on GPT-6.2.

`openai-codex` exposes eleven pinned models through the ChatGPT Codex
Responses route. It supports native HTTP streaming, model-specific reasoning
levels, image inputs, tool calls, and endpoint-bound response replay.
Codex's provider-side output limit starts at 16 tokens. With that limit enabled,
a smaller positive budget ends the run before a request goes to Codex.
A model with `compat.supportsMaxOutputTokens: false` uses local output safeguards.
`pi login openai-codex` uses browser PKCE, and `--device-code` selects
device authorization. Browser sign-in also accepts a pasted code or redirect.
The terminal offers both methods. Existing Pi Codex
credentials can be read and refreshed in place. A refresh in flight saves
rotated credentials even when the requesting turn is cancelled. They stay bound to the
official Codex endpoint and are independent of native `openai-chatgpt` accounts.

Codex and Copilot use Pi's five-minute refresh window against the expiry
stored in `auth.json`. A refresh that returns a shorter-lived credential is
saved for ordinary inference. An explicit bearer-token export still requires
the effective minimum validity after the saved refresh. Loopback fixtures
covered early refresh and persistence. Live Codex and Copilot refresh was
unverified.

Codex also accepts Pi's `transport` setting. `auto` and `websocket-cached`
can reuse a direct connection and send a transcript suffix when the request
matches the previous conversation. `websocket` sends the full history on
the connection, and `sse` uses HTTP directly. WebSocket requests omit the
HTTP-only `stream` flag as specified by the [Responses WebSocket protocol](https://developers.openai.com/api/reference/resources/responses/websocket-events).
An unavailable WebSocket
upgrade falls back to HTTP SSE before any inference request is sent.
`websocketConnectTimeoutMs` controls the opening deadline independently of
`httpIdleTimeoutMs`. It defaults to 15000 and accepts 0 or `"disabled"` to
remove the opening deadline. Native provider-response hooks receive the sanitized HTTP handshake status and
headers when a connection is opened. An upgrade failure or interrupted
WebSocket response makes later attempts use SSE for up to a minute, including
with prompt-cache retention disabled. With no session key, the cooldown
applies to the route. An interrupted response returns its error without
issuing another inference request for that attempt. A server that loses the previous response
ID receives the full transcript on retry.
Explicit `session-id` and `x-client-request-id` headers take precedence in
native WebSocket handshakes. These values also scope connection reuse and SSE
cooldown. The client checks an idle connection with a WebSocket ping before
sending the next request and replaces the connection if the check fails.
As in Pi v1.6.0, a socket can be reused for up to 45 minutes after connecting,
with a five-minute idle timeout. An ongoing response can finish on its
existing connection.
An explicit connection-limit rejection before output opens a new connection
once. Stream error statuses distinguish retryable service failures from
terminal account limits. Native HTTP SSE uses a zstd-compressed JSON body
when compression succeeds. The WebSocket request stays a JSON text frame.
Responses can carry JSON as text or binary WebSocket messages. Binary UTF-8
decoding removes a leading BOM and replaces malformed byte sequences, as Pi
does. Ping, pong and empty decoded messages do not reset the configured HTTP
idle deadline for a response.
The native client retains its per-attempt interruption policy. Loopback
fixtures cover both frame handling and the deadline. Authenticated acceptance
of these transport cases was unverified.

OpenAI Responses and Codex models with `compat.supportsOpenAIGrammarTools` advertise grammar
tools as custom tools. They choose a nonempty Lark definition before a regex
definition and map streamed input onto the single required string argument.
Replay uses the matching call and result item types for the tools advertised
on the current request. Historical function arguments retain their full JSON
when they cannot be represented as a single string. Models without the
capability and the pi-rs ChatGPT plan namespace use function tools.

Responses and Codex can anchor tool declarations to the session transcript.
Models with `supportsAdditionalTools` and mid-conversation system messages
receive `additional_tools` items and notices for removals. When a tool
batch moves multiple changes to the same position, removal and reactivation
retain their recorded order. Models with
`supportsToolSearch` and mid-conversation system messages can receive synthetic
search results for later additions. Removals and redefinitions start a new
top-level tool set on that route. The agent keeps the request's active tool
permissions as the authority for execution. Changed loadouts follow the
session branch and retain native historical declarations after extension
removal. Imported declarations can also explain retained calls for tools no
longer registered. Sampling constraints travel with their recorded declarations.
Responses projects historical grammar calls using the declaration at their
position, including the original raw-input argument. This keeps a historical
call replayable when a later definition renames the argument. Pi 1.6.0 uses
the latest argument name in that case. Legacy declarations without a recorded
constraint remain plain tools. When an extension rewrites the request, tools
use the final
top-level declaration list. Loopback tests cover successive requests and
replay. Live Codex and Responses tool search were unverified.
Authentication and grammar tool streaming were exercised with fixtures.
Live sign-in and inference were unverified because no account was available
for acceptance.

Chat Completions models that advertise both `supportsMidConvoSystemMessages`
and `supportsMidConvoToolAdditions` replay append-only tool loadout changes
as system messages with a `tools` array. Removals and redefinitions fold into
the top-level declarations, and later additions keep their conversation
position. Like Pi, this route uses the latest definition of a redeclared
grammar tool for replay. Calls with incompatible historical arguments keep
their full JSON. This covers compatible Kimi routes in the bundled catalog. Routes
without both flags send the active top-level declarations. Compared the
published Pi Moonshot request payloads and exercised native request projection
with fixtures. Live Kimi tool additions were unverified.

Chat Completions sends consecutive tool results before a single user message
containing their attached images. The shared caption and image order match Pi.
An automatic tool-list update anchored within
that group is sent after the results and their images. Synthetic assistant
messages include any reasoning field required by the configured provider. The native adapter keeps structured tool
output in the result text and moves its image bytes to that user message.
Custom model compatibility settings can
include tool names on results, insert an assistant turn before the next user
message, preserve empty assistant content, or send an empty tools array when
the transcript has tool history. Loopback checks covered grouped images and
the configured payload. Live verification on compatible servers remains open.

### GitHub Copilot

The native catalog includes Pi AI v1.6.0's 35 Copilot chat models across
Chat Completions, Anthropic Messages, and OpenAI Responses. Models that
advertise thinking effort on Chat Completions use its reasoning-effort field.

Native Copilot Chat Completions retain the latest nonempty opaque reasoning
value for replay, including turns with no reasoning text. Valid structured
reasoning details take precedence. The value is stored in private journal
metadata and replayed only for the same provider, model, and resolved Chat
Completions endpoint. The displayed transcript omits the opaque value and shows
reasoning text when present. Loopback tests cover the wire format and replay
after reopening a session, following the [pinned Pi opaque reasoning fixtures](https://github.com/earendil-works/pi/blob/2126569de40d5595dd3f41f7af126001f04c1de0/packages/ai/test/openai-completions-reasoning-opaque.test.ts).

Copilot Messages and Responses expose strict sampling for supported tools.
Ordinary Responses function declarations explicitly send `strict: false` to
prevent Copilot from imposing strict sampling and filling optional fields.
Copilot Responses models with `supportsAdditionalTools` receive transcript-level
`additional_tools` items through the same Responses adapter. A published Pi
fixture confirmed the request shape. Live Copilot tool updates were unverified.
`COPILOT_GITHUB_TOKEN` supplies a short-lived Copilot API token.
`pi login github-copilot` and `/login github-copilot` support GitHub.com's
device authorization and store a Pi-compatible OAuth entry. pi-rs can also
read an existing entry, refresh access, and filter the picker by the stored
account catalog. If catalog discovery fails during refresh, inference uses the
new token and the last saved catalog. An admitted refresh and its write finish
even if the caller cancels. Copilot's device poller follows the server interval
on `slow_down` and adds five seconds when it supplies no interval. Saved OAuth
tokens can route to individual, business, or enterprise Copilot inference hosts. Requests carry the Copilot initiator and
vision headers.

Native sign-in leaves account model policies as configured. Use
`pi login github-copilot --enterprise-url company.ghe.com` or
`/login github-copilot company.ghe.com` for an Enterprise account. The
terminal sign-in picker prompts for the domain and accepts a blank entry
for github.com. The saved domain directs future refreshes, including for
credentials imported
from Pi. The inference token can select an official Copilot proxy or an
API host bound to that Enterprise domain. Sign-in and refresh use HTTPS,
and the verification link must belong to the selected GitHub host.
Local fixtures cover Enterprise endpoints, polling, refresh and routing.
Live GitHub device authorization and Copilot inference were unverified
because no subscription credentials were available.

### OpenRouter browser authorization

`/login openrouter` and `pi login openrouter` use OpenRouter's browser
authorization with S256 PKCE and a unique loopback callback. The terminal
dialog also accepts a pasted redirect URL or code. The returned key is
stored in the private auth file and is available only to the official
OpenRouter chat, classification, and image endpoints. `/logout openrouter`
removes the saved key. `/login openrouter api-key` opens the existing masked
API key editor. Browser startup, input masking and cancellation were
verified in both terminal modes. A loopback fixture exercised code exchange,
and credential tests verified official-route isolation.

The authorization contract follows
[OpenRouter's OAuth PKCE documentation](https://openrouter.ai/docs/guides/overview/auth/oauth).

OpenRouter chat also preserves structured `reasoning_details` across tool
continuations and session restarts. Text and summary fragments are combined
into their logical blocks, and encrypted blocks stay separate. Replay is
bound to the original endpoint and model. A loopback RPC check exercised
restart, encrypted-only thinking and a switch to a different model endpoint.

### Terminal session restoration

An interactive native session can report an OSC 7577 resume command when
a supporting terminal supplies `OSC7577_TOKEN`. The report binds the native
executable, canonical journal path, and canonical workspace. Automatic restore
checks that workspace before reading the journal or evaluating project trust.
A journal with a different saved workspace is rejected. Ordinary `--session`
and `--resume` retain their existing workspace behavior.

The command carries restrictive options such as `--no-trust`, `--no-mcp`,
`--no-extensions`, `--offline`, and explicit tool selections, including
`--coding-tools`. The command carries the model scope, terminal mode, theme
name, and explicit request, output-token, output-budget, model-time, and
context-window limits. Pi skips reporting for ephemeral sessions and pending
trust decisions. It also skips reporting for credentials, connection options,
project directories, explicitly selected extension, skill, prompt-template
or theme resources, extension flags, external order or evaluation endpoints,
system prompt overrides, and extra instructions. Interactive mode adds its
default extensions again on restore. Automatic restore
accepts an owner-only regular journal under protected directories on an
allowlisted local filesystem. Linux accepts ext-family, XFS, Btrfs, and tmpfs.
macOS accepts local APFS, HFS, and tmpfs
with ownership enforced and without extended ACL grants. The checks reject
unknown filesystem semantics, network filesystems, and mounts that ignore
ownership. The session picker keeps the canonical journal and original
workspace when a path resolves through an alias. Workers and the picker use
existing-only opens for that journal, including later reopens. An explicit
new session can create a journal.

If Pi cannot verify protection for the workspace or its project configuration
and resource paths at report or restore time, the normal project trust prompt
requires fresh approval before loading trusted project configuration. Project
package declarations and project MCP configuration that starts a local
process also require approval. This includes enabled stdio servers and HTTP
servers with command-backed headers, as well as project overrides or settings
that enable those user servers. A previously denied workspace remains
untrusted. These safeguards are native restrictions on unattended restore.

Session switches replace the report. Returning from suspend refreshes it
immediately, including during package reload. A missing journal or a normal
quit clears the record. Pi removes the token before starting the runtime or
child processes and keeps it out of the journal. [Pinned upstream reporter](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/modes/interactive/program-resume-reporter.ts).

### Terminal hyperlink capability

An explicit boolean in `terminal.hyperlinks` takes precedence over
`PI_HYPERLINKS` and automatic terminal detection. Use `"auto"` for automatic
detection. Existing non-boolean values in `terminal.hyperlinks` and
`terminal.trueColor` are preserved and use automatic detection too.
Both transcript modes redraw Markdown links after `/reload`. Returning from
a boolean hyperlink override to automatic mode refreshes detection, including
the tmux client capability probe. Subsequent draws reuse the detected result.

In both transcript modes, Markdown accepts `http:`, `https:`, `mailto:` and
`file:` destinations. Relative and absolute paths that exist resolve to
`file://` URLs against the session's working directory. A trailing line or
column reference such as `:12:3` or `#L12-L14` is removed from the opened URL.
Missing paths and unsupported schemes keep the label's surrounding Markdown
style and display the original target in `mdLinkUrl` when it differs from the
label. Openable links use the theme's link styling. Displayed targets inherit
surrounding bold, italic, and strikethrough formatting. The
`markdown.showLinkUrls` boolean defaults to `false`. Turning on **Show link
URLs** in `/settings` redraws existing messages and prints the original
target after clickable labels when the label does not already show it.
A trusted project setting takes precedence over the user preference, as in Pi.
When a trusted project defines `markdown.showLinkUrls`, pi-rs labels the
effective value as project-controlled and the picker leaves both settings
files untouched.
Full built-in and extension changelogs use this setting and the same
session-relative link resolver. Relative session directories are resolved
against the host's current directory before converting paths to absolute file
URLs. pi-rs gives an existing literal working directory precedence, including
one whose name starts with a tilde. It resolves parent components in existing
literal directories through the filesystem, preserving the restored directory
when a symlink precedes `..`. A later symlink remains literal, so a session
restored from `../alias` resolves a link to `../notes.md` beside the alias.
If the literal directory does not exist, pi-rs
expands saved `~` and `~/...` or resolves `..` lexically in other relative and
absolute paths, then checks the resulting directory.
On Windows a drive-relative link on the same drive uses the session directory.
Angle-bracketed and bare email links preserve the visible address and
percent-encode characters such as a literal `%` in the opened address.
The same encoding applies inside strikethrough. Explicit `mailto:`
destinations retain their existing encoding.
[Pinned Pi settings merge and persistence](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/core/settings-manager.ts#L645-L659).
[Pinned Pi link rendering](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/tui/src/components/markdown.ts#L942-L960),
[Markdown settings](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L1591-L1597),
and [changelog rendering](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L2483-L2492).
[Pinned Pi session cwd normalization](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/core/session-manager.ts#L1800-L1822)
and [path normalization](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/utils/paths.ts#L118-L146).

### Terminal color capability

In regular and fullscreen mode, a boolean `terminal.trueColor` takes precedence
over `PI_TRUE_COLOR` (`1` or `0`), followed by Pi's automatic detection from
terminal environment hints and the platform. As in Pi, other setting values
leave detection in charge. The startup session picker uses the same precedence.
`/reload` reads the setting again, so removing an override restores the
environment-derived mode. Regular mode redraws its committed
transcript when the mode changes.

In 256-color mode, foregrounds and backgrounds use Pi's RGB-to-ANSI conversion
at the point of drawing. Theme contrast and syntax highlighting are computed
using the original colors, and palette indices stay the same in both modes.
Native output still follows Crossterm’s `NO_COLOR` handling. Session exports
retain their original color behavior.

See the pinned Pi [settings override](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/core/settings-manager.ts#L1204-L1211),
[capability detection](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/tui/src/terminal-image.ts#L71-L194),
and [ANSI conversion](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/tui/src/colors.ts#L279-L307).

### Terminal progress indicator

The `terminal.showTerminalProgress` setting and the `/settings` toggle
publish the same OSC 9;4 indeterminate indicator as Pi while a model
request or compaction runs. A one-second keepalive maintains it in
terminals that clear stale indicators. Completion and terminal teardown
clear the indicator. The settings toggle edits only the user-level member
of the terminal settings object.

`terminal.showImages` and `terminal.imageWidthCells` control inline terminal
graphics. Both terminal modes apply changes from `/settings` to images
already in the transcript. Hiding graphics preserves textual tool results
and leaves model image delivery intact. A PTY check exercised visibility,
width changes, and existing user and tool images.

### Terminal autocomplete

Tab opens a selectable list when more than one file or command matches. The
selection replaces only the current word, preserving text to the right of
the cursor. Enter and the configured `app.message.followUp` key submit the
completed command from the slash command-name menu. Both keys insert a file
completion and leave the draft in the editor. A slash catalog can offer an
absolute path, including a root-level file such as `/report.txt` or
`/quit notes.txt`. The path keeps its leading slash through callback
delegation and stays in the editor after confirmation. In a command-name
lookup, catalog entries for known commands are passed to callbacks without
the leading slash and keep supported arguments. Enter also runs known
slash-led commands returned by a callback in this context. While a path
from a filesystem search or a forced lookup remains in the menu, Enter keeps
every row with the same slash-prefixed value editable, regardless of lookup
order, row order, or label. Return the bare command name to make that row executable.
`Next` discards the origins from that callback's earlier lookups. A fresh
command lookup can restore its slash and run normally. Tab inserts the
selected completion, and Escape keeps the original draft. A pending refresh
of a menu with file candidates consumes Enter and the follow-up key.

Command submission accepts Pi's leading whitespace, including a BOM.
Ordinary prompts keep their draft whitespace. Explicitly submitting a
slash-led draft checks the full normalized command name in the worker,
including a name such as `ops/status`.
When a draft starts with whitespace or a BOM and command lookup misses,
ordinary prompt handling receives the original draft, including all leading
and trailing whitespace. Unregistered `/skill:name` invocations also keep
their original whitespace, even without leading padding. Other unregistered
slash commands without leading whitespace report `Unknown command. Use /help.`,
including multi-component names.
[Pi's command lookup and prompt fallback](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/coding-agent/src/core/agent-session.ts#L2229-L2254).

Selecting a built-in `@` file completion removes the search trigger from
the draft and keeps any `@` that belongs to the name, such as `@types`.
The menu shows file names with their paths. Windows paths use forward slashes.
Unix backslashes retain their filename meaning. A query such as `@ty` can match
`@types` in the current search directory by matching consecutive characters in the
name. Like Pi, file completion scans the current line up to the cursor, so an
unmatched quote on another line has no effect. A closing double quote ends
the quoted file token. An equals sign can
introduce a token such as `mode=@file`. Pi-rs also supports literal equals
signs after an explicit file trigger, as in `mode=@cfg=value/child`, within
the same token. Directory completions continue inside double quotes.
Quoted Unix paths escape literal double quotes and backslashes.
Relative path completion resolves parent segments lexically before listing the
directory, including when a canceled component is missing. A shortened path
that would start with a literal tilde component gains a leading `./` so it
continues to refer to the workspace path. An explicit `~/` prefix lists the home
directory and remains home-relative in the draft. On Unix, completion uses the
home directory of the process's effective user ID when both `HOME` and
`USERPROFILE` are unset.
A directory symlink keeps its link name and gains a trailing slash, so
completion continues through it. File symlinks and links whose target cannot
be resolved use file completion. A file adds a separating space. A path such as
`!date` becomes `./!date`.
Native `@` completion quotes slash-led
absolute paths, including `/export` and `/tmp/report.txt`, so they reach the
model even if an extension registers the same path as a command. The
provider sees the trigger while completion
continues. Leaving the token, submitting, replacing or recalling the draft,
undoing, or changing providers clears that state. Extension-owned completion
values continue to use the existing API, including a literal `@` in items
returned directly by an extension. A wrapper can change `force` and retain
native file behavior by delegating for the same text and cursor and keeping
the native value and token prefix. The editor tracks the candidates actually
returned by that fallback, including files that appear during the request
and candidates kept across repeated delegation. Only calls on the original
draft and caret can contribute built-in file candidates. When a callback
returns `Next`, the next provider and its nested lookups can supply new
native origins for the returned rows.
For a tracked built-in file selection, the editor uses the native edit range
when the reply produces the same text and keeps the caret from the reply.
This works when `AfterDelegate` returns the edit or returns `null` to pass it
through. A quoted file consumes the search marker even if the edit only adds
a space after the closing quote. A quoted
directory keeps its caret inside the closing quote without a separating
space. Pi inserts a marker for a long paste and uses that line for
completion. Pi-rs keeps the expanded draft in its extension API and uses
collapsed pastes as boundaries for built-in and delegated fallback
completion on the current draft. A removed `@` stops following the cursor
across a paste marker, and a quote inside a collapsed paste stays in the
payload. A visible closing quote still participates in completion.
[Pi current-line completion](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/tui/src/autocomplete.ts#L332-L353),
[Pi file-token extraction](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/tui/src/autocomplete.ts#L520-L535),
[Pi paste storage](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/tui/src/components/editor.ts#L1249-L1266),
[Pi completion view](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/tui/src/components/editor.ts#L2314-L2344),
[Pi quote handling](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/tui/src/autocomplete.ts#L433-L447).

Delegated edits that pass through a wrapper keep unchanged leading
and trailing text outside the projected range. This preserves an unchanged
collapsed paste even when an extension's own prefix spans it.
Native rows match on value, label, and description first, consuming each
source row once. For a decorated item, value alone can match when it occurs
once in the returned menu and matches exactly one remaining native row. The
existing protocol carries value, label, and description, so a single
replacement with the same value is indistinguishable from a relabeling. If returned rows are
identical, the first exact match consumes the native row. If several
decorated rows have the same value and there is no exact match, their
leading `@` stays literal. A wrapper
can also insert only a suffix if the edit still produces the selected native
token. The terminal withholds Enter and follow-up confirmation while a
changed file menu is refreshing. This includes menus with a slash-prefixed
path and refreshes requested with Tab. Superseded replies cannot complete the
pending selection.
[Pi file completion update](https://github.com/earendil-works/pi/commit/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596)
and [path completion symlink handling](https://github.com/earendil-works/pi/blob/a4df6c799a87e5aa5788ac38da3e7c0a27f11717/packages/tui/src/autocomplete.ts#L675-L685).

`autocompleteMaxVisible` sets the row limit. `enableSkillCommands` controls
skill suggestions while preserving manual skill invocation and discovery.
Both regular and fullscreen autocomplete list every upstream built-in slash
command alongside the native commands, with descriptions and inline argument
hints. Built-in command metadata takes precedence over a same-named prompt
template. Slash command names use Pi's case-insensitive fuzzy score, with
matches on bare skill names ordered before matches found through the full
skill invocation. Equal scores preserve the native resource load order,
including explicit path order and path-sorted directory scans. Native
absolute paths with multiple components use file completion. An active `@`
file token takes precedence over slash-name ranking, including after a tab
or nonbreaking space.
[Pinned Pi file and slash provider](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/tui/src/autocomplete.ts#L338-L385)
[Pinned Pi command catalog](https://github.com/earendil-works/pi/blob/8d3d0b452c1f4fabe4bdd277df1a5dc616523fc2/packages/coding-agent/src/core/slash-commands.ts#L19-L43)
[Pi follow-up autocomplete fix](https://github.com/earendil-works/pi/commit/27157503ed1d5150ac89843e3ba2227654c03f58)

### Model image delivery setting

`images.blockImages` replaces images with a text placeholder in outbound
chat context. Image data remains available in the local transcript and
journal. Codemode rejects image-bearing classifier and image-generation
inputs while the setting is on. The `/settings` toggle takes effect on the
next request. A PTY and loopback check covered local display, user and tool
image delivery, a live setting change, and blocked Codemode calls.

### Skill and prompt discovery

Skill directories recognize `SKILL.md` roots and direct Markdown skill
files, skip hidden and dependency directories, and honor local ignore
files. A declared root takes precedence over nested skills. Name and
description diagnostics preserve otherwise loadable skills. Malformed
prompt templates report their path while other templates remain usable.
Prompt descriptions without frontmatter use a bounded first-line preview.
A missing literal path supplied with `--prompt-template` produces a warning
once per resolved path. Other templates remain available. In RPC mode, the
host writes resource warnings to stderr and keeps them out of JSON responses.
This includes paths reported by extension resource discovery at startup.
Native glob patterns that match no files remain errors.

Native `grep` now applies inclusion and exclusion globs with the same
walker semantics as ripgrep, including workspace-relative patterns. Explicit
file targets still work with exclusion globs. Native `find` honors
`.fdignore` and omits Git metadata directories while retaining ordinary
hidden files and dependency directories.
Unrestricted local `find` follows Pi's fd-line trimming for terminal
ECMAScript whitespace, so a returned filename ending in such whitespace may
not name the original file. Newlines and carriage returns in a filename also
split it into separate output lines. Scoped `find` preserves its filename spelling.
[fd manual](https://github.com/sharkdp/fd/blob/master/doc/fd.1)

### CLI credential checks

`pi auth check` reports configured credential readiness for a provider
or model. It supports JSON output and a read-only `--no-refresh` check.
A bare model reference uses the CLI catalog resolver without using stored
credentials to break ties, as Pi does for auth checks. Native qualified uncatalogued model IDs
remain usable for checking their provider route.
`print-api-key` and `print-bearer-token` explicitly resolve their own
credential type. Model-specific endpoints are respected. Radius bearer
tokens use the normal refresh path and accept `--min-expiry`. Kimi bearer
exports follow the pinned Pi resolver: after refresh, an explicit minimum is
checked with a five-minute floor, even when a shorter minimum was requested.
The rotated credential is saved before that check. The default
check output contains only status and metadata.

Pi sets a 15-second OAuth refresh deadline after acquiring the credential
lock. Radius applies it to the provider exchange and keeps its recovery marker
when an admitted exchange has an unknown outcome. Kimi Code, Anthropic, Codex,
xAI and imported Pi ChatGPT credentials apply the deadline to the caller's
wait. Their native workers can persist a successful rotation that arrives
after the caller times out. Copilot gives its
short-lived token request 15 seconds and handles its best-effort model
discovery separately. Native ChatGPT enrollment and Meta key minting retain
their own timeouts. Fixtures cover renewal and cancellation. Live credential
renewal for this change was unverified.

As in Pi v1.6.0, a symbolic link to an auth file shares the target's lock.
Credential updates keep the link and atomically replace the target file.
pi-rs does not automatically remove stale `auth.json.lock` directories.
On macOS, Linux, and Windows filesystems that support exclusive directory
renames, pi-rs publishes the lock with a marker already inside it. Pi still
recognizes the same lock directory and heartbeat. Its delayed stale-lock
cleanup cannot remove a nonempty live pi-rs lock. On release, pi-rs takes the
directory off the shared path before removing its marker. Filesystems without
exclusive directory renames retain the previous empty-directory behavior,
where a delayed Pi reclaimer can remove a replacement lock.

The worker keeps its refresh barrier until it releases the auth lock, including
on errors. A crash or forced termination can still leave a stale lock and a
staging directory. Before removing a stale lock, stop all Pi and pi-rs
processes that can access the credential store, including processes on other
hosts sharing it. Remove the stale lock directory and its marker if present.
For an empty legacy lock, a single Pi process can also recover it. Wait for
recovery to finish before restarting other processes. The marker does not
change the OAuth exchange or its recovery rules.

Loopback checks covered expired and refreshed Radius credentials,
model-specific key selection, OpenRouter's OAuth key type, and invalid
configuration.

Native packages accept local `file:` URLs, including encoded spaces and
Unicode, and recognize HTTP, HTTPS, SSH, and Git repository transports.
Default transport ports and revision selectors are excluded from repository
identity. A local install and removal check verified that a file URL and its
equivalent path resolve to the same package. Reinstalling a configured
package, including with a different Git ref, retains the declaration's
position and resource filters. Only new sources append. For duplicate sources
in the same settings file, pi-rs intentionally keeps the first position,
takes the last matching declaration's filters, and removes the remaining
duplicates. Upstream Pi updates the first matching declaration only when the
normalized source string differs from the stored string. If the strings are
equal, it skips the settings write. It preserves later duplicates in both
cases.
[Pi package settings updates](https://github.com/earendil-works/pi/blob/496964a41c7ae7b47de8ba9a5b6333b64b538b70/packages/coding-agent/src/core/package-manager.ts#L935-L962)

### Native extension flags

Executable extensions can declare typed boolean and string flags through
`Extension::cli_flags`. Callbacks read the effective values through
`pi_rs_extensions::extension_flag`. Specify custom options before the
prompt, such as `--native-plan --native-target "東京"`. The terminal and
RPC forward the same flags to the worker. The extension's default applies
when a flag is omitted, and unknown or conflicting flags return errors.
Top-level `--help` lists flags from enabled, already-installed extensions,
including explicitly selected executables.

An independently built Rust extension verified default values, argument
validation, Unicode strings, and access from context and tool callbacks
in direct, RPC, and terminal runs.

### MCP client metadata selection

Set `mcpClientMetadataBaseUrl` in user settings to the HTTPS directory
hosting the application's Client ID Metadata Documents. pi-rs selects
`client.json` when the authorization server returns its issuer in
authorization responses. Otherwise it selects `<server-id>/client.json`
with a matching server-specific loopback callback. The ID is the first
nine SHA-256 bytes of the canonical MCP URL encoded as base64url.
Explicit client IDs and documents take precedence. Servers that lack
public metadata support use dynamic registration in auto mode.

A loopback OAuth fixture covered both document paths, dynamic registration,
and precedence. The hosted documents are supplied by the configured
application identity. Real-service sign-in, token refresh, and sign-out with a
hosted pi-rs client identity remain unverified. Acceptance requires an
authorized test account and MCP endpoint, operator-hosted HTTPS metadata
documents for the pi-rs client, an authorization server that permits that
client and loopback callback, and a flow that issues refresh tokens.
[MCP authorization specification](https://modelcontextprotocol.io/specification/2025-11-25/basic/authorization#client-id-metadata-documents)

`images.autoResize` controls CLI file attachments, clipboard image
encoding and the native `read` tool. With resizing disabled, supported
files keep their original format and bytes within the input limit, and
clipboard images keep their dimensions. The `/settings` toggle applies
to subsequent reads. CLI and PTY checks compared bytes and dimensions at
the receiving model fixture.

### Native Anthropic and Gemini offline catalog checkpoint

The Pi v1.5.0 catalog now supplies 17 Anthropic and 23 Gemini chat models
with reasoning and image capabilities and token limits.
The model picker and CLI can list them offline. Automatic environment keys
are bound to the standard service endpoints, including the port and path.

Anthropic Messages honors Pi's `supportsMidConvoSystemMessages` catalog metadata
for direct Claude, GitHub Copilot, and OpenCode Zen. Model and provider profiles
can override the capability. Native system updates are sent before the next
emitted assistant turn or at the end of the transcript, preserving tool-call
and tool-result adjacency. Other Messages models use one combined initial
system prompt. With both `supportsMidConvoSystemMessages` and
`supportsMidConvoToolChanges`, Anthropic Messages uses the initial tool list,
including Pi's deferred placeholder, and sends later additions, redefinitions
and removals as system blocks. Historical declarations retain their compatible
sampling constraints, and the active dispatch uses its prepared decisions.
The active tool list is used when the initial list is empty, history cannot
preserve required sampling, or historical names collide under OAuth. A
removal references a tool only while its declaration is active. Native
retains the required inline-tools beta alongside custom beta headers when
it sends inline changes. Loopback
fixtures cover tool-result adjacency, historical strict sampling, beta
selection and cache placement. Live requests
using these models and authenticated gateways were unverified.

### Model-specific chat API checkpoint

A native connection profile can declare the API per model. A model can
inherit the profile base URL or supply its own base URL. The CLI, terminal,
RPC model selection and Codemode catalog use the model's effective API.
A loopback session verified switching between Chat Completions and Messages,
endpoint-bound keys and headers, and route-bound signed Messages replay.

Anthropic Messages uses per-tool `eager_input_streaming` by default.
Models with `compat.supportsEagerToolInputStreaming: false` use the legacy
fine-grained streaming beta when tools are present. An explicit
`anthropic-beta` header takes precedence over automatic beta selection.
The native request fixtures and the published Pi runtime cover both forms.
Live provider acceptance was unverified.

### Fireworks and OpenRouter Messages catalogs checkpoint

The offline Fireworks catalog matches the Pi 1.6.0 release. It includes
16 Messages models and 11 Chat Completions models. DeepSeek V4.1 Flash
1017 Ultra-fast uses adaptive thinking and image input on the Messages
route. Kimi K3.1 Pro uses Chat Completions with model-specific reasoning
and image support. The OpenRouter catalog follows Pi AI v1.6.0 and includes
20 Messages models and 397 Chat Completions models. OpenRouter Chat Completions
uses the system instruction role by default. Profiles can override the role or
disable session affinity. OpenRouter Fable 5.2 uses Messages with per-reply
effort. The official Messages routes use bearer authentication. Environment
credentials, imported provider-wide keys, and OpenRouter OAuth work on those
routes.
Explicitly stored keys remain bound to their saved endpoints. Loopback tests
covered adaptive thinking, effort mapping and replay with Fireworks empty
signatures and OpenRouter signed blocks. Fireworks Kimi models retain
mid-conversation system messages. Tool additions within those messages
and additional cache warming remain open. Live Fireworks inference was
unverified.

### Terminal output padding checkpoint

The Pi `outputPad` setting controls the horizontal margin of user and
assistant messages, thinking, tool panels, and inline images. It defaults
to one cell and can switch to zero from `/settings` in either terminal
mode. Existing transcript entries, stream content and exit replay use
the same layout. PTY checks covered changing the setting in both modes
and repainting existing Kitty placements at the new column.

### Terminal cursor checkpoint

The Pi `showHardwareCursor` setting and `PI_HARDWARE_CURSOR=1` fallback
select the native cursor or a reverse-video software caret. Text input,
dialog editors, and transcript search keep the real cursor positioned
for the terminal while the software caret is active. The setting updates
from `/settings` in both modes. PTY checks covered a wide Unicode character,
configuration precedence, live toggling, and exit restoration.

### Regular terminal redraw checkpoint

The optional `terminal.clearOnShrink` setting replays the transcript and
clears stale scrollback rows when the regular screen shrinks. It defaults
to off, skips modal overlays, and can be changed from `/settings`. The
fullscreen renderer already redraws the entire alternate screen. PTY
checks compared both settings and both terminal modes, including the
committed conversation and the edited multiline draft.

### Native terminal Mermaid checkpoint

The Pi `markdown.mermaid` setting supports `streaming`, `final`, and
`off` in both terminal modes. The renderer uses native Rust from the
implementation that inspired Pi's TypeScript renderer. It applies the
active theme to borders, text, arrows, and edge labels. [Pinned renderer source](https://github.com/xai-org/grok-build/blob/2bdd1d6a6369de0e8c68132ea4539e9abd9e14a8/crates/codegen/xai-grok-markdown/src/mermaid.rs)

Flowcharts, sequence, state, class, and ER diagrams render inline. Narrow
terminals and unsupported diagrams retain the Markdown fence. Streaming
can show a readable prefix while the last diagram line is incomplete.
Completed output retains source and a warning when that last line failed.
The journal, print output, and model context retain the original Markdown.
Partially accepted flowchart statements retain the source and report the first
warning and the count of additional warnings after streaming; during streaming
the readable portion remains visible. Like Pi v1.5.0’s
`grok-mermaid` parser, a class name immediately followed by an undirected link
without whitespace can consume part of that link and render an incomplete graph.

### Responses session routing checkpoint

API-key Responses requests in the workbench send Pi's session routing
headers. The default format sends `session-id` and `x-client-request-id`;
OpenRouter sends `x-session-id`, and a model or provider can select the
OpenAI format without `session-id`. Explicit headers take precedence, and
summary requests omit automatic routing headers. The existing native
`sendSessionAffinityHeaders` override can disable them.

The standalone API-key Responses adapter also adds session routing headers
through the session-aware model interface. SDK hosts can select an OpenAI,
OpenAI without session ID, OpenRouter, or disabled format. ChatGPT sign-in
uses a separate provider path and remains outside this checkpoint.

### Model session affinity checkpoint

The model adapter receives the durable session UUID for each agent
request. OpenRouter uses `x-session-id`. Fireworks follows the pinned
Messages or Chat Completions compatibility settings. Named profiles
and models can disable automatic affinity or select another format.
Explicit request headers retain precedence. Loopback checks verified
both APIs, command-resolved credentials, journal reopening, distinct
sessions, and header overrides.

### Chat tool strict-mode capabilities

The bundled Pi v1.5.0 Chat Completions entries retain their per-model
`supportsStrictMode` flags. Models declaring support send `strict: false` on
ordinary function tools; models declaring no support omit the field. Built-in
model flags override built-in provider defaults. An explicit provider setting
overrides bundled model flags, and a model override takes precedence over both.
User-defined models use their own compatibility settings over provider settings.
Nested `chatTemplateArgs` merge by key across these layers.

### Chat catalog pricing checkpoint

The bundled chat entries retain the input, output, cache-read, and
cache-write prices from Pi v1.5.0. JSON listings, RPC, and Codemode expose
these rates. A measured response without a provider total gets an
estimate in the journal and session statistics. An explicit provider
total takes precedence. Unmeasured responses remain unpriced. Model
overrides can replace individual price fields. Loopback checks covered
Chat Completions, native Anthropic Messages, Gemini, and RPC statistics.

### OpenRouter reported usage checkpoint

Both OpenRouter chat transports use complete reported usage totals. For
bring-your-own-key requests, the total adds the gateway charge and the
upstream inference charge. Separate prompt and completion charges can
supply the upstream total. Server-tool charges already included by the
gateway are counted once. Incomplete or malformed accounting falls back
to the catalog estimate when measured usage exists.

### Tiered rates and usage detail checkpoint

JSON catalog surfaces include the pinned input-length pricing tiers.
Estimates select the highest threshold strictly below total input tokens
and apply the separate one-hour Anthropic cache-write rate. The journal
and RPC retain the component costs, the one-hour token count, and whether
the total came from the provider. Existing journal records can omit these
fields. Loopback checks covered tier boundaries, nested cache usage,
provider totals, and the detailed RPC projection.

### Durable model API and Gemini route checkpoint

Native model metadata records the API used for each completed request.
RPC history uses that API even when models share a provider or the turn
contains no signed reasoning. Older journals retain the prior inference
path. Named Gemini connections bind signed parts to their provider,
endpoint, and model. Loopback tests covered Chat Completions, Messages,
and Generate Content within one profile, resuming the original Gemini
route, and changing the endpoint without forwarding its old signature.

### Per-model-only API configuration checkpoint

Custom providers with a shared base URL can declare the API on each
model. The catalog chooses the first declared chat API for provider
discovery, while each model uses its own adapter and route. When the
provider omits the API, a chat model without its own API is rejected.

### Per-model image resize checkpoint

The 394 bundled models with resize limits retain their width, height,
base64 budget, and JPEG quality. Custom model overrides merge individual
limits. CLI attachments, clipboard paste, and `read` apply the profile
before recording new images. In-budget files keep their original bytes.
Resized transparent images retain alpha. A same-endpoint model change
updates the active reader profile. The existing `images.autoResize`
setting governs model-specific resizing. Raw RPC images and pending
drafts use the active profile before submission, including queued
steering and follow-up inputs.

### Queued image preparation checkpoint

New RPC and TUI prompt images are prepared before the worker accepts
them, using the active model. At queue delivery the worker checks those
attachments against the delivery model's limits again, including Pi's
default size limits when there is no per-model resize configuration. Input
hooks can attach images after admission, and a model switch can tighten
the limits. In-budget bytes and previously delivered messages stay
unchanged. A more permissive model cannot recover pixels removed at
admission. Disabling `images.autoResize` also disables the delivery check.
The worker uses one applied profile throughout a delivery batch even if
another model is selected while a message hook runs. A terminal run that
starts with queued images reports the delivery model in `agent_start.model`
and keeps it through any compaction required before the first turn request.
A retry after a preparation or provider failure can adopt a newer selection,
as can subsequent turns. Tests compare the provider request and journal
after a live switch and cover images queued by RPC and terminal input hooks.
[Pi's queued input handling](https://github.com/earendil-works/pi/blob/1c88a8545beda4954377402c36668d3ecfdd6ef9/packages/coding-agent/src/core/agent-session.ts#L1245-L1262)

Loopback checks covered a raw RPC prompt,
a follow-up queued during streaming, the journaled resized bytes, and
rejection of invalid image data before any model request.

A checkpointable tool can commit fitted image input and a new child in the
same task step by awaiting `submit_fitted_user_blocks` before `start_child`.
Staging a new child first yields `ReadAfterWrite` before image processing. If
the tool propagates the error, the step discards the staged child. A tool can
reattach to an existing keyed child after waking from a park, read its result,
and then stage fitted input. The child's read checks still apply at commit.
This ordering follows [Pi's admission-before-table-write rule](https://github.com/earendil-works/pi/blob/569f35024161e31e59ad2f7d716e66a6187b6d90/packages/durable/src/harness/submissions.ts#L76-L87).

### Chat Completions prompt cache keys

Chat Completions models honor `promptCacheKeyMode`: `enabled` uses the
session key, `disabled` omits the automatic key, and `auto` uses it for
OpenAI endpoints or supported long retention. Supported long retention also
sends the 24-hour retention request. Provider and model overrides merge, and
summary requests omit automatic keys and retention. Explicit sampling fields
retain precedence. Native Ollama keeps long retention disabled by default as a
pi-rs extension; its explicit compatibility setting can enable it.

### Reported reasoning tokens

OpenAI Responses and Chat Completions, Anthropic Messages, Gemini and Pi
Messages retain provider-reported reasoning token counts. Pi JSON, RPC and
session imports preserve the `usage.reasoning` field when available. Reasoning
is part of total output and is counted once for budgets and cost estimates.

### Responses instruction role

Responses requests use `developer` for models marked as reasoning-capable
unless `supportsDeveloperRole` is false. Other models use `system`. Provider
and model overrides merge for that compatibility setting. When capabilities
are unavailable, the standalone adapter defaults to `system`; SDK hosts can
explicitly select the developer role. This is also the fallback for unknown
workbench models, whose upstream capabilities cannot be inferred.

Responses and Codex honor Pi's `supportsMidConvoSystemMessages` catalog
setting and resolve overrides for the final request model. Compatible models
keep later system instructions in place. Other models send one combined initial instruction.
As in Pi v1.6.0, Codex sends the initial instruction in the input transcript,
using the same selected role as later instructions. This keeps the initial
instruction at the start of the prompt for cache reuse. Token estimates use
the outgoing instruction text. Request fixtures covered
both projections and the Codex wire payload. Live authenticated requests
with later system instructions were unverified.

### Responses effort history

The OpenAI API-key and Codex models marked `supportsMidConvoEffort` in
Pi v1.6.0 keep their top-level reasoning effort at `medium` while sending
the selected effort in configuration updates. A configuration update applies
the stored effort before each recorded reply and the current effort at the
end of the request, including after a tool result. Compatible Codex models
that map off to `none` also use an update for that setting. API-key requests
with thinking off and the pi-rs ChatGPT plan adapter keep their usual
reasoning options. Pi session imports retain the recorded effort and replay
portable assistant history. Compatible custom profiles retain their own
effort mappings. RPC exposes the recorded level. With API-key Responses,
`off` uses top-level reasoning and leaves no configuration update to replay
when thinking resumes, as in Pi 1.5.0 and 1.6.0. For example, switching from
`low` through `off` to `high` sends only `low` and `high` configuration updates
on the final request. Local request fixtures covered the payload and replay.
Live authenticated configuration updates were unverified.

### Responses prompt cache key configuration

Responses model compatibility accepts `promptCacheKeyMode` as `auto`,
`enabled`, or `disabled`, with model settings overriding provider settings.
`auto` and `enabled` use the session-derived cache key when caching is active;
`disabled` omits the automatic key. An explicit sampling field can still
supply a key, matching the upstream request merge order. The setting does not
disable session routing headers or prompt caching itself.

### Responses service tier and cache usage

Responses and Codex SSE keep the cached-read and cache-write counts reported
by the service. Estimated costs use the service tier returned by Responses, or
the configured `samplingParams.service_tier` when the response omits it. Like
Pi 1.6, Codex uses a requested `flex` or `priority` tier when the service echoes
`default`. The multiplier applies to input, output, cache reads and cache
writes. Loopback SSE fixtures cover both APIs. Live pricing and
account acceptance were unverified.

### Responses cache retention checkpoint

For API-key Responses models, `PI_CACHE_RETENTION=long` requests Pi's
24-hour retention, or the 30-minute explicit cache option when the model
supports `supportsExplicitPromptCacheMode`. Provider and model compatibility
overrides can disable long retention. Summary requests remove configured cache
fields and, for explicit-mode models, request explicit caching with no
breakpoints. ChatGPT plan requests omit these API-specific options. Responses requests use the active session ID as their prompt cache key,
clamped to 64 Unicode characters, and omit it for summary requests. Responses
session-routing headers follow the provider or model's session-affinity format
and are omitted for summary requests.

### Native Messages cache control checkpoint

The workbench marks the system prompt, last supported conversation block,
and last tool definition with an ephemeral cache breakpoint.
`PI_CACHE_RETENTION=long` requests a one-hour breakpoint when supported.
Fireworks model compatibility controls retention and tool markers.
Compaction and branch summaries use the uncached model path. Loopback
checks covered ordinary Messages requests, Fireworks, and model-generated
compaction. Prompt warming remains.

### Compatible chat cache control checkpoint

OpenRouter Anthropic-compatible chat models and profiles declaring
`cacheControlFormat: "anthropic"` mark the instruction text, last
applicable conversation text, and last tool. Short and one-hour retention
respect the model and provider compatibility settings. Other chat models
keep their standard request shape. Compaction omits automatic cache
markers and session-affinity headers. Loopback checks covered default
OpenRouter routing, configured short retention, and compacted history.

A configured Anthropic `reasoning: true` declaration supplies fallback thinking
levels when model discovery is unavailable or omits thinking capability. When the Models API returns a
capability, its supported modes and levels drive both selection and requests;
explicit adaptive or thinking-level-map overrides remain authoritative. Other
discovered model metadata, including output limits, is retained with overrides.
Automatic thinking discovery for configured Anthropic Messages-compatible models
is restricted to the Anthropic provider; other gateways retain their declared
capabilities without an additional Models API probe.

### Native Anthropic authorization header checkpoint

Pi-compatible Anthropic subscription credentials already present in
`auth.json` are bound to the official Messages endpoint and refreshed under
the auth lock. OAuth requests use Pi's subscription headers, identity and
tool-name mapping. To avoid ambiguous dispatch, native rejects tool names
that differ only in case. `/login anthropic` supports browser and copy-code
authorization; `pi login anthropic --copy-code` enables the headless flow.
The browser callback binds and advertises IPv4 loopback and uses a state
independent of the PKCE verifier, unlike upstream's `localhost` callback and
shared state/verifier. Live subscription login and acceptance remain open.
Native token exchanges have a 30-second HTTP timeout; upstream bounds stored
OAuth refresh to 15 seconds.
Opaque Anthropic replay is shared between API-key and OAuth authentication
at the official endpoint, while custom endpoints use separate replay scopes;
legacy custom-endpoint replay without a matching scope falls back to the
ordinary message and tool-call representation.

The standard Anthropic Messages endpoint accepts an explicitly supplied
`ANTHROPIC_AUTH_TOKEN` as an Authorization bearer credential. Stored and
configured keys retain precedence. The header token takes priority over
`ANTHROPIC_OAUTH_TOKEN`, which takes priority over `ANTHROPIC_API_KEY`.
The explicit header token keeps ordinary bearer authentication even when
its value has the subscription token format.
The OAuth variable uses the existing subscription request path for
`sk-ant-oat` tokens. Custom URLs and ports inherit none of these
environment credentials. Auth status remains masked and uses Pi's API
credential classification. Offline and loopback checks covered priority,
endpoint isolation, and explicit proxy keys. A live request with an OAuth
environment token remains unverified.

When the official Anthropic Messages route has no other credential,
native supports workload identity federation with
`ANTHROPIC_FEDERATION_RULE_ID`, `ANTHROPIC_ORGANIZATION_ID`, and
`ANTHROPIC_IDENTITY_TOKEN_FILE`. Optional `ANTHROPIC_SERVICE_ACCOUNT_ID`
and `ANTHROPIC_WORKSPACE_ID` scope the exchange. Explicit authentication
headers take precedence in Messages requests and credential checks. Credential
exports use the selected API key or Bearer authorization header when present.
Native exchanges at the official Anthropic endpoint
and shares the access token in memory. It rereads the identity file on
exchange, starts a background exchange within 120 seconds of expiry,
waits for a fresh token within 30 seconds, and invalidates a token rejected
with HTTP 401 by Messages, live catalog discovery, or model lookup for the
next request.
`pi auth check --no-refresh` checks the identity
file locally or reports a configured authentication header without running
its command. A regular check exchanges the assertion when needed, and
`print-bearer-token` can export the access token with a requested minimum
lifetime. The identity assertion is never returned by the auth commands.
Loopback tests cover the exchange, concurrent access, and file rotation.
A live federation
exchange and Messages request remain unverified.

### Published input limits and cache lifetimes checkpoint

The bundled Anthropic and Gemini catalogs retain Pi's declared request
byte and image count limits. Anthropic also exposes the short and long
prompt cache lifetimes. JSON model listings, RPC, and Codemode include
the metadata. Custom declarations merge individual limit, resize, and
lifetime fields. Release checks covered the offline catalogs, nested
overrides, invalid values, and the existing image resize and cost paths.

### Transcript notices checkpoint

The `/settings` Notices submenu controls `notices.cacheMisses`,
`notices.cacheWarming`, `notices.compactionCosts`, and
`notices.reasoningDrops` independently. All four default off, matching
upstream. Each settings layer migrates a legacy `showCacheMissNotices`
boolean into any missing notice fields before user and trusted-project
settings are merged. An explicit field wins within its layer. Loading
leaves the files untouched. A user settings edit saves any migrated user
fields and the edited value, without copying project values or defaults.
Malformed settings retain the usual native validation diagnostics.
[Pinned settings schema](https://github.com/earendil-works/pi/blob/b882d08f34f8/packages/coding-agent/src/core/settings-schema.ts)
[Pinned settings manager](https://github.com/earendil-works/pi/blob/b882d08f34f8/packages/coding-agent/src/core/settings-manager.ts)

Both terminal modes update retained cache miss, cache warming and summary
cost notices when the corresponding setting changes. Cache misses are
derived from measured, completed chat turns during a run and when
reopening a session. Model switches and recorded idle gaps appear in the
notice. `/session` totals re-billed tokens and estimated cost even when
notices are disabled. Compaction and branch summaries reset the
comparison baseline. Failed requests and summary usage stay out of the
conversation cache comparison.

### Imported cache refresh checkpoint

Imported Pi session entries with `kind: "cache_warm"` preserve their
cache refresh notice, optional note, and billed cost. They also reset
the cache comparison baseline to the measured prompt at the refresh
timestamp. `notices.cacheWarming` controls display for both imported and
native cache refreshes. The separate user setting `cacheWarming` controls
whether warm-up requests run. The original usage remains part of session billing. An
offline session import verified display and totals without duplicate
billing or an additional conversation message.

### Idle prompt cache refresh checkpoint

With the user setting `cacheWarming: "idle"`, a persistent terminal or
RPC worker can refresh an eligible Anthropic Messages prompt after the
run settles. The last confirmed request is replayed with a one-token
output cap when its published TTL and rates indicate at least $0.05 in
expected savings. The worker checks the same session head and setting
before dispatch, uses the original affinity and tool definitions, and
stops on a changed context or the 30-minute limit. A completed cache miss
retains its billed usage and schedules another decision on the normal cadence,
measured from the refresh request's start to protect the cache lifetime.
Like Pi, each cache refresh disables provider HTTP retries while preserving
the configured HTTP attempt timeout. Failed refreshes and local model timeouts
stop native warming without recording usage because the provider may still be
processing the request. Pi can schedule another refresh after the first settles.
Refresh usage is journaled and projected as a Pi usage entry. Response
content stays out of the conversation. This checkpoint covers idle
requests with thinking off. Streaming warming and extension decisions
remain.

### Streaming prompt cache refresh checkpoint

Persistent terminal and RPC workers default to Pi 1.6's `idle` mode.
This warms eligible caches while the agent is waiting for the model or
running tools and can continue after the run settles. The worker
records measured refresh usage against the current model request through
the agent's journal writer. It cancels stale refreshes when context or
the request changes. An explicit `streaming` setting stops warming after
the run settles. The terminal settings picker cycles through streaming,
idle, and off. The worker, settings picker and session status all use
the idle default when the user setting is absent. The native settings
loader still reports an invalid mode as a configuration error.

Anthropic models with published adaptive thinking can reuse their exact
thinking options. Budgeted thinking is skipped because the one-token
refresh cap would change its request. Loopback checks cover streaming,
tool execution, adaptive thinking, and the transition to idle. Extension
decisions and detailed warming status remain.

### Cache warming extension decision checkpoint

Native Rust extensions can opt into `cache_warming_decision` through the
embedded trait or executable extension protocol. Each handler receives
the original action, phase, model, measured prompt size, and estimated
economics with its own extension state. The last override takes effect.
A failed handler leaves the current decision in place. Successful forced
refreshes retain the override note in the journal, terminal, and RPC.
Legacy executable descriptions opt out by default.

### Cache warming status checkpoint

The terminal `/session` command reports the selected warming mode,
time until the next decision, an in-flight refresh, and the reason a
refresh stopped. When pricing is available it shows the expected savings,
refresh cost, cache miss penalty, and any extension override. The command
can read the journal during model and tool execution and does not become
a queued prompt. Appending extension usage to the same branch preserves an
idle refresh and its displayed status. Other changes at the active journal
head invalidate the previous idle refresh.

### Compaction and branch summary billing checkpoint

Measured summary usage and cost stay attached to compaction and branch
summary entries, including when a fork omits the original model request.
The terminal shows the billed tokens and cost when
`notices.compactionCosts` is enabled. RPC session entries expose the cache breakdown and provider
total. Older native journals recover usage details from the adjacent
model completion when available. Imported Pi usage remains intact and
session statistics count each completed summary once.

### Foldable compaction and branch summaries checkpoint

Both terminal modes render compaction and branch summaries as themed,
foldable Markdown cards. The configured tool-expansion key opens or
closes all cards. Fullscreen clicks toggle one card and drags retain
text selection. Generated summary deltas stay out of the normal
assistant transcript. New compactions record their pre-compaction
context size, and imported sessions retain Pi's `tokensBefore`.
Loopback and PTY checks covered live compaction and branch summaries,
imported journals, custom bindings, individual clicks, and billing.

### Reasoning-drop diagnostics and notices

Anthropic Messages responses retain bounded input transformation diagnostics
in the assistant's journal metadata and RPC message. A final SSE array
supersedes the initial array, including when it is empty. Pi JSONL imports
retain the diagnostic timestamp and transformation type, path, and reason.

OpenAI Responses, Azure OpenAI Responses, and OpenAI Codex over SSE or
WebSocket read `response.input_transformations` on successful terminal
events, matching the [pinned Pi Responses parser](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/ai/src/api/openai-responses-shared.ts).
The journal and RPC messages retain up to 256 removed reasoning items per
diagnostic. Routine `turn_boundary` removals are ignored. Each entry can
retain a bounded reasoning item ID and a reason from Pi's pinned OpenAI SDK
(7.59.0). An unrecognized reason still counts toward the notice.
Pi JSONL import and share support the diagnostic. Earlier native imports
remain readable, and reimporting the original Pi transcript populates the
typed OpenAI metadata.

With `notices.reasoningDrops` enabled, both terminal modes show live notices
with the provider, count, and distinct approved reason labels. A notice is
suppressed when the preceding assistant response on the active branch had
the same diagnostic type and at least as many drops. A different type or a
response without drops starts a new comparison. Reopening or changing
branches restores the baseline from history.

### Tool-result extension hooks

Native in-process and executable extensions can opt in to a `tool_result`
hook. After a tool returns a final result, hooks run in extension order and
can replace the outcome before it is committed and included in model context.
Later hooks see the preceding replacement. Unexecuted, unresolved, and pending
operations are never transformed, preserving recovery and reconciliation.
Hook failures are reported and leave the latest known outcome intact. Esc and
the tool timeout bound hook execution. Output limits still apply to replacements.

### Session tree extension checkpoint

Embedded and executable Rust extensions can opt into tree navigation.
The pre-navigation hook receives the selected entry, the current leaf,
their common ancestor, the abandoned entries, and the requested summary
options. A veto keeps the branch unchanged. The last returned decision
can supply a summary with details and usage, override the model summary
instructions, or label the selected entry or new summary.

The terminal runs the hooks for both summarized and unsummarized
navigation, including when the confirmation prompt is disabled. The
post-navigation lifecycle event reports the committed leaf and summary
origin. Extension-supplied details and origin survive journal reload,
fork, and RPC session projection.

### Owned SDK tree navigation checkpoint

`AgentSession::navigate_tree` runs the native tree extension hooks and
returns the selected user's editor text and any committed summary entry.
Callers can request a summary, replace its instructions, and attach a
label through `TreeNavigationOptions`. The same options reach the
pre-navigation extension hook. Branch-local input extension state and
model selection are restored after navigation. Subscribers receive the
committed records, and `SessionControl::abort` cancels a pending summary.

`AgentSession::subscribe_branch_summary_retry` exposes the branch-summary
retry phases on a bounded SDK stream. A scheduled retry emits `Scheduled`
with the attempt, maximum attempts, delay and error. `AttemptStarted` marks
the end of backoff and the start of retry preparation. Every sequence ends
with one `Finished`, including preparation errors, cancellation and dropped
navigation futures. Branch summaries that schedule no retry publish no phases.
The generic retry notifications and the compaction stream keep their
existing scope. `abort_branch_summary()` or `abort_retry()` during backoff
ends the sequence before another request or branch transition.
Serialized events match Pi's three `summarization_retry_*` payloads,
including `source: "branchSummary"` only when a retry attempt starts.
[Pi retry callbacks](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L3966-L3994) ·
[Pi branch-summary wiring](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L4311-L4323)

### Session lifecycle extension checkpoint

Native extensions that opt into session lifecycle events receive
`session_start` after runtime configuration and `session_shutdown` before
cleanup. This covers single-command model runs, including errors, and
persistent workers. When a worker attaches to another journal, it
delivers shutdown to the previous journal's extension state and start
to the destination's state, with both journal paths available across
the two events. A loaded terminal runtime restarts for new sessions,
forks, resumes, and reloads, and RPC session switches use the same
transition path. Both runtimes receive the corresponding reason.
Previously built extensions receive the reasons their descriptors support.

Renaming the active session in the terminal or RPC emits
`session_info_changed` to the loaded extension runtime with the
normalized name. The terminal resume selector uses the same notification
when it renames the active session. Pending name notifications are
delivered before an orderly worker shutdown. Executables built before
this event continue to receive their supported session events.

SDK subscribers receive `SessionEvent::SessionInfoChanged` after the
journal record. Embedders can use `AgentSession::set_name_with_hooks`
to also await the native extension notification. Both forms report the
normalized name, including a cleared name.
The first model operation, tree navigation, or hook-aware rename
delivers the start hook. An embedder can call `AgentSession::start`
explicitly. An owned fork reports the fork reason and the source path
when the SDK opened the source file. Awaiting `AgentSession::close` delivers
Quit to extensions whose startup hooks completed, including the completed
prefix after interrupted startup. Each fork receives its own Quit for that
prefix. The last session sharing the registry connections owns their cleanup.

### Owned SDK extension reload

An owned Rust `AgentSession::reload(&RegistryUpdate)` installs a host-prepared
extension registry and optional base prompt together. A native host can load
its candidates with `NativeExtensionLoader` and `ResourceFactory`, then
compose the prompt with `ResourceSnapshot::system_prompt` before calling reload.
The host keeps the rest of the resource snapshot for its own presentation.
Core uses the supplied snapshot and performs no settings, package, filesystem,
or provider discovery.

Reload preserves the journal, branch, controls, limits, UI, and existing
MCP-disable policy. Named model bindings and the exact clients selected by
model cycling remain available. The SDK can still read the last assistant
reply from the active branch. The candidate supplies the extension declarations
and any request-time registry refresher under its current grants. An explicit candidate tool selection takes precedence.
Otherwise an existing explicit selection carries forward for names still
registered. Branch checkpoints still constrain the effective request.

Reload rejects active operations, unfinished journal work, and live forks
that share the current extension connections. Hosts can retry the same
candidate after the session is idle, recovery finishes, or the forks close.
Forks created after reload inherit the installed registry and prompt. Ordinary
SDK builders and registration still support shared extension instances.
Each session still receives its own Quit hooks. Connection shutdown waits
for the last live SDK installation, including forks, and for in-flight
registrations to settle within the configured tool timeout. An installation
that races a claimed connection shutdown can retry after close finishes.
Reload requires both registries to use instances that have never been installed
in another SDK session, even if that session has closed. The first accepted
reload claims those instances for the installing session and its forks. The host
can retain a prepared snapshot for inspection.

For a started session, the old registry finishes shutdown with the reload
reason before the new registry receives startup. Aborting an accepted reload
or dropping its future leaves the replacement installed and lets old shutdown
finish under the lifecycle timeout. Abort remains active while the reload
waits to reacquire admission for replacement startup. New input waits for
old shutdown. An instance reused by the same session receives both lifecycle
notifications and keeps its connection. Existing regular event and tool
progress subscriptions continue across reload.

Reload and close shut down SDK-owned retired connections in reverse
registration order on each pass. Renderer snapshots and prepared registry
copies can keep individual connections alive. Release them before close to
let the SDK shut down those connections. After an interrupted startup, the
next owned start or eligible cloned-control input retries the unfinished hook
and continues with the remaining hooks. Hooks that completed before
cancellation run once.

Await `close()` to wait for accepted reload shutdown, drain in-flight
session-name callbacks, and deliver Quit. Close releases the journal writer
after Quit and bounds each active connection shutdown by the configured tool
timeout. Tool progress subscriptions close when teardown begins, with buffered
updates still available to drain. The regular `Closed` event follows connection
cleanup, including when a connection times out. Once close begins teardown,
dropping its waiter leaves that work running. A later call joins the outstanding
teardown and receives its result. Dropping `AgentSession` also lets accepted
cleanup finish while its executor is running.
Startup hook errors are published as each hook finishes, so cancellation
during a later hook preserves earlier diagnostics.

Pi also reloads settings, resets API providers, and discovers resources
automatically. [Pinned Pi session reload](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/core/agent-session.ts#L3831).

### Session transition extension hooks

Native extensions can cancel new sessions, resumes, and forks through
`session_before_switch` and `session_before_fork`. When native extensions
are configured, the terminal and RPC start a worker for the first
transition even before a model request. A veto keeps the active journal and
skips creating the destination. RPC reports the veto as a successful response
with `cancelled: true`. Executable switch hooks receive `targetSessionFile`
in the v2 duplex request. The v1 request uses `target_session_file` unless
the extension advertises `pi_lifecycle_fields`. Fork hooks distinguish the
selected entry from the position immediately before it. The owned SDK exposes
the fork hook through `AgentSession::fork_with_hooks` and checks
`session_before_switch` through
`new_session_with_hooks` and `switch_session_with_hooks`. A veto returns
`Error::Cancelled` before destination journal I/O. After an accepted switch,
`session_shutdown` on the source precedes `session_start` on the destination.
SDK hosts supply the destination builder, including the model and extensions,
and select the native journal path or in-memory storage for a new session.
They rebind controls and subscriptions to the new session. The browser
JavaScript API retains its separate, host-managed storage and session handles.

### Tool-call argument mutation checkpoint

Native extensions can modify validated tool arguments in load order before
execution; subsequent hooks and the tool receive the changed value. The
executable extension protocol advertises this capability and falls back to
the existing policy hook for older executables. As in Pi, mutations are not
revalidated against the tool schema. Argument size limits still apply.

### Full-system context diagnostics checkpoint

When a `context_with_system` handler removes the leading system message, the
host reports a non-fatal extension error for that handler. Later handlers and
the provider still receive its transformed context, matching Pi v1.5.0. A
handler that restores and then removes the leading system message is reported
again.

RPC and JSON modes forward transient `tool_execution_update` events, including
the tool arguments, partial result, and parent call ID when present. Updates
are delivered during execution even when no extension subscribes to progress.

### Legacy session compaction import

Pi v1 session imports translate `firstKeptEntryIndex` compaction boundaries
using the original JSONL entry order, including the header. The original entry
is retained for inspection, while the imported context and forks retain the
correct post-compaction messages. A boundary at the compaction itself, or at a
later unassigned v1 entry, retains no earlier messages. Other legacy session variants remain subject
to the session import limitations above.

### Amazon Bedrock ConverseStream

The `amazon-bedrock` provider uses the AWS SDK's standard region and credential
chain, including `AWS_PROFILE`, shared AWS configuration, temporary role
credentials, and credential refresh. It also accepts `AWS_BEARER_TOKEN_BEDROCK`
or a configured API key as a Bedrock bearer token. The optional library feature
is `bedrock`.

The bundled catalog provides offline selection and metadata for 210
chat models, including long-context pricing tiers where published. The runtime
uses the configured AWS region, and the account determines which models can be
invoked. Live access to the newly listed models was unverified.

The native estimator retains its existing input-rate charge for Nova cache
writes. Cache tokens reported by Converse are counted separately from fresh
input tokens, and AWS describes Nova cache writes as having no price premium.
[Amazon Bedrock prompt caching](https://docs.aws.amazon.com/bedrock/latest/userguide/prompt-caching.html)
[AWS Nova prompt caching announcement](https://aws.amazon.com/blogs/aws/reduce-costs-and-latency-with-amazon-bedrock-intelligent-prompt-routing-and-prompt-caching-preview/)

Text, user images, structured tool-result images, tool calls and results,
streamed reasoning, stop reasons, and input/output/cache usage are supported.
Redacted Bedrock reasoning emits Pi's fixed placeholder once per block while
retaining the opaque payload for replay.
Signed and redacted reasoning is replayed in its original order only when the
provider, model, text and tool calls still match, including the journal's
normalization of malformed arguments. For application inference profile ARNs
without a model family in the ID, set the model `name` in `models.json` (for
example, `Claude Sonnet`) to enable Claude-specific signature and error-image
handling. Images from Claude error results follow the grouped tool results.
Tool-free summary requests retain tool history as text and pass structured
images as image blocks. The SDK chooses the endpoint and signs requests or uses the
bearer token. No AWS resources are created.

Converse sends the catalog-mapped `reasoning_effort` for Kimi K3, Kimi K3.1
and GLM 5.3. Kimi's disabled level sends `none`. GLM's catalog omits disabled
and minimal effort, allowing the service's default when no effort is selected.
The Kimi K3 family skips earlier reasoning blocks on the wire while retaining
the visible conversation and tool history. A host can override replay support
with the Bedrock client builder or `compat.supportsReasoningReplay` in
`models.json`. The workbench resolves effort and replay against the final
request model, including after a same-route model rewrite. Kimi summaries
use the catalog's mapped off effort. When replay is disabled, request
budgeting estimates the serialized history because measured output usage
can include omitted reasoning.
[AWS Kimi K3 model card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-moonshot-ai-kimi-k3.html)
[AWS GLM 5.3 model card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-zai-glm-5-3.html)

Claude and GPT-family models support the Pi reasoning levels and configured
thinking-level mappings. Claude uses adaptive thinking on the supported newer
families and budgeted thinking on earlier models; GPT and GPT-OSS use their
respective effort fields, including explicit mappings such as GPT `off` to
`none`. The output limit supplied by the host remains a hard
ceiling. Budgeted Claude thinking reserves at least 1,024 tokens for the answer
and requires an output limit of at least 2,048; unlike Pi's simple API, this
adapter does not increase the host's output budget automatically. Reasoning
options for other model families are not sent, matching Pi's Bedrock adapter.
For budgeted Claude models, Pi's `thinkingBudgets` settings override the
minimal/low/medium/high defaults; xhigh and max use the high budget. Bedrock
requires integer budgets of at least 1,024; only the selected budget is
validated. The adapter clamps it to
leave 1,024 tokens for the answer within the host's output limit. Adaptive
models use effort instead and ignore token budgets. Embedders can also choose
summarized or omitted thinking display and disable interleaved thinking for
budgeted Claude through the Bedrock builder. GovCloud omits display; adaptive
thinking does not use the interleaved beta toggle.
Claude 5 models that default to adaptive thinking receive an explicit disabled
setting when thinking is off, where supported. Fable 5, Mythos 5 and Opus 5.5
cannot disable thinking; unset uses adaptive thinking with the model's default effort, explicit off
returns a configuration error, and summaries use adaptive thinking at low
effort. The output limit applies to thinking and answer combined, so thinking
can reduce the space available for a summary. Sonnet 5.5 uses `between_tools`
for tool-free summaries; with tools, explicit off fails and summaries use low
adaptive effort because thinking can still occur between tool calls.

For supported Claude models, the provider adds default five-minute cache
checkpoints after the system content and at the end of the final user message.
Set `PI_CACHE_RETENTION=long` to request one-hour checkpoints on models that
support that TTL; otherwise the provider uses five-minute checkpoints.
Workbench model and provider compatibility can explicitly override one-hour
support, and library callers can use `with_cache_retention` and
`with_long_cache_support`. Set
`AWS_BEDROCK_FORCE_CACHE=1` when the model ID and configured name cannot identify
a supported model; forcing checkpoints alone does not enable one-hour TTL.
Tool-free summaries disable checkpoints and optional reasoning so
that their smaller output limit remains usable. Cache usage includes
one-hour write details when Bedrock reports them. Model support and minimum
cacheable lengths are determined by Bedrock.

Configured provider and model request headers are applied before SigV4 signing;
`authorization`, `host`, and `x-amz-*` cannot override SDK authentication or
routing. Library callers can set custom headers on `Bedrock`. Effective custom
headers are included in the protected prepared-request identity. Custom values
are marked sensitive in SDK traces and redacted from service diagnostics.
During requests and stream reads with custom values, SDK and HTTP transport
events are suppressed because signing and error traces can contain unredacted
headers or echoed response frames; application tracing remains enabled.

The Rust adapter exposes Pi's optional ConverseStream tool choice through
`Bedrock::with_tool_choice`. It supports automatic, required and named tool
selection on compatible models. Disabling tools omits tool configuration and
keeps historical calls and results as text, using the existing tool-free
request behavior. Budget-based Claude extended thinking rejects required and
named tool choices locally. The option is covered by signed loopback requests
and a comparison with published Pi payloads. Live Bedrock tool selection with
account credentials was unverified.

Prepared ConverseStream dispatch supports Pi's strict JSON Schema tool
sampling. Workbench resolves `compat.supportsStrictMode` against the final
Bedrock model and its overrides. Supported constraints send `strict: true`
with the normalized schema. Unsupported required constraints fail before
dispatch and preferred constraints fall back to the original schema. The
adapter retains the prepared decision if AWS rejects a request. Pi can retry
some preferred constraints without strict mode after a service rejection.
Signed loopback requests verified the wire and reservation schemas. Live
strict tool sampling with an authenticated AWS account was unverified.

Library callers can set ConverseStream temperature and invocation-log labels
through `Bedrock::with_temperature` and `Bedrock::with_request_metadata`.
Temperature is optional and accepts values from zero through one. Request
metadata is forwarded to AWS for service-side validation. The effective options
are part of the protected prepared-request identity. Published Pi and signed
loopback requests verified the payload; live AWS verification was unavailable.

The workbench applies `httpProxy`, proxy environment variables, and
`NO_PROXY` exclusions to Bedrock Runtime and supported AWS credential
requests. Instance and container metadata endpoints use direct connections.
Loopback CLI tests cover proxy selection, role assumption, metadata bypass,
and CONNECT authentication. As in Pi after upstream #12365, the SSO portal
and SSO OIDC token refresh use the configured HTTPS proxy. Loopback tests
observe CONNECT requests for role credentials from both environment and
Workbench-selected profiles, and for refresh with an expired cached SSO
token. A live SSO sign-in and successful refresh against AWS were not
verified. The AWS SDK retains its own HTTP timeouts.

Additional Bedrock features remain outside this workbench integration,
including non-image inputs, workbench-specific thinking display controls,
guardrails, prompt management ARNs, and live account-specific model discovery.
Workbench model profiles reject custom Bedrock endpoints. Embedders can
provide a configured AWS SDK client through `Bedrock::new`.

### External editor result

The external-editor command follows Pi's configured, `VISUAL`, `EDITOR`, then
platform-default precedence, ignoring blank configured values and empty
environment values. The settings schema checks that `externalEditor` is a
string. The native `/settings` editor edits the user value and identifies an
active project override. An empty effective value uses the environment and
platform defaults. On successful return it decodes UTF-8 with replacement,
strips one leading BOM and removes exactly one final LF. Failed editors leave
the draft unchanged. As in Pi, the temporary draft is closed before the editor
launches, allowing editors that require exclusive file access. Native shell-style
command splitting remains supported. In fullscreen, opening an external editor
replaces the main terminal screen and scrollback with the themed conversation
before launching the editor, using all history retained by the TUI. Each launch
replaces the previous copy. Drafts, dialog fields, and widgets stay out of
scrollback. The terminal keeps input echo disabled during replay. The handoff
discards input buffered by Pi's terminal decoder or deferred by autocomplete
and flushes the terminal input queue at the end of replay. Pi restores the prior
terminal settings before launching the editor. Input after that handoff follows
the normal editor and TUI paths. Returning to Pi restores fullscreen, including
after cancellation or a launch failure. On Windows, Pi restores the console
input mode saved before launching the editor when the editor exits, including
after an unsuccessful exit.
Multiline extension editor dialogs and local multiline editors use the same
external-editor action and configured keybinding. Editor failures remain
visible in the dialog without submitting or losing its draft. Escape cancels
the dialog, and extension cancellation still removes the correlated request.
On Unix, prompt and local editors inherit Pi's foreground process group and
terminal, matching upstream shell job control, including orphan-group signal
behavior. Extension editors on Linux and macOS run in a separate session with
a private pseudoterminal. Pi relays input, output and window size while
foregrounded. Cancellation or worker loss disconnects that terminal before
Pi resumes drawing and reaps the direct editor. A wrapper descendant may
survive, including one that has started a new session, but its inherited
editor terminal can no longer receive input from Pi's terminal. The editor
still runs with the user's permissions. The extension editor's Ctrl+Z does
not suspend Pi's job in the invoking shell. If the direct extension editor
stops, Pi closes it and returns to the dialog with its draft intact. If
Pi's job is backgrounded by the shell, restoration and redraw wait until
the job is foregrounded. On Windows the job object also terminates wrapper
descendants. Terminal-owned workers leave terminal SIGINT handling to the
frontend, which sends explicit cancel or shutdown controls. The frontend
samples editor activity at signal delivery so an editor interrupt does not
stop an active backend or cancel the session after the editor closes.
The native 1 MiB extension response limit also applies to externally edited text.

### Editor kill ring checkpoint

Typing now follows Pi's undo grouping: consecutive non-whitespace characters
form one undo unit, and each typed whitespace starts a new unit with the word
that follows it. Cursor movement, edits, newlines and undo break the typing
group; paste and programmatic insertion remain atomic. This applies to the
main editor, extension dialogs and transcript search. Focused tests cover
Unicode, repeated spaces, navigation, multiline input and paste boundaries.

Consecutive editor kill commands now combine their removed text in deletion
order, including newline joins. Cursor movement or another editing action
starts a separate kill. Yank-pop rotates the ring and is undoable, matching
Pi's editor behavior. Focused editor tests cover both directions, multiline
text, interrupted kills and yank cycling; other editor parity gaps remain open. Word navigation and word deletion use ICU word
boundaries and Pi’s ASCII punctuation rules, and move across a newline one
line at a time. As intentional fixes to pinned Pi, backward word operations
advance past a trailing Hebrew apostrophe and preserve combining marks on
punctuation graphemes. Native editing retains literal pasted text rather than Pi’s
atomic paste markers.

### Session tree branch navigation checkpoint

Session tree search matches the full shell command, branch summary, and
plain-string custom message content, even beyond the row preview. Text
blocks in custom messages retain Pi's 200 UTF-16 unit search limit.

Tree fold and jump keys now follow visible branch segments rather than folding
or stepping through every record. Filtered-out intermediate records attach to
nearest visible ancestors for navigation. Search matches every whitespace-separated
term regardless of order or case. Editing or clearing the search unfolds branches
and retains the selected entry or its nearest visible ancestor, including when
the search temporarily finds no entries.
Tree search also matches the first 200 UTF-16 units of tool-result text.
Focused selector tests cover linear chains, branches, hidden records, search,
and fold/unfold behavior. Other tree layout and navigation differences remain.

### Live shell output notices

Bash and PowerShell tool progress renders the current truncation warning
alongside the bounded output in both native terminal modes. A later
snapshot replaces the previous warning. The final result clears the live
warning and renders its own output. The terminal displays a retained path
or save error when the progress event supplies one.

### Shell output without a retained file

A truncated user shell result shows `Output truncated` in terminal history and
in the model context when no full output path is available. The terminal
keeps the notice visible when the tool output is collapsed. Stored paths
still appear in the notice, and shell output marked excluded stays outside model
context. This matches
[Pi's default shell truncation notice](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/core/messages.ts#L94-L107).
Pi's distinct `fullOutputError` detail remains outside this checkpoint.

### Sparse custom-message import checkpoint

Pi custom-message entries with missing or null content now import as empty
content blocks, matching its session-context projection. RPC messages report
empty blocks while retained source entries preserve whether content was missing
or null. Tests cover export and reopen, branch-local edits, metadata and invalid
non-null content. Other specialized message variants remain open.

### RPC JSON diagnostics

Common truncated RPC JSON records report Pi/V8 wording for incomplete arrays,
initial object property names, unfinished strings with complete escapes
(including lone surrogate escapes), dangling backslashes, incomplete Unicode
escapes, invalid escape characters or Unicode digits, missing values, and numeric
fractions, exponents, and leading minus signs cut off at EOF. Offsets and
columns count UTF-16 units; CR, LF and CRLF are counted as line breaks.
For records up to 1 MiB, diagnostic retries distinguish incomplete object
separators and commas in nested containers. They also identify a raw control
after a surrogate in another string if no other parse error occurs first.
Malformed object property names and separators, object trailing commas, missing
array separators and trailing text after a complete JSON value also use Pi's
position-aware wording. Unexpected values and array trailing commas use Pi's
quoted input excerpt. Unmapped malformed records retain the native parser's
diagnostics. Malformed numbers use Pi's
position-aware wording for leading zeroes and missing digits after a minus
sign, decimal point or exponent.

### Shell execution transcript checkpoint

Imported and live Pi-style shell executions display their output and completion
status separately from the command, instead of showing the model-context
`Ran ...` wrapper and Markdown fences in the terminal. Cancellation, nonzero
exit status and truncation paths are included in the display output; the native
excluded-from-context label is retained. Model context and journal data retain
their existing framing and values. The terminal uses its generic
tool styling, and the collapsed preview keeps the end of the output, so the status
stays visible.
Shell transcript rendering strips terminal escape sequences and normalizes line
endings, including for imported and extension-provided output; journal and
model-context text retain the original bytes.

### Compaction retention token estimate

Token-based compaction retention uses the projected Pi message estimate,
including assistant thinking and structured tool-result blocks, when choosing
a cut point or complete turns. Context edits replace the original estimate.
A branch-local index shares reasoning and latest edits across message estimates;
a 2,500-turn regression covers long histories and context usage.
The separate native model-request safety budget retains its existing
conservative estimate. Other token-estimator differences remain open.

### Model listing search checkpoint

`--list-models` searches provider IDs, model IDs and configured labels with
Pi's tokenized fuzzy matching, including the ASCII letter/number swap (for
example `p2` matches `nova-2p`). The text table groups models by provider and
orders each group by ascending rank, with locale collation for provider names
and equal-ranked IDs. It uses Pi's UTF-16 padding and token-count rounding.
The native JSON listing reports `rank` and `label` when configured, with its
existing lexical ordering for providers and equal-ranked IDs.

Native profiles accept numeric `rank` and string `label` on a model or its
`modelOverrides` entry. Missing ranks are zero. Exact model IDs keep
precedence. Fuzzy references apply rank before the existing alias and model ID
preferences, after filtering for usable credentials where applicable. For
qualified CLI fuzzy references, routes with usable credentials take precedence
over routes without usable credentials on the named provider. An explicit
Authorization header counts on its own Chat Completions route when the
adapter accepts header-only authentication and all static headers resolve
to valid values. A usable named fuzzy match
retains precedence over another provider's literal ID. Bare and literal
matches use the existing credential rules. Rank also applies to non-glob
model scope patterns. Display names participate in
model reference resolution. Native whole-name shortcuts still apply where
all matching models have the default rank.

Both terminal model pickers show the model ID, any distinct display name, the
label, and the provider. Their search includes names and labels, tokenizes
whitespace and slashes, and applies Pi's five-point score penalty per rank
step. An empty query keeps the existing order.

Intentional pi-rs difference: Fireworks model IDs omit the
`accounts/fireworks/models/` and `accounts/fireworks/routers/` namespace in
human-readable displays (model pickers, the terminal model footer, and the
`--list-models` table). Wire requests, configuration, session data, JSON
output, and search continue to use the full ID. Upstream Pi's
`model-selector.ts` and `footer.ts` display the full model ID.

### Messages quota retry classification

Anthropic-compatible Messages requests inspect bounded retryable HTTP error
responses and stream error fields for Pi's account, quota and billing markers.
Structured JSON classification uses error message, code and type fields, excluding
request identifiers and other metadata. Those failures
stop agent retries; transient rate limits remain retryable. Response bodies are
not surfaced or logged. Classification falls back to the existing retry behavior
when the marker lies beyond 64 KiB or the response cannot be read within two seconds.
Complete error fields preceding a truncated later JSON field remain classifiable;
unrelated metadata, incomplete numeric values and undelimited numbers are ignored.
Known credentials and configured header values are redacted before error fields
are classified, including for stream errors.
Other provider adapters still need equivalent quota classification.

### Provider stream retry classification

The native error classifier recognizes upstream Pi's transient gateway stream
failures, including temporary provider unavailability, incomplete replies, and
connection resets. It recognizes Cloudflare 525 in provider error text or codes.
Chat Completions finish reasons `error` and `network_error` reach the agent's
configured retry policy. Quota and billing failures still take precedence.
A generic `api_error` preserves explicit context overflow unless the provider
also signals a transient failure. Content-filter stops and a generic provider unavailable error remain permanent.
Tests cover structured and textual provider errors, quota precedence, and
loopback Chat Completions streams. Live gateway failures were unverified.
[Upstream retry classifier](https://github.com/earendil-works/pi/blob/9c4652688590abb836b40ebd1e4725ecf9a7c7d1/packages/ai/src/utils/retry.ts)

### Bedrock quota retry classification

Bedrock service and stream exceptions stop agent retries when their redacted
error message or code contains Pi's account quota or billing exhaustion
markers, even if AWS categorizes the exception as transient throttling. The model receives a
fixed limit message; ordinary throttling remains retryable even if its request
ID contains a marker. Classification scans the full SDK error message with a
fixed-size rolling window and redacts secrets before matching. This uses bounded
additional memory; scan time depends on message length and configured secrets.
AWS SDK retries before an exception reaches
the agent remain governed by the configured SDK policy.

Pi's non-chat System One provider-level policy retries transient HTTP status
codes including 429 without classifying the response body; native keeps that
separate policy. A single `x-should-retry` value of `true` or `false` overrides
the status rule. Repeated values fall back to the status, and the rule covers
server statuses from 500 upward, as in Pi.

### Provider quota retry classification

Google Gemini, OpenAI-compatible chat, OpenAI Responses and Pi Messages requests
recognize permanent account, billing and quota exhaustion in structured error
message, code and type fields for retryable HTTP statuses and stream errors.
Recognized transient stream errors, including Gemini errors without a numeric
code, remain retryable after permanent-limit checks. OpenAI response codes are
classified only after known credentials are masked.
JSON metadata such as request IDs does not affect classification. Known request
credentials, Bearer tokens and conventional authentication-header values are
masked before classification, even when they equal quota or transient terms.
Other configured header values are masked
when distinguishable from those terms; ambiguous header values remain
classifiable because an echo cannot be distinguished from a provider error.
Diagnostics remain fixed and do not include provider bodies. Transient stream
matching follows the pinned Pi patterns. OpenAI subscription
codes retain their explicit error precedence. Plain-text errors are also supported. HTTP body inspection is limited to 64 KiB and two
seconds. Complete error fields preceding a truncated later JSON field remain
classifiable; incomplete values and unrelated metadata are ignored. Failed or
timed-out inspection falls back to the existing transient classification. Provider error bodies are not logged or
returned. Bedrock typed SDK errors and non-chat operations retain their separate
policies.

Native SDK hosts can inspect the configured base system prompt with
`AgentSession::configured_system_prompt`. Forks copy that value. This accessor
does not run extension hooks and is not Pi's effective `systemPrompt`; hooks may
modify individual requests after the configured prompt is read.

SDK hosts can read a session's selected provider with `model_provider()`
alongside `model_name()`, including after model switches and branch checkout.
Provider-less legacy selections return `None`; an unavailable historical model
returns an error rather than the builder default. A busy journal or an
unreconciled direct journal selection or revoked client binding also returns an
error. This is a point-in-time check, not a guarantee of later availability.

The Rust SDK exposes `AgentSession::session_id`, `session_file` and
`session_name` for the same display metadata as
[Pi's session properties](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/core/agent-session.ts#L1744-L1757).
Reopened sessions keep their ID and committed name. Pi imports can retain an
external ID distinct from the native journal UUID. Forks receive their own ID.
The file getter reports paths managed by the SDK. Hosts that supply their own
journal store retain responsibility for its location. ID and name reads return
an error while the journal is locked.

`AgentSession::get_last_assistant_text()` and native RPC
`get_last_assistant_text` select from the active branch after compaction and
context edits. They concatenate text and trim ECMAScript whitespace. An empty
normal reply ends the search, while an omitted reply or a non-normal reply
without text lets it continue. RPC `get_messages` keeps an edited reply's
original stop reason, even if the edit removes all its text or calls. For
native completions without a recognized length limit or recorded failure, the
original presence of tool calls distinguishes `toolUse` from `stop`. Pi
imports keep their original stop reasons. Marked failed and cancelled turn
partials can provide display text without entering model context. A durable
retry or overflow marker omits the superseded partial on its branch, including
after cancelling backoff or resuming overflow recovery from a saved failure.
The raw attempt and its usage remain in the journal. Earlier native journals
that recorded the omission as a context edit still hide that partial. Edits
to display-only completions leave measured usage and model projection intact.
Pi-compatible export includes an advisory flag on generated omission edits.
On import, the flag keeps the edit display-only when its target matches the
nearest failed completion on that branch. Other edits retain their ordinary
semantics.
Older readers can open journals containing the retry marker and may display
the superseded partial.
Older unmarked failures and summary partials remain excluded. RPC keeps
unmodified imported blocks, including signed thinking, when restoring an empty
normal reply after tool-call repair.
[Pinned Pi assistant text selection](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/agent-session.ts#L4522-L4549)

### SDK latest response model

`AgentSession::last_response_model()` matches
[Pi's latest successful response selection](https://github.com/earendil-works/pi/blob/9fc4b72cf86c6892f46a59965e93e4f67f563bfd/packages/coding-agent/src/core/virtual-models.ts)
on the current branch. Successful tool-use and length-limited responses
qualify alongside ordinary replies. The Rust query reads the recorded
response provider and model for any selection, including a native server-side
fallback. Pi's `routedModel` uses that response under a virtual selection and
also exposes its thinking level. Rust returns `None` when the latest
qualifying response has no matched, recorded identity. See the
[SDK embedding guide](sdk-embedding.md#latest-response-model).

### SDK skill commands

`SkillResources::expand_command` renders Pi-style `/skill:name` invocations
from an existing skill catalog and a current exact-file grant. Directly
invoked skills can be marked manual-only. Expansion reads the current
body, strips frontmatter, and appends the trimmed arguments. Unknown names
are passed on for host handling. Missing files and denied grants return errors,
so a GUI can report the failure and keep the user's original input.

### Native SDK theme snapshots

`pi_rs_coding_agent::theme_resources::ThemeReadGrants` loads an ordered snapshot
from explicitly granted absolute files without parent components. It shares schema validation and color
resolution with the interactive frontend and exposes each name, source path and
resolved color roles without selecting a theme or probing the terminal.
Palette indices use the numeric value of a JSON number, including integral
decimal and exponent spellings such as `16.0` and `2.55e2`, whether supplied
as a color or through a theme variable. Indices must be integers in 0–255.
`ThemeReadGrants::load_with_directories` also accepts explicitly granted absolute
directories without parent components. As in Pi's
[explicit theme directory loader](https://github.com/earendil-works/pi/blob/c11a73bfba1310dc4075ad836254ea87003f409b/packages/coding-agent/src/core/resource-loader.ts#L1126),
it reads direct children with a case-sensitive `.json` suffix, including hidden
files and symlinks to regular files. It skips nested directories, dangling
links and non-regular entries. The SDK puts exact file grants first, follows
the host's directory order, and sorts entries within each directory by path.
This explicit-directory mode is independent of Pi's automatic discovery and
its ignore rules.

Reads are synchronous and bounded. A grant includes symlink targets and is not
a filesystem sandbox. A load supports up to 64 directories, 4,096 examined
directory entries and 64 theme files in total. Missing explicitly granted
paths, invalid contents, duplicate names and exceeded limits fail atomically.
The SDK returns an error where Pi can keep valid themes and report
warnings or collisions. Hosts choose when to apply a snapshot or to rebuild it
after changing grants. Package discovery, built-in themes, and terminal
capability detection remain the host's responsibility.

### Native SDK prompt resource factory

`pi_rs_coding_agent::prompt_resources::PromptResourceFactory` exposes the system
prompt resource part of Pi's `DefaultResourceLoader` to native hosts. Each
`load` accepts current `PromptReadGrants`: an optional working directory for
`.pi/SYSTEM.md` and `.pi/APPEND_SYSTEM.md`, and an optional agent directory for
the corresponding global files. Nothing is read without a grant. As in the
[pinned loader](https://github.com/earendil-works/pi/blob/f9a26365568127461c47a07a37dcb42c140a3ac5/packages/coding-agent/src/core/resource-loader.ts),
project files take precedence independently for each category, and explicit
system or append values replace discovery. File values have a UTF-8 BOM removed
and carry their source path. An empty system prompt uses the host default; an
explicit empty append list suppresses discovery. `ExplicitPromptResourceFactory`
also accepts unambiguous literal and file inputs for each category. File inputs
require a matching current grant for the absolute path, reject parent components,
retain their source path, and fail atomically on missing or unreadable files.
Explicit inputs are limited to 128 entries and 4 MiB of resolved text per
snapshot. File grants follow symlinks and are not a sandbox.

The host must obtain and reevaluate its own permissions and choose the paths;
grants permit ordinary filesystem reads including symlink targets and are not a
sandbox. Loading is synchronous, so GUI hosts should run it off their UI thread.
The returned snapshot is independent of later loads: apply it to a
`SessionBuilder`, or compose and explicitly set an idle session's system prompt.
Revoking a grant affects future loads, not snapshots or sessions already given
content. A failed load returns an error without modifying an earlier snapshot.

This is a focused native API, not a complete Pi resource loader. It does not
load skills, prompt templates, extensions, context files, themes, or settings;
it does not interpret an explicit string as a filename; hosts opt into file
inputs explicitly. Unlike Pi's fallback
for unreadable prompt files, invalid UTF-8, oversized files, and read failures
are errors. Unix file opens are nonblocking and validate the opened handle before
reading, so a FIFO is rejected. The host supplies the default prompt and any Pi-specific context
formatting; `compose` joins nonempty appendices with blank lines. Existing CLI
loading remains independent.

### Local image read cancellation

Local `read` passes its cancellation token through image detection, decoding,
resizing and conversion. Cancelling a read returns `Operation aborted` and
allows the blocking worker to stop at the image processing cancellation checks,
matching Pi's aborted read behavior. The restricted no-profile image path also checks cancellation after decoding,
thumbnailing and each PNG encoding attempt. Individual image operations remain
synchronous and are interrupted at their checkpoints.

SDK hosts can load ordered context-file snapshots from explicitly granted directories.
Each directory uses Pi’s context filename precedence; repeated selected paths are
loaded once. Hosts choose directories and
when to apply a snapshot. No ancestor or global discovery occurs implicitly. Reads
follow symlinks, fail atomically on errors, and use the prompt resource size limit.
Unlike Pi, unreadable higher-priority files fail rather than falling through.
Hosts that have verified a nested linked worktree can opt into Pi's matching-name
shadowing by supplying both explicitly granted roots. The selected main-root
entry is suppressed when the nested worktree has the same selected filename;
separate directory aliases remain available for global context. Hosts identify
the global role explicitly when it shares the main-root path. The host verifies
the repository relationship, and no Git metadata or additional paths are read.

The SDK model catalog can enumerate its host-registered provider/model identities
in deterministic order for host model pickers. This lists the immutable catalog
snapshot, not Pi's discovered model registry or a live credential availability
check. The host remains responsible for rebuilding it when authorization changes.
Hosts can optionally attach display, API, context, output, reasoning, image and
cost metadata to an exact identity. These values are descriptive and do not
configure the model client, enforce capabilities, or perform discovery.

Hosts can attach Pi-style rank and label metadata when building an SDK catalog.
The label is available to host model pickers for display and search.
`ModelCatalog::models_by_rank` orders by provider, lower rank first, then model
ID. An absent rank counts as zero. The existing catalog iterator retains its
identity order, and client selection still uses the exact provider/model pair.

### Explicit skill file diagnostics checkpoint

Explicit skill files must end in `.md`; other files produce a diagnostic while
the remaining skills continue loading. The check uses the supplied filename
before following symlinks, matching Pi.
Missing explicit skill paths also warn and leave other resources available.
Unmatched explicit glob patterns remain errors as a native extension.
An explicit CLI skill path that exists after lexical resolution takes precedence
over glob expansion, even if a canceled component with glob metacharacters
is missing. When the resolved CLI skill path still contains a pattern,
pi-rs expands it after resolving parent segments, before following symlinks.
If a parent segment removes an unresolved pattern and the resolved path is
missing, the original unmatched glob still produces a diagnostic. Glob expansion
treats the working-directory prefix as literal. Existing leading directories
take precedence. If they yield no skills, an explicit CLI skill glob expands the
innermost patterned directory first and keeps the longest matching prefix.

### Google Generative AI constrained tools

The native Google adapter resolves JSON Schema tool constraints before dispatch.
Gemini 3 and later default to strict support, including IDs with a host prefix
such as `gateway-gemini-4-argon`. Other model IDs default to ordinary tool
calling. An explicit `compat.supportsStrictMode` provider or model setting
overrides that inference for both the Google Generative AI and Vertex APIs,
matching upstream Pi after #12371. A required constraint fails before dispatch
when strict sampling or schema conversion is unavailable. A preferred constraint
falls back to ordinary tool calling. When any tool is strict, the bound request uses
`VALIDATED` mode and its transformed schemas are also used for budget
reservation and recorded tool decisions. As in upstream Pi, string and numeric
`const` schema values are rewritten to single-element `enum` values in both
strict and ordinary Google tool declarations. pi-rs retains its existing
explicit `AUTO` mode for ordinary calls.

The schema conversion was compared with upstream Pi
`463e17f8dc08a76a1e24e55db37f88de81b4b118` and is also present in `v1.5.2`.
pi-rs additionally rejects strict schemas that cannot be safely normalized for
local tool execution. `prefer` falls back
and `require` fails in that case.
Declaration-only Google streams resolve constraints but reject an effective
strict decision, because those APIs cannot retain it for tool normalization;
callers that need strict sampling must use prepared dispatch. The Google context
identity is versioned for the `const` wire conversion, so usage measured with
the previous declaration format is not reused as a budget anchor.
Google resolves provider and per-model strict-support overrides against the final
request model after `before_request` hooks, including for deferred clients; an
unconfigured final model on the selected route uses the provider default or
Gemini-version inference.
For a final model configured on a different API or endpoint, Workbench rejects
constrained Google dispatch instead of applying that model's capability to the
selected connection. Prefixed and bare model IDs cannot bypass an alternate
route configured for the same wire model. An explicit endpoint is used when
comparing effective routes. Unconfigured and override-only models must resolve
to the selected route. When they do, they retain provider-default or
Gemini-version inference. Standalone Google SDK capability overrides remain
endpoint-wide.

### Native SDK extension factory

`pi_rs_extensions::NativeExtensionLoader` composes a fresh registry from
host-supplied Rust extensions and explicitly granted executable paths. It uses
native protocol discovery and validates executable flags and dependencies
before returning the registry for a `SessionBuilder`. Executable grants
include symlink targets and authorize discovery before the loader applies
disabled IDs. Hosts can omit a path to skip executing its discovery hook.
A replaceable inline extension yields when an enabled, non-replaceable
extension claims a tool, command or flag of the same kind and name. The SDK
host controls settings, load order, and which executable candidates to pass
to the loader. Pi's default resource loader discovers project and package
extensions automatically.

Manual and package executable grants with identical OS path strings and
flags share one descriptor lookup per load at the first grant's position.
Conflicting flags for the same OS path string are rejected before any
executable discovery. Each distinct path string goes through executable path
validation. Pi deduplicates explicit and configured paths by canonicalized
path before loading extensions.
[Pinned Pi resource loader](https://github.com/earendil-works/pi/blob/7deb7dc73e2862132b77d4730653aaa3a07c6add/packages/coding-agent/src/core/resource-loader.ts#L1070-L1082)

### Native SDK extension resource discovery

Hosts can invoke `AgentSession::discover_extension_resources` for an idle
SDK session and keep the returned skill, prompt-template and theme paths with
their extension IDs and source paths. Discovery uses the session's extension
state, supports startup and reload reasons, and records custom messages and
entries using the existing lifecycle journal. The Workbench SDK resolves
proposals against the event workspace and an explicit home path, with an
individual diagnostic for a malformed path. Native path proposals retain
significant whitespace before approval. Resolution performs no filesystem
reads. The host selects file or directory grants and combines them with its
direct and package resources. An identical path found through more than one
grant is loaded at its first position. Separate files with the same name
follow the existing collision rules. Grants include symlink targets.

Upstream Pi extends the default loader with paths from the active extension
runner, annotates the loaded resources with source information and rebuilds
the prompt. Native SDK hosts authorize paths and apply the new snapshot.
`ResourceFactory::load_with_resource_provenance` returns the snapshot and
ordered records for its loaded skills, templates and themes. Each record
identifies the loaded file and the winning direct or approved extension
grant, including the directory when a scan found the file. The original
selection order and collision rules apply. This API reports loaded files
from direct and extension grants. Package path provenance and executable
candidate discovery remain separate.
[Pinned Pi resource loader](https://github.com/earendil-works/pi/blob/82edea440bb6a49224ea92cad8bf2fdd1caee2f1/packages/coding-agent/src/core/resource-loader.ts#L888)

### Combined native SDK resource snapshots

`pi_rs_coding_agent::resource_factory::ResourceFactory` loads system prompts,
context files, skill metadata, prompt templates, and themes together using the
host's current file and directory grants. The returned snapshot preserves the
paths exposed by the individual loaders, including skill diagnostics, and
a failed load leaves the previous snapshot and session usable. Grants require
absolute paths without parent components and include symlink targets. Hosts
should run the synchronous load off the UI thread.
`ResourceFactory::load_with_theme_directories` accepts explicit theme directory
grants for the same snapshot. `ResourceFactory::load` reads themes from exact
file grants.

`ResourceSnapshot::apply` sets the system prompt on a host-owned
`SessionBuilder`. With a custom preamble, it follows Pi v1.5.0's order and
format for the addendum, project context, skills, and working directory. The
host supplies the default preamble with any tool and documentation sections,
chooses the skill reader based on its tool loadout, and handles template
invocation and theme selection. Pi's default loader also discovers settings
and packages, loads extensions, and rebuilds the structured prompt during a
session. Native hosts can explicitly apply a fresh prompt to an idle session
with `AgentSession::set_system_prompt`.

`ResourceSnapshot::reload_update` combines the snapshot's prompt with the
host-prepared registry for an existing session.
`AgentSession::reload_with_host_state` installs the update and switches the
host-held resource snapshot at acceptance, before extension shutdown and
startup finish. A rejected reload preserves the session and both snapshots.
An accepted update retains the session identity and history, and its resource
state stays consistent if lifecycle completion returns an error or cancellation.
The host grants resource access, prepares the registry, validates the settings
revision, and runs extension resource discovery when needed. The default Pi
loader owns those settings and discovery steps.
[Pinned Pi reload](https://github.com/earendil-works/pi/blob/0483b4a8b3fb5188731ffc6c953a319cb372638a/packages/coding-agent/src/core/agent-session.ts#L3897-L3938)

### Native SDK package installation

The native SDK provides host-approved install and reuse for local Cargo
packages, pinned Git checkouts, and exact-version registry crates. The host
selects the cache, approves fetch and build effects, and separately authorizes
executable loading. Pi's default SDK resource loader can install missing
configured packages while resolving their resources. Native installation is an
explicit call. npm acquisition and JavaScript extension loading remain specific
to upstream Pi. [Pinned Pi package manager](https://github.com/earendil-works/pi/blob/0483b4a8b3fb5188731ffc6c953a319cb372638a/packages/coding-agent/src/core/package-manager.ts#L1464)

### Native SDK configured package preparation

`plan_configured_packages` combines host-admitted settings with approved
local directories and exact native install sources. Project precedence
is resolved before acquisition. A project delta uses its matching user
base, and relative resource and executable selections remain effective
across later versions of that package. Git identity and Cargo names group
declarations. Install permission is bound separately to the declaration's
scope, exact repository spelling and commit or crate version. Both the CLI
and the SDK preserve Git's SSH shorthand. The package identity groups
equivalent declarations for precedence. Absolute shorthand paths keep a
separate identity in SDK settings. Each installation uses its approved
spelling and full commit ID so a home-relative path stays relative.
The native SDK also requires the host's SSH command on a cache miss.

`prepare_configured_packages` installs or reuses exact host-approved sources.
It requires host approval of resource reads after acquisition. The approval
callback sees the receipt candidates. Preparation reapplies the current
manifest to installed local candidates and preserves the receipt. It drops
removed source declarations. If a local build produced binaries, the
convention directory stays disabled even when the old manifest filtered out
every binary. Preparation cannot add those unlisted build outputs. Use a
new cache to rebuild a changed package. An exact
force-include such as `+./bin/.restored` can restore an explicitly listed
executable after a scoped check inside the installed root. As in Pi, plain
`~/` source entries are package-relative. Only
`prepare_configured_packages_with_home` uses a host-supplied home to expand
manifest overrides. Without a supplied home, tilde overrides use their
package-relative spelling. Home expansion can recover a literal source
excluded under that spelling. Discovery applies
settings filters to the prepared executable list, including an empty list.
For native executables, a positive manifest file URL orders already selected
candidates by its literal path, including brackets and percent-encoded
wildcards. An unescaped asterisk in the URL path retains its glob meaning.
A directory URL gives descendants that same position. On Windows, safe
verbatim paths can match their corresponding drive or UNC spelling.
Only the server and share in a UNC prefix compare without regard to case.
The remaining spelling stays case-sensitive. Windows file URLs require
an absolute drive path or a network share. URL ordering never adds an
executable to the approved list.
[Pinned Pi manifest sources](https://github.com/earendil-works/pi/blob/026b82d0340b3fba40374a6ae86ee4889b42d1ef/packages/coding-agent/src/core/package-manager.ts#L2578-L2631), [pinned Pi override matching](https://github.com/earendil-works/pi/blob/026b82d0340b3fba40374a6ae86ee4889b42d1ef/packages/coding-agent/src/core/package-manager.ts#L764-L891)
`ResourceFactory::load_with_prepared_package_resource_provenance` combines
the same prepared package resources with direct and approved extension grants
and reports the winning grant of each loaded skill, template and theme.
Package records identify the approved root that contributed the file.
`ResourceFactory::load_with_prepared_package_command_origins` also tracks the
winning declaration for each executable. Hosts pass the selected origins to
`NativeExtensionLoader::load_with_package_origins` after authorizing execution.
The SDK's `registered_commands_with_source_info` and RPC's `get_commands`
report the declaration's source and scope and the executable path. See
[Extension command provenance](extension-command-provenance.md).
After comparing
the session identity and settings revision, a host can use
`AgentSession::reload_with_host_state` to apply its authorized registry and
swap the snapshot and loaded-file records together at reload acceptance.
The native SDK delegates settings access, tool permissions, symlink-target
reads, and executable authorization to the host.
[Pinned Pi package resolution and reload inputs](https://github.com/earendil-works/pi/blob/82edea440bb6a49224ea92cad8bf2fdd1caee2f1/packages/coding-agent/src/core/package-manager.ts#L1464-L1569)

### Native SDK package resources

`ResourceFactory::load_with_packages` adds skill metadata, prompt templates and
themes from host-granted local package directories to the combined snapshot.
`PackageResourcePaths::discover` also exposes the selected paths for hosts that
load individual resource kinds. `PackageResourcePaths::discover_with_provenance`
reports the original host-granted root that selected each path, including
executable candidates. The first grant that selects an equal path supplies its
root. An earlier root that excludes a path does not prevent a later grant from
selecting it. Symlink aliases retain their selected paths and granted root.

`ResourceFactory::load_with_package_provenance` returns the combined snapshot
and provenance from the same traversal. Exact direct skill, template and theme
files appear first with `DirectFile` origin and take precedence over identical
package paths. Provenance describes the selected inputs to those file loaders.
Separately granted resource directories and loader-level validation or name
collisions follow the existing loader rules. Pi associates resource paths with
package-manager source and settings scope. Native provenance records the
explicit host grants. [Pi package manager](https://github.com/earendil-works/pi/blob/524f015b3c951abc4b853ffe4ebd879a9aedd43f/packages/coding-agent/src/core/package-manager.ts)

`ResourceFactory::load_with_package_filters` applies the native CLI's settings
selection to the manifest-selected paths in each authorized local package
root. It distinguishes omitted and empty resource lists and uses the same
include, exclude and exact-override precedence as CLI package settings.
An `autoload: false` delta contributes only its matching votes. The first
vote for an equal path wins when the host supplies overlapping grants.
Repeated grants with the same root spelling reuse discovered candidates.
Absolute filters try the spelling produced by that root first, then a safe
lexical alias of the candidate when available. Reads and provenance keep the
host's spelling. On Windows, drive and UNC paths that allow both ordinary and verbatim spellings
compare equivalently. Provenance retains the original spelling. Package filters
leave direct file grants independent. Home-relative filters use the optional
directory the host provides. Matching filters is lexical.
The host authorizes extension execution independently.
[Pi package filter implementation](https://github.com/earendil-works/pi/blob/574ed1e87e07c7a5ac7d2ab08b50f0c6da4cbb94/packages/coding-agent/src/core/package-manager.ts)

`resolve_local_package_grants` plans directory grants from explicit user
and optional project declaration arrays, their absolute bases, an optional
home and the host's approved roots. It follows Pi's lexical local source
identity and project-first ordering. Later project duplicates replace their
first slot, and project deltas retain the matching user declarations after
the project grants. The plan retains the host's approved root spelling for
each grant and lists unsupported sources, home-relative sources without a
supplied home, and unmatched approvals by layer and declaration index. For
Windows case-sensitive directories, the SDK keeps case in identity and
approval matching. Pi folds case on Windows. Windows namespace paths without
a safe ordinary spelling require an exact match and cannot resolve relative
sources.
Missing or invalid source fields and invalid filters on retained declarations
are configuration errors. The planner does no filesystem access or settings
discovery. Installed remote-source lookup, acquisition, single-file extensions
and session reload policy remain host-owned.
[Pi package identity and ordering](https://github.com/earendil-works/pi/blob/574ed1e87e07c7a5ac7d2ab08b50f0c6da4cbb94/packages/coding-agent/src/core/package-manager.ts#L1931-L1974)

Discovery shares the native CLI's manifest
precedence of `pi-package.json`, Cargo metadata and Pi `package.json`. Explicit
Pi `package.json` resource lists contribute themes only, as in the native CLI.
Without an explicit resource list, discovery uses the conventional resource
directories. The SDK supports package-relative paths and globs. `!` exclusions
can match a basename or a literal directory subtree. The SDK shares the
native CLI's path, basename, glob and supported extglob matcher. Skill
patterns can match the directory containing `SKILL.md`, including exact
`+` and `-` overrides. Wildcards match the file or its containing directory.
A literal directory path can select its subtree.
Qualified prompt sources use the native path glob syntax, so a source such as
`prompts/@(one).md` names that file literally. Prompt basename lookups, prompt
exclusions, and theme filters still use the shared matcher. Exact `+` and `-`
overrides compare literal paths.
Native skill discovery looks for `SKILL.md` and can include nested skill
directories.
For extensions, discovery starts with executable files directly inside
`extensions/` and adds executable files named by plain exact manifest paths.
Extension filters also match the executable stem, so `!helper` excludes
`helper.exe`. Windows discovery uses the native CLI's `.exe` suffix check.
Override-only extension lists filter the conventional candidates. For skills,
prompts and themes, override-only lists retain package-wide discovery, and a
force-include can add an exact file outside the plain sources.

Packages are evaluated in grant order, with paths sorted within each resource
kind. Recursive scans have entry and depth limits and skip hidden entries,
linked directories, `target` and `node_modules`. Exact manifest paths can
include hidden entries and follow symlinks, as can granted package roots.
Scans can also discover file symlinks, so grants allow reading those targets
even outside the directory. SDK scans use manifest patterns without Pi's
local ignore rules. The SDK uses the native CLI's executable convention in
place of Pi's JavaScript and TypeScript extension entrypoints.

Package discovery reads manifests and file metadata. Extensions appear as
candidate paths, and the host authorizes each executable separately with
`NativeExtensionSource::Executable` to run its discovery hook. Installation,
Cargo builds, package acquisition, settings discovery and reload scheduling
remain host responsibilities. Pi's default SDK loader resolves these sources
through its package manager and loads extensions during reload.
[Pi SDK](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/core/sdk.ts)
· [Pi resource loader](https://github.com/earendil-works/pi/blob/b882d08f34f8a245c8d3ea8b057759e1b8b2054c/packages/coding-agent/src/core/resource-loader.ts)

### Programmatic single-line input changes

Pi's [single-line input fix](https://github.com/earendil-works/pi/commit/1baa42441c016606d1d936d52ebe0c55233096dc)
treats a changed value as one undo step, moves the cursor to the end, and
ends consecutive typing, kill accumulation, and yank-pop eligibility.
Setting the same value still ends the current edit without adding an undo
step. The kill ring remains available for a subsequent yank.

The native extension input, prefilled model search, scoped-model search
clear, session rename, and tree label input use the same boundary. Session
rename and label editing keep their own input, so cancelling preserves the
picker search. These input fields scroll horizontally in display columns, so
a long prefill keeps the cursor and its surrounding text visible. At narrow
widths the input moves below its heading when the inline space cannot show
the grapheme at the cursor or the last grapheme and the end cursor. If an edit
joins graphemes across the editing offset, the cursor displays after the joined
grapheme while insertion and deletion still use the editing offset. An empty
or whitespace-only session rename keeps the field open. Tree labels are
trimmed on submission, and a
label that becomes empty is removed. The native login flow routes provider
arguments directly and creates a fresh input for each credential or
authorization prompt.

### Extension usage records

Upstream Pi's [`pi.appendUsage()`](https://github.com/earendil-works/pi/blob/8d3d0b452c1f4fabe4bdd277df1a5dc616523fc2/packages/coding-agent/docs/extensions.md#piappendusagerecord)
records externally incurred model usage. The native API exposes the
same record through [the extension host and command effects](native-extensions.md#recording-external-model-usage).
A usage entry advances the branch, preserves provider, model, kind, usage and
an optional note, and contributes to session statistics and the model
breakdown across branches. It is excluded from model context and message
counts. Pi-compatible entry streams expose its `usage` type and report the
new entry through `entry_appended`. RPC starts the extension worker before
the first session read when extensions are configured. On a session switch,
destination startup usage is published before the transition response.
Workbench input hooks can record usage
for queued inputs and inputs submitted by extensions. A queued input hook can
record usage as its branch advances. The Workbench rejects a pending usage write
when a checkout or another branch transition changes the selected branch, even
if another process made the change. CLI prompt replays with an already
recorded `--run-id` are rejected before their input hooks run. The same check
runs before dispatching `pi extension` commands and covers image inputs saved
before their run record was written.
Executable extensions that do not advertise support for usage entries receive
a source-entry placeholder in tree and compaction hooks, with the journal IDs
and parent links preserved.
Lifecycle hooks can record usage during model and thinking
selection or session shutdown. RPC selection hooks can commit usage while MCP
catalog discovery holds the prompt. The native footer and `/session` include totals
from all branches, including provider attempts recorded during retries.
Native HTML exports show usage for the selected branch. Consecutive native and
imported `cache_warm` entries with the same note share a dim, inset notice with a
blank row above it when their costs are all known or all unknown. Known costs
are summed. Regular terminal mode starts a new notice once an earlier one is
part of terminal scrollback. Reopening the journal groups the consecutive records.
Native extensions use an acknowledged asynchronous host call. A
file-backed native journal writes the entry immediately, including before the
first user or assistant message. Pi defers creating the session file until
one of those messages exists. The terminal retains its native footer and
session information layout. In regular terminal mode, the footer shows the
cost when the full model label fits alongside it.
