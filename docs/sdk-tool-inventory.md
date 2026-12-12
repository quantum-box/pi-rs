# SDK tool inventory

`Registry::registered_tool_info` and `AgentSession::registered_tool_info` expose
the configured registry's tools with their schema, owning extension ID, the
extension's declared source path when available, and whether each tool is
selected for model advertisement. Request hooks can alter a particular request.
Results are ordered by tool name and include inactive tools. Inactive tools remain registered for nested calls, which are still
subject to host policy; the `active` flag is not an authorization decision.

For a tool picker, use `AgentSession::active_tool_names()` for model
advertisement and `AgentSession::callable_tool_names()` for the configured
nested-call inventory. The latter follows `ToolHost::tools()` in tool-name
order and avoids cloning the input schemas. This covers Pi's
[`getCallableToolNames()`][pi-callable] use case. [Pi's exposure
rules][pi-exposure] include active direct tools and every Codemode or deferred
tool. Native keeps registered tools callable when the host changes the active
selection, including tools that opt out of model declarations. The existing
host policy and argument checks still run on every call.

`script_output_schemas()` returns the declared JSON output schemas for
programmatic calls, keyed by tool name. The map omits tools with no declared
schema. Both queries are also available on `Registry`. The schema query invokes
each tool's `Tool::script_output_schema()` just as the turn scheduler does.
A Tauri host can convert each shared value with `Arc::unwrap_or_clone` before
serializing its response. The fixture's test-only `tool_inventory` command
demonstrates this for an inactive tool. A host chooses which metadata it
exposes to its WebView.

Use `Registry::registered_tool(name)` or `AgentSession::registered_tool(name)`
to inspect a single entry. These methods match the exact registered name,
include inactive tools, and return `None` for unknown names. This is the Rust
SDK equivalent of [Pi's `getToolDefinition`][pi-tool-definition]. The returned
`spec` holds the definition alongside the same provenance and activity fields
as the full inventory.

The path is the value the extension reports through `command_source`; it may be
absent and does not by itself identify package, origin, or scope. This is a
bounded subset of pinned Pi's `getAllTools` source metadata. The session method
is a snapshot of its configured registry. A per-request `RegistryRefresher` can
select a different registry during a run. Subscribers to `AgentSession::subscribe`
receive `SessionEvent::ToolInventory` snapshots tagged with the run ID and phase:
`RequestPreparation` is the registry selected before request hooks, while
`Dispatch` is the registry selected after the dispatch-time refresh. A recovered
recorded response has no new request-preparation event. Request hooks can alter
the eventual model request; dispatch also checks recorded advertised tools and
host policies, so neither event is an authorization decision. Events are
transient, have the usual broadcast lag behavior, and can contain private source
paths. They are not an idle or current-state query. Existing `tools()` callers
continue to receive bare schemas.

[pi-callable]: https://github.com/earendil-works/pi/blob/48187a1594389a8be936aa0f9229c82962ae3258/packages/coding-agent/src/core/agent-session.ts#L1617-L1631
[pi-exposure]: https://github.com/earendil-works/pi/blob/48187a1594389a8be936aa0f9229c82962ae3258/packages/coding-agent/src/core/agent-session.ts#L1694-L1703
[pi-tool-definition]: https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/agent-session.ts#L1597-L1599
