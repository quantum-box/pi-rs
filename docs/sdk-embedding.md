# Embedding the Rust SDK

A native host owns the SDK session. In Tauri, the Rust backend can expose
selected operations through Tauri commands without compiling pi-rs to
WebAssembly for the webview.

Upstream Pi's `createAgentSession()` supplies default settings, resource loading,
and model services. Rust embeddings supply their own tools, settings, and
credential policy. Native hosts can opt into
[configured package installation and reload](#configured-package-installation-and-reload)
and [model and credential snapshots](#reload-saved-keys-and-model-routes)
through `pi-rs-coding-agent`.
[Upstream SDK factory](https://github.com/earendil-works/pi/blob/67bc0815c9f733b2a75d0b877a02402e90ab1da4/packages/coding-agent/src/core/sdk.ts#L191-L206)

## Embedding the native workbench

A standalone Cargo project that depends on `pi-rs-coding-agent` by path needs
the two vendored `reqwest` patches in its own workspace root. Cargo does
not inherit patches from a path dependency. For a Tauri host whose Rust
workspace and the pi-rs checkout are sibling directories, use the following
entries. Adjust the paths relative to the manifest containing each entry.

```toml
# In the host crate
[dependencies]
pi-rs-coding-agent = { path = "../pi-rs/crates/coding-agent" }

# In the host workspace root
[patch.crates-io]
reqwest-012 = { package = "reqwest", path = "../pi-rs/vendor/reqwest-0.12.28" }
reqwest-013 = { package = "reqwest", path = "../pi-rs/vendor/reqwest-0.13.5" }
```

Keep the patch versions in sync with the checked-out pi-rs `Cargo.toml`.
Verify that the host lockfile selects both local versions with `cargo tree`.
The workbench uses the vendored HTTP client's `observe_post_status` hook.

## Installing native packages

`pi_rs_coding_agent::package_install::install_or_reuse` prepares an exact
host-approved source in an existing private cache directory. Call it before
resource discovery with a local directory, a Git URL and full commit, or a
Cargo crate and exact version from the crates.io source. Use a separate cache
if the host changes its registry source configuration.

```rust,ignore
use pi_rs_coding_agent::package_install::{
    PackageInstallPermissions, PackageSource, PackageTool, install_or_reuse,
};

let installed = install_or_reuse(
    PackageSource::Local(host_approved_directory),
    &host_package_cache,
    &PackageInstallPermissions {
        cargo: Some(PackageTool {
            program: host_cargo_path,
            environment: host_tool_environment,
        }),
        ..Default::default()
    },
).await?;
```

Git and registry misses require `allow_fetch` and the corresponding approved
tool. Local Cargo packages use an up-to-date lockfile and remain offline by
default. Tool programs must use absolute paths. The environment is cleared
before applying host overrides. Cargo configuration in cache or source
ancestors requires its exact path in `cargo_ancestor_configs`. Cargo opens
configuration and build inputs itself after the SDK checks approval. From
the start of installation until all Cargo processes have stopped, the host
must use trusted, stable cache and source directories and ancestors. Keep
other writers from adding or replacing configuration there, and keep
approved configs and their included files unchanged. Use an isolated
filesystem environment if the host cannot guarantee this stability.

Hosts can also supply an explicit Cargo home and tool environment, including
credentials or an SSH command when needed. Build targets and temporary files
created through the installer use the staged generation. Build scripts and
tools run with the host's OS permissions. Use OS isolation to impose
filesystem or network restrictions.

A valid cache receipt is reusable without either tool or fetch approval. Local
resources stay in their original directory. Choose a new cache to rebuild a
changed local package. The result exposes the resource root and executable
candidates for separate host approval. Candidate discovery stays inside the
approved resource root and staged generation. Installation never runs a candidate,
writes Pi settings, or reloads a session.

## Configured package installation and reload

Use `plan_configured_packages` with settings layers that the host already
read and admitted. Pass approved local roots and a
`ConfiguredPackageApproval` for each exact installation it approves.
`prepare_configured_packages` can install or reuse approved local, Git, and
Cargo packages before resource discovery. Use
`prepare_configured_packages_with_home` for home-relative manifest rules.
Pass the same absolute home to planning, preparation, and discovery.
The callback sees the original receipt. Once reads are approved, both
functions check local candidates against the current manifest. With an
explicit home, `+~/` and `-~/` refer to that home. Without one, overrides
treat `~` as a package-relative component. Review the final candidate list
separately before authorizing execution.
An installation approval binds the original settings source and its scope
to a native `PackageSource`. The host supplies the resolved full Git commit
or exact Cargo version when the declaration uses a moving selector. npm
sources are excluded.

The planner preserves project precedence and reports excluded declarations.
A project delta applies to its user base and can mask the same relative file
or compiled executable across later generations of the same package.
Both an SSH URL and `git:git@host:team/repo@ref` can select a Git
package. For the shorthand, pass `git@host:team/repo` as the approval's
`PackageSource::Git` URL and the resolved commit separately. The package
identity can group HTTPS, SSH URLs, and home-relative shorthand declarations.
Absolute shorthand paths keep their own package identity. Installation and
the cache key keep the approved path spelling. A cache miss for either SSH spelling
requires the host to supply `GIT_SSH_COMMAND` with the approved Git tool.
Plan construction reads no files. The next step uses the host's cache and
tool permissions and asks the host to approve resource reads from each
installed root, including symlink targets.

```rust,ignore
let plan = plan_configured_packages(
    user_settings,
    approved_project_settings,
    home.as_deref(),
    &approved_local_roots,
    &approved_installations,
)?;
let prepared = prepare_configured_packages_with_home(
    &plan,
    &cache,
    &tool_permissions,
    home.as_deref(),
    approve_installed_resource_reads,
).await?;
let mut replacement = factory.load_with_prepared_package_command_origins(
    &direct_grants,
    &theme_directories,
    &approved_extension_grants,
    &prepared,
    home.as_deref(),
    (user_settings, approved_project_settings),
)?;
```

Report `prepared.excluded` to the host before adopting the snapshot. A
staging error returns no grants. Installations already completed remain
reusable in the cache. Run the synchronous resource scan off the UI thread.
The replacement contains a package snapshot and ordered loaded-file records.
The records identify the winning direct or approved extension grant, or the
prepared package root that supplied the file. Exact host and extension files
precede package files, which precede resource directory scans.
Select the executables the host will separately authorize from
`replacement.snapshot.extension_candidates`. Put those paths in the host's
`NativeExtensionLoader` and compose the registry with
`loader.load_with_package_origins(&replacement.extension_command_origins).await`.
Manual and package grants with identical OS path strings and flags share
one descriptor lookup per load at the first grant's position. Conflicting
flags for the same OS path string fail before discovery. Package origins
remain keyed by the granted path.

Prepare the registry update from `replacement.snapshot.resources.reload_update`.
Under the host's session lock, check that the current session identity and
settings revision match the ones used to prepare the replacement. Reload
requires an idle, settled session with no live forks sharing its extension
connections. Pass the whole snapshot as the host state to
`session.reload_with_host_state(&update, &mut current, &mut replacement)`.
At acceptance the session swaps the snapshot and its records together.
Use `session.registered_commands_with_source_info()` for the command picker
and refresh the UI from the installed snapshot even if lifecycle completion
returns an error after acceptance.

For a JSON bridge such as a Tauri command, return the rows directly. Each
row keeps the existing command fields at the top level. A configured package
adds `sourceInfo` with `origin`, `source`, `scope` and `path`. The field is
omitted for a command without package metadata. Use `invocation_name` to run
the selected command, since two packages can register the same name.

## Classifier calls

Install a host-owned `Arc<dyn Classifier>` with `SessionBuilder::classifier`
or `Registry::set_classifier`. Call `AgentSession::classify` or
`Registry::classify` with an explicit provider and model, a
`ClassifierContext` containing state, questions and optional images, and a
cancellation token. The backend resolves the exact classifier identity and
owns credentials, endpoint selection, image compatibility, and provider
request options. SDK lookup performs no ambient credential discovery.

```rust,ignore
let result = session.classify(&pi_rs::ClassifierRequest {
    provider: "my-provider".into(),
    model: "my-classifier".into(),
    context,
    options: Default::default(),
}, &cancellation).await;
assert_eq!(result.stop_reason, pi_rs::ClassifierStopReason::Stop);
```

Results use Pi's `stop`, `error`, and `aborted` reasons and typed choice,
score, and boolean answers. Authentication and provider failures return an
error result. Route failures can omit `api` when no backend identifies the
model. Classification does not start a chat turn, dispatch a tool, or mutate
the journal. Native extensions can call `ToolHost::classify` from their tool
invocations and supported session and run callbacks. Result transformation
hooks and read-only tool profiles retain their existing effect boundary.
The Workbench supplies
its configured classifier service independently of Codemode. The executable
extension protocol and browser JavaScript wrapper do not expose this API.

## Host-owned model catalog

`ModelCatalogBuilder` collects already constructed clients by exact provider
and model name. Its immutable `ModelCatalog` creates a `SessionBuilder` and
resolves provider-qualified historical selections when sessions reopen or
navigate branches. This is useful when two providers use the same model name:
the SDK never guesses a provider or silently replaces an existing binding.

Use `catalog.models()` to list descriptors and `catalog.find(provider, model)`
to look up one exact pair. A registered model can have a descriptor with
`info: None`. Use `catalog.providers()` to list provider identities that have
registered models, or `catalog.find_provider(provider)` to inspect a single
provider and iterate its models. These reads expose only identities and
host-supplied metadata. They do not load config, access credentials, probe
providers, or infer a default route. Listings are ordered by the registered
identities, and lookup is case-sensitive.

A host can register the model's selectable reasoning levels with
`ModelCatalogBuilder::set_thinking_levels`. Use
`catalog.thinking_levels(provider, model)` to populate a picker in the host's
order. An empty list means the host declared no selectable levels. `None`
means that no list is available. This is the host-owned catalog equivalent
of [Pi's available thinking levels](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/agent-session.ts#L2827-L2838).
The list describes capability metadata. The host still chooses a client
configured for the selected level.

For native hosts, `ModelFileReadGrants::load` and `load_with_api_keys`
populate those choices from an explicit `thinkingLevelMap` on an exactly
granted chat declaration. A `modelOverrides` map replaces only the keys it
specifies. For reasoning models, `null` disables a choice, omitted ordinary
levels stay available, and `xhigh` and `max` require a non-null mapping. An
explicit map on a non-reasoning model yields only `off`. A declaration with
no map retains `None`.

Use `ModelFileReadGrants::snapshot` to opt into native wire bindings.
`snapshot_with_api_keys` also accepts the exact file-key grants and variable
resolver documented for `load_with_api_keys`. The snapshot resolves
credentials once, keeps each model's merged map, and exposes the ordinary
catalog through `snapshot.catalog()`. Build a fresh snapshot to adopt edits
to the file or credentials. In a Tauri app, take the snapshot on a blocking
worker and keep it in managed Rust state. Binding is synchronous and
requires neither filesystem access nor credential resolution.

```rust,ignore
let snapshot = grants.snapshot(&factory)?;
let client = snapshot.bind_thinking("relay", "chat", "high")?;
```

The configured client rejects requests for a different model ID. A reasoning
model needs a declared map to bind. Inside that map, omitted ordinary levels
use the adapter's default where it can represent the selection. A null entry
returns `DisabledLevel`, including `off: null` on a reasoning model. An
unmapped extended level returns `MissingMapping`. The exact model and level
lookup returns `UnknownModel` or `UnknownLevel`, and a wire format that cannot
represent the mapping returns `UnsupportedMapping`.

For an exact OpenAI Chat Completions route, use
`snapshot.bind_thinking_with_sampling(provider, model, level)` to opt into
`samplingParams` and `samplingParamsByThinkingLevel` from the granted file.
Model overrides merge per field and per level. The selected Pi level's
parameters overlay the base parameters even when the route maps that level to
a different wire effort. Invalid sampling or managed request fields, including
thinking, chat templates, gateway routing, and model fallbacks, cause binding
to fail before a request starts. The ordinary `bind_thinking` keeps its
existing behavior, and other adapters use their ordinary binding.

The host can provide this client in the binding callbacks for
[model cycling](https://github.com/quantum-box/pi-rs/pull/833) and
[thinking selection](https://github.com/quantum-box/pi-rs/pull/846). Pass the
selected Pi level alongside the client. For historical branches, resolve the
recorded level through the snapshot authorized for that binding in
`cycled_model_resolver`. The browser WASM SDK does not read native model files.

For older journals that recorded a model name without its provider, the host
may explicitly authorize that name with `session_builder_with_legacy_model`.
Use this only when the host knows which provider the old name represents; the
ordinary `session_builder` deliberately leaves such histories unbound.

```rust,no_run
use std::sync::Arc;
use pi_rs::{CatalogModelInfo, Model, ModelCatalogBuilder};

fn session_builder(client: Arc<dyn Model>) -> pi_rs::Result<pi_rs::SessionBuilder> {
    let mut models = ModelCatalogBuilder::new();
    models.register_with_info(
        "my-provider",
        "my-model",
        client,
        CatalogModelInfo {
            display_name: Some("My model".into()),
            ..Default::default()
        },
    )?;
    models.set_thinking_levels(
        "my-provider",
        "my-model",
        ["off", "low", "high"].map(str::to_owned),
    )?;
    let catalog = models.build();
    let model = catalog
        .find("my-provider", "my-model")
        .expect("registered above");
    catalog.session_builder(model.provider, model.model)
}
```

Clients, endpoints and credentials remain the host's responsibility. Journal
identities are used only for exact lookups in this trusted snapshot; unknown
identities do not cause a network request or automatic fallback. Build a new
catalog after changing provider or model definitions, credentials, or endpoint
policy. Share the replacement snapshot for new lookups and sessions. Previously
cloned catalogs and existing sessions retain their original bindings. Hosts
needing automatic fallback can provide their own `HistoricalModelResolver`.
This provider-neutral API does not depend on Tauri or a desktop runtime.

### Offline availability for a model picker

For a host-supplied list of `NativeModelDefinition` values, use
`ModelClientFactory::catalog_availability` to build an immutable picker snapshot.
`ready` contains a `ModelCatalog` of clients constructed from the exact
provider and endpoint bindings in the host's credential snapshot.
`missing_credentials` lists provider and model IDs in input order for routes without
an exact binding. Keep the original definitions to display the full list and
its metadata. The missing status carries only the model identity.

Every definition needs a nonempty provider, model and endpoint, and the
provider/model pairs must be unique. Bound routes use the usual native
client validation. A malformed bound route or unsupported credential kind
returns an error. Construction performs no discovery, provider requests,
environment configuration, credential fallback, or refresh.
Use the strict `ModelClientFactory::catalog` method when every route must be bound.

For a granted `models.json` file, use `ModelFileReadGrants::snapshot_availability_with_api_keys`
with the same route grants and explicit lookup as `snapshot_with_api_keys`.
Pass an empty key-grant list when using only the factory's host credentials,
which can include keys supplied by `AuthFileReadGrants`. An exact host binding takes
precedence over an opted-in file key. The result's `ready` is the ordinary
`ModelFileSnapshot`, so the catalog retains file metadata, overrides, and
thinking bindings for ready models. `missing_credentials` contains provider/model IDs
with no credential after the granted lookup. The status describes local
configuration. For callers requiring every binding, use the strict
file load and snapshot methods.

### Reload saved keys and model routes

Native hosts using the workspace's `pi-rs-coding-agent` crate can rebuild a
catalog with `AuthFileReadGrants` and `ModelClientFactory`. The file reader
loads saved API keys from a granted Pi-format `auth.json` for exact provider
and endpoint pairs. Prepare those grants and the complete set of model
definitions for each reload. Read the granted file once, then build every
client from that credential snapshot.

```rust,no_run
use pi_rs::ModelCatalog;
use pi_rs_coding_agent::{
    auth_factory::AuthFileReadGrants,
    model_factory::{ModelClientFactory, NativeModelDefinition},
};

fn reload<'a>(
    live: &mut ModelCatalog,
    grants: &AuthFileReadGrants,
    definitions: impl IntoIterator<Item = NativeModelDefinition<'a>>,
) -> pi_rs::Result<()> {
    let factory = ModelClientFactory::new(grants.load()?);
    let candidate = factory.catalog(definitions)?;
    *live = candidate;
    Ok(())
}
```

If the load or build fails, the previous catalog remains published. A missing
auth file yields an empty credential snapshot, so building a defined route
that requires a key fails. For a shared catalog, build the candidate on a
blocking worker, then take the host's state lock only to publish the completed
catalog. Serialize reloads or check a host-owned revision before publishing
so an older rebuild cannot overwrite a newer one.

Use the replacement catalog to start new sessions. Retained sessions, clients,
and catalog clones keep their original credentials and routes. Release or
close them when they should stop using those routes. Revoke a retired key at
the provider if it must stop working regardless of the client's lifetime.

For explicitly granted `models.json` entries, a host can use
`ModelFileReadGrants::load(&factory)` to build the candidate. That loader can
return an empty catalog for a missing file, so check any required model
identities before publishing. These file reads capture separate inputs.

OAuth acquisition and refresh stay with the host. Use `HostAuthBuilder` to
bind a host-supplied bearer credential to an exact supported route. In Tauri,
keep the grants, rebuild, and credential values in the Rust backend. Browser
Wasm clients continue to use the host-configured gateway.

## Native quickstart

The [Ollama SDK example](../crates/ollama/examples/sdk_chat.rs) creates an
in-memory session, sends a prompt to the local server, and closes the session:

```sh
ollama pull qwen2.5:7b
cargo run --locked -p pi-rs-ollama --example sdk_chat
```

Set `PI_RS_EXAMPLE_MODEL` to use another installed model. For a browser-only
app, a native server can own the session and expose an application-specific API.

## Session statistics

`AgentSession::session_stats()` reads the Pi-visible session ID, the
SDK-managed session path when available, durable totals, and current branch
context usage from one journal snapshot. The path is available for sessions
opened with the SDK or forked to a path. In-memory sessions and journals passed
to `SessionBuilder::build` have no SDK-managed path. The call returns an error
if the session is closed or the journal is busy.

Set `Limits::context_window` to include branch context usage. A missing or
zero window leaves `context_usage` absent. After compaction, the token count
can remain unknown until a fresh measured response. The snapshot makes no
provider calls. Hosts that want provider discovery can call the existing
`AgentSession::context_usage().await` explicitly.

The `totals` field uses the existing `SessionStats` accounting and native
session UUID. This includes alternate branches and compacted history. The
workbench RPC counts Pi-projected message entries and adds usage from its
native model operations, so message counts and usage totals can differ from
the SDK snapshot.

## Latest response model

`AgentSession::last_response_model()` reads the recorded provider and model
ID for the latest successful assistant response visible on the current branch.
This can differ from `model_name()` and `model_provider()` when an adapter
reports a server-side fallback. The result follows branch checkout, journal
reopen, compaction, and context omissions.

Failed and cancelled responses are skipped. Empty, tool-use, and length-limited
responses still qualify. If the latest qualifying assistant lacks a preceding
`ModelFinished` for the same request and run, or that completion lacks
`resolved_model`, the result is `Ok(None)` even if an earlier reply has an
identity. A completion can be paired once, and a new request with the same
ID starts a new pairing. This covers older journals with incomplete metadata.
The SDK reads the identity as stored and makes no provider calls. It returns
an error for a closed or busy session or while the session is restoring a
branch.

The returned `ResolvedModelIdentity` serializes as `{ provider, model }`.
A Tauri command can return it while holding the application's session lock.
The API is also available to Rust hosts targeting wasm32.

## Switch sessions with extension hooks

On an idle `AgentSession`, call `new_session_with_hooks(builder, destination)`
to start a fresh session, or `switch_session_with_hooks(builder, path)` to
resume an existing native journal. For a new session, pass `None` for
in-memory storage or `Some(path)` for an unused journal path. The host chooses
the path and supplies the new session's model clients, extensions and UI in
the `SessionBuilder`.

The current session receives `session_before_switch` before any destination
journal I/O. An extension veto returns `Error::Cancelled` and leaves the
current session active. Destination preparation errors also leave it active.
After the replacement is installed, the SDK shuts down the source and
starts the destination with the corresponding `new` or `resume` lifecycle
reason. Errors or cancellation during that final step leave the replacement
installed. A subsequent `start().await` or operation that starts the session
can finish pending startup.

After replacement, take new controls and event subscriptions from the
`AgentSession`. A Tauri host that keeps a cloned control outside its session
mutex can rebind it when the session changes. Keep the builder and path
selection in the Rust backend so the host retains control of credentials
and journal access.

## Fork picker

Call `AgentSession::fork_messages()` to get the original text of user messages
across all branches in journal order. The list includes alternate and compacted
branches and uses the original text even after a context edit. For messages
with text and images, the list includes the text. Image-only and empty
messages are omitted.

Each `ForkMessage` serializes to `{ entryId, text }` for a host picker such
as a Tauri command. To reopen the selected prompt for editing in a new branch,
pass `entry_id` and `ForkPosition::Before` to
`AgentSession::fork_with_hooks`, then put the chosen text in the host editor.
The caller chooses whether to store the fork in memory or at a host-approved
path. Listing choices makes no model calls and leaves the source journal
untouched.

### Cancelling branch navigation preparation

Keep a clone of `SessionControl` outside the session mutex to expose a
Tauri cancel command. Call `abort_branch_summary()` to cancel a pending tree
preparation hook or branch summarization. The cancellation window closes when
the branch transition starts committing. A cancelled navigation returns
`Error::Cancelled` and preserves the current branch. Request accounting and
extension messages already accepted during preparation remain in the journal.

### Observe branch-summary retries

Call `session.subscribe_branch_summary_retry()` before `navigate_tree()` to
observe retries for a model-generated branch summary. The receiver yields
`BranchSummaryRetryEvent::Scheduled` with the attempt, maximum attempts, delay
and error, then `AttemptStarted` when backoff ends and retry preparation
begins. Each sequence ends with one `Finished`, including failed attempts,
preparation errors, cancellation and dropped navigation futures. A summary
that schedules no retry produces an empty stream. The navigation result and
committed record report the outcome.

Tauri commands can serialize each event directly. The `type` values are
`summarization_retry_scheduled`, `summarization_retry_attempt_start`, and
`summarization_retry_finished`. Only the second event includes
`source: "branchSummary"`. The scheduled event includes the provider's error
message. Treat it as private when forwarding it to a WebView.

Use `abort_retry()` during backoff to stop before the next request.
`abort_branch_summary()` also covers tree preparation and a dispatched
summary. Either cancellation during backoff preserves the selected branch.
The stream retains up to 32 events, reports lag to slow receivers, and
closes with the session. Hosts can continue to use `SessionEvent::Retry`
for the existing generic notifications.
[Pi branch-summary retry phases](https://github.com/earendil-works/pi/blob/9a8fec8ade29e12c7c2fb6c0ed0e383a33f20596/packages/coding-agent/src/core/agent-session.ts#L3966-L3994)

## Model cycling

Call `AgentSession::cycle_model` with the current ordered snapshot of models
your host authorizes and, optionally, its ordered scope. A nonempty scope is
filtered by exact, case-sensitive provider and model pairs. It stays in effect
even if every scoped entry is unavailable. An empty scope uses snapshot order.
Cycling wraps in either direction. If the current model is absent, forward
selects the first eligible model and backward selects the last, even when only
one is eligible. The active journal selection supplies the current identity.
An empty list or a lone current model returns `Ok(None)` without binding a
client, writing a selection, or running selection hooks.

The SDK asks the host to bind only the chosen model. It passes the requested
thinking level with the explicit scoped level first, followed by the snapshot's
per-model default, the host global default, and the current session level. The
SDK uses its implicit `off` when none is set. The binding callback should return
a client configured for the effective level and that level after applying
provider capabilities. A host can use
`ModelCatalog::get` for a prebuilt client. Hosts that use the native workbench
factory can prepare clients using `ModelClientFactory` before passing the
snapshot. The SDK performs no discovery or credential lookup during selection.
Each cycled journal selection retains its own client binding, including across
in-process forks and checkouts. Native journal records carry a binding marker,
so cycling requires a session store with atomic record metadata. When different
clients can share a provider, model, and thinking level, read the identifier
with `Session::model_binding_id_at(record_id)` and associate it with the client's
configuration in host-owned storage. Use `SessionBuilder::cycled_model_resolver_with_id`
to look up that mapping on reopen or historical checkout. Check the recorded
provider, model, and level against the host mapping before returning a client.
The opaque UUID follows the selection through native forks and checkout.
The journal stores the ID and selection details. Credentials remain with the host.

`SessionBuilder::cycled_model_resolver` supports hosts that resolve solely by
provider, model, and effective thinking level. Both callbacks apply the host's
authorization policy and can return `None` to leave the selection unresolved.
On reopen, a configured cycle resolver reauthorizes the active SDK binding,
even when the registry has a cached client for the journal. It also reauthorizes
the bindings needed to resume pending tree triggers. Reopen reserves those
bindings during authorization so a concurrent revocation prevents publishing
the clients. Other SDK bindings are resolved when their branches are selected.
A malformed or incomplete SDK binding on the active selection causes reopen to fail.
`HistoricalModelResolver` still handles ordinary provider-qualified model
history. Explicit SDK model setters keep their existing identity-based behavior.

The SDK records the chosen model and effective thinking level together in the
session journal, then delivers selection hooks with source `cycle`. A host owns
the scope and any application-wide defaults, including whether to persist the
new model to settings. See the
[pinned upstream cycling implementation](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/agent-session.ts#L2701-L2774)
for the reference ordering and scope behavior.

## Thinking level

Use `AgentSession::thinking_level()` to restore the selected value in a host
picker. It reads the effective level on the current branch, including after
checkout, fork, or reopen, and returns `off` when no level is set. The
call requires a resolved model binding and a ready journal and makes no model
request. A Tauri command can call it while holding the host's session lock.

Use `session.thinking_options(&catalog)?` for a single serializable picker
snapshot. Pass the host's current catalog. A Tauri command can return
`Option<SessionThinkingOptions>` directly. A provider-less selection or a
model outside the catalog returns `None`. An unavailable session or an
unreconciled model returns the same error as `thinking_level()`.

The result preserves the effective `level` even if the catalog has changed.
The `provider` and `model` identify the selection. `supportsThinking` reflects
the optional reasoning flag. When `levelsDeclared` is true, `levels` keeps
the host's order, including an empty list. Otherwise a known reasoning
flag gives Pi's display defaults of `off` through `high` or just `off` for a
non-reasoning model. An unknown flag without a list yields `null` for
`levels`. These defaults leave `catalog.thinking_levels` unchanged.
Check the host's binding policy before enabling choices. In particular,
a reasoning model from a file still needs a declared map for
`ModelFileSnapshot::bind_thinking`.

`AgentSession::set_thinking_level` and `cycle_thinking_level` use
`ThinkingLevelCapabilities` for the current registered provider and model.
For a legacy provider-less selection, select an explicit provider model first.
Supply unique, case-sensitive effective levels in forward cycle order. Cycling
wraps and starts at the first level if the current level is absent. An empty
list means thinking changes are unsupported. The SDK treats an unset level
as `off`. An unsupported or unchanged selection returns `Ok(None)`.

The synchronous binding callback receives the exact provider, model, and
requested level. Return a `ThinkingLevelBinding` from the host's authorized
configuration, with the client set up for the effective level after any
provider clamp. The SDK checks the returned identity against the selected
model and the effective level against the supplied capabilities. An already
effective request skips the callback. If a clamp leaves the level unchanged,
the SDK discards the returned binding and performs no selection.

A change atomically commits the effective level and its historical client
binding, then emits `thinking_level_select`. This uses the same native binding IDs
and reopen callbacks as model cycling. Capability policy, client authorization,
and any application-wide default persistence belong to the host.
[Pinned Pi thinking-level implementation](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/agent-session.ts#L2782-L2857)

### Subscribe to effective thinking level changes

Use `AgentSession::subscribe_thinking_level_changes()` before changing the
thinking level or model. The dedicated subscription returns a serializable
`ThinkingLevelChanged { level }` for each change committed by an SDK selection,
including a model switch that changes the effective level. The SDK publishes
before selection hooks and supports subscribers in sessions without extensions.
A clamp to the current level and a rejected selection produce no update.
After a binding is revoked during a journal write, the subscription and the
`thinking_level_select` hook compare an authorized replacement with the
same effective level in use before the revocation.

Tauri hosts can forward the event over an IPC channel and Rust hosts targeting
WASM can consume the same subscription. Read the active selection for initial
display and after restoring a branch. If the receiver falls behind the 32-event
buffer and reports `Lagged`, take a fresh subscription and read the active
selection under the same host session lock. After the session closes or is
dropped, the receiver can drain buffered updates before it reports `Closed`.

## Package settings and resource snapshots

A native host can apply the package selection from one Pi settings declaration
to a local directory it authorizes. Supply the resolved package root and pass
the declaration as a JSON string or object. The resource factory combines the
selected files with directly granted resources.

```rust,ignore
use pi_rs_coding_agent::{
    package_resources::{PackageReadGrant, PackageResourceFilters},
    resource_factory::{ResourceFactory, ResourceReadGrants},
};

let package = PackageReadGrant {
    directory: approved_package_root,
    filters: PackageResourceFilters::from_settings(&package_declaration)?,
};
let (snapshot, selected) = ResourceFactory::default().load_with_package_filters(
    &ResourceReadGrants::default(),
    &[],
    &[package],
    approved_home.as_deref(),
)?;
```

An omitted resource kind follows the package manifest when autoload is enabled.
An empty filter array disables that kind. A declaration with
`autoload: false` applies only its matching entries, so a project delta can
precede a user declaration for the same root. An explicit disable masks the
same package path in later grants. Direct file grants are independent of
those filters. The optional home directory makes `~/` patterns available.

For configured local directories, pass the loaded settings layers and the
exact directory roots the host approves. Supply the user agent directory as
the user base, and the workspace's `.pi` directory as the project base.
Omit the project layer when the host has not admitted its settings.

```rust,ignore
use pi_rs_coding_agent::package_resources::{
    PackageSettingsLayer, resolve_local_package_grants,
};

let plan = resolve_local_package_grants(
    PackageSettingsLayer { base: user_base, packages: &user_packages },
    admitted_project_layer,
    approved_home.as_deref(),
    &approved_package_roots,
)?;
let (snapshot, selected) = ResourceFactory::default().load_with_package_filters(
    &ResourceReadGrants::default(),
    &[],
    &plan.grants,
    approved_home.as_deref(),
)?;
```

The planner uses lexical directory identities and returns the host's original
root spellings. A project declaration takes precedence over its matching user
declaration. A project delta keeps matching user declarations as fallbacks
after the project grants. Relative sources use their own layer's base.
Home-relative sources need the supplied home. Only `file://` invokes native
file URL conversion, so a Unix directory such as `file:fixtures` remains a
literal source. Absolute settings filters try the candidate's original spelling
and then a safe lexical alias. Reads and provenance keep the original path.
Approval matching and deduplication preserve case on
Windows for case-sensitive directories. Windows namespace paths that cannot
be safely expressed in ordinary form require exact spelling and cannot expand
relative sources.

The local planner's `plan.excluded` identifies unapproved roots, sources
such as Git, Cargo, npm, and built-ins, and home-relative sources without an
explicit home. Entries carry the layer and zero-based declaration index, so
mixed settings can still select their approved directories. A missing,
non-string, or blank source, a malformed local file URL, or invalid filters in
a retained declaration fail the plan. Bases, home, and approved roots must be
absolute without parent components.

Planning performs no file reads, environment lookups, or package operations.
Use a blocking worker for the separate file discovery step. The host handles
single-file extension inputs and executable authorization. A later plan and
load produce a new snapshot for reload. Use the
[configured installation and reload flow](#configured-package-installation-and-reload)
for host-approved Git or Cargo installations.

### Expand a loaded prompt template

Pass the templates from a resource snapshot or from
`TemplateReadGrants::load()` to the command helper.

```rust,ignore
use pi_rs_coding_agent::template_resources::expand_prompt_template;

let expanded = expand_prompt_template(
    r#"/review "src/main.rs" tests"#,
    &snapshot.templates,
);
```

The helper matches the entire command name immediately after `/`, with
case preserved. If the host combines snapshots or supplies an override, put
the preferred template first. Quoted arguments, defaults and slices use the
same rules as the CLI. An unknown command or ordinary message returns
`None`. A matched template can return `Some(String::new())`.
Expansion uses the loaded bodies in memory, even after their source files
are removed. The host chooses the resource grants, command precedence and
whether to submit the expanded text.

## Native state and Tauri

The [native host example](../examples/native_sdk_host.rs) demonstrates shared
session state using an offline fixture; its tests check session reuse and that
the state is `Send + Sync`. The standalone [Tauri SDK fixture](../fixtures/tauri-sdk/)
compiles real Tauri 2 command macros and managed state against `pi-rs-core`.
Its mock-runtime IPC tests invoke two prompts, an idle abort, and close, check
session reuse, and verify that close cancels active and queued prompts, including
one still starting before run registration. A separate integration test composes
the public fixture commands with an application command. Run
it on a native host with Tauri's platform
prerequisites installed:

```sh
cargo test --locked --manifest-path fixtures/tauri-sdk/Cargo.toml
```

The fixture disables Tauri's default features and does not build the Wry
webview runtime. It uses a fake model and Tauri's mock runtime: it does not test
a real webview, frontend, application lifecycle, network provider, or package.
The repository workflow runs the fixture on macOS. Linux builds may require
GTK development libraries even without Wry. The [Tauri prerequisites](https://v2.tauri.app/start/prerequisites/)
describe the platform dependencies.

The following is a Tauri 2 integration sketch using the same pattern. It
needs a Tauri project and its normal generated configuration. Add `pi-rs` (with the
default `ollama` feature) and `tokio` with the `sync` feature to `src-tauri`.
Use a local path to your checkout or a pinned Git revision of this repository.
The fixture's `configure` installs one invoke handler and replaces any handler
already set on the builder. To integrate with other application commands, use
the fixture's public `session_state` and `commands` in one handler, as exercised
by [the composition test](../fixtures/tauri-sdk/tests/composition.rs).
To use a host-configured session, construct it with `SessionBuilder` and pass it
to `session_state_from_session`. The host owns the choice and authorization of
its journal, resources, model and extensions; the IPC commands do not accept
those settings. This constructor neither reloads resources nor switches sessions.

To offer live reload, a native host can expose a command that selects a
host-prepared `RegistryUpdate` and calls `AgentSession::reload` under the same
managed session lock used for prompts. The mock IPC fixture calls
`reload_with_host_state` from a command with no webview arguments. It verifies
that the next prompt uses the host's replacement tools and base prompt while
retaining the session and its history.
Ordinary builders can reuse shared extension instances. An owned reload claims
the active and replacement instances for that session and its forks. Use fresh
instances for each independent session that will reload.

When the app also displays templates, skills, themes, or package provenance,
keep them with the session in managed state. Load and validate the authorized
replacement resources on a blocking worker. Use
`ResourceSnapshot::reload_update` to prepare the prompt and an already
authorized extension registry. Before committing, acquire the same state lock
used for prompts and recheck that the candidate matches the current session
and settings revision. Use `try_lock` to report a busy session immediately.

```rust,ignore
let (result, installed_resources) = {
    let ActiveSession { session, resources, .. } = &mut *state;
    let result = session
        .reload_with_host_state(&update, resources, &mut prepared_resources)
        .await;
    (result, resources.clone())
};
drop(state);
refresh_resources(&installed_resources);
result?;
```

At acceptance the session installs the registry and prompt and swaps the two
resource values. The old resource snapshot moves into `prepared_resources`.
Admission failure leaves both values in place. A cancelled or failed shutdown
or startup hook can be reported after acceptance, so read the installed state
when refreshing the UI. Once accepted, dropping the reload future still
leaves the session and host snapshot on the same revision.

Closing requests SDK shutdown before waiting for the session lock. The SDK
cancels the active run and makes later run tokens inherit cancellation; ordinary
`abort` still affects only the current run. The fixture rejects queued prompts
and waits for an admitted prompt to settle so SDK cleanup can finish. The SDK
releases the journal writer after Quit and bounds each connection shutdown by
the configured tool timeout. Close can wait if startup itself never settles.
The following minimal sketch uses an in-memory session without extension hooks
or tools. It omits the fixture's supervised close lifecycle.
Cancellation cannot undo work already begun.

```rust
use std::sync::Arc;
use pi_rs::{AgentSession, SessionBuilder, SessionControl, ollama::Ollama};
use tokio::sync::Mutex;

struct AppState {
    session: Mutex<AgentSession>,
    control: SessionControl,
}

#[tauri::command]
async fn prompt(state: tauri::State<'_, AppState>, text: String) -> Result<String, String> {
    state.session.lock().await.prompt(text).await.map_err(|e| e.to_string())
}

#[tauri::command]
fn abort(state: tauri::State<'_, AppState>) {
    state.control.abort();
}

#[tauri::command]
async fn wait_for_idle(state: tauri::State<'_, AppState>) -> Result<(), String> {
    state.control.wait_for_idle().await.map_err(|e| e.to_string())
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let model = Arc::new(Ollama::new("http://127.0.0.1:11434/v1/chat/completions", None)?);
    let session = SessionBuilder::new(model, "qwen2.5:7b").in_memory()?;
    let control = session.controls();
    tauri::Builder::default()
        .manage(AppState { session: Mutex::new(session), control })
        .invoke_handler(tauri::generate_handler![prompt, abort, wait_for_idle])
        .run(tauri::generate_context!())?;
    Ok(())
}
```

Call `invoke('prompt', { text: 'Hello' })` or `invoke('abort')` from the
frontend using `@tauri-apps/api/core`. Prompt calls are serialized by the async
mutex. A separate `invoke('wait_for_idle')` can await settlement through the
cloned control while the prompt owns that mutex. Abort also uses the control.
In the supervised fixture, aborting a prompt lets a pending idle wait succeed
once the run settles. Closing the host rejects that wait as soon as shutdown
begins, even if the prompt still holds the session mutex.
Call `close().await` when the host can arrange asynchronous shutdown.
For a durable session, replace `in_memory()` with `open()` and a private
application-owned path outside the workspace exposed to tools, and manage
session lifecycle and reopen errors in the host.

This example registers no tools. If a host enables tools or extensions, it must
choose which frontend callers may invoke them and enforce its own workspace,
credential, and network policies. The SDK's session state is not a sandbox.
See [Tauri's state guide](https://v2.tauri.app/develop/state-management/) and
[command guide](https://v2.tauri.app/develop/calling-rust/).

### Host event subscriptions

Upstream Pi exposes a single `session.subscribe(listener)` callback. The
Rust SDK exposes bounded broadcast receivers. Subscribe before starting work.
`session.subscribe()` delivers committed records, run and retry notifications,
and text and reasoning deltas. Dedicated subscriptions cover
[run settlement](#run-settlement-events), [compaction](#compaction-events),
[branch-summary retries](#observe-branch-summary-retries),
[assistant content](#live-assistant-content),
[model tool calls](#live-model-tool-calls), [tool progress](#live-tool-results),
and [thinking level changes](#subscribe-to-effective-thinking-level-changes).
After lag, reconcile the transcript with committed journal state. Existing
receivers stay bound across registry reload. Subscribe again after replacing
the session. Request and record events may contain private context, so forward
only what the frontend needs.
[Upstream SDK events](https://github.com/earendil-works/pi/blob/67bc0815c9f733b2a75d0b877a02402e90ab1da4/packages/coding-agent/docs/sdk.md#subscribing-to-events)

### Extension event subscriptions

Call `session.has_extension_handlers("tool_execution_update")` to check
whether a registered extension opted into intermediate tool results.
`Registry::has_extension_handlers` also works before building a session.
Queries use exact, case-sensitive Pi event names and reflect the current
registry after registration or reload. They do not deliver an event, start
a model request or count host subscriptions such as `subscribe_tool_progress`.

Native capabilities can cover several events. For example, the tool
lifecycle flag covers start and end. Progress additionally requires
the update flag on the same extension. Unknown names and implicit legacy
callbacks without a subscription flag (`context`, `before_provider_request`)
return false. Use this information for display only. Keep all hook dispatch
and policy checks enabled, including legacy tool callbacks.

### Live tool results

Subscribe with `AgentSession::subscribe_tool_progress()` before starting work.
Direct prompts and runs started through cloned controls publish owned
`Arc<ToolProgressUpdate>` values with the tool call ID, name, argument preview,
partial result, and parent call ID for nested tools. The payload
keeps the result format supplied by the tool. Hosts can use it to update their
tool renderer while the call is running. Final results still arrive as
committed records on `AgentSession::subscribe()`.

Key rows by `operation_id` (`operationId` in Tauri JSON). It matches the
invocation and its committed `ToolStarted` and `ToolFinished` records.
A provider may reuse `tool_call_id` on a later turn. A nested tool receives
its own operation ID, which appears in the `ToolPlanned` invocation.
When consuming the progress and record streams at different speeds, ignore
buffered updates for an operation whose final result is already on screen.

The progress stream retains up to 32 updates per session. A slow subscription
reports `RecvError::Lagged` and can then continue with the retained updates.
Existing subscriptions continue across extension reload. Once close begins
teardown, or when the session is dropped, the progress stream closes after
buffered updates are drained. Regular subscribers receive `SessionEvent::Closed`
when teardown finishes. Progress is transient and reopening the journal cannot
replay it.

In Tauri, create the receiver while you have access to the managed session,
then release the state lock before reading the stream. An authorized frontend
can provide a `tauri::ipc::Channel<ToolProgressUpdate>` to a host command.
The forwarding task can send `update.as_ref().clone()` through that channel
after applying the host's disclosure policy. Arguments and partial results may
contain private data. Handle lag by resuming with the newest available updates
and reconcile the display with the final committed result. Stop forwarding
when the channel disconnects or the SDK receiver closes.

This is a Rust API in `pi-rs-core` and also compiles for `wasm32-unknown-unknown`.
The JavaScript browser SDK uses a separate `wasm-bindgen` wrapper around the core
session. Its prompt and resume methods return promises for completed answers,
and its current bindings do not expose this subscription.

## Set the input source

Use `InputSource::Interactive` for input typed into your native UI or
`InputSource::Rpc` for input received by an RPC host. The source is visible
to extension input hooks. Pass an empty image list for text-only input.

```rust,ignore
use pi_rs_core::InputSource;

// Keep this clone outside the host's session lock.
let control = session.controls();
let reply = session
    .prompt_with_source("Review this diagram", images, InputSource::Interactive)
    .await?;

// From a separate host task, these controls also work during an active prompt.
let steering_id = control
    .steer_with_source("Focus on the legend", Vec::new(), InputSource::Interactive)
    .await?;
let follow_up_id = control
    .follow_up_with_source("Summarize the findings", Vec::new(), InputSource::Rpc)
    .await?;
```

Existing prompt and queue methods use `InputSource::Extension`. A submission
within the session's callback scope also uses `Extension`. Active queue
submissions tell the hook whether the message is steering or a follow-up.
The source is hook metadata. The journal records the resulting input and its
attachments through the usual prompt and queue paths.

## Read the committed input queue

Use `control.queue_snapshot()` from a separate host command while a prompt
owns the session. The same synchronous call works while idle and inside an
extension callback. The snapshot includes IDs, text, images and both delivery
modes in the selected branch's journal order.

Inputs returned by `control.follow_up()` or `control.steer()` can still be
buffered in the control channel. Wait for their committed queue event when the
caller needs to see a specific input. A snapshot reads the latest published
journal state and emits no event. The owned `AgentSession::queue_snapshot()`
method reads the same state. If a host replaces the entire journal through a
raw guard, a concurrent read can still see the prior journal's publication
until the SDK next acquires the restored journal.
[Pi's queue accessors](https://github.com/earendil-works/pi/blob/8d3d0b452c1f4fabe4bdd277df1a5dc616523fc2/packages/coding-agent/src/core/agent-session.ts#L2657-L2680)

## Automatic retry controls

Keep a clone of `SessionControl` in a Tauri command or another host task to
read `retry_settings()`, `is_retrying()`, and `retry_attempt()` while a prompt
owns the session. `is_retrying()` describes the backoff wait.
`retry_attempt()` returns the one-based model-response retry number during
backoff and the subsequent request. It returns zero outside a response retry.
Use `SessionEvent::Retry` from
`AgentSession::subscribe()` to display the attempt number and result.

`set_auto_retry_enabled(enabled)` keeps the current retry count and delay
settings. It changes the decision to schedule later retries. Use
`abort_retry()` to cancel a backoff that is already in progress.

## Live session status

Keep a clone of `SessionControl` outside the managed session mutex. A separate
Tauri command can call `is_streaming()` and `is_idle()` while a prompt is
running. Streaming covers run preparation and continuation through settlement,
including tool work and retry backoff. Standalone compaction and tree navigation
make the session busy while streaming stays false. Clearing streaming status
before the settled hook lets a host observe the same lifecycle boundary as Pi.
Activity describes work started through the SDK. A separate `Agent` driven
directly against a journal has its own activity.

Use `SessionControl::wait_for_idle().await` when a host command needs to await
settlement. The SDK shares the completion signal among concurrent waiters. A
call that observes idle returns immediately, including during the settled hook.
A call that observes a busy run waits through its settled callbacks. A waiter
that starts during tree navigation also waits for a turn requested by the
`session_tree` hook. Dropping a waiter leaves the operation running. Cancelling or dropping the operation
releases its waiters. Closing the session reports a closed-session error to
pending waiters. A callback that tries to await its own busy operation receives
an error. This also applies to SDK-spawned callbacks and callbacks running in
a nested SDK session. Expired callback-scoped controls remain invalid.

A callback that awaits a prompt on a second owned session can run it in the
same task. The SDK keeps the run future on the heap to reduce stack use in
nested prompts.

## Run settlement events

Call `AgentSession::subscribe_run_settlement()` before starting work to receive
live `RunSettlement` notifications for this owned SDK session. This is the Rust
SDK's `agent_settled` event. Each notification carries a `run_id` that matches
`SessionEvent::RunStarted`. The `aborted` flag records a run-wide abort. For a
recorded run, `abort()` during `before_agent_start` can settle it with
`aborted: true` before model dispatch. Calling `abort_retry()` on its own stops
the retry wait and the prompt still returns `Error::Cancelled`. Its settlement
has `aborted: false`, as does an ordinary terminal failure.

Publication follows the run's terminal journal record and settled extension
callbacks. Automatic retries, compaction, and continuations inside a run share
one settlement. A settled callback can schedule a separate run. The first
settlement is published before that run starts, and the triggered run has its
own ID and settlement. A waiter registered while busy can remain pending until
both runs finish. During a temporary tree handoff, the SDK runs these triggers
on the branch where the hook queued them, using that branch's model and
restoring the selected branch after each run. The drain follows journal order.
If a hook queues A and B and A's settled hook queues C, the runs start in the
order A, B, C. If A was delivered and settles after an ordinary provider
reply failure, B and C still run in order. Pre-delivery failures, usage
settlement errors, and unresolved work stop the drain. A journal error
entering or restoring a handoff is returned to the caller. If the drain is
interrupted, reopening restores the selected branch and pending hook
triggers remain reachable from their owning branch.

After a run-wide abort, a trigger queued by a settled hook
stays in the journal for a later SDK operation. The current waiter is released
without starting that trigger. If a trigger itself is aborted before delivery,
startup can resume its original ID. Its settlement is deferred while that ID
stays pending, and the abort still releases idle waiters. Replaying a completed
run's saved reply with `run(None, run_id, ...)` or `resume()` emits no new
settlement, even when an extension queues a message for the next turn.
Retrying an interrupted replay also skips publication for the saved reply.
If its settled hook schedules a separate run, that run still drains on the
owning branch and publishes its own settlement. Processing a queued follow-up,
finishing an interrupted turn-end callback, or compacting a saved
answer still publishes a settlement. Reconciling an interrupted summary
also counts as work, even if the summary is skipped without a new model
request. Recovery may use a fresh run ID.

Use `SessionControl::wait_for_idle()`
to wait for the SDK operation, including standalone compaction or tree navigation.

A notification requires a run to reach its terminal boundary with its tool
operations resolved. A preparation error, unresolved work, or a dropped prompt
future can still release idle waiters. The existing `subscribe()` stream
continues to provide run records and diagnostics, including `RunEnded` and
`RunFailed`. The settlement stream retains up to 32 events, reports lag, and
closes with the session. Hosts that read both streams can correlate future
events by `run_id`.

## Compaction events

Keep a clone of `SessionControl` to read `is_compacting()` while a prompt,
manual compaction, or tree transition holds the journal. The check covers
manual and automatic compaction, including summary retries, and tree navigation
from preparation through the branch switch. It is available without an event
subscription. The status clears on completion, cancellation, or drop.
It clears before terminal manual compaction events and before the
completion callbacks for a tree transition.

Call `AgentSession::subscribe_compaction()` before running a prompt, resuming a
run, or calling a manual compaction method. It delivers transient
`CompactionEvent` values through a bounded broadcast channel. Slow subscribers
can detect lag, and the channel closes when the session closes.

`Started` identifies manual, threshold, or overflow compaction. `Ended`
reports a committed compaction record, estimated context size after compaction,
and optional details on success. The record includes the summary, retention
boundary, earlier context size, and usage when available. An unsuccessful end
carries the error or indicates cancellation. An overflow recovery can complete
with `will_retry` when the interrupted turn will be attempted again. A second
overflow after this recovery emits another failed end for the exhausted recovery.

Retryable summary responses follow the session retry settings and the remaining
request and output limits. The stream delivers `RetryScheduled` before backoff,
`RetryAttemptStarted` before the new attempt, and `RetryFinished` before the
compaction ends, including when backoff is cancelled. Dropping a running future
(for example, through a timeout) finishes any outstanding retry. Before the
compaction is committed, dropping the future emits an aborted end. After commit,
it emits the saved result even if a completion callback is still running.
Closing a session lets cloned controls deliver terminal compaction events before
the stream closes.

### Live assistant content

Subscribe with `AgentSession::subscribe_assistant_content()` before starting
a prompt, an image prompt, a run, or a run triggered by a cloned control.
The receiver yields owned `Arc<AssistantContentEvent>` values in provider
delivery order. Each carries the model request UUID and the provider's item
index. `AssistantContentUpdate` identifies text and reasoning starts, deltas,
and ends. Reasoning starts preserve the provider's redaction marker. If the
final reasoning content exceeds the response budget, the end event carries
the reasoning already delivered as deltas for that item.

Each model retry or subsequent turn has its own request UUID, even when the
provider reuses item indices. An interrupted attempt can leave an item without
an end event. Reconcile provisional display with the committed assistant
record. Legacy text or reasoning deltas without item metadata continue to
arrive through `AgentSession::subscribe()`. The item stream forwards provider
boundaries and excludes summary requests.

This subscription retains up to 64 events per session and reports
`RecvError::Lagged` to slow consumers. Session close or drop closes the
stream after buffered items are drained. Reopening a journal doesn't replay
the stream. Text and reasoning can contain private data. Native hosts can
forward the serializable events through their own IPC after applying their
disclosure policy. The Rust API compiles for wasm32. The JavaScript browser
wrapper continues to return completed prompt and resume results.

### Live model tool calls

Use `AgentSession::subscribe_model_tool_calls()` to receive serializable
`Arc<ModelToolCallEvent>` values. Subscribe before the prompt or control-triggered
run to see updates from the beginning. A receiver added during an attempt sees
future updates immediately, including deltas and ends for blocks already open.
Earlier events are not replayed. Correlate events by `(request_id, index)`.
The request UUID changes on retry. `index` preserves the provider's tool-block
index, which can be sparse or use a separate namespace from text and reasoning.
`contentIndex` gives the tool's position in the assistant content array,
including preceding text and reasoning blocks. Positions are assigned when a
block first appears, so interleaved calls keep their positions even if they
finish in a different order. Text, reasoning, and tool blocks share one position space. A hint that
collides with an occupied position gets a fresh position without moving
earlier blocks. Completion-only calls receive a position after
the observed blocks. For custom models that only stream unindexed text and
reasoning fragments, consecutive fragments of the same kind form one block
because that stream does not carry boundaries. A hint arriving in the middle of an adjacent
run identifies that block without allocating a second position.

An SDK session tracks positions from the beginning of each attempt, including
periods with zero receivers, because a receiver can join at any time. A direct
`Agent` run outside the SDK event scope omits this tracking. The tracker
compresses adjacent positions and legacy hints into runs and retains them until
the attempt ends. With arbitrary sparse hints, the number of runs can grow
linearly with the number of blocks, even for empty fragments. A later tool can
use any prior hint, and its exact position depends on whether that hint was
already occupied. The 64-event delivery buffer and the existing response,
indexed-item, and tool limits are independent of this layout history.

The following macOS arm64 measurements used a Rust 1.89 debug build and
`/usr/bin/time -l` to record peak process RSS. A custom model yielded empty
text fragments one at a time with position hints `i * 10`, then completed
with a short answer. Both executions ran without a tool-call subscriber.

| Empty sparse fragments | Direct `Agent` | SDK session |
| ---: | ---: | ---: |
| 1,000,000 | 13.6 MiB | 99.1 MiB |
| 5,000,000 | 12.9 MiB | 445.0 MiB |

- `Start { id, name }` reports the first fragment of the block. Its identity
  fields can be empty or partial.
- `Delta { id, name, arguments }` carries provider fragments. Empty fields
  indicate that the fragment supplied no update for that field. Identity from
  the first fragment appears in `Start` only, and any initial arguments arrive
  in the following `Delta`.
- `End { call }` carries the model's final `ToolCall`, including its raw
  arguments string. Use this string in place of concatenated fragments.
  Tool execution can subsequently validate or normalize the arguments.

Anthropic Messages, OpenAI Responses, Gemini, and Bedrock report finalized
blocks as their arguments become available. For models that only report final
calls with response completion, the SDK matches them by call ID and emits ends
then. A completion-only call gets a start and end at the first available index.
For missing or partial IDs, the SDK retains original indices only when the
pairs are fixed across maximum one-to-one matches that honor exact IDs.
Tied exact matches keep their candidate blocks available for other compatible
calls. Ambiguous calls receive
synthesized indices. Failures and cancellation can leave blocks open, and an
already-ended block can belong to a failed attempt.
Use committed records to confirm which response was accepted.

The subscription has its own 64-event buffer, reports `RecvError::Lagged` to
slow receivers, and closes on session close or drop. For bounded delivery, the
SDK limits observed blocks and the aggregate size of final tool-call payloads.
The regular SDK stream still receives legacy tool-call fragments. The existing
assistant-content and tool-progress subscriptions retain their event shapes and
buffers. Tauri hosts can forward these values over their own IPC after applying
their disclosure policy. The public `EnrichedModelEvent` variants are unchanged. Hosts that open a
provider detailed stream directly can opt in to boundaries with
`with_model_tool_call_boundaries` and inspect `tool_call_end_ref`.
The Rust API builds for wasm32. The JavaScript browser
wrapper exposes completed prompt and resume results.

## Extension-discovered resources

After session startup or an accepted registry reload, call
`AgentSession::start` to finish any pending startup hooks. Then invoke
`AgentSession::discover_extension_resources`. The SDK runs the registered hooks against the
active session's extension state and returns their proposed paths and source
identities. The host supplies the workspace and approval policy.

```rust,ignore
let reported = session.discover_extension_resources(&event).await?;
let discovered = resolve_extension_resources(&event, &reported, home.as_deref())?;
let approved = approve_discovered_resources(discovered.candidates);
let (snapshot, loaded) = factory.load_with_resource_provenance(
    &direct_grants,
    &direct_theme_directories,
    &approved,
)?;
```

Import `resolve_extension_resources` and the approval types from
`pi_rs_coding_agent::extension_resources`. Path resolution is lexical and fits
the approval step before any resource is opened. Each approved
`ExtensionResourceGrant` records a candidate and the file or directory
access the host selected. Review directory scans and symlink targets using
the same policy as direct grants.

`loaded` contains each successfully loaded skill, prompt template and theme
in that order, with the same order as the snapshot within each kind. Each
entry carries the loaded name and file path plus the host file or directory
grant, or the approved extension grant with its ID and any source path.
Exact-file grants come before directory scans. Within each kind and
access mode, host grants come first. The first grant that selects a path
supplies its origin. A skill skipped by the loader has no entry. An empty
template that loads successfully is included. Duplicate-name and validation
errors still reject the snapshot.

For a profile with prepared configured packages, use
`load_with_prepared_package_resource_provenance` to include loaded package
files in the same records. The package path-provenance APIs describe inputs
to the loaders and executable candidates.

Rebuild approvals from the current discovery result on reload. Prepare the
replacement snapshot off the UI thread. Under the app's session lock, confirm
the session and settings revision still match before applying the replacement
prompt and publishing the snapshot with its loaded-file records. A failed
resource load leaves the previous snapshot usable.

## Selected-branch Pi JSONL export

Use `AgentSession::export_branch_jsonl()` to get a UTF-8 JSONL string for the
committed selected branch. The Pi v3 header keeps the session ID and recorded
working directory, with `.` as the fallback for sessions without a directory.
The export includes entries before compaction and omits sibling branches,
undelivered inputs and private native extension-state checkpoints. A busy,
closed or managed session returns an error. The caller handles any display,
download or filesystem write. `AgentSession::export_jsonl(path)` remains the
complete native journal backup.

## Native HTML export

Use `pi_rs_coding_agent::session_html::export_agent_session(&session, &path)`
from the native host to export the selected branch. The host chooses the
destination, for example through a native save dialog in a Tauri command.
Both disk-backed and in-memory sessions use the CLI and RPC renderer. Export
is synchronous and reports a busy journal through the usual SDK error.

For a shared `Session`, `session_html::render(&journal)` returns the document
without filesystem access. Use `session_html::export(&journal, &path)` to
write it to a file.

Both file exporters atomically create a new destination whose parent
directory already exists. If the destination exists at publication, the
exporter returns an I/O error with kind `AlreadyExists`. On Unix, a directory
sync error after publication can leave the HTML in place.

Pi's SDK chooses a default output filename, supports a theme override, and
uses extension tool HTML renderers. The native SDK export requires an explicit
path and uses the Workbench's fixed style and built-in tool formatting. It
exports the journal's selected branch, with escaped Markdown and a restrictive
content security policy. Browser WASM hosts can request export from a native
backend. The HTML export API lives in native Workbench.
[Pinned Pi SDK export](https://github.com/earendil-works/pi/blob/db79712854e5154f48f10564c3f235abadfcefdc/packages/coding-agent/src/core/agent-session.ts#L4462-L4486)

## Browser WASM status

The standalone `pi-rs-tool-arguments` crate isolates complete tool-argument
parsing and incremental JSON previews from the native agent and its filesystem,
process, network, and randomness dependencies. Rust embeddings can depend on
this crate directly to build those values without depending on `pi-rs-core`.
The existing `pi_rs::parse_tool_arguments` export remains available, and
`pi_rs::StreamingJson` exposes the same preview parser used by the terminal
and RPC frontends. Preview values are not final tool validation: call
`parse_tool_arguments` on the complete input before executing a tool.

CI checks this isolated crate with `cargo check --locked -p
pi-rs-tool-arguments --target wasm32-unknown-unknown`, and its parser tests run
on native targets. This is a compile check for a library component; it does not
run the component in a browser or establish browser support for the SDK.

An experimental text-only browser host uses the same Rust `AgentSession`, a
Fetch gateway, and localStorage guarded by Web Locks. Its Chrome integration
checks execution, communication, cancellation, timeout, lock exclusion and
journal restoration and resumption of an interrupted run after page reload.
See [Browser SDK](browser-sdk.md) for build instructions, the gateway contract, storage semantics and limitations.
It does not yet provide native tools, extensions, provider adapters or the
complete SDK surface. The native Tauri fixture does not test this browser host.
