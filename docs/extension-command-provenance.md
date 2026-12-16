# Extension command provenance

`Registry::registered_commands` reports whether each command's owner is an
in-process built-in, an inline extension, or a file-backed extension. In-process
extensions default to inline. Host-supplied built-ins opt in through
`Extension::source_is_builtin`. A declared `command_source` path takes
precedence and produces file-backed provenance.

## Embedding the native workbench

A standalone Cargo project that depends on `pi-rs-workbench` by path needs
the two vendored `reqwest` patches in its own workspace root. Cargo does
not inherit patches from a path dependency. For a Tauri host whose Rust
workspace and the pi-rs checkout are sibling directories, use the following
entries. Adjust the paths relative to the manifest containing each entry.

```toml
# In the host crate
[dependencies]
pi-rs-workbench = { path = "../pi-rs/crates/workbench" }

# In the host workspace root
[patch.crates-io]
reqwest-012 = { package = "reqwest", path = "../pi-rs/vendor/reqwest-0.12.28" }
reqwest-013 = { package = "reqwest", path = "../pi-rs/vendor/reqwest-0.13.5" }
```

Keep the patch versions in sync with the checked-out pi-rs `Cargo.toml`.
Verify that the host lockfile selects both local versions with `cargo tree`.
The workbench uses the vendored HTTP client's `observe_post_status` hook.

## Configured commands

For native SDK hosts, pass the same settings layers used to plan the packages
to `ResourceFactory::load_with_prepared_package_command_origins`. It records
the declaration that selected each executable, including a project delta that
selects an executable from its user base. After approving candidates, compose
the registry with `NativeExtensionLoader::load_with_package_origins` using the
snapshot's `extension_command_origins`. Stage both from the same settings
revision when reloading.

`AgentSession::registered_commands_with_source_info` reports the same commands
and collision-resolved names as `registered_commands`. For configured package
commands, its `sourceInfo` has the same fields as RPC `get_commands`.
The `source` identifies the winning settings declaration, `scope` is `user` or
`project`, `origin` is `package`, and `path` is the executable path. Git URL userinfo is redacted for
display. The SDK catalog follows the registry installed at reload acceptance.
When an enabled package and a top-level entry use the same resolved path spelling,
the executable takes its place in package order after top-level extensions.
RPC reports the package declaration's source and scope. Native manifests order
a package's selected executables by their first matching source, with path order
within each glob. As in Pi, visible glob matches establish source positions and
explicit paths can establish a position for a hidden executable. With an
autoloaded package-level `extensions` filter, manifest entries excluded by `!`
and restored by `+` move to the end in their original relative order. For this
ordering, an exclusion glob must explicitly match the leading dot of a hidden
path component. Pi's `+` matches a literal relative or absolute path. Native
manifests also support executable stems. Ordering is applied after native
candidate selection. The SDK expands home-relative ordering patterns using the
home supplied by its host. Default package loading keeps restored executables at
their source positions. Packages configured with `autoload: false` retain their
settings rule order.

For installed local packages, SDK hosts can pass an explicit home to
`prepare_configured_packages_with_home`. After read approval, home-relative
`!` rules can remove existing candidates. Exact `+~/...` rules can restore
declared executable files, and exact `-` rules take final precedence.
Matching uses both the installed root and the approved source spelling for
each declaration. File reads use the installed root. The approval callback
and `prepare_configured_packages` use the original receipt candidates.
Discovery uses the prepared candidate list, including an authoritative empty
list.

For relative entries and auto-discovered extensions, RPC preserves a symlinked
settings directory's spelling when the normalized path resolves to the loaded
executable. It falls back to the load path's spelling if that path is missing
or resolves elsewhere.
A top-level entry using a different symlink to the executable can win through
settings or discovery and keep its own position, source and scope. An explicit
`-e` keeps its CLI load position and inherits the winning declaration's source and
scope when the path spelling matches. A different spelling reports `cli` with
`temporary` scope. Each executable is loaded once.

The RPC catalog uses Pi-style `builtin:<id>` and `<inline:<id>>` synthetic paths
for built-in and inline extensions. Inline sources use temporary scope and
built-ins use the host's existing user default. File-backed commands loaded
with only a path retain the host's scope and package heuristics in RPC.
