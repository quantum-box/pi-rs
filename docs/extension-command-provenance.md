# Extension command provenance

`Registry::registered_commands` reports whether each command's owner is an
in-process built-in, an inline extension, or a file-backed extension. In-process
extensions default to inline. Host-supplied built-ins opt in through
`Extension::source_is_builtin`. A declared `command_source` path takes
precedence and produces file-backed provenance.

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
`prepare_configured_packages_with_home`. After read approval, preparation
applies exact manifest `+~/...` restores to declared executable files within
the approved source root and honors force exclusions. The installation
receipt keeps its original candidates. `prepare_configured_packages` uses
the receipt candidates as before. Both APIs pass the prepared candidate list
to discovery, where even an empty list is authoritative.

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
