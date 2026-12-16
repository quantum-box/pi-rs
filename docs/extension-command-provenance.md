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
When an enabled package and an explicit `-e` path resolve to the same executable,
RPC retains the package declaration's source and scope and loads it once in its
CLI position. A top-level extension selected through settings or discovery
keeps its own source and scope when it takes precedence over a package match.

The RPC catalog uses Pi-style `builtin:<id>` and `<inline:<id>>` synthetic paths
for built-in and inline extensions. Inline sources use temporary scope and
built-ins use the host's existing user default. File-backed commands loaded
with only a path retain the host's scope and package heuristics in RPC.
