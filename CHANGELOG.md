# pi-rs changelog

## [Unreleased]

- Programs that show MCP Apps, such as pi-rs-tachyon on a phone, can now ask for the pages of MCP tool results with `PI_RS_MCP_APPS=1` and `pi mcp app`. Tools that a server keeps for its pages are no longer offered to the model.

## [0.1.4] - 2026-12-31

- HTTPS connections made by the `pi` command now offer the post-quantum hybrid key exchange X25519MLKEM768 first. Servers without it use the classical groups as before.
- Interactive startup now resolves the configured model scope from locally known catalogs and refreshes live provider catalogs in the background after the terminal is ready, cutting startup latency.

## [0.1.3] - 2026-12-31

- Releases are now prepared on the implementation branch and merged in the same pull request; the merged pull request is verified and tagged automatically.
- Added the `collapsedLines` setting to choose how many lines other collapsed tool output shows (default 5, clamped to 0-100). Collapsed hints use the configured `app.tools.expand` binding, and custom result renderers are capped while collapsed.

## [0.1.2] - 2026-12-30

- Moved phone access out of pi-rs into an extension with its own repository, [pi-rs-tachyon](https://github.com/quantum-box/pi-rs-tachyon). `pi remote` is now `pi-remote`, and `--no-remote` and the `remote` setting are gone. Paired phones stay paired.
- Choice dialogs now show the whole question and stop at the first and last option, matching pi. When the window is too small, they say that part is hidden.
- Native extensions can now run beside an open terminal session, send messages to it, stop it and change its model, as upstream extensions do with `pi.sendUserMessage`, `ctx.abort` and `pi.setModel`.
- Added `summarize`, `handoff` and `qna` to the extension pack. Native extensions can now provide commands that read the conversation and take their time, and ask the terminal to start a new session.
- Added `confirm-destructive`, `dirty-repo-guard` and `git-checkpoint` to the extension pack. Native extensions can now open dialogs in the terminal before a session is replaced or forked.
- Fixed `/fork`, `/clone` and RPC `fork` failing with `cannot lock journal` when an extension watches session changes.
- Added `subagent` to the extension pack, with `scout`, `planner`, `reviewer` and `worker` agent definitions.
- Added `claude-rules` and `inline-bash` to the extension pack.
- Added `question`, `questionnaire` and `notify` to the extension pack, ports of pi's example extensions.
- Added `permission-gate` and `protected-paths`, ports of pi's example extensions, selected with `--extension <name>`. Native extension hooks that run before a tool call can now open dialogs in the terminal and RPC.
- Fixed runs on Chat Completions, Anthropic Messages and Bedrock models ending with `Model request failed` when a reply reached the output limit inside a tool call. The call is not run, and the model can request it again.
- Made collapsed tool output smaller, matching pi: `read` hides file contents, `bash` shows the last 5 screen rows and `!` commands the last 20. `grep` shows 15 lines, `find` and `ls` 20. Press Ctrl+O to expand.
- Fixed stderr logs from stdio MCP servers appearing as `Error ›` lines in the transcript. When a server fails to connect, the end of its stderr is written to `mcp.log`.
- Added the build commit to `pi --version` in development builds and automated version updates and Git tags for releases.
- Fixed RPC `prompt` rejecting an extension command with `cannot prepare model image` when an attached image could not be decoded and the selected model resizes images. Commands are now matched before images are prepared.
- Fixed blank lines after quotes, lists and other blocks disappearing for single frames when a terminal redraw ran long, which made the transcript jump.

## [0.1.1]

- Removed the CLI's default limits of 12 model requests and 8192 output tokens per run, which stopped runs with `execution budget exhausted`. `--max-requests` and `--output-budget` still apply when set.

## [0.1.0]

- Added a native coding agent with regular and fullscreen terminal modes.
- Added native MCP tool discovery, resource reads, and authentication.
- Added Codemode for calling tools and supported classification and image models from JavaScript.
