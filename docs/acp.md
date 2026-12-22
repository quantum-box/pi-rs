# ACP mode

`pi --mode acp` is a pi-rs extension. It implements an Agent Client Protocol
version 1 agent on stdio. Upstream Pi has no ACP mode.

Each ACP session starts one `pi --mode rpc` child of the same executable in the
session's `cwd`, with the arguments given to the ACP process. Prompts, tools,
models, skills, prompt templates and session files behave as they do over RPC.
RPC and the terminal interface are unchanged.

## Supported

| ACP | Behavior |
| --- | --- |
| `initialize` | Version 1. Images and embedded text resources; `resume` and `close` |
| `session/new` | Model and thinking level as config options, then the available commands |
| `session/resume` | Reopens the session file by its ID, without replaying history |
| `session/prompt` | Text, images, resource links and text resources |
| `session/update` | Reply and thinking text, tool calls with diffs and locations, context usage |
| `session/request_permission` | Allow once, always allow this tool in this session, or reject |
| `session/cancel` | Aborts the run; the prompt returns `cancelled` |
| `session/set_config_option` | Changes the session's model or thinking level |
| `session/close` | Stops the session child |

`read`, `grep`, `find` and `ls` run without asking. Every other tool asks,
including extension and MCP tools. A `--tool-timeout-secs` limit, when set, also
covers the time spent waiting for the answer. A session that receives no prompt
is deleted when the process exits, so client health checks do not fill the
session list.

## Not supported

- `session/load`, `session/list`, `session/fork` and history replay. Sessions
  started in the terminal cannot be picked up from an ACP client.
- `mcpServers` sent by the client are ignored. Configure MCP servers in pi-rs.
- Extension dialogs other than tool permission are cancelled. Notifications
  appear as reply text.
- Runs that an extension starts after its command has already returned are
  outside the prompt turn.
- Client file system and terminal methods are not used; tools run on the
  computer that runs pi-rs.
- `--continue`, `--resume`, `--session`, `--no-session`, `--fork`,
  `--session-id` and prompt arguments are rejected: the client chooses them.
