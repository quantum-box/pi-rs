# pi-rs extension pack

Rust ports of the example extensions in upstream Pi
(`packages/coding-agent/examples/extensions`). None is on by default. Select one
by the upstream file name:

```sh
pi --extension permission-gate --extension protected-paths
```

or list the names under `extensions` in `settings.json`.
`--disable-extension <name>` removes one again.

| Name | Behavior |
| --- | --- |
| `agy` | *(pi-rs extension; not in upstream Pi)* Delegates tasks to the official Google Antigravity CLI (`agy`) via the `agy` tool and `/agy` command (`/agy <prompt>`, `/agy models`, `/agy status`), using the signed-in Antigravity account (such as Google AI Pro/Ultra with Gemini 4 Neon, Carbon, Hydrogen, or Helium). |
| `claude-rules` | Lists the Markdown files in `.claude/rules/` in the system prompt, for the model to read as needed. |
| `confirm-destructive` | Asks before `/new`, `/resume` or `/fork` leaves the session. It asks on every resume, where Pi asks only after a message was sent. |
| `dirty-repo-guard` | Asks before those commands while `git status` shows uncommitted changes. Where no dialog can be shown, including RPC, the change is refused. |
| `git-checkpoint` | Offers to restore the tracked files as they were when a prompt started, when you fork from that prompt. What the restore replaces goes to `git stash list`. Pi drops its checkpoints when a run settles; here they last until the session, its settings or `/reload` replace the worker, and a fork starts without them. Untracked files are not kept. |
| `handoff` | `/handoff <goal>` writes a prompt that carries this conversation on, lets you edit it, and starts a new session with it in the editor. |
| `inline-bash` | Replaces `!{command}` in a prompt you send with the command's output. Text that other extensions submit is left alone, unlike in Pi. |
| `notify` | Sends a terminal desktop notification when the agent is waiting for input. |
| `permission-gate` | Asks before `bash` or `powershell` runs `rm -r`, `sudo`, or `chmod`/`chown` with `777`, or PowerShell deletes recursively. Without a UI the command is blocked. |
| `protected-paths` | Blocks `write` and `edit` on paths containing `.env`, `.git/` or `node_modules/`. A shell command can still change them. |
| `qna` | `/qna` puts the questions from the last reply into the editor. |
| `question` | A tool the model uses to ask one question with options or a written answer. |
| `questionnaire` | The same for several questions, asked one after another where Pi shows tabs. |
| `subagent` | A tool that runs tasks in separate `pi` processes, one at a time, in parallel, or as a chain. |
| `summarize` | `/summarize` shows a summary of the conversation. |

The questions before a session change are shown by the terminal. RPC and print
runs have no dialog there, so `confirm-destructive` lets the change through.

`/summarize`, `/handoff` and `/qna` ask the session's model through a separate
`pi` with no tools, so their request and answer stay out of the conversation. A
key passed only as `--api-key` is not handed on.

## Subagents

Agent definitions are Markdown files with `name`, `description` and optional
`tools` and `model` frontmatter, in `~/.pi-rs/agents/` or a project's
`.pi/agents/`. Copy the ones in [`agents/`](agents) to start:

```sh
mkdir -p ~/.pi-rs/agents && cp crates/extension-pack/agents/*.md ~/.pi-rs/agents/
pi --extension subagent
```

A child inherits the session's model, trust, tool limits, and
`permission-gate` and `protected-paths`. It has nobody to ask, so
`permission-gate` blocks dangerous commands there. Tool approvals from the
phone or an ACP editor do not reach inside it: approving `subagent` approves
what the agent does. Unlike
Pi, the model cannot skip the confirmation for untrusted project agents, and
without a UI they do not run. Pi's live per-agent progress view and usage
totals are not ported.

`permission-gate` and `protected-paths` are conveniences for a trusted
directory. Neither is a sandbox.

## Antigravity CLI (`agy`)

`agy` is an opt-in pi-rs extension (not present in upstream Pi) that registers
both an `agy` model provider (via `Extension::providers()`, mirroring upstream
Pi's `registerProvider()`) and the `/agy` command + `agy` delegation tool backed
by the unmodified official Google Antigravity CLI (`agy`) binary. Install `agy`
and sign in first:

```sh
curl -fsSL https://antigravity.google/cli/install.sh | bash
agy login
pi --extension agy --provider agy --model gemini-4-neon-high
```

When `--extension agy` (or `"agy"` in `settings.json` `extensions`) is active,
`agy` models appear in `/model` and `pi --list-models=agy`, and tool steps run
inside `agy` stream live into the TUI as `agy:<tool>` entries. In sessions using
another model, use `/agy <prompt>`, `/agy --model gemini-4-neon-high <prompt>`,
`/agy models`, `/agy status`, or let the session model invoke the `agy` tool
directly. Set `PI_AGY_BIN` to override the executable path when `agy` is not on
`PATH` or at `~/.local/bin/agy`.

Ported code follows upstream Pi, under the MIT license in `PI-LICENSE`.
