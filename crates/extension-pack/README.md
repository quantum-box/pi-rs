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
| `permission-gate` | Asks before `bash` or `powershell` runs `rm -r`, `sudo`, or `chmod`/`chown` with `777`, or PowerShell deletes recursively. Without a UI the command is blocked. |
| `protected-paths` | Blocks `write` and `edit` on paths containing `.env`, `.git/` or `node_modules/`. A shell command can still change them. |

Both are conveniences for a trusted directory. Neither is a sandbox.

Ported code follows upstream Pi, under the MIT license in `PI-LICENSE`.
