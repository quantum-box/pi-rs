# Upstream pi compatibility

- Treat the upstream pi coding agent at https://github.com/earendil-works/pi as
  the reference for user-facing behavior, including the TUI, commands, and
  configuration. Prefer matching its current behavior when implementing or
  changing corresponding features.
- Before changing an upstream-compatible feature, including a bug fix or a small
  fix, first check how the upstream implementation or documentation does it and
  behaves instead of assuming how it works. For TUI changes, compare the actual
  message rendering and theme behavior as well.
- When asked how upstream pi behaves (e.g. "how does upstream pi do X?"),
  proactively check the upstream implementation or documentation first instead
  of answering from memory or assumption. Fetch the current upstream source
  (e.g. via `gh api` / raw GitHub) or docs, cite the files checked, and say
  explicitly if upstream has no corresponding feature. Do not guess upstream
  behavior.
- Record in the pull request description which upstream files or behavior were
  checked. If upstream has no corresponding feature, say so.
- Preserve intentional pi-rs extensions and documented differences. When
  matching upstream would conflict with an explicit user request or an existing
  pi-rs requirement, follow that requirement and explain the difference.
- Cover compatibility changes with relevant tests and update the parity
  documentation when the supported behavior or an intentional difference changes.
