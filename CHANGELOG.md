# pi-rs changelog

## [0.1.1]

- Removed the CLI's default limits of 12 model requests and 8192 output tokens per run, which stopped runs with `execution budget exhausted`. `--max-requests` and `--output-budget` still apply when set.

## [0.1.0]

- Added a native coding agent with regular and fullscreen terminal modes.
- Added native MCP tool discovery, resource reads, and authentication.
- Added Codemode for calling tools and supported classification and image models from JavaScript.
