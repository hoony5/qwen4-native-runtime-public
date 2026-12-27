# Working with this repository

This is a Windows x64 local model provider, not a standalone inference engine.
PolyStrata is the engine; Rust owns the launcher, gateway, cache and admission.

## Use it

- Read [README.md](README.md) and [docs/BUILD.md](docs/BUILD.md). Download the [bootstrap ZIP and SHA-256](https://github.com/hoony5/qwen4-native-runtime-public/releases/tag/v0.1.0-fallback-preview) from Releases, verify the ZIP using Get-FileHash -Algorithm SHA256, extract it, run Install.cmd then Verify.cmd and Run.cmd. The checkout itself is source.
- With a complete kit running, use the local OpenAI-compatible base URL
  `http://127.0.0.1:8090/v1` and discover model IDs via `GET /v1/models`.
- Use `Qwen4-35B-A3B-Single` for one model call. Start with
  [examples/chat.json](examples/chat.json).
- See [docs/AGENT-INTEGRATION.md](docs/AGENT-INTEGRATION.md) for tools and
  protocol limits. For MCP, register the extracted qwen-mcp.exe as a stdio server; do not use the HTTP URL as an MCP endpoint.

## Change it

- Preserve engine/model pins, verified defaults and integrity manifests.
- Do not publish a rebuilt binary under an old artifact hash.
- Keep the default listener on loopback; never commit local state, credentials,
  weights, executables or private prompts.
- Run focused tests and record real results. A 128K configuration is not
  evidence of a 128K input test.
- No GitHub Actions workflows; use local build and verification commands.

The native build entry is `runtime/Build.ps1`. The SM86 engine build entry is
`scripts/Build-Engine.cmd`. Both need the toolchains specified in the build guide.
