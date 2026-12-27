# Qwen4 Native Runtime

I built this to run Qwen4-35B-A3B locally on an RTX 3060 Ti (8 GB VRAM).
It uses [PolyStrata](https://github.com/simplexai-labs/PolyStrata) for inference
and a Rust process for the launcher, local API, caching and GPU admission.

The engine keeps active experts on the GPU, uses RAM for other experts, and
reuses prompt prefixes from SSD. The default configuration is 128K context,
MTP window 3 and BasinKV INT8. There is no Python runtime dependency.

## Install

Download the Windows x64 bootstrap ZIP from [Releases](https://github.com/hoony5/qwen4-native-runtime-public/releases). The installer fetches the pinned upstream engine, CUDA DLLs, UI and model, then verifies their identities. This public build uses the previously tested fallback engine, not the unavailable patched SM86 binary. For source builds, see [the build guide](docs/BUILD.md).

Reference hardware:

| Component | Requirement |
| --- | --- |
| OS | Windows x64 |
| GPU | NVIDIA RTX 3060 Ti / RTX 3070 (SM86, 8 GiB VRAM) |
| RAM | 32 GB baseline; recent tests used 64 GiB |
| Disk | 33 GB for model files, plus binaries and SSD cache |

See [hardware profiles](docs/HARDWARE-PROFILES.md) for other configurations.

Extract the ZIP into a new directory and open PowerShell there:

~~~powershell
.\Install.cmd
.\Verify.cmd
.\Run.cmd
~~~

Install downloads and verifies the dependencies and model. If you already have
the exact model, use `.\Install.cmd -Models "D:\Models\Qwen4" -ExistingModels` instead.
Verify runs actual inference. Run starts the local server at
http://127.0.0.1:8090. Stop it with Ctrl+C.

For a separate long-context test, use `.\VerifyLong.cmd`. Do not run
another loaded engine alongside it.

## Use from an agent

The runtime is a local model provider. Point an OpenAI-compatible agent at:

| Setting | Value |
| --- | --- |
| Base URL | `http://127.0.0.1:8090/v1` |
| Model | `Qwen4-35B-A3B-Single` |
| Authentication | No secret required on loopback |

From the source repository, with the server running:

~~~powershell
curl.exe -fsS http://127.0.0.1:8090/v1/models
curl.exe -fsS http://127.0.0.1:8090/v1/chat/completions -H "Content-Type: application/json" --data-binary "@examples/chat.json"
~~~

The gateway also implements parts of the Anthropic Messages and OpenAI
Responses APIs. It accepts function tools, but the agent executes them.
For MCP clients, the ZIP also includes `qwen-mcp.exe`, a separate stdio server providing health, model discovery and text inference. Start the local gateway first; configure the MCP client to launch the executable with no arguments. Do not configure the HTTP model URL as an MCP endpoint.

See [agent integration](docs/AGENT-INTEGRATION.md) for example requests,
tool calls, streaming and limitations. [AGENTS.md](AGENTS.md) is the
short entry point for coding agents working with this repository.

Keep the unauthenticated gateway on loopback. Do not expose it directly
to the internet.

## Configuration

| Setting | Default |
| --- | --- |
| Model | Qwen4-35B-A3B UD-IQ4_XS |
| Context | 131,072 tokens |
| Expert placement | Dynamic; 10,240 MiB host expert budget |
| MTP window | 3 |
| BasinKV | INT8 / Quest / resident 2,048 / cap 8 |
| Cache | RAM conversation cache and SSD prefix cache |

The [config template](release/portable/config.template.json) is the baseline.
Engine and model revisions are pinned separately in
[release/pinned-release.json](release/pinned-release.json). A rebuild is
not the same binary until its hash is verified.

## Measurements

| Test | Result |
| --- | --- |
| Earlier SM86 release | 130,721 input tokens; 129,024 reused; exact answer |
| RTX 3060 Ti screening | 151 requests; no alternative configuration qualified |
| Fallback engine, 128K configured | 102,207 actual input tokens; 2/2 long checks for each configuration |
| Fixed vs dynamic experts | 157.938 vs 144.303 active seconds; fixed was slower |

These are historical measurements, not a fresh regression test of the
latest pinned SM86 executable. The fixed/dynamic comparison used a
historical baseline, and the 102,207-token run was not a full 128K input
or multi-hour soak. DFlash, fixed expert placement and aggressive culling
remain experimental rather than defaults.

Raw aggregate results: [release evidence](verification/release-evidence.json),
[screening summary](verification/screening-summary-20261226.json).

## Source layout

- `runtime/` - Rust launcher, gateway and native IPC.
- `engine/` - upstream patches and independent verification fixtures.
- `release/` - model, engine and hardware manifests.
- `scripts/` - engine build and official UI asset retrieval.
- `verification/` - measured results.

## License

[MIT](LICENSE) for original project code. Upstream components retain their
respective licenses; see [NOTICE.md](NOTICE.md). Model weights, engine
executables and CUDA libraries are not distributed here. This is an
independent project, not an official Qwen or PolyStrata distribution.
