# Qwen4 Native Runtime

**Run large local MoE models on a consumer GPU without replacing the inference engine.**

A Rust-first Windows runtime and local API gateway around a pinned [PolyStrata](https://github.com/simplexai-labs/PolyStrata) engine. The reference configuration targets Qwen4-35B-A3B UD-IQ4_XS on an NVIDIA RTX 3060 Ti-class 8 GiB GPU with system RAM and SSD-backed caching.

This is an independent project, not an official Qwen or PolyStrata distribution.

## What makes it useful

- **Memory hierarchy, not another inference engine.** GPU-resident experts, dynamic host-RAM expert placement, and SSD prefix caching cooperate with the upstream engine.
- **Long-context operation.** 131,072-token context configuration, BasinKV INT8 with Quest indexing, prefix reuse, controlled GPU admission, and thermal protections.
- **Native path.** Rust launcher, gateway and IPC; no Python interpreter needed for native setup, verification or inference.
- **Local-first API.** OpenAI- and Anthropic-compatible local endpoints, streaming, and a browser client in a complete portable kit. Network access is loopback-only by default.
- **Evidence over tuning folklore.** Version-pinned model/engine, integrity manifests, independently checked answers, and recorded negative experimental results.

## Quick start (Windows x64)

### 1. Check your machine

| | Reference / baseline |
| --- | --- |
| GPU | NVIDIA RTX 3060 Ti / RTX 3070, 8 GiB VRAM (SM86) |
| RAM | 32 GB baseline admission; reference screening used 64 GiB |
| Disk | About 33 GB for pinned model files alone; allow additional space for downloads, binaries and SSD cache |
| Software | NVIDIA driver compatible with the packaged CUDA libraries; no Python needed for native runtime |

Other GPUs and memory profiles are configurable, but are **not** all qualified. See [hardware profiles](docs/HARDWARE-PROFILES.md). Close other GPU-heavy applications before setup or verification.

### 2. Obtain a complete portable kit

The intended distribution is a portable Windows x64 archive with the runtime executable, engine, CUDA dependencies, UI, tokenizer and SHA-256 manifests. **A Git checkout is source only, not an installable package.**

**Source-only preview:** no public prebuilt kit is currently published. Do not download an unrelated engine or change manifest hashes to force installation. If building locally, follow the [source build and package contract](docs/BUILD.md).

### 3. Set up, verify, run

Once a complete trusted kit is extracted, open PowerShell in its directory:

~~~powershell
.\qwen-runtime.exe check . .\runtime-manifest.json
.\Setup.cmd --download
.\Verify.cmd
.\Run.cmd
~~~

- Setup downloads the pinned GGUF model files (resumable), checks hashes and hardware, and creates a separate writable state directory.
- If you already have the exact model files, use `.\Setup.cmd "D:\Models\Qwen4"` instead; it verifies them without downloading.
- Verify performs real local inference and checks the native protocol, not just process startup.
- Run starts the local gateway. Open http://127.0.0.1:8090 in your browser. Stop with Ctrl+C.
- Explicit long-context verification is `.\VerifyLong.cmd`. It is GPU-intensive; do not launch another loaded engine at the same time.

### 4. Use the local API

From a second PowerShell terminal, while Run is active:

~~~powershell
Invoke-RestMethod http://127.0.0.1:8090/v1/models
$body = @{
  model = 'Qwen4-35B-A3B-Single'
  messages = @(@{ role = 'user'; content = 'What is 19 + 23?' })
  stream = $false
  temperature = 0
  max_tokens = 128
} | ConvertTo-Json -Depth 5
Invoke-RestMethod http://127.0.0.1:8090/v1/chat/completions `
  -Method Post -ContentType 'application/json' -Body $body
~~~

Do not expose the unauthenticated native gateway directly to the internet. This initial source snapshot documents local operation only.

## Default configuration

| Component | Default |
| --- | --- |
| Model | Qwen4-35B-A3B UD-IQ4_XS |
| Engine | PolyStrata, independently pinned source and binary |
| Context window | 131,072 tokens |
| Speculation | MTP window 3 |
| Experts | Dynamic placement; 10,240 MiB host expert budget in baseline profile |
| BasinKV | INT8, Quest, resident 2,048, cap 8 |
| Cache | RAM conversation cache and identity-scoped SSD prefix cache |

The defaults are a conservative baseline, not a universal optimum. See [configuration template](release/portable/config.template.json) and [hardware profiles](docs/HARDWARE-PROFILES.md).

## What has actually been measured

| Evidence | Result / limitation |
| --- | --- |
| Earlier SM86 release | 130,721-token input, 129,024 prefix tokens reused, exact answer; historical release evidence, not a fresh test of current HEAD |
| Recent RTX 3060 Ti screening | 151 requests on the existing fallback engine; no experimental configuration qualified for promotion |
| 128K configured fallback-engine comparison | 102,207 actual input tokens; baseline and fixed-expert candidate each 2/2 long oracle checks; candidate was slower (157.938 vs 144.303 active seconds) |
| Current pinned SM86 regression | Not executed in the latest screening; exact pinned binary unavailable on the test host |

Results are workload-specific. The fallback comparison used a historical baseline, not a randomized concurrent trial. The 102,207-token input is not a full 131,072-token input or multi-hour soak. Fixed Expert Cache, aggressive culling, cold Q2, DFlash and other experimental settings are not enabled on the strength of these results.

Reproduction and limitations: [release evidence](verification/release-evidence.json) and [recent screening summary](verification/screening-summary-20261226.json).

## Architecture

~~~text
Local client / browser
        |
Rust API gateway (streaming, admission, SSD prefix cache)
        |
Native IPC / Rust launcher
        |
Pinned PolyStrata engine (GPU + RAM experts, BasinKV, MTP)
        |
Local GGUF weights / tokenizer
~~~

| Path | Purpose |
| --- | --- |
| runtime/ | Native Rust runtime, gateway, tokenizer, launch and verification |
| engine/ | Upstream patches, independent probes and test fixtures |
| release/ | Pinned manifests, portable templates and hardware profiles |
| web/snapshot/ | Integrity manifest for the upstream browser assets |
| scripts/, verification/ | Reproduction tools and measured evidence |
| licenses/ | Upstream notices and model license |

## Development and provenance

This initial open-source release focuses on the native runtime. Host-specific deployments, private operational records and optional companion/web-host integrations are excluded.

See [build instructions](docs/BUILD.md) and [pinned release](release/pinned-release.json). Source and binary identities are independent: a rebuild is a new artifact, not automatically the historical pinned executable.

For contributions, include a minimal reproducible case and identify the hardware, source revision, engine hash and actual context length for performance claims. Preserve the upstream engine and avoid changing unrelated defaults. Report security concerns privately; do not post credentials, live configurations or private conversation logs in issues.

## License and third-party software

See [licenses/](licenses/) for upstream PolyStrata and llama.cpp MIT notices and the pinned model's Apache-2.0 license. Model weights and executable dependencies are not included in Git. Original project code is [MIT licensed](LICENSE). Third-party materials retain their own licenses; see [NOTICE.md](NOTICE.md). The compiled browser UI is fetched directly from the pinned upstream release, rather than bundled in Git.
