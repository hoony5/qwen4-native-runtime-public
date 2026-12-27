# Build contract

The historical pinned SM86 release was built on Windows x64. The distinct public bootstrap preview uses Rust 1.94.1 x86_64-pc-windows-msvc and the upstream fallback engine. Install the preview from Releases rather than rebuilding the engine.

- Rust: 1.100.1 x86_64-pc-windows-gnu; use matching LLVM-MinGW and dlltool. Exact Cargo dependencies are locked. From runtime/, run the supplied Build.ps1 with explicit Cargo and DllTool paths.
- CUDA: CUDA Toolkit 13.0.3, VS 2022 MSVC 19.44, CMake, Ninja. Run scripts/Build-Engine.cmd from an initialized x64 VS tools environment with CUDA_PATH set. Supply a clean complete PolyStrata worktree at the pinned commit and a fresh build directory. The script applies the tracked patch and builds strata-poly for sm86-real. Do not overwrite the production engine.
- Exact public prebuilt dependencies and model file identities are in release/portable/provenance.json, model-manifest.json, bin/BUILD.json and runtime-manifest.json. The model files are downloaded separately from the pinned HF revision. A complete package needs the matching native executable, engine binaries and CUDA DLLs; Git checkout alone is not runnable.
- For the original verified binaries use an approved release channel. For a new build, generate a new runtime manifest only after actual package testing; do not rewrite expected hashes to hide mismatches. Never treat a rebuild as byte-identical without verification.
- Existing private state, production JSON, cache and secrets deliberately excluded. Generate fresh install state using the launcher. The portable templates assume a complete verified package at their root.

## Build the native components from source

Use a fresh output directory, not an existing installation. These are developer
build steps, not an end-user installer.

1. Install the pinned Rust Windows GNU toolchain and matching LLVM-MinGW, CUDA
   Toolkit, Visual Studio x64 C++ tools, CMake, Ninja, and Git (versions above).
2. From PowerShell in this repository, ensure the actual cargo.exe and
   dlltool.exe are on PATH. Build the launcher:

   ~~~powershell
   $cargo = (Get-Command cargo.exe -ErrorAction Stop).Source
   $dlltool = (Get-Command dlltool.exe -ErrorAction Stop).Source
   rustc --version
   & .\runtime\Build.ps1 -Cargo $cargo -DllTool $dlltool
   ~~~

   The output is runtime/target/release/qwen-runtime.exe for the active default
   toolchain; if Cargo is configured with an explicit target, locate it below
   the target-specific release directory instead. Use the pinned GNU toolchain.

3. In an x64 Visual Studio developer shell, with CUDA_PATH, Git, CMake and Ninja
   available, obtain the exact engine source in a separate clean worktree:

   ~~~powershell
   git clone --recurse-submodules https://github.com/simplexai-labs/PolyStrata.git ..\PolyStrata-source
   git -C ..\PolyStrata-source checkout --detach 461eeedf3863208539302fe731624cfc2dbfd16e
   git -C ..\PolyStrata-source submodule update --init --recursive
   .\scripts\Build-Engine.cmd ..\PolyStrata-source ..\PolyStrata-sm86-build
   ~~~

   The build applies the tracked advanced-sampling and language-policy patches.
   Do not pass the research-only canonical rollback flags for the baseline build.
   The output is a new SM86 executable, not proof of the old release SHA-256.

4. For a runnable kit, also obtain the compatible vision executable, CUDA
   runtime libraries and (if supporting non-SM86 hardware) a compatible fallback
   engine from approved sources; preserve redistribution notices. The public
   source does not supply these binaries. Copy the portable command/config
   templates and tokenizer into the kit layout below. Obtain the exact upstream UI
   asset set using the retrieval command below. The model
   manifest is the independent pinned model identity; leave it unchanged.

   ~~~text
   <kit>/
     qwen-runtime.exe
     Setup.cmd  Verify.cmd  VerifyLong.cmd  Run.cmd
     config.template.json  model-manifest.json
     runtime-manifest.json
     bin/strata-poly.exe  bin/strata-poly-sm86.exe
     bin/strata-vision.exe  bin/<matching CUDA DLLs>
     tokenizer/  llama-ui/  licenses/
   ~~~

   Retrieve the UI into a new kit directory (Windows PowerShell):

   ~~~powershell
   .\scripts\Get-WebAssets.ps1 -Destination "C:\QwenKit\llama-ui"
   ~~~

   The script validates the official release archive SHA-256 and every required
   asset against the 287-entry historical route manifest. It does not install
   or start an engine.

   The tracked historical runtime manifest describes a different, complete
   artifact, including metadata and source files; copying it unchanged onto a
   rebuild will correctly fail integrity verification. Prepare a new manifest
   for the assembled kit, identifying the new build and its files, and qualify
   that exact kit with setup, actual inference and long-context checks before
   distributing it. Never replace the historical manifest or claim the rebuild
   matches the historical binary. Until a qualified complete package is
   published, users cannot install merely by cloning the repository.

## Python boundary

The native portable manifest contains no Python files. Run.cmd, Verify.cmd,
VerifyLong.cmd and the instance launcher use the Rust native backend; Python
is not required for these entry points. The explicit legacy run/verify
commands retain the old Python handoff for compatibility, not as an automatic
fallback. Do not bundle it into a new native-only package. Python-based historical screening tools are outside this source snapshot.

## Actual runtime verification

First verify all package files with qwen-runtime.exe check, then run Setup.cmd. It checks the fixed model files and hardware and creates private state outside the kit. Run Verify.cmd for actual local inference. Long tests are separate GPU-intensive work; maintain existing 78/80/85 C thermal protection. Do not run two loaded engines at once.

## Source provenance

PolyStrata source commit: 461eeedf3863208539302fe731624cfc2dbfd16e. The original fallback release is distinct; its build ID is 12b1aa6eb62bc3af. Do not substitute it for the patched source commit. The advanced patch includes actual sampler trace. It is not a claim of exact llama.cpp sampler equivalence.

Engine upstream MIT; llama.cpp UI upstream MIT; model tokenizer/data Apache-2.0 per pinned model repository. Preserve upstream and dependency notices when redistributing build outputs. Upstream source and lockfiles remain available at the pins in release/pinned-release.json.
