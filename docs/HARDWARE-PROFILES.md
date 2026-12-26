# Hardware profiles for the native Qwen4 runner

Hardware settings are separate from model/provider, reasoning effort and
managed output budget. Queue capacity counts waiting requests, not parallel
models.

## Select a machine profile

The portable native launcher reads hardware-profile.json from its existing
writable state directory (normally Qwen4-Native-Win64-128K.state, next to
the immutable kit). The file is optional. When absent, the existing 8 GiB
VRAM / 32 GB RAM admission, engine args and default cache remain unchanged.

Files under release/hardware-profiles are credential-free examples, outside
the old pinned runtime manifest. Use them with a rebuilt compatible launcher.

| File | Context | Expert RAM | RAM conversation cache | Status |
|---|---:|---:|---:|---|
| rtx3070-8g-32g.json | 131072 | 10240 MiB | 3072 MiB / 8 slots | Existing baseline settings |
| rtx3070-8g-32g-32k.example.json | 32768 | 10240 MiB | 3072 MiB / 8 slots | Candidate smaller context |
| rtx3090-24g-64g.example.json | 131072 | 20480 MiB | 6144 MiB / 8 slots | Candidate higher memory budget |

The 24 GiB example requires at least 60 GiB OS-visible and 28 GiB available
RAM, 24 GiB total and 22000 MiB free VRAM. A 3090 with 32 GB RAM does not meet
that example. Use the 8 GiB baseline if it meets the machine's resources.
These examples are not measured optima or new cross-machine qualification.

Example, from PowerShell with $kit and $state set to the installed kit and
its writable state directory:

~~~powershell
Copy-Item .\release\hardware-profiles\rtx3090-24g-64g.example.json "$state\hardware-profile.json"
& "$kit\qwen-runtime.exe" hardware-profile "$state\hardware-profile.json"
& "$kit\qwen-runtime.exe" hardware-profile "$state\hardware-profile.json" --check-host
& "$kit\qwen-runtime.exe" run-native $state 8090 18090
~~~

Setup/Run.cmd continue to use the existing state directory. Stop the current
instance before switching profiles. The validation command never loads a
model; --check-host additionally reads GPU/driver/RAM counters.

For arbitrary installation paths, separate cache/log disks, custom ports
and private/VPN/protected remote access, use the instance launcher described
in the instance-profile CLI (advanced deployment documentation is not included in this candidate).

## Editable fields

- minimum: installed/available RAM and VRAM floors in MiB, NVIDIA driver
  major version. These are startup admission floors, not allocations.
- engine: context_tokens, vram_reserve_mib, ram_experts_mib,
  prompt_checkpoints, conversation_cache_mib, conversation_cache_slots,
  conversation_cache_min_tokens, conversation_cache_min_free_mib,
  idle_unload_s. Set both conversation cache budget and slot count to zero
  to turn it off.
- ssd_cache: minimum prompt tokens, maximum entry tokens, entry/total/free
  disk budgets in MiB, entry count and TTL. Entry token cap must fit the
  context and cannot exceed 32768.
- gpu_queue: capacity (1..8) and wait_ms (100..60000).

Unknown, ambiguous, duplicate engine options and out-of-range values fail
closed. The existing hardware floor (one supported NVIDIA GPU on Windows
x64, at least 8 GiB VRAM and 30 GiB OS-visible / 14 GiB free RAM) is retained.
The profile cannot choose arbitrary CLI arguments, binaries, providers or
experimental CUDA switches. macOS/AMD/CPU-only and lower resource floors
need separate qualification.

The launcher renders engine and cache configs into the state directory.
The effective settings hash enters the snapshot identity, so profile changes
cannot silently reuse incompatible snapshots. Durable workflow identity
remains separate. Old snapshots are not automatically deleted. The native
backend uses the same context for token preparation, image-expanded
context, capabilities, IPC admission and snapshot bounds. The explicit
idle timeout applies in both shared and authenticated native modes.
Verification corpora retain their context requirements; long verification
still requires 128K.

Selecting a profile enables Gateway-only Native generation and the shared
harness reservation path for that launch. The Gateway adds the private
service credential. Per-user authentication is not required in the shared
mode. Both portable listeners still bind to loopback; the Windows LAN
ingress and firewall remain a separate deployment boundary. Never expose
the unauthenticated service to the Internet.

## Qualification

Existing real GPU historical/rollback/branch/budget evidence is retained in
docs/NATIVE-BATCH-LONG-CACHE.md and verification/. It does not automatically
select experimental engines. New hardware profiles require target-machine
model qualification; static and synthetic HTTP tests are not real GPU
benchmarks. Existing kit manifests describe older verified packages and
are not rewritten to claim new release hashes. This source integration
does not modify the running production server.
