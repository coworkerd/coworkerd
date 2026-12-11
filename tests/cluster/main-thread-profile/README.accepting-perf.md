# Profiling ordinary HTTP on accepting loops

`../measure-accepting-http.mjs` runs the real node and threaded Worker kernel,
using the same response, persistent connections and CPU-counter collector as
the earlier [HTTP CPU readings](../../../docs/threaded-node-forwarding/http-cpu.md).
It accepts a client sweep and an optional all-node-thread CPU-clock profile.
It does not change the node's default or instrument its execution contract.

Build both the candidate and an actual main-branch baseline **before** timing,
with the same compiler, kernel, optimization and frame-pointer settings. For
example, use these CMake flags on Linux:

```sh
cmake -S . -B build-profile -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CXX_COMPILER=clang++-19 \
  -DCMAKE_CXX_FLAGS_RELEASE='-O3 -DNDEBUG -g1 -fno-omit-frame-pointer'
cmake --build build-profile --target coworkerd coworkerd-apiserver coworkerd-launcher
npm ci --prefix cli
kernel=$(python3 scripts/fetch-kernel.py)
docker build -f tests/cluster/main-thread-profile/Dockerfile.perf -t accepting-perf .
mkdir -p reports
```

Run on a quiet Linux host or VM. `docker` may use a compatible Podman API;
record which engine, architecture, kernel and quotas were actually used. The
fixture sets a four-core **node container** quota, not a four-core host quota.
The client and object store are outside that node quota. Do not run builds or
other test workloads during the timed windows.

On a shared cgroup-v2 host, `COWORKERD_CPU_GUARD_IDLE=1` also samples CPU usage
of other running containers before and after each driver run. It rejects a
window if the container set changes or their combined CPU exceeds 0.5% of one
core over that observation. A rejected window is recorded as
`contaminated-window`, not a successful measurement. This guard does not detect
non-container host work; retain the host CPU/pressure observations too.

If a quiet window is unavailable and a relative comparison under concurrent
load is explicitly intended, set `COWORKERD_CPU_INTERFERENCE_MODE=paired`
together with the guard. The harness still rejects a changing container set,
but preserves busy windows with `externalActivity.accepted=false` and
`pairedOnly=true`. Alternate baseline/candidate and candidate/baseline in the
same time period, retain each window's measured external CPU, and compare
matched loads. These are not quiet-host capacity results. The observation
includes driver startup and warm-up, not only its timed request interval.
`COWORKERD_CPU_DEADLINE_MS` can prevent starting a driver window too close to
an absolute epoch-millisecond deadline.

For a local Podman VM whose published ports are unreachable from the host,
`COWORKERD_CPU_SETUP_SSH` may contain a JSON object with `port`, `user` and
`identityFile` for that VM's SSH listener on loopback. This creates temporary
setup/status connections through SSH; the measured driver still connects
directly over the container network. Keep that host-specific value private.
The identity record distinguishes this setup transport from published ports.

```sh
# Positional arguments: fixture checkout, kernel directory, binary directory,
# output JSONL, loop setting (unset/0/1/2/4), round, Worker count (1/8).
COWORKERD_CPU_CLIENTS=1,32 node tests/cluster/measure-accepting-http.mjs \
  "$PWD" "$kernel" "$PWD/build-profile" "$PWD/reports/plain-loops2.jsonl" 2 1 1

COWORKERD_CPU_CLIENTS=1,32 COWORKERD_CPU_PERF_IMAGE=accepting-perf \
  node tests/cluster/measure-accepting-http.mjs \
  "$PWD" "$kernel" "$PWD/build-profile" "$PWD/reports/sampled-loops2.jsonl" 2 1 1

node --test tests/cluster/main-thread-profile/accepting-perf.test.mjs
```

The defaults are an eight-second warm-up and ten-second timed window. Override
`COWORKERD_CPU_WARM_MS` and `COWORKERD_CPU_MEASURE_MS` for a plumbing smoke test;
do not present that smoke test as a throughput result. Run unprofiled cells in
both forward and reverse order, separately from the sampled windows. Compare
sampling overhead before using a sampled distribution to explain unprofiled
CPU. Keep any compiler/frame-pointer overhead separate from the product's
default-build performance.

Use `unset` on both binaries for the setting-absent baseline comparison. A
candidate with loops set to zero is not a substitute for the actual main
baseline. `fixtureCommit` identifies the scripts' checkout, **not** the source
of externally supplied binaries. Set `COWORKERD_CPU_BUILD_RECORD` to a JSON
build record containing at least `sourceCommit`, compiler/flags and
`binaries.coworkerd` (SHA-256); the harness checks that digest before starting.
Keep the complete source/build identity and the pinned archive's verification
record with the published results. The harness also records the actual node,
threaded kernel and client hashes.

The profiler sidecar shares the node's PID namespace, has no network, and
uses `PERFMON`, `SYS_PTRACE` and `SYSLOG` for collection and symbol resolution.
Only the node process and its existing threads are sampled, not its Worker
children or the whole host. The sidecar copies regular executable mappings to
a symbol tree before recording. It starts the driver only after perf opens
its events. Both the recording and driver use Linux's monotonic clock; the
summary clips samples to the driver's timed window. Keep the node alive until
symbolization finishes.

Results preserve per-TID stacks and their sampled CPU-clock periods instead
of applying the older CONTROL-only stage classifier. DSO paths are reduced
to basenames in the JSON record. Raw local stacks and profiler diagnostics
remain beside the JSONL; review them before publication. Unresolved frames,
sampling overhead, unmatched endpoint threads, cgroup throttling and request
failures must remain explicit. CPU-clock samples estimate scheduled CPU;
they do not measure elapsed waiting time. `/proc` voluntary context switches
are scheduling observations, not exact cross-loop wakeup counts.
