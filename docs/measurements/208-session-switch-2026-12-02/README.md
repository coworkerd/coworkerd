#208 same-runner readings, 2026-12-02

The merged version saves native descriptors for waiting calls. In this sample it has higher marginal resident memory and lower small-call throughput than the accepted before baseline. These are observed version differences, not an isolated causal estimate of the transport change or a performance acceptance threshold. No experimental performance patch is included.

After is the landed `main` snapshot **453a78e3419a1fe53798dc4be6251e869383a1b3**, with published kernel **a191065a2ea566437010612732a1acac3e59219b** (#51 plus #53). Before is the previously accepted per-call pair **04ca1beeb97dcbcca1ada07045ff494fb19d0d6f / 09b2406f06afbd924f889ebe4b680c26568b0d48**. The after source stayed frozen during measurement. Main subsequently advanced to `1b43b6a3692b8d83012bcfb39b0a0de4fd7f9410` (#248); that later commit is not measured here.

The baseline is not the immediate parent of the switch. Intervening changes include owner/response lifetime and resource admission, SQL/egress handling, WAL/peer protection, and the kernel changes in #53. The common app, explicit configuration, cluster harness, CLI lockfile and benchmark client match. The CLI lockfile SHA-256 is `2cbc6393b052b31875b83d630b389ab62a76933d9049df551bf47f175bb98d63` on both sides. Before uses retained Release binaries with their original manifests; after daemons were rebuilt from the exact landed source using clang 19, Ninja and CMake Release. The original before CMake cache is not retained. Source heads, clean tracked trees, all ten staged executable hashes and the guest boot identity were rechecked after the window.

The runner was the same Linux ARM64 Docker VM, kernel `6.12.76-linuxkit`, 10 logical CPUs and 8,321,515,520 bytes of VM memory. Node/client timing containers used CPUs 0–5 and a six-CPU quota; nodes had 4 GiB limits. Versions ran serially. HTTP and the original occupancy batch ran 16:48:07–17:01:10 UTC+08; corrected occupancy ran 17:06:31–17:11:45 UTC+08. No build, TSan, heap profiler, syscall tracer or experimental optimization ran as part of the timed protocol. Seven existing unrelated containers remained present: the largest sampled aggregate CPU was 0.33% of one core in the first window and 0.11% in the second. These are coarse Docker samples, not a guarantee of no unsampled interference. Per-window CPU-pressure observations are retained; per-window cgroup throttling counters were not captured.

**Small complete-response calls.** The fixture returns exactly 13 bytes, `[{"value":1}]`, with HTTP 200. Three nodes are present; local requests enter and execute on node-1, forwarded requests enter node-2 and execute on node-1. One ordinary process per node, zero quarantine and durable processes, sandbox off, ingress placement enabled, one initial placement hop and home probability 1 are explicit. Both sides use the main-snapshot cluster harness, the same pinned Node client image and keep-alive client. A route probe is sent once, then its publication is observed with a bounded wait for exactly one owner dispatch and none elsewhere. Every timed window requires unchanged PIDs/generations, the expected running worker hash, complete correct replies, zero warm/timed errors, zero timed reconnects and exact owner dispatch equal to warm plus timed completions.

Order is before/after/after/before (ABBA), separately for local and forwarded routes. Each trial runs concurrency 1, 8, 32, with two seconds warm-up and six seconds timing per width. This is closed-loop concurrency, not a fixed offered arrival rate. RPS below is total validated completions divided by total measured elapsed time. p50/p99 use nearest rank over pooled raw successful latency samples; they are not averages of per-window percentiles. Each ordinary cell pools two valid windows unless marked otherwise.

| Route | Concurrent calls | Valid before/after windows | Timed replies before/after | RPS before → after | RPS change | p50 ms before → after | p99 ms before → after |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 1 | 2/2 | 41,381/37,153 | 3,448 → 3,096 | -10.2% | 0.282 → 0.312 | 0.379 → 0.431 |
| local | 8 | 2/2 | 75,584/54,165 | 6,298 → 4,513 | -28.3% | 1.225 → 1.696 | 2.047 → 2.592 |
| local | 32 | 2/2 | 82,657/50,186 | 6,884 → 4,179 | -39.3% | 4.578 → 7.347 | 9.080 → 16.172 |
| forwarded | 1 | 2/2 | 24,369/20,131 | 2,031 → 1,677 | -17.4% | 0.481 → 0.587 | 0.631 → 0.774 |
| forwarded | 8 | 2/2 | 43,241/38,491 | 3,603 → 3,207 | -11.0% | 2.169 → 2.435 | 2.985 → 3.612 |
| forwarded | 32 | 2/1 | 49,593/18,529 | 4,130 → 3,086 | -25.3% | 7.434 → 10.136 | 12.576 → 17.633 |

23 of 24 intended HTTP windows passed every guard. All 24 had zero warm/timed reply failures and zero timed reconnects. The after forwarded trial 2, concurrency 32 window is **invalid**: 5,735 warm completions + 18,976 timed completions = 24,711, while the owner dispatch delta was 24,712; both other node deltas were zero and identities stayed stable. Its raw samples and exact counters remain in the data, but none of its latencies/counts enter the table. This does not establish which invocation accounts for the additional dispatch, nor prove a duplicate handler execution. The forwarded concurrency-32 after cell is one valid window only, so it is not a complete matched ABBA estimate. No extra retry was used to turn that invalid sample into a pass. Concurrency 32 also does not establish maximum capacity: the after local rate is below its concurrency-8 rate, and the forwarded group has the invalid observation.

The per-window records include CPU ticks for the execution-node daemon, ordinary child and client from one observer, with process starts checked. In forwarded measurements this daemon is the execution node, **not the forwarding ingress**. Thus these fields cannot assign the forwarded difference to either endpoint. Docker event capture started after the first six HTTP clients had finished; their anonymous containers are not event-mapped, although one appears during each of those client commands. Later clients are network-event mapped. `resource-monitor-initial.jsonl` preserves that ownership uncertainty separately from known unrelated CPU. This limits the audit; it does not silently classify those six containers as unrelated or erase their CPU samples.

**Waiting-call occupancy.** Each mode also uses ABBA with two runs per version. The same single-node ordinary Worker is observed idle, at 32 waits, at 128 waits and after release. Each plateau has five `/proc` RSS/PSS/anonymous/private-dirty/thread/FD samples, 150 ms apart. Process identities must stay the same throughout. Marginal values below are `(median at 128 − median at 32) / 96`, shown as the range of the two independent trials. RSS/PSS units are KiB per additional wait. They are a two-point resident-page slope at this population, not allocator-requested bytes, an exact universal per-request allocation, or a memory-limit extrapolation. Shared libraries can be counted in both RSS values; PSS is provided separately.

SSE clients must each see the exact first frame `data: ready\n\n` and remain open; slow-upstream clients must all reach the private origin, then receive their matching ID after release. Placement must show the exact local root count with zero proxying ingress; a separate small probe remains correct. All eight corrected traces reached 32/128/0 with unchanged daemon/child PID and child generation. All slow traces validated 128/128 final bodies; SSE traces validated 128/128 first frames before deliberate client closure.

| Waiting mode | Process | RSS KiB/wait before → after | PSS KiB/wait before → after | Actual FD/wait before → after | Thread/wait before → after |
|---|---|---:|---:|---:|---:|
| sse | daemon | 112.54–114.96 → 133.62–134.08 | 111.89–114.29 → 132.97–133.43 | 2.00 → 1.00–1.01 | 0.00 → 0.00 |
| sse | ordinary | 109.25–110.79 → 137.88–139.88 | 109.25–110.79 → 137.88–139.88 | 1.00 → 0.00 | 0.00 → 0.00 |
| slow | daemon | 141.67–142.92 → 149.46–151.12 | 141.00–142.25 → 148.79–150.46 | 3.99 → 3.02 | 0.00 → 0.00 |
| slow | ordinary | 112.79–115.17 → 125.88–126.54 | 112.80–115.17 → 125.88–126.54 | 2.00 → 1.00 | 0.00 → 0.00 |

The daemon FD slope includes ingress sockets and, for slow upstreams, egress endpoints; it is not solely the native execution transport. Sampling one extra management connection can perturb the daemon FD count. The native-descriptor ledger is less ambiguous: **before idle/32/128/released = 32/64/160/32; after = 0/1/1/0**, for both modes in every corrected trial. The before source deliberately keeps `NATIVE_PRECONNECTS_PER_GENERATION = 32` and replenishes them in `RuntimeConnection::fill()`; the after path shares one native session while active and retires its owner/session when idle. The child has 21 threads while waiting in both versions, rather than one new thread per call. After release it has 20 threads in after and 21 in before. Actual child FDs idle/32/128/released are 51/83/179/51 before vs 14/20/20/14 after for SSE; for slow upstreams they are 51/115/307/51 vs 14/52/148/14.

The after node's **charged** bytes, identical between its two trials, are below. These include reservations, not proof that the whole amount is resident. Before does not expose this byte ledger, so no zero is substituted for it.

| Stage | Session bytes | Ingress bytes | Egress bytes: SSE / slow |
|---|---:|---:|---:|
| idle | 0 | 0 | 0 / 0 |
| 32 waits | 557,056 | 270,060 | 0 / 4,341,724 |
| 128 waits | 557,056 | 1,080,356 | 0 / 17,367,120 |
| released | 0 | 0 | 0 / 0 |

The 557,056 bytes are a **544 KiB fixed session reservation** in this scenario; the 32→128 request slope excludes this intercept. Idle→warm RSS also includes isolate, allocator, owner and client costs and does not isolate physical session memory. The added ingress charge is about 8.24 KiB/wait, with about 132.50 KiB/wait of additional egress reservation for slow upstreams. Registration/waiter/open/attempt/bulk-current/binding/SQL-cancel/queued-write/active-write bytes were zero at these plateaus. Peak bulk-receive charge was 4,482 bytes and peak send charge zero; those peaks are not measurements of all internal buffers or all socket memory. The snapshots do not demonstrate a zero peak write backlog between observations. Attempt credit may already be released while the response or upstream wait continues, so a zero attempt counter is not a zero-cost waiting call. Kernel socket-buffer memory and origin/client memory are outside these daemon/child RSS/PSS figures.

Released RSS remains above idle even when roots, session and byte charges return. For the corrected after traces, SSE daemon RSS is about 26.2 MiB idle and 43.2 MiB released; child about 48.1 MiB idle and 67.8–68.1 MiB released. Slow daemon RSS is about 26.2 MiB idle and 45.2 MiB released; child about 48.1 MiB idle and 70.9 MiB released. Those observations alone do not identify retained pages as a leak or as a particular cache. Full plateau medians and original readings are in `results.json` and the raw traces.

**Original failures retained.** The first occupancy instrument had no initial idle sample and required native FD zero after release. Its four before runs failed only that final check, observing 32 despite zero roots and all slow responses complete; its four after runs passed. All original warm/loaded samples, errors and exit codes are retained in `raw/waiting` and `raw/phase-results.json`. The corrected instrument adds a measured idle plateau, verifies 32-before/0-after before issuing waits, and requires those same version-specific native counts after release with roots exactly zero. It preserves the application/body/population/PID/generation assertions and changes no runtime code or landed acceptance fixture. Its eight phases all exited zero. The first aggregate exit remains 1, and the corrected aggregate exit is 0. The original occupancy samples are supplementary and are not pooled into the marginal ranges above.

Scope is ordinary local SSE and slow-upstream waits plus small local/forwarded HTTP calls. No WebSocket, durable-object, multi-home, full-fill, process-failure, or maximum-capacity conclusion follows. This is the remaining #208 readings delivery; #204 fill remains separately open. Historical pre-merge performance samples are not pooled into these results.

**Reproduction and provenance.** `results.json` is regenerated by `python3 summarize.py` with no extra packages. The two HTTP gzip files contain raw sorted latencies for all 24 windows, including the invalid window. The waiting JSONL files retain individual `/proc` samples and state counters, including the failed original instrument. `input-hashes.json` gives original and published file hashes. Absolute runner roots in published data are replaced with `${MEASUREMENT_ROOT}`, `${BEFORE_SOURCE}` and `${AFTER_SOURCE}`; numeric observations are unchanged. Aggregate resource files omit unrelated container names and preserve time bounds, CPU and mapping uncertainty. `SHA256SUMS` covers the published files. `inputs.example.json` records the full source/tree/archive/executable hashes and the pinned client image; replace its path placeholders with absolute paths to your independently built/verified inputs. After daemon and worker hashes refer to the exact binaries observed here; a fresh build with other toolchain/build metadata may have different ELF hashes.

Install the locked CLI dependencies in both source checkouts (`npm ci --prefix cli`) and verify their intended Linux service-user permissions before launching the driver. Use the after source's cluster harness for both sides. The client image is `node:22-trixie@sha256:f92a4668ece057eff6b83ed531b5f6277892b5c8fa8c1df4ea4ef470bf92b91e` (Node 22.23.5 observed); the host orchestration used Node 26.2.0. The portable HTTP helper differs from the executed generated helpers only in its relative harness import and a route argument replacing the per-file literal. The portable waiting helper differs only in its relative harness import. Both use the unchanged production binaries; `client.mjs` is the existing `database-throughput-client.mjs` with raw latency output added after timing. No client load/clock/request behavior was changed. These helper parse checks and offline recomputation are not another runtime acceptance run.

For each route, create a fresh output directory containing an edited `inputs.json` and a copy of `tools/client.mjs`, then run the common helper (from this report's checkout):

```sh
node docs/measurements/208-session-switch-2026-12-02/tools/http.mjs "$HTTP_OUTPUT" local
node docs/measurements/208-session-switch-2026-12-02/tools/http.mjs "$OTHER_FRESH_HTTP_OUTPUT" forwarded
```

Each command executes its ABBA matrix. For waiting calls run the following serially in before/after/after/before order, with a fresh output file per trial; repeat for mode `slow`:

```sh
node docs/measurements/208-session-switch-2026-12-02/tools/waiting.mjs   "$SIDE_KERNEL" sse "$NEW_OUTPUT_JSONL" 128 "$SIDE" "$INPUTS_JSON"
```

`SIDE` is `baseline` or `candidate`. The serialized waiting runner and all outputs belong to this bounded measurement, not the #204 fill. Preserve failed windows and independent phase exits, and verify inputs and environment again after timing rather than weakening a failed guard.

— Team cow-b
