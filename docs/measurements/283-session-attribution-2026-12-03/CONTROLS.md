# Buffered-read and one-copy controls

These two controls were already running when maintainer comment7354898565 changed the first priority to bodyless promised-dispatcher pipelining. Both completed without altering their running protocol. They are preserved here; the pipelining experiment has not yet run.

## Outcome

| Independent ABBA | Concurrency | Baseline RPS | Candidate RPS | Change |
|---|---:|---:|---:|---:|
| After control → node buffered reads | 8 | 4,363.096 | 4,621.486 | +5.92% |
| After control → node buffered reads | 32 | 4,039.961 | 4,284.722 | +6.06% |
| Parent → after, at most one serving copy | 8 | 5,599.408 | 4,418.890 | −21.08% |
| Parent → after, at most one serving copy | 32 | 6,613.658 | 4,065.723 | −38.53% |

All16 windows passed: two samples per side/concurrency, baseline/candidate/candidate/baseline. Throughput is total complete replies divided by total measured duration. Full per-window latencies, CPU and counts are retained. These small samples do not provide a general confidence interval or a cross-workload causal percentage.

The node read buffer helps modestly and leaves both sides near half a core. More importantly, the original aggregate regression cannot be explained only by the missing second copy: with one serving copy, the parent still reaches about6.6k/s at c32. Its child uses101.1% of one core in total, with the busiest thread87.6–87.8%; after uses50.1% total and47.8% on the busiest thread. The child total includes its main thread. This supports pursuing the added Prepared roundtrip as requested; it does not itself prove that removing that wait restores throughput.

## Exact changes and pairings

The parent is product683f1a2007d47c863fd041b76d45251f39ad267d with kernelabdcb25860244b46c93becee2041e96b2372af39. After is453a78e3419a1fe53798dc4be6251e869383a1b3 with kernela191065a2ea566437010612732a1acac3e59219b. Original kernel binaries and companion API-server/launcher binaries remain as in the accepted input manifests.

The buffer comparison first rebuilt the unmodified after node locally. In the same checkout, build directory and clang19 Release configuration, only CountedRpcStream's underlying AsyncIoMessageStream was replaced with BufferedMessageStream using the upstream RPC short-lived-message callback. The writer observation, credit logic and child remain unchanged. This affects node counted streams; it is not a child buffering experiment. The default buffer is64KiB per stream. Commit and exact built patch are in `metadata/experiment-source-commits.json` and `metadata/node-experiments/after-buffered/`.

The one-copy comparison changes only the inherited COWORKERD_ORDINARY_CPU_PERMILLE value to700 on each product base. This limits growth capacity without changing the700-permille growth threshold or the six-core OS allocation. The pinned kernels use that value in growth/rebalance decisions and reporting, not as an execution CPU throttle. This is an experimental control, not a production gate proposal.

| Node artifact | SHA-256 |
|---|---|
| Locally rebuilt unmodified after | `933532704e1446ea418299bea293adc38f15d3169e389795b5b45dc29de59126` |
| After buffered reads | `45e6b564064ea7dc184f872160853ed757eba16510b7196e507ce5d4a3f3785c` |
| Parent one-copy capacity | `7204b4220586ed21c27a5cb84a45b750256808d246f26f2b85bf31619db129c0` |
| After one-copy capacity | `ba1838bf4b913ee953cb161438874e966ec4560525e91179120d42dea391ccd1` |

Build-source base/tree, full patch, compiler cache and source commit matching the built patch are retained. The locally rebuilt unmodified after differs from the earlier downloaded node hash; the buffer comparison uses the locally rebuilt control, not that old artifact. All actual input binaries were hashed before and after each ABBA.

## Protocol and evidence

See [EXPERIMENT-PROTOCOL.md](EXPERIMENT-PROTOCOL.md). Each fresh cluster runs c8 then c32,2s warm-up and6s measurement, the same fixed13-byte response, six-core affinity/quota and4GiB node limit. No PATH_TIMING, native trace, raw-wire capture or lifecycle polling runs during these measurements. Full state is retained at endpoints, default logs are exported after each window, and the existing CPU sampling now retains all already-read thread counters. These changes apply equally to both sides. These ABBA samples are not pooled with earlier timing protocols.

Log export can exceed the existing1s idle linger, so c32 sometimes starts with zero copies. Before the one-copy experiment began, its guard was clarified: initial0 permits exactly1 cumulative thread start; initial1 permits0 starts and requires the same owner identity. Final state must have exactly1 copy. The monotonic start counter proves no second serving copy was introduced across warmup and measurement; it does not merely assume the configured capacity enforces this. The active buffered helper was not changed.

The audited internal-probe helper joins a named successful load-check to a unique default execution record, requiring node epoch, process/generation, target/definition and strict interior timestamps. Only that named probe can be subtracted from ProcessPool open counts. Hidden retries, failures and ambiguous boundaries remain residuals. **All16 completed windows required zero probe subtraction.** Failure/identity/duplicate/boundary synthetic checks passed. This helper is new, not claimed pre-approved by #208; historical invalid windows remain unchanged.

Raw complete windows, full state/log captures and per-run helper snapshots are under `raw/buffered-abba-1/` and `raw/one-copy-abba-1/`; derived results are `metadata/experiment-results.json`. Build/timing events are under `phases/`. A failed initial build-directory setup is retained; it ran no compilation and no workload. Text runner paths are normalized, and every source/public decoded hash is mapped in `artifact-provenance.json`.

Next priority is the explicitly requested bodyless pipelining and refusal proof, with production growth unchanged and matched copy/first-owner-peak observations. No production fix is proposed by this report.
