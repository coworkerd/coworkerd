# Same kernel pair, one copy fixed

Requested by review 7398138571. All eight c8/c32 ABBA windows passed, including complete replies, unchanged endpoints, routing, no reconnects, named internal probe accounting, and the one-copy lifecycle guards. Window 09:51:09.451–09:54:48.854 +08:00 on 2026-12-04 exited 0 and released the shared runner lock.

The kernel pair is exactly `0b9168328bd9c53188db47ae67a9c31ee020d718` / `119a31de0d1b964fc09e3039780613a5bfd54da9`, with original uninstrumented child hashes `f1f2e5bb928e05d69b258b5da32ce8cfcfde9f9935d3c729ace68b4b492773c4` / `a0a1cec8be5b00909e872d9e078176d80b0128cf810db49a4cd32d9631a2841c`. Product base is `1e4192a4a6adf4faaa4d86cd3afb5f6de197c701`. Both sides use the same one-line diagnostic node patch that passes copy CPU capacity 700 instead of detected 6000 to the child. This repeats the original fixed-copy method; it does not alter the kernel growth threshold or OS quota. The resulting shared node hash is `86a51867e1a7146b900d72776dc2bbcb88bb995e396027b3ae203ad59ff05b9e`. Patch, base tree, build script and complete binary hashes are supplied. Other executables are unchanged.

This is a diagnostic node, not a new production pin. The two original kernels are not rebuilt. All binary hashes were verified before and after the experiment. Node and client OS quotas remain six CPUs on CPUs 0–5; workload, 13-byte body, route, ABBA order, two-second warmup and six-second measurement match the accepted free-growth experiment. No per-request diagnostic recording or scheduler sampling runs here.

| Clients | Baseline req/s | Reader req/s | Relative gain | Baseline p99 ms | Reader p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8 | 4,304.674 | 6,765.087 | 57.16% | 4.312 | 1.898 |
| 32 | 4,033.733 | 6,935.098 | 71.93% | 20.087 | 7.394 |

Rates pool completed requests and elapsed measurement time across the two windows per cell. Latency percentiles pool the raw samples. Individual rates remain visible:

| Clients | Baseline A1 / A4 | Reader B2 / B3 |
| --- | ---: | ---: |
| 8 | 4,683.287 / 3,926.152 | 6,790.412 / 6,739.761 |
| 32 | 4,180.662 / 3,886.796 | 7,087.200 / 6,783.004 |

Each window ends with exactly one copy/owner, capacity 700, and no additional thread start beyond any initial copy needed after idle cleanup. When the initial copy exists, the owner instance remains identical. These guards span warmup and measurement; a transient second-copy start would fail the cumulative start-count assertion. Full before/after lifecycle records are in `copy-lifecycle.json`, and complete window records include the route and dispatch accounting.

## What this resolves

For this small-response workload, the reader recovers its throughput with only one copy: it is not relying on the second copy to obtain the main improvement. The accepted free-growth pair was 4,604.197→6,787.288 req/s at c8 and 4,122.880→6,822.675 at c32; fixed-copy candidate performance is close to those candidate readings. The write-progress/overlap explanation stands without an additional copy in this experiment.

The comparison does **not** give a portable independent percentage for the second copy. Fixed and free experiments are separate runs, baseline A1/A4 varies, and the fixed candidate is slightly faster than the earlier free candidate at c32. That is not evidence of a negative copy contribution. No claim is made about CPU-heavy handlers, Durable Object throughput, small-node scheduling, or other payload sizes from this one Worker fixture. Historical 6,614→4,066 readings used older source pairs and are context, not the denominator for an exact recovery percentage.

## Recompute

Decompress `windows.jsonl.gz` to `windows.jsonl`, then run `python3 summarize.py .`. This regenerates `summary.json` from valid raw windows. `http-experiments.mjs` contains the unchanged measurement and fixed-copy assertions. Before/after binary receipts and `inputs.json` bind source, diagnostic patch and executable hashes. Local paths in published text are replaced with `LOCAL_ROOT/`; reconstruct them for a fresh runner rather than treating them as public paths.
