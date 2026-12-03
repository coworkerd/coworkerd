# Small-call rate after the ordinary routing fix

The #296 fix is on product main `1e4192a4a6adf4faaa4d86cd3afb5f6de197c701`, pinned to kernel `9f375320addb8a8986d11d97540d25da45d726d7` / release `kernel-9f375320addb-run-47065558129-1`. Its rate remains below the immediate parent of #255. A session-local reader-boundary experiment on this fixed base restores much of the measured rate, with normal copy growth and no invalid replies. This is evidence, not a production PR or a claim of general workload safety.

## Exact comparisons

A: parent product `683f1a2007d47c863fd041b76d45251f39ad267d`, kernel `abdcb25860244b46c93becee2041e96b2372af39`.
B: fixed main product `1e4192a4a6adf4faaa4d86cd3afb5f6de197c701`, published kernel `9f375320addb8a8986d11d97540d25da45d726d7`.
C: identical B product, kernel evidence commit [`398654649`](https://github.com/coworkerd/workerd/tree/398654649), based on 9f375320a. Only the session reader-boundary delta and its tests are added. No node pipeline change, growth-gate change, dependency change, or removal of the ordinary registration/reselection fixes.

Each comparison is its own A/B/B/A fresh-cluster sequence, c8 then c32 in every trial. Local Linux ARM64, CPUs0–5/six-core quota, 4GiB node, original13-byte response, 2s warmup and6s timed window, same pinned Node22 client image. Primary rates have no lifecycle polling or stage/wire recording. Host driver is macOS Node26.2.0. All eight windows in each comparison passed complete replies, route, process/generation/hash, no reconnect and exact application-dispatch guards. Internal probes are handled only through the documented strict named-probe accounting; all 20 decisions including the separate diagnostic replay successfully. Failed historical windows are not included or reclassified.

| Independent comparison | Clients | Control replies / elapsed ms | Treatment replies / elapsed ms | Pooled RPS control → treatment | Change | Pooled p99 ms control → treatment |
|---|---:|---:|---:|---:|---:|---:|
| Parent A → fixed main B | 8 | 76080 / 12001.063130 | 54892 / 12002.281006 | 6339.44 → 4573.46 | −27.86% | 2.046 → 2.553 |
| Parent A → fixed main B | 32 | 85080 / 12004.328339 | 50267 / 12011.760881 | 7087.44 → 4184.82 | −40.95% | 8.712 → 17.994 |
| Fixed main B → reader C | 8 | 56333 / 12002.220589 | 81119 / 12001.737631 | 4693.55 → 6758.94 | +44.00% | 2.318 → 1.944 |
| Fixed main B → reader C | 32 | 51340 / 12008.286422 | 81843 / 12006.749507 | 4275.38 → 6816.42 | +59.43% | 11.197 → 7.477 |

The B baselines differ between independent batches; no cross-batch pooling is used. C's c32 rate is about96% of A's measured rate, but that comparison is contextual, not a third paired estimate. Two windows per cell and one tiny-response fixture do not establish production-wide gains or tail distributions.

## Copy distribution, separate diagnostic

A separate B/C diagnostic sampled the existing HTTP state endpoint after each250ms pause, collecting lifecycle owner counters and CPU. It did not read process memory. Each sample request took about15–20ms on average; the worst was99ms. These polling windows are not pooled into the primary rates. They had four valid windows with no application errors, no reconnects, and no internal load probes.

| Side | Clients | Maximum observed copies | Owner1 / owner2 settled deltas | Share | Sampled peak CPU permille owner1 / owner2 |
|---|---:|---:|---:|---:|---:|
| B | 8 | 1 | 37099 / — | 100% | 511 / — |
| B | 32 | 1 | 32971 / — | 100% | 549 / — |
| C | 8 | 2 | 33513 / 20669 | 61.85% / 38.15% | 798 / 790 |
| C | 32 | 2 | 27543 / 26202 | 51.25% / 48.75% | 822 / 817 |

These distributions cover **warmup plus measurement**, not just the six-second timer. `settled` increments at `settleOrdinaryAttemptLocked`, not from a per-reply identity ledger. For these windows, initial counts are subtracted, each owner's observed counter is monotone, the thread-start delta exactly accounts for the observed new owners, and the sum of the settled deltas equals all validated warmup+timed responses with zero probe residual. The complete sampled vectors permit checking those claims. This supports the aggregate distribution at that scope, not a one-to-one mapping of requests to owners or an exact timed-only split. CPU maxima are sampled observations and can miss peaks; values for different owners need not be simultaneous. Some copies retired before the final HTTP sample, so the verifier uses their final observed cumulative values and checks total conservation rather than treating absence as zero.

The candidate passes the unchanged growth threshold and creates a second serving copy in both diagnostic widths. The two copies both settle substantial work. A fully controlled fixed-copy experiment would answer a different question and was not substituted for this production-style free-growth result.

## Mechanism and qualification

The candidate lets the session message reader suspend when a write is active or the session's RPC output queue is nonempty. That lets the existing idle-queue writer run before another read; it rechecks after write completion. It preserves the original `BufferedMessageStream` and short-lived-message callback and does not modify Cap'n Proto flow control. The measured single-variable effect is for this reader scheduling intervention including its resulting copy growth, not an isolated percentage due to one syscall, one lock, or an independently measured overlap metric.

Both matched local control and candidate passed the two original Cap'n Proto RPC suites and `threaded-server-test@`. The candidate also passed the four reader-boundary tests (queued/active writes, subsequent queued output, failure and cancellation). The local control child SHA256 is `7ea1e83c60664c2ccd076e9226c7ceb1925ff449c994365705bd7b68962efa75`, byte-identical to the published child. Candidate child SHA256 is `c5743f92debe6709b03064dc2c0f30962b87541eb40e159bf15dd51614fe38ac`. Compiler/cache configuration and logs are included. Candidate build used `--nostamp` before committing; its complete four-file diff and committed file hashes are supplied, including the two new files not shown by the initial unstaged tracked-file diff. Those new files exactly match the previously qualified3758 source; they were not edited after this build.

All actual product/companion/kernel hashes and source trees are in each `inputs.json`; pre/post binary hash records are identical. The evidence protocol and copied helpers show the executed configuration. `LOCAL_ROOT/` replaces the private home prefix in published paths; configure those paths for the runner before reproduction. No external process-memory observer is used. Raw per-reply latency arrays, full window records, state vectors, and selected exact internal-probe source-log rows are included. Each selection carries original line numbers and full original log SHA256; full original logs remain retained locally. The artifact manifest distinguishes original from published (path-redacted/compressed) hashes.

Run `python3 verify.py` to validate artifact hashes, recompute rates/quantiles, check window accounting and copy-counter conservation. Run `node verify-probes.mjs` to replay the actual helper's 20 probe decisions and compare pre/post binary hashes. Outputs are in `recomputed.json`. Original report invalid windows and #308/#316 failures retain their original classification; the #296 correctness acceptance does not prove those failures predated its change.
