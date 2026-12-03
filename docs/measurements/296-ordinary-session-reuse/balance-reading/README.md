# Balance-refusal reading

This is a separate diagnostic reading requested for the later #283 rate analysis. It is not a performance benchmark and is not part of the 30-run production-binary saturation gate.

The product is `77f0887a3acb7d1f6ee50c2ce29d3374fa00af6b`. The diagnostic kernel is [`d83be6f449a55a96e0bb60bdf94c15886549259f`](https://github.com/coworkerd/workerd/commit/d83be6f449a55a96e0bb60bdf94c15886549259f), based on reviewed production kernel `634a6dd5415f891a560d4ed50f83bb1ff1150fa2`. The only diagnostic source change logs when the existing optional balancing branch actually returns FENCED. It preserves the original short-circuit conditions and is enabled only by `COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST`, which also enables the existing node Open trace. This diagnostic compiled and passed `//src/workerd/threaded:threaded-server-test@`. Exact trees, binaries and fixture digest are in [pair.json](pair.json).

Three fresh clusters used the same strengthened workload and verified four-CPU container quota. All six workload rounds passed every response/body, growth, overlap and idle/return assertion.

| Fresh cluster | Application calls | Application Open attempts | Balance redirects | Share of calls | Share of Open attempts |
|---|---:|---:|---:|---:|---:|
| 1 | 1,279 | 1,523 | 244 | 19.08% | 16.02% |
| 2 | 1,317 | 1,466 | 149 | 11.31% | 10.16% |
| 3 | 1,281 | 1,459 | 178 | 13.90% | 12.20% |
| Total | 3,877 | 4,448 | 571 | 14.73% | 12.84% |

Each of the 571 kernel balance records joins exactly one node submitted/FENCED pair by invocation ID, process generation, owner, session and sequence. Each affected invocation then has exactly one further submitted Open and one prepared receipt, in the same generation on a different owner. Every application invocation has exactly one prepared receipt; the application identity count equals the complete HTTP reply count. There are no duplicate balance keys, unassociated balance records, double-FENCED application identities or duplicate/missing prepared receipts. Trial and load-check traffic are excluded from the application denominators. No non-application balance event occurred in these three runs.

Thus each recorded balance refusal adds one native Open attempt to that call. The 14.73% aggregate share of calls is specific to this CPU-heavy, traced diagnostic; it does not estimate normal c8/c32 rates or prove the mechanism of the historical throughput regression. Logging overhead is present in both node and diagnostic child. Production acceptance uses the unmodified `634a6dd5415f891a560d4ed50f83bb1ff1150fa2` binary, separately recorded in [the 30-run evidence](../reselection-stability/).

Run `python3 verify.py` here. It validates the manifest and per-run input hashes, recomputes reply/application/Open counts and every balance-to-prepared join, and checks the quota records. Compressed records contain the complete selected native events, all selected balance events with original source-line references, compact workload summaries and retained full-log hashes. The original cluster and child logs remain retained; no process-external capture was used.

To reproduce, use the exact product and diagnostic kernel pair, copy this report directory and its sibling quota preload into the product checkout, set `COWORKERD_CLUSTER_BIN_DIR`, `COW296_QUOTA_RECORD`, `COW296_TRACE_LOG` and `COW296_CHILD_LOGS` to fresh matching binaries/output locations, then run:

```sh
node --import ./docs/measurements/296-ordinary-session-reuse/reselection-stability/four-cpu.mjs --import ./docs/measurements/296-ordinary-session-reuse/balance-reading/native-trace.mjs tests/cluster/run.mjs "$DIAGNOSTIC_KERNEL" stateless-cpu-growth
```

Repeat for three fresh clusters and retain all exits. The supplied verifier checks the published selected records; the branch change and preload identify how the raw logs were collected.
