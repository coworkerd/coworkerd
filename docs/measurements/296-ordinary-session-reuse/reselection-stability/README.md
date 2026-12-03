# Final-pair saturation repeatability

Product `77f0887a3acb7d1f6ee50c2ce29d3374fa00af6b`, kernel `634a6dd5415f891a560d4ed50f83bb1ff1150fa2`. Full trees, binaries and fixture hash are in [pair.json](pair.json).

All 30 fresh-cluster runs passed: 60 workload rounds, 40,279 HTTP 200 replies, zero runs with a non-200 reply, zero growth-gate misses and zero overlap misses. Every reply was checked for its exact request ID, CPU checksum and serving node. Each run also passed the live-owner precondition, idle exit with zero descriptors and retained isolates, and both retained copies returning in its second round.

The fixture performs 10,000,000 dependent integer iterations per call. One of 32 lanes holds its response for one second while the other 31 sustain CPU work. Both owner CPU peaks must reach 700 permille, and active calls must overlap across copies. This is the stronger workload that exposed the second refusal path on the reuse-only kernel; the original 200,000-iteration passes are separate historical evidence.

The node container's four-CPU quota was verified through Docker NanoCpus and cgroup cpu.max. Runs used six sequential windows of five fresh clusters, with other work admitted only between released windows. This is a quota, not a claim that the host has four physical CPUs. Native tracing was disabled and the production candidate binaries were used unchanged. No throughput conclusion is drawn.

Run `python3 verify.py` in this directory to verify the manifest and per-run input hashes, recompute CPU peaks, overlap, HTTP totals and quotas from complete selected lifecycle records. Successful test exits establish the response-body and idle/return assertions; the selected lifecycle records do not independently replay those assertions. Each record includes the retained full log's SHA-256. Earlier failed fixtures and the stronger workload's double-FENCED failures are retained elsewhere in this report, not reclassified.

To repeat, use a checkout of the exact product above, copy this evidence directory into that checkout, set `COWORKERD_CLUSTER_BIN_DIR` to the matching product binaries and `COW296_QUOTA_RECORD` to a fresh output file, and run:

```sh
node --import ./docs/measurements/296-ordinary-session-reuse/reselection-stability/four-cpu.mjs tests/cluster/run.mjs "$KERNEL" stateless-cpu-growth
```

Repeat 30 times, preserving all exits. This saturation result does not replace the remaining complete local kernel/product/profile/cluster/macOS/TSan gates or the published pin and hosted validation.
