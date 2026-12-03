# Thirty fresh-cluster growth runs

Product `82e076abfba03b84a6876114f8f29b3c8cd72b0c`, kernel `9f10c0dec8d63fd4fa8ca2f9b4b78dc1b2cfe3f6`. Exact binaries and fixture digest are in `pair.json`.

30 consecutive fresh-cluster runs passed, with 60 workload rounds and 823,865 HTTP 200 replies. Every reply was checked for exact request ID, CPU checksum and serving node by the test. Zero rounds missed the two-owner CPU threshold (700 permille each); zero missed overlapping active copies. Each test also passed the live-owner precondition, complete idle exit with retained isolates, and both retained instances returning during the second round. These checks remain unchanged throughout all 30 runs. Earlier failed fixture experiments remain in the parent report.

Each node container was limited to four CPUs, verified from Docker NanoCpus and cgroup cpu.max. Runs were sequential, in six resource windows of five runs; another task used the machine between runs 25 and 26. This is a container CPU quota, not a claim that the host has four physical CPUs. The normal case already sets a four-CPU limit; the preload additionally checks it.

The `.json.gz` records contain every selected lifecycle event from each test, quota observations, exit status and the SHA-256 of its retained full log. `manifest.json` hashes these records. Run `python3 docs/measurements/296-ordinary-session-reuse/stability/verify.py` to recompute owner peaks, overlap, reply totals and quota checks from the samples. Successful test exits establish the response-body and idle/return assertions, which the lifecycle-only records do not independently replay.

To repeat from the product checkout, set `COWORKERD_CLUSTER_BIN_DIR` to the matched product binaries and `COW296_QUOTA_RECORD` to a fresh output file, then run:

```sh
node --import ./docs/measurements/296-ordinary-session-reuse/stability/four-cpu.mjs tests/cluster/run.mjs "$KERNEL" stateless-cpu-growth
```

Repeat 30 times, each invocation creating and cleaning up its own cluster. Preserve all exits, including failures. This repeatability result does not replace the complete local kernel/product/profile/cluster/macOS/TSan gates.
