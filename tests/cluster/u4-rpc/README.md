# U4 cold facet RPC

Run this standalone measurement with the node from #1049. It uses the existing cluster harness, three nodes and an isolated object store. The Worker on a peer calls a root method. Each invocation records a row and waits for storage sync before calling the facet's method. The client reuses one operation token across at most four attempts in 180 seconds. A separate request through the third node checks the operation, the attempt rows and all 1,000 facet rows.

The history generator commits one SQLite insert at a time, writes one small LTX file per commit and replays it against that commit's SQLite image. The fixture puts those files, the opening cut and the facet registration in a fresh bucket before the first request to this object. The relay adds 18 ms to each HEAD and GET of these files. The component under test uses its normal upload policy and SELECT limit.

Build the node, API server, launcher, CLI dependencies and pinned kernel as for the cluster suite. The generator requires the SQLite development library and the repository's built LTX library. From the repository root, with the kernel directory in `kernel`, run

```sh
work=$(mktemp -d "$PWD/build/u4-XXXXXXXX")
c++ -std=c++23 -O2 -Inode/data tests/cluster/u4-rpc/history.c++ build/libcoworkerd-ltx.a -lsqlite3 -o "$work/history"
"$work/history" "$work/seed.sqlite" >"$work/logs.bin"
node tests/cluster/u4-rpc/run.mjs "$kernel" "$work/logs.bin" "$work/evidence.json"
```

The HTTP envelope reports the Worker's view of the RPC result. In an exception, `<undefined>` records an absent or undefined property separately from `false` and `null`. For a peer lease refusal, the checker also reads the structured pre-dispatch evidence in the exception message. Remote application errors still require the corresponding root row. The application uses a stable token to make the retry safe even when the first write has committed. The evidence includes all returned error fields, attempt times, actual rows and per-file reads. For each method the minimum count across all files gives the number of complete readings. The report also separates extra reads and checks their order.
