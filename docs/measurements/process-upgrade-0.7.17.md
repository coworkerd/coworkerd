# Node upgrade and slot recovery for 0.7.17

The [operator procedure](../releases/0.7.17.md) replaces a whole node and waits for
readiness. This run used the published 0.7.16 Linux arm64 package and the candidate
built from this tree (development version string `0.0.0-dev`). Both used the
[unchanged kernel and allowlists](../../kernel/artifacts.json) from workerd
`72a9d07d5a086db3b66a89f87a85e61df41a642d`. The threaded binary's SHA-256 was
`3949bbf4a0d761f2733878f625ae6069e2f2656d9ba56def59ded0478219bac6`.

## Reproduce

Use a disposable Linux arm64 environment with the [build prerequisites](../../CONTRIBUTING.md#running-the-checks-locally),
GitHub CLI, Podman and Node.js 22. This run used Debian 13, Clang 19, Node.js 22.24.0
and a four-vCPU, 12 GiB Linux VM. The rehearsal container needs nested user and mount
namespaces. Its network has loopback only. The source mount is read-only, the launch
user is unprivileged and both workerd syscall filters are enforced. Select a Debian 13
image with Node.js 22, OpenSSL 3, libstdc++, coreutils and a shell for `runner`.

```sh
set -eu
export WRANGLER_SEND_METRICS=false
mkdir -p build/old build/candidate
archive=coworkerd-0.7.16-linux-arm64.tar.gz
gh release download v0.7.16 --repo coworkerd/coworkerd --dir build/old --pattern "$archive" --skip-existing
echo "bc6b818306cd747df5af3ab73a7ef9d0054e1aa91d1f5d33f3f704a7ab86b0db  build/old/$archive" | sha256sum -c -
tar -C build/old -xzf "build/old/$archive"
npm ci --prefix cli
kernel=$(python3 scripts/fetch-kernel.py --arch linux-arm64)
CC=clang-19 CXX=clang++-19 cmake -S . -B build/recheck -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS_RELEASE='-O1 -DNDEBUG' \
  -DCOWORKERD_TEST_WORKERD="$kernel/workerd"
cmake --build build/recheck --parallel 3 --target coworkerd coworkerd-apiserver coworkerd-launcher
cp build/recheck/coworkerd build/recheck/coworkerd-apiserver build/recheck/coworkerd-launcher build/candidate/
cp "$kernel/coworkerd-threaded" "$kernel"/allowlist/coworkerd-syscalls-*.txt build/candidate/
ctest --test-dir build/recheck -V -R '^node-process-supervision$'

store=chrislusf/seaweedfs:4.48@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d
id=$(podman create "$store")
podman cp "$id:/usr/bin/weed" build/weed
podman rm "$id"
runner=${RUNNER_IMAGE:-docker.io/library/node:22-trixie}
podman run --rm --network none --security-opt label=disable --security-opt seccomp=unconfined \
  --security-opt no-new-privileges --user 10001:10001 -v "$PWD:/src:ro" -w /src \
  -e HOME=/tmp -e WRANGLER_SEND_METRICS=false "$runner" \
  node tests/cluster/process-upgrade.mjs build/old/coworkerd-0.7.16-linux-arm64/bin build/candidate build/weed
```

The [driver](../../tests/cluster/process-upgrade.mjs) starts SeaweedFS with two temporary
buckets and uses the 0.7.16 CLI. Each node has a 2 GiB budget and one ordinary, one
quarantine and one durable slot. There is one replication peer per writer on three nodes
and none on the single node. Node IDs, keys, data directories and bucket contents survive
each step. The control plane switches last in both directions. At each step the driver
checks the mixed `/v1/nodes` summaries, membership, sandbox layers and stored counters.
The final changed-path test boots a separate candidate after the timed single-node rollback.

## Rolling upgrade and rollback

The load sends HTTP directly to the node being stopped, including while it is down.
Binding calls and fresh DO and D1 increments go through another live node when one exists.
Readiness is measured from launch to a 200 on `/__coworkerd/ready` and all three slots
ready, polled every 30 ms. Total runs from SIGTERM to that point. Gap is the interval
between the last successful HTTP probe before a failure and the first success afterwards.
It includes the sampling interval and request time. GET loops wait 25 ms between requests
and write loops wait 120 ms. A failed write is never resubmitted.

| Nodes | Step | Target | Ready ms | Total ms | Gap ms | HTTP OK | Binding OK | DO OK | D1 OK | HTTP 503 | Transport errors |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | upgrade | node-1 | 1493 | 1872 | 1925 | 24 | 87 | 20 | 20 | 13 | 58 |
| 3 | upgrade | node-2 | 1429 | 1781 | 1818 | 16 | 74 | 16 | 15 | 12 | 55 |
| 3 | upgrade | node-3 | 1438 | 1805 | 1841 | 16 | 72 | 15 | 15 | 12 | 56 |
| 3 | rollback | node-1 | 1533 | 1873 | 1885 | 17 | 80 | 16 | 16 | 11 | 57 |
| 3 | rollback | node-2 | 1487 | 1874 | 1898 | 16 | 72 | 16 | 15 | 14 | 55 |
| 3 | rollback | node-3 | 1357 | 1811 | 1796 | 26 | 87 | 16 | 16 | 16 | 52 |
| 1 | upgrade | node-1 | 1278 | 1731 | 1759 | 16 | 15 | 2 | 2 | 28 | 131 |
| 1 | rollback | node-1 | 1494 | 1918 | 1953 | 15 | 13 | 2 | 2 | 40 | 136 |

The last two columns count refusals and transport errors across all four loops, including
deliberate connections to a stopped listener. The three-node gaps apply to a single target.
Only the two one-node rows measure a whole deployment interruption. These observations
depend on local scheduling, storage and the probe interval.

All eight ordinary WebSockets echoed before drain, closed with code 1001 and echoed
again after reconnect. In all eight steps the driver waited for the server drain event
before completing an admitted streaming upload. Its service binding returned `child`.
A separate `waitUntil` task called the binding and logged its result before exit.

After the last readiness check in each direction, each counter had to cover every
acknowledged increment and accept a new one. On three nodes the DO / D1 values reached
55 / 54 after upgrade and 110 / 105 after rollback. On one node they reached 5 / 5 and 16 / 10.
The rollback totals include the intervening recovery checks.

## Application changes and real WAL faults

On the candidate the driver imported a Wasm module, grew memory to 1,048,576 bytes,
deployed a JS service binding target, rolled it back and raised its limit to 256 MiB.
The Wasm response, sandbox ceiling and applied JS limit were checked. All nine processes
on three nodes and all three on one node kept their PIDs and generation 1.

The first fault ran on three nodes and the remaining faults on one node. The driver
checked the same five events on each affected durable slot. The predecessor
reported `exit`, `reap` and `storage-released` before the successor reported `spawn` and
`ready`. The node observes exit and reap together when its nonblocking `waitpid` succeeds.

| Fault | Node | Generations | Evidence |
| --- | --- | --- | --- |
| Held a peer acknowledgement and killed the sole busy writer | node-1 | 1 → 2 | HTTP 503 `RESULT_UNCERTAIN` (signal 9) |
| Disconnected the WAL socket | node-1 | 1 → 2 | 30 s drain deadline (channel: drain timeout) |
| Reported an unconfirmed close through the lifecycle fixture | node-1 | 2 → 3 | Replayed stale report had no effect (unconfirmed-close) |
| Stopped the writer with SIGSTOP during activation | node-1 | 3 → 4 | `DO_VERSION_DRAINING`, then 30 s drain deadline (object-definition-drain: drain timeout) |

Before the interrupted write the DO held 56. The successor had zero dispatches on
becoming ready. The first explicit read found 57 and the next acknowledged write
returned 58. A lost reply can hide a commit. The driver accepts either the last
acknowledged value or one further increment and never repeats the uncertain operation.

After each single-node recovery the previous acknowledged value was read back and the
next increment succeeded. Repeating the old generation's close report left the successor
running. Only the unconfirmed-close report was synthesized. The writer, WAL, peer
acknowledgement, storage handoff and subsequent reads and writes used the normal data path.

## Child lifetimes

The [Linux component test](../../node/process-supervision.test.mjs) prints the PID,
generation and monotonic timestamps for every start. Each cell below shows milliseconds
from that slot's first spawn in the test, in order **spawn / ready / exit / reap**.
A dash inside a cell means the process never became ready. A dash filling a cell
means no generation was started. Times are rounded to 0.1 ms.

| Case | Slot | Generation 1 | Generation 2 | Generation 3 |
| --- | --- | --- | --- | --- |
| crash | p0 | 0.0 / 6.4 / 1262.5 / 1262.5 | 1444.4 / 1472.2 / 2367.4 / 2367.4 | – |
| crash | q0 | 0.0 / 5.9 / 1487.5 / 1487.5 | 1576.7 / 1605.4 / 1732.0 / 1732.0 | – |
| crash | d0 | 0.0 / 4.6 / 1609.9 / 1609.9 | 1696.6 / 1706.6 / 1849.1 / 1849.2 | – |
| failed | p0 | 0.0 / – / 8.7 / 8.7 | 93.8 / – / 104.1 / 104.1 | 270.2 / 320.6 / 1833.7 / 1833.8 |
| failed | q0 | 0.0 / – / 8.2 / 8.2 | 93.9 / – / 103.5 / 103.5 | 271.7 / – / 274.1 / 274.2 |
| failed | d0 | 0.0 / – / 2.5 / 2.5 | 88.9 / – / 97.8 / 97.8 | 267.7 / 293.9 / 1005.2 / 1005.2 |
| cpu | p0 | 0.0 / 37.0 / 1019.6 / 1019.6 | 1103.7 / 1167.8 / 1352.2 / 1352.2 | – |
| cpu | q0 | 0.0 / 36.5 / 1351.8 / 1351.8 | – | – |
| cpu | d0 | 0.0 / 11.6 / 1347.1 / 1347.1 | – | – |

- In direct mode an atomic rename installed `/bin/false` at the configured path. No
  running PID changed until the test killed it. Every successor used the original SHA-256.
  A second quarantine crash during node shutdown left that slot empty. The admitted
  ordinary request completed and all remaining children were reaped.
- Two failed starts per slot exercised increasing backoff. The third quarantine start
  exited 78 and stayed down. Changing the retained script in place blocked a durable
  restart while ordinary traffic continued.
- A fixture supplied a CPU watchdog report for an actual dispatched invocation. The
  ordinary child was killed, its worker was charged once and the next request used
  quarantine. The other two PIDs stayed the same until shutdown.
- The separate launcher test replaced the path under both enforced filters and killed
  quarantine, durable and ordinary in turn. Each affected slot stayed empty with a
  configuration error and no new generation. Other healthy slots continued to serve.
  The launcher requires a bind of the original inode. Restore the complete release
  and restart the drained node.
