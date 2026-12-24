# 0.6.4 candidate throughput against v0.6.3

At 32 clients the candidate served 10.9% more plain HTTP requests,
35.2% more Durable Object calls and 18.2% more D1 reads per second than v0.6.3.
All three rates rose in both rounds. The node spent **32–42% more CPU per request**.
The P99 ranges overlap for each load, so these runs show no consistent improvement in tail latency.

| Load | Build | Requests/s | Change | Node µs/request | Node cores | P99 ms, range | Errors |
|---|---|---:|---:|---:|---:|---:|---:|
| Plain HTTP | v0.6.3 | 5,726 | — | 155.0 | 0.89 | 13.52–14.34 | 0 |
| Plain HTTP | Candidate | 6,352 | +10.9% | 219.8 | 1.40 | 12.95–14.42 | 0 |
| Durable Object | v0.6.3 | 1,739 | — | 442.8 | 0.77 | 31.05–35.97 | 0 |
| Durable Object | Candidate | 2,352 | +35.2% | 598.8 | 1.41 | 31.85–32.28 | 0 |
| D1 read | v0.6.3 | 925 | — | 657.1 | 0.61 | 51.34–56.47 | 0 |
| D1 read | Candidate | 1,094 | +18.2% | 868.7 | 0.95 | 49.72–55.05 | 0 |

The rates use 364,047 validated replies across 12 timed windows. All 300,436 warm-up requests
also passed. The client reused its connections throughout every timed window. Each rate divides both rounds' replies by their combined elapsed time, including the last
replies. The P99 range spans the two client-side 99th percentiles. Node CPU is the change in
Linux `/proc/<pid>/stat` user and system ticks for the serving daemon across all its threads, divided
by `CLK_TCK`. Divide summed CPU seconds by replies for CPU per request or by elapsed seconds for
average cores. Worker children, peer daemons and the client are outside these CPU columns.

## One warm path per load

Both builds ran on one Linux arm64 VM (kernel 7.2.11-300.fc45.aarch64, 4 vCPUs, 11.6 GiB,
Podman 6.2.1 with Compose 5.8.1). Each of the three nodes had a four-CPU quota shared
with its children. All other node settings used Compose defaults. Each candidate daemon started four
forwarding threads. The baseline used its main thread for ingress. All nodes, the object store, the API
server and the separate load client shared the VM's 4 vCPUs. The VM used 1.88–3.00 cores on average
during the timed windows. The serving cgroup reported zero throttled periods across warm-up and
measurement. These short windows describe warm local paths at one concurrency. Sustained rates,
remote calls and other architectures can differ.

The [HTTP comparison](http-cpu.md) and [main-thread profile](../node-main-thread-profile.md)
both tested 32 clients, their highest common concurrency. The earlier profile found the main thread
near one core there. Each client kept one GET outstanding over HTTP/1.1 on the frontend network.
The [client](../../tests/cluster/database-throughput-client.mjs) checked HTTP 200 and the exact
body `[{"value":1}]`. The plain Worker returned this fixed body directly. The
[database fixture](../../tests/cluster/database-home-worker.js) called one no-op Durable Object by
name through `fetch`, or read one seeded row through D1 with
`SELECT value FROM sample WHERE id = 1`. The [driver](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/threaded-node-forwarding/release-reading.mjs) selects Worker
and object names whose homes match the database shard, then checks local ingress attempts and shard
ownership. Each build in each round used a fresh three-node cluster. Each load warmed for eight
seconds and ran for ten. Round two reversed the build and load order.

## Plain HTTP with a one-CPU client

At the end of round one, with the client capped at one CPU, the candidate served 18.5% more
plain requests per second. The client process used about 0.22–0.23 cores in both timed windows.
The limit left headroom. The candidate daemon used 1.44 cores on average, so this run does
not measure its capacity with four dedicated cores.
Only the serving node received requests. The two peers stayed in the cluster and did
background work. Their combined CPU seconds come from the change in cgroup `usage_usec`
around the entire client run, including startup, warm-up and shutdown. The serving node
columns cover the ten-second measurement. These windows are separate from the table above.

| Build | Requests/s | Node µs/request | Node cores | P99 ms | Peer CPU s | Client run s | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| v0.6.3 | 5,339 | 166.0 | 0.89 | 17.37 | 0.526 | 18.45 | 0 |
| Candidate | 6,329 | 227.4 | 1.44 | 11.27 | 0.476 | 18.16 | 0 |

## Reproduce

[Raw identities and windows](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/threaded-node-forwarding/release-reading.jsonl) include binary and kernel digests, counters,
actual timings, connection counts and errors. The two product commits are `4cf4e78ca9e2e8653c55d067465158959101c0d8`
(v0.6.3) and `30abe606e6a9d951ef68eb80c27f79d6c2230de1` (candidate). Both used Clang 19.1.7, CMake Release
(`-O3 -DNDEBUG`) and each checkout's own verified arm64 kernel. The driver uses the candidate's
cluster harness and CLI for both. Run from a `v0.7.3` checkout on Linux with Node.js 22, the
[build dependencies](../../CONTRIBUTING.md), a Compose-compatible engine and a quiet host.
The image tags use the first 12 hex digits of each commit. The candidate is the head of
[#496](https://github.com/coworkerd/coworkerd/pull/496) used for the measurement. Fetch it
if the checkout has only the squash commit.

```bash
set -euo pipefail
work=$(mktemp -d)
git cat-file -e 30abe606e6a9d951ef68eb80c27f79d6c2230de1^{commit} 2>/dev/null ||
  git fetch --no-tags https://github.com/coworkerd/coworkerd.git refs/pull/496/head
build_reading() {
  local dir="$work/$1" rev="$2"
  mkdir -p "$dir"/{src,bin,image/bin,image/docker}
  git archive "$rev" | tar -xf - -C "$dir/src"
  echo "$rev" > "$dir/source"
  (
    cd "$dir/src"
    kernel=$(python3 scripts/fetch-kernel.py)
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_C_COMPILER=clang-19 -DCMAKE_CXX_COMPILER=clang++-19 \
      -DCOWORKERD_TEST_WORKERD="$kernel/workerd"
    cmake --build build --target coworkerd coworkerd-apiserver coworkerd-launcher
    cp build/{coworkerd,coworkerd-apiserver,coworkerd-launcher} \
      "$kernel/coworkerd-threaded" "$kernel"/allowlist/coworkerd-syscalls-*.txt "$dir/bin"
    cp "$dir"/bin/* "$dir/image/bin"
    cp docker/{Dockerfile,entrypoint.sh} "$dir/image/docker"
    docker build -t "coworkerd:reading-${rev:0:12}" -f "$dir/image/docker/Dockerfile" "$dir/image"
  )
}
build_reading baseline 4cf4e78ca9e2e8653c55d067465158959101c0d8
build_reading candidate 30abe606e6a9d951ef68eb80c27f79d6c2230de1
npm ci --prefix cli
run_reading() {
  node docs/threaded-node-forwarding/release-reading.mjs "$work/$1" "$1" "$2" "$work/windows.jsonl"
}
run_reading baseline 1
run_reading candidate 1
run_reading candidate 2
run_reading baseline 2
cat "$work/windows.jsonl"
```
