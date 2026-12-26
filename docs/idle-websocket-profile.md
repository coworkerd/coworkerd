# Idle WebSocket memory and invocation ownership

Measurements and proposal by Team cow-b for issue #74. [Issue and scope](https://github.com/coworkerd/coworkerd/issues/74).

## Readings

The opening baseline and the [default stateless slot test](#default-stateless-capacity-on-a-2-gib-node)
describe the 0.6.0 execution model. For resource-based admission and the readings
for the 0.6.1 model, see the [waiting-call guide](guide/install.md#waiting-call-admission).
Later comparisons on this page identify their own product and kernel revisions.

The ordinary path added about **403 KiB** locally or **438 KiB** across the two daemons and the ordinary child when forwarded. A parked threaded DO used about **578 KiB** along the full Worker route. Most of that cost sat in the node and the ordinary intermediary. Parked sockets on one threaded object added about **6 KiB** each in the durable child, compared with **153 KiB** in the retired upstream child.

| Route | Ingress daemon | Executing daemon | Ordinary child | Durable child |
| --- | ---: | ---: | ---: | ---: |
| Local stateless | 216 | same daemon | 187 | |
| Forwarded stateless | 140 | 123 | 175 | |
| Local parked DO, threaded | 310 | same daemon | 261 | 6 |
| Local hibernated DO, retired upstream | 343 | same daemon | 277 | 153 |

Values are incremental RSS in KiB per socket. Each large population adds 3,040 sockets to 32 warmed connections. The ordinary local and forwarded children each gain one live JS context and one FD per socket. The local daemon gains two FDs. The forwarded ingress and execution daemons each gain one FD. The peer connection is shared. Both DO routes gain about three FDs per socket in the daemon and two in the ordinary child. The durable child's FD and thread totals stay fixed at both plateaus. The current DO route reports one ingress relay, two execution relays and one parked transport per socket. The former host reports zero live actors after hibernation. The old and new products use their respective kernel pins, so this is a comparison of complete backends.

The two fresh 3,072-socket runs per route agreed within 0.3 KiB per socket for the daemon and durable-child slopes. Ordinary-child slopes differed by 0.45 KiB locally, 0.04 KiB forwarded, and at most 1.97 KiB on the DO routes. Anonymous PSS followed RSS to within 1.4 KiB per socket across the measured sides. These ranges describe repeatability on this machine and workload.

Three waves of 128 binary 1 KiB messages produced 384 threaded wakes and 384 checked replies. Each wave woke the same 128 objects from retirement. Each reply gave a new actor identity and the original byte length and boundary bytes. Quiet-rate-adjusted process CPU was **0.29–0.37 ms per wake in the daemon**, **0.38–0.47 ms in the durable child** and **about 0.08 ms in the ordinary child**. The 100 Hz process counters have 10 ms resolution per counter, equivalent to 0.078 ms per message per tick in a 128-message wave. Treat the ordinary-child result as roughly one tick per wave. The application reply, transport work and ordinary intermediary are included. The fixture returns a short text acknowledgement and sends up to 16 messages at once. [Byte delivery in #124](https://github.com/coworkerd/coworkerd/pull/124).

The earlier #73 reading was 205 KiB of node RSS and 173 KiB of ordinary workerd RSS per local socket. Its forwarded slopes were 129 KiB at ingress, 112 KiB on the execution node and 162 KiB in workerd. The #149 waiting HTTP control reached 11,250 overlapping requests and added about 171 KiB of node RSS, 267 KiB of ordinary workerd RSS, four node FDs, five child FDs and one native thread per wait. That control used a different kernel, a live upstream HTTP request and a growing thread pool. It shows that a long-lived non-WebSocket exchange can have a similarly large standing cost. [#73](https://github.com/coworkerd/coworkerd/pull/73) · [#149 readings](waiting-call-capacity.md) · [Maintainer comparison](https://github.com/coworkerd/coworkerd/issues/74#issuecomment-7234117666).

#155 measured peak memory during delivery of pairs of 512 KiB messages after eight sockets had parked. The frame reservation moved from 0 to 2 MiB and back for each pair. Those readings describe traffic-dependent reservation and transient RSS. The fixture here measures the slope of resident memory against open socket count with no application traffic. [#155 measurements](https://github.com/coworkerd/coworkerd/pull/155).

## Forwarded WebSocket ingress adapter

This #209 step skips the ingress-local HTTP-over-Cap’n Proto adapter for an accepted peer WebSocket upgrade. The two nodes still each own one relay, and the authenticated peer connection still carries the request and frames. The paired runs used Linux ARM64 Release builds of baseline `dd5cbf0041dd0ff687be2b588e0ddb4da8badba2` and candidate `44415720c95408b5012538ab6cb967d3344071ca` with the same Workerd `0dc60056c344e6622317b082184035daa98ae096`. The verified ARM64 kernel archive SHA-256 was `a5d8edb44d38f8308761913223affbb8143cf972e698ad8f2a6bfee3fa504fbf`. [Scope #209](https://github.com/coworkerd/coworkerd/issues/209)

| KiB per added socket | Baseline | Candidate |
| --- | ---: | ---: |
| Ingress daemon RSS, runs 1 and 2 | 139.71, 139.74 | 88.72, 88.81 |
| Executing daemon RSS, runs 1 and 2 | 123.81, 123.78 | 123.82, 123.82 |
| Ordinary Workerd RSS, runs 1 and 2 | 175.98, 175.41 | 175.83, 175.80 |
| Ingress daemon live requested heap | 136.67 | 86.78 |
| Executing daemon live requested heap | 180.03 | 180.00 |

Mean ingress daemon RSS fell by 50.96 KiB per socket (36.47% for that daemon). The executing daemon and ordinary Workerd readings stayed within 0.42 KiB per socket of the baseline measurements. Each measured process added about one FD per socket. Thread totals were constant within each fixed-pool run.

The table gives the median of five `smaps_rollup` RSS samples at each plateau. Subtract the 32-socket value from the 3,072-socket value and divide by 3,040. Run order is shown below.

| Run | Ingress daemon RSS, KiB | Executing daemon RSS, KiB | Ordinary Workerd RSS, KiB |
| --- | ---: | ---: | ---: |
| Baseline 1 | 30,072 → 454,784 | 29,704 → 406,080 | 184,300 → 719,292 |
| Candidate 1 | 28,304 → 298,016 | 29,544 → 405,952 | 184,264 → 718,784 |
| Candidate 2 | 28,260 → 298,248 | 29,568 → 405,976 | 184,300 → 718,728 |
| Baseline 2 | 30,328 → 455,124 | 29,820 → 406,100 | 184,280 → 717,536 |

The separate gperftools 2.16 runs measured live requested bytes at 32 and 1,024 sockets. Subtract the first total from the second and divide by `992 × 1024` for KiB per socket.

| Run | Ingress live requested bytes | Execution live requested bytes |
| --- | ---: | ---: |
| Baseline | 5,961,459 → 144,789,215 | 7,398,150 → 190,271,866 |
| Candidate | 4,325,103 → 92,474,635 | 7,396,492 → 190,238,860 |

| Live requested heap, KiB/socket | Ingress base | Ingress candidate | Execution base | Execution candidate |
| --- | ---: | ---: | ---: | ---: |
| 1 KiB allocation class, chiefly KJ promise arenas | 94.00 | 58.00 | 90.00 | 90.00 |
| Cap’n Proto message segments | 8.09 | 0.00 | 0.23 | 0.23 |
| Cap’n Proto native invocation read-ahead | 0.00 | 0.00 | 64.00 | 64.00 |
| Gateway route coroutine | 9.93 | 9.93 | 0.00 | 0.00 |
| KJ HTTP input buffer | 4.00 | 4.00 | 0.00 | 0.00 |
| `WebSocketRelay` object | 1.54 | 1.54 | 1.54 | 1.54 |
| Other symbolized allocations | 19.11 | 13.31 | 24.26 | 24.23 |

The removed ingress segment is from `capnp::QueuedClient::newCall` in the local HTTP adapter. Removed 1 KiB allocations include the local WebSocket adapter’s path shortening, RPC pipelining, and the extra socket pipe pump. Ingress amortizes peer read-ahead across sockets. Execution still holds one native per-invocation read-ahead buffer and the promise state of its relay and transport.

Run the [forwarded profile driver](../tests/cluster/idle-websocket-profile.mjs) from one checkout with the verified kernel and the two separately built binary directories. Each fresh project has three nodes. The driver waits for live membership with node 2 as the Worker's home, verifies one ingress relay on node 1 and one execution relay on node 2 per socket, and checks stable process identities, HTTP 200 at load, and ordered WebSocket replies. The accepted runs used the same 10-vCPU Linux 6.12.76-linuxkit ARM64 guest with 7.75 GiB RAM. Sampled unrelated Docker CPU stayed at or below 0.01%. Keep path timing disabled during these captures. [Build setup](../tests/cluster/README.md#requirements-and-commands)

```sh
# Set kernel, base_bin, and candidate_bin to the verified kernel and build directories.
COWORKERD_CLUSTER_BIN_DIR="$base_bin" node tests/cluster/idle-websocket-profile.mjs "$kernel" forwarded base-rss-1.jsonl 3072
COWORKERD_CLUSTER_BIN_DIR="$candidate_bin" node tests/cluster/idle-websocket-profile.mjs "$kernel" forwarded candidate-rss-1.jsonl 3072
COWORKERD_CLUSTER_BIN_DIR="$candidate_bin" node tests/cluster/idle-websocket-profile.mjs "$kernel" forwarded candidate-rss-2.jsonl 3072
COWORKERD_CLUSTER_BIN_DIR="$base_bin" node tests/cluster/idle-websocket-profile.mjs "$kernel" forwarded base-rss-2.jsonl 3072

# Use a fresh writable profiler directory for each build and the gperftools wrapper below.
COWORKERD_CLUSTER_BIN_DIR="$base_bin" COWORKERD_74_HEAP_PROFILE="$base_profile" \
  node tests/cluster/idle-websocket-profile.mjs "$kernel" forwarded base-heap.jsonl 1024
COWORKERD_CLUSTER_BIN_DIR="$candidate_bin" COWORKERD_74_HEAP_PROFILE="$candidate_profile" \
  node tests/cluster/idle-websocket-profile.mjs "$kernel" forwarded candidate-heap.jsonl 1024

(
  set -e
  export COWORKERD_CLUSTER_BIN_DIR="$candidate_bin"
  for case in websocket-forwarded-placement websocket-local-placement websocket-admission upgrade-request-lease local-http-relay; do
    node tests/cluster/run.mjs "$kernel" "$case"
  done
)
```

In the profile JSONL, `baseline.samples` and `loaded.samples` report `node-1.daemon`, `node-2.daemon` and `node-2.ordinary`. The heap profiler writes separate `node-1.0001.heap` and `node-1.0002.heap` snapshots for ingress, and the corresponding `node-2` snapshots for execution. Check the snapshot mappings when resolving stack addresses against each build's daemon. The forwarded regression enables the path marker and checks it on a declined upgrade, a normal close, and execution-side rotation, together with peer placement, ordered replies and per-message budget renewal. [Heap setup](#reproduction-and-uncertainty)

## Same-node waiting HTTP

The local HTTP bridge cut in #218 removes the in-process HTTP-over-Cap’n Proto adapters for GET and HEAD with known zero body length. The paired runs used corrected #212 head `b23428a19d3710daca6064757ab54c17cd5bbc36` and HTTP head `f5491254df136865e186716460daadd7539a7954`, with Workerd `0dc60056c344e6622317b082184035daa98ae096` on both sides. [#212](https://github.com/coworkerd/coworkerd/pull/212) · [#218](https://github.com/coworkerd/coworkerd/pull/218)

| KiB per added wait | SSE base | SSE direct | Upstream headers base | Upstream headers direct |
| --- | ---: | ---: | ---: | ---: |
| Node RSS | 171.52 | 113.02 | 180.99 | 140.70 |
| Ordinary Workerd RSS | 179.86 | 182.60 | 192.95 | 191.96 |
| Node live requested heap | 226.10 | 169.13 | 236.08 | 196.64 |
| 1 KiB allocation class | 106.00 | 71.00 | 98.00 | 79.00 |
| Cap’n Proto message segments | 16.09 | 0.03 | 16.09 | 0.03 |

Each route used one baseline/candidate pair per allocator. Node RSS dropped by 58.50 KiB per SSE stream and 40.29 KiB per upstream wait. The two 8 KiB local message segment stacks disappeared on both routes. The 64 KiB native transport read-ahead and 9.93 KiB gateway route coroutine remained. FD slopes held at about two in the node and one in Workerd for SSE, and four and two for upstream waits. Thread counts stayed fixed within each run. This was a Linux ARM64 Docker guest on the same Mac16,1, with unrelated Docker CPU at or below 0.01% in the reported runs.

Build the two revisions as in [Cluster setup](../tests/cluster/README.md#requirements-and-commands), using the same verified kernel directory and toolchain. Pass each build's binaries to the same [waiting HTTP driver](../tests/cluster/waiting-http-profile.mjs), once per mode. Run sequentially on a quiet engine. The driver starts a fresh single-node project, checks a first event on every SSE stream or a matching count of real origin requests held before headers, and checks HTTP 200 on the loaded node. The slow route also verifies every released response. The driver samples five `smaps_rollup` readings at 32 and 512 waits and records the raw samples, process identities and median RSS deltas per added wait.

```sh
export COWORKERD_CLUSTER_BIN_DIR=/path/to/build
node tests/cluster/waiting-http-profile.mjs "$kernel" sse sse-rss.jsonl
node tests/cluster/waiting-http-profile.mjs "$kernel" slow slow-rss.jsonl
```

For each mode, rerun with `COWORKERD_74_HEAP_PROFILE` set to a fresh writable directory using the [gperftools wrapper below](#reproduction-and-uncertainty) and a new JSONL output name. The driver signals the daemon at both plateaus and records the live requested byte totals and checksums for `node-1.0001.heap` and `node-1.0002.heap`. The RSS slopes above use the production allocator runs.

## Parked Durable Object ownership

On product `3b8bd164b0f6d8006616a2cdfdaec2a2253f198e` with Workerd `0dc60056c344e6622317b082184035daa98ae096`, a local pass-through has three owners. The public ingress and both execution roles run in the same daemon for this route, so their process memory is reported together.

| Owner | Resident home | Parked | After a home adopts the parked socket |
| --- | --- | --- | --- |
| Node | The ingress place and client transport, ordinary execution relay, and managed Durable Object relay. The managed registry identifies the current home invocation and generation. | The same client and ordinary relay path. The managed relay drops its home process reference and keeps the socket identity, frame position, tags, attachment, automatic response and any facet startup data. Automatic responses stay on the node. | The same socket and relay path. The managed relay reattaches to the adopted home invocation and resumes ordered delivery using the saved snapshot. |
| Ordinary child | The accepted invocation transport and the reverse Binding fetch transport carrying the upgrade. | Both transports still carry the socket. The node's ordinary `inFlight` count has already returned. | The same transports remain open. An incoming application frame can wake the Durable Object without starting a new ordinary request for the original upgrade. |
| Durable child | The home owns the actor and its managed WebSocket endpoint. Acknowledging managed transport configuration settles the initial upgrade's unused home response pipe. | The actor root and home session have retired. The child process stays available to run a later event. | The new home recreates the managed endpoint and actor state from the snapshot before running the event. |

Current home adoption restores an endpoint for the Durable Object. The planned pass-through handoff transfers the socket away from the original ordinary invocation and Binding fetch after authenticated acknowledgement. The #209 acceptance check for that handoff is release of both ordinary attempt references with the client socket still live. [Managed upgrade and home registration](https://github.com/coworkerd/coworkerd/blob/418ad8c41b9c5d291ef435c58abf1c8ee59b85dc/node/main.c%2B%2B#L4922) · [Parked record](../node/parked-websocket.h#L73) · [Home adoption](https://github.com/coworkerd/coworkerd/blob/418ad8c41b9c5d291ef435c58abf1c8ee59b85dc/node/main.c%2B%2B#L8385) · [Execution model](execution-model.md#waiting-connections-in-the-node-209)

Use the `threaded-phases` mode to sample the resident and parked states at 32 and a larger number of sockets on one object, then sample the loaded population again after home adoption. One fixture `waitUntil` per resident plateau keeps the home present through the readings. Each stage records the node, ordinary child and durable child identities, RSS, PSS, FD and thread counts and role-specific lifecycle state. The driver checks that process identities remain stable, an unrelated HTTP request succeeds while the sockets stay open, a replacement actor can answer with the saved attachment, and relay places and frame credits return after disconnect. The optional heap capture is a separate node-only run. The original `threaded` mode still reproduces the historical parked-only measurement.

```sh
node tests/cluster/idle-websocket-profile.mjs "$kernel" threaded-phases parked-phases.jsonl 512
node tests/cluster/run.mjs "$kernel" websocket-parked-lifecycle
```

### Native ARM64 readings

Two fresh Linux ARM64 clusters ran the same Release binaries, kernel and fixture `bae5b63ae5ca183e3747ba463da7e0ce7644d114`. The single node and both children stayed in the same generation within each run. The Docker Linux 6.12.76 guest had ten CPUs and 7.75 GiB RAM. Unrelated container CPU was at most 0.01% in the sampled guard intervals. Each cell subtracts the median of five 32-socket samples from the median of five 512-socket samples and divides by 480. [Raw samples, identities, binary digests and exits](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/idle-websocket-profile/parked-native-rss.jsonl)

| Process | Resident RSS, KiB/socket, runs 1 / 2 | Parked RSS, KiB/socket, runs 1 / 2 | Added FDs/socket, resident and parked |
| --- | ---: | ---: | ---: |
| Node daemon | 425.39 / 448.19 | 425.25 / 448.48 | about 3 |
| Ordinary child | 222.53 / 223.78 | 222.45 / 223.54 | 2 |
| Durable child | 226.81 / 234.38 | 19.12 / 17.52 | 0 |

At 512 sockets, parking dropped the durable child's RSS by 100,804 and 104,956 KiB and returned its four resident-root descriptors. The home count stayed at one and the resident root count dropped from one to zero. Re-adoption restored four descriptors and added 176 and 396 KiB of RSS on this immediate plateau, after the original upgrade traffic. The ordinary child kept 3,272 FDs through all three 512-socket phases. The daemon retained 512 ingress places and 1,024 execution relays through those phases. Thread counts stayed at 5, 571 and 22 for the daemon, ordinary child and durable child. Anonymous PSS followed the same pattern as RSS.

The production-allocator samples after disconnect had zero ingress places, execution relays, and reserved frame bytes. Daemon FDs fell from 1,625 and 1,622 to 86, and ordinary FDs fell from 3,272 to 2,248. Their RSS stayed near the loaded plateau. In the separate heap run, daemon live requests fell from 183,591,074 bytes parked to 3,277,513 bytes after disconnect. The older #198 parked reading used a different product, kernel, fixture and population. Use these same-binary comparisons to assess the phase change. [Original #198 methodology](#reproduction-and-uncertainty)

### Live node allocations by stack

The separate gperftools 2.16 run used the same 32→512 populations. Requested heap rose from 13,149,808 to 183,782,635 bytes with the home resident and from 13,051,518 to 183,591,074 bytes with the sockets parked. The table divides each stack's signed live-byte difference by `480 × 1024`. The compressed report contains the individual signed stacks, allocation counts and six snapshot checksums. [Symbolized allocation stacks and totals](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/idle-websocket-profile/parked-native-heap-stacks.json.gz)

| Node allocation | Resident, KiB/socket | Parked, KiB/socket |
| --- | ---: | ---: |
| 1 KiB allocation class | 154.00 | 153.80 |
| `CoarseTwoPartyClient` ordinary invocation read-ahead | 64.00 | 64.00 |
| `CoarseTwoPartyServer::Accepted` reverse Binding read-ahead | 64.00 | 64.00 |
| `GatewayService::routeRequest` frame | 9.93 | 9.93 |
| KJ HTTP input buffers | 8.00 | 8.00 |
| RPC connection-state objects | 4.95 | 4.95 |
| `WebSocketRelay` objects | 3.08 | 3.08 |
| Cap’n Proto message segments | 0.26 | 0.26 |
| Other allocation stacks | 38.93 | 38.95 |
| **Total** | **347.15** | **346.96** |

Within the parked 1 KiB class, the largest named stack groups touch the HTTP-over-Cap’n-Proto adapters (31.00 KiB/socket), RPC system (30.00), `WebSocketRelay` (21.00), KJ HTTP server connection (19.93) and gateway (17.93). Each stack is assigned once, so these are groupings of observed stacks. They include promise branches for disconnection, WebSocket writers and settlement. At a fixed 512 sockets, parking changed node live heap by −191,561 bytes and re-adoption by +127,596 bytes. Both 64 KiB-per-socket read-ahead stacks persisted across the resident and parked populations.

The profile uses a configured ingress allowance to reach both populations. The existing descriptor planner reserves two daemon descriptors per ingress place against the process pool reserve and hard `RLIMIT_NOFILE`, with a default of 2,048 places. The three daemon FDs and two ordinary-child FDs per parked socket include existing transport ownership. After authenticated pass-through handoff and resource-based admission are in place, run the parked fill with production defaults and independent memory and descriptor constraints. Record the first named refusal, the successful HTTP and socket traffic before it, and progress after returning resources on the same generation. Account for queued durable messages through the separate frame byte budget. [Ingress descriptor planner](../node/ingress-descriptors.h) · [Admission and session contracts](execution-model.md#nodeprocess-sessions-208) · [Maintainer’s acceptance order](https://github.com/coworkerd/coworkerd/issues/209#issuecomment-7270182344)

## Parked socket handoff by route

Linux ARM64 Release baseline `cafc0074b73f2e861c27df22b9b3ab7be1555cf2` and candidate
`2e972f97ea590580693df85fcdc0375020bb9e76` used the same Workerd `bdebde7dbece225ca3ce81f4e282bc200f48b34c`.
Each route adds sockets to one threaded DO with one measured ordinary child and one
measured durable child. All sockets use the ordinary Worker upgrade and reverse DO
binding, and the fixture verifies the handoff disposition on the candidate. I, E and H
are ingress, ordinary execution and durable home, respectively. These are paired
0 / 512 / 512 / 512 / 0 connection plateaus. The last plateau follows disconnect
and registry drain. The fixture checks an unrelated HTTP response while parked,
then wakes a replacement actor that echoes the three original binary bytes and
the saved attachment. Process generations stay stable within each run.

Each daemon cell is **RSS MiB / FDs / live requested MiB**. Child cells are **RSS
MiB / FDs**. RSS and descriptors use medians of five samples with the production
allocator. Requested bytes come from separate, identically configured gperftools
2.16 daemon runs. The child processes run with the production allocator in both
sets. These are local Linux 6.10.14 ARM64 readings on an eight-vCPU Docker guest.

### I = E = H

| Build and process | Before upgrade | After upgrade and handoff | Parked | After wake | After close |
| --- | ---: | ---: | ---: | ---: | ---: |
| baseline node-1 daemon | 27.8 / 27 / 1.6 | 245.1 / 1052 / 150.3 | 245.2 / 1048 / 150.0 | 245.2 / 1049 / 150.1 | 245.5 / 23 / 3.4 |
| baseline node-1 ordinary | 58.8 / 19 | 175.4 / 531 | 175.4 / 531 | 175.4 / 531 | 175.9 / 13 |
| baseline node-1 durable | 25.0 / 16 | 170.9 / 25 | 62.4 / 21 | 62.5 / 25 | 65.2 / 21 |
| candidate node-1 daemon | 27.9 / 27 / 1.6 | 137.3 / 539 / 37.8 | 137.4 / 535 / 37.6 | 137.4 / 540 / 37.7 | 147.4 / 23 / 3.4 |
| candidate node-1 ordinary | 58.9 / 19 | 71.6 / 13 | 71.7 / 13 | 71.7 / 13 | 71.7 / 13 |
| candidate node-1 durable | 25.0 / 16 | 172.5 / 25 | 63.9 / 21 | 64.3 / 25 | 67.1 / 21 |

### I ≠ E = H

| Build and process | Before upgrade | After upgrade and handoff | Parked | After wake | After close |
| --- | ---: | ---: | ---: | ---: | ---: |
| baseline node-1 daemon | 27.6 / 27 / 1.6 | 73.4 / 538 / 46.3 | 73.4 / 535 / 46.2 | 73.4 / 535 / 46.2 | 34.1 / 25 / 2.1 |
| baseline node-2 daemon | 28.0 / 27 / 1.6 | 237.2 / 541 / 142.1 | 237.2 / 537 / 141.7 | 237.2 / 538 / 141.8 | 72.6 / 25 / 3.8 |
| baseline node-2 ordinary | 59.0 / 19 | 175.5 / 531 | 175.5 / 531 | 175.6 / 531 | 176.1 / 13 |
| baseline node-2 durable | 25.4 / 16 | 171.4 / 25 | 63.0 / 21 | 63.2 / 25 | 65.7 / 21 |
| candidate node-1 daemon | 27.7 / 27 / 1.6 | 72.3 / 538 / 45.1 | 72.4 / 535 / 45.1 | 72.4 / 539 / 45.1 | 34.1 / 23 / 2.0 |
| candidate node-2 daemon | 28.2 / 26 / 1.6 | 123.3 / 28 / 26.5 | 123.3 / 24 / 26.4 | 123.3 / 29 / 26.5 | 52.8 / 24 / 3.7 |
| candidate node-2 ordinary | 59.0 / 13 | 71.7 / 13 | 71.7 / 13 | 71.7 / 13 | 71.7 / 13 |
| candidate node-2 durable | 25.5 / 16 | 169.1 / 25 | 62.7 / 21 | 63.2 / 25 | 65.7 / 21 |

### I = E ≠ H

| Build and process | Before upgrade | After upgrade and handoff | Parked | After wake | After close |
| --- | ---: | ---: | ---: | ---: | ---: |
| baseline node-1 daemon | 27.8 / 27 / 1.6 | 149.4 / 1051 / 148.6 | 149.5 / 1048 / 148.4 | 149.5 / 1048 / 148.4 | 44.6 / 24 / 2.4 |
| baseline node-1 ordinary | 59.0 / 19 | 175.5 / 531 | 175.5 / 531 | 175.5 / 531 | 176.1 / 13 |
| baseline node-2 daemon | 26.9 / 25 / 1.5 | 113.0 / 28 / 31.4 | 113.0 / 24 / 31.2 | 113.0 / 25 / 31.3 | 50.7 / 25 / 3.6 |
| baseline node-2 durable | 25.5 / 16 | 171.1 / 25 | 62.0 / 21 | 62.4 / 25 | 65.2 / 21 |
| candidate node-1 daemon | 27.9 / 27 / 1.6 | 77.1 / 538 / 44.5 | 77.1 / 535 / 44.5 | 77.3 / 536 / 44.5 | 43.6 / 28 / 2.2 |
| candidate node-1 ordinary | 59.0 / 19 | 71.1 / 13 | 71.1 / 13 | 71.1 / 13 | 71.1 / 13 |
| candidate node-2 daemon | 27.2 / 25 / 1.5 | 94.1 / 28 / 16.5 | 94.1 / 24 / 16.4 | 94.1 / 25 / 16.5 | 47.0 / 29 / 3.4 |
| candidate node-2 durable | 25.4 / 16 | 171.2 / 25 | 62.5 / 21 | 62.8 / 25 | 65.7 / 21 |

### I ≠ E ≠ H

| Build and process | Before upgrade | After upgrade and handoff | Parked | After wake | After close |
| --- | ---: | ---: | ---: | ---: | ---: |
| baseline node-1 daemon | 27.7 / 27 / 1.6 | 73.5 / 538 / 46.3 | 73.5 / 535 / 46.2 | 73.6 / 536 / 46.2 | 34.1 / 23 / 2.1 |
| baseline node-2 daemon | 28.0 / 26 / 1.6 | 141.2 / 540 / 140.5 | 141.3 / 537 / 140.2 | 141.3 / 538 / 140.2 | 51.5 / 24 / 2.8 |
| baseline node-2 ordinary | 59.0 / 13 | 175.4 / 531 | 175.4 / 531 | 175.4 / 531 | 176.0 / 13 |
| baseline node-3 daemon | 27.1 / 25 / 1.5 | 110.4 / 28 / 31.4 | 110.4 / 24 / 31.2 | 110.4 / 26 / 31.3 | 50.6 / 24 / 3.6 |
| baseline node-3 durable | 25.5 / 16 | 171.1 / 25 | 62.8 / 21 | 62.8 / 25 | 65.2 / 21 |
| candidate node-1 daemon | 27.7 / 27 / 1.6 | 72.3 / 538 / 45.1 | 72.3 / 535 / 45.1 | 72.3 / 539 / 45.1 | 33.8 / 23 / 2.0 |
| candidate node-2 daemon | 28.0 / 27 / 1.6 | 65.9 / 27 / 33.4 | 65.9 / 24 / 33.4 | 65.9 / 28 / 33.4 | 46.3 / 24 / 2.5 |
| candidate node-2 ordinary | 59.0 / 19 | 71.1 / 13 | 71.1 / 13 | 71.1 / 13 | 71.1 / 13 |
| candidate node-3 daemon | 27.1 / 25 / 1.5 | 106.9 / 28 / 16.4 | 106.9 / 24 / 16.3 | 106.9 / 29 / 16.4 | 45.4 / 24 / 3.4 |
| candidate node-3 durable | 25.5 / 16 | 171.2 / 25 | 62.4 / 21 | 62.5 / 25 | 65.3 / 21 |

### Cost of an added parked socket

Each row sums the measured nodes and children for that route. Subtract the 32-socket
parked plateau from the 512-socket parked plateau and divide by 480. RSS includes
each measured process's resident pages, including shared pages counted in that
process. Requested heap sums the daemons.

| Route | RSS KiB, baseline → candidate | FDs, baseline → candidate | Requested KiB, baseline → candidate |
| --- | ---: | ---: | ---: |
| I = E = H | 689.1 → 250.1 | 2.99 → 0.99 | 296.7 → 71.9 |
| I ≠ E = H | 768.9 → 307.6 | 2.98 → 0.98 | 369.2 → 136.4 |
| I = E ≠ H | 664.0 → 249.2 | 2.98 → 0.98 | 352.6 → 115.1 |
| I ≠ E ≠ H | 736.0 → 353.4 | 2.98 → 0.97 | 425.2 → 179.7 |

The ordinary child held 13 FDs at both parked plateaus on all four candidate
routes. The baseline ordinary child added about one FD per open socket.
The candidate ordinary child also returned its copy-owner and node-side
in-flight counters to zero while the full socket population remained open.

The execution daemon's 64 KiB Cap’n Proto `BufferedMessageStream` read-ahead
stack and 8 KiB `MallocMessageBuilder` segment stack disappear from the parked
per-socket samples on all four routes. The largest named live ingress stacks
on the candidate are `GatewayService::routeRequest` (10.70 KiB/socket), the
KJ HTTP server connection input buffer (4.00), and the relay created by
`ExecutionResponse::acceptWebSocket`, `ExecutionResponse::completePeerHandoff`
or `HttpForwarder::Exchange::acceptWebSocket` (1.63). The durable-home daemon
retains the managed relay (1.63) and `WebSocketRelay::pumpManaged` (1.42).
The three-node execution daemon retains a 1.63 KiB relay on the existing peer
leg, plus `AdmissionHttpService::request` (1.10),
`CapnpToKjHttpServiceAdapter::request` (1.02), and
`CapnpToKjWebSocketAdapter::shortenPath` (1.00).

### First resource refusals and recovery

Two fresh single-node clusters used the candidate binaries, default admission
and process-pool policies, four container CPUs, and a 2 GiB cgroup with swap
disabled. The descriptor run set soft and hard `RLIMIT_NOFILE=4096`. The
memory run kept the host defaults and sampled between batches.

| Limit | Parked at first refused upgrade | HTTP 503 receipt | After 16 normal closes | After next successful upgrade | After drain |
| --- | ---: | --- | ---: | ---: | ---: |
| Descriptors | 1,470 | `WEBSOCKET_NODE_CAPACITY` / `node descriptors` | 1,454 | 1,455 | 0 |
| Memory | 4,225 | `OVERLOADED` / `node memory` | 4,209 | 4,210 | 0 |

Both refusals reported `dispatched: false` and `retryable: true`. HTTP and
an existing socket's request/reply succeeded below the boundary, at refusal,
and after the closes. New upgrades resumed on the same daemon and child
generations. After paced disconnect of the remaining sockets, ingress,
execution and parked registries returned to zero. Daemon FDs fell from
1,503 to 34 in the descriptor run and from 4,254 to 34 in the memory run.
The memory refusal was the daemon's WebSocket budget with the cgroup still in
the green band. The post-refusal sample was taken once all sockets had parked.
Both cgroups recorded zero OOM events and zero kills.

[Per-process readings, signed allocation stacks, binary digests and fill receipts](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/idle-websocket-profile/parked-handoff-arm64.json.gz)

## Where the daemon heap goes

We took signal-triggered gperftools 2.16 profiles at 32 and 1,024 idle connections in separate runs and subtracted live allocation requests by stack. The table uses KiB per added connection. This profiler substitutes tcmalloc for the node's allocator, so these are requested bytes. The RSS table uses the uninstrumented shipping allocator, whose committed pages, rounding and retained free memory differ. [Allocation deltas and snapshot checksums](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/idle-websocket-profile/heap-attribution.jsonl) · [Heap snapshots](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/idle-websocket-profile/heap-profiles.tar.gz).

| Live allocation path or class | Local stateless | Forwarded ingress | Forwarded execution | Parked threaded DO |
| --- | ---: | ---: | ---: | ---: |
| 1 KiB allocation class, chiefly KJ promise arenas | 139.0 | 92.0 | 89.0 | 200.0 |
| Cap'n Proto buffered stream read-ahead | 64.0 | 0.0 | 64.0 | 128.0 |
| Cap'n Proto message segments | 16.1 | 8.1 | 0.2 | 16.3 |
| KJ HTTP input buffers | 4.0 | 4.0 | 0.0 | 8.0 |
| Public gateway route coroutine | 9.9 | 9.9 | 0.0 | 9.9 |
| `WebSocketRelay` objects | 3.0 | 1.5 | 1.5 | 4.6 |
| Other live allocations | 34.0 | 21.0 | 24.9 | 53.4 |
| **Total live allocation increase** | **270.1** | **136.5** | **179.7** | **420.3** |

The 1 KiB class includes long-lived promise chains in the HTTP-over-Cap'n Proto upgrade, two-way pumps, cancellation and capability adapters. KJ allocates a 1 KiB arena for many of these chains. The relay objects themselves are 1,560 bytes each, while the pipes, pump branches and surrounding RPC promises occupy the larger classes. The client HTTP reader's 4 KiB input buffer and the 10,168-byte gateway coroutine appear only at the public entry point. The local DO path adds a second HTTP input buffer on the Binding path. [KJ promise arenas](https://github.com/capnproto/capnproto/blob/59cc025fa0c04d083aafb57604a28e72eb506037/c%2B%2B/src/kj/async-inl.h#L149-L184).

Each ordinary invocation's Unix stream holds one 64 KiB `BufferedMessageStream` read-ahead allocation at the node endpoint. The additional read-ahead for the DO route comes from the reverse connection accepted by `BindingRpcService::connect()`. The forwarded ingress amortizes its peer connection's read-ahead buffer across sockets, while each execution relay has its own connection to workerd. Per-call state also appears as message segments, HTTP request state and Cap'n Proto connection state. The profile includes about 2.5 KiB per ordinary child-facing native connection in Cap'n Proto connection-state bookkeeping. [Stream constructor](https://github.com/capnproto/capnproto/blob/59cc025fa0c04d083aafb57604a28e72eb506037/c%2B%2B/src/capnp/serialize-async.c%2B%2B#L581-L594) · [Invocation setup](../node/process-pool.c++).

The child figures come from process samples and ownership checks. The ordinary child retains transport and invocation state, including the live JS handler on the stateless route. On the DO route it holds two socket FDs per connection even after its JS context count returns to baseline. The threaded durable child drops its resident root and home session and the node retains the parked transport. The upstream child keeps the hibernation socket transport inside workerd while evicting the actor. The child measurements group these costs at process level.

## Which calls and threads stay live

An ingress upgrade holds its inbound WebSocket place until the relay ends. At 101, the execution response calls `AdmissionSlot::finish()`. It returns the node placement slot and calls `ProcessCall::finish()`, which returns the node's process in-flight count and tenant permit. `InvocationConnection` keeps the native RPC connection alive while the returned HTTP/WebSocket capabilities are still referenced. The relay holds the invocation lease and generation identity for message renewals, limits, close and drain. [Upgrade and relay](../node/main.c++) · [Native RPC connection](../node/process-pool.c++).

In the ordinary kernel, `Response::send()` couples the returned WebSocket to the response transport. A stateless Worker can run a message or close handler against state captured by fetch. `runOrdinaryThread()` serves one accepted Cap'n Proto session on the thread's event loop through session end and background settlement. An idle socket therefore holds one native invocation slot and exclusive call loop. On this pin the ordinary process creates the configured call loops at startup, so a fixed-limit comparison can show zero extra Linux threads while a socket makes one existing thread unavailable for other invocations. The 256 KiB per-slot memory reservation is configured separately and is already present at both memory plateaus. [Response coupling](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/api/http.c%2B%2B#L1348-L1365) · [Eager pool and invocation loop](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/threaded/threaded-server.c%2B%2B#L4486-L4513) · [Session settlement](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/threaded/threaded-server.c%2B%2B#L4706-L4746).

In both the local and forwarded tests with 64 ordinary slots and 32 sockets, 32 of the process's `cwkd-call` threads waited in epoll and 32 in the idle mailbox. With 64 idle sockets all 64 loops waited in epoll, even though node placement and its ordinary process in-flight count were zero. An ordinary HTTP request timed out at the fixture's three-second deadline in each case. After a WebSocket closed normally, HTTP returned 200 and the call-loop sample again found one thread in the idle mailbox. Two messages on a surviving connection confirmed that the Worker retained handler state and order.

The first #186 delivery keeps the ordinary socket's native credit and loop for compatibility. The agreed follow-up is a socket owner that can multiplex many idle sockets on a small number of loops. [#186](https://github.com/coworkerd/coworkerd/issues/186) · [Maintainer decision](https://github.com/coworkerd/workerd/pull/41#issuecomment-7246343816).

## Default stateless capacity on a 2 GiB node

This section describes the 0.6.0 thread-and-slot model. See the
[waiting-call guide](guide/install.md#waiting-call-admission) for current capacity readings.

Two fresh Linux ARM64 nodes ran the pinned product with a cgroup v2 limit of 2,147,483,648 bytes and zero node swap. The Docker guest had 7.75 GiB of RAM. The configuration used product defaults for the ordinary process pool, quarantine and durable processes, placement, and WebSocket allowance. One ordinary workerd generation served the socket upgrades and the plain HTTP probes in each run.

| Idle sockets | Plain HTTP to the same ordinary process |
| --- | --- |
| 511 | HTTP 200 in both runs |
| 512 | Client deadline expired at 3 seconds in both runs |
| 511 after closing one socket | HTTP 200 in both runs |

Each node derived a 512-slot native invocation ceiling from the default planner and reported 2,048 ingress WebSocket places. The 513th attempted upgrade also hit the 3-second client deadline. With all 512 sockets open, node placement and node-side process in-flight counters were zero. The node cgroup used about 348 MiB with no memory-limit, OOM or task-limit events. The ordinary child and daemon stayed in the same generations throughout. The first limit was the ordinary process's native slots, sized at the planner's 512-slot floor for the measured 327.68 MiB process memory share. The timeout describes the client observation. [Raw readings](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/idle-websocket-profile/default-capacity-2gib.jsonl) · [Default ceiling planner](../node/eager-call-admission.h).

By planner arithmetic, a 16 GiB node with default settings and sufficient host task and descriptor headroom starts with **2,621 native call slots per ordinary process** and **2,048 ingress WebSocket places**, so the ingress ceiling is reached first.

Run the default-capacity fixture on a Linux Docker guest with enough physical RAM for the node cgroup. The second argument is the provisioned node size in GiB. It accepts 2 or 16. The fixture checks the actual cgroup limit and available guest RAM, opens idle sockets to the lower reported ceiling, probes the ordinary HTTP route at the boundary, and attempts one extra upgrade.

```sh
node tests/cluster/websocket-default-capacity.mjs "$kernel" 2 default-capacity-2gib.jsonl
```

## Proposal

1. Try a lazy 8 KiB initial read-ahead for each idle invocation stream, with bounded growth during I/O. The maximum requested-byte saving is 56 KiB per ordinary execution-side socket and 112 KiB on the two-stream local DO path. Target the long-lived promise graph next. Returning half of the measured 1 KiB class by retiring upgrade paths and reducing retained promise chains would leave about 145 KiB of requested daemon heap locally, 91 KiB at forwarded ingress, 79 KiB at forwarded execution and 208 KiB on the local DO route if the other classes held steady. Treat these as allocation budgets for a prototype. Measure actual RSS and throughput. Verify streaming HTTP, upgrades with pipelined bytes, fragmented input, ping/pong, close and abort, peer reuse, and memory after a close/drain wave.
2. Give stateless upgrades a socket session owner with a separate capacity budget for socket memory, native descriptors and active callbacks. Start the upgrade on the chosen socket loop so the live KJ and JS contexts keep their affinity. At 101, after successful ownership handoff and settlement of fetch-owned work, return the ordinary execution credit and exclusive-loop claim. Keep the per-socket transport and handler state, lease, limits, generation identity and close/drain semantics charged through terminal cleanup. Apply backpressure to active message work and keep order within each socket. A bounded socket executor can multiplex idle loops while retaining JS handler state across messages.
3. Verify the split locally and across a peer. At a fixed ordinary limit, fill the ingress with idle sockets and send a normal HTTP request into the same ordinary generation. Check ingress places, node admission, native credits, loop states and FDs independently. Exercise message state and order after an idle timeout, normal close, abrupt disconnect and 1001 on rotation. Observe once-only resource return. Measure scaling over at least two socket populations. Keep the 2,048 ingress default through that work. A 4,096-place candidate with a 432 MiB incremental daemon budget needs at most 108 KiB per socket in an all-local case. The current stateless route takes about 432 MiB at 2,048, and the current parked DO route would take about 621 MiB. A higher shared ceiling needs evidence for the supported socket mix, including routed execution load on the same node. Continue to budget FDs, kernel socket memory and in-progress frames.

## Reproduction and uncertainty

The measurements ran on an Apple M4 Mac16,1 with 24 GiB RAM and macOS 26.6.2 (25G83). Docker Desktop used a Linux 6.12.76-linuxkit ARM64 guest with ten vCPUs and 7.75 GiB RAM, Engine 29.5.3 and Compose 5.1.4. The client ran on the Mac with Node.js 26.2.0. Runs were sequential. Existing idle containers stayed running. Other-container CPU was below the 5% preflight threshold. The raw readings include host load averages and anonymous CPU utilization samples for host processes and other Docker containers before and after each run. [Raw readings](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/idle-websocket-profile/measurements.jsonl).

The current daemon, control plane and launcher are Release builds of `fd09f9740ce1e4e303cf0b1f5cd9151c17be630a` with Clang 19.1.7, Debian 13 and Cap'n Proto `59cc025fa0c04d083aafb57604a28e72eb506037`. The measurement checkout also includes `f5bf5c4118f75d031fa667631e7c86916b841b5a`, whose CMake change only affects the separate forwarding microbenchmark executable. The kernel archive SHA-256 is `d726b95ab9204e4ca6ae47acb45a9c29904bdec9f1bcd9259571bc47534fd552` for workerd `0066610062c54d89c5cc4166665039fcb999c6e0`. The retired upstream comparison used the same toolchain on `036cef216f1452b636a4604b79f8144d98af3a5f`, the parent of #161, and that revision's ARM64 archive `27a736d13617f97c88a3e2b09558a55f5ed5ced21df1c60e5e98c511a652d5a8`. Both archives passed the checkout's archive verification. [Binary and archive checksums](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/idle-websocket-profile/build-receipt.txt) · [#161](https://github.com/coworkerd/coworkerd/pull/161).

The driver uses the existing cluster package build, deployment and teardown. It reuses the WebSocket receiver behavior and residency proof. Only node 2 has an ordinary process in the forwarded fixture, which pins execution away from ingress. The large runs set the ordinary call ceiling to 3,104. The driver records five `smaps_rollup` readings at each population and uses the median. RSS includes shared resident pages. PSS and anonymous PSS are cross-checks. The slopes exclude the client's process, kernel socket buffers, fixed child startup costs and TLS. [Ordinary fixture](../tests/cluster/websocket-memory.mjs) · [DO frame fixture](../tests/cluster/websocket-frame-memory.mjs) · [DO wake fixture](../tests/cluster/durable-wake-measure.mjs).

A hibernating DO memory run uses one object for all connections, in a single-node cluster. It verifies that every threaded socket has parked, with zero resident roots and home sessions. On the historical checkout it waits for zero resident actors on the upstream host. A post-sample message must observe a different actor identity. The CPU run uses a different object per socket so each 1 KiB message can be checked as a wake from a retired root. It records process CPU ticks for the node, ordinary process and durable process during each wake wave and a quiet window before it. Those ticks cover the wake, handling and small ACK through the public Worker route.

Separate x86-64 wake-latency results are available for both backends. [Historical upstream baseline](threaded-durable-baseline.md) · [Threaded acceptance](threaded-durable-acceptance.md).

Build each checkout and install its CLI dependencies. Set `COWORKERD_CLUSTER_BIN_DIR` if the binaries are outside that checkout's build directory. Run the current modes in the report checkout, passing the matching verified kernel directory. [Cluster setup](../tests/cluster/README.md#requirements-and-commands).

```sh
node tests/cluster/idle-websocket-profile.mjs "$kernel" local local.jsonl 3072
node tests/cluster/idle-websocket-profile.mjs "$kernel" forwarded forwarded.jsonl 3072
node tests/cluster/idle-websocket-profile.mjs "$kernel" threaded threaded.jsonl 3072
node tests/cluster/idle-websocket-profile.mjs "$kernel" wake-cpu wake-cpu.jsonl 128
node tests/cluster/idle-websocket-profile.mjs "$kernel" local-slots local-slots.jsonl 64
node tests/cluster/idle-websocket-profile.mjs "$kernel" forwarded-slots forwarded-slots.jsonl 64
COWORKERD_74_UPSTREAM_CHECKOUT="$upstream_checkout" \
COWORKERD_CLUSTER_BIN_DIR="$upstream_checkout/build" \
  node tests/cluster/idle-websocket-profile.mjs "$upstream_kernel" upstream upstream.jsonl 3072
```

For the heap runs, use gperftools 2.16 for the architecture of the Linux containers. On Debian 13 ARM64, the full tcmalloc in `libgoogle-perftools4t64` version `2.16-1` supplies the profiler. Put `libtcmalloc.so.4` and any missing runtime dependencies in `$profile/lib`. Create an executable `$profile/coworkerd` wrapper that the node can read and that writes to the mounted directory.

```sh
#!/bin/sh
set -eu
folder=/tmp/issue74-profile
exec env LD_LIBRARY_PATH="$folder/lib" LD_PRELOAD="$folder/lib/libtcmalloc.so.4" \
  HEAPPROFILE="$folder/$ISSUE74_PROFILE_NODE" HEAPPROFILESIGNAL=12 \
  HEAP_PROFILE_ALLOCATION_INTERVAL=1000000000000 HEAP_PROFILE_INUSE_INTERVAL=1000000000000 \
  TCMALLOC_STACKTRACE_METHOD=generic_fp /opt/coworkerd/bin/coworkerd "$@"
```

Use a fresh writable profile directory per run. Set `COWORKERD_74_HEAP_PROFILE="$profile"` and use `local`, `forwarded` or `threaded` with 1,024 connections. For each measured node, the driver signals the daemon at the two plateaus. Diff the live bytes in `node-N.0001.heap` and `node-N.0002.heap` and resolve addresses against the exact daemon ELF and the mappings in each profile. An initial Heaptrack preload attempt exited during ARM64 node startup. The reported heap snapshots come from the successful gperftools runs.

## Managed attachment pipe after native settlement

When an upgrade chooses the node-managed Durable Object transport, its temporary home-side response pipe still wakes the native response pump. Destroying the pipe endpoint aborts both directions, so the relay disconnects it on authenticated configuration and releases the endpoint once the native response settles. The managed relay drops the unused inward writer queue when it selects node transport. It keeps the real socket and delivers its close on that transport.

One native Linux ARM64 gperftools 2.16 pair compared base `65b692a1e6ae74daf7cc47a6782f62a4d8305584` with the attachment change at `93c5343edfcb2eeb244873116b4eac2ceae062ce`. Both used Workerd `dfc32881542c25533a426a546dea1cbb98428704` and the phased fixture from #244 at `c452fc1c18fdf72235a0bc6c4eca49f55c47dfc9`. Each side used a fresh project and one 32→256 capture. Both drivers and isolation guards exited zero. The Linux 6.12.76 ARM64 Docker guest had ten CPUs and 7.75 GiB RAM. Sampled unrelated container CPU was at most 0.01%. [Exact inputs, snapshot hashes and exits](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/idle-websocket-profile/managed-attachment-pair.json) · [Signed allocation stack deltas](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/idle-websocket-profile/managed-attachment-stacks.json.gz)

| Parked node live allocation | Base, KiB/socket | Candidate, KiB/socket | Candidate minus base |
| --- | ---: | ---: | ---: |
| All requested heap | 346.839 | 344.389 | −2.450 |
| WebSocket writer arena stacks | 4.000 | 3.000 | −1.000 |
| WebSocket pipe allocation stacks | 0.945 | 0.656 | −0.289 |
| Both RPC read-ahead allocations | 128.000 | 128.000 | 0.000 |

The slope is the increase in live requested bytes from 32 to 256 parked sockets divided by `224 × 1024`. The raw daemon totals were 13,052,620→92,609,270 bytes on the base and 12,978,133→91,972,703 bytes on the candidate. The writer and pipe stacks account for 1.289 KiB of the 2.450 KiB observed reduction. Other stack deltas account for the balance. The remaining 344.389 KiB per parked socket still includes the ordinary invocation and reverse Binding buffers, their relay chains, and the managed socket state. The ordinary child still holds both transport descriptors per socket. Use this pair for the temporary attachment change and measure the full handoff on the landed #207 product and pin. [Parked handoff scope](execution-model.md#waiting-connections-in-the-node-209)

Use the #244 fixture checkout, the exact daemon binaries for each side, and separate writable gperftools directories. The parked plateaus in `threaded-phases` are the second and fourth node heap snapshots.

```sh
COWORKERD_CLUSTER_BIN_DIR="$daemon_dir" COWORKERD_74_HEAP_PROFILE="$profile" \
  node tests/cluster/idle-websocket-profile.mjs "$kernel" threaded-phases parked-pair.jsonl 256
```
