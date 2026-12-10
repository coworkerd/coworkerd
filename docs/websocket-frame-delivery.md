# Durable WebSocket message delivery on shared sessions

The current implementation delivered 32 MiB text and binary messages on all four routes, before
and after parking, without changing a production limit. An eight-socket measurement also delivered
eight 32 MiB messages in pairs with the default 128 MiB frame reservation. The former 2 MiB
payload restriction belongs to the old per-call transport. The current mailbox charges descriptors
and queue metadata; payloads use separate frame and native transport reservations.

This is the 2026-12-10 local acceptance record for
[#61](https://github.com/coworkerd/coworkerd/issues/61).
[Summary receipts](websocket-frame-delivery/receipts.json) provide full source identities, binary
SHA-256 values, completed-case records and memory readings.

## Identity and environment

The production node, control-plane and launcher binaries were built from the branch, with runtime
sources unchanged from product `e9a95a54f1f95b48ea6aaa6d406dddcdcad0a548`. The published kernel was
`2c077b9d888ba28e628ce6764d8336e651879ffc`, release
`kernel-2c077b9d888b-run-48318232436-1`. The threaded binary in the test image matched the verified
pinned archive byte for byte. The image retained the official 0.6.3 base layers and kernel and
replaced the three product binaries. There is no kernel or production-code change.

The maximum-route fixtures are from `425160f7`, the small-frame and 3 MiB fixtures from
`ae345928`, and the maximum-memory fixture from `3d0bc71c`. Later report edits do not change
the measured binaries or those protocols.

The backend was rootless Podman 6.2.1 with applehv, a six-CPU/8 GiB VM and Linux
`7.2.11-300.fc45.aarch64`. The build used Debian clang 19.1.7 and CMake 3.31.6; the host client
used Node 26.2.0. Launcher auto mode fell back at `sethostname` with `EPERM`, so these runs do
not qualify the launcher sandbox. They are separate from historical Docker Desktop measurements
and are not a before/after performance comparison.

## Maximum-message functional checks

Each case sent quoted text and binary data to an active home, then both kinds after its socket
parked, one message outstanding at a time. Assertions checked actual ordinary and Durable execution
placement, every text chunk, binary SHA-256, exactly four replies, normal close code/reason and
zero outstanding frame reservations afterward.

| Route | Ingress / ordinary execution / Durable home | Messages delivered | Case time |
| --- | --- | ---: | ---: |
| Local | node 1 / node 1 / node 1 | 4 | 18.4 s |
| Forwarded | node 1 / node 2 / node 2 | 4 | 23.2 s |
| Home peer | node 1 / node 1 / node 2 | 4 | 22.9 s |
| Two peers | node 1 / node 3 / node 2 | 4 | 23.2 s |

Every node had a 4 GiB cgroup limit. The derived child budget was 687,194,767 bytes; the frame
budget remained its default 134,217,728 bytes. Message, mailbox and isolate limits were unchanged.
Case times include deployment and parking and are not throughput results.

The native socket-pair test passed with 32 MiB text and binary payloads on macOS arm64 and Linux
arm64. It checks every byte, retained credit while a consumer is stalled, credit return and partial
message cancellation. The Linux frame-budget and upload-budget tests also passed, covering
cancellation and an early reply that does not read the body.

## Eight-socket memory checks

All eight connections belonged to one tenant and object. The paired checks sent one message per
socket in four waves of two. For the first pair, pongs confirmed receipt of each half-message while
reservations stayed at zero. An adoption gate then held the complete messages with the reservation
fully used. Opening the gate delivered both; every wave returned its reservation to zero. All
connections stayed open and measured PIDs/generations stayed unchanged. Each cgroup reported zero
OOM kills and zero swap allowance.

| Workload | Node cgroup | Frame budget | Daemon baseline | Daemon sampled peak | Daemon drained | Cgroup peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Eight 512 KiB messages, pairs | 512 MiB | 2 MiB | 31.031 MiB | 33.949 MiB | 32.336 MiB | 45.453 MiB |
| One 3 MiB message, eight open sockets | 512 MiB | 128 MiB | 31.062 MiB | 34.137 MiB | 31.516 MiB | 52.172 MiB |
| Eight 32 MiB messages, pairs | 4 GiB | 128 MiB | 31.000 MiB | 160.309 MiB | 32.246 MiB | 297.043 MiB |

The maximum-message measurement used two CPUs, one ordinary child, one Durable child and no
quarantine children. The 128 MiB reservation held two 32 MiB payloads, each charged twice. Its 849
samples showed daemon RSS at 95.625 MiB while the first complete pair was held. The four release
windows peaked at 95.926, 160.039, 160.223 and 160.309 MiB; draining returned it to 32.246 MiB.
The ordinary and Durable child sampled peaks were 152.578 and 145.367 MiB respectively.

These are sampled RSS summaries, not allocation-stack attribution or a bound on all ingress
buffering. The sampler sleeps 5 ms between reads (20 ms in the 3 MiB check); short transients can
fall between samples. Cgroup `memory.peak` is independent. Process RSS includes shared resident
pages and cannot be summed as cgroup usage. The client, control plane and storage are outside the
measured node. Frames before managed receipt and memory in workerd are outside the node frame
reservation. No exact copy count is inferred from RSS. The byte-body upload borrows the managed
payload and streams it without JSON/base64 encoding.

## Retained failures and capacity boundary

The first local maximum-message attempt used a 1 GiB node cap and the official 0.6.3 image
(`4cf4e78ca9e2` / the same kernel). It closed with `1013 Durable Object socket wake refused`.
The first fixture then exited zero without a PASS/count record because its timeout was unreferenced
after the socket closed. That incomplete run is invalid. The fixture now rejects an early close
and keeps its deadline referenced. All accepted runs have explicit completion records.

A log-only node, `d943d49c`, repeated the 1 GiB condition with the corrected fixture, explicitly
failed and cleaned up its project. The internal response was:

```text
status=503
reason=remote exception: durable native bulk memory
code=RESULT_UNCERTAIN
```

The child budget was 171,798,692 bytes and its auxiliary allowance was 21,474,836 bytes. One
32 MiB incoming message requests 67,125,248 bytes there. This refusal concerns the process
auxiliary reservation, not the descriptor mailbox or Cap'n Proto traversal. The subsequent
4 GiB diagnostic case passed, followed by the production-binary cases above. No resource check
was disabled. The test capacity is not a minimum system requirement or a promise of delivery
under arbitrary memory pressure.

## Commands

With matching product binaries, pinned kernel, CLI dependencies and container backend:

```sh
node tests/cluster/run.mjs "$kernel" websocket-maximum-message-local
node tests/cluster/run.mjs "$kernel" websocket-maximum-message-forwarded
node tests/cluster/run.mjs "$kernel" websocket-maximum-message-home-peer
node tests/cluster/run.mjs "$kernel" websocket-maximum-message-two-peers
node tests/cluster/websocket-frame-memory.mjs "$kernel"
node tests/cluster/websocket-frame-memory.mjs "$kernel" --default-mailbox
node tests/cluster/websocket-frame-memory.mjs "$kernel" --maximum-message
```

The Docker CLI/Compose client used an explicit Podman API socket; the runtime was Podman.
The cluster README describes how to supply product binaries or a prepared release image.
