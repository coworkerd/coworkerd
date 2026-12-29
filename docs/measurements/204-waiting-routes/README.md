# Waiting routes at the first resource boundary

These are Linux ARM64 readings for [#204](https://github.com/coworkerd/coworkerd/issues/204).
Each route ran in a fresh Docker cluster. The fixture used default product
admission and process policies, two CPUs per node, no swap and a 2 GiB memory
cgroup per node unless stated otherwise. The private slow upstream held requests
before response headers and returned the request ID when released.

## First refusal and service

| Route | First observed resource refusal | Confirmed held population | Ordinary HTTP and open sockets | Recovery |
| --- | --- | --- | --- | --- |
| Stateless WebSocket, same node | HTTP 503, `ordinary admission resource unavailable: memory` in the placement receipt | 2,080 load sockets held at the first receipt | Both plain HTTP probes returned 503 at that line. The existing control and load sockets echoed | HTTP, a replacement control socket and a fresh local upgrade worked within 687 ms from the start of release |
| Stateless WebSocket forwarded to a peer, stock descriptor limits | Execution peer's pre-dispatch `OVERLOADED`, `ordinary admission resource unavailable: memory` | 2,080–2,112 sockets on the execution peer in three runs with matching receipts | Plain HTTP and new upgrades went through another node. One run verified an echo on the original peer at the refusal. In another, process replacement closed the existing load and control sockets with 1001 before the boundary echo | Plain HTTP, a new socket echo and an upgrade on the alternate node worked within 79 ms from the start of release in the final run |
| Stateless WebSocket forwarded to a peer, node descriptor limit 4,096 | HTTP 503, `WEBSOCKET_NODE_CAPACITY`, `node descriptors` at ingress | 1,456 open at the first receipt and 1,469 after the remaining in-flight handshakes settled | Independent and same-Worker HTTP returned 200. The control socket and a socket forwarded to the peer echoed | Fresh upgrade reached the same peer after 365 ms from the start of release |
| WebSocket accepted by a Durable Object without hibernation | HTTP 503, `OVERLOADED`, `node memory` on the WebSocket line | 912 open at the first receipt and after the batch | Independent and same-object HTTP returned 200. The control socket and a socket on the loaded object echoed | Fresh upgrade reached the same object after 541 ms from the start of release |
| Stateless Worker waiting for upstream headers | HTTP 502, `EGRESS_FAILED: node egress memory`, after the Worker started | 1,479 at the private upstream | Independent and same-Worker HTTP returned 200. The control socket echoed | HTTP and echo recovered within 1,031 ms from the start of release. A fresh wait reached the upstream and returned its ID |
| Durable Object waiting for upstream headers | HTTP 503, `OVERLOADED`, `node memory` on the ordinary admission line | 1,232 at the private upstream, with 1,232 roots and 1,232 nested calls | Independent and same-object HTTP succeeded below the boundary. Both received HTTP 503 at the boundary. The control socket still echoed | During release the ordinary process was replaced and the control socket closed with 1001. HTTP and a replacement socket worked within 1,282 ms from the start of release. A fresh wait reached the upstream and returned its ID |

The WebSocket and Durable Object HTTP 503 receipts identify a rejection before
dispatch. For the stateless upstream route the Worker had already called
`fetch()` when the node refused its egress reservation. Its 502 is an
application response that preserves the egress error.

The initial stock forwarded attempt recorded 2,080 process-replacement
closes but lost the refusal receipt because its probe stopped at the closed
socket. The reruns preserve the execution peer's receipt before checking
echo and recovery. Two early fixture runs imposed stronger recovery
requirements than service availability by requiring normal close on
every socket and a return to the same peer. The final run explicitly
records process replacement and the node that serves the fresh upgrade.

The non-hibernating WebSocket held a single warm object and used
`WebSocket.accept()`. At the boundary the node sampled 344,994,320 bytes of
daemon admission memory against a 343,597,384-byte WebSocket line. The ordinary
line remained available. On the Durable Object upstream route the node sampled
414,776,496 bytes against a 386,547,057-byte ordinary line. In both cases the
cgroup had headroom and recorded zero OOM kills.

## Why the admitted sockets closed

The repeats on the same verified image captured the daemon logs before teardown.
The process pool [queues automatic memory rotation at the ordinary RSS admission line](https://github.com/coworkerd/coworkerd/blob/b9d4348504499cd626431c78a3c89222adfe395e/node/process-pool.c%2B%2B#L4108-L4119).
When generation 2 becomes ready and takes the slot, the [retiring-generation callback](https://github.com/coworkerd/coworkerd/blob/b9d4348504499cd626431c78a3c89222adfe395e/node/main.c%2B%2B#L12283-L12286)
sends 1001 to remaining sockets on generation 1.

| Repeat | Ordinary rotation trigger | New generation spawn reason | Old generation exit reason | WebSockets sent away at switch |
| --- | --- | --- | --- | ---: |
| Forwarded WebSocket, execution peer | `memory` | `rotation` | `signal 15` | 2,081 |
| Durable Object slow upstream, ordinary process | `memory` | `rotation` | `signal 15` | 1 control socket |
| Same-node stateless WebSocket | `memory` | `rotation` | `signal 15` | 145 still open during client release |

In each repeat the ordinary slot `p0` switched from generation 1 to 2 using
the same executable. The Durable Object process stayed on generation 1.
Its upstream repeat held 1,280 before the same node memory refusal and
rotated the ordinary process during release. An earlier repeat stopped
because the plain control probe saw a named memory refusal before the
load requests did. The archive retains that observation. The forwarded
logs repeat observed rotation before it captured a peer refusal. The
separate stock fills above capture that refusal directly.

The memory rotation behavior that closes admitted sockets is tracked in
[#336](https://github.com/coworkerd/coworkerd/issues/336) for 0.6.1.

## Incremental cost

Subtract the median of three 32-wait samples from the median of three 128-wait
samples and divide by 96. Compare each process at the same PID and generation.
RSS includes resident allocator pages. The samples measure whole-process costs
and do not resolve live allocations, buffers or stacks individually. The
forwarded cost row comes from the run with a 4,096-descriptor node limit.

| Route and process | RSS KiB per wait | FDs per wait | Threads per wait |
| --- | ---: | ---: | ---: |
| Same-node stateless WebSocket, node | 150.4 | 1 | 0 |
| Same-node stateless WebSocket, ordinary process | 133.5 | 0 | 0 |
| Forwarded WebSocket, ingress node | 92.3 | 1 | 0 |
| Forwarded WebSocket, execution node | 134.2 | 0 | 0 |
| Forwarded WebSocket, ordinary process on execution node | 133.5 | 0 | 0 |
| Non-hibernating DO WebSocket, node | 309.3 | 2 | 0 |
| Non-hibernating DO WebSocket, ordinary process | 219.1 | 1 | 0 |
| Non-hibernating DO WebSocket, durable process | 112.4 | 0 | 0 |
| Stateless slow upstream, node | 152.4 | 3 | 0 |
| Stateless slow upstream, ordinary process | 131.8 | 1 | 0 |
| Durable Object slow upstream, node | 270.4 | 4 | 0 |
| Durable Object slow upstream, ordinary process | 218.8 | 1 | 0 |
| Durable Object slow upstream, durable process | 89.2 | 1 | 0 |

Stateless sockets keep gateway request, relay and Worker context state. The
non-hibernating Durable Object path keeps ordinary and durable relay state and
the object's socket handlers. Slow upstream waits keep the gateway and egress
attempts, the suspended Worker context and, on the Durable Object route, the
binding and home event. Allocation sizes for that state are unmeasured on this
build. For earlier profiles that distinguish buffers and named heap stacks,
see the [guide](../../guide/install.md#measured-cost-of-a-waiting-call).

## Provenance and reproduction

The Linux ARM64 product image used the runtime at
`b9d4348504499cd626431c78a3c89222adfe395e` on the
`2614439d7e9b5b38745e2fc4e4430ba4768b6ce4` mainline base with kernel
`119a31de0d1b964fc09e3039780613a5bfd54da9`. The verified ARM64 kernel archive
SHA-256 was `1091697dae55941de67d75b2cc81653991b947ddb3189cb1eeaea2fec419ec04`.
The production image ID was
`sha256:4dc276bd4a97b91a02243609488a2afe507d9baab5331b4d92f86e4f2492d058`.
The daemon SHA-256 was `7818b9e176a7212e9df24f64674ba132f983fbd97b559dc221d62484d46bff83`
and the threaded kernel SHA-256 was
`a0a1cec8be5b00909e872d9e078176d80b0128cf810db49a4cd32d9631a2841c`.
The control plane and launcher SHA-256 values were
`af1559ed2da93add064ee235f54893359c1eb391a4fadd31a35ee699d6793578` and
`9b4732c592a83cfe067ce021a8c4c34f238e6850e071786d2796637a90c36fd4`.
The sidecar image was
`sha256:b3306ccb2b2bac748e9a42f51a5a70e563e92e5caf3e0aa2a2272466a08b9be6`.
Node.js was 22.18.0. Each archived run records its fixture SHA-256 and
process/PID evidence. All fixture revisions used the same runtime image.

- Initial runs: `b9d4348504499cd626431c78a3c89222adfe395e`.
- Descriptor-constrained forward, both upstream reruns and the first stock peer receipt:
  `d15c95bb1f4075899142d091e15116d2378ece7c`.
- Stock forwarded close-through-replacement rerun: `954b8c11030603b1dc3c91c2b0c4fad6aa2cb884`.
- Stock forwarded reroute and service recovery: `a576c67c44fef9d66a66ce2a1d79a5a34cf6a447`.
- Same-node stateless WebSocket and follow-up process logs:
  `674b81f9cc2fb06d8373226acb86a97c2dc6109c`.
- Durable upstream exit receipt after recording the early plain-control refusal:
  `15806e158dcb2fdec2590ad196935899000f2c98`.

[Run receipts, sample values and preserved failures](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/measurements/204-waiting-routes/readings.json.gz)

Use the [cluster requirements](../../../tests/cluster/README.md#requirements-and-commands)
and its `COWORKERD_CLUSTER_RELEASE_IMAGE` override to reuse the product image.
The fixture starts and removes its own cluster and checks its own route.

```sh
# Set kernel to the verified archive directory.
ulimit -n 16384
node tests/cluster/waiting-route-capacity.mjs "$kernel" local-websocket local.jsonl
node tests/cluster/waiting-route-capacity.mjs "$kernel" forwarded-websocket forwarded-stock.jsonl
COWORKERD_FILL_NOFILE=4096 node tests/cluster/waiting-route-capacity.mjs "$kernel" forwarded-websocket forwarded.jsonl
node tests/cluster/waiting-route-capacity.mjs "$kernel" durable-websocket durable-socket.jsonl
node tests/cluster/waiting-route-capacity.mjs "$kernel" stateless-upstream stateless-upstream.jsonl
node tests/cluster/waiting-route-capacity.mjs "$kernel" durable-upstream durable-upstream.jsonl
```
