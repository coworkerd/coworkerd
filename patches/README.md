# Cap'n Proto patches

The product build applies these changes when it fetches and builds Cap'n Proto.

| Path | What it is |
| --- | --- |
| `kj-http-abort.diff` | A change to Cap'n Proto's KJ that `CMakeLists.txt` applies when it builds the daemons: KJ's HTTP entity writers honor `abortWrite()`, so a response that fails midway ends with an error instead of looking complete |
| `capnp-http-upload.diff` | The node's HTTP-over-Cap'n Proto adapter can own a borrowed body through upload acknowledgment and release it while the HTTP reply is pending |
| `kj-peer-half-close.diff` | Exposes a peer's write-side shutdown without consuming any input so ingress can cancel an HTTP response when the client sends FIN after the request is complete |
| `kj-epoll-stream-disconnect.diff` | Remembers a full disconnect even if the event arrived before the upgraded stream started watching. A peer write half-close leaves the reply path open |
| `kj-http-websocket-detach.diff` | Lets an owning HTTP listener transfer an uncompressed WebSocket after the 101 flush, preserving pre-read frame bytes independently of the HTTP request and leaving borrowed upgrades unchanged |
| `capnp-http-websocket-call.diff` | After `capnp-http-retain-websocket.diff`, lets a bodyless GET receiver keep the original terminal RPC after its WebSocket handoff commits |
| `kj-tsan-refcount.diff` | Uses an acquire-release reference count decrement in sanitizer builds so ThreadSanitizer can observe the ownership transfer |
| `capnp-rpc-result-lifetime.diff` | Lets a server result keep a reservation until the outgoing RPC message is sent or discarded, including while it is queued or being written |
| `kj-unix-listen-addresses.diff` | Exposes the addresses KJ already resolved so node forwarding owners can bind every address without a separate parser |

See [Workerd kernel](../docs/kernel.md) for the separate runtime fork.
