# Cap'n Proto patches

The product build applies these changes when it fetches and builds Cap'n Proto.

| Path | What it is |
| --- | --- |
| `kj-http-small-response.diff` | Allow a complete, immediately available fixed-length response of at most 1 KiB to share the HTTP header write. The normal header queue still flushes when the body is delayed. |
| `kj-http-abort.diff` | A change to Cap'n Proto's KJ that `CMakeLists.txt` applies when it builds the daemons: KJ's HTTP entity writers honor `abortWrite()`, so a response that fails midway ends with an error instead of looking complete |
| `capnp-http-upload.diff` | The node's HTTP-over-Cap'n Proto adapter can own a borrowed body through upload acknowledgment and release it while the HTTP reply is pending |
| `kj-peer-half-close.diff` | Exposes a peer's write-side shutdown without consuming any input so ingress can cancel an HTTP response when the client sends FIN after the request is complete |
| `kj-http-websocket-detach.diff` | Lets an owning HTTP listener transfer an uncompressed WebSocket after the 101 flush, preserving pre-read frame bytes independently of the HTTP request and leaving borrowed upgrades unchanged |
| `capnp-http-websocket-call.diff` | After `capnp-http-retain-websocket.diff`, keeps the bodyless upgrade call alive until the worker acknowledges endpoint adoption or reports a legacy terminal result |
| `kj-websocket-read-on-demand.diff` | A detached WebSocket waits for readable input before allocating its next frame buffer. Buffered upgrade data still takes priority |
| `kj-websocket-read-event.diff` | Detached WebSockets on Linux can arm a one-shot readable event between messages and release the pending receive chain until the next edge |
| `kj-websocket-control-read.diff` | Keep Ping and Pong moving up to the next data or Close header while an ingress delivery awaits acknowledgement |
| `capnp-http-native-websocket.diff` | Lets the native adapter skip path shortening and duplicate abort waits when the transport owns cancellation and there is no shorter path |
| `capnp-http-ingress-events.diff` | Lets the accepting loop bind a native RPC receiver to its existing public writer. Transferable reads retain their original pipe |
| `capnp-http-inline-response.diff` | The accepting loop passes a complete fixed reply through its local HTTP adapter in one call. The adapter acknowledges downstream completion. Older receivers still return a body stream. |
| `kj-tsan-refcount.diff` | Uses an acquire-release reference count decrement in sanitizer builds so ThreadSanitizer can observe the ownership transfer |
| `capnp-rpc-result-lifetime.diff` | Lets a server result keep a reservation until the outgoing RPC message is sent or discarded, including while it is queued or being written |
| `kj-unix-listen-addresses.diff` | Exposes the addresses KJ already resolved so node forwarding owners can bind every address without a separate parser |

See [Workerd kernel](../docs/kernel.md) for the separate runtime fork.
