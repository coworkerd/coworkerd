# Cap'n Proto patches

The product build applies these changes when it fetches and builds Cap'n Proto.

| Path | What it is |
| --- | --- |
| `kj-http-abort.diff` | A change to Cap'n Proto's KJ that `CMakeLists.txt` applies when it builds the daemons: KJ's HTTP entity writers honor `abortWrite()`, so a response that fails midway ends with an error instead of looking complete |
| `kj-http-not-modified-length.diff` | Preserves an explicitly supplied Content-Length on a 304 response as representation metadata, while sending no body and leaving an absent length absent |
| `capnp-http-upload.diff` | The node's HTTP-over-Cap'n Proto adapter can own a borrowed body through upload acknowledgment and release it while the HTTP reply is pending |
| `kj-peer-half-close.diff` | Exposes a peer's write-side shutdown without consuming any input so ingress can cancel an HTTP response when the client sends FIN after the request is complete |
| `kj-tsan-refcount.diff` | Uses an acquire-release reference count decrement in sanitizer builds so ThreadSanitizer can observe the ownership transfer |
| `capnp-rpc-result-lifetime.diff` | Lets a server result keep a reservation until the outgoing RPC message is sent or discarded, including while it is queued or being written |

See [Workerd kernel](../docs/kernel.md) for the separate runtime fork.
