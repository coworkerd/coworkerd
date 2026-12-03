# Bounded reader audit at candidate53ec2513c

Pinned Cap'n Proto is4eefccbcf5ea704981a509005ce4f991cf93054f, without local modifications. The fetched rpc.c++,rpc-twoparty.c++,rpc-twoparty.h hashes match the files read for this audit; source-check.json preserves the comparison. Candidate dependencies remain identical to9f375320a.

## Hold bound

SessionReadBoundary now allows an already-held read to call inner.tryReadMessage after one tracked write completes, irrespective of a queue replenished during that write. Each subsequent read independently yields for at most one tracked write. This is a count-of-completed-writes bound, not a wall-clock timeout for an unresponsive peer. A permanently nonempty queue test covers eight successive reads with manually delayed writes. A real two-way MessageStream test sends a4MiB Call and a Finish against a queue predicate that remains true: Call is received after the first4MiB reply write, Finish after the second. The previous repeated recheck behavior would not complete that test.

## Peer dependence

At product1e4192a4, common/rpc-clock.h CountedRpcStream::tryReadMessage directly invokes its AsyncIoMessageStream and attaches only receive-count bookkeeping. Neither RpcWriteObservation.activeBytes nor its finished promise guards that read. Both network write and read can therefore make progress independently at the transport layer. This says nothing stronger about arbitrary application-level backpressure.

node-read-independence.c++ compiles those exact production node headers together with the candidate header. It begins4MiB writes in both directions, leaves the node's outgoing request blocked, then completely receives the child's4MiB reply while node RpcWriteObservation.activeBytes remains positive and its write promise remains pending. Only then does it read the request and complete the node write. Header/source hashes are checked before/after. This tests the actual node wrapper, not only an analogous generic stream.

The boundary's close test consumes1024bytes of a4MiB write then destroys the peer pipe. The write and held read both reject DISCONNECTED. This is a deterministic mid-write peer-close test using KJ's in-memory asynchronous pipe; it is not a TCP RST test.

## Dropped write and teardown

rpc.c++ RpcConnectionState starts messageLoop in its TaskSet. Its loop awaits a connection read through the Connected canceler; tasks is declared after connection and is destroyed first in reverse member order. In serveExecutionSocket the rpc object is declared after network, and network after boundary: normal unwind cancels RPC tasks before network and boundary are destroyed. TwoPartyVatNetwork owns previousWrite, whose destruction drops any unsettled underlying write; readCanceler is declared earlier and therefore survives that drop.

The adapter no longer relies solely on that normal teardown ordering. Its WriteLifetime attachment marks success/error settlement, but if the write promise is simply discarded it sets DISCONNECTED and rejects any surviving held read. The per-write settled flag avoids mistaking destruction of an already-settled prior write for cancellation of a later one. Unit tests cover dropping a direct tracked write and destruction of an actual TwoPartyVatNetwork with a blocked write while an adapter read is kept alive. Both reject the held read rather than leaving writing=true. Boundary still must outlive its promises; this ownership requirement is stated in the header and satisfied by serveExecutionSocket.

## Several sessions on one event loop

The test creates two actual TwoPartyVatNetworks over independent boundary streams on one KJ EventLoop (the scheduling topology used when a home handles multiple sessions). Both queue replies, then both readers are held. An evalLast marker registered before those sends checks that both writes have started before that idle-queue pass finishes; either write can remain slow and the other still flushes and resumes its read. The test passed. It exercises real network batching/previousWrite scheduling, not a mocked flush implementation.

KJ evalLast is explicitly idle-only and LIFO: callbacks run when the ordinary event queue is empty, and newly queued ordinary callbacks run before remaining idle callbacks. Therefore the stated bound is the first idle-queue pass for these queued sessions, not a universal one-event or wall-clock guarantee in the presence of unrelated infinitely self-scheduling work. A boundary cannot provide that stronger global guarantee without changing the scheduler/writer API. No such scheduler guarantee is claimed from the finite-session test. The candidate makes a session with queued output yield its reader; it does not modify the dependency's evalLast policy.

## Qualification records

bounded-reader-build-1: child built, test compilation failed on API usage; retained, not a runtime qualification.
bounded-reader-build-2 / bounded-reader-v2: two original RPC suites, threaded-server-test@ and boundary suite all passed.
bounded-reader-extra-tests-1: strengthened idle-pass boundary suite passed; standalone node-peer compile failed because its command initially requested C++20 against C++23 headers.
bounded-node-peer-test-2: only the corrected standalone node-peer test was repeated, C++23, passed. No passed unrelated suite was rerun for this command correction.

The idle-marker amendment changed tests only after the child build. The final header SHA256 equals the recorded bounded-reader-v2 build input; the child remains e5a4c18a6f5f5c712c740cbde26e67d28ffd48c910be3d4a9c851a6c47f12c07. Source53ec2513c was committed after qualification. Old398654649 and its measured rates remain separate evidence.
