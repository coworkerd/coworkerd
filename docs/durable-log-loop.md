# The durable log on an event loop of its own

A routed request needs two different decisions. The control loop decides where the request may run. The log loop decides whether that process may open the database and whether its writes can be acknowledged. Both use the same registration and shard term.

[DurableLogPort](../node/durable-log-port.h) connects the two event loops. The durable process has a separate socket to the log loop. The [data format](durable-data-format.md) defines the durable evidence that another node can use after a crash. This guide describes which loop handles each step and what can expire while it waits.

## 1. What each side owns

| Owner | Responsibilities |
| --- | --- |
| Control loop | Membership, catalog and namespace admission, shard routes and terms, process selection, alarm schedule, WebSocket registry and peer authentication |
| Log loop | Process socket and generation, installed writers, open database handles, reservations, owner streams, partner sessions and receipt delivery |
| File workers | Disk operations such as journal writes, reads and installation of verified database images |
| Shared under a lock | The membership lease for the node epoch |

Each loop owns its KJ event loop and its network clients. File workers return results to their caller. An operation that spans loops carries the identity it started with. A later lookup of the same node name or process slot cannot renew an expired operation.

## 2. The boundary

[LoopMailbox](../node/loop-mailbox.h) moves owned arguments between loops. A question returns a promise to the asking loop. A command needs no reply. Immutable publications carry whole tables, and a signal can combine repeated notifications. A move-only hold lets the receiving loop keep a reservation until the caller releases it.

### 2.1 What the control loop sends and asks

- At startup, `bindWriterChannels` binds the admitted directory, the catalog, namespace revocations and the writer receiver. `start` checks the bucket marker for the registration and restores local records before exposing the peer listener. A change of node epoch invalidates previous registration tickets. Each new term requires another marker check.
- For a request or alarm, `openObject` checks the registered root. `reserveObject` selects the installation for the actual process generation and returns a hold. An earlier successful open alone grants no dispatch rights.
- The process pool sends the channel, generation and pid on spawn. It asks for a drain during slot recovery and reports each reaped generation. The log loop also receives changes of membership, shard authority and catalog state.
- Recovery can ask for file work, a local partner page or a remote finish page. A finish request names the original term. Its cursor belongs to that partner and request.

### 2.2 What the log tells and asks the control loop

The log reports registration completion, object changes and failures. The control loop can combine pending object updates with the same identity. It owns alarm dispatch because firing an alarm requires a current route and admitted Worker.

The log asks the control loop to sign or verify a peer handshake and to check registration and namespace authority. A local writer may submit an immutable transfer through the control loop. The receiving log keeps incoming frames while the control loop checks their position and authority. The control loop rechecks authority before a positive reply leaves the receiver.

## 3. Ordering across the two loops

### 3.1 The node's lease

`DurableLog::holdsDataEpoch` requires the current registered epoch and a `HELD` judgment from the shared `NodeLease`. The same lock orders lease judgments and membership expiry. No disk access or network wait belongs under that lock.

[WriterHost](../node/data/writer-host.c++) also checks the installation, the owner and shard revocation. A membership snapshot cannot substitute for that check. Closing the lease prevents a fresh confirmation under the old epoch even before the shard loss message reaches the log. A response already decided can reach the process later.

### 3.2 A shard that leaves

Fencing stops new confirmations for the affected term. While the old owner still holds its lease it may need to finish registration, settle flushes and establish upload coverage. An empty upload result alone cannot prove the owner drained.

A successor uses the **recorded** partner list and confirmation count. It needs the finish evidence specified in section 6 of the [data format](durable-data-format.md). For example, with two partners, one required confirmation and no retirements, both partners must finish. Either could have supplied the sole confirmation. A stopped node remains a partner until the protocol establishes otherwise.

### 3.3 Answers that age

| Answer | What must still match when used |
| --- | --- |
| Root check | Current namespace, object and data epoch, shard term and node registration |
| Reservation | The root, Worker definition, process id and generation for which the request was prepared |
| Socket authority | Process generation, database and current open id |
| Partner receipt | Registered sender, live session, database, term, commit position and send attempt |
| Namespace closure | The catalog decision under which closure was requested |

The log installs the hold before the caller can send the request. If the caller abandons the dispatch, the unused hold returns to the log. A WebSocket can keep its own hold after the request ends. An ordered idle close applies to the matching installation. A later dispatch waits for any pending close and rechecks authority before reusing the slot.

### 3.4 The end of a process

The pool supplies the pid from spawn. The receiver verifies the greeting against that pid and the selected generation. Readiness also requires the expected WAL header for a persistent slot.

The pool reaps the generation and asks the log to finish processing it. The log keeps its own reference to the reaping operation so cancellation of the caller cannot interrupt it. Shutdown waits for outstanding reaping operations. Losing the channel alone does not establish that the child has stopped using its files.

An interrupted write keeps its original reservation until reconciliation establishes what reached disk. Opening a replacement image cannot discharge that reservation. An unknown result stays unresolved.

### 3.5 Peers

The forwarding listener hands a CONNECT for the durable log to its inbox. [DurableLogPeers](../node/durable-log-peers.c++) captures the registration view and checks the signature through the control loop. An unsigned session cannot serve data. The listener rejects a valid connection when the data service is unavailable. Retiring a signing key closes sessions signed with it after the configured window.

[NodeSessions](../node/data/node-sessions.h) can reuse a connection. Each potentially fragmented send opens its own `DataLogSink`, even for a retry at the same position. The prefix already in the bucket stays fixed for that send. Each sink owns its assembly context, so a delayed fragment of an earlier attempt cannot complete the retry.

A partner checks authority, records the append and flushes before acknowledging it. [OwnerDelivery](../node/data/owner-delivery.c++) returns the matching receipt to the original owner stream. A resume position directs retransmission and supplies no vote. The owner needs the required distinct confirmations and a valid lease. A client timeout establishes neither success nor rollback.

During takeover a partner first closes append admission for the term and settles accepted work. The successor processes all pages of a partner's answer before counting it. A new owner establishes the required hints, locator and OPEN. First access then verifies the selected LTX chain and database cut before serving.

### 3.6 Stopping

The node stops admitting requests, drains durable processes and stops scheduling alarms. The control loop bounds its wait for the log by the supplied deadline plus `FLUSH_LIMIT_MS`. A timeout leaves the stop running and prevents release on the strength of that attempt. A second stop joins the first.

Even a successful local stop does not prove a term released or a node permanently retired. Registered routes require the corresponding durable evidence. On teardown the port removes the listener registration, closes its inbox and mailboxes, and joins the thread.

The owner and partner journals use one ordered file worker. A registration change waits for earlier jobs on that worker, even if a caller has stopped waiting. Shutdown drains the same queue. The disk usage sample covers both journals and the database cache. Only the cache depends on the kernel boot ID. Keep both journals across restarts.

## 4. Memory and limits

The peer inbox holds up to 32 sessions awaiting the log. The receiver accounts for up to 4,096 pending calls across nodes, with at most 1,024 calls and 8 MiB per sending node. The charges live until completion or cancellation. The log reports outstanding inbound calls as `callsFromPeers` and outgoing records as `recordsToPeers`. Connection and dial counts appear under `durableLog.peerSessions`.

The owner separately accounts for pending writes and records owed to the bucket. A confirmed commit may still consume upload capacity. A new admission must fit the applicable limits before the database commits. See sections 4 and 9 of the [data format](durable-data-format.md).

## 5. Failure

The control loop samples log progress every 100 ms. It limits the amount counted per sample so a pause of both loops does not look like a long stall of the log alone. Reported silence starts at one second. The state endpoint waits at most one second for the log section before reporting the missing answer and `silentMs`.

If the log stops making progress, object questions fail after the larger of one second and the confirmation timeout. Membership withholds heartbeats after the larger of one second and the heartbeat interval. If the control loop stalls, heartbeat renewal also stops. The log must still consult the lease clock. An exception ending the log thread closes the mailbox and propagates to the node.

## 6. Following a write

For a live writer, [WriterFrames](../node/data/writer-frames.c++) pairs the reserved transaction with its delivered WAL frames. The owner records the commit and collects the evidence for confirmation. The process receives a positive result only for a current writer and a confirmed batch. Database size history follows the confirmed position even if the original waiter has timed out.

The [WAL validator](../node/durable-transaction.c++) checks the open ID, complete commit boundaries, frame positions, salts and rolling checksums. After a verified reopen, the next batch must continue the saved checksum chain or start a new WAL generation at frame 1.

In `durableLog.confirm`, `confirmations` counts commits when the log prepares a positive reply. `failures` counts negative replies to delivered batches. A single reply can cover several commits. Socket delivery can still fail after the decision. `durableLog.recovery.recordLimitRefusals` counts incoming batches that exceed the bytes reserved on that open. A proposal rejected before the child commits never sends such a batch.

A later upload makes the commit recoverable from the bucket. On a restart the node selects the eligible history, verifies checksums and positions and reconciles retained records. Request admission, client confirmation and upload coverage are three different observations. Check all three when investigating an apparent loss.
