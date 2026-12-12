# The durable log on an event loop of its own

The durable log, `DurableLog`, runs on a thread with an event loop of its own, the *log loop*. The rest of the node that it works with runs on the *control loop*. The log reads what the durable processes write, gives every record its place in the order, appends it, sends it to the peers, and answers the process when the record is held where it has to be. This document says what each loop owns, how the two talk to each other, at which point each race between them is decided, what bounds what waits between them, and what the node does when one of them stands still. It is step 4 of [threaded node forwarding](threaded-node-forwarding.md).

Where it is in the code: `DurableLogPort` (`node/durable-log-port.h`) is the boundary. The control loop holds the port; the port's `LogSide` lives on the log loop. `node/loop-mailbox.h` has the means by which the two loops talk. `DurableLogPeers` (`node/durable-log-peers.h`) holds the log's sessions with its peers. `NodeLease` (`node/membership.h`) is the lease that both loops use, and `AlarmSchedule` (`node/alarm-schedule.h`) holds the alarms of the objects.

Four decisions carry the design:

1. **The lease is judged under a short lock, on the log loop.** A confirmation and the loss of the lease are ordered by that lock and by nothing else. The control loop waits for no message before it shows a loss (section 3.1).
2. **A request gets its place at an object by one question that checks and registers in one step** (section 3.3).
3. **The schedule of the alarms is not part of the log and stays on the control loop.** It needs ownership, the catalog and the process pool at every step, and the log at none (section 1).
4. **A release marker is written only after the log has answered that it stopped** (section 3.2).

The log also has sessions of its own with its peers, so a confirmation with peers passes no other loop (section 3.5).

Words used below, with the classes of `loop-mailbox.h` that make them:

- A **command** is an owned value sent to the other loop (`LoopMailbox::send`); the sender needs no answer.
- A **question** is a command with an answer, which arrives in a later turn of the asker's loop (`LoopEnd::ask`). An asker that is gone stops the answering, and an answer that is already on its way gives back what it holds.
- A **published value** is an immutable value that its owner replaces as a whole (`LoopValue`). One that was not delivered yet is replaced. It is delivered before everything that is sent after it, so a question that relies on it finds it there.
- A **signal** says that something has changed (`LoopSignal`). At most one of it waits, and nothing may depend on its order against other entries.
- A **hold** is a move-only value that stands for one request or one WebSocket at one object (`LoopHandle`). The entry that gives it back is made with the hold, so its end needs no memory, and it is sent behind everything else that was sent about the hold.
- An **event** is what the log reports to the control loop (`DurableLogPort::Events`). It runs in a turn of the control loop.

The compiler checks what crosses: the function of an entry captures nothing, and every argument is of a type that `crossesLoops` admits: numbers, strings, descriptors, exceptions, containers of these, immutable shared values and handles. Whatever belongs to one loop, such as a promise, a fulfiller or a coroutine, stays on it; the other side knows it by a number.

## 1. What each side owns

| State | Where |
| --- | --- |
| The node's end of each process's channel: socket, unread input, open registrations | log loop. The process pool creates the pair of sockets and hands the node's end over |
| Objects, records, their order, the append and flush frontiers, confirmations | log loop |
| The log as an owner: peer table, send queues, receipts. The log as a peer: streams of other nodes, what is held for them, the floors | log loop |
| Rebuilds, segments, manifests, snapshots, the files of the objects | log loop and its file threads |
| The owner fences (`ownerFenceThrough`) and the highest epoch the log has learned of each shard | log loop. This is the last check for a shard |
| The log's timers: peers, seals, the lease wake, draining definitions, recovery | the log loop's timer |
| The log's object store client | the log loop's network, with connections of its own |
| Threads for files and segment decoding | they answer to the log loop |
| The log's counters | log loop; the state endpoint asks for them |
| The seed of a database (`DatabaseSeed`) | log loop; its start and progress are questions, and routing stays on the control loop |
| The log's sessions with its peers: its streams to them, the tails it reads, the sessions they open to it | log loop, on its own network (3.5). The cluster key stays on the control loop, which signs and judges their handshakes |
| The lease of the node's epoch (`NodeLease`) | shared, under a lock (3.1) |
| **The alarm schedule** (`AlarmSchedule`): the alarms, their hints in the object store and their discovery | **control loop**, with a store client of its own |
| Membership, shards, process pool, catalog, WebSocket registry, the node's other peer sessions | control loop |

**Why the alarm schedule is on the control loop.** Firing an alarm is a request, and only the node can make one. For every alarm it looks at, the schedule needs the state of the namespace, the process the alarm goes to, free capacity and the shard's epoch. On the log loop each would be a question, and whether an alarm is still current would be an answer that ages. On the control loop all of them are synchronous reads next to their use. From the log the schedule needs two things: the report "this object's alarm is now at time T", which comes with the object's news (2.2), and the open of an object, which is a question that waits anyway. A report that arrives late does no harm, because every alarm is checked against the object's own database when it fires.

**The thread** is set up as a forwarding loop is: a named thread (`cow-durable-log`), its own `kj::setupAsyncIo`, the node's event loop settings, an event loop trace of its own with the suffix `.durable-log`, and a log callback of its own. Its log lines and diagnostics wait in `LoopLines` until the control loop writes them to the node's one sink, because that loop owns the cache that removes secrets from diagnostics. Up to 1 MiB of them waits; what comes on top is dropped, and a `lines-dropped` line says how many. The only other process-wide state the log writes is the time of the last append, which the allocator's idle trim reads (`MemoryWatermark::noteDaemonAppend`): one atomic store.

## 2. The boundary

Everything that crosses is a member of `DurableLogPort`.

### 2.1 What the control loop sends and asks

| Member | Kind | Sent or asked |
| --- | --- | --- |
| `start` | question; the node serves nothing before the answer. Then the log takes the sessions its peers open (3.5) | once |
| `run` | a promise that fails only when the log cannot go on; the node then ends | once |
| `stop` | question, with a bound (3.2) | by the drain |
| `setNodeEpoch` | command | at each registration of an epoch |
| `leaseSettled` | signal | at each settled heartbeat of the current epoch |
| `setMembers`, `setCatalog` | published values | at each change of the members; at each applied state of the catalog |
| `shardEpochLearned` | command "the shard is owned at epoch e", with what the predecessor left | when the shard map learns an epoch |
| `shardGone` | command that carries the epoch that ended (3.2) | for each shard released, lost or dropped |
| `guardRoot` | the store's format marker as the node accepted it; the log guards its manifests with a guard of its own | once |
| `openObject` | question; it promises nothing | for each request to an object and each alarm |
| `reserveObject` | question, answered with a hold (3.3) | for each dispatch |
| `holdConnection` | a hold | for each WebSocket to an object |
| `objectFailed` | command | for each request to an object that failed |
| `authorizeSocketOpen` | question with owned values (3.3) | for each park and adoption of an object's sockets |
| `waitForAlarmRebuild` | question | for an alarm whose object is being rebuilt |
| `closeNamespaces` | question (3.3) | while a namespace is being deleted |
| `startSeed`, `seedProgress` | questions | for the seed of a database |
| `channelOpened` | command that hands over the node's end of the channel | at each start of a durable process |
| `processEnded` | question (3.4) | at each end of a durable process |
| `drainChannel` | question, answered once (3.4) | when a durable process drains |
| `stateJson`, `memoryJson` | questions, waited for up to one second (section 5) | for the state endpoint |
| `sqlWalFrameLimitBytes` | no question: it follows from the settings alone | for each database request |

### 2.2 What the log tells and asks the control loop

| Member | Kind | What the control loop does |
| --- | --- | --- |
| `Events::leaseEnded` | event | the membership marks the epoch expired if it is still its own, and the node drops its shards (3.1) |
| `Events::shardLost` | event "the shard is lost through epoch e" | the shard map fences the owner (3.2) |
| `Events::epochWritten` | event | the alarm schedule learns which epoch of the node the log's records carry |
| `Events::objectChanged` | event, at most one waiting for each object (section 4) | the object's WebSocket relays go away or learn of a reset; the alarm schedule takes the object's alarm and whether its files are here |
| `Events::rootChanged` | event | the node's root guard fences |
| `closeObjects` | question | a rebuild that finds the object in use has the durable processes reset and waits for their end |
| `signPeer`, `verifyPeer`, `authorizePeer`, `waitPeerRetired` | questions | the handshakes of the log's sessions (3.5) |
| lines | `LoopLines` and a signal | they are written to the node's sink (section 1) |
| turns | an atomic counter | the control loop watches it (section 5) |

## 3. The six points

### 3.1 The node's lease

**Rule.** A write is confirmed only when the lease of the node's epoch is held at a reading of the lease clock that is taken after the record is held where it has to be. The lease is closed before anything that shows the loss to another node.

**Where the two sides are ordered.** The lock of `NodeLease`. The log takes it to judge; the membership takes it wherever it reads or changes the lease: to begin an epoch, to send and settle a heartbeat, to close it. Every judgment is either before or after the closing, and after it the verdict is never "held" again: a closed epoch stays closed.

**Which value the log reads.** The lease itself, not a copy. A copy would have to carry the heartbeats in flight, because they decide between "wait" and "expired", and two sides judging two copies could disagree about one moment. The clock is read *inside* the lock: the lease takes a reading below its last one for a clock that went back and closes the epoch for good, so two threads that read first and lock later could end a healthy epoch. Under the lock there is a clock reading, comparisons and a map of the few heartbeats in flight: nothing that can wait, no I/O and no log line.

Steps of a confirmation, all in one turn of the log loop:

1. The log finds the records that are appended, held by their peers or flushed, and next in the order of their object. Nothing of this needs the control loop.
2. For each it judges the lease: it takes the lock, reads the clock, judges and gives the lock back.
3. *Held*: the write is confirmed. The log takes the record out of the waiting ones and queues the answer to the process.
4. *Wait*: nothing is answered. The log judges again when a heartbeat settles or at the time the verdict named.
5. *Expired*: the log refuses and excludes everything that waits, refuses new records and new reservations of that epoch, and sends the event `leaseEnded`.

Steps of a loss, on the control loop:

1. The membership closes the lease under the lock: by its own expiry check every 100 ms or at a failed heartbeat, at the event `leaseEnded`, when another process holds the node's id, or when it stops.
2. It marks the epoch expired, and the node drops its shards, if that epoch is still the membership's own. An event for epoch n that arrives under n + 1 changes nothing, because the shards were dropped before n + 1 was registered.
3. Only then does it do what others can see. It registers a new epoch only after the old one expired, and its `stop()` closes the lease before it removes the heartbeat object.

**Why no confirmation can follow a visible loss.** Others learn of the loss from the age of the last heartbeat, from a newer epoch this node registers, from the removed heartbeat object or from a release marker. The first is later than the node's own end of the lease: the node counts the TTL from the moment it sent its last good heartbeat, the others wait the TTL plus the grace ([cluster state](cluster-state.md), section 3, "Expiry"). The second and the third happen after the closing, by the steps above. The marker is section 3.2. So the decision in step 3 of a confirmation is always earlier than the loss anybody else can see. At that moment the record is already held where every confirmed record is held, and a new owner starts to read only after it saw the loss. It finds the record as it finds any other.

The answer may reach the process after the loss is visible, since its bytes are written in a later turn. That is harmless: the write *is* in the history the new owner reads. What must never happen is a *decision* after the loss, when a new owner may have finished its recovery without the record.

**What the control loop waits for:** the lock, nothing else. It does not wait for confirmations that are already decided: by the argument above that wait would protect nothing, and it would tie the giving up of shards to a log loop that may stand still. The lock is the one exception to "no loop waits synchronously on another".

**Between the event and the drop.** Until the control loop has dropped the shards, it may still route a request to an object of the lost epoch. Its reservation is refused with `DO_OWNER_EXPIRED`, because *reserve* judges the lease too.

### 3.2 A shard that leaves

**Rule.** A shard leaves in one of three ways, and in each the log refuses before anybody else can see it. (a) The lease ended: 3.1 covers it, for all shards. (b) The log learned of a newer owner: it fences the shard in the same turn. (c) The node drains and gives the shard away while it still holds its lease: the marker is written only after the log has answered *stop*.

**Where the two sides are ordered.** For (b) and (c): the turn of the log loop that raises the fence or sets `stopped`. Taking a record and confirming one look at both first.

For (b): a peer refuses an append as fenced and the store confirms it, or this node gives a complete tail to a newer owner. The log raises its fence, refuses what waits, marks the objects as gone, and sends the event `shardLost` with the epoch the fence covers. The control loop fences the owner in its shard map when the event arrives. A request routed in between is refused by *reserve*.

For (c): only the drain writes release markers (`DurableShards::releaseAll`), in this order:

1. The drain waits for the requests to objects and closes the durable processes; the end of each is answered (3.4). The alarm schedule stops.
2. The control loop asks *stop*. The log sets `stopped` in the turn that runs it. From then on it takes and confirms nothing.
3. The log seals what is left into segments, for at most the rest of the drain's period and 10 s more, flushes its files and answers. It answers only after it has read the last words of every process whose end it was told before.
4. The control loop writes the markers and the owner hints, and tells the log that each shard is gone.
5. If no answer comes within `FLUSH_LIMIT_MS` (10 s) after the limit of the sealing, no marker is written. The node goes on to leave: the membership closes the lease and then removes the heartbeat, and the shards fall to others with it.

**Why no confirmation can follow the visible release.** The marker is written after the answer to *stop*; the answer is sent after the turn that set `stopped`; no turn after that confirms.

**Order between the loops.**

- `shardGone` carries the epoch that ended, taken before the shard map lets the entry go. A command that arrives late cannot touch an object of a newer epoch.
- The commands and questions of the control loop arrive in the order it sent them. "The shard is gone through epoch e", "the node's epoch is n + 1" and "open this object at e + 1" can therefore not overtake each other. A published value has no such order against them, so none of these three is one. A published value is delivered before the questions sent after it.
- `shardEpochLearned` may lag. This is safe, because for a peer's append it is only the faster of two sources. The floor that counts is raised after the log has read the epoch's object from the store and before it answers a tail, on the log loop, in one place with the appends it must refuse. The log keeps the highest epoch it has learned of a shard also when the shard map forgets the shard, because what it refuses as a peer may rest on it.

### 3.3 Answers that age

**Rule.** An answer carries the generations it was given for. In the turn in which the control loop acts on it, it compares once more what only it knows. The last check is the log's own, when the process opens the files and when it sends a record.

| Answer | What it was given for | What can change before its use | Who checks last |
| --- | --- | --- | --- |
| *open*: "the object is ready" | node epoch, shard epoch, data epoch | everything: the request still waits for a process, for admission and for code after this answer | *reserve* |
| *reserve*: a hold | process id and generation, node epoch, shard epoch, definition | the shard, the process, the version, the request itself | the control loop in the turn of the answer, then the log at the open and at each record |
| *close namespaces*: "nothing of these is open" | the catalog that was published before the question | a process opens an object of the namespace | the log: an open is checked against the catalog, which no longer names the namespace as active |
| socket authority | process generation, open id | a newer open; the end of the process | the socket's own state in the turn the answer arrives |

A question about an object carries the node epoch it was asked under. The log refuses it (`DO_SHARD_EPOCH_MISMATCH`) when that is not the epoch it has registered.

**Reserve.** The registration has to be made before another request can prepare the object's files for another generation. A check alone would be worthless after a hop between the loops, so the check registers.

*Where the two sides are ordered:* the turn of the log loop that runs *reserve*. Two requests, a rebuild, a drain of the channel and a fence all meet there.

1. The control loop selects the process, makes its checks and builds the request.
2. It asks *reserve* with the object's identity and epochs, the process and its generation, and the definition.
3. In one turn the log judges the lease, makes every check of a dispatch, counts the holder and notes the channel. It answers with a hold, or with a refusal.
4. In the turn the answer arrives, the control loop checks again what only it knows: the shard is held at the same epoch, an alarm is still current, the request's lease still runs, the process still takes calls, and the definition is the one it prepared. If so, the request takes the hold, nothing waits from there until the request is handed over, and the hold is marked as sent as it is handed over. If not, the request is refused and the hold goes back unused.
5. When the request ends, the hold ends.

The registration reaches the log before the request can reach the process. This matters because the log ends the whole channel when a process opens files that no dispatch announced.

*A hold that goes back unused* (`ObjectHold::neverSent`, or any hold that ends without `sent()`) takes back the count of holders and, if no file of the object is open on that channel and no other hold exists, also the binding of the object to that process. Otherwise the object would stay bound to that process, and every other process would be refused with "another durable generation still holds the object" until the channel closes. If the asker is gone before the answer arrives, the answer gives the hold back itself.

*Not ready is not a refusal.* *Reserve* answers "not ready" when the log or the object is not ready yet, when the selected process has not introduced itself yet or drains, or when the process has stopped taking calls by the time the answer arrives. The request then gives its place in the process back and starts again with *open*, once, while its caller still waits.

*Why nothing is lost between the answer and its use:* a rebuild that starts in between sees the hold and has the process closed, as for a running request. A fence or a lost lease makes the log refuse the open and every record, whatever the control loop believed. The request then fails or is uncertain. A wrong confirmation is not possible, because confirming looks at none of these answers.

**Sockets.** `authorizeSocketOpen` answers whether this open is the present one in a process that still takes work, and with it the record of the attempts to park the object's sockets and to adopt them (`SocketTransitions`). The record lasts as long as the open does and is kept with the registration, but only the socket code on the control loop reads and writes it, never the log. Answers arrive in the order asked, so two attempts cannot change places. An open that ended after the answer does no harm: the socket then belongs to a generation that no longer matches, and its relay refuses.

**Alarms.** Whether an alarm is current is no answer of the log. It is a synchronous check on the control loop, beside the shard's epoch, in the turn of step 4.

### 3.4 The end of a process

**Rule.** The log reads everything a process has written before it judges which objects need repair, and the exit is announced only after the log has answered.

**Where the two sides are ordered.** The log's turn that runs *process ended*. The pool asks it after it has reaped the process, so nothing can be written any more and all that was written is in the socket.

1. The pool reaps the process and reads its event pipe.
2. It asks *process ended* with the channel's id.
3. The log lets a read that has just finished deliver its bytes first. Then it stops its reader, asks the socket how much it holds, reads that, and handles every complete frame.
4. It ends the channel, marks the objects that were open for repair, removes the channel and answers.
5. The pool announces the exit.

Step 3 does not read until the socket's end, so a descriptor that was inherited further cannot hold it open. It does not read until the socket is empty either, so another holder that goes on writing cannot keep it busy. What was there when it began is all that the process has written, and the socket's buffer bounds it.

**Why this order is needed.** A rebuild replaces the files only after the processes are gone: it asks `closeObjects`, which waits for these exits. If an exit were announced before the last bytes are handled, a record of the dead process could be taken after its object was rebuilt.

**The start.** The pool creates the socket pair, starts the process and hands over the node's end in the same turn (`channelOpened`). What the process writes before the log reads waits in the socket. A start that fails has handed over nothing, so there is nothing to end. *Reserve* for a process whose first message the log has not read yet answers "not ready" (3.3), not "no channel": a missing channel has its process replaced, and a new one must not be.

**Draining one process** (rotation, shutdown). After *drain* the log asks the process to close its objects, grants no reservation on this channel, and answers once, when no file is open and no request is out on it. The answer cannot age: nothing new can start on a channel that drains. A channel that broke is answered with the end of its process.

### 3.5 Peers

**Rule.** A receipt counts only for the session it was given on, and only on the log loop. Which loop carried the bytes does not matter for correctness, only for time.

**Where the two sides are ordered.** The log's turn that handles the receipt. It looks up the peer and compares the session number, the node epoch and the peer's identity, because the membership can change while an append is on its way. The identity is compared with the published members.

**The sessions are the log's.** `DurableLogPeers` (`durable-log-peers.h`) lives on the log loop and holds the log's sessions with its peers. `PeerSink` is the line between the log and its transport; behind it is a stream on one of these sessions. So a confirmation with peers passes no other loop: the owner's log loop sends the record, the peer's log loop takes it and answers on the same session, and the owner handles the receipt in a turn of its log loop.

- *To a peer.* One session to each node at a time: to each peer the log streams to, and to each previous owner whose tail a recovery reads. The log loop dials it on its own network with the purpose `durable-log` (`PEER_PURPOSE_DURABLE_LOG`, `peer-purpose-router.h`), and the streams and the tail reads share it. A stream keeps its session when a newer one replaces it for later streams (the member's new epoch, a new signing key, a failure); the old session closes when nothing uses it any more.
- *From a peer.* The node's peer listener (a forwarding loop's, or the control loop's in a node without them, `RoutedPeerListener`) reads a CONNECT up to its headers. If its purpose is `durable-log` and the log has registered for it, the listener takes a place for a pending handshake in the node's inbound session budget or answers 503, takes the socket off its own loop, and pushes it into the log's inbox. The log loop registers the socket, has the control loop judge the handshake, and answers: 401 or 409 when it is refused, otherwise 200, and then serves the session.
- *The key.* The cluster key stays on the control loop. The log asks it to sign a CONNECT, to verify the answer to it, and to judge a peer's CONNECT (`DurableLogPort::signPeer`, `verifyPeer`, `authorizePeer`). What goes there and back are plain values: headers, a status, capabilities. Whether a session is still signed with the current key the log reads itself, from an atomic counter of the signing key. A session that a key signed ends when that key has been out of the key file for its window, as every peer session does. The control loop keeps a fence for this, and the log holds it as a `LoopHandle` that the session's promise owns: the fence goes back when the session has ended, never before.
- *Registration.* The log registers its inbox at the end of *start*, once it has read its files, and `~DurableLogPort` removes it first, before anything else ends. Before and after that a CONNECT for the log has no owner, and the listener answers it 503 (`peerPurposeNeedsOwner`, `peer-purpose-router.h`) and gives back what it held, as for any refused CONNECT. A session of the node's other peer services would take no calls of the log, and the owner uses its session to a peer for as long as it stays connected (`DurableLogPeers::session`), so such a session would refuse the owner's streams for as long. Refused instead, the owner's dial fails, and its next stream dials again. A node takes no peer connections before its log has registered, since its forwarding loops are made, or its control loop listens for peers, only after *start* returns; only the end of a node comes to this.
- *Other sessions.* The log's calls (`openDurableLog`, `fetchDurableTail`) are served only on sessions of this purpose. Every other peer session answers them as unimplemented. A node whose log sends them on another session therefore cannot stream to this one, so a cluster is upgraded as a whole.

**What crosses loops.** No session object crosses. Only one value does, `PeerHandoffSocket`: the socket's descriptor, which no loop has registered while it travels; the request's headers, held with the accepting loop's header table, which they point into; the place in the inbound session budget; and the socket's place in the descriptor budget. It is destroyed, and the socket closed, in one of three places:

1. on the log loop, when the session made from it ends (`DurableLogPeers::serveHandoff`). `~LogSide` ends these sessions first (`DurableLogPeers::endIncoming`), while the log they call still exists;
2. on the control loop, in the inbox's `close()`, which `~DurableLogPort` calls after removing the owner: what still waits in the inbox is destroyed there;
3. on the loop of the listener, when the inbox is closed or holds `WAITING_SESSIONS` (32) already: `push` refuses it, it ends with the listener's turn, and the peer sees its connection closed and dials again.

**Where the limits for peers are charged.** On the log loop, where the bytes arrive: a call is charged from the turn in which the log loop reads it until the log has answered it (`DurableLogPeers::SinkServer`, `Bootstrap`). The limits are those of section 4: 1,024 calls and 8 MiB for one node, 4,096 calls in all. There is no queue between that read and the log, so the charge counts what the log has taken and not answered, which is what waits for the disk or a test's gate. A peer that the log does not keep up with is still held back: a loop that is busy reads no more from the peer's socket, TCP holds the sender, and the sender has no more than its window on the way (`APPEND_WINDOW_BYTES`, 8 MiB for each peer).

**What rests on one loop.** A receipt, its session check and the confirmation are one turn. `serveDurableTail` raises the floor and then reads the tail, so that it has every append taken before it: both are on the log loop, in one turn. `usable()` of a tail reads its session directly.

**What the state endpoint shows.** The log's sessions are in `durableLog.peerSessions`, by node: `connected`, `connecting`, `connectAttempts`, `successfulConnections`, `disconnects` and `tailFailures`.

### 3.6 Stopping

**Rule.** First no new requests, then no processes, then no confirmations, then no shards, then no membership, and the thread last.

**Where the two sides are ordered.** The answer to *stop*.

1. The drain refuses new requests and waits for the running ones.
2. The durable processes are closed. Each is drained, ended, and read to its end (3.4). A write that waits for its confirmation keeps its request, and so step 1, open until the drain's period is over.
3. *Stop*: from this turn on nothing is confirmed. What was taken but not confirmed stays on the disk and at the peers, and the next owner may find it; its caller got no success.
4. The release markers are written (3.2).
5. The membership stops: it closes the lease, then removes the heartbeat.
6. `~DurableLogPort` removes the log as the owner of its peer purpose, closes the inbox and both mailboxes, and joins the thread.

*The emergency exit* skips steps 1 to 4: all processes are killed first, so no confirmation reaches anybody. It writes no marker, and it gives the membership's stop at most 250 ms.

*An exception in the node* unwinds the scope that holds the port, and only then stops the membership. The port joins the thread in its destructor, so the thread has ended before the heartbeat goes.

The join is the only place where the control loop stands still for the log. Therefore the log loop never waits synchronously for the control loop, and the two do not use `kj::Executor::executeAsync` with each other: giving up such a call blocks until the other thread has acknowledged it. Commands that arrive after a mailbox closed are dropped with their holds. This happens, because requests that end during the unwinding still give theirs up.

## 4. Memory and limits

**Nothing between the loops can refuse a confirmation.** The decision and its queue, the answers to the process, are both on the log loop. No mailbox lies on that path.

There is one mailbox for each direction. It has no bound of its own and refuses nothing: what waits in it is bounded by what sends. Its receiver is woken once for everything that waits, delivers up to 64 entries in one turn (`LoopEnd::ENTRIES_PER_TURN`) and then lets the loop's sockets and timers run.

| What waits | Bound | When more comes |
| --- | --- | --- |
| Commands, events and answers, in the order they were sent | one for each thing that sends one: a process that starts or ends, a shard, an epoch, a question, a failed request | they wait; nothing is refused, and nothing is dropped before the mailbox closes |
| The end of a hold | one for each hold, made with it | none can come: the hold owns its entry |
| "A heartbeat settled", "lines were added" | one each (signals) | nothing more waits |
| The members, the catalog | one each (published values) | the value is replaced |
| What happened to one object: its alarm, whether its files are here, a reset, deleted facets | one for each object at one ownership of it | merged into the one that waits: the newest alarm and state of the files, the last reset, the set of deleted facets |
| Questions about objects: *open*, *reserve*, sockets | one at a time for each admitted request or socket, so the node's admission bounds them | while the log stands still none is asked: the request is refused before it is sent to a process (section 5) |
| Records to a peer, in transit | 8 MiB for each peer (`APPEND_WINDOW_BYTES`): the window of the stream | the log stops sending to this peer; the records stay in its queue |
| Calls from peers: records, tails, drops, trims | 4,096 calls in all, and 1,024 calls and 8 MiB for one node (`DurableLogPeers::MAX_CALLS`, `MAX_CALLS_PER_NODE`, `MAX_BYTES_PER_NODE`), charged on the log loop from the turn that reads the call until the log answers it (3.5) | an append is refused as "full" and the owner sends it again; it was never counted as held. The log hears of the gap with the next piece of the stream, so that it does not join the pieces it has to another record. A refused tail is asked again, and a refused trim is covered by the next. A drop is counted and never refused: the next stream would begin with the same drop, so a node that stays loaded would take no stream of that owner again. It is 8 bytes for each record, and the owner's isolated records bound how many there are |

**Other queues on the log loop:**

- *From a process:* the log reads up to 64 KiB at a time and handles at most 16 frames, or half a millisecond, in one go before other work runs; it reads again when it has handled what it read. What it has not read stays in the socket, and then in the process that wrote it. This is the back-pressure, and the tenant's process pays for it.
- *To a process:* one small answer for each request the process sent. There is no other limit.
- *Records not yet in a segment*, the queue to each peer and the jobs for the file threads have no limit of their own; a seal starts when the bytes reach `segmentBytes`. The window of each peer's stream bounds only what is in transit.

A record is counted once, by the log that took it. No record crosses between the loops. The calls to peers that are not answered yet, with their bytes, are `recordsToPeers` in `memoryJson`, and the calls from peers that the log has not answered are `callsFromPeers`.

**Descriptors.** The log loop holds, for each peer, the session it opened and the session the peer opened to it: 2(n - 1) in a cluster of n nodes, and one more for each previous owner whose tail a recovery reads. While a session is replaced, the old one stays until the streams and tail reads that use it end, so for a while there can be twice as many; a tail session that failed stays with its tail in the log's cache until a tail read that comes more than 2 s after its last use removes it. On top of that come at most 32 sockets that wait in its inbox, so a log loop that stands still holds no more than 32 of the node's pending handshakes. Every one of them is counted in the node's descriptor budget for invocations from the moment its socket exists until it is closed, also while it waits in the inbox: the log's own sessions as `PEER_OUTBOUND`, the peers' as `PEER_INBOUND`. Peer sessions of every purpose share a reserve of 64 descriptors (`OTHER_PEER_SESSION_DESCRIPTORS`); past it, each one leaves one fewer for tenant work, whose native channels and upstream connections are refused when nothing is left (`InvocationSocketBudget::open`). That budget never refuses a peer session. What bounds the log's sessions is this: one session to each node at a time; for the sessions peers open, the node's inbound session budget, which every purpose shares (`PeerInboundSessionBudget`: 128 pending handshakes, 36 sessions for each peer), past which a CONNECT is answered 503; and the inbox, past which a CONNECT is closed unanswered. In both cases the peer dials again.

## 5. Failure

| What happens | What the node does | What durable processes see | What peers see |
| --- | --- | --- | --- |
| **An exception ends the log loop** | The thread sends the reason to the control loop and closes its mailbox. What the control loop has asked is refused, and the node ends, because `DurableLogPort::run()` fails. A task of the log that fails alone writes a line and nothing more | No more answers, then the end. Waiting writes are uncertain | The heartbeat is removed at once. Others take the shards and read the tails |
| **The log loop stands still** | The control loop keeps answering, and **stops renewing the lease** (below) | Writes wait and then fail by the process's own limit, `confirmTimeoutMs`. Requests to objects get 503 once the loop has been silent for `confirmTimeoutMs`, and for one second at least, also those that wait for *open* or *reserve* already. The exit of a process is not announced, so a rebuild does not go on | Appends to this node get no receipt, and its sessions answer no keepalive. Each owner closes its session after 5 s without an answer (`PEER_KEEPALIVE_TIMEOUT`, `peer-liveness.h`), the stream's calls fail, and its log counts the peer as lost (`peer-lost`). From then on its records are confirmed by the peers it can reach (`DurableLog::checkConfirmations`). Until then its writes to this peer wait, and since both limits are 5 s by default, a write sent as the stall begins can fail rather than wait. A write that waits for this peer still, because no other selected peer is reachable or because it is a transaction in pieces, which keeps the holders it chose, fails when its process gives up after `confirmTimeoutMs` (`FROM_GAVE_UP`). A new CONNECT waits in the inbox, and the owner's dial ends after `peerTimeoutMs`. After the TTL plus the grace the node is no member and the shards move |
| **The control loop stands still** | No heartbeat goes out. The log goes on confirming until the lease ends by the clock, then refuses everything. This is right: until then nobody else may own the shards | Writes of running requests without peers are confirmed until the lease ends | Receipts go on: the sessions are the log's. A new session waits, since the control loop signs and judges its handshake |
| **The process is gone** | Everything ends together | Their parent is gone; they end | The sessions break. After the TTL plus the grace the shards move |

**A standing log loop costs the node its lease.** If the heartbeat went on while the log stands still, the node would keep shards that it can no longer write, for as long as the stall lasts. So the log loop counts its turns, at least one every 100 ms (`TURN_INTERVAL_MS`), and the control loop watches the count. The membership sends no heartbeat, and registers no epoch, while the count has stood still for longer than one heartbeat interval and one second at least (`SILENCE_FLOOR_MS`). The second is a floor for every judgement of a silence: both loops look every 100 ms by timers of their own, which drift against each other, so a log that turns as usual now and then looks silent for one or two of those intervals. The control loop adds up only the time in which it ran itself, at most two intervals for each of its own looks, so a node that was paused as a whole has no standing log loop. A node with a standing log loop therefore loses its shards as a node whose only loop stands still does: after the TTL plus the grace, to the same takeover. No new limit appears and the node does not end itself; when the loop runs again, the node registers a new epoch, as after any long stall.

Both moments, the first heartbeat withheld and the first one sent again, write a line that names the silent log loop (`heartbeat-withheld`, `heartbeat-resumed`), so that nobody has to look for the cause in the network or the store.

The state endpoint does not hang with the log: it waits up to one second for the log's section and then writes how long the loop has been silent (`silentMs`). That is the moment somebody will look at it.

## 6. What a request pays

Each request to an object crosses twice, for *open* and *reserve*, and gives one hold back. The measured price of one exchange between two loops is about 12 µs of CPU on the asking side and 8 µs on the other, with 26 µs added at the median, at 4,000 exchanges a second; it falls as wakes are shared ([threaded node forwarding](threaded-node-forwarding.md), "Loaded mailbox round trips"). The same document puts the work of the log at 80 to 104 µs for one local insert. That work is off the control loop. A read gains nothing from the log's thread and pays the two exchanges.

**An object that is already here** pays both exchanges as well. *Open* only says that the object is ready, and *reserve* judges that again, so the control loop could leave *open* out while it has a hold at the object for the same node epoch, shard epoch and data epoch. Such a hold lives only while another request to the object runs: it would help only with many requests to one object at once, and there warm reads do not lose by the second exchange (section 7, decision 5). So every request asks *open*, and there is one path.

## 7. Decisions

1. **The alarm schedule is not part of the log.** Inside the log, every step of the schedule would be a question to the node; on the control loop its reads are synchronous, and the log reports to it what changed (section 1).
2. **The log has sessions of its own with its peers.** Only so does a confirmation with peers need no other loop (3.5).
3. **A standing log loop costs the node its lease**, by withholding the heartbeat. This is what a node whose only loop stands still does, and the alternatives are worse: ending the node also ends its stateless requests, and doing nothing leaves objects that cannot be written, without an end.
4. **The lease is judged under a lock.** With messages only, the log would confirm against a copy of the lease, and the control loop would have to wait for the log before it shows a loss, also when the log stands still. The lock is held for a clock reading and a few comparisons; nothing that can wait may ever move under it.
5. ***Open* is asked for every request to an object**, also for one that is already here. Warm reads of one object with 32 clients, where requests overlap and *open* could be left out, do not lose by the second exchange: 1,844 requests a second and a median of 16.9 ms with the log on its own thread, against 1,716 and 17.6 ms with both ends of the mailbox on one loop (five alternating runs on Linux arm64, the spread of each larger than the difference).
