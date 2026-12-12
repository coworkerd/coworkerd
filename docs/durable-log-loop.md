# The durable log on an event loop of its own

This is the design for issue #436, step 4 of [threaded node forwarding](threaded-node-forwarding.md). The four steps of section 6 are built: the alarm schedule has an owner of its own, the log runs on a thread with an event loop of its own, whatever passes between it and the rest of the node goes through a mailbox, and the log has sessions of its own with its peers. The document says what moves, how the two sides talk to each other, and at which point each race between them is decided.

References such as `durable-log.c++:3930` mean a file in `node/` and a line at commit `d1c6b74e`. They are the evidence for this design and will not be kept up to date, and "today" means that commit; the last pull request of section 6 replaces this document by a description without them. What number 4 added is not at that commit, so the text on it names classes and functions instead.

**Today** one event loop, the *control loop*, does everything described here. `DurableLog` is an object on that loop. It reads what the durable processes write, gives every record its place in the order, appends it, sends it to the peers, and answers the process when the record is held where it has to be. The rest of the node calls it directly and it calls back directly.

**After the change** `DurableLog` lives on a thread with an event loop of its own, the *log loop*. Four decisions carry the design:

1. **The lease is judged under a short lock, on the log loop.** A confirmation and the loss of the lease are ordered by that lock and by nothing else. The control loop waits for no message before it shows a loss (section 3.1).
2. **A request gets its place at an object by one question that checks and registers in one step.** Today these are two calls in one turn of one loop (section 3.3).
3. **The schedule of the alarms leaves `DurableLog` and stays on the control loop.** It needs ownership, the catalog and the process pool at every step, and the log at none. This removes eight of the hooks and makes one of the four "answers that age" disappear (section 1).
4. **A release marker is written only after the log has answered that it stopped** (section 3.2).

Words used below:

- A **command** is an owned value sent to the other loop; the sender needs no answer.
- A **question** is a command with an answer, which arrives in a later turn of the asker's loop.
- A **published value** is an immutable snapshot that its owner replaces as a whole and the other loop reads when it needs it. The table of routes that the control loop gives to the forwarding loops works this way already (`main.c++:12659`).
- A **hold** is a move-only value that stands for one request or one WebSocket at one object. Giving it up is a command.

## 1. What each side owns

| State | Today | After |
| --- | --- | --- |
| The node's end of each process's channel: socket, unread input, open registrations | control loop, `durable-log.c++:2490-2610` | log loop. The process pool creates the pair of sockets and hands one end over |
| Objects, records, their order, the append and flush frontiers, confirmations | control loop | log loop |
| The log as an owner: peer table, send queues, receipts. The log as a peer: streams of other nodes, what is held for them, the floors | control loop | log loop |
| Rebuilds, segments, manifests, snapshots, the files of the objects | control loop and its file threads | log loop and the same file threads |
| The owner fences, `ownerFenceThrough` | control loop | log loop. This is the last check for a shard |
| Timers: peers (100 ms, `durable-log.c++:3568-3593`), seals (`:4160`), lease wake (`:3996`), draining definitions (`:6630`), recovery | the control loop's timer | the log loop's timer |
| The object store client (`durable-log.c++:1353`) | on the control loop's network | on the log loop's network, with connections of its own. It is an instance of its own already |
| Threads for files and segment decoding (`durable-log.c++:1187-1245`, `:1249-1336`, `:1363-1369`) | answer to the loop that asked | unchanged; the loop that asks is now the log loop |
| Counters | plain members, read by `json()` (`:11038`) and `memoryJson()` (`:11311`) | plain members of the log loop; the state endpoint asks for them |
| **The alarm schedule**: `alarms`, its indexes and pump, the hints in the object store and their discovery (`durable-log.c++:1370-1410`, `:8728-9234`) | inside `DurableLog` | **control loop**, an object of its own with its own store client |
| The lease of the node's epoch, `LeaseTracker` (`membership.h:52-102`) | control loop | shared, under a lock |
| The log's sessions with its peers: its streams to them, the tails it reads, the sessions they open to it | control loop | log loop, on its own network (3.5). The cluster key stays on the control loop, which signs and judges their handshakes |
| Membership, shards, process pool, catalog, WebSocket registry, the node's other peer sessions | control loop | control loop |

**Why the alarm schedule stays.** Firing an alarm is a request, "so only the node can do it" (`durable-log.h:386-388`). The schedule asks for the state of the namespace, the process an alarm goes to, free capacity and the shard's epoch for every alarm it looks at. On the log loop each would be a question, and `alarmFireIsCurrent` would be an answer that ages in front of the process. On the control loop all of them stay what they are: synchronous reads next to their use. From the log the schedule needs two things: the report "this object's alarm is now at time T", which is an event (`durable-log.c++:2929-2938`), and the open of an object in the background, which waits already. A report that arrives late does no harm, because every alarm is checked against the object's own database when it fires (`durable-log.h:519-520`).

**The thread** is set up as a forwarding loop is (`forwarding-loop.c++:326-363`): a named thread, its own `kj::setupAsyncIo`, the node's event loop settings, and a log callback of its own, because the control loop owns the cache used to remove secrets from log lines. The log hands its lines to the control loop, which writes them to the node's one sink. Up to 1 MiB of them waits there; what comes on top is dropped, and a line says how many.

## 2. The complete boundary

### How the list was made and checked

The public methods of `DurableLog` and `PeerSink`, the fields of `Hooks`, the closures of a tail connection, and every private member through which the log reaches outside were marked as deprecated in a scratch copy of `durable-log.h`. All 45 translation units of the node were compiled against that copy; the compiler named each use. The list was then compared with `git grep`. Process-wide state and the friends of the class were found by reading, since no declaration marks them.

Limits: the compile was the macOS configuration. The files of the log, its tail service and the database seed contain only three platform switches, all about files (`durable-log.c++:79`, `:152`, `:5672`), and none around a call that crosses. `process-pool.c++` reaches the log only through the three callbacks set at `main.c++:12393-12398`.

Five public methods have no caller outside the class: `tenantBytesHere`, `namespacesJson`, `closeIncoming`, `tailFor` and `raiseFloor`. They will become private or go.

### 2.1 Calls into the log

"At once" says whether the caller uses the answer, or relies on the effect, in the same turn.

**Requests and objects**

| Call | From | At once | How often | Becomes |
| --- | --- | --- | --- | --- |
| `openObject` | `main.c++:8993`; alarms `:9271` | no; it waits | each request to an object; each alarm | question *open* |
| `checkObjectDispatch` | `main.c++:2927` | **yes**: the request is sent in the same turn | each dispatch | question *reserve*, answered with a hold |
| `objectDispatched` | `main.c++:9064` | **yes**: nothing may run between it and the check | each dispatch | part of *reserve* |
| `objectRequestFinished` | `admission-finish.h:19` | no | each dispatch | the hold is given up |
| `objectConnectionOpened` | `main.c++:4772` | no | each WebSocket to an object | a second hold, taken from the request's hold |
| `objectConnectionClosed` | `main.c++:4747`, `:4989` | no | each such socket; each park | that hold is given up |
| `objectFailed` | `main.c++:9141` | no | each answer of 500 or more | command |
| `authorizeSocketOpen` | `main.c++:8828` | **yes**: the caller writes through the references it gets | each park, adoption, and their follow-ups | question with owned values (3.3) |
| `sqlWalFrameLimitBytes` | `main.c++:4129` | yes | each database request | computed by the caller; it uses only configuration (`durable-log.c++:3222-3241`) |
| `alarmFireIsCurrent`, `alarmCapacityAvailable` | `main.c++:9037`; `:9047`, `:9264` | yes | each alarm | leave with the alarm schedule |
| `waitForAlarmRebuild` | `main.c++:9275`, `:9315` | no; it waits | an alarm whose object is being rebuilt | question |

**Processes and their channels**

| Call | From | At once | How often | Becomes |
| --- | --- | --- | --- | --- |
| `openChannel` | `main.c++:12394`, used at `process-pool.c++:3216` | yes: the descriptor goes into the child | each start of a durable process | the pool creates the pair; a command hands over the node's end |
| `closeChannel` | `main.c++:12396`, used at `process-pool.c++:3961` | **yes**: two lines later the exit is announced (`:3963`) | each end of a durable process | question *process ended* (3.4) |
| `drainChannel` | `main.c++:12397`, used at `process-pool.c++:4189` | **yes**: the process is then told to end (`:4349`, `:5426`) | polled while a process drains | command *begin drain* and one answer *drained* |
| `drainThreadedNamespaces` | `main.c++:12533` | yes: the caller forgets the namespaces that are done | every 100 ms while a namespace is being deleted | question |

**Ownership, epoch and lease**

| Call | From | At once | How often | Becomes |
| --- | --- | --- | --- | --- |
| `setNodeEpoch` | `main.c++:12623`; polled every 200 ms at `:11695-11699` | no | each registration | command at the registration; the poll goes |
| `leaseSettled` | `main.c++:12416` | no | each heartbeat (5 s) | command; several become one |
| `shardGone` | `main.c++:12401` | **yes**: the shard map relies on it | each shard lost or released | command that carries the epoch it covers (3.2) |
| `shardTaken` | `main.c++:12423` | no | each shard taken | goes to the alarm schedule |

**The log as a peer of other nodes**

| Call | From | At once | How often | Becomes |
| --- | --- | --- | --- | --- |
| `openIncoming`, `persistentPeerControlsEnabled` | `main.c++:7678`, `:7675` | yes | each stream of a peer | question |
| `appendIncoming` | `main.c++:7596` | **yes**: the answer is the peer's receipt | each record or piece of one | question with owned bytes |
| `dropIncoming` | `main.c++:7634` | **yes**: the owner sends records only after the answer, "until the current exclusions are held" (`durable-log.c++:3772-3777`) | each refused write; each new stream | question |
| `trimIncoming` | `main.c++:7622` | no | each seal | command, in the order of the stream |
| `appendPersistentIncoming`, `trimPersistentIncoming`, `dropPersistentIncoming` | `main.c++:7588`, `:7620`, `:7628` | no; they wait | never in production today: they need the peer journal, which startup leaves empty (`durable-log.h:395-397`) | the same questions |
| `peerAckGateClosedForTest`, `waitForPeerAckGateForTest` | `main.c++:7601`, `:7611` | yes | tests | the gate moves behind the question |
| `canAnswerRestoredTail` | `durable-tail-rpc.c++:23` | yes | each tail request | part of one question *tail* |
| `raisePeerFence`, then `readRemoteTail` | `durable-tail-rpc.c++:32-33` | no; they wait, and the order counts | each tail request | one question *tail*; both steps stay on the log loop |
| `tryReservePeerTailReply` | `durable-tail-rpc.c++:44` | yes | each reply read from disk | part of *tail*; its release is a command |

**Life of the log and the state endpoint**

| Call | From | At once | How often | Becomes |
| --- | --- | --- | --- | --- |
| constructor, the `set...Hook` calls, `setRootGuard` | `main.c++:12350-12456`, `:12619` | - | once | the settings are values; the hooks go |
| `start` | `main.c++:12624` | waits before anything is served | once | question |
| `run` | `main.c++:12701` | a failure ends the node | once | the thread itself; its end is a promise in the same place |
| `stop` | `main.c++:11528` | waits before the shards are released | once | question *stop* |
| `json`, `memoryJson` | `main.c++:12456`, `:12498` | yes | each state request | question |
| `DatabaseSeed`, a friend of the class | `database-seed.c++:86-255` | yes: it reads and writes the log's private members | each seeded database | the job runs on the log loop; its start and progress are questions; routing stays on the control loop |

### 2.2 What the log calls

| Hook or reference | Set at; used at | At once | How often | Becomes |
| --- | --- | --- | --- | --- |
| lease check | `main.c++:12412`; `durable-log.c++:3317`, `:3931` | **yes**: it decides | twice for each record | the lock around the lease (3.1) |
| lease lost | `main.c++:12413`; `durable-log.c++:3991` | **yes**: the shards are dropped inside the call, and the log is called back | once for each lost epoch | event |
| `ownerFenceHook` | `main.c++:12375`; `durable-log.c++:9634` | yes | each shard found lost | event |
| `knownShardEpoch` | `main.c++:12362`; `durable-log.c++:9598`, `:9639` | yes | each append and tail request of a peer | command "the shard is owned at epoch e", plus the log's own fences |
| `namespaceActive` | `main.c++:12451`; `durable-log.c++:2774`, `:9467` | yes | each open of an object's files | published value |
| `tenantQuotaBytes` | `main.c++:12448`; `durable-log.c++:3298`, `:11295` | yes | each record | published value |
| membership, by reference | `main.c++:12356`; for example `durable-log.c++:3446`, `:3517`, `:6269`, `:7609`, `:7687`, `:10034` | yes | each record, each receipt, each recovery | published value: members, epochs held, members kept for recovery |
| `predecessorEpochHook` | `main.c++:12378`; `durable-log.c++:7337` | yes | each recovery | the value travels with the command "the shard is owned at epoch e" |
| `closeObjects` | `main.c++:12363`; `durable-log.c++:6744` | no; it waits | a rebuild that finds the object in use | question to the control loop |
| `actorResetHook`, `facetDeletedHook` | `main.c++:12381`, `:12387`; `durable-log.c++:2946`, `:3382` | no | each reset; each deleted facet | events |
| the eight alarm hooks | `main.c++:12430-12446`; `durable-log.c++:1375`, `:1398-1406`, `:8888-8921`, `:9099` | mixed | each alarm | go with the alarm schedule |
| root guard | `main.c++:12619`; `durable-log.c++:4966-4968` | waits, then checks at once | each manifest with a snapshot | an instance for each loop, made from the same startup bytes; a failure is an event |
| `openStream` and the sink: `append`, `trim`, `drop` | `main.c++:12357`; `durable-log.c++:3770`, `:3639`, `:4532`, `:3777`, `:4111` | no; they wait | each record and peer; each seal | calls on the log loop: the sessions are the log's own (3.5) |
| `connectTail` and the handle: `page`, `failed`, `usable` | `main.c++:12372`; `durable-log.c++:7713`, `:7729`, `:7733`, `:7718` | `usable` yes | each page of a recovery | calls on the log loop: the handle and its session are the log's own (3.5) |
| `fetchTail`, `peerJournal`, `appendPeerJournal` | `main.c++:12361`: left empty | - | tests only | unchanged |

**Process-wide state.** Log lines go to `std::cout` from both threads (`durable-log.c++:1427`) and go through the node's one sink (section 1). `MemoryWatermark::noteDaemonAppend` (`durable-log.c++:3361`) is an atomic store and stays. The event loop trace has one writer (`event-loop-trace.h:80-85`) and gets one buffer for each thread: the log's file has the suffix `.durable-log`.

## 3. The six points

### 3.1 The node's lease

**Rule.** A write is confirmed only when the lease of the node's epoch is held at a reading of the lease clock that is taken after the record is held where it has to be. The lease is closed before anything that shows the loss to another node.

**Where the two sides are ordered.** A lock around `LeaseTracker`. The log takes it to judge; membership takes it wherever it reads or changes the tracker (`membership.c++:142`, `:446`, `:580`, `:607-609`, `:615`, `:623`, `:635`, `:957-959`, `:965-967`). Every judgment is either before or after the closing, and after it the verdict is never "held" again: the tracker keeps a closed epoch closed (`:1065-1066`).

**Which value the log reads.** The tracker itself. A published copy would have to carry the heartbeats in flight, because they decide between "wait" and "expired" (`membership.c++:1077-1089`), and two sides judging two copies could disagree about one moment. The clock will be read *inside* the lock: the tracker takes a reading below its last one for a clock that went back and closes the epoch for good (`:1071-1074`), so two threads that read first and lock later would end a healthy epoch.

Steps of a confirmation, all in one turn of the log loop:

1. The log finds the records that are appended, held by their peers or flushed, and next in the order of their object (`durable-log.c++:3878-3921`). Nothing of this needs the control loop.
2. For each it takes the lock, reads the clock, judges, and gives the lock back (today `:3930-3932`).
3. *Held*: the write is confirmed. The log takes the record out of the waiting ones and queues the answer to the process (`:3941-3953`).
4. *Wait*: nothing is answered. The log judges again when a heartbeat settles or at the time the verdict named (`:3996-4010`).
5. *Expired*: the log refuses and excludes everything that waits (`:3976-3989`), refuses new records (`:3317-3322`) and new reservations of that epoch, and sends the event "the lease of epoch n ended".

Steps of a loss, on the control loop:

1. It closes the lease under the lock: by its own check every 100 ms or at a failed heartbeat (`membership.c++:955-962`, `:627`), at the event of step 5, or because another process holds the node's id (`:446`).
2. It marks the expiry and drops the shards if n is still its epoch. This condition stands in the log today (`durable-log.c++:3990`) and moves to the receiver of the event. An event for n that arrives under n + 1 changes nothing, because the shards were dropped before n + 1 was registered.
3. Only then does it do what others can see. It registers a new epoch only after the old one expired (`membership.c++:890-897`). `stop()` removes the heartbeat object (`:252`); it will close the lease first. Today it need not, because the processes are gone or the log is stopped by then (3.6); the rule shall not depend on that.

**Why no confirmation can follow a visible loss.** Others learn of the loss from the age of the last heartbeat, from a newer epoch this node registers, from the removed heartbeat object or from a release marker. The first is later than the node's own end of the lease: the node counts the TTL from the moment it sent its last good heartbeat, the others wait the TTL plus the grace ([cluster state](cluster-state.md), section 3, "Expiry"). The second and third happen after the closing, by the steps above. The marker is section 3.2. (How a node learns that another process registered its id does not change; it closes the lease in the turn in which it learns it, `membership.c++:446`.) So the decision in step 3 is always earlier than the loss anybody else can see. At that moment the record is already held where every confirmed record is held, and a new owner starts to read only after it saw the loss. It finds the record as it finds any other.

The answer may reach the process after the loss is visible. That is so today as well, since the bytes are written in a later turn (`durable-log.c++:2591-2594`), and it is harmless: the write *is* in the history the new owner reads. What must never happen is a *decision* after the loss, when a new owner may have finished its recovery without the record.

**What the control loop waits for:** the lock, nothing else. The earlier design let it wait for granted confirmations to settle ([threaded node forwarding](threaded-node-forwarding.md), "Replication and acknowledgement"). By the argument above that wait protects nothing, and it would tie the giving up of shards to a log loop that may be stalled. The lock is the one exception to "no loop waits synchronously on another". What happens under it is a clock reading, comparisons, and a map with the few heartbeats in flight: no I/O, no log line, no call to anything else. The line that `checkLease` prints today from within the judgment (`membership.c++:143`, `:981`) moves out of it.

**What rests on one loop today:**

- Reading the clock, the verdict and the answer are one turn (`durable-log.c++:3923-3925` says so). They stay one turn of the log loop.
- A lost lease drops the shards inside the confirmation: the log calls the hook, `dropAll` calls `shardGone` for each shard, and that changes the log in the middle of `checkConfirmations` (`durable-log.c++:3991`, `main.c++:12407-12413`, `durable-shards.c++:808-812`). This chain goes. Until the event arrives the control loop may still route a request to such an object; its reservation is refused with `DO_OWNER_EXPIRED`, because *reserve* judges the lease too. The text "The lease at confirmation" in `cluster-state.md` describes the old chain and changes with the code.

### 3.2 A shard that leaves

**Rule.** A shard leaves in one of three ways, and in each the log refuses before anybody else can see it. (a) The lease ended: 3.1 covers it, for all shards. (b) The log learned of a newer owner: it fences the shard in the same turn. (c) The node drains and gives the shard away while it still holds its lease: the marker is written only after the log has answered *stop*.

**Where the two sides are ordered.** For (b) and (c): the turn of the log loop that raises the fence (`durable-log.c++:9606-9633`) or sets `stopped` (`:2435`). Taking a record and confirming one look at both first (`:3246`, `:3267`, `:3823-3834`).

Only (c) is new work. `releaseAll` is the only code that writes a release marker (`durable-shards.c++:859-862`), and the drain is its only caller. It writes the marker and the owner hint *before* it tells the log (`:872-873`), so "nothing is confirmed after the marker" rests on the earlier, awaited `durableLog.stop` (`main.c++:11528-11530`). The steps will be:

1. The drain waits for the requests and closes the durable processes; the end of each is answered (3.4).
2. The control loop asks *stop*. The log sets `stopped` in the turn that runs it. From then on it confirms nothing.
3. The log seals what is left, flushes its files and answers (`durable-log.c++:2443-2485`).
4. The control loop writes the markers and the hints, and sends *shard gone* for each shard.
5. If no answer comes in time, no marker is written. The node goes on to leave: membership closes the lease and then removes the heartbeat, and the shards fall to others with it. This bound is new. Today only the sealing inside `stop` has one (`durable-log.c++:2448`), not the wait for it. It is 10 s after the limit of the sealing, and it is the one bound for everything that the end of a node waits for from its log: the log answers *stop* after it has read the last words of every process whose end it was told before.

For (b): a peer refuses an append as fenced and the store confirms it (`:3714-3735`, `:10669`), or this node gives a complete tail to a newer owner (`:10749`, `:10760`). The log raises its fence, refuses what waits, marks the objects as gone, and sends the event "shard lost through epoch e". The control loop takes the shard out of its map (`durable-shards.c++:790-797`) when the event arrives. A request routed in between is refused by *reserve*.

**Why no confirmation can follow the visible release.** The marker is sent after the answer to *stop*; the answer is sent after the turn that set `stopped`; no turn after that confirms.

**What rests on one loop today:**

- `shardGone` reads the shard's epoch from the shard map while that map is being emptied (`durable-log.c++:9639-9644`). The command will carry the epoch it covers, taken before the entry goes. A command that arrives late cannot touch an object of a newer epoch.
- `shardTaken` has no part in this. It only reads alarm hints (`durable-log.c++:9230-9234`).
- The commands and questions of the control loop arrive in the order it sent them. "Shards gone through e", "the node's epoch is n + 1", "open this object at e + 1" can therefore not overtake each other. A value that is replaced instead of queued (section 4) has no such order, so none of these three may become one. A published value is written before the question that relies on it is sent, and is therefore seen by it.

`knownShardEpoch` becomes such a command too, "the shard is owned at epoch e", and may lag. This is safe, because for a peer's append it is only the faster of two sources. The floor that counts is raised after reading the epoch's object from the store and before a tail is answered (`durable-log.c++:10660-10672`, `durable-tail-rpc.c++:30-33`), on the log loop, in one place with the appends it must refuse. The log keeps what it has learned of a shard also when the shard map forgets the shard, because what it refuses as a peer may rest on it. It goes with the namespace: one entry for each shard of the namespaces in the catalog.

### 3.3 Answers that age

**Rule.** An answer carries the generations it was given for. The control loop compares them once more in the turn in which it acts. The last check is the log's own, when the process opens the files and when it sends a record.

| Answer | Generations it carries | What can change before its use | Who checks last |
| --- | --- | --- | --- |
| *open*: "the object is ready" | node epoch, shard epoch, data epoch, as asked | everything: today the request already waits for a process, for admission and for code after this answer (`main.c++:9006-9034`) | *reserve* |
| *reserve*: a hold | process id and generation, node epoch, shard epoch, definition, number of the hold | the shard, the process, the version, the request itself | the control loop in the turn of the send, then the log at the open and at each record |
| *drained namespaces*: "nothing of these is open" | the catalog revision it was asked with | a process opens an object of the namespace | the log: the catalog without the namespace is published before the question, and an open is checked against it (`durable-log.c++:2774`) |
| socket authority | process generation, open id | a newer open; the end of the process | the socket's own state (`canPark`, `belongsTo`, `adoptable`) in the turn the answer arrives |
| alarm is current | - | - | stays a synchronous check on the control loop, beside the shard's epoch (`main.c++:9036-9037`) |

**Reserve.** Today `checkObjectDispatch` (`main.c++:2927`), the send (`:2959`, `:2975`) and `objectDispatched` (`:9064`) are one turn. The comments say why: the registration is made "before another request can prepare these files again" (`durable-log.h:512`). A check alone would be worthless after a hop. So the check will register.

*Where the two sides are ordered:* the turn of the log loop that runs *reserve*. Two requests, a rebuild, a drain of the channel and a fence all meet there.

1. The control loop selects the process, makes its checks and builds the request, as today up to `main.c++:2918`.
2. It asks *reserve* with the object's identity and epochs, the process and generation, and the definition.
3. In one turn the log judges the lease, makes all the checks of `checkObjectDispatch` (`durable-log.c++:6145-6201`), counts the holder and notes the channel (`:6224-6231`). It answers with a hold, or with the refusal it gives today.
4. In the turn the answer arrives, the control loop checks again: the same generation of the process is selected and takes calls; version, secrets and definition are the ones of step 1; the shard is held at the same epoch; the request's lease and deadline still run; no drain has begun. If so, it marks the hold as used and sends the request in this turn. If not, it gives the hold back unused and refuses, or tries once more in the way a retiring process is retried today (`main.c++:9085-9097`).
5. When the request ends, the hold is given up.

The registration reaches the log before the request can reach the process. This matters because the log ends the whole channel when a process opens files that no dispatch announced (`durable-log.c++:2729-2731`).

*A hold that is given back unused* needs care; it cannot occur today. It must take back the count of holders and, if no file of the object is open on that channel and no other hold exists, also `dispatchPending` and `dispatchedChannel`. Otherwise the object would stay bound to that process, and every other process would be refused with "another durable generation still holds the object" (`durable-log.c++:6169-6170`) until the channel closes. If the asker is gone before the answer, the answer itself gives the hold back.

*Why nothing is lost between the answer and its use:* a rebuild that starts in between sees the hold (`:6733-6734`) and has the process closed, as for a running request. A fence or a lost lease makes the log refuse the open (`:2774-2780`) and every record (`:3246-3323`), whatever the control loop believed. The request then fails or is uncertain, as today. A wrong confirmation is not possible, because confirming looks at none of these answers.

**Open** keeps its meaning. The loop that follows `membership.epoch` inside it (`durable-log.c++:6269-6272`) becomes a comparison with the node epoch in the question: the log waits for the command that brings a newer epoch, and refuses a question of an older one.

**Sockets.** `authorizeSocketOpen` returns references into the registration, to be used "without yielding" (`durable-log.h:508`). What they point to, the last attempt to park and to adopt (`:499-507`), is used only by the socket code (`main.c++:9589-9650`, `:9663-9665`, `:9694-9696`). It is kept with the registration, because it lasts as long as the open does, but only the socket code reads and writes it. The question returns whether this open is the current one, and with it this record of the attempts. Answers arrive in the order asked, so two attempts cannot change places. An open that ended after the answer does no harm: the socket then belongs to a generation that no longer matches, and its relay refuses.

### 3.4 The end of a process

**Rule.** The log reads everything a process has written before it judges which objects need repair, and the exit is announced only after the log has answered.

**Where the two sides are ordered.** The log's turn that runs *process ended*. The pool asks it after `waitpid` has returned the process (`process-pool.c++:3918`), so nothing can be written any more and all that was written is in the socket.

1. The pool reaps the process and reads its event pipe, as today.
2. It asks *process ended* with the channel's id (today the synchronous call at `:3961`).
3. The log stops its reader, asks how much is in the socket, reads that, and handles every complete frame.
4. It ends the channel and marks the objects that were open for repair (`durable-log.c++:9366-9394`), removes the channel and answers.
5. The pool fulfils the exit signal (today `process-pool.c++:3963`).

Step 3 does not read until the socket's end, so a descriptor that was inherited further cannot hold it open. It does not read until the socket is empty either, so another holder that goes on writing cannot keep it busy. What was there when it began is all that the process has written, and the socket's buffer bounds it.

**Why this order is needed.** A rebuild replaces the files only after the processes are gone: it asks `closeObjects`, which waits for these exit signals (`durable-log.c++:6742-6745`, `process-pool.c++:4668-4680`). If an exit were announced before the last bytes are handled, a record of the dead process could be taken after its object was rebuilt.

**What rests on one loop today.** `closeChannel` handles the bytes that the reader has copied into its buffer (`durable-log.c++:9368-9370`) and then destroys the socket. Bytes still in the socket are dropped. This is safe, since nothing unread was ever confirmed and every open object is repaired. But the rule of the issue holds only for the buffer today. On two threads much more can lie unread when the pool sees the exit, so step 3 is part of the change.

**The start.** The pool creates the socket pair, starts the process and hands over the node's end in the same turn. What the process writes before the log reads waits in the socket. A start that fails has handed over nothing, so there is nothing to end. No answer is needed. But *reserve* for a process whose first message the log has not read yet must be refused as "not ready". Today the same condition counts as a missing channel (`durable-log.c++:6159-6163`), and the caller then has the process replaced (`main.c++:2936-2937`). That is right for a lost channel and wrong for a new one.

**Draining one process** (rotation, shutdown). After *begin drain* the log grants no reservation on this channel (today `durable-log.c++:6165-6166`) and answers once, when no file is open and no dispatch waits for its open. The answer cannot age: nothing new can start on a channel that drains.

### 3.5 Peers

**Rule.** A receipt counts only for the session it was given on, and only on the log loop. Which loop carried the bytes does not matter for correctness, only for time.

**Where the two sides are ordered.** The log's turn that handles the receipt. It looks up the peer and compares the session number, the node epoch and the peer's identity (`durable-log.c++:3521-3527`, `:3645-3647`), as it must today because membership can change while an append is on its way (`:3514-3515`). The identity is compared with the published members.

**The sessions are the log's.** `DurableLogPeers` (`durable-log-peers.h`) lives on the log loop and holds the log's sessions with its peers. `PeerSink` stays the line between the log and its transport; behind it is now a stream on one of these sessions. So a confirmation with peers passes no other loop: the owner's log loop sends the record, the peer's log loop takes it and answers on the same session, and the owner handles the receipt in a turn of its log loop.

- *To a peer.* One session to each node at a time: to each peer the log streams to, and to each previous owner whose tail a recovery reads. The log loop dials it on its own network with the purpose `durable-log` (`PEER_PURPOSE_DURABLE_LOG`, `peer-purpose-router.h`), and the streams and the tail reads share it. A stream keeps its session when a newer one replaces it for later streams (the member's new epoch, a new signing key, a failure); the old session closes when nothing uses it any more.
- *From a peer.* The node's peer listener (a forwarding loop's, or the control loop's in a node without them, `RoutedPeerListener`) reads a CONNECT up to its headers. If its purpose is `durable-log` and the log has registered for it, the listener takes a place for a pending handshake in the node's inbound session budget or answers 503, takes the socket off its own loop, and pushes it into the log's inbox. The log loop registers the socket, has the control loop judge the handshake, and answers: 401 or 409 when it is refused, otherwise 200, and then serves the session.
- *The key.* The cluster key stays on the control loop. The log asks it to sign a CONNECT, to verify the answer to it, and to judge a peer's CONNECT (`DurableLogPort::signPeer`, `verifyPeer`, `authorizePeer`). What goes there and back are plain values: headers, a status, capabilities. Whether a session is still signed with the current key the log reads itself, from an atomic counter of the signing key. A session that a key signed ends when that key has been out of the key file for its window, as every peer session does. The control loop keeps a fence for this, and the log holds it as a `LoopHandle` that the session's promise owns: the fence goes back when the session has ended, never before.
- *Registration.* The log registers its inbox at the end of *start*, once it has read its files, and `~DurableLogPort` removes it first, before anything else ends. Before and after that a CONNECT for the log has no owner and is served like the node's other peer sessions, which take no calls of the log: the owner's stream is refused, and it dials again.

**What crosses loops.** No session object crosses. Only one value does, `PeerHandoffSocket`: the socket's descriptor, which no loop has registered while it travels; the request's headers, held with the accepting loop's header table, which they point into; the place in the inbound session budget; and the socket's place in the descriptor budget. It is destroyed, and the socket closed, in one of three places:

1. on the log loop, when the session made from it ends (`DurableLogPeers::serveHandoff`). `~LogSide` ends these sessions first (`DurableLogPeers::endIncoming`), while the log they call still exists;
2. on the control loop, in the inbox's `close()`, which `~DurableLogPort` calls after removing the owner: what still waits in the inbox is destroyed there;
3. on the loop of the listener, when the inbox is closed or holds `WAITING_SESSIONS` (32) already: `push` refuses it, it ends with the listener's turn, and the peer sees its connection closed and dials again.

**Where the limits for peers are charged.** On the log loop, where the bytes arrive: a call is charged from the turn in which the log loop reads it until the log has answered it (`DurableLogPeers::SinkServer`, `Bootstrap`). The limits are those of section 4: 1,024 calls and 8 MiB for one node, 4,096 calls in all. There is no queue between that read and the log, so the charge counts what the log has taken and not answered, which is what waits for the disk or a test's gate. A peer that the log does not keep up with is still held back: a loop that is busy reads no more from the peer's socket, TCP holds the sender, and the sender has no more than its window on the way (`APPEND_WINDOW_BYTES`, 8 MiB for each peer).

**What rests on one loop.** A receipt, its session check and the confirmation are one turn (`durable-log.c++:3645-3691`). `serveDurableTail` raises the floor and then reads the tail, "so it has every append taken before it" (`durable-tail-rpc.c++:30-33`): both are on the log loop, in one turn. `usable()` reads the session directly again (`durable-log.h:338`, `durable-log.c++:7718`).

### 3.6 Stopping

**Rule.** First no new requests, then no processes, then no confirmations, then no shards, then no membership, and the thread last.

**Where the two sides are ordered.** The answer to *stop*.

1. The drain refuses new requests and waits for the running ones (`main.c++:11517-11522`).
2. The durable processes are closed. Each is drained, ended, and read to its end (3.4). A write that waits for its confirmation keeps its request, and so step 1, open until the drain's period is over.
3. *Stop*: from this turn on nothing is confirmed. What was taken but not confirmed stays on the disk and at the peers, and the next owner may find it; its caller got no success.
4. The release markers are written (3.2).
5. Membership stops: it closes the lease, then removes the heartbeat.
6. The control loop closes the mailbox, tells the loop to end, and joins the thread.

*The emergency exit* skips steps 1 to 4: all processes are killed first (`main.c++:11473-11479`), so no confirmation reaches anybody. It writes no marker. With the drain turned off, the node leaves its main scope at once (`:11448-11454`); this is the same path as the next one.

*An exception in the node* unwinds the scope that holds the log, and only then calls `membership->stop()` (`main.c++:12710-12714`). The log's owner joins the thread in its destructor, so the thread has ended before the heartbeat goes.

The join is the only place where the control loop stands still for the log. Therefore the log loop must never wait synchronously for the control loop, and the two may not use `kj::Executor::executeAsync` with each other: giving up such a call blocks until the other thread has acknowledged it. Commands that arrive after the mailbox closed are dropped with their holds. This happens, because requests that end during the unwinding still give theirs up.

## 4. Memory and limits

**Nothing between the loops can refuse a confirmation.** The decision and its queue, the answers to the process, are both on the log loop. No mailbox lies on that path.

There is one mailbox for each direction. Its wake is coalesced, and one turn handles a bounded number of entries and then lets the loop's sockets run. The entries are:

| What waits | Bound | Who pays | When full |
| --- | --- | --- | --- |
| Things that must arrive, in the order they were sent: *process ended*, *shard gone*, the node's new epoch, "the lease ended", a hold given up, the results of questions | one entry reserved when the process, the held shard, the registration, the hold or the question is created; it is part of that object | that object | cannot be full: the sender owns the place already |
| The newest value is enough, and nothing may depend on its order against the entries: "a heartbeat settled", published values | one cell each | fixed | the value is replaced |
| What happened to one object: its alarm changed, it was reset, a facet was deleted | one entry for each object and kind, kept with the object | the object | a later one is merged into the one that waits: the newest alarm of each facet, the last reset, the set of deleted facets |
| Questions of the control loop: *open*, *reserve*, sockets, state | at most one or two for each admitted request or socket; one for the state endpoint at a time | the request's own admission | the request is refused with `OVERLOADED` before it is sent to a process; nothing has run |
| Records to a peer, in transit | 8 MiB for each peer, as today | the log; the bytes are those of its send window | the log stops sending to this peer; the records stay in its queue |
| Calls from peers: records, *tail*, drops, trims | 4,096 calls in all and 1,024 for one node, the limits the persistent path has today (`durable-log.h:1511-1512`), and 8 MiB for one node, which is the window of its stream | the node, as a peer; charged on the log loop from the turn that reads the call until the log answers it (3.5) | an append is refused as "full" and the owner sends it again (`durable-log.c++:3655-3669`); it was never counted as held. The log hears of the gap with the next piece of the stream, so that it does not join the pieces it has to another record. A refused tail is asked again, and a refused trim is covered by the next. A drop is counted and never refused: the next stream would begin with the same drop (`:4114`), so a node that stays loaded would take no stream of that owner again. It is 8 bytes for each record, and the owner's isolated records bound how many there are |

**Queues that exist already** stay on the log loop:

- *From a process:* the log reads 64 KiB at a time (`durable-log.c++:2543`) and handles at most 16 frames in one go (`:2557`). What it has not read stays in the socket, and then in the process that wrote it. This is the back-pressure, and the tenant's process pays for it.
- *To a process:* one small answer for each request the process sent (`:2603-2609`). There is no other limit today; the change adds none and moves none of it between the loops.
- *Records not yet in a segment*, the queue to each peer and the jobs for the file threads (`:3387`, `:3468-3469`, `:1199`) have no limit of their own today; a seal starts when the bytes reach `segmentBytes` (`:3202`). The thread does not change that. It adds at most one send window for each peer.

A record is counted once, by the log that took it. No record crosses between the loops. The calls to peers that are not answered yet, with their bytes, are `recordsToPeers` in `memoryJson`, and the calls from peers that the log has not answered are `callsFromPeers`.

**Descriptors.** The log loop holds, for each peer, the session it opened and the session the peer opened to it: 2(n - 1) in a cluster of n nodes, and one more for each previous owner whose tail a recovery reads. While a session is replaced, the old one stays until the streams and tail reads that use it end, so for a while there can be twice as many; a tail session that failed stays with its tail in the log's cache until a tail read that comes more than 2 s after its last use removes it. On top of that come at most 32 sockets that wait in its inbox, so a log loop that stands still holds no more than 32 of the node's pending handshakes. Every one of them is counted in the node's descriptor budget for invocations from the moment its socket exists until it is closed, also while it waits in the inbox: the log's own sessions as `PEER_OUTBOUND`, the peers' as `PEER_INBOUND`. Peer sessions of every purpose share a reserve of 64 descriptors (`OTHER_PEER_SESSION_DESCRIPTORS`); past it, each one leaves one fewer for tenant work, whose native channels and upstream connections are refused when nothing is left (`InvocationSocketBudget::open`). That budget never refuses a peer session. What bounds the log's sessions is this: one session to each node at a time; for the sessions peers open, the node's inbound session budget, which every purpose shares (`PeerInboundSessionBudget`: 128 pending handshakes, 36 sessions for each peer), past which a CONNECT is answered 503; and the inbox, past which a CONNECT is closed unanswered. In both cases the peer dials again.

## 5. Failure

| What happens | What the node does | What durable processes see | What peers see |
| --- | --- | --- | --- |
| **An exception ends the log loop** | The thread closes its mailbox and reports; the node ends, as it does today when `durableLog.run()` fails (`main.c++:12701`, `:12710-12713`). A failed task alone still writes only a line (`durable-log.c++:1423-1425`) | No more answers, then the end. Waiting writes are uncertain | The heartbeat is removed at once. Others take the shards and read the tails |
| **The log loop stands still** | The control loop keeps answering, and **stops renewing the lease** (below) | Writes wait and then fail by the process's own limit, `confirmTimeoutMs` (`process-pool.c++:3291`, `durable-log.c++:2950-2965`). Requests to objects get 503 once the loop has been silent for `confirmTimeoutMs`, and for one second at least, also those that wait for *open* or *reserve* already. The exit of a process is not announced, so a rebuild does not go on | Appends to this node get no receipt, and its sessions answer no keepalive. Each owner closes its session after 5 s without an answer (`PEER_KEEPALIVE_TIMEOUT`, `peer-liveness.h`), the stream's calls fail, and its log counts the peer as lost (`peer-lost`). From then on its records are confirmed by the peers it can reach (`DurableLog::checkConfirmations`). Until then its writes to this peer wait, and since both limits are 5 s by default, a write sent as the stall begins can fail rather than wait. A write that waits for this peer still, because no other selected peer is reachable or because it is a transaction in pieces, which keeps the holders it chose, fails when its process gives up after `confirmTimeoutMs` (`FROM_GAVE_UP`). A new CONNECT waits in the inbox, and the owner's dial ends after `peerTimeoutMs`. After the TTL plus the grace the node is no member and the shards move |
| **The control loop stands still** | No heartbeat goes out. The log goes on confirming until the lease ends by the clock, then refuses everything. This is right: until then nobody else may own the shards | Writes of running requests without peers are confirmed until the lease ends | Receipts go on: the sessions are the log's. A new session waits, since the control loop signs and judges its handshake |
| **The process is gone** | Everything ends together, as today | Their parent is gone; they end | As today |

**A standing log loop needs a rule of its own.** Today one stall stops everything: the heartbeat too, so a node that cannot confirm loses its shards 25 s after its last heartbeat, with the default settings. With two threads the heartbeat would go on, and the node would keep shards that it can no longer write for as long as the stall lasts. So the log loop counts its turns, at least one every 100 ms, and the control loop watches the count. Membership sends no heartbeat, and registers no epoch, while the count has stood still for longer than one heartbeat interval and one second at least. The second is a floor for every judgement of a silence: both loops look every 100 ms by timers of their own, which drift against each other, so a log that turns as usual now and then looks silent for one or two of those intervals. The control loop adds up only the time in which it ran itself, so a node that was paused as a whole has no standing log loop. This gives today's behaviour back: the same cause, the same 25 s, the same takeover. No new limit appears and the node does not end itself; when the loop runs again, the node registers a new epoch, as after any long stall.

Both moments, the first heartbeat withheld and the first one sent again, write a line that names the silent log loop (`heartbeat-withheld`, `heartbeat-resumed`), so that nobody has to look for the cause in the network or the store.

The state endpoint does not hang with the log: it waits up to one second for the log's section and then writes how long the loop has been silent (`silentMs`). That is the moment somebody will look at it.

## 6. The order of the work

Each pull request is correct by itself and leaves one way of confirming. None adds a setting.

**1. The alarm schedule gets an owner of its own.** One loop. `AlarmSchedule` takes `durable-log.c++:8728-9234`, the hints, the discovery and their store client; the log reports alarms as events. It deletes the eight alarm hooks, `setAlarmHook`, `setAlarmSchedulingHooks`, `setAlarmTakeoverHook`, `alarmFireIsCurrent`, `alarmCapacityAvailable` and `shardTaken` from `DurableLog`. A move without a change of behaviour. One unit test looks into the private table of alarms today (`durable-channel-test.c++:652-772`) and moves to the new class.

**2. The boundary.** Still one loop. Every entry of section 2 becomes what its last column says, through the mailbox, but both ends run on the control loop. The delivery is already in a later turn, so every race of section 3 can occur and can be tested with barriers, without threads. It deletes the hooks, the reference to membership, the chain from a lost lease back into the log, `checkObjectDispatch`/`objectDispatched`, the poll of the epoch, the friendship of `DatabaseSeed` and the unused methods. It changes "The lease at confirmation" in `cluster-state.md` and the rule on granted confirmations in `threaded-node-forwarding.md`. The unit tests the issue asks for come here, each also with its guard removed:

| Test | Guard that is removed to see it fail |
| --- | --- |
| a receipt against a lost lease; the same against `stop()` of membership | the judgment under the lock; the closing before the removal |
| two threads judging at the same time | the clock read inside the lock |
| a receipt against a shard that leaves; a marker against the last confirmation | `stopped` and the fence at the confirmation; the wait for the answer |
| a late receipt of an earlier session, and of an earlier node epoch | the comparison of the session |
| a process that ends with unread records; a rebuild that waits for this end | reading what the socket holds; the answer before the exit signal |
| a reservation against the end of its process, a fence, a rebuild, a drain; one given back unused | the second check in the turn of the send; the undo |
| a stop with an outstanding confirmation | `stopped` |

**3. The thread.** The log, its network, timer and store client move to the log loop, and the delivery becomes a delivery between threads; there is no version inside one loop any more. It adds the rule for a standing log loop. Before it is ready: the log's tests under ThreadSanitizer, the repeats under a CPU limit, all default cluster cases, and the readings before and after: latency and rate of confirmed writes with 1 and 32 clients, with and without peers, and the CPU of both loops.

**4. The log's own session to each peer.** After #437. It deletes the crossing of records and receipts and the sinks on the control loop. From here on a confirmation with peers needs no other loop. The readings with peers are repeated. Built as 3.5 says, with these differences:

- A node of an earlier version sends its log's calls on its general peer session. This node's general sessions no longer take them, so such an owner cannot stream to it and a recovery there cannot read its tails; the other way round works. A cluster is upgraded as a whole.
- The state of the log's sessions is in `durableLog.peerSessions`, by node: `connected`, `connecting`, `connectAttempts`, `successfulConnections`, `disconnects` and `tailFailures`, which was in `peerConnections` before.
- `usable()` of a tail stays a direct read, not the flag that 3.5 planned for numbers 2 and 3.

Two things this order is chosen for. The hard decisions arrive in number 2, where a failing race can be repeated exactly, and not together with the thread. And if a defect appears in number 3, the cause is the thread or shared memory, not the protocol.

**The means of #434** (read at `8cfbc9a7`) that fit, and those that do not:

- `ExecutionBudgetReturns::Token`: a move-only value whose end is published into a place reserved before. This is the hold. It will be reused with a wake added: #434 reads its reports when the control loop has another reason to run, and a hold on the log loop has no such occasion.
- `ExecutionGrantHandoff`: one result that is waiting, ready, taken or cancelled. This is the answer to a question whose asker may be gone. Its content is fixed to a grant and is charged to the budget for invocations; the pattern is reused, the class is not.
- `ExecutionCompletions` and `ExecutionProgress` carry reports without strings or bytes. They fit the counters of a hold, not questions, answers or records.
- The budget for invocations must not decide about records. It may refuse a *question*. A record that a process has written, and its confirmation, take nothing from it.

#434 leaves requests to objects on the control loop. *Reserve* will therefore have one asker at first. It carries its node epoch and needs no order with other questions, so that a forwarding loop can ask it later.

**What it costs.** Each request to an object will cross twice, for *open* and *reserve*, and give one hold back. The measured price of one exchange between two loops is about 12 µs of CPU on the asking side and 8 µs on the other, with 26 µs added at the median, at 4,000 exchanges a second; it falls as wakes are shared ([threaded node forwarding](threaded-node-forwarding.md), "Loaded mailbox round trips"). The same document puts the work of the log at 80 to 104 µs for one local insert. That work leaves the control loop. A read gains nothing from the log's thread and pays the two exchanges.

**An object that is already here** pays both exchanges as well. *Open* only says that the object is ready, and *reserve* judges that again, so the control loop could leave *open* out while it has a hold at the object for the same node epoch, shard epoch and data epoch. Such a hold lives only while another request to the object runs: it would help only with many requests to one object at once, and there warm reads do not lose by the second exchange (section 7, decision 5). So every request asks *open*, and there is one path. If the object stops being ready between the two questions, *reserve* answers "not ready", which is a different answer from a refusal: the request gives its place in the process back and starts again with *open*, once.

## 7. Decisions

The five questions this design left open are decided as follows.

1. **The alarm schedule belongs to this issue**, as its first pull request. Without it, eight hooks would be turned into messages that nobody wants, and turned back later.
2. **Number 4 belongs to this issue.** #436 stays open until a confirmation with peers needs no other loop, because that is what its first sentence says.
3. **A standing log loop costs the node its lease**, by withholding the heartbeat. This is what happens today, and the alternatives are worse: ending the node also ends its stateless requests, and doing nothing leaves objects that cannot be written, without an end.
4. **The lease is judged under a lock.** With messages only, the log would confirm against a copy of the lease, and the control loop would have to wait for the log before it shows a loss, also when the log stands still. The lock is held for a clock reading and a few comparisons; nothing that can wait may ever move under it.
5. ***Open* is asked for every request to an object**, also for one that is already here. Warm reads of one object with 32 clients, where requests overlap and *open* could be left out, do not lose by the second exchange: 1,844 requests a second and a median of 16.9 ms with the log on its own thread, against 1,716 and 17.6 ms with both sides on one loop (five alternating rounds on Linux arm64, the spread of each larger than the difference).
