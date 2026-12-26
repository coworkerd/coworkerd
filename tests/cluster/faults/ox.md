# Data path observations for the isolated cluster

The helpers in [ox.mjs](ox.mjs) run with the [shared barriers](README.md).
The isolated native worker exercises first open and a single-owner write.
Results from this worker alone cannot establish takeover or recovery after
a host restart.

Linux CI runs the native bucket probes on a disposable S3 store. The
driver [native-bucket.mjs](native-bucket.mjs) takes the build directory with
`coworkerd-durable-channel-test`, `coworkerd-data-ox-keys` and
`coworkerd-data-ox-open` from the same source tree.
The takeover probe checks the structured native refusal after a dropped
finish page, then checks recovery when the complete pages are available.
The covered-file case uses a new disposable root with a real log and a
verified snapshot. It checks the replacement validator, last term read,
and exact DELETE on the wire. The partner journal case compares the
independent peer flush stamp with the owner's receipt stamp on the same host.

## Cold facet deletion and clear in the daemon

Deploy `coldFacetWorker` from [ox-facets.mjs](ox-facets.mjs) on a fresh
single storage node with one durable process. Bind `NOTES` to the SQLite
class `Note`. Keep `Page` as an exported class for the two child facets.
Wait for this deployment's writer and sequence, then read the namespace
id of `Note` from the tenant API. The node and the threaded kernel must
both speak private WAL revision 5.

Call `checkColdFacets({ url, namespaceId, admin, restart, getObject })`
with these operations from the isolated fixture.

- `url()` supplies the current public Worker URL without a trailing slash.
  Compose may publish a different host port when the node restarts.
- `admin(path, method)` returns the parsed management response for the
  path under `/__coworkerd/`, defaulting to GET.
- `restart()` stops the node cleanly, waits for exit, then starts the
  same node on its original directory and addresses.
- `getObject(key)` reads the exact bucket key independently and returns
  the HTTP response, including its body on a missing key.

Both roots write their own value and two different child values. After
process rotation, the first root deletes just the left name and the
second clears its storage. Neither opens a child before the operation.
The helper checks the permanent marks after each response and before
the restart. In the new node epoch the first root and its right child
must retain their values. The second root and all deleted children must
read empty. Each empty child writes its first new value only after that
read, so the helper can verify a higher registration number.

## Takeover from the local partner journal

On a fresh isolated loopback bucket, call
`oxTakeover(binary, keys, { port, bucket, accessKey, secretKey, list, signal })`.
Use `coworkerd-durable-channel-test` and `coworkerd-data-ox-keys`. Hold
exclusive setup access and supply an independent complete listing of key
names through `list()`. The helper creates its own temporary directory and
uses Node's SQLite module to generate one WAL commit for each of two roots.

The fixture seeds the previous OPEN, both cuts and the first LTX file
for each root. The partner journal holds the second commit of each root
without a saved page size for the prefix. The node log loop reopens the
journal on its file worker. It needs two matching database listings and
a verified prefix before publishing each second commit. Before accepting
a page, and again before each hint and log,
it asks the control loop to check the marker, the exact namespace
registration and its deletion mark. A changed registration and a failed
mark read must each leave the candidate waiting.

The next attempt holds both hint checks after the durable fence. The
fixture cancels the caller and releases the checks. Both uploads must
reach publication without help from another attempt. No successor vote
or hint can come from the cancelled caller. Dropping the next attempt’s
last page leaves the candidate without a start or a tenant pin.

The fixture stops the log loop, checks its fence and uploaded positions
offline and starts a new log loop under the same membership epoch. The
original proposal retries. Both successor hints must precede the locator
and OPEN. Each first open follows the previous cut and replays both LTX
files. The resulting image must match the original frame. SQLite checks integrity and
reads 42 and 49. The caller receives the parsed data keys, including both
locators. The process and bucket stay live.

## Unattended recovery before takeover

Pass `autonomous: true` to `oxTakeover` on its own fresh bucket. Leave
`remote` unset. The log loop reopens the same two records as in the local
case. No peer connects and no candidate asks it to finish. A timer scans
the local inventory, including names whose only remaining evidence is a
trimmed row. The control loop checks the bucket marker and the exact
namespace registration and deletion mark. A trimmed row keeps a second
namespace in the inventory. Its first lookup stays pending while the
registration read for the two live roots fails once. The fixture requires
a fresh lookup, successful deletion checks and both missing logs and
hints before releasing that pending read. No timer may duplicate it.

The fixture reads the objects through a separate store connection and
stops the loop. On disk it checks both checksums, both page sizes and
reclamation of both records. There must be no refusal, permanent departure
or owner notice. A new loop then accepts a real finish request, loses its
last answer page and retries after another restart. It must still list
both databases and pass the listing and SQL checks above.

The directory test holds 31 registration reads across multiple passes.
The inventory admits up to 32 concurrent checks across all passes, one
page of distinct names. A node holding just a few namespaces normally
uses one check per namespace even if its journal spans many pages.
The last reader must retry a transient failure without duplicating
any of the 31 blocked reads. An independent mark and a confirmed miss
reclaim their records. A failed marker, a failed deletion check and a
registration for another namespace cannot authorize reclamation.

## Takeover from another process

Pass `remote: true` to `oxTakeover` on a separate new bucket. This runs
a prior owner and a candidate in separate port lifetimes. A second
process runs the holder and restarts for each attempt. Each side has its
own CONTROL and LOG loops. The fixture supplies admitted registrations,
test generation 2 and a temporary peer key. It uses signed loopback
CONNECT and the existing DataPeer protocol. Daemon startup and the
advertised generation are unchanged.

After the first file for each root reaches the bucket, the prior owner
sends the second commit through the forwarding listener and durable log
router. A made-up term must fail. A gap without prefix evidence must
request a resend from zero. Two overlapping sends with prefix evidence
use distinct sinks on one connection. Both must acknowledge position 2.
The owner then notifies coverage of position 1. The same connection
carries a restart deadline and a departure notice in a separate check
of the node-wide stop listener. A wrong destination epoch and a zero
deadline must fail. After restart the holder must still have exactly
the second commit for each root, including the
original frames and both checksums. It has no saved predecessor page size.

Each takeover attempt first requests a successor absent from the bucket.
On the real proposal, the first three holders respectively
replace the original registration, drop the connection lifetime and
withdraw admission while LOG waits for its final check on CONTROL.
None may fence the old term, publish its hints or vote. Each next
process reopens the journal to verify the absence of the fence.

The fourth holder loses its last reply after uploading both roots.
The candidate must have just the first successor hint and no OPEN.
It stops its log loop. The fifth holder checks the durable fence and
both uploaded positions, then attempts a duplicate and a later append
under the old term. Both must fail. The original proposal retries over
a new session through the forwarding listener and the node's durable
log router. LOG accepts a signed connection and binds the sender to
the original registration pair. CONTROL checks the candidate against
the bucket for each page. The candidate records both hints before the
locator and OPEN. The same first-open, SQL, integrity and complete
bucket listing checks apply in both cases.

After both ports stop, the remote case uses a separate database root
with a fixed test owner in the same disposable bucket. The first commit
reaches its own small log at time 9. A child writes the second SQLite
frame at 10 and exits without reporting settlement. Only after reaping
that child and verifying the complete WAL does the test set the recovery
clock to 30. Delivery at 40 must preserve that earlier time and the
alarm grant. The restore reader must select the first image at 9, 20
and 29 and the second at 30. Independent SQLite connections check the
view, user version and integrity of the images from 20 and 30. The final
listing includes the additional cut, two small logs and one alarm hint.

## First open on a disposable bucket

Build `coworkerd-data-ox-open`. Run [oxOpen](ox-open.mjs) from a fixture
with its own loopback S3 server, an `ox-` bucket and an empty private
working directory. Provision the expected bucket once under exclusion.
Install the root history and a typed, unreleased OPEN for a one-shard
namespace with owner `owner`, node epoch 1 and no partners. Keep the
lease and membership fixed for the duration of this isolated check.

Pass a synchronous `onListing(page)` callback to `oxOpen` to keep store
evidence in the fixture. The callback receives the exact `step`,
`openAttempt` and `pageId` before the existing `listing` barrier. Match
the step and its detail's `pageId`, even when two pages have identical
offsets and counts. Each successful response supplies `success`,
`requestCursor`, `nextToken`, `count`, `firstKey` and `lastKey` before
filtering. Empty pages have empty boundary keys. A final empty page still
requires its own receipt. An unsuccessful call produces no success
receipt. A repeated continuation or incomplete scan cannot release a
cut. Raw cursors stay out of the barrier trace.

```js
const position = oxPosition({ database, requestId });
const cut = barriers.hold(barriers.step('owner', 'cut-after', position, attempt));
const opened = oxOpen(binary, barriers, {
  node: 'owner', requestId, database, attempt, instance, term, directory,
  bucket: { port, name, accessKey, secretKey, format, clusterId },
});
const { start } = await Promise.race([cut.reached, opened]);
cut.release();
await opened;
```

Use the hold only on a new cut. A new worker reading an existing answer
reports `cut-answer` without a PUT. The pipe belongs to one worker and
attempt. Acknowledgements resume the matching event only. Each LIST
page and conditional range carries the parent position and open attempt.
The worker uses the shared read-only bucket check with the original
cluster ID and the integration format. It checks the marker and registered
features again after the `first-open` hold and before listing the history.
It uses the native planner and stages the verified pages before `serve`. Open
`opened.sqlite` read-only after successful exit to check SQL independently.

For a write, place the kernel's next commit in `next.frames` (WAL frames
without the file header) in that directory and pass `write: true`. The
worker requires an existing verified image. Compare `delivered.frames`
and the `commit` checksums with the kernel capture. Hold
`small-log-before` to inspect the bucket after `confirmed`, then release
it and wait for `small-log-after`. The first file remains the pre-write
image. Use a fresh directory and a new attempt to read back the published
log and check the new SQL result. Keep frame bytes and bucket credentials
out of the event trace. No test listener is installed in the node.

### Live writer admission

Pass `write: 'guarded'` for a live kernel process in the same isolated
fixture. Use a fresh root with an answered cut immediately after its
verified prefix. Hold `serve`, `admission-granted`, `admission-live`,
`confirmed` and `small-log-before` on the original position and attempt.
The worker and writer exchange the following files in the private case
directory. Finish writing each file before releasing its corresponding hold.

1. At the writer's synchronous check, copy the proposal with `KernelWrite::from`.
   Write `next.offer` as whitespace-separated namespace id, object id, database
   number, WAL open id, sequence, page size, previous and final page counts,
   first frame and frame count. Release `serve`. The worker prepares its
   root-only size account and reports `admission-before` before reserving.
2. At `admission-granted`, return a reservation to the writer only for the
   original `walOpen` and `walSequence`. When the kernel calls `checkLive`,
   release this hold. Wait for `admission-live` before allowing the WAL write.
   A release recorded in the bucket during the first hold prevents this grant.
3. On settlement write `next.result` with the same open id and sequence
   followed by `committed`, `rolled-back` or `recovery-required`. Only a
   commit continues to delivery. Copy the shipper's actual WAL frames into
   `next.frames`, then release `admission-live`. The worker reports
   `local-commit` and transfers the original ticket into the owner log.
4. Compare the local commit number, frame bytes and checksum with the
   owner events. Acknowledge the original shipper request only after
   `confirmed`. Independently control publication with `small-log-before`.

The isolated test driver owns the writer process and its cleanup. The
worker exits on refusal or uncertainty. Testing recovery of an uncertain
reservation uses the longer-lived owner ledger in `data-owner-publication`.

### One partner in a separate process

Pass `write: 'paired'` with the same files and holds. Seed an OPEN term
for `owner` at epoch 1 with one partner `second` and one required vote.
The fixture supplies the partner identity at epoch 2 and a compatible
generation. OwnerDelivery and NodeSessions use the durable-log HTTP
CONNECT dialer on a private socket pair. Both adapters run on the same
loop in this fixture. The partner process checks the requested purpose
and protocol before starting Cap’n Proto. The fixture uses no signing
keys or network listener.
The partner accepts one guarded root commit with a verified prior prefix.
The fixture uses the 64 MiB whole-record ceiling. A two-frame write on
4 KiB pages sends 8,240 bytes and occupies 8,481 bytes with local framing.

The recovered prefix notice and the append share the pending CONNECT.
Each opens its own sink. Inspect `partner.prefix` after exit for the
opening position. It must be exactly one below the new commit. A
refusal fails this single-attempt case immediately.

At `confirmed`, compare `partner.frames` with `next.frames`. The partner
installs the entry in `partner-records`, reloads the index from disk
and saves the recovered bytes as `partner.frames` before answering.
Keep the owner upload held and check that `partner.notice` is absent.
After exit the file must contain the uploaded commit number and the
post-checksum saved by the partner. This tests the existing Cap’n Proto
transport with fixed session identities. After the notice, reopen the
journal and check the exact uploaded checksum, both prefixes and the
absence of retained frames. The child runs file operations synchronously.
Cluster sign-in and live inbound dispatch on the daemon remain separate.

In `data-partner-files`, the first process exits with the record and a
term fence on disk. The second must restore the fence, refuse the next
append, read the exact frames and withhold the finish page until coverage.
It records self-upload and closes admission. The parent must recover
both refusals, see the database on the finish page, then retire it on an
owner notice. This checks local recovery with simulated publication.
In `data-node-port`, startup must complete an interrupted partner trim
on the log worker before the first database grant.

### Recover an unadvertised partner commit

Use the same paired inputs with `write: 'orphan'`. Hold `confirmed`,
compare the kernel frames, then release it and wait for both processes
to exit. Keep the original `commit` detail. The owner sends only the
inherited prefix. No owner upload or final notice may appear.

Move only `partner-records` into an empty directory. Call
`oxPartnerRestart` from `ox-partner.mjs` with the native open binary
and these options.

- Pass `database`, `requestId`, `bucket`, `term`, the saved `commit`
  and the new `directory`. Set `attempt` and `retry` to increasing
  attempt numbers for this partner.
- Set `keys` to the path of `coworkerd-data-ox-keys`. Supply `list()`
  from a separate bucket client. It must return the complete ordered
  listing with `key`, `etag` and `size` on every row. Use an isolated
  bucket with no other active writers.

The fresh process compares two paged listings and replays the predecessor
from the bucket with pinned ranges. A locally consistent prefix proof
with the wrong database checksum must fail before `partner-recovered`.
For a negative control, use a private journal copy. Change the preceding
checksum in both the record and its head and recompute both SHA-256
digests. The mismatch must leave the record and the bucket unchanged.

The helper requests permanent partner departure. It holds the reply for
the due-now root hint and checks the exact new key against the independent
listing. It then waits until the small log exists, checks that the original
record is still present, and interrupts the process before trim. A second
process on the same directory must prove both names, keep admission closed
and settle without an owner notice or any further bucket change. Read
the bucket from a fresh directory with `write: false`, verify the endpoint
and check the resulting SQLite data and integrity independently.

This case covers a single root record in the original open term with
fixed test membership. It exercises the partner log's departure drain.
It does not simulate a successor's `finish` authorization or the rest
of node departure.

In `data-node-sessions`, revoke a registration and restore the identical
member before consuming the queued answer. Also cancel a dial, fence the
owner between pieces and lose the session after the reply. None may
deliver a vote. A gap must request a resend at its own position even
when that callback cancels the original send. Hold a failed notice at 7
and publish 9 then 8 during backoff. Only 9 should leave on retry.

## Inspecting names

Build the test target `coworkerd-data-ox-keys`. Give `oxKeys(binary, names,
{ signal })` the path to that executable and the exact names from one page of
an independent bucket probe. It returns one `{ key, parsed }` per input in
order, including duplicates and `parsed: null` for unknown names. Keep the
original metadata alongside each result. Only the probe accesses the bucket.
[The native parser](../../../node/data/keys.h) supplies the identities.

- `term`, `end`, `locator` and `hint` identify
  a shard. Fetch and decode the start body to distinguish OPEN from VOID.
  A locator or owner hint alone grants no authority.
- `facet`, `facet-mark`, `snapshot`, `small-log`, `merged-log` and `cut`
  identify a database by namespaceId, objectId and number. Files carry
  first, last and term. A cut includes previousCut, either
  null or a term. Names alone cannot establish coverage.
- Unsigned 64-bit fields are decimal strings. Convert them with `BigInt`
  for comparisons. Keep the exact key for conditional reads.

Use the case's single `run(cluster, barriers)` scope. Reserve a work id before
dispatch. `oxPosition({ requestId, database, partnerId, part })` identifies
database work. `oxShardPosition({ namespaceId, shard, term,
commit, partnerId, part })` identifies shard work. A proposal tag, page
cursor or append part distinguishes concurrent work at the same position.
Use a fresh positive attempt for each retry, including after restart.
For the restart case reserve a position for each database before the
process starts, even for an object expected to stay cold. Keep the first
open, read, cut and service events on that position. Give each range a distinct
part tag and keep the parent position and open attempt in detail. Include
all ranges when normalizing the trace for the case assertions.

```js
const position = oxShardPosition({ ...candidate, part: proposalTag });
const step = barriers.step(node, 'start-before', position, attempt);
const gate = barriers.hold(step);
```

The transport uses one `oxReceiver(barriers, node)` per process connection.
Pass the original `{ step, receiptId, detail }` to `receive`. It waits for
that step and returns its exact `{ step, receiptId }`. A null result means
drop the reply. Call `close()` on disconnect. Keep receipt ids unique on
the connection. A late callback keeps its old identity. Other operations
and membership continue independently. The case records client results
separately with `barriers.clientResult`.

## Planned producers for takeover (#569)

These are test-build boundaries for the integrated revision. For a pair
of events use the same attempt with separate `-before` and `-after` steps.
Hold a before step prior to the final synchronous authority check. Recheck
after release. To delay a request already dispatched, use the isolated
store or peer fixture. A delayed reply retains the original request identity.

| Operation | Producer and evidence |
| --- | --- |
| `term-create`, `start`, `release` | Around the conditional create of the exact epoch key. For the final OPEN use `start-before` with OPEN intent after locator proof. Preserve the proposal tag and separate the create result from the start winner established by read-back. |
| `partner-send`, `partner-flush`, `partner-ack` | Capture the original append at dispatch, the durable partner flush before its ACK, and delivery to the owner. Retain both membership epochs, full position and per-send identity across retries. |
| `small-log`, `owner-notice` | Around the actual partner or owner upload and the uploaded-through RPC respectively. Include publisher, file key, covered interval and outcome. Hold the partner's create independently of its finish reply. |
| `finish-page`, `hint`, `finish-answer` | Observe each page at PartnerRound.finishPage with partner, old term, candidate, cursor, next and database ids. Hold `hint-before` at the required root's due-now create inside the page sink. Observe the partner answer only after the last page and all its hint writes have completed. |
| `listing`, `read` | Trace the ordinary recovery client's LIST pages and actual GET response ranges by key, ETag and half-open byte interval. Keep independent probe reads out of this trace. |

## Receiving the first write after restart (#570)

Use `oxRestart(barriers, { node, position, attempt, instance, term, openId,
sameBoot })` once per controlled open. The fixture obtains `sameBoot` from
the applied boot identities. Give `observe(step, detail, frames)` the
producer's exact F0B step. Every observation carries the new instance,
current term and openId. The helper normalizes 64-bit numbers to BigInt.
For this single write the test holds one WAL generation.

| Operation | Additional evidence |
| --- | --- |
| `position-read`, `position-saved` | recordedTerm, through, checksum, pageSize and frames from the durable position. Read it independently of the cold WAL scan. A plausible marker beyond it proves nothing. |
| `checkpoint-request`, `backfill-complete` | walGeneration and the requested or actually backfilled frame count in frames. Report each at its own boundary. |
| `reopen-verified` | ok from exclusive truncation and verification. Retain a failed outcome when falling back. |
| `shipper-prepared` | source (local, bucket or empty), walGeneration and frames sampled after verification or rebuild. Local requires successful verification and the same boot. |
| `wal-published` | walGeneration, request and SQLite's actual endFrame. Hold the file for an independent byte comparison. |
| `commit` | walGeneration, request, number, pageSize, preChecksum and postChecksum. Pass the actual CommitFrames without the WAL header as the separate third argument. |
| `confirmed` | walGeneration, request, number and the actual confirmation outcome. A position save cannot supply it. |

The case calls `takeFrames(commitStep)` once on the same helper. Compare
this disposable copy with the held WAL between the prepared cursor and the
published end frame. The general trace contains no page bytes. Unclaimed
bytes are cleared at teardown. The case captures the client result separately.
Only a definite pre-commit refusal proves absence of a write. A timeout
or NOT_CONFIRMED leaves the outcome uncertain.

## Planned producers for restart (#570)

The test fixture will supply an opaque boot identity before the new node
starts, keeping the original data directory. Reuse it for process restart
and change it for the host case. Record the identity actually applied by
the node and its new instance before any database opens. A kill alone
cannot exercise the changed-boot branch. There is no production override.

- Arm observation before restart. Record the owner, restart mark, exit,
  start, any startup refusal, partner publication and winning term. Keep
  process evidence independent of the first database request.
- Capture `position-saved` after durable persistence and `position-read`
  from LocalDatabase.recorded, including term, through, checksum and the
  WAL boundary. Capture the cursor's open id, page size and frame count
  with the logical position. Record checkpoint request and completion separately.
  On reuse verify and truncate under exclusive reopen before refreshing
  the shipper's prepared WAL position.
- Observe `first-open` on the triggering request or alarm before local or
  bucket work. Record actual listing passes and response ranges including
  metadata probes. Hold the predecessor's `small-log` create across the cut.
- `cut-before` and `cut-after` bracket the conditional create.
  `cut-answer` identifies the exact accepted name and start position at
  LocalDatabase.acknowledgeCut, including a matching read-back after a lost
  reply. A conflict or timeout alone cannot produce that observation.
- At `serve`, before releasing the first request, pin the verified page view
  and report the chosen source and applied position. The case reads this
  disposable image separately for byte comparison. Keep raw pages out of
  general traces. Observe the next actual local commit separately.
- Keep the confirmed seed independent of the last attempt. Probe the
  complete directory again after the cut and late upload, before the next
  write. Include files excluded from replay in that probe.

The native [test replay reader](../../../node/data/test-bucket-replay.h)
can check a staged image through the linked-cut planner. Each case retains
its independent oracle, stop schedule and assertions. Live runs require
the wired node, fresh-bucket checks and the fixture transport. Reuse also
requires the position-aware kernel reopen path.

## First term through the node port

Run `oxFirstTerm(channelBinary, keyBinary, options)` with
`coworkerd-durable-channel-test` and `coworkerd-data-ox-keys`. Supply a fresh
loopback S3 `port`, an empty `ox-` prefixed `bucket`, temporary `accessKey`
and `secretKey`, an independent `list()` returning all names, and optionally
an abort `signal`. Keep all other writers out. Destroy the bucket after the
case, including on failure or cancellation.

The process checks startup failure before local log creation. It installs
the shared dispatch and marker check on the control loop, starts the log
thread, and creates a one-member term through the shard service. A retry
reads the winning OPEN. The test checks the locator, lease rotation, tenant
pin and namespace deletion. The independent listing must contain exactly the
term, start and matching locator under the data and alarm prefixes.

This case uses a fixture registration and tenant view. It exercises the log
port and the bucket separately from the paired first write. It does not
measure a restart of the deployed service.

### Deletion during term creation or after adoption

Pass `race: { barriers, node: 'owner', attempt: 1, adopted: false }` to
`oxFirstTerm`. Hold a step on that node and attempt with
`oxShardPosition({ namespaceId: 'a'.repeat(64), shard: 3, term: 1 })`.
The native process uses a real bucket registration, a fixture tenant view
and the shared namespace dispatch. Each receipt carries the exact
`registration`, deletion `mark`, term `key` and proposal `nonce`.

- With `beforeDispatch: true`, `term-create-before` waits inside the grant before
  final membership and fence checks. Deletion here prevents the conditional term PUT.
- `term-create-after` waits after confirming the exact winner and before
  the grant returns to its second namespace check.
- For either hold, confirm the exact namespace deletion in the bucket and
  then release the hold. A term already created must remain, with no OPEN or locator.
- With `adopted: true`, wait for `namespace-pinned` instead. Confirm deletion
  and release. This case retains the already published OPEN and locator.

Each race receipt includes `detail.clusterId` from the initializer's original
proposal. Pass that value to the independent writer on the first receipt.
Check the bucket marker against it before deletion. Never initialize the
writer's expected identity from storage.

Both races require `namespace-relinquished` after the shared registry
revokes the namespace, the tenant pin count is zero and a new grant fails.
In the first race there was never a pin. This observation covers namespace
authority only. It does not establish settlement of a writer or multipart
completion. The race variant returns recognized late files
of this namespace alongside the term records. Assert their coverage in the
calling case and defer sweeping the term until after the independent list.

### From an empty bucket to the first two commits

Pass an empty private `imageDirectory` and an asynchronous `write` callback
to `oxFirstTerm`. Use this variant separately from `race`. Start a fresh
kernel writer in the same directory with namespace `a` repeated 64 times,
object id `0000000000000003` followed by 48 copies of `f`, database zero
and 4096-byte pages. The test drops the first reply after creating a cut,
evicts the slot and joins two opens through separate grants. The log worker
must see an empty image before the first proposal.

The callback receives `number`, `phase`, `walOpen`, `walSequence` and
`checksum` as strings. Resolve each call only after its corresponding
operation. The test uses its own pipes and files for these steps.

1. On `offer`, run a SQL statement and pause the kernel in admission.
   Write the proposal to `next.offer` as in the guarded case above. At this
   point both attempt fields sent by the probe are zero.
2. On `grant`, compare the original open and sequence. Allow that proposal
   and wait for the kernel's final live check.
3. On `live`, release the check. Write the actual settlement to `next.result`
   and the complete commit from the shipper to `next.frames`. Keep the
   shipper waiting for confirmation.
4. On `confirmed`, compare the reported checksum with the kernel snapshot
   and the delivered bytes in `first.frames` or `second.frames` with the
   shipper payload. Acknowledge only the matching request.

Use two statements that leave a multi-page database. The owner publishes
one small log covering both commits. The next slot must recover from the
bucket. Verify `opened.sqlite` independently with SQLite in immutable
read-only mode, including an integrity check and the expected SQL results.
The test also revokes the namespace before serving a further reopen. The
independent listing must add exactly one cut at 1 and one log from 1 to 2
to the first-term records.

### Direct kernel sockets

Use the same fresh-bucket case with `imageDirectory` and
`writerSockets: { admission, frames, confirmed }` in place of `write`.
Create two private Unix socket pairs. Pass the node ends as distinct file
descriptors above 2. Link [ox-writer.c++](./ox-writer.c++) with the matching
workerd fork's factory test storage and the LTX library. Run it in a separate
empty directory with the two other descriptors and `single` or `batch` as
its arguments. Close all extra copies of the descriptors. Ensure both
children exit and remove their directories on cancellation as well.

Set `writerSockets.coldSibling` to `true` with the original live owner to
exercise object size preparation. The fixture registers a child and
measures it before allowing root growth. After the writer exits, the
fixture seeds that child with a copy of the two-commit root log. A fresh
account must include the exact bytes of both images. Neither measurement
can install a writer or serve the child. The independent listing checks
the additional facet entry, cut and small log under database 1.

The writer installs the real SQLite admission hook. On the first socket it
requests a hold, checks the same proposal immediately before publication and
settles the original attempt. The owner handles these operations on its
event loop. Losing the socket before the final grant cancels the reservation.
Losing it after that grant keeps the charge for exclusive recovery until the
original attempt has been reconciled.

The second socket carries the shipper's existing length-prefixed
`MSG_FRAMES` and `MSG_ACK` messages for open 23. In `single` mode the kernel
waits for each confirmation. In `batch` mode two committed transactions
share one delivery. Check that only the last confirmation arrives for that
batch. Compare the kernel's `confirmed 2` checksum with the `BigInt` passed
to `confirmed` after independent bucket replay. Check the two flushed
payload files and `opened.sqlite` as above. This fixture supplies prebound
descriptors. Daemon process launch and dispatch require separate coverage.

### Inspect the owner journal

At each local flush receipt, open the log worker's private directory and
read the commit back through the owner record reader. Check the registered
shard, stream identity, checksums, page size and digest. The possible
exposure watermark must cover the position while publication is still
zero. In the fenced batch, check both pending charges including the two
237-byte envelopes. After retirement, read the stream again. Both records
must be gone, with exposure and publication through 2. A same-term reopen
retains both values. After a partner change the new term starts with the
same verified publication and zero local exposure. These checks use the
node file worker. The fixture's two frame copies remain independent inputs
to the SQLite comparison.

### One threaded writer on the inherited process connection

Use the [matching threaded WAL factory](https://github.com/coworkerd/workerd/pull/89)
with [ox-threaded-writer.c++](./ox-threaded-writer.c++), the fork's
ActorSqlite and OutputGate implementations, and the LTX library.
Give this child one end of a single Unix socket pair as its only argument.
Run it in a fresh directory. Supply the other end and the child pid as
`writerSockets.process = { fd, pid }` with the usual checksum callback.
Omit the direct writer descriptors and all restart and partner modes.
Close spare descriptors in the parent. Run the port in a separate
directory and use a fresh bucket.

The fixture registers a root after opening it on the selected term. It
rejects an absent registration, a different namespace, storage id, facet
name or parent, a repeated selection, an early attach and a foreign
binding. None may consume the real slot. The real child negotiates
revision 5, receives the empty selection and attaches one shipper.
Creating a table and inserting a row use one admission reply each.
The settlement precedes FRAMES without waiting for another reply.
Require two frame confirmations, then a durable WAL receipt and its
zero-frame replacement before truncation. No pending reservation can
remain. Require the independent listing to contain the locator, term,
start, cut and small log. Verify the kernel checksum at commit 2, SQLite
integrity, value 42 and payload length 150000 after replay.

The child restores and verifies `FD_CLOEXEC` on entry, before constructing
the threaded WAL connection. Use descriptors above stderr. Both sides
use the root name `<namespace>/<object>/1`. The receiver derives its
storage id from the registered root and data epoch. The child uses an
independently fixed test vector. Update the two fixture binaries together.

### Route the first request through a registered shard

For `data-port-log`, the fixture supplies a registered lease, namespace
and process launch. Write the protected peer's actual restart mark twice,
then read it from a listing with one key per page. After removal, verify
the old listing still yields the exact key and the next one omits it.
Put it back between selection and dispatch. The node reads the bucket to
select the owner. Before the first term, check that an unreadable listing
or a different instance cannot authorize a PUT. Protect a peer whose
heartbeat is absent but whose registration remains. Check the destination
epoch, refusal of a second hop and loss of eligibility at dispatch. Drop
ownership during a suspended listing and release the late answer.

Let the first PUT win and fail the next namespace check. The term must
have no start or local authority. On retry, change the order with a
protected peer. Cancel the first waiter while a local request, a forwarded
request and background work wait on the same selection. Require one
read of membership and the original proposal, locator and OPEN. Match
the nonce in the fixture's `ox-winner` line against the locator from
the independent bucket listing. After the writer drains, fence the
term and check the lease on the namespace pin has ended.

### Keep the control loop stopped through both confirmations

Pass `dispatch` after the descriptor to the fixture child. Give it a
private stdin pipe and add these callbacks to `writerSockets.process`.
Use a bounded outer timeout.

- `waitForReady()` consumes the child's `ready` line after revision 5
  negotiation. The node uses the same launch callback as the process
  pool, with the actual pid, generation and inherited socket supplied
  by the fixture. Only after READY does this fixture request service.
- `dispatch()` writes `run` and a newline to the child once the node
  holds the reservation. The node has also started rotating the process
  and rejected a new request. The outstanding hold protects this one.
- `waitForExit()` collects the two `confirmed` lines and waits for actual
  child exit. Check the status and stderr separately. Keep another copy
  of the child descriptor open through replay. That copy must not delay
  processing the exit or let a later writer extend the captured input.

The node blocks the control thread on stdin until child exit. It can
only make progress on the durable log loop and its workers. Compare
the second checksum with the subsequent `confirmed` callback.

For the two-tenant case set `writerSockets.process.twoTenants` to true
and have `dispatch()` write `run-pair` and a newline. Use the same private
working directory for the child and the port. Keep this generation live
through both commits. Skip the rotation and restart callbacks. The red
and blue tenants share an object id and shard number in different
registered namespaces. Red opens first, reports an unset alarm and sends
an actor reset. Leave it attached. Blue must then open, report its own
unset alarm, commit twice and checkpoint on the same connection. Require
the notifications on their original tenant and epochs, a separate term,
OPEN, locator and root cut per namespace, and only one small log, for
blue. Only blue has a registered empty facet. Root admission must leave a
cut at 1 under its database number without dispatching a facet request.
Release red while blue still holds its grant. Replay blue and check the
second checksum and SQL row as above.

To check alarm publication use a dedicated active child and set
`writerSockets.process.alarmCommit` to `alarm` or `alarm-clear`. On dispatch
write `run-alarm` or `run-alarm-clear` followed by a newline. The first
case sets the alarm at 1234 ms in commit 2. The second sets it in commit 1
and clears it in commit 2 before a single delivery. Read the last
`confirmed 2` checksum and the line `before-alarm-report`. Kill and reap
that child before returning from `waitForExit()`. Check both owner records
before drain. Observe the successful hint PUT before the first small-log
PUT. Expect only the setter's hint and a [1,2] log. After replay check
`_cf_METADATA` key 1 for 1234000000 nanoseconds or NULL respectively.

The private child binding rejects revision 4 at HELLO. Revision 5 sends
DELETE_FACET (10) with the exact child name on the attached parent.
BEGIN_CLEAR (11) holds the subtree before SQLite mutates it. Its little-endian
u64 ticket follows the ordinary proposal fields on PROPOSE_CLEAR (12).
CANCEL_CLEAR (13) returns an unused ticket without a reply. After admission
the matching SQLite attempt settles it. The FRAMES reply waits for both
the original commit and all required permanent marks.

Both proposal kinds carry the revision 4 alarm fields. There is a
one-byte presence flag to PROPOSE, then a little-endian u64 Unix time in
milliseconds only for an alarm setter. Zero is a valid time. A post-ACK
live report can be lost and cannot substitute for this commit field.

For the default 68 MiB request limit set `writerSockets.process.splitLogs`
to true and write `run-split` and a newline on dispatch. Use a fresh stack
shared by the port and child without a second tenant, rotation callbacks
or a replacement child. Each of two SQLite transactions adds forty rows
of one MiB of random bytes. Check two confirmations and two single-commit
files. Each fits the limit and their combined size exceeds it. Independent
replay must agree with the child's final checksum. Check SQLite integrity
and require 80 rows, the sum 42 and 83886080 bytes of payload.

For a graceful rotation write `run-close` instead. Add
`waitForCheckpoint()` to collect both confirmations and the subsequent
`checkpointed` line. CONTROL resumes at this point and returns the
request hold. LOG asks the live root to close. The kernel must close
SQLite, send CLOSED and keep running. Only after the node reports
drain does `releaseExit()` write `exit` and a newline to the child.
Here `waitForExit()` only needs to collect the exit status.

For a separate maintenance case set `writerSockets.process.namespaceClose`
to true with the same checkpoint and exit callbacks. This time rotate
only after the checkpoint. Use the WAL open id in the synced receipt
to ask for socket authority. Only the matching generation, object and
open may share the record of park and adoption attempts. Ask to close
the namespace with a relay hold still live. Refuse further dispatches
and socket authority. Even after CLOSED, the namespace must stay busy
until the matching hold returns. A hold for another process cannot
delay maintenance. This checks the node side of the relay contract.
It does not run a WebSocket client.

For the process restart case, use a fresh private working directory
for both children and the fixture. The fixture creates `ox-stack` there
exclusively and removes it at exit. Give the first child `run-shared`
instead of `run`. Set `writerSockets.process.reopen` with a second
process socket and these callbacks. Each generation has one connection
for all its databases.

- Pass the node end as `fd`. After the first child exits,
  `start()` starts the second child with its end and the argument
  `reopen`, returning its pid. Use generation 8 after generation 7.
- `waitForReady()` consumes the second child's `ready` line. After
  registration, `dispatch()` writes `read` and a newline.
- `waitForExit()` checks normal exit and returns the checksum from
  `reopened 2 <checksum>` as a BigInt. Compare it with both the second
  confirmation and the independently replayed image. The kernel also
  checks that the single SQL row has value 42 and a 150000-byte payload.

For the guarded clear case set `reopen.cleared` to true and leave
`reopen.blocked` unset. Dispatch `run-clear` and then `read-clear` to the
respective generations. Commit 1 creates and fills the table. Commit 2
calls `ActorSqlite::deleteAll()` on the same root without descendants.
Require two confirmations, a final one-page WAL marker, a one-page
charge at eviction and one ordinary small log covering [1, 2].
The second child checks for an empty schema and returns the checksum
at 2. Independently check integrity, page count and the empty schema
in the replay from the listed bucket keys.

Hold the first request open across process exit. The next reservation
must wait for that hold, and a wrong tenant cannot retire the owner.
Once the hold returns, the next valid reservation drives the original
owner through upload and drain before replay. Check both published
records and the return of the exact upload allowance.

Before the initial dispatch the fixture seeds stale main, WAL, journal
and shared memory files. Before the second it spoils them again. Run
once without a marker, then again with `reopen.blocked` set to true.
The latter case adds the pending WAL marker that a process leaves when
it ends inside a commit. It must not block the replacement. In both cases
require a fresh replay, no surviving WAL tail or marker, a
separate facet file left intact and a read with no new commit. The node
and term stay live throughout this process restart.

All four runs use the daemon's `openObject` and `reserveObject` calls.
Two concurrent first reservations share a root slot, cut and account.
An alarm waiter for the same activation joins that opening. An alarm
from a different term, data epoch or tenant must return immediately.
Return both holds unsent before changing the code identity. The
subsequent dispatch keeps that identity until it exits. A missing
generation, stale epoch, wrong tenant or different shard must fail.

The graceful case also withdraws a provisional registration at
`serve`, retries the same cut and rejects a conflicting dispatch.
`serve` means the node has selected the image. Observe
`writerSockets.process.attached` for
evidence that the child passed verification and OPEN and the node
wrote the ATTACH reply. The callback runs after the control thread resumes.
The threaded fixture reports the stored alarm even when a new root has
none. Both writes must still reach confirmation. On a graceful close
it also sends a root reset. Check both notifications on the control loop
against the registered tenant, object, shard and epochs.
Neither observation establishes a successful SQL read or client result.

Before draining, read the two owner records, the exposure watermark
and the final synced checkpoint from disk. Try to reserve one byte
more than the remaining node upload allowance, then try the exact
remainder. Only the latter should fit. After draining and checking
the publication receipt, the full allowance should fit again.

Check the private receipts *before* any read-only reopen. Before
publication expect only the physical WAL cursor. After drain the same
cursor must remain and the logical position must identify the exact
published file. The node lists that key and checks its conditional
ranges on the recovery worker, once for the last small log. Compare the
key, validator, size, pages and checksum with a separate replay. A
changed validator or missing or mismatched WAL receipt leaves the old
position alone. The returning node must still select the same endpoint
and verify the reopened prefix.

Replay from the fresh bucket and verify the checksum and SQL as above. This
case covers a new root with no partners or existing siblings. The fixture
supplies the process launch, lease and invocation. The node creates its
own slot. Actual daemon launch and the first routed client result need
separate coverage.

For timing, replace the payload insert with 512 separate
`INSERT INTO proof VALUES(42,NULL)` transactions after the confirmed
CREATE. Wait for each confirmation before issuing the next insert.
Sample `CLOCK_THREAD_CPUTIME_ID` on the log thread after the CREATE ACK
write and after the final ACK write. Divide the difference by 512.
Within that window time PROPOSE and COMMITTED separately from receipt
of the whole body through completion of the reply write, if any.
On the child measure elapsed time around the synchronous PROPOSE and
separately around the subsequent `onCommit()` wait. Verify 512 rows and
their sum after replay. The reciprocal of mean log CPU estimates one
busy loop at that cost. The serial rate also includes the file worker
and cannot establish saturation.

### Return after publishing both commits

Use a new bucket for each case. Run the direct writer above with
`writerSockets.ownerReturn` set to `'reopen'` or `'release'`. The first
owner confirms two real writes, publishes them and closes the port.
Discard its grant, log worker, budget, database slot and namespace dispatch.
Keep the same stack and create a port at epoch 2. The fixture supplies
local registration receipts. The bucket supplies both membership records,
retirement, the original term, OPEN, cuts and log.

Hold settlement after fencing the old term. No hint, upload, release or
new OPEN may pass it. Withhold the old registration receipt and require
refusal even with the live registration. Restore it and verify both cases.

- In `reopen` without a second kernel, read the actual synced endpoint
  after port shutdown. The fixture changes only its boot UUID and recomputes
  the digest. Read it successfully with the old UUID. Require zero calls to
  the kernel reopen hook on this boot and a complete bucket replay. This
  simulates a boot change without rebooting the host.
  Lose the reply to the term 2 create. Retry the same nonce.
  Expect nine data keys with no release. The second locator names epoch 2.
  The new cut starts at 3 and links back to term 1. Verify the new owner
  journal before serving. Read `returned.sqlite` after service and compare
  every byte with `opened.sqlite`. Check integrity and the value and payload
  length again.
- In `release`, install another node's candidate before returning. Expect
  seven data keys, including the original owner's release. Repeat recovery
  without creating a second release. The returning node must leave the
  successor's OPEN, locator and first cut to the successor.

The startup budget is empty in both cases. The retained producer has
nothing to send. The separate handover index still owes proof of the
published database. This exercises the native port and a private slot.
The directory receipts and lease clock are fixture inputs.

### Reopen the kernel at a recorded position

Use the direct kernel sockets on a fresh bucket with
`writerSockets.ownerReturn = 'reopen'`. Also pass `writerSockets.resume`
with a new pair of `admission` and `frames` descriptors for the second writer
and a `cursor` descriptor for the first writer. All five must be distinct.
Keep the two kernel processes in the same private writer directory. Give
the port its own image directory. These descriptors isolate the fixture.
They do not describe the daemon transport.

1. Give the first kernel writer the peer end of `cursor` as the argument
   after `record` or `record-base`. After the two confirmations it sends
   commit 2's physical position to the node. The node rejects a different
   open id, end checksum, database checksum and premature base position.
   It syncs the matching receipt, rejects a duplicate, then acknowledges
   the save. Only then may the shipper mark it recorded. The fixture
   writes a local SQLite row containing 99 without a node grant and exits
   without a checkpoint.
2. Wait for exit before running the second kernel writer with `resume`
   on the new pair. Route the first call under the replacement node epoch.
   Before departure recovery and again without the old registration receipt,
   require refusal with no new term or release. Lose the namespace check
   after the term PUT. Temporarily withdraw the old receipt again. Require
   no OPEN, then restore it and issue two calls together. Both must select
   the original winning term, including its nonce in the actual locator.
   Re-register once more after the write with the same log loop. While a
   writer of the earlier registration is still in use, the new one must
   not be installed and term 3 must not be written. Once they have ended
   it is installed with an owner account rebuilt from the journals. The port has to recover the original bucket endpoint
   through the same-boot receipt and the selected chain. The new control
   socket first carries the node's saved open id, commit, page size, frame
   number, database checksum and 16-byte WAL boundary. The writer
   reopens exclusively, verifies the checksum, samples the prepared WAL
   after truncation and sends the cursor and pinned pages to the port.
   Require the prefix to match `opened.sqlite` byte for byte. The stale
   term, wrong database or storage id, absent cursor, bad header, changed
   salts, changed rolling checksum and wrong frame count must all fail
   before consuming the writer binding.
3. Wait for the port's service signal before reading SQL or submitting the
   next write on open 24. Require 42 before the write. Insert 7 and wait
   for the real admission, settlement and shipper ACK. Compare the delivered
   bytes in `delivered.frames` with the writer's `next.frame`. The prepared
   frame count must go from 41 to 40 and the new write must deliver 41.
4. Require ten data keys including the term 2 cut and the single-commit
   log for 3. Compare `resumed.sum` after independent bucket replay with
   the kernel's final checksum. Open `resumed.sqlite` read-only. Require
   integrity, a 150000-byte payload on the first row and exactly the values
   42 and 7. The local 99 must be absent.

Repeat with a new bucket and `record-base` as the first mode. Ask for a
checkpoint before recording. The WAL must stay intact until the physical
cursor is synced. Between FULL backfill and TRUNCATE the shipper replaces
that cursor with a zero-frame position for the same database, commit and
checksum. This time the extra row is frame 1 of a new WAL. Require 1 → 0
on exclusive reopen and a new frame 1 with a fresh header after service.
A zero-frame binding must carry no header or last-frame bytes. Check the
same ten keys, byte comparisons, checksums and SQL results.

The kernel writer is a new process. Registration receipts, the lease,
socket pairing and the private database slot come from the fixture.
Daemon restart and client routing require separate coverage.

### Return with a retained root record

Use the same two return modes on separate fresh buckets, with
`writerSockets.retainedOwner` set to `true`. After publishing the two
kernel commits, inject an unconfirmed third record on the owner using
the second set of frames, as in the interruption below. Give it alarm
time zero. Check that the new port starts with one charged record.

- After the hint lands, make the current registration unavailable. The
  pending log, release and new OPEN must all remain absent. Restore the
  registration and lose the answer to the log PUT. Keep the record and
  its full charge while the outcome is unknown.
- Retry with the same journal. Verify the chain from the bucket before
  trimming the record and refunding the charge. Require one successful
  create, an exact old-term hint at commit 3 and a log covering only 3.
- Expect eleven data keys on reopen. The cut starts at 4. The repeated
  frames leave the SQLite image, value and payload length unchanged.
  Expect nine data keys on release, with no second OPEN or cut.

### Drain a committed batch without confirming it

Run the writer with `fenced`. Supply
`writerSockets: { admission, frames, fenceBeforeDelivery: true, replayed }`.
Use the same socket setup and close any extra copies of the endpoints.
The node stops confirmation after both WAL settlements and before it
consumes either delivery ticket. The writer must see EOF without an ACK
and report `unconfirmed 2` with writes still pending. The old owner must
keep both commits, upload through 2 during eviction and reject a new
scheduled upload. The callback receives the verified replay checksum.
Check the recovered SQL and the one log covering 1–2 as above.

After verifying both kernel commits, inject a separate interruption in
the reopened owner. Reuse the last batch of frames as a local third
record and destroy the stream immediately after enqueueing its write.
The first slot and a live stream must both reject reconciliation. Use the
original interrupted flush ticket on the second slot. Its inspection
queues behind the cancelled write on the same file worker. Verify the
third record on disk with no local receipt, no new bucket log and exactly
one outstanding charge. A revoked slot must reject a later attempt. This
last record is a fixture injection and has no third kernel transaction.

Stop and destroy the port and its file worker. Verify that the first
node account has gone away. Start a new port on the same stack with the
next local registration and a fresh namespace dispatch. Before any database
open, inspect the recovered inventory and the shared upload budget. There
must be one record above position 2, exactly one full charge for it and
no charge for either published record. The test rebuilds the log thread
within the same process. The fixture supplies the registration.

In ordinary delivery without a partner change, keep an admission ticket
outstanding after both commits have been uploaded. Eviction and a second
open must fail until the original reservation is returned. Retry eviction
and reopen the database. A stale eviction must leave its replacement
writable.

### Change partners after the second commit

For the same isolated writer, set `writerSockets.switchPartners` to
`true`. Keep the writer's two acknowledgements in `single` mode or one
in `batch` mode. The worker leaves the two confirmed commits pending
publication. The first object's cut is already visible after a lost reply.
A second object's cut waits before dispatch across the change.

The case supplies membership records in the disposable bucket and one
connection event for a new partner. Before that event, the reported
shortfall allows confirmation by local flush. The event stops the old
owner synchronously. While the upload is held the membership reader
continues to run. The first upload attempt fails. The next publishes the
old owner's log from the shard's live streams. The retained log worker
has no reference to that stream. Even with an empty upload page, an
outstanding ticket must block dispatch. Return it and retry. A join at
dispatch blocks the stale proposal. The new
proposal loses the term create reply and recovers it after another join.
Hold the node's locator publisher on both the first term and the partner
change. At each hold, read the winning term and verify the absence of its
locator and start. Resume publication and check that only the accepted
nonce has a locator and that both terms have an OPEN start. There must be
no release marker.

Immediately after adoption, bind the new term to the same connections.
Before the next refresh, connection event or bucket read, check that the
new binding reports term 2 with one recorded partner, a default of three
and no local-only confirmation. The owner is still waiting for eligible
partners. The old binding must report nothing.

List the bucket independently. Both cuts must still name term 1. Each
object has one cut, and only the object ending in `f` has a small log.
The first object accepts the listed cut without another PUT. Two callers
share a fresh slot for the second object and send its original name once.
The late old caller must fail without dispatching another create. Reopen
the written object under term 2 and compare its checksum and SQL as above.
The recorded image still ends in term 1. The test does not send writes
to the new partner.

### Lose the next term

Keep `writerSockets.switchPartners` enabled and set
`writerSockets.contest` to `'term'` or `'void'`. Both cases first
complete the term 2 replay above. No writes remain on that shard.
A connection makes a second partner eligible, then drops before
dispatch. Check that the proposal is replaced while confirmations stay
stopped and the shard still holds the term 1 cuts.

* With `'term'`, another claimant wins term 3 immediately before the
  conditional create. Verify its exact bytes and the absence of a start.
* With `'void'`, pause the winner before locator publication. Verify
  that term 3 has no start, create VOID from a separate store adapter,
  then fail the locator attempt. Read back the original term and VOID.

In each case the node must stop using the term 2 holder, discard its
cut choices and drop the tenant pin without declaring the namespace
deleted. Reject another open and another change on that binding. The
independent listing must contain neither a third locator nor a release.
