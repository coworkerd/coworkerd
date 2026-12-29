# Durable Object data in the bucket: the 0.7 format

**Status: 0.7.2 to 0.7.14.** [Bucket format 2](bucket-format.md#11-the-marker-the-cluster-id-features)
covers both desired state and Durable Object data. Start with a fresh bucket
and fresh node directories. These versions refuse format 1. Later changes follow section 9.

It covers the data of Durable Objects (and of everything built on them, D1 included) below `do/<namespace>/`, and the ownership files that data depends on. The desired state (tenants, deployments, code), the bucket's own marker and the feature registry are in [bucket-format.md](bucket-format.md).

## 1. In one page

Ownership is per shard. Each database has its own directory. The format permits
small logs, merged logs, snapshots and cut markers (6.5). Start with the newest
eligible snapshot, if any, then apply the selected logs. Without a snapshot, start
at commit 1. The [six keys from the fill test](#database-keys-for-the-fill-test)
show the layout.

**What live owners publish.** Up to 0.7.2 they uploaded small logs only
([#949](https://github.com/coworkerd/coworkerd/issues/949)). Since 0.7.3 they also merge logs
([#964](https://github.com/coworkerd/coworkerd/pull/964)) and write snapshots
([#965](https://github.com/coworkerd/coworkerd/pull/965)).
See [section 4.2](#42-upload-merge-snapshot) for the policy.

Four things keep the format stable:

- The format says how to read, not when to write. Intervals, thresholds, the number of merge levels and retention are policy; changing them does not touch existing data.
- Files describe themselves. A name says which commits it covers and which term wrote it; the file header carries the format version and checksums. There is no manifest to maintain.
- What is not recognised is left alone. Unknown names are skipped and never deleted; a file of a newer version is an error, not a guess.
- Upgrades have a fixed order (section 9.4).

## 2. Layout

**Facet registry fields**

The registry key identifies the object and the nonzero database number. The key of a deletion
request also identifies its term. Each record is an immutable JSON object with the following required fields.

| Object | Field | JSON type | Meaning |
| --- | --- | --- | --- |
| Entry, deletion request and permanent mark | `format` | unsigned integer | The format number of the checked bucket. |
| Entry | `parent` | unsigned 32-bit integer | The parent database number in this object, smaller than the child's number. Zero names the root. |
| Entry | `name` | string | The exact facet name within that parent. No case folding or normalization. |

The request and the permanent mark each contain only `format`. A request alone cannot free the name.
Section 2.1 governs pending requests. A reader skips permanently marked entries but includes their
numbers when allocating the next database. Recreating a parent gives it a new number, so its previous
children's names cannot select databases under the new parent.

**Object keys**

```bucket-keys
do/<namespace>/shards/<shard>/terms/<term:8>  The owner, partners and confirmation count, created once
do/<namespace>/shards/<shard>/terms/<term:8>.end  How the term ended and who ended it, created once (6.1)
do/<namespace>/shards/<shard>/alarms/<object>/<term>-<commit>-<due>  an alarm hint of the object (section 11)
do/<namespace>/objects/<object>/facets/<db>  One entry per facet with its parent number and name
do/<namespace>/objects/<object>/facets/<db>.delete-<term>  this term's request to delete the facet
do/<namespace>/objects/<object>/facets/<db>.deleted  permanent decision to delete this database number
do/<namespace>/objects/<object>/<db>/snapshot-<end>-<term>.ltx  the whole database up to commit <end>
do/<namespace>/objects/<object>/<db>/log1-<start>-<end>-<term>.ltx  a merged log
do/<namespace>/objects/<object>/<db>/log0-<start>-<end>-<term>.ltx  a small log
do/<namespace>/objects/<object>/<db>/cut-<start>-<term>-<previous term:8>  First commit of this term and previous cut term (zeros if none)
```

- A namespace id is assigned at random, does not change when a class is renamed, and is never used again after the namespace is deleted.
- A facet database's number is assigned by the owner and lies above every number the object's registry ever held, deleted ones included. Its registry entry is created, only if absent, before the owner sends, uploads or confirms the first commit, even on a single node (4.1). The registry entry and a permanent `.deleted` mark stay for the life of the namespace. The deletion request and the mark each carry only the format number in their body.
- A database is one SQLite database. An object has one of its own, number 0, which has no registry entry; an object that uses facets has one more per facet. Every database has its own directory and its own commit numbers. A database number is assigned when the database is created and never reused: a facet deleted and created again under the same name gets a new number.
- Commit numbers start at 1 and grow by 1 per commit, without gaps. Where a name needs the position before a database's first commit, it says commit 0 (section 11).
- Commit numbers and times in milliseconds use 16 lowercase hexadecimal digits. Database numbers and terms use eight. The previous term of a cut is `00000000` when there is none. Within one database, names with the same kind prefix sort by the first position in the name. A listing under that prefix can start at a given position. Across kinds, section 3 determines replay order. The shard number is decimal without padding, as in 0.6.
- An object id is 64 lowercase hexadecimal digits. Its shard is the number its first 16 digits spell, modulo the namespace's number of shards, as in 0.6.
- D1 uses database number 0 of the root object named `database`. To derive
  its object id, decode the namespace id from hexadecimal to 32 bytes. Append
  the ASCII bytes of `name` followed by `database`, without separators or a
  terminator. The object id is the SHA-256 of these 44 bytes, written in
  lowercase hexadecimal. For namespace bytes `00` through `1f` in order, it is
  `6b1d5035c91891582ce47ec249b3401a4cea4af35f2f30d0e499c413691e6fc5`.
- A file holding LTX content ends in `.ltx`. Other content, if it ever comes, gets another ending; a node skips names it does not recognise.
- Compare terms by number. Only numbers from 1 through 4294967295 can identify a term.
- There is no manifest, no directory per node, and no file that holds data of two databases.
- The four kinds share the database directory. A reader recognises only files directly under that directory and skips names in subdirectories.

### Database keys for the fill test

For the six keys at index 7, the fill test derives the namespace and object ids
from the lowercase hexadecimal SHA-256 digests of
`bucket-fill namespace` and `object/7`, respectively. Database 0 has a snapshot
through commit 100, a merged log for 101–164, three small logs for 165–167 and
a cut at 1. The small log prefix is `log0-`.

```text
do/949958e7f6fb0d19c93335377d8a71f474a972b6826623e15d640c6db1437e93/objects/df6b43cdcd91eb12bc84851881ba9b1c9e4f537b75c7fee968e17c75b9796c7b/00000000/snapshot-0000000000000064-00000001.ltx
do/949958e7f6fb0d19c93335377d8a71f474a972b6826623e15d640c6db1437e93/objects/df6b43cdcd91eb12bc84851881ba9b1c9e4f537b75c7fee968e17c75b9796c7b/00000000/log1-0000000000000065-00000000000000a4-00000001.ltx
do/949958e7f6fb0d19c93335377d8a71f474a972b6826623e15d640c6db1437e93/objects/df6b43cdcd91eb12bc84851881ba9b1c9e4f537b75c7fee968e17c75b9796c7b/00000000/log0-00000000000000a5-00000000000000a5-00000001.ltx
do/949958e7f6fb0d19c93335377d8a71f474a972b6826623e15d640c6db1437e93/objects/df6b43cdcd91eb12bc84851881ba9b1c9e4f537b75c7fee968e17c75b9796c7b/00000000/log0-00000000000000a6-00000000000000a6-00000001.ltx
do/949958e7f6fb0d19c93335377d8a71f474a972b6826623e15d640c6db1437e93/objects/df6b43cdcd91eb12bc84851881ba9b1c9e4f537b75c7fee968e17c75b9796c7b/00000000/log0-00000000000000a7-00000000000000a7-00000001.ltx
do/949958e7f6fb0d19c93335377d8a71f474a972b6826623e15d640c6db1437e93/objects/df6b43cdcd91eb12bc84851881ba9b1c9e4f537b75c7fee968e17c75b9796c7b/00000000/cut-0000000000000001-00000001-00000000
```

### 2.1 Deleting a facet

Explicitly deleting a facet deletes that facet and every stored descendant.
Follow parent numbers in the registry, even through a marked entry. Apply
the steps below to each number. A successor may mark the parent first,
but it cannot report success for the deletion until every number in the
subtree has a confirmed `.deleted`. Clearing a database instead keeps
the selected database (section 10).

1. The owner stops admitting work on that number and settles work already admitted. It creates its term's deletion request, confirms its presence, **then** checks that its term is still the shard's latest. Only then, under its lease, may it create `.deleted`. Only a confirmed `.deleted` allows a successful reply, reuse of the name or removal of the directory. A lost reply followed by a failed or empty probe leaves the outcome unknown and the number closed to writes.
2. Before choosing its first cut on a facet, a successor lists that number's deletion
   requests, checks `.deleted` and, if unmarked, reads the directory. A cut of a
   higher term than the request, or a higher-term snapshot that covers that cut,
   excludes the request from the decision to open the facet. Keep even an excluded
   request until the permanent mark for that exact number is confirmed. If any
   request remains unexcluded, the successor completes deletion by step 1 under
   **its own** term instead of opening the facet.
3. Once the owner sends its cut it keeps that choice through retries (6.5). The cut excludes even an older request that arrives after the listing. A request whose writer passed step 1's term check was already visible before a successor took over. That successor therefore sees the request or the permanent mark. Neither eviction nor a change of partners reopens a number with an unresolved deletion.
4. The permanent mark always wins. Cleanup removes everything under that number's database prefix, including the prefix object itself and late arrivals on later passes. No release up to 0.7.14 runs this cleanup ([#1141](https://github.com/coworkerd/coworkerd/issues/1141)). It leaves the registry and permanent mark in place. Using the same parent and name again starts an empty database with a fresh, higher number.
   Only after confirming `.deleted` for that exact number may the current owner
   remove a deletion request. Check the term and lease under section 5 and
   remove only exact names for that number from the current or earlier terms.
   Leave higher terms' requests in place. No cut is needed for this cleanup.
   Later passes catch late requests.

For example, confirm requests for a parent and child, then change owners
before either mark lands. On the first attempt to open the parent, the
successor marks it instead and finishes the child's deletion too.
If the parent is already marked on retry, its registration still leads
to the child. A missing live name alone cannot establish success.

## 3. Reading a database

Reading needs only a listing of the database's directory.

1. **Start.** Of the snapshots that count, take the one with the largest end. At equal ends take the higher term for replay and restore. Choosing it does not change retention or allow deletion of either snapshot (section 5). With no snapshot, start from an empty database.
2. **Continue.** Find a log that covers the next position (its start is not after it and its end is at or after it) and apply it; repeat until none is found. Normally the start equals the next position. A log holds the last version of every page it changed, so applying it from the middle gives the same result.
3. **Several candidates.** Prefer the higher term, then the log that reaches further.
   If term and end tie, choose a log starting at the next position when one
   exists. Otherwise, among the tied logs covering that position, choose
   the one with the latest start. Both choices take precedence over merge
   level. If a small log and a verified merged log have the same term and
   identical start and end, choose the merged log. A checksum failure ends
   the read without falling back to an overlapping log.
4. **The higher term decides.** Two distinct cut markers of one term fail the read, even if excluded below. Consider terms from highest to lowest. Each snapshot that counts draws a line after its end, including a snapshot not chosen for replay. A cut on the chain draws a line at its start. A lower-term file reaching a line or beyond it does not count. This applies to cuts too. A cut starting beyond a higher-term snapshot’s end cannot head the chain or imply a gap. Start with the highest remaining cut, even if the excluded cut did not name it. From that head follow only its named predecessors, stopping at zero, a missing marker or an excluded one (6.5). A cut outside that chain does not count (6.5).
5. **Checks.** Every file is verified on its own first. When a log's start equals the next position, its pre-apply checksum must equal the post-apply checksum of the file before it. In every case, after applying a file the checksum of the whole database must equal that file's post-apply checksum.
6. **A broken chain is an error.** There is a gap if the chain stops before
   a later file that counts. A file created behind a page already read can
   be missing from that listing even though a later file appears in it.
   A reader that finds a gap lists the directory again from the start, and
   it fails only when the fresh listing stops at the same position. A gap
   at another position means the directory moved, and it lists again.
   Two consecutive complete listings must each show a gap after the same
   last commit reached under the cut and snapshot rules. Different later
   files can show that gap. Never combine listings, serve a partial chain
   or treat a gap as an empty database.

   A failed page or a resource limit proves no gap. Opening and cold
   measurement keep their existing deadlines. If a deadline expires
   first, return the usual result for expiry. If the uploader's pass ends
   with a gap at a different position, it starts again on its next run.
   A moving gap does not make the directory invalid.
7. **Unknown names are skipped.**

These seven rules are the whole meaning of the format. Who wrote a file, when, and through how many merges is of no concern to a reader.

The rules are applied to one state of the directory, and a listing in pages is not one moment. An owner's read is settled by its own cut marker (6.5). A reader that holds no term of the database, such as a restore or a tool, reads from a listing only when a second listing, started after the first ended, shows the same names, and lists again otherwise.
Compare the names across the two complete listings. Page boundaries may
differ. Restore also checks validators and modification times (section 4.2).

## 4. Writing

### 4.1 The path of a commit

For choosing partners, the moment of term creation is the first dispatch of the conditional create.
After any queueing, immediately before that dispatch, check the proposal against the last complete
bucket membership read in shard order, including membership epochs and excluding
retired ids. On a partner change also recheck reachability and each return's continuous
interval (6.3). Refuse a mismatch or uncertainty. A later join leaves the winning list and
count intact even if it precedes acceptance. Fill any missing slots under 6.3.
Section 6.2 distinguishes a fresh proposal from a replay after an uncertain dispatch.

For example, a returning partner qualifies before a membership read but loses
its connection during the read. Even if membership is unchanged, the owner
must check again after the read and refuse that proposal before dispatch.
A disconnect after dispatch leaves the winning term's list and count intact.

- A write that will be refused is refused before it commits: over quota, object too large, commit too large. A refused request has certainly not written.
- A commit is first written to a file on the owner. In a term with partners nobody waits until that file is on the disk.
- The owner samples its wall clock once at local settlement or, if the notice
  was lost, when recovery first verifies the commit. The first durable owner
  record fixes the commit's time. If a crash loses the sample before that
  flush, recovery may take a new sample only if it verifies the commit and
  proves that nothing left the owner. Never resample if exposure is possible.
  Write the sample with the record before confirmation or any send to a
  partner or the bucket. Keep the time unchanged on every retry and upload.
  A restarted owner reads it from the surviving record. A successor takes
  it with the record it recovers.

  For example, send a record to a partner, lose the answer and restart the
  owner before confirmation. The partner sees the original time on the
  repeated record and can acknowledge it under section 4.3. Sampling again
  would make an otherwise identical repeat conflict.
- The owner sends it to the shard's partner nodes. The record carries the term, the commit number, the commit's wall-clock time and the database checksum before and after it.
- A partner writes the record to a file and answers. It does not wait for the disk. One thread of each node writes everything back behind the answers, one round after another for as long as there is something. The answer is cumulative: "I hold everything up to this number". When enough partners have answered, the commit is confirmed and the request is answered. A partner has a position for each database in a term: the number up to which it holds the records or was told that they are in the bucket. It takes a record only when it is the next one after that position, or when it lies beyond it and says that everything of the database before it is in the bucket. A database's first record in a term says so, and a later one does when the owner knows every commit before it to be uploaded; the partner then counts everything before such a record as uploaded. A repeat at or below the position never advances it (4.3). Any other record the partner does not keep: it says where it stands, and the owner sends from there, also if the partner once held more. So what a partner has still to upload of a database in a term has no gaps, and what lies before it was in the bucket when it was sent.
- **What a loss of power can take.** A confirmed write is in files on the owner and on the partners that answered, and no process has to stay alive for them. It is lost if the machines that hold it lose their power at nearly the same time, before the disk of one of them has it. That is the last moment of writing: as long as one round of the thread that writes back, which grows with the load of the disk. Each database is written back by itself, so of a request that wrote to an object and its facets a part can remain. It is also lost if the partners that answered lose their power right after their answers and the owner is gone before it has sent the record again or uploaded it. If only some of them lost it, a successor can still find it with another one: once it has enough answers it waits for the rest for up to `confirmTimeoutMs`, 5 seconds by default (6.3). A partner that cannot be reached or takes longer is left out. A machine that comes back ends each stream before the first record that is missing or unusable, and says so when it is asked. A term without partners keeps the only copy: there the owner flushes the record and its directory before it confirms. Records that wait for the disk at the same time, of any databases, share one flush: all their files, then the directory once, then the answers. Nobody waits for others to come. If that flush fails, none of them is confirmed.
- The number of partners follows the size of the cluster: none for 1 node, 1 for 2, 2 for 3, 3 for 4 and more; it can be configured higher. The owner waits for the answers of half the partners, rounded up: 2 of 3, 1 of 1 or 2; without partners the owner waits for its own flush, a contiguous recoverable prefix through that commit and the facet checks below. A later flush that finishes first cannot confirm across a missing predecessor, even on the original write path.
- These figures are defaults. In 0.7.0 the confirmation floor applies only to fresh proposals. The partner count is limited by the eligible set. With P selected partners the default and minimum are both ⌈P/2⌉. An independent override must be between that minimum and the number selected, inclusive. With no partners only zero is valid. If the override falls outside this range, refuse the fresh proposal before stopping confirmations, draining the old term or creating a new one. Never adjust the override silently. If fewer partners remain than the explicit count requires, writes that need a new term wait for repair or reconfiguration. Readers always use the count recorded in the term file, even when it is below that minimum. The term file fixes both the partner list and the count. Changing either requires a new term (6.1).
- If the answer to a term create is lost, read back the exact proposal including its nonce.
  Never recreate a removed term on read-back. Section 6.1 still governs taking authority.
- For a new facet, the owner must verify that the registry binds the database number to the exact parent and name before confirming the first write, even without partners (section 2). Creating a facet therefore waits for the bucket. On reopening a facet, resolve deletion first (2.1). A matching registry entry survives deletion and alone cannot prove the number is live. For a live facet without partners, prior proof of that binding permits local confirmation after flush while a repeat lookup is pending. Sends and uploads still require the registration check.
  Before requesting deletion, close admission on every handle for that number and settle
  admitted work (2.1). An old handle cannot use its binding after deletion, even if the
  shard lease has stayed live.
- The partner bounds retained appends by both bytes and count across all databases and terms.
  The same limits cover partial assemblies and complete records waiting for disk, including
  single-piece records. Reserve before copying. On assembly, release the per-database slot
  and transfer the shared count and byte charges to the pending write without a gap. Charge
  a shared payload once and bound its waiters. Release each charge once when the memory
  is no longer needed. Losing a sink does not release a pending write's charge. At capacity refuse
  new work before retaining it. Ordinary traffic reaches this bound when the disk stalls
  while several databases keep sending commits.
- Commits waiting for confirmation are bounded (bytes, count and time). At the bound, new writes are refused before they commit. Ordinary traffic reaches this bound when partners acknowledge more slowly than commits arrive for that long, or cannot be reached at all.
- Commits that are confirmed but not yet in the bucket are bounded per node as well (bytes). At the bound, new writes are refused before they commit. Ordinary traffic reaches this bound only while the bucket cannot be reached, or takes uploads more slowly than commits arrive, for that long.
- A failed or interrupted flush keeps its byte charge until recovery can account for it. First settle the old writes or ensure they can no longer reach disk. Charge each surviving record once for its actual size until the bucket covers it, the owner durably invalidates an unpublished suffix or permanent deletion ends the obligation as described below. Uncertainty keeps the charge. A late callback cannot release a later reservation.
- Local flushes may run concurrently and reach disk out of order. A suffix can become impossible
  to publish if a required predecessor is proven lost from the recoverable history or a different
  immutable facet binding won the number. Stop the old stream and settle or fence all its writes,
  sends and uploads. Discard the suffix only with proof for every affected commit that it was
  never confirmed, sent to a partner or uploaded. Preserve the valid prefix. Make the discard
  survive restart and exclude those changes from the recovered image before returning each
  charge once. A missing local copy of an uploaded predecessor, a timeout or an uncertain result
  gives no such proof. Never reuse the numbers in that term. The caller still sees a post-commit
  failure (4.3).
  Establish the whole invalid suffix before fixing its boundary. Finding a flushed record
  settles its size but does not establish whether it was exposed. Even for one missing
  commit, releasing its charge does not permit reuse of its number in the same term.
  Reattaching the same record preserves any established proof of non-exposure.
  Before fixing a boundary that keeps local facet writes, verify that the retained prefix
  can be published under the exact binding. An unresolved binding defers that decision.
  If another binding won, check the entire unpublished suffix. If verification after
  invalidation fails, report failure and keep the same operation available for retry
  across restart. Its charges remain until verification succeeds.
  Before sending or uploading a recovered record, verify the prefix through it and,
  for a facet, its live binding. Before handing out its bytes, durably record that
  it may have left the owner. If that update is uncertain, withhold the bytes and
  resolve the update before relying on earlier proof that the record stayed local.
  A permanent deletion mark rules out a live binding for that exact facet number.
  The old owner may still retire a missing, unexposed suffix under these same checks
  with independent proof that the bucket covered the entire preceding prefix.
  Verified publication by a partner settles any remaining charges for that prefix
  once, even if the owner missed the reply and cleanup has removed the files.
  Neither a partner's flush acknowledgement nor deletion proves publication.
  Only the unpublished suffix is invalidated. The facet number stays deleted.
  For a live database, resume writes only in a later open term, at the number immediately after the
  recovered prefix. An owner keeping the shard follows the term change in 6.1, uploading the
  preserved prefix before opening the next term. If another binding won, its number belongs to
  that binding alone. Creating the intended facet requires a fresh database number (section 2).
- Permanent deletion can settle the owner's outstanding charges even when exposure is
  uncertain. Close admission, settle or fence writes, sends and uploads, and wait for
  all users of the record bytes to release them. Verify the permanent mark for that
  exact facet number (2.1) or deletion of its namespace (10), which covers the root
  and all facets. Persist the settlement for this database, term and last position,
  keeping the term closed and preserving evidence of possible exposure. Only then
  release the remaining charges once. On a lost reply keep the stream closed and
  the charges in place until the same decision is verified, including after restart.
  This settles accounts only. It grants no confirmation, upload notice or takeover
  vote and never invalidates an exposed write.
  Independently proven bucket coverage settles its own charges as soon as
  the fence succeeds and the last borrower releases the bytes. Apply later
  coverage as it arrives. Neither waits for the deletion lookup. Keep the stream closed
  and retain every uncovered charge until its own obligation is resolved.
- Uploading is not on this path. Once an upload is in the bucket, the owner tells the partners "uploaded up to here" and they drop that part. An owner that has the store's answer for a file holding a commit, while its epoch has not expired (6.5), counts that commit as confirmed as well. The answer is judged with its own time: the store's `Date` on it goes into the owner's lease clock before the commit is counted, so an answer the store gave after the lease's end, by the store's time, counts nothing, whatever the owner's own clocks say (cluster-state.md, section 3). A file found after a lost answer is judged by the answer that found it (a `HEAD` or a listing), which the store gave after it took the file. It does so only once its own contiguous flush through that commit has landed; a failed flush leaves that commit not confirmed. A file that reaches the bucket after its owner was replaced confirms nothing: the commits a successor's listing reaches when it opens the database are the history it continues, and its cut marker decides about a file that arrives after that (6.5). Before a commit that sets an alarm first reaches the bucket in any file, its hint is in the bucket (section 11). A partner uploading on its own first writes a hint due at once for each object whose own database it uploads commits of. A partner remembers which databases it holds or uploaded commits of in a term until the notice covers them or the next term record exists.
- A partner that does not get this notice for 3 upload intervals (90 seconds) uploads the records it still owes (section 6.3) in small logs that each fit one request, under the name the records' term gives, created only if absent, and "exists already" counts as success. A partner whose disk is full takes no more records and uploads at once. Partners never merge, never write snapshots and never delete from the bucket.
- The logs of a database go up in order, whoever uploads them: a log is created only after the create of the one before it has succeeded, or after the uploader was told that everything before it is in the bucket. So the bucket never holds a commit of a term without the commits before it, and an upload that stopped half-way leaves no gap for a reader to meet (section 3, rule 6).
  A notice that the prefix is in the bucket gives no page size. Whenever
  a partner owes an upload and cannot verify the predecessor's page size
  locally, it reads the bucket under section 6.3. This applies even if the
  owner remains a member. The partner checks the size without waiting
  for the owner to answer when three upload intervals pass without a
  notice, its disk fills, its refusal of appends for the shard and term
  becomes durable (section 6.3) or it starts permanent departure (section 6.4). For
  example, let the partner leave during the first interval with commit 2
  still owed and no verified size at 1. Start recovery while the reply
  to the departure notification is pending, even before the three
  intervals elapse. These extra reads occur only during upload. Append
  admission is unchanged.
- When a request writes several databases of one object (facets), each database is confirmed on its own. If the request fails, some of them may have been written and others not. Data that must succeed or fail together belongs in one transaction of one database.

**Object size before growth.** Count the root and every live facet of this object, including
closed databases. Charge final page count times page size per database, plus outstanding
growth reservations. Resolve the namespace's tenant before admission. The object total is
exact even when the remote part of the tenant quota is an estimate. A shrink changes local size
on commit. For growth on a sibling, count the largest size of each other database
that can still survive takeover, including intermediate prefixes. The shrink frees
space for siblings only when recovery can no longer return the larger size.
A rollback releases its reservation. An exceeded quota alone does not
prevent a write that leaves the size unchanged or reduces it.

If the total is unknown when a request needs room to grow, page through this object's
facet registry. Account for database zero even though it has no registry entry. Resolve
facet deletion first (2.1). For each cold, live database establish the same verified
history and answered cut as for first open (3, 6.5). Take page count and page size
from the verified end of that history. An empty history needs proof, including its cut
at position 1. Stream the histories without starting SQLite or writing a full image to disk
for a cold sibling. A listing alone proves no size. Reuse the settled cut on later open
under continuous ownership. A late file excluded by that cut cannot change the total.

Coordinate this scan with local commits, reservations, new bindings and deletions for that
object. Include local commits still awaiting upload. A scan must still describe the
whole object when installed. Reject stale results even after eviction, deletion or
transfer into a tenant total.
Loading one database cannot certify its siblings or consume another object's charge.
Include a new facet before its first reservation. Drop a facet's charge
only after its permanent mark is confirmed and its writes have settled. A change of owner,
an unresolved cut or incomplete evidence prevents growth on that result. Prepare the total
outside the synchronous commit check. The first growing write can therefore wait for every
database of this object. The check needs no scan of other objects.

### 4.2 Upload, merge, snapshot

**Implementation since 0.7.3.** Owners merge logs ([#964](https://github.com/coworkerd/coworkerd/pull/964))
and publish snapshots ([#965](https://github.com/coworkerd/coworkerd/pull/965)), with the kernel of 0.7.3.
With lowered thresholds [`publication-merges`](../tests/cluster/faults/publication-merges.case.mjs)
checks merges on fresh opens, restart and takeover, and [`publication-snapshots`](../tests/cluster/faults/publication-snapshots.case.mjs)
checks snapshots, restart and takeover, each for a root, a facet and D1.
A snapshot needs the database open in its process. If it is closed, or the pin or its confirmation
times out in a regular pass, the owner defers the snapshot for two intervals and takes a due merge in the same pass.
An idle process closes its database after about ten seconds, before the first regular pass. So about one second
after an open the owner takes one extra step ([#999](https://github.com/coworkerd/coworkerd/pull/999)), with a merge
already due at 16 small logs. It uploads no small log and lists no directory.
[`publication-short-bursts`](../tests/cluster/faults/publication-short-bursts.case.mjs) checks this step.
A scheduled merge takes at most 512 files, 64 MiB of encoded input and 32 MiB of decoded pages. For a database of
4 MiB or more without a snapshot it takes only the small logs after the last merged log.
A pass uploads at most one batch of small logs. A commit that arrives meanwhile does not displace a due merge or
snapshot ([#1015](https://github.com/coworkerd/coworkerd/pull/1015)).
The owner removes covered files as [section 5](#5-deleting) says. 0.7.3 to 0.7.12 keep them.

The following rules describe the default policy.

| Rule | When | What |
| --- | --- | --- |
| Upload | Every 30 seconds | For every database written in that time, the new commits become one small log, or several when they do not fit one request. Databases not written get none |
| Merge | Replay selects at least 64 small logs or at least 32 MiB of small logs | Unless a snapshot is due, the owner builds one merged log from the selected inputs (section 4.4), uploads it and prunes eligible files under sections 5 and 10 |
| Snapshot | Selected logs ending at or before P reach max(database size at P, 4 MiB) in encoded bytes, or include more than 128 small logs for a database of at most 256 MiB at P. While the database has no snapshot, merged logs count toward the 128 as well | The owner checks again at the pinned position, uploads a new snapshot and prunes eligible files under sections 5 and 10 |

- If a snapshot and a merge are both due, take the snapshot first.
  On the early turn after open, snapshot priority applies through 32 MiB
  by bytes and through 256 MiB by count. Otherwise a due merge goes first.
  A failed opening copy gives a due merge priority once on the next open
  on that node. The copy ends when staging finishes or, for a streamed
  snapshot, when publication finishes. Above 256 MiB only the early turn limits
  a merge to the first consecutive run of at least two eligible files of
  at most 4 MiB each.
  If the early turn gets no staging slot or reader, retry about once a second
  until it runs, the regular pass comes or the owner stops.
  Each scheduled merge reads at most 512 inputs. The early turn stops before
  the next input after five seconds of reads and publishes the verified
  prefix if it has at least two inputs. Closing the owner stops the merge
  before the next input and leaves the unfinished merge unpublished.
  Verify it before publication. After publishing it, recompute what is
  due from the remaining replay inputs. Never build a merge for logs
  the snapshot already covers. Keep each input until sections 5 and 10
  permit deletion.
- For the small-log thresholds, count only the logs of that kind
  selected under section 3. The count for a snapshot is the exception
  while a database has no snapshot: it then includes the selected merged
  logs (see "The snapshot rule bounds each owner's upload" below).
  A skipped small log contributes neither a file
  nor bytes, even if it has never been merged. Count each selected file
  once at its full encoded size, even when replay uses only its suffix.
  For example, if replay selects [1,2] and 62 single-commit logs from
  3 through 64, a late [1,1] in the same term leaves the count at 63
  and adds no bytes.
  Even a first upload can arrive late. A partner with a full disk starts
  uploading [1,1]. Other partners confirm commit 2 and the owner uploads
  [1,2] before [1,1] arrives. Replay skips [1,1] just as it would a late
  retry. If it arrives after the opening sweep, a covering merge
  or snapshot can make it eligible for removal when retention permits (sections 5 and 10).
- After a snapshot through 3, small logs [2,4] and [3,4] in the same
  term both cover position 4. Neither starts there. In either listing
  order replay selects [3,4], even if it is larger. Suppose the remaining
  replay inputs are 31 MiB of later small logs, with fewer than 64 small
  logs selected in all. A 512 KiB [3,4] brings the total to 31.5 MiB.
  A 2 MiB [3,4] brings it to 33 MiB. At 33 MiB a 128 MiB database needs
  only a merge. A 16 MiB database meets both thresholds, so the owner
  takes a snapshot first.
- Suppose a small log and a verified merge both cover [1,2] in the same
  term, followed by 63 single-commit small logs. Replay selects the merge
  in either listing order. Count only the 63 selected small logs and
  their encoded bytes. If they total less than 32 MiB, neither threshold
  is met. The tie gives no permission to delete either file (sections 5
  and 10).
- The snapshot threshold measures eligible replay bytes at the pinned position. It places no limit on the number of names or cut and snapshot terms in the directory. Retention and late arrivals can leave many names even with an empty replay tail. Deletion follows sections 5 and 10.
- A sender that still has the encoded small log in the same term may retry its conditional PUT with the same range, name and bytes. Even in one term, the owner may upload 64 and 65 separately while a partner's first PUT of [64,65] is still in flight. That log can arrive after merges [1,64] and [65,128]. Section 10 applies even then. It also applies to a late log from an earlier term if the log survives the cuts and snapshots in section 3.
- Only the owner merges and writes snapshots, and one database does one of the two at a time, so file boundaries normally line up. The reading rules do not depend on that.
- The owner lists the directory for first access after takeover or restart, including the size check in 4.1, and again to load an image if that check left the database closed. After every snapshot it lists the directory to identify covered files, including small logs uploaded by partners. A snapshot from the extra step after an open leaves that listing to a regular pass.
- A snapshot is taken inside one read transaction of the kernel, at the commit number the transaction started at; writes are not paused. Before the upload the snapshot is checked against the log chain: the database checksum it computes must equal the chain's at that position, or it is not uploaded. A merged log is checked the same way (both checksums).
- The snapshot rule bounds each owner's upload. For a snapshot through P,
  count each selected log ending at or before P at its full encoded size.
  A log ending after P contributes nothing at P, even if it starts at or
  before P. It counts from its end position onward while selected, until
  a snapshot covers it. The count rule can publish an image of at most
  256 MiB even when the selected logs are smaller than the database at P.
  It counts the selected small logs and, while the database has no
  snapshot, the selected merged logs as well: 129 merged logs of one
  upload each then make a snapshot due.
  Each owner counts a log toward at most one published snapshot in the
  history it selects for replay.
  If a former owner sent a multipart completion while it held its term,
  its snapshot may arrive under that term after the successor publishes
  at the same end, without counting against the successor. After deferring
  a snapshot, do not prepare it again while nothing has changed.
- For example, 4 MiB of logs through 2 trigger preparation for a 4 MiB
  database. The read transaction pins position 3 at 8 MiB. An 8 MiB log
  [3,4] arrives just before or just after the final check. In either order
  defer the snapshot at 3. At 4, with the database still 8 MiB, the log
  counts in full and the owner writes one snapshot. A selected log ending
  exactly at 3 would already count at 3. Merge thresholds still count
  each selected input at its full size even when replay uses only a suffix.
- Five idle minutes make a merge of the selected small logs due, even of
  one. Idleness merges small logs with each other only. Merged logs are
  merged with each other only when replay selects at least 64 of them
  (16 on the early turn after open) or at least 32 MiB of them. That
  merge starts at the oldest log selected after the snapshot and takes
  the small logs that follow as well. A log of more than 32 MiB, encoded
  or as decoded pages, is never an input of a scheduled merge, and once a
  regular pass has skipped it as its first candidate, it and every log
  before it stop counting toward the merge thresholds until the owner
  opens the database anew. A database of 4 MiB or more that
  has no snapshot does not merge its merged logs with each other. There
  is no guarantee that a cold read will need only one or two files.
  Count the files used for replay under section 3. For example, after a
  snapshot through 10 and a merged log [11,14], one commit and five idle
  minutes turn the small log [15,15] into the merged log [15,15], all in
  the same term. The owner neither reads nor rewrites [11,14].
  Four files remain in the directory. The snapshot and the two merged
  logs suffice for replay in this example. The small log stays until
  sections 5 and 10 permit deletion.
- Merging previously merged logs also produces a `log1-` file. Listings are paged.

**Planning a large directory.** Since 0.7.3 the planner applies a working limit of 262,144 records
separately to compact input, expanded logs plus exclusions, replacement candidates per query
and contributors per result batch. A directory can contain more names. These limits are local
to the reader. The bucket keys and file contents are unchanged.

At 65,536 selected logs plus exclusions the owner pauses periodic small-log uploads and gives
compaction priority. Without compaction this takes about 23 days at one new log every 30 seconds.
A database that closes between uses gets one log for each use and can get there in about 8 days.
Check each part of a split batch and reserve room for the plan that could survive a pending deletion. Closing an owner and uploading waiting commits after a restart use the
larger planning limit. This leaves room to reopen and compact a history from 0.7.0 through
0.7.2 even if partners have added logs beyond the old limit.

The caller owns the listing and any temporary storage. The planner does no I/O. For a large
directory the caller can feed cuts and snapshots first, then logs from the same complete listing.
The limits apply to records held at once. A scan can pass over more snapshots than fit
at once, or choose one covering merge without expanding every log it supersedes.
This also applies to irregular log ranges and snapshots excluded by a later cut.

At the start of each walk the uploader records the position of its
installed plan. A complete, contiguous walk ending below that position
has no gap under section 3, rule 6. The installed plan supplies no listed
file. As a separate safeguard the uploader walks again from the start.
Two walks ending at the same shorter position give a storage error.
This also holds if one walk shows a gap after 3 and the other ends
contiguously at 3 with 5 installed, in either order. Only the uploader's
safeguard applies to that pair. Section 3 still requires two gaps.
If the shorter position changes, defer the pass. A walk that reaches
the installed position permits normal planning. With 5 installed, 3 then
3 fails, 3 then 4 defers and 3 then 5 permits planning. Never roll back
the plan, combine walks or prune from the shorter prefix.

Keep local publications confirmed during the walk. For example, start
with 5 installed, confirm the PUT for 6 while the listing reply is pending,
then receive a contiguous listing through 5. That single walk suffices.
The confirmed PUT gives coverage through 6.

Restore compares names, validators and modification times across two successive complete listings
(section 3). Page boundaries may differ. On agreement it uses the second listing, preserving each
replacement's own page clock (section 10).

For pruning or restore, check a batch of files against all relevant replacements across pages.
Account for every snapshot boundary, even for a one-position query. Stream or revisit
the evidence when it exceeds the working limit. Only small logs use merges as replacements
for deletion.
For restore, also keep merges spanning a queried end as defined in section 10, even for
batches containing only snapshots or merges. Checking one publication cannot replace the scan.
Split large batches and repeat over the same listing. Even one file can span more
replacements than fit in memory. Process its evidence in bounded passes or use the
caller's temporary storage. Preserve all contributing identities for the check in section 5.
If the required plan or proof still cannot be completed within the available resources,
report a resource failure. It never establishes a gap, permits a partial result or
authorizes deletion.

### 4.3 A commit that left the owner is never withdrawn

Within a term, a commit number has one content. Once a commit has left the owner -- sent to a partner or uploaded -- the owner neither withdraws it nor reuses its number. "One content" is logical: the same pages and the same checksums; two files holding it need not be equal byte for byte.

For a commit it still holds, the partner acknowledges a repeat at the same position only if the commit time, page size, final page count, last images of the changed pages and both database checksums agree. It refuses a conflict and keeps the original. For a prefix already in the bucket it can report the durable position without reconstructing discarded records.

When a record travels in pieces, the partner groups them by position and sending attempt. Each attempt uses a fresh `DataLogSink`, even on the same connection. Each retry starts at offset zero, even if the checksums and first piece match. Only consecutive pieces on that sink can complete the record. The owner determines the uploaded prefix (4.1) afresh for each attempt and keeps the indication fixed on all its pieces.

A partner holds at most two unfinished attempts per database across all terms. Ordinary traffic reaches this bound when a large record is sent again after a timeout. Before copying the first piece, the partner reserves one slot and charges the record's full declared length against its shared byte budget for assembly. If either limit would be exceeded, it refuses the new attempt and leaves the others intact.

The owner releases the sink of an attempt it abandons. When the partner sees that release it ends just that attempt. Losing a connection ends all unfinished attempts on that connection.

An attempt also ends on complete assembly, refusal or idle timeout, or when the partner learns that the bucket covers the position or closes admission for the term. The partner returns each slot and byte charge exactly once and discards late pieces. Assembly alone never acknowledges a write (4.1). Losing the sink never cancels a write already handed to disk.

When not enough partners answer, the request fails, the commit stays in the owner's database, the owner keeps resending, and later commits take the following numbers with their answers held back as well. When the partners return, or the owner has changed partners (6.1, 6.3), the confirmations arrive and work goes on. The owner does not roll back and does not rebuild the object.

The reason: a partner cannot tell "the owner is gone" from "I cannot hear the owner", and uploads on its own when the notice stays away. If the owner withdrew and rewrote a commit, the bucket could hold two contents under one term and number, one of them already answered as successful.

For clients there are two kinds of failure, with different errors: refused before the commit (certainly not written), and not confirmed (possibly written; a retry must be idempotent).

### 4.4 Local copies

The live owner has no local cache of encoded small logs. Allow for bucket
reads of the merge inputs even on the node that uploaded them. Each input
must match the chain. A merged log starts one commit past the end of the
preceding file selected for replay, so it can start inside its first input.
Keep the owner and partner journals until their obligations are settled.
Section 7 covers local database files.

## 5. Deleting

The owner of a shard removes the files that others replace. It looks for them in
the listings it makes anyway: after a merge or snapshot it publishes, and
once after it opens a database from the bucket. There is no timer for it, so a
database that nobody uses costs no request. 0.7.3 to 0.7.12 keep every covered
file. The first later owner of such a directory removes them.

Two cases wait for the next merge or snapshot of the database, which five idle
minutes make due (section 4.2). A database that goes on from its local file over a
change of partners is not listed again. A merge that is published while the
database is still opening is not followed by a listing. If the database is closed
before that merge, the files stay until it is used again.

Namespace deletion (section 10) removes a whole directory. Explicit facet
deletion (section 2.1) should, but does not up to 0.7.14: the
facet's files stay until its namespace is deleted
([#1141](https://github.com/coworkerd/coworkerd/issues/1141)).

- **Create only.** Every file is created only if absent, including at completion of an upload in parts (section 8). One name has one logical content (4.3). The owner and a partner can create the same small log. Only the owner creates merged logs, snapshots and cut markers.
- **Replacement first, then confirm, then delete.** One complete listing of the directory proves which files are covered and by which others (for a cut outside the chain, by the node's own cut marker). After that listing the owner confirms that it still holds the shard: by its lease while that holds beyond doubt, else in the bucket (6.1). Then it sends the removals.
  It does not look at the replacements again. Only owners remove files, and a
  replacement goes only when a larger one covers it, so what one listing proves
  stays true. A later owner lists the directory after its own term began, and
  finds the replacements there. A removal that arrives late takes a file which
  that owner does not use.
- **The proof trusts the listing.** What section 3 selects from the bucket is the history of the database. If a file is listed with another size than this owner uploaded or listed before, it reports an error and removes nothing in that pass.
- **What replay selects stays.** Several merged logs can cover a partner's small log together while replay still selects that log, because it reaches further than the first of them. It stays until the next snapshot.
- **Never delete a file of a higher term or a file that is not recognised.**
- **Retention.** Count only replacements that survive section 3. Every position of the file must have an eligible replacement that has reached the retention age (section 10). For a small log, several merged logs or snapshots can cover the range together, without gaps. A cut proved outside the chain needs no retention. A missing predecessor alone does not prove that a lower cut is outside the chain after a late create.

A node sends the removals of all its databases from one queue, eight at a time and
one request each, beside uploads and openings. If the queue is full, the owner lists
that directory again once there is room. A removal that fails is logged and
not repeated: the next listing of the directory finds the file again. The same holds
for the queue of a process that ends.

[`lifetime-node`](../tests/cluster/faults/lifetime.mjs) and its two sisters check on three
nodes that only the last snapshot and at most one cut marker remain of a root, a facet and
a D1 database, and that the data reads back after the owner was stopped.

| File | May be deleted when |
| --- | --- |
| Small log | The union of eligible merged logs and snapshots covers its entire inclusive range |
| Merged log | A snapshot covering it is in the bucket |
| Older snapshot | A snapshot with a strictly greater end is in the bucket |
| Cut marker | A snapshot covering it is in the bucket, or it is outside the chain (section 3, rule 4) |

The directory decides which files may be removed. The shard's latest term decides who may remove them. Only a permanent facet mark (2.1) allows removal of the whole directory.

## 6. Ownership

### 6.1 Terms

A holder answering `finish`, releasing a term or changing partners
first settles admitted work and publishes the records it owes for every live
database. A partner may settle a superseded record locally under
section 6.3 once the next term record exists. For a permanently deleted facet,
verify the permanent mark for that exact number and finish durable
settlement under section 4.1 instead. The deletion check also applies
to a returning sole holder. A pending deletion request or an empty
directory cannot discharge the obligation. A new facet with the same name has a
different number. Settlement alone proves neither publication nor a vote.

After a restart each holder verifies the exact mark and its own durable settlement
through the last admitted position of that database and term. Establish the bound
from the complete admission journal or an independently persisted upper bound
for that exact stream. Settlement through 4 cannot prove that 5 was never
admitted. No extra synchronous write per admission is required.

Journal entries at or below the durable settlement position may be reclaimed.
Before reclaiming any entry above it, persist an independent upper bound
covering that entry. Retain the bound until durable settlement covers it.
Observing the permanent facet mark does not change this order. Keep the
stream closed and preserve evidence of possible exposure. Report missing
or incomplete evidence on recovery. Withhold the answer or release until
the bound is known and settlement covers it.
The usual refusal, term, release and lease checks still apply. Deletion of a
whole namespace follows section 10.

A namespace's registration fixes its shard count (1,024 in 0.7). Each shard has
one chain under `terms/`. Read the keys in name order, through the last page,
skipping unknown names. The chain begins with `00000001`, then
`00000001.end`, `00000002`, `00000002.end` and so on. Each transition
creates just the next key, only if absent. Keep every key for the life of the
namespace. Refuse term 2^32 before dispatch and show the shard as exhausted.

The last recognized key is the tip. A term record there means that term is
current. **Any** object at its end key ends it, regardless of content.
The next term can be created only after the previous term has been handed
over (6.3). Thus every earlier confirmation is already in the bucket or
was lost through a recorded retirement. No database has to be opened to
determine who owns the shard.

Both records are JSON objects. All fields below are required where shown.
Skip additional fields. Reject repeated field names, including ignored ones.
The reader accepts 64 nested levels counting the record itself.

| Record | Fields | Meaning |
| --- | --- | --- |
| Both | `format` | Positive integer matching the marker exactly (bucket-format.md, section 11) |
| Both | `namespaceId`, `shard`, `term` | Namespace id, unsigned 32-bit shard number and positive 32-bit term number matching the key |
| Both | `nodeId`, `nodeEpoch` | Owner on a term, **writer** on an end mark |
| Term | `instance`, `nonce` | Nonempty membership instance without NUL and 16 fresh random bytes as 32 lowercase hexadecimal digits |
| Term | `partners`, `confirmations` | Distinct node ids in shard order excluding the owner, and a count from 1 through the list length (0 for an empty list) |
| End | `kind` | `released`, `continued` or `taken` |

Node ids follow bucket-format.md section 4. Write `nodeEpoch` as a decimal
string from 1 to 9999999999 without leading zeros. Other numbers are
unsigned JSON integer tokens without fractions or exponents. Read the time
of acquisition from the term object's modification time.

#### Ending a term

To write `released` (giving up the shard) or `continued` (keeping it), the
owner first stops confirming for good and meets the publication and settlement
obligations above, with hints before uploads. Its own process with a live lease
in the recorded membership epoch can do this with any partner count. If it
dropped the term, it first closes all writers and handles. At a higher epoch
the same id can do it only without partners, with directory continuity verified
against the newest registration at startup and a local roster or exact state-0
receipt (section 7). Never restore a directory from a copy taken during a run.

A different node may write `taken` when the term has partners and no epoch
of the owner's id has a live heartbeat, or when it has seen the owner's
permanent retirement record, regardless of partner count. The owner itself
at a higher epoch writes `taken` whenever the term has partners. A departing
owner first drains its retained logs even in this case. Partners must still
be asked. For a sole holder without retirement or positive proof on return, leave the bucket unchanged, show the wait and answer 503.

At first dispatch verify the lease, marker, active namespace, absence of
the writer's retirement and the current term at the tip. A different writer
also rechecks the takeover condition against the bucket. Check the namespace
again afterwards. Active means registered without a deletion mark, with a
live reservation and grant for a restore destination. After an uncertain
outcome, read the key and follow the actual winner. While absent, resend
only the original bytes, including the original writer epoch, under a live
present lease. Repeat the checks except the takeover condition. A returning
owner with partners would itself write `taken`.

Validate only a tip end mark against its term. Besides the fields above,
require the following evidence.

| Kind | Valid writer |
| --- | --- |
| `released`, `continued` | Owner id at the recorded epoch, or a higher epoch if there are no partners |
| `taken` with partners | Different id, or the owner id at a higher epoch |
| `taken` without partners | Different id with a verified retirement record for the owner |

An invalid tip end mark or a break in alternation damages the shard. Show
it in node state, refuse service and add no key. Judge again on every complete
listing of an active namespace. Never diagnose damage during namespace
removal. An inconclusive read calls for a retry and proves neither validity
nor damage.

#### Serving a term

Before confirming, answering or writing or deleting for the shard, require
a live lease by the lease clock, an active namespace, a matching marker,
no retirement and no local decision to end the term. For term N list
`terms/` starting after the previous eight-digit number followed by
`.end` (from the beginning for 1). This is the last recognized key before
N. Use the exact key because a store may interpret a trailing slash as a
directory boundary. The first recognized key must be N
with the remembered validator and there must be no other recognized key
through the last page. The end key for N itself fails this check.

An owner that only goes on serving does not repeat these reads at every step.
While its lease holds beyond doubt, nobody else can hold a later term (6.3,
6.5). Every 5 s the node lists the members. The same listing says whether there
are new change notices, which it then reads (bucket-format.md, 7.1). It read the
bucket marker and its own retirement when its registration began: the marker does
not change, and a node can be declared lost only after its lease has run out,
which ends the registration. While the last listing and the notices it told of
are at most 15 s old, the owner goes by what they found and by its own record of
the term. With one of them older or a notice lost, the node lists the members
and reads the notices once more, for all its shards together. No shard reads them
for itself. Whoever asked goes by a renewal that began after its question and read
everything to its end, however long that took: it is as good as a read of its
own. Without the listing the step fails as unavailable.
While a notice is missing or unreadable, the step reads the registration and
the mark of its namespace itself. The list of members is read anew by every step
that chooses partners. In doubt about the lease, the owner reads everything
above again. A cut marker, the name of a new facet, an upload and a
permanent mark of a facet each still follow a read of everything above. One
upload does not: the last one of a database on a node that stops, after the
owner has ended its confirmations (6.4). The removal of covered files needs no
more than an answer does (section 5). The request to delete a facet does not
need one before it: the read stands between the request and the permanent mark (2.1).

Keep open databases without another cut only when the same process held
N continuously in the same unbroken membership epoch and read back its
own bytes both at N's `continued` mark and at N+1. Otherwise close every
writer and handle before acting again, including before ending a term
after re-registration. Open cold and cut on first access (6.5). This also
applies when the epoch changes between the two creates. A process finding
its own current term in its present epoch without holding it may adopt
its exact dispatched, unserved proposal. Otherwise it dropped that term.
Fence the dropped term and settle its writers before scanning the directory
again. Publish any outstanding records and verify the handover. A scan
with no journals or receipt can establish that this same process admitted
nothing. A consumed receipt with missing journals is inconsistent. End
the term with `continued` and start cold.

On an uninterrupted change the routing epoch advances with the term.
The local data epoch used for the home name and SQLite path stays at the
original opening. The kernel compares both `dataEpoch` and `shardEpoch`
when locating that open. Both name the original data epoch in the local
execution descriptor. The node uses the current term for ownership,
peer requests and replication. For a socket open it checks the home
against the held shard, the process generation and the live WAL open,
then checks the same term again before accepting the reply.

When a change of partners or a stop begins, no vote confirms anything more in
the old term. A write that is already inside waits for its answer, and its
request keeps the shard busy meanwhile. So upload the tail of every database of
the shard first. From then on only a record that is in the bucket answers a
write: the shard keeps it whoever opens the next term.

Fence the old ledger and finish publication before
rebinding an idle root on the same process connection. Check the owner,
instance, bucket, database, cut, final position and image checksum again.
Keep the open id, WAL check state, request sequence and code version. Do not
replace a live SQLite file. Pending grants, unconfirmed writes, a code
drain or a socket handoff require ordered retirement. The stream of the old term
hands on what it knows: the final position, the checksum of every page, the
files that it goes by and their endpoints. That is what an opening would read
back, and nobody but this owner has written since. So the bucket is not read.
Files that partners have uploaded meanwhile are found by the next listing, as
within one term. If the store owes an answer to an upload or a deletion or if a
compaction runs, open the database from the bucket like any other.

This holds as well for a database that the same process has closed, if the next
request of the same term could open its file again (Local database cache). The
file stays, and the first request of the new term opens it in that way, with
every page checked. Its facets do the same, each when it is used. What was kept
belongs to this one ownership of the shard. Drop it when the shard is released
or lost, when another process opens the object and when the process ends.

Attached facets of an open root are
verified again after the root, parents first. If one of them cannot
continue, the whole tree retires.

For a fresh proposal the confirmation count can be raised from half of the partners rounded up, up to the whole list. Use the actual length of the list, including retained silent partners even if the configured partner limit fell during a drain. Choose partners starting just after the proposed owner in the shard's fixed order and wrap once. Changing only the confirmation count requires the same drain and new term as changing partners. A reader uses the recorded count and list even if current policy would choose differently.

Within a process, keep one tracker per shard across changes of the local
membership epoch. A new process rebuilds its tracker from the bucket.
Each takeover outcome carries the local membership epoch of the attempt
and its candidate term number. Callers pass every outcome to the same
tracker in arrival order without filtering. The tracker checks the epoch.

In the same decision that expires the local epoch, the tracker fences
all terms opened or awaited under it. None can enable service afterwards.
An outcome from another epoch changes no authority. It cannot enable
service, cancel a current wait, close a term opened under the current
epoch or consume a term number. Whatever the reporting epoch, the tracker
keeps verified facts from the bucket. A term seen created, released or
replaced stays so.

### 6.2 Who takes over

Use the complete membership read in shard order. One read of the bucket can
answer every question that was asked before it began, whatever the shard. No
question takes the answer of a read that was under way already.

A node can receive requests when its current epoch has a live heartbeat, its
state is active, it has an address and durable processes, and it has neither a
drain marker nor a retirement record. With no keys choose the first such node.

For a current term select the recorded owner if able. A present owner at
that epoch unable to serve leaves requests waiting with 503. A higher
epoch of that id handles the return. When the owner is absent, choose
the first able member after it, wrapping once with the owner last.
For a `released` tip use that same walk immediately, even before the drain
is visible. For `continued` or `taken`, prefer the mark's writer if able,
otherwise use the walk. An invalid tip selects nobody.

The selected node acts even without a waiting request, except on a released
shard that nobody uses (section 11). Others forward once. A forwarded request
reaching a node that does not select itself gets `409 DO_SHARD_EPOCH_MISMATCH`. Concurrent handovers can repeat the
partner round. The conditional create decides who wins.

When the same owner fills a slot, skip a member already draining and take the
next eligible one in shard order, limiting the count to the eligible set (4.1).
With one slot and B before C, a drain of B known at dispatch gives the slot to
eligible C. A new owner proposes its first term from all present members (4.1).
Members already draining come last there. While the others alone can give the
confirmations, a draining one still fills a slot that would stay empty: it usually
returns, and the term need not change then. If they cannot, count and choose as if
the draining members had left. So with two nodes the term has no partner, and with
three or four nodes the list is the one that it would be without the drain. Up to
0.7.14 the first term could name a draining member as the only partner. Its
writes then waited for a node that was gone. A drain first seen after dispatch
leaves B on the winning list. Draining preserves existing roles, including
retained partners, recorded votes and handover obligations.

When the same owner only fills vacancies (6.3), keep healthy partners and the silent
partners the owner must retain. Choose additions in the shard order above and record
the whole list in that order. A returning partner needs both a vacancy and the full
stable interval. With owner A, order A B C D E, healthy partners D and E and one vacancy,
the arrival of B and C gives B, D and E. A new owner selects the whole list afresh.

For a fresh proposal after an interrupted drain, use the actual list to compute
the confirmation floor and default (4.1). If five partners are retained, both are three
even when the new target is three partners. If a returning candidate loses its link
while waiting, its interval restarts. Replan before a fresh dispatch and keep the old
term fenced.

Before the first dispatch compare the ids and epochs in order from selection
and partner choice with a fresh complete membership read including the creator
and excluding retired ids (4.1). A changed list requires a fresh decision.
Every dispatch requires a live lease, matching marker, active namespace,
no local retirement and the preceding end mark at the tip (empty chain
for term 1). List the terms right before each dispatch of a term or an end
mark. The marker, the namespace and the own retirement may come from the node's
rounds as for a serving owner (6.1), renewed if they are old. Judge the lease
and the age of the rounds after the listing has answered: its time then counts
a pause of this machine that nothing else has shown yet. After the create read the namespace from the
bucket. Only the `released` mark of an owner's own open term can do without the
listing before and the read after it (6.4).

After refusal or an uncertain outcome read the proposed key. Exact bytes
win. Other bytes lose, so remove any local receipt and start from the new
tip. While absent, replay only those bytes, without another membership
comparison. A change of partners after dispatch calls for a continuation
after winning. A proposal with partners binds the sender for its membership
epoch only. If it lands late, follow the current term as above. A proposal
without partners survives an epoch change (6.4).

### 6.3 After the owner is lost

1. Read the chain and end the current term under 6.1 if necessary.
2. Read and validate the end mark. A `released` or `continued` mark proves
   handover. So does a valid `taken` without partners, through retirement.
   In these cases go straight to step 6. For `taken` with partners, collect
   answers as follows.
3. A partner admits an append only while the term is current and names the
   sender's id, epoch and process instance as owner and this partner in its
   list. Verify the marker, active namespace and neither party retired.
   Seeing the end closes admission even without a request. Accept `finish`
   from any admitted inter-node session after independently checking the
   marker, active namespace, own non-retirement, inclusion as a partner in
   the record and existence of the end key. Inter-node protocol generation 3 names no successor.
   Persist refusal for that shard and term, settle admitted writes and meet
   section 6.1 for everything held, including writes that reached disk
   despite a reported failure. Answer only then. A durable refusal survives
   a lost answer and every restart.
4. For a term with partners, read the partner count P and confirmation count Q
   from that term's file. Let R count those partners whose retirement records
   the successor has seen. Wait for `min(P − Q + 1, P − R)` distinct
   `finish` answers from partners that have not retired. A successor that is
   itself a partner counts itself after meeting step 3. A retirement supplies
   no answer. A timeout cannot establish retirement. If all partners have retired,
   the successor waits for no answers. If a takeover wait was already
   recorded, inspection shows `0/0 awaiting creation` with no missing partners
   until the term opens or the wait is invalidated. Retirement alone
   neither creates a wait nor authorizes service.

   With P − Q + 1 answers, every set of Q confirming partners includes at least
   one that answered. If fewer than P − Q + 1 partners remain, every remaining
   partner must answer. Either way at least one partner that confirmed a commit
   answers, unless all that confirmed it have retired. After a loss of power
   even one that answers may not hold the commit any more (section 4.1). So the successor waits up to `confirmTimeoutMs` for the others
   too, but it does not wait for one that cannot be reached.

   Recount at dispatch, dropping any answer whose partner has since
   been seen retired and increasing R. A local answer requires the same
   bucket observation and work as a remote answer.
5. For every object whose own database appears in the answers, put a hint
   due at once under the next term (section 11). Stream pages without
   opening databases or keeping the list.
6. Fix the proposal bytes, including the nonce, partners and confirmation
   count. Without partners, sync the state-0 receipt as the last local
   step. Create the term under 6.2. Term 1 starts at this step. On refusal
   before first dispatch remove the receipt and sync removal before fixing
   different bytes. After reading its own bytes the winner confirms its
   locator (section 11) before sending any record or confirming any write.
7. Open a database only when a request or an alarm needs it. Verify its history and establish its cut (6.5) before serving. The size check in 4.1 may establish a sibling's cut without opening it for service. Takeover itself scans no object's facets.

**Grants of a partner.** The checks of step 3 against the store need not be
repeated for every append. After one complete verification a partner may admit
the next appends under its proof, a grant. A grant lives in the memory of one
process and ends with the node's registration. It covers one owner with its
epoch and process instance, one shard and one term. It keeps no tenant
loaded. A coverage notice skips the check of the tip, so it neither uses nor
makes one.

An append under a grant does not wait for the store.

- The checks that need no store still pass for each append: the session, both
  registrations, the partner's own lease, its admission, the namespace and the
  object's place in the shard.
- A grant ends when the partner has seen an end mark, a `finish` or a local
  refusal for the term, a later term of the shard or the owner's retirement,
  or when the node has stopped over the bucket's marker. The next append takes the
  complete verification. After a partner has read its own retirement it admits
  no append at all, and it neither sends nor confirms anything for the shards
  it owns.
- A partner refuses the append at once, without a look at the store, as long as
  it has not read its own retirement record under its present registration and
  has not verified the term within 15 seconds on the lease clock. Another partner
  can confirm. It reads that record once for each registration and tries again
  every half second until it has an answer. The answer holds as long as the
  registration: the record may be written only once the leases of the node have
  run out (6.4).
- Anything else that is old or has changed does not hold up the append. One
  complete verification runs beside it. This applies when a listing of the
  members or the change notices it tells of have not been read
  for 15 seconds, when a notice was missing, unreadable or of an unknown kind,
  when a notice named the tenant or it has another revision or computation than
  the one verified, and 45 seconds after a tenant that is not loaded was last
  verified. If the verification is refused or finds another record, the grant
  ends at once. If it gets no answer within a minute of the first append that
  went on this way, the next append waits for it.

When no partner has a grant, for example because all of them have just started,
the write waits until enough of them have verified the term. If the store does
not answer them in time, the request fails as not confirmed (4.3).

The safety of a takeover does not rest on the checks that a grant leaves out.
It rests on the durable refusal of step 3 and the count of step 4. Partners
that neither answered nor are retired number at most Q − 1, too few to
confirm a write. A retired partner has written no refusal for the successor,
so it reads its own record as described above. An
append that reached the partner's journal before the refusal is written
first. It may be confirmed, and it is in the bucket before the partner
answers. A grant is weaker than a complete verification at one point: between
the end mark and the `finish` a partner may admit a late append of the old
term. It is not confirmed wrongly. The partner's answer covers it, or the
owner had stopped confirming and it is settled as a superseded record.

**Superseded records.** Once the next term record exists, a partner
may settle an old record locally if a non-owner read of that database under
section 3 proves that the record can no longer affect replay. The same read
and evidence apply whether the partner stayed online or returned. No
disconnection, restart or recovery of the old stream is required.
Require one of the following proofs for each record.

- A higher-term cut on the selected chain starts at or before the record.
- A verified, eligible higher-term snapshot on the selected chain covers
  the record's position.
- The record lies after the end of a verified higher-term snapshot that
  counts under section 3, rule 4. The snapshot's line excludes the old
  record even if replay starts from another snapshot.
- Verified higher-term logs on the selected chain cover the record's position
  and every position before it back to the prefix that this partner has proven.
  At each of them the higher term wins under section 3, rule 3, so no file of
  the old term is read there. The owner may have merged the old term's files and
  removed them (section 5), so this partner cannot always compare its records
  with the originals.

A later term alone, a cut outside the chain, a matching commit number
or a missing file is insufficient.

Before settling a superseded record, close append admission for its shard
and term as in step 3, even if this partner never received `finish`. The end
mark closes the old term for the whole shard. Settle admitted
writes and flush the refusal to disk before persisting any such settlement
or reclaiming any such record. The durable refusal survives every restart.

For example, term T has three partners and requires two confirmations.
Only partner P holds unpublished commits 2 and 3, without the page size
at 1. The other two partners complete the handover. The successor opens
term U, cuts at 2, writes a different commit 2 and takes a snapshot
through 2. The selected cut excludes both old records. After retention,
the files ending at 1 and the cut are pruned. P returns, verifies U's
snapshot, flushes the refusal for the shard and T, persists settlement
for T's 2, reclaims it and restarts. If the old owner retries T's 2
after a timeout, P refuses the retry. P neither admits it again nor
acknowledges it, so it cannot count as a confirmation.
The snapshot covers position 2 and its line excludes T's 3. After
repeating the read, P can settle 3 without reconstructing 1, publishing
either old record or waiting for U to write again.

If P stays online throughout, it can settle both records on the selected
cut or, after pruning, on the verified snapshot while U stays idle.
Neither settlement can supply an answer needed to open U.

Persist the settlement for that database, term and position locally before
reclaiming the record. This creates no bucket object, proves no publication
of the old record, advances no upload acknowledgement and supplies no
`finish` vote. All other departure duties still apply (section 6.4).

**Outstanding uploads.** For every record a partner still owes, including
under sections 4.1 and 6.4, proof that the same record was published lets
the partner settle it without another PUT. Otherwise, if the record has a
predecessor whose page size the partner cannot verify locally, it reads
that database as a non-owner under section 3. Obtain two successive
complete listings with the same names. Verify the eligible chain through
the exact predecessor, including its checksum, and take the page size from
the verified image ending there. While that evidence is missing or
conflicting, send neither the log PUT nor the first page of the `finish` answer.

For example, the partner first receives commit 2 and restarts with proof
only through commit 1. Suppose four complete listings give sets of names
A, B, A, A, where B differs from A. Only the last two agree in succession.
The partner must still verify the chain through 1. A failed read or a
checksum mismatch blocks both the upload and the first answer page.
If another uploader has already published the same commit 2, proof of
that publication lets the partner settle it without a second PUT.

Neither a matching checksum nor a complete image at 2 proves the page
size at 1. Verify that size before publishing even if commit 2 supplies
every page. If the verified image at 1 has 4 KiB pages and commit 2
changes to a two-page image with 8 KiB pages, reject page 2 alone.
Require both pages and all the usual checks before uploading (section 8).

The successor needs no database beforehand. It fetches no logs from partners and
clears no node directory. If a step stops halfway, the next successor starts at step 1
from the current tip. A partner repeats its answer from its records. A database stays
on that list until the owner's notice covers it or the next term record exists
(4.1). An end mark alone leaves the list intact for another contender. A successor that stops after step 6 leaves its hints for the next owner.

If publication of the same commit is proven while a partner checks its
predecessor, a late read cannot trigger a second upload or shorten the
time the database stays in the answer. If namespace deletion is proven
instead, reclaim the records without a vote under section 10.

Asking one term's partners suffices because section 6.1 carries the publication
obligation for every live database through each handover. For a permanently deleted
facet, the exact mark and durable settlement take the place of publication for that
number alone. The loss exception for retirement is described below.

At capacity a partner may decline a new `finish` request without giving the successor an answer.
It still accepts retries of pending requests. Accepting a request immediately closes append
admission for that shard and term. If persistence fails, keep admission closed and retry pending
refusals in bounded batches even if the successor stops asking. Only a crash before persistence
can erase this decision. Continue those retries during permanent departure, even while
another upload is waiting. Cancelling the call or a retry batch does not cancel the
accepted work.

Once the refusal is durable, the partner immediately starts work on
every upload it still owes for that shard and term. This applies both
when it accepts `finish` and when it closes admission to settle a
superseded record.
It waits for neither the normal upload timer nor another request.

The existing upload limits still apply. Closing a term with records for
many databases can fill every upload slot. The partner queues the closed
term's remaining uploads ahead of uploads due on the timer.
The queue covers only records the partner already holds. The partner
never drops queued uploads or puts them back on the timer. Each free
slot goes to the next eligible upload, even if it is on a later page
of records and an unrelated upload on the current page is still running.

Across independent databases, start eligible uploads in the order the
recovery scan presents them. Any stable scan order works. For example,
if the partner received a record for C before one for B but the scan
lists B first, start B then C. The partner can resume from a stable
cursor after a restart without keeping a separate record of receipt order.

When scans overlap, the first scan to queue each upload for a closed
term fixes its place. Later scans join queued or running work without
moving it, queuing it again or starting it twice. Never wait for a
future scan. For example, a background scan queues C then B while all
slots are busy. A scan for that shard and term then lists B before C.
C keeps its place ahead of B.

Within one database, follow the chain order in section 4.1. As soon as
publication of the preceding file is proven and a slot is available,
start the next upload even if the local trim or its reply is pending.
Serialize local coverage updates so a late reply cannot undo newer
coverage. Persist the extent of the contiguous prefix covered by the
bucket before reclaiming any frames in that prefix. If the partner
restarts before that update is durable, it may revisit the upload.
Proof that the same record is already in the bucket settles it without
another PUT.

Before the first `finish` page the refusal must be durable. For each record
the partner must also prove publication or complete the required settlement.
It need not wait for local trim or its reply. Keep frames until coverage is durable
and revisit them on restart if necessary. Local settlement supplies no vote.
For a deleted namespace apply section 10.

For example, after an owner restart the successor gets enough answers
from T's other partners to open U without P. U's cut supersedes a record
of database A. P also owes a recent upload for database B in the same
shard and term T. With a free slot and B's predecessor already published,
P starts B's upload as soon as it flushes the refusal for T, even in the
first upload interval. If P proves that the bucket already covers B's
record, it settles that record instead. P received no `finish` request,
so it sends no answer. The refusal itself gives no vote or publication
credit.

A shard without enough answers does not write. Its existing data is unaffected.
The node's state shows which shard waits for whom, and requests get an error
of their own. An operator can declare a node lost for good under section 6.4.
This can lose confirmed commits held only on retired nodes, or past the
selected cut on a returning owner. The record is
`cluster/retired-nodes/<node id>` (bucket-format.md, section 12). A retired
node that still runs has lost its lease before that and confirms nothing. When it
registers again it reads its own retirement record, and from then on it takes,
sends and confirms no records for good.

For example, B and C confirm W in a term with partners A, B and C and two
confirmations required. The owner disappears without releasing the term.
A answers with no databases. Whether the successor learns of B's retirement
before or after A answers, it still needs two answers. It waits for C to
publish W and name its database in its answer before opening the new term.
If the operator also declares C lost before it publishes W, A's answer
alone suffices and W can be lost.

| Cluster | Partners / confirmations for a write | One partner lost | Owner lost | Owner and one partner lost together |
| --- | --- | --- | --- | --- |
| 1 node | none / own flush | -- | Stops until it returns | -- |
| 2 nodes | 1 / 1 | Writes wait until the membership drops it and the owner opens a term without partners | The partner takes over and counts itself | Everything stops |
| 3 nodes | 2 / 1 | Goes on | Takeover needs 2 answers: the other partner must be there | Stops until one returns or a person declares |
| 4 and more | 3 / 2 | Goes on | Takeover needs 2 answers: one more of the 3 partners may be lost | Takeover still possible |

The table shows the default numbers of 4.1. In a 2-node cluster that lost the partner, confirmed writes are on one disk until the next upload. If the owner is then lost for good, declaring it lost loses the writes after its last upload. When the partner returns, the owner uploads what it holds and opens a term with the partner; the switch pauses writes briefly.

**A partner drops out of membership.** Exclude it immediately, even if its
connection stays up. While the shard is idle, keep the open term unless
another change requires a new one. If a write is waiting and the remaining
eligible partners cannot confirm it, change partners at once (6.1), without
waiting for the silence interval. This applies whether the write or the
membership change comes first. If bucket coverage settles the last wait
before fencing, skip this drain. Once fenced, the old term stays fenced.
A surviving quorum needs no replacement. A stop notice that breaks quorum
still acts immediately, even when idle (6.4).

**Nodes that cannot reach each other but both reach the bucket.** The membership drops neither. For unannounced silence the owner changes partners only when a write awaits confirmation and too few partners remain to confirm it after excluding those silent for longer than the membership loss interval. An announced stop that breaks quorum triggers the change immediately, even when idle (6.4). The owner follows 6.1 and selects reachable partners in the order of 6.2, possibly none. While confirmations can still be collected, a silent partner stays in the list. Successors keep to the two cases above. A returning partner may fill a vacancy in a new term only after a full interval of stable reachability, measured separately for each returning node (6.2).

If bucket coverage settles the last waiting write before the decision, silence alone does not
start a drain. A partner returning after the owner has fenced the old term cannot reopen it.

For both timers the interval is `1000 × membership.ttlSeconds + membership.livenessGraceMs` milliseconds (cluster-state.md, section 3). Measure continuous silence or reachability on the owner's monotonic clock. A flap restarts the timer. The next membership listing affects when a missing member is discovered and adds no time to either interval. A peer timer alone never authorizes takeover.

**Filling missing partner slots.** Compare the open term's partner count with the default
for the current membership (one per other member, up to three). On taking authority use
the latest complete view even if it changed during creation. Check again on each complete
membership refresh and when partner eligibility changes. Ordinary traffic reaches this condition when
the first node opens databases before the others join.

When short, seek partners even on an idle shard. A node changes a few shards at a time,
those used last first. Until it is a shard's turn its open term goes on. So a term without
partners still confirms on the owner's disk alone for that while, although a partner can
already be added. When it is the shard's turn, hold back new requests, let those in flight
finish and stop confirmations. Then follow section 6.1, uploading the old term and opening
the next without releasing ownership. A reachable newcomer can fill a slot. A returning partner still needs
its full stable interval. When no eligible increase is possible, the shortfall alone does
not block writes. There is no extra timer. Discovery, eligibility and completing
the upload and new term can still take time. A full term does not change merely because
another node joins.

From detection, node state lets an operator identify affected databases by namespace and
shard without opening them. Show the open term, recorded and default counts, whether local
flush alone can confirm, and what blocks the change. Keep this visible through partial
increases and failed drains until the open term meets the default or a complete membership
read lowers the default enough.

### 6.4 Restart and leaving

An ordinary stop drains the node and writes `released` after settlement.
First it uploads what has not been uploaded. If a write still waits for its
answer, the upload can confirm it, and follows the full read of 6.1. For
every other database the owner has ended its confirmations before, so the store's
answer confirms no write, whoever holds the shard by then. While the lease holds
beyond doubt, the node's rounds are fresh or renewed once for all, and the node
has not sent an end for the term, nothing is read before such an upload. If the
node was declared lost and does not know, the file carries the old term. What
lies beyond the next cut does not count, and what lies before it is the same
history (6.5).
One read of the local journals after the last writer serves the whole stop. An
open term with no record left without the store's answer and no deletion of a
facet left to compare needs only its mark, while the lease holds beyond doubt
and by the node's rounds, renewed if they are old (6.1). A leaving node keeps
them going until its shards are handed over. Judge both right before the create, and the lease once
more after its answer. Nobody can have written a later term
without that mark, so nothing is listed first and the conditional create
decides alone. Nothing is read after it: an end mark opens nothing, and a
deleted namespace gets no next term. A pause of this machine that nothing has
shown yet cannot make the mark wrong. This owner stopped confirming before the
journals were read, and all they showed is in the bucket. No such mark depends on
another one, so they can go side by side. Every other term, and every term in
doubt, takes the way through its own proof and the listing.
Terms of an earlier registration that nobody ended stay as they are, and the
stop does not ask about the receipts of terms that have no record left to
upload (section 7). Once this node is gone its successor takes them over as
after a loss, and on its own return the node ends them. A departure for good
uses the same short way, but ends such earlier terms itself.
An unexpected stop leaves the term to the rules in 6.1. On restart or
re-registration rebuild the inventory and verify the directory before
acting. Never serve under a dead epoch.

Resolve each state-0 receipt before any other proposal for that shard.
Read its exact key. Different bytes or any later key void the receipt. A node that
holds the shard under a later term knows that without a read.
So does proven namespace deletion (section 10) or loss of the restore
reservation. Remove a void receipt. If absent, replay only the recorded
bytes after checking the lease, marker, active namespace, own non-retirement
and preceding tip as in 6.2, then read back. An exact match at the tip proves
ownership without prior service. End it under 6.1 and remove the receipt
once a later key has been read. A draining node must resolve these receipts
and release any term it thereby owns before leaving. If its lease expires
it retains unresolved receipts for its return.

A partner about to stop tells the owners it serves. An owner that needs
the partner to confirm changes partners immediately.

Apply each stop notice to its sender. If enough partners remain when it arrives,
a later loss of another connection follows the silence rule in 6.3. For that
decision exclude the stopping partner at once and each silent partner only after
its own interval. A partner the membership has dropped is excluded at once, even
while its connection is still up. A duplicate notice cannot start a change. A fresh notice that
leaves too few reachable partners to confirm triggers the change at once, even when idle.
For silence, sample pending writes and eligibility just before fencing, without
an intervening wait. For a decisive stop keep the decision across a failed
attempt before fencing. Retrying it does not require another notice.

A higher membership epoch of the sender retires its announcement. The
decision to replace partners survives until the change reaches its fence,
the sender is reachable again in its current epoch, or enough other partners
can confirm again. A connection from an older epoch cannot confirm in the
new one. The epoch change preserves uninterrupted silence. A later outage
follows section 6.3 and a stop in the new epoch is a fresh notice. A later
loss cannot revive an ended decision. No return reopens a fenced term.

For example, A needs two confirmations from B, C and D. C leaves membership
with its link still up. B announces a stop in epoch 1. A's release read
fails before fencing and B disconnects. A sees B listed in epoch 2 and
learns that B is unreachable in that epoch, in either order. With only D
available, retry the change immediately, even while idle. If B reconnects
in epoch 2 before the fence, end that decision even if D has since gone
silent. If B had stopped while C and D could still confirm, C's later
departure alone would leave the idle term in place.

When entering temporary maintenance, stop taking ownership immediately.
While partner admission is still open, continue checking appends for the
existing term under the same lease, namespace and registration checks.
A stop notice that leaves too few partners for confirmation blocks new
foreground dispatch on the owner before the asynchronous change starts.
Before replying, the owner gives dispatched requests up to 250 ms to
finish while the partner can still vote. A timeout gives no vote and
cannot lower the recorded confirmation count.

Before giving up shards, stop confirmations and new acquisitions, then settle or
fence outstanding changes of ownership and partners. Include every term that gained
authority before the fence, even if it opened after departure began. Process that
stable set in pages. Check each release against the highest term. If a term changed
or a reply was lost, establish what still needs draining and releasing before proceeding.

Keep the last partnered proposal sent for each shard in the process, including
partner changes. Cancelling a request or replacing a registration cannot
cancel a create already sent to the bucket. At the fence, resolve a proposal
from the current registration by its exact bytes under 6.2 before classifying
the preceding opening. Include a winning term even when it never opened or
wrote a journal. Never resend a partnered proposal from a prior registration.
If its term is still current, the returning node writes `taken` under 6.1
even if it has no local records. This does not waive any upload obligation.

Every permanent departure follows the order below, including after a restart.
Include retained owner logs even when another node now holds the highest
term. An empty ownership page cannot discharge them. Before dispatching
retirement, make the block on local acquisitions and confirmations durable
across restarts. Keep it through any uncertain outcome. An unavailable retirement lookup proves nothing.

The upload and handover duties in sections 4 and 6 apply while the namespace exists.
Once deletion is proven under section 10, settle the records locally even during
recovery. Departure need not wait for removal of the registration.

A node leaving for good first closes admission to partner appends for all shards. Admission stays closed across restarts. It settles every append it already admitted, then meets section 6.1 for every live namespace, including records held for other owners. For a deleted namespace it completes local reclamation instead (section 10). Only after this work and the releases for its live shards does it create the retirement record.
It uses its own node identity to create only `cluster/retired-nodes/<its own id>`
if absent. This requires no permission to overwrite or delete a record or
to retire another id. It keeps admission closed even if the reply is lost.

When a departing partner notifies an owner, a delayed reply must not
hold up recovery of a missing predecessor page size (section 6.3).
The partner can start that read while the reply is pending. Retirement
still waits for settlement.

For an unreachable node the operator first switches its machine off, so that the node cannot run or come back by itself under that id, then waits for all its membership leases to expire (6.5). The exclusion stays in force through any uncertain outcome, until retirement is durable and startup rejects the id. Without that guarantee the successor keeps waiting. The loss of data described in 6.3 remains possible.

No waiting time replaces this exclusion, in any version. A partner no longer verifies each write against the store (6.3). A node that was declared lost before its lease ran out reads its own record only when it registers again, and a paused machine does not notice how long it stood still. Until then it can confirm writes for a former owner that the new owner does not have.

### 6.5 An owner that stalls and wakes

An owner can stall as a whole (a virtual machine its hypervisor paused) and wake without knowing that it was replaced, with uploads, merges or deletions half done. A paused machine's clocks do not count the pause, so its lease clock counts the store's time as well: every answer of the store puts it forward by the time this machine's clocks did not count, before anything acts on the answer, and the first answer after the pause ends the lease (cluster-state.md, section 3). Three rules keep this safe:

- One number has one content (4.3). Accepting `finish` immediately closes
  append admission for that shard and term. A failed flush leaves admission
  closed while the partner retries. A crash before persistence can lose the
  refusal. After persistence it survives even a crash before the first answer
  page. That page waits for both durable refusal and completion of the work
  in section 6.3, step 3.
  For a term with partners, once the successor has the answers required by
  section 6.3, step 4, fewer than Q partners can still confirm for the old
  owner. Both the answering partners and the retired partners are excluded.
  The old owner cannot switch to other partners because
  the term file fixes the list. An owner confirms a write, and a partner
  acknowledges a record, only while its own membership epoch has not expired
  by its lease clock (cluster-state.md, section 3). The owner makes the same
  check before every write to and delete from the bucket, and again when it
  acts on the store's answer to one, with that answer's time in its lease
  clock. Why that is enough: the others drop a node once its heartbeat is the
  TTL plus the grace old by the store's clock. The lease clock lags the store's
  by at most the second a `Date` names, so an answer judged within the lease
  was given within the TTL and that second of the renewing heartbeat by the
  store's clock: before any node could drop the owner, so before any later term
  record and any cut. The successor's history contains the file. The grace is
  the margin for that second, for the second the others' reading of the
  heartbeat's time names, for the expiry check and for differences between the
  store's own clocks: in the worst case 2 s while the lease is held and the
  interval plus 2 s while the heartbeat on the TTL is waited for. The
  node requires a grace greater than the heartbeat interval plus 2,150 ms.
  This covers both whole seconds, the 100 ms expiry check and the 50 ms
  ownership watcher. The defaults leave 5 s. A partner's acknowledgement is judged by the partner's
  lease clock as it stands; a partner that was paused learns of it with its own
  first answer of the store after the pause.
- Replacement first, then confirm the own term, then delete (section 5). What the old owner can still delete is only what the new owner already saw replaced when it took over.
- On reading, the higher term decides (section 3, rule 4). A late file of the old owner or of a partner either has the content of the new owner's history (a harmless duplicate) or reaches beyond the new term's line (does not count). A cut draws a line only if it belongs to the chain selected by rule 4.

The cut marker serves the third rule: it states where a term starts on this database. An owner writes one on first access to a database, including for the size check in 4.1, before it serves it, and it serves only once the create was answered while its epoch had not expired. Until then it writes no file of that term to the database's directory, deletes none from it by the table of section 5, and removes no alarm hint of the object (section 11). A node that returns from a restart writes one, and so does a successor after a release: a file of an earlier owner can arrive late whichever way the term before ended. Only a process that already wrote one for this database and has held the shard without a break since, through changes of partners, writes no second one.

Before sending its first cut or admitting writes on a facet, the successor resolves deletion requests under section 2.1. A permanent mark can still be in flight when the lookup finds none. Only a higher-term cut already in the bucket or a snapshot covering that cut can exclude an older request. If it sees a request with no such evidence, the successor completes deletion under its own term. It cannot create a cut to dismiss that request. Removing a request never grants permission to serve.

An owner keeps to the cut marker name it sent for a database. When the create is not answered, it sends the same create again, however the directory has changed meanwhile, and until it has the answer it sends no other name in that term: the first can still arrive, and then the term would have two lines in the directory, the one its owner serves under and one it does not. What the owner serves is what section 3 reads with that cut marker in the directory. A listing that shows the cut marker is an answer as well. An owner that finds a cut marker of its own term in a listing wrote it earlier in that term and writes none. A process that no longer knows a name it sent has been restarted, and holds new terms (6.4).

A cut marker names its start, its term and its predecessor’s term. The predecessor is the highest-term cut that counts in the owner’s listing and starts before the new cut. Use zeros when there is none. A cut marker that starts at or after the new one's start is not named: the new line excludes everything its line excluded, and so it leaves the chain. Section 3, rule 4 selects the highest cut that survives the higher snapshot boundaries. A snapshot through 2 excludes a lower term's cut at 4. An unrelated cut at 2 can then head the chain. Follow only the selected head's links. A late cut outside that chain draws no line.

A cut on the chain stays until a covering snapshot reaches the retention age. A cut proved outside the chain needs no retention period (section 5). A missing link by itself gives no such proof.

## 7. Local files

**Permanent departure**

The node keeps `node-departure` beside its private `cluster-id`. Membership
and the departure controller share one store for this directory. Only a
missing file on first use means no local decision. A failed read, a bad
digest or an identity mismatch blocks admission. The node holds the directory
lock, syncs each replacement, checks the process fence, renames the file
and syncs the directory before acknowledging the change. The first reader
after a restart syncs the directory again in case the last sync was interrupted.

| Order | Field | Encoding |
| --- | --- | --- |
| 1 | Version | `COWDEP01` and LF |
| 2 | Cluster | 32 lowercase hexadecimal characters and LF, equal to `cluster-id` |
| 3 | Node | Local node id and LF |
| 4 | Closed operations | Sum of 1 for departure intent, 2 for partner admission closed, 4 for owner admission closed and 8 for retirement dispatched |
| 5 | Admitted appends awaiting settlement | Count and identifiers |
| 6 | Live records awaiting upload | Count and identifiers |
| 7 | Deleted databases awaiting local reclamation | Count and identifiers |
| 8 | Shards awaiting release | Count, then the 64 hexadecimal namespace characters and shard number for each entry |
| 9 | Checksum | SHA-256 of all preceding bytes, 64 lowercase hexadecimal characters without LF |

Every number is unsigned decimal followed by LF, with no leading zeros
except for zero itself. Each identifier has a positive byte count followed
by those exact bytes, with no trailing separator. Each set uses strict
ascending byte order. Shards sort by namespace and then numeric shard.
Bits in field 4 never clear. Dispatch requires all three earlier bits and
four empty sets. Persist it before sending the retirement request. A lost
reply cannot authorize a new registration.

**Local owner recovery journal**

The owner keeps this evidence with the durable log, outside the evictable database cache.
One atomic replacement records the following lines in order. Each ends in a newline.
Numbers are unsigned decimal with no leading zeros except for zero itself.

| Line | Field | Meaning |
| --- | --- | --- |
| 1 | Stream | Database prefix with slashes replaced by hyphens, followed by the eight lowercase hexadecimal digits of the term and `.recovery`. Must match the file name. |
| 2 | Registered | One if the owner verified registration of this exact namespace, otherwise zero. |
| 3 | Possible exposure | Highest position that may have been confirmed, sent or uploaded. Zero gives no independent proof of non-exposure. |
| 4 | Published | Last position of the independently verified contiguous bucket prefix, initially zero. A partner upload can advance this value. |
| 5 | Settled | Last position of the permanently closed stream, or zero while unsettled. |
| 6 | Settlement reason | Zero while unsettled, one for the exact facet mark, two for the namespace mark, three for a previously verified registration now absent on an exact read, four for supersession under section 6.3. |

For reason four, the successor has completed the term change and opened the shard
(6.3–6.5). After verifying the database history, credit only the matching
contiguous prefix. Compare eligible originals even beyond a hole. A different
image refuses settlement. A later owner may have removed originals (section 5).
Then apply the same proofs as in 6.3. A selected higher-term cut at or before the
first unresolved position excludes the suffix. A verified higher-term snapshot
covers earlier positions and excludes records after its end. Selected logs of
higher terms settle every position that they cover without a gap from the first
unresolved one. No file of this term counts there (section 3, rule 3). A higher term
exists only after `finish`, so every confirmed record is in its history (6.3), and a
number before the first higher-term cut has only one content (4.3). With a cut at 3, a
higher-term merge through 2 or beyond settles a missing original at 2. It can end
before the cut, with originals behind it: compare these, but give them no credit. A
merge of the same term settles nothing without its originals. 0.7.3 to 0.7.13 refuse the database in that case, on the node
that still has the record, whenever it owns the shard. Reject a line that
contradicts a credited publication. Keep the old stream closed.
Never serve, send, upload or count the excluded records as published.

If an operator declared partners lost (6.4), the successor can open with
fewer answers. The excluded suffix on a returning owner can then contain
commits already confirmed to clients. Reason four removes them because
they conflict with the selected history. The declaration accepts that loss.

Before saving reason four, hard-link each excluded commit under its full
name in `owner-superseded/YYYY-MM-DD/`, using the current UTC day. Sync the
links and their parent directories. Failure leaves the suffix in the live
journal and refuses the open. The `owner-settled` event gives the directory,
shard, term, database prefix, inclusive first and last positions and proof
`line-without-original`. These copies supply no replay, vote or credit. At
startup, and whenever more records are set aside, remove directories older
than seven full days by name. A cleanup error warns once and the node goes on.

Persist the terminal position and reason before removing the excluded suffix
from the live journal and removing the stream's coverage index.
On startup finish any remaining removals through that same position, even
when the last installed record had not yet advanced possible exposure.
Sync the directory after removal. A 0.7.0 reader rejects reason four.

The owner syncs the file and the containing directory before returning charged bytes.
A retry verifies the same stream and boundary. Settlement preserves confirmation history
and possible exposure without advancing publication. These lines are private to the node.

**Local owner coverage index**

An independently verified bucket file can cover a later commit before the
reply for an earlier one arrives. The owner can return those exact charges
without trimming the local suffix. In `owner-records`, replace the stream
journal's `.recovery` suffix with `.ranges` for this index.

| Field in order | Representation |
| --- | --- |
| Stream | The exact index file name, then LF |
| Accepted files | One or more relative data file names from section 2 in strictly increasing byte order, each followed by LF, under this term and ending at or below possible exposure |
| Digest | 64 lowercase hexadecimal digits of SHA-256 over all preceding bytes, without LF |

Sync the replacement, install it atomically and sync the directory before
returning credit. The index uses the planning limit of 262,144 file records
per coverage query. If a missing first reply outlasts that many distinct
later files, a further distinct file stays charged. Keep every existing entry.

Only independent contiguous proof advances Published. Sync that journal
advance first, then drop entries ending at or below Published. Repeat this
cleanup at restart, import the full retained suffix and apply only the
remaining credits. An unreadable index grants no credit and does not block
recovery. Remove the file and sync the directory when no entries remain,
on settlement or when retiring a superseded term. The index grants no
confirmation, upload notice or takeover vote. These lines are private to the node.

**Local sole-holder term receipt**

Before dispatching a create for a term with no partners, the owner syncs a file in
`owner-records`. Its name is the term key with slashes replaced by hyphens,
followed by `.holder`. It has no trailing newline.

| Bytes | Field | Meaning |
| --- | --- | --- |
| 0 | State | ASCII `0` before any database admission. ASCII `1` consumes this proof. |
| 1 to end | Proposal | The exact encoded term record, even if it never lands, including the original owner, instance and nonce. |

After syncing the first database journal and before admitting a write, the
owner atomically replaces state `0` with `1` and syncs the directory. A create
retry cannot reset this state. Recovery scans the journals in either state.
During a live departure, the same process in the same registration first
freezes admission and settles all writers and file jobs. Only then can a
complete scan with neither journals nor a receipt prove that it never
admitted a database for this term. A consumed receipt still requires a journal.
On return in a higher epoch with no journals, only an exact receipt in state `0` can prove
an empty roster. This file is private to the holder.

The node removes a receipt in state `1` once it has one in state `1` of a later
term of the shard: the term it belongs to has ended. A later one in state `0` is
not enough, its proposal can be lost. A receipt in state `0` goes only by the
rules of 6.4. In the same way it removes the `.recovery` file of a database once
a later term of the same database has one, if all records of the earlier term
are in the bucket and none is on the disk any more. A record without its
`.recovery` file would stop the next start. So the node counts the record files
of each stream, and removes the `.recovery` file only after the last one is gone
and a flush has followed. A stream with a settlement keeps its file. The node
reads the names of these files once, when it starts, and keeps them from then
on. So it removes such a file as soon as the later one is there.

**Local owner commit records**

One file in the node's private `owner-records` directory holds one SQLite
commit. Replace the stream name's `.recovery` suffix with
`-<commit>.commit` using the decimal commit number. The stream journal
lives in the same directory. Neither file is a bucket object.

Offsets count bytes from zero. Integers are unsigned little endian unless
specified otherwise. The header occupies 205 bytes.

| Offset | Bytes | Field |
| --- | --- | --- |
| 0 | 8 | ASCII `COWOWN01` |
| 8 | 64 | Namespace id in canonical text |
| 72 | 64 | Object id in canonical text |
| 136 | 4 | Database number |
| 140 | 4 | Registered shard number |
| 144 | 8 | Term number |
| 152 | 8 | Commit number |
| 160 | 8 | Database checksum before the commit, zero before commit 1 |
| 168 | 8 | Database checksum after the commit |
| 176 | 8 | Signed Unix time in milliseconds, two's complement |
| 184 | 4 | SQLite page size |
| 188 | 1 | One for an alarm on database zero, otherwise zero |
| 189 | 8 | Alarm due time in Unix milliseconds, zero if absent or due now |
| 197 | 8 | Byte length N of the WAL frames |
| 205 | N | Original WAL frames including their 24-byte headers, without the WAL file header |
| 205 + N | 32 | Raw SHA-256 digest of the header and frames |

The reservation includes all 237 bytes of framing and digest. For example,
one 4,096-byte page costs 4,357 bytes with its WAL header. The single-log
request bound in section 8 applies separately to the encoded LTX file.

Prepare the journal from the verified bucket position under the answered
cut. A continuous owner can carry the cut into a later term. A remaining
local tail beyond the verified position blocks a fresh start. Recover that
tail first. Create the new file under its own name. In a term without
partners sync it and its directory before returning a receipt. A retry at
the same position must match every byte. Reject a mismatch in the identity,
length or digest. A record in the directory counts as possibly exposed. Its
position is not written for each record. For each accepted publication,
save its contiguous coverage, with a sync in a term without partners.
The newly covered records go only after a round that has written that
position back to the disk. Retrying a partial removal uses the same
previous endpoint and accepted file.

On startup, reconstruct the shared upload account before serving data.
A node that registers a new membership epoch in the same process does the
same before the new epoch is installed. It first ends every owner writer of
the earlier epoch and waits for that writer's queued file and upload work.
It then discards the earlier account and builds a new one from the files,
so no file is charged twice. Read the local owner records on the file worker. Check each outstanding
stream for a contiguous tail after its published position, a consistent
shard and matching adjacent checksums. End the stream before the first
record that is missing or unusable, write the end down and log a warning. Put the
records after it aside for seven days, in `owner-superseded/`. In a term with partners a loss of power can take
the last records, and the partners have them. A term without partners has
flushed them. There such an end means that the disk has lost a file, and the
node cannot tell. A loss of power can also empty the `.recovery` file of a
term with partners. The node then puts the records of that stream aside in the
same way. Files left behind by an interrupted trim incur no second
charge. Restore the durable closure of a deleted stream even if its files
have already been removed.

A surviving file establishes its size. Its presence alone proves neither
confirmation nor non-exposure. If a live process loses a flush reply,
destroy the old stream and queue inspection on the same worker using the
original interrupted flush ticket. A late answer for an earlier ticket
cannot settle a replacement charge. A local miss still requires the
separate suffix proof in section 4.1 before any refund.

**Local partner records**

The node stores its partner journal in the private `partner-records`
directory. A stream name is
`<namespace>-<shard>-<term>-<object>-<database>`.
The namespace and object use their canonical 64-character IDs. The term uses eight lowercase hexadecimal digits. Other numbers
are unsigned decimal without leading zeros. The registered shard count
determines placement. A name alone cannot establish that registration.

| File | Contents |
| --- | --- |
| `<stream>.<commit>.record` | One commit with the same layout and digest as the owner record, with the three changes below |
| `<stream>.head` | The durable and covered positions of this stream |
| `<stream>.<commit>.superseded` | Local settlement of the remaining suffix through this exact commit under section 6.3 |
| `<namespace>-<shard>-<term>.fence` | Permanent refusal of appends for this shard in this term and every earlier one. Only the latest is kept: a term begins after the one before it has ended |
| `closed` | Permanent refusal of all partner appends on the node |

| Record offset | Bytes | Partner field |
| --- | --- | --- |
| 0 | 8 | ASCII `COWPRT01` |
| 188 | 1 | One when this send proves coverage through the preceding commit, otherwise zero |
| 189 | 8 | Zero |

When the node refuses a term of a shard, every earlier term of the shard has
been finished: the refused one could only begin after that. Nobody asks for the
databases of an earlier term again, and the refusal covers its appends. A node
of 0.7.14 or older reads each fence as the refusal of its own term only. It is
safe to go back to one: a partner that starts anew takes the first append of an
owner in a term only after it has read in the bucket that the term is the latest
and has no end mark.

The node then removes the heads of the earlier terms whose records are all in
the bucket by lines 3 and 4, and whose closed facets are settled. An orderly
change of terms asks for no refusal. There the first record of a database in the
later term does the same, after the node has read in the bucket that this term
is the latest: the record of a term is created only when the one before it has
been handed over (6.3). Its owner had all of it in the bucket, or enough of its
partners have answered. So nobody needs the answer of this node for an earlier
term any more. A stream that still owes a record keeps its files until the next
such record or start. For a stream that is gone the node takes neither a record
nor a notice again. At its start the node keeps the heads of the latest term of
each shard, by its fences and its streams, and removes the earlier ones in the
same way. There it also removes the settlements of earlier terms and what a run
that ended in the middle of a write has left (`.kj-tmp.*`, `*.head~`).

Each head, fence, supersession and closure file starts with the ASCII line `COWPAR01`
and a line containing its exact file name. Only a head has the following
six unsigned decimal lines, plus three more for a closed facet.
Every line ends in LF. Append the 32 raw
bytes of SHA-256 over all the preceding bytes, including the last LF.

| Line | Field | Meaning |
| --- | --- | --- |
| 3 | Durable through | Greatest contiguous position when the head was written. The retained commits can go further |
| 4 | Uploaded through | Prefix proved by a send, a verified upload or an owner notice |
| 5 | Notified through | Prefix covered by actual owner notices |
| 6 | Uploaded checksum | Post-checksum at line 4, zero if unknown |
| 7 | Uploaded page size | Size at line 4 from the exact boundary record, zero if unknown |
| 8 | Namespace discarded | One after confirmed namespace deletion, otherwise zero. A discarded stream retains its refusal with lines 3–7 zeroed. |
| 9 | Closure bound | Highest upper bound recorded when the partner closed this facet stream |
| 10 | Settlement recorded | One if settlement has reached disk, otherwise zero |
| 11 | Settlement position | Greatest position settled, zero when line 10 is zero |

For a closed facet, even a zero bound is present. Refuse further appends
and notices. Retain all outstanding frames through closure. Only after
the worker has settled the writes and synced the settlement may it remove
those frames. Line 11 then covers at least line 3. A larger closure bound
blocks finish until line 11 also reaches it. Keep the row in the finish
roster even after removing the frames. Neither decision advances line 4
or 5. A confirmed namespace discard resets the head to lines 3–8.

For a superseded suffix, sync the term fence and any publication progress
before linking each remaining record into
`partner-superseded/<UTC YYYY-MM-DD>/` under its existing name. Only a higher
cut or snapshot calls for these links. An identical published original
needs none. Sync the day, its parent and the stack directory before installing
the settlement file. If linking or syncing fails, leave the live records and
fence in place. A retry accepts an existing name only for the same inode.

The settlement file name binds the stream and last
retained position. Sync the file and directory before removing any remaining
records. Sync their removal before retiring the head. On restart require the
fence and, if the head remains, its exact durable position. Reject records
beyond that position or records without the head. Resume interrupted removals
and keep the settlement and fence. This supplies neither an upload or notice
advance nor a finish vote for the shard term.

The links still occupy physical space. Recovery never reads them as evidence.
At startup, and whenever more records are set aside, remove only day
directories older than seven UTC days. A cleanup failure produces one warning
and the node goes on. The `partner-settled` event names the directory for a cut, a snapshot or a merge.
The node's `partnerSettlements` counts successful ranges by proof and conflicts
separately since process start.

A partner creates each record under its own name and answers without a sync.
The records tell how far a stream goes. When the bucket has more of the
stream, the thread that writes back first brings a new head to the disk under
another name, then gives it its name and brings that to the disk, and only
then removes the covered records. No other thread writes a head. Sync a refusal, a closure,
a settlement and the head they rely on, and the directory, before returning
success.

At restart, check the full identity, length and digest of each retained
commit above line 4 and the checksum links. Require a record's own prefix
proof for a jump. End the stream before the first record that is missing or
unusable and remove the records after it. No record can follow a facet closure.
Finish interrupted removals under the durable head. Process clock readings expire at restart, so outstanding
records are immediately eligible for upload.

Keep a self-uploaded database in the finish roster until an owner notice
covers it. A prefix proof can supply the predecessor checksum without
supplying its page size. The partner still has to verify that size before
publishing under section 6.3.

**Local database cache**

The SQLite file of a database stays on the owner's disk when the kernel closes it after some idle seconds. The next
request opens the same file. The owner knows from its log, in memory, the last commit, the page count, the checksum of
every page and the last frame of the write-ahead file that the kernel shipped. It names this end to the kernel, which cuts
off anything behind it and shows the node every page before the file takes a write. Nothing is read from the bucket or
written to it for this, and no upload has to finish first. When the kernel folds the write-ahead file into the main file,
it asks the node before, and the node takes note.

The owner reads the database from the bucket again when it has no such knowledge or may not trust it: after it has taken the
shard over, after a restart of the node, when the durable process ended, and when a write is unconfirmed. A change of
partners is no such reason (6.1). Nothing on the disk says how far a file goes, and a node never looks there for an answer.

An object closes with its facets. The next request opens the object's own file, and each facet opens its file when it is
used. If one of these databases must be read from the bucket again, the whole object is. The owner reads the names of the
facets from the bucket once in its term and keeps them.

The name of a local database file holds the term in which the shard was taken. After a restart, or when a node registers
again, it takes every shard anew, so it can use none of the files that are there
([#359](https://github.com/coworkerd/coworkerd/issues/359)). It drops them all at that point, and those of a namespace when
the namespace is deleted. It renames the directories at once and removes the files beside its work. The files of a shard
that another node took over meanwhile stay until then. Nodes do not evict files by idle time or size
([#952](https://github.com/coworkerd/coworkerd/issues/952)). Local files are outside the bucket format.

A sole holder may discard a flushed suffix only under the proof and fencing rules
of section 4.1. Neither the image nor the next commit number may bring it back in its old term.
At position zero the recovered checksum is zero. An empty database after a commit
has the LTX checksum for an empty page set (`1 << 63`).

Page count and the database checksum alone do not prove the checksums of the pages. Swapping two page images can preserve
their aggregate checksum. After recovery the owner builds the checksum of every page from the verified pages.

In the owner's local coverage index, a log name from section 2 takes
52 bytes including LF. For 262,144 log entries the names and line endings
take 13,631,488 bytes, excluding the stream line and digest.

## 8. File contents

Each file uses one SQLite page size. If the size changes, the first commit at the new size
must supply every page of the resulting database except the SQLite lock page. Split small logs
at this boundary. Replay and merging discard all pages of the old size. A file that changes
the page size but lacks any required page fails verification, even if the checksums match.
Commit numbering continues and the checksum checks in section 3 still apply.
At a contiguous join, including the first input of a batch, compare the page
size with the verified size at the previous position. Retained chain metadata
suffices after the previous file is pruned. A checksum alone cannot establish
that size. For an overlap (section 3), compare with the image being advanced.
A change requires the complete new page set in either case. Checking one
file alone cannot certify a transition.

This check also applies to a partner uploading a batch after an already
covered prefix. Coverage alone supplies no page size. If the first commit
of the batch has a predecessor, verify the predecessor's page size before
publishing the log. Recover missing local evidence under section 6.3.
Withhold the upload while that evidence is missing or conflicting, even
when the pre-apply checksum matches. A partner can still settle a published
or superseded record under section 6.3 or reclaim it after namespace
deletion under section 10.

For example, after a commit with 4 KiB pages, a commit with two 8 KiB
pages in its final image starts a new small log. It must supply both
pages. Supplying just the second page fails even if the old image had
a first page and the checksums agree. Even if the local owner rejects
page-size changes before upload, readers and uploaders still check the
transition whenever they encounter it.

- Snapshots and logs are LTX files of one pinned version, byte for byte as its specification says. The pin, the specification's text and a set of reference files are in the repository as test cases, and files are read both ways with the reference implementation.
- A file is a header (format version, flags, page size, number of pages, first and last commit number, time, pre-apply checksum), the pages (ascending by page number, one version per page, each compressed on its own), a page index and a trailer (post-apply checksum, file checksum).
- A snapshot is an LTX file that starts at commit 1 and holds every page of the database except SQLite's lock page, which LTX leaves out. A large snapshot or merged log is one object. The owner completes a multipart upload with `If-None-Match: *`. A replay or a competing completion cannot replace an existing object (section 12).
- After an uncertain completion or conflict the owner looks up the exact name. A conflict alone proves nothing. If the object is absent the owner discards the unfinished upload. It starts another only after the store confirms the discard or says it no longer knows the upload, and a fresh lookup still finds no object.
- For each selected log or snapshot require the nonempty validator and
  byte length from the listing that selected it. A missing value is a
  storage error before replay. HEAD must agree with both and cannot fill
  an omission. A different length under one validator is a storage error.
  Pin each range to that validator with `If-Match`. For required reads,
  each file key gets one restart per attempt. On the first validator change,
  discard the file's staged bytes, obtain fresh evidence and read it again
  from byte zero.
  A second change of the same key ends the attempt with empty staging
  and no publication. Never mix versions of a file.

  During takeover, keep the names selected by the two agreeing listings.
  On a validator change, list the exact name again for its length and
  validator. Require HEAD to match both before restarting conditional
  reads at byte zero. If the name is gone, end the attempt. The next
  attempt starts with two new agreeing listings.

  For an optional check of a local receipt, the first validator change
  ends the check as a cache miss. Discard the staged bytes, leave the
  logical receipt unchanged and grant no credit.

  Keep each key's count through replay under the same answered cut, through
  a restore lookup and within a merge pass. A later independent attempt
  starts fresh. Ordinary traffic can reach the limit when cleanup and
  delayed creates replace the same file twice during one attempt.

  For example, let X change between ranges and again during its restarted
  read while Y stays stable. The attempt fails with empty staging. Instead,
  let X, Y and Z each change once during their reads and then stay stable.
  Whether the changes occur in the order X, Y, Z or Z, Y, X, each file
  gets its own restart and replay succeeds.
- Every log carries the database checksums before and after it. They are computed in one place, by the owner, and travel with the records, so a partner packs the same small log without having the database. A database's first file starts at commit 1, and its pre-apply checksum is what the pinned specification prescribes for a file that starts there; this document adds no value of its own, and a reference file holds the case. The header carries the time recorded under section 4.1 for the file's last commit.
- If the lookup after a conflict or a lost completion reply finds the exact file, that lookup establishes
  publication under section 4.1. The owner stops trying to complete its upload and, while its lease permits,
  requests a discard of the parts for that key and upload id alone. Success or `NoSuchUpload` settles only
  that id. Confirmation does not depend on the discard reply. This immediate discard is separate from
  background expiry. Since 0.7.3 the owner runs the expiry scan only with
  `COWORKERD_RECORD_CLEANUP_FOR_TEST=1`. A `publication-would-abort` entry requires at least 24 hours
  by the store clock and either a fenced earlier term or evidence that this uploader
  stopped before completion in the current term. The scan leaves the parts in place.
- A repeat completion cannot change the retention clock of an existing replacement (section 12).
- Between owner and partners, commits stay SQLite frames with the term, the commit number, the commit time and both checksums; they become LTX at upload.
- The term is in the name only; the LTX header is not changed.
- The format puts no bound on the size of a commit. The default limit between owner and partner is 67,104,768 bytes including framing and metadata. Before admitting a commit the owner ensures that it fits by itself in one small log after LTX encoding, including compression expansion, index and trailer. The owner and partners split larger batches only between commits. Raising the record limit requires checking the encoded bound again (section 12).
  Before SQLite commits, check the whole peer record against its limit and independently
  prove a complete single-commit LTX file fits the conditional request limit, even with
  no partners. Use its encoded size or a safe upper bound for every permitted encoder,
  including the header, pages, index and trailer. Both limits admit equality. A missing
  or overflowing bound cannot establish a fit. A peer byte count alone proves no
  encoded bound. Even an empty page set needs the file overhead. If the size is
  missing, derive a safe bound from the proposed write or refuse it before commit.
  Admission, the owner's uploader and the partner's uploader use the same
  effective conditional request limit (9.4, 12). Raising the peer limit alone
  leaves that limit unchanged. For example, if a record now fits the peer
  limit but one permitted encoder would exceed the request limit by one
  byte, refuse the commit. Neither uploader can split a single commit.

### LTX fields

The pin is [superfly/ltx v0.5.2](../node/data/ltx-v0.5.2/README.md). The tagged encoder defines
the layout where the upstream README differs. Fixed-width integers are big-endian. Offsets in
the header are from the beginning of the file. The other rows give fields in order.

| Part | Bytes | Fields |
| --- | --- | --- |
| Header, 0 | 4 + 4 | Magic `LTX1` implies version 3. Flags are zero. Bit 1 would omit database checksums and is refused |
| Header, 8 | 4 + 4 | Page size (a power of two from 512 through 65536), final database size in pages |
| Header, 16 | 8 + 8 | First and last commit, inclusive, starting at 1 |
| Header, 32 | 8 + 8 | Signed Unix milliseconds of the last commit, pre-apply checksum (zero exactly when the first commit is 1) |
| Header, 48 | 8 + 8 + 4 + 4 + 8 + 20 | WAL offset and size, two salts, node ID and reserved bytes. Writers set these to zero |
| Each page | 4 + 2 + 4 + variable | One-based page number, flags equal to 1, compressed length, raw LZ4 block. The old frame encoding is refused |
| End of pages | 6 | Zero page number and flags |
| Index | variable | In page order, unsigned base-128 varints (low group first) for page number, absolute offset of its header and total encoded bytes including header and length |
| End of index | 1 + 8 | Zero varint, then index byte count including that zero and excluding this count |
| Trailer | 8 + 8 | Post-apply database checksum, file checksum |

Set bit 63 on each CRC64-ISO result and on the database XOR. A page CRC covers its four-byte
page number followed by the uncompressed page. The database XOR excludes page
`1 + 0x40000000 / pageSize`. An empty database after a commit has just bit 63 set. The file CRC
covers everything before the file checksum, substituting the uncompressed page for each block
while keeping its encoded length field. A reader can recompute a snapshot's database checksum
from the file alone. Logs need the resulting database as in section 3, rule 5.

## 9. How the format stays stable

Bucket format 2 is the layout that 0.7.2 creates: the marker `cluster/bucket` and every record that carries a
`format` hold 2, the names are those of section 2, of the [bucket layout](bucket-format.md#4-layout) and of the
[cluster state table](cluster-state.md#2-the-layout-and-who-writes-it), and a shard's ownership is the chain of
section 6.1. It replaced format 1 of 0.7.0 and 0.7.1 without a conversion: each refuses the other's bucket, and a node
refuses a data directory of another cluster ([bucket format](bucket-format.md#11-the-marker-the-cluster-id-features),
section 11). An addition is planned as a feature registered under `cluster/features/` beside the marker (9.4),
with readers installed first, rather than as a new format number. Existing files stay as they are.

### 9.1 Fixed in format 2

Changing any of these needs a new format number, so they are fixed in format 2:

- The identities in paths: namespace id, object id, database number (never reused).
- The meaning of commit numbers: per database, from 1, without gaps, never going back.
- How names are written (section 2). Every 0.7 reader that opens a facet must understand the deletion request and permanent mark (2.1). Changes to this protocol follow section 9.4.
- The file contents: the pinned LTX version, holding SQLite pages.
- The reading rules (section 3) and the deleting rules (section 5).
- The content of the term file (owner, partners, confirmation count), the end mark, the registry of an object's databases.

### 9.2 Policy

Upload interval, merge thresholds and levels, the snapshot threshold, retention, the management of local caches, and which bucket holds the small logs. A reader does not care about any of them.

### 9.3 Not format

Local files; the protocol and the tail log between owner and partners, which only need to be compatible across a rolling upgrade.

### 9.4 Versions, features and the order of an upgrade

- Each attempt to send a record in pieces needs a fresh sink. A sender that can reuse one
  for a retry is incompatible. Apply the inter-node generation rule in [cluster state](cluster-state.md),
  section 3, before admitting that combination. Never infer a new attempt from matching bytes
  or an offset. Refuse a second start on a used sink. Once an attempt ends, discard late pieces
  and require a new sink even on the same connection.
- For every commit still owed to the bucket, the owner or partner must be able to encode it
  alone as a small log within one conditional request (sections 8 and 12), including after
  restart. An unchanged peer record limit does not guarantee this. Before changing encoders, peer
  limits or request limits, establish this for all outstanding records and all writes admitted through
  the switch, including flushes still in flight. Otherwise stop admission, settle those writes
  and upload them before switching. If recovery cannot produce a fitting encoding, keep the
  record. For a live database a partner needs proof of publication for every
  record it still owes before answering `finish`. Local settlement of a
  superseded record under section 6.3 supplies no vote. Confirmed namespace
  deletion requires local settlement under section 10 and gives no such proof.
- Every LTX file has a format version and flags in its header. The features a bucket uses are registered beside its marker, one object each (bucket-format.md, section 11).
- A feature is of one of two kinds: a node that does not know it can work as before, or must stop. A node checks at start and does not start on an unknown feature of the second kind. Every member states the features it knows in its membership record; whoever registers a new feature first checks that all members know it; a node that creates a term goes by the registered features it read itself at most 15 s ago, together with the marker.
- Install readers throughout the cluster before registering a feature. The writer follows
  [the first-write rule](bucket-format.md#11-the-marker-the-cluster-id-features). It rechecks the
  marker and registration and waits strictly more than 15 s plus one configured check interval
  on its monotonic clock from completing its own check of the marker and the complete feature
  listing that includes that registration. Waiting for every member to observe it is an additional
  requirement only when the feature specifies it.
  A rollback may change support until the final registration check begins. While the create is
  unresolved keep membership and feature support fixed. Once registered, the feature precludes
  rollback to a version that cannot read it.
- Within format 2, code that reads older files stays. New merges and snapshots have their own names. Existing files stay readable.

### 9.5 What can be added later, and how

| Addition | How | Existing data |
| --- | --- | --- |
| Other intervals and thresholds | Configuration | Untouched |
| More merge levels | Keep every merged log under `log1-`, including a merge of merged logs. Readers use its range and term. Older readers skip unknown prefixes. | Untouched |
| Small logs in another bucket, or an aggregation tier | Only the `log0-` prefix goes elsewhere | Untouched |
| Retention, restore to a point in time | Wait longer before deleting | Untouched |
| Restoring single pages of a large database | The page index is in every file | Untouched |
| Read replicas | Other nodes pull logs in name order | Untouched |
| Another compression | A header flag and a feature of the "must know" kind | Untouched, old files stay readable |
| Another shard count | A feature of the "must know" kind; data paths have no shard in them; alarm hints are rebuilt | Untouched |

## 10. Deleting namespaces, retention, restore to a point in time

- Before `deleteAll()` clears a database, stop running descendants at once
  and prevent any descendant from starting or being created during the
  call. If either step is impossible, refuse the call before clearing.
  Before proposing the clear, the owner confirms the deletion requests
  for every stored descendant at every depth, then completes the deletions
  under section 2.1, children before parents. Ancestors and siblings are
  untouched. An uncertain deletion fails the call before the parent write
  and leaves that number closed. A successor resolves outstanding requests
  under section 2.1 before serving the affected numbers.
  The clear itself is an ordinary write under section 4.2. A definite
  refusal leaves the selected database intact. It cannot undo descendant
  deletions. Success requires both the permanent marks and the confirmed
  parent write. If a locally committed clear returns `NOT_CONFIRMED`
  (section 4.3), the owner keeps the subtree closed while it holds that
  term until its confirmed position reaches that exact commit. This does
  not change the failed reply. A repeated call completes outstanding
  deletions even on an already empty database.
- Deleting a whole namespace (an application, a D1 database, a class): the control plane marks it deleted in the desired state; nodes stop serving it and let go; the control plane deletes `do/<namespace>/` by prefix. Ids are not reused, so a late file is rubbish, never new data. The control plane does not wait for the nodes: a node that finds the mark writes nothing more below the namespace, a term check that does not find the node's own term fails like one that finds a newer term, and what still arrives late is removed again before the registration goes (bucket-format.md, section 9).
- A partner stops accepting and acknowledging appends for a deleted namespace. Deletion is proven by
  the namespace mark or, for an id known to have been registered, a fresh read of the
  exact registration that confirms absence (bucket-format.md, sections 8 and 9).
  A cache miss, an incomplete listing or a failed read cannot justify reclamation.
  On uncertainty withhold writes, retain the records and retry the check before retiring.
- Before each hint or log write, including after a wait, check for observed deletion again.
  Once deletion is proven, ignore stale replies and settle or fence admitted work. Durably
  discard the partner records and database lists for that namespace and reclaim their space once.
  Resume unfinished cleanup after restart even if the registration and mark are both gone.
  Reclamation for a deleted namespace grants no upload acknowledgement or takeover vote.
  The control plane sweeps writes already in flight (bucket-format.md, sections 5 and 9).
- Retention is per namespace, by default none for ordinary objects and seven days for D1. Pruning and restore use the same evidence, including files outside the replay plan. For each position the period starts at the earliest `LastModified` among present replacements allowed by section 5 for that position. A multipart timestamp can be the start of the upload.
- A replacement proves expiry over its range when the store's `Date` on the page listing it is at least the retention period after its own `LastModified`. Test each replacement separately. Never combine timestamps from different pages. When several replacements prove the same expiry at a position, use the one with the earliest `LastModified` among them. An earlier timestamp without sufficient age on its own page cannot displace that proof. A small log expires as a file only when these ranges together cover it in full.
- For a fixed history and period, removing a replacement cannot restart the clock. A merge or snapshot may itself go only once an eligible snapshot covering it has aged through the period. That snapshot preserves the proof for each position covered by the removed file.
- A late multipart completion cannot reset an existing file's coverage time.
  Completion is conditional (sections 8 and 12). The original timestamp cannot
  be reconstructed from a replacement timestamp. A store that changes it on
  collision fails acceptance. A reader cannot use that change to revive a point.
- Missing or inconsistent clock evidence cannot authorize removal. All evidence comes from one listing. Restore cannot offer a point whose retention it cannot establish.
- For timestamp and bookmark requests, check the whole directory before restricting it to
  the target. A restore point `p` expires when a merged log or snapshot that counts under
  section 3 reaches the retention age and spans `p` with `start ≤ p < end`. No file arriving
  later can offer that point again. A range starting after `p` cannot expire it. A retained
  merge or snapshot can offer its own end unless that point has expired.
- A small log also loses its end as a restore point when an aged replacement covers that
  position and ends there. The replacement can still offer that same end. For example, if
  only the merge [65,128] has aged, [64,65] may still be needed for 64. Neither that small
  log nor a late snapshot or merge through 65 can offer 65. The merge still offers 128.
- Loss of a restore point alone leaves the file eligible for replay. Deletion still follows
  section 5. Retiring a merge requires a covering snapshot, and retiring a snapshot requires
  a snapshot with a strictly greater end.
- A file can supply its end only if both the file and the point remain eligible. An eligible aged
  snapshot through 65 retires a merge ending at 65. The snapshot can itself supply 65
  unless another eligible aged range spans 65 and extends beyond it. A later snapshot
  ending at 65 cannot revive an expired point. An eligible snapshot alone supplies its
  own end. At equal ends apply the snapshot tie in section 3 before testing the
  requested time or bookmark. Never fall back to a lower term at the same end.
  Evidence for an expired end must identify a file that actually proves expiry,
  even if a younger replacement reaches further.
- For a D1 restore, check the source address before timestamp selection or
  bookmark lookup. Require the root derived from the source namespace and
  database 0 (section 2). Copy to database 0 of the root derived separately
  from the new destination namespace. These address checks apply only to D1.
- A bookmark binds the source namespace, object, database number, commit, database
  checksum and ordered image digest. Require an eligible end with all these values.
  A timestamp lookup also resolves to a position in the source namespace.
  Record that source position in the reservation and preserve it in the
  activation receipt (bucket-format.md, sections 4.1 and 9). The new namespace
  identifies the destination. It never replaces the source in the bookmark.
  Stream the verified source image once when selecting the point. Hash the page size
  in bytes and final page count, then each page number followed by its full page
  bytes in increasing page order from 1, skipping the SQLite lock page. Each integer
  occupies four unsigned bytes, most significant byte first. The digest is SHA-256,
  independent of file boundaries and compression.
- Copy the digest into the reservation. On resume verify the recorded digest against
  the image used to resume. Verify the complete target image again before activation
  (bucket-format.md, section 9). An equal aggregate checksum can conceal exchanged
  page images. A mismatch or missing proof leaves the reserved target unserved.
- Timestamp selection is inclusive. Use the owner's sample from section 4.1.
  For example, SQLite publishes a single commit at 10. The owner settles it
  at 30, or the notice is lost and recovery first verifies it at 30. In
  either order a restore at 20 excludes the commit and one at 30 includes
  it, given a retained one-commit log. The same holds if a sample at 10
  was lost before flush and recovery first records 30 after proving the
  commit stayed local. Recovery may instead discard that unconfirmed tail.
  After checking the complete history, admit snapshots
  and logs whose last commit time is at or before the requested time. Select the
  highest eligible end by commit number and require an unbroken replay to it under
  section 3. If filtering leaves a gap on that path, fail the lookup. For three
  successive one-commit logs timed 10, 30 and 20, a request for 20 cannot skip the
  second log or silently select the first. An eligible snapshot through the third
  commit bridges the gap. Otherwise clock differences between owners can leave
  times that fail this check. Choose another time or use a bookmark for an exact end.
- Restore points are about 30 seconds apart while small logs are kept. Never interpolate within a file. Treat a fully expired file as deleted even if still listed. Files may be removed in any order once eligible.
- A restore uses one state of the directory (section 3). A replaced owner's file
  can arrive after the successor's listing and before its cut. The copy can then
  include an unconfirmed commit that the cut later excludes from the source.
  Its request never received an answer. The copy leaves the source unchanged and
  writes to a new namespace (bucket-format.md, section 9).
- The destination's first file carries the time at which the restore writes it, not the source commit's time. Activation records that time in the database entry (bucket-format.md, section 4.1). Timestamp selection on the destination finds no point before the restore: a time request below the recorded time is refused, even when a later owner's file carries an earlier time or the first file is pruned.

## 11. Alarms

The alarm's time is in the object's own database (number 0; a facet database holds no alarm). Hints under the shard, `alarms/<object>/<term>-<commit>-<due>`, tell an owner which cold databases to wake. The name is the whole hint. It gives the position its writer speaks for (the term the hint was written under and a commit of the object's own database, where commit 0 is the position before the first commit) and the time the alarm is due, in milliseconds, where 0 means at once. The body carries the format number and nothing a reader depends on. Positions compare like those of section 3, the higher term first and then the commit, and an object's hints sort by name in that order. An object can have several hints. The owner opens the database when the earliest of them is due, and the database decides: it fires the alarm or not. Other names below `alarms/` are skipped.

A confirmed setter can still be waiting for upload. Until its hint is durable, the
term's locator leads to the shard and the holders of the outstanding records.
Four rules preserve the evidence needed to wake the object:

- **Before the upload.** Before publishing a small log, merged log or snapshot, the uploader ensures a hint is in the bucket for the last alarm-setting commit that the file newly covers. The file arrives as a whole, so an earlier one no longer names the time by then. Earlier versions wrote one for each. A snapshot covers commits through the starting position of its read transaction, even those still awaiting their first log. Replacing files for already published history preserves the hint required by the removal rule below. It does not recreate hints that rule has retired. The owner writes it under its term and that commit, with the alarm's time; a partner that uploads on its own first writes one with time 0, under the records' term and the last commit it uploads (4.1). So an object whose alarm was set is either still named in a partner's answer or has a hint in the bucket, also when the commit was confirmed by the bucket alone.
- **At takeover.** Before it creates its term, a successor writes a hint with time 0, under its own term and commit 0, for every object whose own database its partners' answers name (6.3, step 5). The work is not lost with a successor that stops right after opening.
- **A name is one hint.** A hint is never changed, and whoever writes under a name writes the same hint: a create that finds the name taken has succeeded. Another time, another commit or another term is another name, so the owner's hint and a partner's hint for the same commit stand side by side, and a write or a delete that arrives late touches only the one hint it names.
- **Removal.** An owner removes hints of an object only after its cut marker of the object's database was answered (6.5), and only at or below its own position: its term, and the last commit of the object's database that is in the bucket and that it has read. First, if an alarm is set at that position, the hint with exactly that position and that time is in the bucket; the owner writes it when it is not there. No other hint will do, not even one that carries the same time: a delete sent by an earlier owner, or by this owner at an earlier position, can still be on its way to it, and none was ever sent for the hint at the owner's present position. Then the owner confirms that its term is still the shard's latest, in the bucket or by a lease that holds beyond doubt (6.3). Then it deletes the object's other hints at or below its position, and leaves those above it alone. A name that is deleted is never written again, so the delete may arrive at any time. If the alarm's only hint is one of an earlier position that carries its time, nothing has to be removed, and it stays. A hint that arrives late costs one needless opening and is removed the same way.

**Finding the shard.** After reading back the winning bytes and before the first
confirmation or send to a partner, confirm a locator for this owner, membership epoch, namespace, shard and term
under `alarm-wake/<node id>/<node epoch>/<namespace>/<shard>/<term>-<nonce>`.
The node epoch uses ten decimal digits. The term uses eight lowercase hexadecimal digits.
The nonce is the term record’s 32-digit lowercase hexadecimal nonce. Retries name the same locator. The candidate checks its lease, the winning
term and the live namespace. It may publish this clue before it may serve. Resolve a
lost reply by confirming the exact name. Keep the locator even with no hints. The
locator therefore exists before partners can confirm the first alarm in the
term. The alarm can be confirmed on disk before its own hint reaches the bucket.
This costs a locator for every opened term, even on idle shards.

On loss or release, the eligible successor (6.2–6.4) follows the locator without waiting
for a request. Revisit lost and released owners in pages, including after restart. Process
each page without waiting for later pages. Check the namespace and latest term even if
the locator names an earlier one. Locators are the only way there: no owner serves
before its locator is confirmed, so a shard that needs an owner has one.

**A shard that nobody uses.** If the latest term ends in `released` and a listing made
after that mark was read shows no hint under the shard, no node takes it. All of the
term's files and hints were in the bucket before the mark, so nothing waits for an owner.
The next request selects one (6.2) and finds the shard by its key. Whoever looked removes
the shard's locators up to that term, each by its exact name. A later term has its own.
Every other end mark, a missing one and any hint call for an owner as above.

A locator grants no authority. Its spelling stays outside the fixed format.

For a live namespace retire an old locator only after confirming a later term record and
the locator for that term, or for a shard that nobody uses. Delete only the old name. A
larger term number, an empty hint listing alone or a pending replacement is insufficient.
An owner has both proofs when its new term begins to serve, and removes the locator of the
term before, beside the work and without another read. Whoever follows the locators of lost
and released owners removes the older ones of a shard as soon as the latest term has its
own. A removal that fails is not repeated before the next such pass.
A locator stays readable for as long as it can be the last clue, even across upgrades
and long idle periods.
After verifying namespace deletion under section 10, a scanner can remove even
the last locator for that namespace. Recheck its exact namespace before removal.
Repeat the scan under `alarm-wake/` to catch late creates outside `do/`.
An inconclusive lookup leaves the locator in place.

## 12. What the store must do

The four properties of [cluster state](cluster-state.md), section 1, and for this format:

- Through the configured HTTP endpoint, including any intermediaries, a listed key must
  address exactly the same object or multipart upload. Preserve empty segments, literal
  `.` and `..` segments and percent signs. On the wire, `%2E` addresses a literal dot and
  `%252E` addresses the literal text `%2E`. Neither may alias a neighbouring key. An endpoint
  that resolves dot segments, collapses empty segments or decodes the path twice fails
  storage acceptance. Check the remaining keys and upload ids through that endpoint
  after deleting a listed object or aborting an upload.

  For each spelling in the acceptance check, report whether the product's
  key builders can produce it. Every spelling they can produce must be stored
  and read back literally. Test object creation and upload initiation separately.
  For other spellings only, accept a repeatable refusal confined to that spelling
  with 400 `InvalidArgument`, 400 `InvalidRequest` or 403 `SignatureDoesNotMatch`.
  Record the code. The same operation must succeed on the ordinary controls
  (`a/x` and `x`) before and after the refusal. Verify both inventories. A
  refused request must create nothing and leave every neighbour intact.
  Storing `a//x` as `a/x` fails even if the store reports success. Throttling,
  authorization failures, transport errors and missing controls also fail.
- A listing made after a create returned contains that object.
- An object listing supplies each name with a nonempty validator and its
  byte length. For storage acceptance, create a file of known length,
  list it and compare both listed values with HEAD for that key. Require
  the expected length and a matching validator usable for a conditional
  range read. Reject the store if LIST omits either value, even when HEAD
  returns both. A replacement between requests requires fresh evidence
  under section 8 before replay.
- Create-if-absent holds in one request up to the largest encoded small log the owner or a partner writes. The default limit is **68 MiB (71,303,168 bytes)**. At that size the first conditional write succeeds and a second under the same name fails without changing the object.
- A ranged read with `If-Match` is refused once the object changed.
- A listing returns names in byte order and can start after a given name. A repeated continuation token within a scan is a storage failure. Stop at the repeat, including a cycle across empty pages. For unfinished uploads compare the pair of key and upload id.
  A page or tick boundary keeps the same scan and token history. A new scan
  starting at a saved continuation seeds its history with that token or pair.
  A restart without the earlier history cannot certify the preceding pages
  as part of a complete scan. Check each continuation before using its page.

  For an object listing that keeps a continuation T across visits, report
  a failed request using T and credit no page. Keep T if the reply was lost,
  including a lost body after successful headers. If the store answered
  with a failure, recheck ownership on the next visit and request the first
  page of the same listing. If that too fails, keep T. A successful first
  page establishes that the store rejected T, regardless of error code.
  It ends the old pass and starts a new one with that page.

  Discard the old token history and any partial object. The boundary is
  the last name processed in the pass just replaced. Keep only that name
  in memory and start at the beginning. Do not pause between pages until
  the scan has passed that name or reached the end.

  For alarm hints, a scheduling error cannot force a pause before that
  boundary is passed. Repeated interruptions must not keep a later hint
  waiting when a restart can reach it. For example, list A, B and a due C
  on separate pages with a budget of one page per visit. The store rejects
  the token after B. On a slow restart it rejects the token after A before
  the scan passes B. A fast restart passes A at B and pauses. Repeat the
  two rejections. This time the fast restart runs through C without
  pausing at B. After the second interruption while catching up, continue
  to the end despite the page budget or an earlier scheduling error.
  A failed listing or loss of ownership can still stop it. Report
  scheduling errors. Completing the pass restores the ordinary budget.
  Check any repeated alarm wake against database zero (section 11).
- On a truncated multipart page, pass the returned key marker and upload id
  marker back together as an opaque cursor. Require a fresh, complete pair within the
  prefix. Follow it even on an empty page or when it differs from the last
  upload on the page. Use the pair only for continuation. Byte order
  applies to the listed upload keys. The key in the next marker can move
  backwards. For example, follow `(p/z, 1)` then `(p/a, 2)` on two empty
  truncated pages under `p/`. With pairs P, Q, P, stop before using the
  page that repeats P. A successful scan must include
  every later upload outstanding throughout, including another id for the
  same key and an upload for a later key. An omission fails acceptance.

  The cleaner ends its pass on a continuation error. It starts from the
  beginning on the next scheduled pass without retrying in between. Under
  churn, parts can remain longer.

  Storage acceptance tests completion and abort separately. For a pair
  naming a returned upload A, confirm that continuation succeeds immediately
  before removing A. Repeat the identical request after removal. If refused,
  the probe must reproduce the refusal on a second attempt and record the
  error code or its absence. Accept 400 `InvalidArgument`, 400 `InvalidRequest`
  or any 404 only with these controls and a fresh scan showing that only A
  disappeared. A 404 qualifies regardless of its code, including `NoSuchKey`
  and `NoSuchBucket`. Report the continuation and fresh scan separately even
  if the scan fails.

  Refusal at a pair naming no returned upload fails acceptance. So does
  refusal after advancing to a live upload B, even if a fresh scan
  finds all survivors. A 401, 403, 429, 5xx, timeout or client guard failure
  never qualifies as refusal due to disappearance.
- Completing an upload under an existing name is refused, including with a different upload id. The bytes, ETag and `LastModified` stay unchanged. A store that changes only the timestamp preserves the bytes but can shorten retention or make an expired restore point available again. It fails storage acceptance.
- A multipart upload that was discarded cannot be completed afterwards, and unfinished uploads can be listed by prefix.

`coworkerd check storage` with `COWORKERD_CHECK_DATA_FORMAT=all` must report
the evidence for each check (`node/storage-format-probe.c++`). Storage
acceptance evaluates it for the bundled SeaweedFS and for RustFS
(`tests/cluster/storage/format-probe.mjs`).

## 13. Not in 0.7

Reading 0.6 data; a strict mode that refuses writes when copies are missing; a second merge level, two buckets, an aggregation tier; restoring single pages; moving ownership to rebalance after nodes are added (filling missing partner slots is covered in 6.3); read replicas; atomic writes across the databases of one object.
