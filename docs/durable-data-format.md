# Durable Object data in the bucket: the 0.7 format

**Status: design.** This is the format that 0.7 freezes. It is implemented in parts under the 0.7 tracking issue; until the cut-over merges, the product writes the 0.6 layout. A 0.7 node does not read 0.6 data: 0.7 starts on a new bucket, and this is the last time the format changes that way. After 0.7, changes follow section 9.

It covers the data of Durable Objects (and of everything built on them, D1 included) below `do/<namespace>/`, and the ownership files that data depends on. The desired state (tenants, deployments, code), the bucket's own marker and the feature registry are in [bucket-format.md](bucket-format.md).

## 1. In one page

Ownership is kept per shard; data is kept per database. Every database has one directory in the bucket with three kinds of data files (snapshots, merged logs and small logs) and, beside them, cut markers (6.5). Reading a database means taking the newest snapshot and applying the logs after it.

Three policies write these files (the numbers are defaults):

- **Upload**: every 30 seconds, each database that was written gets one small log.
- **Merge**: when a database has 64 small logs or 32 MiB of them, they become one merged log.
- **Snapshot**: when the logs a reader needs besides the snapshot reach max(database size, 4 MiB), a new snapshot is written.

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

```
do/<namespace>/
  shards/<shard>/epochs/<term>             ownership: whoever creates the next term owns the shard.
                                           Content: this term's owner, its partners and its confirmation count
  shards/<shard>/epochs/<term>.start       this term was opened, or voided; created once (6.1)
  shards/<shard>/epochs/<term>.released    the owner of this term gave it up, and all of it is in the bucket (6.1)
  shards/<shard>/owner                     a hint to the latest term and its owner; overwritten; never decides
  shards/<shard>/alarms/<object>/<generation>-<term>-<commit>-<due>    an alarm hint of the object (section 11)
  objects/<object>/facets/<db>             registry of the object's databases: one entry per facet database,
                                           created once. Content: the parent database's number and the facet's name
  objects/<object>/facets/<db>.delete-<generation>-<term>    this term's request to delete the facet
  objects/<object>/facets/<db>.deleted     permanent decision to delete this database number
  objects/<object>/<db>/
      snapshot/<end>-<generation>-<term>.ltx          the whole database up to commit <end>
      log/1/<start>-<end>-<generation>-<term>.ltx     a merged log
      log/0/<start>-<end>-<generation>-<term>.ltx     a small log
      cut/<start>-<generation>-<term>-<generation>-<term>
                                                      a cut marker (6.5): where a term starts on this database,
                                                      and the term of the cut marker before it (zeros: none)
```

- A namespace id is assigned at random, does not change when a class is renamed, and is never used again after the namespace is deleted.
- A facet database's number is assigned by the owner and lies above every number the object's registry ever held, deleted ones included. Its registry entry is created, only if absent, before the database's first commit leaves the owner. The registry entry and a permanent `.deleted` mark stay for the life of the namespace. The deletion request and the mark each carry only the format number in their body.
- A database is one SQLite database. An object has one of its own, number 0, which has no registry entry; an object that uses facets has one more per facet. Every database has its own directory and its own commit numbers. A database number is assigned when the database is created and never reused: a facet deleted and created again under the same name gets a new number.
- Commit numbers start at 1 and grow by 1 per commit, without gaps. Where a name needs the position before a database's first commit, it says commit 0 (section 11).
- Numbers in names are fixed-width lowercase hexadecimal: commit numbers, terms and times (milliseconds) 16 digits, generation and database number 8 digits. Sorting by name is sorting by position, and a listing can start from a position. The shard number is decimal without padding, as in 0.6.
- An object id is 64 lowercase hexadecimal digits. Its shard is the number its first 16 digits spell, modulo the namespace's number of shards, as in 0.6.
- A file holding LTX content ends in `.ltx`. Other content, if it ever comes, gets another ending; a node skips names it does not recognise.
- The generation is reserved for moving a namespace between clusters and is 1 in 0.7. "A higher term" below always means: compare the generation first, then the term.
- There is no manifest, no directory per node, and no file that holds data of two databases.
- Open until the fill test of the layout reports: whether the four sub-directories of a database become name prefixes in one directory. The names are frozen after that.

### 2.1 Deleting a facet

1. The owner stops admitting work on that number and settles work already admitted. It creates its term's deletion request, confirms its presence, **then** checks that its term is still the shard's latest. Only then, under its lease, may it create `.deleted`. Only a confirmed `.deleted` allows a successful reply, reuse of the name or removal of the directory. A lost reply followed by a failed or empty probe leaves the outcome unknown and the number closed to writes.
2. Before choosing its first cut on a facet, a successor lists that number's deletion requests, checks `.deleted` and, if unmarked, reads the directory. A cut of a higher term than the request, or a higher-term snapshot that covers that cut, excludes the request. The owner may remove that exact request after the term and lease checks of section 5. If any request remains unexcluded, the successor completes deletion by step 1 under **its own** term instead of opening the facet.
3. Once the owner sends its cut it keeps that choice through retries (6.5). The cut excludes even an older request that arrives after the listing. A request whose writer passed step 1's term check was already visible before a successor took over. That successor therefore sees the request or the permanent mark. Neither eviction nor a change of partners reopens a number with an unresolved deletion.
4. The permanent mark always wins. Cleanup removes everything under that number's database prefix, including the prefix object itself and late arrivals on later passes. It leaves the registry and permanent mark in place. Using the same parent and name again starts an empty database with a fresh, higher number.

## 3. Reading a database

Reading needs only a listing of the database's directory.

1. **Start.** Of the snapshots that count, take the one with the largest end. With no snapshot, start from an empty database.
2. **Continue.** Find a log that covers the next position (its start is not after it and its end is at or after it) and apply it; repeat until none is found. Normally the start equals the next position. A log holds the last version of every page it changed, so applying it from the middle gives the same result.
3. **Several candidates.** Prefer the higher term, then the one that reaches further.
4. **The higher term decides.** A cut marker draws a line at its start; a snapshot draws one at the position after its end. A file of a lower term that reaches that line or beyond it does not count. Not every cut marker draws a line. The one of the highest term does; so does the one whose term it names as the one before it, and so on down: these form the chain. A cut marker outside the chain does not count: a later term's line excludes everything its line excluded, or a later term read the database without it (6.5). A name that points to a cut marker no longer in the directory ends the chain there: a snapshot covers what lay below it (section 5). A term has one cut marker on a database (6.5); a reader that finds two of one term fails the read as in rule 6.
5. **Checks.** Every file is verified on its own first. When a log's start equals the next position, its pre-apply checksum must equal the post-apply checksum of the file before it. In every case, after applying a file the checksum of the whole database must equal that file's post-apply checksum.
6. **A broken chain is an error.** If the directory holds a file that counts and lies further on, and the chain does not reach it, the read fails. The reader does not guess and does not treat the database as empty. A listing comes in pages and is not one moment: a file created behind a page that was already read is missing from it, while a later one is seen. So a reader that finds a gap lists the directory again from the start, and it fails only on a gap that the fresh listing shows as well.
7. **Unknown names are skipped.**

These seven rules are the whole meaning of the format. Who wrote a file, when, and through how many merges is of no concern to a reader.

The rules are applied to one state of the directory, and a listing in pages is not one moment. An owner's read is settled by its own cut marker (6.5). A reader that holds no term of the database, such as a restore or a tool, reads from a listing only when a second listing, started after the first ended, shows the same names, and lists again otherwise.

## 4. Writing

### 4.1 The path of a commit

- A write that will be refused is refused before it commits: over quota, object too large, commit too large. A refused request has certainly not written.
- A commit is first written on the owner's own disk.
- The owner sends it to the shard's partner nodes. The record carries the term, the commit number, the commit's wall-clock time and the database checksum before and after it.
- A partner writes the record to its own disk and answers only after it is flushed (several records may share one flush). The answer is cumulative: "I hold everything up to this number". When enough partners have answered, the commit is confirmed and the request is answered. A partner has a position for each database in a term: the number up to which it holds the records or was told that they are in the bucket. It takes a record only when it is the next one after that position, or when it lies beyond it and says that everything of the database before it is in the bucket. A database's first record in a term says so, and a later one does when the owner knows every commit before it to be uploaded; the partner then counts everything before such a record as uploaded. A repeat at or below the position never advances it (4.3). Any other record the partner does not keep: it says where it stands, and the owner sends from there. So what a partner has still to upload of a database in a term has no gaps, and what lies before it was in the bucket when it was sent.
- The number of partners follows the size of the cluster: none for 1 node, 1 for 2, 2 for 3, 3 for 4 and more; it can be configured higher. The owner waits for the answers of half the partners, rounded up: 2 of 3, 1 of 1 or 2; without partners the owner confirms after its own flush.
- The partners and the confirmation count are written in the term file and do not change within a term. They are computed from the membership in the bucket at the moment the term is created, not from what a node happens to see; the one exception is an owner that changes partners because they are out of its reach (6.3). Changing them means opening a new term (6.1).
- Commits waiting for confirmation are bounded (bytes, count and time). At the bound, new writes are refused before they commit. Ordinary traffic reaches this bound when partners acknowledge more slowly than commits arrive for that long, or cannot be reached at all.
- Commits that are confirmed but not yet in the bucket are bounded per node as well (bytes). At the bound, new writes are refused before they commit. Ordinary traffic reaches this bound only while the bucket cannot be reached, or takes uploads more slowly than commits arrive, for that long.
- Uploading is not on this path. Once an upload is in the bucket, the owner tells the partners "uploaded up to here" and they drop that part. An owner that has the store's answer for a file holding a commit, while its epoch has not expired (6.5), counts that commit as confirmed as well. A file that reaches the bucket after its owner was replaced confirms nothing: the commits a successor's listing reaches when it opens the database are the history it continues, and its cut marker decides about a file that arrives after that (6.5). Before a commit that sets an alarm first reaches the bucket in any file, its hint is in the bucket (section 11). A partner uploading on its own first writes a hint due at once for each object whose own database it uploads commits of. A partner remembers which databases it holds or uploaded commits of in a term until the notice covers them or a later term of the shard is open.
- A partner that does not get this notice for 3 upload intervals (90 seconds) uploads what it holds itself: in small logs that each fit one request, under the name the records' term gives, created only if absent, and "exists already" counts as success. A partner whose disk is full takes no more records and uploads at once. Partners never merge, never write snapshots and never delete from the bucket.
- The logs of a database go up in order, whoever uploads them: a log is created only after the create of the one before it has succeeded, or after the uploader was told that everything before it is in the bucket. So the bucket never holds a commit of a term without the commits before it, and an upload that stopped half-way leaves no gap for a reader to meet (section 3, rule 6).
- When a request writes several databases of one object (facets), each database is confirmed on its own. If the request fails, some of them may have been written and others not. Data that must succeed or fail together belongs in one transaction of one database.

### 4.2 Upload, merge, snapshot

| Rule | When | What |
| --- | --- | --- |
| Upload | Every 30 seconds | For every database written in that time, the new commits become one small log, or several when they do not fit one request. Databases not written get none |
| Merge | A database has 64 small logs or 32 MiB of them | The owner builds one merged log from its local copies, uploads it, then deletes those small logs |
| Snapshot | The logs not covered by a snapshot reach max(database size, 4 MiB) | A new snapshot is uploaded, then the snapshots and logs it covers are deleted |

- "Logs not covered by a snapshot" are the bytes of logs a reader needs besides the snapshot.
- Only the owner merges and writes snapshots, and one database does one of the two at a time, so file boundaries normally line up. The reading rules do not depend on that.
- The owner keeps each database's unmerged small logs in memory. It lists a database's directory at two moments only: when it first opens the database after a takeover or a restart, and after every snapshot -- the latter to delete everything the snapshot covers, small logs uploaded by partners included.
- A snapshot is taken inside one read transaction of the kernel, at the commit number the transaction started at; writes are not paused. Before the upload the snapshot is checked against the log chain: the database checksum it computes must equal the chain's at that position, or it is not uploaded. A merged log is checked the same way (both checksums).
- The snapshot rule bounds the total upload: when a snapshot is written, at least as many bytes of logs as the database is large were uploaded since the last one.
- Idle databases are finished: some time after a database's last write, the owner merges its remaining small logs or writes a snapshot, so that a cold database is one or two files in the bucket.
- A large, busy database whose merged logs pile up merges them once more inside `log/1/`. Listings are paged.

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

The owner keeps a local copy of each uploaded small log until the next merge or snapshot; a merge reads these, not the bucket. The copies count against the node's existing disk budget; under pressure they are dropped before database files are evicted, and a merge fetches what is missing from the bucket.

## 5. Deleting

- **Create only.** Every file is created only if absent, including at completion of an upload in parts (section 8). One name has one logical content (4.3). The owner and a partner can create the same small log. Only the owner creates merged logs, snapshots and cut markers.
- **Replacement first, then confirm, then delete.** Before removing a file, verify every replacement used to justify removal (the node's own cut marker for a cut outside the chain). If any has disappeared or changed, establish coverage again or defer. Then confirm in the bucket that the node's term is still the shard's latest and check its lease before deleting.
- **Never delete a file of a higher term or a file that is not recognised.**
- **Retention.** Count only replacements that survive section 3. Every position of the file must have an eligible replacement that has reached the retention age (section 10). For a small log, several merged logs or snapshots can cover the range together, without gaps. A cut proved outside the chain needs no retention. A missing predecessor alone does not prove that a lower cut is outside the chain after a late create.

| File | May be deleted when |
| --- | --- |
| Small log | The union of eligible merged logs and snapshots covers its entire inclusive range |
| Merged log | A snapshot covering it is in the bucket |
| Older snapshot | A snapshot with a strictly greater end is in the bucket |
| Cut marker | A snapshot covering it is in the bucket, or it is outside the chain (section 3, rule 4) |

The directory decides which files may be removed. The shard's latest term decides who may remove them. Only a permanent facet mark (2.1) allows removal of the whole directory.

## 6. Ownership

### 6.1 Terms

- A namespace has a fixed number of shards, written in its registration (1,024 in 0.7); an object belongs to a shard by its id. A shard has one owner at a time.
- Becoming the owner means creating the shard's next term file: list the existing terms, create "the largest plus one". The create succeeds only if the file is absent, so the bucket decides.
- Before a node creates a term it confirms that the namespace is registered and not marked deleted, and it confirms again after the create; a node that then finds the mark does not open the term (bucket-format.md, section 9).
- Every data file carries its term in its name.
- The term file holds the term's owner (its node id, its membership epoch and a value drawn for this create, so that two creators never write equal bytes), the term's partners (node ids) and its confirmation count. A successor reads it and knows whose loss lets it act, whom to ask and how many answers it needs.
- Every term has a start record, created once, saying "open" or "void". An owner creates "open" only after the content of the last opened term is in the bucket: it has that term's answers (6.3, step 4), or that term carries a release marker, or the term was its own and it uploaded everything of it itself (a change of partners, below). Before that it sends nothing to partners and confirms no write.
- An owner that changes its own partners or the confirmation count keeps the shard, so it writes no release marker. In this order: it stops confirming writes under the old term; it uploads everything it holds of that term; it creates the new term file (which must be the old term plus one, otherwise it has been replaced and steps back); it creates "open" for the new term at once. The bucket never shows "released, and no newer term" for a shard whose owner keeps it, so no successor can read a partner change as an invitation.
- A release marker has one meaning: the term's owner gave the term up, everything it held of it is in the bucket, and the next owner goes on without asking that term's partners. A node writes it on a shard's highest term when it lets the shard go (6.4), and on a term of its own without partners when it comes back and finds a later one (6.3, step 4).
- Term files, start records and release markers are not deleted in 0.7. A shard that is in use gains a term with each takeover, each return from a restart and each change of partners; a rolling upgrade of a two-node cluster adds about three terms to each of its active shards, a few hundred bytes each. Removing old ones is not a policy that can simply be switched on: the creator of a term would first have to confirm its place after the create, as the writer of a manifest revision does (bucket-format.md, section 6.1).

### 6.2 Who takes over

Every shard has a fixed order of nodes. The first is the owner; the next ones are its partners (4.1) and its successors. A term's list is what its term file says. When the owner is lost, the first node after it in the shard's order that the membership still lists starts the takeover by itself, without waiting for a request.

### 6.3 After the owner is lost

A successor looks at the shard's highest term only, and acts in two cases only: the membership dropped that term's owner, or that term carries a release marker. "I cannot reach the owner" is not a reason, so there are never two owners.

1. The successor creates the next term, with its own partners and confirmation count.
2. It looks for the last opened term. Going back from the term before its own, it tries to create "void" for each: created -- that term is void for good, its partners need not be asked, go on; already void -- go on; already open -- stop at this term.
3. It asks that term's partners to finish the term. Each partner stops taking appends for the shard and term, settles admitted writes and uploads everything it holds, including writes that reached disk despite a reported failure. Before sending even the first page of its answer it must have both flushed the refusal to disk and completed the uploads. A restart may forget the request only if the refusal had not become durable. Once durable, the refusal survives a lost answer and every restart. A retry finishes any outstanding uploads before answering. A term without partners has nobody to ask. If the term has a release marker, this step and the next are skipped.
4. It waits for enough answers: enough that every confirmed commit which is not in the bucket is held by at least one of the answering partners, which is "partners - confirmations + 1", both numbers from that term's file. A successor that is itself one of the partners counts itself. A term without partners has one holder, its owner, and nobody else can answer for it. Back, that node finds the later term in the bucket, uploads what its own log holds of the term under that term's name, and then writes the term's release marker: this is its answer, and it reaches the successor through the bucket, also while the two nodes cannot reach each other. When no later term exists, it opens the next term itself instead (6.4). A successor goes on without that marker only once the node is retired. An answer counts because a node id belongs to one data directory (bucket-format.md, section 11). Without enough answers the shard does not start writing.
5. A partner's answer names the databases it holds or uploaded commits of. With enough answers the successor writes, for each object whose own database is among them, an alarm hint that is due at once, under its own term (section 11). It opens none of them now and keeps no list.
6. Then it creates "open" for its own term. If that create finds "void", a newer successor has replaced it, and it steps back.
7. After that every database is opened when a request or an alarm needs it: list its directory, read from the bucket, write a cut marker first (6.5), then serve.

No data is moved and no node directory is cleared; the successor does not fetch logs from partners and needs no database beforehand. If any step stops half-way, the next successor repeats it from step 1 with a newer term, and nothing already written is wrong. A partner answers a repeated request from what it remembers, and no database leaves that list before the owner's notice covers it or a later term of the shard is open (4.1); a successor that stops after step 6 has left its hints in the bucket for the next owner. Asking one term's partners is enough: a term that is open means that every commit confirmed before it is in the bucket.

A shard without enough answers does not write; its existing data is unaffected. The node's state shows which shard waits for whom, requests get an error of their own, and a person can declare a node lost for good so that the successor stops waiting for it. That declaration can lose confirmed commits that existed only on that node, so it is a person's decision and it is recorded. The record is `cluster/retired-nodes/<node id>` (bucket-format.md, section 12). A successor counts a retired partner as an answer that names nothing, and a retired node that still runs stops for good when it reads its own record.

| Cluster | Partners / answers awaited | One partner lost | Owner lost | Owner and one partner lost together |
| --- | --- | --- | --- | --- |
| 1 node | none / own flush | -- | Stops until it returns | -- |
| 2 nodes | 1 / 1 | Writes wait until the membership drops it and the owner opens a term without partners | The partner takes over and counts itself | Everything stops |
| 3 nodes | 2 / 1 | Goes on | Takeover needs 2 answers: the other partner must be there | Stops until one returns or a person declares |
| 4 and more | 3 / 2 | Goes on | Takeover needs 2 answers: one more of the 3 partners may be lost | Takeover still possible |

The table shows the default numbers of 4.1. In a 2-node cluster that lost the partner, confirmed writes are on one disk until the next upload. If the owner is then lost for good, declaring it lost loses the writes after its last upload. When the partner returns, the owner uploads what it holds and opens a term with the partner; the switch pauses writes briefly.

**Nodes that cannot reach each other but both reach the bucket.** The membership drops neither. When a term cannot collect its confirmations and the missing partners have been silent for longer than the membership would need to drop a lost node, the owner changes partners as in 6.1, whether or not the membership still lists them: the new term takes the nodes it can reach, in the shard's order, and has no partners if there are none. While the confirmations can still be collected, a silent partner stays in the list. Successors keep to the two cases above. A node that came back into reach is added again, by one more term, once it has been reachable for as long.

### 6.4 Restart and leaving

| Case | What happens |
| --- | --- |
| Restart, upgrade | The node does not let go. It leaves a mark "restarting, back by ..." (default 5 minutes) in its membership record. For the ownership of shards a node with that mark counts as a member until the time has passed, so the first case of 6.3 does not arise and until then nobody takes its shards. Back, it takes its shards with new terms, has the partners upload what they hold, uploads itself what its own log holds of a term that had no partners, and uses its local database files where they match the bucket |
| Long maintenance, leaving for good | The node lets go: it uploads its logs, then writes release markers. Successors take over directly, without asking partners; they write cut markers as every owner does (6.5). Permanent departure also follows the retirement order below |
| A partner about to restart or leave | It tells the owners whose partner it is before it stops. An owner that cannot collect its confirmations without it changes partners at once (6.1) instead of waiting for the silence time; an owner that still can does nothing. Back and reachable for that time, it is added again by one more term. A process that ends without telling falls under the silence rule |
| Not back in time | As in 6.3 |

A node leaving for good first closes admission to partner appends for all shards. Admission stays closed across restarts. It settles every append it already admitted, then uploads all records it holds, including those for other owners. Only after these uploads and its own releases does it create the retirement record. It keeps admission closed even if the reply is lost.

For an unreachable node the operator first prevents the node from running or restarting under that id, then waits for all its membership leases to expire (6.5). The exclusion stays in force through any uncertain outcome, until retirement is durable and startup rejects the id. Without that guarantee the successor keeps waiting. The loss of data described in 6.3 remains possible.

Not letting go on restart means that the node's databases are unavailable for the length of the restart, and in exchange nothing is downloaded again and ownership does not move at every upgrade. This is policy, not format.

### 6.5 An owner that stalls and wakes

An owner can stall as a whole (a frozen virtual machine) and wake without knowing that it was replaced, with uploads, merges or deletions half done. Three rules keep this safe:

- One number has one content (4.3). A partner that answered the successor refuses the old term even after a restart (6.3, step 3). Once enough partners have answered or been retired, the old owner cannot collect enough confirmations. It cannot switch to other partners because the term file fixes the list. An owner confirms a write, and a partner acknowledges a record, only while its own membership epoch has not expired by its lease clock (cluster-state.md, section 3); the owner makes the same check before every write to and delete from the bucket.
- Replacement first, then confirm the term in the bucket, then delete (section 5). What the old owner can still delete is only what the new owner already saw replaced when it took over.
- On reading, the higher term decides (section 3, rule 4). A late file of the old owner or of a partner either has the content of the new owner's history (a harmless duplicate) or reaches beyond the new term's line (does not count). A cut marker that arrives after a later owner listed the directory is not named by that owner's cut marker, and draws no line once that one is in the bucket.

The cut marker serves the third rule: it states where a term starts on this database. An owner writes one when it first opens a database, before it serves it, and it serves only once the create was answered while its epoch had not expired. Until then it writes no file of that term to the database's directory, deletes none from it by the table of section 5, and removes no alarm hint of the object (section 11). A node that returns from a restart writes one, and so does a successor after a release marker: a file of an earlier owner can arrive late whichever way the term before ended. Only a process that already wrote one for this database and has held the shard without a break since, through changes of partners, writes no second one.

An owner keeps to the cut marker name it sent for a database. When the create is not answered, it sends the same create again, however the directory has changed meanwhile, and until it has the answer it sends no other name in that term: the first can still arrive, and then the term would have two lines in the directory, the one its owner serves under and one it does not. What the owner serves is what section 3 reads with that cut marker in the directory. A listing that shows the cut marker is an answer as well. An owner that finds a cut marker of its own term in a listing wrote it earlier in that term and writes none. A process that no longer knows a name it sent has been restarted, and holds new terms (6.4).

A cut marker says everything in its name: its start, its term, and the term of the cut marker before it. That one is, among the cut markers that count in the owner's listing, the one of the highest term that starts before the owner's own start; the name has zeros when there is none. A cut marker that starts at or after the new one's start is not named: the new line excludes everything its line excluded, and so it leaves the chain. So the cut markers that count form one chain down from the highest term (section 3, rule 4). A cut marker that arrives after a later owner listed the directory is not named by that owner's cut marker, so it is outside the chain, and draws no line, once that one is in the bucket. Nothing is lost by that: an owner that served had its cut marker in the bucket before any later owner listed the directory, so one that arrives later is of an owner that never served the database, or is a second copy of one the later owner already took into account.

A cut marker on the chain stays until a snapshot covers it, and then for the retention period where one is set. One outside the chain is deleted without waiting, with a retention period as well, so a database that is opened term after term without being written keeps one cut marker.

## 7. Local files

**Local owner recovery journal**

The owner keeps this evidence with the durable log, outside the evictable database cache.
One atomic replacement records the following lines in order. Each ends in a newline.
Numbers are unsigned decimal with no leading zeros except for zero itself.

| Line | Field | Meaning |
| --- | --- | --- |
| 1 | Stream | Database prefix with slashes replaced by hyphens, followed by `<generation>-<term>.recovery`. Must match the file name. |
| 2 | Registered | One if the owner verified registration of this exact namespace, otherwise zero. |
| 3 | Possible exposure | Highest position that may have been confirmed, sent or uploaded. Zero gives no independent proof of non-exposure. |
| 4 | Published | Last position of the independently verified contiguous bucket prefix, initially zero. A partner upload can advance this value. |
| 5 | Settled | Last position of the permanently closed stream, or zero while unsettled. |
| 6 | Deletion evidence | Zero while unsettled, one for the exact facet mark, two for the namespace mark, three for a previously verified registration now absent on an exact read. |

The owner syncs the file and the containing directory before returning charged bytes.
A retry verifies the same stream and boundary. Settlement preserves confirmation history
and possible exposure without advancing publication. These lines are private to the node.

**Local database cache**

Local database files are a cache, evicted by idle time and size once all their changes are in the bucket. After a process restart the node reuses them: it keeps a position record per database (term, commit number, database checksum), cuts off what the database file holds beyond the recorded position, and continues with the logs after it; a database that does not match is rebuilt from the bucket. After a machine restart or a power loss everything is restored from the bucket. Nothing local is part of the format.

## 8. File contents

- Snapshots and logs are LTX files of one pinned version, byte for byte as its specification says. The pin, the specification's text and a set of reference files are in the repository as test cases, and files are read both ways with the reference implementation.
- A file is a header (format version, flags, page size, number of pages, first and last commit number, time, pre-apply checksum), the pages (ascending by page number, one version per page, each compressed on its own), a page index and a trailer (post-apply checksum, file checksum).
- A snapshot is an LTX file that starts at commit 1 and holds every page of the database except SQLite's lock page, which LTX leaves out. A large snapshot or merged log is one object. The owner completes a multipart upload with `If-None-Match: *`. A replay or a competing completion cannot replace an existing object (section 12).
- After an uncertain completion or conflict the owner looks up the exact name. A conflict alone proves nothing. If the object is absent the owner discards the unfinished upload. It starts another only after the store confirms the discard or says it no longer knows the upload, and a fresh lookup still finds no object. Readers pin each range with `If-Match` and restart the file if the validator changes.
- Every log carries the database checksums before and after it. They are computed in one place, by the owner, and travel with the records, so a partner packs the same small log without having the database. A database's first file starts at commit 1, and its pre-apply checksum is what the pinned specification prescribes for a file that starts there; this document adds no value of its own, and a reference file holds the case. The header's time is the wall-clock time of the file's last commit.
- Between owner and partners, commits stay SQLite frames with the term, the commit number, the commit time and both checksums; they become LTX at upload.
- The term is in the name only; the LTX header is not changed.
- The format puts no bound on the size of a commit. The default limit between owner and partner is 67,104,768 bytes including framing and metadata. Before admitting a commit the owner ensures that it fits by itself in one small log after LTX encoding, including compression expansion, index and trailer. The owner and partners split larger batches only between commits. Raising the record limit requires checking the encoded bound again (section 12).

## 9. How the format stays stable

### 9.1 Frozen with 0.7

Changing any of these needs a migration, so they are fixed now:

- The identities in paths: namespace id, object id, database number (never reused).
- The meaning of commit numbers: per database, from 1, without gaps, never going back.
- How names are written (section 2).
- The file contents: the pinned LTX version, holding SQLite pages.
- The reading rules (section 3) and the deleting rules (section 5).
- The content of the term file (owner, partners, confirmation count), the start record, the registry of an object's databases.

### 9.2 Policy

Upload interval, merge thresholds and levels, the snapshot threshold, retention, the management of local caches, and which bucket holds the small logs. A reader does not care about any of them.

### 9.3 Not format

Local files; the protocol and the tail log between owner and partners, which only need to be compatible across a rolling upgrade.

### 9.4 Versions, features and the order of an upgrade

- Every LTX file has a format version and flags in its header. The features a bucket uses are registered beside its marker, one object each (bucket-format.md, section 11).
- A feature is of one of two kinds: a node that does not know it can work as before, or must stop. A node checks at start and does not start on an unknown feature of the second kind. Every member states the features it knows in its membership record; whoever registers a new feature first checks that all members know it; a node reads the registered features again whenever it creates a term.
- A new format comes in two steps: first a version that can read it; when the whole cluster runs that, the feature is registered, and writing starts once it has been registered for longer than one checking round (bucket-format.md, section 11). Before the registration a rollback is free; after it, not to a version that cannot read.
- Code that reads an older format stays. Old files are not rewritten: active databases move on with merges and snapshots, cold ones stay readable as they are.

### 9.5 What can be added later, and how

| Addition | How | Existing data |
| --- | --- | --- |
| Other intervals and thresholds | Configuration | Untouched |
| More merge levels | One more level directory; reading does not look at levels | Untouched |
| Small logs in another bucket, or an aggregation tier | Only the `log/0/` prefix goes elsewhere | Untouched |
| Retention, restore to a point in time | Wait longer before deleting | Untouched |
| Restoring single pages of a large database | The page index is in every file | Untouched |
| Read replicas | Other nodes pull logs in name order | Untouched |
| Another compression | A header flag and a feature of the "must know" kind | Untouched, old files stay readable |
| Another shard count | A feature of the "must know" kind; data paths have no shard in them; alarm hints are rebuilt | Untouched |

## 10. Deleting namespaces, retention, restore to a point in time

- Emptying an object (`deleteAll`) is an ordinary write; a small snapshot remains.
- Deleting a whole namespace (an application, a D1 database, a class): the control plane marks it deleted in the desired state; nodes stop serving it and let go; the control plane deletes `do/<namespace>/` by prefix. Ids are not reused, so a late file is rubbish, never new data. The control plane does not wait for the nodes: a node that finds the mark writes nothing more below the namespace, a term check that does not find the node's own term fails like one that finds a newer term, and what still arrives late is removed again before the registration goes (bucket-format.md, section 9).
- Retention is per namespace, by default none for ordinary objects and seven days for D1. Pruning and restore use the same evidence, including files outside the replay plan. For each position the period starts at the earliest `LastModified` among present replacements allowed by section 5 for that position. A multipart timestamp can be the start of the upload.
- A replacement proves expiry over its range when the store's `Date` on the page listing it is at least the retention period after its own `LastModified`. Test each replacement separately. Never combine timestamps from different pages. A small log expires as a file only when these ranges together cover it in full.
- For a fixed history and period, removing a replacement cannot restart the clock. A merge or snapshot may itself go only once an eligible snapshot covering it has aged through the period. That snapshot preserves the proof for each position covered by the removed file.
- Missing or inconsistent clock evidence cannot authorize removal. A changed validator or modification time invalidates the saved evidence. Recheck the exact name in a fresh listing before using it again. Restore cannot offer a point whose retention it cannot establish.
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
- Restore to a point in time takes the newest snapshot before the target and the logs before it. Select only eligible file ends, about every 30 seconds while small logs are kept. Never interpolate within a file. A restore treats a fully expired file as deleted even if it is still listed. Files may be removed in any order once eligible. A restore reads the directory as it stood at one moment (section 3). A file of a replaced owner that arrived after its successor listed the directory, and before the successor's cut marker did, counts in that state, so the copy can hold a commit that the source excludes from then on. Such a commit was never confirmed and its request was never answered; the source is not changed by the copy. A restore writes into a new namespace (bucket-format.md, section 9). A bookmark is a database, a commit number and the checksum at that position.

## 11. Alarms

The alarm's time is in the object's own database (number 0; a facet database holds no alarm). Hints under the shard, `alarms/<object>/<generation>-<term>-<commit>-<due>`, tell an owner which cold databases to wake. The name is the whole hint. It gives the position its writer speaks for (the term the hint was written under and a commit of the object's own database, where commit 0 is the position before the first commit) and the time the alarm is due, in milliseconds, where 0 means at once. The body carries the format number and nothing a reader depends on. Positions compare like those of section 3, the higher term first and then the commit, and an object's hints sort by name in that order. An object can have several hints. The owner opens the database when the earliest of them is due, and the database decides: it fires the alarm or not. Other names below `alarms/` are skipped.

Unlike the hints of bucket-format.md, these must not be missing while an alarm is set, because nothing else finds a cold database. Four rules keep one there:

- **Before the upload.** Before publishing a small log, merged log or snapshot, the uploader ensures a hint is in the bucket for each alarm-setting commit the file newly covers. A snapshot covers commits through the starting position of its read transaction, even those still awaiting their first log. Replacing files for already published history preserves the hint required by the removal rule below. It does not recreate hints that rule has retired. The owner writes it under its term and that commit, with the alarm's time; a partner that uploads on its own first writes one with time 0, under the records' term and the last commit it uploads (4.1). So an object whose alarm was set is either still named in a partner's answer or has a hint in the bucket, also when the commit was confirmed by the bucket alone.
- **At takeover.** Before it opens its term, a successor writes a hint with time 0, under its own term and commit 0, for every object whose own database its partners' answers name (6.3, step 5). The work is not lost with a successor that stops right after opening.
- **A name is one hint.** A hint is never changed, and whoever writes under a name writes the same hint: a create that finds the name taken has succeeded. Another time, another commit or another term is another name, so the owner's hint and a partner's hint for the same commit stand side by side, and a write or a delete that arrives late touches only the one hint it names.
- **Removal.** An owner removes hints of an object only after its cut marker of the object's database was answered (6.5), and only at or below its own position: its term, and the last commit of the object's database that is in the bucket and that it has read. First, if an alarm is set at that position, the hint with exactly that position and that time is in the bucket; the owner writes it when it is not there. No other hint will do, not even one that carries the same time: a delete sent by an earlier owner, or by this owner at an earlier position, can still be on its way to it, and none was ever sent for the hint at the owner's present position. Then the owner confirms in the bucket that its term is still the shard's latest. Then it deletes the object's other hints at or below its position, and leaves those above it alone. A hint that arrives late costs one needless opening and is removed the same way.

A shard that nobody asks for still needs an owner while it has alarms pending. As in 0.6, an owner keeps a locator below its own node id for each of its shards that has hints (`alarm-wake/by-owner/<node id>/...`), and when the membership drops a node, the first node after it in each such shard's order takes the shard without waiting for a request. The locator is a clue as well: it confers no ownership, and its form is not part of the fixed format.

## 12. What the store must do

The four properties of [cluster state](cluster-state.md), section 1, and for this format:

- A listing made after a create returned contains that object.
- Create-if-absent holds in one request up to the largest encoded small log the owner or a partner writes. The default limit is **68 MiB (71,303,168 bytes)**. At that size the first conditional write succeeds and a second under the same name fails without changing the object.
- A ranged read with `If-Match` is refused once the object changed.
- A listing returns names in byte order and can start after a given name. A repeated continuation token within a scan is a storage failure. Stop at the repeat, including a cycle across empty pages. For unfinished uploads compare the pair of key and upload id.
- Completing an upload under an existing name is refused, including with a different upload id. The bytes, ETag and `LastModified` stay unchanged. A store that changes only the timestamp preserves the bytes but can shorten retention or make an expired restore point available again. It fails storage acceptance.
- A multipart upload that was discarded cannot be completed afterwards, and unfinished uploads can be listed by prefix.

The storage check reports each of them once the acceptance additions of 0.7 are in.

## 13. Not in 0.7

Reading 0.6 data; a strict mode that refuses writes when copies are missing; a second merge level, two buckets, an aggregation tier; restoring single pages; rebalancing after nodes are added; read replicas; atomic writes across the databases of one object.
