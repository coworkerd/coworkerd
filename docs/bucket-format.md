# The bucket format: desired state, and what both halves share

This document states every name the control plane and the nodes use in the bucket for desired state, what each
object holds, and the rules for reading and writing them. Object data (everything below `do/`) is in
[durable-data-format.md](durable-data-format.md). The two documents together are the format of 0.7: a name or a
field that is not in them is not part of the format.

Status: the format of 0.7.0. It replaces the layout of 0.6 (`cluster/tenants/`, the credentials table, the shared
`definitions/`, `packages/` and `modules/`); a 0.6 bucket is not read and not converted.

## 1. Scope

Desired state is what the platform asked for: tenants, their Workers, versions, routes, hostnames, secrets,
classes and databases, and the credentials of the API. It is written by the control plane and by the internal
tool, and read by the nodes. What the nodes report about themselves (membership, usage) is in section 12 and is
not part of the fixed format.

## 2. What the store must do

Unchanged from 0.6: create-if-absent that holds under concurrency, a read after a write returns that write,
listings in byte order that can start after a given name, with modification times and the store's own time, and
overwriting small objects where no winner needs deciding. Nothing in this document needs a conditional
overwrite, a conditional delete, an append or versioning. On a store whose create-if-absent does not hold, a
cluster has one writer of desired state, as today. What object data needs in addition is in
durable-data-format.md.

## 3. Principles

1. No object grows with the number of tenants. One object holds one tenant, one hostname, one namespace or one
   key.
2. A request is served by reading objects by name and, where a hint says where the latest of a sequence lies, by
   listing the names after it (section 5). A reader without a usable hint lists the one directory of that
   sequence. Other listings of whole directories are for administration and repair, and are paged.
3. Facts are created, never changed: either a sequence of revisions (each created as "the last plus one") or a
   record created once. Order and uniqueness come from the store's create-if-absent.
4. Identifiers are not used twice: tenant ids, namespace ids, key ids, node ids that were retired.
5. A hint is never the truth. Where a hint and a fact disagree, the fact holds, and every hint may be missing.
6. What belongs to a tenant is below its own directory, so deleting a tenant is deleting a directory. The four
   exceptions are in section 4.

## 4. Layout

```
cluster/bucket                                the bucket's marker, created once (section 11)
cluster/features/<feature>                    a registered feature, created once (section 11)
cluster/changes/<writer>/<sequence>           the change list, a hint (section 7.1)
cluster/cleanup/<due>-<random>                deferred cleanup orders, as in 0.6
cluster/retired-nodes/<node id>               a node id that must not come back, created once (section 12)

tenant-ids/<tenant id>                        a tenant id's registration, created once
tenant-ids/<tenant id>.deleted                the mark of a deleted tenant, created once
hostnames/<hostname>/<sequence>               a hostname claim, created once
hostnames/<hostname>/current                  hint: the latest sequence

tenants/<tenant id>/manifest/<revision>       the tenant's manifest, a sequence of revisions
tenants/<tenant id>/current                   hint: the latest revision
tenants/<tenant id>/definitions/<hash>        a version definition
tenants/<tenant id>/packages/<hash>           the directory of a code package
tenants/<tenant id>/modules/<hash>            a module or a static file

credentials/<tenant id>/<key id>              one API key
credentials/<tenant id>/<key id>.revoked      its revocation, created once

namespaces/<namespace id>                     a namespace's registration, created once
namespaces/<namespace id>.deleted             the mark of a deleted namespace, created once

members/...   nodes/<node id>/...             written by nodes (section 12)
do/<namespace id>/...                         object data and ownership (durable-data-format.md)
```

A `<revision>` and a `<sequence>` are decimal numbers 20 digits wide, starting at 1, so that key order is numeric
order (object data uses hexadecimal widths of its own). A `<hash>` is the SHA-256 of the object's bytes in
lowercase hexadecimal. Every object is JSON with a `format` number unless stated otherwise.

The other parts of a name have a fixed form as well: a `<tenant id>` as in section 8; a `<hostname>` in
lowercase, at most 253 characters, of at least two labels of letters, digits and hyphens that neither start nor
end with a hyphen, each of at most 63 characters; a `<node id>` of up to 255 letters, digits, hyphens,
underscores and dots, excluding `.` and `..`; a `<namespace id>` of 64 and a `<key id>` of 16 lowercase
hexadecimal digits; a `<writer>` of 16 lowercase hexadecimal digits, drawn at random when the writer starts;
a `<feature>` of 1 to 63 lowercase letters, digits and hyphens; a cleanup name of the due time in milliseconds,
20 decimal digits wide, a hyphen and 12 lowercase hexadecimal digits. Every number in a name is below 2^64.
A name that does not fit is not recognised.

Four kinds of objects are not below a tenant's directory:

- Hostname claims: a request arrives with a hostname before any tenant is known.
- Namespace registrations: some readers have only a namespace id, for example the node that took over a shard
  and must wake its alarms.
- Credentials: nodes never read them, and a directory of their own lets the store's access policy say so.
- Tenant-id registrations: they outlive the tenant, which is what keeps the id from being used again.

All names are built and parsed in one module (`common/state/keys`). Until the format number of 0.7.0 is stamped
they may still change there, for example if the fill test shows that a flat directory with millions of entries
needs a fan-out level.

### 4.1 Tenant manifests and content

These JSON objects have numeric `format` 1 for this encoding. A 64-bit integer in a manifest is a decimal
string without padding. A sequence in a key still has 20 digits. A 32-bit integer is a JSON number. Maps
are objects ordered by name, routes are sorted by host then path, and a missing optional value is written
as `null`. Each field occurs once.

| Record | Fields |
| --- | --- |
| Manifest | `format`, `tenantId`, `revision`, `writer` (16 lowercase hex digits), `computation` (32 lowercase hex digits), `generation`, `createdAtUnixMs`, `updatedAtUnixMs`, `status`, optional `note`, `quotas`, `defaultLimits`, optional `outbound`, `privateNetwork`, optional `deletion` progress object, `hostnames`, `workers`, `databases` |
| Quotas (64-bit) | `workers`, `versionsPerWorker`, `packageBytes`, `assetFiles`, `assetBytes`, `secrets`, `secretBytes`, `hostnames`, `logLinesPerSecond`, `logBufferBytes`, `maxWorkerCpuMs`, `maxWorkerMemoryMiB`, `durableObjectNamespaces`, `durableObjectBytes` |
| Limits (32-bit) and outbound | Limits have `cpuMs`, `memoryMiB`, `subrequests`, `d1Queries`. Outbound has `worker`, `entrypoint`, `params` (an object) |
| Hostname by name | `number` (nonempty string without NUL), `sequence` (positive 64-bit), including pending attempts |
| Worker by name | Optional `active` (`versionId`, `definitionHash`, `limits`), `versions` by label (`definitionHash`, `uploadedRevision`), `routes` (list of `host`, `pathPrefix`), `secrets` by name, `namespaces` by class |
| Sealed secret | `keyFingerprint` (first 12 hex digits of SHA-256 of `coworkerd-secrets-key` followed by the key), `nonce`, `ciphertext`, `setAtUnixMs`. AES-256-GCM authenticates `tenantId/worker/name`. The 12-byte nonce and the ciphertext with its 16-byte tag are base64 strings |
| Class or database by name | `id`, `createdRevision`, `status`, `shards` (32-bit). A database also has `restore`, non-null exactly while restoring |
| Restore | `sourceNamespaceId`, `requested` (signed Unix milliseconds or a bookmark), `resolved` (position). Both positions have `objectId`, `database` (32-bit), `through`, `checksum` |
| Definition | `format`, `workerId` (tenant id and Worker name joined by a slash), `versionId`, `compatibilityDate`, `compatibilityFlags`, `mainModule`, `package` (directory hash), `bindings`, `variables`, `assets`, `assetsNotFoundHandling`, `assetsRunWorkerFirst`, `assetsRunWorkerFirstRules`, `secrets` (names), `durableObjects`, `declaredClasses`, `deletedClasses`, `renamedClasses`, optional 32-bit `subrequestLimit` |
| Definition lists | Bindings have `name`, `workerId`, `entrypoint`, `assets`. Variables have `name`, `type`, `value`. Durable Object bindings have `binding`, `className`, `database`. Renames have `from`, `to` in migration order. Other lists sort by name or value |
| Package | `format`, `directory` with `modules` sorted by `name` (`bytes`, `name`, `sha256`, `type`) and, when present, `assets` sorted by `path` (`bytes`, `contentType`, `path`, `sha256`). Byte counts are unsigned decimal integers written as JSON numbers. A single file also uses a package |

The tenant and its namespaces are either `active` or `deleting`. A database may also be `restoring`.
Namespace ids are unique across the tenant's classes and databases. In 0.7 each has exactly 1,024 shards.
A different count requires a must-understand feature (see `durable-data-format.md`, sections 6 and 9).
Creation and upload revisions are positive and no later than the manifest revision. A restore points
to a different source namespace. Its resolved commit is positive. A requested bookmark must match
the resolved object, database, commit and checksum exactly.

Worker names, version labels and service or asset binding names consist of letters, digits, hyphens,
underscores and dots. Empty names, `.` and `..` are invalid. An active pointer names a retained label
with the same definition hash. A definition belongs to a single Worker and label. Binding, variable and
secret names in a definition are distinct across all three groups, including Durable Object bindings.
Variable, secret and Durable Object binding names match `[A-Za-z_$][A-Za-z_$0-9]*`.

Writers use compact UTF-8 JSON. The complete manifest allows 72 nested objects or arrays including
the root, leaving 71 for `deletion` and 70 for `outbound.params`. Both objects reject duplicate member
names and NUL in names. A reader hashes the original definition and directory bytes, so equivalent JSON
escapes can have different hashes. All fields of these objects must be understood. Directory strings
exclude NUL. Modules and static files are raw bytes. Upload limits apply when creating a package.
Lowering an asset limit leaves retained packages readable. Directory counts must round-trip through the
JSON reader's binary64 numbers exactly. The reader rejects a count that would round to a different integer
and an asset total that would overflow 64 bits.

The sealed byte quota counts nonce, ciphertext and tag before base64. Each decoded text field holds
at most 536,870,910 bytes. The base64 encoder has a signed 32-bit length. Its output must also fit one
text field. With a 16-byte tag and four characters per group of up to three bytes, this allows at most
402,653,165 plaintext bytes per value before applying quotas.

Each array and map must fit a single list in the JSON decoder. Writers allow at most 178,956,969
items per array and 268,435,454 entries per map, including room for a list tag and a far pointer landing pad.
The manifest limit counts every encoded byte, including JSON quoting and base64 expansion.
Writers can reserve space below that limit for required edits such as marking
a tenant for deletion. Readers need a byte budget large enough for every retained revision, even after
the write limit falls. Both budgets default to 8 MiB.

## 5. Reading

1. A tenant's state is the manifest with the largest revision in the tenant's manifest directory. `current` is a
   hint to it. A reader reads the revision the hint gives and then lists the names after it, to the end of the
   listing (normally one request). With nothing after it, what the reader holds is the tenant's state. Otherwise
   it reads the largest revision listed and lists again after that one. When the hint is absent or names a
   revision that does not exist, the reader starts from a listing of the whole directory. The listing comes
   after the read, and a reader never takes a revision for the latest because the next number is absent: old
   revisions are pruned, and a number below the kept ones can be created again by a writer that was late
   (section 6.1). Only a revision that is still the latest after it was read is certain to be the one committed
   under its number.
2. A tenant with a deleted mark has no state, whatever its directory still holds. A reader looks for the mark
   after the listing that ended its read of rule 1 as well: the mark is created before the tenant's directory is
   removed (section 6.3), so a listing that found nothing because the directory was going is followed by a look
   that finds the mark.
3. A hostname belongs to a tenant when both hold: the claim with the largest sequence names that tenant and a
   claim number, and that tenant's current manifest lists the hostname with the same claim number. Otherwise the
   hostname has no owner. A node decides ownership from the claim, never from a manifest's listing alone. A
   checked ownership stays valid for as long as that tenant's manifest keeps listing the pair, because ownership
   only changes after the owner itself removed it (section 6.2). The claim with the largest sequence is found by
   listing the names after the sequence the hostname's `current` gives, to the end of the listing, or the whole
   directory when that hint is absent or names a sequence that does not exist, and never by reading one sequence
   after another from the first. Claims are never removed (section 6.2), so a claim that was read is the one
   created under its sequence. The name `current` is not a sequence.
4. A namespace exists when it has a registration and no deleted mark. A registration never changes.
5. A version's identity is the hash of its definition. Whoever reads a definition, a package directory or a
   module checks its hash.
6. A reader that meets a `format` number it does not know, or a registered must-understand feature it does not
   know, stops (section 11). Unknown fields are ignored by programs that only read.
7. A prefix below `do/` without a registration is garbage and is removed by a sweep that runs rarely and only
   touches what is old enough.

## 6. Writing

### 6.1 One tenant

The control plane reads the tenant when a request needs it; it keeps no copy of all tenants. A change is one new
manifest revision:

1. Before: upload the code and the version definitions the revision refers to; create the registrations of new
   namespaces (created once). Confirm that every hash the revision refers to exists below this tenant's own
   directory; an object that the revision the change is computed from does not refer to, and that is older than
   half the sweep's age by the store's clock, is uploaded again first, and a registration the writer created
   that long ago is left alone and another one is created. Repeat preparation if half that age elapses before
   the first create request. A new namespace id belongs to one proposed revision. Read the base before
   registering it and allocate a new id if a different base requires a new introduction.
2. Commit: create revision "last plus one" only if absent. The create of the next revision commits the
   entire change. Each computation carries the writer's value of section 7.1 and a fresh random 128-bit
   value so the writer can recognise its own bytes. If the reply is lost, the writer reads the revision
   back. A retry of an unresolved create uses the same bytes. If the store rejects the retry because
   the revision exists, the writer reads it back and applies the checks below. The original create may
   have succeeded. An absent revision or an inconclusive read leaves the attempt unresolved.

   After a successful create or a read-back that finds the revision, even with different bytes, the writer
   checks its position before computing anything again. It lists names strictly after the attempted revision
   to the end or until it sees a second name. It then checks for the tenant's permanent deleted mark.
   If present, the request fails and the writer publishes nothing further for this change.

   With two or more successors, the original revision may already have been pruned and its number reused.
   The writer reports the outcome as uncertain, leaves the revision in place and neither recomputes the
   change nor proceeds to step 3. With at most one successor, a successful create or matching bytes confirm
   the change. Only in that retained range do different bytes prove another writer won. On a proven conflict
   the writer reads the latest revision and computes again.
3. After: look again for every object and registration that the revision the change was computed from does not
   refer to. An object that is missing is uploaded again. Require a matching live registration for each new
   namespace. On a missing, mismatched or marked registration, remove only that mapping in a further revision
   and fail the request. An uncertain read cannot prove absence or success. Then create the claims
   of hostnames this revision added (section 6.2); write `current`; append a change-list entry. Only then is the
   request answered as done.

What an interrupted change leaves behind, and who deals with it:

| Interrupted after | Left behind | Who removes it |
| --- | --- | --- |
| Code or definitions uploaded | Unreferenced content | The sweep reports it when old enough and leaves it in place |
| A namespace registered | A registration nobody refers to, with no data below it | The sweep, when old enough, by the flow of section 9 |
| The revision committed, a claim not yet created | A listed hostname without its claim; it is not routed | The tenant's next write completes or removes it |
| The revision committed, no change-list entry | Nodes do not know yet | The caller's retry; the nodes' periodic recheck |
| A late create below the kept revisions | A revision no reader takes | The next pruning |
| The revision committed, a new registration missing, mismatched or marked | An unusable namespace | Step 3 removes the entry. The next sweep reports any remaining reference |
| The writer found two or more names after the attempted revision | Uncertain outcome, possibly a committed change without claims, `current` or a change-list entry | The caller checks the current state. The tenant's next write and the nodes' periodic recheck repair omissions |

Several control planes that change one tenant meet in one place only: that tenant's next revision. Changes of
different tenants meet only on a hostname's next claim (section 6.2). Each control plane writes its own
change-list sequence.

Old revisions are pruned one after another from the smallest number upward, each only after the one below it is
gone, and never the latest two. A pruning also removes whatever else lies below the revisions it keeps, which
can be a revision that a late writer created there. The two rules above rest on one fact: the latest revision
and the one before it are never removed, so each of those two numbers was created once, by a writer that
computed from the latest revision of its time; a late create can succeed only below both, where its writer finds
two or more names after its own.

In 0.7.0 the sweep reports old code, definitions, packages and assets that the latest revision does not
reference. It never deletes these content objects. They continue to occupy storage. A later version that
lets the sweep delete content objects that no revision references must first register this rule as a
must-understand feature for every writer (section 11). Deleting a tenant still removes its directory
(section 6.3).

Before marking an orphan registration of a live tenant, the sweep observes the registration, reads the
tenant's current revision and waits for a later revision. This settles the slot in which the id could first
appear. Without that evidence the sweep defers removal, so a quiet tenant can retain empty registrations.
For a deleted tenant, its permanent deletion mark substitutes for the later revision, even if no manifest remains.
In both cases the sweep checks, in order, that the registration is older than the sweep age by the store's
clock, that its data prefix is empty and that no retained revision refers to it. If too much time passes on
its monotonic clock it repeats the checks. It sends the mark once and follows section 9. The sweep reports
references to missing, mismatched or marked registrations and to missing content. Nodes name affected
versions and do not run them.

A program that rewrites whole objects (the control plane, the internal tool) refuses to write when the bucket
has a registered feature it does not know, because it would drop that feature's fields. In objects that are
addressed by hash, every new field is must-understand.

### 6.2 Hostnames

A claim is `hostnames/<hostname>/<sequence>` holding the tenant id and a random claim number. A manifest lists
each hostname with its random claim number and the intended sequence. It preserves both across unrelated
edits so that another writer can resume the attempt. The manifest comes first and the claim last.

1. To add a hostname, read the claim with the largest sequence k, then the manifest of the tenant it names (in
   this order). If that manifest lists the hostname with that claim's number and the tenant is another one,
   refuse: the hostname is taken.
2. Commit a manifest revision that lists the hostname with a new random claim number and sequence k + 1.
3. Create claim k + 1 with this tenant's id and that number, only if absent. A retry uses that same sequence
   and number. An existing claim there with both the same tenant id and number counts as success. If another
   claim won, remove the pair in a new revision only while it still carries the losing number, and answer
   that the hostname is taken. Recheck that condition on each recomputation.
4. To give a hostname up, commit a revision that no longer lists it. Nothing is deleted.
5. A helper reads the claim at the sequence in the manifest. If absent it retries the same create. If the
   claim matches, it keeps the pair. Only a different claim there permits a new attempt. The helper repeats
   step 1 and, before step 3, replaces the pending pair in a new revision with a fresh random number and the
   new sequence. If another tenant owns the hostname, it removes only the pending pair. It checks the exact
   pair again on each revision conflict. A removed number is never listed again.
6. A manifest lists a hostname at most once, and adding a hostname the tenant already holds changes nothing. The
   default hostname itself cannot be claimed.

Ownership follows section 5, rule 3. A delayed claim whose pair has been removed grants no ownership.
Claims need no cleanup.

### 6.3 Tenants

The registration and deleted mark are JSON objects. The id in the body must match the key. Times are
unsigned 64-bit Unix milliseconds in decimal strings. They record the start of the request that wrote
the record, so they need not be in commit order and never decide which writer won.

| Record | Required field | Value |
| --- | --- | --- |
| Both | `format` | JSON integer token `1` (record version) |
| Both | `tenantId` | String, one label as in section 8 |
| Registration | `createdUnixMs` | Start of the request that reserved the id |
| Deleted mark | `deletedUnixMs` | Start of the request that wrote the permanent mark |

- Creating a tenant starts with creating `tenant-ids/<id>` only if absent. If it exists: with a deleted mark the
  id was used and the request is refused; without one the tenant exists, and a caller that gave the id itself
  gets "already exists", so a lost answer can be sent again. A registration with neither a mark nor a manifest
  is a create that stopped half-way: the next create with that id goes on and writes revision 1, and whoever
  creates revision 1 is the creator.
- To delete a tenant, a revision marks it as deleting and it stops serving. For a registration without a
  manifest, deletion competes for revision 1 with an empty tenant already marked as deleting. If a creator
  wins, deletion marks the latest revision instead. The control plane deletes each namespace (section 9)
  and then removes the tenant's credentials.
  `tenant-ids/<id>.deleted` is created; its directory is removed. The registration and the mark stay. Each step
  can be repeated after an interruption. The mark takes effect immediately.
- Deletion revisits permanently marked tenant ids and removes late tenant and credential objects. It also
  checks namespace registrations by tenant id, even when no manifest remains. For each matching namespace
  with a deletion mark, stored data or unfinished uploads, it resumes section 9 at step 2. The permanent
  tenant mark replaces the manifest edits in steps 1 and 5. Unmarked registrations with no data or
  unfinished uploads still follow the orphan checks in section 6.1. Physical cleanup converges after
  the last outstanding write arrives.

## 7. How nodes learn of changes

### 7.1 The change list

`cluster/changes/<writer>/<sequence>` is a hint. An entry names the tenants that reached a new revision, the
namespaces that were deleted and the hostnames that gained a claim. Each writer has its own sequence; a writer
that starts takes a new `<writer>` value.

- A node follows every writer's sequence by name and finds new writers by listing `cluster/changes/` from time
  to time. For a tenant it has loaded it reads the new revision; others it ignores. A writer found by that
  listing is read from its first kept entry, and the listing also shows a node when entries it waited for are
  gone.
- A node that fell behind entries already removed rechecks every tenant it has loaded and continues from the
  newest entries. A node that starts does not read history.
- A tenant that is being loaded for the first time counts as loaded: an entry that names it during the load
  makes the node read its latest revision again when the load ends, so a change made during the load is not
  missed.
- An entry that names a hostname makes a node forget what it had checked or cached for that hostname, whether
  that was an owner or none.
- Every loaded tenant is rechecked periodically, so a lost entry delays a change and never keeps it away.
- A node reports how far it has read; "the deployment is active on every node" is read from that.

Removing the whole change list leaves the cluster correct and only slower to notice changes, so its form is not
part of the fixed format.

### 7.2 Loading on demand

A node holds the tenants it serves, not all tenants.

- Finding the tenant of a request: the request's hostname is first put into the form of section 4 (lowercase,
  without a port or a trailing dot), and one that does not fit has no owner. On the default hostname the first
  path segment is the tenant id; on any other hostname the claim decides (section 5). Then the node reads that
  tenant's manifest, definitions and code. The result is cached; so is "not found", with an expiry. The cache is
  bounded.
- A tenant whose objects the node owns is not evicted.
- Reads caused by names that do not exist are bounded per node: beyond the bound the node answers without
  reading the store.
- Routes: a tenant's routes are on hostnames it holds, or on the default hostname below its own id. So a route
  is decided by looking at one tenant, and there is no global route table. Routes outside this rule exist only
  in the system tenant `default`, which every node keeps loaded and which only the internal tool writes. When
  nobody holds a request's hostname, only the tenant named by the first path segment and the system tenant are
  consulted. A system route and a tenant route that match a request equally go to the system tenant.
- A tenant whose outbound policy is a Worker of another tenant: the node loads both, and recomputes the first
  when the second changes.
- While the store cannot be reached, loaded tenants keep serving and others are refused with a named error.

## 8. Identities

| Identity | Comes from | Used again? |
| --- | --- | --- |
| Tenant id | Given by the caller, or generated | Never |
| Tenant note (optional) | The platform | Not unique, never used for lookup |
| Worker name | The user, unique in the tenant | After deletion, in the same tenant |
| Version label | The user | Yes; the identity is the definition's hash |
| Namespace id | Generated at random by the control plane, also for a restore target | Never |
| Database name | The user; it points to a namespace id | After its deletion completed |
| Key id | Generated at random | Never |

A tenant id is one DNS label: lowercase letters, digits and hyphens, at most 63 characters, not starting or
ending with a hyphen, so that it fits in a hostname and in a path. `default` is reserved for the system tenant.
The base knows no tenant names: a name is at most a note in the tenant's record, and uniqueness or lookup by
name is the platform's business. Paths, namespace registrations, credentials and usage records carry tenant
ids. The hash of a version definition covers "tenant id / Worker name".

## 9. Namespaces

A namespace is the home of one Durable Object class or one database. `namespaces/<namespace id>` is created
before the manifest revision that first refers to it and never changes: namespace id, tenant id, kind (class or
database), number of shards, creation time. Names are in the manifest, because they can change. A manifest names
only namespaces whose registration carries its own tenant's id: the control plane checks that when it commits,
and a node when it confirms the registration (step 3 below). The source of a restore is a database of the same
tenant.

Deleting a class, a database or a tenant uses one flow:

1. A manifest revision marks it as being deleted. From this revision on it takes no request.
2. `namespaces/<namespace id>.deleted` is created, and a change-list entry names it.
3. Nodes that see it stop serving and let their shards go. Before a node creates a term for a shard it confirms
   that the namespace is registered and has no deleted mark, and it confirms again after the create and does not
   open the term when the mark is there; so once the mark exists no new term is opened.
4. The control plane removes everything below `do/<namespace id>/` and abandons unfinished multipart uploads
   there.
5. A manifest revision removes the entry. The name can be used again and the quota is returned.
6. The registration and the mark are kept for a time, longer than a node can go on without seeing the mark (its
   recheck period, a partner's wait before it uploads, and its lease); before they are removed, late objects are
   removed once more.

Restoring a database to a point in time writes into a new namespace. The control plane draws the id, creates the
registration and commits a manifest revision that holds the target's entry marked as restoring; only then is
data written below the new namespace. The entry records what was asked for (the source database's namespace id
and the point in time or the bookmark) and the position that resolved to. A repeated request that asks for the
same finds that entry and goes on with the same id; one that asks for something else under that name is refused
while the entry is there. Nodes do not serve an entry marked as restoring; a later revision removes the mark
when the copy is complete, and a restore that is given up is removed by the flow above.

0.7.0 purges at once. A waiting time before step 4 is policy and is not offered in 0.7.0; the marks carry their
times, so offering it later changes no object.

## 10. Credentials and secrets

- One key is one object `credentials/<tenant id>/<key id>`: scope, the hash of the secret part, a description,
  creation and expiry times. The secret itself is not stored. A token is `cwk_<tenant id>_<key id>_<secret>`,
  the secret being 64 lowercase hexadecimal digits; a tenant id holds no underscore, so the parts cannot be
  mistaken. Verifying it reads the key's object and looks for its revoked mark, and lists nothing.
- Revoking creates `<key id>.revoked`; the key's object is not changed.
- Only the control plane reads and writes below `credentials/`; a node's identity has no access to it. The
  administrator's credentials stay in configuration.
- A Worker's secrets stay sealed inside the tenant's manifest. Each secret records the fingerprint of the key
  that sealed it, and the seal is bound to "tenant id / Worker name / secret name". A node may hold several keys,
  which lets a later version change keys without stopping; the tool for that is not in 0.7.0.
- A manifest has a size limit, and the quotas (secrets by total bytes, next to their count; versions; routes)
  keep a tenant below it.

The key and its revocation are JSON objects. Each listed field is required on the indicated object.

| Object | Field | Value |
| --- | --- | --- |
| Both | `format` | JSON number `1` (record version) |
| Both | `tenantId`, `keyId` | Strings matching the two ids in the name |
| Key | `scope` | The string `tenant:<tenant id>` for that tenant |
| Key | `secretHash` | SHA-256 of the 64 ASCII hex digits of the secret, as 64 lowercase hexadecimal digits |
| Key | `description` | UTF-8 string, possibly empty |
| Key | `createdUnixMs`, `expiresUnixMs` | Creation and expiry in Unix milliseconds. Zero expiry means no expiry. Otherwise expiry is later than creation and the key is invalid at and after expiry |
| Revocation | `revokedUnixMs` | Time of the first revocation in Unix milliseconds. The mark takes effect by its presence |

Times are decimal strings representing unsigned 64-bit integers. A credential is usable only while its tenant
is active. A delayed create after deletion grants no access. Section 6.3 covers removal of late objects.

## 11. The marker, the cluster id, features

- `cluster/bucket` is created once when a cluster's bucket is set up: the format number and a random cluster
  id. The same marker covers object data. Setting up refuses a bucket that already holds anything below
  `cluster/`.
- A node records the cluster id in its data directory when it first joins and compares it at every start; it
  also writes it into its membership record, and peers compare it when they connect. A mismatch stops the node.
  This guards against a wrong bucket and against local database files of another cluster.
- A node id belongs to one data directory, and a data directory does not go back in time: what a node flushed
  stays flushed. The format assumes this of a node's disk, as every log kept on several machines does, and it is
  why the answer of a partner counts (durable-data-format.md, section 6.3). A check catches the plain mistakes.
  A node writes each registration of its membership into its data directory before it makes it, and at every
  start compares the directory with the newest registration the bucket holds for its id; registrations are not
  removed by time, only by a later one of the same node or after the id was retired (section 12). A node whose
  directory does not know that registration does not start: its disk was replaced or put back from an older
  copy. It comes back with the directory it had, or under a new id after the old one was retired. The check does
  not see a copy made since the node last started, a directory that lost single files, or two directories made
  from one. So a data directory is moved, and never copied or put back from a copy.
- Every program checks the marker at start and periodically while it runs, and stops when the marker is absent,
  changed, of a format it does not know, or when one of the markers of 0.6 (`cluster/format/1`,
  `cluster/format/do-root-1`) appears. In the same rounds it reads the registered features and stops on a
  must-understand feature it does not know.
- A feature is one object `cluster/features/<feature>`, created once, of one of two kinds: may-ignore or
  must-understand. A member states in its membership record which features it knows; a feature is registered
  only when every member knows it. The control plane and the internal tool are members in this sense. A new
  field is written only after its feature has been registered for longer than one such round, so that every
  running member has read it.
- Reserved for later features, both must-understand: a namespace's registration naming another bucket for its
  data, and a jurisdiction.

Both objects are JSON. The marker and every feature use the same format number.

| Object | Field | Value |
| --- | --- | --- |
| Both | `format` | The bucket format number as a decimal integer from 0 through 2^64 − 1 |
| `cluster/bucket` | `clusterId` | 16 random bytes written as 32 lowercase hexadecimal digits |
| `cluster/features/<feature>` | `name` | The feature name from the key, in the form of section 4 |
| `cluster/features/<feature>` | `kind` | `may-ignore` or `must-understand` |

Each listed field is required exactly once. Readers ignore unknown fields, even repeated ones. The marker
and feature readers accept up to 128 nested objects and arrays including the outer object. Ordinary traffic
reaches this bound when a future extension nests 127 containers inside one of these otherwise flat records.
Every setup draws exactly 16 bytes. The format number changes only by a format decision, so traffic cannot
exhaust it.

Setup needs a fresh bucket reserved for setup writers. Before checking for an empty prefix, exclude other
writers (including old programs) and drain any writes already sent. Keep them excluded until outstanding
setup requests are settled, even if the caller disconnects. Competing initializers may race for the single
marker. Check the entire prefix under that exclusion and refuse any intervening entry before dispatch.
A conditional create by itself cannot exclude a concurrent write to a different key. Without this isolation
do not attempt setup. A legacy marker found after setup stops the cluster. Neither marker is deleted.

Register features in a maintenance window that excludes membership and capability changes, including joins
and rollbacks. The tool checks the complete current membership under this exclusion before dispatch. Include
the control plane and the tool even before the first node joins. If the bucket, members or their advertised
features changed since the check, start again. The exclusion must survive process loss and cancellation until
the conditional create has a definitive outcome or an immutable winner occupies the key. An empty read
after a lost reply does not settle a late create. Without that guarantee refuse registration.

Install readers first. After registration, a writer can count from the time it first confirmed that exact
registration in this bucket, using its monotonic clock. Without that evidence it waits. The first new field
must wait until strictly more than one check round has elapsed. A required feature rules out rolling back to
a reader that lacks it. Readers keep reading earlier files (durable-data-format.md, section 9.4). A field
in a hash-addressed object requires a must-understand registration even if the writer knows an optional
feature by that name. An unrelated optional registration does not prevent reading an unchanged object.

## 12. What nodes write about themselves

Heartbeats, drain and restart marks, suspicion records, status summaries, alarm locators and usage are written
by nodes and kept for a limited time. A node's membership record is written by the node as well and stays until
a later registration of the same node replaces it or its id is retired (rule 2 below; section 11). They are not
part of the fixed format; when their form changes, readers accept both forms for the retention time (at most 31
days, for usage). Three rules hold:

1. Each object is bounded and does not grow without limit with the number of tenants.
2. A node that leaves for good, or that an operator declares lost, gets `cluster/retired-nodes/<node id>`,
   created once: the node id, the time, the reason and who asked. A retired id cannot register again, a member
   with a retired id is ignored, and a node that finds its own id retired stops for good. Only after that record
   exists are the node's membership record and its `nodes/<node id>/durable-usage` removed; this order makes a
   late delete harmless. Hourly usage objects stay for their retention time. Before permanent departure the
   node closes partner append admission across restarts, settles admitted appends and uploads all it holds
   before retirement (durable-data-format.md, section 6.4). An operator can retire an unreachable node only
   after preventing further activity under that id and waiting out its membership leases (section 6.4
   of the same document). A node checks retirement after registration and before using a new epoch.
3. A tenant id, a namespace id and a node id in these objects are the identifiers of sections 8 and 9.

## 13. What is policy

These can change without touching existing objects: how often a node reads the change list and rechecks its
tenants; how long change-list entries are kept and how many changes one entry carries; how many old manifest
revisions are kept, above the latest two and in the order section 6.1 gives; cache sizes and whether loaded
manifests are also kept on local disk; how often the sweep runs and how old an unreferenced object must be; how
long the registration of a deleted namespace is kept; a waiting time before purging; whether the id of a deleted
tenant is ever released (0.7.0: never; if a later version offers it, the registration is removed first and the
deleted mark after it); every quota and limit.

For unreferenced content, the sweep interval and age threshold govern reporting. No policy value enables
deletion. A delayed delete can arrive after a writer references the object again, so the rule requires a
must-understand feature for every writer (sections 6.1 and 11).
