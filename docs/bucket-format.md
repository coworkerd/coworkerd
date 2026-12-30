# The bucket format: desired state, and what both halves share

This document states every name the control plane and the nodes use in the bucket for desired state, what each
object holds, and the rules for reading and writing them. Object data (everything below `do/`) is in
[durable-data-format.md](durable-data-format.md). The two documents together are the format of 0.7: a name or a
field that is not in them is not part of the format.

Status: the format of 0.7.2 to 0.7.17. It replaces the layout of 0.6 (`cluster/tenants/`, the credentials table, the shared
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

A listing made after a create returned contains that object.

## 3. Principles

1. No object grows with the number of tenants. One object holds one tenant, one hostname, one namespace or one
   key.
2. A request is served by reading objects by name and, where a hint says where the latest of a sequence lies, by
   listing the names after it (section 5). A reader without a usable hint lists the one directory of that
   sequence. Other listings of whole directories are for administration and repair, and are paged.
3. Facts are created, never changed: either a sequence of revisions (each created as "the last plus one") or a
   record created once. Order and uniqueness come from the store's create-if-absent.
4. Never reuse tenant ids, namespace ids, key ids within a tenant or retired node ids.
5. A hint is never the truth. Where a hint and a fact disagree, the fact holds, and every hint may be missing.
6. What belongs to a tenant is below its own directory, so deleting a tenant is deleting a directory. The four
   exceptions are in section 4.

## 4. Layout

The [cluster state table](cluster-state.md#2-the-layout-and-who-writes-it) also lists membership,
alarm discovery and temporary probes. See the [database layout](durable-data-format.md#2-layout)
for object data and ownership. In these layouts `<name:n>` denotes n lowercase hexadecimal digits
and `<name:n decimal>` denotes n decimal digits, padded on the left with zeros.
The short names `<node>`, `<tenant>`, `<namespace>` and `<key>` stand for their respective ids.
A control plane or tool `<id>` has the node id spelling with a limit of 128 characters.

```bucket-keys
cluster/bucket                                                     the bucket's marker, created once (section 11)
cluster/features/<feature>                                         a registered feature, created once (section 11)
cluster/changes/<writer>/<sequence:10 decimal>                     retained change notice (section 7.1)
cluster/changes/pending/tenants/<tenant>/manifest/<revision:10 decimal>  manifest intent (section 7.1)
cluster/changes/pending/hostnames/<hostname>/<sequence:10 decimal>  hostname intent (section 7.1)
cluster/changes/pending/namespaces/<namespace>.deleted  namespace deletion intent (section 7.1)
cluster/cleanup/<due:16>-<random:12>                               reserved for deferred cleanup orders
cluster/retired-nodes/<node>                                       a node id that must not come back, created once (section 12)

tenant-ids/<tenant>                                                a tenant id's registration, created once
tenant-ids/<tenant>.deleted                                        the mark of a deleted tenant, created once
hostnames/<hostname>/<sequence:10 decimal>                         a hostname claim, created once
hostnames/<hostname>/current                                       hint: the latest sequence

tenants/<tenant>/manifest/<revision:10 decimal>                    the tenant's manifest, a sequence of revisions
tenants/<tenant>/definitions/<hash>                                a version definition
tenants/<tenant>/packages/<hash>                                   the directory of a code package
tenants/<tenant>/modules/<hash>                                    a module or a static file

credentials/<tenant>/<key>                                         one API key
credentials/<tenant>/<key>.revoked                                 its revocation, created once

namespaces/<namespace>                                             a namespace's registration, created once
namespaces/<namespace>.deleted                                     the mark of a deleted namespace, created once

members/control-plane-<id>                                         control plane address and capabilities
members/tool-<id>                                                  reserved for a participating tool

nodes/<node>/durable-usage                                         latest local Durable Object bytes by tenant (section 12)
nodes/<node>/usage-rows/<tenant>/<hour>/<revision:10 decimal>      absolute counts for one node, tenant and UTC hour
nodes/<node>/usage-retention/<hour>                                create-only usage cutoff, ordered by UTC hour (section 12)
```

Manifest and usage-row revisions, claim and change sequences and node epochs start at 1.
Use exactly ten decimal digits with leading zeros in keys, so byte order is numeric order.
For example, the claim after `0000000009` is `0000000010`. The last is `9999999999`.
Refuse a value outside the range and report exhaustion in the state of the node or control
plane that would write it. Before an ordinary edit, leave one further revision to mark
the tenant deleting and two per namespace in the proposed manifest to mark and release
each one. A refusal leaves the manifest unchanged. The administrator sees manifest
and hostname exhaustion in `storage.lastCounterError` on `/v1/status`. A node reports
usage-row exhaustion in `usage.lastCounterError` and epoch exhaustion in its membership error.
Change writers can start another sequence (section 7.1).

A time in a key uses 16 lowercase hexadecimal digits of Unix milliseconds. A usage hour
is a UTC accounting period such as `2026-01-02T03`. The process id and round in a probe
are unpadded decimal numbers. The random run id has 12 lowercase hexadecimal digits.
See [the database layout](durable-data-format.md#2-layout) for object data.

A `<hash>` is the SHA-256 of the object's bytes in
lowercase hexadecimal. Every object is JSON with a `format` number unless stated otherwise.
Registrations of node epochs, heartbeats, control plane and tool member records,
state summaries and durable usage estimates have no `format` field (section 12).
A suspects record is a bare map of tenant ids. The drain marker has an empty body.
The objects under `tenants/<tenant id>/modules/` are raw module or asset bytes, without a wrapper.
Definitions and package directories are JSON. Verify the digest of the bytes as stored, then
validate their fields. Equivalent JSON escapes can give different hashes. A reader need not
reproduce the writer's spelling and must accept either valid spelling under its own hash.

In embedded application JSON such as outbound parameters, a numeric literal denotes a finite
binary64 value. A rewrite preserves that value. Use a string when additional decimal precision
matters. Compare a numeric `format` by its exact decimal value before rounding.
A record that specifies an integer token requires that spelling (sections 6.3, 9 and 11).
A byte count, quota, sequence or other integer field must be exact. Reject a value that
would round before checking a limit.

Only a name with no further slash after `members/` can identify a control plane or tool.
For example, `members/tool-a` is reserved even though tools publish no such record in 0.7.0.
It supplies neither a control plane address nor a node for placement.
An epoch under `members/tool-a/epochs/` belongs to the node `tool-a`.

The other parts of a name have a fixed form as well: a `<tenant id>` as in section 8; a `<hostname>` in
lowercase, at most 253 characters, of at least two labels of letters, digits and hyphens that neither start nor
end with a hyphen, each of at most 63 characters; a `<node id>` of up to 255 letters, digits, hyphens,
underscores and dots, excluding `.` and `..`; a `<namespace id>` of 64 and a `<key id>` of 16 lowercase
hexadecimal digits; a `<writer>` of 16 lowercase hexadecimal digits, drawn at random when the writer starts;
a `<feature>` of 1 to 63 lowercase letters, digits and hyphens; a cleanup name of the due time in milliseconds,
16 lowercase hexadecimal digits wide, a hyphen and 12 lowercase hexadecimal digits. Every number in a name is below 2^64.
A name that does not fit is not recognised.

Four kinds of objects are not below a tenant's directory:

- Hostname claims: a request arrives with a hostname before any tenant is known.
- Namespace registrations: some readers have only a namespace id, for example the node that took over a shard
  and must wake its alarms.
- Credentials: nodes never read them, and a directory of their own lets the store's access policy say so.
- Tenant-id registrations: they outlive the tenant, which is what keeps the id from being used again.

Product reads and writes build and parse names in one module (`common/state/keys`).
The names in this document and the [database layout](durable-data-format.md#2-layout)
are fixed for bucket format 2. Section 11 governs later additions.

The isolated fill benchmark may build names itself. For each pull request
that changes code, the [requested CI run](../CONTRIBUTING.md#asking-for-the-hosted-run)
must compare the benchmark's names with the product builders' output for
the same inputs on the trial merge of the submitted head with its base.
An intermediate push does not trigger a run. A later head needs its own
check before merge.

Check [all six database keys](durable-data-format.md#database-keys-for-the-fill-test),
complete tenant paths and the deletion marks at indices 9 and 19. Before
any fill, including a manual one, run the comparison on the commit being
measured. A change to a product prefix alone must stop the fill before
the first write.

### 4.1 Tenant manifests and content

These JSON objects have numeric `format` 2 for this encoding. Here `2.0` and `2e0`
equal 2, while `2.00000000000000001` does not.
Check the exact value of each protocol number before conversion can round it.
For example, a namespace with `shards` equal to `1024.00000000000001`
is invalid even if conversion to binary64 would give 1024. Section 4 gives the
separate rule for numbers in embedded application JSON.
In a manifest, write `createdAtUnixMs`, `updatedAtUnixMs`, `setAtUnixMs` and non-null
`restoredAtUnixMs` as JSON integers of Unix milliseconds. A hostname sequence and
each 32-bit integer are JSON integers too. Other 64-bit integers, including manifest
revisions and commit numbers, use unpadded decimal strings. Keep the signed time or
bookmark in a restore request in the form below.

Maps are objects ordered by name,
routes are sorted by host then path, and a missing optional value is written as `null`.
Each defined field occurs once.

| Record | Fields |
| --- | --- |
| Manifest | `format`, `tenantId`, `revision`, `writer` (16 lowercase hex digits), `computation` (32 lowercase hex digits), `createdAtUnixMs`, `updatedAtUnixMs`, `status`, optional `note`, `quotas`, `defaultLimits`, optional `outbound`, `privateNetwork`, optional `deletion` progress object, `hostnames`, `workers`, `databases` |
| Quotas (64-bit) | `workers`, `versionsPerWorker`, `packageBytes`, `assetFiles`, `assetBytes`, `secrets`, `secretBytes`, `hostnames`, `logLinesPerSecond`, `logBufferBytes`, `maxWorkerCpuMs`, `maxWorkerMemoryMiB`, `durableObjectNamespaces`, `durableObjectBytes` |
| Limits (32-bit) and outbound | Limits have `cpuMs`, `memoryMiB`, `subrequests`, `d1Queries`. Outbound has `worker`, `entrypoint`, `params` (an object) |
| Hostname by name | `number` (nonempty string without NUL), `sequence` (1 to 9,999,999,999), including pending attempts |
| Worker by name | Optional `active` (`versionId`, `definitionHash`, `limits`), `versions` by label (`definitionHash`, `uploadedRevision`), `routes` (list of `host`, `pathPrefix`), `secrets` by name, `namespaces` by class |
| Sealed secret | `keyFingerprint` (first 12 hex digits of SHA-256 of `coworkerd-secrets-key` followed by the key), `nonce`, `ciphertext`, `setAtUnixMs`. AES-256-GCM authenticates `tenantId/worker/name`. The 12-byte nonce and the ciphertext with its 16-byte tag are base64 strings |
| Class or database by name | `id`, `createdRevision`, `status`, `shards` (32-bit). A database also has `restore` and `restoreReceipt`, each a Restore object or `null`, and `restoredAtUnixMs`, a JSON integer or `null` |
| Restore | `operationId` (string), `sourceNamespaceId`, `requested` (signed 64-bit Unix milliseconds as a decimal string or a bookmark), `resolved` (position). Both positions have `objectId`, `database` (32-bit), `through`, `checksum`, `imageSha256` (64 lowercase hexadecimal digits) |
| Definition | `format`, `workerId` (tenant id and Worker name joined by a slash), `versionId`, `compatibilityDate`, `compatibilityFlags`, `mainModule`, `package` (directory hash), `bindings`, `variables`, `assets`, `assetsNotFoundHandling`, `assetsRunWorkerFirst`, `assetsRunWorkerFirstRules`, `secrets` (names), `durableObjects`, `declaredClasses`, `deletedClasses`, `renamedClasses`, optional 32-bit `subrequestLimit` |
| Definition lists | Bindings have `name`, `workerId`, `entrypoint`, `assets`. Variables have `name`, `type`, `value`. Durable Object bindings have `binding`, `className`, `database`. Renames have `from`, `to` in migration order. Other lists sort by name or value |
| Package | `format`, `directory` with `modules` sorted by `name` (`bytes`, `name`, `sha256`, `type`) and, when present, `assets` sorted by `path` (`bytes`, `contentType`, `path`, `sha256`). Byte counts are unsigned decimal integers written as JSON numbers. A single file also uses a package |

The tenant and its namespaces are either `active` or `deleting`. A database may also be `restoring`.
Namespace ids are unique across the tenant's classes and databases. In 0.7 each has exactly 1,024 shards.
A different count requires a must-understand feature (see `durable-data-format.md`, sections 6 and 9).
Creation and upload revisions are positive and no later than the manifest revision. A restore points
to a different source namespace. Its resolved commit is positive. Both timestamp and bookmark
requests resolve to a position carrying the ordered image digest defined in
[the durable data format](durable-data-format.md#10-deleting-namespaces-retention-restore-to-a-point-in-time),
section 10. Both a requested bookmark and the resolved position identify a committed
image. Their database checksum has bit 63 set, even for an empty image
(durable-data-format.md, sections 7 and 8). Check this on read and write. A requested
bookmark must match the resolved object, database, commit, checksum and image digest exactly.

The destination namespace is the database entry's `id`. The source namespace for
both positions is `sourceNamespaceId`. The client supplies `operationId` as 16 to 128
ASCII letters, digits or hyphens, as in the [restore API](control-plane-api.md).
Compare ids byte for byte. On read and write, require each operation id to
be unique across all reservations and receipts in the tenant.

`operationId` is a reserved field name in every defined manifest record.
Every object the format names inside a manifest is a defined record,
including the `deletion` progress object whose fields are still unspecified.
Only the Restore object carries it. Readers and writers reject it in every
other record, including the database entry, the requested bookmark and the
resolved position, even if its value matches the id in Restore. The rule
exempts map keys, user-defined names and embedded application JSON (only
values the application supplies and the platform stores without interpreting,
such as `outbound.params`).
Using the field in another record requires a new format number.

The three fields below are required on every database entry.

| Database entry | `restore` | `restoreReceipt` | `restoredAtUnixMs` |
| --- | --- | --- | --- |
| Restoring | Restore object | `null` | `null` |
| Active after restore | `null` | Restore object | Time of the destination's first file |
| Ordinary or deleting | `null` | `null` | `null` |

Activation moves the object unchanged into the receipt in the same revision
that sets the entry active. It records the header time of the destination's
first file, in Unix milliseconds above zero, in `restoredAtUnixMs`, and later
edits keep it unchanged while the receipt remains. Readers and writers reject
every other combination, including two non-null Restore fields. Both forms count
in full against the manifest budget. A time request below `restoredAtUnixMs`
for that database is refused before timestamp selection, whatever later owners'
clocks say and whichever files are pruned (durable-data-format.md, section 10).
After a restart, match a retry against the receipt in the current active
entry, even if the restoring revision has been pruned (section 9).

Worker names, version labels and service or asset binding names consist of letters, digits, hyphens,
underscores and dots. Empty names, `.` and `..` are invalid. An active pointer names a retained label
with the same definition hash. A definition belongs to a single Worker and label. Binding, variable and
secret names in a definition are distinct across all three groups, including Durable Object bindings.
Variable, secret and Durable Object binding names match `[A-Za-z_$][A-Za-z_$0-9]*`.

Tenant details report the number of names in `workers` as `counts.workers`,
the same set the Worker quota counts ([control plane API](control-plane-api.md),
section 5). With only W named and its entry empty, the count is 1. Add a
secret, remove it while keeping W, then remove W itself. The successive
counts are 1, 1 and 0.

Writers use compact UTF-8 JSON. The complete manifest allows 72 nested objects or arrays including
the root, leaving 71 for `deletion` and 70 for `outbound.params`. Both objects reject duplicate member
names and NUL in names. A reader hashes the original definition and directory bytes, so equivalent JSON
escapes can have different hashes. All fields of these objects must be understood. Directory strings
exclude NUL. Modules and static files are raw bytes. Retained packages stay readable after a limit falls.
Every upload, including an identical upload to repair missing content, must meet all
current limits. Count versions after the upload. An identical upload adds no version
but still fails if the count exceeds the new limit. Directory counts must round-trip through the
JSON reader's binary64 numbers exactly. The reader rejects a count that would round to a different integer
and an asset total that would overflow 64 bits.

The key `hostnames/<hostname>/current` supplies the hostname. Its hint holds numeric
`format` 2 and the claim's `sequence` as a JSON integer from 1 to 9,999,999,999.

Compare the version by exact decimal value. Both `2.0` and `2e0` equal 2. Readers ignore unknown
fields even when repeated. A repeated known field, an unknown version or the old numeric `rev`
shape makes the hint unusable. As with a missing or oversized hint, list the whole directory
for that hostname under section 5. An unknown hint version never stops that read.

The sealed byte quota counts nonce, ciphertext and tag before base64. Each decoded text field holds
at most 536,870,910 bytes. The base64 encoder has a signed 32-bit length. Its output must also fit one
text field. With a 16-byte tag and four characters per group of up to three bytes, this allows at most
402,653,165 plaintext bytes per value before applying quotas.

Each array and map must fit a single list in the JSON decoder. Writers allow at most 178,956,969
items per array and 268,435,454 entries per map, including room for a list tag and a far pointer landing pad.
The manifest limit counts every encoded byte, including JSON quoting and base64 expansion.
On every attempt to write an active revision for an ordinary tenant,
including creation, retries and tool writes, encode the candidate and
measure its first `deleting` successor as well. For that measurement,
use the next revision number, including any extra digit, set the status
to `deleting`, clear the hostnames and keep the other fields, including
any existing `deletion` object. Apply the write limit to both encodings
except for the removal after purge below, which uses the read budget.
An exact fit succeeds. If either exceeds the applicable limit, refuse the edit
before publication with `413 MANIFEST_TOO_LARGE`. Report the required
size and the limit. The previous revision stays usable.

For example, revision 8 fits and its deletion at 9 takes exactly 8,192
bytes under an 8,192-byte limit. Another writer wins revision 8. On
retry the candidate still fits at 9, but its deletion at 10 requires
8,193 bytes. Refuse the retry and leave the winner unchanged.

Readers need a byte budget large enough for every retained revision,
even after the write limit falls. Both budgets default to 8 MiB.
Deletion must remain possible without operator intervention even for
an existing manifest at the limit or after a limit reduction.

Publish the first `deleting` successor described above when it fits the
read budget, even if a lowered write limit would refuse it. Preserve the
note and all other retained fields. After purge, section 9 step 5 uses
the read budget even in an active tenant. Remove the entry for the verified
namespace id and update the revision identity. Preserve every other field.
This shrinks the manifest and leaves room within the read budget for an
active tenant's first `deleting` successor. Version and route counts on the
tenant mark and these removals stay unchanged and may exceed reduced limits.
Step 1 in an active tenant and all other ordinary edits still use the
current write and count limits. Never lower a reader's budget below any
past write limit.

If a mark would exceed the read budget, return `413 MANIFEST_TOO_LARGE`
with its encoded size and the read budget. Keep the previous revision
usable. A revision written under the rules above cannot cause this
refusal with a correctly configured read budget.

## 5. Reading

1. A tenant's state is the manifest with the largest revision in the tenant's manifest directory.
   List the directory to the end, read the largest revision and list again after its name.
   Follow any larger revision the same way. If pruning removed the selected revision,
   list the directory afresh. The final listing comes
   after the read, and a reader never takes a revision for the latest because the next number is absent: old
   revisions are pruned, and a number below the kept ones can be created again by a writer that was late
   (section 6.1). Only a revision that is still the latest after it was read is certain to be the one committed
   under its number.

   The manifest read budget (section 4.1, default 8 MiB) applies separately to each
   revision. An object exactly at the limit fits. If a revision exceeds the budget,
   stop reading its bytes and still list after its
   number. Follow a higher revision as above. If none follows and the tenant is live,
   report the size failure. Apply the same test to each later candidate. An unreadable
   latest revision never permits using an older one.
   Once the final listing and deletion check establish an oversized live head,
   stop serving that revision and older ones to new requests and fence their loads.
   If the check for revision 5 finishes after a verified revision 6 has been installed,
   keep 6 and still prevent an earlier load of 4 from installing. A failed read or
   incomplete listing alone leaves a verified resident in service (7.2).

2. A tenant with a deleted mark has no state, whatever its directory still holds. A reader looks for the mark
   after the listing that ended its read of rule 1 as well: the mark is created before the tenant's directory is
   removed (section 6.3), so a listing that found nothing because the directory was going is followed by a look
   that finds the mark.
3. For the requested hostname, the claim with the largest sequence must name the active tenant
   whose current manifest lists that hostname with both that sequence and that claim number.
   Otherwise the hostname has no owner. A manifest entry alone cannot establish ownership.
   For example, suppose the highest claim names red at sequence 1 with
   number N, but red's manifest lists sequence 2 with the same number N.
   The hostname has no owner. Readers check both fields even though
   writers must never reuse a known number for a new attempt (section 6.2).
   A verified claim stays valid while that tenant remains active and keeps the exact pair
   in its manifest (section 6.2). Find the claim with the largest sequence by
   listing the names after the sequence the hostname's `current` gives, to the end of the listing, or the whole
   directory when that hint is absent or names a sequence that does not exist, and never by reading one sequence
   after another from the first. Claims are never removed (section 6.2), so a claim that was read is the one
   created under its sequence. The name `current` is not a sequence.
   Apply the manifest read budget separately to each hostname hint. A valid
   hint exactly at the limit fits. One byte over means list from the start.
   If reading the latest claim fails, report a storage failure. That failure
   cannot establish that the hostname has no owner.
   Observing a new claim also invalidates a cached miss for that hostname
   immediately, even when the claim turns up while loading a tenant by id.
   For example, a request for H is waiting for the path tenant. A load of
   red by id finds H's first claim and pauses before confirming red's
   manifest. Neither the waiting request nor a new request may use the
   cached miss to dispatch. A failed confirmation cannot revive that miss.
4. A namespace exists when it has a registration and no deleted mark. A registration never changes.
5. A version's identity is the hash of its definition. Whoever reads a definition, a package directory or a
   module checks its hash.
6. A reader that encounters a registered must-understand feature it does
   not know stops (section 11), even when reading a `current` hint.
   An unknown `format` number also stops the reader, except on a `current`
   hint (section 4.1). A change-list entry has its own version and follows section 7.1.
   Read-only clients ignore unknown fields, even when repeated. A second
   occurrence of a known field is invalid. For example, repeating an unknown
   extension in a manifest's restore position leaves the decoded position
   unchanged. A second `checksum` is invalid even if both values agree.
   The reserved field `operationId` is an exception to the unknown-field
   rule and is rejected outside Restore in defined manifest records (4.1).
   The stricter rule for hash-addressed objects still applies (4.1).

   For example, if a delayed writer sets a hostname hint to `{"format":2,"sequence":7}`
   after claim 8 commits, listing after 7 finds 8. An unknown hint version starts a full
   listing. An unknown format in claim 8 itself stops the reader. Never fall back to 7.
7. The periodic sweep of unregistered namespaces lists both objects and unfinished multipart uploads
   under `do/`, including prefixes visible only in the upload listing. It checks each item's age using
   its own listing page's store time and its modification or upload initiation time. Only after the
   minimum sweep age and a fresh check that the exact namespace has no registration may it remove
   that key or abort that key and upload id. Uncertain evidence defers the operation. Subsequent
   sweeps catch late initiations and completions even after the final purge in section 9.
   No release up to 0.7.17 starts this sweep ([#1141](https://github.com/coworkerd/coworkerd/issues/1141)).
   Once the registration is gone this scan works without a tenant manifest or a namespace mark.

## 6. Writing

### 6.1 One tenant

The control plane reads the tenant when a request needs it; it keeps no copy of all tenants. A change is one new
manifest revision:

1. Before: list this tenant's content and upload the definitions, directories, modules and files of the new
   versions that are missing or have another length. What the revision the change is computed from refers to
   is there: nothing deletes content objects (see below), so it is not read again. Create the registrations
   of new namespaces (created once). A registration the writer created longer than half the sweep's age ago by
   the store's clock is left alone and another one is created. Repeat preparation if half that age elapses
   before the first create request. A new namespace id belongs to one proposed revision. Read the base before
   registering it and allocate a new id if a different base requires a new introduction.
2. Commit: create revision "last plus one" only if absent. The create of the next revision commits the
   entire change. Each computation carries the writer's value of section 7.1 and a fresh random 128-bit
   value so the writer can recognise its own bytes. If the reply is lost, the writer reads the revision
   back. A retry of an unresolved create uses the same bytes. If the store rejects the retry because
   the revision exists, the writer reads it back and applies the checks below. The original create may
   have succeeded. An absent revision or an inconclusive read leaves the attempt unresolved.

   After a successful create or a read-back of an unresolved create, the writer
   checks the position before computing anything again. This includes a read-back with
   different bytes or no object after a lost reply. It lists names
   strictly after the attempted revision to the end or until it sees a second name. It then checks
   for the tenant's permanent deleted mark.
   If present, the request fails and the writer publishes nothing further for this change.

   With two or more successors, the original revision may already have been pruned and its number reused.
   The writer reports the outcome as uncertain, leaves the revision in place and neither recomputes the
   change nor proceeds to step 3. With at most one successor, a successful create or matching bytes confirm
   the change. Only in that retained range do different bytes prove another writer won. On a proven conflict
   the writer reads the latest revision and computes again.
3. After: look again for every registration that the revision the change was computed from does not refer to.
   Require a matching live registration for each new namespace. A missing, mismatched or marked registration fails the request. In a corrective revision,
   remove only the mapping that still names that id. Recheck the id and deletion state on every attempt.
   If deletion is underway, the writer can report failure immediately and leaves the entry to section 9.
   Only step 5 there releases the name and quota after the purge. An uncertain read cannot prove absence
   or success. On success create the claims of hostnames this revision added (section 6.2)
   and append a change-list entry. Only then is the request answered as done.

Only a definite loss permits recomputation against a fresh read.
If the store definitively rejects the first create because the revision exists,
that attempt lost. Pruning the winning revision before a diagnostic read cannot
change the result. Check for permanent deletion. This proven loss needs no
successor count. If an earlier create remains unresolved, even a definite
rejection of its retry still requires the successor count and deletion check
in step 2. A read-back with different bytes after a lost reply cannot by
itself turn that attempt into a definite loss.
With the mark absent, different bytes prove a loss only with at most one successor. Two or more
successors after a successful or unresolved create mean a conflict with an unknown outcome.
Uncertainty takes precedence over conflict for retries. A failed confirmation read preserves any
uncertainty about the write. The writer returns the tenant id and attempted revision with an uncertain
result, even for a generated id. The caller reads the current state again without replaying the edit.

What an interrupted change leaves behind, and who deals with it:

| Interrupted after | Left behind | Who removes it |
| --- | --- | --- |
| Code or definitions uploaded | Unreferenced content | The sweep reports it when old enough and leaves it in place |
| A namespace registered | A registration nobody refers to, with no data below it | The sweep, when old enough, by the flow of section 9 |
| The revision committed, a claim not yet created | A listed hostname without its claim; it is not routed | The tenant's next write completes or removes it |
| The revision committed, no change-list entry | Nodes do not know yet | The caller's retry; the nodes' periodic recheck |
| A late create below the kept revisions | A revision no reader takes | The next pruning |
| The revision committed, a new registration missing, mismatched or marked | An unusable namespace | Step 3 removes the entry. The next sweep reports any remaining reference |
| The writer found two or more names after the attempted revision | Uncertain outcome, possibly a committed change without claims or a change-list entry | The caller checks the current state. The tenant's next write and the nodes' periodic recheck repair omissions |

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

Measure the advance from the revision read after observing the registration. The check that admitted
the page (section 7.2) came too early. For example, a page starts at revision 7. A writer reads revision 8,
registers X and sends revision 9. The write stalls. The sweep first sees X, then reads 8. It must wait
even if X is old and empty. Revision 9 can still introduce X. If another writer wins 9 without X, the
sweep can proceed to the checks below once it sees 9.

On a page already admitted, a `deleting` revision counts as the later revision because it also settles
the slot. A new ordinary page stops if its admission check sees `deleting` (section 7.2).

For a deleted tenant, its permanent deletion mark substitutes for the later revision, even if no manifest remains.
In both cases the sweep checks, in order, that the registration is older than the sweep age by the store's
clock, that its data prefix is empty and that no retained revision refers to it.
Measure the window on the sweep's monotonic clock from before the age check
through the final writer check, immediately before dispatch. If the elapsed
time exceeds the window, recheck the registration and repeat the checks.
For example, a writer check that waits 150 ms in a 100 ms window invalidates
the earlier observations. If data appeared or the registration disappeared
during that wait, send no mark. Otherwise, once the checks pass within the
window, send the mark once and follow section 9. The sweep reports
references to missing, mismatched or marked registrations and to missing content. Nodes name affected
versions and do not run them.

Count `restore` as a source reference and `restoreReceipt` only as the
identity of a completed operation (section 9), valid on retry without
reading the source even after the sweep marks or removes its registration.

A program that rewrites whole objects (the control plane, the internal tool) refuses to write when the bucket
has a registered feature it does not know, because it would drop that feature's fields. In objects that are
addressed by hash, every new field is must-understand.

### 6.2 Hostnames

A claim is `hostnames/<hostname>/<sequence>` holding the tenant id and a random claim number.
The number is an opaque, nonempty JSON string without NUL. Compare the decoded UTF-8 bytes
exactly, including case and any leading zeros. The positive sequence comes from the key.
A manifest lists each hostname with its random claim number and the intended sequence.
It preserves both across unrelated edits so another writer can resume the attempt.
For each new attempt draw 256 independent random bits, including after restart.
For a given tenant and hostname, never reuse a known number, even from a
withdrawn attempt. A withdrawn pair may have left no claim. Independent draws
across writers and restarts suffice. No history of all draws is required.
A retry of the same attempt keeps its number and sequence. For example, withdraw
a pending claim at sequence 8 and restart before its create arrives. A new add
can still target 8 if 7 remains the last claim. It draws a new number. If the
old create wins, its number cannot satisfy the new manifest.
The manifest comes first and the claim last.

The hostname and sequence come from the key. The claim body has these JSON fields.

| Field | Value |
| --- | --- |
| `format` | Number 2 for this claim encoding |
| `tenantId` | The tenant id string of section 8 |
| `number` | A nonempty string carrying the random claim number, identical to the one in the manifest |

1. To add a hostname, read the claim with the largest sequence k, then the manifest of the tenant it names (in
   this order). Refuse if another tenant holds the hostname under section 5, rule 3.
2. Commit a manifest revision that lists the hostname with a new random claim number and sequence k + 1.
3. Create claim k + 1 with this tenant's id and that number, only if absent. A retry uses that same sequence
   and number. An existing claim there with both the same tenant id and number counts as success. If another
   claim won, remove the pair in a new revision only while both sequence and number still match, and answer
   that the hostname is taken. Recheck that condition on each recomputation.
4. To give a hostname up, commit a revision that no longer lists it. Nothing is deleted.
   A tenant deletion mark withdraws all its hostname pairs directly, including pending pairs.
   Do not repair or acquire them first. On a conflict, withdraw the pairs on the latest revision.
5. A helper reads the claim at the sequence in the manifest. If absent it retries the same create. If the
   claim matches, it keeps the pair. Only a different claim there permits a new attempt. The helper repeats
   step 1 and, before step 3, replaces the pending pair in a new revision with a fresh random number and the
   new sequence. If another tenant owns the hostname, it removes only the pending pair. It checks the exact
   pair again on each revision conflict. A removed number is never listed again.
6. A manifest lists a hostname at most once. On a repeated add, verify ownership
   under section 5, rule 3. If the tenant already holds the hostname, keep the
   claim, its sequence and number, and the manifest revision. Publish the hint
   and announce the change again before answering success. This can send an
   extra announcement even if the previous add finished both writes. A new
   publication takes a new position under section 7.1. A retry of an outstanding
   publication keeps its position.

   A PATCH that supplies the same set of hostnames repeats the add for
   each name in the set. For example, let the claim for H succeed, then
   stop before writing its hint or after writing it but before announcing H.
   On the identical PATCH, verify the pair and finish publication in either
   case. An unchanged manifest alone cannot establish success. A PATCH that
   omits the hostname field makes no such request.

   The default hostname itself cannot be claimed.

Ownership follows section 5, rule 3. A delayed claim whose pair has been removed grants no ownership.
Claims need no cleanup.

### 6.3 Tenants

The registration and deleted mark are JSON objects. The id in the body must match the key. Times are
unsigned Unix milliseconds written as JSON integers. They record the start of the request that wrote
the record, so they need not be in commit order and never decide which writer won.

| Record | Required field | Value |
| --- | --- | --- |
| Both | `format` | JSON integer token `2` (record version) |
| Both | `tenantId` | String, one label as in section 8 |
| Registration | `createdAtUnixMs` | Start of the request that reserved the id |
| Deleted mark | `deletedAtUnixMs` | Start of the request that wrote the permanent mark |

- Creating a tenant starts with creating `tenant-ids/<id>` only if absent. If it exists: with a deleted mark the
  request fails. A generated id never adopts an existing registration. Only a definite collision permits
  another draw, up to four draws in one request. If a generated registration loses its reply, a read can prove
  existence but cannot identify the creator. Report the attempted id and an unknown outcome and
  stop drawing ids. Only a caller that supplies the id may resume a bare registration.
- A caller that supplies the id gets "already exists" for a live tenant. With a registration but neither
  a manifest nor a deletion mark, the caller may complete the interrupted create. Require a confirmed
  registration before attempting revision 1. A conflict with a create still in flight is insufficient. Whoever
  creates revision 1 is the creator.
- To delete a tenant, a revision marks it as deleting and it stops serving.
  Every reader treats every mapping of a deleting tenant as deleting, regardless
  of the state recorded on the entry. For a registration without a manifest,
  deletion competes for revision 1 with an empty tenant already marked as deleting. If a creator
  wins, deletion marks the latest revision instead. The control plane deletes each namespace (section 9)
  and then removes the tenant's credentials.
  `tenant-ids/<id>.deleted` is created; its directory is removed. The registration and the mark stay. Each step
  can be repeated after an interruption. The mark takes effect immediately.
  Before removing a mapping, finish the namespace purge through step 4 of section 9.
  Remove all listed objects with valid storage keys under the exact credential
  prefix of that tenant, including unrecognized names. Credentials stay until
  all those mappings have been removed. A young unreferenced
  registration or a late upload after a completed purge does not reopen this step.
- Deletion revisits permanently marked tenant ids and removes late tenant and credential objects. It also
  checks namespace registrations by tenant id, even when no manifest remains. For each matching namespace
  with a deletion mark, stored data or unfinished uploads, it resumes section 9 at step 2. The permanent
  tenant mark replaces the manifest edits in steps 1 and 5. Unmarked registrations with no data or
  unfinished uploads still follow the orphan checks in section 6.1. Physical cleanup converges after
  the last outstanding write arrives. After the registration is gone, the sweep in section 5
  rule 7 also finds an unfinished upload first seen after step 6 of section 9.
- The system tenant `default` stays active. Even the internal tool cannot commit a
  `deleting` revision or write a permanent deletion mark for it. The tool can
  remove individual namespaces under section 9. Their cleanup does not require
  a tenant deletion mark.

## 7. How nodes learn of changes

### 7.1 The change list

`cluster/changes/<writer>/<sequence>` is a retained notice. An entry names the tenants that reached a new revision, the
namespaces that were deleted and the hostnames that gained a claim. Each writer has its own sequence; a writer
that starts takes a new `<writer>` value. Before a sequence would exceed ten digits,
draw another writer id and begin at 1. A retry keeps the original writer, sequence and bytes.

A writer takes the next position only after confirming all the facts in the entry. It binds the position and
bytes to that publication before dispatch. Only its retries use that position. Two claims of the same
hostname at different times need distinct positions even if their announcements have identical bytes.
Thus once a node sees a later position, it can recover any gap before it from current facts.

**Recovery across a writer crash.** Writers first put the byte `1` at
`cluster/changes/pending/<fact key>`. The suffix is the entire key of a numbered
tenant manifest, a numbered hostname claim or a namespace deletion mark. Competing
creates share an intent because the fact has one immutable identity. The writer
waits for the intent PUT, rechecks writer admission and then dispatches the fact.
It removes the intent only after a durable notice covers that exact fact. A crash
during removal can leave both. Duplicate invalidations are safe.

An intent by itself proves no change. A node checks the named object and applies a
confirmed fact directly, without advancing any writer position. For a missing
manifest a successor or permanent tenant deletion mark also proves that older
state is obsolete. A tenant stops admitting work through a deleting manifest
before its directory is removed. Registration alone grants no access. Active
namespace bindings require a fresh registration and deletion check on admission.
During change pruning, the control plane republishes confirmed intents at least
one minute old before removing them. An inconclusive intent stays available for a
delayed PUT. Its age cannot prove that a write failed.

- A node follows every writer's sequence by name and finds new writers by listing `cluster/changes/` from time
  to time. For a tenant it has loaded it reads the new revision; others it ignores. A writer found by that
  listing is read from its first kept entry, and the listing also shows a node when entries it waited for are
  gone.
- On detecting a gap, including a previously seen unread tail that has shrunk
  or disappeared, capture the positions to recover through and drop cached
  hostname misses immediately, before waiting for any other writer's
  refresh. If A's refresh is held when B's gap is detected, the next
  lookup cannot use a miss cached before the gap, even if A later fails.
  While recovery is pending, a hostname binding
  verified before the gap can serve only until its own next scheduled recheck.
  Contrary evidence ends it at once. A failed read never extends that deadline.
  From the deadline until a successful check, new requests for the hostname
  receive the store-unavailable error. If the gap hides a transfer, requests
  can reach the former owner for at most one recheck period.
  A failed recheck leaves the installed tenant in place. Running requests may
  finish. Keep the gap pending while other writers advance.
  Before reporting the captured positions, recheck loaded tenants and their
  namespaces, invalidate stale hostname answers and prevent earlier loads
  from reinstalling them. A late retry cannot move a cursor back. Without a
  pending gap the ordinary cache rules apply. A node with no usable local
  checkpoint starts at the heads. A warm restart first reconciles its disk
  cache as described below.
- In one delivery, a complete discovery can retire an absent writer's old cursor
  but cannot erase a position newly processed by exact read. Keep that advance
  until a subsequent complete discovery, even when the listing finishes after
  the read. The writer can remain visible for one extra scan.
  Carrying forward an unchanged cursor supplies no such evidence. This rule needs
  no ordering field in the bucket. Discovery alone never acknowledges an entry.
  With the recovery feature, a recent covered walk and no outstanding delivery,
  a writer already consumed through its last observed head can expire without
  a resident recheck. The retirement grants no position. A lost unread tail
  always requires recovery. For a reader without this coverage, suppose
  the catalog has processed W through 7. A complete discovery
  finds no writers. After a successful full recheck, retire W's cursor and
  retry records. If the recheck fails, keep it pending until it succeeds.
  After two consecutive complete discoveries without W, the reader may
  discard W's cursor and retry records even while that recheck is pending.
  A skipped, failed or partial listing cannot supply the second discovery.
  If both rechecks fail and W reappears at 8 after its records were dropped,
  read W again from its first retained entry. Finding 8 alone cannot advance
  the cursor or discharge the full recheck.

  If the delivery that omits W also processes entry 8 by exact read, keep 8
  in either order, even on the second absence. A later complete discovery
  can retire it. A late completion cannot restore a retired cursor.
- A tenant that is being loaded for the first time counts as loaded: an entry that names it during the load
  makes the node read its latest revision again when the load ends, so a change made during the load is not
  missed.
- An entry that names a hostname makes a node forget what it had checked or cached for that hostname, whether
  that was an owner or none.
- Before reporting the position of a claim or namespace
  deletion, invalidate the affected answers and prevent older loads from installing
  them again. This also applies to entries without a tenant revision. Only the
  affected writer's progress waits. No cold tenant needs to load.
  Running requests may finish. The position reports local invalidation. It does
  not certify or wait for completion of shard release. On observing deletion,
  stop serving and relinquish the shards under section 9. No separate applied
  position is needed.
- A change to a control plane's publication count in `members/control-plane-<id>`
  wakes a reader on the next membership listing. Independently, each node
  schedules discovery every 15 seconds. This covers writers that start and
  exit between listings. Discovery reads pending keys and writer positions,
  then reads new notices by exact name. An idle protected cluster needs no
  tenant reads. A failed or partial walk cannot advance the disk checkpoint.
  If a fact cannot be read or its intent cannot be decoded, both the node and
  the control plane leave it pending and continue checking other facts. The node
  also reads ordinary notices. Report the failure until a later walk succeeds.
- If a resident refresh fails after a notice was consumed, the node retries
  that tenant on the one-minute recheck timer, even without a new notice.
  Include withdrawn tenants and skip healthy residents. Eviction ends the
  background retry obligation. Requests waiting on the refresh at eviction or
  joining it later share a fresh read with the highest known revision floor.
- In a bucket without `change-recovery`, a change to the set of control planes
  or an abandoned edit still schedules a resident recheck. Such a bucket may
  have writers that create no intent. Nodes leave persistent manifests disabled.
- The commands that write to the bucket themselves (`tool init`, `upsert`, `apply` and the like) share the
  registration `members/control-plane-tool`. It names no address. They write it when they begin to change something
  and after each entry, with a new number each time, and leave it behind.
- While a registered control plane does not count (0.7.11 and before), nodes poll every `desiredState.pollIntervalMs`
  and verify their loaded tenants every minute, as they did then.
- A node reports the position processed for each writer and any pending tenant
  refreshes. Deployment confirmation uses both.

Compare the hint's version exactly before rounding. `2`, `2.0` and `2e0` all mean version 2.
For an unknown version or one that is not an exact positive integer, discard the body
and recover the position as a gap. Advance that writer's cursor after recovery from
current facts. Other writers and periodic rechecks continue. For a version that is not
an exact positive integer, such as `0`, `2.5` or `2.00000000000000001`, also log the
damaged entry and increment a counter.

For example, if A's second entry uses version 2 and B's second entry uses version
`18446744073709551616`, deliver A's entry and recover B's position. The hint's version
can exceed the range of the bucket marker. Skip the unknown version's fields without
decoding them. A failed store read remains an error. It establishes neither
a gap nor absence. The bucket marker and must-understand features still follow section 11.

Pruning uses the age of each listed entry on its own page's store clock and stops at the first retained
entry or uncertain age for that writer. Once the position has expired, an identical late create gives
it no new retention guarantee. An outstanding delete can remove it. A scan without evidence of expiry
leaves a young copy in place.

**Restart with local manifests.** Keep notices for at least one hour after publication.
Exclude both the change list and pending intents from external expiration or deletion.
A node stores positive manifest bytes, their identity and checksum, a per-writer cursor
and the store time sampled before a recovery walk in its private SQLite cache. A node
uses the disk rows only for the same cluster and a bucket with the `change-recovery`
writer requirement. Neither routing proofs nor grants survive restart.

1. List pending intents before taking the writer heads. An intent already removed
   has a preceding durable notice. An intent still present can conservatively
   invalidate a cached older manifest even if its fact has yet to appear.
2. Read the entries after each saved position through the captured heads. Remove
   older rows of named tenants, then commit the checkpoint. Normal operation uses
   the same order. An interrupted transaction can cause extra misses or duplicate
   replay. A generation check prevents an earlier read from refilling an invalidated
   row. The node publishes deployment progress separately from the disk checkpoint.
3. Use a replay window of less than 50 minutes on the store clock. A reversed clock,
   an expired checkpoint, a hole, an unsupported notice or a replay above 4,096 entries
   discards cached rows. If the clock, disk or replay is unavailable, bypass the cache.
   A node loads only `default` eagerly and reads other tenants on demand. An online
   reader counts time both before and during discovery, using the larger elapsed
   time on the local monotonic clock or the store clock for each interval.
   Check the window even on a partial or failed discovery. If coverage expires,
   clear disk rows, fence outstanding reads and recheck residents. This starts
   a new local window. The disk checkpoint stays empty until a full walk succeeds.
4. The first ordinary ID lookup may read an active manifest from disk. A refresh,
   an explicit minimum revision or an ownership check reads current bucket facts.
   The node still verifies hostname claims, namespace ownership and content before
   admitting a tenant. A local row never authorizes a shard grant.

The current JSON hint uses the following fields. Its version is local to the hint. The writer and sequence
come from the key. Empty maps and arrays are present.

| Field | Content |
| --- | --- |
| `format` | Number `2` |
| `revisions` | Object mapping tenant ids to revision numbers from 1 to 9,999,999,999 as unpadded decimal strings |
| `deletedNamespaces` | Array of namespace ids whose deleted marks were created |
| `claimedHostnames` | Array of hostnames whose conditional claim creates were confirmed |

### 7.2 Loading on demand

A node holds the tenants it serves, not all tenants.

A forwarded call carries the [version lock table](cluster-state.md#5-one-call-tree-sees-one-deployment-state)
for the whole call tree. Even if the receiving manifest lacks the root
Worker or a binding target, use its locked definition and verify its hash.
The lock selects the definition. Fetch it under the section 4 key
`tenants/<tenant id>/definitions/<hash>`. Never try the old shared
`definitions/` prefix.
Do not install the missing Worker in the manifest. Refuse an incomplete
lock table, a conflicting label or an unavailable required secret before
dispatch.

For a locked Worker the node needs the definition and the package directory
before dispatch. Modules are fetched when an isolate loads them and asset
bytes at their first request, as for any other Worker ([cluster state §6](cluster-state.md#6-code-distribution)).

For a locked Worker missing from the receiving manifest, use the receiving
tenant's CPU and memory limits, falling back to the node for each unset
limit. Use the locked definition's subrequest limit if present, otherwise
the receiving tenant's limit, then the node's. Use the receiving tenant's
D1 query limit or the default for D1. The lock table carries no extra
limits. For example, revision 8 adds a Worker with a 256 MiB override.
A node still on revision 7 with a 128 MiB tenant default uses 128 MiB for
that Worker. Once it applies revision 8, it uses 256 MiB.

An activation trial binds against one immutable proposed tenant view tied
to the base revision. The view contains the proposed active pointer, limits,
definition and content, even for an unpublished version. Use the supplied
Worker limits or inherit the current ones, applying tenant and node defaults
to unset fields. The trial follows the same resolution path as activation.
Never install the trial view. A failed trial leaves the active pointer and
limits unchanged ([control plane API](control-plane-api.md)).

After waiting for an outbound provider, a trial rechecks its tenant under
section 5 before using the result. Discard the trial if the base revision changed.
Before each repair or sweep page, check the tenant again under section 5.
Observing a deleting revision stops ordinary work even before the permanent
mark exists. A concurrent commit after a successful check does not cancel the
page or trial already admitted. Its writes still require their own checks.
The deletion flow and its retries continue under sections 6.3 and 9.
Each further control-plane page costs another tenant check.
Ordinary requests need no extra check.

Only the internal tool changes the system tenant's manifest.

- Finding the tenant of a request: the request's hostname is first put into the form of section 4 (lowercase,
  without a port or a trailing dot), and one that does not fit has no owner. On the default hostname the first
  path segment is the tenant id; on any other hostname the claim decides (section 5). Then the node reads that
  tenant's manifest, definitions and code. The result is cached; so is "not found". The cache is
  bounded. A cached "not found" ends when a change-list entry names the hostname or the tenant,
  or when an entry was lost. A use of one that is older than a second starts one lookup beside the
  request, which does not wait for it. This covers a writer that stopped before its entry.
- A verified namespace registration (section 5) is kept as well, also on a node without a shard of the
  namespace. It ends with the entry that names the deletion, when the tenant's manifest no longer lists
  the namespace, and when an entry was lost. At every use the current manifest decides about the binding.
- Pin a tenant in the cache while the node owns any of its shards.
  For a live class namespace, treat the class as paused unless the
  Worker's active version has code and declares the class. An assets-only
  version cannot handle an alarm even if it declares the class.
  Takeover, adoption and data recovery still proceed after the usual term,
  registration and deletion checks (section 9 and durable-data-format.md,
  section 6).
  Keep the tenant pinned through release of its last shard, even if the
  Worker stays paused throughout. Count its resident bytes once, however
  many shards it owns.
  Keep pending alarms and withhold event delivery while paused. On resume,
  recheck the active class, namespace and term before dispatch. Never
  acquire a shard of a deleting namespace. While a database is restoring,
  only the eligible destination owner may acquire its shard, solely for
  the reserved restore under section 9.
- Cache hits and callers joining an existing load spend no miss allowance.
  A resident byte budget includes `default` and all pinned views. If a new
  id cannot fit even the minimum charge alongside the pins, return HTTP
  503 with `CACHE_FULL`, `retryable: true` and `dispatched: false` before
  reading the store or charging a miss. The same rule applies at the
  concurrent cold load bound. Releasing capacity in an exhausted miss
  window lets the next cold lookup reach `MISS_LIMIT`.
- At publication, charge the actual view estimate. Evict the least
  recently requested unpinned tenants until the new view fits. If
  eviction cannot free enough bytes, leave those tenants in place and
  refuse the load with `CACHE_FULL`. Withdraw a resident whose new
  revision cannot fit, keeping its pins and retrying on recheck. An
  in-flight request retains its immutable view across eviction.
  Background checks have a separate concurrency bound. Register all
  affected reads before yielding so a newer change also fences a queued
  check. A background check alone never promotes a tenant in the LRU.
- Pending hostname decisions have their own table. A caller joining a
  claim read in progress needs no new slot or reservation.
  If the table has no room for another distinct hostname, return
  `CACHE_FULL` before checking the miss allowance, reading the store or
  dispatching. A slot frees when its decision finishes.
  For example, let two pending claims fill the table and
  spend the last two reservations. A third hostname gets `CACHE_FULL`.
  Finish one decision and retry the third hostname in the same exhausted
  window to get `MISS_LIMIT`.
- With room for a hostname decision, a cold lookup can lead to a resident
  tenant even when pins use up the entire budget. With no allowance left,
  return `MISS_LIMIT` before any read. Otherwise spend one reservation to
  resolve the claim and manifest under section 5. A resident owner can
  serve without admitting another tenant. If the confirmed owner cannot
  fit after eviction, return `CACHE_FULL` before dispatch. Neither
  charge a second reservation nor refund the first.
- A caller can join a hostname's claim read for free while it is in
  progress. Once that read ends, a second request can reuse the
  hostname's slot while path fallback waits. The slot alone shares no
  result. Each request needs its own reservation to start an independent
  cold read, even if it joined an earlier read for free.
  For example, disable negative caching and allow one miss. A spends it
  checking hostname H, finds no owner and waits for the path tenant.
  B requests the same host and path. The completed miss cannot be reused,
  so B gets `MISS_LIMIT` without a read or dispatch. With one miss to
  spare, B reads H again and, if still unowned, joins the pending tenant
  load. The two requests then make two claim reads and one tenant load.
  Starting a separate cold load for a different path tenant still
  requires admission.
- On observing a new claim, immediately discard any cached miss and
  invalidate any pending path fallback for that hostname. This includes
  the first claim, when there is no previous owner to evict. Neither
  action waits for a change-list entry or manifest confirmation. Verify
  ownership under section 5 before dispatching.
  With negative caching disabled, A requests `/blue` on H, finds no
  claim and waits for blue's manifest listing.
  B reads the first claim for H, naming red, and waits for red's manifest.
  Give blue a wildcard route for `/blue` and resume A. Neither request can dispatch
  to blue during verification. Once red's active manifest confirms the
  sequence and claim number, only red's routes apply. A failed read
  cannot establish that H is unowned.
- An admitted request keeps its reservation through any required ownership
  recheck for that hostname. For example, let A and B above spend the last
  two reservations. B sees red's first claim and cancels before verification.
  With no cached answer or read to join, A discards the stale fallback and
  rereads H under A's original reservation, even in the exhausted window.
  B's charge stands. A checks the exact sequence and claim number in red's
  active manifest and selects red on success. That makes three claim reads
  for two reservations. A first claim arriving while A waits ordinarily
  causes one recheck.
- A new announcement can invalidate a recheck even when the claim is
  unchanged. For example, let A alone check H and wait for blue. Announce
  red's first claim, then pause A's recheck while it reads red's manifest.
  Repeat the add under section 6.2, step 6. The claim keeps its sequence
  and number. When the node sees H announced again at a new change-list
  position (section 7.1), discard the pending result and read H again.
  A makes three claim reads in all under its original reservation.
- Each admitted cold lookup, including one for an existing tenant, draws
  on the node's miss allowance. With room in the cache and two lookups left,
  start a load for A, join it while its read waits, then load B. B gets
  the second lookup. Refuse a cold lookup for C in the same window.
  If a cold lookup reaches admission with no allowance left, refuse it
  before reading the store or dispatching. Return HTTP 503 with `MISS_LIMIT`,
  `retryable: true` and `dispatched: false`.
- Prepare `Retry-After` for `MISS_LIMIT` from the node's current miss
  budget at reply time. Spend no reservation and keep no deadline per
  refusal. If the current window is exhausted and still running, round
  its remaining time up to whole seconds, with a minimum of 1. Return 1
  if the window has expired or a reservation is available.
  For example, with zero allowance and a 2,500 ms window starting at 0,
  refuse A at 1 ms. An immediate reply gives 3. Delay the reply until
  3,000 ms with no intervening lookup and it gives 1. If B starts a new
  window at 3,000 ms just before A's reply, that window is already
  exhausted and A gets 3. Neither lookup reads the store. Warm hits
  still work and the delay promises no future admission.
- Only the internal tool writes the manifest of the system tenant `default`, which every node keeps loaded.
  An ordinary tenant can specify an exact hostname it holds. For the default host or the
  wildcard `*`, the first complete path segment must be its tenant id. Turning off
  `control.pathRouting` rejects these path routes in a route change or activation, even
  if resubmitted unchanged. Stored routes keep serving under the same ownership and path
  checks, including after eviction or restart ([control plane API, section 7](control-plane-api.md)).
- Choose tenants before routes. On a held hostname consult only its holder, even on a miss.
  Otherwise consult only the first segment's tenant and the system tenant. Within one tenant
  a (host, path prefix) pair may occur only once, even on the same Worker. The host matches
  exactly or is `*`. Match the path without its query. The path must start with the given
  prefix, which begins with `/`. The prefix must consume the path, end just before a slash
  or end in a slash.
  Choose the longest matching prefix, then an exact host over `*`, then the system tenant
  for an equal match. Candidate order never decides.
- When a tenant uses another tenant's Worker for its outbound policy, load
  both. Keep the selected pair of immutable revisions through the request's
  last use. A pin by tenant id keeps the tenant resident across revision
  changes. Before adding a caller to a provider's dependents, check that
  the resident caller still has the selected revision and policy.
  For example, select revision 1 of A with provider P. Install revision 2
  with provider Q before the lookup for revision 1 takes its pin. The pin
  can succeed against revision 2. Discard the obsolete lookup, release any
  pin held solely for it and leave A out of P's dependents.
- Recompute the affected loaded callers when a provider changes, including
  on a periodic recheck. A withdrawn provider can still occupy a cache
  slot. Once withdrawn, it cannot serve a new request, even one that
  joins a lookup started earlier. If no verified replacement is
  available, refuse the request before dispatch. Never bypass a required
  policy by sending traffic directly.
  On every withdrawal, even without eviction, notify the dependency
  resolver synchronously. Before returning, invalidate pending reads and
  cached policy results for that provider without I/O or a call back into
  the catalog. Recompute linked callers afterwards. An inconclusive read
  alone does not withdraw a provider. A late reply cannot reinstate it.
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
| Key id | Generated at random within one tenant | Never within that tenant |

A tenant id is one DNS label: lowercase letters, digits and hyphens, at most 63 characters, not starting or
ending with a hyphen, so that it fits in a hostname and in a path. `default` is reserved for the system tenant.

An administrator can follow `default` from the inventory and read its
record and hourly usage by id through both the API and the CLI.
Ordinary tenants cannot read either. The id remains unavailable for
ordinary creation. Administrators cannot edit its manifest, delete the
tenant or issue tenant credentials for it (sections 6.3, 7.2 and 10).

The base knows no tenant names: a name is at most a note in the tenant's record, and uniqueness or lookup by
name is the platform's business. Paths, namespace registrations, credentials and usage records carry tenant
ids. The hash of a version definition covers "tenant id / Worker name".

Each new namespace id uses 256 fresh random bits. Never choose a former id deliberately. Reject an
observed collision with a registration or deletion mark. Send the conditional registration create once
per id. After a lost reply check the exact registration by name. Never recreate a missing registration.
After retirement (section 9), non-reuse relies on independent draws. No permanent record remains
to detect a repeat.

## 9. Namespaces

All readers, including cleanup, check the `format` field as in section 6.3.
They reject `2.0`, `2e0` and `"2"` in either record.

| Record | Required field | Value |
| --- | --- | --- |
| Namespace registration and deletion mark | `format` | JSON integer token `2` |

A namespace is the home of one Durable Object class or one database. `namespaces/<namespace id>` is created
before the manifest revision that first refers to it and never changes: namespace id, tenant id, kind (class or
database), number of shards, creation time. Names are in the manifest, because they can change. A manifest names
only namespaces whose registration carries its own tenant's id: the control plane checks that when it commits,
and a node when it confirms the registration (step 3 below). The source of a restore is a database of the same
tenant.

Both records are JSON objects. All fields listed for a record are required.

| Record | Field | Value |
| --- | --- | --- |
| Registration | `format` | Literal JSON integer token `2` |
| Deleted mark | `format` | Literal JSON integer token `2` |
| Both | `namespaceId` | The 64 lowercase hexadecimal digits in the key |
| Registration | `tenantId` | Tenant id (section 8) |
| Registration | `kind` | `"class"` or `"database"` |
| Registration | `shards` | JSON integer `1024` in 0.7, fixed for the life of the namespace (durable data §9.5) |
| Registration | `createdAtUnixMs` | Creation time in Unix milliseconds, an unsigned JSON integer |
| Deleted mark | `deletedAtUnixMs` | Deletion time in Unix milliseconds, an unsigned JSON integer |

Deleting a class, a database or a tenant uses one flow:

1. A manifest revision marks it as being deleted. From this revision on it takes no request.
   The tenant's deletion revision covers every mapping it contains, so each namespace
   proceeds directly to step 2. In an active tenant each namespace needs its own mark.
2. `namespaces/<namespace id>.deleted` is created, and a change-list entry names it.
3. Nodes that see the mark stop serving and let their shards go. A candidate checks the registration and mark
   before and after creating a term or end mark. A delayed create can land after the mark. The record alone grants no
   authority. After resolving the create, even on retry, the candidate must again find the same registration and
   no mark. Read the registration, check the mark, then verify the same registration still exists
   in case both records retired during the check. Missing or mismatched registration, deletion or
   an inconclusive read prevents acquisition. The mark lookup orders the check against deletion.
   A later mark stops the owner when observed. Observing deletion cancels pending grants immediately,
   even while a final read is in flight. Check that cancellation locally at the grant.

   One observer handles all namespace checks for terms and grants on the
   node and all namespace deletion notices. A notice, a mark read or a
   conditional create can confirm deletion. For an id previously known to
   be registered, a fresh exact read confirming the registration is gone
   proves the same thing, even after the mark has gone (step 6 and
   durable-data-format.md section 10). Absence on first lookup of an
   unknown id, a cache miss, an incomplete listing or a failed read
   gives no such proof.
   On the first confirmation of deletion, revoke authority for every
   shard of that namespace and release its ownership pin before returning
   to the caller. A late, failed or conflicting read cannot undo the revocation.
   Keep local tracking bounded as namespaces are deleted and terms released.
   With a fixed number of pending checks and held shards, local history
   must not grow with every retired namespace or term. Even after local
   cleanup, a late grant for a released term must fail. Section 6.1 of
   durable-data-format.md governs the records retained in the bucket.
4. The control plane removes everything below `do/<namespace id>/` and abandons unfinished multipart uploads
   there.
5. A manifest revision removes the entry. The name can be used again and the quota is returned.
6. The registration and the mark are kept for a time, longer than a node can go on without seeing the mark (its
   recheck period, a partner's wait before it uploads, and its lease); before they are removed, late objects are
   removed once more. Remove the registration first and confirm its absence by
   exact lookup before removing the mark. Even a successful registration
   delete needs this lookup. If it finds the registration or the answer
   is uncertain, keep the mark. After a restart between the deletes, the
   same exact check applies. No release up to 0.7.17 starts this step, so both
   records stay ([#1141](https://github.com/coworkerd/coworkerd/issues/1141)).

Restoring a database to a point in time writes into a new namespace. Never
derive a namespace id from the requested destination name. The control plane
draws the id, creates the registration and commits a manifest revision that
marks the target as restoring before writing data below the new namespace.
The entry records the source namespace id, original timestamp or bookmark,
operation id, destination id and resolved position.
A retry of the same operation and request resumes with the same destination.
While a reservation or receipt exists, reject use of that operation id for another
name or request in the tenant. Refuse another intent under the reserved name.

The destination shard's owner may acquire the shard for this operation
alone under a live reservation and a matching local grant (section 7.2).
The usual term, lease and cut rules apply. Record the owner's epoch in
its local restore head.
Only that owner may publish the first snapshot through the uploader,
with its term in the file name. Before publication require the recorded
epoch to match the owner's current epoch. A retry that finds the first
file verifies it without copying it again.

The restore head, grant and staged pages exist only on the owner's
machine and are lost with it, so the next owner copies again from the
reserved bookmark and fails the copy if that history is gone.

Until activation the term admits no other write and serves no request.
A lookup of the restoring database returns `NOT_FOUND`. If the reservation
or grant is lost while restoring, release the term and publish nothing.
Activation after verification removes the restoring mark and the term
becomes an ordinary one. Abandonment follows the deletion flow above.

A bookmark request and the resolved position in the reservation must agree on the source
namespace, object, database number, commit, checksum and `imageSha256`. The last
field is the 64 lowercase hexadecimal digits of the ordered digest in
durable-data-format.md section 10. A timestamp also resolves to a position
containing that digest. Reject a disagreement on both writing and reading the
manifest. Only a timestamp request chooses a position by time.

For D1, derive the source root from `sourceNamespaceId` and the destination
root from the database entry's `id` (durable-data-format.md, section 2).
Both use database number 0. On reading and writing a reservation or receipt,
check each source position against the derived source root and number.
Reject a different object or a facet even if the requested bookmark and
resolved position agree with each other.

A restore reservation fixes the target and resolved source bookmark. Source pruning continues.
Activation moves the reservation into the immutable `restoreReceipt` of section 4.1
on the active database entry. Retain the operation id, original request, source identity, resolved
bookmark and destination id through all revisions while the destination is active.
After losing the activation reply, verify the same live tenant and destination
and match the receipt exactly before returning the completed result. A later
write to the active database leaves its receipt intact and requires no recopy.
Each live restored database therefore takes extra manifest space.

For example, reserve at revision 7, activate at 8 and lose the reply.
Write to the active destination. Commit unrelated changes at 9 and 10,
then prune 7 and 8 in order (section 6.1). Let the source restore point
expire and restart. Match the operation id and original request against
the live receipt in revision 10. Return the same destination without
selecting the source point again or copying over the intervening write.

An operation id stays bound only while a reservation or receipt holds it. The
revision that marks a database as deleting clears both fields and releases
the id. The deleting entry keeps no operation id. Its name remains reserved
until step 5. During that interval a new request may use the released id for
a different name and a fresh destination. Refuse a late retry for the old
name whether the id is free or held by that other request. Never return the
other destination. Once step 5 frees the name, an identical request with a
free id creates a new destination. Retries of that request share that destination.

If a reader holds revision 9 when revision 10 commits, follow
section 5 through revision 10 before accepting a receipt. If 10 keeps
the same live receipt, the retry can succeed even after the source point
expires. If 10 marks the destination deleting, the receipt in 9 cannot
authorize success.

After the namespace checks and before authorizing a copy, read the live
manifest under section 5 and verify the same reservation again. Activation
can leave the registration intact while the node still holds an older
revision and the change notice has yet to arrive.

Activation ends permission to start copying. Before publishing activation,
prevent older attempts from starting new writes to the destination. If a
retry overlaps a copy already writing, activation waits for those writes
to settle or be fenced so they can no longer affect the destination.
A successful section 5 read alone cannot exclude a later activation.
If another writer activates after that read but before the copy starts,
match the live receipt and return without copying. Preserve any writes
made to the active database.

For a pending reservation, check first for a complete, verified copy. If copying
still needs source data, resume only at the recorded bookmark. If that history is
unavailable, fail the copy and leave the target unserved. Never resolve the timestamp
again or switch targets. Verify the ordered digest on resume and against the complete
target before activation. A verified copy may finish activation after source expiry, subject
to the live reservation and deletion checks. Abandonment uses the same deletion flow.

0.7.0 purges at once. A waiting time before step 4 is policy and is not offered in 0.7.0; the marks carry their
times, so offering it later changes no object.

## 10. Credentials and secrets

- A credential belongs to the pair of tenant id and key id. The same suffix in
  two tenants identifies independent keys. The control plane issues no tenant
  credentials for `default` and rejects such tokens.
- One key is one object `credentials/<tenant id>/<key id>`: scope, the hash of the secret part, a description,
  creation and expiry times. The secret itself is not stored. A token is `cwk_<tenant id>_<key id>_<secret>`,
  the secret being 64 lowercase hexadecimal digits; a tenant id holds no underscore, so the parts cannot be
  mistaken. Verification reads only that key and its revocation mark under `credentials/`.
  It never lists credentials. It then requires a registered, active tenant using section 5,
  including the listing of that tenant's manifest names and the final deletion check.
  Incomplete evidence grants no access. For either credential lookup, only an
  answer that identifies the requested key as missing proves absence. On S3,
  a 404 with `NoSuchKey` does so. A 404 with `NoSuchBucket` or without a
  conclusive error code is a store failure.
- Revoking creates `<key id>.revoked`; the key's object is not changed.
  An administrative listing must not report a key already revoked before the listing
  as live if tenant cleanup removes its mark during the read. Fail the listing if needed.
- Only the control plane reads and writes below `credentials/`; a node's identity has no access to it. The
  administrator's credentials stay in configuration.
- A Worker's secrets stay sealed inside the tenant's manifest. Each secret records the fingerprint of the key
  that sealed it, and the seal is bound to "tenant id / Worker name / secret name". A node may hold several keys,
  which lets a later version change keys without stopping; the tool for that is not in 0.7.0.
- A manifest has a size limit, and the quotas (secrets by total bytes, next to their count; versions; routes)
  keep a tenant below it.

The key and its revocation are JSON objects. Each listed field is required
exactly once on the indicated object. As in section 4.1, compare the version
before rounding. Both `2.0` and `2e0` equal 2, but `2.00000000000000001` does
not. On a read, ignore repeated unknown fields under section 5, rule 6.
Repeating a defined field is invalid even if the values agree.

| Object | Field | Value |
| --- | --- | --- |
| Both | `format` | JSON number `2` (record version) |
| Both | `tenantId`, `keyId` | Strings matching the two ids in the name |
| Key | `scope` | The string `tenant:<tenant id>` for that tenant |
| Key | `secretHash` | SHA-256 of the 64 ASCII hex digits of the secret, as 64 lowercase hexadecimal digits |
| Key | `description` | UTF-8 string, possibly empty |
| Key | `createdAtUnixMs`, `expiresAtUnixMs` | Creation and expiry in Unix milliseconds. Zero expiry means no expiry. Otherwise expiry is later than creation and the key is invalid at and after expiry |
| Revocation | `revokedAtUnixMs` | Time of the first revocation in Unix milliseconds. The mark takes effect by its presence |

Times are unsigned JSON integers. A credential is usable only while its tenant
is active. A delayed create after deletion grants no access. Section 6.3 covers removal of late objects.

## 11. The marker, the cluster id, features

- `cluster/bucket` is created once when a cluster's bucket is set up: the format number and a random cluster
  id. The same marker covers object data. The operator reserves a fresh bucket for setup, excludes other
  writers and drains their outstanding writes before listing the entire `cluster/` prefix. The prefix must
  stay empty until the winning create. Only initializers competing to create this marker may race.
  Keep the reservation until all their writes settle, even after cancellation, a lost reply or process
  failure. Refuse setup without that guarantee.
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
  A verified winner settles the local request but blocks a delayed conditional
  create only while the key is occupied. Pruning keeps the newest two
  registrations. After epoch 4 replaces 3 as the newest, a late create can
  restore the pruned key for 2. The highest epoch identifies the current
  registration. For peer liveness use the newest epoch with a live heartbeat
  ([cluster state](cluster-state.md)). A registration alone neither makes its epoch live nor
  hides a live peer. While 4 awaits its first heartbeat and 3 is still within
  grace, the peer is 3. If 4 beats first, the peer becomes 4. If 3 expires
  first, there is no peer until 4 beats. The late registration of 2 changes
  neither result. The next registration cleans up the old key. After
  retirement readers ignore the id even if a key returns (section 12).
- Every program checks the marker at start, and stops when the marker is absent,
  changed, of a format it does not know, or when one of the markers of 0.6 (`cluster/format/1`,
  `cluster/format/do-root-1`) appears. With it, it reads the registered features and stops on a
  must-understand feature it does not know. A node checks again for each new registration of its membership, and a
  control plane before each change it makes. Nobody checks by the clock: the marker of a bucket in use never changes,
  and a feature is registered only when every member knows it. So stop every node and control plane before you clear
  a bucket, put another one in its place or change its marker. If the bucket itself is gone, no heartbeat succeeds and
  the nodes stop with their leases. Nodes that run while a bucket is emptied do not notice, and write their heartbeats
  into it. They refuse it at their next start. For a valid marker compare the format number and cluster id.
  Changes to unknown fields alone leave the identity unchanged.
- A feature is one object `cluster/features/<feature>`, created once, of one of two kinds: may-ignore or
  must-understand. Members list the features they know in their membership records.
  Under offline setup exclusion, `tool init` installs the may-ignore feature
  `change-recovery` on new buckets. For an existing cluster this requires
  `--enable-change-recovery` with its original setup file, after all previous
  writers have stopped and their writes have settled. The feature keeps
  prior readers compatible and prevents older programs from passing REWRITE.
  Section 7.1 describes the writer obligation. No running member participates
  in this offline operation. Live registration of any feature must
  publish the issuing tool's record at `members/tool-<id>` (section 4)
  before the final membership check. A reserved name alone supplies no record.
  Registration requires a complete membership check including the control
  plane and every participating internal tool, even before the first node
  joins. Every member must support the new feature. Identify the issuing
  tool by its cluster id, tool role and member id, regardless of list order. Exactly one record must
  identify it. Membership publication uses the same three fields. A node and a tool
  with equal member ids occupy separate entries. The issuer's advertised capabilities
  must match the issuing program, which must itself understand every registered
  feature (section 6.1).
- Exclude membership and capability changes, including rollbacks, from the final check through
  settlement of the create, even if its caller or process exits. A member joining or changing
  capabilities holds the same exclusion from a fresh marker and feature check through publication
  of its membership. An earlier startup check cannot authorize admission. Refuse either operation
  without this guarantee.
- The first write of a new field relies on the members, not on a waiting time. Running programs do not read the
  features again, so no interval makes them notice a registration. Each member declares the features it knows, and
  the registration of a feature requires that every member knows it. The writer verifies the marker and reads
  every feature page, including the exact registration in this bucket, before that write.
- A successful check requires the marker and the complete feature listing from the same bucket.
  An object under `cluster/features/` whose name does not fit section 4 fails the check,
  as an unknown must-understand feature does. It is neither skipped nor deleted. A feature
  requiring all members to have observed the registration states that condition in its definition.
  The evidence is a registration of each member that began after that of the feature.
  All members must support the feature before registration in either case.
- Reserved for later features, both must-understand: a namespace's registration naming another bucket for its
  data, and a jurisdiction.

Both objects are JSON. Coworkerd 0.7.2 to 0.7.17 use **format 2** for the shared marker
and every record carrying a format. Versions 0.7.0 and 0.7.1 require format 1.
Each refuses the other's bucket. Start with a fresh bucket and fresh node
directories. A node refuses a directory whose `cluster-id` differs from the
cluster id in the marker. The old key `cluster/format/1` belongs to a different layout.
Discard provisional buckets (format `1879048193`) and their setup files and node
directories before creating a fresh cluster. Never edit the marker in place.

| Object | Field | Value |
| --- | --- | --- |
| Both | `format` | An unsigned JSON integer token from 0 through 2^64 − 1, with no fraction or exponent |
| `cluster/bucket` | `clusterId` | 16 random bytes written as 32 lowercase hexadecimal digits |
| `cluster/features/<feature>` | `name` | The feature name from the key, in the form of section 4 |
| `cluster/features/<feature>` | `kind` | `may-ignore` or `must-understand` |

For example, format 41 requires `41`. Reject `41.0`, `41e0` and `"41"`.
The marker can represent zero. An initializer must reject a proposed format
of zero before sending the create, even when another initializer is racing
to create the marker. If a marker already contains zero, refuse it and leave
it in place. Never replace or delete it. Before enabling object data, require
a supported positive format. Reject zero in every term
record and end mark (durable data section 6.1).

Each listed field is required exactly once. Readers ignore unknown fields, even repeated ones. The marker
and feature readers accept up to 128 nested objects and arrays including the outer object. Ordinary traffic
reaches this bound when a future extension nests 127 containers inside one of these otherwise flat records.
Every setup draws exactly 16 bytes. The format number changes only by a format decision, so traffic cannot
exhaust it.

The node's data directory has a local file with one field.

| File | Field | Value |
| --- | --- | --- |
| `cluster-id` | Cluster id | The 32 lowercase hexadecimal bytes of `clusterId`, without quotes or a newline |

On first join, verify the marker and features before creating the file exclusively.
At every start, check any existing file against the verified cluster id and flush
the file and its directory before reading change heads or serving requests.
A truncated file, extra bytes or another id stops startup. Never overwrite the
binding. The separate membership registration check still applies.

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

### Node registration

For peer admission read the create-only registration at
`members/<node id>/epochs/<epoch>` (section 12). The key uses a ten-digit decimal epoch. The following fields belong to the same JSON object as the
[ordinary membership fields](cluster-state.md#3-membership).

| Field | Value |
| --- | --- |
| `nodeId` | Node id from the key |
| `epoch` | The positive epoch from the key as a JSON integer |
| `instance` | The nonempty process instance string for this epoch |
| `role` | The string `node` |
| `clusterId` | The 32 lowercase hexadecimal digits from the admitted bucket |
| `knownFeatures` | Array of distinct feature names in the form of section 4, possibly empty |

Each field above occurs once. Ignore unknown fields. Older records stay
readable under section 12, but a missing field supplies no peer identity.
Match the node id, epoch and instance to the live member before comparing
cluster ids. A confirmed mismatch stops the node. Never infer these fields
from a heartbeat, a recovery address or a message from a peer. Removing
a member invalidates outstanding checks even if it returns with the same
identity. A new registration is required to change capabilities.

The node holds the local `cluster-id` file under an exclusive lock while
running. Its sibling `node-registration` contains the following lines in
order. Every line ends in LF. Replace the file atomically, flushing the
replacement before renaming it and the directory afterwards, before
sending a registration. A local lock alone cannot exclude other writers
to the bucket or settle an earlier process's outstanding request.

| Line | Value |
| --- | --- |
| Cluster | The 32 lowercase hexadecimal digits from `cluster-id` |
| Node | The node id for this directory |
| Previous registration, if present | Most recent verified epoch, one space and its process instance |
| Proposed registration | Proposed epoch, one space and its process instance |

Epochs are positive unsigned 64-bit decimal numbers without leading
zeros, in increasing order. The node generates its local instances as
32 lowercase hexadecimal digits. Ordinary re-registration needs both
rows so that a crash before the new publication leaves proof of the
previous winner. Before replacing this file, keep a hard link to the
snapshot containing the verified winner as `node-registration.<epoch>`,
using its unpadded decimal epoch. Flush the directory before replacement.
Never overwrite a link or use it as authority to serve. This keeps one
small snapshot per confirmed epoch, independent of tenant count. A sole
holder can restart repeatedly before returning to an old term and still
prove the original identity by exact lookup. One restart per day adds
at most 365 such entries in an ordinary year without other epoch changes.

Two more local files protect one outstanding conditional create. They
add no bucket keys.

| File | Contents |
| --- | --- |
| `node-registration.request` | Exact bytes of the proposed registration object, including the fields of the process that prepared it |
| `node-registration.pending` | Exclusive hard link to the flushed `node-registration` snapshot whose last row names the request |

Before sending, flush the request file and its directory, create the link
without replacing an existing entry and flush the directory again. The
link commits the reservation. Never replace its snapshot or request while
the link exists. A request without a link is ignored. A pending link to
another file, an unreadable or malformed request, or a request that does
not match the snapshot's cluster, node, instance and epoch stops startup.
The request must fit the object client's 64 MiB read limit. Only one is
kept per node. An ordinary record with an address and a few feature names
uses hundreds of bytes.

A successful create settles the request. After a lost reply, only a
successful read of the exact key or a successful create settles it.
If the gate finds the winner while checking directory continuity, settle
immediately without sending another create. A different winner does
not prove this directory's identity. Remove the link and flush the
directory before removing the request file. A crash, cancellation,
timeout or negative read cannot settle the request.

A winner blocks a late conditional create only while the key is occupied.
Pruning keeps the newest two registrations, so epoch 2 can be removed
only after epoch 4 has registered. A late create can then restore the key
for 2 without reopening the local request or granting service under 2.

At the ordinary registration retry interval, run the complete gate again
under this process's ownership and exclusion. Check directory continuity,
replacement, departure, retirement and current bucket admission. The only
permitted write while pending is the same conditional create at the same
key with the stored bytes. Never regenerate them from the new address,
clock, capabilities or feature set. After a conditional refusal read the
key to establish its winner. A replay sends no heartbeat and grants no
service under that epoch. List again and propose a fresh epoch with the
live process's instance, retaining the verified winner as the previous
registration.

When a create already succeeded and only the read-back failed, the same
process may verify the original candidate again through the complete gate.
Require byte equality and current authority before activation. Do not
resend that confirmed create or adopt it just because its instance matches.

The newest registration check reads all pages under this node's
`epochs/` prefix, keeping one page and the continuation history.
With full 1,000-key pages the incremental listing guard would need
over 131 million unpruned registrations to run out of continuations.
An incomplete listing blocks registration.

## 12. What nodes write about themselves

The registration, heartbeat and state summary store `epoch` as a positive JSON integer.
Use JSON integers for `startedAtUnixMs` and `writtenAtUnixMs` in membership records.
In the summary, `deployment.progress.through` maps each writer to a JSON integer
change sequence. The public deployment API continues to use decimal strings.
The presence of `.draining` suffices to announce a drain.

### Durable Object usage estimates

Each node overwrites `nodes/<node id>/durable-usage` with a JSON object
without a `format` field. Each publication replaces the entire estimate.

| Field | Value |
| --- | --- |
| `nodeId` | Publishing node's id as a string, as in the key |
| `publishedAtUnixMs` | Publication time in milliseconds since the Unix epoch, a JSON integer |
| `tenants` | Object mapping tenant ids to positive unsigned 64-bit byte counts written as unpadded decimal strings. Omit zero counts. An empty estimate uses `{}`. |

A node adds its current local counts to the last estimates read for
other nodes, identified by the key. A failed read can leave an old
estimate in use. The timestamp does not expire it. The resulting
`durableObjectBytes` quota check can lag writes and deletions. Hourly
usage rows are accounted for separately.

### Usage

The node samples each tenant's count of accepted Worker console lines
since the log drainer started. Charge each increase once to the UTC hour
of the sample, starting from zero for each new drainer. A line
accepted at 12:59:59 and first sampled at 13:00:01 belongs to the 13:00
hour. A second sample with the same count adds nothing.

An accepted line counts as kept even if it never reaches disk or is
evicted later. Count the loss once as an eviction. A line refused by the
queue or the tenant's rate check counts only as a drop.

A draining node takes a final sample and writes its last counts before
leaving. If the node stops without draining, accepted lines it has not
yet sampled go uncounted, even if they reached disk. The history stays
on the node. Recovering it after restart adds no usage.

In 0.7.0 the maximum retention period for hourly usage is
744 hours (31 days). The node treats zero and any value above 744 as
744 hours and reports the effective period at startup. The configuration reference
and release notes must explain that zero no longer means unlimited retention.
Operators who need older data must export it within 31 days.
Export usage before deleting a tenant because once the permanent mark
exists, `GET /v1/tenants/{id}/usage` returns 404 and no API guarantees
access to that tenant's retained hours.

Compute the configured cutoff by subtracting the retention period from the
current time and rounding down to the start of the UTC hour. At 12:30 UTC
with a 744-hour period this gives 12:00 UTC 31 days earlier. Including the
current hour, continuous traffic can span 745 UTC hours.

Each node records its first retained hour with create-only markers named
`nodes/<node id>/usage-retention/<first retained hour>`, ordered by UTC hour.
Inventory and cleanup read the bound from the bucket even when the node is
offline or retired. List the node's entire `usage-retention/` prefix and use
the greatest confirmed marker. A complete listing with no marker means the
node has sealed no hour. An incomplete listing proves neither a bound nor
its absence. Defer cleanup if the check fails.

Before cleanup, use the later of the recorded bound and the configured
cutoff across all pages of a sweep. If there is no marker,
use the configured cutoff.
Keep the cutoff hour. An hour expires when its end is at or before the
effective cutoff. Publish and verify the new marker before issuing the
first deletion it permits. History excludes the expired hour as
soon as its final check sees that bound, even if some rows still exist.
Prune only markers strictly older than a confirmed successor. A delayed
older create cannot lower the bound. The greatest marker stays readable
even after retirement. Reading the bound costs one prefix listing per node.
Each node leaves one small object permanently.

The bound never moves backward, even after a restart, a clock rollback or
a change of retention period.
A sealed hour never reopens. For a charge before the bound, log that the hour
is outside retention. Neither write the charge nor move it to another hour.
The configuration reference must explain that after an increase in retention,
history starts at the existing bound and grows from there.

Each node writes its counts for one tenant and UTC hour as a create-only
JSON row at `nodes/<node id>/usage-rows/<tenant id>/<hour>/<revision>`.
This node, tenant and hour form one share. The hour has the form
`2026-01-02T03`. The first row has revision 1 and contains the node's own
counts for that share. To find the prior revision, list only that share's
revisions. The key uses ten decimal digits for the revision, starting at
`0000000001`. Each row gives absolute counts. Never add
revisions together.

| JSON field | Value |
| --- | --- |
| `format` | The number 2 |
| `nodeId`, `tenantId`, `hour` | Strings equal to their key components |
| `revision` | The positive revision from the key as a JSON integer |
| `requests`, `logLines`, `egressBytes` | Unsigned 64-bit counts as unpadded decimal strings, including `"0"` |
| `cpuMs`, `isolateMs` | Finite nonnegative JSON numbers in milliseconds |

Require every listed field exactly once. Apply section 5 rule 6 to the
version and unknown fields.

Serialize writes under the node writer fence. Exclude earlier writers
and settle their outstanding creates and deletes or fence them so they
cannot land. A timeout, restart or quiet interval alone proves nothing.
Advance by one from the greatest revision. An identical retry of the latest
row succeeds. Reject a stale revision, a gap or different counts at the same
revision. After a lost reply confirm the same key and counts before advancing.
Only after confirming revision r + 1 does the writer delete revision r.
If the delete fails or a delayed create restores r, readers still select
r + 1. Retention cleanup removes all revisions of each expired share.
With one flush per minute, a tenant active for 744 complete hours normally
leaves 744 rows per node, plus the current hour.

A failed or timed-out store read fails the entire history request with
the store-unavailable error. This includes a page, a row, a node listing
or a retention check. Return no hours or total, even if some rows were
read successfully. Discard the partial result.

Reconcile each node's rows in this order.

1. For a single tenant, list only that tenant's row prefix on the node.
   Across all pages select the highest revision of each share regardless
   of page order. Read the selected row. Never fall back to an earlier
   revision, even if a fresh listing shows only older rows.
2. If the highest listed row is confirmed absent, list that share's
   revisions afresh and read the highest. If that row too is confirmed
   absent, repeat once. The limit is **two fresh listings per share per
   request** after the original listing. The share is unresolved if a
   fresh listing shows no revision at least as high as the missing one
   or if the row is still missing after the second fresh listing.
3. Start listing the node's retention markers only after its last relevant
   page and any rereads. Finishing an earlier listing now can miss a marker
   published between pages. Check the current bound even if the node has
   left. Suppress every share before the bound, including unresolved ones.
   Keep the hour at the bound.
4. If any retained share remains unresolved, fail the whole request with
   the store-unavailable error and return no hours or total. Otherwise
   count each retained share once.

For example, the last page lists a row for 6 requests. The writer confirms
7 and prunes 6 before the read. The first fresh listing finds 7. The
writer confirms 8 and prunes 7 before that read. The second fresh listing
finds 8. If the reader gets 8 and the hour is retained, count 8. If 9
replaces 8 and the read finds 8 gone, make no third listing. A retained
hour then fails the request. If the final bound shows the hour expired,
suppress this share and deliver the others.

A busy share normally changes once a minute during its hour and once
more just afterwards. Each fresh listing is followed immediately by its
read. For both retries to miss, a flush must fall between each listing
and read. This can happen when reads take about a flush interval.

Return hours in UTC order. For a tenant's hourly total, each node
contributes as observed during the query. The sum can mix observation
times and need not match the total at any single instant.

For each hour consider every node whose retention prefix the query lists.
Include live, offline and retired nodes, even those without rows. A retired
node's sole remaining marker still supplies its bound.

The incomplete mark on an hourly total warns that it may be smaller than the
amount recorded. It applies only when the query delivers at least one count
for the tenant and hour. Mark that total incomplete if the query suppresses
an expired contribution or the hour precedes any such node's first retained
hour, even when cleanup already removed the row. If every contribution is
expired or absent, omit the hour entirely. Return neither a zero nor an
incomplete mark for it. The bounds read above suffice. No new field or
coordination between nodes is needed.

Suppose A recorded 5 and B recorded 7 for the same tenant and hour. Check A
while it retains the hour. Then A seals the hour, B seals it and the query
checks B. The total goes from 12 to 7 to 0, yet the query returns **5 marked
incomplete** in either page order. The same result holds if B alone sealed
the hour before the query and A retains it throughout.
Conversely, if the query finds A's contribution expired and B's retained,
it returns **7 marked incomplete**. A query that finds both expired omits
the hour.

In ordinary use this affects hours at the retention boundary while cleanup
has advanced further on some nodes than others. An older marker on a retired
node leaves hours at or after its bound unaffected.

For the `total` in a `usage` reply, sum each delivered hourly count once.
In tenant details, `usageLast24h` is the `total` for that tenant over the
last 24 hours. Given the same observations for that range, return the same
counters and flags in both replies. Preserve integer counts exactly.

If any required integer sum exceeds 2^64 − 1, fail the request and return
no total. Apply this to an hour across nodes, a range across hours and
tenant details alike. Never wrap, round, saturate or change a flag
to hide overflow. In either order, adding zero to 18446744073709551615
returns that exact count and adding one fails. Ordinary usage stays well
below this limit. Even 1 TiB of egress per node per hour on 1,000 nodes
for 24 hours totals 24,000 TiB.

| Hours returned after a successful read | Total |
| --- | --- |
| All complete, at least one returned | `complete: true` with counters |
| At least one incomplete hour | `complete: false` with the sum of the delivered counts |
| No hours | `complete: true`, no usage counters |

A recorded zero is a numeric count. Omitted hours add neither counts nor
marks. For example, if H delivers 5 marked incomplete and H+1 delivers
8 complete, the total is 13 marked incomplete in either page order. If
H is omitted because every share has expired, the total is 8 and complete.

The source may revisit pages or set candidates aside by node, hour and tenant.
It must state how much it holds during reconciliation and when ordinary traffic
reaches that bound.

Heartbeats, drain marks, suspicion records, status summaries and usage are written
by nodes and kept for a limited time. A node's membership record is written by the node as well and stays until
a later registration of the same node replaces it or its id is retired (rule 2 below; section 11). They are not
part of the fixed format; when their form changes, readers accept both forms for the retention time (at most 31
days, for usage). Keep the greatest usage retention marker readable indefinitely.

The membership registration at `members/<node id>/epochs/<epoch>` and the
state summary at `members/<node id>/<epoch>.summary` have no `format` field.
This is an exception to section 4. Use their required fields,
registered features and the overlap rule above. Never infer a peer
identity from a registration missing a required field (section 11).
Records that specify a `format` field keep it, including the permanent
retirement record below.

Alarm locators are another exception. Keep reading each locator
until it can be retired under durable-data-format.md section 11, even after that
compatibility window. Three rules hold:

1. Each object is bounded and does not grow without limit with the number of tenants.
2. A node that leaves for good, or that an operator declares lost, gets `cluster/retired-nodes/<node id>`,
   created once: the node id, the time, the reason and who asked. A retired id cannot register again, a member
   with a retired id is ignored, and a node that finds its own id retired stops for good. Only after that record
   exists are the node's membership record and its `nodes/<node id>/durable-usage` removed; this order makes a
   late delete harmless. Hourly usage objects stay for their retention time. Before permanent departure the
   node closes partner append admission across restarts, settles admitted appends,
   uploads all live data still owed and completes durable settlement for superseded
   partner records, permanently deleted facets and deleted namespaces
   (durable-data-format.md, sections 6.1, 6.3 and 6.4). An operator can retire an unreachable node only
   after preventing further activity under that id and waiting out its membership leases (section 6.4
   of the same document). A node checks retirement after registration and before using a new epoch.
   Require a confirmed create of a valid record or a verified read of the exact key,
   bucket format and node id before waiving a wait or cleaning up. Only confirmed
   absence permits use of a new epoch. An inconclusive check blocks activation,
   waiver and cleanup.
   Remove only recognized membership records for that id and its exact durable
   usage object. Leave probes, unknown names, retention markers, hourly history
   and its supporting evidence alone.
3. A tenant id, a namespace id and a node id in these objects are the identifiers of sections 8 and 9.

`cluster/retired-nodes/<node id>` is a JSON object. Each listed field is required exactly once; readers ignore
unknown fields, even repeated ones.

| Field | Value |
| --- | --- |
| `format` | The bucket format number as a decimal integer from 0 through 2^64 − 1 |
| `nodeId` | String matching `<node id>` in the key, in the form of section 4 |
| `retiredAtUnixMs` | Time of retirement in Unix milliseconds as an unsigned JSON integer |
| `reason` | Non-empty UTF-8 string without NUL, at most 1,024 bytes, recording why the node was retired |
| `requestedBy` | Non-empty UTF-8 string without NUL, at most 1,024 bytes, identifying who asked for retirement |

The retirement reader accepts up to 64 levels of nested objects and arrays, counting the outer object itself.
Ordinary traffic reaches the 1,024-byte text bound when an operator supplies a long explanation or requester
identifier, and reaches the 64-level nesting bound only when a future extension nests 63 containers inside this
otherwise flat record. Membership cleanup lists `members/<node id>/` requesting 1,000 keys per page; assuming full 1,000-key pages
(more pages if the store returns shorter pages), ordinary traffic reaches a second page when a long-lived node
accumulates more than 200 membership epochs before retirement, and reaches the 100,000-page scan limit only
after tens of millions of uncleaned epochs.

### Control plane and tool membership

The control plane advertises its address and capabilities together at
`members/control-plane-<id>`. The name `members/tool-<id>` is reserved
for a participating internal tool. No 0.7.0 command registers a feature,
so tools do not publish this record in 0.7.0. Neither name has a slash
after `members/`. An epoch under `members/tool-a/` belongs to the node
`tool-a`. A tool record never supplies a control-plane address or a node
for placement.

| Field | Value |
| --- | --- |
| `clusterId` | The admitted bucket's 32 lowercase hexadecimal digits |
| `role` | `control-plane` or `tool`, matching the prefix |
| `memberId` | The exact `<id>` in the key |
| `knownFeatures` | Array of distinct feature names in the form of section 4, possibly empty |
| `instance` | Control plane only. The existing process instance string |
| `addresses` | Control plane only. The existing array of host addresses |

Each applicable field occurs once in the JSON object. An older address
record alone supplies no evidence of feature support. Identify a member
by cluster id, role and member id together. A node, a tool and a control
plane may all use the same id.

Both flat names use the existing control-plane id limit of 128 bytes.
An id consists of one or more ASCII letters, digits, dots, hyphens or
underscores, excluding `.` and `..`. A generated control-plane id uses
32 lowercase hexadecimal digits. Ordinary starts stay below the limit.
A descriptive id made from a long host and process name can reach it.

The control plane keeps the address reader's limits of 16 KiB for the
complete record, 128 bytes for the instance and 64 addresses of up to
255 bytes each. A host with many network interfaces can fill the address
list. A long host name followed by the process id can fill the instance
field. Numeric IP addresses and an empty feature list normally leave
most of the record budget free.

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
