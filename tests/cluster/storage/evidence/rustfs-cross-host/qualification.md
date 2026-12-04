# RustFS 1.0.7 distributed qualification

The four-member, three-host RustFS 1.0.7 configuration passes the correctness
criteria set for [#318](https://github.com/coworkerd/coworkerd/issues/318#issuecomment-7406790407)
in the scenarios recorded here. Across the storage matrix, product tests and
[upstream lock assessment](https://github.com/coworkerd/coworkerd/issues/190#issuecomment-7386857782),
no two conditional writers succeeded for one key, no acknowledged write was lost,
and no successful read returned bytes that differed from the acknowledged bytes.
The [matrix](README.md) identifies the tested versions, faults and receipts.

## Read availability and Coworkerd recovery

One gateway returned an explicit 503 on the first GET after reporting ready. The
other three returned the winning bytes and the first gateway later returned the same
bytes. The retained receipt lacks a request ID and S3 error code. The internal cause
is unresolved. The readiness endpoint checks shared-lock and storage quorum using
node observations. It does not check the object itself. Two instrumented matrix
repeats and three focused restart cycles returned the expected bytes on all 1,380
post-healing reads. [Diagnosis and receipts](diagnosis.md)

Coworkerd already retries S3 GETs and listings that return `503 SlowDown` or
`503 ServiceUnavailable`. The shared client defaults to three retries with jittered
backoff and a recovery deadline starting at the first qualifying 503. A caller can
impose a shorter deadline. A bare 503 returns to a GET or listing caller immediately. RustFS returned 19
503s without an S3 code during the direct fault run. The old first-read receipt
cannot establish whether its 503 carried a code. The product retry gap is tracked
in [#343](https://github.com/coworkerd/coworkerd/issues/343).
[Retry classification and budget](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/common/object-store.c%2B%2B#L212) ·
[Send loop](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/common/object-store.c%2B%2B#L443) ·
[Client defaults](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/common/object-store.h#L42)

| Read path | Behavior after the client exhausts its retry budget |
| --- | --- |
| Tenant index and manifests | The failed poll leaves an already applied view in place. The next poll can read the revision again. [Node reads](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/node/desired-state-store.c%2B%2B#L538) · [Manifest application](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/node/desired-state-store.c%2B%2B#L638) |
| Shard epochs | A failed owner hint or epoch read is a storage error. An unresolved takeover returns an explicit refusal. [Shard ownership](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/node/durable-shards.c%2B%2B#L440) |
| Durable Object manifests and log segments | Recovery reads use the same object client and validate the data before using it. The recovery metadata path can also time out at the caller's deadline. [Object manifest read](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/node/durable-log.c%2B%2B#L5106) · [Segment and recovery metadata reads](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/node/durable-log.c%2B%2B#L7234) |

## Conditional write outcome

The outcome run included 48 direct S3 races. Thirty-seven had one winner. All
512 reads of acknowledged values matched. In the remaining eleven races, no
writer got a success response. Ten left the original state intact. In the
eleventh, a conditional create during the 3/1 partition reached storage and its
client received no HTTP response. All four gateways subsequently returned that
writer's bytes. Across the run, the bytes of all 31 writers that received explicit
503 responses were absent. Twelve responses carried `ServiceUnavailable` and 19
carried no S3 code. The applied write had no HTTP response, and read-back settled
its outcome.
[Direct S3 outcome receipts](storage-write-outcomes.jsonl)

In the product repeat, five Durable Object write requests returned 503. After
healing, all three ingresses agreed that each of those keys was absent. All 46
acknowledged keys read back correctly through every ingress.
[Product outcome receipts](product-write-outcomes.jsonl)

When a conditional create returns a retryable 503 or the response is lost, the
product client reads the key before replay. A matching value confirms the create.
A different value means another writer won. Failure to read the key leaves the
result unresolved and does not authorize another write. The existing test covers
a create applied despite a 503, with a transient 503 on the first read-back.
[Conditional create implementation](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/common/object-store.c%2B%2B#L811) ·
[Read-back test](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/common/object-store-test.c%2B%2B#L557)

## Deployment and test boundaries

Three attempted deployments returned explicit 503 responses during storage faults.
After healing, each left the earlier active version and version list intact. A
single resubmission after checking state served one new version on all three
ingresses. The deployment recovery experiment used an explicit client
resubmission. In the outcome repeat, the resubmission after the whole-store
restart itself returned 503 while waiting for an object-store response. The
active version and version list then showed the new version once, all three
ingresses served it, and all four gateways agreed on the revision listings and
bytes. This is a product reporting gap. The deployment returned a failure after
a timeout even though the version took effect. The evidence harness resolved the
outcome by reading version state. Product-side resolution is tracked in
[#344](https://github.com/coworkerd/coworkerd/issues/344). The receipt does not
identify the precise storage request that timed out.
[Deployment recovery records](product-deployment-recovery.jsonl) ·
[Outcome repeat](product-write-outcomes.jsonl)

The product checks apply to the observed keys, revisions and ownership snapshots.
The deliberate owner handoff covered a paused storage member. The bounded full
volume case used tmpfs to test exhausted capacity. The direct probes exercised the
product's storage contract using normal restart, pause, partition and capacity
faults. The upstream assessment records lock-related availability failures without
reported conflicting successful writers.
