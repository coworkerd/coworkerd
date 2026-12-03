# Coworkerd 0.6.0 object storage acceptance

This evaluation covers healthy RustFS 1.0.7 and SeaweedFS 4.48 with the official Coworkerd 0.6.0 package.
RustFS uses four storage containers on one Docker Engine, with separate volumes. The suite covers the
three-node quickstart, two isolated tenants, deployment and rollback, index convergence through control
plane restart, SQL atomicity, Coworkerd ownership and recovery, and peer WAL acknowledgement.

The hosted compatibility-only run at `f9cf51f088056874e4065d849b01306241fba2f1` ran RustFS and
SeaweedFS sequentially on the same runner. Both direct probes passed with 20 creates, 140 precondition
outcomes and zero exceptions each. SeaweedFS passed **6/6** cases. RustFS passed **5/6** and the job
**failed** after six named HTTP 503 responses in its separate relay fixture.
[Hosted run 46288925547](https://github.com/coworkerd/coworkerd/actions/runs/46288925547)

The earlier hosted compatibility-only run at `c84b0be06af86d90c9f25f5b6fb16566e8c71eed` also
failed. The direct RustFS probe reported 11 unattributed exceptions in 160 creates. A separate RustFS
relay fixture failed on three named HTTP 503 responses. SeaweedFS passed all six cases with relay-based init probes.
[Hosted run 46271987162](https://github.com/coworkerd/coworkerd/actions/runs/46271987162)

The hosted paired baseline completed both relay-based compatibility suites at **6/6**. Both backends passed paired
sampling and direct S3 correctness. RustFS met every six-second completion window. SeaweedFS missed all
eight windows in the 16-writer shared-key create pattern and met the other 56 windows. Both archives
identify the tested checkout as `d0c94df6574a380613b1f5343264b38cadb035a9`.
[Hosted run 46255571533](https://github.com/coworkerd/coworkerd/actions/runs/46255571533)

## Re-run compatibility on a main build

Dispatch the [object storage acceptance workflow](../.github/workflows/storage-acceptance.yml) with
`scope=compatibility`. Leave `product_head`, `ci_run` and `ci_job` empty to use the official release.
Set all three to use a main commit and its successful Linux CI build while the `cluster-inputs` artifact
is available. The workflow verifies the recorded checkout, source tree, archive digest and runtime members
before constructing the product image. The full comparison runs on one hosted runner, one backend at a time.

The main-build comparison exercises the direct native check, the same three-node quickstart and deployment,
the SQL and Durable Object cases, and the separate peer-ack relay fixture. Coworkerd owner recovery runs
with the storage nodes healthy. The artifact records the native terminal outcomes and available retry counters,
the separate relay observations, each case's result, and the exact product and harness sources.

## What the revised suite checks

- In each backend's main compatibility fixture, the unmodified packaged `coworkerd check storage` runs
  during init directly against the `storage` gateway. The hosted compatibility job runs both backends
  sequentially on the same runner. The suite checks the effective endpoint, preserves the native counts
  and fails if any create exception is unattributed, even when every key has one winner. The separate
  peer-ack fixture retains its HTTP relay trace for each backend.
- The quickstart checks the effective endpoint and the same newly deployed tenant-index revision on each
  RustFS client. Nodes 1–3 use `storage`, `rustfs-2` and `rustfs-3`; the control plane uses `rustfs-4`.
  The suite also verifies that the control plane issued storage requests during the quickstart and that all
  three node ingresses serve the deployed content.
- The direct S3 client's reads and ListObjectsV2 use host-only presigned URLs. PUT and DELETE sign host,
  date and payload hash. The conditional header is sent separately, matching the packaged client.
  Each RustFS gateway verifies the winning bytes and ETag as well as immediate LIST, Date and LastModified.
- Per-node credentials must receive `403 AccessDenied` when attempting to overwrite or delete an existing
  protected object or list the bucket without a prefix. The suite verifies that denied mutations retain
  the original body and ETag. Protected objects include another node's keys, the confusable `node-10`
  prefix, cluster state, tenant state and code. [Versioned policies](guide/install.md#rustfs-evaluation)

In both job modes of run 46255571533, all four product clients applied tenant-index revision 9. RustFS's control plane issued
240 storage requests during the compatibility quickstart and 238 during the paired quickstart. SeaweedFS's
control plane issued 246 in each mode. Its four product clients used the single `storage` gateway.
The compatibility takeover preserved the confirmed counter and moved the owner to a higher epoch on
each backend. [Compatibility artifact](https://github.com/coworkerd/coworkerd/actions/runs/46255571533/artifacts/15307658123)

| Store | S3 gateways checked per job | Identity assertions per job | Protected PUT denials | Protected DELETE denials | No-prefix LIST denials |
| --- | ---: | ---: | ---: | ---: | ---: |
| RustFS | 4 | 524 | 84 | 84 | 12 |
| SeaweedFS | 1 | 128 | 21 | 21 | 3 |

All tabulated denials returned `403 AccessDenied`. The allowed, read-back and denied assertions ran on
each listed gateway with a separate identity per Coworkerd node and a bucket-scoped deployment identity
for RustFS. [Paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46255571533/artifacts/15308359172)

### Direct native storage probe

In run 46288925547, both main fixtures used the same unmodified package on one Linux amd64 runner,
RustFS first. Both connected directly to `http://storage:8333` and each reported one created outcome
per key for all 20 keys.

| Direct fixture | Native `200` | Native `412` | Unattributed exceptions | Gate |
| --- | ---: | ---: | ---: | --- |
| Run 46288925547, RustFS | 20 | 140 | 0 | Pass |
| Run 46288925547, SeaweedFS | 20 | 140 | 0 | Pass |
| Run 46271987162, RustFS | 20 | 129 | 11 | Fail |
| Local arm64 at `c84b0be`, RustFS | 20 | 140 | 0 | Pass |

In the earlier hosted run 46271987162, the direct RustFS fixture finished init on its first attempt
and reported `contract.ok`, `conditionalPutAtomic` and
`policy.ok` as true. It counted exactly one created outcome for each of the 20 keys. The suite's
separate zero-error gate failed. [Packaged probe exit checks](https://github.com/coworkerd/coworkerd/blob/e949e6422e45c464ef2d678a717e7937541265fa/node/storage-probe.c%2B%2B#L152-L173)

These are logical create outcomes. The product can return `200` or `412` after reading back a key,
so the direct result does not give wire-level PUT response counts. Each fixture used the official
release for its architecture. The 11 earlier exceptions remain unattributed. Both local compatibility
suites at `c84b0be` passed **6/6**. In run 46288925547, RustFS also passed quickstart with graceful
takeover, S3 consistency and identities, SQL atomicity, and Coworkerd owner-loss recovery.
[Same-runner compatibility artifact](https://github.com/coworkerd/coworkerd/actions/runs/46288925547/artifacts/15321562324)

The redacted direct-fixture logs counted a `request-timeout` match and a `permission-denied` match
in four init lines. The setup and four gateway summaries had no allowlisted category or HTTP error
matches. These summaries count fixture-wide text matches. The packaged init JSON records expected
policy denials, which can match the permission category. The artifact provides no request or phase
correlation for either label. The direct exceptions' HTTP status, transport stage and cause remain
unresolved. [Diagnostic summary code](../tests/cluster/storage/native-probe.mjs) · [Packaged policy check](https://github.com/coworkerd/coworkerd/blob/e949e6422e45c464ef2d678a717e7937541265fa/node/storage-probe.c%2B%2B#L105-L125)

### Relay traces and native retry behavior

In run 46288925547, the separate RustFS peer-ack relay recorded 20 HTTP `200` replies, 134 HTTP
`412 PreconditionFailed` replies and six HTTP `503 ServiceUnavailable` replies. The six 503s were on
synthetic round index 12, for writers 0, 1, 2, 3, 4 and 6. Packaged init completed. The suite's own
probe assertion then failed, so the WAL peer-ack assertions did not run. The SeaweedFS relay recorded
20 HTTP `200` replies and 140 HTTP `412 PreconditionFailed` replies. Its WAL peer-ack case passed.
[Same-runner compatibility artifact](https://github.com/coworkerd/coworkerd/actions/runs/46288925547/artifacts/15321562324)

In the earlier run 46271987162, the separate RustFS peer-ack relay recorded 20 HTTP `200` replies, 137 HTTP
`412 PreconditionFailed` replies and three HTTP `503 ServiceUnavailable` replies. All three 503s
were on synthetic round index 12, for writers 2, 6 and 7. Packaged init completed and the suite's
probe assertion stopped the WAL case in that run too. The relay replies establish the HTTP status
for their respective fixtures. The 11 direct exceptions remain unattributed.
[Earlier compatibility artifact](https://github.com/coworkerd/coworkerd/actions/runs/46271987162/artifacts/15314896070)

A deployment that needs a contended conditional create can fail when RustFS returns a complete
`503 ServiceUnavailable` like the relay observed, because Coworkerd 0.6.0 reports that create as
failed without retrying that response.

In run 46255571533 the compatibility job traced two init fixtures per backend, including the peer-ack fixture. The paired
job traced one per backend. Each of these six traces contained 160 PUTs with one `200` per key for 20
keys and 140 `412 PreconditionFailed` replies. Each also recorded 20 `204` cleanup deletes. The native
summaries and raw traces agree, with zero unclassified exceptions or observed transport failures.

The init observer terminates HTTP and forwards requests through a separate upstream connection pool.
It preserves the signed request target and Host and records only the synthetic probe ID, round, writer
number, method, elapsed time and status, bounded S3 code or transport symptom. URLs, credentials and
payloads are excluded from its output. The extra hop can change connection reuse, close propagation and
timing, which can hide behavior seen by a direct client. Errors before a request reaches the relay are
outside its view. The trace also has no native exception details or backend execution stages.
Coworkerd nodes, the control plane and the timed S3 client connect directly to storage.
[Init observer](../tests/cluster/storage/probe-relay.mjs)

Coworkerd 0.6.0's concurrent probe catches a `kj::Exception` from `ObjectStore::create` and reports
only `error`. Four of the six earlier untraced
RustFS fixtures reported 6 or 7 errors out of 160 calls. All six SeaweedFS fixtures reported 20 successful
creates and 140 precondition failures. The legacy archives have no per-request native response trace.
Each RustFS fixture still counted one successful create per key. The status and cause of those earlier
exceptions remain unresolved. [Packaged probe source](https://github.com/coworkerd/coworkerd/blob/e949e6422e45c464ef2d678a717e7937541265fa/common/object-state.c%2B%2B#L319-L365)

A first `200` succeeds and a first `409` or `412` reports that another writer owns the key. Any other HTTP
status throws with its status and S3 code, when present, with no create retry for that reply. On a transport exception,
the client reads the key back. A `200` read-back compares the bytes to decide who wrote it. A `404` after
the first attempt allows one more create on a new connection. After an unanswered or conflicting second
attempt, read-back decides again, and a still-absent key fails. The read-back's GET, like other reads and
DELETE, may retry an exchange exception once on a new connection. [Create and read-back source](https://github.com/coworkerd/coworkerd/blob/e949e6422e45c464ef2d678a717e7937541265fa/common/object-store.c%2B%2B#L637-L678) · [Exchange retry source](https://github.com/coworkerd/coworkerd/blob/e949e6422e45c464ef2d678a717e7937541265fa/common/object-store.c%2B%2B#L318-L337)

Direct-path attribution needs per-attempt evidence. An opt-in diagnostic in the product could record
the operation and attempt by synthetic round and writer, whether the connection was fresh or reused,
the failure phase (connect, write, response headers, response body or read-back), the HTTP status
seen at headers, whether the body completed, and an allowlisted S3 code. Recording the read-back
outcome and final create classification before the probe collapses exceptions would distinguish a
rejected PUT, a lost or incomplete response, and a failed recovery read. A gateway can corroborate
which response it produced when an existing request identifier can be correlated in memory. Retained
records can use synthetic IDs and fixed categories and omit URLs, signing headers, object contents
and raw exception messages. These diagnostics would keep the direct connection and the zero-error
acceptance gate.
Packaged probe output and its init and validate checks are tracked separately in [#215](https://github.com/coworkerd/coworkerd/issues/215).

### Healthy comparison after the client retry change

The released package in the preceding tests predates the client retry change in #224. A later,
separate run used binaries from its merged main commit `dbfedb3b5d773e05cfda86f8cd3e1f937f76d914`.
RustFS 1.0.7 and SeaweedFS 4.48 each completed 20 direct probe rounds with one winner per round,
140 precondition outcomes, and zero terminal create errors. Both served two successive deployments
at the expected tenant index revision on all three ingresses. Both reported zero `confirmedAfter503`
and zero repeated PUTs. Separate relay observations also recorded zero complete 503 replies.
The run covered packaged init and deployments on healthy stores. The complete compatibility suite
was run against 0.6.0, and recovery from an observed 503 was not exercised in this merged-commit run.
[Run 46334888848 and its evidence](https://github.com/coworkerd/coworkerd/actions/runs/46334888848/artifacts/15339797056)

## Revised paired measurement

The manually dispatched paired job ran RustFS then SeaweedFS on one dedicated Ubuntu 24.04 runner with
four Intel Xeon 6975P-C vCPUs. Both used the same product package, request bodies, dataset, write schedule,
product and client limits, and an aggregate storage limit of 2 CPUs and 3 GiB. Timed conditional writes go
to one gateway per backend.
For each pattern, one warm-up precedes eight rounds starting six seconds apart. The driver offers one,
two or sixteen concurrent writes per start. Create-if-absent has equivalent independent-key and shared-key
patterns at widths two and sixteen. `If-Match` rows cover an additional storage property. Coworkerd does
not currently send `If-Match`. [Product request signing](https://github.com/coworkerd/coworkerd/blob/e949e6422e45c464ef2d678a717e7937541265fa/common/object-store.c%2B%2B#L423-L481) · [Rerun instructions](../tests/cluster/README.md#object-storage-compatibility)

Timed PUTs have a dedicated HTTP Agent with no active-socket limit and no verification traffic. The driver
records whether a request entered the Agent queue, when it acquired a socket and when Node handed the request
to the transport. A queued request or a missed dispatch makes the sample invalid. Rounds use distinct keys
and may overlap in flight. Verification starts at the primary after the round's replies and repeats at all
gateways after the schedule. Sampling and storage correctness gate CI. The six-second reply and primary
verification target has a separate verdict. The complete request record retains valid late replies.

Each backend submitted and retained **336/336 valid HTTP replies** across 64 windows, excluding warm-ups.
Both recorded zero timed PUTs in the Node HTTP Agent queue. The latest handoff to transport was 3.921 ms
after the planned start on RustFS and 6.257 ms on SeaweedFS. This check covers the timed client's Agent.
The latency distributions still include client, network and server time. Separate rounds can overlap in
flight after a late reply.

| Request pattern | Replies per store | RustFS p50 / p95 / max (ms) | SeaweedFS p50 / p95 / max (ms) |
| --- | ---: | ---: | ---: |
| Create, 1 writer | 8 | 10.759 / 35.335 / 35.335 | 2.573 / 2.711 / 2.711 |
| Create, 2 writers on separate keys | 16 | 14.372 / 41.128 / 41.128 | 2.228 / 2.674 / 2.674 |
| Create, 2 writers on one key | 16 | 13.266 / 1,319.486 / 1,319.486 | 2.379 / 2.951 / 2.951 |
| Create, 16 writers on separate keys | 128 | 99.206 / 284.194 / 285.446 | 5.422 / 6.851 / 7.987 |
| Create, 16 writers on one key | 128 | 1,282.973 / 1,350.785 / 1,368.312 | 6,010.804 / 13,020.241 / 14,019.450 |
| If-Match, 1 writer | 8 | 11.402 / 12.114 / 12.114 | 2.292 / 2.566 / 2.566 |
| If-Match, 2 writers on separate keys | 16 | 15.750 / 17.384 / 17.384 | 2.252 / 2.583 / 2.583 |
| If-Match, 2 writers on one key | 16 | 13.974 / 1,278.776 / 1,278.776 | 2.307 / 2.871 / 2.871 |

Percentiles use the median and nearest-rank p95, so p95 is the maximum for samples of eight or sixteen.
Each shared-key round returned one `200`. Both two-writer create groups returned eight `412` replies,
with median 12.991 ms on RustFS and 2.604 ms on SeaweedFS. Both sixteen-writer create groups returned
120 `412` replies, with median 1,287.273 ms on RustFS and 6,013.308 ms on SeaweedFS. The 16-writer
winners' medians were 51.841 ms and 4.512 ms, respectively. Both stores passed winner, ETag and read-back
checks.

| Store | Valid replies | Replies within six seconds | Windows meeting six seconds | Completion target |
| --- | ---: | ---: | ---: | --- |
| RustFS | 336/336 | 336/336 | 64/64 | Pass |
| SeaweedFS | 336/336 | 269/336 | 56/64 | Fail |

On the SeaweedFS shared-key 16-writer pattern, 61/128 replies met the target and 0/8 complete windows
met it. All 67 late replies were `412 PreconditionFailed` and were already late when the client saw the
headers. Late reply counts by round were 9, 9, 5, 9, 9, 9, 8 and 9. Up to 12 PUTs from earlier rounds
were still in flight when a later round began. On RustFS, all 128 replies and all eight windows in that
pattern met the target. Both stores met the target in all two-writer windows. At sixteen writers,
the median interval from socket assignment or TCP connect, whichever came later, to response headers
was 1,281.720 ms on RustFS and 6,009.961 ms on SeaweedFS. This interval still includes client and
network time. The roughly 1.3 s contended RustFS observation recurred, and its internal cause remains
unresolved.
[Raw samples and per-window results](https://github.com/coworkerd/coworkerd/actions/runs/46255571533/artifacts/15308359172)

### Deployment and graceful takeover

There were five observations per metric and backend. Each deployment package contained three files
and 4,608 bytes. Convergence required the new version on all three ingresses and the control plane's
tenant-index revision. Takeover timing starts at the Compose stop request. The first correct read
checks the acknowledged counter. Full successor verification also checks the D1 response and a higher
shard epoch.

| Client-observed path | RustFS p50 / max (s) | SeaweedFS p50 / max (s) |
| --- | ---: | ---: |
| Deploy command through activation | 2.307 / 2.325 | 2.126 / 2.146 |
| Deployment through ingress and index convergence | 4.999 / 5.008 | 4.999 / 5.018 |
| Owner stop request through first correct counter read | 25.735 / 25.921 | 25.618 / 25.729 |
| Owner stop request through full successor verification | 25.773 / 51.121 | 50.873 / 50.966 |

The recovery measurements include Compose and client polling and all five observations on each backend
passed the data and epoch checks. [Deployment and takeover samples](https://github.com/coworkerd/coworkerd/actions/runs/46255571533/artifacts/15308359172)

### Request-correlated RustFS timing

A separate local Linux ARM64 Docker sample used the same RustFS 1.0.7 image index and four healthy
gateways. A direct Node client used the [same signed conditional PUT shape](../tests/cluster/storage/s3-request.mjs)
against one gateway. There were eight measured rounds per pattern after one warm-up, with no overlap across
rounds and no Agent queue admissions. All 40 timed requests matched RustFS HTTP completion and nested
span records by the SHA-256 of the server-issued request ID. All 128 cross-gateway read-backs of the
32 acknowledged writes returned matching bodies and ETags.

| Request pattern and response | Replies | Client total p50 (ms) | Server request to response p50 (ms) | Erasure-store PUT span p50 (ms, approx.) |
| --- | ---: | ---: | ---: | ---: |
| One writer, `200` | 8 | 14.21 | 12.5 | 9.53 |
| Two writers on separate keys, `200` | 16 | 25.36 | 21.0 | 16.08 |
| Two writers on a shared key, `200` | 8 | 23.74 | 20.5 | 15.05 |
| Two writers on a shared key, `412` | 8 | 24.54 | 21.0 | 18.09 |

Both replies in two shared-key rounds took over a second, including two successful creates. All four
slow replies were measured at 1.283–1.319 s end to end and 1.279–1.314 s from the server request context
to production of an HTTP response. Within the enclosing server PUT operation, the
`put_object_with_old_current_size` span recorded approximately 1.27–1.31 s idle and 0.85–1.48 ms busy.
The idle interval places the wait inside the erasure-store PUT for these requests. RustFS records time
outside the span's entered sections as idle. The logs do not identify which operation it was awaiting.
The span times are inclusive and rounded by the logger. This local trace and the hosted timing above
are separate samples.
[RustFS HTTP completion](https://github.com/rustfs/rustfs/blob/03c8a1733d57a6ffc3095f63f765d396f5d04a3a/rustfs/src/server/layer.rs#L671-L728) ·
[Erasure-store span](https://github.com/rustfs/rustfs/blob/03c8a1733d57a6ffc3095f63f765d396f5d04a3a/crates/ecstore/src/set_disk/ops/object.rs#L4180-L4189)

The [client receipt](object-storage-acceptance/rustfs-2026-11-30/client-redacted.json) and
[RustFS receipt](object-storage-acceptance/rustfs-2026-11-30/rustfs-redacted.json) preserve the observed
durations and hashed request IDs without credentials, raw headers or object bodies. Verify the retained
files and recompute the table from the repository root.

```sh
(cd docs/object-storage-acceptance/rustfs-2026-11-30 && shasum -a 256 -c SHA256SUMS)
node tests/cluster/storage/verify-rustfs-timing.mjs
```

## Legacy queue-biased observations

| Harness and hosted run | Normal compatibility RustFS / SeaweedFS | RustFS native errors, compatibility / paired | Shared-key create p50 / p95, RustFS | Shared-key create p50 / p95, SeaweedFS | Six-second windows, RustFS / SeaweedFS |
| --- | --- | ---: | ---: | ---: | ---: |
| `ebdcb523`, [46231739582](https://github.com/coworkerd/coworkerd/actions/runs/46231739582) | 6/6 each | 6 / 0 | 1.281 / 1.337 s | 2.007 / 10.013 s | 8/8 / 0/8 |
| `75e1d1af`, [46236187694](https://github.com/coworkerd/coworkerd/actions/runs/46236187694) | 6/6 each | 6 / 6 | 1.286 / 1.347 s | 2.007 / 11.013 s | 8/8 / 1/8 |
| `a6c2d136`, [46240640985](https://github.com/coworkerd/coworkerd/actions/runs/46240640985) | 6/6 each | 0 / 7 | 1.328 / 1.383 s | 2.012 / 10.021 s | 8/8 / 1/8 |

At the latest completed legacy head, both S3 correctness checks passed, and [ordinary CI passed](https://github.com/coworkerd/coworkerd/actions/runs/46240641017).
The latest paired job passed RustFS despite seven opaque native errors because it only checked the contract
booleans. In each 16-writer shared-key create run, each store returned all 128 replies, eight `200`
and 120 `412`. Each legacy run retained 304 timed replies per store across all six patterns. RustFS had
128/128 shared-key replies within six seconds. SeaweedFS had 92/128, with 36 late `412` replies on every run.
The six-second target failures remain part of the results.

### What the timing includes

The legacy client limited each endpoint to 16 active Agent sockets. Late responses kept sockets busy when
the next round started. In Node's Agent, assigning a newly freed socket to a pending request bypasses
`reuseSocket()`; the request records `reusedSocket: false` with no TCP connect event. This signature appears
in 34, 36 and 35 SeaweedFS shared-key create samples across the three runs, all after the first round.
Their dispatch-to-socket intervals were 3.065–5.656, 3.301–6.943 and 4.275–8.383 ms, respectively. The
archives do not timestamp queue entry and exit separately, so these intervals include Agent handoff and
event-loop overhead. The first run still submitted each PUT within 2.208 ms and assigned every socket within
7.461 ms of its planned start. Early submission therefore established neither simultaneous socket access
nor an isolated sixteen-writer burst in subsequent rounds. [Node Agent socket handoff](https://github.com/nodejs/node/blob/v22.18.0/lib/_http_agent.js#L116-L148)

The legacy figures are client-observed timings under that workload, including queuing. For SeaweedFS,
late time was observed waiting for response headers; the first run's immediate verification took
1.724–2.527 ms and the bodies finished within 0.148 ms of headers. This preserves the missed target
without attributing the full elapsed time to the backend. SeaweedFS's roughly one-second waits between
losing creates are already documented in [cluster state](cluster-state.md#1-what-is-kept-where).
Individual server phases were untraced. The internal cause of the roughly 1.3 s RustFS contended
create remains unresolved.

The legacy shared-key create used 16 offered writers. Its two-writer shared-key test used `If-Match`.
At `a6c2d136` that two-writer case had 16 samples per store and p95 of 1,319.0 ms on RustFS and
3.8 ms on SeaweedFS, with all 16 responses on time on both. There was no legacy two-writer
create-if-absent comparison. These results are separate request patterns.

| Legacy create-if-absent control | Samples per store and run | RustFS p50 first / second / latest (ms) | SeaweedFS p50 first / second / latest (ms) |
| --- | ---: | ---: | ---: |
| One writer | 8 | 10.08 / 10.72 / 14.66 | 2.34 / 2.55 / 2.93 |
| Sixteen independent keys | 128 | 101.30 / 103.69 / 194.45 | 5.02 / 5.68 / 9.83 |

### Legacy deployment and graceful takeover

Five observations per metric and backend in each legacy run. Convergence included all three ingresses and
the tenant-index revision. Takeover was measured from the Compose stop request. The first correct read
checks the acknowledged counter, and successor verification checks the D1 value and the higher shard epoch.

| Hosted run | Three-ingress deployment convergence, p50 RustFS / SeaweedFS | First recovered read, p50 RustFS / SeaweedFS |
| --- | ---: | ---: |
| 46231739582 | 4.958 / 4.994 s | 25.848 / 25.767 s |
| 46236187694 | 4.938 / 5.050 s | 25.714 / 25.635 s |
| 46240640985 | 5.002 / 5.013 s | 26.125 / 25.883 s |

The latest legacy RustFS successor was fully verified at a median of 51.417 s. SeaweedFS's median was
25.933 s. Both distributions include Compose and polling. The ordinary compatibility sibling also ran
the existing Coworkerd owner-loss integration case. It verified recovery of acknowledged writes on both
stores. The first run recovered all 77 acknowledged writes on RustFS and all 68 on SeaweedFS.
[Latest compatibility artifact](https://github.com/coworkerd/coworkerd/actions/runs/46240640985/artifacts/15301834327)

## Evidence and scope

- The package source is `e949e6422e45c464ef2d678a717e7937541265fa`. The amd64 image ID is
  `sha256:0ea144e351ba09ad441a00c76fbe86ffe83eae6b3da84c85c3f12b5747484353`.
  The RustFS 1.0.7 image index is `sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`.
  The SeaweedFS 4.48 index is `sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d`.
  [Official release](https://github.com/coworkerd/coworkerd/releases/tag/v0.6.0)
- The hosted archives contain the exact checkout, raw data for both stores, runner details, store
  order and the same verified amd64 release checksums. The downloaded ZIP sizes and SHA-256 receipts
  match GitHub's artifact records.
- Legacy raw request archives remain available. [First paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46231739582/artifacts/15298404690) · [Second paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46236187694/artifacts/15299629697) · [Latest legacy paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46240640985/artifacts/15302378080)

| Hosted artifact, attempt 1 | ZIP bytes | ZIP SHA-256 |
| --- | ---: | --- |
| [46288925547 compatibility 15321562324 (failed)](https://github.com/coworkerd/coworkerd/actions/runs/46288925547/artifacts/15321562324) | 9,011 | `7b4111b1d45a3c53ac6faa518897af053ccb21a5e11c24040c0e4bf211ccc9b4` |
| [46271987162 compatibility 15314896070 (failed)](https://github.com/coworkerd/coworkerd/actions/runs/46271987162/artifacts/15314896070) | 10,462 | `4143e4d373d04e43485ac48e6183a1de8c39e89b695a55a00d5843215f683581` |
| [46255571533 relay compatibility 15307658123](https://github.com/coworkerd/coworkerd/actions/runs/46255571533/artifacts/15307658123) | 11,658 | `978bdcf51d8a9951517c06b6b3d82b2ad20890e01a8c5beaf6363b9a1032347c` |
| [46255571533 paired baseline 15308359172](https://github.com/coworkerd/coworkerd/actions/runs/46255571533/artifacts/15308359172) | 59,439 | `f1153e190360a86adc5eb390c4f6924d6335ecd218ccfe6d99e56c2044ff1aea` |

The supervised local RustFS artifact has SHA-256
`e98353d64fff55dd8ee2f10a5ef634284b9dd7b0ac0360417c4ec94bd9c3b35a`.
The local SeaweedFS artifact has SHA-256
`9278465314fbdb0a42ce17a014b6eac45bc43a01accfe9b621fe7102acd754cd`.

## Remaining RustFS qualification

Cross-host operation remains unverified. During ongoing writes, storage-member exit, member pause and
resume, network partition and healing, and whole-store restart also remain unverified. The at-most-one
winner, consistent winner read-back, preservation of acknowledged writes and same-topology native probe
still need evidence for each of those conditions. The direct-path exceptions, their relationship to
earlier untraced exceptions and the specific wait within the approximately 1.3 s erasure-store PUT
also remain unresolved. RustFS is currently unsupported. #190 stays open for qualification and a future support
decision. [Qualification issue](https://github.com/coworkerd/coworkerd/issues/190)
