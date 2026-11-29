# Coworkerd 0.6.0 object storage acceptance

This evaluation covers healthy RustFS 1.0.7 and SeaweedFS 4.48 with the official Coworkerd 0.6.0 package.
RustFS uses four storage containers on one Docker Engine, with separate volumes. The suite covers the
three-node quickstart, two isolated tenants, deployment and rollback, index convergence through control
plane restart, SQL atomicity, Coworkerd ownership and recovery, and peer WAL acknowledgement.

## What the revised suite checks

- The packaged `coworkerd check storage` runs during init. A test relay retains only the synthetic round
  and writer, method, status, bounded S3 error code or transport symptom. It forwards the signed request
  and response. The control plane and nodes connect directly to their gateways. The suite compares the
  native aggregate with observed replies and fails on an unidentified exception or an unexpected HTTP response.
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

### Native storage probe and retry behavior

Coworkerd 0.6.0 reports a create exception only as `concurrency.statuses.error`. Four of the six prior
RustFS fixtures reported 6 or 7 errors out of 160 calls. All six SeaweedFS fixtures reported 20 successful
creates and 140 precondition failures. The legacy archives have no per-request native response trace.
Each RustFS fixture still counted one successful create per key. The legacy success status did not establish
the HTTP outcome of the opaque exceptions. [Packaged probe source](https://github.com/coworkerd/coworkerd/blob/e949e6422e45c464ef2d678a717e7937541265fa/common/object-state.c%2B%2B#L319-L365)

A first `200` succeeds and a first `409` or `412` reports that another writer owns the key. Any other HTTP
status throws with its status and S3 code, with no create retry for that reply. On a transport exception,
the client reads the key back. A `200` read-back compares the bytes to decide who wrote it. A `404` after
the first attempt allows one more create on a new connection. After an unanswered or conflicting second
attempt, read-back decides again, and a still-absent key fails. The read-back's GET, like other reads and
DELETE, may retry an exchange exception once on a new connection. [Create and read-back source](https://github.com/coworkerd/coworkerd/blob/e949e6422e45c464ef2d678a717e7937541265fa/common/object-store.c%2B%2B#L637-L678) · [Exchange retry source](https://github.com/coworkerd/coworkerd/blob/e949e6422e45c464ef2d678a717e7937541265fa/common/object-store.c%2B%2B#L318-L337)

## Revised paired measurement

The GitHub Actions workflow is manually dispatched. Both backends run sequentially on one dedicated Ubuntu
runner with the same product package, request bodies, dataset, write schedule, product and client limits,
and an aggregate storage limit of 2 CPUs and 3 GiB. Timed conditional writes go to one gateway per backend.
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

The latest completed hosted evidence below used the legacy harness. The revised comparison needs a hosted
artifact from the revised harness before its two- and sixteen-writer timings can be reported.

## Legacy hosted observations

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

### Deployment and graceful takeover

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
- The artifacts contain both backends' raw request records, release checksums, runner and quota details,
  and execution order. [First paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46231739582/artifacts/15298404690) · [Second paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46236187694/artifacts/15299629697) · [Latest legacy paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46240640985/artifacts/15302378080)
- Cross-host RustFS operation, storage member loss, pause/resume, partition/healing and whole-store restart
  during writes remain unverified. RustFS support remains undecided, and #190 stays open.
  [Qualification issue](https://github.com/coworkerd/coworkerd/issues/190)
