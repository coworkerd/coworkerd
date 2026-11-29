# Coworkerd 0.6.0 object storage acceptance

The packaged 0.6.0 product passed all six normal compatibility cases on RustFS 1.0.7 and SeaweedFS 4.48.
The RustFS topology used four storage containers on one Docker Engine and three Coworkerd nodes. The tests
covered scoped identities, the shipped quickstart, membership, deployment and rollback, tenant isolation and
index convergence, immediate S3 reads and lists, SQL atomicity, Coworkerd ownership and recovery, and peer WAL
acknowledgement. In the abrupt Coworkerd owner-loss case, the successor recovered all 77 acknowledged writes on
RustFS and all 68 on SeaweedFS. [Hosted compatibility job](https://github.com/coworkerd/coworkerd/actions/runs/46231739582/job/141248828070)

The packaged storage probe observed one successful create in each of its 20 rounds on each store. On RustFS the
other requests returned 134 precondition failures and six errors that the packaged probe did not classify. The
direct S3 cases passed on both stores, including winner content and ETag checks across all RustFS gateways.
There were 344 S3 identity checks on RustFS and 83 on SeaweedFS. The deploy and node policies used by the RustFS
fixture are documented in the [installation guide](guide/install.md#rustfs-evaluation).

## Conditional writes

The two backends ran sequentially on the same Ubuntu 24.04 hosted runner, RustFS first. The runner had four
AMD EPYC 9V45 vCPUs and about 16 GiB of RAM. Both backends had an aggregate storage limit of 2 CPUs and 3 GiB.
The packaged Coworkerd image, product and client limits, test payloads and request schedule were the same. Each
pattern used one warm-up followed by eight 6-second windows. The client sent each PUT once through one gateway,
checked the primary immediately after all replies for that round, and checked each gateway again after the schedule.
[Workflow and rerun instructions](../tests/cluster/README.md#object-storage-compatibility)

Sampling validity checks that the planned requests were dispatched and assigned sockets within their windows, and that their records are complete.
Storage correctness checks identities, HTTP replies and read-back. CI requires both checks to pass. The six-second
completion target measures replies and the end of primary verification. The report gives its own verdict, keeping
late replies and target failures in the evidence. A valid sample can miss the completion target.

The table includes every completed timed PUT, including HTTP 412 replies. The p95 is the nearest-rank percentile.
The last column pair counts responses completed by their own window deadline.

| Pattern | Samples per store | RustFS p50 / p95 (ms) | SeaweedFS p50 / p95 (ms) | RustFS on time | SeaweedFS on time |
| --- | ---: | ---: | ---: | ---: | ---: |
| Create-if-absent, 1 writer | 8 | 10.08 / 19.76 | 2.34 / 2.75 | 8 | 8 |
| Create-if-absent, 16 independent keys | 128 | 101.30 / 202.52 | 5.02 / 6.10 | 128 | 128 |
| Create-if-absent, 16 writers on one key | 128 | 1,280.77 / 1,337.23 | 2,006.53 / 10,013.39 | 128 | 92 |
| Compare-and-set, 1 writer | 8 | 10.93 / 16.04 | 2.28 / 2.38 | 8 | 8 |
| Compare-and-set, 2 independent keys | 16 | 18.13 / 44.87 | 2.07 / 2.50 | 16 | 16 |
| Compare-and-set, 2 writers on one key | 16 | 20.23 / 1,289.16 | 2.29 / 6.73 | 16 | 16 |

Create-if-absent uses `If-None-Match: *`. Compare-and-set uses `If-Match` with the seed ETag. Each store returned
304 timed HTTP responses. RustFS met the window target in 48/48 rounds. SeaweedFS met it in 40/48 and missed it
in all eight shared-key create rounds. Both stores returned eight 200s and 120 412s in shared-key create, one
winner per round. All winner, ETag and read-back assertions passed. The shared-key SeaweedFS percentiles describe
the offered load, where late replies overlapped later rounds on separate keys. There were zero complete matched
windows for an isolated per-round comparison of that pattern. [Paired evidence](https://github.com/coworkerd/coworkerd/actions/runs/46231739582/artifacts/15298404690)

### Where the shared-key create window went

SeaweedFS's latest timer woke 1.042 ms after its planned start, the latest PUT was submitted 2.208 ms after its
planned start, and every request had a socket within 7.461 ms of its window start. The client received headers
after the deadline for 36 replies, all HTTP 412. Response bodies finished within 0.148 ms of headers. The
immediate LIST/GET verification started after the last PUT reply and took 1.724–2.527 ms per round. The
six-second completion target was missed while waiting for PUT response headers.

| SeaweedFS round | Late PUT replies | Last PUT observed after planned start (s) |
| ---: | ---: | ---: |
| 1 | 8 | 13.014 |
| 2 | 1 | 6.009 |
| 3 | 6 | 11.015 |
| 4 | 3 | 8.012 |
| 5 | 6 | 11.015 |
| 6 | 3 | 8.014 |
| 7 | 5 | 10.015 |
| 8 | 4 | 9.013 |

The winner replied in a median of 3.98 ms on SeaweedFS. Its 120 precondition failures had a median of
2,507 ms and arrived in roughly one-second steps. In the pinned SeaweedFS source the S3 gateway's lock-backed
write path rechecks the precondition after acquiring the object write lock, and that lock client retries
ordinary contention on a one-second cadence. The source and observed steps are consistent with lock waiting.
The run captured client timestamps and did not trace individual server requests.
[SeaweedFS PUT fallback](https://github.com/seaweedfs/seaweedfs/blob/4.48/weed/s3api/s3api_object_handlers_put.go#L889-L935)
[SeaweedFS object-write critical section](https://github.com/seaweedfs/seaweedfs/blob/4.48/weed/s3api/s3api_object_handlers_put.go#L343-L378)
[SeaweedFS lock retry cadence](https://github.com/seaweedfs/seaweedfs/blob/4.48/weed/cluster/lock_client.go#L284-L331)

For RustFS, the median from socket assignment to headers was 1,279.85 ms in the same pattern, compared with
1,280.77 ms for the complete request. The winner median was 38.07 ms and the precondition-failure median was
1,282.71 ms. These client timestamps account for the elapsed time through the transport and the server as
observed by the client. They leave the RustFS server's internal breakdown open.

### Observations across the two hosted runs

The second run used the same harness and schedule on its own four-vCPU Intel Xeon 6975P-C runner. Both runs passed
normal compatibility on each store. Each store in each paired run retained 304 valid timed samples across all six
patterns. The older job status included late PUT and verification completion in its schedule check. The following
verdicts apply the separate checks to the unchanged request records.

| Hosted run | Store | Sampling validity | Storage correctness | Shared-key create replies before deadline | Shared-key create target | p50 / p95 (s) |
| --- | --- | --- | --- | ---: | --- | ---: |
| 46231739582 | RustFS | Pass | Pass | 128/128 | Pass, 8/8 windows | 1.281 / 1.337 |
| 46231739582 | SeaweedFS | Pass | Pass | 92/128 | Failed, 0/8 windows | 2.007 / 10.013 |
| 46236187694 | RustFS | Pass | Pass | 128/128 | Pass, 8/8 windows | 1.286 / 1.347 |
| 46236187694 | SeaweedFS | Pass | Pass | 92/128 | Failed, 1/8 windows | 2.007 / 11.013 |

The second SeaweedFS run also had 36 late HTTP 412 responses, all late at headers. Its maximum PUT observation was
14.018 s. The latest submission was 3.351 ms after its planned start. The request schedule, six-second target and
both runs' observations are retained. [First paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46231739582/artifacts/15298404690) · [Second paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46236187694/artifacts/15299629697)

## Deployment and takeover

There were five observations per row and backend. Deployment convergence required all three ingresses to
serve the new version and the nodes to report the control plane's tenant-index revision. Takeover starts
with a graceful Coworkerd owner stop. The first correct read contains the confirmed counter. Successor
verification also checks the D1 response and a higher shard epoch.

| Client-observed path | RustFS median (s) | SeaweedFS median (s) |
| --- | ---: | ---: |
| Deploy command through activation | 2.570 | 2.227 |
| Deployment through three-ingress and index convergence | 4.958 | 4.994 |
| Owner stop request through first correct counter read | 25.848 | 25.767 |
| Owner stop request through successor verification | 25.896 | 25.797 |

One RustFS successor verification took 51.223 s. All five recovered the expected counter and D1 value and
confirmed a higher successor epoch. The timings include Compose and client polling.

On the second runner, five deployments converged at a median of 4.938 s on RustFS and 5.050 s on SeaweedFS.
Five graceful takeovers reached the first correct read at a median of 25.714 s and 25.635 s, respectively.
[Second paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46236187694/artifacts/15299629697)

## Evidence and scope

- The tested harness was `ebdcb5232cee192231d99e1f591bba378dcada7c`. The official release source was
  `e949e6422e45c464ef2d678a717e7937541265fa`. The packaged amd64 image ID was
  `sha256:0ea144e351ba09ad441a00c76fbe86ffe83eae6b3da84c85c3f12b5747484353`.
  [Hosted run](https://github.com/coworkerd/coworkerd/actions/runs/46231739582)
- The RustFS 1.0.7 image index is `sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`.
  The SeaweedFS 4.48 index is `sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d`.
- Each archive includes both backends' JSON, runner details, release checksums and execution order. The
  compatibility ZIP SHA-256 is `06f008be747c65150e8300a66185906c44ff4a543084d83f595635402b7bdf0a`.
  The paired ZIP SHA-256 is `07daa961d37ee688ecdbcec232af0d2e511cb0e16c8f363379a8baeb45370c21`.
  [Compatibility artifact](https://github.com/coworkerd/coworkerd/actions/runs/46231739582/artifacts/15298587328)
  [Paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46231739582/artifacts/15298404690)
- The second run used docs-only head `75e1d1afde04e3daa0f70ea0a6625d34aa8a8f44`. Its compatibility ZIP SHA-256
  is `2b617bad1579b96b277ade7e57dc2b692ac50bf035a91427a968a8b29ca609fa`. Its paired ZIP SHA-256 is
  `0eaa11429a9f4a3b08fe18bddc8d8e20950f1b523dc8b239087e6b532bdee5b5`.
  [Second compatibility artifact](https://github.com/coworkerd/coworkerd/actions/runs/46236187694/artifacts/15299834233)
  [Second paired artifact](https://github.com/coworkerd/coworkerd/actions/runs/46236187694/artifacts/15299629697)
- Ordinary CI, including the four default cluster shards, passed at the tested head.
  [Ordinary CI](https://github.com/coworkerd/coworkerd/actions/runs/46231739517)
- Cross-host RustFS deployment and storage faults during concurrent writes remain unverified. This includes a
  store member exiting, a member pausing and resuming, a network partition and recovery, and a whole-store
  restart overlapping writes. The evidence covers normal operation and Coworkerd process recovery in the
  tested topology. The broader RustFS support decision remains open. [Qualification issue](https://github.com/coworkerd/coworkerd/issues/190)
