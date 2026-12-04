# RustFS 1.0.7 cross-host qualification evidence

Trial on 2026-12-04 SGT for [#318](https://github.com/coworkerd/coworkerd/issues/318).
The four storage members ran on three separate Linux x86-64 kernels with their own volumes and a
2/1/1 layout. RustFS image index
`sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`.
The storage paths crossed host boundaries over SSH. Per-host test bridges let the controller
partition storage traffic while leaving host administration reachable.

An initial healthy run, before the faults in the retained log, completed 12 conditional create
rounds and 12 conditional replacement rounds. Four writers joined each round, one through every
gateway. Every round returned one success and three precondition failures. All four gateways
returned the winner's body.

## First storage fault pass

| Fault | Races across the phase | Races overlapping the applied fault | Races with more than one winner | Acknowledged bodies read back identically through all gateways after healing |
| --- | ---: | ---: | ---: | ---: |
| Healthy control | 8 | N/A | 0 | 8/8 |
| Member killed and restarted | 10 | 3 | 0 | 18/18 |
| Member paused and resumed | 10 | 3 | 0 | 28/28 |
| Storage links split 3/1 and healed | 10 | 5 | 0 | 35/35 |
| Whole store stopped and restarted | 10 | 5 | 0 | 36/36 |

The final column is cumulative. The partition races included writers through every gateway. Two of
the five overlapping races had a winner. None of the five races overlapping the whole-store outage
had a winner. The other writes can fail or time out. The whole-store phase also recorded one HTTP
500. The raw rows distinguish a transport failure (status 0), a store rejection, and a successful
operation. [Storage raw records](storage-first-pass.jsonl) · [Re-running the storage probe](../../cross-host.md)

## Independent storage repeat

| Fault | Races across the phase | Races overlapping the applied fault | Races with more than one winner | Acknowledged bodies read back identically through all gateways on the first pass after healing |
| --- | ---: | ---: | ---: | ---: |
| Healthy control | 8 | N/A | 0 | 8/8 |
| Member killed and restarted | 10 | 5 | 0 | 17/18 |
| Member paused and resumed | 10 | 3 | 0 | 28/28 |
| Storage links split 3/1 and healed | 10 | 4 | 0 | 38/38 |
| Whole store stopped and restarted | 10 | 7 | 0 | 38/38 |

The repeat recorded a first post-recovery read-back failure. On the restart row, all four readiness
endpoints had reported 200. One gateway then returned 503 for an acknowledged conditional
replacement while the other three returned the exact winning bytes. All four returned those bytes
in later checks. No successful response returned a different body. The raw summary's original
classification says `acknowledged-body-mismatch`. The individual HTTP responses identify this as
read unavailability. The revised runner records explicit read failures and rechecks those keys
within a bound. It still flags divergent bytes or a missing acknowledged object.
[Raw repeat records](storage-repeat.jsonl)

## Storage writers confined to each side of the partition

| Writer side | Races across the phase | Races overlapping the applied cut | Races started after the cut and before healing | Winners in races started after the cut | Cumulative acknowledged bodies verified through all gateways after healing |
| --- | ---: | ---: | ---: | ---: | ---: |
| One member | 10 | 4 | 1 | 0 | 16/16 |
| Three members | 10 | 5 | 2 | 2 | 26/26 |

No round had two winners. Races that began before the cut can overlap the cut even if a writer
received its response before all links were down. The table uses start times for its winner count.
[Raw partition-side records](storage-partition-sides.jsonl)

## First Coworkerd product pass

The Linux product binaries came from Coworkerd main at `1e4192a4a6adf4faaa4d86cd3afb5f6de197c701`
and the [CI cluster artifact](https://github.com/coworkerd/coworkerd/actions/runs/47108824677/artifacts/15723120778).
The local Docker image index was `sha256:cc6ddc6f2ce3cb55e2691ba1527d2618907e168fa8d6d555bdfa7a9b21a23431`.
One Coworkerd process ran on each host with its own IAM identity. All three reported the same
tenant-index revision at the healthy baseline, and a Durable Object write sent through each ingress
was visible through all three. The client assigned each write a separate durable key.

| Fault | Durable Object writes overlapping the applied fault | Acknowledged during those races | Deployment started under fault | Cumulative acknowledged write keys verified through all ingresses |
| --- | ---: | ---: | --- | ---: |
| Member killed and restarted | 9 | 9 | Client failed | 15/15 |
| Member paused and resumed | 9 | 9 | Client acknowledged the deployment | 27/27 |

The deployment result records the client outcome of this run. The client failure's cause and the
manifest identity at each gateway were not collected on that first pass. The product cases above
cover continuity and read-back of the acknowledged application keys. [Raw product records](product-first-pass.jsonl)

## Coworkerd product repeat with all four storage faults

| Fault | Durable Object write races overlapping the applied fault | Acknowledged in those races | Deployment started under fault | Cumulative acknowledged write keys verified through all ingresses | Shard ownership and tenant-index snapshot after healing |
| --- | ---: | ---: | --- | ---: | --- |
| Member killed and restarted | 8 | 8 | Client failed | 15/15 | One holder observed, revision 3 on all nodes |
| Member paused and resumed | 8 | 8 | Client acknowledged | 27/27 | One holder observed, revision 4 on all nodes |
| Storage links split 3/1 and healed | 8 | 8 | Client failed | 39/39 | One holder observed, revision 4 on all nodes |
| Whole store stopped and restarted | 9 | 9 | Client failed | 51/51 | One holder observed, revision 4 on all nodes |

After the last restart, direct reads through all four storage gateways returned the same listings
and byte hashes for the 18 observed manifest, index and shard epoch keys. The shard snapshots show
the state after healing. They do not cover a deliberately induced Coworkerd owner transfer while
storage is degraded. Deployment failures were retained as failures without attributing them to a
particular RustFS operation. The original partition rule also cut the control plane’s path to
its configured gateway. [Raw product repeat and revision read-back records](product-all-faults.jsonl) ·
[Follow-up diagnosis and member-only partition test](diagnosis.md)

The repository runner reproduced the deployment outcomes and the post-healing shard snapshots.
In this run one Durable Object write returned 503 during the partition phase and two returned
503 during the whole-store restart phase. All 48 acknowledged keys remained readable through
all three product ingresses. [Raw repository-runner records](product-runner-repeat.jsonl)

## Deliberate product ownership handoff with one storage member paused

The fixture drained the Coworkerd owner while one RustFS member remained paused. Node 2 took over
the shard from node 1, moving ownership from epoch 1 to epoch 2, and acknowledged a new Durable
Object write before the storage member resumed. After both members returned, all three product
ingresses read the new acknowledged key and the three earlier acknowledged keys. All three
node snapshots were readable and showed one holder for the observed shard. All four RustFS
gateways agreed on the listing and bytes of the 12 observed revision keys.
[Raw ownership handoff records](product-owner-handoff.jsonl)

## Product deployment recovery

A repeat with member-only network isolation checked the active Worker version
and version list after each fault. When a deployment had returned an error and
both fields still matched the pre-fault state, the runner resubmitted the same
explicit version once.

| Fault | Initial version PUT | After-healing action | One new version served through three ingresses | Acknowledged keys read back through three ingresses |
| --- | ---: | --- | --- | ---: |
| Configured gateway restarted | 503 reading the definition | Resubmitted once | Yes | 15 |
| Another member paused | 200 | Checked the committed version | Yes | 27 |
| Members partitioned 3/1 | 503 waiting for a storage response | Resubmitted once | Yes | 36 |
| Entire store restarted | 503 reading the definition | Resubmitted once | Yes | 47 |

All three initially failed submissions left the prior active version and version
list in place when inspected after healing. The results show how the operator can
recover by checking state before resubmitting. The runner performs the resubmission.
[Deployment recovery records](product-deployment-recovery.jsonl)

The write-outcome repeat also read keys after a failed or missing response. In
the full storage restart case, the deployment resubmission itself returned 503.
Checking version state and querying all three ingresses showed one new active
version. The tests retained this as an ambiguous response resolved by read-back.
[Direct S3 outcomes](storage-write-outcomes.jsonl) ·
[Product outcomes](product-write-outcomes.jsonl)

## One full storage volume

The fixture used a dedicated 256 MiB tmpfs for member 4 and measured zero free
blocks during the fault. In the direct S3 run, five of ten conditional races
overlapped the full-volume window. None had two winners. After releasing the
filler, all four gateways returned the acknowledged bytes for all 18 keys
(72 successful reads). [Storage records](storage-member-disk-full.jsonl)

The first product attempt used gateway 4 and timed out waiting for a storage
response on the initial deployment, before the disk was filled. The repeat used
gateway 1 for the control plane and successfully applied the disk fault on member 4.
All seven Durable Object writes that overlapped the fault were acknowledged.
The deployment started while the disk was full and returned success after space
was restored. All three product ingresses served the one new version and returned
all 15 acknowledged keys. After recovery the observed holder, revision listing
and revision bytes agreed, across three product nodes and four storage gateways
respectively. This tests capacity exhaustion rather than slow physical I/O.
[Initial baseline receipt](product-disk-fixture-baseline-timeout.jsonl) ·
[Product disk fault records](product-member-disk-full.jsonl)

See the [distributed qualification result](qualification.md) for what can be
concluded from these observations, including the first-read 503 and later successful read-back.
