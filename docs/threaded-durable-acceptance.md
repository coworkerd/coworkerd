# Threaded Durable Object acceptance

The accepted measurement revision for #40 is `4dd9d585b8151dd4b8a3c0ddd5b8bffe7a336db3`.
Its product routes Durable Objects and databases to the threaded backend. The kernel has source
tree `d848093334e390d73876f1d3a1c33e9ba0c4775e` and series SHA-256
`74e5fd2112ec81298b74d726ea1b3cc9188c661e871c59c9a036b38a6793896e`.
The published archive digests for Linux x86-64 and Arm64 match the pin. The expected-failure
list is empty. [Accepted revision and dispatches](https://github.com/coworkerd/coworkerd/issues/40#issuecomment-7241621014)
· [Pinned archive digests](https://github.com/coworkerd/coworkerd/blob/4dd9d585b8151dd4b8a3c0ddd5b8bffe7a336db3/patches/workerd/artifacts.json)
· [Published kernel](https://github.com/coworkerd/coworkerd/releases/tag/kernel-v1.20261114.1-74e5fd2112ec-run-46151891893-1)

## Gate results

| Design row | Applicable reading | Result |
| --- | --- | --- |
| Long SQL isolation | Accepted main on Linux x86-64 and Arm64 | Pass. Zero errors or skips and at most +2.509 ms in an adjacent comparison. |
| Idle resources and recoverability | #135 and #136 provide the landed admission and memory-reclamation work. The accepted-main idle step supplied diagnostic data. | Outside the five release gates. The additional residency diagnostic timed out during state sampling. Follow-up is #174. |
| Hibernatable WebSocket | Accepted-main x86-64 wake measurement and threaded cluster hibernation case | Pass. Control frames kept all 120 sockets parked. Application frames restored their state. The cluster hibernation case passed. |
| Capacity exhaustion | Accepted-main cluster cases and eight component cases, with #154's default fill on the pinned kernel source tree | Pass. The threshold, refusal and recovery evidence comes from the three agreed sources. |
| Existing replication and ownership faults | Accepted-main CI, release takeover and its early-answer control | Pass. The release recovered all acknowledged writes, the control lost 180, and the fault cases passed. |
| A CPU-bound object | Accepted-main x86-64 measurement using the sent-probe rule from #167 | Pass. Zero sent errors, 0% skipped on each side and at most +1.140 ms p99. |
| Comparative wake latency | #134 compared the opt-in backends at product `bcf1107`. This report records the threaded-backend timings from accepted main. | The old-backend comparison is outside the release gates. |

The landed changes behind these rows include the threaded-only switch, the product-side
cleanup, the SQLite heap guard, active-tree admission, idle memory reclamation and dynamic
home admission. [#161](https://github.com/coworkerd/coworkerd/pull/161)
· [#162](https://github.com/coworkerd/coworkerd/pull/162)
· [#133 / #137](https://github.com/coworkerd/coworkerd/pull/137)
· [#135 / #140](https://github.com/coworkerd/coworkerd/pull/140)
· [#136 / #146](https://github.com/coworkerd/coworkerd/pull/146)
· [#143 / #154](https://github.com/coworkerd/coworkerd/pull/154)
· [Historical opt-in evidence](https://github.com/coworkerd/coworkerd/pull/134)

## Long SQL isolation

On each Ubuntu 24.04 runner, three warm 30-second quiet windows alternated with three busy
windows. Each probe class offered 40 requests per second. Each condition produced 3,516
successful responses per class, with zero errors and zero missed offers. Values below are nearest
rank from scheduled start through response. The last column is the largest increase across
adjacent quiet and busy windows, against the +5 ms bound.

| Runner | Probe | Quiet p50 / p99 (ms) | Busy p50 / p99 (ms) | Adjacent p99 increase (ms) |
| --- | --- | ---: | ---: | ---: |
| Linux x86-64 | Same-tenant database | 3.909 / 5.920 | 3.839 / 6.734 | +1.031 |
| Linux x86-64 | Cross-tenant database | 3.780 / 5.731 | 3.814 / 6.579 | +2.509 |
| Linux x86-64 | Durable Object | 2.654 / 4.303 | 2.675 / 5.338 | +2.025 |
| Linux Arm64 | Same-tenant database | 6.297 / 8.690 | 6.291 / 9.135 | +0.610 |
| Linux Arm64 | Cross-tenant database | 6.153 / 8.444 | 6.114 / 9.161 | +1.074 |
| Linux Arm64 | Durable Object | 4.048 / 5.808 | 4.150 / 7.052 | +1.328 |

The x86-64 runner had four Intel Xeon 6975P-C vCPUs and 15.33 GiB. The Arm64 runner had four
Neoverse-N2 vCPUs and 15.57 GiB. Both used Docker 28.0.4. Each ran the probe and blocking
database events on its own threaded process `d0`, PID 38, generation 1. The owner logs and
CPU samples confirmed overlap throughout each busy sample interval. All blocking calls returned
`SQL_LIMIT_EXCEEDED` after 30,001.197–30,003.314 ms, and reads on the same open connection
confirmed rollback. The report preserves the per-window counts, schedules, deadline and owner
dispatches. [x86-64 raw evidence](https://github.com/coworkerd/coworkerd/actions/runs/46160875131/artifacts/15269498098)
· [Arm64 raw evidence](https://github.com/coworkerd/coworkerd/actions/runs/46160878323/artifacts/15269971851)

The earlier #119 reading exercised both architectures on product `c4b4f54` and the
0184 archive. [Historical SQL evidence](https://github.com/coworkerd/coworkerd/pull/119#issuecomment-7211822916)

## CPU-bound object

The x86-64 acceptance job used a four-vCPU Intel Xeon 6975P-C Ubuntu 24.04 runner with 15.33 GiB,
Docker 28.0.4, Node 22.23.5 and Clang 19.1.1. Eleven paired quiet and busy windows each offered
110 probes per class at 10 ms intervals. Each class answered every one of its 1,210 offers in
each condition. Both conditions had zero sent errors and a 0% driver skip rate, against the
strictly-under-1% limit. Latency is measured from the scheduled send time. One-minute load was
1.53 before the windows and 1.60 at the end. [CPU samples and host provenance](https://github.com/coworkerd/coworkerd/actions/runs/46160872273/artifacts/15269798454)

| Probe | Quiet p50 / p99 (ms) | Busy p50 / p99 (ms) | p99 increase (ms) |
| --- | ---: | ---: | ---: |
| Same tenant, different Worker | 3.513 / 6.095 | 3.713 / 7.182 | +1.087 |
| Cross-tenant Worker | 3.500 / 5.811 | 3.705 / 6.951 | +1.140 |

The owner placed all probes and the 11 CPU-limited events on PID 38, generation 1. It recorded
each busy probe during the corresponding 1,500 ms burn. Every burn ended with
`CPU_LIMIT_EXCEEDED` and the actor reopened with a new instance. The request to its same-copy
neighbor waited 1,323–1,327 ms and returned with the neighbor's original in-memory sentinel and
copy identity. [Owner placement and gate summary](https://github.com/coworkerd/coworkerd/actions/runs/46160872273/artifacts/15269798454)

## Hibernatable WebSocket

The same hosted configuration ran a separate one-node cluster and prewarmed its Worker copy.
All 120 sockets parked with zero resident roots and home sessions. The 120 protocol pings and
120 configured auto-responses returned on the same sockets with zero wakes and no constructor
activity. The application frames then woke all 120, exactly once per socket. Each handler saw the
original attachment, tag, auto-response configuration and stored value. The HTTP reads
also reopened the expected actor state. Both paths stayed on PID 38, generation 1, with
120 successful samples and zero errors each. [Raw wake, residency and constructor data](https://github.com/coworkerd/coworkerd/actions/runs/46160872273/artifacts/15269798454)

| Threaded path | p50 (ms) | p99 (ms) |
| --- | ---: | ---: |
| Application frame wakes a parked socket | 2.366 | 4.052 |
| HTTP reopens a released object | 3.189 | 4.350 |

The Docker inventory showed only the measured Compose project during timing and was empty
between clusters. The one-minute load around timing was 2.84 and 2.62. The two one-second CPU
samples immediately before timing were 99% and 98% idle. [Host load and process samples](https://github.com/coworkerd/coworkerd/actions/runs/46160872273/artifacts/15269798454)

The public cluster hibernation fixture also exercises nested facets. The separate maximum-size
WebSocket message gate is scheduled for a later 0.6 release. The 0.6.0 guide states the
default mailbox limit and close code. [#65 / #70](https://github.com/coworkerd/coworkerd/pull/70)
· [#61](https://github.com/coworkerd/coworkerd/issues/61)
· [WebSocket guide](guide/durable-objects.md#4-websockets-and-hibernation)

## Cluster capacity evidence

Exact-main cluster CI supplies the mailbox, active-tree, home-reuse and memory-pressure cases.
The exact-main acceptance run passed eight component cases, including descriptor reservation,
memory admission and CPU reset progress. The default fill comes from the #154 measurement.
[Capacity decision](https://github.com/coworkerd/coworkerd/issues/40#issuecomment-7241659652)
· [Exact-main CI](https://github.com/coworkerd/coworkerd/actions/runs/46160850911)
· [Component raw log](https://github.com/coworkerd/coworkerd/actions/runs/46160872273/artifacts/15269798454)

The public admission-refusal case covers a busy active tree and a full SQL mailbox.
The home-reuse case holds both homes in use, refuses a third Worker, then releases one home
and admits the refused Worker while the other home continues to serve. The database and object
process-memory cases cover pressure, pre-execution refusal and resumed service. The object
SQLite heap case exercises the #137 accounting path. The Linux CI also passed the real
home-descriptor limit fixture, `node-threaded-durable-home-resource`. [Cluster fixture coverage](../tests/cluster/README.md)
· [Linux CTest log](https://github.com/coworkerd/coworkerd/actions/runs/46160850911/job/141027600955)

That fill used product `eb975ad9037da5f1fe017658b761c226d6564f42` and a locally linked
Linux Arm64 kernel built from the pinned source tree. Its threaded binary SHA-256 was
`dd64539ffa5fa32d61c30bf42b0f1b153a9b7e6325a97c80c773181bf630a79d`.
The Docker VM had 10 vCPUs and 7.75 GiB. The process budget was 1,331,442,483 bytes, the effective
home ceiling was 1,269, and the process started with zero home reservations. The subsequent
[startup task split](https://github.com/coworkerd/coworkerd/pull/154#issuecomment-7240842790)
preserved the effective budgets on that host.

At the first batch with refusals, 344 of 352 offers had been admitted. All eight refusals were
HTTP 503 `OVERLOADED` with `dispatched: false` and `retryable: true`, matched by invocation ID
to `copy-memory` in the owner log. All 344 admitted objects answered again in their original copies
on PID 44, generation 1. The process retained 344 homes, roots and home threads, without a home
retirement. Copy reservations were 1,144,243,258 of 1,156,623,565 bytes at the boundary.
[Default fill record](https://github.com/coworkerd/coworkerd/pull/154#issuecomment-7240227737)
· [Product and machine details](https://github.com/coworkerd/coworkerd/pull/154)

## Replication and ownership faults

The early-answer negative control lost 180 acknowledged writes when the owner was killed
with writes outstanding. On the same Linux runner, the release build sent 36 writes,
acknowledged 20 and interrupted the remaining 16. The successor took ownership at a later
shard epoch and recovered all 20 acknowledged values. The artifact includes the mutation,
the source and binary hashes, both logs and the negative-control failure diagnostics.
[Takeover and control evidence](https://github.com/coworkerd/coworkerd/actions/runs/46160872273/artifacts/15269798454)

The exact-main CI inventory includes ownership and placement, lease fencing, denied and full
peers, malformed tails, recovery and segment checks, and no-peer local flush. The threaded
cluster cases exercise WAL channel loss, generation replacement and fencing during live work.
CI passed 170 Linux CTests, including 64 named `durable-*`, 144 macOS CTests, and all 60 cases
across the four cluster shards. The formerly mixed-backend cases belong to the design history.
[Exact-main CI and logs](https://github.com/coworkerd/coworkerd/actions/runs/46160850911)
· [Fault fixture inventory](../tests/cluster/README.md)
· [#54 unconfirmed close](https://github.com/coworkerd/coworkerd/pull/139)
· [#54 stalled-WAL isolation](https://github.com/coworkerd/coworkerd/pull/141)

## Idle diagnostics

The two unpaced 5,000-object cohorts each wrote and reopened all 5,000 IDs with zero
errors. Peak resident roots were 963 and 2,205 for the first seed and reopen, then 922 and
1,860 for the second. Idle threads and descriptors returned to 25 and 63 on PID 38,
generation 1. Baseline RSS varied by 338,524 KiB across the six samples. The second
cohort's reopen ended with six RSS samples of 125,624 KiB.

A separate residency workload in that step stopped when a management-state poll exceeded
five seconds. During the burst, a few of 12,279 object calls waited six to twelve seconds.
The process generation held and all checked values were correct. The timeout made the
combined workflow red. The wake, CPU, capacity component and takeover steps each succeeded.
The residency latency follow-up is #174.
[Step conclusions](https://github.com/coworkerd/coworkerd/actions/runs/46160872273/job/141027669741)
· [Idle and residency records](https://github.com/coworkerd/coworkerd/actions/runs/46160872273/artifacts/15269798454)
· [Maintainer reading](https://github.com/coworkerd/coworkerd/issues/40#issuecomment-7241933508)
· [#174](https://github.com/coworkerd/coworkerd/issues/174)

## Recovery guide

The installation guide's short-tail, abandoned-snapshot and post-replacement limits still follow
the recovery code. The waiting-recovery rates describe the current node budgets. The recovery time
quoted for the earlier three-node benchmark has been removed from the current guide.

The fenced-tail verification budget applies per object and manifest revision. The documented
retention of adopted peer tails and recovery sidecars remains applicable. Recovery first tries to
close the specific live threaded object, then waits for the durable processes to exit if closure
cannot be confirmed. Snapshot reads on the node's loop are in parts. A daemon restart still
rebuilds each object at first access from stored history and surviving logs.
[Recovery implementation](https://github.com/coworkerd/coworkerd/blob/4dd9d585b8151dd4b8a3c0ddd5b8bffe7a336db3/node/durable-log.c%2B%2B)
· [Recovery limits](guide/install.md#recovery-limits)

The 0.6.0 notes record the four storage-error texts from #54. Their correction in patch 0125
is scheduled with step 3 of #159 after 0.6.0.
[Maintainer decision](https://github.com/coworkerd/coworkerd/issues/54#issuecomment-7240895492)
· [0.6.0 notes](releases/0.6.0.md#known-issues)

## Reproduce the readings

Check out the accepted revision on a dedicated Linux runner. Install the
[CI dependencies](../CONTRIBUTING.md#ci-and-local-unit-tests) and use Node.js 22 with
`npm ci --prefix cli`. Keep other clusters and kernel builds off the machine while collecting timed samples.
The acceptance workflows build the release daemons and fetch the pinned archive before the measurements.

```bash
arch=linux-x86_64
kernel=$(python3 scripts/fetch-kernel.py --arch "$arch")
CC=clang-19 CXX=clang++-19 bash scripts/build.sh -DCOWORKERD_TEST_WORKERD="$kernel/workerd"
cmake --build build --target coworkerd-launcher
mkdir -p build/acceptance-evidence

node tests/cluster/long-sql-isolation.mjs "$kernel" build/acceptance-evidence/sql.jsonl
node tests/cluster/durable-wake-measure.mjs "$kernel" build/acceptance-evidence/wake.jsonl
node tests/cluster/durable-cpu-isolation-measure.mjs "$kernel" build/acceptance-evidence/cpu.jsonl
ctest --test-dir build --no-tests=error --verbose \
  -R '^node-threaded-durable-(home-reservation|queues|fd-limit|memory-reservation|process-memory|process-heap|http-memory|reset-progress)$'
bash tests/cluster/durable-takeover-control.sh "$kernel" build/acceptance-evidence/takeover
```

For the Arm64 SQL run select `linux-arm64` on an Arm64 runner. For default home capacity use
`node tests/cluster/durable-home-capacity-measure.mjs "$kernel" build/acceptance-evidence/homes.jsonl`.
The driver fills in batches of eight until the first rejection and verifies that the admitted
objects continue serving. Its first-refusal count depends on the machine and effective process budget.

The [durable acceptance workflow](../.github/workflows/durable-acceptance-measure.yml) runs
the wake, CPU, capacity and takeover steps. The [Long SQL workflow](../.github/workflows/long-sql-isolation-measure.yml)
selects the runner architecture. Normal component and cluster fault cases use the [CI workflow](../.github/workflows/ci.yml).
