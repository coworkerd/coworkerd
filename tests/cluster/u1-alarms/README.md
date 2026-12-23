# U1 autonomous alarms

This is a local, disposable three-node exercise for #1051. It has no deployment URL option.
Use Node 22, the repository CLI dependencies and a running Podman machine with native Linux
images already present. Run from the repository root.

    node --test tests/cluster/u1-alarms/*.test.mjs
    node tests/cluster/u1-alarms/podman.mjs --old "$OLD" --candidate "$NEW" --image "$BASE" --smoke

Remove `--smoke` for the full run. Save stdout for the phase times, binary hashes, observed
publication positions, individual alarm times and final counts. A smoke pass only checks
the apparatus using two initial small logs per object. It cannot satisfy the long-history gate.

* OLD points to the verified unpacked Linux 0.7.2 release. NEW points to the same layout for
  the commit being tested. Each needs `docker/entrypoint.sh` and the following under `bin/`:
  `coworkerd`, `coworkerd-launcher`, `coworkerd-apiserver`, `coworkerd-threaded` and the matching
  `coworkerd-syscalls-{startup,steady}.txt`. A development build reports an unknown revision,
  so retain the exact source commit and build hashes separately. Use the kernel pinned by each build.
* BASE is a local Linux image with the runtime libraries for both packages, a POSIX shell,
  coreutils and the entrypoint dependencies. The other local images are Node 22 trixie and
  the SeaweedFS digest pinned in the repository. No image is pulled. The fixture creates
  its own network, volumes and credentials, publishes only random loopback ports and
  removes its own test resources on exit. Failure logs stay local under build/.
* The control plane stays on 0.7.2. One object per initial preferred owner gets 48 rounds
  of 64 separately acknowledged writes on 0.7.2. The loader waits for real log files
  in the test bucket. At the release's default interval this alone takes about 24 minutes.
* The only operations on the objects after arming are alarms until the final reads.
  Each tick schedules the next one two seconds after it actually fires. The handler
  overwrites a bounded scratch row as well as appending the counter. This makes log bytes
  grow faster than the database. Overdue alarms need not catch up on a fixed wall-clock grid.
* Each roll drains one node, keeps its volume and identity, replaces its binaries, checks
  the new instance and waits for three-way membership. Candidate nodes use the repository
  test upload policy to accelerate publication. First favor merges, then switch to snapshots
  on a second roll. The fixture requires an actual new log1 and a snapshot beyond that merge
  for every object. It rolls once more to exercise alarms after a cold restart.
* A pass requires complete, unchanged seed contents, consecutive counters, the original due
  time, every due-time link, a matching outstanding alarm and autonomous ticks in each
  observation window. The observer watches local daemon logs for the next scheduled
  time on every root, allowing an extra three minutes for late takeover before reporting
  missing evidence. It never probes an object to make it wake up. The final SQL rows
  prove actual execution and measure lateness. The observation budget is a test limit.

## Waiting between stops

For each of the nine replacements, use the management endpoints to check all three
nodes after startup and again immediately before the next drain. A single pass must
show active leases, all current durable member epochs and empty
`durableLog.data.shortfalls` arrays on every node. A partial count such as 1 of 2
still blocks the next stop. A missing field or failed response fails the test.

Before each stop the two nodes that will stay up also need at least 60 seconds of
continuous uptime. The observer starts its monotonic clock on first seeing the active
members. A different process start time, instance or epoch restarts that node's clock.
An incomplete membership view resets all three. The first stop also waits a full minute.
Allow roughly nine extra minutes for the full run. The Worker receives no extra requests.

For each round retain both `partners-ready` records and the `shards-released` event:

* `before-stop` includes the node's `durableShards.held.count` as `held`, the per-node
  `upMs` and the additional `uptimeWaitMs` before the stop. `after-start` records the
  returned node's held count. Both include all nodes' held and partner counts.
* `shortfallWaitMs` measures the extra time to empty arrays from observed membership
  after startup, or after the uptime check before a stop. Zero means the same pass.
  Passes run 500 ms apart plus request time, with three minutes per check. An earlier
  pass cannot stand in for a new one, even across a quiet observation window.
* `written` and `failed` come from the stopped node's direct `shards-released` log line.
  Do not infer the held count from these counters. Keep teardown separate from rolls.

Report unexpected fields and timeouts with the round and node. Earlier runs without
these checks establish no wait times or pre-stop held counts.

## Node logs

For release validation append `--log-kinds /absolute/path/to/log-kinds.py` using the reviewed
#1068 script with its matching known-kinds.json beside it. Run its self-test first.
The runner saves each node generation with timestamps after draining it, before removal.
It keeps storage running through the final node drains. The private build/<project> directory
contains the raw streams, exact stop windows and, with the option, the table, JSON counts
and proposed new kinds. Review NEW kinds and regular runs even on a successful exit.
Share only the reviewed counts, windows and explanations. Never post the raw streams.

U1 uses normal drains only. Its alarm writes continue without client requests. The
arm and final read responses report SQL database bytes. Long histories here do not
exercise a node kill with a large database.

For #1077, count lines containing `unverified overlapping partner original` once
per line across all generations, including teardown. Expect zero on each node.
A hit emits `partner-overlap` on capture, sets a failing exit status and saves a
private object listing with sizes next to the log while storage is still up.
Report hits immediately, including the observed database sizes and counts so far.
Keep the node and storage volumes for review even if the listing failed. Never
publish raw keys. Check the final counts against all twelve streams on a full run.

## Store measurements

The runner enables the pinned SeaweedFS metrics endpoint on the store container's
loopback only. A single observer samples `SeaweedFS_s3_request_total` across all
types, status codes and buckets approximately once per second after initialization
through node shutdown. The aggregate samples are in `store.ndjson`. Rates use the
counter delta divided by elapsed VM uptime between scrape midpoints. Report the
highest observed interval with its duration. It does not measure capacity.

Use `store-config` for the store's visible processors, affinity and CPU quota.
Use `store-quiet` for two 30 s pauses without Worker traffic or listing probes,
before seeding and immediately before arming the populated databases. Each records
actual sample bounds and held counts in node order. For each drain pair the
preceding 30 s rate with all three held counts from `partners-ready` before the
stop. Alarms remain active in these intervals. Keep them separate from the quiet
baseline. The regular membership, uptime and partner checks still govern each stop.

For the final run, also require the sum of held counts to equal the pre-stop
sum on the first passing sample after each restart and again before the next
stop. With three occupied shards, even one missing shard matters. A change of
owner is fine. Record `heldTotal`, `targetHeld`, `heldWaitMs` (additional time
after the other checks pass), and `stopToReadyMs` from initiating the drain
through the successful post-start check. Uptime for the next stop is checked
separately on its own pair of surviving nodes.

## Mixed versions and alarm evidence

During the merge phase the new nodes use the usual 30 s upload interval.
After all three upgrades, sample each node's `durableLog.compactionWait` every
five seconds. A process that saw an older owner may wait ten minutes after
its last sighting. Allow up to fifteen minutes for all three fields to be
empty in one pass before starting the three-minute merge observation.
The actual log1 and subsequent snapshot checks are still mandatory.

The observer uses the VM wall clock for alarm windows and planned stops.
Only an `alarm-set` time newer than the start plus one period can establish
passive progress for an object. Reopening can repeat an old reservation.
Neither `alarm-done` nor `alarm-completion-superseded` establishes execution.
Derive tick counts and lateness from the handler's SQL rows on final readback.
Keep the driver's monotonic durations separate from VM timestamps.
