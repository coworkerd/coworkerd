# Three-node rollback measurement for #1051 U5

Run this on one Linux machine from the repository root with Node 22, Docker Compose with the local Podman engine,
the cluster suite dependencies and the three Release binaries built from
`ec169a7123b10268f4bebda63dc8e9640751b687`. Use that commit's pinned kernel.
Before the build, set `COWORKERD_SOURCE` (the full commit above) and
`COWORKERD_WORKERD_COMMIT` (from kernel/artifacts.json) in
`build/generated/coworkerd-version.h` as in scripts/release.sh. Leave the
development version unchanged.
Unpack the corresponding architecture of **released v0.7.2** after checking
the release's SHA256SUMS. Check the files inside the package too. Get
`log-kinds.py` and `known-kinds.json` together from #1068 and record the revision.

```sh
node --test tests/cluster/u5-rollback/*.test.mjs
python3 -I "$tool" --self-test
node tests/cluster/u5-rollback/run.mjs --kernel "$kernel" --old "$package" \
  --out "$new_directory" --tool "$tool" --ack "$new_marker"
```

Use a fresh output directory name and a separate, absent marker file.
Watch for `U5` events. Report a failure in #1051 first. For a 503, create the
marker after reporting to allow a normal stop and restart of the latest open
term's node (the ingress node if no owner is known) and another read through
the original ingress. The driver waits up to ten minutes, never retries a
write, and still fails the run. A failed log capture can leave the named
test project in place for collection before removal.

Pass `--smoke` for a separate rollout rehearsal with two rounds. This skips
the snapshot, merge and full idle interval checks and cannot count as U5.

## Whole-store observations

The sampler adapts C10's U1 measurement at cdb4d851. The fixture enables
SeaweedFS metrics on loopback only in a private copy of the entrypoint.
It records the store's CPU affinity and cgroup quota. A single process in the
store sums every series of `SeaweedFS_s3_request_total` once per second.
Use the counter difference divided by actual elapsed monotonic seconds for
each interval. Report the highest observed interval and the quiet period
just before each write phase and each rolling stop. The 30-second samples
before stops come from the end of the continuous membership observation,
with no Worker requests or bucket probes by the client during that minute.
Background cluster work continues. Keep sampling through the last drain.

## What to compare

* The three compute nodes start from the release, roll individually to the
  new build, back to the release, then forward again. Initialization and the
  control plane use the release throughout. Check each boot's six binary and
  policy hashes, new container, new membership instance and increasing epoch
  on its original data volume.
* The initial writes use regular Worker calls to one Durable Object, another
  object and its child facet, and a D1 binding. Wait for a new small file in
  **each** of the four histories before the next write. Require 224 distinct
  contiguous publication ends each. Compare every confirmed row in order
  through all three ingress ports at each roll. A forwarded request can reach
  the same owner from different ports.
* After all nodes are upgraded, wait ten full minutes from the end of the
  first roll, extending the wait for any new sighting of an old owner.
  Require an empty `durableLog.compactionWait` string on all three nodes.
  Read and compare all four histories during the hold, with three seconds
  between polling rounds. Record every request time, each gate transition,
  node backlog and the first full readback after the hold. During the hold,
  check for new snapshots and merged files at 15-second intervals between
  read rounds. First sighting bounds publication from above. Preserve resumed
  and snapshot-deferred messages even if publication times out. Check the
  gate again with the files in place before rolling back.
* Require a new snapshot through the original history in each prefix. Publish
  a suffix one round at a time, up to the normal 64-file threshold, stopping
  the writes once every history also has a fresh merged file fully covered
  by at least two distinct small files. A merge alone cannot pass. Use the
  normal clocks and retention settings throughout.
  On 0.7.2, write again, check the next interval and observe a full idle
  cleanup period. The run cannot establish what expires after seven days.
* Compare full paginated bucket listings, including each step of mixed
  membership. Inspect `rollback-removed.json`, the per-listing differences
  and `delete-replies.json`. The proxy identifies the requesting node by its
  storage host alias. Distinguish successful deletes, multipart aborts,
  missing keys with no observed delete, and keys still present. Check both
  the covering LTX range and the version on the requesting node.
* Keep the timestamped streams and log-kinds reports private until reviewed.
  Check every NEW kind and any repeats against the stop windows. Report the
  table, contents and observed removals with the command and duration.
  Independently count `unverified overlapping partner original` in every
  raw stream before removal. A hit retains this project's volumes and saves
  a database listing. All stops are normal drains.

This standalone measurement has no suite registration or CI changes.

## Readiness for each stop

Immediately before stopping a node, on rejoin after every member sees the
restarted node and it answers the authenticated state request, and after
Worker readback, inspect all three nodes. Require a complete active membership
with current epochs, valid held shard counts and an explicit empty
`durableLog.data.shortfalls` array everywhere. Record each sample, including
the first empty response time and the separate duration including verification
against the installed OPEN terms. A partnerless installed term must appear
with zero recorded partners. Abort on missing or unreadable data. A changed
term needs a new sample. Inspect nonempty samples and report discrepancies.

For the full rolling sequence, start a fresh one-minute observation before
each stop. Poll authenticated state once per second and require all members
to agree on epochs. A failed response, inactive member, survivor generation
change or sample gap above three seconds resets the clock. The stop requires
the exact held shard total (three), complete membership and empty shortfalls
in the same sample. After rejoin, read all histories, wait for the pre-stop
total, and record recovery time from both stop and rejoin. An empty array alone cannot establish
coverage of closed shards or shards with no other visible member. Compare
each stopping node's held count with the written and failed numbers in its
own top-level `shards-released` event. Keep missing counters explicit.

The membership check allows up to 60 seconds for an active peer list to
learn the new epoch. Record the lag separately. Start timing shortfalls
after the current generations agree. An unreadable state response during
this check and missing shortfall data remain failures.
