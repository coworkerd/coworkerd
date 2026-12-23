# Three-node rollback measurement for #1051 U5

Run this on one Linux machine from the repository root with Node 22, Docker Compose,
the cluster suite dependencies and the three Release binaries built from
`c365b2df735ace737d8c7d6c902c2bbc576874a4`. Use that commit's pinned kernel.
Unpack the corresponding architecture of **released v0.7.2** after checking
the release's SHA256SUMS. Check the files inside the package too. Get
`log-kinds.py` and `known-kinds.json` together from #1068 and record the revision.

```sh
node --test tests/cluster/u5-rollback/proof.test.mjs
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

## What to compare

* The three compute nodes start from the release, roll individually to the
  new build, back to the release, then forward again. Initialization and the
  control plane use the release throughout. Check each boot's six binary and
  policy hashes, new container, new membership instance and increasing epoch
  on its original data volume.
* The initial writes use regular Worker calls to one Durable Object, another
  object and its child facet, and a D1 binding. Wait for a new small file in
  **each** of the four histories before the next write. Require 240 distinct
  contiguous publication ends each. Compare every confirmed row in order
  through all three ingress ports at each roll. A forwarded request can reach
  the same owner from different ports.
* Require a new snapshot through the original history in each prefix. Publish
  three more rounds and wait for a new merged file spanning at least two small
  files in each. Use the normal clocks and retention settings throughout.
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
change or sample gap above three seconds resets the clock. The stop follows
the final all-node shortfall check. An empty array alone cannot establish
coverage of closed shards or shards with no other visible member. Compare
each stopping node's held count with the written and failed numbers in its
own top-level `shards-released` event. Keep missing counters explicit.

The membership check allows up to 60 seconds for an active peer list to
learn the new epoch. Record the lag separately. Start timing shortfalls
after the current generations agree. An unreadable state response during
this check and missing shortfall data remain failures.
