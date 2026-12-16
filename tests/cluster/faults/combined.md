# Tenant and object interruption checks

Record the OX parent, the TX input, the exact joint revision and the kernel
build for each run. Use a fresh Compose project for each case. Never use a
production bucket. The tests create and delete tenants and pause storage.

Build the daemons and install the CLI dependencies as for the other cluster
tests. Use the matching kernel directory. The following commands run the
fixture checks and the cases that need only the cluster binaries.

```sh
node --test tests/cluster/faults/combined*.test.mjs
node tests/cluster/run.mjs "$kernel" combined-deletion
node tests/cluster/faults/combined-outage.mjs "$kernel"
node tests/cluster/faults/combined-database.mjs "$kernel"
```

* The deletion case checks a sibling database while the tenant is live.
  A proxy holds the first conditional create for the next tenant revision.
  Tenant deletion can win that slot and remove it. The held request must
  then reach the bucket and succeed. Before any client lookup the losing
  writer must scan for a successor and read the permanent mark without
  publishing a new hint or notification.
* The outage case starts with two nonresident tenants. It confirms a write
  on the warm path and checks failed polling, warm policy service, cold
  refusal before dispatch and the first request after recovery. Short
  storage waits let the fixture observe a failed poll within the default
  lease. The same holder must read the original value. Deleting one class must
  leave the other tenant's class readable.
* The database case requires registered SQL and D1 dispatch and the
  tenant publication waiter. It starts with two cold databases in one
  tenant and a Worker bound only to the second. After deleting the
  first, it checks the removed name, then calls the Worker before
  reading the sibling by SQL. The first failed binding read still
  fails the probe even if later requests succeed. Reusing the name
  must allocate a new namespace without the original table. The probe
  compares the new row and the unmodified sibling. It checks the
  unknown-operation response without starting a restore.

The preview, alarm and partner probes also need the native reader from the same build.
Set `COWORKERD_CLUSTER_BIN_DIR` to the directory containing the daemons
and the reader. The reader decodes keys from the relay without receiving
bucket credentials.

```sh
cmake --build build --target coworkerd-data-ox-keys
export COWORKERD_CLUSTER_BIN_DIR="$PWD/build"
node tests/cluster/faults/combined-preview.mjs "$kernel"
node tests/cluster/faults/combined-alarm.mjs "$kernel"
node tests/cluster/faults/combined-alarm.mjs "$kernel" --publish-only
node tests/cluster/faults/combined-alarm.mjs "$kernel" --published
node tests/cluster/faults/combined-partner.mjs "$kernel"
node tests/cluster/faults/combined-partner.mjs "$kernel" --forwarded
node tests/cluster/faults/combined-partner.mjs "$kernel" --tenant
```

* The preview case needs the public D1 time travel info route. After
  a single SQL write, restart the node and confirm the tenant starts
  cold. The relay independently decodes the first LTX file and computes
  the ordered page digest. Derive the expected bookmark from that image
  before querying the public API. One millisecond before the first file
  must miss. Latest, the exact bookmark and the inclusive timestamp
  must all match that image. Check the source row again on the same
  instance. This case never requests a restore.
* The alarm probe checks the owner's locator before the start and the
  exact alarm hint before every file covering its commit. The relay
  records a boundary while the node is stopped, so an upload during
  recovery is distinguishable from a hint published before shutdown.
  The same node must open the original shard with a new member epoch
  and higher term. After restart only process state, logs and the relay
  are observed. The first routed
  read occurs after the matching alarm fires and must return the written
  value and the effect of firing it. The default run restarts directly.
  The `--publish-only` control rotates the durable process and performs
  one routed read on the warm node to drain the previous writer. It
  checks publication and stops before restart. The `--published` case
  uses that preparation, then restarts and requires autonomous firing.
* The partner probe selects the first owner before sending a request. The
  default run enters at the owner. With `--forwarded` it restarts the
  destination and waits for both peers to see the new epoch. The write
  and read enter at the same non-owner. The destination must start cold
  and load the tenant. After class deletion the forwarded case keeps
  the first response and the change in the ingress object log. Once
  the upload evidence is collected it asks each Worker whether the
  binding is present, without calling an object. It restarts the
  ingress and checks the binding again in a cold tenant. The binding
  must be absent. An empty log sample does not resolve an uncertain
  response. The `--tenant` case uses the same forwarded setup and
  deletes the entire tenant. It requires the namespace mark
  followed by the permanent tenant mark before release, withdrawal on
  every node, then a definitive route miss without dispatch or retry.
  All modes require the locator and start at the predicted owner. The
  peer fixture checks both other nodes' bucket reads, heartbeats and
  membership. Separate listeners identify the issuer of each PUT. The
  proxy refuses owner small logs for the chosen root and holds partner
  small logs before forwarding. At least one of those files must land
  after the namespace mark. A conflict alone cannot prove this. New
  publication under the deleted namespace fails the check. The observation
  ends after the post-deletion client response and a fresh peer sample.

A direct write through the selected owner does not exercise forwarding,
replacement of a partner or transfer of shard ownership. A database
registration is insufficient evidence of restored SQL rows. Report those
results separately.
