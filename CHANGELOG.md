# Changelog

## 0.7.20 (2027-01-02)

Upgrade from 0.7.19 one node at a time, the control plane last. Stored data keeps its format. Three settings are new, under
`processPool.memoryPressure`. See the [0.7.20 release notes](docs/releases/0.7.20.md).

- A node decides about new work from one reading of its service's memory, at three thresholds: at 80% of its budget it creates no
  new ordinary instances, at 90% it runs no new ordinary work itself, at 95% it declines new Durable Object calls and forwarding
  too. Running calls and open sockets go on. The thresholds can be set, and they replace the separate lines for requests,
  WebSocket upgrades and processes. With a new kernel. [#1215](https://github.com/coworkerd/coworkerd/pull/1215),
  [workerd#106](https://github.com/coworkerd/workerd/pull/106), for [#1214](https://github.com/coworkerd/coworkerd/issues/1214)
- Under a cgroup v2 memory limit the reading is `memory.current` without clean disk cache, so the cache of database files is not
  taken for pressure.
- With `processPool.threadedMemoryBytes` at `0`, the processes share the node's whole memory budget.
- The cluster test `publication-merges` waits for the log line it asserts. [#1220](https://github.com/coworkerd/coworkerd/pull/1220)

## 0.7.19 (2027-01-01)

Upgrade from 0.7.18 one node at a time, the control plane last. No setting changes, and stored data keeps its format. See the
[0.7.19 release notes](docs/releases/0.7.19.md).

- HTTP delivery, Worker execution and the ownership of an upgraded WebSocket are separated, with a new kernel. On the machine of the
  release check a minimal Worker answers 1,628 requests a second instead of 879, and an idle WebSocket that a Worker accepted costs
  19.4 KiB instead of 357.8 KiB. [#1205](https://github.com/coworkerd/coworkerd/pull/1205),
  [workerd#105](https://github.com/coworkerd/workerd/pull/105), for [#1157](https://github.com/coworkerd/coworkerd/issues/1157)
- With `processPool.threadedMemoryBytes` at `0`, ordinary processes share the execution pool instead of an equal share each.
- A Durable Object that stops being current while it is opened no longer ends the writer channel of its whole process.
  [#1217](https://github.com/coworkerd/coworkerd/pull/1217)

## 0.7.18 (2026-12-31)

Upgrade from 0.7.17 with every node, control plane and tool stopped at once, not one node at a time. The bucket needs no conversion. You
can go back to 0.7.17 in the same way. See the [0.7.18 release notes](docs/releases/0.7.18.md).

- Running work of a Worker keeps calling the Worker's own Durable Objects when something else in its tenant changes: another Worker's
  deployment, a secret, a database, a setting. Up to 0.7.17 such calls were refused until that work ended.
  [#1126](https://github.com/coworkerd/coworkerd/issues/1126)
- Deleting a tenant ends what is still running of it and lets its copies leave the node's processes. Up to 0.7.17 that work ran on until
  it ended by itself. [#1129](https://github.com/coworkerd/coworkerd/issues/1129),
  [workerd#104](https://github.com/coworkerd/workerd/pull/104)
- A node keeps tenants in memory by a budget (`desiredState.tenantCacheMaxBytes`, 128 MiB), no longer by a count of 256.
  [#1204](https://github.com/coworkerd/coworkerd/issues/1204)
- The node log says why a node refused the trial load of a deployment (`proposalFailure`).
  [#1011](https://github.com/coworkerd/coworkerd/pull/1011)
- **Coordinate the upgrade of all API servers, deployment tools and nodes.**
  [#1204](https://github.com/coworkerd/coworkerd/issues/1204) now uses one
  global change sequence. Old writers publish to streams that new nodes do
  not follow. Set `egress.clusterAddresses` for the control plane before
  restarting. See the [upgrade and rollback steps](docs/guide/install.md#upgrading-an-existing-bucket).
- By default each node checks one change key every five seconds. Control
  planes no longer write member records. After a short restart a node replays
  the changes it missed and reuses unaffected cached manifests. The default
  retention is 24 hours and the local recovery window is 12 hours.
- A manifest can be visible before its change notice. If publication is
  uncertain, check the tenant and republish as needed. An explicit same-value
  tenant PATCH returns a fresh receipt for the existing revision. See
  [deployment confirmation](docs/control-plane-api.md#deployment-confirmation-in-07).

## 0.7.17 (2026-12-30)

- [#1200](https://github.com/coworkerd/coworkerd/issues/1200) removes live process rotation.
  Deployments, rollbacks and Worker limit changes keep healthy children running. After a failure
  the supervisor reaps the child and completes any storage handoff before restarting its slot.
  Execution slots share the same node memory budget without a spare process.
- Remove `rotation` and `COWORKERD_ROTATION_*` before upgrading. Replace one complete node package
  at a time. See the [upgrade and rollback instructions](docs/releases/0.7.17.md).

## 0.7.16 (2026-12-29)

Upgrade from 0.7.4 to 0.7.15, one node at a time. The bucket does not change. You can go back to 0.7.15. See the
[0.7.16 release notes](docs/releases/0.7.16.md).

- A facet that failed to open gives back its place among the open facets of its object. After many failures every facet that was not
  open yet had been refused, also when the reason was gone. [#1196](https://github.com/coworkerd/coworkerd/issues/1196),
  [workerd#103](https://github.com/coworkerd/workerd/pull/103)

## 0.7.15 (2026-12-29)

Upgrade from 0.7.4 to 0.7.14, one node at a time. The bucket does not change. You can go back to 0.7.14. See the
[0.7.15 release notes](docs/releases/0.7.15.md).

- A node removes the local database files of its earlier runs when it starts, and the small records of owners and partners as soon as
  later ones have replaced them. They had stayed for good. `durableObjects.diskBytes` has no effect any more: a node refused writes
  of others at half of the disk. A disk that is really full is named in the log.
  [#1193](https://github.com/coworkerd/coworkerd/pull/1193)
- An owner without partners writes the records that already wait for its disk with one flush. With two nodes, objects stood still
  for seconds and calls ended as uncertain while the other node was away.
  [#1191](https://github.com/coworkerd/coworkerd/pull/1191)
- The node that takes over the shards of a stopping one no longer chooses that one as the only partner. With two nodes each write
  to such a shard waited 5 seconds and ended as uncertain. [#1192](https://github.com/coworkerd/coworkerd/pull/1192)
- A stopping node no longer asks the object store for what it knows before each upload. A node with many databases that were
  written just before stops sooner. [#1188](https://github.com/coworkerd/coworkerd/pull/1188)

## 0.7.14 (2026-12-29)

Upgrade from 0.7.4 to 0.7.13, one node at a time. The bucket does not change. You can go back to 0.7.13. See the
[0.7.14 release notes](docs/releases/0.7.14.md).

- After a node had stopped without notice, a small database that was written just before could stay closed on that node, with
  `cannot install the selected database`. 0.7.13 had made this common. No confirmed write was lost.
  [#1189](https://github.com/coworkerd/coworkerd/pull/1189)

## 0.7.13 (2026-12-28)

Upgrade from 0.7.4 to 0.7.12, one node at a time. The format of the bucket does not change. You can go back to 0.7.12. See the
[0.7.13 release notes](docs/releases/0.7.13.md).

- The owner of a database removes the files that a merge or a snapshot has replaced, also those that 0.7.3 to 0.7.12 have left.
  D1 databases keep seven days of history. [#1180](https://github.com/coworkerd/coworkerd/pull/1180)
- Entries in the bucket that lead to an alarm or to a former owner go when they are no longer needed.
  [#1178](https://github.com/coworkerd/coworkerd/pull/1178), [#1179](https://github.com/coworkerd/coworkerd/pull/1179)
- A stopping node does not begin again with all shards when another node has taken one of them.
  [#1172](https://github.com/coworkerd/coworkerd/pull/1172)
- A change notice that cannot be read no longer makes every step of a node wait.
  [#1177](https://github.com/coworkerd/coworkerd/pull/1177)

## 0.7.12 (2026-12-28)

Upgrade from 0.7.4 to 0.7.11, one node at a time. The bucket does not change. You can go back to 0.7.11. See the
[0.7.12 release notes](docs/releases/0.7.12.md).

- When a node comes back, writes no longer wait while shards change their owner or partners. Since 0.7.2 this could take 10 to
  20 seconds on a cluster that had been in use for some time. [#1184](https://github.com/coworkerd/coworkerd/pull/1184)
- A cluster that nobody uses asks the object store only for the heartbeats and the listings of its members. A node learns of a
  deployment from the listing, which now runs every 5 seconds. [#1183](https://github.com/coworkerd/coworkerd/pull/1183)

## 0.7.11 (2026-12-28)

Upgrade from 0.7.4 to 0.7.10, one node at a time. The bucket does not change. You can go back to 0.7.10. See the
[0.7.11 release notes](docs/releases/0.7.11.md).

- A stopping node hands over all its shards within seconds, those in use first, most of them with one request each.
  [#1165](https://github.com/coworkerd/coworkerd/pull/1165), [#1167](https://github.com/coworkerd/coworkerd/pull/1167),
  [#1168](https://github.com/coworkerd/coworkerd/pull/1168), [#1170](https://github.com/coworkerd/coworkerd/pull/1170)
- A shard that nobody uses has no owner after a restart and costs no requests. Alarms still go off on time.
  [#1169](https://github.com/coworkerd/coworkerd/pull/1169)
- An object no longer stays unavailable with `409 DO_SHARD_EPOCH_MISMATCH` after its shard changed partners. This could happen
  since 0.7.3. [#1166](https://github.com/coworkerd/coworkerd/pull/1166)
- When a node comes back, its shards get their partners in turns, eight at a time. The node goes on answering, a write that is
  under way is confirmed, and databases go on from their local files.
  [#1171](https://github.com/coworkerd/coworkerd/pull/1171), [#1174](https://github.com/coworkerd/coworkerd/pull/1174),
  [#1175](https://github.com/coworkerd/coworkerd/pull/1175), [#1176](https://github.com/coworkerd/coworkerd/pull/1176)
- The first opening of an object, a database or a facet asks the store far less.
  [#1164](https://github.com/coworkerd/coworkerd/pull/1164), [#1173](https://github.com/coworkerd/coworkerd/pull/1173)

## 0.7.10 (2026-12-27)

Upgrade from 0.7.4 to 0.7.9, one node at a time. The bucket does not change. You can go back to 0.7.9, not further. See the
[0.7.10 release notes](docs/releases/0.7.10.md).

- A write that is not confirmed in time closes its whole object at once, root and facets, and the next request opens it again
  from its own files. The process with the other objects is no longer replaced for it.
  [#1001](https://github.com/coworkerd/coworkerd/issues/1001), [#1138](https://github.com/coworkerd/coworkerd/issues/1138),
  [#1162](https://github.com/coworkerd/coworkerd/pull/1162), [coworkerd/workerd#101](https://github.com/coworkerd/workerd/pull/101)
- A facet that did not start or that broke is stopped, and the next call starts it again. The kernel is
  `kernel-cb406f35dd31-run-52076253573-1`. [#1138](https://github.com/coworkerd/coworkerd/issues/1138),
  [coworkerd/workerd#102](https://github.com/coworkerd/workerd/pull/102)
- A growing write is no longer refused with `DO_OBJECT_TOO_LARGE` after a moment in which the node was in doubt about its
  lease. [#1162](https://github.com/coworkerd/coworkerd/pull/1162)

## 0.7.9 (2026-12-27)

Upgrade from 0.7.4 to 0.7.8, one node at a time. The bucket does not change. There is no way back to an older version. See the
[0.7.9 release notes](docs/releases/0.7.9.md).

- A write waits for no disk when its shard has partners: the owner and the partners answer when the record is in a file, and
  one thread writes the files back behind the answers. [#1153](https://github.com/coworkerd/coworkerd/pull/1153)
- A node starts after a loss of power that has cut its last records.
  [#1153](https://github.com/coworkerd/coworkerd/pull/1153)
- A partner that comes back with fewer records than it had confirmed gets the rest from the owner at once.
  [#1153](https://github.com/coworkerd/coworkerd/pull/1153)

## 0.7.8 (2026-12-27)

Upgrade from 0.7.4 to 0.7.7, one node at a time. The bucket does not change. See the
[0.7.8 release notes](docs/releases/0.7.8.md).

- An object or a D1 database that was closed for being idle opens its own local file again, without the object store.
  [#1150](https://github.com/coworkerd/coworkerd/pull/1150)
- The same for an object with facets: each facet opens its own file when it is used. The names of the facets are read from the
  bucket once in an owner's term. [#1151](https://github.com/coworkerd/coworkerd/pull/1151)
- A local file that is not as the object left it is read from the store again.
  [#1150](https://github.com/coworkerd/coworkerd/pull/1150), [#1151](https://github.com/coworkerd/coworkerd/pull/1151)

## 0.7.7 (2026-12-26)

Upgrade from 0.7.4, 0.7.5 or 0.7.6, one node at a time. A node now uses up to 5 GiB of its disk for code and static files.
See the [0.7.7 release notes](docs/releases/0.7.7.md).

- Static files are fetched at their first request and kept on the disk, no longer all of them in memory. A site with many
  files can be deployed. [#1147](https://github.com/coworkerd/coworkerd/pull/1147)
- The code of Workers is on the disk and is read when an isolate starts. A deployment uploads only what the bucket lacks.
  [#1149](https://github.com/coworkerd/coworkerd/pull/1149)
- The file list of a package is decoded once for each version. [#1148](https://github.com/coworkerd/coworkerd/pull/1148)
- An object whose durable process ended in the middle of a commit or of `deleteAll()` opens again, with every confirmed
  write. [#1143](https://github.com/coworkerd/coworkerd/issues/1143)

## 0.7.6 (2026-12-26)

One repair. Upgrade from 0.7.5 or 0.7.4, one node at a time. See the [0.7.6 release notes](docs/releases/0.7.6.md).

- A facet no longer fails call after call when a request comes about 10 seconds after the last one, just as its object is
  closed for being idle. It hit objects that write nothing themselves and keep their data in facets only.
  [#1138](https://github.com/coworkerd/coworkerd/issues/1138)

## 0.7.5 (2026-12-26)

A request no longer waits for the object store when its Worker is loaded and its object or database is open. The bucket
does not change. Upgrade from 0.7.4, one node at a time. See the [0.7.5 release notes](docs/releases/0.7.5.md).

- A node keeps the owner of a shard that took its request and looks it up again only when that owner does not hold the shard
  any more, cannot be reached or is no longer a member.
  [#1067](https://github.com/coworkerd/coworkerd/issues/1067), [#1135](https://github.com/coworkerd/coworkerd/pull/1135)
- What a node knows about namespaces, claimed host names and names that nobody claimed stays in memory until a change notice
  names it. The routine check once a minute no longer empties it.
  [#1135](https://github.com/coworkerd/coworkerd/pull/1135)
- A partner checks the first write of an owner in a term against the object store and takes the next ones under that check.
  In doubt it checks again beside the write. `durableObjects.partnerGrants: false` makes it check every write before it
  takes it; 0.7.4 does not start with this setting in its configuration file.
  [#1134](https://github.com/coworkerd/coworkerd/pull/1134), [#1135](https://github.com/coworkerd/coworkerd/pull/1135)
- A store that is away for about 11 to 19 seconds, or a machine that stands still that long, no longer stops the writes of
  some objects and databases until their node restarts. A flush to the own disk, the channel of a durable process and the
  task that keeps the partners of a shard go on while a heartbeat has no answer yet; confirmations wait for it.
  [#1136](https://github.com/coworkerd/coworkerd/issues/1136), [#1135](https://github.com/coworkerd/coworkerd/pull/1135)
- A node that reads its own retirement record stops taking, sending and confirming writes. [#1134](https://github.com/coworkerd/coworkerd/pull/1134)
- `node/main.c++` is split into files under `node/serving/`. Log lines can name these files now.
  [#485](https://github.com/coworkerd/coworkerd/issues/485), [#1132](https://github.com/coworkerd/coworkerd/pull/1132)
- CI: the hosted run of a pull request takes about 20 minutes. [#1133](https://github.com/coworkerd/coworkerd/pull/1133)

## 0.7.4 (2026-12-25)

0.7.4 lets Workers and Durable Objects open TCP connections to the outside. No port is open until you list it. It also
repairs `fetch()` bodies that broke off and looked complete. The bucket does not change. Upgrade from 0.7.3, one node at a
time. See the [0.7.4 release notes](docs/releases/0.7.4.md).

- Workers and Durable Objects can open TCP connections with `connect()` from `cloudflare:sockets`, `node:net` and
  `node:tls`, plain or with TLS. Every connection is refused until its port is in `egress.tcpPublicPorts` or
  `egress.tcpPrivatePorts`. Private addresses also need the tenant's private network grant. Port 25 and the cluster's own
  addresses stay closed. An open connection ends when the tenant is deleted or loses the grant. The kernel is
  `kernel-3003c27446eb-run-51631265178-1`.
  [#950](https://github.com/coworkerd/coworkerd/issues/950), [#992](https://github.com/coworkerd/coworkerd/issues/992), [#1004](https://github.com/coworkerd/coworkerd/issues/1004), [#1108](https://github.com/coworkerd/coworkerd/pull/1108),
  [coworkerd/workerd#100](https://github.com/coworkerd/workerd/pull/100)
- New settings `egress.tcpPublicPorts`, `egress.tcpPrivatePorts`, `egress.tcpIdleMs`, `egress.tcpConcurrency` and
  `egress.tcpConnectsPerSecond`, and new environment variables `COWORKERD_EGRESS_TCP_PUBLIC_PORTS`,
  `COWORKERD_EGRESS_TCP_PRIVATE_PORTS` and `COWORKERD_EGRESS_CLUSTER_ADDRESSES`, also in the Compose file. 0.7.3 does not
  start with one of the new settings in its configuration file. [#1108](https://github.com/coworkerd/coworkerd/pull/1108)
- `fetch()` and TCP connections use the same code to resolve a name, check every address and connect.
  [#991](https://github.com/coworkerd/coworkerd/issues/991), [#1106](https://github.com/coworkerd/coworkerd/pull/1106)
- `fetch()` to a private address on port 8930 or 8934 is refused, also with the private network grant. These are the ports
  of the nodes. [#1111](https://github.com/coworkerd/coworkerd/pull/1111)
- Behind a NAT64 translator with a /64 prefix inside `64:ff9b:1::/48`, or a /96 prefix there whose fifth or sixth group is
  not zero, public addresses are refused that 0.7.3 let pass, with some prefixes all of them, also for `fetch()`.
  [#1111](https://github.com/coworkerd/coworkerd/pull/1111), [#1118](https://github.com/coworkerd/coworkerd/pull/1118)
- `fetch()` no longer reaches addresses that it should have refused: other nodes of the cluster by an address that the node
  did not know, for a tenant with the private network grant; private addresses, the metadata address and the cluster's own
  behind some NAT64 translators; the control plane's IPv6 address; and entries of `egress.clusterAddresses` in the form
  `::ffff:203.0.113.7`. More forms of private addresses inside IPv6 addresses are recognised. The
  [release notes](docs/releases/0.7.4.md) say whom it concerns and what helps on 0.7.3.
  [#1111](https://github.com/coworkerd/coworkerd/pull/1111), [#1118](https://github.com/coworkerd/coworkerd/pull/1118)
- A tenant looks up at most 8 names at a time on a node, `fetch()` and TCP together, and all tenants together 32. More
  lookups wait. [#1118](https://github.com/coworkerd/coworkerd/pull/1118)
- A node does not start with a wrong entry in `egress.clusterAddresses` or in the new variable
  `COWORKERD_EGRESS_CLUSTER_ADDRESSES`. In the file two kinds worked in 0.7.3: a host with a wrong port, such as `node2.example:89340`, and a name whose last part is a number, such as
  `storage.01`. A URL, a range and an incomplete address protected nothing. `coworkerd check --config FILE` finds them.
  [#1111](https://github.com/coworkerd/coworkerd/pull/1111)
- A `fetch()` body without a `Content-Length` that breaks off now arrives as broken. In 0.7.0 to 0.7.3 it looked complete.
  This concerns answers, answers of an outbound Worker, uploads that pause, and downloads that are passed on untouched. An
  answer that pauses for longer than `egress.timeoutMs` now fails. An upload whose stream fails in the script is not
  repaired ([#1112](https://github.com/coworkerd/coworkerd/issues/1112)). [#1111](https://github.com/coworkerd/coworkerd/pull/1111)
- A node refuses to start when a hook that publishes data to the bucket is not connected, and names it.
  [#961](https://github.com/coworkerd/coworkerd/issues/961), [#975](https://github.com/coworkerd/coworkerd/pull/975)
- The health check of the image reads the whole answer. Before, it could close the connection early, and the service then
  logged a connection reset. [#1026](https://github.com/coworkerd/coworkerd/issues/1026), [#1099](https://github.com/coworkerd/coworkerd/pull/1099)
- Tests: the lease capacity case sends its warm-up burst once and waits until it has drained.
  [#1014](https://github.com/coworkerd/coworkerd/issues/1014), [#1101](https://github.com/coworkerd/coworkerd/pull/1101)
- CI checks that a workflow reaches every cluster case. [#960](https://github.com/coworkerd/coworkerd/issues/960), [#977](https://github.com/coworkerd/coworkerd/pull/977)

## 0.7.3 (2026-12-24)

0.7.3 compacts databases in the bucket. In 0.7.0 to 0.7.2 no merge of several logs and no snapshot by a running owner
ever happened. At 65,536 small files a database stops uploading, and it can no longer be opened after it closes, after a
restart or after a takeover. A database that is written all the time is there in about 23 days. An object that goes idle
between its uses is there in 8 to 15 days with one use every 11 to 20 seconds. Upgrade every node from 0.7.2, in place and
one node at a time, and do not start 0.7.2 on the bucket again. See the [0.7.3 release notes](docs/releases/0.7.3.md).

- Owners merge the small logs of a database: at 64 of them, at 32 MiB of them, or after five minutes without a write.
  They merge merged logs with each other at 64 of them (16 in the step after an open) or at 32 MiB of them, but not in a
  database of 4 MiB or more that has no snapshot yet.
  [#949](https://github.com/coworkerd/coworkerd/issues/949), [#964](https://github.com/coworkerd/coworkerd/pull/964)
- Owners write snapshots, read from the running database while writes continue, when the logs after the last snapshot
  reach the size of the database and at least 4 MiB, or when there are more than 128 small logs in a database up to
  256 MiB. While a database has no snapshot yet, logs of either kind count toward the 128. The kernel is
  `kernel-aac9933f6ad2-run-50990675102-1`.
  [#949](https://github.com/coworkerd/coworkerd/issues/949), [#965](https://github.com/coworkerd/coworkerd/pull/965),
  [coworkerd/workerd#97](https://github.com/coworkerd/workerd/pull/97),
  [#1024](https://github.com/coworkerd/coworkerd/issues/1024), [#1025](https://github.com/coworkerd/coworkerd/pull/1025)
- Objects used in short bursts get merges and snapshots too. The owner takes one step about one second after a database is
  opened, and merges at 16 small logs in that step. If no place is free for it, the owner tries again about once a second.
  A database that is written without a pause is compacted too.
  [#996](https://github.com/coworkerd/coworkerd/issues/996), [#999](https://github.com/coworkerd/coworkerd/pull/999),
  [#1015](https://github.com/coworkerd/coworkerd/pull/1015)
- For a database that is written once every few minutes, the merge after five minutes without a write takes the new
  small logs alone and does not rewrite the merged logs before them.
  [#1085](https://github.com/coworkerd/coworkerd/issues/1085), [#1087](https://github.com/coworkerd/coworkerd/pull/1087)
- A database up to 256 MiB that has no snapshot yet gets its first snapshot when a cold open would read more than 128
  logs of either kind, so that merged logs do not pile up in it.
  [#1086](https://github.com/coworkerd/coworkerd/issues/1086), [#1087](https://github.com/coworkerd/coworkerd/pull/1087)
- A node merges and writes snapshots only when every live node that runs Durable Objects is on 0.7.3. A running node
  that has seen an older one waits ten minutes more. `durableLog.compactionWait` in the state of a node says what it
  waits for.
  [#1045](https://github.com/coworkerd/coworkerd/issues/1045), [#1058](https://github.com/coworkerd/coworkerd/pull/1058)
- A node logs `publication-small-log-backlog` when an open of a database would read more than 512 small logs. The state
  field `durableLog.data.maxSmallLogs` gives the largest number.
  [#1012](https://github.com/coworkerd/coworkerd/issues/1012), [#1019](https://github.com/coworkerd/coworkerd/pull/1019)
- A database with up to 262,144 small files can be opened. Before, the limit was 65,536. Regular uploads still pause at
  65,536 files, and compaction goes first.
  [#988](https://github.com/coworkerd/coworkerd/issues/988), [#1000](https://github.com/coworkerd/coworkerd/pull/1000)
- Opening a database goes on when the client has given up, and the next request joins it.
  [#988](https://github.com/coworkerd/coworkerd/issues/988), [#1009](https://github.com/coworkerd/coworkerd/pull/1009)
- The first open of a shard keeps running until it is settled. [#1074](https://github.com/coworkerd/coworkerd/pull/1074)
- Opening a large database from the bucket is faster: a node reads each file in steps that grow from 64 KiB to 8 MiB.
  [#995](https://github.com/coworkerd/coworkerd/issues/995), [#998](https://github.com/coworkerd/coworkerd/pull/998)
- 0.7.3 removes no file that a merge or a snapshot has replaced. The bucket grows until a later version removes them.
  [#987](https://github.com/coworkerd/coworkerd/issues/987), [#1022](https://github.com/coworkerd/coworkerd/pull/1022)
- Merges, snapshots and large backlogs are read and written on worker threads, within a limit for temporary files.
  [#737](https://github.com/coworkerd/coworkerd/issues/737), [#820](https://github.com/coworkerd/coworkerd/issues/820),
  [#948](https://github.com/coworkerd/coworkerd/pull/948)
- A draining node completes the Durable Object calls of its running requests, answers other nodes as a partner, and
  releases each shard on its own. When a partner stops, the owner asks the remaining one at once.
  [#928](https://github.com/coworkerd/coworkerd/issues/928), [#935](https://github.com/coworkerd/coworkerd/pull/935)
- Objects with open facets or WebSockets stay open when their owner changes partners. An idle database is closed as soon
  as its node loses the shard. [#929](https://github.com/coworkerd/coworkerd/issues/929),
  [#940](https://github.com/coworkerd/coworkerd/pull/940), [#941](https://github.com/coworkerd/coworkerd/pull/941)
- A single node that was killed before it uploaded a facet's writes serves the shard again after its restart. Before, the
  shard answered `503` after every restart.
  [#951](https://github.com/coworkerd/coworkerd/issues/951), [#970](https://github.com/coworkerd/coworkerd/pull/970)
- A single node that stopped abnormally at the moment a facet was deleted serves the shard again after its restart.
  [#976](https://github.com/coworkerd/coworkerd/issues/976), [#1002](https://github.com/coworkerd/coworkerd/pull/1002)
- An object with a facet opens again on a node that was killed and has come back. Before, it answered `503` there for
  good, and the log said `missing local recovery size`. [#1038](https://github.com/coworkerd/coworkerd/issues/1038),
  [#1039](https://github.com/coworkerd/coworkerd/pull/1039)
- After a crash a node can hold old records that it no longer needs. It keeps them for seven more days, in
  `owner-superseded/` and `partner-superseded/` of its data directory, and does not count the space that they take.
  [#1044](https://github.com/coworkerd/coworkerd/issues/1044), [#1046](https://github.com/coworkerd/coworkerd/pull/1046),
  [#1042](https://github.com/coworkerd/coworkerd/issues/1042), [#1043](https://github.com/coworkerd/coworkerd/pull/1043),
  [#1055](https://github.com/coworkerd/coworkerd/pull/1055)
- A returned node removes its local record of a term it proposed alone once it has read a later term.
  [#937](https://github.com/coworkerd/coworkerd/issues/937), [#936](https://github.com/coworkerd/coworkerd/pull/936)
- Nodes now require a liveness grace more than 2,150 ms above the heartbeat interval.
  This fixes the short-lease limit in 0.7.2. The defaults are unchanged. [#942](https://github.com/coworkerd/coworkerd/issues/942),
  [#943](https://github.com/coworkerd/coworkerd/pull/943)
- A facet that takes long to open no longer makes the node replace its durable process. The first call to it throws
  `STORAGE_UNAVAILABLE` after about three seconds, the open goes on, and the WebSockets of that object close once.
  [#1027](https://github.com/coworkerd/coworkerd/issues/1027), [#1032](https://github.com/coworkerd/coworkerd/pull/1032)
- A facet that takes long to open now opens also when the Worker writes to the object first. Before, such a facet never
  opened. [#1049](https://github.com/coworkerd/coworkerd/issues/1049), [#1053](https://github.com/coworkerd/coworkerd/pull/1053)
- An alarm stays scheduled when its handler keeps failing. After the sixth retry the node goes on trying, with a delay
  that grows to about 17 minutes. Before, the alarm was deleted. This differs from Cloudflare, which stops after six
  retries. Each further failure logs `alarm-extended-retry`. [#1061](https://github.com/coworkerd/coworkerd/issues/1061),
  [#1064](https://github.com/coworkerd/coworkerd/pull/1064)
- A node starts with a large `default` tenant. The start limit of 15 seconds counts from the last answer of the store.
  [#1030](https://github.com/coworkerd/coworkerd/issues/1030),
  [#1033](https://github.com/coworkerd/coworkerd/pull/1033)
- A node starts after an interrupted usage write and settles it itself. Before, it stopped with
  `unsettled prior usage mutation`. [#1028](https://github.com/coworkerd/coworkerd/issues/1028),
  [#1034](https://github.com/coworkerd/coworkerd/pull/1034)
- The control plane works on at most eight changes at a time. Large deletions use at most three of them, so deployments go
  on meanwhile. [#1029](https://github.com/coworkerd/coworkerd/issues/1029),
  [#1035](https://github.com/coworkerd/coworkerd/pull/1035)
- The control plane removes change-list entries older than one hour, and nodes forget control planes that are gone.
  [#641](https://github.com/coworkerd/coworkerd/issues/641), [#726](https://github.com/coworkerd/coworkerd/issues/726),
  [#944](https://github.com/coworkerd/coworkerd/pull/944)
- Nodes log which local files of idle databases they could remove from their disk. They remove none.
  [#952](https://github.com/coworkerd/coworkerd/issues/952), [#972](https://github.com/coworkerd/coworkerd/pull/972),
  [#978](https://github.com/coworkerd/coworkerd/pull/978)
- The bytes of a deleted namespace no longer count against the tenant's storage limit. Before, they counted until each
  node that had opened the namespace was restarted.
  [#953](https://github.com/coworkerd/coworkerd/issues/953), [#982](https://github.com/coworkerd/coworkerd/pull/982)
- A node logs one warning when it starts if its configuration sets any of the eight `durableObjects` settings that have no
  effect. The installation guide marks them and lists the thresholds that apply to uploads, merges and snapshots.
  [#989](https://github.com/coworkerd/coworkerd/issues/989), [#1003](https://github.com/coworkerd/coworkerd/pull/1003)

## 0.7.2 (2026-12-20)

0.7.2 changes the layout of the bucket once more, to bucket format 2. It starts on a fresh bucket and fresh node
directories: it does not read a bucket or a node directory created by 0.7.0 or 0.7.1, and they do not read its
bucket. Data kept in 0.7.0 or 0.7.1 does not carry over. Besides format 2, the container image comes only from
GitHub Container Registry. See the [0.7.2 release notes](docs/releases/0.7.2.md).

- A shard's ownership is one chain under `do/<namespace>/shards/<shard>/terms/`: term records `<term>` and end marks
  `<term>.end` (`released`, `continued` or `taken`), each created once, in strict alternation. The start record,
  which could leave a term number void, the release marker and the shard's `owner` hint are gone. A node that stops
  for maintenance ends its terms with `released`, and the next node creates the next term without asking the
  partners. A node that takes over a lost owner writes `taken` and collects the partners' `finish` answers before it
  creates the next term. `finish` no longer names a successor: inter-node generation 3.
  [#914](https://github.com/coworkerd/coworkerd/issues/914), [#922](https://github.com/coworkerd/coworkerd/pull/922)
- A stop or a departure that hands over a term whose local journal holds a reason-four settlement (records that a
  returning owner removed because its successor had selected a shorter history) completes when a later term of the
  shard is in the bucket. Before, it failed with "different deletion settlement".
  [#900](https://github.com/coworkerd/coworkerd/issues/900)
- Data file names carry no generation and spell the term in eight hexadecimal digits (`snapshot-<end>-<term>.ltx`,
  `log1-` and `log0-<start>-<end>-<term>.ltx`, `cut-<start>-<term>-<previous term>`), and so do alarm hints and
  facet deletion requests. The alarm locator moves from `alarm-wake/by-owner/` to
  `alarm-wake/<node>/<epoch>/<namespace>/<shard>/<term>-<nonce>`: a node's storage identity lists and writes
  `alarm-wake/*`. [#916](https://github.com/coworkerd/coworkerd/issues/916), [#930](https://github.com/coworkerd/coworkerd/pull/930)
- Counters in keys outside `do/` (manifest revisions, change-list and hostname-claim sequences, membership epochs,
  usage-row revisions) have ten decimal digits instead of twenty, and a time in a key has sixteen hexadecimal digits
  of Unix milliseconds. `tenants/<tenant>/current`, the restart mark and the 0.6 hourly usage keys are gone, and a
  node's start-up measurement moves from `members/<node>/probe/` to `nodes/<node>/probe/`. Records gain no fields:
  times become JSON integers named `...AtUnixMs`, and epochs and counters become numbers. A counter that would not
  fit is refused and shown in `storage.lastCounterError` (`/v1/status`), `usage.lastCounterError` or the membership
  error. A credential request with `expiresAtUnixMs` above 9007199254740991 is refused with `400`.
  [#917](https://github.com/coworkerd/coworkerd/issues/917), [#921](https://github.com/coworkerd/coworkerd/pull/921)
- The container image is distributed only through GitHub Container Registry: the Compose file starts
  `ghcr.io/coworkerd/coworkerd:<version>` and pulls it. A release no longer attaches an image archive
  (`coworkerd-<version>-linux-<arch>-image.tar.gz`), and none is needed. A host that cannot reach `ghcr.io` starts
  the image from a registry of its own that holds a copy (`COWORKERD_IMAGE_REPOSITORY`). The release page and
  `image.index` in the release records give the image's digest.
  [#909](https://github.com/coworkerd/coworkerd/issues/909), [#920](https://github.com/coworkerd/coworkerd/issues/920)
- The node's 0.6 shard ownership path, unused since 0.7.0, is removed.
  [#913](https://github.com/coworkerd/coworkerd/issues/913), [#924](https://github.com/coworkerd/coworkerd/pull/924)
- The cluster suite checks every key it writes to the bucket against the three format documents.
  [#918](https://github.com/coworkerd/coworkerd/issues/918), [#923](https://github.com/coworkerd/coworkerd/pull/923)

## 0.7.1 (2026-12-19)

0.7.1 fixes data correctness and what blocked outside users, on top of 0.7.0. Upgrade from 0.7.0 one node at a
time with the same bucket and node directories. A node directory in which 0.7.1 has removed a returning owner's
records past the selected history cannot be started by 0.7.0 again. See the
[0.7.1 release notes](docs/releases/0.7.1.md).

- A node that was killed and restarted in place with the same directory serves its objects again. It checks its
  retained records against the history its successor selected, keeps the matching part and removes the rest
  (settlement reason 4 in the local owner recovery journal, which 0.7.0 refuses at startup).
  [#893](https://github.com/coworkerd/coworkerd/issues/893), [#896](https://github.com/coworkerd/coworkerd/pull/896)
- A node that loses its membership lease and registers a new epoch in the same process now
  serves its Durable Object shards again without a restart. Before, after an object store
  outage longer than the lease, every shard of a multi-node cluster answered
  `503 DO_SHARD_WAITING` ("owner recovery is pending") until its owner's process was
  restarted. The new epoch now first ends the earlier epoch's writers and rebuilds the owner
  inventory from the local journals, as a process start does.
  [#904](https://github.com/coworkerd/coworkerd/issues/904), [#905](https://github.com/coworkerd/coworkerd/pull/905)
- A node judges its membership lease by a clock that never runs slower than the object store's: the `Date` of
  every store answer puts the lease clock forward by time the node's clocks did not count. Before, when an owner's
  virtual machine was paused while the upload confirming a write was in flight, the write could be answered as
  successful and then be missing on every node; it is now answered `503 RESULT_UNCERTAIN`. New state fields
  `membership.leaseClockAheadMs`, `leaseClockSteps`, `leaseClockLastStepMs` and `leaseClockUndatedAnswers`.
  [#906](https://github.com/coworkerd/coworkerd/issues/906), [#907](https://github.com/coworkerd/coworkerd/pull/907)
- A node logs the cause once when it cannot install a selected database, and after one immediate repair attempt
  allows one new install per second, so requests no longer each start a full download. The caller still gets
  `503 STORAGE_UNAVAILABLE`. [#895](https://github.com/coworkerd/coworkerd/pull/895)
- `deleteAll()` confirms the deletion of every stored descendant facet, children before parents, before it
  writes the parent's clear. A failed call can leave descendants deleted; repeat it to finish.
  [#819](https://github.com/coworkerd/coworkerd/issues/819)
- An S3 `HEAD` or `DELETE` answering 404 for a missing bucket is a storage error, no longer a missing object.
  [#718](https://github.com/coworkerd/coworkerd/issues/718)
- Every alarm store on a node is created by the one registry that records namespace deletion.
  [#632](https://github.com/coworkerd/coworkerd/issues/632)
- Closing a loop mailbox finishes a concurrent wake under the mailbox lock, which removes a data race.
  [#659](https://github.com/coworkerd/coworkerd/issues/659)
- `ctx.id.name` is set for objects loaded by name, across nodes, after WebSocket hibernation and in an alarm that
  wakes a cold object. Requires the kernel `kernel-8be6751dd4f8-run-50294136373-1`.
  [#855](https://github.com/coworkerd/coworkerd/issues/855)
- A Worker with a static `cloudflare:email` import and no email binding loads.
  [#856](https://github.com/coworkerd/coworkerd/issues/856)
- A node keeps a tenant's resident view across a catalog recheck that finds nothing changed, so the next call is
  no longer refused with `409 DO_NAMESPACE_UNAVAILABLE`. [#882](https://github.com/coworkerd/coworkerd/pull/882)
- Namespace inspection reports `epochUpdatedAtUnixMs` for each owner. [#888](https://github.com/coworkerd/coworkerd/pull/888)
- Each published release also publishes a multi-architecture image to `ghcr.io/coworkerd/coworkerd`, tagged with
  the version without the `v`. [#898](https://github.com/coworkerd/coworkerd/issues/898)
- New cluster case `namespace-purge` checks that deleting a class, a database and a tenant removes their stored
  data ([#573](https://github.com/coworkerd/coworkerd/issues/573)), and a measurement workflow records request
  interruptions across shard ownership changes ([#698](https://github.com/coworkerd/coworkerd/pull/698)).

## 0.7.0 (2026-12-18)

0.7.0 has one purpose: the data model. The layout of the bucket is fixed with this release. Durable Object data
moves to LTX files per database with shard ownership in terms, and tenant state moves to one directory per
tenant that a node loads on demand. 0.7.0 starts on a fresh bucket and does not read or convert a 0.6 bucket.
See the [0.7.0 release notes](docs/releases/0.7.0.md).

- The Compose `storage` entrypoint now passes `-master.peers=none` to SeaweedFS,
  enabling single-master fast resume so restarting the bundled object store
  reopens S3 in a couple of seconds instead of waiting a 10–20 s Raft election
  timeout. [#500](https://github.com/coworkerd/coworkerd/issues/500)

## 0.6.4 (2026-12-13)

In 0.6.4 a node spreads requests, Worker calls and WebSocket traffic across its CPU cores: it starts one
forwarding loop for each CPU it may use, at most 16, and the control loop keeps admission and placement.
Tenant egress policy moves to outbound Workers, and control planes and nodes publish their addresses and
state through the object store. Upgrade the cluster as a whole. See the
[0.6.4 release notes](docs/releases/0.6.4.md).

- WebSocket control frames larger than 125 bytes now close the connection with
  code 1002. If the node cannot reserve memory for a frame, it closes with
  1013. The forwarding loop rejects upgrade responses with a
  `Sec-WebSocket-Protocol` value over 1,024 bytes. If it cannot determine the
  Worker limit that ended a connection within one second, it reports
  `RESULT_UNCERTAIN` in the close reason. [#438](https://github.com/coworkerd/coworkerd/issues/438)

- With forwarding loops enabled, the accepting loop serves static assets for public
  ingress, Service Bindings and `ASSETS`. A node-wide package owner loads verified
  indexes and bytes. A drain counts local asset responses and cuts them at its
  ingress deadline. [#461](https://github.com/coworkerd/coworkerd/issues/461)

- `GET /__coworkerd/state` now includes `forwardingPeerConnections` next to `peerConnections`,
  reporting the forwarding loops' outbound peer sessions summed per peer (`connected`, `connecting`,
  `connectAttempts`, `successfulConnections`, `disconnects`). Each loop publishes its pool snapshot
  on state changes so reads do not block any forwarding loop; `peerConnections` continues to count
   only the control loop's own sessions. [#480](https://github.com/coworkerd/coworkerd/issues/480)

- `cowctl deploy` no longer copies the adapter's dependencies when staging a
  Wrangler build on filesystems without file clones (such as Linux ext4); it
  hard-links them instead and falls back to copying where hard links are
  unavailable, while macOS keeps APFS clones. Sending `SIGTERM` or `SIGINT` to
  a running deploy now also stops its Wrangler process and keeps the signal as
  the exit status. [#476](https://github.com/coworkerd/coworkerd/issues/476)

- The `ingress` count in node state and drain records now includes requests waiting for
  the control loop. Forwarding loops log the cleaned text of errors on one line.
  Management requests receive HTTP 503 when the node's shared 1 MiB allowance for
  their request headers is exhausted. [#439](https://github.com/coworkerd/coworkerd/issues/439)

- The node prints a stack trace with module-relative addresses for SIGSEGV, SIGBUS,
  SIGFPE, SIGABRT, SIGILL, SIGSYS and `std::terminate`. It exits with status 1
  without a core dump. A signal previously ended the process directly, which
  shells report as 139 for SIGSEGV or 134 for SIGABRT.
  [#453](https://github.com/coworkerd/coworkerd/issues/453)

- Finished ordinary HTTP operations release their execution-report records even while
  background work retains the request lease. Process-exit handling consumes pending
  execution reports after confirming the exit.

- The durable log runs on a thread with an event loop of its own. Reading the durable processes' records, ordering,
  flushing and confirming them no longer wait for the node's main loop; sessions to peers still run there. A node whose
  log stands still keeps answering, sends no heartbeat and so gives its shards up, and says so in two `[membership]`
  lines and at the state endpoint. With `COWORKERD_EVENT_LOOP_TRACE` the log writes a second file, `<path>.durable-log`.
  Part of [#436](https://github.com/coworkerd/coworkerd/issues/436).

- Forwarding loops accept ingress and peer connections and own eligible ordinary
  HTTP execution connections, uploads and responses. Admission and placement
  decisions remain on CONTROL, along with requests that use compatibility
  paths. The node starts one forwarding loop per available logical CPU, up to
  16, accounting for Linux cgroup v2 quotas. The old CONTROL ingress and peer
  listeners are removed, and setting
  `COWORKERD_FORWARDING_LOOPS_FOR_TEST=0` causes a startup configuration error.
  [#439](https://github.com/coworkerd/coworkerd/issues/439)

- Forwarding loops now carry frames for eligible WebSocket upgrades, including
  connections handed off to a Durable Object on another node. After handoff,
  traffic can continue while the execution node's control loop is busy. Managed
  messages still wait for a decision on the object's home control loop.
  [#438](https://github.com/coworkerd/coworkerd/issues/438) ·
  [#494](https://github.com/coworkerd/coworkerd/issues/494)

- Remote Service Binding HTTP and JS RPC, Durable Object and D1 calls use forwarding
  loop sessions for transport. CONTROL still owns placement, admission and completion.
  The per-peer dial and disconnect counters in `peerConnections` cover CONTROL-owned
  sessions. Expiry of a retained remote JS RPC capability on a forwarding loop can
  revoke the capability without incrementing the sending node's
  `jsRpc.failures.LEASE_EXPIRED` counter.
  [#462](https://github.com/coworkerd/coworkerd/issues/462)

- A call that needs a new native session to a busy Durable Object home can wait
  for registration up to its own invocation deadline.
  [#489](https://github.com/coworkerd/coworkerd/issues/489)

- Administrators can attach an outbound Worker and per-call parameters to a tenant. Ordinary and
  Durable Object global fetches use that policy, with closed failures, customer resource accounting
  and independent body/socket lifetimes. Node `egress.tenants` lists and per-tenant rate overrides
  are removed; even an empty legacy key requires explicit migration. Private-network grants are
  administrator-controlled tenant records. See the installation guide and outbound-policy example.
  [#415](https://github.com/coworkerd/coworkerd/issues/415)

- A Durable Object's background work is no longer cut off 35 seconds after its event. A quiet
  object's WebSocket message handler, `waitUntil` work and timers can continue until completion
  or object lifecycle cancellation, under the existing pending-operation retirement rules.
  Answered socket events return their mailbox place while retained attempt memory stays charged.
  Ordinary Workers keep their 30-second background limit and cleanup margin.
  [#425](https://github.com/coworkerd/coworkerd/issues/425)

- `node:fs` shows a Worker's own modules as read-only files under `/bundle`, on both module registries, as on
  Cloudflare. `/tmp` stays writable.
  [#371](https://github.com/coworkerd/coworkerd/issues/371)

- A buffer allocation that the tenant's memory budget refuses, and that V8 does not retry, leaves nothing recorded:
  a later garbage collection no longer ends the call for an allocation whose failure was already reported.
  [#370](https://github.com/coworkerd/coworkerd/issues/370)

- Node dispatch consumes an owned execution grant on its existing control-loop path; a deterministic
  regression pins admission teardown ordering before the planned forwarding-loop transport move.

- A Durable Object alarm whose Worker cannot be loaded (`LOAD_FAILED` with category `evaluation` or `limit`) is a
  failed attempt, retried with backoff; when the retries are spent, a clear request that fails is sent again after
  the last backoff step (64 seconds). `package-unavailable` is retried without counting.

## 0.6.3 (2026-12-10)

In 0.6.3 a Worker's memory limit and CPU limit also end optimized loops, the memory limit counts buffers as they
grow in place, and a call that a limit has ended runs no more of the Worker's code. Node admission loses the Worker saturation gate and
the whole-node memory band. The kernel stays on upstream workerd `v1.20261203.1` with V8 15.9.128.39. See the
[0.6.3 release notes](docs/releases/0.6.3.md).

- A Durable Object open returns a specific refusal when the runtime can confirm that the event
  never started. Worker load failures return `LOAD_FAILED` with the load category. A WAL channel
  that is still coming up or an isolate whose reset did not finish within five seconds can return
  `DO_UNAVAILABLE`. A process
  that cannot create the Worker's isolate group returns HTTP 503 `OVERLOADED` with
  `dispatched: false` and `retryable: true`, previously an HTTP 502 response. An invalid route returns
  `DO_UNAVAILABLE` that is not retryable. After a WAL refusal the first attempt can be placed once more while
  the calling Binding's parent lease is live.
  [#277](https://github.com/coworkerd/coworkerd/issues/277)

- `cowctl deploy` and `rollback` report a lost control-plane reply as an unknown outcome (exit 3),
  naming the same version to retry. Socket resets, interrupted response bodies and unstructured gateway
  502/504 replies no longer imply that the write failed. Known connection-establishment failures retain
  the unreachable-control-plane diagnostic. [#384](https://github.com/coworkerd/coworkerd/issues/384)

- Worker limits updates recheck the tenant's current CPU and memory ceilings inside the manifest write,
  so a queued update sees an administrator's preceding ceiling change and returns `422 QUOTA_EXCEEDED`
  without changing the Worker. [#379](https://github.com/coworkerd/coworkerd/issues/379)

- Node admission removes `WORKER_SATURATED` and `LOAD_BAND_REJECTED`: copy growth replaces the
  single-isolate signal, while memory and descriptors are checked by their owning processes.
  `NODE_CPU_SATURATED`, readiness and resource refusals remain. CPU fallback rotates candidates of
  equal health priority without sorting in-flight counts. The whole-node band, its 100 ms sampler,
  shared descriptor and placement/refusal `loadBand` fields are removed. Remove
  `memoryWatermarkEnabled`, `placement.loadBandForTest` and `COWORKERD_MEMORY_WATERMARK_ENABLED`
  from configurations. Host diagnostics use the daemon's own memory refusal. Daemon sampling,
  budget, allocator trimming and process rotation remain. Runtime lifecycle snapshots remove
  `isolateBusy` and its lock observer/window. Runtime RSS is sampled every 500 ms and expires
  after 1.5 seconds; admission leaves 10% of the process budget, capped at 512 MiB. During a mixed
  upgrade, a 0.6.2 node’s `WORKER_SATURATED` is an ordinary retryable refusal; the upgraded node
  does not revisit it in the CPU fallback pass.
  [#272](https://github.com/coworkerd/coworkerd/issues/272)

- Once a memory or CPU limit has decided to end a call, no more of the Worker's code runs in that call: no `catch`
  or `finally` block, and nothing after a refused buffer allocation, a `memory.grow` or a
  `WebAssembly.instantiate()`. The call ends as `MEMORY_LIMIT_EXCEEDED` or `CPU_LIMIT_EXCEEDED` as before. Up to
  0.6.2 a Worker could catch the `RangeError` of an allocation refused at the memory limit and run on to the end
  of that entry into its code. (V8 patches 0063 and 0064.)
  [#337](https://github.com/coworkerd/coworkerd/issues/337)

- On macOS, SIGTERM and SIGINT wake the node and control plane through a self-pipe.
  A kqueue signal notification could arrive before the signal appeared pending, leaving shutdown
  waiting until another signal. Deployment API tests now require a clean SIGTERM exit and bound
  each setup, request and cleanup step with phase and process-log diagnostics.
  [#387](https://github.com/coworkerd/coworkerd/issues/387)

- An untouched WebSocket passed through an ordinary Worker from a hibernatable Durable Object can hand off to
  the node after its initial two-second window was busy. Once both original proofs have matched, the node waits
  for the same live route to reach a frame boundary, then releases the ordinary response bridge. Missing or
  refused proofs keep their existing behavior. Deferred routes retain the ordinary context, socket-held invocation
  lease and both relays until commitment or close; the upgrade request's 30-second drain does not end this wait.
  A parked home can wake and finish the same handoff. Closing, fencing, a lost lease or leg/session, or a refused
  peer release ends the attempt and releases its waiter. The peer home's HTTP request is released at the first
  safe boundary and stays released if another write delays commitment. State replaces `local-leg-busy` and
  `peer-leg-busy` with `local-deferred-busy` and `peer-deferred-busy`; it adds `peer-binding-ended`,
  `local-deferred-client-ended` and `local-deferred-home-ended` terminal outcomes. Up to 0.6.2 a busy first window
  kept that bridge for the life of the connection. [#291](https://github.com/coworkerd/coworkerd/issues/291)

- A deployment or activation whose storage write may have applied answers `DEPLOYMENT_OUTCOME_UNKNOWN`
  when its result cannot be confirmed, including index contention after the manifest committed. `cowctl`
  exits with 3 and prints the same-version deploy or rollback command that is safe to repeat; an absent
  version in the control plane's mirror does not prove failure. A confirmed read-back still succeeds;
  a failure before the write keeps `STORAGE_UNAVAILABLE`, and a confirmed revert keeps `CONFLICT`. [#344](https://github.com/coworkerd/coworkerd/issues/344)

- The SQLite heap cluster test holds pending work while observing a warmed page cache and opening all 256 objects,
  so idle trimming or retirement cannot race a slow observer or setup. Failures report the round, baseline and timed
  reservation samples.
  [#358](https://github.com/coworkerd/coworkerd/issues/358)

- A Worker's CPU and memory limits can be set with its first activating upload, or when activating a staged version.
  Trial loading uses the requested limits within tenant ceilings; a failed trial preserves the previous version and
  limits. Deploys without limits and rollbacks keep the Worker's current values. Wrangler `limits.cpu_ms` is accepted,
  and `cowctl deploy --memory-mib N` sets memory. An upload without activation refuses limits.
  Upgrade nodes before the control plane: every trial now sends prospective limits, which 0.6.2 nodes reject;
  without an upgraded node, activations and rollbacks that need a trial return `503 TRIAL_UNAVAILABLE`.
  [#275](https://github.com/coworkerd/coworkerd/issues/275)

- A missing `node:*` import with Node compatibility enabled is reported as `UNSUPPORTED_NODE_MODULE`,
  with the missing module's name, instead of incorrectly asking for `nodejs_compat`. The classification
  accounts for explicit flags and date defaults, on both module registries. A version with Node
  compatibility disabled still receives `COMPATIBILITY_FLAG`.
  [#276](https://github.com/coworkerd/coworkerd/issues/276)

- A call that keeps allocating without returning to the host, such as an optimized loop that retains arrays through
  builtins alone, ends as `MEMORY_LIMIT_EXCEEDED`, in a Worker and in a Durable Object, and its process goes on
  serving the other tenants. Its heap ends above the memory limit by at most one young generation of V8 (64 MiB) and
  what the code allocates in two intervals between interrupt checks. Up to 0.6.2 V8 could leave such a loop
  without an interrupt check, and the limit did not end it. V8 now leaves out the interrupt check of a loop only when
  the loop runs fewer than 5,000 iterations and contains no other loop and no call.
  [#347](https://github.com/coworkerd/coworkerd/issues/347)
- The pages a resizable `ArrayBuffer` or a growable `SharedArrayBuffer` commits as it grows in place count toward
  the memory limit when they are committed: a growth past the limit throws a `RangeError` and the call ends as
  `MEMORY_LIMIT_EXCEEDED`. Up to 0.6.2 such a growth was not counted when it happened.
  [#346](https://github.com/coworkerd/coworkerd/issues/346)
- A `WebAssembly.Memory` counts toward the memory limit at its length, page by page as its pages are committed. Up
  to 0.6.2 a memory that had grown was charged at the next power of two of its length, up to twice its size,
  against the Worker's limit and against its process's reservation.
  [#363](https://github.com/coworkerd/coworkerd/issues/363)
- A collection that finds a Worker's memory count at its limit no longer ends the call by itself: the count is
  collected and taken again at V8's next interrupt check, and the limit decides on that. Up to 0.6.2 a scavenge
  could end a call as `MEMORY_LIMIT_EXCEEDED` on old-generation objects that were already dead.
  [#348](https://github.com/coworkerd/coworkerd/issues/348)
- A call that ends because its process is short of memory is reported as `PROCESS_MEMORY_PRESSURE` also when V8
  runs its last-resort collection on the way, and the Worker's isolate stays in use. Up to 0.6.2 such a call was
  reported as the Worker's own `MEMORY_LIMIT_EXCEEDED`. A Worker at its own limit is reported as that, under
  process pressure too.
  [#342](https://github.com/coworkerd/coworkerd/issues/342)
- A runtime API implemented in Rust fails with a `RangeError` when the memory limit refuses a buffer it makes, as
  the APIs implemented in C++ do.
- A Worker whose `compatibility_date` is 2026-11-17 or later, or that sets `new_module_registry`, loads on
  workerd's new module registry, as on Cloudflare. Up to 0.6.2 such a Worker was refused at deployment unless it
  set `legacy_module_registry`. What a Worker sees on the new registry is in section 3 of the
  [compatibility scope](docs/guide/compat.md).
  [#369](https://github.com/coworkerd/coworkerd/issues/369)
- `cowctl` runs Wrangler with its banner hidden, and so without the update check that comes with the banner: a request
  to the npm registry for Wrangler's latest version. Up to 0.6.2 a build made that request unless Wrangler had made it
  within the hour, and the build, and so `cowctl deploy`, did not end before the request had: a registry that answered
  slowly or not at all held the deploy. Wrangler still makes the request when the configuration has a field it does
  not know, for example an empty one that `cowctl` ignores with a notice, and a build does not wait for it: when
  Wrangler has recorded the build's result in its output file and has not exited 3 seconds later, `cowctl` ends it
  and the build has the recorded result. `cowctl`, which reads the configuration through Wrangler's interface, makes
  the same request itself and exits without waiting for it; the adapter's own command line
  (`node cli/adapter.mjs CONFIG OUTPUT`, `lib/cowctl/adapter.mjs` in a release) now also exits when it has printed
  its result. A project's own Wrangler that records no result in that file is waited for until it exits, as up to
  0.6.2. The build's output file is its own: a caller's `WRANGLER_OUTPUT_FILE_PATH` or
  `WRANGLER_OUTPUT_FILE_DIRECTORY` receives nothing of the build.
  [#372](https://github.com/coworkerd/coworkerd/issues/372)

## 0.6.2 (2026-12-06)

0.6.2 moves the execution kernel to upstream workerd `v1.20261203.1` with V8 15.9.128.39. Configuration, `/v1`,
the bucket format and the limits are those of 0.6.1. See the [0.6.2 release notes](docs/releases/0.6.2.md).

- The kernel advances to upstream workerd `v1.20261203.1` with V8 15.9.128.39. WebSockets gain
  `bufferedAmount`, `onopen`/`onmessage`/`onclose`/`onerror`, and binary `send(Blob)`;
  SQL cursors gain `close()` and disposal; compression streams accept `"brotli"`.
  A response body aborted by its producer is an error instead of a completed body, and
  `performance.mark()` and `performance.measure()`
  structured-clone their `detail`. The compatibility table extends to 2026-12-17; an upload still
  cannot use a future UTC date. Tenant isolates do not use upstream's new V8 loading hint.
  See [the 0.6.2 compatibility changes](docs/releases/0.6.2.md) for flags and Node module observations.
- An isolate is told that it is idle when its last request in flight ends, and V8 can collect then. 0.6.1 did
  not do this.
- On x86-64 the steady system call allowlist gains `arch_prctl`: V8 15.9 asks the kernel for the address
  untag mask while it runs. The other allowlists hold the calls of 0.6.1.
- Two internal steps of the peer journal work are included (#314, #356). The capability they belong to stays
  off ([#201](https://github.com/coworkerd/coworkerd/issues/201)).


## 0.6.1 (2026-12-05)

0.6.1 changes how calls execute. A call that waits holds no thread, no call slot and no connection of its
own, and a node admits work by memory and descriptors. See the [0.6.1 release notes](docs/releases/0.6.1.md).

- **Behavior change.** A stateless Worker runs on the event loop of an isolate copy, and each call is a task
  on that loop. A copy has one thread while it has work. A call that waits for an upstream, streams a
  response or holds a WebSocket keeps its state and shares that thread. A Worker that keeps a copy busy gets
  further copies when cores and memory allow. Up to 0.6.0 each call had a thread of its own.
  [Execution model](docs/execution-model.md)

- A Worker that streams a response in freshly allocated chunks is no longer ended with
  `MEMORY_LIMIT_EXCEEDED` under load, as it was in 0.6.0. The memory limit is applied after V8 has
  collected and retried the allocation, and a buffer that is already freed is no longer counted twice.
  [#317](https://github.com/coworkerd/coworkerd/issues/317)

- **Behavior change.** Memory, age and request count no longer trigger process rotation. Remove
  `rotation.residentBytes`, `rotation.maxAgeMs` and `rotation.maxRequests` and their environment equivalents
  before starting a node. Resource refusal, idle reclaim and invocation limits handle memory pressure.
  Inspect per-generation RSS in the node state and `[process-rss]` logs for sustained pressure.
  Binary upgrades and manual rotations continue. [Process rotation](docs/process-isolation.md#9-process-rotation)

- **Behavior change.** Ingress WebSockets are admitted by the node's memory and descriptor budgets by
  default. A positive `ingress.webSocketsPerNode` still caps pending upgrades and open sockets.
  Forwarded upgrades meet the WebSocket memory line at the execution node and at a separate Durable
  Object home. Refusals identify the exhausted resource. [Inbound WebSocket capacity](docs/guide/install.md#inbound-websocket-capacity)

- When a Durable Object takes ownership of a parked WebSocket, the ordinary Worker that passed on
  the upgrade can release its call and socket state. Handoff works locally and over the authenticated
  peer routes. Across four paired Linux ARM64 routes, measured RSS per additional parked socket fell
  from 664–769 KiB to 249–353 KiB. [Parked WebSocket measurements](docs/idle-websocket-profile.md#parked-socket-handoff-by-route)

- **Behavior change.** Dynamic stateless placement tries at most three distinct nodes by default.
  Set `initialPlacementHops` to increase the limit.

- A WebSocket that the client closes first, and whose close the Worker answers, now ends the
  Worker's request as completed. The process ended it as a disconnect, and the node recorded the
  invocation as failed with an internal error.

- Fix a shutdown bug where a node draining while a response was still held could reach its drain
  deadline and kill idle processes.

- Ordinary and quarantine calls use resource-based admission. Remove `placement.rootLimit`,
  `placement.nestedLimit`, `placement.tenantRootLimit`, `placement.tenantNestedLimit`,
  `placement.tenantBorrowBelowPercent`, `processPool.tenantInFlightLimit`,
  `processPool.tenantAdmissionWaitMs` and `processPool.threadedThreadIdleMs`. Startup also
  refuses the retired environment overrides. Use `processPool.ordinaryCopyLingerMs` for
  owner linger. Existing configurations can still include `processPool.inFlightLimit`.
  [Configuration reference](docs/guide/install.md#5-configuration-reference)

- Pair the node with the matching execution-session kernel. Ordinary copies and durable homes share
  an authenticated transport for multiple calls. Each call retains its own execution receipt and
  cancellation. Ordinary startup waits within the request deadline, up to 30 seconds. A quiet
  ordinary owner closes sessions that remain open 750 ms after it fences the copy.

- Kernel provenance now identifies the pinned workerd fork commit in both daemons' `--version` output
  and in the product release record alongside the kernel archive digest. The node state endpoint and
  `/v1` version objects report it as `workerdCommit` wherever they expose kernel provenance. The legacy
  `workerdUpstream`, `patchSeries` and `patchSeriesSha256` keys remain in the responses that previously included
  them and return `null` from current daemons. The control plane forwards values reported by older nodes.
  [Kernel contribution and release workflow](docs/kernel.md)

- Durable admission now accounts for retained memory and actual descriptors. The compatibility field
  `processPool.inFlightLimit` no longer sets a durable call ceiling, and startup configuration no longer
  emits `processPool.durableInFlightLimit`. In authenticated node state, `processes.nativeExecutionMemory`
  shows retained bytes by use, including `sqlCancelBytes`, and `processes.invocationDescriptors` includes `egressClient` and
  `egressUpstream`.
  [Cluster state reference](docs/cluster-state.md)

- A running node rechecks the Durable Object format marker of its bucket on the membership
  heartbeat interval, before it takes ownership of a shard and before it publishes recovery
  history. When two full reads confirm a change to another recognized format, the node drains
  with `durable-root-changed` and exits with code 3. Restart it with a release that supports the
  bucket's format. If the marker cannot be read, that one operation fails and can be retried when
  the store answers, and the node keeps running. Until now a node compared the marker only when
  it started. [Troubleshooting](docs/guide/install.md#10-troubleshooting)

- The object-store client retries transient answers, where 0.6.0 took a 503 as final. GET, HEAD and listings
  retry HTTP 500, 502, 503 and 504. After such an answer a conditional create reads its key back, and sends
  the PUT again only after a 404. The default is three retries with randomized backoff (`storage.max503Retries`,
  `storage.operationTimeoutMs`, `storage.retryInitialBackoffMs`, `storage.retryMaxBackoffMs`).
  `coworkerd check storage` reports each failed concurrent create with its status. [Object store retries](docs/guide/install.md#object-store-retries)

- A node at its own memory line refuses ordinary requests with `503 OVERLOADED` and reason `node memory`,
  or `node memory sample unavailable` when its last reading is older than 1.5 seconds. The node state reports
  `memory.daemonSampleAgeMs`, `memory.daemonOrdinaryRefusal` and `memory.daemonWebSocketRefusal`. When the
  node reaches its egress memory limit during a Worker's upstream call, the Worker's `fetch()` rejects with
  `EGRESS_FAILED: node egress memory`. [Inbound WebSocket capacity](docs/guide/install.md#inbound-websocket-capacity)

- RustFS 1.0.7 with four members on three hosts passed the correctness criteria under member, network, disk
  and whole-store faults. The install guide states the scope.
  [RustFS evaluation](docs/guide/install.md#rustfs-evaluation) · [#318](https://github.com/coworkerd/coworkerd/issues/318)

- Both published system call tables can be enforced. In 0.6.0, enforcing both could kill a child process
  before it was ready. The tables now include a reviewed list of calls that depend on the host, and the
  release's package test runs every process class with both tables in `enforce`. The defaults do not change.
  [System call allowlist](docs/guide/install.md#system-call-allowlist) · [#163](https://github.com/coworkerd/coworkerd/issues/163)

- When storage is unreachable while a Durable Object opens or its root is prepared, the tenant sees the
  storage error. 0.6.0 answered `internal error`. [#54](https://github.com/coworkerd/coworkerd/issues/54)

- A burst of first opens of Durable Objects no longer leaves other calls and the node's state endpoint
  waiting for seconds. The ingress listener and cold routing no longer wait for the node's event loop to go
  idle, and the file work of rebuilding an object runs off that loop.
  [#174](https://github.com/coworkerd/coworkerd/issues/174) · [#22](https://github.com/coworkerd/coworkerd/issues/22)

- A warm isolate no longer keeps a record for each thread that has left it.
  [#170](https://github.com/coworkerd/coworkerd/issues/170)

- First-run fixes from the 0.6.0 package. The control plane answers `GET /__coworkerd/ready`, which the
  Compose health check uses. Database create and delete results carry `tenantIndexRevision`, and `cowctl`
  waits on it. `cowctl d1 create` prints its heading before the progress lines, and `cowctl` says how to
  store a new credential. The sandbox Compose file takes a named AppArmor profile from
  `COWORKERD_SANDBOX_APPARMOR_PROFILE`. The quickstart and the install guide are corrected. [#177](https://github.com/coworkerd/coworkerd/issues/177) · [#182](https://github.com/coworkerd/coworkerd/issues/182)

## 0.6.0 (2026-11-29)

Stateless Workers, Durable Objects and databases all run on the threaded server. It is the only backend.
Install 0.6.0 with fresh data directories, a new bucket and new configuration. Coworkerd does not carry
forward 0.5 state or configuration. See the [0.6.0 release notes](docs/releases/0.6.0.md).

- **Behavior change.** Durable Objects and databases always use the threaded server. Threaded alarms use request admission. The node rejects these configuration fields as unknown: `durableObjects.threadedStorage`, `durableObjects.alarmFireConcurrency`, `workerdPath`, `runtimePath`, `gc`, `idleDestroyIntervalMs`, `processPool.probeOverdueMs`, `processPool.pausedAdmissionWaitMs`, `processPool.sqlCpuLimitMs` and `processPool.sqlWallLimitMs`. Set `processPool.threadedExecutable` to select a different executable path. The release package ships `coworkerd-threaded` and checks both syscall tables against its digest. `placement.tenantRootLimit` and `placement.tenantNestedLimit` exclude Durable Object and database calls. See the [configuration reference](docs/guide/install.md#5-configuration-reference).

  The node no longer reads `COWORKERD_RUNTIME_FILE`, `COWORKERD_IDLE_DESTROY_INTERVAL_MS`, `COWORKERD_GC_BUDGET_MS`, `COWORKERD_GC_REFILL_MS_PER_S`, `COWORKERD_GC_LONG_PAUSE_MS`, `COWORKERD_IDLE_GC_MS`, `COWORKERD_IDLE_GC_MIN_MIB`, `COWORKERD_GC_INITIAL_OLD_SPACE_MIB` or `COWORKERD_STATIC_HEAP_MIB`. It no longer passes `COWORKERD_SQL_CPU_LIMIT_MS` or `COWORKERD_SQL_WALL_LIMIT_MS` to child processes.

- **Behavior change.** The 30-second CPU default applies to Worker requests, Durable Object events and database events. An explicit `cpuLimitMs` below 30 seconds now also limits Durable Object and database events. `COWORKERD_CPU_LIMIT_MS` overrides the file, and values above 30 seconds raise the default only for stateless Worker requests. Worker and tenant invocation overrides take precedence within their role's ceiling.

- **Behavior change.** Omitted ordinary-process call ceilings follow the process memory share and host task and descriptor budgets. Omitted node ceilings follow the ordinary pool and leave room for nested calls. The durable process default remains 512. See [waiting-call capacity](docs/guide/install.md#waiting-call-capacity).

- **Behavior change.** Per-tenant outbound concurrency and rate limits are off by default. Set `egress.concurrency` to `32` and `egress.requestsPerSecond` to `100` to keep the previous defaults. Existing explicit settings keep their values.

- **Diagnostic and profiling renames.** Update environment settings to use the new names. The old names are removed.

  | Old environment variable | New environment variable |
  | --- | --- |
  | `COWORKERD_R47_TRACE` | `COWORKERD_EVENT_LOOP_TRACE` |
  | `V45_BIN` | `COWORKERD_PROFILE_BIN_DIR` |
  | `V45_STACK` | `COWORKERD_PROFILE_STACK_DIR` |
  | `V45_SERVER_LOG` | `COWORKERD_PROFILE_SERVER_LOG` |
  | `V45_MACHINE` | `COWORKERD_PROFILE_MACHINE` |

  The trace header moved from `node/r47-trace.h` to `node/event-loop-trace.h` and its namespace is now
  `coworkerd::eventLoopTrace`. New syscall profile records omit the unused `round` field. When no program
  is specified, the trace parser matches `/opt/coworkerd/bin/profile-target/workerd` in the trace.
  The signed storage check writes its updated probe payload under a new `bundles/<sha256>` key.

- **Behavior change.** Inbound WebSocket upgrades share one ceiling per ingress node, sized within the daemon's hard descriptor limit. A full node returns `503 WEBSOCKET_NODE_CAPACITY` before dispatch. Remove the old per-tenant setting before upgrading. The [installation guide](docs/guide/install.md#inbound-websocket-capacity) describes sizing and configuration.
- **Behavior change:** long built-in operations of a Worker -- `JSON.parse` of a very large text, `split`, `replaceAll`, a global `replace` with a function, a global `match`, `sort` and `toSorted` of an array-like object or a string, structured clones of large strings -- now take the termination of the call's CPU or memory limit while they run, or throw a `RangeError` past V8's largest array, instead of ending the process (V8 patch `0056`). A Durable Object call whose secret values the node's dictionary cannot take is answered `503 SECRET_UNAVAILABLE` wherever this is found (before, `DO_UNAVAILABLE` when the call's descriptor found it). Platform log cleaning matches all secret values in one pass, and a multi-line secret value split across two reads with another process's output between them is redacted. A Worker log line longer than 4,096 bytes is marked `truncated` and counted again on ordinary processes. An ordinary process at its resident limit evicts its least recently used idle Worker for a new one instead of refusing about four loads in ten while it wrote its lifecycle report. The node's main thread makes about 83 system calls and 48 clock reads per request instead of 692 and 282 (it no longer polls between events, takes termination signals through its event loop, and keeps `memory.events` open); its CPU per request on the threaded path is still about 1.1 ms, several times what the path before the threaded server took, which a later version addresses.
- A V8 sandbox per isolate is available as an optional build configuration of the workerd kernel (`--config=coworkerd-sandbox`, kernel patch `0043`, V8 patches `0055` and `0057`). **It is off by default**: the binaries of a release are built without it and nothing below applies to them. In a kernel built with it, every Worker's isolate in an ordinary process has an 8 GiB sandbox of its own (4 GiB for its objects, 4 GiB for its buffers, of which 2 GiB are a buffer pool), fenced by V8's guard regions, instead of sharing one 4 GiB pointer cage with the other isolates of its process: four Workers of one process that each allocate close to 1 GiB at the same moment no longer end the process (in the default build they still do). One isolate then reserves about 136 GiB of address space, so a process holds fewer Workers. The node measures at start how many sandboxes a process of this build can reserve on this machine (`coworkerd-threaded --sandbox-facts`), lowers the per-process resident limit to 90% of that, keeps the configured number of processes, and says so in a `[server] {"event":"v8-sandbox",...}` line, a warning and `processes.configuration.v8Sandbox` in its state (`residentLimit`, `residentCapacity`, `lowered`); a probe that could reserve no sandbox stops the node from starting. A process that cannot reserve one more sandbox refuses that load as retryable (`503 OVERLOADED`) and lowers its own resident limit to what it holds; a process whose low 4 GiB of address space are taken exits with status 78 and is not restarted. New setting `sandbox.protectionKeys` (`auto`, `off`, `required`; `COWORKERD_SANDBOX_PROTECTION_KEYS`): this version only detects memory protection keys and reports them, `auto` and `off` run with guard regions, and `required` refuses to start. On the amd64 test machine, compared with the same kernel built without the sandbox: about 650 minimal Workers per process instead of about 1,400 (in the default build the shared cage's address budget fills before the nominal limit of 1,840), 0.74 MiB more resident memory per isolate (2.84 instead of 2.08 MiB), cold loads about 11% slower (19.7 instead of 17.7 ms), a byte-heavy request about 6% slower, and plain requests not measurably different. In both builds, a Worker load that an ordinary process refuses for lack of process capacity is now always retryable and is no longer remembered as that Worker's failure. See "The V8 sandbox and memory protection keys" in the [installation guide](docs/guide/install.md).
- The object store client keeps its connections open and reuses them (HTTP/1.1 keep-alive) instead of opening a new connection with `Connection: close` for every request. A kept connection is only the raw stream, and each request reads it through an HTTP client of its own: a connection is reused only when nothing arrived on it while it was idle, for at most 2 s for reads and deletes and 1 s for writes (well below the idle timeouts of MinIO and SeaweedFS), and it is closed after any error, timeout or cancellation, after an answer with `Connection: close`, and after a non-2xx answer to a request with a body. Which requests are sent again is unchanged: a read or a delete once more, on a new connection, and a write never. The membership heartbeat has a connection lane of its own, so it neither queues behind other requests nor picks up a connection they left; at the default heartbeat interval of 5 s each heartbeat still opens a new connection. Before, a node that recovered many Durable Objects at full speed opened one connection per request until the machine ran out of ephemeral ports in `TIME_WAIT`; new connections to the store then failed or were reset and membership leases expired. On the amd64 test machine, after the owner of 2,500 objects was killed, all objects were readable again after 57.8 s instead of 107.7 s, no lease expired (2 to 3 times per node before), the `TIME_WAIT` peak towards the store fell from 28,223 to 154, and the node that took the objects over opened 31 connections for 22,666 requests; with the default deadlines no lease expired either. The node state reports the kept connections (`connections` and `heartbeatConnections` under `durableLog.storeClient` and `membership.storeClient`: in use, waiting, created, reused, and closed by reason; `durableLog.storeProcess` has the totals of every client of the process) and the heartbeat PUT latency (`membership.heartbeatPut`); see "Kept-alive connections" in [cluster state](docs/cluster-state.md).
- **Behavior change:** ordinary Worker processes now run on coworkerd's own multi-threaded server instead of upstream workerd's server and the JavaScript dispatcher (patch `0042`). Each call runs on a thread of its own and each Worker program has one isolate per process, so a call that computes or waits no longer holds up the other Workers of its process. For Workers this means: work passed to `ctx.waitUntil()` gets at most 30 s once the response has been sent (a streamed body to its end) or the client went away, and a 35 s backstop cancels whatever is left; a Worker that goes over its 128 MiB memory limit is answered `503 MEMORY_LIMIT_EXCEEDED` and its isolate is replaced while the process and its other Workers continue, also when one allocation of up to the largest JavaScript object takes it past the limit; a platform failure before a call runs (for example, the process could not get the call's plan) is answered as not executed and retryable (`PROCESS_UNAVAILABLE`), and placement tries another node, instead of being counted as the tenant's load failure. Secret values are redacted from node logs through a dictionary per node: a value enters it before any process can print it and leaves 60 s after nothing can print it any more; one tenant may use at most a quarter of it and the node at most 16 MiB (65,536 values), and a call whose secrets do not fit is answered `503 SECRET_UNAVAILABLE` (not executed) and goes to another node when it can. Log lines that wait more than 50 s for a stuck log destination are dropped and counted instead of written late. A Durable Object process in which a tenant's replaced secret values pass 512 KiB is rotated, at most once per slot every 10 minutes; a tenant that causes this twice within an hour has its Durable Object calls on that node refused instead. Two limits remain until 0.6.0: four Workers of one process that each allocate close to 1 GiB at the same moment still end that process (the isolates of a process share one 4 GiB pointer cage until each gets a sandbox of its own), and a long built-in that does not check for termination can take an isolate past its raised limit and end the process (the ones found so far no longer do; see the entry on long built-in operations at the top of this list).
- A node that restarts with the disk of the node it was before now reseals its earlier epoch and publishes it without holding up its event loop: it picks the records in small slices on the loop and encodes, hashes, uploads and syncs the segments on worker threads (the segments are byte for byte what it wrote before), and it writes the manifests of 16 objects of a segment at a time instead of one after another, still once per object and segment and in order. A request for one object's log tail is now answered for that object as soon as none of that object's records is left unpublished, instead of waiting until the whole shard is published; requests that name no object, and a proof for the whole shard, are answered and fenced as before. On the amd64 test machine, after the owner of 2,500 objects was killed and restarted with its disk, the first 100 objects were readable again after 30.5 s instead of 123.9 s and all of them after 107.3 s instead of 167.0 s, and the restarted node's republication took about 11 s instead of 95 s with no pause of its event loop of 20 ms or more. The node state reports the republication under `durableLog` (`restoredObjectAnswers`, `earlierSegmentBuilds`, `earlierManifests`, `earlierPublishing`).
- When a peer refuses an owner's append because the shard has a newer owner, the owner now reads that newer epoch from the object store and, when it is there, drops the shard at once: the writes it was waiting to confirm fail with `503 STORAGE_UNAVAILABLE` and later requests for the shard's objects go to the new owner. Before, it kept the shard and each such write waited `durableObjects.confirmTimeoutMs` (5 s) before failing; on the amd64 test machine a write in flight when a paused owner resumed failed after 0.02 s instead of 4.4 s. Other refusals (for example a full peer) do not drop a shard. A peer also takes again, without refusing it, a record it already holds byte for byte when an owner sends it a second time after reconnecting, so an owner that dropped one shard is not held back on its other shards; and an owner no longer sends again the records of a shard it has dropped.
- **Fix (behavior change):** an owner could confirm a Durable Object write with one copy fewer than configured. A peer answers each append with the highest sequence it has taken on that stream, and the owner read that as "taken everything up to here": when a peer refused a record (for example because its buffer was full) and then took a later record on the same stream, the owner counted the refused record as held by the peer and confirmed it, so the write existed only on the owner until it was sealed. This was also in 0.5.6. An owner now counts only the records a peer actually took (a record sent in several parts counts once its last part is taken); a record refused because the peer was full is sent again after a short, randomized back-off, up to five times, and a write that no peer has taken by `durableObjects.confirmTimeoutMs` fails with `503 STORAGE_UNAVAILABLE` instead of being confirmed. The protection covers a cluster once every node runs this version.
- A peer now remembers the newest shard epoch that a new owner asked it about, after checking that this epoch exists in the object store, and refuses later appends from older owners of that shard; it still keeps and answers the records it already holds. An owner whose clock stood still while it was paused (for example a frozen virtual machine), and that therefore still believed its lease held, can no longer get such a write confirmed by that peer. The check costs one object-store read per shard and new epoch, shared by concurrent requests; when the store cannot be read the peer answers as before and tries again in the background. The floor is kept in memory only: a restarted peer, a peer the new owner did not ask, or an older peer does not enforce it.
- Rebuilding Durable Objects after a shard changes owner downloads and decodes each segment of the object store once per node, on a worker thread, and shares the decoded records between the objects that need them. Before, every object's rebuild decoded each of its segments in full on the node's event loop: when a restarted owner republished its earlier epoch as a few segments holding all 2,500 objects of a shard, each rebuild held the loop for about 3.3 s and leases expired. On the amd64 test machine the 2,500 objects of a killed node were all readable again 164 s after the kill (before, 1,081 after 2,445 s), the node that took them over paused its event loop for at most 32 ms, and no lease expired in that test. The node keeps at most 384 MiB of decoded records between rebuilds (segments being loaded are not counted) and drops a segment no rebuild has read for 30 s; at most 16 segments load at once, and decoded segments are freed on a background thread. Which records a rebuild reads, their order, the exclusion evidence and the errors are unchanged. A rebuilt object's log line now also gives where the rebuild's time went (slot wait, manifest, snapshot, segments, local history, tail wait, replay, publication) and what its segments cost; the node state reports the cache under `durableLog.objects.segmentCache`. A restarted owner still pauses its own event loop for up to about 0.9 s while it republishes its earlier epoch; a later version moves that work off the loop.
- **Behavior change:** a node confirms a Durable Object write only while its own membership lease still holds. It reads the lease clock (`CLOCK_BOOTTIME` on Linux) after the local flush and right before each confirmation; a node that was paused, or whose flush outlasted its lease, now answers the pending writes with `503 STORAGE_UNAVAILABLE` and drops its shards, instead of confirming a write that the shard's next owner may not have. Before cutting a lost owner's tail, the new owner also re-reads that owner's heartbeat and does not cut while the heartbeat still looks live, cannot be read, or names another node or epoch. A heartbeat due exactly at the lease deadline still keeps the lease, so a node survives two failed heartbeats in a row as before. **Nodes now refuse to start** when `membership.livenessGraceMs` is not greater than `membership.heartbeatIntervalMs + 1150` (for example a grace equal to the heartbeat interval); the message names the smallest valid grace, and the defaults (heartbeat 5,000 ms, grace 10,000 ms) are fine. The control plane does not check this. Before upgrading, raise the grace on every node and the control plane to the same value and restart them; the protection covers a cluster once every node runs this version.
- Rebuilding a Durable Object after its shard changes owner fetches only that object's records from the other nodes: the node names the object in each log-tail request, and a node of this version answers with that object's positions after the cursor instead of pages of the whole shard. On the amd64 test machine the first node to take over the 2,500 objects of a killed node read 1,536 records from the old holder's epoch instead of 2,040,000 (all but 816 of them for other objects). Nodes of both versions work together: a request from an older node is answered with shard pages as before, and the requester still keeps only the object's records when an older node answers. When two nodes hold different contents for one position, the tail is now refused only if the position belongs to the requested object or another object's record claims one of its positions; a conflict elsewhere in the shard is found when that other object is requested. A node's first start also yields to its event loop between small batches while it reads its WAL, cleans its object cache and groups the records of earlier epochs: in that test the restarted holder's single 5.4 s stall became pauses of at most 43 ms. Recovering the objects of a lost node is not faster yet: each rebuild in that test still held the node's event loop for about 3.3 s, and a later version works on that.
- When a shard changes owner, retiring each object's old confirmed tail no longer decodes every record of the node's log: the node finds that object's records through per-object indexes, including the records of its earlier epochs read at startup. With 2,500 objects and 60,000 unsealed records on the amd64 test machine, one retirement held the node's event loop for at most 1.2 ms (22.5 ms before). Which records are retired, and what the node counts and logs, is unchanged.
- Per-tenant ingress limits can borrow spare node capacity: with `placement.tenantRootLimit` or `placement.tenantNestedLimit` set, `placement.tenantBorrowBelowPercent` lets a tenant go beyond its share while the node's calls in flight (roots and nested together) are below that percentage of the node-wide limit; at or above it, new calls beyond a tenant's share get the existing retryable `503 OVERLOADED` tenant refusal, and calls already admitted are not interrupted. `0` (the default) keeps the limits hard, and the limits themselves stay `0` (off) by default. On the amd64 test machine with a node-wide limit of 128, 16/16 with 88% let a single tenant run 112 overlapping root calls (16 with the hard limits), kept another tenant's requests from being refused while one tenant ran 5-second SQL statements (119 refusals in 1,200 without limits), and left two normal tenants' p99 within 0.3 ms. `placement.tenantAdmission` in the node state shows `borrowed` and `busyRejections` per tenant and call type.
- Native ordinary processes retain per-request CPU limits (30 seconds by default, configurable per Worker up to 5 minutes), memory admission and total process safety limits. The experimental per-tenant thread share is disabled by default; an omitted setting creates no tenant execution counter or wait queue. CPU-share fairness remains deferred for capacity qualification. Admission no longer scans the process heat table. The separate optional tenant ingress limits remain `0` by default.
- In 0.6.0, node diagnostic logs redact known Worker secret values as `[redacted]`, including top-level and request exceptions printed by workerd itself, the native ordinary server and the Rust durable server, and the node's own output. Both raw and JSON-escaped values are covered, including late output from an older generation after a secret changes. This fixes a regression after 0.5.6 in unreleased builds. The scope here is node diagnostics; tenant log API visibility is being checked separately.
- On amd64, the steady system-call allowlist always includes CPU-affinity and time calls that profiling may miss when vDSO handles them. Before 0.6.0, a host whose clock uses system calls (such as an hpet clock source) could lose a workerd process in `enforce` mode. The default `observe` mode allowed those calls.
- The native ordinary backend reports the actual requested method in legacy Worker RPC failures (for example, `echo`). Its direct load and admission path replaces the ordinary JavaScript preparation channel; the former preparation-only HTTP 409 `LOAD_FAILED` and HTTP 503 `CODE_UNAVAILABLE` responses no longer have producers.
- The node no longer stalls when many Durable Objects are active. Rebuilding one object used to decode every record of the node's unsealed log and keep the ones of that object (about 210 ms with 5,000 active objects on the amd64 test machine); the node now keeps the unsealed records of each object apart and decodes only those. Messages from a durable process are now handled in slices of at most 16 messages or about 0.5 ms, so a burst of hundreds of close messages (a durable process expires the containers of idle objects every 70 s) no longer holds the node's event loop for hundreds of milliseconds. With 5,000 active objects (2,500 on each of two nodes) the hot-request p99 was 0.3 ms below an empty node and the longest pause of the node's event loop was 7.6 ms (20.2 ms before); when that expiry fell inside the measurement, the longest pause was 16.7 ms (144 ms before). What a rebuild reads, and in which order, is unchanged.
- Add per-tenant ingress limits on a node: `placement.tenantRootLimit` and `placement.tenantNestedLimit` cap the root and nested calls one tenant may have in flight on a node, inside the node-wide `rootLimit` and `nestedLimit`. Both are `0` (off) by default. A call over its tenant's limit is answered `503 OVERLOADED` with the reason `tenant ingress concurrency limit reached` and is retryable; other tenants on the node are still admitted, and other nodes do not start avoiding this node because of it. Without these limits one tenant's slow requests could fill the node-wide limit: in a test where one tenant's Durable Object ran a 5-second SQL statement, another tenant's stateless requests on the same node were refused 121 times in 1,200; with both limits at 16, 0 times. `placement.tenantAdmission` in the node state lists the limits and, for tenants with calls in flight or refusals, their counts.
- The node's event loop no longer does work that grows with the number of Durable Objects. Each second it used to read the size of every object's database and WAL file (56–75 ms with 5,000 objects with pending alarms on the amd64 test machine), and reading the node state built the whole reply at once (34–52 ms of CPU for a reply of about 0.9 MB); while either ran, every request through the node waited. File sizes are now kept from write, checkpoint and deletion events and checked against the disk in small batches, idle checkpoints are found through an index of due times, sealing the log copies records in slices and encodes and hashes the segment on a background thread, and the state reply is built in segments. With 5,000 objects with far-future alarms the hot-request p99 rose by 2 ms over an empty node (86 ms before), and the longest pause of the node's event loop fell from 212 ms to 17–23 ms. Which cold files are deleted, and in which order, is unchanged.
- Node state: `durableLog.disk.usedBytes` is now an estimate kept from events and corrected against the disk about every 60 s (and when the disk target is reached); before it was measured every second. The sections of one state reply are no longer read at the same instant, and `memory.daemon` now includes the node's background threads. No field was added, removed or moved.
- A node that stops now waits for a seal already in progress and then seals the remaining confirmed records until it is done or its drain deadline passes; before, a seal in progress at that moment made the drain skip sealing.
- **Behavior change:** stateless Workers are loaded through the kernel's own registry, the way Durable Objects and databases already are. The trial load at deploy, HTTP requests and JS RPC all take this path, and nothing calls the Worker Loader any more (its code is removed in a later version). The kernel now carries 37 patches (`0027` to `0035` and `0038` to `0041` are new). Answers, limits, logs, egress rules and usage figures were compared field by field with the previous path (34 cases) and are the same except for the changes listed below. On the amd64 test machine a hot request costs 3.7% more over HTTP and 2.5% more over JS RPC than before (medians of three paired runs of 1,000 requests each), and with 500 resident Workers a process uses about 2.34 MiB per Worker (2.27 MiB before).
- **Behavior change:** after a declared secret, variable or binding of a Worker changes, the next new request to its stateless Worker runs with the new environment, even when the version is the same. Work already running -- request bodies, response streams, RPC capabilities, `waitUntil` and WebSockets -- keeps the environment it started with until it finishes. Changing a secret the version does not declare, or an unrelated database, reloads nothing. Before, a loaded Worker kept the old values until it was evicted. See the [quickstart](docs/guide/quickstart.md).
- A new version of a bound Worker no longer compiles a second instance of the calling Worker: the caller has one instance per version and environment, and call trees pinned to the old and to the new target version share it.
- The first load of a Worker is queued and bounded. `COWORKERD_STATIC_HEAP_MIB` (128 by default) now also bounds preparation: large packages share 21/32 of it (84 MiB, at most 12 at a time) and four small packages (about 126 KiB of v2 code each) have a lane of their own; a request waits up to 25 s for its preparation. A package that can never fit the large lane is refused with non-retryable `409 LOAD_FAILED` (category `limit`), at deploy and at requests: with the default heap that is more than the maximum 10 MiB v2 package with a 1 MiB descriptor, or v1 source whose JSON-escaped form is several times its size. Concurrent first requests to one Worker fetch and install its code once: 512 of them all succeeded, and the longest pause of the process was 0.79 s (1.21 s before).
- A request whose Worker could not be prepared before anything ran is answered `503 CODE_UNAVAILABLE` with `retryable: true` and is confirmed as not executed: it is not counted as a call and no CPU is charged for it. The call is not sent to another node by itself.
- A tenant's count of resident instances now includes its Durable Object instances (the platform's database instances are not counted); the durable processes' figures in the node state can be up to 1 s old.
- When a durable process is rotated or the node exits, objects that have already answered keep their background work (`waitUntil`) until it ends or the drain deadline passes; before, the wait ended with the last request. Twenty rotations right after an answer, each with 5 s of background work, took 5.1 to 5.2 s and lost none.
- The background alarm scheduler takes turns between tenants and dispatches a tenant's alarms in due-time order. If dispatch is refused for lack of capacity, such as a paused or unavailable durable process or a full node, that refusal leaves the handler's retry count unchanged. One alarm probes that destination every 200 ms, and firing resumes when it has room.
- Alarms of objects that have to be rebuilt first no longer hold a firing slot while they wait: at most 256 such alarms are preparing or waiting for a rebuild, and the rest keep their place in the schedule, in turn between tenants. The rebuild slots (`durableObjects.rebuildConcurrency`) are shared between user requests and background alarms: with three or more slots, alarms get two of them when both sides are waiting and each side uses what the other leaves idle; with one or two slots the two take turns. A user request for an object that is queued for an alarm's rebuild moves it to the user queue.
- A node takes over more than 16,384 marked shards of a stopped member: when its candidate table is full the scan of the markers pauses and later resumes where it stopped. Two surviving nodes took over 20,000 marked shards in 179 s.
- A node removes its own markers for shards it no longer holds (left behind when a shard moved to another live node), at most 16 checks a minute.
- Alarms of a Durable Object class that is disabled, or whose namespace a node does not know yet, are kept and resume when the class is enabled (3.2 s in the test); only a deleted namespace drops them. Before, they were dropped from the node's memory until the object was next opened.
- The Durable Objects guide gives the measured time until alarms fire after a node is lost, and what makes it longer. With the defaults each object of the lost node waits 25 s for its first rebuild and holds one of the four rebuild slots per node while it waits, so two surviving nodes recover about 0.32 objects per second: 24 objects had a median of 75 s from the loss to the alarm, and 1,000 objects are estimated at about 53 minutes. This is a limit of the current recovery design, not of this change.
- **Node storage permissions change:** a node's object storage account now also needs `List` and `Write` on `alarm-wake/by-owner/` (see the table and the example in the install guide). Compose adds both by itself when the stack is restarted with this version. Where you manage the store's policies yourself, add them for every node account; `coworkerd check storage` with `COWORKERD_READ_NODE_ID` reports three new items for this prefix. A node without them keeps working as before: it only cannot write the markers described next, says so in its state (`markerAccessDenied`), tries again every 30 seconds and picks up the permission within a minute of it being granted.
- Alarm hints are published reliably. The small object a node writes for each Durable Object with a pending alarm, so that the shard's next owner knows about it, is now retried until it is written or the alarm has changed again; before, a failed write was only counted. The node also keeps one empty marker per shard that has pending alarms, under `alarm-wake/by-owner/<node>/`, so that a later version can find a stopped node's alarms without a request; nothing takes shards over in the background yet. Acknowledging `setAlarm()` does not wait for any of this. When the store refuses requests across the board the node backs off to one probe every 5 seconds, separately for hints and markers, and resumes at once when a probe succeeds. The node state reports the queue (`publicationPending`, `hintPublicationBackoff`, `markerPublicationBackoff`, `invalidAlarmHints`, `markerWrites`, `markerDeletes`). A hint whose content cannot be read is skipped and counted instead of stopping the shard's other alarms from being taken over.
- **Behavior change:** alarms of a stopped node's Durable Objects fire without waiting for a request. Every surviving node with durable processes looks for the markers of members that are gone -- at each membership change and every `durableObjects.alarmDiscoveryIntervalMs` (60 s) -- and the shard's next owner in the usual order takes each marked shard through the ordinary ownership path, at most `durableObjects.alarmTakeoverConcurrency` (4) at a time on a node. A live owner is never taken from, a shard without pending alarms is not touched, and an object is opened only when its alarm is due. Measured with two surviving nodes: 10,000 marked shards had their new owners in 102 s, each new owner's own marker was written within 0.1 s of its takeover (p99), and no request failed meanwhile. It needs the node storage permissions on `alarm-wake/by-owner/` above; without them the state endpoint reports alarm discovery as `disabled-access-denied` and alarms fire after the shard's next request, as in 0.5.x. A shard without pending alarms still gets its new owner when a request reaches it.
- Preparation for loading stateless Workers through the kernel's own registry, the way Durable Objects and databases already are (patches `0023` to `0026`): every workerd process now carries the private registry, and the stateless processes accept only code without Durable Object namespaces. Nothing is switched yet: stateless Workers are still loaded as before, and requests, limits and usage figures are unchanged. The node state gains `lifecycleLabels`, which counts how many resident instances report their tenant, Worker, version and load generation and how many of those agree with the instance's name. The system call tables were sampled again on the new kernel and are unchanged apart from the kernel hash they name.
- Deleting a tenant or many Durable Object classes and databases at once now cleans the durable processes in batches of 64 namespaces, at most four batches per process at a time, and a process that is slow to finish no longer holds back the others. On the amd64 test machine a tenant with 5,000 namespaces was cleaned out of two processes 8.9 s after the deletion, and the node's event loop was never held longer than 13 ms. Each process reports `rootMaintenanceCompleted` and `rootMaintenancePending` in the node state. The kernel finds the objects of a retired version through an index instead of scanning every object (the new patch `0022-root-registry-scale`).
- A tenant index that went backwards (a bucket restored from an older copy) is still not applied, and the node now reports it: `watchConnected` is `false` and `watchLastError` names the revision read and the revision applied until the index is ahead again. Before, only a log line said so and the state looked healthy.
- The reason an RPC caller receives when a Durable Object cannot be prepared is cleaned the same way as the HTTP one: values of declared secrets are replaced and file paths removed.
- **Behavior change.** HTTP SQL and D1 queries have a 30-second wall deadline for the request or batch, including queueing and storage recovery. Exceeding it rolls back the transaction and returns `503 SQL_LIMIT_EXCEEDED` or its D1 equivalent. Confirmed ingest segments and migration files remain committed. A Durable Object's SQLite work draws from its event's CPU budget. Exceeding that budget returns `503 CPU_LIMIT_EXCEEDED` and resets the affected object tree, which reopens from confirmed storage. SQLite checks for interruption as it runs. See [SQL deadlines](docs/guide/databases.md#sql-deadlines) and the [Durable Objects guide](docs/guide/durable-objects.md).
- Add database time travel. `cowctl d1 time-travel info <database> [--timestamp T]` shows the restore point for a time, and `cowctl d1 time-travel restore <database> (--timestamp T | --bookmark B) --to <new>` restores the database as of that point into a **new** database of the same tenant; the source keeps serving and is not changed. Restore points are the revisions a database has published, so by default about the last 30 seconds of writes are not restorable yet; when clocks of two owners disagree, the order of revisions decides. History does not expire for now. The control plane gains `GET /v1/tenants/{t}/databases/{d}/time-travel/info`, `POST …/time-travel/restore` and `GET /v1/tenants/{t}/database-restores/{operationId}`. A restore carries an operation id chosen by the client and can be submitted again after an interruption or a restart; the result is one database. The new database's internal id is computed by the control plane from the tenant, the source, the restore point and the operation id, never taken from the request. Limits: a node runs one restore at a time; the retained history of the database is at most 128 MiB and 100,000 records per restore (`SEED_RESOURCE_LIMIT` otherwise); a tenant may have 16 restore requests pending (`429 RESTORE_BUSY`); finding the restore point for a time reads at most 128 history records per request, and when that is not enough the answer is `422 HISTORY_READ_LIMIT` and the same request sent again continues where the last one stopped. See the databases guide, section 11.
- Rebuilding a Durable Object or a database from its snapshot no longer holds the node's event loop while the downloaded image is hashed; the hash is computed in slices. Before, the node answered nothing for a time in proportion to the image (about 0.4 s for 270 MB), on every cold rebuild since 0.5.0. The synchronization of the rebuilt files to disk, after the download and after the replay, runs on a helper thread, and the replay itself gives way every 2 ms; rebuilds, restores and requests take turns in order of arrival. Measured during a restore: the node's longest pause went from about 300 ms to 31 ms for a 270 MB database and 64 ms for a 541 MB one.
- Fix: creating a tenant again under the name of a tenant whose deletion had stopped halfway (`DELETION_INCOMPLETE`) no longer brings back the deleted tenant's database records.
- After a Durable Object class, a database or a tenant is deleted, every node ends that namespace's resident objects and closes its hibernated WebSockets within seconds, and unloads its code and environment from the durable processes. Before, they stayed until the process restarted. A namespace that is merely missing from the catalog (an unreadable record, an empty or stale index read) is left alone.
- Tenant code that exceeds its CPU or memory limit while it starts answers `500 EXECUTION_FAILED` like other code that cannot be loaded; the failure is remembered, for a first load and for a reload after the code was unloaded, and a request in that time is answered without preparing the modules or compiling again. The first failure is remembered for 1 second and each further failure of the same code twice as long, up to 30 seconds; one success, or 60 seconds without another failure, starts over at 1 second. A process keeps up to 256 such failures; when that is full the least recently used one leaves, instead of all of them.
- **Behavior change:** Durable Objects and databases now run as root objects of the kernel's own registry (the new patch `0020-root-loader`) instead of facets of a platform Host object. The Host class and its internal binding and namespace are gone. Object files live under `do/coworkerd-do-root-v1-<namespace>/`; the bucket carries the format marker `cluster/format/do-root-1` and each stack directory a local one. **Durable Object and database data written by 0.5.x is not read.** `coworkerd-apiserver tool init` refuses a bucket whose `do/` prefix holds data without the marker (one LIST request, nothing written), and a node refuses to start without a compatible marker; use a new bucket and a new data directory. See [install](docs/guide/install.md).
- **Behavior change:** after a declared secret or a binding of a Worker changes, each of its Durable Objects reopens at its next request, as it does after a version change; that object's requests in flight and its connections end at that point. Before, a loaded object kept the old values until it was evicted. Rotating a secret the version does not declare reopens nothing, and stateless Workers are unchanged. See [Durable Objects](docs/guide/durable-objects.md).
- Only root objects set alarms: `setAlarm()` in a child facet throws workerd's own `Facets currently cannot set alarms.`
- Refuse a Durable Object class named `default` at deploy (`400 INVALID_REQUEST`), and compile the Durable Object form of the Worker during the deploy-time trial load, so that a class which cannot be loaded as an object fails the deploy instead of every later request.
- Answer `500 EXECUTION_FAILED` when a Durable Object's code cannot be loaded, and count it as a failed alarm attempt, retried with backoff, instead of retrying every second without counting. `503 DO_UNAVAILABLE` (retryable) now means only that this object's own preparation failed before its event was delivered. A request whose namespace was deleted while it waited is answered `409 DO_NAMESPACE_UNAVAILABLE`.
- HTTP SQL: a request body over 1 MiB (1,048,576 bytes, now the same limit in the control plane and the node) is answered `413 REQUEST_TOO_LARGE` instead of `500`, as are the other control-plane requests over their 64 KiB limit. A single statement object on `/query` now runs in one transaction like an array request: if a later statement of its `sql` fails, or its result exceeds the size limit, the earlier effects are rolled back. A node no longer truncates an internal answer over 8 MiB silently; such a request answers `502 RESPONSE_TOO_LARGE` and is not sent again.
- Add `cowctl d1 export <database> --output FILE` (`--no-schema`, `--no-data`, `--table`, `--force`). The file follows the layout of `wrangler d1 export`; every value is written by SQLite's `quote()`, so 64-bit integers and BLOBs are exact. Large tables are fetched in pages. An export that spans several requests compares `total_changes()` and the schema at its start and end and fails if they differ (`--allow-writes` overrides); the check does not survive a restart of the database object, so stop writers for a reliable backup. Statements over 100,000 bytes are written and reported, since `cowctl d1 execute --file` cannot import them.
- Limit the complete answer of a database request to 7,340,032 bytes (7 MiB), the same through HTTP SQL and through `env.DB`. A larger result fails with `D1_RESULT_TOO_LARGE` as an ordinary statement error (`success: false`; `env.DB` throws `D1_ERROR: D1_RESULT_TOO_LARGE`), and an array request is rolled back. Until now HTTP SQL answered `503 RESULT_UNCERTAIN` above 8 MiB and `env.DB` had no limit. Fetch large results in pages with `LIMIT`.
- **Fix binary values in databases.** A value bound as an `ArrayBuffer`, a typed-array view or an HTTP byte array is now stored as a BLOB, and a BLOB column reads back as an array of numbers through `env.DB` and through HTTP SQL. Releases 0.5.0 to 0.5.6 answered such a write with success but stored comma-separated number text, and read a BLOB as `{}`. Rows written that way are not converted; the database guide has a query that finds candidates. Arrays that are not bytes and plain objects are refused with `D1_TYPE_ERROR` instead of becoming text.
- Add `cowctl d1 execute <database> --file FILE` to import a SQL file of any size, for example a `wrangler d1 export` of a Cloudflare D1 database. The file is sent in pieces and SQLite itself finds the statement boundaries, through the new `{"ingest": "..."}` body of `POST /v1/tenants/{t}/databases/{d}/query`. Each piece is one transaction; the whole file is not, so import into an empty database. A failed or uncertain piece stops the import and reports the byte offset committed so far.
- Add `cowctl d1 migrations create`, `list` and `apply`: versioned SQL files in a migrations directory, applied in numeric order, each file together with its row in the `d1_migrations` table in one transaction. The directory and table come from `--dir` and `--table`, then from `migrations_dir` and `migrations_table` of the Wrangler configuration, which `cowctl deploy` now accepts along with `migrations_pattern`; the migration commands do not support `migrations_pattern` or subdirectory layouts yet. After a timeout or `503 RESULT_UNCERTAIN` the file is not sent again; the command reads the table to decide.
- Move the kernel to workerd `v1.20261114.1` with 24 patches (the SQLite `WITH` fix of 0.5.6 is now upstream) and update the compatibility table to 308 flags with a maximum table date of 2026-11-21. The system call tables are unchanged apart from the kernel hash they name. workerd now checks its process-wide default CPU limit at startup instead of at the first Worker load.

## 0.5.6 (2026-11-15)

- Validation (run v122 on the released assets, 2026-11-15): both architectures passed 30 package-content checks, eight delivery-feature checks and all 57 quickstart commands, and the two `WITH` statements run on both packaged kernels; on amd64, 31 Compose operations with a fourth node added while running passed; on arm64, concurrent opening of cold objects on three nodes read back every acknowledged write (689 with simultaneous and 40,172 with staggered arrivals) and never cut a WAL while a process held it, objects held by an open instance or by a hibernating WebSocket kept their files over `durableObjects.diskBytes`, 20 objects read back in full through three restart stages, and 120 objects rebuilt at once with at most 4 rebuilds active. The 25 core rows ran once on the node code `daa0eff2`. Each package differs from its 0.5.5 counterpart in 20 of 2,035 entries and `runtime/runtime.js` is byte-identical. No upgrade from an earlier version, full regression or long run was made for this release.

- Remove the cache admission, hold and healing code that can no longer be reached now that local files are not reused after a restart. The node state loses `durableLog.recovery.healPending`, `healBusy`, `healErrors`, `healSnapshots`, `healFailures`, `healedWalFrames`, `durableLog.objects.hold` and `durableLog.storage.positionsReused`.
- Limit how many Durable Objects a node rebuilds at once with `durableObjects.rebuildConcurrency` (4 by default, 1 to 64); further rebuilds wait first-come first-served. `durableLog.objects.activeRebuilds` and `queuedRebuilds` report the state.
- **Behavior change:** after a daemon restart no local Durable Object database file is reused. Every object starts unknown and is rebuilt from its replicated history at its first open, which removes the defects of deciding whether a local copy could be trusted (unconfirmed frames read after a restart, repeated rebuilds, held objects). The first request to each object after a restart reads the object store, and objects of a restarted node answer 503 while the store is unreachable. Data directories of older versions are not supported.
- Refuse a Durable Object request when the selected durable process generation has no open replication channel (`503 STORAGE_UNAVAILABLE`) and queue one automatic rotation of that slot. This covers a process spawned after its channel could not be created, which until now served commits without replicating them, and a channel that ended while the process kept running.
- Write a Durable Object's open marker back to true when its process reopens it without a new dispatch (a request sent before the close, or a message on a hibernating WebSocket), so that a same-boot restart no longer admits that cache as clean. If the marker cannot be written the instance is broken and the object repaired.
- Replay and synchronize a rebuilt Durable Object image in staging before replacing local files, preserving them when recovery fails before replacement begins.
- Look up a Durable Object's open registrations on a process channel by key prefix instead of scanning the whole table; with 8,000 registrations a dispatch check takes about 1/187 of the time. No behavior change.
- Count, per Durable Object and durable process generation, the requests in flight and the live WebSocket connections. An object with either is not evicted at `durableObjects.diskBytes`, which now also protects objects left with hibernating WebSockets only, and a rebuild of such an object resets the durable processes first. `durableLog.objects.activeRequests` and `activeConnections` report the totals.
- Re-check a Durable Object against the selected durable process generation right before a request is dispatched. A request whose object left the local state, lost its shard, or is still held by another generation while it waited is refused with `503 DO_RECOVERING`, `409 DO_SHARD_EPOCH_MISMATCH` or `503 DO_UNAVAILABLE` instead of being sent to a process that would open stale files; when nobody holds the object its WAL is cut back again before the dispatch. Refusals are logged as `[do-dispatch-refused]`.
- Keep the local files of a Durable Object that a live durable process still holds when the node is over `durableObjects.diskBytes`: an object registered as open is skipped, and dispatching a request refreshes its last-access time. `durableLog.disk.coldFilesSkippedLive` and the `files-drop-live-skipped` log line show candidates kept for this reason.
- Stop rejecting `WITH` statements with many repeated CTE references in the workerd SQLite parser.

## 0.5.5 (2026-11-14)

- Validation (run v111 on the released assets, 2026-11-14): both architectures passed 30 package-content checks, eight delivery-feature checks and all 57 quickstart commands; on amd64, 31 Compose operations with a fourth node added while running passed; on arm64, concurrent opening of cold objects on three nodes (simultaneous and staggered arrivals) read back every acknowledged write and never cut a WAL while a process held it. The node code is commit `b8ce5f85` (25 core rows, 52 component checks and the checks of the two fixes made after the first candidate); the 36 short regression cells of the 0.5.5 development rounds ran on the first candidate `864b1ce5`, which was withdrawn before publication. The kernel and both system call tables are byte-identical to 0.5.4. The coordinated upgrades from 0.5.3 and 0.5.4 were exercised on the first candidate only. No full regression or 12-hour run was made for this release.

- Wait for a live paused process within `processPool.pausedAdmissionWaitMs` (1000 ms by default; 0 disables it), reducing the transient single-process admission 503s in 0.5.3 and 0.5.4. Ready processes and other candidate nodes still take calls immediately. See [process admission](docs/cluster-state.md#7-placement).
- Carry the paused-admission wait through remote placement while retaining lease checks and retries only after a known pre-execution refusal. See [placement](docs/guide/install.md#5-configuration-reference).
- Add `coworkerd check host` and host first-touch reporting so operators can distinguish host page-fault stalls from Worker CPU use. See [host checks](docs/cluster-state.md#host-first-touch-diagnostics).
- Keep an expired suspect tenant in probation on its quarantine process until a later complete call succeeds with the process intact. The suspect record reports `suspected` or `probation`; successful probation logs `released`. See [suspects](docs/cluster-state.md#9-usage-and-suspects).
- Repair takeover paths that could omit acknowledged Durable Object tails or later replay new pages on incomplete history and corrupt a database. Recovery collects source epochs, publishes adopted history before serving, preserves snapshot cuts, adds local repair exclusions and open-generation checks, and heals eligible surviving legacy copies. See [Durable Object recovery](docs/cluster-state.md#12-durable-object-durability).
- Preserve an object's WAL while the durable process generation last given its files is alive, including before the node receives its open message and when the same process reopens it.
- Fail this object open when reading or writing its WAL fails, preserving its files and allowing a later request to retry. A successful truncation is not rolled back if the following sync fails.
- **Intentional behavior change:** a single encoded WAL record above 67,104,768 bytes (or the smaller configured peer-buffer limit) is refused with `STORAGE_UNAVAILABLE` before confirmation. Records over the normal 32 MiB page budget can occupy a page alone. SQL payload capacity is lower because WAL and record headers count, and Worker CPU and memory limits still apply. See [errors](docs/guide/errors.md).
- Use the coordinated [0.5.3 / 0.5.4 upgrade procedure](docs/guide/install.md#upgrading-053-or-054-to-055), retaining backups, all node volumes and the same host boot. The kernel and system call tables are unchanged from 0.5.4; an upgrade from 0.5.3 replaces the complete package while stopped.
- Known data-correctness, recovery-availability and resource issues remain. Read every item in [Known issues in 0.5.5](docs/guide/install.md#known-issues-in-055) before a stateful upgrade. Fixes continue in 0.5.6. Slow storage can also stall the node event loop and cause the watchdog to attribute that delay to a durable process; upgrade healing concentrates disk reads and snapshot uploads.

## 0.5.4 (prerelease, superseded by 0.5.5)

Deployments using Durable Objects or D1 should not remain on this prerelease. Use the coordinated 0.5.5
upgrade procedure and its known-issue precautions.

- Update the compatibility table for workerd `v1.20261108.1` to 306 flags with a maximum table date of 2026-11-15.
- Fix the amd64 steady-state seccomp filter buffer overflow present in 0.5.3 with steady enforcement or observation enabled by allocating its exact instruction count and checking the emitted length.
- Port facet alarms and namespace resident-object limits to the Rust server, preserving hibernating WebSockets, wake accounting and the node's refusal-code protocol.
- Port Durable Object WAL shipping to the Rust server, preserving the node protocol, confirmation gate, reset/delete notifications and `cloneFacet()` rejection.
- Define an explicit `internet` network service without TLS options in generated workerd configurations so the Rust server does not load system trust roots, while tenant egress continues through the node proxy.
- Reject simultaneous startup and steady-state `observe` filters because startup owns the sole seccomp notification listener (`EBUSY`); `auto` warns and disables the steady filter, and `launcher` refuses to start.
- Reject v2 definition dates later than the current UTC date in both the control plane and node, while preserving the existing rejection of invalid dates and dates beyond the kernel table limit.
- Pin the release script to the `v1.20261108.1` kernels with 17 patches, add `--check-only` before any Docker operation, and record each binary's GLIBC requirement with a 2.38 packaging limit.
- Update the installation, compatibility and upgrade guides for 0.5.4, document the bare-metal glibc ≥ 2.38 requirement, and clarify descriptor handoff numbers and their measured runtime reuse.

## 0.5.3 (2026-11-06)

- Validation (run b25 on the released amd64 assets, 2026-11-05/06): all 188 run items of the 209-row regression list, the twelve stateful fault scenarios and the 720-minute three-node single-host run passed; the run issued 2,159,999 stateless requests, read back all 42,429 acknowledged Durable Object writes, recorded no kernel OOM kill and no unplanned process exit, and its five good-tenant failures are all attributed to first-offense large allocations by the designed bad tenants. Daemon and durable-process RSS still grew during the window without an attributed cause (recorded, not a gate).

- Keep the memory-band descriptor copy above inherited descriptor numbers: when daemon fd 10 was free, workerd could receive the parent-liveness socket instead of the band and fail with `invalid inherited shared memory` (introduced during unreleased 0.5.3 development). Check every inherited descriptor source before spawn.

- Default `placement.subcalls` to `local` for caller-first stateless Service Binding calls; select `home` for memory-first deployments or large caller fan-out. Report `subcalls` in `configuration.placement`.

- Disable transparent huge pages for the Linux daemon, preserve workerd's host default, and report `anonHugeBytes` and `malloc.policy.thpDisabled` under `memory.daemon`.

- Report daemon resident/allocator memory and retained containers under `memory.daemon`; reap expired request-log and counter windows while idle, bound glibc's temporary-buffer retention, and return free pages after a minute without Durable Object appends.

- Set RPC platform errors' `.code` from an exception marker, including getters and returned capabilities;
  uppercase prefixes in application error messages no longer cause the runtime to add `.code`.
- End workerd when its node dies on macOS as well as Linux, using an inherited parent-liveness pipe.
- Accept a Durable Object peer open before rebuilding its history; wait on the first event and retain the two-second
  bound for an unavailable peer, so a request forwarded during a takeover is no longer answered `RESULT_UNCERTAIN`.
- Deployment and code refusal reasons are English constants (`definition unknown`, `definition inconsistent`,
  `code unavailable: ...`, `assets unavailable: ...`, `not in the membership table`, `another deployment intervened`);
  the earlier Chinese wording is gone.
- Mark size- and quota-refused objects for immediate repair, so the next read or write waits for confirmed history
  and cannot see the refused transaction.
- Size the bundled Compose store from available disk space with 1024 MiB volumes, removing its fixed 20 × 64 MB limit,
  which the 0.5.2 validation load filled after about 22 h 44 min (run b23, 2026-11-01: heartbeat writes then failed and
  every node fenced its Durable Objects until the store was expanded; no acknowledged write was lost).

## 0.5.2

- Bind each dynamic Worker entrypoint to the trusted invocation identity, so RPC completion clears the correct
  process-pool record and CPU progress belongs to the correct call. Preserve real background work and RPC capabilities.
- Reap storage hotload subprocesses, cache only successful identity updates, and preserve the store's actual exit
  status during shutdown. Compose now includes `storage-entrypoint.sh` and a 40-second storage stop budget.
- Package the updated workerd patch series and matching syscall profiles. Validated as the stable release of the 0.5 series on the
  unchanged assets: 645 release checks, the 188 regression cases with the stateful fault scenarios, and a 12-hour
  three-node run on one host in which every one of 42,434 acknowledged writes was recovered complete.

## 0.5.1

- Reconnect Durable Object replication streams while an unconfirmed or unsealed tail remains, without another
  business write. Retries retain the original five-second confirmation window and log identity. Session tokens
  separate receiver changes, replacement streams and local log epochs; late callbacks cannot confirm reused
  sequence numbers or undo isolation. Reopened streams drop exclusions before sending the current unsealed prefix.
- Serialize current and earlier-epoch log segment uploads across node epoch changes. Conditional-create collisions
  count as a successful upload only when read-back bytes match; conflicting content keeps the tail pending and
  cannot be published through a manifest.
- Fix Durable Object recovery after eviction and reopening: a repeated header for the same WAL keeps the replay
  position and checksum chain, including histories written by 0.5.0. New WAL generations still start at frame one;
  header validation, frame continuity, salts and checksums remain enforced.

## 0.5.0

0.5 adds stateful Workers: SQLite Durable Objects and D1 databases alongside stateless Workers, with inbound WebSockets, hibernation, alarms and JS RPC. Shard ownership lives in conditional object-store epochs. Committed transaction frames are confirmed by reachable peers (or flushed locally with no peer), uploaded as node log segments with per-object manifests and snapshots, and replayed after takeover. Confirming peers buffer in memory: simultaneous loss of an owner and all confirming peers can lose the unuploaded tail, which can exceed the normal 30 s segment interval during an outage.

The 0.4.x upgrade procedure retains the bucket, node identities and volumes; bare-metal and in-place upgrade execution are part of release validation. The object layout adds DO history and ownership objects; finish upgrading every component and node's storage policy before using the new features. `/v1` keeps its existing fields and adds namespace / database endpoints, quotas and inspection fields. New errors include `DO_UNAVAILABLE`, `DO_OWNER_EXPIRED`, `DO_UNSUPPORTED_STORE`, `DO_RECOVERING`, `DO_NAMESPACE_UNAVAILABLE`, `DO_HOP_LIMIT`, `DO_OBJECT_TOO_LARGE` and `WEBSOCKET_LIMIT`; durable calls can also return `STORAGE_UNAVAILABLE` and `QUOTA_EXCEEDED`. Clients should follow the [error guide](docs/guide/errors.md) before retrying a write.

- **Durable Objects:** migrations declare SQLite classes; namespace IDs stay stable across versions and renames. Fetch and public method calls route to the shard owner. Durable processes have an object-tree resident target, no age / request-count rotation, per-event CPU and logs, and facet-aware replication and recovery. Object and tenant byte limits are enforced at durable confirmation using reported database sizes; transactions that do not grow their database remain permitted, including deletions.
- **D1:** tenant-scoped databases use a platform SQL Worker, with bindings, the basic JavaScript API, HTTP SQL and `cowctl d1 create/list/delete/execute`. Bindings also work in Workers with no declared DO class. `batch` is one transaction and rejects on any statement failure; `exec` keeps earlier successful lines and stops at its first failure. Database names include hyphens and leading digits. HTTP SQL preserves node statuses and bodies, honors both result formats and does not replay uncertain requests; Sessions, replicas, import/export and point-in-time restore are absent.
- **WebSockets and alarms:** ingress relays frames across processes and peers; hibernation retains connections across idle object eviction. Process / node exit closes them. Alarm times are replicated database state, while object-store hints discover due objects after takeover; retries and discovery delays remain possible.
- **JS RPC:** Service Bindings to `WorkerEntrypoint` classes and Durable Object stubs expose methods through workerd's capability protocol. Nodes validate envelopes and proxy capabilities without decoding arguments; capabilities expire with the call tree's lease. `placement.subcalls` chooses the normal home policy or caller-first stateless placement.
- **Operations and documentation:** configurable durable process count (including zero on forwarding-only nodes), peer buffers, confirmation / recovery / upload / snapshot / disk limits, quotas and diagnostic state. Graceful restart retains unexpired culprit suspicions until the new epoch has persisted them, without extending their expiry; failed recovery keeps the old object. New [Durable Object](docs/guide/durable-objects.md) and [database](docs/guide/databases.md) guides and the `durable-counter` example accompany the updated architecture and installation guides.

Correctness fixes before release: startup preserves the current epoch's append-log file when discarding an untrusted cache, and restores its WAL frame positions on same-boot restart. Local-flush failures return `STORAGE_UNAVAILABLE` without confirmation. Isolation exclusions are published at the next seal even without new confirmed records, and sent again when a peer reconnects. Durable fetch reasons redact known secrets, paths and stack lines within 400 UTF-8 bytes; method exceptions retain RPC transport. Cross-node HTTP SQL and node-originated alarms pass peer validation without a calling object, and dispatch refusals return promptly with their original status and body. Durable usage polling retains node ids across asynchronous reads so membership refresh cannot invalidate its startup iterator.

The changes of 0.5.0 in detail, grouped by development milestone. Early-stage limitations below are historical; the release behavior is described by the completed milestones and fixes above. Measurements are the recorded development runs, not new release-wide guarantees:

JS RPC: a Worker's methods, and a Durable Object's, can now be called over a Binding. `env.SVC.method(args)` reaches
another Worker of the tenant and `stub.method(args)` reaches an object, with Cloudflare's own types -- structured
clone, `RpcTarget`, `RpcStub`, streams and functions -- and the exception a method throws reaching the caller. It is
workerd's own mechanism throughout: the node implements `EventDispatcher.jsRpcSession()` on the channel its runtime
already uses and on the peer session, and answers a call with the target's own entry point as a capability, which it
proxies to the caller. A tenant's arguments are serialized in the calling isolate and decoded in the target's; the node
reads neither, here or on the way between nodes.

- **A method call is a call of the tree, like a `fetch` through the same Binding**: it is placed the same way (so the
  target may run on another node), draws on the budget of subrequests -- eight root slots, two consumed per direct child (four calls; the fifth
  is refused), with one granted slot per child --, and
  carries the deadline; over the budget it throws `SUBREQUEST_BUDGET_EXHAUSTED` and past the deadline `LEASE_EXPIRED`,
  as the HTTP answer of a `fetch` would say. The platform's code starts the error's message; the runtime also sets `.code` when possible. Getters and
  returned capabilities can retain only the message prefix; an application message with the same prefix can look like a platform code. Calls on a capability a method returned are part of the same call and draw nothing more.
- **A capability belongs to the call tree that made it**: an `RpcTarget`, a stub, a stream or a function that crosses a
  Binding works wherever the caller holds it -- through this node and, when the target is elsewhere, the peer session --
  and is released with the tree's lease (`LEASE_EXPIRED` afterwards; a disconnection when the node that held it went
  away). One call's arguments or return value are at most 32 MiB serialized, workerd's own limit.
- **Durable Objects**: a stub has the class's public methods as well as `fetch`. The call goes to the shard's owner with
  the shard's epoch and its fencing, as a request does, and is an event of the object there: its CPU is topped up, its
  lines are the event's, and an object's method call on an object starts a call tree of its own under the same 8-hop
  limit. For Service Bindings, a class that is not a `WorkerEntrypoint`, and a plain object entry point, have `fetch` only.
- **Where a stateless subcall executes is now a policy point**, `placement.subcalls`: `home` (the default, unchanged)
  places it like any call, so it goes to the Worker's home; `local` tries the calling node first, then falls back to other eligible nodes. Both work for `fetch` and for method calls. Which should be the default waits on a measurement of the two
  under load.
- **Observation**: the state endpoint's `jsRpc` counts the sessions, the method calls, the capabilities proxied and held
  and the failures by code, and the node writes one `[rpc]` line per method call of a Binding (the target, the entry
  point, the call tree, how long the target's capability took).

Inbound WebSocket connections for stateless Workers. A Worker that answers an upgrade with `101` and a WebSocket now gets
its connection: the node that received the upgrade relays text and binary messages and close frames, with their code and
reason, both ways -- also when the Worker runs on another node, through the signed peer session, which the connection
keeps for its life. Outgoing WebSockets (a Worker's `fetch()` upgrade, through the egress service) do not change.

- **A connection is one request, and its messages are the request's events**: each message the Worker receives starts
  with the request's CPU topped up -- workerd's patch 0012; upstream does that for Durable Objects only -- and renews
  the call tree's lease as a new root's (the deadline to the lease time from then, the budget of subrequests to the
  root's), so a connection's handlers are limited and leased message by message however long it lasts: a message's
  Service Binding calls and theirs share the root's budget (four calls by default), as a request's do. A message over
  the CPU or memory limit closes the connection with `1011` and `CPU_LIMIT_EXCEEDED` or `MEMORY_LIMIT_EXCEEDED`, the
  codes an HTTP answer carries, and the isolate is replaced as for a request. A message is at most 32 MiB (workerd's
  default); there is no idle timeout and no compression.
- **Admission and a limit per tenant**: an upgrade's admission slot is given back at its `101` -- between two messages a
  connection is not executing --, and each node holds at most `ingress.webSocketsPerTenant` (1000) open connections of
  one tenant: an upgrade beyond them gets `429 WEBSOCKET_LIMIT` before the Worker runs, and other requests are not
  affected. The state endpoint's `webSockets` counts the open connections per tenant, and each relay of a connection
  writes a `[websocket]` line when it opens and one when it closes (tenant, Worker, which side closed, the code, the
  cause).
- **Draining and process rotation close connections with `1001`**: a draining node closes its connections at once --
  those it runs for another node's ingress through that ingress -- and its drain record counts them; a process
  generation being replaced closes its connections at the rotation's switch, and the rotation's record counts them. A
  client whose ingress lost the node its connection ran on sees an abnormal closure (`1006`).
- **Usage and logs**: a connection counts as one request; its CPU is metered while its messages run (workerd reports a
  lasting request's CPU at most once a second), not only when it closes; the lines its handlers write reach the tenant's
  logs as each message runs (log lines below).
- **Configuration**: `ingress.webSocketsPerTenant` (1000; `0`: no limit).

The first Durable Object milestone (v59), on one node: A wrangler project's `durable_objects` and `migrations`
convert, versions carry their Bindings and classes, and the node that runs an object keeps the object's SQLite database
on its disk. At that stage, cluster ownership and object-store persistence were not yet present; the later milestones below
added them before release.

- **Conversion and versions**: `durable_objects.bindings` (`name`, `class_name`; a `script_name` only when it names the
  Worker itself) and `migrations` in their order -- `new_sqlite_classes` and `new_classes` both declare a SQLite class,
  `renamed_classes`, `deleted_classes`; a class of another Worker and `transferred_classes` are refused. A version
  definition gains `durableObjects` and `classes`; the control plane checks that each Binding's class is declared and its
  name taken by nothing else in `env`, and the trial load that each declared class is exported, extending
  `DurableObject` or with `fetch` (`LOAD_FAILED`, `ENTRYPOINT_MISSING`, naming the class).
- **Namespaces**: the control plane makes a class's namespace id (32 random bytes) at the first upload that declares the
  class and keeps it for that name in later versions; `renamed_classes` moves it to the new name and `deleted_classes`
  marks it `deleting`, after which no version declares or binds the class again (its data is kept). `GET
  .../workers/{w}` lists the namespaces, and a tenant has at most `durableObjectNamespaces` of them (16; `422
  QUOTA_EXCEEDED`).
- **The durable process group**: `d0`, ... (`durableObjects.processes`, 1 by default), of class `durable`, never replaced
  for age or requests -- only when the workerd file changes, by hand, or at the resident threshold, and then one at a
  time: the old generation drains and its objects' requests in flight complete, and new requests wait up to 5 s for the
  next generation (`503 DO_UNAVAILABLE` beyond). Its runtime adds the `Host` class, a SQLite-backed Durable Object
  namespace stored in the node's `<stack>/do/` directory, which the launcher binds writable into the sandbox.
- **Objects**: a namespace Binding has `idFromName` (the SHA-256 of the namespace id, `name` and the name),
  `newUniqueId`, `idFromString`, `get` and `getByName`, and a stub's `fetch` -- WebSocket upgrades included -- reaches the
  node, which runs the request on the object's durable process: the object's `Host` runs the Worker's class as a facet,
  from the version's isolate under the same loader key as its stateless calls, with a SQLite database of its own
  (`ctx.storage.sql`, the key-value methods, transactions). A class's `env` holds the version's variables and secrets and
  the Worker's Durable Object Bindings. At this first milestone RPC methods, alarms and hibernation were absent;
  later milestones added them. Service Bindings in a class remain unsupported. After a version is activated, an object's next request runs the new class on the same data.
- **Failures and limits**: each request to an object and each message of a connection to it runs with the request's
  CPU limit, the memory limit is the version's isolate's. An exception the class throws leaves the object as it is --
  the same instance takes the next request -- and the caller's `fetch()` answers `500 EXECUTION_FAILED` with its
  message; a request over a limit aborts the object -- `503` with `CPU_LIMIT_EXCEEDED` or `MEMORY_LIMIT_EXCEEDED` -- and
  the next request constructs it again with its data (the limit restarts every object of the version on that node). A
  stateless Worker's call to an object is a Binding call of its tree; an object's calls to objects start trees of their
  own, at most 8 in a row (`508 DO_HOP_LIMIT`). Each request writes a `[do]` line (the class, the first 12 digits of the
  namespace and object ids, the process, the outcome) and counts in usage as a request.
- **Measured** on one node of a Mac: an object's first request 57 ms (the version's isolate loaded in the durable process,
  the class constructed), then 2 ms (the median of 19), and 11 ms with its data after `d0` was killed and started again;
  10,000 messages to one object on one connection in 5.4 s, 5.0 s of CPU together and none ended; the request after a
  CPU overrun 7 ms, the object constructed again with its data, and after an exception 2 ms, on the same instance; eight
  calls in a row between objects 72 ms, a ninth refused; a manual rotation of `d0` let a request in flight on an object
  finish (the drain took 1.7 s) and started the next generation 33 ms after the old one exited, while a request that
  came meanwhile waited 1.8 s for it; an object's 21 message lines were in the tenant's logs 8 ms after the last, its
  connections open.

The cluster-ownership milestone (v60): one owner per shard. A namespace's objects fall into its shards (1024, an object's by
the first 8 bytes of its id), and each shard has one owner at a time -- the node that created the shard's latest epoch,
`do/<namespace>/shards/<shard>/epochs/<n>`, an object of the store created only if absent -- which runs the shard's
objects; the other nodes send it their requests through the peer session, WebSocket upgrades included. At that milestone the objects' data
still stayed on the owner's disk, so takeover started empty. The persistence milestone below superseded that behavior.

- **Taking a shard**, when a request to one of its objects first comes: a shard without an epoch goes to its default
  owner -- the first, in the rendezvous order of `<namespace>/<shard>`, of the members that run durable processes and
  are not draining --, to which the other nodes send the request; only when it refuses or cannot be reached does another
  node take it, after 200 to 500 ms and a fresh read. A shard whose owner's membership expired -- a TTL plus the grace
  after its last heartbeat, by the store's clock -- or that its owner released is taken over by the default owner among
  the others, the others waiting their rank times 1 s; a node started again under its id takes its own shards back at
  once, with their data. A create whose answer was lost is read back: the writer's instance and a random value in its
  bytes say whose it is. The owner hint `do/<namespace>/shards/<shard>/owner` names the latest epoch; a missing or wrong
  hint costs a listing of the shard's epochs and is written again.
- **The check**: a request names the shard's epoch its node expects, and the owner refuses any other, `409
  DO_SHARD_EPOCH_MISMATCH`; the caller's node then reads the shard again and sends the request once more. A refusal or a
  connection not made is retried that once; an answer lost after the request was sent is `RESULT_UNCERTAIN`. A node
  caches the owners it found until a request is refused, the owner's membership expires, the shard turns out released, or
  60 s pass without a request confirming it.
- **Expiry and drain**: a node whose own membership expires gives its shards up at once -- `503 DO_OWNER_EXPIRED`, its
  objects' WebSocket connections closed with `1001`, its durable processes started again empty -- before any other node
  may take them over, and keeps serving stateless calls; back with a new membership epoch it does not take back what
  others took. A draining node answers `503 DO_OWNER_DRAINING`, closes its objects' connections with `1001`, lets their
  requests in flight finish, closes its durable processes and writes a release marker beside each shard's epoch: the next
  owner takes the shard at once, while the rest of the drain goes on, and the drain record counts the shards.
- **Stores and nodes**: a node takes no shard on a store whose create-if-absent does not hold under concurrency (`503
  DO_UNSUPPORTED_STORE`); without the store it serves the shards it holds until its membership expires, and a request
  whose owner it cannot find fails with `503 STORAGE_UNAVAILABLE`. A node with `durableObjects.processes` `0` runs no
  durable process, takes no shard and is no default owner; its heartbeat announces its durable processes. A node's object
  store identity may now read and list `do/` and write `do/*/shards/*` (compose's `secrets` step).
- **Observed**: the state endpoint's `durableShards` (the shards held by namespace, takeovers by reason, releases,
  refusals by code, the forwarding, the owner cache), a `[do-shard]` line for each take, release and refusal, and each
  `[do]` line names the object's shard and epoch, on the node that ran it and on the node that sent it.
- **Measured** on three nodes of a Mac, with a TTL of 15 s and a grace of 10 s: an object's first request through a node
  other than its shard's default owner 79 ms, the shard taken on the way, then 2 ms whether the node that received a
  request ran it or sent it on (the medians); 60 requests at once through the three nodes counted 2 to 61 on the one
  object. With its owner killed, a shard was taken over 26.0 s after the owner's last heartbeat by the store's clock,
  25.4 s after the kill, the requests meanwhile refused each within 36 ms; cut from the store, an owner gave its shard up
  14.9 s after the cut, and the shard was taken over 26.6 s after its last heartbeat. A drain released its shard 1.24 s
  after it began, once the request in flight had finished, and the next owner took the shard 33 ms after the release and
  served it 60 ms after. A node started again under its id took its shard back 15 ms after it was ready, the object's
  data kept. Without the store, a request to a shard no node held failed after 10.0 s (`STORAGE_UNAVAILABLE`); with its
  owner just killed, a request failed in 23 ms, sent twice (`PEER_UNAVAILABLE`).

Durable Objects keep their data when a shard moves. An object's transactions, not this machine's files, are its state:
the durable process hands the WAL frames of each committed transaction to the node's replicator over a descriptor it
inherited at startup (workerd's patch 0013), the replicator has `durableObjects.peers` (2) other nodes hold them before
the object's answer goes out, merges the frames of all its objects into segments on the object store, and keeps each
object's manifest naming what makes it up -- so a node that takes a shard over rebuilds its objects from that history,
and never reads the previous owner's files. Recovery depends on uploaded history, trusted surviving files or a surviving confirmed peer tail; the failure
boundaries below also apply to writes answered `200`.

- **The commit path costs a peer round trip, not a disk.** The peers of an object's shard are the first entries after it
  on the member ring; they hold the records in memory and answer with the highest sequence they hold, and an object's
  transactions are confirmed in order, so its answers come out in the order it committed them. The owner no longer waits
  for its own disk (`synchronous=OFF`), and nothing on that path uploads anything. Measured on three nodes of one
  machine: commit to confirmation p50 0.12 ms, p99 0.53 ms, and 2 ms for the write a client sees. A peer that cannot be
  reached is retried under the same node id; membership changes can select new peers for later records. A reopened
  stream receives exclusions before the remaining unsealed records. An empty selected peer list (a single-node
  cluster) requires a successful local disk flush; failure returns `STORAGE_UNAVAILABLE` and is logged.
- **Segments, manifests and snapshots.** Every `durableObjects.segmentIntervalMs` (30 s) or `durableObjects.segmentBytes`
  (16 MiB) the records the peers hold are sealed into one segment of the node's log, `nodes/<node>/wal/<epoch>/<segment>`
  -- one for all of the node's objects, so the store sees a node's writes, not an object's -- and then each object the
  segment touched gets the next revision of its manifest, `do/<namespace>/objects/<object>/manifest/<rev>`, created only
  if absent. Only once the manifests name the segment are the peers told to drop what it covers and the databases told
  they may checkpoint those frames. An object whose log passes `durableObjects.snapshotBytes` (64 MiB), or whose existing snapshot is a day old,
  has its whole database uploaded after a checkpoint, in parts, and the segments it covers leave the manifest. The first snapshot needs the size threshold; time alone does not trigger it.
- **Rebuilding.** The first request for an object this node does not have at the shard's data epoch waits while the
  manifest is read, the snapshot's parts are downloaded (at most four at once), the segments are replayed in order and
  the peers are asked for what they still hold of the previous owner's log. Records are merged, deduplicated and
  ordered by shard epoch and owner sequence. WAL generation, checksum and consecutive-frame checks reject frame
  gaps; there is no separate proof that every acknowledged transaction was recovered. Past `durableObjects.recoverTimeoutMs` (30 s) a request
  waiting for a rebuild gets `503 DO_RECOVERING`. Measured: an owner SIGKILLed with four writers on one object, 2,694
  writes answered `200`, another node serving the object 23.7 s later (the membership's TTL and grace) from two segments
  and 785 records of the peer's tail, replayed in 0.6 s -- **every one of the 2,694 there, no torn transaction**; of the
  eight writes in flight at the kill, none turned out committed in that run. A 1 GiB object was rebuilt in 19.5 s from a
  snapshot of 50 parts and 33 segments.
- **This machine's files are a cache.** They are bounded by `durableObjects.diskBytes` (half of the filesystem), and the
  files of cold objects whose changes are all in a segment go first. Beside them the node keeps the machine's boot id
  and a marker a clean exit writes: started again within the same boot, or after a clean exit, it keeps them -- a
  durable process that restarts opens the files as they are, with each WAL cut back to the last frame its log names,
  and confirmed positions beside the files let a daemon restart reuse them too (completed in v62, fixed before release).
  A machine that restarted without a clean exit discards the cache and rebuilds from available history. Native macOS
  has no readable boot id, so an unclean process exit also discards its local durable files.
- **Failure.** A write no peer confirms within `durableObjects.confirmTimeoutMs` (5 s) -- the peers are unreachable, or
  what they buffer for this node (`durableObjects.peerBufferBytes`, 256 MiB) is full because the store has been out of
  reach -- fails with `503 STORAGE_UNAVAILABLE`; the node then isolates the records nobody confirmed (they are never
  confirmed, never put in a segment, and the peers are told to drop them; the next seal persists their exclusions even without
  new confirmed records, and reconnect repeats the drops) and rebuilds the object from its history
  before serving it again. **The result of such a write is uncertain**, as is a write in flight when a node dies, so the
  errors guide now asks for an idempotency key. While the store cannot be reached, uploads are retried with a growing
  wait and the writes go on.
- **The fence.** Every record carries the shard's epoch. A peer rejects epochs older than the nonzero epoch it knows;
  unknown and higher epochs pass that comparison. A manifest writer gives up when the previous revision names a
  newer epoch. These checks depend on each participant's knowledge; they do not prove every stale writer is refused.
- **One kind of object.** There is no hot standby tier (the namespace record's `tier` field is gone): the peers buffer
  what is not on the store yet. One object is at most `durableObjects.objectBytes` (10 GiB (10,737,418,240 bytes)), judged by
  reported database sizes at checkpoint, open and close; past it a growing transaction answers `413 DO_OBJECT_TOO_LARGE`.
  Transactions whose final commit page count does not grow the database remain permitted. `ctx.facets.clone()` is
  refused, because a copy of a database reaches no log.
- **Accepted step back**: the peers do not wait for their disks (a `fdatasync` there would cost tens of milliseconds
  instead of about one), so simultaneous loss of an owner and all confirming peers can lose the unuploaded tail. The normal segment
  interval is 30 s; upload failures or backlogs can extend that tail. A surviving peer, uploaded history or trusted
  local files can recover after a failure. With no peers, loss of the only disk before upload loses its tail.
- **Configuration** (`durableObjects`): `peers` (2), `confirmTimeoutMs` (5000), `recoverTimeoutMs` (30000),
  `segmentIntervalMs` (30000), `segmentBytes` (16 MiB), `snapshotBytes` (64 MiB), `snapshotIntervalMs` (a day),
  `snapshotPartBytes` (16 MiB), `diskBytes` (half the filesystem), `peerBufferBytes` (256 MiB), `objectBytes` (10 GiB),
  `checkpointBytes` (4 MiB), `idleCheckpointMs` (10000), `uploadRetryMs` (500) and `uploadRetryMaxMs` (30000),
  `recoverParallelism` (4). A node's object store identity now reads and lists every node's prefix (`nodes/*`, where the
  log's segments are) and writes `do/*/objects/*`; `coworkerd secrets`, compose and the install guide follow.
- **Observed**: the state endpoint's `durableLog` (the confirmation latency, what is not confirmed and not sealed, the
  segments and uploads, the peers and their streams, the checkpoints, the rebuilds and their time, the buffer this node
  holds for others, this machine's files) and `[do-log]` lines for sealing, uploads, manifests, snapshots, rebuilds, peer reconnection or membership-driven selection and a confirmation that failed with the records it isolated; a `[do]` line says how long a
  request waited for a rebuild.

Durable Objects a team can use: hibernatable connections, a resident limit, alarms, a database (D1), the namespace and
database endpoints of `/v1`, `cowctl do` and `cowctl d1`, and the storage quotas. There is still one kind of object --
the peers buffer, the segments go to the object store, an object rebuilds from them, and an object is at most 10 GB, as
on Cloudflare.

- **Hibernatable WebSockets.** A class's `ctx.acceptWebSocket(ws, tags)` with `webSocketMessage`, `webSocketClose` and
  `webSocketError` handlers, `ctx.getWebSockets()`, `ctx.getTags()` and `ctx.setWebSocketAutoResponse()` all work: an
  object with none of its connections sending anything may be evicted while they stay connected -- at the entry and at
  the owner the relay is unchanged, so the client notices nothing -- and the next message wakes the object with them.
  Each message is still an event of its Worker: its CPU is topped up, its lines are kept and it counts in the usage.
- **A resident limit.** A durable process targets `durableObjects.residentObjects` (4096) resident object trees; past
  it idle trees go in least-recently-used order, facets before their root. Active trees are protected and can
  temporarily exceed the target. An
  evicted object's hibernatable connections hibernate rather than close. The state endpoint's `durableLog.resident`
  reports, per process, how many are resident, the limit, how many were evicted and woken, and how long the wakes took.
- **Alarms.** `ctx.storage.setAlarm`, `getAlarm` and `deleteAlarm` and the `alarm(alarmInfo)` handler. The time lives in
  the object's own database, so it is replicated and recovered with everything else; the owner node schedules the firing
  and fires it as an event of the object's Worker (the version's class, admission, the CPU topped up, a lease, a `[do]`
  line). A hint beside the shard's epochs (`do/<ns>/shards/<s>/alarms/<id>`) names each object's next alarm, so the node
  that takes the shard over discovers due objects. The object's own database decides whether the handler runs;
  delivery can be delayed or repeated across failures, and a missing hint can delay it until the object opens again. A handler that throws is retried with Cloudflare's backoff (two
  seconds, doubling, a quarter of jitter, six counted tries and then up to about seventeen minutes), and
  `alarmInfo.retryCount` says which try it is; a successful handler clears the alarm in its own transaction, which its
  peers confirm before the answer, so handlers must tolerate retries around failures. A class without an `alarm()` handler has its alarm
  dropped rather than retried for ever. Upstream workerd refuses `setAlarm()` on a facet, and a Coworkerd object runs
  the tenant's class as one; patch 0014 lets the hook report to the node instead.
- **A database (D1's shape).** `POST /v1/tenants/{t}/databases/{d}` makes one: a Durable Object namespace of its own
  with one shard and one object, whose class is the platform's own SQL Worker in the static runtime -- run through the
  Host as a facet, like a tenant's class, with the same replication, rebuild and 10 GiB limit. A `d1_databases` Binding
  in wrangler's configuration gives `env.DB` the D1 API over D1's own wire protocol: `prepare().bind().run()`, `all()`,
  `first(column?)`, `raw({columnNames})`, `batch()` and `exec()`. A batch is one transaction and rejects on any statement failure; `exec` keeps earlier
  successful lines and stops at its first failure. Results include D1's `meta` (`changes`, `last_row_id`,
  `rows_read`, `rows_written`, `changed_db`, `size_after`) and its errors (`D1_ERROR:`, `D1_EXEC_ERROR:`,
  `D1_TYPE_ERROR:`, `D1_COLUMN_NOTFOUND:`). The same protocol is the HTTP SQL interface,
  `POST /v1/tenants/{t}/databases/{d}/query`, with the tenant's own credential, `ARRAY_OF_OBJECTS` or `ROWS_AND_COLUMNS` results, preserved platform status codes,
  and retries only before execution is possible. A lost reply after connecting is `RESULT_UNCERTAIN`. No migration tool, no import or export,
  no restore to a point in time, no read replicas and no Sessions API (`withSession()` is refused).
- **`/v1`**: `GET .../workers/{w}/namespaces` and `.../namespaces/{class}` (the shards, the owner of each shard an epoch
  was taken for, the objects and the bytes, summed from the nodes and marked `approximate` with the time it was made),
  `DELETE .../namespaces/{class}` (the semantics of a version's `deleted_classes`: no new request, the data stays), and
  `POST`, `GET`, `DELETE /v1/tenants/{t}/databases[/{d}]`.
- **`cowctl`**: `do list`, `do inspect <class>`, and `d1 create|list|execute|delete`. Creation waits up to 15 s for non-draining nodes to report the revision (warning if still behind), then
  polls `SELECT 1` until one serving path succeeds; `--no-wait` skips both waits.
- **Quotas.** Each tenant's Durable Objects hold at most `durableObjectBytes` (10 GiB by default): past it a growing write is
  refused with `422 QUOTA_EXCEEDED`; reads and transactions that do not grow the database go on. What a tenant holds is what the nodes publish of their own objects
  (`nodes/<id>/durable-usage`, every `durableObjects.usagePublishMs`, an hour by default), so enforcement uses a lagging estimate, not an exact distributed counter; failed reads and publications
  can delay it beyond that interval. A database or a class counts against `durableObjectNamespaces` (16) alike, and the
  objects of a deleted one stop counting.
- **An object past its own limit refuses growing transactions.** `413 DO_OBJECT_TOO_LARGE` is answered at the moment a write
  would be made durable, not before the request is dispatched: reads and transactions that do not grow the database remain possible and the object is not
  reset (0.5's fourth part refused the object as a whole). A refused write is not durable -- no peer
  holds it and no manifest names it -- but on the node that refused it, it stays readable from that machine's file
  until the object is next opened, and the rebuild that follows drops it.
- **The same boot reuses this machine's files.** The position each database is confirmed at is written beside it, so a
  restart of the daemon or of a durable process within the same boot serves the object's first request from the files
  instead of replaying its whole history. An unclean machine restart still throws the files away.
- **Configuration** (`durableObjects`): `residentObjects` (4096; `0`: no limit) and `usagePublishMs` (3600000). Quota:
  `durableObjectBytes` (10737418240).
- **Measured** on three nodes of a Mac: 100 hibernatable connections on one object, which was evicted for a resident
  limit of two with 0 connections closed, and the first message answered in 5 ms and reached all 99 others; 24 objects
  against a limit of three, 46 evictions and 52 wakes, every wake under a millisecond; an alarm whose handler threw
  retried 2,012 ms later with `retryCount` 1, and one set for 12 s fired exactly once, 144 ms after its time, on the
  node that took the shard over when its owner was drained; a database's three rows still there after its owner was
  drained; a write past a 1 MiB object limit refused after 128 rows, with the read right after it still answered.

Fixed: a node no longer drops members on a listing that does not hold its own heartbeat. The first second of a stopped
object store answered a listing of `members/` with `200` and an empty list, and two nodes dropped each other on it
(seen in 0.5's development). A node that wrote its own heartbeat within the TTL now treats such a listing as a failed
one -- nobody is dropped by it, the member table stays as it was, and a `[membership] incomplete-listing` line and the
state's `incompleteListings` count it. The recovery anchor is unchanged.

Log lines arrive as they are written: a Worker's `console.*` lines reach the tenant's logs while its request runs --
each message of a WebSocket connection's as the message runs -- instead of when the request ends. The tail workerd gives
each Worker is a streaming one, which its Worker Loader allows only when the runtime runs with workerd's `experimental`
compatibility flag; tenants' own flags still come from the non-experimental list, so what their code can do does not
change. workerd's cap of 256 KB a request does not apply to a streaming tail, so the node keeps it per event -- a
request, or one message of a connection, including each separate event on an object --
and puts one warning line in place of an event's lines past it (`tenantLogPosts.eventsOverBudget` in the state).

Fixed: with the launcher, every workerd generation's start logged `[process-pool] task failed: epoll_ctl(... EPOLL_CTL_DEL
...): Bad file descriptor` (since 0.3.0): the launcher's status socket was closed before its observer left the event
loop. The observer goes first now: on Linux with the launcher, 0.4.1's node logged the line at each of six generation
starts, this one at none of eight.

## 0.4.1

A full garbage collection is no longer taken for a CPU overrun, and processes are no longer replaced every hour. V8
collects an isolate on the thread that runs its requests, and a long-lived isolate's full collection -- mostly the
destruction of the wrappers of objects it let go, in one atomic pause -- was charged to whichever request it ran in: on
a busy node it terminated well-behaved requests with `CPU_LIMIT_EXCEEDED`. With a tree of Workers at 15 requests a
second per root, four processes and no rotation, 0.4.0 terminated 50 requests in an hour on an amd64 machine, each right
after a full collection; 0.4.1, beside it on the same machine, none. A node also no longer expires, and takes a new
epoch, because one store write of its heartbeat was answered late: the heartbeats keep their cadence, and a node survives
two failed ones in a row. The object store's layout and `/v1` do not change; the node's configuration gains `gc`, and two
of rotation's defaults change.

- **Collections are left out of the CPU limit, within a budget**: the thread CPU of a full collection that runs during a
  request -- also while it is under way -- is subtracted from the request's CPU as far as its Worker's budget goes, a
  token bucket of `gc.budgetMs` (2,000 ms) refilled at `gc.refillMsPerSecond` (100 ms a second), one per Worker in each
  process, which the Worker's next isolate takes over; beyond it, collections are charged as before. A tenant that
  allocates on purpose so gets at most a tenth of a core of uncharged collections (87 ms a second measured over 45 s of
  back-to-back collections), and a request that only runs JavaScript is terminated at the limit as before. The rows of
  completed requests carry the CPU left out (`gcExcludedNs`).
- **Long pauses are named**: a collection that pauses its process for `gc.longPauseMs` (100 ms) or more writes a
  `gc-pause` row -- the isolate, the pause, the request it ran in or none, the kind of collection, the CPU left out and
  the budget left -- to `logs/workerd.log` after `[cpu-limit] ` and to its node, whose state endpoint keeps the latest
  rows (`processes.recentGcPauses`) and counts collections, long pauses and the longest per process
  (`processes.entries[].gc`).
- **Idle isolates are collected between requests**: a Worker's isolate idle for `gc.idleCollectAfterMs` (50 ms) whose
  old generation grew `gc.idleCollectMinGrowthMiB` (4 MiB) since its last full collection is collected outside any
  request, never while its process has work waiting; and every isolate starts with an 8 MiB old generation
  (`gc.initialOldSpaceMiB`, V8's `--initial-old-space-size`), so its first full collection comes while it holds little.
  Measured on an arm64 machine, every first full collection of the tree's isolates was such an idle one and paused its
  process less than 21 ms.
- **The runtime's heap is bounded**: the runtime bridge's isolate, which every call passes through, gets a heap of
  `gc.runtimeHeapMiB` (128 MiB) instead of one V8 sizes from the machine (four times the most it was measured to hold
  after a full collection, 7.7 MiB under load, and at least 128 MiB). Its own full collections, outside any request, are
  now the longest pauses left, and are named like the others (isolate `runtime`).
- **Rotation on demand**: `rotation.maxAgeMs` defaults to `0`, so a process is no longer replaced every hour, and
  `rotation.residentBytes` left out of the configuration is 70% of the node's memory (its container's `memory.max`, else
  `memoryBudgetBytes`, else the machine's; the state endpoint names which): a generation is replaced when its workerd
  file changes, by hand, or at that threshold. With the collections above a process's memory stays level -- in the same
  hour without rotation the node's processes together rose to 891 MiB in the first 40 minutes and to 894 MiB by the end
  (0.4.0's, beside them, to 3,205 MiB) -- and an hourly rotation only rebuilt every isolate, its cold loads and its
  first, largest collection, and cut the requests longer than the drain. Set `rotation.maxAgeMs` to keep replacing
  processes by age.
- **An actor's CPU limit is topped up with each event** (`topUpActor()`, workerd's own contract): the requests to one
  Durable Object shared one CPU limit for the object's whole life. Coworkerd runs no Durable Objects before 0.5; this is
  one of their prerequisites.
- **The system call allowlists** are generated anew for the patched workerd: the same calls as 0.4.0's on both
  architectures (arm64: 59 at startup, 43 in the steady state; amd64: 63 and 42), only the binary they name is new.
- **One slow heartbeat no longer expires a node**: the membership's heartbeats go out on a fixed cadence, one every
  `membership.heartbeatIntervalMs` from the epoch's first -- at startup while the node still lists the members --,
  whether the one before has finished or not, each still bounded by the interval. In 0.4.0 a heartbeat waited an
  interval after the previous one had finished, so one that hung to its bound sent the next exactly at the TTL after the
  last one the store took: a single store write answered late (7 s, say) expired the node and gave it a new epoch,
  although no stateless call failed. Now one failed heartbeat leaves a full interval to spare; after two in a row the
  third goes out at the deadline, and a node waits for its answer before it expires -- a third failure expires it one
  interval past the TTL, still before the other nodes drop it (the cluster's state page, section 3). A node registering a
  new epoch after its own expired no longer takes a heartbeat of its own that lands late, while it waits for its id, for
  another process's, which drained the node and ended it with exit code 3. The TTL, the interval and the grace keep
  their defaults.

## 0.4.0

The object store becomes the cluster's only state, and etcd leaves Coworkerd: membership, the desired state (tenants,
credentials, deployments, secrets), the suspects and the usage are all in one bucket of an S3-compatible store, beside
the code that was there already. The control plane keeps nothing of its own, and a node only its Workers' recent log
lines and the usage counts it has not written yet (a minute's worth while the store takes them), so a stateless node and
a bucket make a cluster. **This release does
not upgrade a 0.3.x cluster in place**: nothing is migrated -- build the cluster anew and deploy again (the install
guide, section 9, "Upgrading from 0.3.x"); a configuration that names `etcdEndpoint`, `etcdCredentialsFile` or an
`etcd` backend is refused, saying why.

- **Membership on the object store**: every node registers an epoch it creates only if absent (and reads back), writes
  a heartbeat every 5 s and lists the members every 10 s; liveness is judged by the store's own clock (`LastModified`
  against the answer's `Date`), and a node that cannot write its heartbeat for the TTL considers its epoch expired. A
  node joined the others' tables within 6.6 s, and one that was killed dropped out of them 28 to 33 s later. A node
  refuses to start when its clock is more than 2 s from the store's, and a node whose identity another process takes
  drains and exits with 3.
- **Store outages fail no stateless call whose code and static assets its node holds**: a node whose epoch expired
  keeps serving the stateless calls addressed to any epoch it held, and a node that could not list the store for
  longer than the TTL keeps its members, whose heartbeats are still there, until the TTL and the grace have passed
  after it recovers. Through a 40 s outage of one node's store connection, 3,330 requests at the ingress succeeded.
- **The desired state on the object store**: one immutable manifest per tenant, the tenant index and the credentials
  index, each change the next revision created only if absent; the control plane holds a mirror of all of it and
  writes it -- as does the operations tool, with the same protocol -- and several control planes can share a bucket.
  Nodes read the index's hint every 5 s and apply what changed: a deployment reached three nodes in 3.8 to 4.7 s (in
  0.3, etcd pushed it within milliseconds), and ten concurrent deployments to one tenant through two control planes
  all committed in 305 ms, none lost. A tenant's whole state is one write: there is no limit of 128 operations any
  more. A change is answered as done only once it is visible -- its revision, the hint and the tenant index naming it;
  a failure after the revision is `503 STORAGE_UNAVAILABLE` -- and the control plane's poll and start complete what a
  writer left half done. The hostnames of different tenants are checked once more in the tenant index's own turn.
- **Secrets sealed at rest**: values are sealed with AES-256-GCM under the cluster's secrets key (`secrets.keyFile`),
  which compose's `secrets` step generates for the control plane and every node; the store never holds a value in the
  clear.
- **An object storage identity for every node**: each node's identity writes only its own `members/<nodeId>/` and
  `nodes/<nodeId>/` and cannot read the credentials index; the control plane and its tool keep the deploy identity.
  `docker compose run --rm secrets add-node <nodeId>` issues a node's identity and its secrets directory to a running
  cluster, and the node is then started with that directory (compose defines `node-1` to `node-3`; the install guide
  gives a file for a fourth): the store took the new identity 1.3 s later without a restart, and the fourth node was a
  member 5.6 s after `add-node`.
- **Suspects and usage on the object store**: a node's suspects are one object beside its heartbeat, read by the other
  nodes in their membership listing when it changed -- adopted within one listing cycle (10 s by default; 6.0 s
  measured), one GET per change and none in between -- and its usage one object per hour
  (`nodes/<nodeId>/usage/<hour>`), summed by the control plane.
- **SeaweedFS 4.48** in the compose files (pinned by digest): before 4.29 its create-if-absent does not hold under
  concurrency. Reads are presigned the standard way (only the host signed), which 4.48 requires -- the 0.3.1 binaries
  cannot read from it, so the pin and this release's binaries go together.
- **Checks**: `coworkerd check storage` reports the contract the cluster relies on (create-if-absent, listings with
  `Date` and `LastModified`, the clock), `conditionalPutAtomic` (create-if-absent under concurrency), whether the bucket
  holds the cluster's marker, and with `COWORKERD_READ_NODE_ID` a node identity's prefix policy;
  `coworkerd check --config` checks the management token, the desired state (the secrets key, the marker) and the
  membership (a listing, the clock, a write below the node's own prefix).
- **The cluster's marker**: `coworkerd-apiserver tool init` writes `cluster/format/1` and empty indexes into a new
  bucket (compose's `init` runs it); nodes and the control plane refuse to start on a bucket without it, and the tool's
  other commands refuse to write to one.
- **`/v1`**: `STORAGE_UNAVAILABLE` (503) answers a change while the store cannot be reached, and the usage endpoints;
  `ETCD_UNAVAILABLE` is not answered any more. The status answer gains `storage` (the revisions of the tenant index and
  the credentials index, and the store client's counters), `/v1/nodes` gains `backend` and `lastHeartbeatAgeMs` per
  node, and `etcdRevision` and the administrator view's `apiserver.etcdEndpoint` stay, always `null`. `cowctl status`
  shows the two revisions.
- **compose**: the services are `secrets`, `storage`, `init`, `node-1` to `node-3`, `apiserver` and `tool`; there is no
  etcd service, volume or credential.
- **The object store client**: separate connect (2 s), read (5 s) and create-if-absent (30 s) timeouts, a second try on
  a new connection for idempotent requests that failed, and a create whose answer was lost decided by reading the key
  back.
- **Deletions**: a tenant's deletion answers `503 DELETION_INCOMPLETE` until nothing of the tenant remains, and goes on
  when run again; deleting a version removes its objects first and leaves the version in place (503) when one cannot
  be removed. A deletion removes an object only once it is older than `control.cleanupGraceMs` (1 hour) by the store's
  clock and leaves younger ones to a sweep of the control plane, so an upload that meets a cleanup keeps its objects.
- **A management token is required**: a node refuses to start without `management.token` (or
  `COWORKERD_MANAGEMENT_TOKEN`) unless its configuration says `management.allowWithoutToken: true` (development); compose
  always sets one. 0.3 started without one and only warned.
- **`cowctl` waits for the nodes**: `cowctl deploy`, `rollback` and `secret put` return once every node that is not
  draining reports the change (`storage.appliedTenantsRevision`, new in `/v1/nodes` and the status answer), at most
  15 s; `--no-wait` returns at once. `cowctl` needs Node.js 22.5 or newer.
- **`secrets remove-node`** withdraws a node's object storage identity within about 2 s, without a restart of the store:
  `s3.json` keeps only the deploy identity, and every node's identity is in the store's filer.
- **Answers**: `SECRET_TOO_LARGE` is retired -- a secret value over 5 KiB is `422 SECRET_REFUSED` whatever its size --;
  a package of exactly `control.maxUploadBytes` or `packageBytes` is accepted; an upload without activation is not
  trial-loaded (its activation is) and lists no routes (`400 INVALID_REQUEST`); a store failure is 503 and a write other
  writers kept winning 409 by the failure's kind, never by its reason's words; the ingress's own refusals carry `error`
  like every call refusal; a call whose lease runs out during placement ends with `410 LEASE_EXPIRED`.
  `request.cf.serverId` stays a deprecated alias of `nodeId`, and is removed in 1.0.
- Security fixes for 0.3.x ended with this release. See the [security policy](SECURITY.md#supported-versions)
  for current coverage.

**Still open**: there is no mTLS between nodes; the system call allowlist still defaults to `observe`; the stream of
`cowctl logs --follow` is filled by asking the nodes every 500 ms; some reasons the nodes and the control plane give
are still in Chinese; and an isolate already loaded keeps a secret's old value until it is replaced: an idle one after
5 minutes, one in use at the latest when its process is rotated, every hour by default.

## 0.3.1

Isolation and consistency fixes found while the design documents were checked against the code, in the tenant
boundaries and in the writes below a tenant. Upgrading is replacing the binaries and the image; nothing in etcd or
object storage changes. Two changes to be aware of before you upgrade: a path route under the default host `*` now
serves only the tenant that owns the request's hostname, and a path prefix matches whole path segments; and a node
refuses to start when its configuration names a CPU or memory limit of `0`.

- **A tenant's routes stay its own**: a request whose hostname belongs to a tenant is matched against that tenant's
  routes only -- its hostname routes first, then its paths under the default host -- so no other tenant's route can
  take a request to it. A path prefix matches at path-segment boundaries (`/acme` no longer takes `/acme-corp/...`),
  the control plane writes a tenant's `/<tenant>` under `*` as `/<tenant>/`, and a hostname is compared in lower case
  without a trailing dot.
- **A Worker's log lines are its own**: they reach the node over the tail channel workerd gives each loaded Worker
  under that Worker's own identity, so nothing tenant code can read or write decides whose lines they are. (Before, a
  per-process marker was part of every tenant isolate.)
- **With `egress.mode` `off`**, a tenant's `fetch()` is refused by the policy point (`EGRESS_DENIED: egress-off`)
  instead of leaving the isolate without an outbound, so a throw after `passThroughOnException` fails that request
  only, rather than ending the workerd process the tenants of that node share.
- **Writes below a tenant and its deletion**: every write compares the tenant's record as it read it, a pointer flip
  compares the version definition it names, and a tenant's deletion removes its routes and every key below its prefix
  in one conditional transaction -- a write that began before the deletion can no longer leave a route, a pointer or a
  Worker behind, and a node serves no tenant whose record is gone.
- **An etcd password change** reaches a running component: every authentication reads the credentials file again when
  it changed, and one that fails reads it again whatever its timestamp, so a watch that is the first to meet the new
  password recovers without a restart.
- **Egress policy**: `allowInternal` opens internal destinations only; a tenant's rules also apply to a URL that names
  an IP address (by the addresses a name resolves to), and an IPv6 form carrying an IPv4 address is judged by that
  address -- the local-use NAT64 prefix at every position RFC 6052 allows; the metadata class covers the other clouds'
  IPv6 addresses and the IPv6 documentation range is no longer public; the `[egress]` log line's `host` field holds a
  host name only; and every control plane announces its own addresses to every node, which refuse them like the rest
  of the cluster's own (`egress.clusterAddresses` remains for what nobody announces).
- **Packages**: a manifest's `packagePath` must be a relative path inside the package, and the asset quotas are read
  from the package file it names.
- **`cowctl`**: a project's local value files (`.env`, `.dev.vars` and their variants, at any depth) are never
  published as static assets.
- **workerd's environment**: a workerd process is given the variables it needs and nothing else of the node's own
  environment -- the management token and object storage keys stay with the node.
- **A limit of `0`** is refused in a node's configuration, in a tenant's default limits and in a Worker's own (it
  turned culprit attribution, and with it the quarantine processes, off). `COWORKERD_CPU_LIMIT_MS` and
  `COWORKERD_MEMORY_LIMIT_MIB` still turn a limit off deliberately, and the node says so at startup.
- **compose**: the object store answers on its S3 interface only; its master, volume and filer servers listen on the
  container's loopback, and the S3 gateway's own gRPC interface requires a client certificate nobody holds.
- **Membership**: a member value a node cannot read is skipped and logged, and the other members -- and a node's
  startup -- are unaffected.

## 0.3.0

The first release, for Linux `amd64` and `arm64`, each as a package and a container image. One cluster serves one
platform, which runs its tenants' Workers on it: create tenants, issue credentials, deploy, call, read logs and usage;
nodes and backends authenticate each other; every workerd runs in a least-privilege environment with a system call
allowlist.

**Components** (`bin/`): `coworkerd` (the node daemon; `coworkerd check` is its self-check), `coworkerd-apiserver` (the
control plane, the only writer of desired state), `coworkerd-launcher` (starts each workerd in a least-privilege
environment), `cowctl` (the command line; needs Node.js 22 or newer for the bundled wrangler), `workerd` (upstream `v1.20261012.1` with this
project's patch series, see [coworkerd/workerd](https://github.com/coworkerd/workerd)), and the system call allowlists
of this workerd build (startup and steady-state tables).

**Capabilities**

- **Isolation and placement**: a pool of workerd processes per node with a watchdog, per-isolate CPU and memory
  limits, culprit identification and quarantine processes; any node is an ingress, calls (including `env.B` Service
  Bindings) are placed on a Worker's home node by rendezvous hashing and rerouted only when they certainly did not
  execute; one call tree always sees one deployment state.
- **Tenant → Worker model** and the **`/v1` API**: the administrator's credential creates tenants, sets quotas and
  hostnames and issues tenant credentials; tenants deploy, roll back, set secrets and routes, read logs and usage with
  their own credential. `/v1` changes only by adding fields and endpoints, until 1.0.
- **`cowctl`**: developer commands (`init`, `deploy`, `versions`, `rollback`, `remove`, `secret`, `status`, `logs`,
  `usage`) and administrator commands (`tenant`, `credential`, `node`).
- **Per-tenant usage**: hourly requests, CPU milliseconds, egress bytes and log lines; a draining node flushes its
  last minute.
- **Egress policy**: tenant `fetch()` leaves through a policy point on the node, which refuses loopback, private,
  cloud-metadata and cluster addresses by default, checks the resolved address and pins the resolution; per-tenant
  allow and deny lists, concurrency and byte limits, byte metering.
- **Authentication**: peer calls between nodes are signed with a cluster key (two-key rotation); etcd requires client
  authentication, with separate users and roles for the apiserver and each node (nodes cannot read credentials or
  write desired state); nodes hold read-only object-storage credentials; the management endpoint takes a token.
- **Sandbox**: each workerd runs under the launcher in its own mount, network, IPC, UTS and user namespaces as an
  unprivileged user, and exits with its parent; the launcher installs the system call allowlist generated by the build
  (default `observe`: calls outside the table are reported and allowed, visible in the state endpoint and the logs);
  after readiness workerd installs the narrower steady-state table itself (default `off`) and makes itself
  non-dumpable. Prerequisites are in the install guide, section 4.
- **Per-Worker CPU and memory limits** taken from the Worker's configuration, bounded by the tenant's quota;
  `request.cf.nodeId` (`request.cf.serverId` carries the same value through 0.3.x).
- **Node side**: trial loads run in the quarantine processes (two by default, sharded by tenant); workerd processes are
  rotated hourly by default.

**Getting started**: unpack and read `docs/quickstart.md` (about ten minutes); installation, configuration and
operations are in `docs/install.md`. Requires Docker Engine 28 or newer and Node.js 22 or newer; the sandbox requires
Linux with unprivileged user namespaces (Ubuntu 23.10 and later: see the install guide, section 4).

**Known limitations** (planned for 0.4): nodes trust each other through a shared signing key -- no mTLS and no
node-join flow yet; Worker secrets are stored unencrypted in etcd (access is authenticated and role-restricted); the
control plane is a single process; the allowlist defaults to `observe`, and switching to `enforce` should follow a
period of observation under real traffic; `cowctl logs --follow` polls; some error reasons the node returns are in
Chinese, with English reasons and codes planned.
