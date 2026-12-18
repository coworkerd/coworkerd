# Measuring interruption of Durable Object requests

[The measurement](durable-interruption-measure.mjs) is manual. The
[analysis tests](faults/interruption.test.mjs) run through CTest. To check
the analyser locally or independently recompute an existing report, run

```sh
node --test tests/cluster/faults/interruption.test.mjs
node tests/cluster/faults/interruption-mutations.mjs
node tests/cluster/durable-interruption-measure.mjs /path/to/report.jsonl
```

Replay uses the raw observations and readbacks. It ignores stored summaries.
A partial file can establish only the samples present. Check the expected group count for the selected scope
and the requested repetition count in each before publishing a comparison.

The mutation command first runs the unchanged analyser against the pure
trace tests. It makes each change in isolation and requires an assertion to
fail. A broken import, invalid program or timeout fails the check.

## Comparing with 0.6

The 0.6 comparison uses the manual **Durable acceptance measurement**
workflow at observer `279f4c95` on a pre-cutover branch. Select `interruption-baseline` explicitly. It
runs on a dedicated Linux runner, outside the default measurement set.

```sh
gh workflow run durable-acceptance-measure.yml --ref "$(git branch --show-current)" -f scope=interruption-baseline
```

The workflow checks that the measured sources equal the branch point on
main apart from this workflow and these measurement and test files. The
first line in `baseline.jsonl` gives the main revision (`productCommit`),
observer checkout (`source.commit`), binary hashes, host and probe settings.
The artifact includes the raw report, independent replay, compiler and disk
information. The 24 cases each run three times in fresh projects, in series.
Each case has 5 seconds of warmup and 90 seconds of traffic after the stop
request. Each lane tries one read and one write every 100 ms, with separate
5 second client deadlines. SQLite reports database bytes after seeding.

In [the 0.6 fixture](durable-interruption-baseline.mjs), both clean stops
drain and release. Restart starts the same container with its directory
intact. Departure leaves it stopped. Abrupt loss kills the holder without
a drain. A survivor provides the same ingress throughout. The hot setup
first places the object on the preferred survivor, then moves it away and
brings the survivor back with its disk. Cold starts with no such previous
ownership. Check `evidence.prior` against the eventual holder. The setup
describes history and cannot prove that a matching local image was used.

For a clean stop the analyser checks the marker on the original shard and
epoch. For abrupt loss the observer checks the surviving membership views.
The recovery boundary is observation of a higher held epoch, verified
against the new holder's acquisition log and predecessor. Service log
durations and segment cache counters are diagnostic only. They do not
measure total storage transfers. The observer samples state at roughly
200 ms intervals. Exit and startup observations include command latency.
The release operation duration excludes draining. The 0.6 report leaves
0.7 first-open, partner and local reuse data unavailable.

## Running on the integrated candidate

Use the manual workflow on the observer branch with a clean checkout.
The [live fixture](durable-interruption-live.mjs) runs only on a dedicated
Linux host. The default workflow selection skips it.

```sh
gh workflow run durable-acceptance-measure.yml --ref "$(git branch --show-current)" -f scope=interruption-smoke
gh workflow run durable-acceptance-measure.yml --ref "$(git branch --show-current)" -f scope=interruption-check
gh workflow run durable-acceptance-measure.yml --ref "$(git branch --show-current)" -f scope=interruption
```

The first command checks a cold two-node 4 KiB maintenance stop. The second
checks a hot two-node 4 KiB loss and a cold four-node 8 MiB maintenance stop.
Both are fixture checks. The last command records three repetitions of each of
24 cases in `live.jsonl`, covering maintenance, abrupt loss and an
unannounced return in separate fresh clusters. Use `scope=interruption-four`
to collect only the twelve four-node cases when the two-node groups are
already complete. The first line gives the product revision, observer
commit, kernel pin, hashes of both kernel
binaries and of the daemons, and host details for every row in that file.
Keep the store image digest, timers, payload and actual database sizes with
the samples. Repeat affected cases when the product paths change.

For an interrupted full run, count only consecutive complete groups from
the beginning. With the same product and kernel, add `-f skip_groups=N`
to the full command to resume at the next group. Each group starts with a
fresh cluster for repetition one. The order is node count (2, 4), payload
(4 KiB, 8 MiB), history (hot, cold), then operation (maintenance, loss,
return). Keep both artifacts and identify the observer for each.

If a seed or HTTP readback fails after observation, the report retains
`partialRun` with the probes, store evidence, and available readbacks.
`auditErrors` names the affected lane. The other lane is checked
independently. Later fixtures can still run, but the group gets no summary,
and both measurement and replay fail. Report these attempts separately.
A missing readback leaves that confirmation unverified.

SIGTERM requests maintenance. Abrupt loss leaves the owner down after SIGKILL. Neither
operation selects [protected restart](../../docs/durable-data-format.md#64-restart-and-leaving)
in 0.7.0. For a hot setup the surviving ingress owns the shard first.
On four nodes a single handoff would leave two more nodes ahead of it.
Walk the shard order through all four owners, reading the seed after each
maintenance release. Restart each departing node with its volume intact
and wait for membership before the next handoff. The measured stop is
on the last owner, once its full partner set is back. The next node in
the order is then the first one again.
Cold means the surviving ingress has never owned this shard in the fresh project.

### Checking a prompt return without notice

```sh
gh workflow run durable-acceptance-measure.yml --ref "$(git branch --show-current)" -f scope=interruption-return
```

This command checks a single cold two-node 4 KiB return. To repeat just
the hot two-node 4 KiB group, run

```sh
gh workflow run durable-acceptance-measure.yml --ref "$(git branch --show-current)" -f scope=interruption-hot-return
```

This runs three fresh clusters with the same timing and write audits as
the full measurement. The ingress previously owned the target shard in
each cluster. Keep the product, observer and kernel revisions with each
group when comparing a change to an earlier run.

To collect all eight return groups without repeating maintenance and
takeover, use the following command. It includes the hot two-node 4 KiB
group above and runs three repetitions for each size, history and node
count combination.

```sh
gh workflow run durable-acceptance-measure.yml --ref "$(git branch --show-current)" -f scope=interruption-returns
```

The full measurement covers both sizes, histories and node counts.
Each return uses SIGKILL and immediately starts the same container again.
This stop has no protected restart mark. The
`return` row checks the same boot and directory device/inode, a different
daemon instance, the next membership epoch and a matching OPEN with
reason `restart`. Neither a release nor a different successor qualifies.
In both histories the returning owner retains its volume. Hot and cold
describe prior ownership by the ingress. First-use measurements show
what the returning owner read from storage, independently of that history.

`startupMs` runs from the start command to the first observed ready durable
child in the new daemon. `membershipReturnMs` runs from that command to
the first sample in which every node sees the new active epoch. Both
include observation latency and can overlap OPEN and first use.

## Reading a sample

One client uses `performance.now()` for requests, operation boundaries,
membership samples and arrivals from the [store relay](faults/interruption-store.mjs).
The relay preserves each node's signed target. It streams request starts,
completed response sizes and term metadata without credentials or page
contents. Observation includes transport and scheduling delay. A successful
conditional term write must have a matching OPEN. The fixture checks the
predecessor chain, the release marker for maintenance, and the installed
holder on the nodes. The control may change partners while retaining the
same node and process.

- `detectionMs` runs from observed exit until every survivor's periodic view
  has dropped the old node. A fresher bucket listing can permit takeover
  before this observation. `releaseMs` starts at the stop request.
- `createToOpenMs` bounds the finish round and includes other work between
  the winning term and OPEN. Private RPC times are unavailable. The observer
  samples outstanding answers every 200 ms after exit. A fast round can
  escape sampling. `uploads` counts successful old-term LTX PUTs by its
  partners for the measured root. A partner can answer without uploading.
- `firstUse` identifies the first storage call of a fresh object instance
  by its reply. Without a matching reply the measurement stays null.
  The request can be in flight at OPEN. `openToReplyMs` and
  `storeToReplyMs` include client and queuing time. `transferMs` is the
  union of observed GET intervals from OPEN to that reply on the successor.
  `bytes` includes LIST responses and retries scoped to the database,
  `ltxBytes` counts successful log and snapshot response bodies.
  `storageBytes` covers all nodes over the full post-stop observation.
  Compression, ranges and retries mean that byte counts alone cannot
  establish local reuse. With no verified reuse receipt the live observer
  leaves `reuseProved` false.

`last` is the last successful completion before interruption. `firstAfterStop`
is the first success sent after the operation began. For the target,
`first` further requires dispatch at or after the observed new OPEN. The
control uses the interruption boundary. The gap spans `last` to `first`.
Request cadence, forwarding and observer delay contribute to that gap.
Reports give nearest-rank median and worst observed gaps separately for reads
and writes, plus missing counts. A waiting shard has no measured recovery
gap. Timings are observations under this workload, with no availability
guarantee.

A quick first response can precede a longer interruption, even on the
control shard with an unchanged owner. Read `afterFirst` separately for
each lane and operation. It is null without a qualifying first success.
`failures` counts failed requests dispatched at or after that completion.
`longestIntervalMs` is the largest spacing between consecutive qualifying
successes in completion order, starting with that first success. It is
null with fewer than two successes. A stall still in progress at the end
has no closing success, so check failures and the raw trace as well.

With two nodes the survivor may open a term without partners. During this
interval it is the only holder of confirmed changes still owed to storage.
If it also stops, another node can have to wait for that holder's return
and release. An ongoing single-copy interval ends at the observation cutoff
in the report. The actual interval can be longer.
