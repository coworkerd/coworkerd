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
A partial file can establish only the samples present. Check for 24 groups
and the requested repetition count in each before publishing a comparison.

The mutation command first runs the unchanged analyser against the pure
trace tests. It makes each change in isolation and requires an assertion to
fail. A broken import, invalid program or timeout fails the check.

## Comparing with 0.6

Use the manual **Durable acceptance measurement** workflow on the observer
branch before the cutover. Select `interruption-baseline` explicitly. It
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

The live adapter depends on [the node cutover](https://github.com/coworkerd/coworkerd/pull/597).
The isolated first-open probe cannot supply ownership transitions. There
are no cluster results from the loopback test.

On a dedicated Linux host build the daemons from the clean candidate,
set `COWORKERD_CLUSTER_BIN_DIR` to their directory and use the unpacked
pinned kernel. Run the following from the live fixture with its
`createFixture` callback and interruption signal. Give each report a
fresh path outside the checkout.

```js
import { measure } from './durable-interruption-measure.mjs';

await measure({
  kernel, report, createFixture, signal, repetitions: 3,
  cadenceMs: 100, warmupMs: 5000, durationMs: 90000, timeoutMs: 5000,
});
```

Preserve the build command, host storage and CPU limits, store version,
candidate revision, timer configuration and JSONL together. Repeat affected
groups after changes to the candidate. No timer or process limit is adjusted
by the measurement.

For each repetition start a fresh cluster of two or four nodes. Deploy
`worker` with the SQLite class `Record` and Durable Object binding `RECORDS`.
Use a stable ingress on a surviving node. Select two distinct object names,
confirm their shard numbers and different owners, and call
`populate(url, payloadBytes, signal)` for each. The URL ends in the object
name. Record the actual database length in addition to the requested
4 KiB or 8 MiB payload. Keep the destination's matching image for the hot
case and arrange a cache miss for the cold case. Check the observed source
on first use separately. Never clear an owner's data directory for restart.

The callback receives `({ nodes, payloadBytes, temperature, mode }, signal)`
and returns the following observations and controls.

- `nodes` lists actual node ids. Supply `storeVersion`, configured `timers`,
  `databaseBytes` and the running durable process's `kernelHash`.
- `target` and `control` each have a URL (`url`), the `seed` returned by
  `populate` and the winning `owner` record. Supply an actual open term
  with `namespaceId`, `shard`, decimal string `epoch`, `nodeId`, `instance`,
  `partners` and `start` equal to `open`.
- `interrupt(mode, observe, signal)` begins the operation immediately. For
  `restart` protect and restart the owner with the original directory. For
  `departure` request maintenance release. For `takeover` stop it without
  notice. Return after issuing the operation even if the shard must wait.
  Keep delivering observations during traffic.
- `controlOwner()` reads the control shard again. `prepareAudit()` may
  restore the original owner after observation ends. Return the reachable
  `target` and `control` URLs for the independent readback of every confirmed
  write, including responses that arrived too late to count for recovery.
  `close()` tears down the fixture.

## Reading a sample

The client stamps events with its own monotonic clock when observed. Pass
the following `type` values from the fixture, scoped to the target shard
and database. Keep the raw events free of credentials and payloads.

- Supply `restarting`, `exit`, `membership-lost` and `release` with the
  original node id and epoch where applicable. Report `launch` and
  `process-ready` independently of first use. Supply `open` only for a
  verified winning open term. Include subsequent partner changes.
- Record `finish-request`, `partner-upload` and `answers-ready` when the
  request goes out, each partner publishes and enough answers arrive.
- Group `first-open`, `read`, `reopen-verified` and `serve` by a unique
  `attempt`. Each completed range includes `start` from the observer's
  `performance.now()` at dispatch and the actual response `bytes`.
  Include metadata and retries. Verification carries `ok` and `sameBoot`.
  Service supplies `source` and `imageBytes`. Transfer time counts the union
  of the successful attempt's read intervals. Total storage bytes include
  failed attempts. Local reuse requires positive verification, the same boot,
  a local source and less than a full image downloaded through first service.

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
