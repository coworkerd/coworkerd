# Checking owner history

Run the independent checks from the repository root with a current Node.js 22
release that includes `node:sqlite`.

```sh
node --test tests/cluster/faults/owner-*.test.mjs
```

The client ledger records an outcome per database and request number. Each
confirmed row must survive. A refusal alone cannot introduce a row. An
uncertain request may be present or absent. A retry must preserve its value
and produce at most one row. Apply the rule separately to each facet.

The model enumerates two writes, a takeover and an outstanding create or
delete. It compares the selected files, pages and checksums with the expected
prefix at each step. Separate checks exercise the flush and vote order,
confirmation by upload, replacement before deletion, the partner journal
format and a SQLite reader pinned across two commits.

## Running the cluster cases

Follow the [cluster setup](../README.md#requirements-and-commands) through the
daemon build. Each command uses a fresh project and its own bucket.

```sh
node tests/cluster/run.mjs "$kernel" owner-boundaries
cmake --build build --target coworkerd-data-ox-keys
node tests/cluster/faults/owner-late-live.mjs "$kernel"
```

The single-node case is part of the normal suite. The four-node case runs
explicitly and needs the native key parser on the test host. It looks for
`coworkerd-data-ox-keys` in `COWORKERD_CLUSTER_BIN_DIR` or, by default, `build`.

Both cases write two numbered rows. The first reply reaches the caller.
A proxy observes the second success, then closes the connection without
returning it. The [shared barriers](README.md) keep this observation separate
from the caller's connection reset.

- **owner-boundaries** pauses before forwarding the conditional small-log
  create. After storage accepts it, the case kills the owner with the response
  still held. It replays the listed LTX, opens the recovered pages in SQLite,
  checks a routed read after restart and retries the uncertain write.
- **owner-late** checks the retained records on three partners. At least two
  must contain both positions. It holds the owner's conditional create and
  one partner's create across takeover. The fixture stages a snapshot from
  the captured whole-database LTX and completes it after the successor opens.
  A fresh process must fetch the snapshot. Both delayed creates must lose
  the conditional write. The old owner must refuse the third request before
  dispatch when it resumes. The case checks the selected pages and SQL rows
  against the journal and the independent client ledger.

The journal read shows which copies survived at inspection time. Timing
individual flushes and acknowledgements requires events inside the writers.
The multipart operation exercises the reader. The fixture supplies the upload
and completion, so this case cannot establish when the daemon takes a snapshot
or prunes a log.
