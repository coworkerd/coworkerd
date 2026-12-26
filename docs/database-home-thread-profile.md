# Warm database home-thread CPU

A constant reply through a warm tenant Durable Object already cost **448 µs** of home-thread CPU. That is **61%** of the **731 µs** full read in matched unsampled fixture windows. Running the same lookup through the fixed handler cost **464 µs**. In the production D1 read's frame-pointer windows, recognizable SQLite engine work was **30.2 of 974.8 µs** per reply, or **3.1%**. The warm database home spends most of its CPU servicing the object call and preparing the result. Cheaper shared dispatch and transport would benefit other Durable Objects as well. The fixture and production figures describe separate windows. [#195](https://github.com/coworkerd/coworkerd/issues/195) · [Hosted run](https://github.com/coworkerd/coworkerd/actions/runs/46213366631)

The unsampled production path used **958 µs** per validated one-row primary-key read and **1,102 µs** per confirmed one-row insert. These are scheduled CPU costs on this runner. The end-to-end reply rates and the unsampled fixture controls are below.

## Machine and denominator

GitHub Actions instance **1000003179** (`runnervm0j63q`) was a standard `ubuntu-24.04` x86-64 VM with four vCPUs on an AMD EPYC 9V45, 16,760,320,000 bytes of RAM, Linux `7.0.0-1020-azure`, ext4, and runner image `20261122.23.1`. Docker was 28.0.4 and perf was 7.0.14. The Release node and the same published kernel ran both clusters in one job, serially, with builds and downloads outside the timed windows. Both used one node, one ordinary child, one durable child, a 16-home limit, a 64-event/1 MiB mailbox, root and nested limits of 512 and 1,024, and a per-process in-flight limit of 512. The node and client had no cgroup CPU quota. [Runner record](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/database-home-thread-profile/runner.txt) · [Published kernel](https://github.com/coworkerd/coworkerd/releases/tag/kernel-v1.20261114.1-74e5fd2112ec-run-46151891893-1)

The product source is `254b3724de923f4c7a76978e4baabbebdc08f945`. Measurement checkout `5c2e0951e6279e88941ffd9d360f28f4fbb9e28d` adds only test fixtures, collection code, and the hosted workflow. The workerd pin is `0066610062c54d89c5cc4166665039fcb999c6e0`, the x86-64 archive SHA-256 is `682c150fe4d7019caef236dadc798a7f7b01d18d73ef896b66e4826ce0b46cf6`, and the checked `coworkerd-threaded` executable SHA-256 is `b5c7801bc7cecf4abdb45dfc4b610a770f8ab55b16aff8e26e93dd79585060bd`. Both window files record the binaries and runtime inputs. [Experiment diff](https://github.com/coworkerd/coworkerd/compare/254b3724de923f4c7a76978e4baabbebdc08f945...5c2e0951e6279e88941ffd9d360f28f4fbb9e28d) · [Platform windows](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/database-home-thread-profile/platform.jsonl) · [Fixture windows](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/database-home-thread-profile/fixture.jsonl)

The read selects `value` from one warmed row by its integer primary key and returns `[{"value":1}]`. The insert adds one distinct ID and returns `1` after local WAL confirmation with zero remote peers. The platform runs the unmodified built-in `SqlDatabase` via the D1 binding. The fixture runs the same SQL and outer HTTP request shape through the tenant Durable Object used in #151, with the class adapted to the public SQLite API. Each window uses #151's 16 persistent HTTP/1.1 lanes, 1.5 s warm-up, a 6 s interval plus the final replies, and HTTP status and complete body validation. Each cell has three unsampled windows and three sampled windows. Request order and whether sampling ran first were varied within the job. [#116 measurement definition and #151 pairs](node-main-thread-profile.md) · [Benchmark driver](https://github.com/coworkerd/coworkerd/blob/5c2e0951e6279e88941ffd9d360f28f4fbb9e28d/tests/cluster/database-home-benchmark.mjs)

One new `cwkd-home` appeared when the target database was seeded. The driver checked its container TID, host TID and task birth time. It sampled only that task, using host TID **9676** for the platform and **18350** for the fixture, and verified that the same task remained in place through the last window. CPU per reply is scheduled task time from the change in `/proc/<pid>/task/<tid>/schedstat` divided by all validated replies in the same windows. The `/proc` tick measure used by #151 was collected in parallel. The client waits for the final replies before closing the CPU window. Across all 36 windows, **140,196** timed replies passed, with zero warm-up or timed failures. All **17,398** platform inserts and **27,938** fixture inserts including warm-up matched queryable row counts and exactly one new local confirmation each. The node reported zero failed or outstanding confirmations. [Collection code](https://github.com/coworkerd/coworkerd/blob/5c2e0951e6279e88941ffd9d360f28f4fbb9e28d/tests/cluster/home-thread-profile/capture.mjs) · [Window and confirmation records](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/database-home-thread-profile/platform.jsonl)

## Unsampled CPU and the isolated reference

| Warm path | Validated replies | Home CPU µs/reply | Range across windows µs/reply | Median replies/s |
| --- | ---: | ---: | ---: | ---: |
| Platform D1 read | 8,766 | 957.6 | 941.8–990.1 | 494 |
| Platform D1 confirmed insert | 7,114 | 1,101.6 | 1,074.1–1,142.0 | 398 |
| #151 fixture read | 13,023 | 731.1 | 701.2–776.0 | 736 |
| #151 fixture confirmed insert | 11,136 | 895.1 | 851.4–983.7 | 620 |
| Fixed read on the same fixture home | 15,407 | 464.1 | 440.5–517.9 | 905 |
| Constant reply on the same fixture home | 14,940 | 447.9 | 430.2–457.7 | 833 |

The fixed handler receives a GET through the same tenant Worker binding for object name `db`, uses the same home and object SQLite database, executes the exact fixed primary-key query, drains the cursor, and constructs the same reply. It has no statement or tenant selector in the request. The node still resolves the binding, checks the object's identity, admits the event, and enters the tenant's isolate and private object storage. In the isolation check, two tenants in the same child each deployed Worker `traffic` with object name `db`. Their separate homes and SQLite contents returned **1** and **73** through both the full and fixed handlers. The benchmark's fixed handler covers this read-only case. General D1 must also preserve SQL deadlines, transaction and pending-write behavior, response budgets, metadata and error handling. [Reference handler](https://github.com/coworkerd/coworkerd/blob/5c2e0951e6279e88941ffd9d360f28f4fbb9e28d/tests/cluster/database-home-worker.js) · [Isolation record](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/database-home-thread-profile/fixture.jsonl)

The full fixture read used **267.0 µs** more than the fixed read, with round differences of **258.1, 278.2 and 256.9 µs**. The difference includes the SQL HTTP envelope, generic platform class work, transaction and metadata handling, and the transports' response to a different request shape. The fixed read used **16.2 µs** more than the constant control in the pooled direct windows. The round differences were **60.8, −17.2 and 14.1 µs**, so that subtraction is a scale estimate for the lookup plus cursor and row construction. Recognizable fixed-read frame-pointer stacks assign **7.4 µs** to the SQLite engine and **16.3 µs** to the binding and cursor. The constant control shows roughly **448 µs** of measured home work even for an already known answer. [Fixture windows and controls](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/database-home-thread-profile/fixture.jsonl)

The historical #151 figures of **631 and 723 µs** were the medians for the busiest durable-child thread on a different runner, product revision and published kernel. The equivalent fixture here is **731 and 895 µs**. The production path and the fixture also differ in their binding, use of the internal SQL API and runtime safeguards. They ran in separate clusters in the same job. The full product-to-fixture difference cannot be assigned to any one of those changes. The home used 45–48% of a core for the unsampled platform read and 43–44% for insert at these rates. Dividing one CPU-second by the measured demand gives about 1,044 reads or 908 inserts per home CPU-second if costs stayed constant. This is a CPU budget calculation. The measured end-to-end rates are in the table. [Historical windows](https://github.com/coworkerd/coworkerd/tree/v0.7.3/docs/node-main-thread-profile/dispatch-cpu) · [#95 measurement context](https://github.com/coworkerd/coworkerd/issues/95)

## Where the home spends CPU

The table uses the two 499 Hz frame-pointer windows per path. Each in-window `cpu-clock` sample belongs to the innermost recognizable stage. Generic Cap’n Proto, HTTP framing, and allocator stacks with no more specific caller are accounted for separately. Each window's stage from perf is scaled by that window's independently measured scheduled CPU. The scaled times are summed and divided by the validated replies in those same windows. The figures below are µs per reply. Display rounding can affect the sum. [Stack classifier](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/database-home-thread-profile/summarize.py)

| Stage | Read | Confirmed insert |
| --- | ---: | ---: |
| Descriptor decoding | 51.7 | 39.0 |
| Home dispatch and admission | 65.5 | 80.6 |
| SQL request decode | 22.9 | 20.4 |
| Isolate entry and JS execution | 184.1 | 188.2 |
| SQL binding, cursor and metadata | 33.3 | 64.9 |
| SQLite engine | 30.2 | 33.5 |
| Result construction and encoding | 10.4 | 8.5 |
| Transaction, WAL publication and output gate | 19.1 | 22.0 |
| CPU and memory limits, metering and tracing | 95.0 | 115.7 |
| Response relay | 20.1 | 15.3 |
| Shared transport | 196.9 | 221.3 |
| V8 GC | 6.6 | 16.5 |
| Allocation without a named stage | 4.2 | 6.8 |
| Other resolved CPU | 214.6 | 238.3 |
| Unresolved sampled instruction | 20.5 | 22.0 |
| **Scheduled total** | **974.8** | **1,092.9** |

Descriptor decoding includes the runtime's Cap’n Proto JSON descriptor parser. Admission covers the durable ticket, warm lookup, and event preparation. SQL request decode covers URL and body decoding visible in native stacks. Isolate entry and JS includes V8 and workerd execution plumbing and mixed JS samples. The stack capture does not identify JS methods well enough to put a separate time on `SqlDatabase.runStatement()` or individual result-budget operations. SQLite engine includes the requested statement, the platform's metadata queries, and any transaction-engine work visible under engine frames. The binding row covers named native statement/cursor glue and metadata. The output-gate row covers identifiable home-side CPU, including transaction work and WAL publication. Time awaiting confirmation and the CPU of the node's WAL log thread fall outside this home-thread budget. [Platform database class](../runtime/sql-database.js) · [Pinned durable dispatch](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/threaded/threaded-server.c%2B%2B#L7998) · [Home WAL channel](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/server/factory/coworkerd-threaded-wal.c%2B%2B#L420)

### What makes up the two largest rows

Shared transport and other resolved CPU account for **411.5 µs**, or **42%**, of the production read's home CPU. The tables below split those existing rows using the same two frame-pointer windows per path. The denominators are **5,849** production reads, **4,798** confirmed production inserts, and **10,328** constant fixture replies. The constant column is from its sampled total of **436.0 µs/reply**. The **448 µs** opening baseline comes from its three unsampled windows. Each sample stays in its original stage and goes to one callsite group within that stage. Each window uses the same scheduled-CPU scale factor as the stage table. The columns report **µs per validated reply**. Rounding can move the displayed sums by 0.1 µs. [Per-window callsite periods and estimator](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/database-home-thread-profile/summarize.py)

| Shared transport callsite group | Production read | Confirmed insert | Constant object reply |
| --- | ---: | ---: | ---: |
| RPC dispatch and capability lifetime (`messageLoop`, `LocalClient::callInternal`) | 65.9 | 74.6 | 36.5 |
| Socket writes and outgoing framing (`writeMessages`, `AsyncStreamFd::write`) | 54.1 | 73.3 | 34.4 |
| Socket reads and incoming framing (`tryReadWithFds`, `tryReadMessageImpl`) | 32.9 | 38.2 | 21.1 |
| HTTP adapter, headers and byte streams (`CapnpToKjHttpServiceAdapter::request`) | 17.7 | 12.7 | 8.0 |
| Message storage and access (`BuilderArena::allocate`, `PointerReader::getStruct`) | 13.2 | 13.1 | 3.1 |
| Remaining shared transport | 13.2 | 9.3 | 6.1 |
| **Stage total** | **196.9** | **221.3** | **109.1** |

The largest recognizable RPC contributors include `RpcConnectionState::messageLoop` (**12.1 µs/read**) and calls through `LocalClient::callInternal`. The write stacks lead from Cap’n Proto framing into KJ's vectored `AsyncStreamFd::write` and Linux `writev`; that KJ write callsite alone accounts for **37.8 µs/read** within the row. In the two read windows the send and receive groups were **50.7–57.6 µs** and **27.0–39.1 µs**, respectively. These are sampled costs associated with the callsites. The stacks do not provide messages, syscalls, or bytes per reply. [Raw frame-pointer stacks](https://github.com/coworkerd/coworkerd/actions/runs/46213366631/artifacts/15290803542)

| Other resolved CPU callsite group | Production read | Confirmed insert | Constant object reply |
| --- | ---: | ---: | ---: |
| FD read continuations (`AsyncStreamFd::tryReadInternal`) | 45.8 | 49.2 | 19.1 |
| Stack unwinding (`getEncodedP`, `parseFDEInstructions`, `_Unwind_Find_FDE`) | 38.8 | 35.6 | 34.9 |
| Event-loop polling and wake-up (`EventLoop::wait`, `UnixEventPort::wait`) | 38.5 | 52.1 | 5.9 |
| KJ promise scheduling (`ChainPromiseNode::fire`, `TransformPromiseNodeBase::get`) | 21.5 | 11.0 | 8.8 |
| Home-session socket setup and teardown (`wrapSocketFd`, `AsyncStreamFd::~AsyncStreamFd`) | 12.5 | 15.3 | 12.3 |
| Other kernel work (including `_raw_spin_unlock_irq`) | 4.9 | 12.7 | 2.1 |
| Remaining resolved CPU | 52.7 | 62.3 | 27.7 |
| **Stage total** | **214.6** | **238.3** | **110.9** |

The FD-read group includes stacks through `unix_stream_read_generic`. The available continuation frames cannot identify the descriptor or its exact request direction. The event-loop group includes `epoll_wait` and `finish_task_switch` beneath KJ's wait loop. It accounts for scheduled CPU in that path. Socket setup and teardown require both a socket wrapper frame and a `startDurableSession` frame. The read shows **42.0–49.4 µs** for FD read continuations and **36.5–40.6 µs** for event-loop polling across its two windows. [Home session socket lifetime](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/threaded/threaded-server.c%2B%2B#L3823) · [Home loop](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/threaded/threaded-server.c%2B%2B#L4646)

Most unwind samples stop in the unwinder. A few other stacks reach `kj::Exception::extendTrace` through `AsyncStreamFd::writeInternal` or `TwoPartyVatNetwork::OutgoingMessageImpl::send`. Those stacks establish that exception tracing occurs in the transport. The initiating cause and avoidable fraction of the **38.8 µs/read** unwind group remain unknown. Unwinding also costs **34.9 µs** for a constant reply in the sampled fixture. [Raw frame-pointer stacks](https://github.com/coworkerd/coworkerd/actions/runs/46213366631/artifacts/15290803542)

### Sampling and the remainder

| Platform path | FP samples | Samples with a named runtime frame | Raw period µs/reply | Scheduled CPU µs/reply | Tick CPU µs/reply |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read | 2,812 | 2,756 | 963.5 | 974.8 | 972.8 |
| Confirmed insert | 2,578 | 2,533 | 1,076.8 | 1,092.9 | 1,096.3 |

Each FP window's raw periods accounted for **98.47–99.54%** of home CPU across the six paths. The scheduled-CPU reads bracketed each timed interval by less than 0.5 ms total. The two platform FP rounds differed from their corresponding unsampled rounds by **−9 to +25 µs** for read and **+3 to +17 µs** for insert. The disagreement includes workload drift and sampling effects. The round-2 DWARF windows captured CPU periods, but yielded **zero** samples with a named runtime frame. Their application-stage coverage is unusable. They remain in the raw evidence as a measurement control. For scale, the two platform read windows assign 46–57 µs to descriptor decoding and 30 µs each to SQLite. The corresponding insert ranges are 33–45 µs and 32–35 µs. These spreads describe repeatability across two sampled windows. Frame truncation, sampling variation, and treating a matching caller as a phase can also move CPU between rows. [Raw stacks](https://github.com/coworkerd/coworkerd/actions/runs/46213366631/artifacts/15290803542)

The three original residual rows sum to roughly **239 µs** per platform read and **267 µs** per insert. Linux instructions account for **92 and 118 µs** within those rows. That is a view by sampled instruction location and overlaps the callsite breakdown above. Within other resolved CPU, **52.7 µs/read** and **62.3 µs/insert** still lack a more specific callsite. The largest leaf within the read remainder is a generic `kj::_::waitImpl` continuation, about **4.2 µs**. Another **20.5 and 22.0 µs** have an unresolved sampled instruction in the main stage table. [Residual by sampled shared object](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/database-home-thread-profile/summarize.py)

## Follow-up plan

### Within the existing request path

Start with the shared object path. Repeat the full read, confirmed insert and constant object call on a single hosted runner for each candidate. Keep load, reply validation, home TID selection and window boundaries paired. The target ranges below are hypotheses for those measurements. Their potential savings overlap.

1. **Measure avoidable work in the current RPC and FD paths.** Start at `writeMessages`, `tryReadWithFds`, and the home event loop. Count messages, `read`/`writev` calls, and wakeups per reply to find small writes and early wakeups that could be coalesced within the existing session. The named send/receive groups alone cost **87.0 µs/read**. A **10–20 µs/reply** target is worth testing if the counters show redundant work. Preserve RPC ordering, cancellation, output gating and tail latency. Separately tag the exception and disconnect causes at the session and transport boundaries to see whether a routine close can avoid trace construction. Set a savings target for that only after a callsite-resolved measurement.
2. **Reduce descriptor decoding work after admission.** Start with the warm session's full JSON decode. Retain the validated route, tenant, version, epoch and lease checks and reuse already decoded fields where they have the same lifetime and authority. Measure how much of the currently identified **52 µs/read and 39 µs/insert** is avoidable. An initial target is **10–20 µs/reply** if reuse or cheaper decode removes part of that stage. Verify descriptor mismatch, expiry and rollover refusals and both benchmark reply counts. [Warm session descriptor decode](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/threaded/threaded-server.c%2B%2B#L7998)
3. **Reduce CPU-limit bookkeeping for short continuation segments.** The identified category uses **95 µs/read and 116 µs/insert**. Some stacks go from the durable promise hook to `CLOCK_THREAD_CPUTIME_ID` or to a futex wake through the watchdog. Measure whether fewer watchdog wake-ups are possible when the effective next deadline is unchanged, keeping per-event charge boundaries and prompt interrupts. A first target is **10–25 µs/reply** if this removes 10–20% of the category. Compare overlapping continuations, starvation at the CPU limit, disconnects, memory failures and insert gating before seeking a gain. [Promise hooks](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/threaded/threaded-server.c%2B%2B#L1417) · [Event CPU accounting](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/threaded/threaded-server.c%2B%2B#L1714)
4. **Reduce redundant result preparation in `SqlDatabase`.** Start with repeated byte-count and serialization of the same result material and only compute metadata where its value is known to remain identical. Preserve the response formats, UTF-8 byte limits, batch rollback, SQL limit errors and write-confirmation behavior. An initial target is **5–10 µs/reply**, on the scale of the visible **9–10 µs** result-encoding row. The additional SQL adapter and JS costs are a reason to test this, and their full savings are unknown. [Result budgets and metadata](../runtime/sql-database.js)

### Changes to the request or storage architecture

1. **Amortize transport and RPC lifetime across warm object calls.** The current home opens a two-party server and wraps a socket for each durable session. RPC dispatch and capability lifetime already cost **36.5 µs** for a constant reply, and socket setup and teardown another **12.3 µs** in the same sampled fixture. Prototype a reusable transport to test which costs survive while each event keeps its own admission, authority, cancellation, ordering and output gate. Measure the constant object reply first to isolate savings that would apply beyond D1. [Home session socket lifetime](https://github.com/coworkerd/workerd/blob/0066610062c54d89c5cc4166665039fcb999c6e0/src/workerd/threaded/threaded-server.c%2B%2B#L3823)
2. **Use a typed database event and reply for the generic bridge.** A prototype could keep resolution and authorization at the tenant binding, send a statement and parameters to the admitted database home, and return a typed result after the same gate. The fixed control removed **267 µs** of home CPU by changing several parts of the call together, with about **448 µs** still used for a constant reply. Use the callsite tables to identify the framing and RPC work that an alternative bridge could remove. An initial prototype target is **50–100 µs/reply** of home CPU, roughly a quarter to a half of the current D1 shared-transport cost. Test separately from session reuse and SQL handler changes because the savings can overlap. Keep the caller's lease, identity and epoch fencing, the isolate or equivalent SQL limits and authorization, result and error semantics, the single writer and durability-before-reply. Cover cancellation, stale routing, cross-tenant binding use, and confirmation and replay before promoting any design. [Isolation model](process-isolation.md) · [Database ownership and dispatch](../node/main.c++)
3. **Use several homes for reads only if the single home is still the measured limiter.** A multi-home read design needs a snapshot or replica consistency contract, including read-after-write and failover. Writes still need an ordered owner and confirmation. This experiment provides no measured replica throughput or estimated tail cost. First establish a home-saturated baseline and a consistency workload. [Database lifecycle](guide/databases.md)

These proposals reuse #95's CPU-per-validated-reply definition. The measured thread and the scope of this plan are the database home. A change in the forwarding strategy can change the end-to-end bottleneck while leaving the home budget intact. [#95](https://github.com/coworkerd/coworkerd/issues/95)

## Recompute

The Actions artifact includes two window files, 18 gzip-compressed text dumps from `perf script`, and the runner and binary records. The windows and runner record at `v0.7.3` are byte-for-byte copies from the artifact. The raw `perf.data` intermediates were removed by the collector. All in-window samples, period lengths, TIDs, and decoded stacks used by this analysis are retained. Run these commands from the root of a `v0.7.3` checkout.

```sh
report=$PWD
evidence=$(mktemp -d)
gh api repos/coworkerd/coworkerd/actions/artifacts/15290803542/zip > "$evidence/input.zip"
printf '%s  %s\n' f9298a8d0fc76c89188546119f4d18bae2088894d9c12abbfeae9517cc20b1a8 \
  "$evidence/input.zip" | sha256sum -c -
unzip -q "$evidence/input.zip" -d "$evidence/raw"
(cd "$evidence/raw" && sha256sum -c "$report/docs/database-home-thread-profile/artifact-files.sha256")
python3 docs/database-home-thread-profile/summarize.py "$evidence/raw" > "$evidence/summary.json"
```

The analyzer validates the confirmation and reply counts, paired settings, home identity, fresh-connection counts, and isolation record. It retains the stage periods and residual breakdown for every sampled window. Read `platform.summary.*.direct` for unsampled totals, `platform.summary.*.fp` for the production budget, and `fixture.summary` for the matched reference. The FP summaries' `stageDetails` contain the pooled estimates and each round's µs per reply. The FP captures' `stageDetails` contain raw sample counts, periods, and the highest-period matching stack symbols for each group. To repeat collection on a quiet Ubuntu 24.04 x86-64 machine, fetch measurement checkout `5c2e0951e6279e88941ffd9d360f28f4fbb9e28d` from `codex/195-home-profile-measure` and run the build and measurement steps in order. [Hosted workflow and exact commands](https://github.com/coworkerd/coworkerd/blob/5c2e0951e6279e88941ffd9d360f28f4fbb9e28d/.github/workflows/home-thread-profile-measure.yml) · [Artifact file hashes](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/database-home-thread-profile/artifact-files.sha256)
