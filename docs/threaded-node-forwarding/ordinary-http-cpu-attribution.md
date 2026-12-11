# Ordinary HTTP CPU attribution

This local diagnostic compares actual main `d1c6b74ea73214f35a547d19ac0d571e2f62e3ca`
with candidate `8cfbc9a73336f02117a8d5eb9331c2fb539045c2`. Both leave
`COWORKERD_FORWARDING_LOOPS_FOR_TEST` **unset**. It does not measure the later
receiver/lifetime corrections or justify enabling forwarding by default.

The quiet comparison reproduces additional node CPU in the default path. It
also resolves the candidate's CONTROL-local report publication/consumption
in sampled stacks. That path is an optimization candidate, but the samples do
not assign the entire CPU difference to report queues or mutex contention.

## Configuration and comparison

Linux ARM64 in a local VM; four-core quota for the node and its Worker
children, with the driver and object store outside that quota. Both node
builds use Clang 19 Release, `-O3 -DNDEBUG -g1 -fno-omit-frame-pointer`, and
kernel `25f2d07f690cd95bb4ebdbefe4d54463d5f1bbda` from the same verified
archive. Eight warm Worker definitions run on four ordinary processes.
Each window uses eight seconds of warm-up and fifteen seconds of measurement,
with persistent connections and either one or 32 clients.

The primary comparison uses two reversed-order runs per binary and client
count, eight windows total. All 471,963 measured responses and all warm-up
requests succeeded. Every window passed the external-container CPU guard;
maximum observed external usage was below 0.0001 core. No node-container
CPU throttling was recorded. The guard does not detect non-container host
work, and these short VM runs are not a multi-host confidence interval.

The following figures are means of the two individual window rates and
per-request CPU readings. They describe node CPU separately from Worker
and load-client CPU; CONTROL is identified by the node's actual main TID.

| Clients | Main requests/s | Candidate requests/s | Throughput change | Main node CPU us/request | Candidate node CPU us/request | CPU change |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2442.5 | 2362.6 | -3.27% | 193.65 | 206.00 | +6.37% |
| 32 | 5726.7 | 5197.7 | -9.24% | 158.01 | 175.23 | +10.90% |

Both orders have the same direction. The per-order CPU increases are
5.70–7.05% with one client and 9.58–12.24% with 32 clients. The corresponding
CONTROL differences are approximately 12.6 and 17.3 us/request; Worker and
client CPU per request remain close between builds.

An earlier reversed-order pass had external load declining from 1.24 cores
to nearly zero. The candidate appeared cheaper in its first order and more
expensive in its reverse order. Those windows are retained separately as
variable-load observations, not pooled into the quiet comparison.

## What the named stacks establish

All-node-thread CPU-clock sampling used 499 Hz and frame-pointer call chains,
clipped to the driver's Linux monotonic measurement interval. With the setting
unset, nearly all node CPU remains on CONTROL. Candidate stacks include:

- `ControlNativeStarts::drain()`;
- `ExecutionProgress<NativeStartReport>::publish()` and `take()`;
- `NativeStartReports::Source::outcomes()`;
- `ExecutionBudgetReturns::reserve()` / `take()`;
- `NativeExecutionTransport::openGranted()` and its report callbacks;
- allocation calls beneath the execution and report paths.

The union of report-queue-related inclusive stacks represents approximately
1.34% and 1.19% of CONTROL sample periods at one and 32 clients. Direct mutex
frames are sparse (below 0.1%). This confirms that CONTROL-local requests
still pay for the report path, but does not establish that lock contention
is the main cost. Execution-state, callback and allocation stacks overlap
with those queues; their inclusive shares cannot be added.

Both builds also spend substantial sampled CPU in common kernel paths:
`arch_counter_get_cntpct` beneath TCP sends and epoll timekeeping, wakeups,
and scheduler work. Those common VM costs must not be relabeled as the new
report mechanism's cost.

## Sampling quality and overhead

The four profiled windows have zero request failures, zero observed
node-container throttling, and negligible external-container CPU. CONTROL
has 4,362–7,451 retained samples per window. Unresolved leaf periods are
8.4–12.5%, mainly in system libraries. Every call chain contains an unresolved
libc ancestor, which is different from every leaf or product frame being
unresolved. The symbolizer reports `unwind: get_proc_name unsupported`;
that diagnostic remains a limitation, not a successful full-symbol claim.

Sampled CPU-clock periods sum to 1.10–1.13 times the corresponding `/proc`
CONTROL CPU. Therefore this report uses sampled **distributions**, not an
exact additive function-time accounting or an unexplained rescaling of
sample periods into CPU microseconds.

Compared with the two quiet unprofiled windows, one-client profiled node CPU
per request is 14.2% higher for main and 15.2% higher for the candidate.
At 32 clients, the differences are +0.3% and -1.2%, within the observed
window variability. These are same-session comparisons, not isolated
instrumentation A/B experiments. In particular, the one-client profile
cannot be treated as a zero-overhead measurement.

The next bounded optimization to evaluate is direct application of
CONTROL-owned reports while preserving the cross-owner reporting contract,
cancellation ordering, and distinct HTTP/budget lifetimes. Its actual saving
requires a separate before/after change and measurement; the current evidence
does not promise recovery of the full 6–11% node CPU difference.

## Reproduction

The adjacent [`captures.jsonl.gz`](ordinary-http-cpu-attribution/captures.jsonl.gz)
retains 32 successful windows, identities, per-thread stacks and resource
observations, plus one rejected interference window. Local image aliases and
working-tree status have been removed; repeated symbolizer warnings become
exact counts plus their original diagnostic hash. Transformations, build and
binary identities, and capture-harness hashes are recorded in
[`builds.json`](ordinary-http-cpu-attribution/builds.json).

Run `python3 docs/threaded-node-forwarding/ordinary-http-cpu-attribution/summarize.py`
to regenerate [`summary.json`](ordinary-http-cpu-attribution/summary.json).
It checks response counts, errors, connection reuse, quotas, binary identities,
and sample-period accounting. The captured harness had uncommitted setup and
interference changes; use the supplied file hashes rather than treating its
checkout commit alone as a complete harness identity.

Use `tests/cluster/measure-accepting-http.mjs` and the setup, source/SHA checks,
interference guard and profiling instructions in
[`README.accepting-perf.md`](../../tests/cluster/main-thread-profile/README.accepting-perf.md).
Build both binaries before timing. Supply their separate build records, use
`unset` on both, run baseline/candidate then candidate/baseline without perf,
and collect profiles separately. Retain failed/contaminated attempts apart
from successful windows. Never substitute candidate loops=0 for actual main.

## Separate forwarding-enabled comparison

These cells use the **same candidate**, one warm Worker and one ordinary
process, comparing explicit loops=0 with loops=1. They are separate from the
eight-Worker actual-main comparison above. Only the first unprofiled order
passed the quiet guard at both settings. The reverse order encountered
changing external load (roughly 0.12–3.95 cores), so it is retained as
variable-load evidence and not averaged with the clean order.

| Clients | Loops | Requests/s | CONTROL us/request | Node us/request |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 2382 | 200.41 | 200.69 |
| 1 | 1 | 1932 | 129.73 | 346.75 |
| 32 | 0 | 5522 | 157.14 | 157.38 |
| 32 | 1 | 5948 | 67.97 | 187.33 |

In that single clean order, one accepting loop lowers CONTROL CPU but raises
total node CPU/request by about 73% with one client and 19% with 32 clients.
Other node threads add approximately 217 and 119 us/request respectively,
while CONTROL saves about 71 and 89 us/request. Throughput falls about 19%
at one client and rises about 8% at 32. A single uncontaminated order is not
a stable scaling estimate; no loops=2/4 conclusion is made here.

The independent sampled windows pass the external-container guard. They
resolve `cow-ingress-0` as the accepting thread, including
`AcceptingIngressAttempt::open()`, `AcceptingIngressTransport::openAttempt()`
and `IngressExecutionHttp` work. CONTROL continues to run preparation,
descriptor construction, `IngressExecutionControl` callbacks and
`ControlNativeStarts::drain()`. This establishes where the work executes;
it does not isolate serialization, allocation, copies and wakeups into
additive costs.

At 32 clients, approximately 7.7% of CONTROL sample periods contain a
mutex/futex frame. Some such stacks run through `operator new` during root
allocation, while others occur during teardown on the accepting thread.
This is not evidence that the report-queue mutex alone explains the increase.
CONTROL unresolved leaf periods reach 24.2% in that window (accepting-thread
leaf uncertainty is 9.5%); exact library/lock attribution remains incomplete.
At one client, profiled node CPU/request is approximately 19% higher than
the clean unprofiled loops=1 cell. At 32 it is approximately 6% lower, which
is another reason not to claim a constant profiler overhead or derive a
precise total regression from sampled windows.

All completed windows have zero request failures and no recorded
node-container CPU throttling. One strict-mode forwarding attempt was
rejected for interference, and an optional setup was stopped before timing
to prioritize the repeated default-path comparison. Neither counts as a
successful observation. This work diagnoses CPU; it does not replace the
candidate's independent functional acceptance or enable its default.
