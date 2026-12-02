# Direct scheduler evidence: overlap is lost

The first part of the requested scheduler observation is confirmed. At c32, the parent with one serving copy runs the node main thread and copy thread concurrently for **71.995%** of the measured interval. The original after pair overlaps for **3.527%**. This is measured from actual scheduler switch intervals, not inferred from CPU percentages. It does not yet identify what makes the threads alternate.

## Pair and protocol

Parent base product `683f1a2007d47c863fd041b76d45251f39ad267d`, evidence source `1e6d54852fa177079acdb7c9ad6a3bb9979130d6`, kernel `abdcb25860244b46c93becee2041e96b2372af39`. Node SHA-256 `7204b4220586ed21c27a5cb84a45b750256808d246f26f2b85bf31619db129c0`; child `f6acf84dd03db70ab6dd82f102d1b387b6525443b9f4ecb9c9863e303488ac04`. The previously declared capacity700 evidence control holds at most one serving copy; the OS still supplies six CPUs.

After product `453a78e3419a1fe53798dc4be6251e869383a1b3`, locally rebuilt unmodified node `933532704e1446ea418299bea293adc38f15d3169e389795b5b45dc29de59126`, kernel `a191065a2ea566437010612732a1acac3e59219b`, child `4a6c59374cae622464d35bf52de2e12c75a669bf8d898eb23be04b8fe02adb44`. Free production growth remains unchanged; one copy is observed. **No pipelining modification** and no diagnostic kernel/path/wire instrumentation in this capture.

C32, two seconds warmup and two seconds measurement per side, the same complete13-byte response and routing/identity/count guards. Both windows pass, including one-copy start-count guards and zero internal-probe subtraction. Full endpoint states and manifests remain included. This is a traced diagnostic comparison, not another ABBA or a replacement for the existing untraced rate estimates.

System-wide sched_switch/wakeup/fork use CLOCK_MONOTONIC; target-process raw syscall streams are separate. Recorders run on CPUs6–9 and workloads on0–5. Both raw perf streams write into the recorder's tmpfs and are exported only after both recorders stop naturally with exit0. Host↔container namespace thread maps identify the measured busiest copy. Endpoint counts are taken immediately at client completion, before waiting for recorder shutdown.

## Actual on-CPU intervals

| Observation | Parent, one copy | After |
|---|---:|---:|
| Measured complete calls | 12,986 | 8,225 |
| Measured interval | 2.002916417 s | 2.006184751 s |
| Node main on CPU | 81.7443% | 55.4473% |
| Copy thread on CPU | 90.1575% | 46.3979% |
| Both on CPU | **71.9949%** | **3.5272%** |
| At least one on CPU | 99.9069% | 98.3180% |
| Neither on CPU | 0.0931% | 1.6820% |

Each percentage uses the whole measured interval as denominator. The sum of the two on-CPU times may exceed100%. Each thread's intervals are non-overlapping with itself, with migrations checked against CPU identity. All VM CPU switch chains are continuous throughout the entire accepted scheduler capture, not just the measured slice. Both scheduler binaries have **zero duplicate samples, zero lost records and zero switch discontinuities**. The after threads do run on several CPUs; this is not evidence that both were pinned to one CPU.

![Actual on-CPU intervals](raw/scheduler-overlap-4/on-cpu-timeline.png)

The displayed50 ms slice starts exactly one second after each measurement start. The percentages come from the full intervals, not the displayed slice.

## What is still unproved

This confirms the overlap observation, not its mechanism. It does not establish a writer lock, credit wait, batching policy, scheduler affinity or CPU shortage as the cause.

The next capture adds sched_waking. sched_wakeup can execute in the target CPU's idle context after a remote wake-list handoff; its current task is not necessarily the initiating waker. Therefore the many idle-context wakeup events here are **not** presented as proof of who initiated the wake. The follow-up will retain waking→activation→running and join actual call/header identities and socket write boundaries to each activation episode. Exact outstanding-call counts and per-wake application batches need that separately labeled stage/wire capture.

The candidate syscall stream passes duplicate/lost checks. The parent's syscall stream contains one duplicated close return on the child main thread at monotonic688909409160804 ns, more than six seconds after the measured interval ends at688902935552426 ns. It is retained and **not accepted as an entirely clean syscall capture**; this report's overlap conclusion uses only the independently validated scheduler streams. No duplicate has been removed. No syscall-based causal claim is made here.

## Failed captures and recorder validation

Attempts1–3 remain invalid. Attempt1 failed its normal-exit guard because perf propagated the interrupted sleep workload's signal; the no-workload SIGINT self-test also returned a signal status. Bounded natural completion fixed that. Attempt2 sampled the endpoint after waiting for the recorder, allowing ordinary idle retirement before the one-copy check. Taking the endpoint immediately at client completion fixed the fixture order. Attempt3 passed workload guards but failed raw scheduler continuity due to two byte-identical raw switch samples, one inside measurement; it is not used.

A separate two-second storage preflight found3,162 samples when recording to VM tmpfs versus461,654 when recording to the host bind mount. Recording output itself was adding substantial scheduling activity. This motivated tmpfs recording before attempt4; it does not retroactively validate old captures or prove the origin of every duplicate.

The initial binary integrity parser assumed PERF_SAMPLE_IDENTIFIER layout for both files. The syscall file instead declares PERF_SAMPLE_ID at a different position. The corrected parser reads the declared sample_type from the file's event attributes, preserving the false-positive first parser output locally. Scheduler files use the original IDENTIFIER layout, so their duplicate/continuity results are unchanged by that parser correction.

## Recalculation and provenance

`raw/scheduler-overlap-4/scheduler-summary.json` has exact integer window bounds and thread identities. Each trial's `selected-target-switches.jsonl.gz` includes **every** switch involving either target thread across the entire capture, with original line numbers. `publication-selection.json` gives the full source text hashes and selection rule. There is no sample normalization or deduplication. A second reconstruction using only these selected target transitions exactly matches every interval from the full per-CPU reconstruction. `on-cpu-intervals.json.gz` and `on-cpu-with-cpu.json.gz` retain all measured intervals and CPU assignments. Their intersections reproduce the table.

Full VM perf originals and full scheduler text are retained locally and inventoried by SHA-256 and size in `metadata/scheduler-raw-inventory.json`; unrelated VM process activity is not published. Selected evidence is sufficient to recompute the reported target intervals. Raw integrity reports, recorder stderr, commands, source helpers, protocols, endpoint states and all failed phase logs are included. The failed parent syscall component is explicitly separate from the accepted scheduler component. No production change has been made.
