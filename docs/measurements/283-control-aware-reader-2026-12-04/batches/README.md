# Message batching and copy-start diagnostic

This is a separate instrumented c32 observation, not a throughput comparison or a replacement for the accepted uninstrumented ABBA. Product source is `1e4192a4a6adf4faaa4d86cd3afb5f6de197c701` on both sides. Kernel bases are `0b9168328bd9c53188db47ae67a9c31ee020d718` and `119a31de0d1b964fc09e3039780613a5bfd54da9`; the exact additional diagnostic patches, header, source trees and resulting binary hashes are included. Both use freely growing copies and unchanged growth thresholds. The node is unchanged.

The child wrapper records only message discriminant/question identity, batch boundaries and monotonic timestamps, not payloads. Read records occur at delivery to RPC (after the candidate boundary); writes mean one `MessageStream::writeMessage(s)` invocation, not one syscall, packet, application response, or physical peer delivery. `Call=2` and `Return=3` are the Cap'n Proto RPC discriminants. An HTTP application call uses multiple RPC Calls. Statistics are not interchangeable with HTTP counts.

The two-second measured windows follow two seconds of warmup. Scheduler events are recorded on CPUs 0–9; workload uses 0–5 and observer 6–9. Each thread's counted record prefix has exact length, consecutive sequence numbers, monotonic timestamps and no overflow. Both raw scheduler recordings have zero duplicates/lost records/discontinuities. A previous capture had one duplicate syscall record and remains invalid in `invalid-first-capture.json`; none of its measurements are used here. This capture explicitly omits syscalls, which are unnecessary for the message/scheduler join.

## Results

| Measured statistic | Baseline | Candidate |
| --- | ---: | ---: |
| Copy threads receiving RPC Calls in the window | 1 | 2 |
| Mean Calls per complete activation, including empty activations | 26.9446 | 30.1641 |
| Mean Calls per nonempty complete activation | 27.0836 | 34.8906 |
| Mean RPC Returns per completed stream write | 46.9892 | 0.9890 |
| Mean all RPC messages per completed stream write | 250.3584 | 5.2006 |
| Complete stream writes | 558 | 44,785 |

Candidate means combine both copies by summing numerators and denominators. Per-thread medians/p99s and counts are in `batch-summary.json`. An activation starts at schedule-in and ends at the next blocking schedule-out; preemption does not end it. Only activations entirely inside the measured window count. A write counts only if both its start and completion are in that window, and its recorded message count must match its start record. Thus window-edge partial writes are deliberately excluded.

The candidate's second copy is created at monotonic `795872453883679 ns`, **666.962958 ms after warmup begins**, from the scheduler's `sched_process_fork` record. It first receives an RPC Call at `795872454226971 ns`, **667.306250 ms after warmup begins** (0.343292 ms after creation). Both copies already exist before measurement. The first copy on each side predates scheduler collection; its first recorded Call is not misreported as creation. Namespace identities and exact windows are included. Threads with only pre-window records are retained in the evidence but do not enter measured statistics; any measured thread without an identity mapping fails analysis.

## Interpretation and limits

The changed reader no longer accumulates tens of Returns in each stream write in this diagnostic. It yields to writes much more often, while the scheduler shows **more**, not fewer, Calls per nonempty activation. Therefore the result does not support a simplistic explanation that throughput rises because every OS wake handles fewer Calls. Combined with the separate uninstrumented node/copy overlap result (3.382% to 40.257%), it supports earlier write progress and less alternating node/child work. The freely growing candidate also starts a second copy during warmup, so growth contributes to the observed execution arrangement.

These observations distinguish message batching, scheduler activation and copy growth. They do not assign an additive percentage of throughput gain to each: overlap and growth interact, and the diagnostic wrapper adds a marker check syscall, clock reads, memory writes and promise continuations. Its rates are not production performance evidence. The published uninstrumented ABBA remains the rate evidence; no counterfactual fixed-copy effect is inferred from these two captures. Prior fixed-copy experiments on earlier reader variants cannot be transferred to this exact candidate.

## Recompute

Run `python3 analyze.py .` from this directory. It reads compressed complete counted message prefixes and scheduler text, verifies message integrity, namespace mappings and the saved raw scheduler integrity verdicts, and regenerates `batch-summary.json`. `check-perf-records.py` is the raw-record checker used before analysis; `original-hashes.json` identifies the retained original raw recordings. Re-running raw integrity checks needs those original `.data` files; the decoded text is supplied here in full for the independently recomputable joins. Paths in text have been redacted to `LOCAL_ROOT/`. The compressed binary prefixes contain only counted records, not unused mmap capacity.
