# Local ordinary HTTP CPU comparison

Source: `d0c17ae3f25116127c4e95176f9e3125b31a6df9`; binary source `ee6a32c06841c6f93de936160ab2b32a3f766377`.
Node SHA256: `f96e9a952aee261e97b885a716ffc79f3daa2b4d0c39a52cc3ff07644bff8bc8`.

ARM64 Docker diagnostic, four-CPU node limit, same candidate for CONTROL baseline (loops0) and accepting loops1/2/4. Two reversed-order rounds; each cell has1.5s warmup and6s measurement. One ordinary process, fixed Worker body; keep-alive client with1/8/32 concurrency. All24 windows had zero warmup or measurement errors. This is not hosted four-vCPU acceptance or a whole-application performance claim.

Request rate and CPU figures aggregate the two measurement windows by actual elapsed time/count. P99 is the range of the two individual window percentiles, not an average percentile. CONTROL is the actual node main thread; node CPU includes its other threads.

| Clients | Loops | Requests/s | CONTROL core % | CONTROL us/request | Node us/request | P99 range ms |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 | 1624 | 59.2 | 364.3 | 364.3 | 0.80–0.87 |
| 1 | 1 | 1342 | 27.7 | 206.1 | 586.7 | 0.98–1.06 |
| 1 | 2 | 1338 | 27.8 | 208.0 | 587.3 | 1.01–1.04 |
| 1 | 4 | 1327 | 27.9 | 210.4 | 591.6 | 1.03–1.03 |
| 8 | 0 | 3640 | 87.1 | 239.2 | 239.7 | 2.93–2.97 |
| 8 | 1 | 3695 | 42.9 | 116.1 | 319.7 | 2.93–2.93 |
| 8 | 2 | 4709 | 61.4 | 130.4 | 368.7 | 2.80–2.85 |
| 8 | 4 | 4764 | 69.5 | 145.8 | 428.4 | 2.94–2.98 |
| 32 | 0 | 4047 | 94.6 | 233.7 | 233.9 | 14.88–28.78 |
| 32 | 1 | 4412 | 42.5 | 96.2 | 284.7 | 14.11–22.02 |
| 32 | 2 | 5784 | 60.1 | 103.9 | 301.7 | 14.69–15.16 |
| 32 | 4 | 5694 | 65.2 | 114.5 | 329.9 | 13.62–14.52 |

Raw identity and CPU/resource records are in the adjacent `http-placement-cpu-round*-loops*.jsonl` files. A lower CONTROL share does not mean total CPU is lower, and single-client overhead must be assessed separately. Repeated local windows do not establish architecture parity or sustained-load stability.

## Worker CPU in the same windows

Process CPU includes all workerd threads. The busiest-thread column is the range of
individual window observations, not an average of thread identities. The original collector
only retained threads present with the same start identity at **both** endpoints. It cannot
reconstruct a busy thread created or destroyed inside a window (notably the 1% observation
below). These are partial busiest-thread observations, not evidence that a Worker never
saturated. They do not establish why four loops failed to beat two.

| Clients | Loops | Workerd process CPU us/request | Busiest retained workerd thread % (two windows) |
|---:|---:|---:|---:|
| 1 | 0 | 288.8 | 45.7–46.0 |
| 1 | 1 | 333.4 | 43.7–43.7 |
| 1 | 2 | 333.2 | 1.0–43.5 |
| 1 | 4 | 338.5 | 43.3–43.8 |
| 8 | 0 | 176.9 | 61.8–61.8 |
| 8 | 1 | 192.1 | 35.2–45.3 |
| 8 | 2 | 191.3 | 43.8–44.3 |
| 8 | 4 | 202.3 | 47.2–48.0 |
| 32 | 0 | 171.0 | 28.3–64.9 |
| 32 | 1 | 179.4 | 38.5–38.5 |
| 32 | 2 | 172.0 | 48.5–49.0 |
| 32 | 4 | 176.5 | 48.8–49.8 |

## What the CPU counters explain

At 32 clients, moving from zero to two loops saved about 130 us/request on CONTROL and
added about 198 us/request on other node threads, for a net node increase of 68 us/request.
At one client the corresponding changes are about -156 and +379 us/request, net +223.
The forwarding loop now performs parsing/native RPC and stream relay while CONTROL still
performs policy. A request also crosses the private selection/preparation channel, acquires
bounded grant/report reservations, exchanges synchronized lifecycle snapshots, and uses an
owner-local native session cache. Wakeups, serialization/copying and maintaining those
separate sessions are plausible overhead mechanisms from the code.

These runs collected `/proc` CPU counters, **not stack profiles or per-mechanism timings**.
They locate the added CPU on non-CONTROL threads but do not measure how much belongs to
wakeups, grant copying, or session management. Those proportions remain unknown; assigning
a numerical share would overstate the evidence. The several-Worker comparison and final
step-5 profiling must be assessed separately from this one-warm-Worker diagnostic.

## Several-Worker follow-up

Tested source: `7dda5fe0cce0a0480b6536a1cc951f89a012cbdf`, merged with main `24d9c041`;
kernel `25f2d07f690cd95bb4ebdbefe4d54463d5f1bbda`.
Node SHA256: `8ffa15fdcac3f387583823f1e25ca26582b21335c4e743e3c235d9599bdd1a27`.

Eight warm Workers, four provisioned ordinary processes, 32 keep-alive clients, eight seconds
of warmup and ten seconds of measurement per cell; two reversed-order rounds. The four-CPU
node-container quota includes its workerd children. The external load client is outside that
quota. All six windows completed without warmup or measurement errors, and without new
measurement-window client connections. Three ordinary processes carried measurable load;
the fourth stayed essentially idle. This is not an assertion of even four-process placement.

| Loops | Requests/s | CONTROL core % | CONTROL us/request | Node us/request | All workerd us/request | Busiest retained workerd thread % | P99 range ms |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 3969 | 99.6 | 250.9 | 251.0 | 213.6 | 10.6–10.7 | 12.23–12.31 |
| 2 | 5896 | 63.6 | 107.9 | 314.6 | 265.8 | 20.1–20.4 | 8.46–8.46 |
| 4 | 6220 | 70.1 | 112.7 | 349.0 | 272.0 | 22.3–22.8 | 15.21–17.39 |

Workerd totals sum only `worker0`–`worker3`, excluding both node and load-client CPU.
The baseline CONTROL thread was near one full core; the observed workerd threads were well
below one core. Two loops moved work off CONTROL and increased throughput, but still
increased total node CPU per request. Four loops gained less throughput and worsened p99.
Its cgroup was throttled in 158/185 and 155/184 periods across the recorded warmup-plus-
measurement intervals, with 4.45s and 3.23s accumulated throttled time. Zero/two-loop cells
recorded no cgroup throttling. Thus the four-loop result is quota-constrained evidence; it
does not establish the unconstrained scaling limit or a single-Worker bottleneck.

Full retained-thread identities, unmatched samples, client CPU and cgroup counters are in
the adjacent `http-multi-worker-cpu-round*-loops*.jsonl` files. No unmatched endpoint thread
identities were observed in these six windows; signed residual process ticks still reflect
non-atomic `/proc` sampling and tick granularity. Threads born and gone entirely between
samples cannot be reconstructed. These are local diagnostic windows, not final performance
acceptance, stack-profile attribution, or evidence to enable the default.
