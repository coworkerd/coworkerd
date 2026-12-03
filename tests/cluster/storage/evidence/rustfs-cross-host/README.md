# RustFS 1.0.7 cross-host qualification evidence

Trial on 2026-12-04 SGT for [#318](https://github.com/coworkerd/coworkerd/issues/318).
The four storage members ran on three separate Linux x86-64 kernels with their own volumes and a
2/1/1 layout. RustFS image index
`sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`.
The storage paths crossed host boundaries over SSH. Per-host test bridges let the controller
partition storage traffic while leaving host administration reachable.

An initial healthy run, before the faults in the retained log, completed 12 conditional create
rounds and 12 conditional replacement rounds. Four writers joined each round, one through every
gateway. Every round returned one success and three precondition failures. All four gateways
returned the winner's body.

## First storage fault pass

| Fault | Races across the phase | Races overlapping the applied fault | Races with more than one winner | Acknowledged bodies read back identically through all gateways after healing |
| --- | ---: | ---: | ---: | ---: |
| Healthy control | 8 | N/A | 0 | 8/8 |
| Member killed and restarted | 10 | 3 | 0 | 18/18 |
| Member paused and resumed | 10 | 3 | 0 | 28/28 |
| Storage links split 3/1 and healed | 10 | 5 | 0 | 35/35 |
| Whole store stopped and restarted | 10 | 5 | 0 | 36/36 |

The final column is cumulative. The partition races included writers through every gateway. Two of
the five overlapping races had a winner. None of the five races overlapping the whole-store outage
had a winner. The other writes can fail or time out. The whole-store phase also recorded one HTTP
500. The raw rows distinguish a transport failure (status 0), a store rejection, and a successful
operation. [Storage raw records](storage-first-pass.jsonl) · [Re-running the storage probe](../../cross-host.md)

## Independent storage repeat

| Fault | Races across the phase | Races overlapping the applied fault | Races with more than one winner | Acknowledged bodies read back identically through all gateways on the first pass after healing |
| --- | ---: | ---: | ---: | ---: |
| Healthy control | 8 | N/A | 0 | 8/8 |
| Member killed and restarted | 10 | 5 | 0 | 17/18 |
| Member paused and resumed | 10 | 3 | 0 | 28/28 |
| Storage links split 3/1 and healed | 10 | 4 | 0 | 38/38 |
| Whole store stopped and restarted | 10 | 7 | 0 | 38/38 |

The repeat failed the first post-recovery read-back gate. On the restart row, all four readiness
endpoints had reported 200. One gateway then returned 503 for an acknowledged conditional
replacement while the other three returned the exact winning bytes. All four returned those bytes
in later checks. No successful response returned a different body. The raw summary's original
classification says `acknowledged-body-mismatch`. The individual HTTP responses identify this as
read unavailability. The runner now reports these outcomes separately, with both failing the gate.
[Raw repeat records](storage-repeat.jsonl)

These properties are measured for the observed operations. Disk pressure, a separate workload run
from each partition side, and the product's ownership and manifest guarantees during these storage
faults require further evidence. The upstream failure modes remain documented in the
[lock assessment](https://github.com/coworkerd/coworkerd/issues/190#issuecomment-7386857782).
