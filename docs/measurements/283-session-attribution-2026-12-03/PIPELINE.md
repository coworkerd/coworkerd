# Bodyless promised-dispatcher experiment

The intervention works, including under concurrent load, but **does not restore throughput**. This evidence does not establish the extra Prepared roundtrip as a sufficient explanation of the regression. It leaves the response-header return and event-loop/transport scheduling mechanism unresolved. No production PR or growth-gate change.

## Exact comparison

Both products start from `453a78e3419a1fe53798dc4be6251e869383a1b3`, kernel `a191065a2ea566437010612732a1acac3e59219b`. Control is a local unmodified Release build; candidate source is [efeb7193a4ac7b64cdd23d9307718ec628ee9f26](https://github.com/coworkerd/coworkerd/commit/efeb7193a4ac7b64cdd23d9307718ec628ee9f26). Its committed diff equals both the pre-build and post-build captured patches byte for byte.

| Artifact | SHA-256 |
|---|---|
| Control node | `933532704e1446ea418299bea293adc38f15d3169e389795b5b45dc29de59126` |
| Candidate node | `c16b6d5429214b3bc7b145f1b145c36837b7c96beb6197e4fbf396b8dcf18480` |
| Performance child, unchanged production build | `4a6c59374cae622464d35bf52de2e12c75a669bf8d898eb23be04b8fe02adb44` |
| Correctness-only ordinary-test child | `a36372e27c8d5cadbc04a32b808fb3877e6d7b88fa31abe3e82cdaaee002125b` |
| Stage-only diagnostic child | `53a725ac3c76a97e4966e1dd5c6ac1cc26e0235c18c3c70631a0cf0f23f822c1` |

The last two children share diagnostic kernel source `32575cd88fa569343ebe6040d4be629798fc174c` based on a191065a, but use different build targets. Neither is used for throughput. Full input manifests, source patches, build metadata and endpoint binary hashes are retained.

## Implementation and refusal proof

Local bodyless GET/HEAD sends getHttpService and HTTP against the promised dispatcher before the open result. Dynamic placement is included. An independent observer still validates the original receipt. A matching FENCED refusal uses only the existing bounded reselection, and the HTTP retry is enabled only after that replacement is Prepared. No arbitrary retry of an uncertain dispatched call. Body-bearing POST follows its original path.

`pipeline-correctness-4` passes on control and candidate using actual Workers. Descriptor and memory pressure refuse the open: handler identity is absent, JS-entry stage count is zero, and the node returns the existing PLACEMENT_EXHAUSTED wrapper with its exact inner OVERLOADED refusal, reason, dispatched=false and retryable=true. Successful calls have one handler entry and strictly increasing per-instance counters. Existing FENCED→Prepared reselection executes once; a nonempty POST echoes its body exactly. Full logs report zero dropped lines.

Decoded raw wire proves that candidate open/getHttpService/HTTP arrive in the same child read before the open return, including both refused calls. getHttpService uses promised-answer transform [0,1] and HTTP uses its promised result. Baseline waits for the open return. This is correctness evidence with trace overhead, not performance evidence.

The native RPC unit test passes and checks accepted dispatch plus refused CAPACITY/MAILBOX/MEMORY receipts. Failed attempts 1–3 remain failed: fixture assumptions about the placement wrapper/header forwarding, immediate recovery during memory-triggered drain, and stable isolate routing were corrected. No historical failed attempt is reclassified. The first compilation failure and the initial prototype that omitted dynamic placement are retained; neither supplied performance measurements.

## Free-growth ABBA

Same 13-byte workload, c8/c32, 2 s warmup and 6 s measurement, order control/candidate/candidate/control, six workload CPUs. All eight windows pass original response/routing/endpoint guards and the strict named-probe residual check; all need zero probe subtraction. Production growth capacity6000 and threshold700 remain unchanged.

| Clients | Control req/s | Pipeline req/s | Change |
|---|---:|---:|---:|
| 8 | 4499.729 | 4567.660 | +1.510% |
| 32 | 4131.724 | 3807.664 | -7.843% |

The c8 difference is small relative to the two control windows; it is not claimed as an established improvement. c32 declines in both candidate windows. All windows retain one serving copy.

A separate read-only observer on CPUs6–9 samples the existing lifecycle shared-memory publication every20 ms without stopping or writing the child. Actual publication records and clean observer exits are retained. One publication was missed in the last control trial outside all warmup/measurement intervals; no gap overlaps any reported window. Peaks below are observed lifecycle peaks, not an assertion of exhaustive sampling of every growth decision.

| ABBA round | Side | c8 first-owner peak ‰ | c32 first-owner peak ‰ |
|---|---|---:|---:|
| 1 | baseline | 507 | 550 |
| 2 | candidate | 527 | 540 |
| 3 | candidate | 511 | 537 |
| 4 | baseline | 511 | 516 |

## Matched c32 stage follow-up

Separate diagnostic protocol: same stage kernel on both sides, nine child stages, PATH_TIMING and matched100 ms lifecycle API sampling; raw wire disabled. Do not pool these rates with untraced ABBA. All23,476 control and21,653 candidate measured IDs have exactly one ingress and all nine child stages, with zero ring overflow. Full per-call correlations and quantiles are included.

| Functional interval | Control median / p99 µs | Pipeline median / p99 µs |
|---|---:|---:|
| node.received -> node.open-runtime-send | 40.791 / 305.917 | 40.458 / 547.625 |
| node.open-runtime-send -> child.open-decoded | 2029.583 / 5043.625 | 3964.833 / 8417.583 |
| child.open-decoded -> child.dispatcher-prepared | 14.208 / 25.459 | 15.042 / 25.959 |
| child.dispatcher-prepared -> child.http-decoded | 2991.875 / 6552.083 | 7.541 / 891.833 |
| node.http-dispatch -> child.http-decoded | 1788.375 / 3543.542 | 3997.542 / 8444.417 |
| child.http-decoded -> child.entry-request | 31.083 / 45.583 | 30.792 / 44.833 |
| child.entry-request -> child.js-enter | 8.875 / 28.333 | 9.458 / 31.084 |
| child.js-enter -> child.js-sync-return | 4.625 / 21.292 | 4.875 / 22.083 |
| child.js-sync-return -> child.js-resolved | 2.042 / 9.459 | 2.084 / 11.708 |
| child.js-resolved -> child.headers-offered | 1.042 / 3.541 | 1.083 / 4.250 |
| child.headers-offered -> node.workerd-headers | 2725.958 / 5955.458 | 4040.125 / 8800.750 |
| child.headers-offered -> child.body-complete | 7519.084 / 13304.334 | 16238.083 / 27354.250 |
| node.workerd-headers -> node.response-end | 46.292 / 153.208 | 27.209 / 145.292 |
| node.received -> node.response-end | 7559.167 / 12891.042 | 8155.416 / 15441.209 |
| child.dispatcher-prepared -> node.open-runtime-response | 1016.083 / 3679.166 | 4062.250 / 8796.666 |

Prepared→HTTP nearly disappears, but send→open-decoded and headers-offered→node-headers increase. Their means change by +2156.864 and +1586.002 µs respectively, while prepared→HTTP changes by −3059.114 µs; total mean increases679.143 µs. This is observed redistribution of wait, not a proved scheduling cause. Child body-complete occurs after the fixed-size client response can finish and is not the client critical-path endpoint.

## Remaining work and reproduction

Next inspect the response-header path and its actual dependencies, followed by the writeChunk→end wait in the maintainer's order. Single-call wire counts alone do not prove a throughput mechanism. Prior buffered and fixed-copy controls remain unchanged in CONTROLS.md. Memory attribution is complete.

`raw/pipeline-abba-1`, `raw/pipeline-stages-1`, and all four `raw/pipeline-correctness-*` directories retain complete exported evidence. Shared-memory mount directories are excluded as duplicate capture locations; exported rings and raw wire are included. Files over60kB use deterministic gzip. Provenance records hash both originals and decoded/public artifacts; local path text is normalized to /runner and /evidence. Tools under tools/pipeline retain their measured logic, with normalized paths requiring runner-specific configuration. Input manifests specify every executable. Build logs and patches, protocol snapshots, observers, parsing and validation tools are included.
