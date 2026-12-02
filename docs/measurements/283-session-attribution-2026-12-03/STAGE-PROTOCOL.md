# Diagnostic phase protocol

Baseline: product683f1a2007d47c863fd041b76d45251f39ad267d / kernelabdcb25860244b46c93becee2041e96b2372af39.
Candidate: product453a78e3419a1fe53798dc4be6251e869383a1b3 / kernela191065a2ea566437010612732a1acac3e59219b.
Diagnostic kernel commits and executable SHA256 are additional inputs, not replacements for these base identities. Product binaries stay exactly as accepted. The worker and 13-byte complete response are unchanged.

## Stage windows
Original c32 runner, 2s warm / 6s measured, original response, dispatch, process identity, binary hash and routing guards. Node's built-in PATH_TIMING and child's diagnostic stage ring enabled on both. Ring records use CLOCK_MONOTONIC; node steady_clock and client process.hrtime clocks are the same Linux VM clock. Ring is per thread, 128-byte records, 524288 capacity, no wrap. Overflow, missing measured identity/stage, duplicate stage, malformed record, partial capture or backwards required stage makes the diagnostic invalid. Full raw captures and failures retained.

Each record includes thread CPU timestamp as context, not exclusive per-call CPU cost: intervening calls can use that thread. Per-call wall intervals are the principal measurements. Number of observed copy threads and calls per copy are reported; before/after rates from these diagnostic runs are not pooled with original untraced ABBA.

- child.open-decoded: RPC method entry after params are accessible; not physical socket-read completion.
- child.dispatcher-prepared: results contain dispatcher immediately before method return; not socket-write completion.
- child.http-decoded: native HTTP-service request entry.
- child.entry-request: immediately before invoking workerd's WorkerInterface request.
- child.js-enter / js-sync-return: immediately around the exported fetch function invocation.
- child.js-resolved: awaitJs continuation has the resolved Response.
- child.headers-offered: LimitedResponse.send entry after limit check.
- child.body-complete: entry.request continuation after response body completion.
- node ingress/send/ready/http-dispatch/headers/response-end: original built-in stages. Old ready is routing ACK; new ready is prepared execution. They must never be reported as equivalent wire events. response-end is a coroutine continuation and may follow the client's last-byte timestamp.

512MiB shared-memory capacity is identical on both diagnostics. Used pages, not reserved capacity, consume memory. Trace instrumentation adds work; only compare matched instrumentation and disclose that overhead.

## Separate session-byte capture
Same diagnostic binaries; an independent marker enables a socket decorator only for the message-dependency diagnostic. It forwards the original tryRead limits, writes, scatter writes and socket operations to the original stream, preserving original buffering. Records physical-read continuation, write submission and successful write completion with monotonic timestamp and bytes. These windows do not establish throughput or stage percentiles.

Capture begins after ordinary session handshake; each connection file has independent framing in each direction. Offline parser reconstructs all segments/frames and retains unknown message types. Question/answer IDs, target capability/pipeline IDs, interface and method IDs determine causal dependencies. A send's temporal order alone does not prove it waited for an earlier response. Cross-check inferred dependencies against the exact source promises/pipelines.

## Next experiments
First complete/validate matched stage windows and session messages. Then fixed-copy comparison and one-variable ABBA c8/c32, with buffering an authorized candidate. Do not change copy growth gate as a proposed product fix. No production modification or memory follow-up is part of this diagnostic.

During stage windows, also sample the existing node lifecycle view at 100ms intervals from before client startup until after measured completion, on both versions. Retain PID/generation, copy-owner CPU permille, instances and assignment counts. This adds management requests and is explicitly diagnostic overhead. Observed CPU samples can document growth history; absence of a sampled threshold crossing cannot rule one out. No sampler runs in the separate one-call dependency capture.

Raw write submission is not proof of delivery. The parser annotates writes whose completion is absent at the snapshot; do not use those as completed writes or silently discard them. Required frames for the selected call must have the appropriate completion/peer-response evidence. Sessions can have outstanding session-lifetime work unrelated to a completed call.
