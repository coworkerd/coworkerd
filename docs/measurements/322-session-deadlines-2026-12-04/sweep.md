# Session timer sweep (default 90fdea353)

Changed live/deadline-derived relative sites in threaded-server.c++:
- serveDurableSession: call.deadline minus live Admission::Clock, formerly timeoutAfter; now converted once to live KJ absolute expiry before accepting.
- RegisteredExecutionBootstrap admission wait: waitUntil minus live Admission::Clock, formerly afterDelay; now atTime of live-derived absolute expiry.
- RegisteredExecutionBootstrap preparation: prepareBy minus live Admission::Clock, formerly timeoutAfter; now timeoutAt of live-derived absolute expiry. Measured failure site.
- DurableAlarmEvent request output-gate wait: deadlineNs minus nowNs, formerly timeoutAfter; now timeoutAt live-derived absolute expiry, keeping before/after expiry guards.
- ordinary owner idle wait: linger minus live age, formerly afterDelay; now live absolute idleDeadline, keeping the retirement check and maintenance cadence.

Already absolute: SQL admission timer uses systemPreciseMonotonicClock().now()+remaining then atTime; session drain wait uses atTime; clock date mapping uses atTime. No equivalent relative calls occur in product node/native-rpc-session.h or common/rpc-clock.h.

Other afterDelay/timeoutAfter sites take fixed durations or a timer-interface supplied delay, not a duration derived from a live deadline: background backstop, capacity confirmation, source-fetch fixed limit, socket-control fixed limit, periodic maintenance, and test gates/delays. They do not mix live-clock subtraction with cached timer addition; this narrow patch leaves those semantics unchanged. This distinction does not claim that fixed-duration timers preempt a synchronous handler.

Main reachability is source-based: these routines already exist on default, and queued session callbacks can run following synchronous SQL or ordinary handler execution before the event loop refreshes Timer::now(). The delayed baseline reading passed; no main reproduction is asserted. The controlled regression deliberately exercises stale timer time and proves the absolute deadline, including already-expired deadlines, without a long real sleep.
