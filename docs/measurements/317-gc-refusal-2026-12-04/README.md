# No-V8 refusal candidate: targeted failures

Candidate `6643da6d1`, fork base `bf46cdc91`; Release ARM64. Child builds successfully; targeted test target exits 1 (Bazel exits 3), 3 cases pass and 2 fail. Source includes exact fixtures. See `result.json` for binary/log hashes and `tests-excerpt.txt` for assertions.

The collectible 512 MiB fixture, existing single-buffer MEMORY-state regression, and process-cause guard pass. The new retained-buffer and oversized-buffer fixtures both return a nonempty JS result, report no `TryCatch::HasTerminated()`, and set the JS catch marker. The final MEMORY-state assertion does not fail. Thus merely observing MEMORY at execution finish does not prove uncatchable termination during the JS entry. The existing single-buffer regression checks only that state, and misses this distinction.

These results do not establish that the V8 hook is the only fix. The older hook candidate was intentionally stopped before tests following the maintainer decision, and has no passing claim. No stream measurements or valid throughput results were produced for this candidate. All failed assertions remain; no relaxed acceptance.
