# No-V8 refusal candidate: targeted failures

Candidate `6643da6d1`, fork base `bf46cdc91`; Release ARM64. Child builds successfully; targeted test target exits 1 (Bazel exits 3), 3 cases pass and 2 fail. Source includes exact fixtures. See `result.json` for binary/log hashes and `tests-excerpt.txt` for assertions.

The collectible 512 MiB fixture, existing single-buffer MEMORY-state regression, and process-cause guard pass. The new retained-buffer and oversized-buffer fixtures both return a nonempty JS result, report no `TryCatch::HasTerminated()`, and set the JS catch marker. The final MEMORY-state assertion does not fail. Thus merely observing MEMORY at execution finish does not prove uncatchable termination during the JS entry. The existing single-buffer regression checks only that state, and misses this distinction.

These results do not establish that the V8 hook is the only fix. The older hook candidate was intentionally stopped before tests following the maintainer decision, and has no passing claim. No stream measurements or valid throughput results were produced for this candidate. All failed assertions remain; no relaxed acceptance.

## Identical checks on the original runtime

The runtime in baseline test-only `d78007310` is unchanged `119a31de`. Candidate `be2d28819` has the same test helper and assertions. Both builds succeeded; both test targets exit 1 (Bazel 3). Both pass collectible 512 MiB, the old MEMORY-state regression, and process-cause guard. Both fail retained chunks and oversized buffer on the same strict checks: nonempty JS return, no TryCatch termination, JS catch marker set, final MEMORY state still recorded. This establishes pre-existing behavior for these cases, not a new candidate regression. The hook has not been tested and is not needed to classify this comparison. The collectible synchronous test also passes on the original: it does not reproduce the concurrent stream failure by itself.

Exact source/binary/log hashes and per-case outcomes are in strict-matrix.json; failure excerpts remain unmodified. These are functional tests, not a performance comparison. The pending original stream comparison is still required.

## Independent-review regression verified

The identical resizable buffer case (64 KiB grown to 64 MiB under a 32 MiB tenant limit) passes on unchanged119a runtime with test-only458792ef4 and fails on the no-V8 candidate with test-onlyde8ee2e3f. The failure is missing final MEMORY state. This is a real candidate regression, separate from the pre-existing strict catch behavior in337. The production acceptance has stopped pending corrected external accounting; earlier passes are not evidence against this uncovered case.
