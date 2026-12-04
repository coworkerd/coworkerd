# Original allocating stream, before and after

Same product `1e4192a4a6adf4faaa4d86cd3afb5f6de197c701` production binaries and original allocating 4 MiB /64 KiB fixture, 128 MiB Worker limit, local owner, six CPUs, fresh cluster per side. Warm 2 s, measured 6 s; c8 then c32. No diagnostic tracing. Exact inputs and before/after binary verification are included. Host paths are replaced in published metadata; original-file-hashes.json records private original bytes. No behavior or assertion change in the fixture.

Baseline runtime119a31de (test-only d78007310) child a0a1cec8be5b00909e872d9e078176d80b0128cf810db49a4cd32d9631a2841c fails reply validation at c8 and c32 (24 and32 warm failures). Both baseline windows remain invalid: no baseline rate or speedup is reported.

Candidate be2d28819 child8b8a280e327119e6141cf58faa3e4a11ded91f98e01ca55e1f5671aa4d33056d passes both windows and all existing guards. Measured complete replies:1727 at c8 and2016 at c32. Candidate-only rates286.72 and333.50 replies/s are descriptive single-window readings, not a comparative performance claim. The runner exits1 because it retains the expected baseline failures. Its lock released2026-12-04 12:33:52.367+08.

This verifies the original concurrent streaming reproduction; the synchronous collectible unit test passed on both versions and was not sufficient by itself. Full local acceptance is a separate remaining gate.
