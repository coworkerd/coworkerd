# Final fixed-duration sweep validation

Final head `0b9168328bd9c53188db47ae67a9c31ee020d718` includes merged #58, the five deadline-derived corrections and the 18 fixed-duration conversions. All 37 targets executed and passed, with cached test results disabled. Window: 2026-12-04 02:59:57–03:01:51 +08:00, six CPUs. Source/tree and all four binary hashes are adjacent.

The previous `094ff8e44` run executed all targets: 35 passed and both threaded-server variants failed the same background-drain virtual-clock fixture assertion. The revision supplies the fixture's modeled live timestamp and exercises a 30-second lag without changing the expiry/cancellation/neighbor assertions. Production calls retain the real live clock default. The prior failure is retained, as is a pre-test compile failure after in-place formatting truncated a shared-mount header. The header was restored and the controlled test passed before the full run.

The original SQL cluster pass in the parent evidence belongs to independent `7935223e4`; it is not claimed for this final head. This evidence contains no reader change or performance acceptance claim.
