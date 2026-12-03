# Independent session clock fix

Kernel7935223e4180c22bc3d120e85251a4f4f3a90190, tree911ad95d855bf192305b9678c4286ce7fe2f5b1a, base default90fdea3534952c32722f6c98000874b375f6c7c0. No reader-boundary change. Product1e4192a4a6adf4faaa4d86cd3afb5f6de197c701, node64c607221546654262e8952f3e8a394d0d0a96a4b290c009d47e36af65d69f9c. All binaries in adjacent manifests.

37/37 kernel/RPC targets passed. The controlled clock regression includes the old calculation as a failing-behavior control: after a 30-second simulated loop stall it fires immediately although 2.5 seconds remain, while the corrected deadline stays pending until32.5 seconds. The unchanged four-CPU threaded-sql-deadline cluster case passed including queued reads, returned credits, cancellation and rollback. The first SQL attempt failed before startup because image-copy allowlist files were absent; no SQL ran. Empty files were added for the unchanged default-off syscall mode; this run does not claim generated/enforced allowlist coverage.

The measured clock diagnostic uses the control-aware candidate plus a log-only patch, not the independent fix. In its invocation22, remainingNs=2507642903 while timerLagNs=29997487180. The original node records its early RESULT_UNCERTAIN result. Raw logs, diagnostic patch and child hash are included. Main reachability is a source claim, not a baseline reproduction; the separately published delayed-arrival baseline passed.

Five-site review is in sweep.md. Validation on a combined default after fork PR58 is pending by maintainer instruction; these results must not be relabeled as that combined build. Archive dispatch and publication remain maintainer-owned.
