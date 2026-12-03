# Final-pair complete local gate

Product `77f0887a3acb7d1f6ee50c2ce29d3374fa00af6b` and kernel `634a6dd5415f891a560d4ed50f83bb1ff1150fa2` passed the complete local gate below. Full trees and binary SHA-256 values are in [pair.json](pair.json). This is Linux arm64 local kernel/product validation plus macOS arm64 product validation. It does not replace the reviewed archive build, atomic published pin update, or subsequent hosted checks on that pair.

| Gate | Result |
|---|---|
| Production, ordinary-test and fatal-test kernel builds | Passed |
| Full required kernel target set | 33/33 |
| Linux product CTest | 261/261, no missing, failed or skipped tests |
| macOS build/check | 227/227, no missing, failed or skipped tests |
| Profile workloads, syscall table generation/check, observe, enforce | Passed |
| Unfiltered complete cluster suite with per-node four-CPU cap | 100/100, exact inventory, no omissions or duplicates |
| Named ordinary/fatal child cases | 7/7 |
| Routing TSan | 20 runtime control pairs; 8 routing tests; 8 journal tests each 20 times |
| CI Python syscall-trace / archive-verifier tests | 3/3 and 10/10 |
| Strong saturated growth repeatability | 30 fresh clusters, 60 rounds, 40,279 HTTP 200; [separate complete evidence](../reselection-stability/) |

The seven named cases are `websocket-admission-accounting`, `stateless-placement-receipt`, `stateless-owner-handoff`, `stateless-thread-rotation`, `stateless-cold-wait`, `stateless-cold-cancel`, and `fatal-attribution`. Each has its own zero exit and matching PASS record. Named cases are additional coverage and do not stand in for the unfiltered suite.

## Reproduction and scope

Use the exact source pair above. The Linux builds use Clang 19.1.7, Bazel 9.3.1 for the kernel, and release builds without stamping. The macOS C++ compiler is AppleClang 21.0.0.21000101. Node 26.2.0 runs the local cluster driver. The node containers are capped at four CPUs, preserving any lower explicit case limit; Docker NanoCpus and cgroup cpu.max are checked for every started node. This is a container quota, not a claim that the host has four physical CPUs. The complete suite uses the normal unfiltered runner and the quota preload from the adjacent stability evidence.

The kernel build targets are `//src/workerd/server:workerd`, `//src/workerd/threaded:coworkerd-threaded`, `//src/workerd/threaded:coworkerd-threaded-ordinary-test`, and `//src/workerd/threaded:coworkerd-threaded-fatal-test`. The test command uses `bazel test --config=release --nostamp --build_tests_only --local_test_jobs=1 --cache_test_results=no --keep_going` over the required target set:

```text
//src/workerd/server/factory/...
//src/workerd/threaded/...
//src/workerd/io:actor-sqlite-test@
//src/workerd/io:actor-sqlite-test@all-autogates
//src/workerd/util:sqlite-test@
//src/workerd/server:channel-token-test@
//src/workerd/server:channel-token-test@all-autogates
//src/workerd/api:web-socket-handoff-test@
//src/workerd/api:web-socket-handoff-test@all-autogates
```

The exact expanded 33 targets are in [kernel-tests.json](kernel-tests.json). The kernel was built from the recorded base plus [the tested patch](kernel-tested.patch), before committing it; every recorded changed input file was then verified byte-for-byte against the clean final commit. [Provenance](kernel-provenance.json) retains that distinction. Product binaries were rebuilt/refreshed from the clean final product commit. Clean tracked source and all binary hashes were checked again before later gates and after the complete suite.

Configure the product's Linux release build against `$KERNEL/workerd`, build the `check` dependencies, and run `ctest --test-dir "$BUILD" --no-tests=error --output-on-failure --output-junit "$RESULTS"`. The selected test records and independent inventories are included here. On macOS, configure Release with `COWORKERD_TEST_WORKERD` empty and the OpenSSL root selected, then run `cmake --build "$BUILD" --target check`.

For the remaining repository checks:

```sh
python3 scripts/test-syscall-trace.py
python3 scripts/test-kernel-artifacts.py
CC=clang-19 CXX=clang++-19 bash scripts/check-routing-tsan.sh "$TSAN_BUILD"
bash scripts/with-launcher-sandbox.sh node scripts/profile-kernel.mjs "$KERNEL" "$TRACES"
python3 scripts/summarise-kernel-profile.py "$TRACES" "$KERNEL" "$PROFILES"
```

Generate the syscall allowlists with `scripts/syscall-allowlist.py --cc clang-19 --workerd "$KERNEL/coworkerd-threaded"`, supplying each profile using `--profile`, and check them with `scripts/syscall-allowlist-check.py` against the threaded binary digest. Install those generated lists into the local kernel directory, then run `syscalls-observe` and `syscalls-enforce` through `scripts/with-launcher-sandbox.sh`. The profile's legacy field named `workerdSha256` identifies its `program`, which here is `coworkerd-threaded`; the selected summaries explicitly call it `profileProgramSha256` rather than mislabeling it as the generic workerd binary.

Set `COWORKERD_CLUSTER_BIN_DIR` to the exact product binaries and `COW296_QUOTA_RECORD` to a fresh output file. Keep the evidence checkout separate from the exact product checkout. Set `EVIDENCE` to this evidence checkout, then run the complete suite from the exact product checkout:

```sh
node --import "$EVIDENCE/docs/measurements/296-ordinary-session-reuse/reselection-stability/four-cpu.mjs" tests/cluster/run.mjs "$KERNEL"
```

Select each named case separately, setting `COWORKERD_CLUSTER_ORDINARY_TEST_BINARY` to the ordinary-test child where required and `COWORKERD_CLUSTER_FATAL_TEST_BINARY` to the fatal-test child for `fatal-attribution`.

## Retained failures and verification limits

The first TSan environment attempt could not link its runtime control because the base tool image lacked the ARM64 Clang 19 TSan libraries. No product TSan test executed in that attempt. Its full log hash is retained. The successful run uses the fixed image and exact matching package versions recorded in [tsan-toolchain.json](tsan-toolchain.json); the unchanged repository script proved the synchronized control clean and the intentional race reported in all 20 rounds. No host protection or global sysctl was changed.

The product-only hosted run on the old published kernel is still a failure, as separately reported on #303. [Hosted source identities](hosted-source-identities.json) distinguish PR heads from the actual synthetic merge checkouts and trees; they are not the local direct checkout. It is not reclassified by this local result. Historical weaker-fixture passes and stronger-fixture failures remain in the parent evidence; the separate [balance reading](../balance-reading/) uses a logging diagnostic binary and is not included as a production throughput result.

Run `python3 verify.py` here to check the selected records, inventories, quota observations, target counts, digest associations and TSan repetition counts. [Retained full-log hashes](retained-log-hashes.json) identify the original logs, including the initial infrastructure failure. Selected records make the counts recomputable; successful test exits and their retained logs establish the assertions not independently replayed by those records. No test was omitted or assertion weakened to report this local pass. Published-pin and hosted final-pair acceptance remain pending.
