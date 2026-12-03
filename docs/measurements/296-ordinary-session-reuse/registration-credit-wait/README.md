# Lookup registration credit teardown

[Kernel PR57](https://github.com/coworkerd/workerd/pull/57) changes only the native test: after H, exact endpoint and lookup EOF, wait up to five seconds for the registration credit to be released, then execute the unchanged zero-credit/no-extra-invocation assertions. The stream is a coroutine local; the credit lives in its by-value parameter and may be released after the stream closes. No production behavior changes.

Archive run 47050879671 failed on ARM64 default threaded-server-test, observing one credit after EOF; 127 other cases and the all-autogates target passed. x86_64 passed; assembly was skipped. The full failing log hash is retained in the manifest. No archive rerun was dispatched.

On Linux ARM64 with a four-CPU quota and cpuset 0–3, both baseline634a6dd and fixed9f375320a passed 100 repetitions **per variant of the selected failing case**, not full-binary repetitions. Baseline success does not reproduce or exclude the hosted race. The baseline evidence-copy step failed while preserving permissions of empty output directories after successful tests; log/XML files were recovered before the fixed run. The fixed runner and export both exited zero.

Release Bazel command: `bazel test --config=release --nostamp --jobs=3 --build_tests_only --local_test_jobs=1 --cache_test_results=no --test_output=errors --keep_going --runs_per_test=100 --test_arg=--filter=threaded-server-test.c++:249 //src/workerd/threaded:threaded-server-test@ //src/workerd/threaded:threaded-server-test@all-autogates`. The fixed tree was tested before commit and committed unchanged.

Run `python3 verify.py` to recompute counts and per-log hashes from all 400 selected-case logs. Earlier full local gates remain scoped to their recorded production pair; this evidence concerns the test-only follow-up. Publication and product pin acceptance remain pending.
