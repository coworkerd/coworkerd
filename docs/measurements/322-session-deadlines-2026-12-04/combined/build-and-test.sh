#!/bin/bash
set -euo pipefail
R=LOCAL_ROOT/.local/share/cow-b/pre-review/283-evidence
SRC=LOCAL_ROOT/codes/workerd-322-session-clock
mkdir -p "$R/clock-322-combined/kernel/allowlist"
git -C "$SRC" rev-parse HEAD HEAD^{tree} > "$R/clock-322-combined/kernel-source.txt"
git -C "$SRC" diff --exit-code HEAD
docker run --rm --name cow-b-322-combined --cpuset-cpus=0-5 --cpus=6 --memory=6g --memory-swap=6g --entrypoint /bin/bash -v cow-b-283-kernel-build:/cache -v "$SRC:/src" -v "$R:/evidence" cow-b/283-profiler -c '
set -euo pipefail
cd /src
run_bazel() { env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-after --host_jvm_args=-Xmx1536m "$@"; }
opts=(--config=release --jobs=3 --nostamp --disk_cache=/cache/actions-after --repository_cache=/cache/repositories --remote_verify_downloads)
run_bazel build "${opts[@]}" //src/workerd/server:workerd //src/workerd/threaded:coworkerd-threaded //src/workerd/threaded:coworkerd-threaded-fatal-test //src/workerd/threaded:coworkerd-threaded-ordinary-test
for spec in server/workerd threaded/coworkerd-threaded threaded/coworkerd-threaded-fatal-test threaded/coworkerd-threaded-ordinary-test; do cp "bazel-bin/src/workerd/$spec" "/evidence/clock-322-combined/kernel/${spec##*/}"; done
sha256sum /evidence/clock-322-combined/kernel/*test /evidence/clock-322-combined/kernel/workerd /evidence/clock-322-combined/kernel/coworkerd-threaded > /evidence/clock-322-combined/kernel-binaries.sha256
targets=(@capnp-cpp//src/capnp:rpc-test @capnp-cpp//src/capnp:rpc-twoparty-test //src/workerd/server/factory/... //src/workerd/threaded/... //src/workerd/io:actor-sqlite-test@ //src/workerd/io:actor-sqlite-test@all-autogates //src/workerd/util:sqlite-test@ //src/workerd/server:channel-token-test@ //src/workerd/server:channel-token-test@all-autogates)
if test -f src/workerd/api/web-socket-handoff-test.c++; then targets+=(//src/workerd/api:web-socket-handoff-test@ //src/workerd/api:web-socket-handoff-test@all-autogates); fi
set +e
run_bazel test "${opts[@]}" --build_tests_only --local_test_jobs=1 --cache_test_results=no --test_output=errors --keep_going "${targets[@]}" > /evidence/clock-322-combined/kernel-tests.log 2>&1
result=$?
set -e
printf "%s\n" "$result" > /evidence/clock-322-combined/kernel-tests.exit
sha256sum -c /evidence/clock-322-combined/kernel-binaries.sha256
run_bazel shutdown
exit "$result"
'
