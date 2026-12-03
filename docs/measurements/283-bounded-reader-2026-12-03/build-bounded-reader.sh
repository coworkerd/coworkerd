#!/bin/bash
set -euo pipefail
R=LOCAL_ROOT/.local/share/cow-b/pre-review/283-evidence
SRC=$1
LABEL=$2
mkdir -p "$R/$LABEL/bin"
git -C "$SRC" rev-parse HEAD HEAD^{tree} > "$R/$LABEL/source.txt"
git -C "$SRC" diff --binary > "$R/$LABEL/source.patch"
docker run --rm --name cow-b-283-fixed-reader-build --cpuset-cpus=0-5 --cpus=6 --memory=6g --memory-swap=6g --entrypoint /bin/bash -v cow-b-283-kernel-build:/cache -v "$SRC:/src" -v "$R:/evidence" -e LABEL="$LABEL" cow-b/283-profiler -c '
set -euo pipefail
cd /src
run_bazel() { env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-after --host_jvm_args=-Xmx1536m "$@"; }
opts=(--config=release --jobs=3 --nostamp --disk_cache=/cache/actions-after --repository_cache=/cache/repositories --remote_verify_downloads)
run_bazel build "${opts[@]}" @workerd//build/deps/formatters:clang-format@rule
bazel-bin/build/deps/formatters/clang-format -i src/workerd/threaded/session-read-boundary.h src/workerd/threaded/session-read-boundary-test.c++
sha256sum src/workerd/threaded/{threaded-server.c++,protocol.capnp,BUILD.bazel,session-read-boundary.h,session-read-boundary-test.c++} build/deps/deps.jsonc > /evidence/$LABEL/input-hashes.txt
run_bazel build "${opts[@]}" //src/workerd/threaded:coworkerd-threaded
cp bazel-bin/src/workerd/threaded/coworkerd-threaded /evidence/$LABEL/bin/
sha256sum /evidence/$LABEL/bin/* > /evidence/$LABEL/binary.sha256
targets=(@capnp-cpp//src/capnp:rpc-test @capnp-cpp//src/capnp:rpc-twoparty-test //src/workerd/threaded:threaded-server-test@)
if test -f src/workerd/threaded/session-read-boundary-test.c++; then targets+=(//src/workerd/threaded:session-read-boundary-test@); fi
set +e
run_bazel test "${opts[@]}" --local_test_jobs=1 --cache_test_results=no --test_output=errors "${targets[@]}" > /evidence/$LABEL/tests.log 2>&1
result=$?
set -e
printf "%s\n" "$result" > /evidence/$LABEL/tests.exit
sha256sum -c /evidence/$LABEL/input-hashes.txt
run_bazel shutdown
exit "$result"
'
