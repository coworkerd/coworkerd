#!/bin/bash
set -euo pipefail
R=LOCAL_ROOT/.local/share/cow-b/pre-review/317-evidence
SRC=LOCAL_ROOT/codes/workerd-317-memory-diagnostic
OUT="$R/memory-diagnostic-2"
mkdir -p "$OUT/kernel/allowlist"
git -C "$SRC" rev-parse HEAD HEAD^{tree} > "$OUT/base-source.txt"
git -C "$SRC" diff --binary > "$OUT/source.patch"
docker run --rm --name cow-b-317-memory-build --cpuset-cpus=0-5 --cpus=6 --memory=6g --memory-swap=6g --entrypoint bash -v cow-b-283-kernel-build:/cache -v "$SRC:/src" -v "$OUT:/out" cow-b/283-profiler -c '
set -euo pipefail
cd /src
if command -v clang-format-19 >/dev/null; then clang-format-19 -i src/workerd/api/streams/queue.h src/workerd/api/streams/queue.c++ src/workerd/api/streams/standard.c++ src/workerd/threaded/threaded-server.c++; fi
run_bazel() { env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-after --host_jvm_args=-Xmx1536m "$@"; }
opts=(--config=release --jobs=3 --nostamp --disk_cache=/cache/actions-after --repository_cache=/cache/repositories --remote_verify_downloads)
run_bazel build "${opts[@]}" //src/workerd/threaded:coworkerd-threaded
cp bazel-bin/src/workerd/threaded/coworkerd-threaded /out/kernel/
sha256sum /out/kernel/coworkerd-threaded > /out/binary.sha256
set +e
run_bazel test "${opts[@]}" --local_test_jobs=1 --test_output=errors //src/workerd/api:streams/queue-test@ //src/workerd/api:streams/standard-test@ > /out/tests.log 2>&1
code=$?
set -e
printf "%s\n" "$code" > /out/tests.exit
run_bazel shutdown
exit "$code"
'
git -C "$SRC" diff --binary > "$OUT/source.patch"
cp LOCAL_ROOT/.local/share/cow-b/pre-review/283-evidence/production/kernel/workerd "$OUT/kernel/"
touch "$OUT/kernel/allowlist/coworkerd-syscalls-startup.txt" "$OUT/kernel/allowlist/coworkerd-syscalls-steady.txt"
