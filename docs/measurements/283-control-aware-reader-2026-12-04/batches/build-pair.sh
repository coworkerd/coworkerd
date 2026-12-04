#!/bin/bash
set -euo pipefail
R=LOCAL_ROOT/.local/share/cow-b/pre-review/283-evidence
for SIDE in baseline candidate; do
 SRC=LOCAL_ROOT/codes/workerd-283-batch-$SIDE
 OUT=$R/reader-batch-$SIDE
 mkdir -p "$OUT/kernel/allowlist"
 git -C "$SRC" rev-parse HEAD HEAD^{tree} > "$OUT/base-source.txt"
 git -C "$SRC" diff --binary > "$OUT/source.patch"
 cp "$SRC/src/workerd/threaded/batch-trace.h" "$OUT/batch-trace.h"
 docker run --rm --cpuset-cpus=0-5 --cpus=6 --memory=6g --memory-swap=6g --entrypoint bash -v cow-b-283-kernel-build:/cache -v "$SRC:/src" -v "$OUT:/out" cow-b/283-profiler -c '
set -euo pipefail
cd /src
run_bazel() { env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-after --host_jvm_args=-Xmx1536m "$@"; }
opts=(--config=release --jobs=3 --nostamp --disk_cache=/cache/actions-after --repository_cache=/cache/repositories --remote_verify_downloads)
run_bazel build "${opts[@]}" //src/workerd/threaded:coworkerd-threaded
cp bazel-bin/src/workerd/threaded/coworkerd-threaded /out/kernel/
sha256sum /out/kernel/coworkerd-threaded > /out/binary.sha256
run_bazel shutdown
'
 cp "$R/reader-clock-final/kernel/workerd" "$OUT/kernel/"
 touch "$OUT/kernel/allowlist/coworkerd-syscalls-startup.txt" "$OUT/kernel/allowlist/coworkerd-syscalls-steady.txt"
done
