#!/bin/bash
set -euo pipefail
R=${COWORKERD_283_EVIDENCE:?set an absolute evidence directory}
chmod +x "$R/bazelisk-linux-arm64"
for side in after parent; do
  archive="$R/kernel-cache-$side/actions.tar.zst"
  test -f "$archive"
  shasum -a 256 "$archive" > "$R/kernel-cache-$side/archive.sha256"
  docker run --rm --entrypoint /bin/sh -v cow-b-283-kernel-build:/cache cow-b/283-profiler -c "mkdir -p /cache/actions-$side /cache/home /cache/tools"
  if ! docker run --rm --entrypoint /bin/sh -v cow-b-283-kernel-build:/cache cow-b/283-profiler -c "test -d /cache/actions-$side/ac"; then
  zstd -dc "$archive" | docker run --rm -i --entrypoint /bin/sh -v cow-b-283-kernel-build:/cache cow-b/283-profiler -c "tar --no-same-owner --no-same-permissions -xf - -C /cache/actions-$side ac cas"
  fi
  source=${COWORKERD_283_KERNEL_AFTER:?set after diagnostic checkout}
  if [ "$side" = parent ]; then source=${COWORKERD_283_KERNEL_PARENT:?set parent diagnostic checkout}; fi
  git -C "$source" rev-parse HEAD > "$R/kernel-cache-$side/diagnostic-commit"
  git -C "$source" status --porcelain > "$R/kernel-cache-$side/source-status"
  test ! -s "$R/kernel-cache-$side/source-status"
  docker run --rm --name "cow-b-283-build-$side" --cpuset-cpus=0-5 --cpus=6 --memory=6g --memory-swap=6g \
    --entrypoint /bin/sh -v cow-b-283-kernel-build:/cache -v "$source:/src" -v "$R:/evidence" \
    cow-b/283-profiler -c "cp /evidence/bazelisk-linux-arm64 /cache/tools/bazel; chmod +x /cache/tools/bazel; cd /src; env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-$side --host_jvm_args=-Xmx1536m build --config=release --jobs=3 --nostamp --disk_cache=/cache/actions-$side --repository_cache=/cache/repositories --remote_verify_downloads //src/workerd/threaded:coworkerd-threaded; result=\$?; if [ \$result = 0 ]; then mkdir -p /evidence/diagnostic-kernels/$side; cp bazel-bin/src/workerd/threaded/coworkerd-threaded /evidence/diagnostic-kernels/$side/; sha256sum /evidence/diagnostic-kernels/$side/coworkerd-threaded; fi; env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-$side --host_jvm_args=-Xmx1536m shutdown; exit \$result" \
    > "$R/kernel-cache-$side/build.log" 2>&1
done
