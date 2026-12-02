#!/bin/bash
set -euo pipefail
R=/evidence
SOURCE=/runner/codes/workerd-283-stages
OUT="$R/diagnostic-kernels/ordinary-test"
mkdir "$OUT"
git -C "$SOURCE" rev-parse HEAD HEAD^{tree} > "$OUT/source.txt"
test -z "$(git -C "$SOURCE" status --porcelain)"
docker run --rm --name cow-b-283-ordinary-test-build --cpuset-cpus=0-5 --cpus=6 --memory=6g --memory-swap=6g --entrypoint /bin/sh -v cow-b-283-kernel-build:/cache -v "$SOURCE:/src" -v "$R:/evidence" cow-b/283-profiler -c 'cd /src; env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-after --host_jvm_args=-Xmx1536m build --config=release --jobs=3 --nostamp --disk_cache=/cache/actions-after --repository_cache=/cache/repositories --remote_verify_downloads //src/workerd/threaded:coworkerd-threaded-ordinary-test; result=$?; if [ "$result" = 0 ]; then cp bazel-bin/src/workerd/threaded/coworkerd-threaded-ordinary-test /evidence/diagnostic-kernels/ordinary-test/; sha256sum /evidence/diagnostic-kernels/ordinary-test/coworkerd-threaded-ordinary-test; fi; env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-after --host_jvm_args=-Xmx1536m shutdown; exit "$result"'
shasum -a256 "$OUT/coworkerd-threaded-ordinary-test" > "$OUT/sha256.txt"
