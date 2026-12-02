#!/bin/bash
set -euo pipefail
R=/evidence
SRC=/runner/codes/workerd-283-flush-control
OUT="$R/flush-control-kernel"
mkdir -p "$OUT"
git -C "$SRC" rev-parse HEAD > "$OUT/source.txt"
test -z "$(git -C "$SRC" status --porcelain)"
docker run --rm --name cow-b-283-build-control --cpuset-cpus=0-5 --cpus=6 --memory=6g --memory-swap=6g \
 --entrypoint /bin/sh -v cow-b-283-kernel-build:/cache -v "$SRC:/src" -v "$R:/evidence" cow-b/283-profiler -c '
cd /src
run_bazel() { env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-after --host_jvm_args=-Xmx1536m "$@"; }
run_bazel build --config=release --jobs=3 --nostamp --disk_cache=/cache/actions-after --repository_cache=/cache/repositories --remote_verify_downloads //src/workerd/threaded:coworkerd-threaded
result=$?
if [ "$result" = 0 ]; then
 mkdir -p /evidence/flush-control-kernel/bin
 cp bazel-bin/src/workerd/threaded/coworkerd-threaded /evidence/flush-control-kernel/bin/
 sha256sum /evidence/flush-control-kernel/bin/coworkerd-threaded > /evidence/flush-control-kernel/binary.sha256
 run_bazel test --config=release --jobs=3 --nostamp --disk_cache=/cache/actions-after --repository_cache=/cache/repositories --remote_verify_downloads --test_output=errors @capnp-cpp//src/capnp:rpc-test @capnp-cpp//src/capnp:rpc-twoparty-test
 result=$?
 cp bazel-testlogs/external/+http+capnp-cpp/src/capnp/rpc-twoparty-test/test.log /evidence/flush-control-kernel/rpc-twoparty-test.log
fi
run_bazel shutdown
exit "$result"
'
