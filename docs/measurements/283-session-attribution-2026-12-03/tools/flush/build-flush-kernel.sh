#!/bin/bash
set -euo pipefail
R=/evidence
SRC=/runner/codes/workerd-283-flush-later
OUT="$R/flush-later-kernel"
mkdir -p "$OUT"
git -C "$SRC" rev-parse HEAD > "$OUT/base-source.txt"
git -C "$SRC" diff --binary > "$OUT/source-diff.patch"
cp "$SRC/patches/capnp/0001-flush-queued-rpc-messages-with-evalLater.patch" "$OUT/dependency.patch"
python3 - "$SRC" "$OUT" <<'PY'
import hashlib,json,sys
from pathlib import Path
s,o=map(Path,sys.argv[1:]);files=['build/deps/deps.jsonc','build/deps/gen/deps.MODULE.bazel','patches/capnp/0001-flush-queued-rpc-messages-with-evalLater.patch'];(o/'source-file-hashes.json').write_text(json.dumps({f:hashlib.sha256((s/f).read_bytes()).hexdigest()for f in files},indent=2)+'\n')
PY
docker run --rm --name cow-b-283-build-flush --cpuset-cpus=0-5 --cpus=6 --memory=6g --memory-swap=6g \
 --entrypoint /bin/sh -v cow-b-283-kernel-build:/cache -v "$SRC:/src" -v "$R:/evidence" cow-b/283-profiler -c '
cd /src
run_bazel() { env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-after --host_jvm_args=-Xmx1536m "$@"; }
run_bazel build --config=release --jobs=3 --nostamp --disk_cache=/cache/actions-after --repository_cache=/cache/repositories --remote_verify_downloads //src/workerd/threaded:coworkerd-threaded
result=$?
if [ "$result" = 0 ]; then
 mkdir -p /evidence/flush-later-kernel/bin
 cp bazel-bin/src/workerd/threaded/coworkerd-threaded /evidence/flush-later-kernel/bin/
 sha256sum /evidence/flush-later-kernel/bin/coworkerd-threaded > /evidence/flush-later-kernel/binary.sha256
 run_bazel test --config=release --jobs=3 --nostamp --disk_cache=/cache/actions-after --repository_cache=/cache/repositories --remote_verify_downloads --test_output=errors @capnp-cpp//src/capnp:rpc-test @capnp-cpp//src/capnp:rpc-twoparty-test
 result=$?
fi
run_bazel shutdown
exit "$result"
'
python3 - "$SRC" "$OUT" <<'PY'
import hashlib,json,sys
from pathlib import Path
s,o=map(Path,sys.argv[1:]);before=json.loads((o/'source-file-hashes.json').read_text());assert all(hashlib.sha256((s/f).read_bytes()).hexdigest()==sha for f,sha in before.items());(o/'source-unchanged-through-build').write_text('true\n')
PY
