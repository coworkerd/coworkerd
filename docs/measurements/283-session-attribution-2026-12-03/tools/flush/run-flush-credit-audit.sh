#!/bin/bash
set -euo pipefail
R=/evidence
mkdir -p "$R/flush-credit-audit"
python3 - "$R" <<'PY'
import hashlib,json,sys
from pathlib import Path
r=Path(sys.argv[1]);out={}
for side in ['control','candidate']:
 d=r/('flush-credit-'+side+'-src');out[side]={name:hashlib.sha256((d/name).read_bytes()).hexdigest()for name in ['src/capnp/rpc-twoparty.c++','src/capnp/rpc-twoparty-test.c++']}
assert out['control']['src/capnp/rpc-twoparty-test.c++']==out['candidate']['src/capnp/rpc-twoparty-test.c++'];(r/'flush-credit-audit/source-hashes.json').write_text(json.dumps(out,indent=2)+'\n')
PY
docker run --rm --name cow-b-283-flush-credit-audit --cpuset-cpus=0-5 --cpus=6 --memory=6g --memory-swap=6g --entrypoint /bin/sh \
 -v cow-b-283-kernel-build:/cache -v /runner/codes/workerd-283-flush-control:/src -v "$R:/evidence" cow-b/283-profiler -c '
cd /src
run_bazel() { env -i HOME=/cache/home PATH=/cache/tools:/usr/bin:/bin LANG=C.UTF-8 /cache/tools/bazel --nosystem_rc --nohome_rc --output_user_root=/cache/bazel-after --host_jvm_args=-Xmx1536m "$@"; }
for side in control candidate; do
 run_bazel test --config=release --jobs=3 --nostamp --disk_cache=/cache/actions-after --repository_cache=/cache/repositories --remote_verify_downloads --override_repository=+http+capnp-cpp=/evidence/flush-credit-$side-src --test_output=all --test_arg=--verbose @capnp-cpp//src/capnp:rpc-twoparty-test > /evidence/flush-credit-audit/$side.log 2>&1
 code=$?
 printf "%s\n" "$code" > /evidence/flush-credit-audit/$side.exit
 cp bazel-testlogs/external/+http+capnp-cpp/src/capnp/rpc-twoparty-test/test.log /evidence/flush-credit-audit/$side-test.log
 done
run_bazel shutdown
'
