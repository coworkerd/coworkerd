#!/bin/bash
set -euo pipefail
R=LOCAL_ROOT/.local/share/cow-b/pre-review/283-evidence
ROOT=LOCAL_ROOT/codes/coworkerd-283-fixed-main
KERNEL=LOCAL_ROOT/codes/workerd-283-fixed-reader
docker run --rm --name cow-b-283-peer-test --cpuset-cpus=0-3 --cpus=4 --memory=2g -v "$ROOT:/workspace:ro" -v "$KERNEL:/kernel:ro" -v "$R:/evidence" -w /workspace coworkerd-toolchain-81 bash -c '
set -euo pipefail
sha256sum common/rpc-clock.h /kernel/src/workerd/threaded/session-read-boundary.h /evidence/node-read-independence.c++ > /evidence/bounded-audit/node-peer-inputs.sha256
clang++-19 -std=c++23 -O2 -pthread -Icommon -I/kernel/src/workerd/threaded -Ibuild/208-linux-arm64/_deps/capnproto-src/c++/src /evidence/node-read-independence.c++ -Lbuild/208-linux-arm64/_deps/capnproto-build/src/capnp -Lbuild/208-linux-arm64/_deps/capnproto-build/src/kj -lcapnp-rpc -lcapnp -lkj-async -lkj -o /evidence/bounded-audit/node-read-independence
/evidence/bounded-audit/node-read-independence
sha256sum -c /evidence/bounded-audit/node-peer-inputs.sha256
'
