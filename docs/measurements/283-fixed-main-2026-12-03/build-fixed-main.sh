#!/bin/bash
set -euo pipefail
R=LOCAL_ROOT/.local/share/cow-b/pre-review/283-evidence
ROOT=LOCAL_ROOT/codes/coworkerd-283-fixed-main
OLD=LOCAL_ROOT/codes/coworkerd-296-portable-growth
MODULES=LOCAL_ROOT/codes/coworkerd-208-owner-application/build/208-acceptance-r3-linux-cli/linux-cli/node_modules
mkdir -p "$ROOT/build" "$R/fixed-main/node-bin"
if [ ! -d "$ROOT/build/208-linux-arm64" ]; then cp -cR "$OLD/build/208-linux-arm64" "$ROOT/build/208-linux-arm64"; fi
git -C "$ROOT" rev-parse HEAD HEAD^{tree} > "$R/fixed-main/product-source.txt"
docker run --rm --name cow-b-296-fixed-main-build --cpuset-cpus=0-5 --cpus=6 --memory=5g -v "$ROOT:/workspace" -v "$R:/evidence" -v "LOCAL_ROOT/codes/coworkerd-296-portable-growth/build/kernel/kernel-9f375320addb-run-47065558129-1/linux-arm64/287535272f7e5a1302bd961a79c32453cda0fb5f91a07fe32bede874255c242d:/kernel:ro" -v "$MODULES:/workspace/cli/node_modules:ro" -w /workspace coworkerd-toolchain-81 bash -c '
set -euo pipefail
export CC=clang-19 CXX=clang++-19
cmake -S . -B build/208-linux-arm64 -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=clang++-19 -DCMAKE_C_COMPILER=clang-19 -DCOWORKERD_TEST_WORKERD=/kernel/workerd
cmake --build build/208-linux-arm64 --target coworkerd coworkerd-apiserver coworkerd-launcher coworkerd-platform-test -j3
for name in coworkerd coworkerd-apiserver coworkerd-launcher coworkerd-platform-test; do cp build/208-linux-arm64/$name /evidence/fixed-main/node-bin/; done
sha256sum /evidence/fixed-main/node-bin/* > /evidence/fixed-main/node-binaries.sha256
'
