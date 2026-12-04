#!/bin/bash
set -euo pipefail
R=LOCAL_ROOT/.local/share/cow-b/pre-review/283-evidence
ROOT=LOCAL_ROOT/codes/coworkerd-283-reader-one-copy
OLD=LOCAL_ROOT/codes/coworkerd-283-fixed-main
MODULES=LOCAL_ROOT/codes/coworkerd-208-owner-application/build/208-acceptance-r3-linux-cli/linux-cli/node_modules
mkdir -p "$ROOT/build" "$R/reader-one-copy-node/bin"
if [ ! -d "$ROOT/build/208-linux-arm64" ]; then cp -cR "$OLD/build/208-linux-arm64" "$ROOT/build/208-linux-arm64"; fi
git -C "$ROOT" rev-parse HEAD HEAD^{tree} > "$R/reader-one-copy-node/base-source.txt"
git -C "$ROOT" diff --binary > "$R/reader-one-copy-node/source.patch"
docker run --rm --name cow-b-283-reader-one-copy-build --cpuset-cpus=0-5 --cpus=6 --memory=5g -v "$ROOT:/workspace" -v "$R:/evidence" -v "$MODULES:/workspace/cli/node_modules:ro" -w /workspace coworkerd-toolchain-81 bash -c '
set -euo pipefail
export CC=clang-19 CXX=clang++-19
cmake -S . -B build/208-linux-arm64 -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=clang++-19 -DCMAKE_C_COMPILER=clang-19 -DCOWORKERD_TEST_WORKERD=/evidence/production/kernel/workerd
cmake --build build/208-linux-arm64 --target coworkerd -j3
cp build/208-linux-arm64/coworkerd /evidence/reader-one-copy-node/bin/
'
cp "$R/production/node-bin/coworkerd-apiserver" "$R/production/node-bin/coworkerd-launcher" "$R/reader-one-copy-node/bin/"
shasum -a 256 "$R/reader-one-copy-node/bin/"* > "$R/reader-one-copy-node/binary.sha256"
