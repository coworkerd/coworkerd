#!/bin/bash
set -euo pipefail
R=/evidence
ROOT=/runner/codes/coworkerd-283-pipeline
OUT="$R/node-experiments/${1:-after-pipeline}"
mkdir -p "$ROOT/build"
mkdir "$OUT"
if [ ! -d "$ROOT/build/208-linux-arm64" ]; then
 cp -R /runner/codes/coworkerd-283-stage-after/build/208-linux-arm64 "$ROOT/build/208-linux-arm64"
fi
git -C "$ROOT" rev-parse HEAD HEAD^{tree} > "$OUT/source.txt"
git -C "$ROOT" diff --binary > "$OUT/diagnostic.patch"
docker run --rm --name cow-b-283-pipeline-build --cpus=6 --cpuset-cpus=0-5 --memory=5g -v "$ROOT:/workspace" -w /workspace coworkerd-toolchain-81 bash -lc 'cmake -S . -B build/208-linux-arm64 -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=clang++-19 -DCMAKE_C_COMPILER=clang-19 && cmake --build build/208-linux-arm64 --target coworkerd coworkerd-native-rpc-session-test -j3 && build/208-linux-arm64/coworkerd-native-rpc-session-test'
cp "$ROOT/build/208-linux-arm64/coworkerd" "$OUT/"
cp "$ROOT/build/208-linux-arm64/coworkerd-native-rpc-session-test" "$OUT/"
cp "$ROOT/build/208-linux-arm64/CMakeCache.txt" "$OUT/"
shasum -a256 "$OUT/coworkerd" "$OUT/coworkerd-native-rpc-session-test" > "$OUT/sha256.txt"
git -C "$ROOT" diff --binary > "$OUT/post-build.patch"
cmp "$OUT/diagnostic.patch" "$OUT/post-build.patch"
