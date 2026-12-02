#!/bin/bash
set -euo pipefail
ROOT="$1"
LABEL="$2"
STATE=/evidence
OUT="$STATE/node-experiments/$LABEL"
mkdir "$OUT"
mkdir -p "$ROOT/build"
if [ ! -d "$ROOT/build/208-linux-arm64" ]; then
 cp -R /runner/codes/coworkerd-283-buffered/build/208-linux-arm64 "$ROOT/build/208-linux-arm64"
fi
git -C "$ROOT" rev-parse HEAD HEAD^{tree} > "$OUT/source.txt"
git -C "$ROOT" diff --binary > "$OUT/diagnostic.patch"
git -C "$ROOT" diff --check
docker run --rm --name "cow-b-283-$LABEL" --cpus=6 --cpuset-cpus=0-5 --memory=5g -v "$ROOT:/workspace" -w /workspace coworkerd-toolchain-81 bash -lc 'cmake -S . -B build/208-linux-arm64 -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=clang++-19 -DCMAKE_C_COMPILER=clang-19 && cmake --build build/208-linux-arm64 --target coworkerd -j3'
cp "$ROOT/build/208-linux-arm64/coworkerd" "$OUT/coworkerd"
shasum -a 256 "$OUT/coworkerd" > "$OUT/sha256.txt"
cp "$ROOT/build/208-linux-arm64/CMakeCache.txt" "$OUT/"
git -C "$ROOT" diff --binary > "$OUT/post-build.patch"
cmp "$OUT/diagnostic.patch" "$OUT/post-build.patch"
