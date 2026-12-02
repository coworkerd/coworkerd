#!/bin/bash
set -euo pipefail
ROOT=/runner/codes/coworkerd-283-buffered
STATE=/evidence
OUT="$STATE/node-experiments/after-control"
mkdir -p "$ROOT/build"
mkdir "$OUT"
test -z "$(git -C "$ROOT" status --porcelain --untracked-files=no)"
git -C "$ROOT" rev-parse HEAD HEAD^{tree} > "$OUT/source.txt"
cp -R /runner/codes/coworkerd-283-parent/build/208-linux-arm64 "$ROOT/build/208-linux-arm64"
docker run --rm --name cow-b-283-node-control --cpus=6 --cpuset-cpus=0-5 --memory=5g -v "$ROOT:/workspace" -w /workspace coworkerd-toolchain-81 bash -lc 'cmake -S . -B build/208-linux-arm64 -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=clang++-19 -DCMAKE_C_COMPILER=clang-19 && cmake --build build/208-linux-arm64 --target coworkerd -j3'
cp "$ROOT/build/208-linux-arm64/coworkerd" "$OUT/coworkerd"
shasum -a 256 "$OUT/coworkerd" > "$OUT/sha256.txt"
cp "$ROOT/build/208-linux-arm64/CMakeCache.txt" "$OUT/"
git -C "$ROOT" diff --exit-code
