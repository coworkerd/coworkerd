#!/usr/bin/env bash
# Build the same executables as check, without running the suites a second time.
set -euo pipefail
cd "$(dirname "$0")/../.."
build="$PWD/build/production-calls"
mkdir -p "$build"
export CXX=${CXX:-clang++-19} CC=${CC:-clang-19}
link=-Wl,--gc-sections
plugin=(-shared -fPIC)
if [[ $(uname) == Darwin ]]; then
  link=-Wl,-dead_strip
  plugin+=(-undefined dynamic_lookup)
fi
"$CXX" -std=c++17 "${plugin[@]}" -I"$("${LLVM_CONFIG:-llvm-config-19}" --includedir)" \
  scripts/production-calls/collect.c++ -o "$build/collect.so"
cmake -S . -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_EXPORT_COMPILE_COMMANDS=ON \
  -DCMAKE_CXX_FLAGS_RELEASE="-O0 -DNDEBUG -ffunction-sections -fplugin=$build/collect.so" \
  -DCMAKE_EXE_LINKER_FLAGS="$link" "$@"
ninja -C "$build" -t query check | awk '/^    coworkerd[-a-z0-9_]*$/ { print $1 }' > "$build/targets"
test -s "$build/targets"
xargs cmake --build "$build" --target < "$build/targets"
