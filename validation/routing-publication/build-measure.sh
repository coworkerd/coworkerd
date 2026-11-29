#!/usr/bin/env bash
set -euo pipefail
reports=$PWD/reports
mkdir -p "$reports"
candidate=$(cat validation/routing-publication/candidate-sha.txt)
baseline=51412a8bc5ec0a6bd65fddea58dce8e273352b2d
returned=0c431f2d040bbd9ea407c06b949341c8965c0661
printf 'candidate=%s\nbaseline=%s\nreturned=%s\n' "$candidate" "$baseline" "$returned" > "$reports/sources.txt"
git merge-base --is-ancestor "$candidate" HEAD
git diff --exit-code "$candidate" HEAD -- common node CMakeLists.txt
{
  printf '%s %s %s\n' "$RUNNER_NAME" "$ImageOS" "$ImageVersion"
  uname -a
  lscpu
  clang++-19 --version
} > "$reports/runner.txt"
cat >> CMakeLists.txt <<'CMAKE'

add_executable(routing-apply-probe EXCLUDE_FROM_ALL validation/routing-publication/routing-apply.c++)
target_link_libraries(routing-apply-probe PRIVATE common)
CMAKE
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCOWORKERD_TEST_WORKERD= >"$reports/configure.log" 2>&1
for variant in main returned candidate; do
  case "$variant" in
    main) revision=$baseline ;;
    returned) revision=$returned ;;
    candidate) revision=$candidate ;;
  esac
  for path in common/deployment.c++ common/deployment.h; do
    git show "$revision:$path" > "$path"
  done
  cmake --build build --target routing-apply-probe >"$reports/build-$variant.log" 2>&1
  cp build/routing-apply-probe "$reports/bin-$variant"
done
sha256sum "$reports"/bin-* > "$reports/binaries.sha256"
cat /proc/loadavg >> "$reports/runner.txt"
python3 validation/routing-publication/measure.py
cat /proc/loadavg >> "$reports/runner.txt"
rm "$reports"/bin-*
