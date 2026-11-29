#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
build="${1:-$root/build/routing-tsan}"
cxx="${CXX:-clang++-19}"
export TSAN_OPTIONS="halt_on_error=1:exitcode=66"
if symbolizer="$(command -v llvm-symbolizer-19)"; then
  export TSAN_OPTIONS="$TSAN_OPTIONS:external_symbolizer_path=$symbolizer"
fi
mkdir -p "$build"

# Prove that the runtime reports a race and that it starts cleanly on the same
# machine with synchronization. A runtime startup failure is a smoke failure.
cat > "$build/tsan-control.c++" <<'CPP'
#include <pthread.h>

static int shared;
static bool synchronized;
static pthread_barrier_t start;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

static void writeValue(int value) {
  pthread_barrier_wait(&start);
  if (synchronized) pthread_mutex_lock(&lock);
  shared = value;
  if (synchronized) pthread_mutex_unlock(&lock);
}

static void* worker(void*) {
  writeValue(1);
  return nullptr;
}

int main(int argc, char**) {
  synchronized = argc == 2;
  pthread_t thread;
  if (pthread_barrier_init(&start, nullptr, 2) || pthread_create(&thread, nullptr, worker, nullptr)) return 2;
  writeValue(2);
  if (pthread_join(thread, nullptr) || pthread_barrier_destroy(&start)) return 3;
  return shared == 1 || shared == 2 ? 0 : 2;
}
CPP
"$cxx" -std=c++20 -O0 -g -pthread -fsanitize=thread "$build/tsan-control.c++" -o "$build/tsan-control"
clean=0
race=0
"$build/tsan-control" synchronized > "$build/tsan-synchronized.log" 2>&1 || clean=$?
"$build/tsan-control" > "$build/tsan-race.log" 2>&1 || race=$?
printf 'ThreadSanitizer controls: synchronized exit %s, racing exit %s\n' "$clean" "$race"
cat "$build/tsan-synchronized.log" "$build/tsan-race.log"
if [[ $clean != 0 || -s "$build/tsan-synchronized.log" || $race != 66 ]] ||
    ! grep -Fq 'ThreadSanitizer: data race' "$build/tsan-race.log"; then
  printf 'ThreadSanitizer runtime smoke failed before project tests.\n' >&2
  exit 1
fi

cmake -S "$root" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -DCMAKE_CXX_COMPILER="$cxx" \
  -DCMAKE_CXX_FLAGS='-fsanitize=thread -fno-omit-frame-pointer' \
  -DCMAKE_CXX_FLAGS_RELWITHDEBINFO='-O1 -g -DNDEBUG' \
  -DCMAKE_EXE_LINKER_FLAGS=-fsanitize=thread -DCOWORKERD_TEST_WORKERD=
cmake --build "$build" --target coworkerd-node-contract-test coworkerd-forwarding-loop-test
ctest --test-dir "$build" --no-tests=error --output-on-failure -R '^node-(ingress-routing-|forwarding-loop-)'
