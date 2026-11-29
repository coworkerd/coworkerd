#!/usr/bin/env bash
set -euo pipefail
reports=$PWD/reports
probe=$RUNNER_TEMP/routing-tsan
mkdir -p "$reports" "$probe"

# Replay the earlier probe once and preserve the code, diagnostic and compiler IR.
cat > "$probe/original.c++" <<'CPP'
#include <thread>
volatile int shared;
int main() {
  std::thread worker([] { shared = 1; });
  shared = 2;
  worker.join();
}
CPP
clang++-19 -O1 -g -pthread -fsanitize=thread -S -emit-llvm "$probe/original.c++" -o "$reports/original.ll"
clang++-19 -O1 -g -pthread -fsanitize=thread "$probe/original.c++" -o "$probe/original"
original=0
"$probe/original" > "$reports/original.log" 2>&1 || original=$?
printf 'original=%s\n' "$original" | tee "$reports/smoke-status.txt"

cat > "$probe/control.c" <<'C'
#include <pthread.h>
static int shared;
static pthread_barrier_t start;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static int synchronized;

static void write_value(int value) {
  if (synchronized) pthread_mutex_lock(&lock);
  shared = value;
  if (synchronized) pthread_mutex_unlock(&lock);
}

static void *worker(void *unused) {
  pthread_barrier_wait(&start);
  write_value(1);
  return unused;
}

int main(int argc, char **argv) {
  pthread_t thread;
  synchronized = argc == 2;
  if (pthread_barrier_init(&start, 0, 2) || pthread_create(&thread, 0, worker, 0)) return 2;
  pthread_barrier_wait(&start);
  write_value(2);
  if (pthread_join(thread, 0) || pthread_barrier_destroy(&start)) return 3;
  return shared == 1 || shared == 2 ? 0 : 4;
}
C
clang-19 -O0 -g -pthread -fsanitize=thread -S -emit-llvm "$probe/control.c" -o "$reports/control.ll"
grep -F 'call void @__tsan_write4(ptr @shared)' "$reports/control.ll"
clang-19 -O0 -g -pthread -fsanitize=thread "$probe/control.c" -o "$probe/control"
safe=0
race=0
"$probe/control" synchronized > "$reports/synchronized.log" 2>&1 || safe=$?
"$probe/control" > "$reports/known-race.log" 2>&1 || race=$?
printf 'synchronized=%s\nknown_race=%s\n' "$safe" "$race" | tee -a "$reports/smoke-status.txt"
cat "$reports/synchronized.log" "$reports/known-race.log"
test "$safe" = 0
test ! -s "$reports/synchronized.log"
test "$race" = 66
grep -F 'ThreadSanitizer: data race' "$reports/known-race.log"
