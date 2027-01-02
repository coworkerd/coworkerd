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
static pthread_barrier_t finish;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

static void writeValues(int value) {
  pthread_barrier_wait(&start);
  for (int i = 0; i < 100000; ++i) {
    if (synchronized) pthread_mutex_lock(&lock);
    shared = value;
    if (synchronized) pthread_mutex_unlock(&lock);
  }
  // Neither thread ends before both have written. With one write each, the
  // first thread could be gone before the second wrote, and the racing
  // control then came back clean about one run in four on the hosted runner.
  pthread_barrier_wait(&finish);
}

static void* worker(void*) {
  writeValues(1);
  return nullptr;
}

int main(int argc, char**) {
  synchronized = argc == 2;
  pthread_t thread;
  if (pthread_barrier_init(&start, nullptr, 2) || pthread_barrier_init(&finish, nullptr, 2) ||
      pthread_create(&thread, nullptr, worker, nullptr)) return 2;
  writeValues(2);
  if (pthread_join(thread, nullptr) || pthread_barrier_destroy(&start) || pthread_barrier_destroy(&finish)) return 3;
  return shared == 1 || shared == 2 ? 0 : 2;
}
CPP
"$cxx" -std=c++20 -O0 -g -pthread -fsanitize=thread "$build/tsan-control.c++" -o "$build/tsan-control"
# Each control runs several times: a control that is right only most of the
# time fails pull requests that have nothing to do with it.
rounds=20
for round in $(seq 1 "$rounds"); do
  clean=0
  race=0
  "$build/tsan-control" synchronized > "$build/tsan-synchronized.log" 2>&1 || clean=$?
  "$build/tsan-control" > "$build/tsan-race.log" 2>&1 || race=$?
  if [[ $clean != 0 || -s "$build/tsan-synchronized.log" || $race != 66 ]] ||
      ! grep -Fq 'ThreadSanitizer: data race' "$build/tsan-race.log"; then
    printf 'ThreadSanitizer controls, round %s of %s: synchronized exit %s, racing exit %s\n' \
      "$round" "$rounds" "$clean" "$race"
    cat "$build/tsan-synchronized.log" "$build/tsan-race.log"
    printf 'ThreadSanitizer runtime smoke failed before project tests.\n' >&2
    exit 1
  fi
done
printf 'ThreadSanitizer controls: %s rounds, synchronized clean and the race reported in each\n' "$rounds"

cmake -S "$root" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -DCMAKE_CXX_COMPILER="$cxx" \
  -DCMAKE_CXX_FLAGS='-fsanitize=thread -fno-omit-frame-pointer' \
  -DCMAKE_CXX_FLAGS_RELWITHDEBINFO='-O1 -g -DNDEBUG' \
  -DCMAKE_EXE_LINKER_FLAGS=-fsanitize=thread -DCOWORKERD_TEST_WORKERD=
cmake --build "$build" --target coworkerd-node-contract-test coworkerd-forwarding-loop-test coworkerd-loop-mailbox-test \
  coworkerd-durable-channel-test coworkerd-peer-sessions-test coworkerd-worker-history-test \
  coworkerd-websocket-transport-test coworkerd-native-grant-test coworkerd-ingress-control-test \
  coworkerd-data-owner-publication-test coworkerd-data-node-restore-test coworkerd-data-node-sessions-test \
  coworkerd-resident-http-test coworkerd-native-rpc-session-test coworkerd-usage-sampler-test \
  coworkerd-namespace-owner-test coworkerd-bucket-source-test coworkerd-manifest-cache-test \
  coworkerd-data-partner-files-test coworkerd-data-partner-log-test coworkerd-data-append-transfer-test
ctest --test-dir "$build" --no-tests=error --output-on-failure -R \
  '^node-(worker-history-slow|websocket-transport-(relay-coalesced-observation|peer-transfer)|websocket-binding-refill|managed-websocket-(input|grant)|invocation-lease-lifecycle)$'
ctest --test-dir "$build" --no-tests=error --output-on-failure -R '^node-(ingress-routing-|forwarding-loop-|asset-package-|peer-sessions-(binding-peer-attempt-races|peer-object-dispatch-races|published-peer-metrics)$)'
# Resident HTTP admission, sampled usage and replacement while old calls drain.
ctest --test-dir "$build" --no-tests=error --output-on-failure -R '^(node-(resident-http|native-rpc-session)|catalog-usage-sampler)$'
# Directory reads on serving loops and the manifest cache's I/O owner.
ctest --test-dir "$build" --no-tests=error --output-on-failure -R '^catalog-(bucket-source|manifest-cache)$'
# A grant can cross to the accepting loop as its caller disconnects or its session retires.
ctest --test-dir "$build" --no-tests=error --output-on-failure -R \
  '^node-((native|durable)-grant-owner|binding-(open-drain|upgrade-handoff)|ingress-execution-(control|http)|native-upgrade-response)$'
# The registered partner journal, append and reassembly paths.
ctest --test-dir "$build" --no-tests=error --output-on-failure --repeat until-fail:20 -R '^data-partner-files$'
ctest --test-dir "$build" --no-tests=error --output-on-failure --repeat until-fail:20 -R '^data-partner-log$'
ctest --test-dir "$build" --no-tests=error --output-on-failure --repeat until-fail:20 -R '^data-append-transfer$'
# Close either end while the other loop is waking it to deliver a message.
ctest --test-dir "$build" --no-tests=error --output-on-failure --repeat until-fail:20 -R '^node-loop-mailbox-in-flight$'
# The durable log on its thread, with the control loop's end of it.
ctest --test-dir "$build" --no-tests=error --output-on-failure -E '^node-loop-mailbox-in-flight$' -R \
  '^(node-loop-mailbox-.*|durable-(shard-leaves|epoch-command|bounded-stop|process-end|object-(news|boundary)|peer-(sessions(-end)?|inbox|connect-capabilities)|log-(ends-in-flight|cannot-go-on|stands-still|loop-trace)))$'

# Registered data sessions share the listener and log loop lifetimes above.
ctest --test-dir "$build" --no-tests=error --output-on-failure -R '^data-node-sessions$'

# Cover registered restore authority and the node port's restore admission.
ctest --test-dir "$build" --no-tests=error --output-on-failure -R '^data-node-restore$'
ctest --test-dir "$build" --no-tests=error --output-on-failure -R '^(data-node-port|namespace-owner)$'

# A stalled scratch write must leave another owner's flush free to complete.
# Reopened owners consult the node's shared history of failed copies and oversized inputs.
ctest --test-dir "$build" --no-tests=error --output-on-failure -R '^data-owner-(publication|mixed-version|opening-(decoded|encoded|count|run|stream))$'
