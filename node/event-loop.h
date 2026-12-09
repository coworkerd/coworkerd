#pragma once

#include "shutdown-signals.h"

#include <kj/async.h>
#include <kj/async-unix.h>
#include <kj/debug.h>
#include <kj/timer.h>

#include <csignal>
#include <cstring>
#include <unistd.h>

namespace coworkerd {

// A connection burst can keep the continuation queue runnable for a long time.
// Poll ready I/O between batches so established connections make progress.
// Every poll is an epoll_wait and a clock read (on hosts whose clock is not in
// the vDSO, another system call), so it runs every NODE_BUSY_POLL_INTERVAL
// turns, not every other one: at 1 the node's main thread made about 500 of
// its 619 system calls per request on a host with an hpet clock source.
constexpr uint NODE_BUSY_POLL_INTERVAL = 64;
inline void configureNodeEventLoop(kj::WaitScope& scope) {
  scope.setBusyPollInterval(NODE_BUSY_POLL_INTERVAL);
}

// Give established connections first use of ready I/O without requiring the
// loop to become idle while they keep making progress.
inline kj::Promise<void> yieldForIngress(kj::Timer& timer) {
  return kj::yieldUntilWouldSleep().exclusiveJoin(timer.afterDelay(1 * kj::MILLISECONDS));
}

inline bool descriptorLimitError(const kj::Exception& error) {
  // This KJ API preserves the syscall category and strerror, without exposing errno.
  return error.getType() == kj::Exception::Type::OVERLOADED &&
      (error.getDescription().contains(strerror(EMFILE)) || error.getDescription().contains(strerror(ENFILE)));
}

// True for the first call in a turn of the event loop and false for the later ones of the same turn: work that
// several callers of one turn ask for (the process pool's refresh(), several times a request) is done once. The
// turn ends with the events queued so far (kj::evalLater).
class OncePerTurn {
public:
  explicit OncePerTurn(kj::TaskSet& tasks): tasks(tasks) {}
  bool first() {
    if (done) return false;
    done = true;
    tasks.add(kj::evalLater([this]() { done = false; }));
    return true;
  }

private:
  kj::TaskSet& tasks;
  bool done = false;
};


}  // namespace coworkerd
