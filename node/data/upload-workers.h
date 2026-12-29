#pragma once

#include <kj/async.h>
#include <kj/debug.h>

#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace coworkerd::data {

// One job per staging permit. Workers receive immutable pins and owned
// scratch only. Cancellation drops a queued job or lets a running read
// finish with its permit still held, without touching the LOG owner.
class StagingWorkers {
public:
  explicit StagingWorkers(unsigned count) {
    try {
      for (unsigned i = 0; i < count; ++i) threads.emplace_back([this] { run(); });
    } catch (...) {
      stop();
      throw;
    }
  }
  ~StagingWorkers() { stop(); }

  static StagingWorkers& instance() {
    // Each active scratch permit can have one job in flight.
    static StagingWorkers workers(4);
    return workers;
  }

  // Packing must progress while all compaction slots wait on scratch. These
  // also read back the records that an owner does not keep in memory.
  static StagingWorkers& packers() {
    static StagingWorkers workers(2);
    return workers;
  }

  void dispose(std::function<void()> work) {
    {
      std::lock_guard guard(lock);
      queue.emplace_front([work = std::move(work)] {
        KJ_IF_SOME(error, kj::runCatchingExceptions([&] { work(); })) {
          KJ_LOG(ERROR, "failed to dispose cancelled upload scratch", error);
        }
      });
    }
    changed.notify_one();
  }

  kj::Promise<void> submit(std::function<void()> work) {
    auto pair = kj::newPromiseAndCrossThreadFulfiller<void>();
    {
      std::lock_guard guard(lock);
      queue.emplace_back([work = std::move(work), done = kj::mv(pair.fulfiller)]() mutable {
        if (!done->isWaiting()) return;
        auto failure = kj::runCatchingExceptions([&] { work(); });
        work = {};
        KJ_IF_SOME(error, failure) {
          done->reject(kj::mv(error));
        } else {
          done->fulfill();
        }
      });
    }
    changed.notify_one();
    return kj::mv(pair.promise);
  }

private:
  std::mutex lock;
  std::condition_variable changed;
  bool stopping = false;
  std::deque<kj::Function<void()>> queue;
  std::vector<std::thread> threads;

  void run() {
    for (;;) {
      std::unique_lock guard(lock);
      changed.wait(guard, [&] { return stopping || !queue.empty(); });
      if (queue.empty()) return;
      auto job = kj::mv(queue.front());
      queue.pop_front();
      guard.unlock();
      job();
    }
  }

  void stop() {
    {
      std::lock_guard guard(lock);
      stopping = true;
    }
    changed.notify_all();
    for (auto& worker: threads) worker.join();
  }
};

}  // namespace coworkerd::data
