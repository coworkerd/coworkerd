#pragma once

#include "event-loop.h"
#include "loop-mailbox.h"

#include <kj/async-io.h>
#include <atomic>
#include <future>
#include <optional>
#include <thread>
#include <utility>

namespace coworkerd {

enum class PackageRequest { ASSET, CODE };

// The package backend owns its cache, network client and promises on one
// thread. The sender can drop its result without waiting for a disk operation
// or cancelling a manifest load shared with other callers.
template <typename Backend>
class PackageIo final {
  struct Owner final: kj::TaskSet::ErrorHandler {
    Owner(Backend& backend, kj::PromiseFulfiller<void>& failed)
        : backend(backend), failed(failed), tasks(*this) {}
    void taskFailed(kj::Exception&& error) override { failed.reject(kj::mv(error)); }
    Backend& backend;
    kj::PromiseFulfiller<void>& failed;
    kj::TaskSet tasks;
  };
  using Mailbox = LoopMailbox<Owner>;

  // Held until the queued entry is discarded or its work is complete,
  // including when the caller has already cancelled.
  struct Credit {
    explicit Credit(std::atomic<size_t>& count): count(&count) {}
    Credit(Credit&& other): count(std::exchange(other.count, nullptr)) {}
    ~Credit() { if (count) count->fetch_sub(1, std::memory_order_relaxed); }
    std::atomic<size_t>* count;
  };

  template <typename T, typename Function>
  struct Request final: Mailbox::Entry {
    Request(Credit credit, Function function, kj::Own<kj::CrossThreadPromiseFulfiller<T>> answer)
        : credit(std::move(credit)), function(std::move(function)), answer(kj::mv(answer)) {}

    void deliver(LoopEnd<Owner>& end, kj::Own<typename Mailbox::Entry>& self) override {
      if (!answer->isWaiting()) return;
      end.side.tasks.add(kj::evalNow([&] { return function(end.side.backend); }).then(
          [this](T result) { answer->fulfill(kj::mv(result)); },
          [this](kj::Exception&& error) { answer->reject(kj::mv(error)); }).attach(kj::mv(self)));
    }

    Credit credit;
    Function function;
    kj::Own<kj::CrossThreadPromiseFulfiller<T>> answer;
  };

  template <typename Function>
  struct Update final: Mailbox::Entry {
    explicit Update(Function function): function(std::move(function)) {}
    void deliver(LoopEnd<Owner>& end, kj::Own<typename Mailbox::Entry>&) override { function(end.side.backend); }
    Function function;
  };

public:
  // Asset reads carry bytes back and stay bounded on their own count. Code
  // requests (`ensureCode`, bounded by the call's deadline, and `source`) are
  // counted separately with a high fuse only, so neither kind's admission
  // count can block admission of the other. Both kinds still wait on the same
  // owner in arrival order.
  static constexpr size_t MAX_PENDING_FOR_ASSETS = 48;
  static constexpr size_t MAX_PENDING_FOR_CODE = 65536;
  static constexpr auto CAPACITY_REASON = "package I/O capacity reached";

  template <typename Factory>
  explicit PackageIo(Factory makeBackend,
      size_t maxPendingAssets = MAX_PENDING_FOR_ASSETS,
      size_t maxPendingCode = MAX_PENDING_FOR_CODE)
      : maxPendingAssets(maxPendingAssets), maxPendingCode(maxPendingCode) {
    std::promise<std::optional<kj::Exception>> started;
    auto ready = started.get_future();
    auto stopped = kj::newPromiseAndCrossThreadFulfiller<void>();
    exited = kj::mv(stopped.promise);
    auto exit = std::make_shared<kj::Own<kj::CrossThreadPromiseFulfiller<void>>>(kj::mv(stopped.fulfiller));
    thread = std::thread([this, makeBackend = std::move(makeBackend), started = std::move(started), exit]() mutable {
      bool ownerStarted = false;
      try {
        auto io = kj::setupAsyncIo();
        configureNodeEventLoop(io.waitScope);
        auto backend = makeBackend(*io.provider);
        auto failed = kj::newPromiseAndFulfiller<void>();
        Owner owner(backend, *failed.fulfiller);
        LoopEnd<Owner> receiver(owner, mailbox, io.provider->getTimer(), owner);
        started.set_value(std::nullopt);
        ownerStarted = true;
        receiver.closed().exclusiveJoin(kj::mv(failed.promise)).wait(io.waitScope);
        (*exit)->fulfill();
      } catch (...) {
        mailbox->close();
        // The thrown KJ exception belongs to its originating thread. Pass
        // the exception value, then throw it anew on the initiating loop.
        auto error = kj::getCaughtExceptionAsKj();
        if (ownerStarted) (*exit)->reject(kj::mv(error));
        else started.set_value(kj::mv(error));
      }
    });
    try {
      if (auto error = ready.get()) kj::throwFatalException(kj::mv(*error));
    } catch (...) {
      thread.join();
      throw;
    }
  }

  ~PackageIo() {
    mailbox->close();
    thread.join();
  }

  kj::Promise<void> watch() { return kj::mv(exited); }

  template <typename T, typename Function, typename Refuse>
  kj::Promise<T> request(PackageRequest kind, Function function, Refuse refuse) {
    const bool isAsset = kind == PackageRequest::ASSET;
    auto& counter = isAsset ? pendingAssets : pendingCode;
    const auto limit = isAsset ? maxPendingAssets : maxPendingCode;
    auto count = counter.load(std::memory_order_relaxed);
    do {
      if (count >= limit) return refuse();
    } while (!counter.compare_exchange_weak(count, count + 1, std::memory_order_relaxed));
    Credit credit(counter);
    auto answer = kj::newPromiseAndCrossThreadFulfiller<T>();
    mailbox->post(kj::heap<Request<T, Function>>(std::move(credit), std::move(function), kj::mv(answer.fulfiller)));
    return kj::mv(answer.promise);
  }

  template <typename Function>
  void update(Function function) {
    mailbox->post(kj::heap<Update<Function>>(std::move(function)));
  }

private:
  const size_t maxPendingAssets;
  const size_t maxPendingCode;
  std::atomic<size_t> pendingAssets{0};
  std::atomic<size_t> pendingCode{0};
  kj::Promise<void> exited = kj::NEVER_DONE;
  const std::shared_ptr<Mailbox> mailbox = std::make_shared<Mailbox>();
  std::thread thread;
};

} // namespace coworkerd
