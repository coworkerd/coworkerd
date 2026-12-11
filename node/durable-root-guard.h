#pragma once

#include "object-store.h"
#include "durable-root-format.h"

#include <functional>
#include <iostream>
#include <utility>

namespace coworkerd {

inline std::string incompatibleDurableRoot() {
  return "the bucket has no compatible " + std::string(DO_ROOT_FORMAT_KEY) +
      "; coworkerd-apiserver tool init must write it before this node starts; old Durable Object data requires a new bucket";
}

// Store-membership nodes can use a deployment file. They need the same startup reader floor as
// store-deployment nodes and retry transport and HTTP failures within the startup deadline.
inline kj::Promise<ObjectResponse> readStartupDurableRoot(
    ObjectStore& store, kj::Timer& timer, uint32_t retryMs, uint32_t timeoutMs) {
  const auto deadline = timer.now() + timeoutMs * kj::MILLISECONDS;
  std::string lastFailure;
  while (timer.now() < deadline) {
    std::optional<ObjectResponse> response;
    try {
      response = co_await timer.timeoutAt(deadline, store.get(DO_ROOT_FORMAT_KEY));
    } catch (const kj::Exception& error) {
      lastFailure = error.getDescription().cStr();
    }
    if (response) {
      if (response->status == 200 || response->status == 404) {
        KJ_REQUIRE(response->status == 200 && response->bytes == DO_ROOT_FORMAT_BYTES, incompatibleDurableRoot().c_str());
        co_return std::move(*response);
      }
      lastFailure = "HTTP " + std::to_string(response->status);
    }
    co_await timer.atTime(kj::min(deadline, timer.now() + retryMs * kj::MILLISECONDS));
  }
  failStorage("could not read the Durable Object format marker before the startup deadline: " + lastFailure);
}

// The accepted bytes are immutable for the lifetime of one process. Every guarded mutation gets its own fresh
// read. Only periodic checks use a strong validator for those bytes.
class DurableRootGuard {
public:
  DurableRootGuard(ObjectStore& store, kj::Timer& timer, ObjectResponse startup)
      : store(store), timer(timer), bytes(std::move(startup.bytes)), tag(std::move(startup.etag)) {
    requireStorage(startup.status == 200, incompatibleDurableRoot());
  }

  // What a second guard starts from: one that checks the same marker on another event loop.
  ObjectResponse accepted() const { return {.status = 200, .bytes = bytes, .etag = tag}; }

  void ensureCurrent() const { if (fenced) failStorage(incompatibleDurableRoot()); }

  // The marker has changed for good, whichever guard of these bytes found it.
  void fence() {
    if (std::exchange(fenced, true)) return;
    if (onFence) onFence(incompatibleDurableRoot());
  }

  kj::Promise<void> check(bool periodic = false) {
    ensureCurrent();
    const bool conditional = periodic && ObjectStore::strongETag(tag);
    auto answer = co_await (conditional ? store.getIfChanged(DO_ROOT_FORMAT_KEY, tag) : store.get(DO_ROOT_FORMAT_KEY));
    // Another in-flight read might have discovered the change before this one returned.
    ensureCurrent();
    if (conditional && answer.status == 304) co_return;
    requireStorage(answer.status == 200, "object store read failed for the Durable Object format marker: HTTP " +
        std::to_string(answer.status));
    if (answer.bytes != bytes) {
      requireStorage(parseDurableRootFormat(answer.bytes) != DurableRootFormat::UNKNOWN,
          "the Durable Object format marker did not contain a recognized format");
      co_await timer.afterDelay(100 * kj::MILLISECONDS);
      ensureCurrent();
      auto confirmation = co_await store.get(DO_ROOT_FORMAT_KEY);
      ensureCurrent();
      requireStorage(confirmation.status == 200 && confirmation.bytes == answer.bytes,
          "the second read did not confirm a change of Durable Object format");
      fence();
      failStorage(incompatibleDurableRoot());
    }
    tag = std::move(answer.etag);
  }

  kj::Promise<void> watch(uint32_t intervalMs) {
    while (!fenced) {
      co_await timer.afterDelay(intervalMs * kj::MILLISECONDS);
      try {
        co_await check(true);
      } catch (const kj::Exception& error) {
        if (!fenced) std::cerr << "[do-format] verify the object store and its Durable Object format marker; takeover and recovery require a successful read: " << error.getDescription().cStr() << std::endl;
      }
    }
    co_await kj::Promise<void>(kj::NEVER_DONE);
  }

  std::function<void(std::string)> onFence;

private:
  ObjectStore& store;
  kj::Timer& timer;
  const std::string bytes;
  std::string tag;
  bool fenced = false;
};

}  // namespace coworkerd
