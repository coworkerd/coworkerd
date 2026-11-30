#pragma once

#include "object-store.h"
#include "tenant-manifest.h"

#include <functional>
#include <iostream>

namespace coworkerd {

inline std::string incompatibleDurableRoot() {
  return "the bucket has no compatible " + std::string(DO_ROOT_FORMAT_KEY) +
      "; coworkerd-apiserver tool init must write it before this node starts; old Durable Object data requires a new bucket";
}

// The accepted bytes are immutable for the lifetime of one process. Every guarded mutation gets its own fresh
// read. Only periodic checks use a strong validator for those bytes.
class DurableRootGuard {
public:
  DurableRootGuard(ObjectStore& store, ObjectResponse startup)
      : store(store), bytes(std::move(startup.bytes)), tag(std::move(startup.etag)) {
    requireStorage(startup.status == 200, incompatibleDurableRoot());
  }

  void ensureCurrent() const { if (fenced) failStorage(incompatibleDurableRoot()); }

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
      fenced = true;
      if (onFence) onFence(incompatibleDurableRoot());
      failStorage(incompatibleDurableRoot());
    }
    tag = std::move(answer.etag);
  }

  kj::Promise<void> watch(kj::Timer& timer, uint32_t intervalMs) {
    while (!fenced) {
      co_await timer.afterDelay(intervalMs * kj::MILLISECONDS);
      try {
        co_await check(true);
      } catch (const kj::Exception& error) {
        if (!fenced) std::cerr << "[do-format] marker read unavailable: " << error.getDescription().cStr() << std::endl;
      }
    }
    co_await kj::Promise<void>(kj::NEVER_DONE);
  }

  std::function<void(std::string)> onFence;

private:
  ObjectStore& store;
  const std::string bytes;
  std::string tag;
  bool fenced = false;
};

}  // namespace coworkerd
