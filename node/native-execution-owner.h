#pragma once

#include "native-execution-transport.h"
#include "parked-websocket.h"
#include <kj/async-io.h>

namespace coworkerd {

// Construct on an accepting event loop. KJ networks, parse promises, transports
// and their caches never cross owners. CONTROL publishes only destination and
// incarnation values. Zero remains reserved for the existing CONTROL adapter.
class NativeExecutionOwner final: private kj::TaskSet::ErrorHandler {
  struct Entry {
    std::shared_ptr<NativeExecutionTransport> transport;
    kj::Maybe<kj::ForkedPromise<void>> parsed;
    bool failed = false;
  };
  using Key = std::pair<std::shared_ptr<const ExecutionDestination>,
      std::shared_ptr<const ExecutionIncarnationPublication>>;
public:
  static constexpr uint64_t ENTRY_BYTES = sizeof(Key) + sizeof(Entry) + sizeof(NativeExecutionTransport);
  NativeExecutionOwner(kj::Network& network, kj::Timer& timer, kj::TaskSet& deferredDeletes,
      uint64_t owner, std::shared_ptr<InvocationSocketBudget> sockets,
      std::shared_ptr<NativeExecutionByteBudget> memory, unsigned loopCount = 1,
      std::shared_ptr<DurableSocketFrameBudget> socketFrames = nullptr)
      : network(network), timer(timer), deferredDeletes(deferredDeletes), owner(owner),
        sockets(std::move(sockets)), memory(std::move(memory)),
        socketFrames(std::move(socketFrames)), pendingAdmissions(*this) {
    KJ_REQUIRE(loopCount > 0);
    idleSessions = std::make_shared<NativeSessionIdleBudget>(this->sockets->limit / (2ull * loopCount));
    KJ_REQUIRE(owner != 0, "accepting execution owner must not alias CONTROL");
  }
  KJ_DISALLOW_COPY_AND_MOVE(NativeExecutionOwner);
  ~NativeExecutionOwner() noexcept(false) { stop(); }
  // The registry and every decoder charge the same node limit. Never
  // create a private allowance when an owner has no managed transport.
  DurableSocketFrameBudget& socketFrameBudget() const {
    KJ_REQUIRE(socketFrames != nullptr, "managed WebSocket frame budget unavailable");
    return *socketFrames;
  }
  void stop() {
    stopped = true;
    pendingAdmissions.clear();
    for (auto& [key, entry]: entries) entry->transport->retireSharedSessions();
    entries.clear();
  }

  kj::Promise<std::shared_ptr<NativeExecutionTransport>> get(
      std::shared_ptr<const ExecutionDestination> destination,
      std::shared_ptr<const ExecutionIncarnationPublication> incarnation) {
    KJ_REQUIRE(destination != nullptr && incarnation != nullptr);
    KJ_REQUIRE(!stopped, "native execution owner stopped");
    collectRetired();
    const Key key{destination, incarnation};
    auto found = entries.find(key);
    std::shared_ptr<Entry> entry;
    if (found != entries.end()) {
      entry = found->second;
    } else {
      // The accounting belongs to the runtime, not its cache entry: an in-flight
      // operation may still retain an old generation after it leaves this map.
      auto credit = std::make_unique<NativeExecutionByteCredit>(memory,
          NativeExecutionBytes::SESSION, ENTRY_BYTES + destination->address.size());
      KJ_REQUIRE(credit->isAcquired(), "node native owner memory");
      auto transport = std::make_shared<NativeExecutionTransport>();
      transport->ownerMemory = std::move(credit);
      transport->destination = destination;
      transport->durableControl = destination->durableControl;
      transport->threadedDurable = transport->durableControl != nullptr;
      transport->executionIncarnation = std::move(incarnation);
      transport->nodeOwner = owner;
      transport->nativeSockets = sockets;
      transport->idleSessions = idleSessions;
      transport->sharedMemory = memory;
      transport->timer = &timer;
      transport->deferredDeletes = &deferredDeletes;
      transport->pendingAdmissions = &pendingAdmissions;
      entry = std::make_shared<Entry>();
      entry->transport = transport;
      // No callback borrows this registry. A waiter can finish after its cache
      // entry is evicted; it must still name the original, possibly retired,
      // destination, never substitute the successor's address or generation.
      auto parsed = network.parseAddress(destination->address.c_str()).then(
          [transport](kj::Own<kj::NetworkAddress> address) -> kj::Promise<void> {
        transport->address = kj::mv(address);
        return kj::READY_NOW;
      },
          [weak = std::weak_ptr<Entry>(entry)](kj::Exception&& error) -> kj::Promise<void> {
        if (auto entry = weak.lock()) entry->failed = true;
        return kj::mv(error);
      });
      entry->parsed = kj::mv(parsed).fork();
      if (!destination->isRetired()) entries.emplace(key, entry);
    }
    return KJ_ASSERT_NONNULL(entry->parsed).addBranch().then(
        [transport = entry->transport] { return transport; });
  }

  // A busy retired entry still owns receipt/cancellation tasks. Keep it until
  // all registered sessions are idle; only then remove this cache reference.
  void collectRetired() {
    std::erase_if(entries, [](const auto& pair) {
      return pair.second->failed || (pair.first.first->isRetired() &&
          pair.second->transport->releaseRetiredIdleSessions());
    });
  }
  size_t size() const { return entries.size(); }
private:
  void taskFailed(kj::Exception&&) override {}
  kj::Network& network;
  kj::Timer& timer;
  kj::TaskSet& deferredDeletes;
  const uint64_t owner;
  const std::shared_ptr<InvocationSocketBudget> sockets;
  const std::shared_ptr<NativeExecutionByteBudget> memory;
  const std::shared_ptr<DurableSocketFrameBudget> socketFrames;
  std::shared_ptr<NativeSessionIdleBudget> idleSessions;
  std::map<Key, std::shared_ptr<Entry>> entries;
  // Destroy receipt waiters before the cached transports. A transport cannot
  // own a task that retains that same transport after the owner loop stops.
  kj::TaskSet pendingAdmissions;
  bool stopped = false;
};

}  // namespace coworkerd
