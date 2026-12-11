#pragma once

#include "native-resource-plan.h"
#include "peer-session-budget.h"

#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/io.h>

#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>

namespace coworkerd {

inline constexpr const char* PEER_PURPOSE_HEADER = "x-coworkerd-peer-purpose";
inline constexpr const char* PEER_PURPOSE_CALLS = "calls";
inline constexpr const char* PEER_PURPOSE_CONTROL = "control";

// An accepted peer TCP connection handed from an accepting loop to the loop
// that owns its declared CONNECT purpose (e.g. control / durable log) before
// the 200 response is written. The descriptor has already been deregistered
// from the accepting loop's event port before delivery.
struct PeerHandoffSocket {
  kj::OwnFd fd;
  std::unique_ptr<InvocationSocketCredit> socketCredit;
  std::unique_ptr<PeerInboundSessionBudget::Slot> inboundSlot;
  // Keeps the accepting loop's HttpHeaderTable alive for `suspended.headers`
  // even if the accepting loop exits before the destination loop drains it.
  std::shared_ptr<const kj::HttpHeaderTable> headerTable;
  kj::HttpServer::SuspendedRequest suspended;
};

// Cross-thread MPSC inbox owned by any event loop registered as a purpose
// owner. Not coupled to ForwardingLoops or CONTROL so future loops (such as a
// dedicated durability loop) can register and drain directly.
class PeerSocketInbox {
public:
  explicit PeerSocketInbox(size_t maxQueued = PEER_PENDING_HANDSHAKES_MAX)
      : maxQueued(maxQueued) {}

  bool push(PeerHandoffSocket item) {
    kj::Maybe<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> notify;
    {
      std::lock_guard lock(mutex);
      if (closed || queue.size() >= maxQueued) return false;
      queue.push_back(std::move(item));
      notify = kj::mv(wake);
      wake = kj::none;
    }
    KJ_IF_SOME(fulfiller, notify) { fulfiller->fulfill(); }
    return true;
  }

  kj::Promise<kj::Maybe<PeerHandoffSocket>> pop() {
    for (;;) {
      kj::Promise<void> wait = kj::READY_NOW;
      {
        std::lock_guard lock(mutex);
        if (!queue.empty()) {
          auto item = std::move(queue.front());
          queue.pop_front();
          co_return std::move(item);
        }
        if (closed) co_return kj::none;
        auto pair = kj::newPromiseAndCrossThreadFulfiller<void>();
        wake = kj::mv(pair.fulfiller);
        wait = kj::mv(pair.promise);
      }
      co_await kj::mv(wait);
    }
  }

  void close() {
    kj::Maybe<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> notify;
    std::deque<PeerHandoffSocket> dropped;
    {
      std::lock_guard lock(mutex);
      if (closed) return;
      closed = true;
      dropped.swap(queue);
      notify = kj::mv(wake);
      wake = kj::none;
    }
    KJ_IF_SOME(fulfiller, notify) { fulfiller->fulfill(); }
  }

private:
  const size_t maxQueued;
  std::mutex mutex;
  std::deque<PeerHandoffSocket> queue;
  bool closed = false;
  kj::Maybe<kj::Own<kj::CrossThreadPromiseFulfiller<void>>> wake;
};

// Dynamic purpose-to-owner registry. The purpose header selects only which
// event loop handles the handshake and subsequent session; it grants no
// authority and the owning loop still runs full PeerAuth verification.
class PeerPurposeRouter {
public:
  void setOwner(std::string purpose, std::shared_ptr<PeerSocketInbox> inbox) {
    std::lock_guard lock(mutex);
    if (!inbox) owners.erase(purpose);
    else owners[std::move(purpose)] = std::move(inbox);
  }

  void clearOwner(const std::string& purpose) {
    std::lock_guard lock(mutex);
    owners.erase(purpose);
  }

  std::shared_ptr<PeerSocketInbox> ownerFor(std::string_view purpose) const {
    if (purpose.empty()) return nullptr;
    std::lock_guard lock(mutex);
    auto found = owners.find(std::string(purpose));
    return found == owners.end() ? nullptr : found->second;
  }

private:
  mutable std::mutex mutex;
  std::map<std::string, std::shared_ptr<PeerSocketInbox>> owners;
};

}  // namespace coworkerd
