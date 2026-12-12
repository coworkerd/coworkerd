#pragma once

#include "native-resource-plan.h"
#include "peer-session-budget.h"

#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/io.h>

#include <fcntl.h>
#include <strings.h>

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
// The durable log's own sessions: the streams of an owner's records to its peers and the tails a node reads of a
// previous owner's log (docs/durable-log-loop.md, section 3.5).
inline constexpr const char* PEER_PURPOSE_DURABLE_LOG = "durable-log";

// A purpose whose sessions only its owner serves: while none has registered, a CONNECT for it is answered 503. The
// log's calls are served only on its loop, and its sessions to a peer are used for as long as they stay connected, so
// one that the node's other peer services made would refuse its streams for as long. Refused, the owner dials again.
inline bool peerPurposeNeedsOwner(std::string_view purpose) { return purpose == PEER_PURPOSE_DURABLE_LOG; }

// The value of a header, by its name in any case; empty when it is not there.
inline std::string peerHeader(const kj::HttpHeaders& headers, std::string_view name) {
  std::string found;
  headers.forEach([&](kj::StringPtr key, kj::StringPtr value) {
    if (key.size() == name.size() && strncasecmp(key.cStr(), name.data(), name.size()) == 0) {
      found.assign(value.cStr(), value.size());
    }
  });
  return found;
}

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

// Answers every request on a connection with one status.
class RejectPeerConnect final: public kj::HttpService {
public:
  RejectPeerConnect(const kj::HttpHeaderTable& headerTable, uint status, kj::StringPtr text)
      : headerTable(headerTable), status(status), text(text) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&, kj::AsyncInputStream&,
      Response& response) override {
    return response.sendError(status, text, headerTable);
  }
  kj::Promise<void> connect(kj::StringPtr, const kj::HttpHeaders&, kj::AsyncIoStream&, ConnectResponse& response,
      kj::HttpConnectSettings) override {
    response.reject(status, text, kj::HttpHeaders(headerTable), uint64_t(0));
    return kj::READY_NOW;
  }

private:
  const kj::HttpHeaderTable& headerTable;
  const uint status;
  const kj::StringPtr text;
};

// The peer listener of a node whose control loop accepts the peers' connections itself (no forwarding loop does): a
// Cap'n Proto CONNECT whose purpose has an owner (PeerPurposeRouter) goes to that owner's loop before it is answered,
// the way the forwarding loops hand it on (forwarding-loop.c++, servePeerConnection); one whose purpose needs an owner
// that has not registered is answered 503 (peerPurposeNeedsOwner). Everything else `serve` answers here. Made, used and
// destroyed on the loop of `server`.
class RoutedPeerListener final: private kj::TaskSet::ErrorHandler {
public:
  struct Routing {
    std::shared_ptr<PeerPurposeRouter> router;
    // A routed CONNECT takes a slot here, or it is refused with 503. None: no bound (tests).
    std::shared_ptr<PeerInboundSessionBudget> budget;
    // The routed socket is counted here as PEER_INBOUND while it lives. None: not counted (tests).
    std::shared_ptr<InvocationSocketBudget> sockets;
    // The table of `server`: the handed-on request's headers point into it, so it lives as long as they do.
    std::shared_ptr<const kj::HttpHeaderTable> headerTable;
    kj::Function<kj::Own<kj::HttpService>(kj::AsyncIoStream&)> serve;
  };
  RoutedPeerListener(kj::HttpServer& server, Routing routing): server(server), routing(kj::mv(routing)) {}
  KJ_DISALLOW_COPY_AND_MOVE(RoutedPeerListener);

  // Ends only with a failure of the listener.
  kj::Promise<void> listen(kj::ConnectionReceiver& listener) {
    for (;;) connections.add(serve(co_await listener.accept()));
  }

  // One connection, until it ends or has been handed on.
  kj::Promise<void> serve(kj::Own<kj::AsyncIoStream> stream) {
    std::shared_ptr<PeerSocketInbox> inbox;
    std::unique_ptr<PeerInboundSessionBudget::Slot> slot;
    kj::OwnFd fd;
    kj::Maybe<kj::HttpServer::SuspendedRequest> suspended;
    auto factory = [&](kj::HttpServer::SuspendableRequest& request) -> kj::Maybe<kj::Own<kj::HttpService>> {
      if (request.method.is<kj::HttpConnectMethod>() && request.url == "coworkerd-peer") {
        const auto purpose = peerHeader(request.headers, PEER_PURPOSE_HEADER);
        auto owner = routing.router->ownerFor(purpose);
        if (!owner && peerPurposeNeedsOwner(purpose)) {
          return kj::heap<RejectPeerConnect>(*routing.headerTable, 503, "Service Unavailable");
        }
        KJ_IF_SOME(raw, stream->getFd()) {
          if (owner) {
            if (routing.budget && !(slot = routing.budget->tryAcquirePending())) {
              return kj::heap<RejectPeerConnect>(*routing.headerTable, 503, "Service Unavailable");
            }
            int copy = -1;
            KJ_SYSCALL(copy = fcntl(raw, F_DUPFD_CLOEXEC, 0));
            fd = kj::OwnFd(copy);
            inbox = std::move(owner);
            suspended = request.suspend();
            return kj::none;
          }
        }
      }
      return routing.serve(*stream);
    };
    co_await server.listenHttpCleanDrain(*stream, kj::mv(factory));
    KJ_IF_SOME(request, suspended) {
      std::unique_ptr<InvocationSocketCredit> credit;
      if (routing.sockets) credit = std::make_unique<InvocationSocketCredit>(routing.sockets, InvocationSocket::PEER_INBOUND);
      // This loop deregisters and closes its descriptor of the socket before the owner's loop registers the copy. An
      // owner that takes nothing more drops it, and the peer dials again.
      stream = nullptr;
      inbox->push(PeerHandoffSocket{kj::mv(fd), std::move(credit), std::move(slot), routing.headerTable, kj::mv(request)});
    }
  }

private:
  void taskFailed(kj::Exception&&) override {}

  kj::HttpServer& server;
  Routing routing;
  kj::TaskSet connections{*this};
};

}  // namespace coworkerd
