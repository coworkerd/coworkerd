#pragma once

#include "websocket-transport.h"
#include "ingress-worker-socket.h"
#include "websocket-policy-reports.h"
#include "websocket-handoff-progress.h"
#include <functional>
#include <filesystem>
#include <fstream>
#include <cstdlib>
#include <kj/timer.h>

namespace coworkerd {

inline kj::Promise<void> waitForSocketTestGate(kj::Timer& timer, std::filesystem::path marker) {
  std::error_code error;
  while (std::filesystem::exists(marker, error)) co_await timer.afterDelay(20 * kj::MILLISECONDS);
}

inline kj::Promise<void> holdHandoffWriteForTest(kj::Timer& timer, bool towardWorker) {
  namespace fs = std::filesystem;
  const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR");
  if (!test) co_return;
  const auto gate = fs::path(test) / "hold-socket-handoff-write";
  std::error_code error;
  if (!fs::exists(gate, error) || (towardWorker &&
      fs::exists(fs::path(test) / "hold-socket-handoff-client-write", error))) co_return;
  // Publish the blocked write and release the proof in one loop turn.
  if (fs::exists(fs::path(test) / "signal-socket-handoff-write", error)) {
    std::ofstream(fs::path(test) / "socket-handoff-write-held").put('1');
    fs::remove(fs::path(test) / "hold-socket-handoff-ack", error);
  }
  co_await waitForSocketTestGate(timer, gate);
}


// One event loop owns the sockets and this session. The caller keeps both
// sockets alive until the session and its run promise are destroyed. Frame pumps, ordered writers and
// close timers. Policy callbacks belong to that same owner; cross-owner policy
// must be represented by an owner-local client, never by a borrowed registry.
// Managed/parked handoff keeps its separate transport until it can provide the
// same ownership contract.
class OrdinaryWebSocketTransport final: private IngressWorkerSocket::Sink {
public:
  static constexpr size_t MAX_MESSAGE_BYTES = WebSocketReadSlot::MAX_MESSAGE_BYTES;
  static constexpr uint32_t CLOSE_GRACE_MS = 2000;
  static constexpr const char* OVERLOAD_REASON = "Service overloaded; retry later.";
  static constexpr const char* FRAME_CAPACITY_REASON = WEBSOCKET_FRAME_CAPACITY_REASON;
  struct Hooks {
    // optional: untracked relays have no policy or limit reports. The
    // limit comes from the local process or a remote lookup.
    std::function<void(WebSocketFrameObservation)> message;
    std::function<std::string()> limitCode;
    std::function<kj::Promise<std::string>()> lookupLimit;
    bool propagateAbruptClose = false;
    std::shared_ptr<NativeExecutionByteBudget> receiveBudget;
    bool budgetWorkerReceive = false;
    bool preserveHandoffReads = false;
    bool clientReceiveBudgeted = false;
    // optional: durable frames recheck ownership in the send turn.
    std::function<kj::Maybe<kj::Promise<bool>>()> beforeFrame;
  };
  struct State {
    bool closing = false, outerClosed = false, innerClosed = false, outerBroken = false,
        innerBroken = false, innerFailed = false, closeGraceExpired = false;
    // A received Worker Close is not a completed public write. In particular
    // a repeated Writer::close() after a drain has not sent a new frame.
    bool publicCloseWritten = false;
    uint64_t toWorker = 0, toClient = 0;
    std::string direction, cause, failure, firstReason;
    uint16_t firstCode = 0;
  };
  OrdinaryWebSocketTransport(kj::Timer& timer, kj::WebSocket& client, kj::WebSocket& worker,
      bool execution, bool forwarded, Hooks hooks)
      : timer(timer), outer(&client), inner(&worker), execution(execution), forwarded(forwarded),
        hooks(std::move(hooks)) {
    if (this->hooks.preserveHandoffReads) handoff = std::make_unique<Handoff>();
    if (this->hooks.receiveBudget) {
      if (this->hooks.budgetWorkerReceive) {
        KJ_REQUIRE(inner->setReceiveAllocator(webSocketReceiveAllocator(this->hooks.receiveBudget)),
            "native WebSocket lacks a budgeted pipe");
      }
      // Only the decoders need the budget after installation. Credits for
      // already decoded frames retain it independently through each write.
      KJ_REQUIRE(outer->setReceiveAllocator(webSocketReceiveAllocator(std::move(this->hooks.receiveBudget))),
          "accepting WebSocket lacks a budgeted decoder");
      this->hooks.clientReceiveBudgeted = true;
    } else {
      this->hooks.budgetWorkerReceive = false;
    }
  }
  OrdinaryWebSocketTransport(const OrdinaryWebSocketTransport&) = delete;
  OrdinaryWebSocketTransport& operator=(const OrdinaryWebSocketTransport&) = delete;

  // After the 101 flush the HTTP listener no longer watches the public
  // stream. A blocked send stops the pump before its next receive, so only
  // the socket can tell us that the peer also stopped accepting writes.
  kj::Promise<void> runOwned() {
    KJ_REQUIRE(execution && !forwarded && !handoff && !resumedReads);
    return run().exclusiveJoin(watchClientDisconnect());
  }

  kj::Promise<void> watchClientDisconnect() {
    return outer->whenAborted().then([this]() -> kj::Promise<void> {
      // A Close or node shutdown already has its own bounded drain. A read
      // half-close alone leaves the last delivery in progress until EOF.
      if (progress.closing) return kj::NEVER_DONE;
      return sideFailed(false);
    });
  }

  struct Completion {
    // Called at most once. Defer destruction beyond the current event.
    virtual void transportEnded() = 0;
  };
  void startOwned(IngressWorkerSocket& endpoint, Completion& owner) {
    KJ_REQUIRE(!started && &endpoint == inner);
    started = true;
    completion = &owner;
    // A data header can be parked behind an unacknowledged delivery. Neither
    // the read gate nor a read half-close proves that the client has gone.
    tasks.add(watchClientDisconnect());
    startDirect(endpoint);
  }
  kj::Promise<void> drainOwned() { return drainPumps(); }
  void stopOwned() {
    completion = nullptr;
    stopPumps();
    fenceHandoff();
  }
  kj::Promise<void> run() {
    KJ_REQUIRE(!started, "WebSocket transport already started"); started = true;
    auto stop = kj::defer([this] { stopOwned(); });
    auto pair = kj::newPromiseAndFulfiller<void>();
    end = kj::mv(pair.fulfiller);
    KJ_IF_SOME(endpoint, kj::dynamicDowncastIfAvailable<IngressWorkerSocket>(*inner)) {
      startDirect(endpoint);
    } else {
      toClient = pump(false);
      toWorker = pump(true);
    }
    return pair.promise.then([this] { return drainPumps(); }).attach(kj::mv(stop));
  }

  void goAway(const std::string& why) {
    if (progress.closing || (handoff && handoff->committed)) return;
    nodeClose(1001, why == "drain" ? "the node is draining" : why == "owner-expired" ? "the node no longer owns this object"
        : why == "definition-changed" ? "the Durable Object definition changed"
        : why == "facet-deleted" ? "the Durable Object facet was deleted"
        : why == "facet-aborted" ? "the Durable Object facet was aborted"
        : why == "actor-reset" ? "Durable Object reset" : "the process is being replaced", why);
  }
  void innerSettled(bool failed) {
    progress.innerFailed = failed;
    if (failed) fenceHandoff();
    settled = true;
    if (innerDoneFulfiller.get() && innerDoneFulfiller->isWaiting()) innerDoneFulfiller->fulfill();
  }
  const State& state() const { return progress; }
  std::optional<WebSocketHandoffWatermark> handoffWatermark() const {
    if (!started) return {};
    return handoffProgress.atBoundary({progress.toWorker, progress.toClient});
  }
  bool canRetryHandoff() const {
    return handoff && !handoffProgress.isFenced() && !handoff->committed;
  }
  kj::Promise<void> awaitHandoffChange(std::optional<WebSocketHandoffWatermark> previous) {
    auto now = handoffWatermark();
    if (!canRetryHandoff() || (now && now != previous)) return kj::READY_NOW;
    return handoffProgress.wait();
  }

  struct HandoffReads {
    std::unique_ptr<WebSocketReadSlot> fromClient = std::make_unique<WebSocketReadSlot>();
    std::unique_ptr<WebSocketReadSlot> fromWorker = std::make_unique<WebSocketReadSlot>();
    bool terminalPending() const { return fromClient->terminalPending() || fromWorker->terminalPending(); }
  };

  // Each slot still belongs to the socket that started its receive. The
  // replacement adopts the two sockets on their owner loop before either
  // side starts a new receive.
  void resumeFromHandoff(WebSocketHandoffWatermark position, HandoffReads reads) {
    KJ_REQUIRE(!started && !resumedReads && !handoff, "WebSocket transport cannot adopt pending reads twice");
    progress.toWorker = position.toWorker;
    progress.toClient = position.toClient;
    resumedReads.emplace(std::move(reads));
  }

  // The CONTROL offer belongs to one accepting transport. A canceled or
  // expired offer resumes the old pumps. No socket leaves its event loop.
  std::optional<kj::Promise<std::optional<WebSocketHandoffWatermark>>> prepareHandoff(uint64_t token) {
    if (!handoff || !started || handoffProgress.isFenced() || handoff->committed ||
        handoff->offer || token <= handoff->lastToken) return {};
    auto ready = kj::newPromiseAndFulfiller<std::optional<WebSocketHandoffWatermark>>();
    auto resume = kj::newPromiseAndFulfiller<void>();
    handoff->lastToken = token;
    handoff->offer.emplace(Offer{kj::mv(ready.fulfiller), resume.promise.fork(), kj::mv(resume.fulfiller)});
    tasks.add(handoff->deadline.wrap(timer.afterDelay(WEBSOCKET_HANDOFF_OFFER_LIFETIME))
        .then([this, token] { cancelHandoff(token); }).catch_([](kj::Exception&&) {}));
    // A pump already waiting for its next frame is at a safe boundary. The original read
    // stays subscribed so a terminal frame can still cancel the offer.
    notifyHandoffBoundary();
    return kj::mv(ready.promise);
  }

  bool cancelHandoff(uint64_t token) {
    if (!handoff || !handoff->offer || token != handoff->lastToken) return false;
    auto offer = std::move(*handoff->offer);
    handoff->offer.reset();
    const auto ended = KJ_EXCEPTION(DISCONNECTED, "WebSocket handoff ended");
    handoff->deadline.cancel(ended.clone());
    if (offer.ready->isWaiting()) offer.ready->fulfill(std::optional<WebSocketHandoffWatermark>{});
    offer.resume->fulfill();
    return true;
  }

  enum class Retire { NEITHER, WORKER, CLIENT };
  // The replacement owner consumes these slots on the same event loop. This
  // is called only once registry approval names this offer and exact watermark.
  std::optional<HandoffReads> commitHandoff(uint64_t token, WebSocketHandoffWatermark approved,
      Retire retire = Retire::NEITHER) {
    if (!handoff || !handoff->offer || token != handoff->lastToken || !handoff->bothReading()) return {};
    if (handoff->reads.terminalPending()) {
      fenceHandoff();
      return {};
    }
    // A frame decoded on the retiring leg must drain on the old bridge.
    // The opposite leg transfers its pending read, even if already decoded.
    if ((retire == Retire::WORKER && handoff->reads.fromWorker->messagePending()) ||
        (retire == Retire::CLIENT && handoff->reads.fromClient->messagePending())) return {};
    if (handoffWatermark() != approved) return {};
    handoff->committed = true;
    // Both pumps are suspended on a slot or an offer. Drop their subscriptions synchronously
    // before the recipient can destroy a slot. Its underlying receive belongs to the slot.
    stopPumps();
    fenceHandoff();
    finish();
    return std::move(handoff->reads);
  }
  uint16_t closeCode() const {
    auto code = progress.direction == "client" && progress.outerClosed ? progress.firstCode : outerWriter.hasClosed() ? outerWriter.sentCode() : 1006;
    return code == 0 ? 1006 : code;
  }
  const std::string& closeReason() const {
    return progress.direction == "client" && progress.outerClosed ? progress.firstReason : outerWriter.sentReason();
  }
private:
  struct Offer {
    kj::Own<kj::PromiseFulfiller<std::optional<WebSocketHandoffWatermark>>> ready;
    kj::ForkedPromise<void> resumed;
    kj::Own<kj::PromiseFulfiller<void>> resume;
  };
  struct Handoff {
    HandoffReads reads;
    kj::Canceler deadline;
    bool readingClient = false, readingWorker = false;
    bool bothReading() const { return readingClient && readingWorker; }
    std::optional<Offer> offer;
    uint64_t lastToken = 0;
    bool committed = false;
  };

  void fenceHandoff() {
    handoffProgress.fence();
    if (handoff) cancelHandoff(handoff->lastToken);
  }

  void notifyHandoffBoundary() {
    if (!handoff->offer || !handoff->bothReading()) return;
    auto& ready = handoff->offer->ready;
    if (handoff->reads.terminalPending()) fenceHandoff();
    else if (ready->isWaiting()) ready->fulfill(handoffWatermark());
  }

  kj::Promise<void> deliver(kj::WebSocket::Message message) override {
    ++progress.toClient;
    handoffProgress.beganWrite();
    return outerWriter.send(*outer, kj::mv(message), true)
        .attach(kj::defer([this] { handoffProgress.finishedWrite(); }));
  }

  using End = IngressWorkerSocket::End;
  void ended(End reason, uint16_t code, std::string detail) override {
    // Return from the RPC before any close can release its own receiver.
    toClient = kj::evalLater([this, reason, code, detail = std::move(detail)]() mutable {
      return endWorker(reason, code, std::move(detail));
    }).eagerlyEvaluate(nullptr);
  }
  kj::Promise<void> endWorker(End reason, uint16_t code, std::string detail) {
    KJ_DEFER(if (--activePumps == 0) finish());
    switch (reason) {
      case End::CLOSE: co_return co_await closeFrom(false, code, std::move(detail));
      case End::LOST: co_return co_await sideFailed(true);
      case End::WRITE_FAILED: co_return co_await sideFailed(false);
      case End::CAPACITY: nodeClose(1013, FRAME_CAPACITY_REASON, "frame-capacity"); co_return;
    }
  }

  // A local endpoint never pauses for handoff or ownership checks. Keep only
  // the readable event between messages when the decoder can park its input.
  enum class ReadState: uint8_t { READING, SENDING, READ_FAILED, CAPACITY, ENDED };
  struct ClientRead final: kj::ReadReadyEvent {
    explicit ClientRead(OrdinaryWebSocketTransport& owner): owner(owner) {}
    void readable() override {
      if (state == ReadState::READING || state == ReadState::SENDING) owner.readClient();
    }
    kj::WebSocket::ReadGate gate;
    ReadState state = ReadState::READING;
    OrdinaryWebSocketTransport& owner;
  } clientRead{*this};
  void failClientRead(ReadState failure) {
    if (failure == ReadState::CAPACITY) {
      nodeClose(1013, FRAME_CAPACITY_REASON, "frame-capacity");
      toWorker = endClient(kj::READY_NOW);
    } else {
      KJ_ASSERT(failure == ReadState::READ_FAILED);
      toWorker = endClient(sideFailed(false));
    }
  }
  void readClient() {
    auto read = kj::evalNow([this] { return outer->receiveOrPark(MAX_MESSAGE_BYTES, clientRead, &clientRead.gate); });
    tasks.add(read.then([this](kj::WebSocket::Message message) {
      if (clientRead.state == ReadState::ENDED || message == nullptr) return;  // The fd or the gate will wake us.
      KJ_ASSERT(clientRead.state == ReadState::READING);
      KJ_IF_SOME(close, message.tryGet<kj::WebSocket::Close>()) {
        toWorker = endClient(closeFrom(true, close.code, std::string(close.reason.begin(), close.reason.size())));
        return;
      }
      ++progress.toWorker;
      handoffProgress.beganWrite();
      auto written = kj::defer([this] { handoffProgress.finishedWrite(); });
      if (hooks.message) hooks.message({progress.toWorker, timer.now()});
      auto send = kj::evalNow([&] { return innerWriter.send(*inner, kj::mv(message), true); });
      // The writer owns the frame until the Worker accepts it. Keep the
      // single decoder live for Ping/Pong. The next data or Close header
      // parks on this gate instead of starting a second delivery.
      clientRead.state = ReadState::SENDING;
      clientRead.gate.hold();
      tasks.add(send.attach(kj::mv(written)).then([this] {
        if (clientRead.state == ReadState::SENDING) {
          clientRead.state = ReadState::READING;
          clientRead.gate.release();
        } else if (clientRead.state != ReadState::ENDED) {
          failClientRead(clientRead.state);
        }
      }, [this](kj::Exception&&) {
        if (clientRead.state != ReadState::ENDED) toWorker = endClient(sideFailed(true));
      }));
      readClient();
    }, [this](kj::Exception&& error) {
      if (clientRead.state == ReadState::ENDED) return;
      auto failure = hooks.clientReceiveBudgeted && webSocketFrameCapacityExceeded(error)
          ? ReadState::CAPACITY : ReadState::READ_FAILED;
      // Reading controls can expose EOF ahead of the preceding delivery.
      // Settle that write first, as for a Close header. A failed write wins.
      if (clientRead.state == ReadState::SENDING) {
        clientRead.state = failure;
        clientRead.cancel();
      } else {
        failClientRead(failure);
      }
    }).catch_([this](kj::Exception&& error) {
      if (clientRead.state == ReadState::ENDED) return;
      // Preserve a throwing observation hook for the same two-sided join
      // as the transferable relay. It isn't a read or write failure.
      toWorker = endClient(kj::mv(error));
    }));
  }
  kj::Promise<void> endClient(kj::Promise<void> terminal) {
    // An EOF and an outstanding write failure may now arrive together.
    KJ_ASSERT(clientRead.state != ReadState::ENDED);
    clientRead.state = ReadState::ENDED;
    clientRead.cancel();
    KJ_DEFER(if (--activePumps == 0) finish());
    co_await terminal;
  }
  void stopPumps() {
    if (direct) {
      clientRead.state = ReadState::ENDED;
      clientRead.cancel();
      direct->detach();
      tasks.clear();
    }
    toWorker = nullptr;
    toClient = nullptr;
  }

  // Only one pump writes data in each direction. A close may race that write, but a second
  // data frame cannot: the pump awaits delivery before it reads again. Retain a fork only
  // while the write can still be needed by a close or a canceled pump.
  class Writer {
  public:
    kj::Promise<void> send(kj::WebSocket& socket, kj::WebSocket::Message message, bool direct = false) {
      if (closed) return kj::READY_NOW;
      KJ_ASSERT(!pending);
      auto write = [&socket, message = kj::mv(message)]() mutable {
        KJ_IF_SOME(text, message.tryGet<kj::String>()) {
          return socket.send(text).attach(kj::mv(text));
        }
        auto& bytes = message.get<kj::Array<kj::byte>>();
        return socket.send(bytes).attach(kj::mv(bytes));
      };
      // A subscribed direct socket cannot hand off its reads. Start on its
      // owner loop now. A racing close still joins this same operation.
      pending.emplace((direct ? kj::evalNow(kj::mv(write)) : kj::evalLater(kj::mv(write))).fork());
      return pending->addBranch().then([this] {
        // A concurrent close has already installed its own operation.
        if (!closed) pending.reset();
      });
    }

    kj::Promise<void> close(kj::WebSocket& socket, uint16_t code, const std::string& reason) {
      if (closed) return kj::READY_NOW;
      closed = true;
      closeCode = code;
      closeReason = reason;
      auto write = [this, &socket] {
        return socket.close(closeCode, kj::StringPtr(closeReason.c_str(), closeReason.size()));
      };
      auto closing = pending ? pending->addBranch().then(kj::mv(write)) : kj::evalLater(kj::mv(write));
      pending.emplace(closing.fork());
      return pending->addBranch();
    }

    bool hasClosed() const { return closed; }
    uint16_t sentCode() const { return closeCode; }
    const std::string& sentReason() const { return closeReason; }

  private:
    bool closed = false;
    uint16_t closeCode = 0;
    std::string closeReason;
    std::optional<kj::ForkedPromise<void>> pending;
  };

  kj::Promise<void> pump(bool towardWorker) {
    KJ_DEFER(if (--activePumps == 0) finish());
    auto& from = towardWorker ? *outer : *inner;
    auto& to = towardWorker ? innerWriter : outerWriter;
    auto& destination = towardWorker ? *inner : *outer;
    while (true) {
      kj::Maybe<kj::WebSocket::Message> received;
      bool failed = false;
      bool capacity = false;
      try {
        if (handoff) {
          auto& slot = *(towardWorker ? handoff->reads.fromClient : handoff->reads.fromWorker);
          auto next = slot.wait(from);
          auto& reading = towardWorker ? handoff->readingClient : handoff->readingWorker;
          reading = true;
          KJ_DEFER(reading = false);
          notifyHandoffBoundary();
          co_await next;
          if (handoff->offer) {
            if (slot.terminalPending()) {
              fenceHandoff();
            } else {
              // Leave the decoded frame in its transferable slot. Cancellation rechecks the
              // current offer rather than assuming that the previous token is still current.
              co_await handoff->offer->resumed.addBranch();
              continue;
            }
          }
          received = slot.take();
        } else if (resumedReads) {
          auto& pending = towardWorker ? resumedReads->fromClient : resumedReads->fromWorker;
          if (pending) {
            co_await pending->wait(from);
            received = pending->take();
            pending.reset();
          } else {
            received = co_await from.receive(MAX_MESSAGE_BYTES);
          }
        } else {
          received = co_await from.receive(MAX_MESSAGE_BYTES);
        }
      } catch (const kj::Exception& error) {
        failed = true;
        capacity = (towardWorker ? hooks.clientReceiveBudgeted : hooks.budgetWorkerReceive) &&
            webSocketFrameCapacityExceeded(error);
      }
      if (failed) {
        if (capacity) nodeClose(1013, FRAME_CAPACITY_REASON, "frame-capacity");
        else co_await sideFailed(!towardWorker);
        co_return;
      }
      auto message = kj::mv(KJ_ASSERT_NONNULL(received));
      if (message.is<kj::WebSocket::Close>()) {
        auto& close = message.get<kj::WebSocket::Close>();
        co_await closeFrom(towardWorker, close.code, std::string(close.reason.begin(), close.reason.size()));
        co_return;
      }
      if (hooks.beforeFrame) {
        for (;;) {
          KJ_IF_SOME(wait, hooks.beforeFrame()) {
            if (!co_await kj::mv(wait)) {
              goAway("owner-expired");
              co_return;
            }
            if (progress.closing) co_return;
          } else break;
        }
      }
      ++(towardWorker ? progress.toWorker : progress.toClient);
      handoffProgress.beganWrite();
      KJ_DEFER(handoffProgress.finishedWrite());
      if (towardWorker && hooks.message) hooks.message({progress.toWorker, timer.now()});
      bool sent = true;
      try {
        if (handoff && std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
          co_await holdHandoffWriteForTest(timer, towardWorker);
        }
        co_await to.send(destination, kj::mv(message));
      }
      catch (const kj::Exception&) { sent = false; }
      if (!sent) { co_await sideFailed(towardWorker); co_return; }
    }
  }
  // A close frame from the client side (towardWorker) or the Worker side, passed on to the other; at the executing node
  // the close capnp sends for a request a limit ended becomes 1011 with the limit's code.
  kj::Promise<void> closeFrom(bool towardWorker, uint16_t code, std::string reason) {
    if (progress.direction.empty()) { progress.direction = towardWorker ? "client" : "worker"; progress.firstCode = code; progress.firstReason = reason; }
    (towardWorker ? progress.outerClosed : progress.innerClosed) = true;
    fenceHandoff();
    if (!towardWorker && execution && code == 1013 && reason == OVERLOAD_REASON) {
      auto limit = co_await failureCode(false);
      if (!limit.empty()) { code = 1011; reason = limit; progress.cause = "limit"; progress.failure = limit; }
    }
    beginClosing();
    try {
      auto& destination = towardWorker ? *inner : *outer;
      auto& writer = towardWorker ? innerWriter : outerWriter;
      const bool publicWrite = completion && !towardWorker && !writer.hasClosed();
      if (towardWorker) finishPublicWrite();
      co_await writer.close(destination, code, reason);
      if (publicWrite) {
        progress.publicCloseWritten = true;
        finishPublicWrite();
      }
    } catch (const kj::Exception&) {}
  }

  // Only for an owned, detached public stream. One side of this join is the
  // client's Close, the other is the completed write of the Worker's Close.
  // Whichever happens last can send FIN. The private RPC receipt and handler
  // result still have their own lifetimes. No data or close write is pending
  // on the public stream, and the read pump cannot request another message.
  void finishPublicWrite() {
    if (progress.outerClosed && progress.publicCloseWritten && progress.cause.empty() &&
        !progress.outerBroken && !progress.innerBroken) {
      // A failed shutdown must not suppress delivery of the client's Close.
      try { outer->disconnect(); } catch (const kj::Exception&) {}
    }
  }

  // A side ended without a close frame (its socket failed). The other ends abruptly, except at the executing node, where a
  // failed Worker side closes the ingress side with 1011.
  kj::Promise<void> sideFailed(bool innerSide) {
    if ((innerSide ? progress.innerBroken : progress.outerBroken)) co_return;
    (innerSide ? progress.innerBroken : progress.outerBroken) = true;
    fenceHandoff();
    if (innerSide && execution && !progress.outerBroken && !outerWriter.hasClosed()) {
      auto code = co_await failureCode(true);
      if (code == "RESULT_UNCERTAIN" && progress.outerClosed && progress.firstCode != 1006) {
        // The client already started a normal close. A peer can drop its
        // receive side after seeing that frame, before relaying its reply.
        try { co_await outerWriter.close(*outer, progress.firstCode, progress.firstReason); } catch (const kj::Exception&) {}
        co_return;
      }
      if (progress.direction.empty()) progress.direction = "node";
      if (progress.cause.empty()) progress.cause = code == "RESULT_UNCERTAIN" ? "worker-lost" : "limit";
      progress.failure = code;
      beginClosing();
      try { co_await outerWriter.close(*outer, 1011, code); } catch (const kj::Exception&) {}
      co_return;
    }
    // A threaded Durable Object can sit behind an ordinary Worker or a
    // forwarded relay. Preserve the client's transport failure through those
    // pipes so its node-owned socket gets an error event instead of a close.
    if (!innerSide && !progress.innerBroken && hooks.propagateAbruptClose) inner->abort();
    if (progress.cause.empty()) {
      progress.cause = innerSide ? (forwarded ? "peer-lost" : "worker-lost") :
          (!execution ? "client-lost" : "ingress-lost");
      if (progress.direction.empty()) progress.direction = innerSide ? "worker" : "client";
    }
    finish();
  }

  // The code a failed Worker side ends the connection with: the limit that ended the request, else RESULT_UNCERTAIN. The
  // request toward workerd ends after its socket (capnp closes the socket, then rethrows), so its outcome is awaited a
  // little when no limit row is there yet.
  kj::Promise<std::string> failureCode(bool failed) {
    const auto deadline = timer.now() + 1000 * kj::MILLISECONDS;
    auto lookup = [&]() -> kj::Promise<std::string> {
      if (hooks.limitCode) co_return hooks.limitCode();
      if (hooks.lookupLimit && timer.now() < deadline) {
        try { co_return co_await timer.timeoutAt(deadline, hooks.lookupLimit()); }
        catch (const kj::Exception&) {}
      }
      co_return std::string();
    };
    auto code = co_await lookup();
    if (code.empty()) {
      if (!settled && timer.now() < deadline) {
        // A worker close and an overlapping send failure can both need the same settlement.
        if (!innerDone) {
          auto pair = kj::newPromiseAndFulfiller<void>();
          innerDoneFulfiller = kj::mv(pair.fulfiller);
          innerDone.emplace(pair.promise.fork());
        }
        co_await innerDone->addBranch().exclusiveJoin(timer.atTime(deadline));
      }
      code = co_await lookup();
    }
    if (code.empty() && (failed || progress.innerFailed)) code = "RESULT_UNCERTAIN";
    co_return code;
  }

  // The node ends the connection: both sides get `code` (1001 going away).
  void nodeClose(uint16_t code, const std::string& reason, const std::string& why) {
    if (progress.direction.empty()) { progress.direction = "node"; progress.firstCode = code; progress.firstReason = reason; }
    if (progress.cause.empty()) progress.cause = why;
    beginClosing();
    if (!progress.outerBroken) tasks.add(outerWriter.close(*outer, code, reason).catch_([](kj::Exception&&) {}));
    if (!progress.innerBroken) tasks.add(innerWriter.close(*inner, code, reason).catch_([](kj::Exception&&) {}));
  }

  // After the first close frame the other side has the grace to answer; then the relay answers what is still open with the
  // first side's code and ends.
  void beginClosing() {
    if (progress.closing) return;
    progress.closing = true;
    fenceHandoff();
    grace = timer.afterDelay(CLOSE_GRACE_MS * kj::MILLISECONDS).then([this]() -> kj::Promise<void> {
      if (progress.cause.empty()) progress.cause = "grace";
      auto answer = [this](Writer& writer, kj::WebSocket& socket, bool broken) -> kj::Promise<void> {
        if (broken || writer.hasClosed()) return kj::READY_NOW;
        return writer.close(socket, progress.firstCode ? progress.firstCode : 1000, progress.firstReason).catch_([](kj::Exception&&) {});
      };
      auto innerAnswer = answer(innerWriter, *inner, progress.innerBroken);
      return kj::joinPromises(kj::arr(answer(outerWriter, *outer, progress.outerBroken), kj::mv(innerAnswer)))
          .exclusiveJoin(timer.afterDelay(200 * kj::MILLISECONDS));
    }).then([this]() {
      progress.closeGraceExpired = true;
      finish();
    }).eagerlyEvaluate(nullptr);
  }
  void startDirect(IngressWorkerSocket& endpoint) {
    KJ_REQUIRE(!handoff && !resumedReads && !hooks.beforeFrame && execution && !forwarded);
    direct = &endpoint;
    direct->subscribe(*this);
    readClient();
  }
  kj::Promise<void> drainPumps() {
    if (activePumps != 0 || (handoff && handoff->committed)) return kj::READY_NOW;
    return kj::joinPromises(kj::arr(kj::mv(toWorker), kj::mv(toClient)));
  }
  void finish() {
    if (auto* owner = std::exchange(completion, nullptr)) owner->transportEnded();
    else if (end.get() && end->isWaiting()) end->fulfill();
  }

  kj::Timer& timer;
  kj::WebSocket* const outer;
  kj::WebSocket* const inner;
  const bool execution, forwarded;
  Hooks hooks;
  State progress;
  WebSocketHandoffProgress handoffProgress;
  std::unique_ptr<Handoff> handoff;
  std::optional<HandoffReads> resumedReads;
  Writer outerWriter;
  Writer innerWriter;
  kj::Promise<void> toWorker = nullptr, toClient = nullptr;
  IngressWorkerSocket* direct = nullptr;
  unsigned activePumps = 2;
  Completion* completion = nullptr;
  kj::Own<kj::PromiseFulfiller<void>> end;
  bool settled = false;
  kj::Own<kj::PromiseFulfiller<void>> innerDoneFulfiller;
  std::optional<kj::ForkedPromise<void>> innerDone;
  kj::Promise<void> grace = nullptr;
  struct Errors final: kj::TaskSet::ErrorHandler { void taskFailed(kj::Exception&&) override {} } errors;
  kj::TaskSet tasks{errors};
  bool started = false;
};

}  // namespace coworkerd
