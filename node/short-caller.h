#pragma once

#include "caller-lease.h"
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <utility>

namespace coworkerd::short_call {

// One table on the receiving loop per authenticated peer session. Never use
// an attempt number again: a late close belongs to that attempt alone.
class IncomingCallers {
  using Caller = v1::rpc::CallerLease;
  struct State {
    std::unordered_map<uint64_t, std::weak_ptr<RequestLease>> active;
    uint64_t last = 0;
    bool disconnected = false;
  };

  static void apply(kj::Timer& timer, RequestLease& lease, CallerLeaseSnapshot state, bool closed) {
    KJ_REQUIRE(state.closing || (!state.abandoned && state.deadlineNanos == 0), "invalid caller state");
    if (closed) {
      if (state.abandoned) lease.abandonAt(timer.now(), 0 * kj::MILLISECONDS);
      lease.close();
    } else if (state.closing) {
      KJ_REQUIRE(state.deadlineNanos >= 0, "invalid caller deadline");
      // The receiving loop has already translated the sender's remaining
      // time to this clock. Don't restart a drain delayed by admission.
      auto stop = kj::origin<kj::TimePoint>() + state.deadlineNanos * kj::NANOSECONDS;
      if (state.abandoned) lease.abandonAt(stop - REQUEST_DRAIN_LIMIT, REQUEST_DRAIN_LIMIT);
      else lease.beginDrainAt(stop - REQUEST_DRAIN_LIMIT, REQUEST_DRAIN_LIMIT);
    }
  }

  // Only a stream or background consumer that still owns the caller at
  // reply time needs a return capability. Waiting must not keep it alive.
  struct Released {
    explicit Released(kj::Own<kj::PromiseFulfiller<void>> done): done(kj::mv(done)) {}
    ~Released() noexcept(false) { done->fulfill(); }
    kj::Own<kj::PromiseFulfiller<void>> done;
  };
  class Tail final: public Caller::Server {
  public:
    Tail(std::shared_ptr<State> state, uint64_t id, std::shared_ptr<RequestLease> lease)
        : state(std::move(state)), id(id), lease(lease) {
      auto released = kj::newPromiseAndFulfiller<void>();
      done = kj::mv(released.promise).exclusiveJoin(lease->whenClosed()).fork();
      lease->attachCallerWatch(std::make_shared<Released>(kj::mv(released.fulfiller)));
    }
    ~Tail() noexcept(false) {
      state->active.erase(id);
      if (auto current = lease.lock()) current->close();
    }
    kj::Promise<void> waitForEnd(WaitForEndContext) override {
      KJ_REQUIRE(!std::exchange(used, true), "caller tail already claimed");
      return done.addBranch();
    }

    kj::Promise<bool> releasedBefore(kj::Promise<void> limit) {
      return done.addBranch().then([] { return true; }).exclusiveJoin(limit.then([] { return false; }));
    }
  private:
    std::shared_ptr<State> state;
    const uint64_t id;
    std::weak_ptr<RequestLease> lease;
    kj::ForkedPromise<void> done = nullptr;
    bool used = false;
  };

public:
  class Entry {
  public:
    Entry(std::shared_ptr<State> state, uint64_t id, std::shared_ptr<RequestLease> lease)
        : lease(std::move(lease)), state(std::move(state)), id(id) {}
    KJ_DISALLOW_COPY_AND_MOVE(Entry);
    ~Entry() noexcept(false) {
      if (state) {
        state->active.erase(id);
        lease->close();
      }
    }

    // Call after releasing foreground references. A nested answer cannot
    // start a fresh deadline for work governed by the original request.
    kj::Maybe<Caller::Client> answered() {
      KJ_REQUIRE(state != nullptr, "caller already answered");
      if (lease->isClosed() || lease.use_count() == 1) return kj::none;
      Caller::Client tail = kj::heap<Tail>(state, id, lease);
      state.reset();
      return kj::mv(tail);
    }

    // Wait only for a real last release already in flight through CONTROL.
    // A timer can force a tail, never authorize dropping one. Cancellation
    // while waiting still closes the child via Tail's destructor.
    kj::Promise<kj::Maybe<Caller::Client>> finishValue(kj::Promise<void> limit) {
      KJ_REQUIRE(state != nullptr, "caller already answered");
      if (lease->isClosed() || lease.use_count() == 1) co_return kj::none;
      auto tail = kj::heap<Tail>(state, id, lease);
      state.reset();
      lease.reset();
      if (co_await tail->releasedBefore(kj::mv(limit))) co_return kj::none;
      co_return Caller::Client(kj::mv(tail));
    }

    std::shared_ptr<RequestLease> lease;
  private:
    std::shared_ptr<State> state;
    const uint64_t id;
  };

  IncomingCallers() = default;
  KJ_DISALLOW_COPY_AND_MOVE(IncomingCallers);
  ~IncomingCallers() noexcept(false) { close(); }

  kj::Own<Entry> begin(kj::Timer& timer, uint64_t id, CallerLeaseSnapshot initial) {
    KJ_REQUIRE(!state->disconnected && id > state->last, "invalid short object attempt", id);
    state->last = id;
    auto lease = std::make_shared<RequestLease>(timer);
    apply(timer, *lease, initial, false);
    auto entry = kj::heap<Entry>(state, id, std::move(lease));
    state->active.emplace(id, entry->lease);
    return entry;
  }

  void update(kj::Timer& timer, uint64_t id, CallerLeaseSnapshot snapshot, bool closed) {
    auto it = state->active.find(id);
    if (it == state->active.end()) return;
    if (auto lease = it->second.lock()) apply(timer, *lease, snapshot, closed);
  }

  void close() {
    if (std::exchange(state->disconnected, true)) return;
    auto active = std::exchange(state->active, {});
    for (auto& [id, weak]: active) {
      if (auto lease = weak.lock()) lease->close();
    }
  }

private:
  std::shared_ptr<State> state = std::make_shared<State>();
};

// Install immediately after send(), on the loop that took the snapshot.
// Branches on a shared parent support concurrent children without claiming
// its single observer. Dropping this watch never closes the parent's lease.
class OutgoingCaller {
  using Peer = v1::rpc::PeerServer;
public:
  OutgoingCaller(kj::Timer& timer, Peer::Client peer, uint64_t id, std::shared_ptr<RequestLease> caller)
      : updates(publish(timer, kj::mv(peer), id, std::move(caller)).fork()) {}
  KJ_DISALLOW_COPY_AND_MOVE(OutgoingCaller);

  // Race both the foreground answer and any live continuation against
  // failure to propagate a transition. A successful update isn't an answer.
  kj::Promise<void> whenBroken() {
    return updates.addBranch().then([]() -> kj::Promise<void> { return kj::NEVER_DONE; });
  }

  kj::Promise<void> retain(v1::rpc::CallerLease::Client tail) {
    return tail.waitForEndRequest().send().ignoreResult().attach(kj::mv(tail)).exclusiveJoin(whenBroken());
  }

private:
  static kj::Promise<void> send(kj::Timer& timer, Peer::Client& peer, uint64_t id, RequestLease& lease) {
    auto request = peer.updateShortCallerRequest();
    request.setAttempt(id);
    writeCallerLeaseState(timer, snapshotCallerLease(timer, lease), request.initState());
    request.setClosed(lease.isClosed());
    return request.send().ignoreResult();
  }

  static kj::Promise<void> publish(kj::Timer& timer, Peer::Client peer, uint64_t id,
      std::shared_ptr<RequestLease> caller) {
    KJ_REQUIRE(id && caller != nullptr, "missing short object caller");
    if (!caller->isClosing()) {
      co_await caller->whenClosing();
      if (!caller->isClosed()) {
        // Don't let an unacknowledged drain delay an early close.
        auto drain = send(timer, peer, id, *caller);
        auto end = caller->whenClosed().then([&] { return send(timer, peer, id, *caller); });
        co_await kj::joinPromisesFailFast(kj::arr(kj::mv(drain), kj::mv(end)));
        co_return;
      }
    }
    if (!caller->isClosed()) co_await caller->whenClosed();
    co_await send(timer, peer, id, *caller);
  }

  kj::ForkedPromise<void> updates;
};

}  // namespace coworkerd::short_call
