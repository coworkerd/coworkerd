#pragma once

// Node-internal caller lease mirror between a forwarding loop and CONTROL.
//
// The forwarding loop already watches the remote peer's CallerLease in a
// loop-local RequestLease. Rather than exporting a second CallerLeaseServer
// capability and issuing waitForDrain + waitForEnd RPCs on every invocation,
// the forwarding loop passes a PeerCallerLeaseOffer in the shared invocation
// record. CONTROL attaches a local RequestLease mirror with zero CallerLease
// RPCs, learns of drain/abandon/end via a single push entry on its
// LoopMailbox when a transition happens, and releases dropped lease IDs back
// to the owning forwarding loop through that loop's LoopMailbox (zero idle
// timers; LoopMailbox wakes the loop only while sleeping).
//
// Thread confinement matches LoopMailbox: RequestLease objects stay in their
// own loop's table and are touched and destroyed only on that loop's thread.
// Only values, IDs, thread-safe mailbox handles and a one-shot cross-thread
// admission signal cross threads. The promise stays on the forwarding loop.

#include "loop-mailbox.h"
#include "request-lease.h"

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>

namespace coworkerd {

class PeerCallerLeaseControl;
class PeerCallerLeaseSource;

struct PeerCallerLeaseState {
  uint64_t id = 0;
  std::shared_ptr<LoopMailbox<PeerCallerLeaseSource>> toSource;
  std::shared_ptr<LoopMailbox<PeerCallerLeaseControl>> toControl;

  std::mutex mutex;
  bool closing = false;
  bool abandoned = false;
  int64_t deadlineNanos = 0;
  bool closed = false;
  bool sourceActive = true;
  bool controlAttached = false;
  bool shortHttp = false;  // Immutable after the offer leaves the source loop.
};

void releasePeerCallerLeaseSource(const std::shared_ptr<PeerCallerLeaseState>& state);

// Owned by SelectedIngressRequest or PeerInvocationRequest until CONTROL
// claims it via PeerCallerLeaseControl::attach(). If the request is dropped
// before CONTROL attaches, destruction still releases the forwarding loop's
// retained source lease.
class PeerCallerLeaseOffer {
public:
  explicit PeerCallerLeaseOffer(std::shared_ptr<PeerCallerLeaseState> state)
      : state(std::move(state)) {}
  ~PeerCallerLeaseOffer() {
    if (!state) return;
    bool release = false;
    {
      std::lock_guard lock(state->mutex);
      if (!claimed) release = std::exchange(state->sourceActive, false);
    }
    if (release) releasePeerCallerLeaseSource(state);
  }
  KJ_DISALLOW_COPY_AND_MOVE(PeerCallerLeaseOffer);

  template <typename Func>
  std::shared_ptr<PeerCallerLeaseState> claim(Func&& func) {
    std::lock_guard lock(state->mutex);
    KJ_REQUIRE(!claimed, "peer caller lease offer already claimed");
    claimed = true;
    func(*state);
    return state;
  }

  // Installed on the source loop before publishing the offer, and only
  // when the complete first operation is already held on that loop.
  kj::Promise<void> expectShortObjectAdmission() {
    KJ_REQUIRE(!claimed && !hasShortObject(), "duplicate short object admission request");
    auto pair = kj::newPromiseAndCrossThreadFulfiller<void>();
    admission = kj::mv(pair.fulfiller);
    return kj::mv(pair.promise);
  }

  bool hasShortObject() const { return admission.get() != nullptr; }

  // CONTROL after route acceptance. The source may have closed while its
  // update is queued for CONTROL. Serialize against the source observer,
  // not the (possibly stale) local mirror. A still-live drain is allowed.
  bool admitShortObject(kj::TimePoint now) {
    {
      std::lock_guard lock(state->mutex);
      KJ_REQUIRE(claimed && hasShortObject() && !admitted, "invalid short object admission");
      if (!state->sourceActive || !state->controlAttached || state->closed ||
          (state->closing && now >= kj::origin<kj::TimePoint>() + state->deadlineNanos * kj::NANOSECONDS) ||
          !admission->isWaiting()) return false;
      admitted = true;
    }
    admission->fulfill();
    return true;
  }

  // The notification and the completed preparation travel on different
  // queues. A very fast result may be observed before its notification.
  bool shortObjectAdmitted() const {
    std::lock_guard lock(state->mutex);
    return admitted;
  }

private:
  std::shared_ptr<PeerCallerLeaseState> state;
  kj::Own<kj::CrossThreadPromiseFulfiller<void>> admission;
  bool claimed = false;
  bool admitted = false;
};

// CONTROL-side receiver for push-on-event peer caller lease transitions.
// Created, used, and destroyed on CONTROL's event loop thread.
class PeerCallerLeaseControl final: private kj::TaskSet::ErrorHandler {
public:
  using Mailbox = LoopMailbox<PeerCallerLeaseControl>;

  explicit PeerCallerLeaseControl(kj::Timer& timer)
      : timer(timer),
        toControl(std::make_shared<Mailbox>()),
        mirrors(std::make_shared<MirrorTable>()),
        end(*this, toControl, timer, *this) {}

  ~PeerCallerLeaseControl() noexcept(false) { close(); }
  KJ_DISALLOW_COPY_AND_MOVE(PeerCallerLeaseControl);

  std::shared_ptr<Mailbox> mailbox() const { return toControl; }

  // A transport completion and its budget can arrive on separate queues
  // in either order. Consume only facts already published by their owners.
  std::function<void()> consumeReturns;
  bool hasShortHttp() const { return mirrors->shortHttpCount != 0; }

  void close() {
    closed = true;
    end.close();
    auto remaining = std::exchange(mirrors->entries, {});
    for (auto& [id, weak] : remaining) {
      if (auto lease = weak.lock()) lease->close();
    }
  }

  std::shared_ptr<RequestLease> attach(const std::shared_ptr<PeerCallerLeaseOffer>& offer) {
    KJ_REQUIRE(offer != nullptr, "peer caller lease offer is required");
    bool closing = false;
    bool abandoned = false;
    bool alreadyClosed = false;
    int64_t deadlineNanos = 0;
    bool releaseSource = false;
    auto state = offer->claim([&](PeerCallerLeaseState& s) {
      closing = s.closing;
      abandoned = s.abandoned;
      deadlineNanos = s.deadlineNanos;
      alreadyClosed = s.closed || closed;
      if (alreadyClosed) {
        releaseSource = std::exchange(s.sourceActive, false);
      } else {
        s.controlAttached = true;
      }
    });
    if (releaseSource) releasePeerCallerLeaseSource(state);

    auto lease = std::make_shared<RequestLease>(timer);
    if (alreadyClosed) {
      if (abandoned) lease->abandonAt(timer.now(), 0 * kj::MILLISECONDS);
      else lease->close();
      return lease;
    }
    if (closing) {
      const auto stopAt = kj::origin<kj::TimePoint>() + deadlineNanos * kj::NANOSECONDS;
      if (abandoned) lease->abandonAt(stopAt - REQUEST_DRAIN_LIMIT, REQUEST_DRAIN_LIMIT);
      else lease->beginDrainAt(stopAt - REQUEST_DRAIN_LIMIT, REQUEST_DRAIN_LIMIT);
      if (lease->isClosed()) {
        bool release = false;
        {
          std::lock_guard lock(state->mutex);
          state->controlAttached = false;
          release = std::exchange(state->sourceActive, false);
        }
        if (release) releasePeerCallerLeaseSource(state);
        return lease;
      }
    }
    KJ_REQUIRE(mirrors->entries.emplace(state->id, lease).second,
        "duplicate peer caller lease mirror id", state->id);
    lease->attachCallerWatch(std::make_shared<ControlWatch>(std::move(state), mirrors));
    return lease;
  }

  // Delivered on CONTROL's loop via LoopEnd<PeerCallerLeaseControl>.
  void applyClosing(uint64_t id, int64_t deadlineNanos, bool abandoned) {
    auto found = mirrors->entries.find(id);
    if (found == mirrors->entries.end()) return;
    auto lease = found->second.lock();
    if (!lease) {
      mirrors->entries.erase(id);
      return;
    }
    const auto stopAt = kj::origin<kj::TimePoint>() + deadlineNanos * kj::NANOSECONDS;
    if (abandoned) lease->abandonAt(stopAt - REQUEST_DRAIN_LIMIT, REQUEST_DRAIN_LIMIT);
    else lease->beginDrainAt(stopAt - REQUEST_DRAIN_LIMIT, REQUEST_DRAIN_LIMIT);
    if (lease->isClosed()) mirrors->entries.erase(id);
  }

  void applyClosed(uint64_t id, bool abandoned) {
    auto found = mirrors->entries.find(id);
    if (found == mirrors->entries.end()) return;
    auto lease = found->second.lock();
    mirrors->entries.erase(id);
    if (lease) {
      if (abandoned && !lease->wasAbandoned() && !lease->isClosing()) {
        lease->abandonAt(timer.now(), 0 * kj::MILLISECONDS);
      } else {
        lease->close();
      }
    }
  }

  size_t activeMirrorCountForTest() const { return mirrors->entries.size(); }

private:
  void taskFailed(kj::Exception&& error) override {
    KJ_LOG(ERROR, "peer caller lease control delivery failed", error);
  }

  // Shared with ControlWatch on CONTROL's thread so a late-destroyed
  // RequestLease cannot dangle if PeerCallerLeaseControl was destroyed first.
  struct MirrorTable {
    size_t shortHttpCount = 0;
    std::unordered_map<uint64_t, std::weak_ptr<RequestLease>> entries;
  };

  struct ControlWatch {
    ControlWatch(std::shared_ptr<PeerCallerLeaseState> state, std::shared_ptr<MirrorTable> mirrors)
        : state(std::move(state)), mirrors(std::move(mirrors)) {
      if (this->state->shortHttp) ++this->mirrors->shortHttpCount;
    }
    ~ControlWatch() {
      if (state->shortHttp) --mirrors->shortHttpCount;
      mirrors->entries.erase(state->id);
      bool release = false;
      {
        std::lock_guard lock(state->mutex);
        state->controlAttached = false;
        release = std::exchange(state->sourceActive, false);
      }
      if (release) releasePeerCallerLeaseSource(state);
    }
    std::shared_ptr<PeerCallerLeaseState> state;
    std::shared_ptr<MirrorTable> mirrors;
  };

  kj::Timer& timer;
  std::shared_ptr<Mailbox> toControl;
  std::shared_ptr<MirrorTable> mirrors;
  bool closed = false;
  LoopEnd<PeerCallerLeaseControl> end;
};

// Forwarding-loop-side publisher for mirrored peer caller leases. Keeps each
// source RequestLease alive on its owning loop while CONTROL's mirror is still
// alive and open, and receives release IDs over its own LoopMailbox.
class PeerCallerLeaseSource final: private kj::TaskSet::ErrorHandler {
public:
  PeerCallerLeaseSource(uint16_t loopId, std::shared_ptr<PeerCallerLeaseControl::Mailbox> toControl,
      kj::Timer& timer)
      : idPrefix(uint64_t(loopId) << 48),
        toControl(std::move(toControl)),
        toSource(std::make_shared<LoopMailbox<PeerCallerLeaseSource>>()),
        end(*this, toSource, timer, *this) {}

  ~PeerCallerLeaseSource() noexcept(false) { close(); }
  KJ_DISALLOW_COPY_AND_MOVE(PeerCallerLeaseSource);

  void close() {
    closed = true;
    end.close();
    auto remaining = std::exchange(sources, {});
    for (auto& [id, entry] : remaining) {
      if (entry.lease) entry.lease->clearObserver();
      bool notifyControl = false;
      bool abandoned = false;
      {
        std::lock_guard lock(entry.state->mutex);
        entry.state->sourceActive = false;
        if (!entry.state->closed) {
          entry.state->closed = true;
          abandoned = entry.state->abandoned;
          notifyControl = entry.state->controlAttached;
        }
      }
      if (notifyControl && entry.state->toControl) {
        entry.state->toControl->send([](PeerCallerLeaseControl& side, uint64_t leaseId, bool wasAbandoned) {
          side.applyClosed(leaseId, wasAbandoned);
        }, id, abandoned);
      }
    }
  }

  std::shared_ptr<PeerCallerLeaseOffer> mirror(std::shared_ptr<RequestLease> lease, bool shortHttp = false) {
    KJ_REQUIRE(lease != nullptr, "peer caller lease source requires a lease");
    const uint64_t id = idPrefix | (++nextSeq & ((uint64_t(1) << 48) - 1));
    auto state = std::make_shared<PeerCallerLeaseState>();
    state->id = id;
    state->shortHttp = shortHttp;
    state->toSource = toSource;
    state->toControl = toControl;
    state->abandoned = lease->wasAbandoned();
    if (closed || lease->isClosed()) {
      state->closing = true;
      state->closed = true;
      state->sourceActive = false;
      return std::make_shared<PeerCallerLeaseOffer>(std::move(state));
    }
    if (lease->isClosing()) {
      KJ_IF_SOME(stopAt, lease->deadlineTime()) {
        state->closing = true;
        state->deadlineNanos = (stopAt - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS;
      }
    }
    lease->setObserver(std::make_shared<Observer>(state));
    KJ_REQUIRE(sources.emplace(id, Entry{std::move(lease), state}).second,
        "duplicate peer caller lease source id", id);
    return std::make_shared<PeerCallerLeaseOffer>(std::move(state));
  }

  // Delivered on the owning forwarding loop via LoopEnd<PeerCallerLeaseSource>.
  void release(uint64_t id) {
    if (auto found = sources.find(id); found != sources.end()) {
      auto entry = std::move(found->second);
      sources.erase(found);
      if (entry.lease) entry.lease->clearObserver();
    }
  }

  std::function<void()> notifyHttpFinished() const {
    return [mailbox = toControl] {
      if (mailbox) mailbox->send([](PeerCallerLeaseControl& control) {
        if (control.consumeReturns) control.consumeReturns();
      });
    };
  }

  size_t activeSourceCountForTest() const { return sources.size(); }

private:
  void taskFailed(kj::Exception&& error) override {
    KJ_LOG(ERROR, "peer caller lease source delivery failed", error);
  }

  struct Observer final: public RequestLease::Observer {
    explicit Observer(std::shared_ptr<PeerCallerLeaseState> state): state(std::move(state)) {}

    void onClosing(kj::TimePoint stopAt, bool abandoned) override {
      bool notifyControl = false;
      int64_t nanos = 0;
      {
        std::lock_guard lock(state->mutex);
        if (!state->closing && !state->closed) {
          state->closing = true;
          state->abandoned = state->abandoned || abandoned;
          state->deadlineNanos = (stopAt - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS;
          nanos = state->deadlineNanos;
          notifyControl = state->controlAttached;
        }
      }
      if (notifyControl && state->toControl) {
        state->toControl->send([](PeerCallerLeaseControl& side, uint64_t id, int64_t deadlineNanos, bool wasAbandoned) {
          side.applyClosing(id, deadlineNanos, wasAbandoned);
        }, state->id, nanos, abandoned);
      }
    }

    void onClosed(bool abandoned) override {
      bool notifyControl = false;
      bool releaseLocal = false;
      {
        std::lock_guard lock(state->mutex);
        if (!state->closed) {
          state->closed = true;
          state->abandoned = state->abandoned || abandoned;
          notifyControl = state->controlAttached;
          releaseLocal = std::exchange(state->sourceActive, false);
        }
      }
      if (notifyControl && state->toControl) {
        state->toControl->send([](PeerCallerLeaseControl& side, uint64_t id, bool wasAbandoned) {
          side.applyClosed(id, wasAbandoned);
        }, state->id, abandoned);
      }
      if (releaseLocal) releasePeerCallerLeaseSource(state);
    }

    std::shared_ptr<PeerCallerLeaseState> state;
  };

  struct Entry {
    std::shared_ptr<RequestLease> lease;
    std::shared_ptr<PeerCallerLeaseState> state;
  };

  const uint64_t idPrefix;
  uint64_t nextSeq = 0;
  bool closed = false;
  std::shared_ptr<PeerCallerLeaseControl::Mailbox> toControl;
  std::shared_ptr<LoopMailbox<PeerCallerLeaseSource>> toSource;
  std::unordered_map<uint64_t, Entry> sources;
  LoopEnd<PeerCallerLeaseSource> end;
};

inline void releasePeerCallerLeaseSource(const std::shared_ptr<PeerCallerLeaseState>& state) {
  if (state->toSource) {
    state->toSource->send([](PeerCallerLeaseSource& side, uint64_t id) {
      side.release(id);
    }, state->id);
  }
}

}  // namespace coworkerd
