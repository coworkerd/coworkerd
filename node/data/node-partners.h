#pragma once

#include "node-grant.h"
#include "partner-switch.h"

#include <functional>
#include <map>

namespace coworkerd::data {

// One CONTROL binding per verified OPEN. The service retains the binding,
// membership reader, connection history and drain worker across attempts.
// A lost reply retains the proposal. A new serving grant is published
// only after the term module returned OPEN and the namespace was pinned.
class NodePartners {
public:
  static std::shared_ptr<NodePartners> bind(NodeGrant&, BucketMembers&, NodeClaim, PartnerLinks&);
  static std::shared_ptr<NodePartners> bind(NodeGrant& grant, BucketMembers& members, NodeClaim claim,
      PartnerLinks& links, LeavingIO& worker, std::function<void(const PartnerLinks::Refresh::Visit&)> streams) {
    return bind(grant, members, std::move(claim), links, &worker, std::move(streams));
  }
  const TermRecord& winner() const;
  KJ_DISALLOW_COPY_AND_MOVE(NodePartners);

  // The same tracker reports every membership and connection decision
  // synchronously, before scheduling the asynchronous partner change.
  kj::Promise<void> refresh();
  std::optional<PartnerShortfall> reportFor(const Database&) const;
  std::optional<OpenDataState> snapshot() const {
    if (!active()) return {};
    return coverage.snapshot();
  }
  std::optional<TermRecord> propose(std::string nonce, uint64_t now);
  kj::Promise<Takeover> change();
  bool active() const;
  bool switching() const;

private:
  static std::shared_ptr<NodePartners> bind(NodeGrant&, BucketMembers&, NodeClaim,
      PartnerLinks&, LeavingIO*, std::function<void(const PartnerLinks::Refresh::Visit&)>);
  NodePartners(NodeGrant&, std::shared_ptr<OpenedShard>, BucketMembers&, NodeClaim,
      PartnerLinks&, LeavingIO*, PartnerLinks::Refresh);
  BucketTerms<ObjectStore, TermCodecs> store();
  void stepBack();

  std::unique_ptr<NodeGrant> grant;
  std::shared_ptr<OpenedShard> held;
  TermRecord original;
  BucketMembers& members;
  NodeClaim claim;
  PartnerLinks& links;
  PartnerSwitch transition;
  PartnerCoverage coverage;
  std::optional<PartnerSwitch::Proposal> pending;
  PartnerDispatch dispatch;
  bool refreshing = false, changing = false;
};

// A fresh namespace dispatch, highest term, its release (if any) and
// complete shard membership. A failed read must reject the promise.
struct IdleDispatch {
  TermRecord latest;
  std::optional<EndMark> end;
  std::vector<Member> members;
  // Set only after checking this registration's retained proposal or
  // in-flight acquisition. A missing start alone cannot prove ownership.
  bool localPending = false;
};

struct IdleAcquisition {
  Takeover outcome;
  // The exact OPEN record read at result.lastOpen, absent for zero.
  std::optional<TermRecord> lastOpen;
};

// When partners are lost or come back, every shard that this node holds may
// want a change in the same moment. All at once they keep the control loop
// so busy that the store's answers time out and the changes start over. So
// a few go at a time, the shards used last first. The others go on under
// their open terms.
class PartnerTurns {
public:
  static constexpr size_t PLACES = 8;

  kj::Promise<kj::Own<void>> next(const Shard& shard, uint64_t lastUsed) {
    auto pair = kj::newPromiseAndFulfiller<kj::Own<void>>();
    forget(shard);
    byShard.emplace(id(shard), waiting.emplace(lastUsed, Waiting{shard, kj::mv(pair.fulfiller)}));
    settle();
    return kj::mv(pair.promise);
  }
  // A call came for this shard. It does not wait behind unused ones.
  void used(const Shard& shard, uint64_t now) {
    if (byShard.empty()) return;
    auto it = byShard.find(id(shard));
    if (it == byShard.end()) return;
    auto row = waiting.extract(it->second);
    row.key() = now;
    it->second = waiting.insert(kj::mv(row));
  }

private:
  using Key = std::pair<std::string, uint32_t>;
  static Key id(const Shard& shard) { return {shard.namespaceId, shard.number}; }
  struct Waiting {
    Shard shard;
    kj::Own<kj::PromiseFulfiller<kj::Own<void>>> go;
  };
  struct Place {
    PartnerTurns& turns;
    ~Place() noexcept(false) {
      --turns.taken;
      turns.settle();
    }
  };
  using Order = std::multimap<uint64_t, Waiting, std::greater<>>;
  Order waiting;
  std::map<Key, Order::iterator> byShard;
  size_t taken = 0;
  kj::Maybe<kj::Promise<void>> settling;
  bool scheduled = false;

  void forget(const Shard& shard) {
    auto it = byShard.find(id(shard));
    if (it == byShard.end()) return;
    waiting.erase(it->second);
    byShard.erase(it);
  }
  // After everybody who asks in the same moment has asked.
  void settle() {
    if (std::exchange(scheduled, true)) return;
    settling = kj::evalLast([this] {
      while (taken < PLACES && !waiting.empty()) {
        auto row = waiting.extract(waiting.begin());
        byShard.erase(id(row.mapped().shard));
        if (!row.mapped().go->isWaiting()) continue;
        ++taken;
        row.mapped().go->fulfill(kj::heap<Place>(*this));
      }
      scheduled = false;
    }).eagerlyEvaluate(nullptr);
  }
};

// One CONTROL task per shard and local registration. The service owns
// the task, links and grant inputs until cancellation.
// Peer notices already update coverage synchronously in PartnerLinks.
template <class Binding = NodePartners>
class PartnerSchedule {
public:
  struct Hooks {
    std::function<bool()> current;
    std::function<bool(uint64_t)> fenced;
    // optional: registered routes already handle idle and foreground acquisition.
    std::function<kj::Promise<std::optional<IdleDispatch>>(Shard)> lookup;
    // optional: paired with lookup. The term store still checks the live
    // lease, selection and fence at the conditional write itself.
    std::function<kj::Promise<IdleAcquisition>(IdleDispatch)> take;
    std::function<void(std::optional<TermRecord>, Takeover, uint64_t)> report;
    std::function<kj::Promise<void>(std::optional<uint64_t>)> wait;
    std::function<std::string()> nonce;
    std::function<uint64_t()> now;
    std::function<void(const kj::Exception&)> failed;
    // optional: holds one of the node's places for partner changes. Without
    // it every shard changes at once.
    std::function<kj::Promise<kj::Own<void>>()> turn = {};

    void requireComplete() const {
      KJ_REQUIRE(bool(current) && fenced && report && wait && nonce && now && failed, "incomplete partner schedule");
      KJ_REQUIRE(bool(lookup) == bool(take), "incomplete idle acquisition");
    }
  };

  PartnerSchedule(Shard shard, Member local, Hooks hooks)
      : shard(std::move(shard)), local(std::move(local)), hooks(std::move(hooks)) {
    this->hooks.requireComplete();
    KJ_REQUIRE(this->local.nodeEpoch && nodeIdName(this->local.nodeId));
  }
  KJ_DISALLOW_COPY_AND_MOVE(PartnerSchedule);

  void wake() {
    refresh = true;
    notify();
  }

  // Also wire pending-stream and timer changes through links.changed().
  void peerChanged() {
    notify();
    if (resample && resample->isWaiting()) resample->fulfill();
  }

  // A LocatorRecovery sink only queues work. Never keep a page, infer a
  // loss from a peer timeout or grant authority from a delivered term.
  kj::Promise<void> consider(TermRecord hint) {
    KJ_REQUIRE(hint.shard == shard && hint.number, "unrelated idle clue");
    floor = std::max(floor, hint.number);
    wake();
    return kj::READY_NOW;
  }

  // Called by the service for a verified OPEN. Retain the same binding
  // until displaced, even across cancellation or a lost create reply.
  void adopt(TermRecord open, PartnerLinks& links, std::shared_ptr<Binding> binding) {
    KJ_REQUIRE(open.shard == shard && open.owner == local && open.number >= floor &&
        hooks.current() && !hooks.fenced(open.number) && links.matches(open) && binding && binding->active(),
        "invalid partner schedule adoption");
    KJ_REQUIRE(!held || !held->binding->active() ||
        (held->open == open && binding == held->binding && &links == held->links), "replacing live binding");
    floor = open.number;
    held = Owned{std::move(open), &links, std::move(binding)};
    // The foreground may adopt while either idle lookup is suspended.
    // Transfer the deadline watch without cancelling that observation.
    if (resample && resample->isWaiting()) resample->fulfill();
    wake();
  }

  kj::Promise<void> run() {
    KJ_REQUIRE(!running, "duplicate partner drive");
    running = true;
    KJ_DEFER(running = false; wake());
    bool retry = false;
    while (hooks.current()) {
      if (held && !held->binding->active()) {
        held.reset();
        wake();
      }
      if (!dirty) {
        auto signal = kj::newPromiseAndFulfiller<void>();
        sleeper = kj::mv(signal.fulfiller);
        KJ_DEFER(sleeper = nullptr);
        auto delay = held ? held->links->nextCheckMs() : std::nullopt;
        if (retry || delay) {
          co_await signal.promise.exclusiveJoin(hooks.wait(delay));
        } else {
          co_await signal.promise;
        }
        if (!hooks.current()) break;
        if (!dirty) {
          // A continuous silence or stable-link interval can expire
          // without a new membership event. Reevaluate before storage I/O.
          if (held && held->binding->active()) held->links->changed();
          refresh = true;
        }
      }
      dirty = false;
      bool read = std::exchange(refresh, false);
      try {
        if (held && !held->binding->active()) held.reset();
        if (held) {
          auto owner = *held;
          retry = co_await drive(owner, read).exclusiveJoin(deadlines());
        } else {
          // A serving-only schedule leaves idle acquisition to the
          // registered locator and foreground route service.
          if (!hooks.lookup) break;
          retry = co_await idle().exclusiveJoin(deadlines());
        }
      } catch (const kj::Exception& error) {
        if (!hooks.current()) break;
        hooks.failed(error);
        refresh = retry = true;
      }
    }
  }

private:
  struct Owned {
    TermRecord open;
    PartnerLinks* links;
    std::shared_ptr<Binding> binding;
  };
  const Shard shard;
  const Member local;
  Hooks hooks;
  std::optional<Owned> held;
  kj::Own<kj::PromiseFulfiller<void>> sleeper, resample;
  uint64_t floor = 0;
  bool dirty = false, refresh = false, running = false;

  void notify() {
    dirty = true;
    if (sleeper && sleeper->isWaiting()) sleeper->fulfill();
  }

  // Keep the synchronous coverage fence live across membership and
  // change I/O. Peer updates can move the earliest deadline either way.
  kj::Promise<bool> deadlines() {
    while (hooks.current()) {
      auto changed = kj::newPromiseAndFulfiller<void>();
      resample = kj::mv(changed.fulfiller);
      KJ_DEFER(resample = nullptr);
      if (held && held->binding->active()) {
        auto owner = *held;
        if (auto delay = owner.links->nextCheckMs()) {
          co_await changed.promise.exclusiveJoin(hooks.wait(delay));
          if (hooks.current() && owner.binding->active() && held && held->binding == owner.binding &&
              owner.links->nextCheckMs() == 0) owner.links->changed();
          continue;
        }
      }
      co_await changed.promise;
    }
    // Losing authority must not discard a late retirement observation.
    co_await kj::Promise<void>(kj::NEVER_DONE);
    KJ_UNREACHABLE;
  }

  std::optional<uint64_t> selected(const IdleDispatch& d) {
    const auto& term = d.latest;
    KJ_REQUIRE(term.shard == shard && term.number && term.number >= floor, "stale dispatch");
    if (d.end) {
      KJ_REQUIRE(d.end->shard == shard && d.end->number == term.number &&
          endProof(term, *d.end) != EndProof::INVALID, "unrelated release");
    }
    floor = term.number;
    if (!includesOwner(d.members, local)) return {};
    if (term.owner == local && !d.end) {
      if (d.localPending) return term.number;
      return {};
    }
    if (term.number >= UINT32_MAX) return {};
    if (d.end && d.end->kind != EndMark::RELEASED && memberEpoch(d.members, d.end->writer.nodeId)) {
      if (d.end->writer.nodeId == local.nodeId) return term.number + 1;
      return {};
    }
    if (!d.end && term.owner.nodeId == local.nodeId && term.owner.nodeEpoch >= local.nodeEpoch) return {};
    // Joining an existing proposal is also possible before its create
    // becomes visible. Never infer the proposal from the latest number.
    if (d.localPending) return term.number + 1;
    bool lost = ownerLost(d.members, term.owner);
    if (!lost && !d.end) {
      // Only the returning owner may use its protected disk. The
      // acquisition path still verifies identity, authority and start.
      if (term.owner.nodeId == local.nodeId) return term.number + 1;
      return {};
    }
    std::vector<std::string> ids;
    for (auto& m: d.members) ids.push_back(m.nodeId);
    if (lost) ids.push_back(term.owner.nodeId);
    auto order = rendezvousOrder(shard.namespaceId + "/" + std::to_string(shard.number), ids);
    if (successor(order, term.owner.nodeId, d.members) == local) return term.number + 1;
    return {};
  }

  kj::Promise<bool> idle() {
    auto first = co_await hooks.lookup(shard);
    if (!hooks.current() || held || !first) co_return false;
    auto candidate = selected(*first);
    if (!candidate || hooks.fenced(*candidate)) co_return false;
    // A wake schedules another pass. It does not invalidate a complete
    // read. The final dispatch and live fences still decide eligibility.
    auto final = co_await hooks.lookup(shard);
    if (!hooks.current() || held || !final) co_return false;
    auto checked = selected(*final);
    if (final->latest != first->latest || checked != candidate) co_return checked.has_value();
    if (hooks.fenced(*checked)) co_return false;
    auto result = co_await hooks.take(std::move(*final));
    KJ_REQUIRE(result.lastOpen.has_value() == (result.outcome.lastOpen != 0) &&
        (!result.lastOpen || (result.lastOpen->shard == shard &&
            result.lastOpen->number == result.outcome.lastOpen)), "unverified takeover predecessor");
    co_return observe(std::move(result.lastOpen), std::move(result.outcome));
  }

  kj::Promise<bool> drive(Owned owner, bool read) {
    auto& binding = *owner.binding;
    if (read) {
      co_await binding.refresh();
      if (!hooks.current() || !binding.active() || !held || held->binding != owner.binding)
        co_return false;
      // refresh() synchronously delivers the complete view, including
      // events received while reading. Consume that notification once.
      dirty = refresh;
    }
    if (!hooks.current() || !binding.active() || owner.open.number < floor ||
        owner.open.number >= UINT32_MAX ||
        hooks.fenced(owner.open.number + 1)) co_return false;
    auto next = binding.propose(hooks.nonce(), hooks.now());
    if (!next) co_return false;
    KJ_REQUIRE(next->shard == shard && next->owner == local && next->number == owner.open.number + 1,
        "unrelated partner change");
    // The open term goes on meanwhile. The proposal is checked against the
    // members and links of the moment before anything stops.
    kj::Own<void> place;
    if (hooks.turn) place = co_await hooks.turn();
    if (!hooks.current() || !binding.active() || hooks.fenced(next->number)) co_return false;
    auto result = co_await binding.change();
    co_return observe(std::move(owner.open), std::move(result));
  }

  bool observe(std::optional<TermRecord> prior, Takeover result) {
    // Even a delayed result can carry a permanent retirement. The shared
    // tracker, not this task, checks the originating epoch for authority.
    auto status = result.status;
    hooks.report(std::move(prior), std::move(result), local.nodeEpoch);
    if (held && !held->binding->active()) {
      held.reset();
      if (status != Takeover::OPEN && status != Takeover::NAMESPACE_GONE) wake();
    }
    return status != Takeover::OPEN && status != Takeover::NAMESPACE_GONE;
  }
};

}  // namespace coworkerd::data
