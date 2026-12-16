#pragma once

#include "bucket-terms.h"
#include "leaving.h"
#include "partner-coverage.h"

namespace coworkerd::data {

// One control-loop binding for the lifetime of a verified OPEN. The
// service owns it across failed uploads, lost replies and caller cancellation.
// The departure worker owns the real stream fence and publication proof.
class PartnerSwitch final: private LeavingIO {
public:
  struct Proposal {
    TermRecord next;
    PartnerView decision;
  };

  PartnerSwitch(LeavingIO& worker, PartnerRefresh<PartnerView> refresh,
      std::function<bool()> released, uint64_t format, std::function<void()> onStop = {},
      std::function<void(PartnerBlocker)> progress = {},
      std::function<kj::Promise<void>()> drainOpen = {})
      : worker(worker), refresh(std::move(refresh)), released(std::move(released)), format(format),
        onStop(std::move(onStop)), progress(std::move(progress)), drainOpen(std::move(drainOpen)) {}
  KJ_DISALLOW_COPY_AND_MOVE(PartnerSwitch);

  // All acquisitions for this OPEN must see the same synchronous stop.
  // A drain fences the old term alone. Lease loss and local release fence both.
  TermChecks bind(TermChecks checks) const {
    checks.fenced = [this, external = std::move(checks.fenced)](const TermRecord& proposal) {
      return !authorized() || (decision && proposal.shard == refresh.open.shard &&
          proposal.number == refresh.open.number) || external(proposal);
    };
    return checks;
  }

  std::optional<PartnerFence> fence() const { return decision; }

  void stopping() const { refresh.stopping(); }

  kj::Promise<void> recheckHandover() {
    KJ_REQUIRE(stopped && decision && authorized(), "missing retained partner drain");
    return uploadAll(refresh.open);
  }

  // A rival can win before a planned drain even starts. Stop just the
  // original streams, without publishing a release or adopting a plan.
  void displaced() { ensureStopped(refresh.open); }

  PartnerGrowth growth(TermStore& store) {
    return checkPartnerGrowth(store, *this, refresh.open, sample());
  }

  // Keep the original proposal and membership together on every retry.
  // A different eligible plan gets a fresh nonce.
  std::optional<Proposal> propose(std::string nonce, uint64_t now) const {
    auto& old = refresh.open;
    if (!authorized() || old.number == UINT64_MAX) return {};
    auto view = sample();
    if (!includesOwner(view.members, old.owner)) return {};
    auto plan = selection(view);
    if (!plan) return {};
    TermRecord next{old.shard, old.number + 1, old.owner, old.instance, std::move(nonce),
        "partners", now, old.owner, old.number, std::move(plan->partners), plan->confirmations};
    (void)encodeTerm(next, format);  // Validate before a synchronous stop.
    // A fresh selection must check the latest term before it can drain.
    // NodePartners reuses its saved proposal on retry, preserving progress.
    if (progress) progress(PartnerBlocker::CHECKING);
    return Proposal{std::move(next), std::move(view)};
  }

  kj::Promise<Takeover> change(TermStore& store, Proposal proposal) {
    check(proposal);
    KJ_REQUIRE(!busy, "overlapping partner attempt");
    busy = true;
    KJ_DEFER(busy = false);
    co_return co_await changePartners(store, *this, refresh.open, std::move(proposal.next),
        std::move(proposal.decision));
  }

  kj::Promise<PartnerSwitchResult> withoutRelease(TermStore& store, Proposal proposal) {
    check(proposal);
    KJ_REQUIRE(!busy, "overlapping partner attempt");
    busy = true;
    KJ_DEFER(busy = false);
    const auto& old = refresh.open;
    // A new store adapter has no matched-proposal cache. On retry pin the
    // original bytes before asking it to create the missing start record.
    if (decision && (co_await store.latest(old.shard)) == proposal.next) {
      if (co_await store.createTerm(proposal.next, std::nullopt, {}) !=
          TermStore::Creation::MATCH) co_return PartnerSwitchResult{};
    }
    PartnerSwitchGuards guards;
    guards.leaseValid = [this, &store, &old] {
      // Only our own retained decision permits resuming a fenced OPEN.
      return authorized() && (decision || !store.fenced(old));
    };
    guards.locallyReleased = released;
    guards.isTermOpen = [&store](Shard shard, uint64_t term) -> kj::Promise<bool> {
      co_return (co_await store.start(shard, term)) == Start::OPEN;
    };
    guards.expectedMembers = proposal.decision.members;
    // A pending commit can become covered during the last release read.
    // Sample again in the same turn that records a fresh fence.
    guards.proposalNeeded = [&](const TermRecord& next) {
      return next == proposal.next && eligible(proposal);
    };
    guards.revalidateProposal = [needed = guards.proposalNeeded](const TermRecord& next)
        -> kj::Promise<bool> { return needed(next); };
    guards.checkPartners = [&] { return eligible(proposal); };
    co_return co_await switchPartnersWithoutRelease(store, *this, old, proposal.next, std::move(guards));
  }

private:
  LeavingIO& worker;
  PartnerRefresh<PartnerView> refresh;
  std::function<bool()> released;
  uint64_t format;
  std::function<void()> onStop;
  std::function<void(PartnerBlocker)> progress;
  std::function<kj::Promise<void>()> drainOpen;
  std::optional<PartnerFence> decision;
  bool stopped = false;
  bool busy = false;

  bool authorized() const {
    return worker.leaseValid() && !released() && worker.selfMember() == refresh.open.owner;
  }

  void check(const Proposal& p) const {
    auto& old = refresh.open;
    (void)encodeTerm(p.next, format);
    KJ_REQUIRE(p.next.shard == old.shard && p.next.previousTerm == old.number &&
        p.next.previousOwner == old.owner && p.next.owner == old.owner && p.next.instance == old.instance &&
        includesOwner(p.decision.members, old.owner), "unrelated partner switch");
  }

  PartnerView sample() const {
    return refresh.refreshPartners(refresh.open, {});
  }

  std::optional<PartnerPlan> selection(const PartnerView& view) const {
    auto& old = refresh.open;
    auto plan = planPartners(old, view, decision);
    if (plan.change != PartnerChange::KEEP) return plan;
    // The policy alone can require a new confirmation count.
    if (!view.policy.confirmations || *view.policy.confirmations == old.confirmations) return {};
    plan = planPartners(old, view, PartnerFence{});
    if (plan.partners != old.partners) return {};
    return plan;
  }

  bool eligible(const Proposal& p) const {
    if (!authorized()) return false;
    auto current = sample();
    if (current.members != p.decision.members) return false;
    auto plan = selection(current);
    return plan && plan->partners == p.next.partners && plan->confirmations == p.next.confirmations;
  }

  std::optional<PartnerFence> partnerFence(const TermRecord& old) const override {
    KJ_REQUIRE(old == refresh.open);
    return decision;
  }
  void beginPartnerDrain(const TermRecord& old, PartnerFence fence) override {
    KJ_REQUIRE(old == refresh.open && authorized(), "foreign or expired partner drain");
    if (decision) {
      KJ_REQUIRE(*decision == fence, "replaced partner drain");
      return;
    }
    decision.emplace(std::move(fence));
    ensureStopped(old);
  }
  void ensureStopped(const TermRecord& old) {
    if (!stopped) {
      if (onStop) onStop();
      worker.stopConfirming(old);
      stopped = true;
    }
  }
  PartnerView refreshPartners(const TermRecord& old, const PartnerView& prior) const override {
    KJ_REQUIRE(old == refresh.open);
    return refresh.refreshPartners(old, prior);
  }
  void stopConfirming(const TermRecord& old) override {
    KJ_REQUIRE(old == refresh.open && authorized());
    KJ_REQUIRE(decision.has_value(), "partner stop without a recorded decision");
    ensureStopped(old);
  }
  kj::Promise<void> uploadAll(TermRecord old) override {
    KJ_REQUIRE(old == refresh.open && decision && authorized(), "unfenced partner drain");
    ensureStopped(old);
    if (progress) progress(PartnerBlocker::UPLOADING);
    try {
      co_await worker.uploadAll(std::move(old));
      KJ_REQUIRE(authorized(), "owner lost before live stream drain");
      if (drainOpen) co_await drainOpen();
    } catch (...) {
      if (progress && authorized()) progress(PartnerBlocker::UPLOAD_FAILED);
      throw;
    }
    KJ_REQUIRE(authorized(), "owner lost during drain");
    if (progress) progress(PartnerBlocker::OPENING);
  }

  // Keep departure operations with the same worker. Only the switch
  // entry points above expose this binding to the two term algorithms.
  kj::Promise<void> notify(Member owner, rpc::Stopping::Reader notice) override {
    return worker.notify(std::move(owner), notice);
  }
  kj::Promise<void> markRestart(Member member, uint64_t deadline) override {
    return worker.markRestart(std::move(member), deadline);
  }
  kj::Promise<bool> releaseIfHighest(Release release) override {
    return worker.releaseIfHighest(std::move(release));
  }
  kj::Promise<std::optional<TermRecord>> latest(Shard shard) override {
    return worker.latest(std::move(shard));
  }
  kj::Promise<void> releasePrevious(Release release) override {
    return worker.releasePrevious(std::move(release));
  }
  kj::Promise<void> uploadPartnerRecords() override { return worker.uploadPartnerRecords(); }
  kj::Promise<void> retire(Member member) override { return worker.retire(std::move(member)); }
};

}  // namespace coworkerd::data
