#pragma once

#include "object-size.h"
#include "shard-state.h"
#include "term-membership.h"

#include <limits>
#include <utility>

namespace coworkerd::data {

// §6.3. Bound to one open term on its event loop. sample() refreshes the
// shared PartnerView from current membership, connections and policy. It
// preserves the term module's notice decisions until that sender returns.
// Visit all local histories for this owner, including unconfirmed streams
// without an open database. Neither callback may yield or do storage I/O.
template <class View>
struct PartnerRefresh {
  TermRecord open;
  uint32_t shardCount;
  std::function<View&()> sample;
  using Visit = std::function<void(const SizeHistory&)>;
  std::function<void(const Visit&)> streams;
  // Process owners publish only the unsettled bit across loops.
  std::function<bool()> processPending = {};

  // After marking the sender, before planning or waiting. Mutate the
  // shared view so a failed read cannot consume an immediate decision.
  void stopping() const { sample().rememberStops(open); }

  // OwnerDrain calls this immediately before the fence and at dispatch.
  // The old planning snapshot may predate both a commit and its upload.
  View refreshPartners(const TermRecord& old, const View&) const {
    KJ_REQUIRE(old.shard == open.shard && old.number == open.number &&
        old.owner.nodeId == open.owner.nodeId && old.owner.nodeEpoch == open.owner.nodeEpoch &&
        old.instance == open.instance && old.nonce == open.nonce &&
        old.partners == open.partners && old.confirmations == open.confirmations,
        "different partner decision");
    auto view = sample();
    view.writesPending = processPending && processPending();
    streams([&](const SizeHistory& history) {
      const auto& size = history.current();
      KJ_REQUIRE(size.term.generation == WRITE_GENERATION && size.term.number == open.number &&
          placedOn(size.database.object, open.shard, shardCount), "unrelated pending stream");
      if (history.writesPending()) view.writesPending = true;
    });
    return view;
  }
};

// The owner supplies the reason from its actual partner decision or
// drain. Reading node state never initiates a change.
enum class PartnerBlocker {
  CHECKING, MEMBERSHIP, ELIGIBILITY, POLICY, UPLOADING, UPLOAD_FAILED, OPENING, RESELECT
};

struct PartnerShortfall {
  Shard shard;
  uint64_t openTerm;
  uint32_t recorded, defaultPartners;
  bool localFlushAlone;
  PartnerBlocker blocker;
};

// CONTROL copies one entry for each active OPEN, including idle shards
// with no writer and full terms that may still have pending commits.
struct OpenDataState {
  Shard shard;
  Term term;
  std::optional<PartnerShortfall> shortfall;
};

class PartnerCoverage {
public:
  // The term module owns eligibility, policy and partner selection.
  // Use its current view, including the refresh being delivered here.
  // A valid increase must stop confirmations synchronously before
  // scheduling upload. No increase leaves ordinary writes enabled.
  using Reconsider = std::function<PartnerBlocker(const TermRecord&)>;

  // Bind to the registered shard count and the same synchronous fence
  // as TermStore. A drain can stop local acknowledgements between reads.
  PartnerCoverage(Shard shard, uint32_t shardCount, Member owner,
      std::function<bool(const TermRecord&)> fenced, Reconsider reconsider)
      : shard(std::move(shard)), shardCount(shardCount), owner(std::move(owner)),
        fenced(std::move(fenced)), reconsider(std::move(reconsider)) {
    KJ_REQUIRE(this->shard.number < shardCount && this->fenced && this->reconsider);
  }

  // Feed complete refreshes in order, including while a create is in
  // flight. A failed refresh cannot lower the last known target.
  void membership(std::optional<std::span<const Member>> complete) {
    if (!complete) return;
    KJ_REQUIRE(includesOwner(*complete, owner) && complete->size() <= std::numeric_limits<uint32_t>::max());
    target = quorum(static_cast<uint32_t>(complete->size()), {}, {}).partners;
    checkShortfall();
  }

  void eligibilityChanged() { checkShortfall(); }

  // Called only on verified authority, never on a proposal or a pending
  // OPEN. A repeated adoption must not reset progress on the same term.
  void adopted(const TermRecord& term) {
    KJ_REQUIRE(term.shard == shard && term.owner.nodeId == owner.nodeId &&
        term.owner.nodeEpoch == owner.nodeEpoch && term.number != 0);
    if (opened && term.number <= opened->number) return;
    opened = term;
    blocker = PartnerBlocker::CHECKING;
    checkShortfall();
  }

  void progress(uint64_t term, PartnerBlocker reason) {
    if (!opened || term != opened->number) return;
    if (reason == PartnerBlocker::UPLOADING || reason == PartnerBlocker::UPLOAD_FAILED ||
        reason == PartnerBlocker::OPENING) {
      KJ_REQUIRE(fenced(*opened), "old term still confirming during partner change");
    }
    blocker = reason;
  }

  std::optional<PartnerShortfall> report() const {
    if (!shortfall()) return {};
    // Once fenced, checkShortfall() no longer runs the growth planner.
    // A discarded selection needs a new proposal even if a replacement
    // has already connected. Inspection must not run that proposal.
    bool stopped = fenced(*opened);
    auto reason = stopped && blocker == PartnerBlocker::ELIGIBILITY ? PartnerBlocker::RESELECT : blocker;
    return PartnerShortfall{shard, opened->number, static_cast<uint32_t>(opened->partners.size()),
        *target, opened->confirmations == 0 && !stopped, reason};
  }

  std::optional<OpenDataState> snapshot() const {
    if (!opened) return {};
    return OpenDataState{shard, {WRITE_GENERATION, opened->number}, report()};
  }

  // All facets follow the object's placement. No database enumeration,
  // activation or local file is needed to answer a lookup.
  std::optional<PartnerShortfall> reportFor(const Database& db) const {
    if (!placedOn(db.object, shard, shardCount)) return {};
    return report();
  }

private:
  Shard shard;
  uint32_t shardCount;
  Member owner;
  std::function<bool(const TermRecord&)> fenced;
  Reconsider reconsider;
  std::optional<uint32_t> target;
  std::optional<TermRecord> opened;
  PartnerBlocker blocker = PartnerBlocker::CHECKING;

  bool shortfall() const {
    return opened && target && opened->partners.size() < *target;
  }

  void checkShortfall() {
    if (!shortfall() || fenced(*opened)) return;
    auto term = opened->number;
    auto reason = reconsider(*opened);
    progress(term, reason);
  }
};

}  // namespace coworkerd::data
