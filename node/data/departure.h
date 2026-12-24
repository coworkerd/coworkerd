#pragma once

#include "state/bucket-marker.h"
#include "owner-recovery.h"
#include "shard-state.h"
#include "term-membership.h"

#include <kj/debug.h>

#include <algorithm>
#include <functional>
#include <map>
#include <tuple>
#include <utility>

namespace coworkerd::data {

// Recheck the applicable holder or departure authority at each actual PUT.
using PublicationSend = std::function<kj::Promise<void>(std::function<kj::Promise<void>()>)>;

// A local index, not a bucket listing. A shard can have more than one
// term needing settlement. Resume strictly after the last completed term.
struct OwnedPosition {
  Shard shard;
  uint64_t number;
  auto operator<=>(const OwnedPosition& other) const {
    return std::tie(shard.namespaceId, shard.number, number) <=>
        std::tie(other.shard.namespaceId, other.shard.number, other.number);
  }
  bool operator==(const OwnedPosition& other) const { return (*this <=> other) == 0; }
};
struct OwnedPage {
  std::vector<TermRecord> terms;
  bool more;
};

struct DepartureTerms {
  using Index = std::map<OwnedPosition, TermRecord>;
  static OwnedPage read(const Index& terms, std::optional<OwnedPosition> after, size_t limit) {
    KJ_REQUIRE(limit, "empty departure page limit");
    OwnedPage page{{}, false};
    auto next = after ? terms.upper_bound(*after) : terms.begin();
    for (; next != terms.end() && page.terms.size() < limit; ++next) page.terms.push_back(next->second);
    page.more = next != terms.end();
    return page;
  }

  // Stop confirmations and acquisitions synchronously. Settle or fence
  // outstanding acquisitions, OPENs and partner changes before paging.
  std::function<void()> stop;
  std::function<kj::Promise<void>()> settle;
  using Page = std::function<kj::Promise<OwnedPage>(std::optional<OwnedPosition>)>;
  Page owned;
  // Scan the unuploaded index independently, including superseded terms.
  // Re-read it after settling owned terms so a drained stream drops out.
  Page retained;
  std::function<bool()> excludedDurably;

  // Both permanent entry points use this after closing partner admission.
  // Leaving owns the drain, highest-term release and reconciliation. Its
  // sink must prove settlement even on a lost reply or change of owner.
  using Resolve = std::function<kj::Promise<bool>(TermRecord)>;
  kj::Promise<void> visit(std::string nodeId, Resolve resolve, Resolve drainRetained) const {
    stop();
    co_await settle();
    KJ_REQUIRE(excludedDurably(), "departure fence not durable");
    co_await scan(nodeId, owned, resolve);
    co_await scan(nodeId, retained, drainRetained);
    KJ_REQUIRE(excludedDurably(), "departure fence lost");
  }

private:
  static kj::Promise<void> scan(const std::string& nodeId, const Page& page, const Resolve& resolve) {
    std::optional<OwnedPosition> after;
    for (;;) {
      auto batch = co_await page(after);
      KJ_REQUIRE(!batch.more || !batch.terms.empty(), "owned terms made no progress");
      for (auto& term: batch.terms) {
        KJ_REQUIRE(term.owner.nodeId == nodeId && !nodeId.empty() && term.owner.nodeEpoch &&
            !term.shard.namespaceId.empty() && term.number, "foreign or invalid owned term");
        KJ_REQUIRE(!after || std::tie(after->shard.namespaceId, after->shard.number, after->number) <
            std::tie(term.shard.namespaceId, term.shard.number, term.number), "unordered owned terms");
        OwnedPosition current{term.shard, term.number};
        KJ_REQUIRE(co_await resolve(std::move(term)), "unresolved ownership at departure");
        after = std::move(current);
      }
      if (!batch.more) co_return;
    }
  }
};

// §6.1. The local worker enumerates a frozen owner index after settling
// admitted writes. Include evicted databases. A missing index or an
// unsettled write returns nullopt, never a successful empty page. The
// offset is local to this snapshot, not a bucket continuation token.
struct Handover {
  struct Stream { Database database; Term term; uint64_t through; };
  // Count at the fence, independently of page length. Walk the index in
  // reverse (object id, database number) order, with each root after its
  // facets. This detects repeated pages without retaining the whole shard.
  struct Page { size_t total; std::vector<Stream> streams; };
  uint32_t shardCount;
  std::function<kj::Promise<std::optional<Page>>(TermRecord, size_t)> page;
  // Read the exact stream's RecoveryJournal on its file worker.
  std::function<kj::Promise<OwnerEvidence>(Database, Term)> read;
  std::function<kj::Promise<bool>(std::string)> exists;
  std::function<kj::Promise<OwnerEvidence>(FacetKey, Term)> settlePublishedFacet = {};

  kj::Promise<void> verify(TermRecord old, std::optional<TermRecord> successor = {}) const {
    size_t offset = 0;
    std::optional<size_t> total;
    std::optional<Database> previous;
    for (;;) {
      auto batch = co_await page(old, offset);
      KJ_REQUIRE(batch.has_value(), "missing handover index");
      if (!total) total = batch->total;
      KJ_REQUIRE(batch->total == *total && batch->streams.size() <= *total - offset &&
          (!batch->streams.empty() || !*total), "incomplete handover index");
      for (const auto& stream: batch->streams) {
        const auto& db = stream.database;
        KJ_REQUIRE(db.object.namespaceId == old.shard.namespaceId &&
            shardOf(db.object.objectId, shardCount) == old.shard.number &&
            validTerm(stream.term) && stream.term == old.number &&
            stream.through, "unrelated handover stream");
        KJ_REQUIRE(!previous || std::tie(db.object.objectId, db.number) <
            std::tie(previous->object.objectId, previous->number), "unordered handover index");
        previous = db;
        auto proof = co_await read(db, stream.term);
        proof.requireStream(db, stream.term);
        KJ_REQUIRE(proof.exposed <= stream.through, "unsettled owner suffix");
        // Only SelectedOwnerCut can persist this reason. It closes the
        // excluded suffix of this stream without crediting publication.
        // Never use it to authorize an owner mark for a current term.
        if (proof.deletion == DeletionBasis::SUPERSEDED) {
          KJ_REQUIRE(successor.has_value() && successor->shard == old.shard && successor->number > old.number &&
              proof.registered && proof.settled == stream.through && proof.published < proof.settled &&
              proof.settled - std::max(proof.published, proof.exposed) <= 1,
              "unproved superseded owner stream");
          continue;
        }
        if (proof.settled) {
          // Namespace deletion has its own retirement path. Neither that
          // nor a facet request is permission to release a live shard.
          KJ_REQUIRE(db.number && proof.deletion == DeletionBasis::FACET &&
              proof.settled == stream.through, "different deletion settlement");
        } else {
          KJ_REQUIRE(proof.published >= stream.through, "unpublished owner stream");
        }
        if (db.number) {
          FacetKey mark{db, true};
          bool deleted = co_await exists(key(mark));
          // The writer drains before marking. A crash can leave a fully
          // published stream with no upload debt and no local settlement.
          if (deleted && !proof.settled) {
            KJ_REQUIRE(proof.registered && proof.published == stream.through && bool(settlePublishedFacet),
                "cannot settle marked facet");
            auto expected = proof;
            expected.settled = stream.through;
            expected.deletion = DeletionBasis::FACET;
            proof = co_await settlePublishedFacet(mark, stream.term);
            KJ_REQUIRE(proof == expected, "different facet settlement receipt");
          }
          KJ_REQUIRE(deleted == bool(proof.settled), "facet mark and settlement disagree");
        }
      }
      offset += batch->streams.size();
      if (offset == *total) co_return;
    }
  }
};

// Only admit a proposal to the term module. It still selects partners,
// recovers the last OPEN (including any sole-holder proof) and arbitrates
// the create. The old term never grants write access on restart.
template <class Store>
struct ProtectedReturn {
  state::NodeDirectory& directory;
  state::NodeRegistration current;
  Store& store;
  std::function<bool()> leased;
  // Departure can close ownership without revoking the lease needed
  // to drain the previous term. Only renewed ownership needs both.
  const VoluntaryDepartureController& admission;

  kj::Promise<void> propose(TermRecord next, std::function<kj::Promise<void>(TermRecord)> acquire) const {
    KJ_REQUIRE(next.owner.nodeId == current.nodeId && next.owner.nodeEpoch == current.epoch &&
        next.instance == current.instance && leased() && admission.mayOpenOrOwnShard(),
        "inactive returning process");
    KJ_REQUIRE((co_await directory.newest(current.nodeId)) == current, "newer registration on return");
    KJ_REQUIRE(!(co_await directory.retired(current.nodeId)), "retired owner");
    KJ_REQUIRE(co_await store.active(next.shard), "inactive shard");
    auto prior = co_await store.latest(next.shard);
    KJ_REQUIRE(prior.has_value() && prior->shard == next.shard && prior->number && next.number > prior->number &&
        next.number - prior->number == 1 && prior->owner.nodeId == current.nodeId &&
        prior->owner.nodeEpoch && prior->owner.nodeEpoch < current.epoch, "another highest term");
    KJ_REQUIRE(!(co_await store.ended(next.shard, prior->number)), "released before return");
    state::NodeRegistration original{prior->owner.nodeId, prior->instance, prior->owner.nodeEpoch};
    KJ_REQUIRE(directory.boundNodeId() == current.nodeId && directory.recorded(original) &&
        directory.recorded(current) && leased() && admission.mayOpenOrOwnShard(),
        "returning owner no longer eligible");
    co_await acquire(std::move(next));
  }
};

// Bound to the returning process's exclusively held directory and lease.
// Check before each old-term write, including a retry. Never use these
// checks to authorize new commits. Only a later OPEN can do that.
template <class Store>
class SoleHolder {
public:
  SoleHolder(state::NodeDirectory& directory, state::NodeRegistration current,
      Store& store, std::function<bool()> leased, Handover handover)
      : directory(directory), current(std::move(current)), store(store), leased(std::move(leased)),
        handover(std::move(handover)) {}

  enum class Operation { UPLOAD, RELEASE };
  // Dispatch immediately. If queued, run this check again at actual send.
  using Send = std::function<kj::Promise<void>(TermRecord)>;
  kj::Promise<void> dispatch(TermRecord old, Operation operation, Send send) const {
    KJ_REQUIRE(bool(send), "missing old-term operation");
    return authorize(std::move(old), operation, std::move(send));
  }

  // Bind the returning holder's OwnerDrain::uploadAll here. The drain
  // fences admitted work and uses dispatch for each actual write. Even a
  // successful no-op must prove the entire prefix before the caller looks
  // for a successor and chooses between reopening and releasing.
  kj::Promise<void> uploadAll(TermRecord old, Send drain) const {
    co_await dispatch(old, Operation::UPLOAD, std::move(drain));
    co_await handover.verify(old);
    co_await authorize(old, Operation::UPLOAD);
  }

private:
  kj::Promise<void> authorize(TermRecord old, Operation operation, Send send = {}) const {
    state::NodeRegistration original{old.owner.nodeId, old.instance, old.owner.nodeEpoch};
    checkIdentity(original);
    KJ_REQUIRE(old.number && old.partners.empty() && !old.confirmations, "not a sole holder");
    if (operation == Operation::RELEASE) {
      co_await handover.verify(old);
      checkIdentity(original);
    }
    KJ_REQUIRE(co_await store.active(old.shard), "inactive shard");
    auto latest = co_await store.latest(old.shard);
    KJ_REQUIRE(latest.has_value() && latest->shard == old.shard && latest->number >= old.number, "missing term");
    bool hasSuccessor = latest->number > old.number;
    KJ_REQUIRE(operation == Operation::UPLOAD || hasSuccessor, "no successor for old release");
    auto actual = hasSuccessor ? co_await store.previous(old.shard, old.number + 1) : std::move(latest);
    KJ_REQUIRE(actual.has_value() && actual->shard == old.shard && actual->number == old.number &&
        actual->owner.nodeId == original.nodeId && actual->owner.nodeEpoch == original.epoch &&
        actual->instance == original.instance && actual->nonce == old.nonce &&
        actual->partners.empty() && !actual->confirmations, "different holder or proposal");
    KJ_REQUIRE(!(co_await store.ended(old.shard, old.number)), "term already released");
    KJ_REQUIRE((co_await directory.newest(current.nodeId)) == current, "registration replaced");
    KJ_REQUIRE(!(co_await directory.retired(current.nodeId)), "retired holder");
    checkIdentity(original);
    if (send) co_await send(std::move(*actual));
  }

  state::NodeDirectory& directory;
  state::NodeRegistration current;
  Store& store;
  std::function<bool()> leased;
  Handover handover;

  void checkIdentity(const state::NodeRegistration& original) const {
    KJ_REQUIRE(original.nodeId == current.nodeId && original.epoch && current.epoch >= original.epoch &&
        directory.boundNodeId() == current.nodeId && directory.recorded(original) &&
        directory.recorded(current) && leased(), "not the original directory or current lease");
  }
};

}  // namespace coworkerd::data
