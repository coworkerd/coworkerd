#pragma once

#include "locator-recovery.h"
#include "partner-log.h"
#include "retirement-view.h"
#include "term-membership.h"
#include "term-listing.h"
#include "object-store.h"

#include <kj/debug.h>

#include <algorithm>
#include <exception>
#include <utility>

namespace coworkerd::data {

struct TermCodecs {
  uint64_t format;
  auto encodeTerm(const TermRecord& record) const { return data::encodeTerm(record, format); }
  auto encodeEnd(const EndMark& record) const { return data::encodeEnd(record, format); }
  auto decodeEnd(std::string_view bytes) const { return data::decodeEnd(bytes, format); }
  auto decodeTerm(std::string_view bytes) const { return data::decodeTerm(bytes, format); }
};

// Local recovery must go through the same durable append fence as remote
// finish. Reading the list of uploaded databases directly would skip it.
class TermLogPages final: public PagedTermPartners {
public:
  using Remote = std::function<kj::Promise<std::optional<PartnerPage>>(
      std::string, Shard, Term, Term, std::string)>;
  TermLogPages(std::string self, PartnerLog& log, uint32_t shardCount, uint32_t limit, Remote remote)
      : PagedTermPartners([shardCount](const Object& object, const Shard& scope) {
          return object.namespaceId == scope.namespaceId && shardOf(object.objectId, shardCount) == scope.number;
        }), self(std::move(self)), log(log), limit(limit), remote(std::move(remote)) {
    KJ_REQUIRE(!this->self.empty() && shardCount && limit, "invalid partner page binding");
  }

  kj::Promise<std::optional<PartnerPage>> finishPage(
      std::string id, Shard shard, Term old, Term successor, std::string cursor) override {
    if (id != self) return remote(std::move(id), std::move(shard), old, successor, std::move(cursor));
    return log.finish(std::move(shard), old, successor, std::move(cursor), limit)
        .then([](PartnerPage page) { return std::optional{std::move(page)}; });
  }

private:
  std::string self;
  PartnerLog& log;
  uint32_t limit;
  Remote remote;
};

// Bind one acquisition to its namespace, tenant mapping, cluster and local
// membership epoch. The same bindings apply to background acquisitions.
struct TermChecks {
  std::function<bool()> live;                       // lease clock and local fences
  std::function<kj::Promise<void>()> marker;         // checked cluster id and features
  std::function<kj::Promise<bool>()> active;         // current mapping and namespaceActive
  std::function<kj::Promise<bool>(std::string)> retired;
  // Read the complete bucket view in shard order, excluding retired ids. Reject a partial or uncertain read.
  std::function<kj::Promise<std::vector<Member>>()> members;
  // Shared by all acquisitions. Covers the original process identity
  // and the specific term stopped by OwnerDrain.
  std::function<bool(const TermRecord&)> fenced;
  // Confirm the exact name through the alarm module (§11), including
  // after a lost reply. A live candidate cannot serve until OPEN wins.
  std::function<kj::Promise<AlarmLocator>(AlarmLocator)> confirmLocator;
  // When the adapter queues fresh creates, wait here. The store must
  // dispatch createOnce immediately after the final membership check.
  std::function<kj::Promise<void>()> waitToDispatch = nullptr;
  // The shared NamespaceDispatch watches the entire conditional create,
  // including its final member check, uncertain reply and namespace reread.
  using Attempt = std::function<kj::Promise<bool>()>;
  std::function<kj::Promise<bool>(Attempt)> grant;
  // Isolated fault tests may delay this exact winner before returning
  // to the namespace grant's post-create check. No hook in the daemon.
  std::function<kj::Promise<void>(const TermRecord&)> afterCreate;
  // Remember an unresolved conditional create across caller cancellation.
  // Retain our winner until adoption. Clear only a definite failure or conflict here.
  std::function<void(const TermRecord&, bool)> sending = {};
  RetirementView retirements = {};
  std::function<void(const TermTip&)> observed = {};
  std::function<bool(const TermRecord&)> dispatched = {};
  EndDispatch* ending = nullptr;
  std::function<bool(std::string_view)> rememberValidator = {};
  // Includes present but ineligible owners, unlike the proposal snapshot.
  std::function<kj::Promise<bool>(std::string)> present = {};
  // true syncs the exact proposal, false removes it and syncs the directory.
  std::function<kj::Promise<void>(const TermRecord&, bool)> receipt = {};
  // R1. Shared by the short-lived stores of one returning shard grant.
  std::optional<TermRecord>* replayedReceipt = nullptr;
  // Read everything from the bucket, also what the node's own rounds know.
  bool ask = false;
};

// Owned by a single partner transition, across short-lived store adapters.
// A known winner only permits read-back. An unresolved send additionally
// retains the exact bytes that may still land in this local epoch.
struct PartnerDispatch {
  bool sent = false;
  std::optional<std::string> unresolved;
};

// docs/durable-data-format.md §§6.1–6.5. Objects is the node's ObjectStore
// or a controlled store. The codecs use the verified bucket format. Terms,
// end marks are immutable for the life of the namespace.
template <class Objects, class Codecs, class Progress = ListingProgress, class Store = TermStore>
class BucketTerms final: public Store {
public:
  using Creation = typename Store::Creation;
  BucketTerms(Objects& objects, Codecs codecs, Shard shard, Member member, TermChecks checks)
      : objects(objects), codecs(std::move(codecs)), shard(std::move(shard)),
        member(std::move(member)), checks(std::move(checks)) {}

  // A partner change can return SUPERSEDED for a stale plan as well
  // as a lost term. Report conclusive bucket evidence in the same turn
  // that reads it. The two records live throughout this attempt.
  struct Change {
    const TermRecord& open;
    const TermRecord& next;
    PartnerDispatch& dispatch;
    std::function<void()> lost;

    void closed(uint64_t number) const {
      if (number == open.number || number == next.number) lost();
    }
  };
  void observeChange(Change observer) { change.emplace(std::move(observer)); }

  // Resolve an uncertain partner PUT before running the ordinary term
  // algorithm. A visible successor goes through its usual winner checks.
  // Until then, only this exact request may race its own delayed write.
  kj::Promise<void> replayChange() {
    KJ_REQUIRE(change.has_value());
    auto& [old, next, dispatch, lost] = *change;
    if (!dispatch.unresolved) co_return;
    KJ_REQUIRE(dispatch.sent && *dispatch.unresolved == codecs.encodeTerm(next) &&
        next.shard == shard && next.number == old.number + 1 && next.owner == old.owner &&
        next.instance == old.instance && fenced(old) && !fenced(next), "unrelated partner replay");
    // An unresolved dispatch already passed handover. It may only
    // resend its own bytes, even if today's partner plan differs.
    if (co_await propose(next, {}) != Creation::MATCH) lost();
  }

  kj::Promise<bool> active(Shard scope) override {
    requireScope(scope);
    auto result = co_await checks.active();
    checkLive();
    co_return result;
  }

  kj::Promise<void> checkMarker() override {
    checkLive();
    co_await checks.marker();
    checkLive();
  }

  // I3 and E4. Read only the tip's end mark. A failed GET cannot
  // establish damage. Recheck the namespace before publishing a result.
  kj::Promise<TermTip> tip(Shard scope) override {
    requireScope(scope);
    KJ_REQUIRE(co_await active(scope), "inactive shard");
    auto chain = co_await listTerms<Objects, Progress>(objects, scope);
    checkLive();
    TermTip result{{}, {}, chain.validator, chain.acquired, chain.damaged};
    if (!chain.damaged && chain.number) {
      auto bytes = co_await read(key(TermKey{scope, chain.number, TermKey::TERM}));
      result.term = codecs.decodeTerm(bytes);
      KJ_REQUIRE(result.term.has_value() && result.term->number == chain.number && result.term->shard == scope,
          "invalid term identity");
      if (chain.ended) {
        auto mark = co_await read(key(TermKey{scope, chain.number, TermKey::END}));
        result.end = codecs.decodeEnd(mark);
        auto proof = result.end ? endProof(*result.term, *result.end) : EndProof::INVALID;
        result.damaged = proof == EndProof::INVALID ||
            (proof == EndProof::RETIREMENT_REQUIRED && !(co_await declaredLost(result.term->owner.nodeId)));
      }
    }
    // A successful PUT or the predecessor's end alone cannot retire the
    // empty-roster proof. Wait for an actual read of a valid later term.
    auto pendingReceipt = checks.replayedReceipt;
    if (result.term && !result.damaged && pendingReceipt && *pendingReceipt &&
        result.term->number > (*pendingReceipt)->number) {
      auto old = **pendingReceipt;
      co_await checks.receipt(old, false);
      if (*pendingReceipt == old) pendingReceipt->reset();
    }
    KJ_REQUIRE(co_await active(scope), "namespace withdrawn during listing");
    if (result.term && !result.damaged) {
      if (!seen || seen->number < result.term->number) {
        preceding = std::move(seen);
        seen = result.term;
      }
      // An unanswered end may have landed before this registration.
      // A subsequent validated key resolves that dispatch too.
      auto& dispatch = checks.ending ? *checks.ending : localEnd;
      if (dispatch.pending) {
        auto pending = codecs.decodeEnd(*dispatch.pending);
        KJ_REQUIRE(pending.has_value() && pending->shard == shard, "unrelated end dispatch");
        if (result.term->number > pending->number ||
            (result.end && result.end->number == pending->number)) dispatch.pending.reset();
      }
    }
    if (checks.observed) checks.observed(result);
    co_return result;
  }

  kj::Promise<TermRecord> record(Shard scope, uint64_t number) {
    requireScope(scope);
    auto bytes = co_await read(key(TermKey{scope, number, TermKey::TERM}));
    auto value = codecs.decodeTerm(bytes);
    KJ_REQUIRE(value.has_value() && value->number == number && value->shard == scope, "invalid term identity");
    co_return std::move(*value);
  }

  // P2 and O1: any bytes fence N, even when they cannot justify handover.
  kj::Promise<bool> ended(Shard scope, uint64_t number) override {
    requireScope(scope);
    auto response = co_await objects.get(key(TermKey{scope, number, TermKey::END}));
    checkLive();
    if (response.status == 200) co_return true;
    requireStorage(response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey",
        "cannot establish end mark");
    co_return false;
  }

  // E1-E5. The caller has stopped confirmation and supplies the result
  // of the local publication / directory proof for owner marks.
  kj::Promise<TermTip> endTerm(TermRecord old, EndMark::Kind intent, EndDispatch& dispatch,
      bool published) {
    requireScope(old.shard);
    KJ_REQUIRE(bool(checks.grant), "missing namespace grant");
    auto attempt = [&]() -> kj::Promise<bool> {
      // The listing comes first: what is judged after it counts a time in
      // which this node stood still.
      auto current = co_await tip(shard);
      co_await checkMarker();
      KJ_REQUIRE(!(co_await declaredLost(member.nodeId)), "retired end writer");
      KJ_REQUIRE(!current.damaged && current.term.has_value(), "no valid term to end");
      if (current.term->number > old.number || (current.term == old && current.end)) {
        if (dispatch.pending) {
          auto pending = codecs.decodeEnd(*dispatch.pending);
          if (pending && pending->shard == shard && pending->number == old.number) dispatch.pending.reset();
        }
        co_return true;
      }
      KJ_REQUIRE(current.term == old, "unrelated term to end");
      std::string bytes;
      if (dispatch.pending) {
        bytes = *dispatch.pending;
        auto initial = codecs.decodeEnd(bytes);
        KJ_REQUIRE(initial.has_value() && initial->shard == shard && initial->number == old.number &&
            initial->writer.nodeId == member.nodeId && initial->writer.nodeEpoch <= member.nodeEpoch,
            "unrelated end replay");
      } else {
        EndMark proposal{shard, old.number, member, intent};
        auto proof = endProof(old, proposal);
        KJ_REQUIRE(proof != EndProof::INVALID, "ineligible end writer");
        if (proof == EndProof::OWNER) {
          KJ_REQUIRE(published, "missing handover proof");
        } else if (member.nodeId != old.owner.nodeId && !(co_await declaredLost(old.owner.nodeId))) {
          KJ_REQUIRE(proof == EndProof::PARTNERS && bool(checks.present) &&
              !(co_await checks.present(old.owner.nodeId)), "owner is protected");
        }
        bytes = codecs.encodeEnd(proposal);
      }
      checkLive();
      KJ_REQUIRE(!dispatch.pending || *dispatch.pending == bytes, "concurrent end dispatch");
      dispatch.pending = bytes;
      auto name = key(TermKey{shard, old.number, TermKey::END});
      bool created = false;
      try {
        created = (co_await objects.createOnce(name, bytes)).created;
      } catch (const kj::Exception& error) {
        if (!isWriteOutcomeUnknown(error)) throw;
      }
      checkLive();
      // A 409 or timeout with an absent key leaves the exact bytes
      // bound for the next attempt. The winner may be somebody else's.
      KJ_REQUIRE(created || co_await ended(shard, old.number), "unresolved end dispatch");
      if (dispatch.pending == bytes) dispatch.pending.reset();
      co_return true;
    };
    KJ_REQUIRE(co_await checks.grant(std::ref(attempt)), "namespace withdrawn during end");
    co_return co_await tip(shard);
  }

  bool dispatched(const TermRecord& proposal) const override {
    if (change && change->dispatch.sent && proposal == change->next) return true;
    return checks.dispatched && checks.dispatched(proposal);
  }

  kj::Promise<TermTip> end(TermRecord old, EndMark::Kind kind, bool published) override {
    return endTerm(std::move(old), kind, checks.ending ? *checks.ending : localEnd, published);
  }

  kj::Promise<bool> release(TermRecord open) override {
    requireScope(open.shard);
    KJ_REQUIRE(open.owner == member, "released by another registration");
    auto& dispatch = checks.ending ? *checks.ending : localEnd;
    if (dispatch.pending) co_return false;
    auto bytes = codecs.encodeEnd({shard, open.number, member, EndMark::RELEASED});
    dispatch.pending = bytes;
    bool created = false;
    try {
      created = (co_await objects.createOnce(key(TermKey{shard, open.number, TermKey::END}), bytes)).created;
    } catch (const kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) throw;
    }
    checkLive();
    if (created) dispatch.pending.reset();
    co_return created;
  }

  kj::Promise<std::optional<TermRecord>> latest(Shard scope) override {
    auto current = co_await tip(scope);
    KJ_REQUIRE(!current.damaged, "damaged shard history");
    co_return current.term;
  }

  kj::Promise<std::optional<TermRecord>> previous(Shard scope, uint64_t before) override {
    if (before <= 1) co_return std::nullopt;
    co_return co_await record(scope, before - 1);
  }

  kj::Promise<bool> confirm(TermRecord candidate) override {
    auto current = co_await tip(shard);
    if (current.damaged || current.end || current.term != candidate) {
      if (change) change->lost();
      co_return false;
    }
    if (fenced(candidate) || (checks.rememberValidator && !checks.rememberValidator(current.validator)))
      co_return false;
    KJ_REQUIRE(bool(checks.confirmLocator), "missing locator publisher");
    auto expected = termLocator(candidate);
    std::exception_ptr failure;
    try {
      auto locator = co_await checks.confirmLocator(expected);
      KJ_REQUIRE(locator == expected, "unrelated alarm locator");
    } catch (...) {
      failure = std::current_exception();
    }
    // A failed locator may have raced an end. A conclusive listing
    // displaces the grant even when the locator reply was interrupted.
    auto final = co_await listTerms<Objects, Progress>(objects, shard, candidate.number);
    if (!currentTerm(final, candidate.number, current.validator)) {
      if (change) change->lost();
      co_return false;
    }
    if (failure) std::rethrow_exception(failure);
    co_return !fenced(candidate) && co_await active(shard) && !fenced(candidate);
  }

  const TermRecord& lastOpen(uint64_t number) const {
    if (seen && seen->number == number) return *seen;
    KJ_REQUIRE(number && preceding && preceding->number == number, "missing takeover predecessor");
    return *preceding;
  }

  bool fenced(const TermRecord& proposal) const override {
    return proposal.shard != shard || proposal.owner.nodeId != member.nodeId ||
        proposal.owner.nodeEpoch != member.nodeEpoch || retirementSeen(member.nodeId) ||
        !checks.live() || checks.fenced(proposal);
  }

  kj::Promise<bool> membershipCurrent(Shard scope, std::span<const Member> expected) override {
    requireScope(scope);
    co_return co_await compareMembers({expected.begin(), expected.end()});
  }

  // T2-T5. A missing snapshot is reserved for an exact replay. The
  // caller retains a dispatched proposal until it is adopted or lost.
  kj::Promise<Creation> propose(TermRecord proposal, std::optional<std::span<const Member>> expected,
      typename Store::CheckPartners stillHandedOver = {}) {
    requireScope(proposal.shard);
    bool first = expected.has_value();
    bool sole = proposal.partners.empty();
    bool previousEpoch = proposal.owner != member;
    KJ_REQUIRE(!previousEpoch || (!first && sole && proposal.owner.nodeId == member.nodeId &&
        proposal.owner.nodeEpoch < member.nodeEpoch), "foreign proposal replay");
    KJ_REQUIRE(previousEpoch || !fenced(proposal), "fenced proposal");
    KJ_REQUIRE(bool(checks.grant) && (!sole || checks.receipt), "incomplete dispatch guards");
    auto name = key(TermKey{shard, proposal.number, TermKey::TERM});
    auto bytes = codecs.encodeTerm(proposal);
    auto readWinner = [&]() -> kj::Promise<std::optional<Creation>> {
      auto response = co_await objects.get(name);
      checkLive();
      if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
      requireStorage(response.status == 200, "cannot establish proposal winner");
      co_return response.bytes == bytes ? Creation::MATCH : Creation::CONFLICT;
    };
    std::optional<Creation> result;
    bool sent = !first;
    auto send = [&]() -> kj::Promise<bool> {
      if (checks.waitToDispatch) co_await checks.waitToDispatch();
      auto current = co_await tip(shard);  // first, as in endTerm()
      co_await checkMarker();
      KJ_REQUIRE(!(co_await declaredLost(member.nodeId)), "retired proposer");
      KJ_REQUIRE(!current.damaged, "damaged ownership chain");
      if (current.term && current.term->number >= proposal.number) {
        result = co_await readWinner();
        KJ_REQUIRE(result.has_value(), "listed term disappeared");
        if (current.term->number > proposal.number || current.end) result = Creation::CONFLICT;
        co_return *result == Creation::MATCH;
      }
      KJ_REQUIRE((current.term.has_value() ? current.end && current.term->number + 1 == proposal.number
                              : proposal.number == 1), "unavailable proposal slot");
      if (first) {
        if (!co_await compareMembers({expected->begin(), expected->end()})) {
          result = Creation::STALE_MEMBERSHIP;
          co_return false;
        }
        if (stillHandedOver && !stillHandedOver()) {
          result = Creation::STALE_PARTNERS;
          co_return false;
        }
      } else {
        result = co_await readWinner();
        if (result) co_return *result == Creation::MATCH;
      }
      checkLive();
      KJ_REQUIRE(previousEpoch || !fenced(proposal), "fenced before term dispatch");
      if (first && change) {
        KJ_REQUIRE(change->next == proposal && !change->dispatch.sent, "changed partner attempt");
        change->dispatch = {true, bytes};
      }
      if (first && checks.sending) checks.sending(proposal, true);
      sent = true;
      bool created = false;
      try {
        created = (co_await objects.createOnce(name, bytes)).created;
      } catch (const kj::Exception& error) {
        if (!isWriteOutcomeUnknown(error)) throw;
      }
      checkLive();
      if (created) result = Creation::MATCH;
      else result = co_await readWinner();
      KJ_REQUIRE(result.has_value(), "unresolved term dispatch");
      if (*result == Creation::MATCH && checks.afterCreate) co_await checks.afterCreate(proposal);
      co_return *result == Creation::MATCH;
    };

    // R1 and T4 both start with a read. Only the missing-key case
    // re-enters the conditional dispatch under the current lease.
    if (!first) {
      result = co_await readWinner();
      if (result == Creation::MATCH) {
        auto current = co_await tip(shard);
        KJ_REQUIRE(!current.damaged && current.term.has_value() &&
            current.term->number >= proposal.number, "inconclusive proposal listing");
        if (current.term->number > proposal.number || current.end) result = Creation::CONFLICT;
      }
    }
    if (!result) {
      if (first && sole) co_await checks.receipt(proposal, true);
      std::exception_ptr failure;
      try {
        bool granted = co_await checks.grant(std::ref(send));
        KJ_REQUIRE(result.has_value() && (granted || *result != Creation::MATCH),
            "namespace withdrawn during proposal");
      } catch (...) {
        failure = std::current_exception();
      }
      if (failure) {
        if (!sent && sole) co_await checks.receipt(proposal, false);
        std::rethrow_exception(failure);
      }
    }
    if (change && change->dispatch.sent) change->dispatch.unresolved.reset();
    if (*result != Creation::MATCH) {
      if (sole) co_await checks.receipt(proposal, false);
      if (sent && checks.sending) checks.sending(proposal, false);
    } else if (previousEpoch && checks.replayedReceipt) {
      *checks.replayedReceipt = proposal;
    }
    checkLive();
    if (change && *result == Creation::CONFLICT) change->lost();
    co_return *result;
  }

  kj::Promise<Creation> createTerm(TermRecord proposal,
      std::optional<std::span<const Member>> expected, typename Store::CheckPartners checkPartners) override {
    KJ_REQUIRE(expected.has_value() || dispatched(proposal), "unbound term replay");
    return propose(std::move(proposal), expected, std::move(checkPartners));
  }

  kj::Promise<Creation> replayReceipt(TermRecord term) override {
    KJ_REQUIRE(term.partners.empty() && !term.confirmations && term.owner.nodeId == member.nodeId,
        "unrelated local receipt");
    return propose(std::move(term), {});
  }

  kj::Promise<bool> declaredLost(std::string nodeId) override {
    checkLive();
    if (!retirementSeen(nodeId)) {
      auto verified = co_await checks.retired(nodeId);
      checks.retirements.observe(nodeId, verified);
    }
    checkLive();
    co_return retirementSeen(nodeId);
  }

  bool retirementSeen(const std::string& nodeId) const override {
    return checks.retirements.seen(nodeId);
  }

private:
  Objects& objects;
  Codecs codecs;
  Shard shard;
  Member member;
  TermChecks checks;
  EndDispatch localEnd;
  std::optional<TermRecord> seen, preceding;
  std::optional<Change> change;

  void checkLive() const {
    KJ_REQUIRE(checks.live() && !retirementSeen(member.nodeId), "shard acquisition fenced");
  }
  void requireScope(const Shard& scope) const {
    KJ_REQUIRE(scope == shard, "unrelated shard");
    checkLive();
  }

  kj::Promise<bool> compareMembers(std::vector<Member> expected) {
    auto current = co_await checks.members();
    checkLive();
    co_return includesOwner(current, member) &&
        std::ranges::none_of(current, [&](const Member& id) { return retirementSeen(id.nodeId); }) &&
        std::equal(current.begin(), current.end(), expected.begin(), expected.end(),
            [](const Member& a, const Member& b) { return a.nodeId == b.nodeId && a.nodeEpoch == b.nodeEpoch; });
  }

  kj::Promise<std::string> read(std::string name) {
    auto response = co_await objects.get(std::move(name));
    checkLive();
    requireStorage(response.status == 200, "cannot establish immutable term record");
    co_return std::move(response.bytes);
  }


};

}  // namespace coworkerd::data
