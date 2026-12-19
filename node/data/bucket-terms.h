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
  auto encodeStart(Start start) const { return data::encodeStart(start, format); }
  auto decodeTerm(std::string_view bytes) const { return data::decodeTerm(bytes, format); }
  auto decodeStart(std::string_view bytes) const { return data::decodeStart(bytes, format); }
  auto decodeRelease(std::string_view bytes) const { return data::decodeRelease(bytes, format); }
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
  // Read the complete bucket view in shard order, including protected
  // restarts and excluding retired ids. Reject a partial or uncertain read.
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
  // Includes present but ineligible owners, unlike the proposal snapshot.
  std::function<kj::Promise<bool>(std::string)> present = {};
  // true syncs the exact proposal, false removes it and syncs the directory.
  std::function<kj::Promise<void>(const TermRecord&, bool)> receipt = {};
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
// starts and releases are immutable for the life of the namespace.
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
  kj::Promise<void> replayChange(std::function<kj::Promise<void>()> handover) {
    KJ_REQUIRE(change.has_value());
    auto& [old, next, dispatch, lost] = *change;
    if (!dispatch.unresolved) co_return;
    KJ_REQUIRE(dispatch.sent && *dispatch.unresolved == codecs.encodeTerm(next) &&
        next.shard == shard && next.previousTerm == old.number &&
        next.number == old.number + 1 && next.owner == old.owner && next.instance == old.instance,
        "changed unresolved partner proposal");
    checkLive();
    auto probe = co_await highestNumber();
    if (probe >= next.number) co_return;
    KJ_REQUIRE(probe == old.number, "missing fenced partner term");
    KJ_REQUIRE(fenced(old) && !fenced(next), "missing partner fence");
    co_await handover();
    co_await checkMarker();
    KJ_REQUIRE(bool(checks.grant), "missing namespace grant");
    auto send = [&]() -> kj::Promise<bool> {
      if (checks.waitToDispatch) co_await checks.waitToDispatch();
      if (!(co_await active(shard))) {
        lost();
        co_return false;
      }
      if ((co_await start(shard, old.number)) != Start::OPEN ||
          (co_await release(shard, old.number))) co_return false;
      if ((co_await readTerm(old.number)) != old) {
        lost();
        co_return false;
      }
      auto highest = co_await highestNumber();
      if (highest >= next.number) co_return true;
      KJ_REQUIRE(highest == old.number && fenced(old) && !fenced(next),
          "lost authority for partner replay");
      EpochKey target{shard, next.number, EpochKey::TERM};
      auto prior = co_await objects.get(key(target));
      checkLive();
      if (prior.status == 200) {
        if (prior.bytes != *dispatch.unresolved) {
          lost();
          co_return false;
        }
        dispatch.unresolved.reset();
        co_return true;
      }
      requireStorage(prior.status == 404 && objectErrorCode(prior.bytes) == "NoSuchKey",
          "cannot establish partner replay slot");
      KJ_REQUIRE(fenced(old) && !fenced(next), "partner replay fenced before send");
      // A definite failure of this PUT cannot resolve the first one.
      auto winner = co_await create(target, *dispatch.unresolved, &next, true);
      if (winner != *dispatch.unresolved) {
        lost();
        co_return false;
      }
      dispatch.unresolved.reset();
      if (checks.afterCreate) co_await checks.afterCreate(next);
      co_return true;
    };
    KJ_REQUIRE(co_await checks.grant(std::ref(send)), "partner replay withdrawn or displaced");
    KJ_REQUIRE(!fenced(next), "partner replay fenced");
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
  kj::Promise<TermTip> tip(Shard scope) {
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
    KJ_REQUIRE(co_await active(scope), "namespace withdrawn during listing");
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
  kj::Promise<bool> ended(Shard scope, uint64_t number) {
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
      if (checks.waitToDispatch) co_await checks.waitToDispatch();
      co_await checkMarker();
      KJ_REQUIRE(!(co_await declaredLost(member.nodeId)), "retired end writer");
      auto current = co_await tip(shard);
      KJ_REQUIRE(!current.damaged && current.term.has_value(), "no valid term to end");
      if (current.term->number > old.number || (current.term == old && current.end)) {
        dispatch.pending.reset();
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
      try {
        co_await objects.createOnce(name, bytes);
      } catch (const kj::Exception& error) {
        if (!isWriteOutcomeUnknown(error)) throw;
      }
      checkLive();
      // A 409 or timeout with an absent key leaves the exact bytes
      // bound for the next attempt. The winner may be somebody else's.
      KJ_REQUIRE(co_await ended(shard, old.number), "unresolved end dispatch");
      dispatch.pending.reset();
      co_return true;
    };
    KJ_REQUIRE(co_await checks.grant(std::ref(attempt)), "namespace withdrawn during end");
    co_return co_await tip(shard);
  }

  kj::Promise<std::optional<TermRecord>> latest(Shard scope) override {
    requireScope(scope);
    auto highest = co_await highestNumber();
    // Never use the fresh selection path for a sent term. Only the
    // exact replay below may send while the old OPEN is still latest.
    if (change) {
      auto minimum = change->dispatch.sent ? change->next.number : change->open.number;
      KJ_REQUIRE(highest >= minimum, "missing current or unresolved partner term");
    }
    if (!highest) co_return std::nullopt;
    auto latest = co_await readTerm(highest);
    if (change) {
      if (latest == change->next) {
        change->dispatch.sent = true;
        change->dispatch.unresolved.reset();
      } else if (latest != change->open) change->lost();
    }
    co_return latest;
  }

  kj::Promise<std::optional<TermRecord>> previous(Shard scope, uint64_t before) override {
    requireScope(scope);
    if (before <= 1) co_return std::nullopt;
    // A gap is an error. Do not walk around it to a lower term.
    preceding = co_await readTerm(before - 1);
    co_return preceding;
  }

  // lastOpened walks backwards through VOID terms. Only its last read
  // can describe the partner set that the returned outcome counted.
  const TermRecord& lastOpen(uint64_t number) const {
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
    co_return co_await compareMembers({expected.begin(), expected.end()}, false);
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
      co_await checkMarker();
      KJ_REQUIRE(!(co_await declaredLost(member.nodeId)), "retired proposer");
      auto current = co_await tip(shard);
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
        if (!co_await compareMembers({expected->begin(), expected->end()}, false)) {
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
    if (*result != Creation::MATCH) {
      if (sole) co_await checks.receipt(proposal, false);
      if (sent && checks.sending) checks.sending(proposal, false);
    }
    checkLive();
    co_return *result;
  }

  kj::Promise<Creation> createTerm(TermRecord proposal,
      std::optional<std::span<const Member>> expected, typename Store::CheckPartners checkPartners) override {
    requireScope(proposal.shard);
    KJ_REQUIRE(!fenced(proposal), "fenced term proposal");
    auto bytes = codecs.encodeTerm(proposal);
    EpochKey target{shard, proposal.number, EpochKey::TERM};
    std::string winner;
    if (expected) {
      // The dispatch can suspend during registration checks. Compare
      // membership and partner eligibility inside its callback so both
      // still describe the instant of dispatch.
      std::vector<Member> snapshot(expected->begin(), expected->end());
      Creation result = Creation::CONFLICT;
      KJ_REQUIRE(bool(checks.grant), "missing namespace grant");
      auto send = [&]() -> kj::Promise<bool> {
        if (!(co_await compareMembers(std::move(snapshot), true))) {
          result = Creation::STALE_MEMBERSHIP;
          co_return false;
        }
        if (checkPartners && !checkPartners()) {
          result = Creation::STALE_PARTNERS;
          co_return false;
        }
        KJ_REQUIRE(!fenced(proposal), "term fenced before dispatch");
        if (!change && checks.sending) checks.sending(proposal, true);
        winner = co_await create(target, bytes, &proposal);
        if (change) change->dispatch.unresolved.reset();
        if (checks.sending && winner != bytes) checks.sending(proposal, false);
        if (change && winner != bytes) change->lost();
        if (winner == bytes && checks.afterCreate) {
          co_await checks.afterCreate(proposal);
          checkLive();
        }
        co_return winner == bytes;
      };
      // Keep the coroutine closure here even when a synchronous grant
      // drops its std::function as soon as the attempt returns a promise.
      bool granted = co_await checks.grant(std::ref(send));
      if (!granted) {
        KJ_REQUIRE(result != Creation::CONFLICT || (!winner.empty() && winner != bytes),
            "namespace withdrawn during creation");
        co_return result;
      }
    } else {
      // An exact retry only probes the original key. Never recreate a
      // missing term after cleanup, even with an identical nonce.
      winner = co_await read(key(target));
    }
    // Later joins do not invalidate the dispatched winner. Compare the
    // complete original bytes, including the nonce and unknown fields.
    KJ_REQUIRE(!fenced(proposal), "term fenced during creation");
    if (winner != bytes) {
      if (change) change->lost();
      co_return Creation::CONFLICT;
    }
    matched = std::move(proposal);
    co_return Creation::MATCH;
  }

  kj::Promise<std::optional<Start>> createStart(Shard scope, uint64_t number, Start intent,
      typename Store::CheckOpen checkOpen = {}) override {
    requireScope(scope);
    if (intent == Start::OPEN) {
      // A read-back never needs to create a locator. In particular, do
      // not recreate one already retired by a later OPEN.
      if (auto existing = co_await start(scope, number)) co_return *existing;
      KJ_REQUIRE(matched.has_value() && matched->number == number, "OPEN without a matching term");
      auto claim = *matched;
      std::exception_ptr failure;
      try {
        co_await checkCandidate(claim);
        auto expected = termLocator(claim);
        KJ_REQUIRE(checks.confirmLocator != nullptr, "missing locator publisher");
        auto proof = co_await checks.confirmLocator(expected);
        KJ_REQUIRE(proof == expected, "unrelated alarm locator");
        co_await checkCandidate(claim);
      } catch (const kj::Exception&) {
        failure = std::current_exception();
      }
      if (failure) {
        // A competing VOID or an identical attempt may have won during
        // the wait. An absent start cannot stand in for failed proof.
        if (auto existing = co_await start(scope, number)) co_return *existing;
        std::rethrow_exception(failure);
      }
      KJ_REQUIRE(!fenced(claim), "fenced before OPEN dispatch");
      // Locator and candidate checks can yield to another acquisition
      // which invalidates a finish answer. A decided winner still wins.
      if (checkOpen && !checkOpen()) co_return co_await start(scope, number);
    }
    auto winner = co_await create({scope, number, EpochKey::START}, codecs.encodeStart(intent));
    auto result = codecs.decodeStart(winner);
    KJ_REQUIRE(result.has_value(), "invalid term start");
    if (change && *result == Start::VOID) change->closed(number);
    co_return *result;
  }

  kj::Promise<std::optional<Start>> start(Shard scope, uint64_t number) override {
    requireScope(scope);
    auto response = co_await objects.get(key(EpochKey{scope, number, EpochKey::START}));
    checkLive();
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    requireStorage(response.status == 200, "cannot read term start");
    auto value = codecs.decodeStart(response.bytes);
    KJ_REQUIRE(value.has_value(), "invalid term start");
    if (change && *value == Start::VOID) change->closed(number);
    co_return value;
  }

  kj::Promise<std::optional<Release>> release(Shard scope, uint64_t number) override {
    requireScope(scope);
    auto response = co_await objects.get(key(EpochKey{scope, number, EpochKey::RELEASED}));
    checkLive();
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    requireStorage(response.status == 200, "cannot read release");
    auto release = codecs.decodeRelease(response.bytes);
    KJ_REQUIRE(release.has_value() && release->shard == scope && release->number == number,
        "invalid release identity");
    auto record = co_await readTerm(number);
    KJ_REQUIRE(record.owner.nodeId == release->owner.nodeId && record.owner.nodeEpoch == release->owner.nodeEpoch,
        "release belongs to another owner");
    if (change) change->closed(number);
    co_return release;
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
  std::optional<TermRecord> matched, preceding;
  std::optional<Change> change;

  kj::Promise<uint64_t> highestNumber() {
    Progress progress;
    uint64_t highest = 0;
    std::string cursor;
    do {
      auto page = co_await objects.listPage(epochsPrefix(shard), 1000, cursor);
      checkLive();
      progress.advance(page.nextToken);
      requireStorage(page.commonPrefixes.empty(), "incomplete term listing");
      for (auto& item : page.objects) {
        auto parsed = parseKey(item.key);
        auto epoch = parsed ? std::get_if<EpochKey>(&*parsed) : nullptr;
        if (epoch && epoch->kind == EpochKey::TERM && epoch->shard == shard) {
          highest = std::max(highest, epoch->number);
        }
      }
      cursor = std::move(page.nextToken);
    } while (!cursor.empty());
    co_return highest;
  }

  // The candidate may publish a clue, but cannot serve yet. In particular,
  // a higher term, a release or a namespace deletion can land during proof.
  kj::Promise<void> checkCandidate(const TermRecord& claim) {
    KJ_REQUIRE(!fenced(claim), "fenced OPEN candidate");
    auto current = co_await highestNumber();
    if (change && current > claim.number) change->lost();
    KJ_REQUIRE(current == claim.number, "superseded OPEN candidate");
    auto bytes = co_await read(key(EpochKey{shard, current, EpochKey::TERM}));
    KJ_REQUIRE(bytes == codecs.encodeTerm(claim), "different OPEN candidate");
    auto released = co_await release(shard, current);
    KJ_REQUIRE(!released, "released OPEN candidate");
    auto eligible = co_await active(shard);
    KJ_REQUIRE(eligible && !fenced(claim), "inactive OPEN candidate");
  }

  void checkLive() const {
    KJ_REQUIRE(checks.live() && !retirementSeen(member.nodeId), "shard acquisition fenced");
  }
  void requireScope(const Shard& scope) const {
    KJ_REQUIRE(scope == shard, "unrelated shard");
    checkLive();
  }

  kj::Promise<bool> compareMembers(std::vector<Member> expected, bool dispatch) {
    if (dispatch && checks.waitToDispatch) {
      co_await checks.waitToDispatch();
      checkLive();
    }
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

  kj::Promise<TermRecord> readTerm(uint64_t number) {
    auto bytes = co_await read(key(EpochKey{shard, number, EpochKey::TERM}));
    auto term = codecs.decodeTerm(bytes);
    KJ_REQUIRE(term.has_value() && term->number == number && term->shard == shard, "invalid term identity");
    co_return std::move(*term);
  }

  kj::Promise<std::string> create(EpochKey target, std::string bytes,
      const TermRecord* sending = nullptr, bool replay = false) {
    auto name = key(target);
    checkLive();
    bool created = false;
    bool proposal = change && target.kind == EpochKey::TERM;
    KJ_REQUIRE(!replay || proposal, "unbound partner replay");
    if (proposal) {
      auto& dispatch = change->dispatch;
      KJ_REQUIRE(sending && *sending == change->next && target.number == change->next.number,
          "wrong partner term");
      KJ_REQUIRE(replay == dispatch.sent, "unexpected partner dispatch");
      if (replay) {
        KJ_REQUIRE(dispatch.unresolved == bytes, "changed partner replay");
      } else {
        dispatch.unresolved = bytes;
        dispatch.sent = true;
      }
    }
    try {
      // Register the original partner attempt exactly once, after retaining
      // its bytes. A replay continues the existing registration.
      if (proposal && !replay && checks.sending) checks.sending(*sending, true);
      created = (co_await objects.createOnce(name, bytes)).created;
    } catch (const kj::Exception& error) {
      if (!isWriteOutcomeUnknown(error)) {
        if (proposal && !replay) change->dispatch = {};
        if (sending && !replay && checks.sending) checks.sending(*sending, false);
        throw;
      }
    }
    checkLive();
    if (created) co_return std::move(bytes);
    // A 409 can mean another write is still in flight. Only a successful
    // read establishes the winner. Never dispatch another PUT here.
    co_return co_await read(std::move(name));
  }
};

}  // namespace coworkerd::data
