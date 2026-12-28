#include "departure-store.h"

#include <algorithm>
#include <exception>

namespace coworkerd::data {
namespace {

OwnedPosition position(const TermRecord& term) { return {term.shard, term.number}; }

constexpr std::string_view OBLIGATION = "departure-term/";
constexpr size_t RELEASE_LANES = 16;

std::string obligation(const OwnedPosition& position) {
  return std::string(OBLIGATION) + key(TermKey{position.shard, position.number, TermKey::TERM});
}

OwnedPosition decodePosition(std::string_view name) {
  KJ_REQUIRE(name.starts_with(OBLIGATION), "not a departure term");
  auto parsed = parseKey(name.substr(OBLIGATION.size()));
  auto epoch = parsed ? std::get_if<TermKey>(&*parsed) : nullptr;
  KJ_REQUIRE(epoch && epoch->kind == TermKey::TERM && epoch->number, "invalid departure term position");
  OwnedPosition result{epoch->shard, epoch->number};
  KJ_REQUIRE(name == obligation(result), "noncanonical departure term position");
  return result;
}

OwnedTermPage page(const DepartureTerms::Index& source, const std::string& cursor, size_t limit) {
  KJ_REQUIRE(limit && limit <= OWNED_DRAIN_BATCH_SIZE, "invalid departure page limit");
  auto batch = DepartureTerms::read(source,
      cursor.empty() ? std::nullopt : std::optional{decodePosition(cursor)}, limit);
  auto next = batch.more ? obligation(position(batch.terms.back())) : std::string{};
  return {std::move(batch.terms), std::move(next)};
}

kj::Promise<TermRecord> exactTerm(TermStore& store, const OwnedPosition& wanted, const TermRecord& latest) {
  KJ_REQUIRE(latest.shard == wanted.shard && latest.number >= wanted.number, "missing departure term");
  if (latest.number == wanted.number) co_return latest;
  auto old = co_await store.previous(wanted.shard, wanted.number + 1);
  KJ_REQUIRE(old.has_value() && position(*old) == wanted, "missing exact departure term");
  co_return std::move(*old);
}

bool sameRelease(const Release& release, const TermRecord& term) {
  return release.shard == term.shard && release.number == term.number && release.owner == term.owner;
}

void insert(std::map<OwnedPosition, TermRecord>& rows, const TermRecord& term) {
  auto [entry, fresh] = rows.emplace(position(term), term);
  KJ_REQUIRE(fresh || entry->second == term, "conflicting local departure identities");
}

// The on-disk controller clears only after the caller has verified the
// exact term or confirmed namespace deletion. There is no second write.
class CompletedTerm final: public VoluntaryDepartureIO {
public:
  explicit CompletedTerm(std::string id): id(std::move(id)) {}
  kj::Promise<void> uploadLiveRecord(std::string key) override {
    KJ_REQUIRE(key == id, "unrelated completed departure term");
    return kj::READY_NOW;
  }
  kj::Promise<void> reclaimDeletedDatabase(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> releaseOwnedShard(Shard) override { KJ_UNREACHABLE; }
private:
  std::string id;
};

}  // namespace

DepartureAuthority::DepartureAuthority(state::NodeDirectory& directory, RetirementStore& retirement,
    state::NodeRegistration registration, RetirementView view, std::function<bool()> leased,
    std::function<void()> stopForGood, std::function<bool()> informed, std::function<kj::Promise<bool>()> inform)
    : directory(directory), retirement(retirement), registration(std::move(registration)),
      view(std::move(view)), leased(std::move(leased)), stopForGood(std::move(stopForGood)),
      informed(std::move(informed)), inform(std::move(inform)) {
  KJ_REQUIRE(!this->registration.nodeId.empty() && this->registration.epoch &&
      !this->registration.instance.empty() && this->leased && this->stopForGood,
      "incomplete departure authority");
}

bool DepartureAuthority::observe(bool verified) const {
  if (view.observe(registration.nodeId, verified) && !std::exchange(stopped, true)) stopForGood();
  return stopped;
}

bool DepartureAuthority::live() const {
  return !observe(false) && leased() && directory.boundNodeId() == registration.nodeId &&
      directory.recorded(registration);
}

bool DepartureAuthority::recorded(const TermRecord& term) const {
  return term.owner.nodeId == registration.nodeId && term.owner.nodeEpoch <= registration.epoch &&
      directory.recorded({term.owner.nodeId, term.instance, term.owner.nodeEpoch});
}

kj::Promise<bool> DepartureAuthority::known() const {
  // A change notice that cannot be read says nothing about the standing of
  // this node. namespaceActive() reads the namespace itself then.
  if (!inform) co_return informed() && live();
  co_await inform();
  co_return live();
}

kj::Promise<bool> DepartureAuthority::retired(bool ask) const {
  if (!ask && co_await known()) co_return observe(false);
  if (observe(false) || observe(co_await directory.retired(registration.nodeId))) co_return true;
  co_return observe(co_await retirement.retired(registration.nodeId));
}

kj::Promise<void> DepartureAuthority::check(bool ask) const {
  KJ_REQUIRE(live(), "departure lease lost");
  if (!ask && co_await known()) co_return;
  KJ_REQUIRE(co_await directory.newest(registration.nodeId) == registration, "departure registration replaced");
  KJ_REQUIRE(!(co_await retired(ask)) && live(), "departure no longer authorized");
}

NodeDeparture::NodeDeparture(VoluntaryDepartureController& local,
    RetirementStore& retirement, DepartureAuthority& authority, DepartureWork work)
    : local(local), retirement(retirement), authority(authority), work(std::move(work)) {
  auto& io = this->work;
  KJ_REQUIRE((io.stopOwners && io.stopConfirming && io.settleAndFreeze && io.closePartner &&
      io.settlePartner && io.drainPartner && io.active && io.reclaim && io.handover && io.publish && io.notify &&
      io.terms && io.clock), "incomplete departure operations");
}

kj::Promise<void> NodeDeparture::run(StopPlan plan) {
  KJ_REQUIRE(!running && local.recovered() && plan.member == authority.member(), "unrelated departure attempt");
  KJ_REQUIRE(!reason || *reason == plan.reason, "cannot change a departure already in progress");
  reason = plan.reason;
  running = true;
  KJ_DEFER(running = false);
  if (authority.observe(false)) co_return;
  if (plan.reason == StopReason::PERMANENT) {
    closeOwners();
    // beginDeparture closes both admission gates before its first wait.
    co_await local.beginDeparture();
  }
  if (co_await authority.retired()) co_return;
  if (plan.reason == StopReason::PERMANENT && local.state().retirementDispatched) {
    co_await completeRetirement();
    co_return;
  }
  if (plan.reason != StopReason::PERMANENT) {
    KJ_REQUIRE(!local.state().departureActive(), "permanent departure already started");
  }
  failed.clear();
  firstFailure = nullptr;
  inventory.reset();
  owned.clear();
  retained.clear();
  published.clear();
  reclaimed.clear();
  publication.reset();
  partnersSettled = false;
  co_await leave(*this, std::move(plan));
  if (firstFailure) std::rethrow_exception(firstFailure);
}

kj::Promise<void> DepartureSession::run(StopPlan plan, DepartureAuthority& current, DepartureWork work) {
  KJ_REQUIRE(!running && plan.member == current.member(), "unrelated or concurrent departure");
  running = true;
  KJ_DEFER({
    running = false;
    grants.cancel("departure attempt ended");
  });
  if (!attempt) {
    attempt.emplace(local, retirement, current, std::move(work));
    bound = &current;
  }
  KJ_REQUIRE(bound == &current, "departure authority changed during retry");
  for (;;) {
    auto before = attempt->superseded.size();
    try {
      co_await attempt->run(plan);
      co_return;
    } catch (const kj::Exception&) {
      // Retry only on evidence of another displaced sole holder. The
      // existing drain deadline and registration still bound this session.
      if (plan.reason != StopReason::MAINTENANCE || attempt->superseded.size() == before ||
          !current.live()) throw;
      grants.cancel("superseded maintenance writer");
    }
  }
}

bool DepartureSession::superseded(const TermRecord& term) const {
  KJ_REQUIRE(running && attempt, "no active departure");
  auto found = attempt->superseded.find(position(term));
  if (found == attempt->superseded.end()) return false;
  KJ_REQUIRE(found->second == term, "unrelated displaced writer");
  return true;
}

kj::Promise<void> DepartureSession::authorizePublication(TermRecord term) {
  KJ_REQUIRE(running && attempt, "no active departure");
  return grants.wrap(attempt->authorizePublication(std::move(term)));
}

kj::Promise<bool> DepartureSession::undisputed(TermRecord term) {
  KJ_REQUIRE(running && attempt, "no active departure");
  return grants.wrap(attempt->undisputed(std::move(term)));
}

void DepartureSession::ownerFailed(const Shard& shard, std::exception_ptr error) {
  KJ_REQUIRE(running && attempt, "no active departure");
  attempt->ownerFailed(shard, std::move(error));
}

void NodeDeparture::ownerFailed(const Shard& shard, std::exception_ptr error) {
  if (!authority.live()) std::rethrow_exception(error);
  failed.emplace(shard.namespaceId, shard.number);
  if (!firstFailure) firstFailure = std::move(error);
}

// An open term of this registration that owes the bucket nothing. While the
// lease holds beyond doubt nobody can have written a later one, so only its
// mark is left to write. In doubt it goes the way of every other term.
bool NodeDeparture::settled(const TermRecord& term, const DepartureInventory& captured) const {
  auto where = position(term);
  auto it = owned.find(where);
  return authority.live() && it != owned.end() && it->second == term && term.owner == authority.member() &&
      captured.settled.contains(where) && !superseded.contains(where) && !proposals.contains(where);
}

void NodeDeparture::closeOwners() {
  if (ownersStopped) return;
  work.stopOwners();
  ownersStopped = true;
}

std::optional<Member> NodeDeparture::selfMember() const { return authority.member(); }
bool NodeDeparture::leaseValid() const { return authority.live(); }

kj::Promise<bool> NodeDeparture::isRetired(std::string id) {
  KJ_REQUIRE(id == authority.member().nodeId, "unrelated departure retirement read");
  return authority.retired();
}

kj::Promise<void> NodeDeparture::notify(Member owner, rpc::Stopping::Reader notice) {
  KJ_REQUIRE(notice.isLeaving());
  co_await authority.check();
  co_await work.notify(std::move(owner), std::nullopt);
}

kj::Promise<bool> NodeDeparture::namespaceActive(std::string id) {
  auto active = co_await work.active(std::move(id));
  KJ_REQUIRE(authority.live(), "expired namespace check");
  co_return active;
}

kj::Promise<void> NodeDeparture::reclaimDeletedNamespace(std::string id) {
  co_await authority.check();
  KJ_REQUIRE(!(co_await namespaceActive(id)), "unproved namespace deletion");
  co_await work.reclaim(id);
  KJ_REQUIRE(authority.live(), "expired namespace reclamation");
  reclaimed.insert(std::move(id));
}

kj::Promise<void> NodeDeparture::closePartnerAdmissionDurably() {
  KJ_REQUIRE(ownershipExcludedDurably() && local.state().partnerAppendsClosed,
      "missing durable partner admission fence");
  co_await authority.check();
  co_await work.closePartner();
  partnersClosed = true;
}

bool NodeDeparture::partnerAdmissionClosed() const {
  return partnersClosed && local.state().departureIntentPersisted && local.state().partnerAppendsClosed;
}

bool NodeDeparture::ownershipExcludedDurably() const {
  return local.state().departureIntentPersisted && local.state().ownerAdmissionClosed;
}

kj::Promise<void> NodeDeparture::settleAdmittedAppends() {
  KJ_REQUIRE(partnerAdmissionClosed(), "partner admission is open");
  co_await work.settlePartner();
  KJ_REQUIRE(authority.live() && local.state().unsettledAdmittedAppends.empty(), "unsettled partner admission");
  partnersSettled = true;
}

kj::Promise<void> NodeDeparture::drainPartnersForDeparture(const Member& self) {
  KJ_REQUIRE(self == authority.member() && partnersSettled && partnerAdmissionClosed() && ownershipExcludedDurably(),
      "partner drain before durable exclusion");
  co_await uploadPartnerRecords();
}

kj::Promise<void> NodeDeparture::uploadPartnerRecords() {
  co_await authority.check();
  co_await work.drainPartner();
  co_await authority.check();
}

kj::Promise<void> NodeDeparture::excludeNewOwnershipAndSettleChanges() {
  closeOwners();
  return freeze(false);
}

kj::Promise<void> NodeDeparture::excludeNewOwnershipDurablyAndSettleChanges() {
  KJ_REQUIRE(ownershipExcludedDurably(), "missing durable ownership fence");
  if (co_await authority.retired()) co_return;
  co_await freeze(true);
}

kj::Promise<void> NodeDeparture::freeze(bool durable) {
  co_await authority.check();
  auto captured = co_await work.settleAndFreeze();
  KJ_REQUIRE(authority.live(), "expired departure inventory");
  for (const auto& term: captured.owned) {
    KJ_REQUIRE(authority.recorded(term), "foreign owned term at departure");
    if (!finished.contains(position(term))) insert(owned, term);
  }
  // The file worker verifies the exact shard on every surviving suffix.
  // Fully settled rows with no bytes are evidence, not pending uploads.
  std::set<OwnedPosition> debt;
  for (const auto& stream: captured.retained.streams) {
    if (stream.bytes.empty()) continue;
    KJ_REQUIRE(stream.shard.has_value() && validTerm(stream.evidence.term), "unidentified retained owner suffix");
    OwnedPosition where{{stream.evidence.database.object.namespaceId, *stream.shard}, stream.evidence.term};
    if (!finished.contains(where)) debt.insert(std::move(where));
  }
  std::map<std::pair<std::string, uint32_t>, uint64_t> held;
  for (const auto& term: captured.owned) held[{term.shard.namespaceId, term.shard.number}] = term.number;
  std::map<OwnedPosition, TermRecord> rosters;
  for (const auto& receipt: captured.rosters) try {
    if (skipped(receipt.term.shard) || finished.contains(position(receipt.term))) continue;
    const auto& term = receipt.term;
    KJ_REQUIRE(authority.recorded(term), "foreign departure roster");
    // The receipt of a term without partners stays after a later term took
    // its place. With no record left to upload an ordinary stop owes it
    // nothing, and asking about each would keep every mark waiting. Should the
    // term still be open, this node ends it on its return.
    if (!receipt.proposed && reason == StopReason::MAINTENANCE && !debt.contains(position(term))) continue;
    // Any later term voids a proposal (section 6.4), and this node holds one.
    if (auto it = held.find({term.shard.namespaceId, term.shard.number});
        receipt.proposed && it != held.end() && it->second > term.number) continue;
    if (receipt.proposed) {
      // R2. A disappearing request can leave a receipt even before the
      // first PUT. Settle it before deciding which terms need publication.
      if (!(co_await namespaceActive(term.shard.namespaceId))) {
        co_await reclaimDeletedNamespace(term.shard.namespaceId);
        continue;
      }
      auto store = work.terms(term.shard);
      KJ_REQUIRE(store != nullptr && authority.live(), "expired receipt replay");
      auto status = co_await store->replayReceipt(term);
      KJ_REQUIRE(authority.live(), "lease expired during receipt replay");
      if (status == TermStore::Creation::CONFLICT) continue;
      KJ_REQUIRE(status == TermStore::Creation::MATCH, "unresolved departure receipt");
      proposals.insert(position(term));
    }
    insert(rosters, term);
  } catch (const kj::Exception&) {
    ownerFailed(receipt.term.shard, std::current_exception());
  }
  // A partnered PUT has no receipt. Its issuer may have been cancelled
  // before installing an OPEN. Resolve it before reading the highest
  // term for any predecessor, even when that predecessor is still held.
  for (const auto& sent: captured.partnered) try {
    if (skipped(sent.shard) || finished.contains(position(sent))) continue;
    KJ_REQUIRE(!sent.partners.empty() && authority.recorded(sent), "foreign partnered dispatch");
    if (owned.contains(position(sent))) {
      KJ_REQUIRE(owned.at(position(sent)) == sent, "conflicting partnered OPEN");
      continue;
    }
    if (!(co_await namespaceActive(sent.shard.namespaceId))) {
      co_await reclaimDeletedNamespace(sent.shard.namespaceId);
      continue;
    }
    auto store = work.terms(sent.shard);
    KJ_REQUIRE(store != nullptr, "missing partnered term reader");
    co_await authority.check();
    co_await store->checkMarker();
    if (sent.owner == authority.member()) {
      auto result = co_await store->createTerm(sent, {}, {});
      KJ_REQUIRE(authority.live(), "expired partnered dispatch");
      if (result == TermStore::Creation::MATCH) {
        insert(rosters, sent);
        continue;
      }
      KJ_REQUIRE(result == TermStore::Creation::CONFLICT, "unresolved partnered dispatch");
    }
    // A partnered proposal expires with its registration. Never send
    // those bytes again. A prior PUT can also beat this epoch's attempt
    // at the same slot. A visible old winner with no local debt still
    // needs TAKEN, never an empty publication proof or RELEASED.
    auto tip = co_await store->tip(sent.shard);
    KJ_REQUIRE(authority.live() && !tip.damaged, "unverified earlier dispatch");
    if (tip.end || !tip.term || tip.term->partners.empty() ||
        tip.term->owner.nodeId != sent.owner.nodeId ||
        tip.term->owner.nodeEpoch >= authority.member().nodeEpoch) continue;
    auto& prior = *tip.term;
    KJ_REQUIRE(authority.recorded(prior), "unrecorded earlier winner");
    if (debt.contains(position(prior)) || rosters.contains(position(prior))) continue;
    co_await endEarlier(*store, prior);
  } catch (const kj::Exception&) {
    ownerFailed(sent.shard, std::current_exception());
  }
  auto worklist = debt;
  for (const auto& [where, _]: rosters) worklist.insert(where);
  // CONTROL can still hold the fenced OPEN after a successor won the
  // term. Keep its exact publication and release obligation even when
  // the last upload has already emptied the journal.
  for (const auto& [where, _]: owned) worklist.insert(where);
  if (durable) {
    for (const auto& id: local.state().pendingLiveUploads) {
      if (id.starts_with(OBLIGATION)) worklist.insert(decodePosition(id));
    }
    std::set<std::string> obligations;
    for (const auto& where: worklist) obligations.insert(obligation(where));
    if (!obligations.empty()) co_await local.beginDeparture({}, std::move(obligations));
  }
  for (const auto& where: worklist) try {
    if (skipped(where.shard)) continue;
    if (auto it = owned.find(where); it != owned.end() && settled(it->second, captured)) continue;
    if (!(co_await namespaceActive(where.shard.namespaceId))) {
      co_await reclaimDeletedNamespace(where.shard.namespaceId);
      owned.erase(where);
      if (durable) co_await clear(where);
      continue;
    }
    auto store = work.terms(where.shard);
    KJ_REQUIRE(store != nullptr, "missing retained term reader");
    co_await store->checkMarker();
    auto highest = co_await store->latest(where.shard);
    KJ_REQUIRE(highest.has_value(), "retained owner term has no bucket history");
    auto term = co_await exactTerm(*store, where, *highest);
    KJ_REQUIRE(authority.recorded(term), "foreign retained owner term");
    if (auto roster = rosters.find(where); roster != rosters.end()) {
      KJ_REQUIRE(roster->second == term, "local roster differs from term");
    }
    if (auto it = owned.find(where); it != owned.end()) {
      KJ_REQUIRE(it->second == term, "departure OPEN identity changed");
      if (*highest == term) {
        KJ_REQUIRE(!superseded.contains(where), "departure successor disappeared");
        continue;
      }
      // Only the independent journal reader can publish from here.
      // authorizePublication() still requires the writer's highest term.
      owned.erase(it);
    }
    insert(retained, term);
  } catch (const kj::Exception&) {
    ownerFailed(where.shard, std::current_exception());
  }
  KJ_REQUIRE(authority.live(), "expired departure snapshot");
  // A failed proposal or writer can invalidate another position on the
  // same shard. Never publish or end any of its terms on this attempt.
  auto blocked = [this](const auto& entry) { return skipped(entry.first.shard); };
  std::erase_if(owned, blocked);
  std::erase_if(retained, blocked);
  inventory.emplace(std::move(captured));
}

kj::Promise<void> NodeDeparture::endEarlier(TermStore& store, const TermRecord& prior) {
  co_await authority.check();
  KJ_REQUIRE(authority.recorded(prior) && prior.owner.nodeEpoch < authority.member().nodeEpoch &&
      !prior.partners.empty(), "unverified partnered return");
  auto ended = co_await store.end(prior, EndMark::TAKEN, false);
  KJ_REQUIRE(authority.live() && !ended.damaged && ended.term &&
      (ended.term->number > prior.number || (ended.term == prior && ended.end)), "unconfirmed earlier end");
}

// An earlier process can have a partnered PUT in the bucket without a
// receipt, an OPEN here, or even a first database. Give known obligations
// priority. Once settled, only a failed shard can still have local debt.
kj::Promise<void> NodeDeparture::finishEarlierTerms() {
  const auto self = authority.member();
  if (self.nodeEpoch == 1 || !work.discover) co_return;
  co_await authority.check();
  co_await work.discover([this, self](Shard shard) -> kj::Promise<void> {
    if (skipped(shard)) co_return;
    try {
      if (!co_await namespaceActive(shard.namespaceId)) co_return;
      auto store = work.terms(shard);
      KJ_REQUIRE(store != nullptr, "missing prior term reader");
      co_await store->checkMarker();
      auto tip = co_await store->tip(shard);
      if (tip.damaged || !tip.term || tip.end || tip.term->partners.empty() ||
          tip.term->owner.nodeId != self.nodeId || tip.term->owner.nodeEpoch >= self.nodeEpoch) co_return;
      co_await endEarlier(*store, *tip.term);
    } catch (const kj::Exception&) {
      ownerFailed(shard, std::current_exception());
    }
  });
  KJ_REQUIRE(authority.live(), "expired prior term scan");
}

kj::Promise<OwnedTermPage> NodeDeparture::ownedTermsPage(std::string cursor, size_t limit) {
  KJ_REQUIRE(inventory.has_value() && authority.live(), "unavailable owned term inventory");
  co_return page(owned, cursor, limit);
}

// Nothing of one of these terms rests on another one, so their marks go side
// by side, those of the shards used last in front. A term that is not released
// here for whatever reason goes the way of every other term afterwards.
kj::Promise<void> NodeDeparture::releaseSettledTerms() {
  KJ_REQUIRE(inventory.has_value() && authority.live(), "unavailable owned term inventory");
  std::vector<std::pair<uint64_t, TermRecord>> terms;
  for (auto& [_, term]: owned)
    if (settled(term, *inventory)) terms.emplace_back(work.lastUsed ? work.lastUsed(term.shard) : 0, term);
  std::ranges::stable_sort(terms, std::greater{}, [](auto& entry) { return entry.first; });
  std::vector<OwnedPosition> done;
  auto next = terms.begin();
  auto lane = [&]() -> kj::Promise<void> {
    while (next != terms.end()) {
      auto& term = (next++)->second;
      try {
        if (!(co_await namespaceActive(term.shard.namespaceId)) || !(co_await authority.known()) ||
            !settled(term, *inventory)) continue;
        work.stopConfirming(term);
        auto store = work.terms(term.shard);
        KJ_REQUIRE(store != nullptr, "missing departure release authority");
        if (!(co_await store->release(term))) continue;
        KJ_REQUIRE(authority.live(), "expired departure release reply");
        if (work.released) work.released(term);
        owned.erase(position(term));
        done.push_back(position(term));
        if (reason != StopReason::PERMANENT) finished.insert(position(term));
      } catch (const kj::Exception&) {
        ownerFailed(term.shard, std::current_exception());
      }
    }
  };
  kj::Vector<kj::Promise<void>> lanes;
  for (size_t i = 0; i < std::min<size_t>(RELEASE_LANES, terms.size()); ++i) lanes.add(lane());
  co_await kj::joinPromises(lanes.releaseAsArray());
  if (reason != StopReason::PERMANENT) co_return;
  for (auto& where: done)
    if (local.state().pendingLiveUploads.contains(obligation(where))) co_await clear(where);
}

kj::Promise<OwnedTermPage> NodeDeparture::retainedOwnerLogsPage(std::string cursor, size_t limit) {
  KJ_REQUIRE(inventory.has_value() && authority.live(), "unavailable retained term inventory");
  co_return page(retained, cursor, limit);
}

void NodeDeparture::stopConfirming(const TermRecord& term) {
  KJ_REQUIRE(authority.live() && authority.recorded(term), "foreign departure confirmation fence");
  KJ_REQUIRE(!skipped(term.shard), "already failed departure shard");
  work.stopConfirming(term);
}

kj::Promise<void> NodeDeparture::authorizeUpload(const TermRecord& term, bool requireHighest, bool ask) {
  co_await authority.check(ask);
  KJ_REQUIRE(authority.recorded(term), "unrecorded departure owner");
  auto store = ask && work.asking ? work.asking(term.shard) : work.terms(term.shard);
  KJ_REQUIRE(store != nullptr, "missing departure publication authority");
  co_await store->checkMarker();
  KJ_REQUIRE(co_await store->active(term.shard), "inactive departure shard");
  auto latest = co_await store->latest(term.shard);
  KJ_REQUIRE(latest.has_value() && co_await exactTerm(*store, position(term), *latest) == term,
      "replaced departure term identity");
  if (requireHighest && *latest != term) {
    if (term.partners.empty() && !term.confirmations) insert(superseded, term);
    KJ_FAIL_REQUIRE("departure writer replaced");
  }
  if (requireHighest) {
    KJ_REQUIRE(!(co_await store->ended(term.shard, term.number)) && authority.live(),
        "closed departure publication");
  }
  KJ_REQUIRE(!requireHighest || !superseded.contains(position(term)), "departure writer fenced");
  KJ_REQUIRE(authority.live() && !local.state().retirementDispatched, "expired departure publication grant");
}

kj::Promise<void> NodeDeparture::authorizePublication(TermRecord term) {
  KJ_REQUIRE(running && ownersStopped && !local.state().retirementDispatched &&
      (reason == StopReason::MAINTENANCE || ownershipExcludedDurably()),
      "departure publication outside drain");
  co_await authorizeUpload(term, true, true);
}

kj::Promise<bool> NodeDeparture::undisputed(TermRecord term) {
  KJ_REQUIRE(running && ownersStopped, "departure publication outside drain");
  if (reason != StopReason::MAINTENANCE || term.owner != authority.member() || !(co_await authority.known()) ||
      !(co_await namespaceActive(term.shard.namespaceId))) co_return false;
  co_return authority.live() && authority.recorded(term) && !superseded.contains(position(term));
}

DepartureWork::Send NodeDeparture::sender(const TermRecord& term, std::weak_ptr<const bool> stage) {
  return [this, term, stage = std::move(stage)](std::function<kj::Promise<void>()> send) {
    KJ_REQUIRE(!stage.expired(), "finished departure publication stage");
    return sendOwned(term, stage, std::move(send));
  };
}

kj::Promise<void> NodeDeparture::sendOwned(TermRecord term, std::weak_ptr<const bool> stage,
    std::function<kj::Promise<void>()> send) {
  // Only independently recovered predecessor records may publish after a
  // successor appears. A writer draining its current OPEN loses that grant.
  co_await authorizeUpload(term, !retained.contains(position(term)));
  KJ_REQUIRE(!stage.expired() && authority.live() && !local.state().retirementDispatched,
      "finished departure publication stage");
  co_await send();
  KJ_REQUIRE(authority.live(), "expired departure publication");
}

kj::Promise<void> NodeDeparture::publishHintsBeforeUpload(TermRecord term) {
  KJ_REQUIRE(inventory.has_value() && authority.recorded(term), "missing departure publication inventory");
  auto store = work.terms(term.shard);
  KJ_REQUIRE(store != nullptr, "missing departure term reader");
  auto tip = co_await store->tip(term.shard);
  KJ_REQUIRE(!tip.damaged && authority.live(), "unverified departure chain");
  if (tip.term == term && tip.end && tip.end->kind != EndMark::TAKEN) {
    publication.reset();
    co_return;
  }
  co_await authorizeUpload(term, !retained.contains(position(term)));
  publication.emplace(Publication{term, co_await work.handover(term)});
  if (work.hints) {
    auto stage = std::make_shared<const bool>();
    co_await work.hints(term, publication->handover, inventory->retained, sender(term, stage));
  }
}

kj::Promise<void> NodeDeparture::uploadAll(TermRecord term) {
  if (!publication) {
    auto store = work.terms(term.shard);
    KJ_REQUIRE(store != nullptr, "missing released term reader");
    auto tip = co_await store->tip(term.shard);
    KJ_REQUIRE(!tip.damaged && tip.term && tip.term->number >= term.number &&
        (tip.term->number > term.number || (tip.end && tip.end->kind != EndMark::TAKEN)) &&
        authority.live(), "missing departure upload and release");
    co_return;
  }
  KJ_REQUIRE(publication->term == term, "unrelated departure publication");
  {
    auto stage = std::make_shared<const bool>();
    co_await work.publish(term, publication->handover, inventory->retained, sender(term, stage));
  }
  std::optional<TermRecord> successor;
  if (retained.contains(position(term))) successor = co_await latest(term.shard);
  co_await publication->handover.verify(term, std::move(successor));
  KJ_REQUIRE(authority.live(), "expired departure proof");
  publication->verified = true;
  published.insert(position(term));
}

kj::Promise<std::optional<TermRecord>> NodeDeparture::latest(Shard shard) {
  auto store = work.terms(shard);
  KJ_REQUIRE(store != nullptr, "missing latest departure term reader");
  co_await store->checkMarker();
  auto result = co_await store->latest(shard);
  KJ_REQUIRE(result.has_value() && authority.live(), "missing departure shard history");
  co_return result;
}

kj::Promise<bool> NodeDeparture::releaseIfHighest(Release release) {
  co_await authority.check();
  auto store = work.terms(release.shard);
  KJ_REQUIRE(store != nullptr, "missing departure release authority");
  co_await store->checkMarker();
  KJ_REQUIRE(co_await store->active(release.shard), "inactive release shard");
  auto tip = co_await store->tip(release.shard);
  KJ_REQUIRE(!tip.damaged && tip.term && tip.term->number >= release.number, "missing departure tip");
  if (tip.term->number > release.number) co_return false;
  KJ_REQUIRE(sameRelease(release, *tip.term), "replaced departure term");
  if (tip.end) co_return true;
  KJ_REQUIRE(publication.has_value() && publication->verified && sameRelease(release, publication->term),
      "release before publication proof");
  const auto& term = publication->term;
  co_await publication->handover.verify(term);
  co_await authority.check();
  KJ_REQUIRE(co_await store->active(release.shard), "release namespace changed during publication proof");
  KJ_REQUIRE(authority.live() && authority.recorded(term), "unrelated departure release");
  // On returning to a protected term, local publication alone says
  // nothing about the partners. A draining return must still write taken.
  auto kind = term.owner != authority.member() && !term.partners.empty()
      ? EndMark::TAKEN : EndMark::RELEASED;
  auto winner = co_await store->end(term, kind, true);
  KJ_REQUIRE(!winner.damaged && winner.term && winner.term->number >= term.number &&
      (winner.term->number > term.number || winner.end), "unconfirmed departure end");
  KJ_REQUIRE(authority.live(), "expired departure release reply");
  if (work.released) work.released(term);
  co_return true;
}

kj::Promise<void> NodeDeparture::clear(const OwnedPosition& where) {
  auto id = obligation(where);
  CompletedTerm check(id);
  co_await local.uploadPendingLiveRecord(check, std::move(id));
}

kj::Promise<void> NodeDeparture::ownerTermDrained(TermRecord term) {
  KJ_REQUIRE(authority.live() && authority.recorded(term), "expired departure completion");
  auto where = position(term);
  if (!reclaimed.contains(where.shard.namespaceId)) {
    auto store = work.terms(where.shard);
    KJ_REQUIRE(store != nullptr, "missing departure completion reader");
    co_await store->checkMarker();
    auto tip = co_await store->tip(where.shard);
    KJ_REQUIRE(!tip.damaged && tip.term &&
        ((tip.term == term && tip.end) || (tip.term->number > where.number && published.contains(where))),
        "departure completion lacks an end or settled predecessor");
    if (proposals.contains(where)) {
      // Now that a later key is visible, R1 removes the state-0 receipt.
      KJ_REQUIRE(co_await store->replayReceipt(term) == TermStore::Creation::CONFLICT,
          "unresolved ended proposal");
      proposals.erase(where);
    }
  }
  KJ_REQUIRE(authority.live(), "expired departure receipt");
  published.erase(where);
  if (reason == StopReason::PERMANENT && local.state().pendingLiveUploads.contains(obligation(where)))
    co_await clear(where);
  if (reason != StopReason::PERMANENT) finished.insert(where);
}

kj::Promise<void> NodeDeparture::retire(Member self) {
  co_await finishEarlierTerms();
  if (firstFailure) std::rethrow_exception(firstFailure);
  KJ_REQUIRE(self == authority.member() && inventory && partnersSettled && partnerAdmissionClosed() &&
      ownershipExcludedDurably() && local.state().readyForRetirement(), "unfinished departure");
  co_await completeRetirement();
}

kj::Promise<void> NodeDeparture::completeRetirement() {
  co_await authority.check();
  if (!retirementRequest) {
    auto id = authority.member().nodeId;
    retirementRequest.emplace(Retirement{id, "voluntary departure", id, work.clock()});
  }
  std::exception_ptr failed;
  try {
    auto saved = co_await local.retire(retirement, *retirementRequest);
    KJ_REQUIRE(saved.nodeId == retirementRequest->nodeId, "unrelated retirement receipt");
  } catch (const kj::Exception&) {
    failed = std::current_exception();
  }
  // An immutable marker can be visible even if cleanup or its reply failed.
  if (failed && !(co_await authority.retired(true))) std::rethrow_exception(failed);
  authority.observe(true);
}

}  // namespace coworkerd::data
