#pragma once

#include "alarm-hints.h"
#include "bucket-members.h"
#include "partner-grant.h"
#include "partner-links.h"
#include "data-hooks.h"
#include "restore-grant.h"
#include "../catalog/namespace-owner.h"

namespace coworkerd::data {

struct Handover;
class OwnerRestart;
struct NodeFinish;
struct NodeOpen;
struct OpenedDatabase;
struct NodeImage;
struct FacetHandle;
struct CarriedDatabase;
struct ObjectSizeHooks;
class LocalDatabase;

// Use the node-wide registry shared with NamespaceDispatch. The caller
// supplies its process fence. Only the node can prove a candidate's
// locator. Isolated tests may delay that proof or the conditional PUT.
struct NodeClaim {
  std::shared_ptr<NamespaceRevocations> revocations;
  std::function<bool(const TermRecord&)> fenced;
  std::function<kj::Promise<void>()> waitToDispatch = {};
  std::function<kj::Promise<void>(const TermRecord&)> afterCreate = {};
  std::function<kj::Promise<void>(const AlarmLocator&)> beforeLocator = {};

  std::function<void(const TermRecord&, bool)> sending = {};
  std::function<bool(const TermRecord&)> dispatched = {};
  // A route's successor and partners must use the same complete view.
  // The term module repeats that read immediately before a fresh PUT.
  std::optional<std::vector<Member>> selection = {};
  NamespaceRevocations::Proof candidate = {};
  void begin(const TermRecord& proposal) {
    KJ_REQUIRE(bool(revocations), "missing candidate registry");
    if (!candidate) candidate = revocations->begin(proposal.shard, proposal.number);
  }
  TermChecks checks(NamespaceRevocations::Proof held = {}) const;
};

// A single acquisition, including retries of its original proposal. Resolve
// through the node's dispatch before choosing a tenant. The shared reader
// observes deletion even during a conditional create or before the first pin.
class NodeGrant {
public:
  static kj::Promise<std::unique_ptr<NodeGrant>> resolve(std::shared_ptr<NodeControl> node, Shard shard,
      Member local, ObjectStore& objects, std::function<bool()> eligible) {
    KJ_REQUIRE(bool(node) && node->uploads && node->peers.ready(local) && eligible(), "inactive shard registration");
    auto watch = node->revocations->watch(shard.namespaceId);
    auto result = answered(co_await node->dispatch.resolve(shard.namespaceId));
    auto owner = std::get_if<catalog::NamespaceOwner>(&result);
    bool current = owner && owner->owns(shard) && co_await node->dispatch.current(*owner);
    KJ_REQUIRE(current && !node->revocations->isNamespaceDeleted(shard.namespaceId) &&
        !node->retirements.seen(local.nodeId) && node->peers.ready(local) && eligible(),
        "no current tenant for this shard");
    auto grant = std::unique_ptr<NodeGrant>(new NodeGrant(std::move(node), std::move(shard),
        std::move(local), objects, std::move(eligible), owner->registration));
    grant->observeTenant(*owner);
    co_return grant;
  }
  static std::unique_ptr<NodeGrant> forRestore(std::shared_ptr<NodeControl> node, Member local,
      ObjectStore& objects, std::function<bool()> eligible, std::shared_ptr<RestoreGrant> restore) {
    KJ_REQUIRE(bool(node) && node->uploads && node->peers.ready(local) && eligible() &&
        !node->retirements.seen(local.nodeId) && restore && restore->current(), "expired restore registration");
    auto result = std::unique_ptr<NodeGrant>(new NodeGrant(std::move(node), restore->shard(),
        std::move(local), objects, std::move(eligible), restore->record));
    result->restore = std::move(restore);
    return result;
  }

  KJ_DISALLOW_COPY_AND_MOVE(NodeGrant);

  std::shared_ptr<NodeUploadBudget> uploadBudget() const { return node->uploads; }
  std::shared_ptr<const OwnerInventory> retainedOwners() const { return node->retained; }
  // The immutable startup inventory cannot tell the size binding
  // which databases still need a local history after handover.
  bool needsLocalSize(const Database& db) const {
    return !node->retained || node->pendingSizes.contains(databasePrefix(db));
  }
  state::NamespaceReader& reader() const { return node->dispatch.checkedReader(); }
  const state::NamespaceRegistration& registration() const { return record; }
  // The state of the tenant, if every check of this grant so far met the same one.
  std::optional<catalog::TenantAccess::Identity> tenant() const {
    return tenantMoved ? std::nullopt : tenantSeen;
  }
  bool restoring() const { return bool(restore); }
  bool live() const { return node->peers.ready(local) && unfenced(); }
  // Enough for a task of the shard to go on. Every read and write of its terms asks for live().
  bool keeps() const { return node->peers.keeps(local) && unfenced(); }
  bool unfenced() const {
    return !node->retirements.seen(local.nodeId) && eligible() && (!restore || restore->current());
  }

  BucketTerms<ObjectStore, TermCodecs> terms(TermChecks checks) const {
    checks.replayedReceipt = &replayedReceipt;
    checks.receipt = [this](const TermRecord& term, bool install) {
      return receipt(term, install);
    };
    checks.sending = [this, notify = std::move(checks.sending)](const TermRecord& term, bool sending) {
      if (notify) notify(term, sending);
      // Both selection and partner changes reach this point after the
      // final eligibility check, immediately before the first PUT.
      if (sending && !term.partners.empty()) {
        node->partnered[{shard.namespaceId, shard.number}] = std::make_shared<const TermRecord>(term);
      }
    };
    checks.retirements = node->retirements;
    checks.ending = &node->ending[{shard.namespaceId, shard.number}];
    checks.observed = [this](const TermTip& tip) {
      // A later term or an end makes a delayed PUT harmless. Do not
      // make maintenance revisit every shard ever held by this process.
      if (tip.term && !tip.damaged) {
        auto it = node->partnered.find({shard.namespaceId, shard.number});
        if (it != node->partnered.end() && (tip.term->number > it->second->number ||
            (tip.term->number == it->second->number && (tip.end || tip.term->owner.nodeId != local.nodeId))))
          node->partnered.erase(it);
      }
      using Chain = ShardWaitTracker::Chain;
      if (node->waits) node->waits->observeChain(shard, tip.damaged ? Chain::DAMAGED :
          tip.exhausted() ? Chain::EXHAUSTED : Chain::HEALTHY);
      if (node->grants && tip.term && !tip.damaged && tip.term->number > uint64_t(!tip.end))
        node->grants->endThrough(shard, tip.term->number - !tip.end);
    };
    // Judged at each use, so after a listing that shows the node had stopped
    // for a while it is asked again: the answer put the lease clock forward.
    // What the node's rounds know is not asked for one shard. Old rounds are
    // renewed first, for everybody at once.
    const bool ask = checks.ask || restore;
    checks.retired = [this, ask, read = std::move(checks.retired)](std::string id) -> kj::Promise<bool> {
      if (id == local.nodeId && !ask) {
        co_await node->inform(local);
        co_return false;
      }
      if (read) co_return co_await read(std::move(id));
      co_return (co_await readRetirement(objects, std::move(id), node->peers.bucket().format)).has_value();
    };
    checks.live = [this, operation = std::move(checks.live)] {
      return live() && (!operation || operation());
    };
    checks.fenced = [this, external = std::move(checks.fenced)](const TermRecord& claim) {
      return stopped(claim) || !external || external(claim);
    };
    checks.marker = [this, ask]() -> kj::Promise<void> {
      return ask ? node->peers.check(local) : node->inform(local).ignoreResult();
    };
    checks.active = [this, ask]() -> kj::Promise<bool> {
      if (restore) co_return co_await restore->confirm() && live();
      // resolve() below hears of a deletion by itself.
      if ((ask || !co_await node->inform(local)) &&
          !co_await state::namespaceActive(reader(), shard.namespaceId, record.tenantId)) co_return false;
      auto result = answered(co_await node->dispatch.resolve(shard.namespaceId));
      auto owner = std::get_if<catalog::NamespaceOwner>(&result);
      if (!owner || owner->registration != record || !owner->owns(shard) ||
          !co_await node->dispatch.current(*owner)) co_return false;
      observeTenant(*owner);
      co_return live();
    };
    checks.grant = [this, ask](TermChecks::Attempt attempt) -> kj::Promise<bool> {
      if (restore) co_return co_await restore->create(std::move(attempt));
      const bool known = !ask && co_await node->inform(local);
      co_return co_await node->dispatch.createTerm(shard, record.tenantId, std::move(attempt), known);
    };
    return {objects, {node->peers.bucket().format}, shard, local, std::move(checks)};
  }

  using Purpose = OwnerCheck;

  // Nobody can take the shard over while this node's lease holds beyond
  // doubt. Whether the node was retired, the namespace deleted or the bucket
  // replaced, its rounds read all the time, and its partners go by the same
  // answers for as long (§6.3). In doubt, or with one of them too old: false.
  bool known(const TermRecord& winner) const { return node->informed(local) && undisputed(winner); }
  // The same right after inform().
  bool undisputed(const TermRecord& winner) const {
    return !restore && live() && node->heldTerm(shard) == winner.number &&
        !node->revocations->isNamespaceDeleted(shard.namespaceId) &&
        !node->revocations->isRevoked(shard, Term{winner.number});
  }

  // O1. Keep the candidate's original validator in the same shared
  // registry used by the writer and alarm loops. A truncated listing
  // cannot renew authority. A conclusive loss revokes paused work too.
  kj::Promise<bool> currentOwner(const TermRecord& winner, Purpose purpose = Purpose::WRITE) const {
    if (winner.shard != shard || winner.owner != local || !live()) co_return false;
    const bool ask = purpose != Purpose::SERVE || restore || !co_await node->inform(local);
    if (!ask && undisputed(winner)) co_return !stopped(winner, purpose);
    Term term{winner.number};
    auto proof = node->revocations->begin(shard, term);
    TermChecks checks;
    checks.ask = ask;
    auto store = terms(std::move(checks));
    co_await store.checkMarker();
    if (!co_await store.active(shard) || co_await store.declaredLost(local.nodeId)) co_return false;
    auto chain = co_await listTerms(objects, shard, winner.number);
    if (!currentTerm(chain, winner.number, chain.validator) ||
        !node->revocations->confirmValidator(proof, chain.validator)) {
      node->revocations->revokeTerm(shard, term);
      co_return false;
    }
    co_return live() && !stopped(winner, purpose);
  }

  kj::Promise<void> receipt(const TermRecord&, bool install) const;
  kj::Promise<std::vector<TermRecord>> proposals() const;

  // Only after stopping the old stream and settling outstanding I/O.
  // A snapshot proves what was held. It grants no right to publish.
  enum class HandoverMode { STANDARD, DROPPED, DEPARTURE };
  kj::Promise<Handover> handover(TermRecord previous, HandoverMode = HandoverMode::STANDARD,
      std::string departureInstance = {}) const;
  kj::Promise<void> settlePreviousWriters(TermRecord previous) const;

  // Keep the paged partner round and the due-hint sink on CONTROL.
  kj::Promise<Takeover> acquire(BucketMembers&, NodeClaim, NodeFinish, TermRecord, PartnerPolicy = {});

  // A lookup without an answer says nothing about the namespace.
  static catalog::OwnerLookup answered(catalog::OwnerLookup result) {
    auto error = std::get_if<catalog::LookupError>(&result);
    if (error && *error != catalog::LookupError::NOT_FOUND) failStorage("the shard's tenant is not available");
    return result;
  }

  // What an earlier term of this owner left of a database that is still open
  // in its process, or null.
  kj::Promise<std::shared_ptr<const CarriedDatabase>> carried(std::shared_ptr<OpenedShard> held, Database,
      std::optional<std::string> channel = {}) const;

  // The same proposal (including its original nonce) survives retries.
  // The term module decides whether it may be created or only read back.
  // Do not expose OPEN to the caller before the namespace pin succeeds.
  kj::Promise<Takeover> acquire(BucketMembers& members, NodeClaim claim, TermPartners& partners,
      TermRecord proposal, DatabaseSink markDue, PartnerPolicy policy = {}) {
    return attempt(members, std::move(claim), partners, std::move(proposal), std::move(markDue), {}, policy);
  }

private:
  friend class OwnerRestart;
  // Only OwnerRestart can supply a prior position. Keep that evidence
  // private across both the transport and the term round.
  kj::Promise<Takeover> attempt(BucketMembers&, NodeClaim, NodeFinish, TermRecord,
      std::optional<uint64_t> uploadedSoleTerm, PartnerPolicy);
  kj::Promise<Takeover> attempt(BucketMembers& members, NodeClaim claim, TermPartners& partners,
      TermRecord proposal, DatabaseSink markDue, std::optional<uint64_t> uploadedSoleTerm, PartnerPolicy policy) {
    KJ_REQUIRE(proposal.shard == shard && proposal.owner == local && live(), "unrelated term candidate");
    KJ_REQUIRE(claim.revocations == node->revocations, "foreign alarm registry");
    claim.begin(proposal);
    auto checks = claim.checks();
    // Only the partner-change path may advance an uninterrupted OPEN.
    checks.live = [this, &proposal, check = std::move(checks.live)] {
      return canAcquire(proposal) && (!check || check());
    };
    KJ_REQUIRE(canAcquire(proposal), "shard already held");
    bindLocator(checks, claim, proposal);
    auto store = terms(members.bind(shard, std::move(checks)));
    std::vector<Member> view;
    if (claim.selection) view = std::move(*claim.selection);
    else view = co_await members.read(shard);
    node->beginTakeover(local);
    auto result = co_await takeOver(store, partners, proposal, std::move(view),
        std::move(markDue), uploadedSoleTerm, policy);
    if (result.status == Takeover::OPEN) {
      auto current = [&] { return !store.fenced(proposal); };
      if (!co_await adopt(proposal.number, claim.candidate, current,
          [&] { rememberOpen(proposal); })) result.status = Takeover::SUPERSEDED;
    }
    if (node->waits) {
      if (result.lastOpen) node->waits->observeTakeover(store.lastOpen(result.lastOpen), result);
      else node->waits->observeFirstTerm(shard, result);
    }
    co_return result;
  }

public:
  void follow(PartnerLinks& links, std::vector<Member> complete) const {
    KJ_REQUIRE(live());
    links.follow(node->peers, std::move(complete));
  }

  // Only for a verified OPEN. Recheck the same registration and local
  // authority synchronously at the pin and again before giving it out.
  kj::Promise<bool> adopt(Term term, NamespaceRevocations::Proof proof,
      std::function<bool()> open, std::function<void()> install = {}) {
    KJ_REQUIRE(bool(open));
    auto allowed = [&] { return live() && open() && node->revocations->valid(proof, shard, term); };
    if (restore) {
      // This grant pins only the pending copy. Ordinary admission obtains
      // the normal dispatch pin after observing the exact activation.
      if (!install || !(co_await restore->confirm()) || !allowed()) co_return false;
      install();
      co_return true;
    }
    const bool known = co_await node->inform(local);
    auto result = co_await node->dispatch.adopt(shard, term, proof, allowed, known);
    auto owner = std::get_if<catalog::NamespaceOwner>(&result);
    if (!owner) co_return false;
    if (owner->registration != record || !node->tenants.isCurrent(owner->tenant) || !allowed()) {
      release(term);
      co_return false;
    }
    // No turn between the last eligibility check and publication to
    // CONTROL. A cancelled waiter cannot leave a pin with the old holder.
    if (install) install();
    co_return true;
  }

  kj::Promise<int64_t> copyRestore(RestoreWorkers&, Term);
  kj::Promise<void> scanAlarmHints(Term term);
  kj::Promise<void> retireLocator(Term term, std::optional<AlarmLocator> old, RecordRemoval recordOnly);
  kj::Promise<void> openDatabase(NodeOpen request);
  // Historical evidence of an answered ATTACH, never a fresh route
  // grant or proof that the child has returned any SQL result.
  kj::Promise<void> writerAttached(Database db, Term term);
  kj::Promise<uint64_t> drainWriter(Database db, Term term,
      std::shared_ptr<const WriterOpening> expected = {});
  // A cold sibling uses the same slot and cut but has no prepare callback.
  kj::Promise<OpenedDatabase> measureDatabase(NodeOpen request);
  // Keep the local inventory, reservations and cold ledger on CONTROL.
  // The caller supplies its unique local slot and serializes binding
  // changes and settlements with ObjectSize.
  using LocalSlot = std::function<std::shared_ptr<LocalDatabase>(const Database&)>;
  ObjectSizeHooks sizeHooks(const NodeImage&, ObjectSizeHooks, LocalSlot, uint32_t emptyPageSize) const;
  kj::Promise<DatabaseSize> measureSibling(std::shared_ptr<const WriterOpening>, Database);
  kj::Promise<void> openFacet(std::shared_ptr<const WriterOpening> parent,
      std::shared_ptr<const FacetHandle> handle);
  void release(Term term);

private:
  kj::Promise<DatabaseSize> measureSize(Database, Term, LocalSlot, uint32_t emptyPageSize,
      std::function<bool()> allowed);
  friend class NodeFinishReceiver;
  friend struct RetainedPublisher;
  friend class NodePartners;
  kj::Promise<void> quiesceWriters(const TermRecord& term);
  void bindLocator(TermChecks&, const NodeClaim&, const TermRecord&,
      std::function<void()> displaced = {}) const;
  bool canAcquire(const TermRecord&) const;
  bool stopped(const TermRecord&, Purpose = Purpose::WRITE) const;
  void rememberOpen(const TermRecord& proposal);
  kj::Promise<OpenedDatabase> joinOpening(NodeOpen request);
  kj::Promise<OpenedDatabase> recover(std::shared_ptr<OpenedShard> held, NodeOpen request);

  NodeGrant(std::shared_ptr<NodeControl> node, Shard shard, Member local, ObjectStore& objects,
      std::function<bool()> eligible, state::NamespaceRegistration record)
      : node(std::move(node)), shard(std::move(shard)), local(std::move(local)), objects(objects),
        eligible(std::move(eligible)), record(std::move(record)) {}

  std::shared_ptr<NodeControl> node;
  Shard shard;
  Member local;
  ObjectStore& objects;
  std::function<bool()> eligible;
  state::NamespaceRegistration record;
  NamespaceRevocations::Proof observation = node->revocations->watch(shard.namespaceId);
  std::shared_ptr<RestoreGrant> restore;
  mutable std::optional<TermRecord> replayedReceipt;
  mutable std::optional<catalog::TenantAccess::Identity> tenantSeen;
  mutable bool tenantMoved = false;
  void observeTenant(const catalog::NamespaceOwner& owner) const {
    const auto& manifest = owner.tenant->manifest;
    catalog::TenantAccess::Identity now{manifest.revision, manifest.computation};
    if (!tenantSeen) tenantSeen = now;
    else if (tenantSeen != now) tenantMoved = true;
  }
};

}  // namespace coworkerd::data
