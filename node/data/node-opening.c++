#include "node-opening.h"
#include "serving-opens.h"
#include "upload-test-policy.h"
#include "active-root.h"
#include "restore-destination.h"
#include "writer-host.h"
#include "writer-quota.h"
#include "facet-registry-owner.h"
#include "owner-handover.h"
#include "node-finish.h"
#include "local-partner.h"
#include "opening-image.h"
#include "node-partners.h"
#include "data-state.h"
#include "departure-store.h"
#include "shard-routes.h"
#ifdef COWORKERD_DURABLE_CHANNEL_TEST
#include "test-node-port.h"
#endif
#include "../durable-log-port.h"
#include "../alarm-schedule.h"

namespace coworkerd::data {

kj::Promise<void> recordWal(std::shared_ptr<CheckpointBinding> binding,
    std::shared_ptr<const WalDelivery> delivered, std::function<bool()> current,
    ReplayJob job, RunReplay run, WalCursor cursor) {
  auto stream = binding->stream.lock();
  auto& tip = cursor.tip;
  KJ_REQUIRE(current() && stream && !binding->saving && delivered->last().has_value() &&
      stream->checkpointable(tip.through, cursor.checksum), "inactive or unconfirmed checkpoint");
  auto expected = *delivered->last();
  if (tip.frames == 0) {
    // FULL backfill may only replace the previously synced WAL receipt.
    KJ_REQUIRE(binding->recorded.has_value() && binding->recorded->tip == expected &&
        binding->recorded->checksum == cursor.checksum, "checkpoint without a synced WAL position");
    expected.frames = 0;
    expected.end = {};
  } else {
    KJ_REQUIRE(!binding->recorded || binding->recorded->tip.through < tip.through,
        "stale WAL receipt");
  }
  KJ_REQUIRE(expected == tip, "different confirmed WAL");
  binding->saving = true;
  KJ_DEFER(binding->saving = false);
  auto attempt = std::make_shared<const Database>(job.db);
  job.attempt = attempt;
  job.storeCursor = cursor;
  auto answer = co_await run(std::make_shared<const ReplayJob>(std::move(job)));
  KJ_REQUIRE(current() && answer->cursor == cursor && stream->checkpointable(tip.through, cursor.checksum),
      "checkpoint lost authority or position");
  binding->recorded = std::move(cursor);
}

namespace {
using OpeningKey = std::pair<std::string, uint32_t>;

// A single registration for the original slot. A missing stream after
// serve means recovery is required, never that its tail was uploaded.
struct Attachment: CheckpointBinding {
  bool preparing = true, attempted = false;
  std::shared_ptr<NodeUploadBudget> budget;

  bool accepts() const {
    auto owner = stream.lock();
    return !attempted || (owner && owner->accepting());
  }
};

// Keep every resource borrowed by the stream alive across a suspended
// upload, even when the last request on the slot goes away.
struct OwnerStorage {
  std::shared_ptr<LocalDatabase> slot;
  std::shared_ptr<OwnerIO> disk;
  std::shared_ptr<NodeUploadBudget> budget;
  std::unique_ptr<OwnerStream> stream;
};

struct JoinedOpen {
  LocalDatabase* slot;
  std::optional<FacetName> facet;
  uint32_t pageSize;
  bool serving;
  std::shared_ptr<const WriterDispatch> process;
  kj::ForkedPromise<OpenedDatabase> work;
};

}  // namespace

TermChecks NodeClaim::checks(NamespaceRevocations::Proof held) const {
  KJ_REQUIRE(bool(revocations) && fenced, "missing node authority");
  TermChecks result;
  result.fenced = [registry = revocations, stopped = fenced, candidate = candidate,
      held = std::move(held)](const TermRecord& proposal) {
    Term term{proposal.number};
    return stopped(proposal) || (!registry->valid(candidate, proposal.shard, term) &&
        !registry->valid(held, proposal.shard, term));
  };
  result.waitToDispatch = waitToDispatch;
  result.afterCreate = afterCreate;
  result.sending = sending;
  result.dispatched = dispatched;
  return result;
}

kj::Promise<void> NodeGrant::receipt(const TermRecord& term, bool install) const {
  KJ_REQUIRE(live() && term.shard == shard, "expired receipt scope");
  OwnerIndexJob job{local, node->peers.ticket(local), record, term, {}, node->peers.bucket().format,
      install ? OwnerIndexJob::PROPOSE : OwnerIndexJob::DISCARD};
  co_await node->port.ownerIndex(std::make_shared<const OwnerIndexJob>(std::move(job)));
  KJ_REQUIRE(live(), "lost registration during receipt sync");
}

kj::Promise<std::vector<TermRecord>> NodeGrant::proposals() const {
  KJ_REQUIRE(live(), "expired receipt scope");
  OwnerIndexJob job{local, node->peers.ticket(local), record, {}, {}, node->peers.bucket().format,
      OwnerIndexJob::RECEIPTS, shard};
  auto reply = co_await node->port.ownerIndex(std::make_shared<const OwnerIndexJob>(std::move(job)));
  KJ_REQUIRE(live(), "lost registration during receipt scan");
  std::vector<TermRecord> result;
  for (const auto& receipt: reply->receipts) if (receipt.proposed) result.push_back(receipt.term);
  std::ranges::sort(result, {}, &TermRecord::number);
  co_return result;
}

kj::Promise<Takeover> NodeGrant::acquire(BucketMembers& members, NodeClaim claim, NodeFinish transport,
    TermRecord proposal, PartnerPolicy policy) {
  return attempt(members, std::move(claim), std::move(transport), std::move(proposal), {}, policy);
}

kj::Promise<Takeover> NodeGrant::attempt(BucketMembers& members, NodeClaim claim, NodeFinish transport,
    TermRecord proposal, std::optional<uint64_t> uploadedSoleTerm, PartnerPolicy policy) {
  KJ_REQUIRE(claim.revocations == node->revocations, "foreign alarm registry");
  claim.begin(proposal);
  auto current = [this, &proposal, fenced = claim.checks().fenced] {
    return live() && canAcquire(proposal) && !stopped(proposal) && !fenced(proposal);
  };
  // An idempotent call for the installed winner does not make a new
  // proposal or publish another locator. Recheck it like any owner read.
  if (node->heldTerm(shard) == proposal.number) {
    Takeover result{Takeover::SUPERSEDED, proposal.number, 0, 0, 0, {}, local.nodeEpoch};
    if (current() && co_await currentOwner(proposal) && current() && node->heldTerm(shard) == proposal.number)
      result.status = Takeover::OPEN;
    co_return result;
  }
  auto& bucket = node->peers.bucket();
  if (node->lookup) {
    transport.resolve = [this](const std::string& id) { return node->port.dataPeer(id); };
  }
  auto hooks = transport.bind(proposal, bucket, [&](const TermRecord& candidate) {
    return proposal == candidate && current();
  }, [&, registry = node->revocations](Shard scope, Term from, Term to, std::string cursor)
      -> kj::Promise<PartnerPage> {
    KJ_REQUIRE(scope == shard && current(), "obsolete local finish");
    PartnerAuthority auth{{bucket, local, node->peers.ticket(local)}, record, registry};
    const auto requested = transport.afterLocal ? cursor : std::string{};
    LocalFinish page{std::move(auth), proposal.instance, scope, from, to, std::move(cursor),
        transport.localPageSize, {}};
    auto reply = co_await node->port.finishLocal(std::move(page));
    KJ_REQUIRE(current(), "withdrawn takeover");
    if (transport.afterLocal) co_await transport.afterLocal(requested, reply);
    co_return reply;
  }, [this](std::shared_ptr<const FinishTransfer> request) {
    return node->port.finishPage(std::move(request));
  });
  PartnerRound round(proposal, bucket, record.shards, transport.timer, transport.timeout, std::move(hooks));
  auto hints = node->revocations->makeHintStore(objects, shard.namespaceId,
      state::formatOnlyBody(bucket.format), current, record.shards);
  auto due = [&](Shard scope, Term successor, std::vector<Database> page) -> kj::Promise<void> {
    KJ_REQUIRE(scope == shard && (successor == Term{proposal.number}) && current(),
        "obsolete partner hint page");
    co_await markDue(*hints, std::move(scope), successor, std::move(page), record.shards, current);
    KJ_REQUIRE(current(), "lost takeover while marking partner hints");
  };
  co_return co_await attempt(members, std::move(claim), round, proposal, std::move(due), uploadedSoleTerm, policy);
}

void NodeGrant::bindLocator(TermChecks& checks, const NodeClaim& claim, const TermRecord& proposal,
    std::function<void()> displaced) const {
  auto current = [this, &proposal, operation = checks.live, fenced = checks.fenced] {
    return live() && (!operation || operation()) && !stopped(proposal) && !fenced(proposal);
  };
  KJ_REQUIRE(claim.revocations == node->revocations, "foreign alarm registry");
  checks.rememberValidator = [registry = node->revocations, proof = claim.candidate](std::string_view validator) {
    return registry->confirmValidator(proof, validator);
  };
  checks.confirmLocator = [this, &proposal, current, registry = node->revocations,
      observe = claim.beforeLocator, displaced = std::move(displaced)](AlarmLocator clue)
      -> kj::Promise<AlarmLocator> {
    KJ_REQUIRE(current() && clue == termLocator(proposal), "unrelated or expired locator");
    if (observe) co_await observe(clue);
    KJ_REQUIRE(current(), "candidate lost before locator publication");
    auto format = node->peers.bucket().format;
    HintAuthority source(proposal, registry, current, displaced);
    auto locators = makeLocatorStore(objects, current);
    auto hints = registry->makeHintStore(objects, shard.namespaceId,
        state::formatOnlyBody(format), current, record.shards);
    auto winner = [&](Shard scope, Term term) -> kj::Promise<std::optional<TermOwner>> {
      KJ_REQUIRE(source.stillOwner(scope, term), "expired locator owner");
      auto value = co_await objects.get(key(TermKey{scope, term, TermKey::TERM}));
      KJ_REQUIRE(source.stillOwner(scope, term) && value.status == 200 &&
          value.bytes == encodeTerm(proposal, format), "unverified locator owner");
      co_return TermOwner{proposal.owner.nodeId, proposal.owner.nodeEpoch};
    };
    KJ_REQUIRE(co_await publishLocator(*locators, *hints, source, clue, winner),
        "failed to confirm winning locator");
    KJ_REQUIRE(co_await currentOwner(proposal) && current(), "lost candidate during locator publication");
    co_return clue;
  };
}

// CONTROL keeps the opening alive across requests. Only a synchronous
// fence or loss of ownership can invalidate its admission token.
struct ProcessPin {
  std::function<bool()> current;
  std::shared_ptr<const uint8_t> owner = std::make_shared<const uint8_t>();
  std::shared_ptr<const uint8_t> admission = std::make_shared<const uint8_t>();
  std::shared_ptr<std::atomic<bool>> served = std::make_shared<std::atomic<bool>>(false);
  std::shared_ptr<LocalDatabase> slot;
  std::shared_ptr<const WriterOpening> opening;
  std::function<kj::Promise<uint64_t>(bool)> drain;
  std::function<void()> forget;
  std::optional<uint64_t> result;
  // Root only. A sibling stops being cold before its first writer is installed.
  using Measurements = std::map<uint32_t, std::pair<File, DatabaseSize>>;
  Measurements cold;
  uint32_t refusedFacet = 0;
  bool busy = false;

  kj::Promise<uint64_t> finish(bool continuing = false) {
    if (result) co_return *result;
    KJ_REQUIRE(!busy && served->load() && bool(owner), "writer not ready for retirement");
    admission.reset();
    busy = true;
    KJ_DEFER(busy = false);
    result = co_await drain(continuing);
    forget();
    owner.reset();
    co_return *result;
  }
};

struct RootRoute {
  std::shared_ptr<const WriterDispatch> target;
  ServingOpens::Open opening;
  ProcessPin::Measurements cold = {};
  std::map<uint32_t, std::shared_ptr<ProcessPin>> reusable = {};
};

struct OpenedShard {
  TermRecord winner;
  state::NamespaceRegistration registration;
  std::map<OpeningKey, std::weak_ptr<RootRoute>> routing;
  kj::Canceler installs;
  RootInstallFailures failures;
  Term term;
  NamespaceRevocations::Proof proof;
  ShardOpenings cuts;
  std::weak_ptr<NodePartners> partners;
  std::shared_ptr<RestoreGrant> restore;
  std::shared_ptr<RestoreDestination> destination;
  std::set<std::string> locatorReports;  // in progress or reported in this term
  bool draining = false;
  std::optional<uint64_t> returningFrom;
  // The previous holder of a partnered term is a source of local hints
  // only. It cannot certify publication of a sole term.
  std::optional<Member> partneredPredecessor;
  std::map<OpeningKey, std::weak_ptr<JoinedOpen>> pending;
  std::map<OpeningKey, std::weak_ptr<OwnerStream>> owners;

  std::map<OpeningKey, std::shared_ptr<ProcessPin>> writers;
  bool mayHavePreserved = false;
  void release(DurableLogPort& port) {
    stopOwners();
    for (auto& [_, pin]: writers) pin->owner.reset();
    cuts.release();
    // A drained writer is no longer in writers. Its SQLite open may
    // still be waiting for the first dispatch of a later continuation.
    if (mayHavePreserved) port.closePreserved(std::make_shared<const TermRecord>(winner));
  }

  void stopOwners() {
    draining = true;
    installs.cancel("shard no longer accepting database opens");
    for (auto& [_, pin]: writers) pin->admission.reset();
    for (auto& [_, link]: owners) {
      if (auto owner = link.lock()) owner->stop();
    }
  }

  void visit(const PartnerLinks::Refresh::Visit& visit) const {
    for (auto& [_, link]: owners) {
      auto owner = link.lock();
      KJ_REQUIRE(bool(owner), "lost owner awaiting recovery");
      visit(owner->sizes());
    }
  }

  kj::Promise<void> drainOwners(bool continuing = false) {
    KJ_REQUIRE(draining, "owner drain before fence");
    // No new owner or eviction can complete once the fence is set.
    // Keep each pin alive even if its installation is cancelled.
    while (!writers.empty()) {
      auto it = writers.begin();
      auto key = it->first;
      auto pin = it->second;
      if (continuing) mayHavePreserved = true;
#ifdef COWORKERD_DURABLE_CHANNEL_TEST
      if (key.second && continuing && test::beforeFacetDrain) test::beforeFacetDrain(pin->opening->db());
#endif
      co_await pin->finish(continuing);
      writers.erase(key);
    }
    for (auto& [_, link]: owners) {
      auto owner = link.lock();
      KJ_REQUIRE(bool(owner), "missing owner during drain");
      co_await owner->drain();
    }
  }

  static kj::Promise<void> evict(std::shared_ptr<OpenedShard> held, OpeningKey key,
      std::shared_ptr<OwnerStream> owner, std::shared_ptr<bool> served) {
    auto current = [&] {
      auto found = held->owners.find(key);
      return *served && owner && !held->draining && found != held->owners.end() && found->second.lock() == owner;
    };
    KJ_REQUIRE(current(), "obsolete owner eviction");
    owner->stop();
    co_await owner->drain();
    KJ_REQUIRE(current(), "owner changed during eviction");
    *served = false;
    held->owners.erase(key);
  }

  OpenedShard(const TermRecord& winner, const state::NamespaceRegistration& space)
      : winner(winner), registration(space), term{winner.number},
        cuts(winner.shard, space.shards, term) {}
};

namespace {
// LocalDatabase receives only the result of OpeningImage. Page writes
// and checkpoints belong to the file worker. The threaded kernel checks
// that both the main file and the WAL are absent before accepting zero.
struct FirstRoot final: LocalDatabase {
  std::weak_ptr<OpenedShard> held;
  Database db;
  Term term;
  std::optional<File> sent, confirmed;
  std::optional<LocalPosition> selected;
  std::optional<LocalCheckpoint> saved;
  bool served = false;

  FirstRoot(const std::shared_ptr<OpenedShard>& holder, Database db)
      : held(holder), db(std::move(db)), term(holder->term) {}
  bool openAndLeased(Term expected) const override {
    auto h = held.lock();
    return expected == term && h && !h->draining && h->cuts.owns(db, term);
  }
  std::optional<File> sentCut(Term expected) const override {
    KJ_REQUIRE(expected == term);
    return sent;
  }
  void rememberCut(File cut) override {
    KJ_REQUIRE(!sent || *sent == cut);
    sent = cut;
  }
  void acknowledgeCut(File cut) override {
    KJ_REQUIRE(sent == cut);
    confirmed = cut;
  }
  std::optional<File> answeredCut() const override { return confirmed; }
  std::optional<LocalCheckpoint> recorded() override { return saved; }
  kj::Promise<std::optional<PinnedImage>> truncateAndVerify(LocalPosition) override {
    return std::optional<PinnedImage>{};
  }
  void reset() override { KJ_UNREACHABLE; }
  void stagePage(uint32_t, std::string_view) override { KJ_UNREACHABLE; }
  void finishFile(uint32_t, uint32_t) override { KJ_UNREACHABLE; }
  kj::Promise<void> checkpoint() override { KJ_UNREACHABLE; }
  void save(LocalCheckpoint check, ltx::Sidecar sums) override {
    KJ_REQUIRE(!served && !saved && confirmed && selected == check.position &&
        confirmed->start && confirmed->start - 1 <= check.position.through &&
        bool(check.endpoint) == bool(check.position.through), "different root selection");
    if (check.endpoint) {
      auto& end = *check.endpoint;
      KJ_REQUIRE(end.key.database == db && end.key.file.end == check.position.through &&
          end.key.file.term == check.position.term && end.checksum == check.position.checksum &&
          sums.pageSize == end.pageSize && sums.checksums.size() == end.pageCount);
    } else {
      KJ_REQUIRE(check.position == LocalPosition{} && sums.pageSize == 4096 && sums.checksums.empty());
    }
    saved = std::move(check);
  }
  void serve() override {
    KJ_REQUIRE(saved.has_value() && !served && openAndLeased(term));
    served = true;
  }
  void evict() override {
    saved.reset();
    served = false;
  }
};

kj::Promise<void> installProcess(NodeGrant& grant, std::shared_ptr<OpenedShard> held, Database db,
    Term term, std::shared_ptr<const WriterDispatch> target) {
  auto slot = std::make_shared<FirstRoot>(held, db);
  auto binding = target->facet ? target->facet->binding : std::nullopt;
  NodeOpen open{db, term, 4096, slot, std::move(binding), [slot](NodeImage image, auto) -> kj::Promise<void> {
    KJ_REQUIRE(!image.attachOwner && !image.writerCurrent() && !image.recordCursor &&
        image.image->history.database() == slot->db, "expected an unbound database image");
    slot->selected = verifiedPosition(image.image->history);
    return kj::READY_NOW;
  }};
  open.process = std::move(target);
  co_await grant.openDatabase(std::move(open));
  KJ_REQUIRE(slot->served);
}

// Each bind walks the registry. Keep the refused path, then at most
// 16 other selections. Earlier refused paths take priority over fast
// siblings so two slow paths beyond the limit cannot evict each other.
std::set<uint32_t> selectForReload(const OpenedShard& held, const WriterOpening& old,
    uint32_t refused, WriterDispatch& next) {
  auto& object = old.db().object.objectId;
  std::set<uint32_t> selected;
  while (refused) {
    auto& facet = held.writers.at({object, refused})->opening->process.facet;
    KJ_REQUIRE(bool(facet) && facet->binding && facet->binding->parent < refused);
    selected.insert(refused);
    next.restore.push_back(facet);
    refused = facet->binding->parent;
  }
  std::reverse(next.restore.begin(), next.restore.end());
  const size_t limit = selected.size() + 16;
  auto add = [&](const FacetRef& facet) {
    KJ_REQUIRE(bool(facet) && facet->binding && facet->binding->parent < facet->database.number);
    if (facet->binding->parent && !selected.contains(facet->binding->parent)) return;
    if (selected.insert(facet->database.number).second) next.restore.push_back(facet);
  };
  // Use the prior order only as a hint. A deleted or reattached facet
  // can contribute only its current handle, with its parent present.
  for (auto& prior: old.process.restore) {
    if (selected.size() == limit) break;
    auto it = held.writers.find({object, prior->database.number});
    if (it != held.writers.end()) add(it->second->opening->process.facet);
  }
  // Durable numbers put parents before children.
  for (auto it = held.writers.upper_bound({object, 0}); selected.size() < limit &&
       it != held.writers.end() && it->first.first == object; ++it)
    add(it->second->opening->process.facet);
  return selected;
}

kj::Promise<void> installRoot(std::shared_ptr<NodeControl> node, std::shared_ptr<OpenedShard> held,
    Database db, Term term, std::shared_ptr<const WriterDispatch> target,
    std::shared_ptr<ProcessPin> previous, RootRoute& route) {
  auto grant = co_await node->shards.dataGrant(held->winner.shard, held->winner.number);
  auto current = [&] {
    auto entry = node->openings.find({db.object.namespaceId, held->winner.shard.number});
    return grant->live() && entry != node->openings.end() && entry->second == held && !held->draining &&
        held->cuts.owns(db, term) && grant->registration() == held->registration;
  };
  KJ_REQUIRE(current(), "lost root registration");
  std::shared_ptr<WriterDispatch> replacement;
  if (previous) {
    // Close the original ledger first. Failed or cancelled drains leave
    // exactly this pin for a retry, including any interrupted write.
    KJ_REQUIRE(held->writers.at({db.object.objectId, 0}) == previous &&
        previous->opening->detached->load(std::memory_order_acquire));
    auto& old = *previous->opening;
    // Consume the plan before any drain. On interruption it cannot be
    // tried again with missing ancestors or a partial set of writers.
    auto refused = std::exchange(previous->refusedFacet, 0u);
    std::set<uint32_t> selected;
    if ((refused || !old.process.restore.empty()) && old.owns() &&
        old.winner == held->winner && old.space == held->registration &&
        old.process.processId == target->processId && old.process.generation == target->generation &&
        old.process.dataEpoch == target->dataEpoch && held->cuts.answeredCut(db) == old.cut) {
      // A failed replacement may still have verified cold sizes. They
      // never authorize a writer and are checked against the cut again.
      route.cold = std::move(previous->cold);
      if (refused) {
        replacement = std::make_shared<WriterDispatch>(*target);
        selected = selectForReload(*held, old, refused, *replacement);
      }
    }
    // The old generation owns one stream per database. Keep the root
    // charged and pinned until every numbered stream has settled.
    for (;;) {
      auto it = held->writers.upper_bound({db.object.objectId, 0});
      if (it == held->writers.end() || it->first.first != db.object.objectId) break;
      auto child = it->second;
      auto& input = *child->opening;
      auto through = co_await grant->drainWriter(input.db(), term);
      KJ_REQUIRE(current(), "lost facet during writer replacement");
      if (!replacement) continue;
      KJ_REQUIRE(input.winner == old.winner && input.space == old.space && input.detached->load() &&
          input.process.processId == target->processId && input.process.generation == target->generation &&
          input.process.dataEpoch == target->dataEpoch && input.process.facet &&
          held->cuts.answeredCut(input.db()) == input.cut, "changed facet during reload");
      auto number = input.db().number;
      auto& base = input.image->recovered.database;
      if (through == base.through && !input.image->physical) {
        DatabaseSize size{input.db(), term, input.cut.start, through, base.pageSize, base.pageCount,
            uint64_t(base.pageSize) * base.pageCount};
        route.cold.emplace(number, std::make_pair(input.cut, size));
        if (selected.contains(number)) route.reusable.emplace(number, std::move(child));
      }
    }
    co_await grant->drainWriter(db, term);
    KJ_REQUIRE(current(), "lost root during writer replacement");
  }
  if (replacement) target = replacement;
  co_await installProcess(*grant, held, db, term, std::move(target));
  // A continued home may have numbered SQLite slots. Keep the entire
  // LOG binding alive, including the publication of each selected handle.
  if (held->mayHavePreserved || replacement) {
    auto root = held->writers.at({db.object.objectId, 0})->opening;
    co_await node->restoreFacets(std::move(root));
  }
}
}  // namespace

kj::Promise<int64_t> NodeGrant::copyRestore(RestoreWorkers& workers, Term term) {
  auto held = node->openings.at({shard.namespaceId, shard.number});
  KJ_REQUIRE(bool(restore) && held->restore && restore->seed == held->restore->seed &&
      held->registration == record && held->term == term && held->winner.owner == local &&
      held->writers.empty() && held->owners.empty(), "foreign or serving restore term");
  const auto& seed = restore->seed;
  Database db{{seed.destination, state::databaseRootId(seed.destination)}, 0};
  auto current = [&] {
    return live() && !held->draining && held->restore && held->restore->seed == seed &&
        held->cuts.owns(db, term) && node->heldTerm(shard) == term;
  };
  KJ_REQUIRE(current() && co_await restore->confirm() && current(), "inactive restore reservation");
  held->restore = restore;
  // A cold open runs the ordinary directory selection, cut and replay.
  // It cannot install a writer or hand a database to a process.
  auto slot = std::make_shared<FirstRoot>(held, db);
  auto measured = co_await measureDatabase({db, term, 4096, slot, {}, {}});
  auto admitted = [&] { return current() && held->cuts.answeredCut(db) == measured.cut; };
  auto confirm = [&]() -> kj::Promise<void> {
    KJ_REQUIRE(admitted() && co_await currentOwner(held->winner) && co_await restore->confirm() && admitted(),
        "restore term or reservation changed");
  };
  auto release = [&]() -> kj::Promise<void> {
    // The copy settled its multipart ID. No ordinary write has been
    // admitted under this grant. Fence before sending the release.
    co_await confirm();
    KJ_REQUIRE(admitted() && held->writers.empty() && held->owners.empty());
    auto& dispatch = node->ending[{shard.namespaceId, shard.number}];
    node->fenceOpening(shard, term);
    auto store = terms({});
    auto tip = co_await store.endTerm(held->winner, EndMark::RELEASED, dispatch, true);
    EndMark expected{shard, term, local, EndMark::RELEASED};
    KJ_REQUIRE(!tip.damaged && tip.end == expected, "restore release unconfirmed");
  };
  std::shared_ptr<RestoreDestination> destination;
  auto open = [&](RestoreCall call, RestoreIO::Reservation reservation) {
    KJ_REQUIRE(admitted() && reservation.target == db && call.operationId == seed.operation,
        "wrong restore destination");
    if (!held->destination) {
      held->destination = std::make_shared<RestoreDestination>(call, reservation, term, local.nodeEpoch,
          makeUploadStore(objects, state::formatOnlyBody(node->peers.bucket().format)));
    }
    destination = held->destination;
    return destination->open(call, reservation, workers, {measured.position, admitted, confirm, release});
  };
  auto time = co_await copyReservedDatabase(reader(), [this](std::string tenant) {
    return restore->read(std::move(tenant));
  }, seed.tenant, seed.database, seed.destination, seed.operation, open,
      [&destination] { return destination->firstFileTime(realClockUnixMs); });
  co_await confirm();
  KJ_REQUIRE(admitted() && time > 0);
  co_return time;
}

static kj::Promise<DurableLog::ObjectReady> checkRootSelection(std::shared_ptr<NodeControl> node,
    DurableLog::ObjectIdentity target, uint64_t epoch, bool requireWriter, catalog::NamespaceOwner* selected) {
  DurableLog::ObjectReady stale{false, 409, "DO_SHARD_EPOCH_MISMATCH", "the selected root is no longer held"};
  // A held registration outlives any one tenant revision. Resolve
  // the binding for this dispatch and check every local fence after
  // the lookup, including on the final return from LOG.
  Shard shard{target.namespaceId, target.shard};
  if (!node->heldTerm(shard)) co_return stale;
  auto pending = node->openings.at({shard.namespaceId, shard.number});
  if (auto grant = pending->restore) {
    auto active = co_await node->dispatch.resolve(target.namespaceId);
    auto candidate = std::get_if<catalog::NamespaceOwner>(&active);
    if (!candidate || !grant->activated(*candidate)) co_return stale;
    auto live = [&] {
      return pending->restore == grant && grant->activated(*candidate) &&
          !pending->draining && node->heldTerm(shard) == pending->term &&
          target.shardEpoch == pending->term && pending->winner.owner.nodeEpoch == epoch;
    };
    // The copy reservation ends at activation. Partner changes must use
    // the active namespace and the same OPEN, even before the first write.
    auto registered = co_await node->shards.dataGrant(shard);
    if (!live() || registered->registration() != pending->registration) co_return stale;
    auto serving = co_await node->dispatch.adopt(shard, pending->term, pending->proof, live);
    auto owner = std::get_if<catalog::NamespaceOwner>(&serving);
    if (!owner || !grant->activated(*owner) || !live()) co_return stale;
    node->shards.monitorRestored(std::move(registered), pending->winner);
    pending->restore.reset();
    pending->destination.reset();
  }
  auto resolved = co_await node->dispatch.resolve(target.namespaceId);
  auto owner = std::get_if<catalog::NamespaceOwner>(&resolved);
  // The catalog can replace a resident between lookup and delivery.
  // Resolve the same binding again before taking any reference to the
  // opened shard, then check all fences against the current selection.
  if (owner && !node->tenants.isCurrent(owner->tenant) &&
      !co_await reselectRoot(node->dispatch, *owner)) co_return stale;
  auto it = node->openings.find({target.namespaceId, target.shard});
  if (it == node->openings.end() || !target.dataEpoch || !node->revocations) co_return stale;
  auto& held = *it->second;
  Database db{{target.namespaceId, target.objectId}, 0};
  if (!owner || owner->registration != held.registration ||
      !node->dispatch.alarm(*owner, held.winner.shard, held.term, db.object, target.tenant) ||
      held.draining || held.term != target.shardEpoch || held.registration.tenantId != target.tenant ||
      held.winner.owner.nodeEpoch != epoch || !node->peers.ready(held.winner.owner) ||
      node->revocations->isRevoked(held.winner.shard, held.term) || !held.cuts.owns(db, held.term)) co_return stale;
  // A caller can resolve its route before O2, then reserve on LOG
  // after quiescence has already seen zero holds. Check the same
  // foreground barrier again before letting that event start.
  if (requireWriter) {
    if (auto partners = held.partners.lock(); partners && partners->switching()) co_return stale;
  }
  auto pin = held.writers.find({target.objectId, 0});
  if (pin == held.writers.end() || !pin->second->served->load()) {
    if (requireWriter) co_return stale;
  } else {
    auto& active = *pin->second;
    if (active.opening->process.dataEpoch != target.dataEpoch || !active.current()) co_return stale;
    bool detached = active.opening->detached->load(std::memory_order_acquire);
    if (detached ? requireWriter : !active.admission) co_return stale;
  }
  if (selected) *selected = std::move(*owner);
  co_return DurableLog::ObjectReady{};
}

kj::Promise<DurableLog::ObjectReady> checkRoot(std::shared_ptr<NodeControl> node,
    DurableLog::ObjectIdentity target, uint64_t epoch, bool requireWriter) {
  return checkRootSelection(std::move(node), std::move(target), epoch, requireWriter, nullptr);
}

// An alarm may join an open already in progress, never a different
// activation of the same object. Admission checks the result afresh.
kj::Promise<void> waitForRoot(const NodeControl& node, const DurableLog::ObjectIdentity& target) {
  auto it = node.openings.find({target.namespaceId, target.shard});
  if (it == node.openings.end()) return kj::READY_NOW;
  auto& held = *it->second;
  if (held.term != target.shardEpoch || held.registration.tenantId != target.tenant)
    return kj::READY_NOW;
  auto entry = held.routing.find({target.objectId, 0});
  if (entry == held.routing.end()) return kj::READY_NOW;
  auto route = entry->second.lock();
  if (!route || route->target->dataEpoch != target.dataEpoch) return kj::READY_NOW;
  return route->opening.wait().attach(std::move(route));
}

// The live writer and retained publisher use the same single-request
// limit as admission (format sections 4.2, 10 and 12).
UploadPolicy writerPolicy(const state::NamespaceRegistration& space) {
  if (auto test = testUploadPolicy()) {
    test->singleRequestBytes = DEFAULT_ENCODED_SMALL_LOG_LIMIT;
    return *test;
  }
  auto retention = space.kind == state::NamespaceRegistration::DATABASE
      ? D1_RETENTION_MS : 0ull;
  return {30000, 64, 32u << 20, 4u << 20, 300000, retention, DEFAULT_ENCODED_SMALL_LOG_LIMIT};
}

// A SELECT has a short waiter on LOG. Its installation has the same
// lifetime and the same join point as a first root or a continued tree.
kj::Promise<void> NodeControl::selectFacet(std::shared_ptr<const WriterOpening> parent, uint32_t slot,
    kj::Promise<uint32_t> bind) {
  auto& db = parent->db();
  auto& shard = parent->winner.shard;
  auto held = openings.at({shard.namespaceId, shard.number});
  auto& pin = held->writers.at({db.object.objectId, db.number});
  KJ_REQUIRE(heldTerm(shard) == parent->term() && held->winner == parent->winner &&
      pin->opening == parent && pin->current() && parent->owns() && !parent->admission.expired() &&
      parent->served->load() && !parent->detached->load(), "inactive facet selection");
  OpeningKey key{db.object.objectId, 0};
  auto& weak = held->routing[key];
  KJ_REQUIRE(weak.expired(), "another installation owns this tree");
  auto route = std::make_shared<RootRoute>(RootRoute{
      std::shared_ptr<const WriterDispatch>(parent, &parent->process), {}});
  auto work = bind.then([root = held->writers.at(key)](uint32_t refused) {
    root->refusedFacet = refused;
  }).catch_([object = db.object.objectId](kj::Exception&& error) {
    KJ_LOG(WARNING, "facet installation failed", object.c_str(), error);
    return kj::Promise<void>(kj::mv(error));
  });
  auto install = held->installs.wrap(kj::mv(work)).attach(kj::defer([held, key, term = held->term] {
    if (held->term == term) held->routing.erase(key);
  }));
  serving->start(kj::mv(install), route, parent->space.tenantId, db.object.namespaceId, db.object.objectId,
      parent->process.processId, parent->process.generation);
  weak = route;
  return route->opening.wait(slot);
}

// The process is chosen after openObject(). Only the selected, ready
// generation can request this installation. Concurrent reservations
// share one cut, one local slot and one set of LOG-side accounts.
kj::Promise<DurableLog::ObjectReady> prepareRoot(std::shared_ptr<NodeControl> node,
    DurableLog::ObjectIdentity target, uint64_t epoch, std::string processId, uint64_t generation) {
  catalog::NamespaceOwner selected;
  auto check = co_await checkRootSelection(node, target, epoch, false, &selected);
  if (!check.ready) co_return check;
  auto unavailable = [] {
    DurableLog::ObjectReady gone{false, 503, "DO_UNAVAILABLE", "writer generation is unavailable"};
    gone.channelMissing = true;
    return gone;
  };
  if (!node->serving->current(processId, generation)) co_return unavailable();
  auto held = node->openings.at({target.namespaceId, target.shard});
  OpeningKey key{target.objectId, 0};
  auto& weak = held->routing[key];
  auto route = weak.lock();
  auto matches = [&](const WriterDispatch& active) {
    return active.processId == processId && active.generation == generation && active.dataEpoch == target.dataEpoch;
  };
  DurableLog::ObjectReady busy{false, 503, "DO_RECOVERING", "another writer owns the opening"};
  DurableLog::ObjectReady failed{false, 503, "STORAGE_UNAVAILABLE", "cannot install the selected database"};
  busy.notReady = true;
  if (route) {
    if (!matches(*route->target)) co_return busy;
  } else {
    std::shared_ptr<ProcessPin> previous;
    std::shared_ptr<const WriterOpening> continued;
    if (auto pin = held->writers.find(key); pin != held->writers.end()) {
      if (!pin->second->opening->detached->load(std::memory_order_acquire)) {
        if (!matches(pin->second->opening->process)) co_return busy;
        auto child = std::next(pin);
        // A cancelled registration can leave the replacement root
        // served before LOG even begins the first pending selection.
        if (!held->mayHavePreserved && pin->second->opening->process.restore.empty() &&
            (child == held->writers.end() || child->first.first != target.objectId))
          co_return co_await checkRoot(node, target, epoch, true);
        continued = pin->second->opening;
      } else {
        previous = pin->second;
      }
    }
    if (held->failures.blocked(target.objectId, kj::systemPreciseMonotonicClock().now())) co_return failed;
    auto spec = std::make_shared<const WriterDispatch>(WriterDispatch{
        processId, generation, target.dataEpoch, writerPolicy(held->registration)});
    Database db{{target.namespaceId, target.objectId}, 0};
    route = std::make_shared<RootRoute>(RootRoute{spec, {}});
    // Record once per install, before the fork fans out to requests and alarms.
    auto installing = continued ? node->restoreFacets(std::move(continued))
        : installRoot(node, held, db, held->term, spec, std::move(previous), *route);
    auto work = installing.then(
        [held, key, term = held->term] {
      if (held->term == term) held->failures.succeeded(key.first);
    }).catch_(
        [held, db, term = held->term, node, tenant = selected.tenant](kj::Exception&& error) {
      KJ_LOG(ERROR, "database installation failed", held->winner.shard.number, term,
          db.object.objectId.c_str(), error);
      // An unchanged binding can be reselected immediately after a catalog refresh.
      if (held->term == term && node->tenants.isCurrent(tenant))
        held->failures.failed(db.object.objectId, kj::systemPreciseMonotonicClock().now());
      return kj::Promise<void>(kj::mv(error));
    });
    auto install = held->installs.wrap(kj::mv(work)).attach(kj::defer([held, key, term = held->term] {
      if (held->term == term) held->routing.erase(key);
    }));
    node->serving->start(kj::mv(install), route, target.tenant, target.namespaceId,
        target.objectId, processId, generation);
    weak = route;
  }
  auto installed = co_await route->opening.wait().then(
      [] { return true; }, [](kj::Exception&&) { return false; });
  if (!installed) {
    if (!node->serving->current(processId, generation)) co_return unavailable();
    failed.notReady = co_await refreshedOpening(node->tenants, node->dispatch, selected,
        held->winner.shard, held->term, {target.namespaceId, target.objectId});
    co_return failed;
  }
  co_return co_await checkRoot(node, target, epoch, true);
}

uint64_t NodeControl::heldTerm(const Shard& shard) const {
  auto it = openings.find({shard.namespaceId, shard.number});
  if (it == openings.end()) return 0;
  auto& held = *it->second;
  if (held.draining || !revocations || revocations->isRevoked(shard, held.term) ||
      !peers.ready(held.winner.owner)) return 0;
  return held.term;
}

bool NodeControl::reportingLocator(const Shard& shard, uint64_t term, const std::string& name) const {
  auto it = openings.find({shard.namespaceId, shard.number});
  return it != openings.end() && it->second->term == term && it->second->locatorReports.contains(name);
}

std::set<std::string> NodeControl::missingPeers(const Member& local, const MemberTable& view) const {
  if (openings.empty() || !peers.ready(local)) return {};
  std::set<std::string> partners;
  size_t fewest = SIZE_MAX;
  for (auto& [_, held]: openings) {
    const auto& term = held->winner;
    if (term.owner != local || held->restore || !heldTerm(term.shard)) continue;
    fewest = std::min(fewest, term.partners.size());
    partners.insert(term.partners.begin(), term.partners.end());
  }
  return peers.missing(local, view, partners, fewest);
}

void NodeControl::fenceOpening(const Shard& shard, uint64_t through) {
  auto it = openings.find({shard.namespaceId, shard.number});
  if (it == openings.end() || it->second->term > through) return;
  auto& held = *it->second;
  held.release(port);
  dispatch.release(shard, held.term);  // Revokes the term before releasing the pin.
  openings.erase(it);
  port.refreshDataPeers();
}

void NodeControl::stopOwners() {
  for (auto& [_, held]: openings) held->stopOwners();
}

void NodeControl::stopConfirming(const TermRecord& term) {
  auto found = openings.find({term.shard.namespaceId, term.shard.number});
  if (found != openings.end() && found->second->winner == term) found->second->stopOwners();
}

kj::Promise<void> NodeControl::authorizeDeparture(const std::shared_ptr<const WriterOpening>& opening) {
  const auto& term = opening->winner;
  auto session = departure.lock();
  auto current = [&] {
    auto found = openings.find({term.shard.namespaceId, term.shard.number});
    if (!session || session != departure.lock() || found == openings.end()) return false;
    auto& held = *found->second;
    auto pin = held.writers.find({opening->db().object.objectId, opening->db().number});
    return held.draining && held.winner == term && held.registration == opening->space &&
        pin != held.writers.end() && pin->second->opening == opening && opening->admission.expired() &&
        opening->owns() && peers.owns(opening->start) && peers.ready(opening->start.local);
  };
  KJ_REQUIRE(current(), "unrelated departure writer");
  KJ_REQUIRE(co_await dispatch.checkedReader().registration(term.shard.namespaceId) == opening->space &&
      current(), "departure registration changed");
  co_await session->authorizePublication(term);
  KJ_REQUIRE(current(), "expired departure writer");
}

kj::Promise<DepartureInventory> NodeControl::freezeOwners(Member local) {
  auto captured = openings;
  auto session = departure.lock();
  KJ_REQUIRE(bool(session), "departure ended before inventory");
  for (auto& [key, held]: captured) try {
    KJ_REQUIRE(held->winner.owner == local && held->draining && held->pending.empty() &&
        openings.at(key) == held && peers.ready(local), "unsettled departure opening");
    if (!session->superseded(held->winner)) {
      co_await held->drainOwners();
    } else if (!held->writers.empty()) {
      // The successor invalidated the live writer's grant. Join its I/O
      // without publishing, then recover from the serialized journal.
      KJ_REQUIRE(held->owners.empty(), "separate producer still owns the previous term");
      for (auto& [_, pin]: held->writers) {
        KJ_REQUIRE(!pin->busy && !pin->admission, "unsettled departure writer");
        pin->owner.reset();
      }
      SessionStart start{peers.bucket(), local, peers.ticket(local)};
      co_await port.settleFencedWriters(start, std::make_shared<const TermRecord>(held->winner));
      KJ_REQUIRE(peers.owns(start) && openings.at(key) == held && session == departure.lock(),
          "expired departure settlement");
      held->writers.clear();
    } else {
      KJ_REQUIRE(held->owners.empty(), "unsettled displaced owner");
    }
  } catch (const kj::Exception&) {
    session->ownerFailed(held->winner.shard, std::current_exception());
  }
  auto result = co_await port.departureInventory(local);
  KJ_REQUIRE(openings == captured, "ownership changed during departure");
  for (auto& [_, held]: captured) result.owned.push_back(held->winner);
  for (const auto& [_, sent]: partnered) result.partnered.push_back(*sent);
  co_return std::move(result);
}

void NodeControl::releaseOpenings() {
  for (auto& [_, held]: openings) {
    held->release(port);
    dispatch.release(held->winner.shard, held->term);
  }
  openings.clear();
  port.refreshDataPeers();
}

void NodeControl::beginTakeover(const Member& local) {
  // Isolated grants without registered routes have no node admission.
  if (!routes || !routes->departure) return;
  KJ_REQUIRE(peers.ready(local) && routes->departure->mayOpenOrOwnShard(), "expired shard admission");
  if (!waits) waits = std::make_shared<ShardWaitTracker>(*routes->departure, local.nodeEpoch);
}

DataState NodeControl::dataState() const {
  DataState state;
  if (waits && routes->departure->mayOpenOrOwnShard()) {
    for (auto& [_, held]: openings) {
      if (auto binding = held->partners.lock()) {
        if (auto row = binding->snapshot()) state.open.push_back(std::move(*row));
      }
    }
    auto affected = [&](ShardWaitTracker::Chain problem) {
      auto rows = waits->affected(problem);
      std::erase_if(rows, [&](auto& shard) { return revocations->isNamespaceDeleted(shard.namespaceId); });
      return rows;
    };
    state.damaged = affected(ShardWaitTracker::Chain::DAMAGED);
    state.exhausted = affected(ShardWaitTracker::Chain::EXHAUSTED);
    state.waiting = waits->allWaiting();
    std::erase_if(state.waiting, [&](auto& row) {
      return revocations->isRevoked(row.shard, row.candidate);
    });
  }
  return state;
}

bool NodeControl::rotate(uint64_t epoch) {
  auto prior = peers.epoch();
  if (!peers.rotate(epoch)) return false;
  if (waits) {
    if (epoch) waits->beginLocalEpoch(epoch);
    else waits->expireLocalEpoch(prior);
  } else if (epoch && routes && routes->departure && routes->departure->recovered()) {
    // A cold route can refuse a damaged or exhausted chain before
    // selecting an owner. Observe that first listing even on a node
    // that has never attempted a takeover.
    waits = std::make_shared<ShardWaitTracker>(*routes->departure, epoch);
  }
  releaseOpenings();
  return true;
}

void NodeControl::ended(uint64_t epoch) {
  if (peers.ended(epoch)) {
    if (waits) waits->expireLocalEpoch(epoch);
    releaseOpenings();
  }
}

bool NodeGrant::canAcquire(const TermRecord& proposal) const {
  auto it = node->openings.find({shard.namespaceId, shard.number});
  return it == node->openings.end() || (!it->second->draining && it->second->winner == proposal);
}

bool NodeGrant::stopped(const TermRecord& proposal, Purpose purpose) const {
  auto it = node->openings.find({shard.namespaceId, shard.number});
  if (purpose == Purpose::PUBLISH) {
    auto end = node->ending.find({shard.namespaceId, shard.number});
    if (end != node->ending.end() && end->second.pending) return true;
  }
  if (it == node->openings.end()) return false;
  const auto& held = *it->second;
  return proposal.number < held.term ||
      (proposal.number == held.term && ((held.draining && purpose == Purpose::SERVE) || proposal != held.winner));
}

std::shared_ptr<NodePartners> NodePartners::bind(NodeGrant& grant, BucketMembers& members,
    NodeClaim claim, PartnerLinks& links) {
  return bind(grant, members, std::move(claim), links, nullptr, {});
}

const TermRecord& NodePartners::winner() const { return held->winner; }

std::shared_ptr<NodePartners> NodePartners::bind(NodeGrant& grant, BucketMembers& members,
    NodeClaim claim, PartnerLinks& links, LeavingIO* worker,
    std::function<void(const PartnerLinks::Refresh::Visit&)> streams) {
  auto it = grant.node->openings.find({grant.shard.namespaceId, grant.shard.number});
  KJ_REQUIRE(grant.live() && it != grant.node->openings.end() && claim.revocations == grant.node->revocations &&
      claim.fenced && (!worker || streams),
      "incomplete partner binding");
  auto held = it->second;
  auto refresh = links.bind(grant.record.shards,
      [held, retained = std::move(streams)](const PartnerLinks::Refresh::Visit& visit) {
    held->visit(visit);
    if (retained) retained(visit);
  });
  // Live grants start strictly after the recovered inventory. Returning
  // journals belong to acquisition, never to a new partner switch.
  if (!worker) {
    auto inventory = grant.retainedOwners();
    KJ_REQUIRE(bool(inventory), "missing owner inventory");
    for (auto& stream: inventory->streams) {
      if (placedOn(stream.evidence.database.object, grant.shard, grant.record.shards)) {
        KJ_REQUIRE(stream.evidence.term < held->term, "unsettled returning owner");
      }
    }
  }
  refresh.processPending = [held] {
    for (const auto& [_, pin]: held->writers)
      if (pin->opening && pin->opening->pending->load(std::memory_order_acquire)) return true;
    return false;
  };
  KJ_REQUIRE(held->winner.owner == grant.local && held->winner == refresh.open &&
      !held->draining && held->partners.expired(), "unrelated or duplicate partner binding");
  auto result = std::shared_ptr<NodePartners>(new NodePartners(grant, held, members,
      std::move(claim), links, worker, std::move(refresh)));
  held->partners = result;
  result->coverage.adopted(held->winner);
  links.monitor([weak = std::weak_ptr(result)](std::span<const Member> view) {
    if (auto current = weak.lock(); current && current->active()) current->coverage.membership(view);
  });
  return result;
}

NodePartners::NodePartners(NodeGrant& source, std::shared_ptr<OpenedShard> open,
    BucketMembers& members, NodeClaim claim, PartnerLinks& links, LeavingIO* worker,
    PartnerLinks::Refresh refresh)
    : grant(new NodeGrant(source.node, source.shard, source.local, source.objects,
          source.eligible, source.record)),
      held(std::move(open)), original(held->winner), members(members), claim(std::move(claim)),
      links(links), transition(worker, std::move(refresh), [this] { return !active(); },
          grant->node->peers.bucket().format, [this] {
        KJ_REQUIRE(active(), "partner stop after release");
        // Close new opens and in-flight writer grants before stopping
        // confirmations. Keep the lease and answered cuts for publication.
        held->stopOwners();
      }, [this](PartnerBlocker reason) { coverage.progress(original.number, reason); },
          [this] { return held->drainOwners(true); }),
      coverage(original.shard, grant->record.shards, original.owner,
          [this](const TermRecord& old) { return !active() || store().fenced(old); },
          [this](const TermRecord&) {
            auto terms = store();
            auto growth = transition.growth(terms);
            if (growth.state == PartnerGrowth::DRAINING) return PartnerBlocker::UPLOADING;
            if (growth.state == PartnerGrowth::INVALID_POLICY) return PartnerBlocker::POLICY;
            return PartnerBlocker::ELIGIBILITY;
          }) {}

bool NodePartners::switching() const {
  return (changing || held->draining || links.requiredStop() || links.growthImminent()) && active();
}

bool NodePartners::active() const {
  auto& owners = grant->node->openings;
  auto it = owners.find({original.shard.namespaceId, original.shard.number});
  return grant->live() && it != owners.end() && it->second == held && held->winner == original;
}

BucketTerms<ObjectStore, TermCodecs> NodePartners::store() {
  auto bound = members.bind(original.shard, transition.bind(claim.checks(held->proof)));
  bound.live = [this, check = std::move(bound.live)] {
    return active() && (!check || check());
  };
  if (pending) grant->bindLocator(bound, claim, pending->next, [this] { stepBack(); });
  return grant->terms(std::move(bound));
}

kj::Promise<void> NodePartners::refresh() {
  KJ_REQUIRE(active() && !refreshing, "obsolete or overlapping membership read");
  refreshing = true;
  KJ_DEFER(refreshing = false);
  auto complete = co_await members.read(original.shard);
  KJ_REQUIRE(active(), "membership arrived after release");
  grant->follow(links, std::move(complete));
  // After continued we may no longer be eligible to propose. In that
  // case no conditional PUT will report the competing winner.
  if (held->draining && held->mayHavePreserved && !changing) {
    auto terms = store();
    auto tip = co_await terms.tip(original.shard);
    if (active() && !tip.damaged && tip.term && tip.term->number > original.number &&
        (tip.end || !dispatch.sent || !pending || *tip.term != pending->next))
      stepBack();
  }
}

std::optional<PartnerShortfall> NodePartners::reportFor(const Database& db) const {
  if (!active()) return {};
  return coverage.reportFor(db);
}

std::optional<TermRecord> NodePartners::propose(std::string nonce, uint64_t now) {
  KJ_REQUIRE(active(), "obsolete partner proposal");
  if (!pending) pending = transition.propose(std::move(nonce), now);
  if (!pending) return {};
  claim.begin(pending->next);
  return pending->next;
}

void NodePartners::stepBack() {
  // Delayed evidence for an old attempt cannot revoke its successor.
  if (!active()) return;
  transition.displaced();
  if (active()) grant->release(held->term);
}

kj::Promise<void> NodeGrant::quiesceWriters(const TermRecord& term) {
  KJ_REQUIRE(live() && term.owner == local && term.shard == shard);
  return node->port.quiesceWriters(std::make_shared<const TermRecord>(term));
}

kj::Promise<Takeover> NodePartners::change() {
  KJ_REQUIRE(active() && !changing && pending.has_value(), "missing or overlapping partner proposal");
  changing = true;
  KJ_DEFER(changing = false);
  if (!held->draining && !held->writers.empty()) {
    co_await grant->quiesceWriters(original);
    KJ_REQUIRE(active(), "lost owner before partner change");
  }
  auto terms = store();
  terms.observeChange({original, pending->next, dispatch, [this] { stepBack(); }});
  co_await terms.replayChange();
  auto result = co_await transition.change(terms, *pending);
  if (result.status != Takeover::OPEN) {
    if (result.status == Takeover::NAMESPACE_GONE) stepBack();
    // Keep an uncertain send for exact replay. A stale selection
    // can be replaced only before dispatch while we still own
    // the shard. Never undo an existing drain to do so.
    if (!active()) {
      pending.reset();
    } else if (result.status == Takeover::UNCHANGED || result.status == Takeover::DRAINING) {
      // Membership or coverage changed before this proposal was sent.
      // Retire just the selection. A previous fence still owns its drain.
      KJ_REQUIRE(!dispatch.sent && held->draining == (result.status == Takeover::DRAINING),
          "inconsistent partner fence");
      pending.reset();
      coverage.progress(original.number, PartnerBlocker::ELIGIBILITY);
    } else if (!dispatch.sent && (result.status == Takeover::INELIGIBLE ||
        (result.status == Takeover::SUPERSEDED && !terms.fenced(pending->next)))) {
      pending.reset();
      coverage.progress(original.number, PartnerBlocker::MEMBERSHIP);
    }
    if (grant->node->waits) grant->node->waits->observeTakeover(original, result);
    co_return result;
  }
  auto& next = pending->next;
  Term term{next.number};
  auto authorized = [&] { return active() && held->draining && !terms.fenced(next); };
  auto install = [&] {
    // Same process and uninterrupted ownership. Invalidate old waiters
    // without clearing their cut or deletion choices. Old writer checks
    // still carry their original term.
    auto prior = held->term;
    held->cuts.partnersChanged(prior, term);
    held->pending.clear();
    held->routing.clear();
    held->failures = {};
    held->owners.clear();
    held->returningFrom.reset();
    held->partneredPredecessor.reset();
    held->winner = std::move(next);
    held->term = term;
    held->locatorReports.clear();
    held->proof = grant->node->revocations->hold(original.shard, term);
    held->draining = false;
    held->partners.reset();
    grant->node->dispatch.release(original.shard, prior);
    links.adopted(held->winner);
    grant->node->port.refreshDataPeers();
  };
  if (!authorized() || !co_await grant->adopt(term, claim.candidate, authorized, install))
    result.status = Takeover::SUPERSEDED;
  if (grant->node->waits) grant->node->waits->observeTakeover(original, result);
  co_return result;
}

void NodeGrant::rememberOpen(const TermRecord& proposal, std::optional<uint64_t> returningFrom,
    std::optional<Member> partneredPredecessor) {
  auto& held = node->openings[{shard.namespaceId, shard.number}];
  if (held) {
    KJ_REQUIRE(!held->draining && held->winner == proposal, "stale or competing OPEN");
    return;
  }
  held = std::make_shared<OpenedShard>(proposal, record);
  held->proof = node->revocations->hold(shard, held->term);
  held->restore = restore;
  held->returningFrom = returningFrom;
  held->partneredPredecessor = std::move(partneredPredecessor);
  node->port.refreshDataPeers();
}

kj::Promise<void> NodeGrant::scanAlarmHints(Term term) {
  if (record.kind != state::NamespaceRegistration::CLASS) co_return;
  auto held = node->openings.at({shard.namespaceId, shard.number});
  auto current = [&] {
    return live() && held->registration == record && held->term == term && held->winner.owner == local &&
        node->heldTerm(shard) == term;
  };
  if (!current()) co_return;
  HintAuthority authority(held->winner, node->revocations, current, {});
  auto hints = node->revocations->makeHintStore(objects, shard.namespaceId,
      state::formatOnlyBody(node->peers.bucket().format), current, record.shards);
  if (!co_await hints->latestForWake(shard, term, authority)) co_return;
  ColdAlarms scan(*hints, record, shard, term);
  auto schedule = [&](const std::string& ns, const std::string& id, uint32_t number,
                      uint64_t epoch, const std::string& tenant, uint64_t due) {
    node->alarms.adoptHint(ns, id, number, epoch, tenant, due);
  };
  while (current() && !(co_await scan.scan(authority, schedule))) {}
}

kj::Promise<void> NodeGrant::retireLocator(Term term, std::optional<AlarmLocator> old,
    RecordRemoval recordOnly) {
  if (term <= 1 || node->heldTerm(shard) != term) co_return;
  auto held = node->openings.at({shard.namespaceId, shard.number});
  auto current = [&] {
    return live() && held->registration == record && held->term == term && held->winner.owner == local &&
        node->heldTerm(shard) == term;
  };
  if (!current()) co_return;
  auto store = terms({});
  auto locators = makeLocatorStore(objects, current);
  if (!old) {
    old = termLocator(co_await store.record(shard, term - 1));
    if (!current() || !co_await locators->locatorPresent(*old)) co_return;
  }
  if (!current() || old->shard != shard || old->shardEpoch >= term) co_return;

  // OPEN and discovery can overlap. Reserve before the first proof
  // read and allow a retry after cancellation, failure or inconclusive proof.
  auto name = key(*old);
  bool reported = !recordOnly;
  if (recordOnly && !held->locatorReports.insert(name).second) co_return;
  KJ_DEFER(if (!reported && held->term == term) held->locatorReports.erase(name));
  if (recordOnly) {
    recordOnly = [&, report = std::move(recordOnly)](const std::string& candidate) {
      report(candidate);
      reported = true;
    };
  }
  HintAuthority authority(held->winner, node->revocations, current, {});
  auto hints = node->revocations->makeHintStore(objects, shard.namespaceId,
      state::formatOnlyBody(node->peers.bucket().format), current, record.shards);
  auto winner = [&](Shard id, Term number) -> kj::Promise<std::optional<TermOwner>> {
    auto tip = co_await store.tip(id);
    if (tip.damaged || tip.end || tip.term != held->winner || number != term) co_return std::nullopt;
    co_return TermOwner{local.nodeId, local.nodeEpoch};
  };
  auto open = [&](Shard, Term) { return currentOwner(held->winner); };
  std::vector<AlarmLocator> previous{*old};
  co_await retireObsoleteLocators(*locators, *hints, authority, shard, term, termLocator(held->winner),
      open, winner, std::move(previous), std::move(recordOnly));
}

void NodeGrant::release(Term term) {
  auto it = node->openings.find({shard.namespaceId, shard.number});
  if (it != node->openings.end() && it->second->term == term && it->second->winner.owner == local) {
    it->second->release(node->port);
    node->openings.erase(it);
    node->port.refreshDataPeers();
  }
  node->dispatch.release(shard, term);
}

ObjectSizeHooks NodeGrant::sizeHooks(const NodeImage& source, ObjectSizeHooks hooks, LocalSlot slot,
    uint32_t emptyPageSize) const {
  KJ_REQUIRE(live() && source.image && source.writerCurrent && source.writerCurrent() &&
      source.winner.owner == local && source.winner.shard == shard && slot && hooks.current &&
      hooks.local && hooks.install && hooks.coldVersion && hooks.update, "incomplete size binding");
  auto binding = node->openings.find({shard.namespaceId, shard.number});
  KJ_REQUIRE(binding != node->openings.end() && &binding->second->cuts == source.holder.get() &&
      binding->second->winner == source.winner, "foreign size inventory");
  auto grant = std::shared_ptr<NodeGrant>(new NodeGrant(node, shard, local, objects, eligible, record));
  auto object = source.image->history.database().object;
  Term term{source.winner.number};
  auto allowed = [grant, object, term, current = std::move(hooks.current), writer = source.writerCurrent] {
    return grant->live() && writer() && current(object, term, grant->registration().tenantId);
  };
  hooks.current = [grant, object, term, allowed](const Object& other, Term epoch, std::string_view tenant) {
    return other == object && epoch == term && tenant == grant->registration().tenantId && allowed();
  };
  hooks.facets = [grant, object, allowed](Object scope) -> kj::Promise<std::vector<Database>> {
    KJ_REQUIRE(scope == object && allowed(), "unrelated size inventory");
    FacetRegistry<ObjectStore> registry(grant->objects, object, grant->node->peers.bucket(), allowed);
    co_return co_await registry.unmarked();
  };
  hooks.cold = [grant, object, term, allowed, slot = std::move(slot), emptyPageSize](
      Database db, Term epoch) -> kj::Promise<DatabaseSize> {
    KJ_REQUIRE(db.object == object && epoch == term && allowed(), "unrelated cold database");
    co_return co_await grant->measureSize(std::move(db), term, slot, emptyPageSize, allowed);
  };
  return hooks;
}

// LOG serializes the facet tree. CONTROL verifies the same immutable
// registration against the installed parent before deciding the first cut.
// The process supplied only a name and a local slot.
kj::Promise<void> NodeGrant::openFacet(std::shared_ptr<const WriterOpening> parent, FacetRef handle) {
  auto held = node->openings.at({shard.namespaceId, shard.number});
  auto& db = parent->db();
  auto term = parent->term();
  auto current = [&] {
    auto it = held->writers.find({db.object.objectId, db.number});
    return live() && node->heldTerm(shard) == term && held->winner == parent->winner &&
        parent->owns() && !parent->admission.expired() && !parent->detached->load() &&
        parent->served->load() && record == parent->space && held->cuts.answeredCut(db) == parent->cut &&
        it != held->writers.end() && it->second->opening == parent && it->second->current();
  };
  KJ_REQUIRE(bool(handle) && handle->local && handle->term == term && handle->parent == parent->route().facet &&
      handle->database.object == db.object && handle->database.number > db.number &&
      handle->binding && handle->binding->parent == db.number &&
      record.kind == state::NamespaceRegistration::CLASS && current(), "inactive facet parent");
  if (auto route = held->routing.at({db.object.objectId, 0}).lock())
    route->opening.selecting(handle->database.number);
  KJ_REQUIRE(co_await currentOwner(held->winner) && current(), "expired facet owner");
  FacetRegistry<ObjectStore> registry(objects, db.object, node->peers.bucket(), current);
  auto number = co_await registry.resolve(*handle->binding, FacetAccess::LOOKUP);
  KJ_REQUIRE(number == handle->database && current(), "changed facet registration");
  auto target = std::make_shared<WriterDispatch>(parent->process);
  target->restore.clear();
  target->facet = std::move(handle);
  co_await held->installs.wrap(installProcess(*this, held, *number, term, std::move(target)));
  KJ_REQUIRE(current(), "lost facet parent during first open");
}

kj::Promise<DatabaseSize> NodeGrant::measureSibling(
    std::shared_ptr<const WriterOpening> root, Database db) {
  auto held = node->openings.at({shard.namespaceId, shard.number});
  auto allowed = [&] {
    auto it = held->writers.find({db.object.objectId, 0});
    return live() && !held->draining && held->winner == root->winner && record == root->space &&
        root->owns() && !root->admission.expired() && it != held->writers.end() &&
        it->second->opening == root && held->cuts.owns(db, root->term());
  };
  KJ_REQUIRE(bool(root) && db.number && !root->db().number && root->db().object == db.object && allowed(),
      "unrelated process size inventory");
  auto pin = held->writers.at({db.object.objectId, 0});
  auto cold = [&] { return !held->writers.contains({db.object.objectId, db.number}) && !needsLocalSize(db); };
  if (auto it = pin->cold.find(db.number); it != pin->cold.end() && cold()) {
    auto& [cut, size] = it->second;
    if (held->cuts.answeredCut(db) == cut && size.database == db && size.term == root->term())
      co_return size;
  }
  auto size = co_await measureSize(db, root->term(), [held](const Database& other) {
    return std::make_shared<FirstRoot>(held, other);
  }, 4096, allowed);
  auto cut = held->cuts.answeredCut(db);
  KJ_REQUIRE(allowed() && cold() && cut && cut->start == size.answeredCut, "changed cold sibling");
  pin->cold.insert_or_assign(db.number, std::make_pair(*cut, size));
  co_return size;
}

kj::Promise<DatabaseSize> NodeGrant::measureSize(Database db, Term term,
    LocalSlot slot, uint32_t emptyPageSize, std::function<bool()> allowed) {
  KJ_REQUIRE(!needsLocalSize(db) || (db.number && retainedOwners()), "missing local recovery size");
  std::optional<FacetName> facet;
  if (db.number) {
    // Resolve the exact parent/name pair again in the normal first-open
    // gate. A colliding name or an unconfirmed deletion cannot count as
    // an empty sibling.
    auto response = co_await objects.get(key(FacetKey{db, false}));
    KJ_REQUIRE(allowed() && response.status == 200, "missing cold facet registration");
    facet = decodeFacet(response.bytes, node->peers.bucket().format);
    KJ_REQUIRE(facet.has_value() && facet->parent < db.number, "invalid cold facet binding");
  }
  auto local = slot(db);
  KJ_REQUIRE(bool(local) && allowed(), "missing local slot for cold database");
  NodeOpen request{db, term, emptyPageSize, std::move(local), std::move(facet), {}};
  auto measured = co_await measureDatabase(std::move(request));
  KJ_REQUIRE(allowed() && measured.cut.term <= term, "expired cold inventory");
  // An unselected sibling can still owe records from before restart.
  // Never charge a bucket measurement while that local debt exists.
  KJ_REQUIRE(!needsLocalSize(db), "missing local recovery size");
  DatabaseSize size{db, term, measured.cut.start, measured.position.through,
      measured.position.through ? measured.pageSize : emptyPageSize, measured.pageCount,
      uint64_t(measured.pageSize) * measured.pageCount};
  KJ_REQUIRE(size.charge().has_value(), "unverified cold database size");
  co_return size;
}

kj::Promise<void> NodeGrant::openDatabase(NodeOpen request) {
  KJ_REQUIRE(bool(request.prepare), "missing local installation");
  return joinOpening(std::move(request)).ignoreResult();
}

kj::Promise<void> NodeGrant::writerAttached(Database db, Term term) {
  auto held = node->openings.at({shard.namespaceId, shard.number});
  OpeningKey key{db.object.objectId, db.number};
  auto pin = held->writers.at(key);
  auto current = [&] {
    return live() && held->cuts.owns(db, term) && !held->draining && pin->admission &&
        pin->opening->owns() && pin->served->load() && pin->slot->openAndLeased(term);
  };
  KJ_REQUIRE(current());
  co_await node->port.writerAttached(pin->opening);
  KJ_REQUIRE(current());
}

kj::Promise<uint64_t> NodeGrant::drainWriter(Database db, Term term,
    std::shared_ptr<const WriterOpening> expected) {
  auto held = node->openings.at({shard.namespaceId, shard.number});
  OpeningKey key{db.object.objectId, db.number};
  KJ_REQUIRE(live() && held->winner.owner == local && held->cuts.owns(db, term) && !held->draining);
  auto pin = held->writers.at(key);
  KJ_REQUIRE(!expected || (db.number && pin->opening == expected &&
      expected->detached->load(std::memory_order_acquire)), "facet writer changed before drain");
  auto result = co_await pin->finish();
  KJ_REQUIRE(live() && held->cuts.owns(db, term) && !held->draining && held->writers.at(key) == pin);
  held->writers.erase(key);
  co_return result;
}

kj::Promise<OpenedDatabase> NodeGrant::measureDatabase(NodeOpen request) {
  KJ_REQUIRE(!request.prepare && !request.peer && !request.process, "cold measurement cannot install an owner");
  return joinOpening(std::move(request));
}

kj::Promise<OpenedDatabase> NodeGrant::joinOpening(NodeOpen request) {
  auto it = node->openings.find({shard.namespaceId, shard.number});
  KJ_REQUIRE(live() && it != node->openings.end() && request.slot &&
      bool(request.db.number) == request.facet.has_value(), "missing OPEN or database binding");
  auto held = it->second;
  KJ_REQUIRE(!held->draining && held->winner.owner == local && held->cuts.owns(request.db, request.term) &&
      request.slot->openAndLeased(request.term), "foreign or expired opening");
  OpeningKey key{request.db.object.objectId, request.db.number};
  KJ_REQUIRE(!held->owners.contains(key) &&
      (!held->writers.contains(key) || held->pending.contains(key)),
      "owner requires eviction or recovery before reopen");
  auto& pending = held->pending[key];
  auto opening = pending.lock();
  if (!opening) {
    // A second grant may outlive this caller. Keep the original eligibility
    // predicate and registration until all joined callers have left.
    auto copy = std::unique_ptr<NodeGrant>(new NodeGrant(node, shard, local, objects, eligible, record));
    copy->restore = restore;
    opening = std::make_shared<JoinedOpen>(JoinedOpen{request.slot.get(), request.facet, request.emptyPageSize,
        bool(request.prepare), request.process, copy->recover(held, std::move(request)).attach(std::move(copy)).fork()});
    pending = opening;
  } else {
    KJ_REQUIRE(opening->slot == request.slot.get() && opening->facet == request.facet &&
        opening->pageSize == request.emptyPageSize &&
        (!request.prepare || !opening->serving || opening->process == request.process),
        "conflicting local opening");
  }
  KJ_DEFER({
    auto pos = held->pending.find(key);
    if (pos != held->pending.end() && opening.use_count() == 1 && pos->second.lock() == opening)
      held->pending.erase(pos);
  });
  auto result = co_await opening->work.addBranch();
  if (!opening->serving && request.prepare) {
    // A read-only walk has established the cut, but cannot install an
    // image. Retire just that walk, then start or join the serving pass.
    auto pos = held->pending.find(key);
    if (pos != held->pending.end() && pos->second.lock() == opening) held->pending.erase(pos);
    co_return co_await joinOpening(std::move(request));
  }
  co_return result;
}

kj::Promise<OpenedDatabase> NodeGrant::recover(std::shared_ptr<OpenedShard> held, NodeOpen request) {
  const auto& db = request.db;
  auto term = request.term;
  auto alive = [&] {
    return live() && !held->draining && held->cuts.owns(db, term) && request.slot->openAndLeased(term);
  };
  auto termsStore = terms({.live = alive});
  if (restore) {
    KJ_REQUIRE(!request.prepare && !request.process && !request.facet && !db.number &&
        held->restore && restore->seed == held->restore->seed &&
        db.object.objectId == state::databaseRootId(record.namespaceId), "invalid restore measurement");
  }
  std::optional<catalog::NamespaceOwner> owner;
  auto admitted = [&] {
    if (restore) return alive() && held->restore && node->heldTerm(shard) == term;
    return alive() && owner && owner->registration == record &&
        node->dispatch.alarm(*owner, shard, term, db.object, record.tenantId);
  };
  auto latest = [&](Term expected) -> kj::Promise<bool> {
    if (expected != term || !alive() || !co_await currentOwner(held->winner)) co_return false;
    if (restore) co_return co_await restore->confirm() && admitted();
    auto resolved = co_await node->dispatch.resolve(shard.namespaceId);
    auto current = std::get_if<catalog::NamespaceOwner>(&resolved);
    if (!current) co_return false;
    owner = std::move(*current);
    co_return admitted();
  };
  auto marker = [&]() -> kj::Promise<void> {
    co_await termsStore.checkMarker();
    KJ_REQUIRE(co_await latest(term), "inactive first open");
    if (request.facet) {
      FacetRegistry<ObjectStore> registry(objects, db.object, node->peers.bucket(), admitted);
      auto found = co_await registry.resolve(*request.facet, FacetAccess::LOOKUP);
      KJ_REQUIRE(found == db && admitted(), "changed facet binding");
    }
  };
  const bool observed = bool(request.observe);
  OpenBoundary boundary(db, term, held->cuts, *request.slot, marker, std::move(request.observe));
  co_await boundary.emit({"first-open"});
  co_await marker();
  // Root accounting can reach a retained facet before its first SELECT.
  // Verify a private image for that sibling without installing a writer.
  const bool recoverEarlier = (request.process || (!request.prepare && request.facet)) && needsLocalSize(db);
  auto attempt = std::make_shared<const Database>(db);
  OpeningImage privateImage(*request.slot, held->cuts, {db, term, local, node->peers.ticket(local), attempt},
      request.emptyPageSize, !request.prepare && !recoverEarlier, admitted,
      [&](std::shared_ptr<const ReplayJob> job) { return node->port.stageDatabase(std::move(job)); },
      std::move(request.reopen));
  std::vector<ReplayedFile> replay;
  RetainedListing listing;
  std::weak_ptr<RootRoute> route;
  if (request.process) {
    auto it = held->routing.find({db.object.objectId, 0});
    if (it != held->routing.end()) route = it->second;
  }
  OpenInputs inputs{{node->recovery.scratch, record.tenantId},
    [&](FileKey file, ListedObject item, const ltx::Codec& codec, ltx::Page page) {
      if (auto active = route.lock()) active->opening.readingFile();
      auto selected = file.file;
      auto read = privateImage.read(node->recovery.io, std::move(file), std::move(item), codec, std::move(page));
      if (!recoverEarlier) return read;
      return read.then([&replay, selected](std::optional<ltx::Metadata> result) {
        if (result) replay.push_back({selected, {result->header.pageSize, result->header.pageCount,
            result->trailer.postChecksum}});
        return result;
      });
    }
  };
  if (recoverEarlier) {
    auto inventory = retainedOwners();
    KJ_REQUIRE(bool(inventory), "missing owner inventory");
    for (auto index: node->pendingSizes.at(databasePrefix(db))) {
      auto& stream = inventory->streams.at(index);
      auto& saved = stream.evidence;
      KJ_REQUIRE(saved.database == db && stream.shard == shard.number, "different startup stream");
      listing.streams.emplace(saved.term, RetainedListing::Stream{
          std::max(saved.published, stream.trimmed), saved.exposed});
    }
    inputs.listed = [&](const ObjectListingPage& page, bool first) {
      if (first) replay.clear();
      listing.add(db, page, first);
    };
    listing.read = [&](FileKey file, ListedObject item) -> kj::Promise<std::optional<ltx::Metadata>> {
      // Read the pinned original on the replay worker without staging
      // any of its pages into the selected database.
      ReplayJob proof{db, term, local, node->peers.ticket(local), attempt};
      RunReplay run = [&](auto work) { return node->port.stageDatabase(std::move(work)); };
      co_return co_await streamSelected(node->recovery.io, proof, std::move(file), std::move(item),
          true, [&](uint32_t, std::string_view) { KJ_REQUIRE(admitted()); }, run);
    };
  }
  inputs.planned = [route](size_t files) {
    if (auto active = route.lock()) active->opening.planned(files);
  };
  if (observed) {
    inputs.cut = [&](FileKey file, bool after) {
      return boundary.emit({after ? "cut-after" : "cut-before", key(file), {}, 0, 0, file.file.start});
    };
  }
  BucketOpenStore<ObjectStore> store(objects, privateImage, db, term, node->peers.bucket(), latest,
      held->cuts, std::move(inputs));
  // Only this live holder can supply an earlier cut. A new acquisition
  // has an empty table and cannot reuse a previous process's decision.
  if (!request.prepare && !recoverEarlier) {
    auto measured = co_await data::measureDatabase(store, privateImage, db, term,
        Handoff::SAME_PROCESS, bucketReadRules(), ltx::codec());
    KJ_REQUIRE(admitted() && held->cuts.answeredCut(db) == measured.cut, "lost cold measurement");
    co_return measured;
  }
  auto handoff = Handoff::SAME_PROCESS;
  if (held->returningFrom && !held->cuts.answeredCut(db) && !needsLocalSize(db)) {
    auto prior = co_await termsStore.record(shard, *held->returningFrom);
    KJ_REQUIRE(prior.owner.nodeId == local.nodeId && prior.owner.nodeEpoch < local.nodeEpoch &&
        prior.number + 1 == held->winner.number);
    co_await privateImage.restore({node->peers.bucket(), prior.owner, prior.number});
    handoff = Handoff::PROCESS_RESTART;
  } else if (held->partneredPredecessor && request.process && !db.number && !restore &&
      !recoverEarlier && !held->cuts.answeredCut(db) && !held->cuts.pendingCut(db, term)) {
    // Only a fresh process root may consult the predecessor's receipts.
    // The normal listing, cut and selected endpoint checks still apply.
    co_await privateImage.restore({node->peers.bucket(), *held->partneredPredecessor,
        held->winner.number - 1});
    handoff = Handoff::PROCESS_RESTART;
  }
  std::optional<LocalPosition> reused;
  if (auto active = route.lock(); active && request.facet && !recoverEarlier) {
    auto entry = active->reusable.extract(db.number);
    if (!entry.empty()) {
      auto& pin = *entry.mapped();
      auto& prior = *pin.opening;
      auto check = pin.slot->recorded();
      if (check && pin.result == prior.image->history.plan().through && prior.db() == db &&
          prior.winner == held->winner && prior.space == record && held->cuts.answeredCut(db) == prior.cut &&
          prior.route() == request.process->route(db, term) && prior.owner.expired() && prior.detached->load()) {
        reused = check->position;
        privateImage.reuse(prior.image, std::move(*check), prior.listing);
      }
    }
  }
  LocalPosition position;
  if (reused) {
    position = *reused;
  } else {
    position = co_await data::openDatabase(store, privateImage, db, term, handoff,
        bucketReadRules(), ltx::codec(), [&](auto logs, const ReadPlan& plan) {
      privateImage.install(logs, plan);
    });
  }
  auto staged = privateImage.result(position);
  auto cut = held->cuts.answeredCut(db);
  KJ_REQUIRE(cut.has_value() && admitted(), "missing opening cut");
  if (recoverEarlier) {
    // finish can publish an old owner's log through a partner. Reconcile
    // the original publications before using the new size.
    auto inventory = retainedOwners();
    KJ_REQUIRE(bool(inventory) && !staged->physical && co_await latest(term), "expired owner inventory");
    auto prefix = databasePrefix(db);
    auto pending = node->pendingSizes.at(prefix);
    for (auto index: pending) {
      auto& stream = inventory->streams.at(index);
      KJ_REQUIRE(stream.shard == shard.number, "different startup shard");
      co_await settleReplayedOwner(stream, term, held->cuts, staged->history, replay, *node->uploads,
          [&, prior = stream.evidence.term](OwnerAction action) {
        return node->port.ownerFiles(std::make_shared<const OwnerFileJob>(OwnerFileJob{
            local, node->peers.ticket(local), record, db, prior, shard.number, std::move(action)}));
      }, admitted, &listing);
    }
    KJ_REQUIRE(!pending.empty() && inventory == retainedOwners() && co_await latest(term), "missing earlier owner");
    node->pendingSizes.erase(prefix);
  }
  auto& last = staged->history.boundary();
  OpenedDatabase result{position, *cut, last ? last->pageSize : 0, last ? last->pageCount : 0};
  if (!request.prepare) co_return result;
  auto served = std::make_shared<bool>(false);
  auto attachment = std::make_shared<Attachment>();
  auto heldSlot = [served, attachment, weak = std::weak_ptr(node), grant = std::weak_ptr(held),
      slot = std::weak_ptr(request.slot), local = local, eligible = eligible, db, term](bool admitting) {
    auto control = weak.lock();
    auto open = grant.lock();
    auto active = slot.lock();
    return *served && control && open && (!admitting || (!open->draining && attachment->accepts())) && active &&
        control->peers.ready(local) && eligible() &&
        open->cuts.owns(db, term) && active->openAndLeased(term);
  };
  auto current = [heldSlot, weak = std::weak_ptr(node), selected = *owner, shard = shard, db, term](bool admitting) {
    auto control = weak.lock();
    return control && heldSlot(admitting) &&
        control->dispatch.alarm(selected, shard, term, db.object, selected.registration.tenantId);
  };
  NodeImage image{staged, std::shared_ptr<ShardOpenings>(held, &held->cuts), *cut, held->winner,
      node->peers.bucket(), [current] { return current(true); }, [current] { return current(false); }};
  image.facet = request.facet;
  image.checksumAt = [attachment](uint64_t through) {
    auto owner = attachment->stream.lock();
    KJ_REQUIRE(bool(owner));
    return owner->checksumAt(through);
  };
  image.recordCursor = [node = node, attachment, delivered = image.delivered, current = image.writerCurrent,
      db, term, local = local, ticket = node->peers.ticket(local)](WalCursor cursor) {
    ReplayJob job{db, term, local, ticket, {}};
    job.position = CachedPosition{node->peers.bucket(), local, term};
    return recordWal(attachment, delivered, current, std::move(job),
        [node](auto work) { return node->port.stageDatabase(std::move(work)); }, std::move(cursor));
  };
  OpeningKey key{db.object.objectId, db.number};
  image.ownsWriter = [attachment](SizeHistory& history, OwnerLog& log) {
    auto stream = attachment->stream.lock();
    return stream && &stream->sizes() == &history && &stream->owner() == &log;
  };
  image.evictOwner = [held, key, attachment, served] {
    return OpenedShard::evict(held, key, attachment->stream.lock(), served);
  };
  SubmitOwnerFile submit = [node = node, local = local, space = record, db, term, shard = shard.number,
      ticket = node->peers.ticket(local)](OwnerAction action) {
    return node->port.ownerFiles(std::make_shared<const OwnerFileJob>(OwnerFileJob{
        local, ticket, space, db, term, shard, std::move(action)}));
  };
  WriteOwnerFile files = [submit](OwnerAction action) {
    return submit(std::move(action)).ignoreResult();
  };
  image.reconcileFlush = [submit, attachment, held, current, key](FlushCheck check, SuffixRecovery& recovery) {
    auto stopped = [attachment, held, current, key] {
      auto found = held->owners.find(key);
      return current(false) && attachment->stream.expired() && found != held->owners.end() &&
          !found->second.owner_before(attachment->stream) && !attachment->stream.owner_before(found->second);
    };
    return reconcileOwnerFlush(attachment->budget, std::move(check), recovery, submit, std::move(stopped));
  };
  image.attachOwner = [access = std::shared_ptr<NodeGrant>(
      new NodeGrant(node, shard, local, objects, eligible, record)),
      capture = std::weak_ptr(privateImage.window()), db, files, attachment, current, served, slot = std::weak_ptr(request.slot),
      staged, held, term, facet = request.facet, peer = std::move(request.peer)](
          std::shared_ptr<OwnerIO> io, std::shared_ptr<NodeUploadBudget> budget, PendingLimits limits,
          UploadPolicy policy, PublicationHooks hooks) {
    auto opening = capture.lock();
    auto local = slot.lock();
    KJ_REQUIRE(attachment->preparing && !attachment->attempted && !*served && opening &&
        access->live() && local && io && budget && budget == access->uploadBudget() &&
        !held->draining && held->cuts.owns(db, term),
        "obsolete or duplicate owner attachment");
    attachment->attempted = true;
    // A partner change stops confirmations synchronously. Keep the old
    // owner's publication authority until its uploads have settled.
    auto authorized = [current] { return current(false); };
    hooks.tenantId = access->registration().tenantId;
    // The first post-recovery log begins after the verified image.
    // Its file may have been written by an earlier term. Bind its size
    // and checksum to this opening without borrowing an old live log.
    auto& base = staged->recovered.database;
    if (base.through) {
      PublicationPoint inherited{{db, term, base.through, base.pageSize, base.pageCount}, base.checksum};
      hooks.point = [inherited, point = std::move(hooks.point)](uint64_t number) {
        if (number == inherited.image.through) return inherited;
        KJ_REQUIRE(bool(point), "missing live publication position");
        return point(number);
      };
    }
    hooks.latest = [access, held, term, authorized](Term target) -> kj::Promise<bool> {
      if (target != term || !authorized()) co_return false;
      co_return co_await access->currentOwner(held->winner, Purpose::PUBLISH) && authorized();
    };
    auto storage = std::make_shared<OwnerStorage>(OwnerStorage{std::move(local), std::move(io),
        std::move(budget), nullptr});
    std::shared_ptr<OwnerDelivery> outbound;
    if (!held->winner.partners.empty()) {
      auto resolve = peer;
      if (access->node->lookup) {
        resolve = [node = access->node](const std::string& id) { return node->port.dataPeer(id); };
      }
      outbound = std::make_shared<OwnerDelivery>(db, held->winner, access->node->peers.bucket(),
          OwnerDelivery::Hooks{std::move(resolve), current,
        [node = access->node](std::shared_ptr<const OwnerTransfer> request) {
          return node->port.transfer(std::move(request));
        },
        [attachment](std::string name, TransferReply::Kind kind, rpc::Position::Reader pos) {
          auto stream = attachment->stream.lock();
          KJ_REQUIRE(bool(stream) && stream->accepting(), "retired owner stream");
          if (kind == TransferReply::CONFIRMED) stream->owner().confirm(std::move(name), pos);
          else if (kind == TransferReply::RESUME) stream->owner().resume(std::move(name), pos);
        },
        [disk = storage->disk] {
          // Use the same retry cadence as OwnerLog's registration timer.
          auto now = disk->monotonicMs();
          KJ_REQUIRE(now < UINT64_MAX);
          return disk->waitUntil(now + std::min<uint64_t>(1000, UINT64_MAX - now));
        }
      });
    }
    storage->stream = std::make_unique<OwnerStream>(staged->history, held->winner, facet, held->cuts,
        access->objects, access->node->peers.bucket(), *storage->disk, *storage->budget, limits, policy,
        std::move(hooks), staged->recovered, *opening, std::move(authorized), files,
        std::move(outbound));
    auto result = std::shared_ptr<OwnerStream>(storage, storage->stream.get());
    attachment->budget = storage->budget;
    attachment->stream = result;
    return result;
  };
  if (request.process) {
    auto& handle = request.process->facet;
    KJ_REQUIRE((handle ? handle->database == db && handle->term == term && handle->binding == request.facet
                       : !request.facet) &&
        !request.peer && (held->winner.partners.empty() || node->lookup) && !staged->physical &&
        node->revocations && !needsLocalSize(db), "process requires a settled database selection");
    // CONTROL installs the selected image. No callback in this view
    // may attach a second stream or bind a writer on the wrong loop.
    image.attachOwner = {};
    image.writerCurrent = [] { return false; };
    image.recordCursor = {};
  }
  {
    KJ_DEFER(attachment->preparing = false);
    co_await request.prepare(std::move(image), *privateImage.window());
  }
  KJ_REQUIRE(admitted(), "lost database while preparing local storage");
  auto ownerStream = attachment->stream.lock();
  KJ_REQUIRE(!attachment->attempted || ownerStream, "incomplete owner preparation");
  if (ownerStream || request.process) {
    OwnerBase base{*cut, staged};
    co_await files(std::move(base));
    KJ_REQUIRE(admitted(), "owner expired while preparing the journal");
    co_await privateImage.persist(node->peers.bucket());
  }
  std::shared_ptr<ProcessPin> pin;
  KJ_DEFER(if (pin && !pin->served->load()) {
    pin->admission.reset();
    pin->owner.reset();
    if (pin->opening) node->port.forgetWriter(pin->opening);
    auto it = held->writers.find(key);
    if (it != held->writers.end() && it->second == pin) held->writers.erase(it);
  });
  if (request.process) {
    pin = std::make_shared<ProcessPin>();
    if (db.number) {
      // An unsuccessful replay has no writer and leaves the verified
      // size intact. Invalidate before installing any numbered writer.
      held->writers.at({db.object.objectId, 0})->cold.erase(db.number);
    } else if (auto active = route.lock()) {
      pin->cold = std::move(active->cold);
    }
    pin->slot = request.slot;
    pin->current = [heldSlot] { return heldSlot(true); };
    auto window = privateImage.window();
    pin->opening = std::make_shared<const WriterOpening>(WriterOpening{
        {node->peers.bucket(), local, node->peers.ticket(local)}, record, held->winner, *cut, staged,
        {window->begin(), window->end()}, *request.process, node->revocations, node->uploads,
        pin->owner, pin->admission, pin->served, node->quotas->bind(owner->tenant, record.tenantId)});
    pin->drain = [&port = node->port, input = pin->opening](bool continuing) {
      return port.drainWriter(input, continuing);
    };
    pin->forget = [&port = node->port, input = pin->opening] { port.forgetWriter(input); };
    KJ_REQUIRE(held->writers.emplace(key, pin).second, "duplicate process writer");
    co_await node->port.installWriter(pin->opening);
    KJ_REQUIRE(admitted() && pin->admission, "writer expired while preparing its account");
  }
  co_await boundary.serve(store, staged->history, admitted, [&] { privateImage.publish(); });
  KJ_REQUIRE(admitted(), "lost authority while serving");
  if (ownerStream) {
    KJ_REQUIRE(held->owners.emplace(key, ownerStream).second, "duplicate live owner");
  }
  if (pin) pin->served->store(true, std::memory_order_release);
  *served = true;
  co_return result;
}

}  // namespace coworkerd::data

namespace coworkerd {

bool DurableLogPort::socketFrameCurrent(const DurableLog::ObjectIdentity& object, const std::string& process,
    uint64_t generation, uint64_t verifiedTerm) const {
  if (!writerChannels || !dataControl || !verifiedTerm || verifiedTerm != object.shardEpoch ||
      dataControl->shards.heldHomeTerm(object.namespaceId, object.shard, object.dataEpoch, object.dataEpoch)
          != verifiedTerm) return false;
  auto& held = *dataControl->openings.at({object.namespaceId, object.shard});
  if (auto partners = held.partners.lock(); partners && partners->switching()) return false;
  auto it = held.writers.find({object.objectId, 0});
  if (it == held.writers.end()) return false;
  auto& pin = *it->second;
  auto& input = *pin.opening;
  return input.term() == verifiedTerm && pin.current() && pin.admission && pin.served->load() &&
      !input.detached->load() && input.space.tenantId == object.tenant && input.process.processId == process &&
      input.process.generation == generation && input.process.dataEpoch == object.dataEpoch;
}

kj::Promise<uint64_t> DurableLogPort::resumeSocket(DurableLog::ObjectIdentity object, std::string process,
    uint64_t generation, std::string definition) {
  if (!writerChannels || !dataControl) co_return 0;
  auto route = co_await dataControl->shards.acceptHome(object.namespaceId, object.shard, object.dataEpoch);
  if (route.kind != ShardRoute::Kind::LOCAL) co_return 0;
  object.shardEpoch = route.epoch;
  // Do the normal verified install, including pending facets, even if
  // this socket is the only source of events. Never hold up a drain on
  // a slow client. The caller checks the live pin again before sending.
  auto place = co_await reserveObject(object, route.nodeEpoch, std::move(process), generation, std::move(definition));
  co_return place.ready ? route.epoch : 0;
}

uint32_t DurableLogPort::socketFacetDatabase(const DurableLog::ObjectIdentity& object, uint64_t nodeEpoch,
    const std::string& process, uint64_t generation, uint32_t slot) const {
  if (!slot || !writerChannels) return slot;
  data::Shard shard{object.namespaceId, object.shard};
  KJ_REQUIRE(object.shardEpoch && dataControl->heldTerm(shard) == object.shardEpoch, "expired socket shard");
  auto& writers = dataControl->openings.at({object.namespaceId, object.shard})->writers;
  for (auto it = writers.lower_bound({object.objectId, 1});
       it != writers.end() && it->first.first == object.objectId; ++it) {
    auto& input = *it->second->opening;
    auto number = input.process.socketFacet(process, generation, slot);
    if (!number) continue;
    KJ_REQUIRE(*number == it->first.second && input.process.dataEpoch == object.dataEpoch &&
        input.start.local.nodeEpoch == nodeEpoch && input.space.tenantId == object.tenant &&
        input.winner.number == object.shardEpoch && input.owns() && !input.admission.expired() &&
        input.served->load(std::memory_order_acquire) && !input.detached->load(std::memory_order_acquire),
        "expired socket facet");
    return *number;
  }
  KJ_FAIL_REQUIRE("unregistered socket facet");
}

}  // namespace coworkerd
