#include "writer-host.h"
#ifdef COWORKERD_DURABLE_CHANNEL_TEST
#include "test-node-port.h"
#endif
#include "serving-opens.h"
#include "data-state.h"
#include "facet-registry-owner.h"
#include "object-hints.h"
#include "object-size-account.h"
#include "node-grant.h"
#include "locator-recovery.h"
#include "local-partner.h"
#include "upload-test-policy.h"
#include "shard-state.h"
#include "../alarm-schedule.h"
#include "../disk-full.h"
#include "../catalog/bucket-source.h"
#include "../durable-log-port.h"
#include "../durable-shards.h"
#include "../root-objects.h"
#include "json.h"
#include "support.h"

#include <set>

namespace coworkerd::data {

bool WriterOpening::owns() const {
  // During a partner change drainOwners() resets the pin's owner.
  // Its expiry keeps this writer fenced after the prior term leaves
  // the registry and isRevoked() starts returning false again.
  return start.current() && !owner.expired() && !revocations->isRevoked(winner.shard, term());
}

std::optional<uint32_t> WriterDispatch::socketFacet(const std::string& process, uint64_t gen, uint32_t slot) const {
  if (!facet || !slot || facet->local != slot || generation != gen || processId != process) return {};
  return facet->database.number;
}

WriterRoute WriterDispatch::route(const Database& db, Term term) const {
  KJ_REQUIRE(dataEpoch && bool(db.number) == bool(facet), "missing or misplaced facet handle");
  auto ref = makeRootStorageRef(db.object.namespaceId, db.object.objectId, dataEpoch);
  WriterRoute result{durableHostName(ref.namespaceId, ref.objectId, dataEpoch), ref.uniqueKey, ref.storageId};
  if (facet) {
    KJ_REQUIRE(facet->database == db && facet->term == term && facet->local && facet->parent != facet->local &&
        facet->binding && facet->binding->parent < db.number && bool(facet->parent) == bool(facet->binding->parent),
        "foreign facet dispatch");
    result.facet = facet->local;
    result.parent = facet->parent;
    result.name = facet->binding->name;
  }
  return result;
}

WriterRoute WriterOpening::route() const {
  return process.route(db(), term());
}

// Replace files before first admission or after the exact idle CLOSE.
// Even read-only SQLite use can leave a file behind on an empty selection.
// The source is O8's private verified image. No name from the channel
// participates in directory or filename selection.
void WriterOpening::installImage(const std::filesystem::path& stack,
    const std::weak_ptr<const IdleClose>& idle, const std::function<bool()>& held) const {
  auto live = [&] {
    KJ_REQUIRE(held() && owns() && !admission.expired() && !detached->load(), "expired database installation");
    if (served->load()) {
      auto receipt = idle.lock();
      KJ_REQUIRE(bool(receipt) && receipt->image == image && receipt->empty,
          "no matching idle close");
    }
  };
  live();
  auto target = route();
  KJ_REQUIRE(isObjectStorageDirectory(target.uniqueKey));
  auto fs = kj::newDiskFilesystem();
  auto path = fs->getCurrentPath().evalNative(stack.string().c_str());
  auto root = fs->getRoot().openSubdir(path, kj::WriteMode::MODIFY);
  auto mode = kj::WriteMode::CREATE | kj::WriteMode::MODIFY;
  auto objects = root->openSubdir(kj::Path({"do"}), mode);
  auto folder = objects->openSubdir(kj::Path({target.uniqueKey.c_str()}), mode);
  auto ref = makeRootStorageRef(db().object.namespaceId, db().object.objectId, process.dataEpoch);
  auto file = [&](const char* suffix) {
    auto name = ref.databasePath({}, target.facet, suffix).filename().string();
    return kj::Path({name.c_str()});
  };
  // The process lays the pending marker before it proposes a commit and
  // removes it once the WAL is written. After its end the marker says no
  // more than the WAL does: what is not in the owner's log did not happen.
  auto discardTail = [&] {
    live();
    for (auto suffix: {"-wal", "-shm", "-journal", "-wal-pending"}) folder->tryRemove(file(suffix));
  };
  auto& base = image->recovered.database;
  if (base.pageCount && !served->load()) {
    auto source = image->reader();
    uint64_t size = uint64_t(base.pageSize) * base.pageCount;
    KJ_REQUIRE(source->stat().size == size);
    auto replacement = folder->replaceFile(file(""), mode);
    auto buffer = kj::heapArray<kj::byte>(256u << 10);
    for (uint64_t offset = 0; offset < size;) {
      live();
      auto part = buffer.first(std::min<uint64_t>(buffer.size(), size - offset));
      KJ_REQUIRE(source->read(offset, part) == part.size(), "short verified database");
      replacement->get().write(offset, part);
      offset += part.size();
    }
    replacement->get().sync();
    discardTail();
    replacement->commit();
  } else {
    discardTail();
    folder->tryRemove(file(""));
  }
  folder->sync();
  live();
}

struct WriterHost::Process {
  uint64_t generation;
  size_t requests = 0;
  bool draining = false, asked = false, ending = false;
  kj::PromiseFulfillerPair<void> done = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> drained = kj::mv(done.promise).fork();
  std::shared_ptr<ProcessWriters> connection;
  kj::Own<kj::AsyncIoStream> socket;
  kj::ForkedPromise<void> reader{nullptr};
  bool waitingForClaims = false;

  Process(uint64_t generation, uint32_t pid, kj::Own<kj::AsyncIoStream> socket)
      : generation(generation), connection(std::make_shared<ProcessWriters>(pid, generation)),
        socket(kj::mv(socket)) {}

  void signal() {
    if (done.fulfiller->isWaiting()) done.fulfiller->fulfill();
  }
  void check() {
    if (draining && !requests && !waitingForClaims && !ending && !std::exchange(asked, true)) {
      connection->drain([this] { signal(); });
    }
  }
};

// State tied to the physical SQLite open, independent of its term ledger.
struct WriterHome {
  // The relay token cannot keep a dead process alive. Socket control
  // alone accesses the transition record, which belongs to this OPEN.
  std::shared_ptr<const uint8_t> relays = std::make_shared<const uint8_t>();
  std::shared_ptr<DurableLog::SocketTransitions> sockets;
  // Database numbers are allocated parent before child.
  std::map<uint32_t, FacetRef> pendingFacets;
  std::shared_ptr<ConfirmedAlarm> alarm;
  ObjectHints hints;
};

struct WriterHost::Writer final: OwnerIO {
  WriterHost& host;
  Opening opening;
  std::shared_ptr<ShardOpenings> cuts;
  kj::Own<kj::ReadableFile> preimage;
  std::shared_ptr<OwnerStream> stream;
  // Child streams borrow their root's inventory and callbacks. A parent
  // can leave the dispatch map before the last child finishes draining.
  std::shared_ptr<Writer> parent;
  std::shared_ptr<ObjectSize> sizes;
  std::unique_ptr<FacetTree<ObjectStore>> tree;  // Root only, on LOG.
  bool selecting = false;
  std::unique_ptr<OwnerWrites> writes;
  kj::PromiseFulfillerPair<void> handshake = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> attached = kj::mv(handshake.promise).fork();
  std::weak_ptr<Process> child;
  std::optional<std::string> definition;
  std::optional<kj::TimePoint> definitionDeadline;
  kj::Promise<void> definitionDrain = nullptr;
  std::shared_ptr<Holds> holds = std::make_shared<Holds>();
  bool closing = false;
  std::shared_ptr<WriterHome> home = std::make_shared<WriterHome>();
  bool preserving = false;
  bool installing = true, draining = false;
  bool reportedClosed = false, reportedNoAnswer = false;
  std::optional<uint64_t> retired;
  // Declared last: destroyed before the stream, tree and sizes it uses.
  std::optional<kj::Promise<void>> lateClear;

  void missedSnapshot(const char* reason, const char* stage = nullptr) {
    host.log.log(stage ? "publication-snapshot-timeout" : "publication-snapshot-deferred",
        "\"database\":" + json::quote(databasePrefix(opening->db())) +
        ",\"reason\":" + json::quote(reason) + (stage ? ",\"stage\":" + json::quote(stage) : ""));
  }

  // Building callbacks only captures this writer. Startup can check the
  // same assembly without opening a database or invoking a callback.
  explicit Writer(WriterHost& host): host(host) {}
  Writer(WriterHost& host, Opening input): Writer(host) {
    opening = std::move(input);
    holds->activation = opening->activation;
    auto& first = *opening;
    auto& db = first.db();
    auto term = first.term();
    KJ_REQUIRE(bool(db.number) == bool(first.process.facet) &&
        first.cut.start && first.cut.start - 1 <= first.image->history.plan().through &&
        first.winner.owner == first.start.local && first.space.namespaceId == db.object.namespaceId &&
        first.process.dataEpoch && first.tenantQuota &&
        first.process.policy.singleRequestBytes == DEFAULT_ENCODED_SMALL_LOG_LIMIT &&
        leased(), "ineligible first writer");
    if (auto& handle = first.process.facet) {
      auto route = first.route();
      parent = host.streams.at(databasePrefix({db.object, handle->binding->parent}));
      auto& from = *parent->opening;
      KJ_REQUIRE(parent->accepting() && parent->root().selecting && from.route().facet == route.parent &&
          from.winner == first.winner && from.space == first.space &&
          from.process.dataEpoch == first.process.dataEpoch && from.process.processId == first.process.processId &&
          from.process.generation == first.process.generation, "foreign process facet");
      sizes = parent->sizes;
      holds->dispatched = true;
    }
    cuts = std::make_shared<ShardOpenings>(first.winner.shard, first.space.shards, first.cut.term);
    cuts->answered({db, first.cut}, first.cut.term);
    if (first.cut.term != term) cuts->partnersChanged(first.cut.term, term);
    auto [it, added] = host.registrations.try_emplace(db.object.namespaceId, first.space);
    KJ_REQUIRE(added || it->second == first.space, "namespace registration changed");
    host.growth.bindNamespace(db.object.namespaceId, first.space.tenantId);
    quota();
  }

  ~Writer() noexcept override {
    if (opening) opening->seal();
  }

  bool leased() const {
    return opening->owns() && host.log.holdsDataEpoch(opening->start.local.nodeEpoch);
  }
  // Enough to take and flush records and to keep the process's channel, also while the lease is in doubt.
  bool keeps() const {
    return opening->owns() && host.log.keepsDataEpoch(opening->start.local.nodeEpoch);
  }
  // The previous request can still be preparing SQLite. Wait for its
  // exact ATTACH, without extending the original drain deadline.
  kj::Promise<void> closeDefinition(kj::TimePoint deadline) {
    co_await attached.addBranch();
    auto close = [this](bool update) {
      auto process = child.lock();
      if (!process || process->ending || !leased() ||
          !process->connection->available(opening->route())) return true;
      return process->connection->close(opening->route(), update);
    };
    if (host.timer.now() < deadline) {
      if (close(false)) co_return;
      co_await host.timer.atTime(deadline);
    }
    close(true);
  }

  DurableLog::ObjectReady drainingDefinition(bool closed) {
    auto& config = host.log.settings.config;
    opening->seal();
    if (!definitionDeadline) {
      definitionDeadline = host.timer.now() + config.versionDrainTimeoutMs * kj::MILLISECONDS;
      definitionDrain = closeDefinition(*definitionDeadline).eagerlyEvaluate(
          [this](kj::Exception&& e) { host.log.taskFailed(kj::mv(e)); });
    }
    DurableLog::ObjectReady result{false, 503, "DO_VERSION_DRAINING", "the previous Durable Object definition is draining"};
    result.generationMustClose = !closed &&
        host.timer.now() >= *definitionDeadline + config.confirmTimeoutMs * kj::MILLISECONDS;
    return result;
  }

  bool matches(const DurableLog::ObjectIdentity& object) const {
    return object.dataEpoch == opening->process.dataEpoch &&
        object.shard == opening->winner.shard.number && object.shardEpoch == opening->winner.number &&
        object.tenant == opening->space.tenantId;
  }
  Writer& root() {
    auto* writer = this;
    while (writer->parent) writer = writer->parent.get();
    return *writer;
  }
  FacetRef handle() const {
    return parent ? opening->process.facet : tree->root();
  }
  kj::Promise<bool> latest(Term term, OwnerCheck why = OwnerCheck::WRITE) {
    KJ_REQUIRE(term == opening->term() && leased());
    if (why != OwnerCheck::SERVE &&
        co_await readRetirement(objects(), opening->start.local.nodeId, opening->start.expected.format))
      co_return false;
    co_return leased() && co_await host.latest(opening, why);
  }
  kj::Promise<bool> settles(Term term) {
    KJ_REQUIRE(term == opening->term() && leased());
    if (co_await host.settles(opening) && leased()) co_return true;
    co_return co_await latest(term, OwnerCheck::PUBLISH);
  }
  FacetHooks facetHooks() {
    FacetHooks h;
    h.live = [this] { return accepting(); };
    h.latest = [this](Term term) { return latest(term); };
    h.open = [this](FacetRef handle) -> kj::Promise<void> {
      bool restoring = !home->pendingFacets.empty();
      if (restoring) {
        auto& prior = home->pendingFacets.begin()->second;
        KJ_REQUIRE(prior->database == handle->database && prior->binding == handle->binding &&
            prior->local == handle->local && prior->parent == handle->parent, "continued facet changed");
      } else {
        home->pendingFacets.emplace(handle->database.number, handle);
      }
      auto source = host.streams.at(databasePrefix({handle->database.object, handle->binding->parent}));
      KJ_REQUIRE(&source->root() == this && source->accepting() && source->handle()->local == handle->parent);
      // A cancelled restore can leave CONTROL serving this exact pin
      // before bind() publishes the handle. Rejoin only that installation.
      if (!restoring || !host.streams.contains(databasePrefix(handle->database)))
        co_await host.openFacet(source->opening, handle);
      auto writer = host.streams.at(databasePrefix(handle->database));
      KJ_REQUIRE(writer->parent == source && writer->opening->process.facet == handle && writer->accepting(),
          "unrelated facet installation");
      cuts->attachFacet(*writer->cuts, handle->database, handle->term);
    };
    h.stop = [this](std::span<const Database> victims, FacetHooks::Detached detached) -> kj::Promise<void> {
      // The child has stopped its local SQLite connections before asking
      // for deletion. Join their ordered CLOSE deliveries, leaves first.
      for (auto it = victims.rbegin(); it != victims.rend(); ++it) {
        auto found = host.streams.find(databasePrefix(*it));
        if (found == host.streams.end()) continue;  // Cold child.
        auto writer = found->second;
        auto input = writer->opening;
        KJ_REQUIRE(&writer->root() == this && input->db() == *it && input->term() == opening->term() &&
            !writer->installing && !writer->holds->count() && writer->home->relays.use_count() == 1);
        if (!input->detached->load(std::memory_order_acquire)) {
          auto process = writer->child.lock();
          KJ_REQUIRE(bool(process) && process == child.lock() && !process->ending);
          co_await process->connection->detachFacet(input->route());
          writer->child.reset();
          input->detached->store(true, std::memory_order_release);
        }
        detached(*it);
        co_await host.stopFacet(input);
        host.forget(input);
        KJ_REQUIRE(!host.streams.contains(databasePrefix(*it)), "unsettled facet writer");
      }
    };
    h.settle = [this](Database db) -> kj::Promise<void> {
      FacetKey mark{db, true};
      KJ_REQUIRE(db.number && db.object == opening->db().object && accepting() &&
          co_await facetMarkerPresent(objects(), key(mark)), "missing permanent facet mark");
      KJ_REQUIRE(accepting() && !host.streams.contains(databasePrefix(db)));
      auto& first = *opening;
      auto job = std::make_shared<const OwnerFileJob>(OwnerFileJob{first.start.local, first.start.epoch,
          first.space, db, first.term(), first.winner.shard.number, mark});
      auto answer = co_await host.log.ownerFiles(job);
      KJ_REQUIRE(accepting() && answer, "expired facet settlement");
      job->verify(*answer);
      // A parked socket can outlive every local slot in this tree.
      if (host.log.facetDeletedHook) {
        host.log.facetDeletedHook({db.object.namespaceId, db.object.objectId, first.space.tenantId,
            first.process.dataEpoch, first.winner.number, first.winner.shard.number}, db.number);
      }
    };
    return h;
  }
  kj::Promise<void> selectFacet(uint32_t slot, std::string name, FacetRef prior = {}) {
    auto& owner = root();
    KJ_REQUIRE(!owner.selecting && accepting() && owner.tree, "busy or expired facet selection");
    auto& pending = owner.home->pendingFacets;
    KJ_REQUIRE(bool(prior) || pending.empty(), "facet restore pending");
    owner.opening->seal();
    owner.selecting = true;
    bool published = false;
    KJ_DEFER({
      owner.selecting = false;
      if (!prior && !pending.empty()) {
        // Usually an interrupted open has no writer. If CONTROL already
        // served this pin, keep its exact handle for restoreFacets().
        auto it = host.streams.find(databasePrefix(pending.begin()->second->database));
        if (published || it == host.streams.end() || !it->second->opening->served->load()) pending.clear();
      }
    });
    KJ_REQUIRE(co_await latest(opening->term(), OwnerCheck::SERVE) && accepting(), "expired facet parent");
    FacetRef installed;
    if (prior) {
      auto it = host.streams.find(databasePrefix(prior->database));
      if (it != host.streams.end()) {
        KJ_REQUIRE(it->second->parent.get() == this && it->second->accepting(), "unrelated facet restore");
        installed = it->second->handle();
      }
    }
    auto selected = co_await owner.tree->bind(handle(), slot, std::move(name),
        prior ? FacetAccess::LOOKUP : FacetAccess::CREATE, std::move(installed));
    KJ_REQUIRE(!prior || (selected && selected->database == prior->database), "continued facet changed");
    KJ_REQUIRE(accepting() && owner.tree->current(selected), "facet selection expired");
    published = true;
    if (!prior) {
      auto process = owner.child.lock();
      KJ_REQUIRE(bool(process) && !process->ending && !process->draining);
      auto channel = process->connection;
      if (co_await channel->closed(owner.opening->route())) co_await owner.finishRelays();
    }
  }
  kj::Promise<void> removeFacet(std::string name) {
    KJ_REQUIRE(accepting() && root().tree && co_await latest(opening->term()));
    co_await root().tree->remove(handle(), std::move(name));
    co_await sizes->prepare();
  }
  kj::Promise<ProcessWriters::FinishClear> beginClear() {
    auto& owner = root();
    KJ_REQUIRE(accepting() && owner.tree && co_await latest(opening->term()));
    auto attempt = co_await owner.tree->beginClear(handle());
    // A detached stream became a cold sibling. Reverify the charged
    // inventory while the original subtree is still held for the write.
    std::optional<kj::Exception> failure;
    try {
      co_await sizes->prepare();
      KJ_REQUIRE(accepting() && sizes->prepared(opening->db()));
    } catch (kj::Exception& e) {
      failure.emplace(kj::mv(e));
    }
    if (failure) {
      co_await owner.tree->reconcile(attempt, ClearResult::REFUSED);
      kj::throwRecoverableException(kj::mv(*failure));
      KJ_UNREACHABLE;
    }
    co_return ProcessWriters::FinishClear([this, attempt](bool confirmed) -> kj::Promise<void> {
      co_await root().tree->reconcile(attempt, confirmed ? ClearResult::CONFIRMED : ClearResult::REFUSED);
      co_await sizes->prepare();
    });
  }
  bool serves() const {
    if (closing) return false;
    auto& owners = host.log.catalog.namespaces;
    if (owners) {
      auto it = owners->find(opening->space.namespaceId);
      if (it == owners->end() || !it->second.active() ||
          it->second.tenant != opening->space.tenantId || it->second.shards != opening->space.shards ||
          it->second.isDatabase() != (opening->space.kind == state::NamespaceRegistration::DATABASE))
        return false;
    }
    return keeps() && !retired && (installing || opening->served->load(std::memory_order_acquire));
  }
  // `held`: under a lease beyond doubt.
  bool accepting(bool held = true) const {
    return !opening->admission.expired() && !draining && (!held || leased()) &&
        (!parent || parent->accepting(held)) && serves();
  }
  // A confirmed write may tell its caller, also after the shard has stopped
  // taking new ones for a change of partners or a stop.
  bool answers() const { return (!parent || parent->answers()) && serves(); }
  void quota() {
    auto& tenant = opening->space.tenantId;
    auto limit = opening->tenantQuota->load();
    host.growth.setTenantQuota(tenant, limit);
    uint64_t total = 0;
    if (limit) {
      // Only this tenant's last published number per remote node.
      // Local reservations and evicted databases are already charged.
      for (auto& [node, tenants]: host.log.publishedBytes) {
        if (node == host.log.settings.nodeId) continue;
        auto it = tenants.find(tenant);
        if (it != tenants.end()) total += std::min(UINT64_MAX - total, it->second);
      }
    }
    host.growth.setRemoteTenantBytes(tenant, total);
  }
  ObjectStore& objects() const { return host.log.store.value(); }

  // OwnerFiles has already verified the immutable commit and synced
  // both the journal and its record before RegisteredOwner calls flush.
  uint64_t recordBytes(const CommitFrames& record) const override {
    return ownerRecordBytes(record.frames.size());
  }
  bool mayConfirm() const override { return !opening->admission.expired(); }
  void writesPending(bool value) override {
    opening->pending->store(value, std::memory_order_release);
  }
  bool openAndLeased(const TermRecord& record) const override {
    return record == opening->winner && keeps();
  }
  bool leaseHeld(const TermRecord& record) const override {
    return record == opening->winner && leased();
  }
  uint64_t monotonicMs() const override {
    return (host.timer.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS;
  }
  kj::Promise<void> waitUntil(uint64_t until) override {
    return host.timer.atTime(kj::origin<kj::TimePoint>() + until * kj::MILLISECONDS);
  }
  kj::Promise<void> flush(const Commit& entry) override {
    KJ_REQUIRE(keeps() && entry.database == opening->db() && entry.term == opening->term());
    // A silent partner may already have crossed the threshold when
    // the first write arrives. Notify without waiting on CONTROL.
    if (opening->winner.confirmations && mayConfirm()) host.reconsider(opening);
    ++host.log.recordsTaken;
    host.log.framesTaken += entry.payload.frames.size() / (entry.payload.pageSize + 24);
    host.log.bytesTaken += recordBytes(entry.payload);
    return kj::READY_NOW;
  }
  void flushFailed(const Commit& entry, const kj::Exception& error) override {
    host.log.log("owner-flush-failed", "\"database\":" + json::quote(databasePrefix(entry.database)) +
        ",\"term\":" + std::to_string(entry.term) + ",\"number\":" + std::to_string(entry.number) +
        ",\"reason\":" + json::quote(error.getDescription().cStr()));
    if (diskFull(error)) host.log.reportFullDisk(opening->start.local.nodeId);
  }
  std::string oldPage(uint64_t through, uint32_t number) override {
    // Only O5 construction reads this fd. Never use the replaceable
    // SQLite pathname to establish a checksum slot.
    auto& base = opening->image->recovered.database;
    KJ_REQUIRE(preimage.get() && base.through == through && number && number <= base.pageCount);
    std::string page(base.pageSize, '\0');
    auto offset = uint64_t(number - 1) * base.pageSize;
    KJ_REQUIRE(preimage->read(offset, kj::arrayPtr(page.data(), page.size()).asBytes()) == page.size());
    // Equal damage to two pages can cancel in the database XOR.
    KJ_REQUIRE(ltx::pageChecksum(number, page) == opening->image->recovered.sidecar.checksums.at(number - 1),
        "recovered page changed before owner attachment");
    return page;
  }
  kj::Promise<void> ensureFacet(Database, Term) override { KJ_UNREACHABLE; }
  kj::Promise<void> send(std::string, const Commit&, bool) override { KJ_UNREACHABLE; }
  void uploaded(std::string, const Database&, Term, uint64_t) override { KJ_UNREACHABLE; }

  kj::Promise<void> persist(OwnerAction action) {
    auto& first = *opening;
    auto job = std::make_shared<const OwnerFileJob>(OwnerFileJob{first.start.local, first.start.epoch,
        first.space, first.db(), first.term(), first.winner.shard.number, std::move(action),
        first.winner.partners.empty()});
    auto current = [&] { return job->appends() ? keeps() : leased(); };
    KJ_REQUIRE(current());
    auto answer = co_await host.log.ownerFiles(job);
    KJ_REQUIRE(current() && answer, "expired owner file response");
    job->verify(*answer);
  }

  kj::Promise<void> ensureHint(AlarmHint hint) {
    auto store = opening->revocations->makeHintStore(objects(), opening->space.namespaceId,
        state::formatOnlyBody(opening->start.expected.format), [this] { return leased(); }, opening->space.shards);
    home->hints.created(hint);
    co_await store->createOnce(std::move(hint));
  }
  // Compares the object's alarm with its hints (§11). Without a change of the
  // alarm there is nothing to do, and without a hint no request is made.
  kj::Promise<void> reconcile(uint64_t uploaded) {
    auto own = home;
    auto alarm = own->alarm;
    if (!alarm || host.obsolete.size() > OBSOLETE_BATCH) co_return;
    auto observed = alarm->candidate(uploaded);
    if (!observed) co_return;
    auto& first = *opening;
    if (!own->hints.known()) {
      auto seen = co_await host.hinted(opening);
      if (!seen) co_return;
      if (!*seen) own->hints.none();
    }
    auto current = [&] {
      auto state = alarm->candidate(uploaded);
      // The time that was set at a commit stays true for that commit while the
      // object goes on. That there is no alarm holds only until the next write.
      return state && state->commit == observed->commit && state->dueUnixMs == observed->dueUnixMs &&
          accepting() && stream->accepting() && (observed->dueUnixMs ||
          (stream->sizes().current().through == uploaded && !stream->sizes().writesPending()));
    };
    if (!current()) co_return;
    HintAuthority authority(first.winner, first.revocations, current, {});
    authority.cut = [&](const Object& object, Term term) {
      return object == first.db().object && cuts->cutAnswered(first.db(), term);
    };
    auto hints = first.revocations->makeHintStore(objects(), first.space.namespaceId,
        state::formatOnlyBody(first.start.expected.format), current, first.space.shards);
    if (!own->hints.known()) co_await own->hints.learn(*hints, first.winner.shard, first.db().object.objectId);
    if (!own->hints.enough(*observed)) {
      HintCleanup cleanup;
      cleanup.latest = [&]() -> kj::Promise<bool> {
        KJ_REQUIRE(co_await latest(first.term(), OwnerCheck::SERVE), "lost owner during hint reconciliation");
        co_return true;
      };
      ObjectHints::View view(own->hints, *hints,
          [&](AlarmHint hint) { host.remove({first.start.local.nodeEpoch, {}, key(hint)}); });
      co_await reconcileHints(view, authority, first.winner.shard, first.db().object,
          first.term(), *observed, first.space.shards, std::move(cleanup));
    }
    if (current() && own->hints.known()) alarm->reconciled();
  }
  // Eviction carries the current byte charge into the next opening.
  // The recoverable maximum can still include a larger pre-clear image.
  void checkCharge() const {
    const auto& end = stream->sizes().current();
    auto charge = end.charge();
    KJ_REQUIRE(charge.has_value() && end.database == opening->db() &&
        host.growth.databaseBytes(end.database) == charge->currentBytes,
        "settled owner size disagrees with its live charge");
  }

  ObjectSizeHooks accounting() {
    ObjectSizeHooks h;
    h.current = [this](const Object& object, Term term, std::string_view tenant) {
      return object == opening->db().object && term == opening->term() &&
          tenant == opening->space.tenantId && accepting();
    };
    h.facets = [this](Object object) -> kj::Promise<std::vector<Database>> {
      FacetRegistry<ObjectStore> registry(objects(), object, opening->start.expected, [this] { return accepting(); });
      co_return co_await registry.unmarked();
    };
    h.local = [this](const Object& object) {
      std::vector<DatabaseSize> local;
      for (auto it = host.streams.lower_bound(databasePrefix({object, 0})); it != host.streams.end(); ++it) {
        auto& writer = *it->second;
        if (writer.opening->db().object != object) break;
        KJ_REQUIRE(&writer.root() == this && writer.stream && writer.accepting(), "unsettled size inventory");
        local.push_back(writer.stream->sizes().current());
      }
      return local;
    };
    h.cold = [this](Database db, Term term) {
      KJ_REQUIRE(accepting() && opening->term() == term && db.number && db.object == opening->db().object);
      return host.measure(opening, std::move(db));
    };
    return bindGrowth(host.growth, std::move(h));
  }

  PublicationHooks publicationHooks() {
    PublicationHooks hooks;
    hooks.compactionAllowed = [this] { return host.log.compactionAllowed(); };
    hooks.warnSmallLogs = [this](SmallLogWarning warning) {
      host.log.log("publication-small-log-backlog",
          "\"warning\":\"cold open would replay many small logs\",\"database\":" +
          json::quote(databasePrefix(opening->db())) + ",\"smallLogs\":" + std::to_string(warning.count) +
          ",\"decision\":" + json::quote(warning.decision) + ",\"reason\":" + json::quote(warning.reason));
    };
    hooks.snapshotSlotDenied = [this] { missedSnapshot("staging-slot-denied"); };
    hooks.prepareSnapshot = [this](uint64_t minimum) -> kj::Promise<UploadSource::Snapshot> {
      auto process = child.lock();
      auto unavailable = [&](const char* stage = nullptr) {
        if (process && process->connection && !process->connection->available(opening->route())) {
          if (!std::exchange(reportedClosed, true)) missedSnapshot("database-closed");
        } else if (!std::exchange(reportedNoAnswer, true)) {
          missedSnapshot("no-answer", stage);
        }
        return UploadSource::Snapshot{};
      };
      if (!process || !process->connection || process->ending || !accepting()) co_return unavailable();
      auto timeout = host.log.settings.config.confirmTimeoutMs * kj::MILLISECONDS;
      auto until = host.timer.now() + timeout;
      auto stage = "handoff";
      try {
        auto& owner = stream->owner();
        auto pin = co_await host.timer.timeoutAt(until,
            process->connection->pin(opening->route(), owner, host.timer, timeout));
        if (!pin) co_return unavailable();
        uint64_t through = 0;
        pin([&](const ltx::Header& h, const ltx::Pages&) { through = h.last; });
        KJ_REQUIRE(through && through >= minimum && accepting(), "wrong live writer position");
        stage = "confirmation";
        co_await host.timer.timeoutAt(until, owner.reached(opening->db(), opening->term(), through));
        KJ_REQUIRE(accepting() && child.lock() == process, "obsolete snapshot owner");
        co_return pin;
      } catch (const kj::Exception& e) {
        if (e.getType() != kj::Exception::Type::OVERLOADED) throw;
        co_return unavailable(stage);
      }
    };
    hooks.verifyHistory = [this]() -> kj::Promise<std::shared_ptr<const PriorHistory>> {
      auto attempt = std::make_shared<const Database>(opening->db());
      ReplayJob job{*attempt, opening->term(), opening->start.local, opening->start.epoch, attempt};
      job.prior = true;
      job.liveMerge = true;
      auto reply = co_await host.log.stageDatabase(std::make_shared<const ReplayJob>(std::move(job)), opening);
      KJ_REQUIRE(leased() && reply && reply->prior, "obsolete merge history");
      host.log.log("publication-merge-replay", "\"database\":" + json::quote(databasePrefix(opening->db())) +
          ",\"openedThrough\":" + std::to_string(opening->image->history.plan().through) +
          ",\"verifiedThrough\":" + std::to_string(reply->prior->history.plan().through));
      co_return reply->prior;
    };
    if (testRecordCleanup()) {
      hooks.abandoned = [this](const MultipartCandidate& candidate) {
        return expiredOwnerUpload(opening->term(), candidate);
      };
      hooks.cleanup.expire = [this](const MultipartCandidate& item) {
        host.log.log("publication-would-abort", "\"key\":" + json::quote(key(item.key)) +
            ",\"uploadId\":" + json::quote(item.id) + ",\"ageMs\":" +
            std::to_string(item.pageDateUnixMs - item.initiatedUnixMs));
      };
    }
    hooks.latest = [this](Term term) { return latest(term, OwnerCheck::PUBLISH); };
    hooks.settling = [this](Term term) { return settles(term); };
    hooks.removal = {[this](Term term) { return latest(term, OwnerCheck::SERVE); }, [this](const FileKey& file) {
      return host.remove({opening->start.local.nodeEpoch, databasePrefix(file.database), key(file)});
    }, [this] { return host.obsolete.size() > OBSOLETE_BATCH; },
        [this](uint64_t listed, uint64_t removed, bool more) {
      host.log.log("covered-files", "\"database\":" + json::quote(databasePrefix(opening->db())) +
          ",\"term\":" + std::to_string(opening->term()) + ",\"listed\":" + std::to_string(listed) +
          ",\"removed\":" + std::to_string(removed) + ",\"more\":" + (more ? "true" : "false"));
    }};
    hooks.reconcile = [this](uint64_t through) { return reconcile(through); };
    hooks.hint = [this](AlarmHint hint) { return ensureHint(std::move(hint)); };
#ifdef COWORKERD_DURABLE_CHANNEL_TEST
    if (test::publicationFault) test::publicationFault(hooks);
#endif
    return hooks;
  }

  OwnerDelivery::Hooks deliveryHooks() {
    return {host.lookup, [this](bool admitting) {
        return leased() && (!admitting || (stream && stream->accepting() && accepting()));
      }, host.submit, [this](std::string partner, TransferReply::Kind kind, rpc::Position::Reader pos) {
        if (kind == TransferReply::CONFIRMED) stream->owner().confirm(std::move(partner), pos);
        else if (kind == TransferReply::RESUME) stream->owner().resume(std::move(partner), pos);
      }, [this] { return host.timer.afterDelay(kj::SECONDS); },
      [this](const std::string& partner) { host.log.reportFullDisk(partner); }};
  }

  kj::Promise<void> prepare() {
    auto& first = *opening;
    auto& policy = first.process.policy;
    const auto& plan = first.image->history.plan();
    if (plan.snapshot || testUploadPolicy()) {
      host.log.log(plan.snapshot ? "publication-open-snapshot" : "publication-open",
          "\"database\":" + json::quote(databasePrefix(first.db())) +
          ",\"snapshotThrough\":" + std::to_string(plan.snapshot ? plan.snapshot->end : 0) +
          ",\"through\":" + std::to_string(plan.through) +
          ",\"logs\":" + std::to_string(plan.logs.size()) +
          ",\"excluded\":" + std::to_string(plan.excluded.size()) +
          ",\"peakRecords\":" + std::to_string(plan.peakWorkingRecords));
    }
    auto hooks = publicationHooks();
    hooks.tenantId = first.space.tenantId;
    auto& base = first.image->recovered.database;
    if (base.pageCount && !base.sidecarKept) preimage = first.image->reader();
    std::shared_ptr<OwnerDelivery> outbound;
    if (!first.winner.partners.empty()) {
      // LOG owns this stream. Only the registration and immutable transfer
      // cross to CONTROL. A draining stream may still send coverage notices.
      outbound = std::make_shared<OwnerDelivery>(first.db(), first.winner, first.start.expected,
          deliveryHooks());
    }
    auto binding = first.process.facet ? first.process.facet->binding : std::nullopt;
    stream = std::make_shared<OwnerStream>(first.image->history, first.winner, std::move(binding),
        *cuts, objects(), first.start.expected, *this, *host.budget,
        defaultPendingLimits(host.log.settings.config.confirmTimeoutMs), policy,
        std::move(hooks), first.image->recovered, first.listing,
        [this] { return keeps(); }, [this](OwnerAction data) { return persist(std::move(data)); },
        std::move(outbound));
    preimage = nullptr;
    if (parent) sizes->bindingChanged();
    else sizes = std::make_shared<ObjectSize>(first.db().object, first.term(), first.space.tenantId, accounting());
    co_await sizes->prepare();
    KJ_REQUIRE(accepting() && sizes->prepared(first.db()));
    if (!parent && first.space.kind == state::NamespaceRegistration::CLASS) {
      tree = std::make_unique<FacetTree<ObjectStore>>(objects(), first.db().object, first.term(),
          first.start.expected, *cuts, *sizes, facetHooks());
    }
    writes = std::make_unique<OwnerWrites>(stream->sizes(), *sizes, host.growth, stream->owner(),
        PublicationPolicy(ltxBlockEncoder(policy.singleRequestBytes)),
        [this](uint64_t bytes) { return stream->recordBytes(bytes); },
        base.through ? OwnerWrites::Image::RECORDED : OwnerWrites::Image::NEW_SQLITE_FILE);
  }

  // Only the owner's confirmed position can settle a clear that is
  // still waiting (process-writers). A replacement would have to drain
  // this root first, fence its admission and leave the clear unfinished.
  bool awaitingClear() const {
    return tree && tree->clearing();
  }

  // Only after this home's ordered CLOSE. The old relay must relinquish
  // its hold before a new SQLite open can serve socket deliveries.
  kj::Promise<void> finishRelays() {
    auto until = host.timer.now() + host.log.settings.config.confirmTimeoutMs * kj::MILLISECONDS;
    while (home->relays.use_count() > 1 && host.timer.now() < until && accepting())
      co_await host.timer.afterDelay(5 * kj::MILLISECONDS);
    if (home->relays.use_count() == 1 && home->sockets &&
        !home->sockets->parkedOpen.load(std::memory_order_acquire)) home->sockets.reset();
  }

  // A facet opens under its object, which serves a request at that time.
  bool canReopen() const {
    return accepting() && (parent || (holds->count() && !home->sockets && home->relays.use_count() == 1 &&
        !definitionDeadline));
  }

  NodeImage binding() {
    auto& first = *opening;
    NodeImage result{first.image, cuts, first.cut, first.winner, first.start.expected,
        [this] {
          return accepting(false) && (installing || holds->count() || holds->dispatched) &&
              (installing || !parent || root().tree->attached(handle()));
        },
        [this] { return keeps(); }};
    if (first.process.facet) result.facet = first.process.facet->binding;
    result.mayAnswer = [this] { return answers(); };
    result.ownsWriter = [this](SizeHistory& history, OwnerLog& log) {
      return &history == &stream->sizes() && &log == &stream->owner();
    };
    return result;
  }
};

WriterHost::WriterHost(DurableLog& log, kj::Timer& timer, Latest latest, Settles settles, Measure measure,
    SelectFacet selectFacet, OpenFacet openFacet, StopFacet stopFacet, Hinted hinted, OwnerDelivery::Lookup lookup,
    OwnerDelivery::Submit submit, std::function<void(Opening)> reconsider,
    std::function<void(Opening)> resetHome)
    : log(log), timer(timer), latest(std::move(latest)), settles(std::move(settles)), measure(std::move(measure)),
      selectFacet(std::move(selectFacet)), openFacet(std::move(openFacet)),
      stopFacet(std::move(stopFacet)), hinted(std::move(hinted)),
      lookup(std::move(lookup)), submit(std::move(submit)),
      reconsider(std::move(reconsider)), resetHome(std::move(resetHome)), growth(*log.growth),
      removals(log) {}
WriterHost::~WriterHost() noexcept = default;

void WriterHost::sealActivations() {
  for (auto& [_, writer]: streams) writer->opening->seal();
}

void WriterHost::requireComplete() {
  KJ_REQUIRE(bool(latest) && settles && measure && selectFacet && openFacet && stopFacet && hinted &&
      reconsider && resetHome, "incomplete writer host");
  Writer writer(*this);
  writer.publicationHooks().requireComplete(testRecordCleanup());
  writer.accounting().requireComplete();
  writer.facetHooks().requireComplete();
  writer.deliveryHooks().requireComplete();
}

bool WriterHost::remove(Obsolete object) {
  if (obsolete.size() >= OBSOLETE_LIMIT) return false;
  obsolete.push_back(std::move(object));
  if (removers < 8) removals.add(removeObsolete());
  return true;
}

// What fails or is cut off stays in the bucket. The next listing of the
// database or the scan at the start of the next term finds it.
kj::Promise<void> WriterHost::removeObsolete() {
  ++removers;
  KJ_DEFER(--removers);
  auto& store = log.store.value();
  while (!obsolete.empty()) {
    auto [epoch, directory, name] = std::move(obsolete.front());
    obsolete.pop_front();
    if (!log.holdsDataEpoch(epoch)) continue;
    try {
      if (directory.empty()) (void)co_await store.remove(name);
      else co_await store.removeListed(std::move(directory), name);
    } catch (const kj::Exception& error) {
      log.log("removal-failed", "\"key\":" + json::quote(name) +
          ",\"reason\":" + json::quote(error.getDescription().cStr()));
    }
  }
}

kj::Promise<void> WriterHost::install(Opening input) {
  if (!budget) budget = input->uploads;
  KJ_REQUIRE(bool(budget) && budget == input->uploads, "different node upload account");
  auto key = databasePrefix(input->db());
  if (auto pending = reopening.find(key); pending != reopening.end()) {
    KJ_REQUIRE(!pending->second.closing, "namespace closing during writer replacement");
  }
  auto slot = std::make_shared<Writer>(*this, input);
  auto& writer = *slot;
  auto& target = input->process;
  auto id = target.processId + "-" + std::to_string(target.generation);
  auto registered = children.at(id);
  writer.child = registered;
  auto& child = *registered;
  KJ_REQUIRE(!child.draining && !child.ending && child.generation == target.generation,
      "writer generation not active");
  KJ_REQUIRE(streams.emplace(key, std::move(slot)).second, "database already has an owner");
  bool installed = false;
  KJ_DEFER(if (!installed) {
    if (writer.parent) writer.sizes->bindingChanged();
    streams.erase(key);
    growth.evictDatabase(input->db());
  });
  const auto started = timer.now();
  if (!input->db().number)
    log.log("root-install-started", "\"namespace\":" + json::quote(input->db().object.namespaceId));
  co_await writer.prepare();
  KJ_REQUIRE(!child.draining && !child.ending, "process ended during registration");
  // A continued SQLite open still owns the live files. Replacing them
  // underneath that handle would invalidate its WAL and page cache.
  auto route = input->route();
  if (!route.facet) {
    for (auto& [_, other]: children) {
      if (other == registered || !other->connection) continue;
      if (other->connection->preserved(route, false)) {
        KJ_REQUIRE(other->connection->close(route), "previous process still has this SQLite open");
      }
    }
  }
  const bool kept = input->image->recovered.database.sidecarKept;
  if (auto open = child.connection->preserved(route, kept)) {
    writer.definition = open->definition;
    KJ_REQUIRE(bool(open->home), "missing continued writer state");
    writer.home = open->home;
    writer.holds->dispatched = true;
  } else if (kept) {
    // Closed, with its file in place. If that has changed since this opening
    // was prepared, the next one reads the bucket.
    KJ_REQUIRE(child.connection->canContinue(route), "the kept database cannot go on");
  } else {
    co_await log.prepareWriterImage(input);
  }
  KJ_REQUIRE(writer.accepting() && !child.draining && !child.ending, "lost writer during root installation");
  auto& object = input->db().object;
  DurableLog::ObjectIdentity source{object.namespaceId, object.objectId, input->space.tenantId,
      target.dataEpoch, input->winner.number, input->winner.shard.number};
  // A D1 database has no alarm.
  if (!input->db().number && !writer.home->alarm && input->space.kind == state::NamespaceRegistration::CLASS)
    writer.home->alarm = std::make_shared<ConfirmedAlarm>();
  child.connection->registerWriter(input->route(), writer.binding(), *writer.writes,
      writer.stream->sizes(), *writer.sizes, writer.stream->owner(), [&writer] { writer.quota(); },
      kj::mv(writer.handshake.fulfiller), {
        .alarm = [this, source](uint64_t at) {
          if (log.alarmReportedHook) log.alarmReportedHook(source, at);
          if (log.objectLocalHook) log.objectLocalHook(source, true);
        },
        .observedAlarm = writer.home->alarm,
        .reset = [this, source](std::string_view code) {
          if (log.actorResetHook) log.actorResetHook(source, code);
        },
        .openFacet = [this, &writer](uint32_t local, std::string name) {
          return selectFacet(writer.opening, local, std::move(name));
        },
        .retireSockets = [this, &writer] { resetHome(writer.opening); },
        .beginMaintenance = [this, &writer] {
          // Only a verified ATTACH starts a clock. The stream remains
          // responsible for its prefix even after the child disconnects.
          writer.stream->startMaintenance(timer, [this](kj::Exception&& e) { log.taskFailed(kj::mv(e)); });
        },
        .deleteFacet = [&writer](std::string name) { return writer.removeFacet(std::move(name)); },
        .beginClear = [&writer] { return writer.beginClear(); },
        .lateClear = [this, &writer](kj::Promise<void> late) {
          late = late.eagerlyEvaluate([this](kj::Exception&& e) { log.taskFailed(kj::mv(e)); });
          if (writer.lateClear) late = kj::joinPromises(kj::arr(kj::mv(*writer.lateClear), kj::mv(late)));
          writer.lateClear = kj::mv(late);
        },
        .opened = [this](uint64_t ns) {
          ++log.threadedHomeOpenSamples;
          log.threadedHomeOpenMaxNs = std::max(log.threadedHomeOpenMaxNs, ns);
        },
        .checkpointed = [this](uint64_t ns, uint64_t bytes) {
          ++log.checkpoints;
          ++log.threadedHomeCheckpointSamples;
          log.threadedHomeCheckpointMaxNs = std::max(log.threadedHomeCheckpointMaxNs, ns);
          log.threadedHomeCheckpointMaxWalBytes = std::max(log.threadedHomeCheckpointMaxWalBytes, bytes);
        },
        .confirmed = [this](uint64_t commits, double ms) { log.recordConfirmations(commits, ms); },
        .confirmationFailed = [this] { ++log.confirmFailures; },
        .recordLimitRefused = [this] { ++log.recordLimitRefusals; },
        .quotaRefused = [this] { ++log.quotaRefusals; },
        .uploadsBehind = [this] { log.reportUploadsBehind(budget->outstanding()); },
        .reopen = [weak = std::weak_ptr<Writer>(streams.at(key))](std::weak_ptr<const IdleClose> idle)
            -> kj::Promise<std::optional<NodeImage>> {
          auto current = weak.lock();
          auto receipt = idle.lock();
          if (!current || !receipt) co_return std::nullopt;
          bool empty = receipt->empty;
          receipt.reset();
          if (!current->canReopen()) co_return std::nullopt;
          if (empty) {
            co_await current->host.log.prepareWriterImage(current->opening, idle);
            if (!current->canReopen()) co_return std::nullopt;
          }
          co_return current->binding();
        },
        .activation = input->activation});
  writer.installing = false;
  installed = true;
  if (!input->db().number) {
    ++log.rootInstalls;
    log.log("root-installed", "\"namespace\":" + json::quote(object.namespaceId) +
        ",\"ms\":" + std::to_string((timer.now() - started) / kj::MILLISECONDS));
  }
}

kj::Promise<void> WriterHost::launch(std::string channel, uint64_t generation, uint32_t pid, kj::OwnFd fd,
    std::function<void()> channelLost) {
  auto suffix = "-" + std::to_string(generation);
  KJ_REQUIRE(channel.size() > suffix.size() && channel.ends_with(suffix), "wrong process generation");
  auto& through = generations[channel.substr(0, channel.size() - suffix.size())];
  KJ_REQUIRE(generation > through, "reused process generation");
  through = generation;
  auto child = std::make_shared<Process>(generation, pid, log.lowLevel.wrapSocketFd(kj::mv(fd)));
  KJ_REQUIRE(children.emplace(std::move(channel), child).second, "duplicate writer process");
  child->reader = child->connection->run(*child->socket, [this] {
    auto now = (timer.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS;
    return now + log.settings.config.confirmTimeoutMs;
  }, [this] {
    auto budget = log.settings.config.confirmTimeoutMs * kj::MILLISECONDS * 3 / 5;
    return timer.afterDelay(kj::min(budget, 3 * kj::SECONDS));
  }, std::move(channelLost)).attach(kj::defer([target = child.get()] { target->socket = nullptr; })).fork();
  return child->reader.addBranch();
}

kj::Promise<void> WriterHost::watchWriterCutForTest(std::filesystem::path path) {
  while (!log.stopped) {
    std::error_code error;
    const auto size = std::filesystem::file_size(path, error);
    if (!error && size > 0 && size <= 128) {
      std::string processId;
      KJ_IF_SOME(readError, kj::runCatchingExceptions([&] { processId = readFile(path); })) {
        log.log("channel-test-trigger-read-failed", "\"reason\":" + json::quote(readError.getDescription().cStr()));
      }
      auto pid = cutForTest(processId);
      if (pid) log.log("channel-cut-for-test", "\"processId\":" + json::quote(processId) + ",\"pid\":" +
          std::to_string(*pid));
    }
    co_await timer.afterDelay(100 * kj::MILLISECONDS);
  }
}

std::optional<uint32_t> WriterHost::cutForTest(const std::string& channel) {
  auto it = children.find(channel);
  if (it == children.end() || it->second->ending) return std::nullopt;
  return it->second->connection->cutForTest();
}

kj::Promise<void> WriterHost::reaped(std::string channel) {
  auto found = children.find(channel);
  if (found == children.end()) co_return;
  auto child = found->second;
  KJ_REQUIRE(!std::exchange(child->ending, true), "duplicate process exit");
  for (auto& [_, writer]: streams) if (writer->child.lock() == child) writer->opening->seal();
  co_await kj::evalLast([] {});
  child->connection->reaped();
  // The log command watching the other branch reports reader errors.
  co_await child->reader.addBranch().catch_([](kj::Exception&&) {});
  child->connection->settleExit();
  child->connection.reset();
  child->socket = nullptr;
  child->signal();
  children.erase(channel);
}

kj::Promise<void> WriterHost::drainChannel(const std::string& channel,
    std::function<ObjectActivation::DrainReceipt(uint64_t)> makeReceipt) {
  auto found = children.find(channel);
  if (found == children.end()) return kj::READY_NOW;
  auto& child = *found->second;
  if (!child.draining) {
    // Make the receipt before changing state. Each root orders retirement
    // and the last possible admission with the same lock. New reservations
    // on LOG cannot interleave with this turn.
    auto receipt = makeReceipt(child.generation);
    child.draining = true;
    for (auto& [_, writer]: streams) {
      if (writer->child.lock() != found->second) continue;
      auto& gate = writer->opening->activation;
      if (gate && gate->retire(receipt)) child.waitingForClaims = true;
    }
  }
  child.check();
  return child.drained.addBranch();
}

void WriterHost::activationsDrained(const std::string& channel, uint64_t generation) {
  auto found = children.find(channel);
  if (found == children.end()) return;
  auto& child = *found->second;
  if (child.ending || child.generation != generation || !child.waitingForClaims) return;
  child.waitingForClaims = false;
  child.check();
}

// Keep the parent (and through it the whole path to the root) alive
// independently of the SELECT reader. A reaped process cannot rebind it.
kj::Promise<void> WriterHost::bindFacet(Opening expected, uint32_t slot, std::string name) {
  auto parent = streams.at(databasePrefix(expected->db()));
  auto child = parent->child.lock();
  KJ_REQUIRE(parent->opening == expected && child && !child->ending && !child->draining &&
      !child->connection->failed(), "lost facet parent");
  co_await parent->selectFacet(slot, std::move(name));
}

// CONTROL must have served the new root before it can verify a child.
// Join concurrent reservations here, before any event reaches the tree.
kj::Promise<void> WriterHost::restoreFacets(Opening expected) {
  auto key = databasePrefix(expected->db());
  auto root = streams.at(key);
  if (root->home->pendingFacets.empty()) co_return;
  auto& pending = root->home->pendingFacets;
  auto child = root->child.lock();
  KJ_REQUIRE(root->opening == expected && !expected->detached->load(std::memory_order_acquire) &&
      !root->installing && root->accepting() && child && !child->ending && !child->draining &&
      child->connection->available(expected->route()), "lost continued root");
  KJ_REQUIRE(reopening.emplace(key, Reopening{root->opening->space.namespaceId}).second);
  KJ_DEFER(reopening.erase(key));
  while (!pending.empty()) {
    auto handle = pending.begin()->second;
    auto parent = streams.at(databasePrefix({handle->database.object, handle->binding->parent}));
    KJ_REQUIRE(&parent->root() == root.get() && parent->handle()->local == handle->parent);
    co_await parent->selectFacet(handle->local, handle->binding->name, handle);
    pending.erase(handle->database.number);
  }
}

kj::Maybe<kj::Promise<void>> WriterHost::pendingOpen(const DurableLog::ObjectIdentity& object,
    const std::string& processId, uint64_t generation) {
  auto process = children.find(processId + "-" + std::to_string(generation));
  if (process == children.end() || process->second->ending || process->second->connection->failed()) return kj::none;
  auto key = databasePrefix({{object.namespaceId, object.objectId}, 0});
  // A continued tree is joined on CONTROL, where the retry also ends the
  // grace period.
  if (reopening.contains(key)) return kj::none;
  auto it = streams.find(key);
  if (it == streams.end()) return kj::none;
  auto& writer = *it->second;
  auto child = writer.child.lock();
  if (!child || child->ending || child->draining || !writer.matches(object) || !writer.leased() ||
      writer.opening->process.processId != processId || child->generation != generation) return kj::none;
  // While the bind is live reserve() joins ServingOpens on CONTROL.
  // Only a late refusal can leave its CLOSE behind after that join.
  if (writer.selecting) return kj::none;
  const auto parkedOpen = writer.home->sockets ? writer.home->sockets->parkedOpen.load(std::memory_order_acquire) : 0;
  KJ_IF_SOME(closing, child->connection->pendingClose(writer.opening->route(), parkedOpen)) {
    return timer.timeoutAfter(log.settings.config.confirmTimeoutMs * kj::MILLISECONDS, kj::mv(closing));
  }
  return kj::none;
}

DurableLog::ObjectReady WriterHost::reserve(uint64_t hold, const DurableLog::ObjectIdentity& object,
    const std::string& processId, uint64_t generation, std::string definition, bool& needsRoot) {
  auto found = children.find(processId + "-" + std::to_string(generation));
  DurableLog::ObjectReady refusal{false, 503, "DO_UNAVAILABLE", "writer generation is unavailable"};
  if (found == children.end() || found->second->ending || found->second->connection->failed()) {
    refusal.channelMissing = true;
    return refusal;
  }
  auto& child = *found->second;
  if (child.draining || !child.connection->ready()) {
    refusal.notReady = true;
    return refusal;
  }
  auto key = databasePrefix({{object.namespaceId, object.objectId}, 0});
  auto it = streams.find(key);
  if (it == streams.end()) {
    needsRoot = true;
    refusal.notReady = true;
    return refusal;
  }
  if (it->second->child.lock() != found->second) {
    auto& previous = *it->second;
    // EOF alone cannot retire a generation. The process table and
    // every outstanding request own a reference until reaped/released.
    if (previous.awaitingClear()) {
      refusal.reason = "a database clear is waiting for its confirmation";
    } else if (previous.child.expired() && !previous.installing && !previous.closing &&
        !previous.holds->count() && previous.home->relays.use_count() == 1 && previous.matches(object) &&
        previous.leased() && previous.opening->served->load(std::memory_order_acquire)) {
      previous.opening->detached->store(true, std::memory_order_release);
      needsRoot = true;
    }
    refusal.notReady = true;
    return refusal;
  }
  if (it->second->installing || !it->second->opening->served->load(std::memory_order_acquire)) {
    // The owner may already be on LOG while CONTROL still has to
    // recheck the term. Join that opening before taking the hold.
    needsRoot = true;
    refusal.notReady = true;
    return refusal;
  }
  auto& writer = *it->second;
  auto& opening = *writer.opening;
  auto stale = [] {
    return DurableLog::ObjectReady{false, 409, "DO_SHARD_EPOCH_MISMATCH", "the selected root changed before dispatch"};
  };
  // An unrelated dispatch must never stop an entire shared child.
  if (!writer.matches(object) || !writer.leased()) return stale();
  // A refused SELECT can make the child close the parent before
  // the retry. Join the bind before detaching any part of that tree.
  if (writer.selecting || !writer.home->pendingFacets.empty()) {
    needsRoot = true;
    refusal.reason = "the continued facet tree is not ready";
    return refusal;
  }
  if (writer.accepting() && !(writer.definitionDeadline && writer.holds->count()) &&
      writer.home->relays.use_count() == 1 && child.connection->canReopen(opening.route())) {
    // Out of memory after ten idle seconds or for a new version, and still
    // this node's object. The dispatch opens its file again. Nothing has
    // to be fetched, sent or copied for that. No socket is left from
    // before the close, and no request of the earlier version.
    writer.home->sockets.reset();
    if (!writer.holds->count()) {
      writer.definition.reset();
      writer.definitionDeadline.reset();
      writer.definitionDrain = nullptr;
    }
  } else if (!child.connection->available(opening.route())) {
    refusal.reason = "the selected writer binding is closed";
    if (!writer.accepting()) return refusal;
    if (writer.holds->count() || writer.home->relays.use_count() != 1) {
      if (writer.definitionDeadline || (writer.definition && *writer.definition != definition))
        return writer.drainingDefinition(true);
      return refusal;
    }
    if (child.connection->settling(opening.route())) {
      refusal.reason = "a previous write is still unconfirmed";
    } else if (child.connection->detachClosed(opening.route())) {
      // SQLite closed this root while the child was idle. Release
      // only its association, then take the normal drain and verified
      // reinstall path, even if the process generation hasn't changed.
      writer.child.reset();
      opening.detached->store(true, std::memory_order_release);
      needsRoot = true;
      refusal.notReady = true;
    } else {
      refusal.generationMustClose = true;
    }
    return refusal;
  }
  // Refuse this open while its old write settles. Rotating the shared
  // process here would interrupt healthy objects on the same channel.
  if (child.connection->unconfirmed(opening.route())) {
    refusal.reason = "a previous write is still unconfirmed";
    child.connection->close(opening.route());
    return refusal;
  }
  if (!writer.accepting()) return stale();
  if (writer.definitionDeadline || (writer.definition && *writer.definition != definition))
    return writer.drainingDefinition(false);
  writer.definition = std::move(definition);
  // The first dispatch and every uncertain transition stay under LOG.
  // Publish only after an earlier event actually left for this process.
  // Thus dropping a local claim never has to decide the first-sent bit.
  if (opening.activation && writer.holds->dispatched && !writer.home->sockets &&
      writer.home->relays.use_count() == 1 && !reopening.contains(key) &&
      child.connection->stableRoot(opening.route())) {
    opening.activation->publish(*writer.definition);
  }
  KJ_REQUIRE(requests.emplace(hold, Request{writer.holds, found->second, std::move(key)}).second);
  ++child.requests;
  ++writer.holds->ordinary;
  return {};
}

WriterHost::Writer* WriterHost::socketWriter(const DurableLog::ObjectIdentity& object, uint64_t generation) {
  auto it = streams.find(databasePrefix({{object.namespaceId, object.objectId}, 0}));
  if (it == streams.end()) return nullptr;
  auto& writer = *it->second;
  auto child = writer.child.lock();
  if (!child || child->ending || child->draining || child->generation != generation ||
      !child->connection->ready() || child->connection->failed() || writer.installing ||
      writer.definitionDeadline || (!writer.holds->count() && !writer.holds->dispatched) ||
      !writer.accepting() || !writer.matches(object))
    return nullptr;
  return &writer;
}

kj::Own<void> WriterHost::holdConnection(const DurableLog::ObjectIdentity& object,
    const std::string& processId, uint64_t generation) {
  auto writer = socketWriter(object, generation);
  if (!writer || writer->opening->process.processId != processId) return {};
  writer->opening->seal();
  return kj::heap<decltype(writer->home->relays)>(writer->home->relays);
}

std::optional<DurableLog::SocketOpenAuthority> WriterHost::authorizeSocketOpen(
    const DurableLog::ObjectIdentity& object, uint64_t generation, uint64_t openId) {
  auto writer = socketWriter(object, generation);
  if (!writer || !writer->child.lock()->connection->attached(writer->opening->route(), openId))
    return std::nullopt;
  writer->opening->seal();
  if (!writer->home->sockets) writer->home->sockets = std::make_shared<DurableLog::SocketTransitions>();
  return DurableLog::SocketOpenAuthority{writer->opening->process.processId, writer->home->sockets};
}

std::vector<std::string> WriterHost::closeNamespaces(const std::vector<std::string>& namespaces, bool reset) {
  std::set<std::string> requested(namespaces.begin(), namespaces.end()), pending;
  // A replacement can be between the old stream's removal and the
  // new stream's registration. Maintenance must still see this root.
  for (auto& [_, opening]: reopening) {
    if (requested.contains(opening.namespaceId)) {
      opening.closing = true;
      pending.insert(opening.namespaceId);
    }
  }
  for (auto& [_, stream]: streams) {
    const auto& ns = stream->opening->space.namespaceId;
    if (!requested.contains(ns)) continue;
    stream->opening->seal();
    stream->closing = true;
    // A local claim pins this root, not its Process. An exit can drop
    // the last process reference before the execution reports its end.
    if (stream->holds->count()) {
      pending.insert(ns);
      continue;
    }
    auto child = stream->child.lock();
    if (!child) continue;
    // A relay cannot delay the close request. Do not tell maintenance
    // the root is free while either its open or a live relay remains.
    if (child->ending || stream->installing ||
        !child->connection->close(stream->opening->route(), reset) || stream->home->relays.use_count() > 1)
      pending.insert(ns);
  }
  std::vector<std::string> closed;
  for (auto& ns: namespaces) {
    for (auto& [_, child]: children) {
      if (child->connection && !child->connection->closePreserved(
          [&](const TermRecord& held) { return held.shard.namespaceId == ns; })) pending.insert(ns);
    }
    if (!pending.contains(ns)) closed.push_back(ns);
  }
  return closed;
}

Pending WriterHost::unconfirmed(DataAccounting& accounting) const {
  Pending total{};
  for (const auto& [_, writer]: streams) {
    if (!writer->stream) continue;
    // The stream stays here through detach and settlement. Each database
    // appears once, even when a facet shares the root's size account.
    auto& stream = *writer->stream;
    accounting.add(stream.sizes(), writer->opening->space.shards, stream.owner());
    accounting.observeSmallLogs(writer->opening->db(), stream.smallLogs());
    auto pending = stream.owner().unconfirmed();
    total.count += pending.count;
    total.bytes += pending.bytes;
    total.oldestAgeMs = std::max(total.oldestAgeMs, pending.oldestAgeMs);
  }
  return total;
}

void WriterHost::release(uint64_t hold, bool sent) {
  auto entry = requests.extract(hold);
  if (entry.empty()) return;
  auto& request = entry.mapped();
  auto it = streams.find(request.key);
  --request.holds->ordinary;
  request.holds->dispatched |= sent;
  if (it != streams.end() && it->second->holds == request.holds) {
    auto& writer = *it->second;
    if (!writer.holds->count() && !writer.holds->dispatched) {
      writer.definition.reset();
      writer.definitionDrain = nullptr;
      writer.definitionDeadline.reset();
    }
  }
  --request.child->requests;
  request.child->check();
}

kj::Promise<void> WriterHost::attached(Opening expected) {
  auto& writer = *streams.at(databasePrefix(expected->db()));
  KJ_REQUIRE(writer.opening == expected && !writer.installing && writer.accepting());
  return writer.attached.addBranch();
}

// While the scheduler blocks new routes, let a request already at the
// child return its hold before the irreversible confirmation fence.
// Bound the wait: a write that needs a missing vote must still drain.
kj::Promise<void> WriterHost::quiesce(std::shared_ptr<const TermRecord> term, std::string partner) {
  KJ_REQUIRE(bool(term) == partner.empty());
  for (auto& [_, writer]: streams) {
    auto& open = writer->opening->winner;
    if (term ? open == *term : std::ranges::find(open.partners, partner) != open.partners.end())
      writer->opening->seal();
  }
  if (!term) {
    for (auto& [_, writer]: streams) {
      if (writer->stream) writer->stream->owner().partnerStopping(partner);
    }
  }
  auto until = timer.now() + 250 * kj::MILLISECONDS;
  while (timer.now() < until) {
    bool busy = false;
    for (auto& [_, writer]: streams) {
      if (!writer->holds->count() && !writer->installing) continue;
      auto& open = writer->opening->winner;
      if (term ? open == *term : std::ranges::find(open.partners, partner) != open.partners.end()) {
        busy = true;
        break;
      }
    }
    if (!busy) co_return;
    co_await timer.afterDelay(5 * kj::MILLISECONDS);
  }
}

// The shard takes no more writes and counts no more votes for this term. A
// write that is inside already keeps its request open until it has an answer,
// and that request may belong to another database than the one that drains
// first. So upload every tail before waiting for any request: what is in the
// bucket is confirmed (§6.1). A write that finds the store silent runs into its
// own deadline.
kj::Promise<void> WriterHost::answerWaiting(std::shared_ptr<const TermRecord> term) {
  const auto until = timer.now() + log.settings.config.confirmTimeoutMs * kj::MILLISECONDS;
  auto finish = [this, until](std::shared_ptr<Writer> writer) -> kj::Promise<void> {
    auto& stream = *writer->stream;
    auto waiting = [&] {
      auto& log = stream.owner();
      return log.answering() || (log.granted() && writer->root().holds->count());
    };
    stream.close();
    while (waiting() && !writer->retired && timer.now() < until && writer->leased()) {
      co_await stream.publish();
      if (waiting()) co_await timer.afterDelay(5 * kj::MILLISECONDS);
    }
  };
  kj::Vector<kj::Promise<void>> tails;
  for (auto& [_, writer]: streams) {
    if (!writer->stream || writer->installing || writer->draining || writer->retired ||
        writer->opening->winner != *term || !writer->opening->admission.expired()) continue;
    // The drain reports a failed upload and tries it again.
    tails.add(finish(writer).catch_([](kj::Exception&&) {}));
  }
  co_await kj::joinPromises(tails.releaseAsArray());
}

std::shared_ptr<const CarriedDatabase> WriterHost::carried(const Database& db, Term home,
    const std::optional<std::string>& channel) const {
  const auto name = durableHostName(db.object.namespaceId, db.object.objectId, home);
  for (auto& [id, child]: children) {
    if ((channel && id != *channel) || !child->connection || child->ending || child->draining) continue;
    auto ledger = child->connection->keptLedger(name, db);
    if (!ledger) continue;
    auto& writer = *std::static_pointer_cast<Writer>(ledger);
    if (!writer.stream) continue;
    auto result = writer.stream->carry(writer.opening->cut);
    auto reason = std::get_if<const char*>(&result);
    // Without a channel it is only a question for the size.
    if (channel) {
      auto fields = "\"database\":" + json::quote(databasePrefix(db)) +
          ",\"term\":" + std::to_string(writer.opening->term()) + ",\"open\":" +
          (child->connection->available(writer.opening->route()) ? "true" : "false");
      if (reason) fields += ",\"reason\":" + json::quote(*reason);
      log.log(reason ? "database-not-carried" : "database-carried", fields);
    }
    if (reason) return nullptr;
    return std::make_shared<const CarriedDatabase>(std::move(std::get<CarriedDatabase>(result)));
  }
  return nullptr;
}

kj::Promise<uint64_t> WriterHost::drain(Opening expected, bool continuing,
    std::function<void(Opening)> retireSockets) {
  auto key = databasePrefix(expected->db());
  auto& writer = *streams.at(key);
  KJ_REQUIRE(writer.opening == expected && !writer.installing && !writer.draining &&
      expected->admission.expired() && writer.leased(), "owner still bound or unavailable");
  if (writer.retired) co_return *writer.retired;
  // A client waiting on this stream holds a request. Stop its reply
  // before testing for outstanding requests, or the drain waits on itself.
  writer.opening->seal();
  writer.stream->stop();
  writer.draining = true;
  KJ_DEFER(writer.draining = false);
  auto until = timer.now() + log.settings.config.confirmTimeoutMs * kj::MILLISECONDS;
  // A relay is a lifetime token, not an in-flight event. It may
  // cross O2 with its exact open, but never a cold retirement.
  while (writer.holds->count() && timer.now() < until && writer.leased())
    co_await timer.afterDelay(5 * kj::MILLISECONDS);
  KJ_REQUIRE(writer.leased() && !writer.holds->count(), "owner is still in use");
  auto child = writer.child.lock();
  const char* obstacle = nullptr;
  auto open = [&](Writer& member) { return child->connection->available(member.opening->route()); };
  auto eligible = [&](Writer& member) {
    auto parked = [&] {
      return member.home->sockets && member.home->sockets->parkedOpen.load(std::memory_order_acquire);
    };
    obstacle = !child || child->ending || member.child.lock() != child ? "its process has gone" :
        member.installing || member.closing || member.selecting ? "it is being opened or closed" :
        member.holds->count() ? "a request came in" :
        member.definitionDeadline ? "new code replaces it" :
        parked() || (!open(member) && member.home->relays.use_count() != 1) ? "its sockets are parked" :
        child->connection->canContinue(member.opening->route()) ? nullptr :
        open(member) ? "a write or a close is under way" : "its file cannot be opened again";
    return !obstacle;
  };
  // CONTROL fences the whole tree and drains in database order. Decide
  // at the root, before preserving any open, then recheck each child.
  bool keep = continuing && eligible(writer);
  if (writer.parent) {
    keep = keep && writer.root().preserving && eligible(writer.root());
  } else if (keep) {
    for (auto it = streams.upper_bound(key); it != streams.end(); ++it) {
      auto& member = *it->second;
      if (member.opening->db().object != expected->db().object) break;
      if (&member.root() != &writer || !eligible(member)) {
        keep = false;
        break;
      }
      // A closed one is opened when it is used.
      if (!open(member)) continue;
      auto handle = member.handle();
      writer.home->pendingFacets[handle->database.number] = handle;
    }
  }
  // The next opening reads it from the bucket again.
  if (continuing && !keep) log.log("database-not-kept", "\"database\":" + json::quote(key) +
      ",\"term\":" + std::to_string(expected->term()) +
      ",\"reason\":" + json::quote(obstacle ? obstacle : "its root was not kept"));
  auto retire = [&](Writer& member) -> kj::Promise<void> {
    auto process = member.child.lock();
    auto input = member.opening;
    // The child may need CLOSE to finish. Conversely an idle relay
    // can outlive a failed child write and never send another frame.
    // Ask both ends to close before waiting for their actual releases.
    if (continuing && !member.parent && member.home->relays.use_count() != 1) {
      retireSockets(input);
      if (process && !process->ending) process->connection->close(input->route());
    }
    while (member.home->relays.use_count() != 1 && timer.now() < until && writer.leased())
      co_await timer.afterDelay(5 * kj::MILLISECONDS);
    KJ_REQUIRE(writer.leased() && member.home->relays.use_count() == 1, "owner is still in use");
    if (process) {
      KJ_REQUIRE(!process->ending && (!member.parent ||
          member.root().opening->detached->load(std::memory_order_acquire)), "owner still bound or unavailable");
      auto connection = process->connection;
      co_await timer.timeoutAfter(log.settings.config.confirmTimeoutMs * kj::MILLISECONDS,
          connection->retire(input->route()));
      member.child.reset();
      input->detached->store(true, std::memory_order_release);
      KJ_REQUIRE(writer.leased() && !member.holds->count() && member.home->relays.use_count() == 1);
    }
    member.preserving = false;
  };
  if (!keep) {
    // The root's pin may already be retired when a child closes.
    // Undo the keep, including previously preserved siblings, before
    // draining this and the remaining pins cold. The current facet
    // still owns its ledger even though the root no longer owns one.
    if (writer.parent && writer.root().preserving) co_await retire(writer.root());
    co_await retire(writer);
  }
  // Eviction cannot discard an unresolved clear or let a replacement
  // process reuse a name while permanent marks remain outstanding.
  KJ_REQUIRE(writer.parent != nullptr || !writer.cuts->pendingFacets(expected->db().object, expected->term()),
      "facet deletion is still pending");
  KJ_REQUIRE(keep || (writer.opening == expected && writer.child.expired() && !writer.holds->count() &&
      writer.writes->empty()), "writer still has unsettled records");
  KJ_REQUIRE(writer.leased(), "expired writer settlement");
  co_await writer.stream->drain();
  KJ_REQUIRE(writer.leased() && writer.stream->owner().drained());
  writer.checkCharge();
  auto through = writer.stream->sizes().current().through;
  if (keep) {
    auto& history = expected->image->history;
    auto checksum = through == history.plan().through ? history.checksum() : writer.stream->checksumAt(through);
    KJ_REQUIRE(!child->ending && child->connection, "process ended during continuation");
    child->connection->preserve(expected->route(), {streams.at(key), checksum, writer.definition, writer.home});
    writer.preserving = true;
  }
  growth.evictDatabase(expected->db());
  writer.retired = through;
  co_return through;
}

// A replaced term or registration cannot drain as owner. Reaping joins
// the socket reader, but outstanding request and relay holds may still
// refer to the slot. Validate every old writer before detaching any.
// Confirmed, unuploaded records stay charged on the shared node account.
// The independent publisher must prove coverage before OPEN or release.
kj::Promise<void> WriterHost::settleFenced(SessionStart start, std::shared_ptr<const TermRecord> previous,
    std::function<bool()> current) {
  KJ_REQUIRE(previous->owner == start.local || (previous->owner.nodeId == start.local.nodeId &&
      previous->owner.nodeEpoch < start.local.nodeEpoch && previous->partners.empty() &&
      !previous->confirmations), "unrelated fenced holder");
  auto unused = [&](const Writer& writer) {
    auto& input = *writer.opening;
    bool registration = previous->owner == start.local
        ? !input.start.epoch.owner_before(start.epoch) && !start.epoch.owner_before(input.start.epoch)
        : !input.start.current();
    return current() && input.winner == *previous && input.start.local == previous->owner &&
        registration && input.owner.expired() &&
        input.admission.expired() && !writer.installing && writer.child.expired() && !writer.holds->count() &&
        writer.home->relays.use_count() == 1;
  };
  for (auto& [_, child]: children) {
    if (child->connection) {
      KJ_REQUIRE(child->connection->closePreserved([&](const TermRecord& held) {
        return held.shard == previous->shard;
      }), "previous SQLite open still in use");
    }
  }
  // Pin the entire set before the first wait. A cancelled attempt can
  // retry a settled prefix, but must never erase a later registration.
  std::vector<Writer*> previousWriters;
  for (auto& [_, slot]: streams) {
    if (slot->opening->winner.shard != previous->shard) continue;
    KJ_REQUIRE(!slot->draining && unused(*slot), "previous writer still in use");
    previousWriters.push_back(slot.get());
  }
  {
    for (auto* writer: previousWriters) {
      writer->opening->seal();
      writer->draining = true;
    }
    KJ_DEFER(for (auto* writer: previousWriters) writer->draining = false);
    for (auto* writer: previousWriters) {
      writer->stream->stop();
      co_await writer->stream->joinMaintenance();
    }
    KJ_REQUIRE(current(), "previous writer settlement expired");
    for (auto* writer: previousWriters) {
      KJ_REQUIRE(unused(*writer) && writer->writes->empty() && !writer->stream->sizes().writesPending() &&
          !writer->stream->owner().pending().count, "previous writer needs exclusive reconciliation");
      if (!writer->retired) writer->checkCharge();
    }
  }
  for (auto* writer: previousWriters) {
    auto& db = writer->opening->db();
    if (!writer->retired) growth.evictDatabase(db);
    streams.erase(databasePrefix(db));
  }
}

// The fields of the writers that keep a later registration waiting.
std::string WriterHost::inUse() const {
  size_t processes = 0, requests = 0, relays = 0, installing = 0, draining = 0;
  for (auto& [_, slot]: streams) {
    processes += !slot->child.expired();
    requests += slot->holds->count();
    relays += slot->home->relays.use_count() - 1;
    installing += slot->installing;
    draining += slot->draining;
  }
  return "\"writers\":" + std::to_string(streams.size()) + ",\"processes\":" + std::to_string(processes) +
      ",\"requests\":" + std::to_string(requests) + ",\"relays\":" + std::to_string(relays) +
      ",\"installing\":" + std::to_string(installing) + ",\"draining\":" + std::to_string(draining) +
      ",\"reopening\":" + std::to_string(reopening.size());
}

std::string WriterHost::endingJson() const {
  if (!ending) return "null";
  return "{\"waitedMs\":" + std::to_string((timer.now() - *ending) / kj::MILLISECONDS) + "," + inUse() + "}";
}

// Every writer here belongs to an earlier registration: the lost one
// released all of its openings and the next one installs none before its
// owner scan. End each writer as a daemon exit would: stop it, wait until
// its process has gone and no request, relay or installation refers to
// it, join its publication work, then drop it together with the old node
// account. Its journal stays on disk for the scan that follows, queued
// behind its last file job. Records it confirmed are recovered from there,
// as after a daemon start; nothing settled in memory is carried over.
// The lost lease reset the durable processes and closed their WebSockets
// (watchShardOwnership in main.c++); this waits for that to take effect.
kj::Promise<bool> WriterHost::endRegistration(std::function<bool()> current) {
  auto idle = [](const Writer& writer) {
    return writer.child.expired() && !writer.installing && !writer.draining && !writer.holds->count() &&
        writer.home->relays.use_count() == 1;
  };
  auto settled = [&] {
    for (auto& [_, child]: children) {
      if (child->connection && !child->connection->closePreserved([](const TermRecord&) { return true; }))
        return false;
    }
    return reopening.empty() &&
        std::all_of(streams.begin(), streams.end(), [&](auto& row) { return idle(*row.second); });
  };
  // A newer call takes the report over. Joins below may overlap with an
  // older call that is still in them; each join can be awaited by both.
  const auto since = timer.now();
  ending = since;
  KJ_DEFER(if (ending == since) ending.reset());
  auto report = since + 5 * kj::SECONDS;
  // Writers removed during a join (a finished drain or a facet stop that
  // forgets its writer) are simply gone; any still here is ended below.
  std::set<const Writer*> joined;
  std::vector<std::shared_ptr<Writer>> kept;
  while (true) {
    for (auto& [_, slot]: streams) {
      KJ_REQUIRE(!slot->opening->start.current(), "writer of the current registration");
      if (slot->stream && !joined.contains(slot.get())) slot->stream->stop();
    }
    while (!settled()) {
      if (!current()) co_return false;
      if (timer.now() >= report) {
        log.log("writers-ending", "\"waitedMs\":" + std::to_string((timer.now() - since) / kj::MILLISECONDS) +
            "," + inUse());
        report = timer.now() + 30 * kj::SECONDS;
      }
      co_await timer.afterDelay(100 * kj::MILLISECONDS);
    }
    std::vector<std::shared_ptr<Writer>> next;
    for (auto& [_, slot]: streams) if (!joined.contains(slot.get())) next.push_back(slot);
    if (next.empty()) break;
    for (auto& slot: next) {
      joined.insert(slot.get());
      kept.push_back(slot);
      if (slot->stream) co_await slot->stream->joinMaintenance();
    }
    if (!current()) co_return false;
  }
  for (auto& [_, slot]: streams) {
    if (!slot->retired) growth.evictDatabase(slot->opening->db());
  }
  streams.clear();
  budget.reset();
  co_return true;
}

// CONTROL has withdrawn every opening of this namespace. Even an evicted
// database can still have an unpublished suffix in the owner journal.
kj::Promise<void> WriterHost::releaseDeleted(SessionStart start, std::string id,
    std::shared_ptr<NodeUploadBudget> uploads) {
  auto current = [&] { return start.current() && log.holdsDataEpoch(start.local.nodeEpoch); };
  KJ_REQUIRE(current() && uploads && (!budget || budget == uploads), "obsolete namespace upload account");
  catalog::BucketSource<ObjectStore>::Records reader(*log.store);
  co_await releaseNamespaceSizes(growth, reader, registrations.at(id),
      [&](DeletionBasis basis) -> kj::Promise<void> {
    // CLOSE of the root orders the child's final deliveries for its facets.
    // A replacement between detach and installation is covered here too.
    // The tenant is gone, so the close does not wait for the objects' work:
    // a request that streams or holds a socket would keep it waiting for ever.
    const auto timeout = log.settings.config.confirmTimeoutMs * kj::MILLISECONDS;
    const auto deadline = timer.now() + timeout;
    while (current() && closeNamespaces({id}, true).empty()) {
      KJ_REQUIRE(timer.now() < deadline, "deleted namespace close timed out");
      co_await timer.atTime(std::min(deadline, timer.now() + 20 * kj::MILLISECONDS));
    }
    KJ_REQUIRE(current(), "lost registration while closing deleted namespace");
    std::vector<std::shared_ptr<Writer>> members;
    for (auto& [_, slot]: streams) {
      if (slot->opening->space.namespaceId != id) continue;
      KJ_REQUIRE(!slot->installing && !slot->draining && !slot->holds->count() &&
          slot->home->relays.use_count() == 1 &&
          slot->opening->owner.expired() && slot->opening->admission.expired(),
          "deleted namespace still in use");
      members.push_back(slot);
    }
    for (auto& writer: members) {
      writer->opening->seal();
      writer->draining = true;
    }
    KJ_DEFER(for (auto& writer: members) writer->draining = false);
    for (auto& writer: members) {
      auto input = writer->opening;
      if (auto child = writer->child.lock()) {
        KJ_REQUIRE(!child->ending && child->connection);
        auto connection = child->connection;
        co_await timer.timeoutAfter(timeout, connection->retire(input->route()));
        writer->child.reset();
        input->detached->store(true, std::memory_order_release);
      }
      writer->stream->stop();
      co_await timer.timeoutAfter(timeout, writer->stream->joinMaintenance());
      KJ_REQUIRE(current() && writer->writes->empty() && !writer->stream->sizes().writesPending() &&
          !writer->stream->owner().pending().count, "unsettled deleted writer");
    }
    // This file job runs behind any admitted work, including cancelled
    // callers. It persists terminal decisions before trimming old records.
    co_await log.reclaimOwners(start, id, basis, uploads);
    KJ_REQUIRE(current(), "expired namespace settlement");
    for (auto& writer: members) {
      streams.erase(databasePrefix(writer->opening->db()));
    }
  });
  registrations.erase(id);
  log.dropDatabases(id);
  if (log.usageWake.get() && log.usageWake->isWaiting()) log.usageWake->fulfill();
}

void WriterHost::closePreserved(const TermRecord& released) {
  for (auto& [_, child]: children) {
    if (!child->connection) continue;
    // Idle actors may skip several terms. Never close a later winner
    // if LOG receives the release after another opening.
    child->connection->closePreserved([&](const TermRecord& held) {
      return held.shard == released.shard && held.owner == released.owner &&
          held.instance == released.instance && held.number <= released.number;
    });
  }
}

// Receiving the drain result and dropping an unserved selection are
// separate events from channel EOF. Only the exact opening may remove
// its entry. An unanswered drain can be asked again.
void WriterHost::forget(Opening expected) {
  auto it = streams.find(databasePrefix(expected->db()));
  if (it == streams.end() || it->second->opening != expected || it->second->installing ||
      it->second->draining) return;
  if (!it->second->retired) {
    KJ_REQUIRE(expected->owner.expired() && !expected->served->load(), "lost live writer registration");
    if (auto child = it->second->child.lock(); child && child->connection) {
      auto& writer = *it->second;
      writer.stream->stop();
      child->connection->cancelInstall(expected->route(),
          {it->second, expected->image->history.checksum(), writer.definition, writer.home});
    }
    growth.evictDatabase(expected->db());
  }
  streams.erase(it);
}

}  // namespace coworkerd::data

namespace coworkerd {

template <> inline constexpr bool crossesLoops<data::DatabaseSize> = plainStruct<data::DatabaseSize>;
template <> inline constexpr bool crossesLoops<data::WriterOpening> = plainStruct<data::WriterOpening>;
template <> inline constexpr bool crossesLoops<data::Database> = plainStruct<data::Database>;
template <> inline constexpr bool crossesLoops<data::CarriedDatabase> = plainStruct<data::CarriedDatabase>;
// The same synchronized account that WriterOpening carries. No writer
// may have opened yet after CONTROL restored a new registration.
template <> inline constexpr bool crossesLoops<std::shared_ptr<data::NodeUploadBudget>> = true;
template <> inline constexpr bool crossesLoops<data::FacetHandle> = plainStruct<data::FacetHandle>;

template <> inline constexpr bool crossesLoops<data::TermRecord> = plainStruct<data::TermRecord>;

kj::Promise<void> data::NodeGrant::settlePreviousWriters(TermRecord previous) const {
  auto key = std::make_pair(shard.namespaceId, shard.number);
  auto current = [&] {
    return live() && previous.shard == shard && previous.owner.nodeId == local.nodeId &&
        previous.owner.nodeEpoch < local.nodeEpoch && previous.partners.empty() &&
        !node->openings.contains(key) && node->revocations &&
        node->revocations->isRevoked(shard, previous.number);
  };
  // The inventory of this registration was built after every writer of
  // the earlier ones had ended (LogSide::restoreOwners).
  KJ_REQUIRE(current() && node->retained && node->uploads && !node->restoredAt.expired() &&
      node->restoredAt.lock() == node->peers.ticket(local).lock(), "missing exclusive owner inventory");
  co_return;
}

kj::Promise<void> DurableLogPort::settleFencedWriters(data::SessionStart start,
    std::shared_ptr<const data::TermRecord> previous) {
  return end.ask<void>(shared.toLog, [](LogSide& side,
      data::SessionStart start, std::shared_ptr<const data::TermRecord> previous) {
    auto current = [&side, start] {
      return side.dataBound && start.current() && side.requestedEpoch == start.local.nodeEpoch &&
          !start.epoch.owner_before(side.dataStart.epoch) && !side.dataStart.epoch.owner_before(start.epoch) &&
          side.log.holdsDataEpoch(start.local.nodeEpoch) && side.stopping == kj::none;
    };
    KJ_REQUIRE(current(), "expired owner settlement");
    if (!side.writers) return kj::Promise<void>(kj::READY_NOW);
    return side.writers->settleFenced(start, std::move(previous), std::move(current));
  }, start, std::move(previous));
}

void DurableLogPort::LogSide::namespaceDeleted(std::string id) {
  if (localPartner) localPartner->namespaceDeleted(id);
  if (writers && writers->charged(id) && releasing.insert(id).second)
    commands.add(releaseDeleted(std::move(id)));
}

kj::Promise<void> DurableLogPort::LogSide::releaseDeleted(std::string id) {
  KJ_DEFER(releasing.erase(id));
  uint32_t delay = 100;
  while (stopping == kj::none) {
    auto start = dataStart;
    try {
      if (start.current() && log.holdsDataEpoch(start.local.nodeEpoch)) {
        // Leave the deletion observer before dropping the grants it may
        // be iterating. Never call the normal live handover on a deletion.
        using Account = std::shared_ptr<data::NodeUploadBudget>;
        auto uploads = co_await end.ask<Account>(shared.toControl, [](DurableLogPort& port,
            data::SessionStart start, std::string id) -> kj::Promise<Account> {
          auto& node = *port.dataControl;
          KJ_REQUIRE(node.peers.owns(start) && node.peers.ready(start.local) && node.departure.expired());
          co_await node.peers.check(start.local);
          KJ_REQUIRE(node.peers.owns(start) && node.peers.ready(start.local) && node.departure.expired());
          KJ_REQUIRE(bool(node.uploads) && !node.restoredAt.expired() && node.restoredAt.lock() == start.epoch.lock(),
              "missing current owner inventory");
          auto it = node.openings.lower_bound({id, 0});
          while (it != node.openings.end() && it->first.first == id) {
            auto shard = (it++)->first.second;
            node.fenceOpening({id, shard}, UINT64_MAX);
          }
          co_return node.uploads;
        }, start, id);
        co_await writers->releaseDeleted(start, id, std::move(uploads));
        co_return;
      }
    } catch (const kj::Exception& error) {
      KJ_LOG(WARNING, "retrying deleted namespace settlement", id.c_str(), error);
    }
    co_await timer.afterDelay(delay * kj::MILLISECONDS);
    delay = std::min(5000u, delay * 2);
  }
}

kj::Promise<bool> DurableLogPort::LogSide::endWriters(std::function<bool()> current) {
  if (!writers) co_return true;
  co_return co_await writers->endRegistration(std::move(current));
}

template <> inline constexpr bool crossesLoops<data::PeerIdentity> = plainStruct<data::PeerIdentity>;
template <> inline constexpr bool crossesLoops<data::OwnerTransfer> = plainStruct<data::OwnerTransfer>;
template <> inline constexpr bool crossesLoops<data::TransferReply> = plainStruct<data::TransferReply>;

data::WriterHost& DurableLogPort::LogSide::writerHost() {
  if (!writers) {
    // Uploads and cold sibling opens use fresh authority. Synchronous
    // admission, settlement and the client ACK never ask CONTROL.
    writers = std::make_shared<data::WriterHost>(log, timer, [this](data::WriterHost::Opening input, data::OwnerCheck why) {
      return end.ask<bool>(shared.toControl, [](DurableLogPort& port, data::WriterHost::Opening opening,
          data::OwnerCheck why) -> kj::Promise<bool> {
        auto& control = *port.dataControl;
        auto current = [&] { return opening->owns() && control.peers.owns(opening->start); };
        if (!current()) co_return false;
        auto& term = opening->winner;
        if (!control.departure.expired()) {
          co_await control.authorizeDeparture(opening);
          co_return current() && !control.departure.expired();
        }
        auto grant = co_await control.shards.dataGrant(term.shard, term.number);
        if (!current() || grant->registration() != opening->space) co_return false;
        co_return co_await grant->currentOwner(term, why) && current();
      }, std::move(input), why);
    }, [this](data::WriterHost::Opening input) {
      return end.ask<bool>(shared.toControl, [](DurableLogPort& port, data::WriterHost::Opening opening) {
        return port.dataControl->settles(std::move(opening));
      }, std::move(input));
    }, [this](data::WriterHost::Opening input, data::Database db) {
      return end.ask<data::DatabaseSize>(shared.toControl,
          [](DurableLogPort& port, data::WriterHost::Opening root, uint32_t number)
              -> kj::Promise<data::DatabaseSize> {
        auto& control = *port.dataControl;
        KJ_REQUIRE(root->owns() && control.peers.owns(root->start), "expired root during size scan");
        auto grant = co_await control.shards.dataGrant(root->winner.shard, root->winner.number);
        data::Database sibling{root->db().object, number};
        co_return co_await grant->measureSibling(std::move(root), std::move(sibling));
      }, std::move(input), db.number);
    }, [this](data::WriterHost::Opening parent, uint32_t slot, std::string name) {
      return end.ask<void>(shared.toControl, [](DurableLogPort& port, data::WriterHost::Opening input,
          uint32_t slot, std::string name) {
        // Register before the first owner check. The retained branch
        // includes the LOG tree update, not just the bucket replay.
        auto bind = kj::evalLater([&port, input, slot, name = std::move(name)]() mutable {
          return port.end.ask<void>(port.shared.toLog, [](LogSide& side, data::WriterHost::Opening parent,
              uint32_t slot, std::string name) {
            return side.writerHost().bindFacet(std::move(parent), slot, std::move(name));
          }, std::move(input), slot, std::move(name));
        });
        return port.dataControl->selectFacet(std::move(input), slot, kj::mv(bind));
      }, std::move(parent), slot, std::move(name));
    }, [this](data::WriterHost::Opening parent, data::FacetRef handle) {
      return end.ask<void>(shared.toControl, [](DurableLogPort& port, data::WriterHost::Opening input,
          data::FacetRef handle) -> kj::Promise<void> {
        auto& control = *port.dataControl;
        KJ_REQUIRE(input->owns() && control.peers.owns(input->start), "expired facet dispatch");
        auto grant = co_await control.shards.dataGrant(input->winner.shard, input->winner.number);
        KJ_REQUIRE(control.serving->current(input->process.processId, input->process.generation),
            "retired facet generation");
        co_await grant->openFacet(input, std::move(handle));
      }, std::move(parent), std::move(handle));
    }, [this](data::WriterHost::Opening child) {
      return end.ask<void>(shared.toControl, [](DurableLogPort& port, data::WriterHost::Opening input)
          -> kj::Promise<void> {
        auto& control = *port.dataControl;
        KJ_REQUIRE(input->owns() && control.peers.owns(input->start), "expired facet drain");
        auto grant = co_await control.shards.dataGrant(input->winner.shard, input->winner.number);
        co_await grant->drainWriter(input->db(), input->term(), input);
      }, std::move(child));
    }, [this](data::WriterHost::Opening root) {
      return end.ask<std::optional<bool>>(shared.toControl, [](DurableLogPort& port, data::WriterHost::Opening input)
          -> kj::Promise<std::optional<bool>> {
        auto& shard = input->winner.shard;
        return port.dataControl->alarms.hinted(shard.namespaceId, shard.number, input->term(),
            input->db().object.objectId);
      }, std::move(root));
    }, [this](const std::string& name) {
      return end.ask<std::optional<data::PeerIdentity>>(shared.toControl,
          [](DurableLogPort& port, std::string id) { return port.dataPeer(id); }, name);
    }, [this](std::shared_ptr<const data::OwnerTransfer> request) {
      return end.ask<data::TransferReply>(shared.toControl,
          [](DurableLogPort& port, std::shared_ptr<const data::OwnerTransfer> job) {
        return port.transfer(std::move(job));
      }, std::move(request));
    }, [this](data::WriterHost::Opening input) {
      shared.toControl->send([](DurableLogPort& port, data::WriterHost::Opening opening) {
        auto& shards = port.dataControl->shards;
        if (shards.routes && opening->owns() && !opening->admission.expired() &&
            opening->pending->load(std::memory_order_acquire))
          shards.routes->pendingWrite(opening->winner.shard, opening->winner.number);
      }, std::move(input));
    }, [this](data::WriterHost::Opening root) {
      shared.toControl->send([](DurableLogPort& port, data::WriterHost::Opening root) {
        const auto& object = root->db().object;
        const auto& process = root->process;
        if (port.writerCurrent(process.processId, process.generation) && root->owns())
          port.events.resetHome({object.namespaceId, object.objectId, root->space.tenantId,
              process.dataEpoch, root->term(), root->winner.shard.number});
      }, std::move(root));
    });
  }
  return *writers;
}

kj::Promise<void> DurableLogPort::installWriter(std::shared_ptr<const data::WriterOpening> opening) {
  KJ_REQUIRE(bool(dataControl) && dataControl->uploads == opening->uploads && dataControl->peers.owns(opening->start));
  return end.ask<void>(shared.toLog, [](LogSide& side, data::WriterHost::Opening input) {
    auto& start = input->start;
    KJ_REQUIRE(start.current() && start.expected == side.dataStart.expected && start.local == side.dataStart.local &&
        !start.epoch.owner_before(side.dataStart.epoch) && !side.dataStart.epoch.owner_before(start.epoch) &&
        side.requestedEpoch == start.local.nodeEpoch && side.stopping == kj::none, "stale writer epoch");
    return side.writerHost().install(std::move(input));
  }, std::move(opening));
}

kj::Promise<void> data::NodeControl::restoreFacets(std::shared_ptr<const WriterOpening> root) {
  return port.end.ask<void>(port.shared.toLog, [](DurableLogPort::LogSide& side,
      std::shared_ptr<const WriterOpening> input) {
    return side.writerHost().restoreFacets(std::move(input));
  }, std::move(root));
}

void DurableLogPort::useWriterChannels() {
  KJ_REQUIRE(bool(dataControl) && !writerChannels, "bind data hooks before installing the writer receiver");
  dataControl->shards.useDataRoutes();
  writerChannels = true;
}

bool DurableLogPort::writerCurrent(const std::string& processId, uint64_t generation) const {
  return dataControl && dataControl->serving->current(processId, generation);
}

bool DurableLogPort::writerLost(const std::string& processId, uint64_t generation) const {
  return dataControl && dataControl->serving->lost(processId, generation);
}

void DurableLogPort::writerStarted(std::string channel, uint64_t generation, uint32_t pid, kj::OwnFd nodeEnd) {
  KJ_REQUIRE(writerChannels);
  dataControl->serving->started(channel, generation);
  shared.toLog->send([](LogSide& side, std::string channel, uint64_t generation, uint32_t pid, kj::OwnFd fd) {
    KJ_REQUIRE(side.stopping == kj::none);
    // A reservation may already have left LOG to join the long open
    // when EOF arrives. Wake those callers too, before process exit.
    auto lost = [&side, channel] {
      side.shared.toControl->send([](DurableLogPort& port, std::string id) {
        if (port.dataControl) port.dataControl->serving->ended(id, /*channelLost=*/true);
      }, channel);
    };
    side.commands.add(side.writerHost().launch(std::move(channel), generation, pid, kj::mv(fd), std::move(lost)));
  }, std::move(channel), generation, pid, kj::mv(nodeEnd));
}

DurableLogPort::ObjectReservation DurableLogPort::LogSide::reserveWriter(
    const DurableLog::ObjectIdentity& object, const std::string& processId, uint64_t generation,
    std::string definition) {
  auto number = ++lastObjectHold;
  bool needsRoot = false;
  auto status = writerHost().reserve(number, object, processId, generation, std::move(definition), needsRoot);
  ObjectReservation answer{std::move(status), {}, needsRoot};
  if (answer.ready) {
    answer.hold = ObjectHold(LoopHandle<LogSide, bool>(shared.toLog, [](LogSide& side, uint64_t number, bool sent) {
      side.writers->release(number, sent);
    }, number, false));
  }
  return answer;
}

kj::Promise<void> DurableLogPort::writerAttached(std::shared_ptr<const data::WriterOpening> opening) {
  return end.ask<void>(shared.toLog, [](LogSide& side, data::WriterHost::Opening input) {
    KJ_REQUIRE(bool(side.writers));
    return side.writers->attached(std::move(input));
  }, std::move(opening));
}

kj::Promise<void> DurableLogPort::quiesceWriters(
    std::shared_ptr<const data::TermRecord> term, std::string partner) {
  return end.ask<void>(shared.toLog, [](LogSide& side, std::shared_ptr<const data::TermRecord> term,
      std::string partner) {
    if (!side.writers) return kj::Promise<void>(kj::READY_NOW);
    return side.writers->quiesce(std::move(term), std::move(partner));
  }, std::move(term), std::move(partner));
}

kj::Promise<void> DurableLogPort::answerWaiting(std::shared_ptr<const data::TermRecord> term) {
  return end.ask<void>(shared.toLog, [](LogSide& side, std::shared_ptr<const data::TermRecord> term) {
    return side.writers ? side.writers->answerWaiting(std::move(term)) : kj::Promise<void>(kj::READY_NOW);
  }, std::move(term));
}

kj::Promise<std::shared_ptr<const data::CarriedDatabase>> DurableLogPort::carriedDatabase(
    data::Database db, data::Term home, std::optional<std::string> channel) {
  using Carried = std::shared_ptr<const data::CarriedDatabase>;
  return end.ask<Carried>(shared.toLog, [](LogSide& side, data::Database db, data::Term home,
      std::optional<std::string> channel) -> kj::Promise<Carried> {
    co_return side.writers ? side.writers->carried(db, home, channel) : nullptr;
  }, std::move(db), home, std::move(channel));
}

kj::Promise<uint64_t> DurableLogPort::drainWriter(std::shared_ptr<const data::WriterOpening> opening,
    bool continuing) {
  return end.ask<uint64_t>(shared.toLog, [](LogSide& side, data::WriterHost::Opening input, bool keep) {
    KJ_REQUIRE(bool(side.writers));
    return side.writers->drain(std::move(input), keep, [&side](data::WriterHost::Opening root) {
      side.shared.toControl->send([](DurableLogPort& port, data::WriterHost::Opening root) {
        const auto& object = root->db().object;
        const auto& process = root->process;
        port.events.retireSockets({object.namespaceId, object.objectId, root->space.tenantId,
            process.dataEpoch, root->term(), root->winner.shard.number}, process.processId, process.generation);
      }, std::move(root));
    });
  }, std::move(opening), continuing);
}

void DurableLogPort::closePreserved(std::shared_ptr<const data::TermRecord> released) {
  shared.toLog->send([](LogSide& side, std::shared_ptr<const data::TermRecord> term) {
    if (side.writers) side.writers->closePreserved(*term);
  }, std::move(released));
}

void DurableLogPort::forgetWriter(std::shared_ptr<const data::WriterOpening> opening) {
  shared.toLog->send([](LogSide& side, data::WriterHost::Opening input) {
    if (side.writers) side.writers->forget(std::move(input));
  }, std::move(opening));
}

}  // namespace coworkerd
