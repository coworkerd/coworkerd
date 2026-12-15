#include "writer-host.h"
#include "node-grant.h"
#include "shard-state.h"
#include "../durable-log-port.h"
#include "../durable-shards.h"
#include "../root-objects.h"

namespace coworkerd::data {

bool WriterOpening::owns() const {
  return start.current() && !owner.expired() && !revocations->isRevoked(winner.shard, term());
}

WriterRoute WriterOpening::route() const {
  auto& object = db().object;
  KJ_REQUIRE(process.dataEpoch && !db().number);
  auto ref = makeRootStorageRef(object.namespaceId, object.objectId, process.dataEpoch);
  return {durableHostName(ref.namespaceId, ref.objectId, ref.dataEpoch), ref.uniqueKey, ref.storageId};
}

struct WriterHost::Process {
  explicit Process(uint32_t pid, uint64_t generation)
      : connection(std::make_unique<ProcessWriters>(pid, generation)) {}
  std::unique_ptr<ProcessWriters> connection;
  size_t writers = 0;
  bool started = false;
};

struct WriterHost::Writer final: OwnerIO {
  WriterHost& host;
  Opening opening;
  std::shared_ptr<ShardOpenings> cuts;
  std::shared_ptr<CheckpointBinding> checkpoint = std::make_shared<CheckpointBinding>();
  std::shared_ptr<OwnerStream> stream;
  std::unique_ptr<ObjectSize> sizes;
  std::unique_ptr<OwnerWrites> writes;
  kj::PromiseFulfillerPair<void> handshake = kj::newPromiseAndFulfiller<void>();
  kj::ForkedPromise<void> attached = kj::mv(handshake.promise).fork();
  bool installing = true, draining = false;
  std::optional<uint64_t> retired;

  Writer(WriterHost& host, Opening input): host(host), opening(std::move(input)) {
    auto& first = *opening;
    auto& db = first.db();
    auto term = first.term();
    KJ_REQUIRE(!db.number && first.winner.partners.empty() && !first.image->recovered.database.through &&
        !first.image->recovered.database.pageCount && first.cut.start == 1 &&
        first.winner.owner == first.start.local && first.space.namespaceId == db.object.namespaceId &&
        first.process.dataEpoch &&
        first.process.policy.singleRequestBytes == DEFAULT_ENCODED_SMALL_LOG_LIMIT &&
        leased(), "ineligible first root writer");
    cuts = std::make_shared<ShardOpenings>(first.winner.shard, first.space.shards, first.cut.term);
    cuts->answered({db, first.cut}, first.cut.term);
    if (first.cut.term != term) cuts->partnersChanged(first.cut.term, term);
    host.growth.bindNamespace(db.object.namespaceId, first.space.tenantId);
  }

  ~Writer() noexcept override = default;

  bool leased() const {
    return opening->owns() && host.log.holdsDataEpoch(opening->start.local.nodeEpoch);
  }
  bool accepting() const {
    auto& owners = host.log.catalog.namespaces;
    if (owners) {
      auto it = owners->find(opening->space.namespaceId);
      if (it == owners->end() || !it->second.active() ||
          it->second.tenant != opening->space.tenantId || it->second.shards != opening->space.shards ||
          it->second.isDatabase() != (opening->space.kind == state::NamespaceRegistration::DATABASE))
        return false;
    }
    return !opening->admission.expired() && leased() && !draining && !retired &&
        (installing || opening->served->load(std::memory_order_acquire));
  }
  void quota() {
    auto& tenant = opening->space.tenantId;
    auto limit = host.log.catalog.quotaBytes(tenant);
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
  bool openAndLeased(const TermRecord& record) const override {
    return record == opening->winner && leased();
  }
  uint64_t monotonicMs() const override {
    return (host.timer.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS;
  }
  kj::Promise<void> waitUntil(uint64_t until) override {
    return host.timer.atTime(kj::origin<kj::TimePoint>() + until * kj::MILLISECONDS);
  }
  kj::Promise<void> flush(const Commit& entry) override {
    KJ_REQUIRE(leased() && entry.database == opening->db() && entry.term == opening->term());
    return kj::READY_NOW;
  }
  std::string oldPage(uint64_t, uint32_t) override { KJ_UNREACHABLE; }
  kj::Promise<void> ensureFacet(Database, Term) override { KJ_UNREACHABLE; }
  kj::Promise<void> send(std::string, const Commit&, bool) override { KJ_UNREACHABLE; }
  void uploaded(std::string, const Database&, Term, uint64_t) override { KJ_UNREACHABLE; }

  kj::Promise<void> persist(OwnerAction action) {
    auto& first = *opening;
    KJ_REQUIRE(leased());
    auto job = std::make_shared<const OwnerFileJob>(OwnerFileJob{first.start.local, first.start.epoch,
        first.space, first.db(), first.term(), first.winner.shard.number, std::move(action)});
    auto answer = co_await host.log.ownerFiles(job);
    KJ_REQUIRE(leased() && answer, "expired owner file response");
    job->verify(*answer);
  }
  kj::Promise<void> ensureHint(AlarmHint hint) {
    auto store = makeHintStore(objects(), state::formatOnlyBody(opening->start.expected.format),
        [this] { return leased(); }, opening->space.shards, opening->revocations);
    co_await store->createOnce(std::move(hint));
  }
  ObjectSizeHooks accounting() {
    ObjectSizeHooks h;
    h.current = [this](const Object& object, Term term, std::string_view tenant) {
      return object == opening->db().object && term == opening->term() &&
          tenant == opening->space.tenantId && accepting();
    };
    h.facets = [this](Object object) -> kj::Promise<std::vector<Database>> {
      FacetRegistry<ObjectStore> registry(objects(), object, opening->start.expected, [this] { return accepting(); });
      auto siblings = co_await registry.unmarked();
      KJ_REQUIRE(siblings.empty(), "cold siblings need a verified size before first growth");
      co_return siblings;
    };
    h.local = [this](auto&) { return std::vector{stream->sizes().current()}; };
    h.coldVersion = [this](auto& ns) { return host.growth.coldVersion(ns); };
    h.install = [this](const Object& object, auto, uint64_t version, auto charges) {
      KJ_REQUIRE(charges.size() == 1 && charges.contains(0) && !charges.at(0).currentBytes &&
          host.growth.coldVersion(object.namespaceId) == version && !host.growth.objectBytes(object));
      host.growth.loadVerifiedObject(object, {{0, 0}});
      host.growth.reopenEvictedDatabase(opening->db(), 0);
    };
    h.update = [this](auto& db, auto charge) {
      return opening->db() == db && host.growth.databaseBytes(db) == charge.currentBytes;
    };
    return h;
  }

  kj::Promise<void> prepare() {
    auto& first = *opening;
    auto& policy = first.process.policy;
    PublicationHooks hooks;
    hooks.latest = [this](Term term) -> kj::Promise<bool> {
      KJ_REQUIRE(term == opening->term() && leased());
      if (co_await readRetirement(objects(), opening->start.local.nodeId, opening->start.expected.format))
        co_return false;
      co_return leased() && co_await host.latest(opening);
    };
    hooks.hint = [this](AlarmHint hint) { return ensureHint(std::move(hint)); };
    stream = std::make_shared<OwnerStream>(first.image->history, first.winner, std::nullopt,
        *cuts, objects(), first.start.expected, *this, *host.budget,
        defaultPendingLimits(host.log.settings.config.confirmTimeoutMs), policy,
        std::move(hooks), first.image->recovered, first.listing,
        [this] { return leased(); }, [this](OwnerAction data) { return persist(std::move(data)); });
    checkpoint->stream = stream;
    sizes = std::make_unique<ObjectSize>(first.db().object, first.term(), first.space.tenantId, accounting());
    co_await sizes->prepare();
    KJ_REQUIRE(accepting() && sizes->prepared(first.db()));
    writes = std::make_unique<OwnerWrites>(stream->sizes(), *sizes, host.growth, stream->owner(),
        PublicationPolicy(ltxBlockEncoder(policy.singleRequestBytes)),
        [this](uint64_t bytes) { return stream->recordBytes(bytes); }, OwnerWrites::Image::NEW_SQLITE_FILE);
  }

  NodeImage binding() {
    auto& first = *opening;
    NodeImage result{first.image, cuts, first.cut, first.winner, first.start.expected,
        [this] { return accepting(); }, [this] { return leased(); }};
    result.ownsWriter = [this](SizeHistory& history, OwnerLog& log) {
      return &history == &stream->sizes() && &log == &stream->owner();
    };
    result.checksumAt = [this](uint64_t through) { return stream->checksumAt(through); };
    result.recordCursor = [this, delivered = result.delivered, current = result.writerCurrent](WalCursor cursor) {
      auto& start = opening->start;
      ReplayJob job{opening->db(), opening->term(), start.local, start.epoch, {}};
      job.position = CachedPosition{start.expected, start.local, opening->term()};
      return recordWal(checkpoint, delivered, current, std::move(job),
          [this](auto work) { return host.log.stageDatabase(std::move(work)); }, std::move(cursor));
    };
    return result;
  }
};

WriterHost::WriterHost(DurableLog& log, kj::Timer& timer, Latest latest)
    : log(log), timer(timer), latest(std::move(latest)),
      growth(GrowthLimits{.objectBytes = log.settings.config.objectBytes}) {}
WriterHost::~WriterHost() noexcept = default;

WriterHost::Process& WriterHost::process(uint32_t pid, uint64_t generation) {
  auto& p = children[{pid, generation}];
  if (!p) p = std::make_unique<Process>(pid, generation);
  KJ_REQUIRE(bool(p->connection), "retired writer process");
  return *p;
}

kj::Promise<void> WriterHost::install(Opening input) {
  if (!budget) budget = input->uploads;
  KJ_REQUIRE(bool(budget) && budget == input->uploads, "different node upload account");
  auto key = databasePrefix(input->db());
  auto slot = std::make_unique<Writer>(*this, input);
  auto& writer = *slot;
  KJ_REQUIRE(streams.emplace(key, std::move(slot)).second, "database already has an owner");
  bool installed = false;
  KJ_DEFER(if (!installed) streams.erase(key));
  co_await writer.prepare();
  auto& target = input->process;
  auto& child = process(target.pid, target.generation);
  child.connection->registerWriter(input->route(), writer.binding(), *writer.writes,
      writer.stream->sizes(), *writer.sizes, writer.stream->owner(), [&writer] { writer.quota(); },
      kj::mv(writer.handshake.fulfiller));
  ++child.writers;
  writer.installing = false;
  installed = true;
}

kj::Promise<void> WriterHost::serve(uint32_t pid, uint64_t generation, kj::OwnFd fd) {
  auto& child = process(pid, generation);
  KJ_REQUIRE(!child.started, "duplicate writer channel");
  child.started = true;
  KJ_DEFER({
    child.connection.reset();
    if (!child.writers) children.erase({pid, generation});
  });
  auto socket = log.lowLevel.wrapSocketFd(kj::mv(fd));
  co_await child.connection->run(*socket, [this] {
    auto now = (timer.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS;
    return now + log.settings.config.confirmTimeoutMs;
  });
}

kj::Promise<void> WriterHost::attached(Opening expected) {
  auto& writer = *streams.at(databasePrefix(expected->db()));
  KJ_REQUIRE(writer.opening == expected && !writer.installing && writer.accepting());
  return writer.attached.addBranch();
}

kj::Promise<uint64_t> WriterHost::drain(Opening expected) {
  auto& target = expected->process;
  auto id = std::pair{target.pid, target.generation};
  auto& child = *children.at(id);
  auto key = databasePrefix(expected->db());
  auto& writer = *streams.at(key);
  KJ_REQUIRE(writer.opening == expected && !writer.installing && !writer.draining &&
      !child.connection && writer.leased(), "owner still bound or unavailable");
  if (writer.retired) co_return *writer.retired;
  writer.draining = true;
  KJ_DEFER(writer.draining = false);
  writer.stream->stop();
  KJ_REQUIRE(writer.writes->empty() && !writer.writes->fenced(),
      "writer needs exclusive reconciliation");
  co_await writer.stream->drain();
  KJ_REQUIRE(writer.leased() && writer.stream->owner().drained());
  auto through = writer.stream->sizes().current().through;
  growth.evictDatabase(expected->db());
  writer.retired = through;
  co_return through;
}

// Receiving the drain result and dropping an unserved selection are
// separate events from channel EOF. Only the exact opening may remove
// its entry. An unanswered drain can be asked again.
void WriterHost::forget(Opening expected) {
  auto it = streams.find(databasePrefix(expected->db()));
  if (it == streams.end() || it->second->opening != expected || it->second->installing) return;
  auto& target = expected->process;
  auto id = std::pair{target.pid, target.generation};
  auto& child = *children.at(id);
  if (!it->second->retired) {
    KJ_REQUIRE(expected->owner.expired() && !expected->served->load(), "lost live writer registration");
    if (child.connection) child.connection->discardUnused(expected->route());
    growth.evictDatabase(expected->db());
  }
  streams.erase(it);
  if (!--child.writers && (!child.started || !child.connection)) children.erase(id);
}

}  // namespace coworkerd::data

namespace coworkerd {

template <> inline constexpr bool crossesLoops<data::WriterOpening> = plainStruct<data::WriterOpening>;

data::WriterHost& DurableLogPort::LogSide::writerHost() {
  if (!writers) {
    // Only an upload needs a fresh namespace and term read. Admission,
    // settlement, file completion and the client ACK never ask CONTROL.
    writers = std::make_shared<data::WriterHost>(log, timer, [this](data::WriterHost::Opening input) {
      return end.ask<bool>(shared.toControl, [](DurableLogPort& port, data::WriterHost::Opening opening)
          -> kj::Promise<bool> {
        auto& control = *port.dataControl;
        auto current = [&] { return opening->owns() && control.peers.owns(opening->start); };
        if (!current()) co_return false;
        auto& term = opening->winner;
        auto grant = co_await control.shards.dataGrant(term.shard);
        if (!current() || grant->registration() != opening->space) co_return false;
        auto store = grant->terms({.live = current});
        if (!co_await store.active(term.shard) ||
            co_await store.start(term.shard, term.number) != data::Start::OPEN ||
            co_await store.release(term.shard, term.number)) co_return false;
        co_return co_await store.latest(term.shard) == term && current();
      }, std::move(input));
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

kj::Promise<void> DurableLogPort::serveWriters(uint32_t pid, uint64_t generation, kj::OwnFd nodeEnd) {
  KJ_REQUIRE(bool(dataControl));
  return end.ask<void>(shared.toLog, [](LogSide& side, uint32_t pid, uint64_t generation, kj::OwnFd fd) {
    KJ_REQUIRE(side.dataStart.current() && side.stopping == kj::none);
    return side.writerHost().serve(pid, generation, kj::mv(fd));
  }, pid, generation, kj::mv(nodeEnd));
}

kj::Promise<void> DurableLogPort::writerAttached(std::shared_ptr<const data::WriterOpening> opening) {
  return end.ask<void>(shared.toLog, [](LogSide& side, data::WriterHost::Opening input) {
    KJ_REQUIRE(bool(side.writers));
    return side.writers->attached(std::move(input));
  }, std::move(opening));
}

kj::Promise<uint64_t> DurableLogPort::drainWriter(std::shared_ptr<const data::WriterOpening> opening) {
  return end.ask<uint64_t>(shared.toLog, [](LogSide& side, data::WriterHost::Opening input) {
    KJ_REQUIRE(bool(side.writers));
    return side.writers->drain(std::move(input));
  }, std::move(opening));
}

void DurableLogPort::forgetWriter(std::shared_ptr<const data::WriterOpening> opening) {
  shared.toLog->send([](LogSide& side, data::WriterHost::Opening input) {
    if (side.writers) side.writers->forget(std::move(input));
  }, std::move(opening));
}

}  // namespace coworkerd
