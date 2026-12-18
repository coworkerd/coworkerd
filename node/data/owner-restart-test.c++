#include "owner-restart.h"
#include "departure-store.h"
#include "node-opening.h"
#include "ox-write-probe.h"
#include "owner-files.h"
#include "test-bucket-replay.h"
#include "writer-frames.h"
#include "shard-routes.h"
#include "../durable-shards.h"
#include <iostream>

#include <fcntl.h>
#include <fstream>

namespace coworkerd::data {
namespace {

kj::AutoCloseFd openIdentity(const std::filesystem::path& path) {
  return KJ_SYSCALL_FD(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
}

// The fixture supplies both local registration receipts. Read the newest
// registration, retirement, terms, locator, cuts and logs from the bucket.
struct Receipts final: state::NodeDirectory {
  state::NodeRegistration initial{"owner", "one", 1}, current{"owner", "two", 2};
  ObjectStore& objects;
  BucketMembers& members;
  bool original = false;
  bool currentSaved = true;
  bool failRetirement = false;
  std::string binding = "owner";
  std::optional<std::string> denyAfterHint;

  Receipts(ObjectStore& objects, BucketMembers& members): objects(objects), members(members) {}
  std::optional<std::string> boundNodeId() const override { return binding; }
  bool recorded(const state::NodeRegistration& item) const override {
    return (currentSaved && item == current) || (original && item == initial);
  }
  kj::Promise<std::optional<state::NodeRegistration>> newest(std::string id) override {
    if (denyAfterHint && co_await objects.exists(*denyAfterHint)) co_return initial;
    auto nodes = readMemberListing(co_await objects.list(MEMBERS_PREFIX));
    auto& epochs = nodes.at(id).epochs;
    KJ_REQUIRE(!epochs.empty());
    auto epoch = epochs.rbegin()->first;
    auto reply = co_await objects.get(memberRegistrationKey(id, epoch));
    auto record = parseMemberRecord(reply.bytes);
    KJ_REQUIRE(reply.status == 200 && record && record->nodeId == id && record->epoch == epoch);
    co_return state::NodeRegistration{id, record->instance, epoch};
  }
  kj::Promise<bool> retired(std::string id) override {
    KJ_REQUIRE(!failRetirement, "unknown directory retirement");
    return members.retired(std::move(id));
  }
  kj::Promise<bool> bindAndFlush(state::NodeRegistration) override { KJ_UNREACHABLE; }
  bool activateIfCurrent(const state::NodeRegistration&) override { KJ_UNREACHABLE; }
};

// A higher registration can recover a partnered predecessor, but the
// old membership and the new local receipt alone cannot authorize it.
void partneredReturn(kj::WaitScope& wait, ObjectStore& objects, uint64_t format, Shard shard,
    DurableShards& shards, Receipts& directory, bool& refusePin) {
  using Kind = ShardRoute::Kind;
  auto grant = shards.dataGrant(shard).wait(wait);
  auto terms = grant->terms({});
  auto request = [&] { return shards.route(shard.namespaceId, shard.number); };
  auto held = [&] { return shards.heldShardEpoch(shard.namespaceId, shard.number); };
  auto put = [&](std::string name, std::string bytes) {
    KJ_REQUIRE(objects.createOnce(name, bytes).wait(wait).created);
  };
  TermRecord prior{shard, 1, {"owner", 1}, "one", std::string(32, 'a'), "first", 1,
      {}, 0, {"offline"}, 1};
  put(key(EpochKey{shard, 1, EpochKey::TERM}), encodeTerm(prior, format));
  put(key(EpochKey{shard, 1, EpochKey::START}), encodeStart(Start::OPEN, format));
  auto refused = [&] {
    KJ_REQUIRE(request().wait(wait).kind == Kind::REFUSE && !held() &&
        terms.latest(shard).wait(wait) == prior, "accepted unverified return directory");
  };
  refused();
  directory.original = true;
  directory.currentSaved = false;
  refused();
  directory.currentSaved = true;
  directory.binding = "other";
  refused();
  directory.binding = "owner";
  directory.failRetirement = true;
  refused();
  directory.failRetirement = false;
  auto blocked = request().wait(wait);
  auto candidate = terms.latest(shard).wait(wait);
  KJ_REQUIRE(blocked.kind == Kind::REFUSE && blocked.code == "DO_SHARD_WAITING" && !held() &&
      candidate && candidate->number == 2 && candidate->owner == (Member{"owner", 2}) &&
      candidate->previousOwner == prior.owner && !terms.start(shard, 2).wait(wait),
      "partnered return did not wait in its new term");
  auto name = key(EpochKey{shard, 2, EpochKey::TERM});
  auto bytes = objects.get(name).wait(wait).bytes;
  KJ_REQUIRE(bytes == encodeTerm(*candidate, format));

  // The missing partner still blocks OPEN until its permanent record
  // is visible. Lose local adoption after the real OPEN is in the bucket.
  put(state::key(state::RetiredNodeKey{"offline"}),
      encodeRetirement({"offline", "lost", "operator", 1}, format));
  refusePin = true;
  directory.original = false;
  KJ_REQUIRE(request().wait(wait).kind == Kind::REFUSE && !held() && refusePin &&
      !terms.start(shard, 2).wait(wait), "unverified directory resumed a partnered proposal");
  directory.original = true;
  KJ_REQUIRE(request().wait(wait).kind == Kind::REFUSE && !held() && !refusePin &&
      terms.start(shard, 2).wait(wait) == Start::OPEN, "did not reach adoption after partner retirement");
  directory.denyAfterHint = name;
  KJ_REQUIRE(request().wait(wait).kind == Kind::REFUSE && !held(), "adopted under a stale registration");
  directory.denyAfterHint.reset();
  auto first = request();
  auto joined = request();
  for (auto* flight: {&first, &joined}) {
    auto result = kj::mv(*flight).wait(wait);
    KJ_REQUIRE(result.kind == Kind::LOCAL && result.epoch == 2 && result.dataEpoch == 2 &&
        result.nodeEpoch == 2 && held() == 2, "failed to rejoin the existing OPEN");
  }
  KJ_REQUIRE(terms.latest(shard).wait(wait) == candidate && objects.get(name).wait(wait).bytes == bytes &&
      !terms.release(shard, 1).wait(wait), "rewrote the returning proposal");
  std::cout << "ox-partnered " << candidate->nonce << std::endl;
  grant->release({WRITE_GENERATION, 2});
  directory.original = false;
}

// The second kernel process owns the previous writer directory. The
// connector carries pages only until serve, then becomes the admission
// channel. K2 and MSG_FRAMES go through the unchanged production readers.
struct ReturnedWriter {
  kj::Own<kj::AsyncIoStream> control, frames;
  std::optional<ShipperOpen::Prepared> cursor;
  uint32_t next = 1;

  explicit ReturnedWriter(kj::LowLevelAsyncIoProvider& io)
      : control(io.wrapSocketFd(kj::OwnFd(5))), frames(io.wrapSocketFd(kj::OwnFd(6))) {}

  kj::Promise<std::optional<PinnedImage>> reopen(Database db, LocalPosition point, WalCursor saved) {
    auto& tip = saved.tip;
    KJ_REQUIRE(!cursor && point.through == 2 && point.term == (Term{WRITE_GENERATION, 1}) &&
        tip.storageId == db.object.objectId && tip.openId == 23 &&
        tip.through == point.through && saved.checksum == point.checksum);
    std::array<uint64_t, 5> request{tip.openId, tip.through, tip.pageSize, tip.frames, saved.checksum};
    co_await control->write(kj::arrayPtr(request.data(), request.size()).asBytes());
    co_await control->write(kj::arrayPtr(tip.end.data(), tip.end.size()));
    std::array<uint64_t, 4> reply;
    co_await control->read(kj::arrayPtr(reply.data(), reply.size()).asBytes());
    KJ_REQUIRE(reply[0] == tip.pageSize && reply[1] > 1 && reply[1] < 100 &&
        reply[2] == tip.frames && reply[3] == reply[2] + 1);
    cursor.emplace(ShipperOpen::Prepared{db, point, uint32_t(reply[0]), uint32_t(reply[2]),
        {}, {}});
    if (cursor->frames) {
      cursor->header.resize(32);
      cursor->end.resize(16);
      for (auto* bytes: {&cursor->header, &cursor->end})
        co_await control->read(kj::arrayPtr(bytes->data(), bytes->size()).asBytes());
    }
    co_return PinnedImage{cursor->pageSize, uint32_t(reply[1]),
        [this](uint32_t first, uint32_t count, ltx::Page page) -> kj::Promise<void> {
      KJ_REQUIRE(first == next);
      std::string bytes(cursor->pageSize, 0);
      for (uint32_t i = 0; i < count; ++i) {
        co_await control->read(kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
        page(next++, bytes);
      }
    }};
  }
};

bool serveReturned(kj::WaitScope& wait, NodeGrant& grant, const TermRecord& winner,
    const std::filesystem::path& stack, Database db, uint64_t through, ObjectStore& objects,
    kj::LowLevelAsyncIoProvider* writer) {
  Term term{WRITE_GENERATION, winner.number};
  auto slot = std::make_shared<ProbeSlot>();
  slot->term = term;
  std::optional<ReturnedWriter> resumed;
  unsigned attempts = 0;
  if (writer) resumed.emplace(*writer);
  slot->reopen = [&](LocalPosition point) -> kj::Promise<std::optional<PinnedImage>> {
    ++attempts;
    KJ_REQUIRE(!resumed, "did not use the position read from disk");
    return std::optional<PinnedImage>{};
  };
  auto fs = kj::newDiskFilesystem();
  auto& dir = fs->getCurrent();
  auto log = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(stack.c_str())
      .eval("owner-records"), kj::WriteMode::MODIFY);
  auto prefix = dir.openFile(kj::Path({"opened.sqlite"}))->readAllBytes();
  std::optional<NodeImage> image;
  kj::Maybe<kj::Own<kj::ReadableFile>> reader;
  std::shared_ptr<OwnerStream> stream;
  std::shared_ptr<probe::Delivery> delivery;
  UploadPolicy policy{30000, 64, 32u << 20, 4u << 20, 300000, 0, 68u << 20};
  auto prepare = [&](NodeImage value, std::span<const ListedObject>) -> kj::Promise<void> {
    auto& recovered = value.image->recovered.database;
    KJ_REQUIRE(!slot->served && !value.writerCurrent() && value.winner == winner &&
        value.cut.term == term && value.cut.start == through + 1 && value.cut.previousCut == (Term{WRITE_GENERATION, 1}) &&
        recovered.through == through && recovered.checksum && recovered.pageCount > 1, "wrong restart prefix");
    reader = value.image->reader();
    auto& file = *KJ_ASSERT_NONNULL(reader);
    KJ_REQUIRE(file.readAllBytes().asPtr() == prefix.asPtr(), "different pages at return");
    delivery = std::make_shared<probe::Delivery>(*slot, dir, file, OpenObserve{},
        PublicationPoint{{db, term, through, recovered.pageSize, recovered.pageCount}, recovered.checksum});
    stream = value.attachOwner(delivery, grant.uploadBudget(), defaultPendingLimits(1000), policy, {});
    image = std::move(value);
    return kj::READY_NOW;
  };
  auto observe = [&](OpenEvent event) -> kj::Promise<void> {
    if (event.operation == "serve") {
      auto evidence = OwnerFiles(*log, db, term, winner.shard.number).evidence();
      KJ_REQUIRE(!slot->served && evidence.registered && evidence.published == through &&
          !evidence.settled && !evidence.exposed, "returned before durable preparation");
    }
    return kj::READY_NOW;
  };
  NodeOpen request{db, term, 4096, slot, {}, prepare, observe};
  if (resumed) request.reopen = [&](LocalPosition point, WalCursor cursor) {
    ++attempts;
    return resumed->reopen(db, point, std::move(cursor));
  };
  grant.openDatabase(std::move(request)).wait(wait);
  KJ_REQUIRE(slot->served && slot->recorded() && image && image->writerCurrent() &&
      image->ownsWriter(stream->sizes(), stream->owner()) && slot->position->through == through);
  auto saved = dir.openFile(kj::Path({"returned.sqlite"}), kj::WriteMode::CREATE);
  saved->writeAll(KJ_ASSERT_NONNULL(reader)->readAllBytes());
  saved->sync();
  if (resumed) {
    KJ_REQUIRE(attempts == 1 && resumed->cursor.has_value() && image->image->reused == slot->position &&
        resumed->next == image->image->recovered.database.pageCount + 1);
    probe::GuardedWrite guard(image->image->history, {db, image->cut}, *image->holder,
        *stream, policy, wait, grant.registration().tenantId, false);
    // The grant is still unused. A stale cursor with the right WAL
    // bytes from a different selected endpoint cannot bind this open.
    auto reject = [&](auto corrupt) {
      ShipperOpen invalid{24, db, "obj", db.object.objectId, {}, resumed->cursor};
      corrupt(invalid);
      auto control = kj::newTwoWayPipe();
      auto frames = kj::newTwoWayPipe();
      control.ends[1]->shutdownWrite();
      frames.ends[1]->shutdownWrite();
      KJ_REQUIRE(kj::runCatchingExceptions([&] {
        serveWriter(*image, std::move(invalid), guard.writes,
            guard.history, guard.sizes, stream->owner(), kj::mv(control.ends[0]),
            kj::mv(frames.ends[0]), [] { return 1000; }).wait(wait);
      }) != kj::none && !*image->writerBound);
    };
    reject([](auto& p) { p.prepared.reset(); });
    reject([](auto& p) { p.storageId[0] ^= 1; });
    reject([](auto& p) { ++p.prepared->frames; });
    reject([](auto& p) { ++p.prepared->position.term.number; });
    reject([](auto& p) { ++p.prepared->db.number; });
    if (resumed->cursor->frames) {
      reject([](auto& p) { p.prepared->header[31] ^= 1; });
      reject([](auto& p) { p.prepared->end[0] ^= 1; });
      reject([](auto& p) { p.prepared->end[15] ^= 1; });
      reject([](auto& p) { p.prepared->frames = 0; });
    } else {
      reject([](auto& p) { p.prepared->header.resize(32); });
      reject([](auto& p) { p.prepared->end.resize(16); });
    }
    kj::byte start = 's';
    resumed->control->write(kj::arrayPtr(&start, 1)).wait(wait);
    ShipperOpen open{24, db, "obj", db.object.objectId, {}, resumed->cursor};
    auto result = serveWriter(*image, std::move(open), guard.writes, guard.history, guard.sizes,
        stream->owner(), kj::mv(resumed->control), kj::mv(resumed->frames), [] { return 1000; }).wait(wait);
    KJ_REQUIRE(*image->writerBound && result == 3 && delivery->number == 3 && guard.writes.empty() &&
        delivery->before == slot->position->checksum && delivery->after != delivery->before &&
        guard.history.current().through == 3 && !guard.history.writesPending());
    stream->publish({db, {File::SMALL_LOG, 3, 3, term}}).wait(wait);
    auto replay = test::replayDatabase(objects, db, ltx::codec(), ltx::checksums(), wait);
    KJ_REQUIRE(replay.history.plan().through == 3 && replay.history.plan().logs.size() == 2 &&
        replay.history.plan().logs.back().term == term && replay.history.checksum() == delivery->after);
    auto sql = dir.openFile(kj::Path({"resumed.sqlite"}), kj::WriteMode::CREATE);
    uint64_t offset = 0;
    for (auto& page: replay.pages) {
      sql->write(offset, kj::arrayPtr(page.data(), page.size()).asBytes());
      offset += page.size();
    }
    sql->sync();
    std::ofstream("resumed.sum") << delivery->after;
    image->evictOwner().wait(wait);
    auto evidence = OwnerFiles(*log, db, term, winner.shard.number).evidence();
    KJ_REQUIRE(evidence.published == 3 && evidence.exposed == 3);
  } else {
    KJ_REQUIRE(!image->image->reused && (through != 2 || !attempts),
        "offered the writer a position from another boot");
    image->evictOwner().wait(wait);
  }
  grant.release(term);
  KJ_REQUIRE(!image->writerCurrent());
  return resumed && resumed->cursor->frames;
}

}  // namespace

// Keep the directory, departure state and membership reader alive for
// every request, including a retry that outlives the first waiter.
std::function<bool(NodeGrant&)> routeRestartTest(kj::WaitScope& wait, ObjectStore& objects,
    const state::Bucket& bucket, std::filesystem::path stack, Shard scope,
    kj::LowLevelAsyncIoProvider& io, DurableShards& shards, RouteInputs& inputs,
    std::function<void()> loseReply, bool& refusePin) {
  struct Boot {
    BucketMembers members;
    Receipts directory;
    std::unique_ptr<VoluntaryDepartureStore> disk;
    VoluntaryDepartureController admission;

    Boot(ObjectStore& objects, const state::Bucket& bucket, std::filesystem::path identity)
        : members(objects, bucket.format, {"owner", 2}, 60, 1000, [] { return BucketMembers::Recovery{}; },
              [](const ObjectListing& listing) -> kj::Promise<std::vector<RestartMark>> {
            return readRestartMarks(listing);
          }), directory(objects, members),
          disk(makeDepartureStore(openIdentity(identity), bucket, "owner", [] { return true; })),
          admission("owner", *disk) {}
  };
  auto identity = stack / "identity";
  KJ_REQUIRE(std::filesystem::create_directory(identity));
  std::ofstream(identity / "cluster-id") << bucket.clusterId;
  auto boot = std::make_shared<Boot>(objects, bucket, identity);
  inputs.directory = {boot, &boot->directory};
  inputs.departure = {boot, &boot->admission};
  auto record = memberRecordJson({"owner", "127.0.0.1:1234", "active", "two", 2, 2, 2, 1, 0, 2});
  KJ_REQUIRE(objects.createOnce(memberRegistrationKey("owner", 2), record).wait(wait).created);
  KJ_REQUIRE(objects.createOnce(memberHeartbeatKey("owner", 2), record).wait(wait).created);

  return [&, scope, boot, stack, loseReply = std::move(loseReply)](NodeGrant& grant) {
    using Kind = ShardRoute::Kind;
    auto terms = grant.terms({});
    auto request = [&] { return shards.route(scope.namespaceId, scope.number); };
    auto old = terms.latest(scope).wait(wait);
    KJ_REQUIRE(old.has_value() && old->number == 1 && old->partners.empty());
    auto refused = [&] {
      KJ_REQUIRE(request().wait(wait).kind == Kind::REFUSE &&
          !shards.heldShardEpoch(scope.namespaceId, scope.number) &&
          !terms.release(scope, 1).wait(wait) && !terms.start(scope, 2).wait(wait));
    };
    // Neither an unrecovered departure nor just the new receipt authorizes a return.
    refused();
    boot->admission.recover().wait(wait);
    partneredReturn(wait, objects, bucket.format, {scope.namespaceId, 5}, shards, boot->directory, refusePin);
    refused();
    KJ_REQUIRE(terms.latest(scope).wait(wait) == old);
    boot->directory.original = true;
    loseReply();
    refused();
    auto won = terms.latest(scope).wait(wait);
    KJ_REQUIRE(won.has_value() && won->number == 2 && won->instance == "two" &&
        won->owner == (Member{"owner", 2}) && won->previousOwner == old->owner &&
        won->previousTerm == 1 && won->reason == "restart", "lost original return proposal");
    // The term PUT alone does not let a new directory claim the retry.
    boot->directory.original = false;
    refused();
    boot->directory.original = true;
    auto first = request();
    auto second = request();
    for (auto* flight: {&first, &second}) {
      auto route = kj::mv(*flight).wait(wait);
      KJ_REQUIRE(route.kind == Kind::LOCAL && route.dataEpoch == 2 && route.epoch == 2 && route.nodeEpoch == 2,
          route.reason.c_str());
    }
    KJ_REQUIRE(terms.latest(scope).wait(wait) == won && !terms.release(scope, 1).wait(wait) &&
        terms.start(scope, 2).wait(wait) == Start::OPEN &&
        shards.heldShardEpoch(scope.namespaceId, scope.number) == 2);
    std::cout << "ox-return " << won->nonce << std::endl;
    Database db{{scope.namespaceId, "0000000000000003" + std::string(48, 'f')}, 0};
    bool hadFrames = serveReturned(wait, grant, *won, stack, db, 2, objects, &io);
    // The same directory now keeps the next pair of receipts. newest()
    // still requires the new registration to be visible in the bucket.
    boot->directory.initial = boot->directory.current;
    boot->directory.current.epoch = 3;
    return hadFrames;
  };
}

void ownerRestartTest(kj::WaitScope& wait, kj::Timer& timer, ObjectStore& objects, NodeGrant& grant,
    const state::Bucket& bucket, const std::filesystem::path& stack, Shard scope,
    std::shared_ptr<NamespaceRevocations> registry, bool successor, bool retained) {
  const uint64_t through = retained ? 3 : 2;
  Member local{"owner", 2};
  auto record = memberRecordJson({"owner", "127.0.0.1:1234", "active", "two", 2, 2, 2, 1, 0, 2});
  KJ_REQUIRE(objects.createOnce(memberRegistrationKey("owner", 2), record).wait(wait).created);
  KJ_REQUIRE(objects.createOnce(memberHeartbeatKey("owner", 2), record).wait(wait).created);
  BucketMembers members(objects, bucket.format, local, 60, 1000, [] { return BucketMembers::Recovery{}; },
      [](const ObjectListing&) -> kj::Promise<std::vector<BucketMembers::Restart>> {
    return std::vector<BucketMembers::Restart>{};
  });
  Receipts directory(objects, members);
  auto identity = stack / "identity";
  KJ_REQUIRE(std::filesystem::create_directory(identity));
  std::ofstream(identity / "cluster-id") << bucket.clusterId;
  auto disk = makeDepartureStore(openIdentity(identity), bucket, "owner", [&] { return grant.live(); });
  VoluntaryDepartureController admission("owner", *disk);
  admission.recover().wait(wait);
  auto store = grant.terms({});
  auto old = store.latest(scope).wait(wait).value();
  KJ_REQUIRE(old.number == 1 && old.partners.empty() && grant.retainedOwners()->streams.size() == (retained ? 1 : 0));
  TermRecord next{scope, 2, local, "two", std::string(32, 'c'), "restart", 2, old.owner, 1, {}, 0};
  if (successor) {
    auto other = next;
    other.owner = {"other", 1};
    other.instance = "three";
    other.nonce = std::string(32, 'd');
    KJ_REQUIRE(objects.createOnce(key(EpochKey{scope, 2, EpochKey::TERM}),
        encodeTerm(other, bucket.format)).wait(wait).created);
  }
  const Database db{{scope.namespaceId, "0000000000000003" + std::string(48, 'f')}, 0};
  Term prior{WRITE_GENERATION, old.number};
  constexpr uint64_t limit = 4ull << 30;
  KJ_REQUIRE(grant.needsLocalSize(db) == retained);
  KJ_REQUIRE(!retained || !grant.uploadBudget()->reserve(db, prior, limit));
  unsigned stops = 0, settles = 0, hints = 0, uploads = 0, creates = 0;
  auto entered = kj::newPromiseAndFulfiller<void>();
  auto resume = kj::newPromiseAndFulfiller<void>();
  OwnerRestart::Work work{
    [&](const TermRecord& term) { KJ_REQUIRE(term == old && ++stops == 1); },
    [&](TermRecord term) -> kj::Promise<void> {
      KJ_REQUIRE(term == old && stops == 1 && ++settles == 1 && registry->isRevoked(scope, prior));
      entered.fulfiller->fulfill();
      co_await kj::mv(resume.promise);
    },
    [&](OwnerRestart::Holder&, const Handover& index, TermRecord term) -> kj::Promise<void> {
      auto page = co_await index.page(term, 0);
      KJ_REQUIRE(term == old && page && page->total == 1 && page->streams.at(0).database == db &&
          page->streams.at(0).through == through && hints == uploads);
      ++hints;
    },
    [&](OwnerRestart::Holder&, const Handover&, TermRecord term) -> kj::Promise<void> {
      KJ_REQUIRE(term == old && hints == uploads + 1);
      ++uploads;
      return kj::READY_NOW;
    },
    {30000, 64, 32u << 20, 4u << 20, 300000, 0, 68u << 20}};
  unsigned puts = 0;
  FileKey last{db, {File::SMALL_LOG, through, through, prior}};
  work.afterPut = [&](FileKey file) -> kj::Promise<void> {
    KJ_REQUIRE(retained && file == last && ++puts == 1);
    KJ_FAIL_REQUIRE("lost old owner log reply");
  };
  NodeClaim claim{registry, [&](const TermRecord& term) { return term != next; }};
  claim.afterCreate = [&](const TermRecord& won) -> kj::Promise<void> {
    KJ_REQUIRE(won == next && ++creates == 1);
    KJ_FAIL_REQUIRE("lost returning proposal reply");
  };
  NodeFinish transport{timer, 2 * kj::SECONDS,
      [](const std::string&) -> std::optional<PeerIdentity> { KJ_UNREACHABLE; }};
  OwnerRestart restart(grant, members, claim, transport, directory, directory.current, admission,
      old, successor ? std::nullopt : std::optional(next), std::move(work));
  auto attempt = restart.run().fork();
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(entered.promise)).wait(wait);
  KJ_REQUIRE(!attempt.addBranch().poll(wait) && !hints && !uploads &&
      !store.release(scope, 1).wait(wait) && !store.start(scope, 2).wait(wait));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { restart.run().wait(wait); }) != kj::none);
  resume.fulfiller->fulfill();
  // A different directory can have identical membership and bucket replies.
  KJ_REQUIRE(kj::runCatchingExceptions([&] { attempt.addBranch().wait(wait); }) != kj::none);
  KJ_REQUIRE(!hints && !uploads && !creates && !store.release(scope, 1).wait(wait));
  directory.original = true;
  if (retained) {
    // Invalidate the registration after the hint is durable, before
    // the old log PUT. Keep the charge and recheck on an exact retry.
    auto hint = key(AlarmHint{scope, db.object.objectId, prior, through, 0});
    auto log = key(last);
    directory.denyAfterHint = hint;
    KJ_REQUIRE(kj::runCatchingExceptions([&] { restart.run().wait(wait); }) != kj::none);
    KJ_REQUIRE(!creates && uploads == 1 && objects.exists(hint).wait(wait) && !objects.exists(log).wait(wait) &&
        !store.release(scope, 1).wait(wait) && !store.start(scope, 2).wait(wait) &&
        !grant.uploadBudget()->reserve(db, prior, limit), "published with replaced registration");
    directory.denyAfterHint.reset();

    // The conditional log PUT lands, but no receipt reaches the
    // publisher. An exact retry must replay that prefix before it can
    // trim the record, refund its bytes or choose either handover path.
    KJ_REQUIRE(kj::runCatchingExceptions([&] { restart.run().wait(wait); }) != kj::none);
    KJ_REQUIRE(!creates && uploads == 2 && puts == 1 && objects.exists(log).wait(wait) &&
        !store.release(scope, 1).wait(wait) && !store.start(scope, 2).wait(wait) &&
        grant.needsLocalSize(db) && !grant.uploadBudget()->reserve(db, prior, limit), "unanswered PUT discharged old term");
    auto fs = kj::newDiskFilesystem();
    auto records = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(stack.c_str())
        .eval("owner-records"), kj::WriteMode::MODIFY);
    OwnerFiles disk(*records, db, prior, scope.number);
    KJ_REQUIRE(disk.evidence().published == through - 1 && disk.read(through).has_value());
  }
  if (successor) {
    KJ_REQUIRE(!restart.run().wait(wait) && !restart.run().wait(wait) && !creates);
    auto released = store.release(scope, 1).wait(wait);
    KJ_REQUIRE(released.has_value() && released->owner == old.owner && !store.start(scope, 2).wait(wait));
  } else {
    auto lost = kj::runCatchingExceptions([&] { restart.run().wait(wait); });
    KJ_REQUIRE(lost != kj::none && creates == 1 && store.latest(scope).wait(wait) == next &&
        !store.release(scope, 1).wait(wait) && !store.start(scope, 2).wait(wait));
    auto result = restart.run().wait(wait);
    KJ_REQUIRE(result.has_value() && result->status == Takeover::OPEN && result->lastOpen == 1 &&
        store.start(scope, 2).wait(wait) == Start::OPEN && !store.release(scope, 1).wait(wait));
    serveReturned(wait, grant, next, stack, db, through, objects, nullptr);
  }
  KJ_REQUIRE(stops == 1 && settles == 1 && hints == (retained ? 3 : 1) && uploads == hints &&
      puts == (retained ? 1 : 0));
  if (retained) {
    auto fs = kj::newDiskFilesystem();
    auto records = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(stack.c_str())
        .eval("owner-records"), kj::WriteMode::MODIFY);
    OwnerFiles disk(*records, db, prior, scope.number);
    KJ_REQUIRE(disk.evidence().published == through && disk.evidence().exposed == through &&
        !disk.read(through) && !grant.needsLocalSize(db) && grant.uploadBudget()->reserve(db, prior, limit) != nullptr,
        "retained owner debt survived verified coverage");
  }
}

}  // namespace coworkerd::data
