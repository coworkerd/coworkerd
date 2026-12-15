#include "owner-restart.h"
#include "departure-store.h"
#include "node-opening.h"
#include "ox-write-probe.h"
#include "owner-files.h"

#include <fstream>

namespace coworkerd::data {
namespace {

// The fixture supplies both local registration receipts. Read the newest
// registration, retirement, terms, locator, cuts and logs from the bucket.
struct Receipts final: state::NodeDirectory {
  state::NodeRegistration initial{"owner", "one", 1}, current{"owner", "two", 2};
  ObjectStore& objects;
  BucketMembers& members;
  bool original = false;
  std::optional<std::string> denyAfterHint;

  Receipts(ObjectStore& objects, BucketMembers& members): objects(objects), members(members) {}
  std::optional<std::string> boundNodeId() const override { return current.nodeId; }
  bool recorded(const state::NodeRegistration& item) const override {
    return item == current || (original && item == initial);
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
  kj::Promise<bool> retired(std::string id) override { return members.retired(std::move(id)); }
  kj::Promise<bool> bindAndFlush(state::NodeRegistration) override { KJ_UNREACHABLE; }
  bool activateIfCurrent(const state::NodeRegistration&) override { KJ_UNREACHABLE; }
};

void serveReturned(kj::WaitScope& wait, NodeGrant& grant, const TermRecord& winner,
    const std::filesystem::path& stack, Database db, uint64_t through) {
  Term term{WRITE_GENERATION, winner.number};
  auto slot = std::make_shared<ProbeSlot>();
  slot->term = term;
  auto fs = kj::newDiskFilesystem();
  auto& dir = fs->getCurrent();
  auto log = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(stack.c_str())
      .eval("owner-records"), kj::WriteMode::MODIFY);
  auto prefix = dir.openFile(kj::Path({"opened.sqlite"}))->readAllBytes();
  std::optional<NodeImage> image;
  kj::Maybe<kj::Own<kj::ReadableFile>> reader;
  std::shared_ptr<OwnerStream> stream;
  auto prepare = [&](NodeImage value, std::span<const ListedObject>) -> kj::Promise<void> {
    auto& recovered = value.image->recovered.database;
    KJ_REQUIRE(!slot->served && !value.writerCurrent() && value.winner == winner &&
        value.cut.term == term && value.cut.start == through + 1 && value.cut.previousCut == (Term{WRITE_GENERATION, 1}) &&
        recovered.through == through && recovered.checksum && recovered.pageCount > 1, "wrong restart prefix");
    reader = value.image->reader();
    auto& file = *KJ_ASSERT_NONNULL(reader);
    KJ_REQUIRE(file.readAllBytes().asPtr() == prefix.asPtr(), "different pages at return");
    auto delivery = std::make_shared<probe::Delivery>(*slot, dir, file, OpenObserve{},
        PublicationPoint{{db, term, through, recovered.pageSize, recovered.pageCount}, recovered.checksum});
    stream = value.attachOwner(delivery, grant.uploadBudget(), defaultPendingLimits(1000),
        {30000, 64, 32u << 20, 4u << 20, 300000, 0, 68u << 20}, {});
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
  grant.openDatabase({db, term, 4096, slot, {}, prepare, observe}).wait(wait);
  KJ_REQUIRE(slot->served && slot->recorded() && image && image->writerCurrent() &&
      image->ownsWriter(stream->sizes(), stream->owner()) && slot->position->through == through);
  auto saved = dir.openFile(kj::Path({"returned.sqlite"}), kj::WriteMode::CREATE);
  saved->writeAll(KJ_ASSERT_NONNULL(reader)->readAllBytes());
  saved->sync();
  image->evictOwner().wait(wait);
  grant.release(term);
  KJ_REQUIRE(!image->writerCurrent());
}

}  // namespace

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
  auto disk = makeDepartureStore(identity, bucket, "owner", [&] { return grant.live(); });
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
      KJ_REQUIRE(term == old && stops == 1 && ++settles == 1);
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
      old, next, std::move(work));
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
    serveReturned(wait, grant, next, stack, db, through);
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
