#include "partner-disk.h"
#include "node-finish.h"
#include "node-grant.h"
#include "node-opening.h"
#include "ox-local.h"
#include "partner-publication.h"
#include "../durable-log.h"

#include <capnp/message.h>
#include <filesystem>
#include <fstream>

namespace coworkerd::data {
namespace {
const Shard shard{std::string(64, 'a'), 3};
const Database db{{shard.namespaceId, std::string(64, 'b')}, 0};
const Term term{WRITE_GENERATION, 7};
constexpr uint64_t bit = uint64_t{1} << 63;

PartnerPosition at(uint64_t n, uint32_t number = 0) {
  return {{db.object, number}, shard.number, term, n};
}
Commit record(uint64_t n, uint32_t number = 0) {
  return {at(n, number).database, shard.number, term, n, n == 1 ? 0 : bit + n - 1,
      bit + n, {12, 4096, std::string(4120, char(n))}};
}

struct Disk: PartnerDisk {
  using PartnerDisk::PartnerDisk;
  PartnerNamespace::Status status = PartnerNamespace::REGISTERED;
  PartnerNamespace namespaceState(std::string_view ns) const override {
    KJ_REQUIRE(ns == db.object.namespaceId);
    return {status, 4};
  }
  bool membershipValid() const override { return true; }
  bool diskFull() const override { return false; }
  kj::Promise<void> ensureHint(AlarmHint) override { KJ_UNREACHABLE; }
  kj::Promise<void> createSmallLog(FileKey, std::string) override { KJ_UNREACHABLE; }
};

template <class F>
void reject(F f) {
  KJ_REQUIRE(kj::runCatchingExceptions(f) != kj::none, "unproven partner disk result");
}

void write(kj::WaitScope& wait, Disk& disk) {
  capnp::MallocMessageBuilder message;
  auto part = message.initRoot<rpc::Append>();
  part.setTotalBytes(4120);
  KJ_REQUIRE(disk.acceptsRecord(part));
  part.setTotalBytes(4121);
  KJ_REQUIRE(!disk.acceptsRecord(part));
  part.setTotalBytes(UINT64_MAX);
  KJ_REQUIRE(!disk.acceptsRecord(part));

  auto first = record(3);
  first.payload.frames += 'x';
  reject([&] { disk.appendAndFlush(first, true, 5).wait(wait); });
  KJ_REQUIRE(!disk.lookup(at(3)));
  {
    auto input = record(3);
    auto lost = disk.appendAndFlush(input, true, 6);
    input.payload.frames.clear();
  }
  disk.settleFailedAppend(at(3)).wait(wait);
  auto row = disk.lookup(at(0));
  KJ_REQUIRE(row.has_value() && row->durable.through == 3 && row->uploadedThrough == 2 &&
      row->uploadedChecksum == bit + 2 && row->firstReceiptMs == 6 &&
      disk.readCommit(at(3)).payload.frames == record(3).payload.frames);
  auto append = disk.appendAndFlush(record(4), false, 8);
  auto trim = disk.trim(at(3), true, 9).wait(wait);
  auto outstanding = disk.recover(PartnerScope{shard, term}, "", 1);
  KJ_REQUIRE(outstanding.positions.size() == 1 && outstanding.positions.front().firstRetained == 4);
  KJ_REQUIRE(trim.firstRetained == 4 && trim.uploadedThrough == 3 && trim.notifiedThrough == 3 &&
      trim.uploadedPageSize == 4096 && trim.lastNoticeMs == 9);
  append.wait(wait);
  reject([&] { disk.readCommit(at(3)); });
  KJ_REQUIRE(disk.readCommit(at(4)).postChecksum == bit + 4);

  disk.appendAndFlush(record(1, 1), true, 10).wait(wait);
  auto page = disk.recover(PartnerScope{shard, term}, "", 1);
  KJ_REQUIRE(!page.next.empty() && page.positions.size() == 1 && page.positions.front().durable.database == db);
  auto rest = disk.recover({}, page.next, 2);
  KJ_REQUIRE(rest.next.empty() && rest.positions.size() == 1 && rest.positions.front().durable.database.number == 1);
  reject([&] { disk.discardDeleted(at(0, 1)).wait(wait); });
  disk.status = PartnerNamespace::UNVERIFIED;
  reject([&] { disk.discardDeleted(at(0, 1)).wait(wait); });
  disk.status = PartnerNamespace::MARKED_DELETED;
  // Discard is ordered after a flush whose waiter is already gone.
  { auto lost = disk.appendAndFlush(record(2, 1), false, 11); }
  disk.discardDeleted(at(0, 1)).wait(wait);
  KJ_REQUIRE(!disk.lookup(at(1, 1)) && disk.recover({}, "", 4).positions.size() == 1);
  disk.status = PartnerNamespace::REGISTERED;
  reject([&] { disk.appendAndFlush(record(1, 1), true, 12).wait(wait); });

  { auto lost = disk.fenceAndFlush(shard, term); }
  disk.settleFailedAppend(at(4)).wait(wait);
  KJ_REQUIRE(disk.fenced(shard, term) && !disk.admissionClosed());
  reject([&] { disk.appendAndFlush(record(5), false, 13).wait(wait); });
  reject([&] { disk.uploadedFor(shard, term, "", 1).wait(wait); });
}

void interrupt(kj::WaitScope& wait, Disk& disk, const std::filesystem::path& directory) {
  auto row = disk.lookup(at(0));
  KJ_REQUIRE(row.has_value() && !row->firstReceiptMs && !row->lastNoticeMs &&
      disk.fenced(shard, term) && !disk.admissionClosed() && !disk.lookup(at(1, 1)));
  // Lose the last file under a valid head. No mutation or re-open can
  // silently shorten the prefix. Restore the same file, then retry.
  std::filesystem::path path;
  for (auto& item: std::filesystem::directory_iterator(directory)) {
    if (item.path().extension() == ".record") path = item.path();
  }
  KJ_REQUIRE(!path.empty());
  auto held = directory.parent_path() / "held";
  std::filesystem::rename(path, held);
  reject([&] { disk.readCommit(at(4)); });
  reject([&] { disk.trim(at(4), false, 15).wait(wait); });
  reject([&] { disk.lookup(at(0)); });
  reject([&] { disk.fenced(shard, term); });
  reject([&] { disk.admissionClosed(); });
  reject([&] { disk.recover({}, "", 4); });
  reject([&] { disk.settleFailedAppend(at(4)).wait(wait); });
  std::filesystem::rename(held, path);
  disk.settleFailedAppend(at(4)).wait(wait);
  KJ_REQUIRE(disk.readCommit(at(4)).number == 4);
  { auto lost = disk.trim(at(4), false, 16); }
  auto page = disk.uploadedFor(shard, term, "", 1).wait(wait);
  KJ_REQUIRE(page.databases == std::vector{db} && page.next.empty() && !std::filesystem::exists(path));
  auto saved = disk.lookup(at(0));
  KJ_REQUIRE(saved->uploadedThrough == 4 && saved->notifiedThrough == 3 &&
      saved->uploadedChecksum == bit + 4 && !saved->firstRetained);
  const PartnerScope scope{shard, term};
  KJ_REQUIRE(disk.recover(scope, "", 1).positions.empty() && disk.recover({}, "", 1).positions.size() == 1);
  for (auto status: {PartnerNamespace::UNVERIFIED, PartnerNamespace::REMOVED, PartnerNamespace::MARKED_DELETED}) {
    disk.status = status;
    KJ_REQUIRE(disk.recover(scope, "", 1).positions.size() == 1);
  }
  disk.status = PartnerNamespace::REGISTERED;
  { auto lost = disk.closeAdmissionAndFlush(); }
  disk.settleFailedAppend(at(4)).wait(wait);
  KJ_REQUIRE(disk.admissionClosed());
}
}  // namespace

void partnerDiskTest(kj::AsyncIoContext& io, std::filesystem::path root) {
  std::filesystem::create_directories(root);
  ObjectStoreConfig store;
  store.backend = "directory";
  store.directory = root / "objects";
  store.endpoint = "unused";
  auto& wait = io.waitScope;
  for (unsigned round = 0; round < 3; ++round) {
    std::unique_ptr<Disk> disk;
    {
      DurableLog log({"partner", "instance", root, {}}, store, io.provider->getNetwork(),
          io.provider->getTimer(), *io.lowLevelProvider, {}, {});
      reject([&] { log.partnerQueue(); });
      log.setNodeEpoch(1 + round).wait(wait);
      log.start().wait(wait);
      log.restoreJournals().wait(wait);
      disk = std::make_unique<Disk>(log.partnerQueue(), ownerRecordBytes(4120));
      if (!round) write(wait, *disk);
      else if (round == 1) interrupt(wait, *disk, root / "partner-records");
      else {
        KJ_REQUIRE(disk->admissionClosed() && disk->fenced(shard, term) &&
            disk->uploadedFor(shard, term, "", 1).wait(wait).databases == std::vector{db});
        KJ_REQUIRE(disk->recover(PartnerScope{shard, term}, "", 1).positions.empty());
        disk->trim(at(4), true, 19).wait(wait);
        disk->trim(at(4), true, 20).wait(wait);
        KJ_REQUIRE(disk->lookup(at(4))->notifiedThrough == 4 && disk->recover({}, "", 1).positions.size() == 1);
        KJ_REQUIRE(disk->uploadedFor(shard, term, "", 1).wait(wait).databases.empty());
      }
    }
    reject([&] { disk->lookup(at(0)); });
    reject([&] { disk->settleFailedAppend(at(4)).wait(wait); });
  }
}

namespace {
const Member local{"owner", 1};
const TermRecord old{shard, 1, {"prior", 1}, "left", std::string(32, 'c'), "first", 1, {}, 0, {"owner"}, 1};
const TermRecord next{shard, 2, local, "one", std::string(32, 'd'), "timeout", 2, old.owner, 1, {}, 0};
const Term previous{WRITE_GENERATION, old.number}, nextTerm{WRITE_GENERATION, next.number};

std::vector<Commit> inputs() {
  auto fs = kj::newDiskFilesystem();
  auto& directory = fs->getCurrent();
  std::vector<Commit> records;
  for (char fill: {'b', 'd'}) {
    Database rootDb{{shard.namespaceId, "0000000000000003" + std::string(48, fill)}, 0};
    auto file = directory.openFile(kj::Path({kj::str(fill, ".frames")}));
    auto bytes = file->readAllBytes();
    KJ_REQUIRE(bytes.size() == 4120);
    std::string frames(bytes.asChars().begin(), bytes.size());
    auto page = ltx::pageChecksum(1, std::string_view(frames).substr(24));
    auto sum = ltx::databaseChecksum(4096, {&page, 1});
    records.push_back({rootDb, shard.number, previous, 1, 0, sum, {10, 4096, std::move(frames)}});
  }
  return records;
}
}  // namespace

// Seed the former partner's two durable commits before the port starts.
// Inspect the recovered position only after the port and worker have ended.
void takeoverJournal(kj::WaitScope& wait, std::filesystem::path root, ObjectStore& objects,
    uint64_t format, bool seed) {
  auto fs = kj::newDiskFilesystem();
  auto path = fs->getCurrentPath().evalNative(root.c_str()).eval("partner-records");
  auto dir = fs->getRoot().openSubdir(path, seed ? kj::WriteMode::CREATE : kj::WriteMode::MODIFY);
  PartnerFiles disk(*dir);
  if (seed) {
    KJ_REQUIRE(objects.createOnce(key(EpochKey{shard, old.number, EpochKey::TERM}),
        encodeTerm(old, format)).wait(wait).created);
    makeLocatorStore(objects, [] { return true; })->createLocator(termLocator(old)).wait(wait);
    KJ_REQUIRE(objects.createOnce(key(EpochKey{shard, old.number, EpochKey::START}),
        encodeStart(Start::OPEN, format)).wait(wait).created);
    for (auto& entry: inputs()) {
      auto cut = key(FileKey{entry.database, {File::CUT, 1, 1, previous}});
      KJ_REQUIRE(objects.createOnce(cut, state::formatOnlyBody(format)).wait(wait).created);
      disk.append(entry, true, 11);
    }
  } else {
    KJ_REQUIRE(disk.fenced(shard, previous), "partner fence lost on restart");
    for (auto& entry: inputs()) {
      auto row = disk.lookup({entry.database, shard.number, previous, 1});
      KJ_REQUIRE(row.has_value() && row->uploadedThrough == 1 && !row->firstRetained);
    }
  }
}

void takeoverTest(kj::AsyncIoContext& io, ObjectStore& objects, NodeGrant& grant,
    BucketMembers& members, uint64_t format, std::shared_ptr<NamespaceRevocations> registry,
    unsigned& pins, bool retry, FinishProbe& probe) {
  auto& wait = io.waitScope;
  auto records = inputs();
  NodeClaim claim{registry, [&](const TermRecord& value) { return value != next; }};
  auto terms = grant.terms(claim.checks());
  auto checkHint = [&](size_t index, Term epoch, uint64_t commit, bool present) -> kj::Promise<void> {
    auto id = records.at(index).database.object.objectId;
    auto response = co_await objects.get(key(AlarmHint{shard, id, epoch, commit, 0}));
    if (present) {
      KJ_REQUIRE(response.status == 200 && response.bytes == state::formatOnlyBody(format));
    } else {
      KJ_REQUIRE(response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey");
    }
  };
  unsigned locators = 0;
  claim.beforeLocator = [&](const AlarmLocator& clue) -> kj::Promise<void> {
    KJ_REQUIRE(clue == termLocator(next) && !pins && !(co_await terms.start(shard, next.number)));
    for (size_t i = 0; i < records.size(); ++i) co_await checkHint(i, nextTerm, 0, true);
    ++locators;
  };

  size_t page = 0;
  NodeFinish finish{io.provider->getTimer(), 2 * kj::SECONDS,
    [](const std::string&) -> std::optional<PeerIdentity> { KJ_UNREACHABLE; }, 1,
    [&](const PartnerPage& answer) -> kj::Promise<void> {
      KJ_REQUIRE(!pins && answer.shard == shard && answer.term == previous &&
          answer.nodeId == local.nodeId && answer.next.empty() == (page == 1) &&
          answer.databases == std::vector{records.at(page).database});
      if (!page) {
        for (size_t i = 0; i < records.size(); ++i) {
          co_await checkHint(i, previous, 1, true);
          auto file = key(FileKey{records[i].database, {File::SMALL_LOG, 1, 1, previous}});
          KJ_REQUIRE((co_await objects.get(file)).status == 200, "premature first page");
        }
      } else {
        co_await checkHint(0, nextTerm, 0, true);
      }
      if (++page == 2 && !retry) KJ_FAIL_REQUIRE("lost last partner page");
    }};
  if (!retry) {
    // Each acquire reads the marker for the term, then LOG consults
    // CONTROL for the partner page. A matching namespace id alone is
    // insufficient. A failed deletion read cannot authorize the page.
    KJ_DEFER(probe.beforeMarker = {});
    for (auto fault: {FinishProbe::CHANGED, FinishProbe::UNKNOWN}) {
      unsigned checks = 0;
      probe.beforeMarker = [&]() -> kj::Promise<void> {
        if (++checks == 2) probe.fault = fault;
        return kj::READY_NOW;
      };
      auto denied = grant.acquire(members, claim, finish, next).wait(wait);
      probe.beforeMarker = {};
      KJ_REQUIRE(denied.status == Takeover::WAITING && denied.received == 0 && checks == 2 &&
          probe.fault == FinishProbe::NONE && !page && !pins && !locators);
      for (size_t i = 0; i < records.size(); ++i) checkHint(i, previous, 1, false).wait(wait);
    }

    // Hold both hint checks on CONTROL after LOG has persisted the
    // fence. Cancel the caller. Both uploads must independently reach
    // their own marker checks without a retry to drive them.
    auto entered = kj::newPromiseAndFulfiller<void>();
    auto release = kj::newPromiseAndFulfiller<void>();
    auto held = release.promise.fork();
    auto publishing = kj::newPromiseAndFulfiller<void>();
    unsigned checks = 0;
    probe.beforeMarker = [&]() -> kj::Promise<void> {
      ++checks;
      if (checks == 4) entered.fulfiller->fulfill();
      if (checks == 6) publishing.fulfiller->fulfill();
      if (checks == 3 || checks == 4) return held.addBranch();
      return kj::READY_NOW;
    };
    {
      auto pending = grant.acquire(members, claim, finish, next).fork();
      finish.timer.timeoutAfter(10 * kj::SECONDS,
          entered.promise.exclusiveJoin(pending.addBranch().then([](Takeover) {
        KJ_FAIL_REQUIRE("finish completed before both hint checks");
      }))).wait(wait);
      KJ_REQUIRE(!pending.addBranch().poll(wait) && checks == 4 && !page);
    }
    for (size_t i = 0; i < records.size(); ++i) checkHint(i, previous, 1, false).wait(wait);
    release.fulfiller->fulfill();
    finish.timer.timeoutAfter(10 * kj::SECONDS, kj::mv(publishing.promise)).wait(wait);
    KJ_REQUIRE(checks == 6 && !page && !pins && !locators && !terms.start(shard, next.number).wait(wait));
    probe.beforeMarker = {};
    for (size_t i = 0; i < records.size(); ++i) {
      checkHint(i, previous, 1, true).wait(wait);
      checkHint(i, nextTerm, 0, false).wait(wait);
    }
  }
  auto result = grant.acquire(members, claim, finish, next).wait(wait);
  KJ_REQUIRE(page == 2 && result.required == 1 && result.received == unsigned(retry) &&
      terms.latest(shard).wait(wait) == next && pins == unsigned(retry) && locators == unsigned(retry));
  auto start = terms.start(shard, next.number).wait(wait);
  if (!retry) {
    KJ_REQUIRE(result.status == Takeover::WAITING && !start);
    checkHint(1, nextTerm, 0, false).wait(wait);
    return;
  }
  KJ_REQUIRE(result.status == Takeover::OPEN && start == Start::OPEN);
  auto fs = kj::newDiskFilesystem();
  auto& directory = fs->getCurrent();

  // The first open of either database must replay its own partner log,
  // then leave the next writer after that prefix and the original cut.
  for (auto& entry: records) {
    auto slot = std::make_shared<ProbeSlot>();
    slot->term = nextTerm;
    const File required{File::CUT, 2, 2, nextTerm, previous};
    auto prepare = [&](NodeImage image, std::span<const ListedObject> listing) -> kj::Promise<void> {
      auto& meta = image.image->recovered.database;
      auto name = key(FileKey{entry.database, {File::SMALL_LOG, 1, 1, previous}});
      KJ_REQUIRE(!slot->served && image.winner == next && image.cut == required &&
          listing.size() == 1 && listing.front().key == name &&
          meta.through == 1 && meta.pageSize == 4096 && meta.pageCount == 1 &&
          meta.checksum == entry.postChecksum && image.image->history.checksum() == meta.checksum);
      auto bytes = image.image->reader()->readAllBytes();
      KJ_REQUIRE(bytes.asChars() == kj::arrayPtr(entry.payload.frames.data() + 24, 4096));
      auto file = kj::str(entry.database.object.objectId.back(), ".sqlite");
      auto copy = directory.openFile(kj::Path({file}), kj::WriteMode::CREATE);
      copy->writeAll(bytes);
      copy->sync();
      co_return;
    };
    grant.openDatabase({entry.database, nextTerm, 4096, slot, {}, prepare}).wait(wait);
    LocalPosition replayed{previous, 1, entry.postChecksum};
    KJ_REQUIRE(slot->served && slot->answered == required && slot->position == replayed);
  }
  grant.release(nextTerm);
  KJ_REQUIRE(!pins);
}

}  // namespace coworkerd::data
