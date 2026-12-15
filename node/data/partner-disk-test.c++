#include "partner-disk.h"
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

struct Disk final: PartnerDisk {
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

}  // namespace coworkerd::data
