#include "partner-disk.h"
#include "settlement-links.h"
#include "owner-files.h"
#include "test-bucket-replay.h"
#include "departure-store.h"
#include "node-finish.h"
#include "node-grant.h"
#include "node-opening.h"
#include "ox-local.h"
#include "partner-publication.h"
#include "json.h"
#include "../durable-log.h"
#include "../durable-log-port.h"

#include <capnp/message.h>
#include <fcntl.h>
#include <filesystem>
#include <atomic>
#include <chrono>
#include <fstream>
#include <future>
#include <iostream>

#if __linux__
#include <sys/syscall.h>
// What this program flushes by itself. The round of the write-back is another call.
static std::atomic<unsigned> flushes{0};
static std::atomic<bool> brokenDisk{false};
extern "C" int fsync(int fd) {
  ++flushes;
  if (brokenDisk) {
    errno = EIO;
    return -1;
  }
  return ::syscall(SYS_fsync, fd);
}
#endif

namespace coworkerd::data {
namespace {
const Shard shard{std::string(64, 'a'), 3};
const Database db{{shard.namespaceId, std::string(64, 'b')}, 0};
const Term term{7};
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
  kj::Promise<bool> facetDeleted(Database) override { KJ_UNREACHABLE; }
  kj::Promise<PartnerListingPage> listDatabase(Database, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<PartnerImage>> verifyChain(PartnerPosition, std::vector<PartnerListedFile>) override {
    KJ_UNREACHABLE;
  }
  kj::Promise<void> ensureHint(AlarmHint) override { KJ_UNREACHABLE; }
  kj::Promise<void> createSmallLog(FileKey, std::string) override { KJ_UNREACHABLE; }
};

template <class F>
void reject(F f) {
  KJ_REQUIRE(kj::runCatchingExceptions(f) != kj::none, "unproven partner disk result");
}

// An ordinary scoped continuation must not need another drain slot.
// Read the actual journal after a node restart, with one unrelated
// namespace consuming the only slot. Keep the raw page cursor from
// before the restart and retire the earlier answer twice.
const Shard other{std::string(64, 'e'), shard.number};
const Term successor{term + 1};
constexpr uint64_t limit = 68u << 20;

struct Store final: HintStore {
  std::string permanent, failed;
  std::vector<std::string> reads;
  unsigned creates = 0;
  kj::Promise<void>* hold = nullptr;
  kj::Promise<ObjectResponse> get(std::string path) {
    reads.push_back(path);
    if (path == failed) co_return ObjectResponse{503, ""};
    bool present = path == permanent;
    if (hold) co_await *std::exchange(hold, nullptr);
    if (present) co_return ObjectResponse{200, ""};
    co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
  }
  kj::Promise<CreateResult> createOnce(std::string, std::string) {
    ++creates;
    return CreateResult{true, 200};
  }
  kj::Promise<std::optional<ListedObject>> headObject(std::string) { KJ_UNREACHABLE; }
  kj::Promise<void> createOnce(AlarmHint) override { KJ_UNREACHABLE; }
  kj::Promise<ObjectListingPage> list(Shard, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<bool> latest(Shard, Term) override { KJ_UNREACHABLE; }
  kj::Promise<void> remove(AlarmHint) override { KJ_UNREACHABLE; }
};

struct Peer final: Disk {
  using Disk::Disk;
  Store store;
  PartnerFacetReads<Store> marks{store};
  kj::Promise<void>* refusal = nullptr;
  kj::Promise<void>* publication = nullptr;

  PartnerNamespace namespaceState(std::string_view ns) const override {
    if (ns == other.namespaceId) return {PartnerNamespace::REGISTERED, 4};
    return Disk::namespaceState(ns);
  }
  kj::Promise<void> fenceAndFlush(Shard s, Term t) override {
    if (s == other && refusal) co_await *std::exchange(refusal, nullptr);
    co_await Disk::fenceAndFlush(std::move(s), t);
  }
  kj::Promise<bool> facetDeleted(Database facet) override {
    return marks.deleted(facet);
  }
  kj::Promise<void> createSmallLog(FileKey file, std::string bytes) override {
    PartnerPublication<Store> writer(marks, store, file.database, shard, file.file.term, limit,
        {[]() -> kj::Promise<void> { return kj::READY_NOW; }, [] { return true; },
         [&] { return namespaceState(shard.namespaceId); }});
    store.hold = std::exchange(publication, nullptr);
    co_await writer.createSmallLog(std::move(file), std::move(bytes));
  }
};

void overlap(kj::WaitScope& wait, Peer& peer) {
  PartnerLog log("receiver", peer, 30000, limit, ltx::codec());
  auto entry = record(1, 6);
  entry.term = 2;  // before the terms of the cases that follow
  auto& bytes = entry.payload.frames;
  bytes.replace(0, 24, 24, '\0');
  bytes[3] = bytes[7] = 1;
  auto page = ltx::pageChecksum(1, std::string_view(bytes).substr(24));
  entry.postChecksum = ltx::databaseChecksum(4096, {&page, 1});
  peer.appendAndFlush(entry, true, 1).wait(wait);
  auto gate = kj::newPromiseAndFulfiller<void>();
  peer.publication = &gate.promise;
  auto stale = log.tick(90001);
  auto path = key(FacetKey{entry.database, true});
  KJ_REQUIRE(!stale.poll(wait) && !peer.publication && !peer.store.hold &&
      peer.store.reads == std::vector<std::string>({path, path}));
  // O6's own mark check has returned. Only the final GET is outstanding.
  entry.term++;
  entry.number++;
  entry.preChecksum = entry.postChecksum;
  peer.appendAndFlush(entry, true, 2).wait(wait);
  peer.store.permanent = path;
  auto answer = log.finish(shard, entry.term, 4, "", 1).wait(wait);
  KJ_REQUIRE(answer.databases == std::vector{entry.database} && peer.store.reads.size() >= 4 &&
      peer.store.reads.back() == path && peer.lookup({entry.database, shard.number, entry.term, 0})->settledThrough == 2);
  gate.fulfiller->fulfill();
  reject([&] { stale.wait(wait); });
  PartnerPosition before{entry.database, shard.number, 2, 1};
  KJ_REQUIRE(!peer.store.creates && peer.lookup(before)->firstRetained == 1);
  log.tick(90002).wait(wait);
  KJ_REQUIRE(!peer.store.creates && peer.lookup(before)->settledThrough == 1);
}

void continuation(kj::WaitScope& wait, Peer& peer, std::string& cursor) {
  PartnerLimits limits;
  limits.pendingScopes = 1;
  PartnerLog log("receiver", peer, 30000, limit, ltx::codec(), limits);
  auto finish = [&](std::string from) { return log.finish(shard, term, successor, std::move(from), 1).wait(wait); };
  if (cursor.empty()) {
    for (uint32_t n: {0, 1, 2}) {
      peer.appendAndFlush(record(1, n), true, 3).wait(wait);
      peer.trim(at(1, n), false, 4).wait(wait);
    }
    auto first = finish("");
    KJ_REQUIRE(first.databases == std::vector{db} && !first.next.empty());
    cursor = first.next;
    return;
  }
  KJ_REQUIRE(peer.fenced(shard, term) && peer.recover(PartnerScope{shard, term}, "", 3).positions.empty());
  auto gate = kj::newPromiseAndFulfiller<void>();
  peer.refusal = &gate.promise;
  auto busy = log.finish(other, term, successor, "", 1);
  KJ_REQUIRE(!busy.poll(wait) && !peer.refusal && log.activity().pendingScopes == 1);
  reject([&] { finish(""); });
  auto child = at(1, 1).database;
  auto sibling = at(1, 2).database;
  auto mark = key(FacetKey{child, true});
  peer.store.failed = mark;
  reject([&] { finish(cursor); });
  KJ_REQUIRE(peer.store.reads == std::vector{mark});
  peer.store.failed.clear();
  auto second = finish(cursor);
  KJ_REQUIRE(second.databases == std::vector{child} && !second.next.empty());
  log.uploaded(at(1), 8).wait(wait);
  log.uploaded(at(1), 9).wait(wait);
  KJ_REQUIRE(peer.lookup(at(1))->notifiedThrough == 1 && finish(cursor).databases == second.databases);
  auto last = finish(second.next);
  KJ_REQUIRE(last.databases == std::vector{sibling} && last.next.empty() &&
      peer.store.reads == std::vector<std::string>({mark, mark, mark, key(FacetKey{sibling, true})}));
  KJ_REQUIRE(!busy.poll(wait) && log.activity().pendingScopes == 1);
  gate.fulfiller->fulfill();
  KJ_REQUIRE(busy.wait(wait).databases.empty() && !log.activity().pendingScopes);
}

void facet(kj::WaitScope& wait, Disk& disk, unsigned round) {
  // In a shard of its own. The refusal of a later term would clear `term`.
  const Shard beside{shard.namespaceId, shard.number + 1};
  auto pos = at(4, 2);
  pos.shard = beside.number;
  auto entry = record(3, 2);
  entry.shard = beside.number;
  if (!round) {
    // The queued append owns its copy. Drop both waiters and require a
    // closed stream with all evidence when the barrier returns.
    { auto lost = disk.appendAndFlush(entry, true, 13); }
    { auto lost = disk.closeDeleted(pos); }
    disk.settleFailedAppend(pos).wait(wait);
  }
  auto row = disk.lookup(pos);
  KJ_REQUIRE(row.has_value() && row->durable.through == 3 && row->closedThrough == 4 &&
      row->uploadedThrough == 2 && row->notifiedThrough == 0);
  reject([&] { disk.appendAndFlush(entry, true, 14).wait(wait); });
  reject([&] { disk.trim(pos, true, 15).wait(wait); });
  if (round < 2) {
    KJ_REQUIRE(!row->settledThrough && row->lastRetained == 3 && disk.readCommit(row->durable).number == 3);
    if (round == 0) return;
    disk.fenceAndFlush(beside, pos.term).wait(wait);
    reject([&] { disk.uploadedFor(beside, pos.term, "", 1).wait(wait); });
    auto empty = pos;
    empty.database.number = 5;
    empty.through = 0;
    disk.closeDeleted(empty).wait(wait);
    auto pending = disk.recover(PartnerScope{beside, pos.term}, "", 2);
    KJ_REQUIRE(pending.positions.size() == 2 && pending.positions.back().closedThrough == 0 &&
        !pending.positions.back().settledThrough);
    disk.settleDeleted(empty).wait(wait);
    { auto lost = disk.settleDeleted(pos); }
    disk.settleFailedAppend(pos).wait(wait);
    row = disk.lookup(pos);
  }
  KJ_REQUIRE(row.has_value() && row->settledThrough == 4 && !row->lastRetained &&
      row->uploadedThrough == 2 && !row->notifiedThrough);
  reject([&] { disk.readCommit(row->durable); });
  auto page = disk.uploadedFor(beside, pos.term, "", 1).wait(wait);
  KJ_REQUIRE(page.databases == std::vector{pos.database} && !page.next.empty());
  auto rest = disk.recover(PartnerScope{beside, pos.term}, "", 2);
  KJ_REQUIRE(rest.positions.size() == 2 && rest.positions.back().settledThrough == 0);
  if (round == 2) {
    disk.status = PartnerNamespace::REMOVED;
    KJ_DEFER(disk.status = PartnerNamespace::REGISTERED);
    disk.discardDeleted(pos).wait(wait);
    disk.discardDeleted(rest.positions.back().durable).wait(wait);
    KJ_REQUIRE(!disk.lookup(pos) && disk.uploadedFor(beside, pos.term, "", 1).wait(wait).databases.empty());
  }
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
  // A file that cannot be read now is not a lost one. No mutation or
  // re-open can shorten the prefix for it. Restore the file, then retry.
  std::filesystem::path path;
  for (auto& item: std::filesystem::directory_iterator(directory)) {
    if (item.path().extension() == ".record") path = item.path();
  }
  KJ_REQUIRE(!path.empty());
  auto held = directory.parent_path() / "held";
  std::filesystem::rename(path, held);
  std::filesystem::create_directory(path);
  reject([&] { disk.readCommit(at(4)); });
  reject([&] { disk.trim(at(4), false, 15).wait(wait); });
  reject([&] { disk.lookup(at(0)); });
  reject([&] { disk.fenced(shard, term); });
  reject([&] { disk.admissionClosed(); });
  reject([&] { disk.recover({}, "", 4); });
  reject([&] { disk.settleFailedAppend(at(4)).wait(wait); });
  std::filesystem::remove(path);
  std::filesystem::rename(held, path);
  disk.settleFailedAppend(at(4)).wait(wait);
  KJ_REQUIRE(disk.readCommit(at(4)).number == 4);
  { auto lost = disk.trim(at(4), false, 16); }
  auto page = disk.uploadedFor(shard, term, "", 1).wait(wait);
  KJ_REQUIRE(page.databases == std::vector{db} && page.next.empty());
  // The file goes after the round that took its position to the disk.
  for (int i = 0; i < 1000 && std::filesystem::exists(path); ++i) ::usleep(5000);
  KJ_REQUIRE(!std::filesystem::exists(path));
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

struct FileGate {
  std::promise<void> started, release;
};
std::atomic<FileGate*> held{nullptr};  // The file worker stops at its next look at the clock.

// New records of a term without partners that wait in the queue of the file
// worker reach the disk together. Any other job finds the earlier ones there.
void ownRecords(kj::AsyncIoContext& io, const ObjectStoreConfig& store, const std::filesystem::path& stack) {
  auto& wait = io.waitScope;
  state::NamespaceRegistration space{shard.namespaceId, "tenant", state::NamespaceRegistration::CLASS, 1, 1};
  auto disk = kj::newDiskFilesystem();
  auto dir = disk->getRoot().openSubdir(disk->getCurrentPath().evalNative(stack.c_str()).eval("owner-records"),
      kj::WriteMode::CREATE | kj::WriteMode::CREATE_PARENT);
  auto database = [](uint32_t number) { return Database{db.object, number}; };
  for (uint32_t number: {0, 1, 2}) RecoveryJournal(*dir, database(number), term).registered(space);
  DurableLog log({"receiver", "restart", stack, {}}, store, io.provider->getNetwork(),
      io.provider->getTimer(), *io.lowLevelProvider, {}, {});
  auto lease = std::make_shared<NodeLease>(60000, 5000, []() -> double {
    if (auto gate = held.exchange(nullptr)) {
      gate->started.set_value();
      gate->release.get_future().wait();
    }
    return leaseClockMs();
  });
  lease->begin(1);
  KJ_REQUIRE(lease->settled(lease->sent(1, false, 0, 0), true));
  log.setLease(lease, [](uint64_t) {});
  log.setNodeEpoch(1).wait(wait);
  log.start().wait(wait);
  log.restoreJournals().wait(wait);

  const Member self{"receiver", 1};
  auto ticket = std::make_shared<const Member>(self);
  auto send = [&](uint32_t number, OwnerAction action, bool onlyCopy = true) {
    return log.ownerFiles(std::make_shared<const OwnerFileJob>(OwnerFileJob{
        self, ticket, space, database(number), term, 0, std::move(action), onlyCopy}));
  };
  auto commit = [&](uint32_t number, uint64_t n) {
    auto result = record(n, number);
    result.shard = 0;
    return result;
  };
  using Reply = std::shared_ptr<const OwnerFileReply>;
  // Holds the worker in the first job until all of them are in its queue.
  auto queued = [&](unsigned expected, auto enqueue) {
    FileGate gate;
    held = &gate;
    kj::Vector<kj::Promise<Reply>> sent;
    enqueue(sent, gate.started.get_future());
#if __linux__
    auto before = flushes.load();
#endif
    for (auto& reply: sent) KJ_REQUIRE(!reply.poll(wait), "answered before the disk had it");
    gate.release.set_value();
    auto replies = kj::joinPromises(sent.releaseAsArray()).wait(wait);
#if __linux__
    KJ_REQUIRE(flushes - before == expected, flushes.load(), before, expected);
#endif
    return replies;
  };
  auto there = [&](uint32_t number, uint64_t n) { return bool(OwnerFiles(*dir, database(number), term, 0).read(n)); };

  // Twelve records and the directory twice: once for what the worker took
  // first, once for all the others.
  auto replies = queued(12 + 2, [&](auto& sent, auto started) {
    for (uint64_t n = 1; n <= 4; ++n) {
      for (uint32_t number: {0, 1, 2}) {
        sent.add(send(number, commit(number, n)));
        // The file worker chooses a whole batch before reading the clock.
        // Let it take the first record alone before queuing the other eleven.
        if (sent.size() == 1) {
          KJ_REQUIRE((started.wait_for(std::chrono::seconds(5)) == std::future_status::ready));
        }
      }
    }
  });
  for (size_t i = 0; i < replies.size(); ++i) {
    auto n = i / 3 + 1;
    KJ_REQUIRE(replies[i]->evidence.database == database(i % 3) && replies[i]->evidence.exposed == n &&
        there(i % 3, n));
  }
  // The question for record 5 is behind it in the queue and gets it. The
  // records behind the question do not hold it up.
  replies = queued(2 + 3, [&](auto& sent, auto) {
    sent.add(send(0, commit(0, 5)));
    sent.add(send(0, RetainedCommit{5, false}));
    sent.add(send(0, commit(0, 6)));
    sent.add(send(1, commit(1, 5)));
  });
  KJ_REQUIRE(replies[1]->retained.has_value() && replies[1]->retained->number == 5);
  // With partners nobody waits for the disk.
  queued(0, [&](auto& sent, auto) { sent.add(send(2, commit(2, 5), false)); });
#if __linux__
  brokenDisk = true;
  kj::Vector<kj::Promise<Reply>> lost;
  for (uint32_t number: {0, 1}) lost.add(send(number, commit(number, number ? 6 : 7)));
  for (auto& reply: lost) reject([&] { reply.wait(wait); });
  brokenDisk = false;
  KJ_REQUIRE(!there(0, 7) && !there(1, 6));
#endif
  queued(2, [&](auto& sent, auto) { sent.add(send(0, commit(0, 7))); });
  KJ_REQUIRE(there(0, 7) && there(2, 5));
}
}  // namespace

void partnerDiskTest(kj::AsyncIoContext& io, std::filesystem::path root) {
  std::filesystem::create_directories(root);
  ObjectStoreConfig store;
  store.backend = "directory";
  store.directory = root / "objects";
  store.endpoint = "unused";
  auto& wait = io.waitScope;
  std::string cursor;
  ownRecords(io, store, root / "own");
  auto path = root / "finish";
  {
    namespace fs = std::filesystem;
    auto stack = root / "settlement";
    auto archive = stack / "partner-superseded";
    fs::create_directories(stack);
    std::ofstream(archive) << "blocked";
    unsigned warnings = 0;
    std::vector<std::string> events;
    DurableLog::Hooks hooks;
    hooks.line = [&](std::string line) {
      if (line.find("partner-settle") != std::string::npos) events.push_back(line);
      if (line.find("partner-archive-cleanup-failed") != std::string::npos) ++warnings;
    };
    DurableLog log({"receiver", "restart", stack, {}}, store, io.provider->getNetwork(),
        io.provider->getTimer(), *io.lowLevelProvider, {}, std::move(hooks));
    log.setNodeEpoch(1).wait(wait);
    log.start().wait(wait);
    log.restoreJournals().wait(wait);
    KJ_REQUIRE(warnings == 1 && fs::is_regular_file(archive));
    Disk disk(log.partnerQueue(), ownerRecordBytes(4120));
    disk.appendAndFlush(record(1), true, 1).wait(wait);
    disk.appendAndFlush(record(2), false, 2).wait(wait);
    disk.fenceAndFlush(shard, term).wait(wait);
    auto refused = [&] {
      reject([&] { disk.supersede(at(2)).wait(wait); });
      KJ_REQUIRE(disk.fenced(shard, term) && disk.lookup(at(0))->firstRetained == 1 &&
          disk.lookup(at(0))->lastRetained == 2);
    };
    refused();
    fs::remove(archive);
    auto fsys = kj::newDiskFilesystem();
    auto dir = fsys->getRoot().openSubdir(fsys->getCurrentPath().evalNative(stack.c_str()), kj::WriteMode::MODIFY);
    auto day = SettlementLinks::today();
    auto folder = [&](int ago) {
      SettlementLinks links(*dir, "partner-superseded", day - std::chrono::days(ago));
      return stack / links.sync();
    };
    auto today = folder(0), seven = folder(7), eight = folder(8);
    fs::path first, second;
    for (auto& entry: fs::directory_iterator(stack / "partner-records")) {
      if (entry.path().string().ends_with(".1.record")) first = entry.path();
      if (entry.path().string().ends_with(".2.record")) second = entry.path();
    }
    KJ_REQUIRE(!first.empty() && !second.empty());
    auto conflict = today / second.filename();
    std::ofstream(conflict) << "different";
    refused();
    KJ_REQUIRE(fs::equivalent(first, today / first.filename()) && !fs::equivalent(second, conflict));
    fs::remove(conflict);
    auto directory = disk.supersede(at(2)).wait(wait);
    KJ_REQUIRE(stack / directory == today);
    log.reportPartnerSettlement(at(2), 1, "cut", false, directory);
    log.reportPartnerSettlement(at(4), 4, "original", false, {});
    KJ_REQUIRE(events.size() == 2 && events[0].find(directory) != std::string::npos &&
        events[1].find("directory") == std::string::npos);
    KJ_REQUIRE(!fs::exists(first) && !fs::exists(second) && fs::exists(conflict) && !disk.lookup(at(0)));
    SettlementLinks::expire(stack, "partner-superseded", day);
    KJ_REQUIRE(fs::exists(seven) && !fs::exists(eight) && fs::exists(conflict));
  }
  std::filesystem::create_directories(path);
  for (unsigned round = 0; round < 2; ++round) {
    DurableLog log({"receiver", "restart", path, {}}, store, io.provider->getNetwork(),
        io.provider->getTimer(), *io.lowLevelProvider, {}, {});
    log.setNodeEpoch(1 + round).wait(wait);
    log.start().wait(wait);
    log.restoreJournals().wait(wait);
    Peer peer(log.partnerQueue(), ownerRecordBytes(4120));
    if (!round) {
      overlap(wait, peer);
      log.reportPartnerSettlement(at(2), 1, "cut", false);
      log.reportPartnerSettlement(at(3), 3, "snapshot", false);
      log.reportPartnerSettlement(at(3), 3, "merge", false);
      log.reportPartnerSettlement(at(4), 4, "original", false);
      log.reportPartnerSettlement(at(5), 5, "original", true);
      KJ_REQUIRE(log.json("{}").find("\"partnerSettlements\":{\"original\":1,\"cut\":1,\"snapshot\":1,\"merge\":1,\"conflicts\":1}") !=
          std::string::npos);
    } else {
      KJ_REQUIRE(log.json("{}").find("\"partnerSettlements\":{\"original\":0,\"cut\":0,\"snapshot\":0,\"merge\":0,\"conflicts\":0}") !=
          std::string::npos);
    }
    continuation(wait, peer, cursor);
  }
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
      if (round) facet(wait, *disk, round);
      if (!round) {
        write(wait, *disk);
        facet(wait, *disk, round);
      } else if (round == 1) interrupt(wait, *disk, root / "partner-records");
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
const TermRecord old{shard, 1, {"prior", 1}, "left", std::string(32, 'c'), {"owner"}, 1};
const TermRecord next{shard, 2, local, "one", std::string(32, 'd'), {}, 0};
const Term previous{old.number}, nextTerm{next.number};

// Give position one a different SQLite user_version. The retained
// position two rewrites the same page with the original frame.
std::string predecessor(std::string_view frames) {
  std::string page(frames.substr(24));
  page.at(63) ^= 1;
  return page;
}

std::vector<Commit> inputs(int64_t unixMs = 10) {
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
    auto before = predecessor(frames);
    auto checksum = ltx::pageChecksum(1, before);
    auto pre = ltx::databaseChecksum(4096, {&checksum, 1});
    records.push_back({rootDb, shard.number, previous, 2, pre, sum, {unixMs, 4096, std::move(frames)}});
  }
  return records;
}
}  // namespace

// Seed the former partner's two durable commits before the port starts.
// Inspect the recovered position only after the port and worker have ended.
void takeoverJournal(kj::WaitScope& wait, std::filesystem::path root, ObjectStore& objects,
    uint64_t format, bool seed, bool remote) {
  auto fs = kj::newDiskFilesystem();
  auto path = fs->getCurrentPath().evalNative(root.c_str()).eval("partner-records");
  auto dir = fs->getRoot().openSubdir(path, seed ? kj::WriteMode::CREATE : kj::WriteMode::MODIFY);
  PartnerFiles disk(*dir);
  if (seed) {
    auto source = old;
    if (remote) source.partners = {"peer"};
    KJ_REQUIRE(objects.createOnce(key(TermKey{shard, old.number, TermKey::TERM}),
        encodeTerm(source, format)).wait(wait).created);
    makeLocatorStore(objects, [] { return true; })->createLocator(termLocator(old)).wait(wait);
    for (auto& entry: inputs()) {
      auto cut = key(FileKey{entry.database, {File::CUT, 1, 1, previous}});
      KJ_REQUIRE(objects.createOnce(cut, state::formatOnlyBody(format)).wait(wait).created);
      auto before = predecessor(entry.payload.frames);
      auto name = key(FileKey{entry.database, {File::SMALL_LOG, 1, 1, previous}});
      std::string bytes;
      ltx::codec().write({3, 0, 4096, 1, 1, 1, 0, 9}, entry.preChecksum,
          [&](const ltx::Page& emit) { emit(1, before); }, [&](std::string_view part) { bytes.append(part); });
      KJ_REQUIRE(objects.createOnce(name, std::move(bytes)).wait(wait).created);
      // The remote case must obtain this record from its prior owner.
      if (remote) continue;
      // The prefix proves coverage but the journal has no prior page size.
      disk.append(entry, true, 11);
      KJ_REQUIRE(!disk.lookup({entry.database, shard.number, previous, 2})->uploadedPageSize);
    }
  } else {
    KJ_REQUIRE(disk.fenced(shard, previous), "partner fence lost on restart");
    for (auto& entry: inputs()) {
      auto row = disk.lookup({entry.database, shard.number, previous, 2});
      KJ_REQUIRE(row.has_value() && row->uploadedThrough == 2 && !row->firstRetained);
      reject([&] { disk.append(entry, true, 12); });
      ++entry.number;
      entry.preChecksum = entry.postChecksum;
      reject([&] { disk.append(entry, false, 13); });
    }
  }
}

// No client, successor, coverage notice or finish RPC during this run.
// Read the independently visible objects first and inspect the journal
// only after shutting down the LOG worker.
kj::Promise<void> awaitIdleLogs(ObjectStore& objects, kj::Timer& timer, uint64_t format) {
  for (auto& entry: inputs()) {
    auto name = key(FileKey{entry.database, {File::SMALL_LOG, 2, 2, previous}});
    for (;;) {
      auto response = co_await objects.get(name);
      if (response.status == 200) break;
      KJ_REQUIRE(response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey");
      co_await timer.afterDelay(20 * kj::MILLISECONDS);
    }
    auto hint = co_await objects.get(key(AlarmHint{shard, entry.database.object.objectId, previous, 2, 0}));
    KJ_REQUIRE(hint.status == 200 && hint.bytes == state::formatOnlyBody(format));
  }
}

void checkIdleLogs(std::filesystem::path root) {
  auto fs = kj::newDiskFilesystem();
  auto path = fs->getCurrentPath().evalNative(root.c_str()).eval("partner-records");
  auto dir = fs->getRoot().openSubdir(path, kj::WriteMode::MODIFY);
  PartnerFiles disk(*dir);
  KJ_REQUIRE(!disk.fenced(shard, previous) && !disk.admissionClosed());
  for (auto& entry: inputs()) {
    auto row = disk.lookup({entry.database, shard.number, previous, 2});
    KJ_REQUIRE(row.has_value() && row->uploadedThrough == 2 && !row->notifiedThrough &&
        !row->firstRetained && !row->lastRetained && row->uploadedChecksum == entry.postChecksum &&
        row->uploadedPageSize == entry.payload.pageSize, "missing autonomous publication");
  }
}

// Drop the first transfer reply between the port and the owner. A new
// process must recover the immutable commit from the original directory.
void sendTakeoverHistory(kj::WaitScope& wait, DurableLogPort& prior, ObjectStore& objects,
    const std::filesystem::path& root, bool firstSend) {
  struct Sender final: OwnerIO {
    OwnerFiles& files;
    std::string before;
    kj::PromiseFulfillerPair<Commit> sent = kj::newPromiseAndFulfiller<Commit>();
    Sender(OwnerFiles& files, std::string before): files(files), before(std::move(before)) {}
    ~Sender() noexcept override = default;
    uint64_t recordBytes(const CommitFrames& c) const override { return ownerRecordBytes(c.frames.size()); }
    bool openAndLeased(const TermRecord&) const override { return true; }
    uint64_t monotonicMs() const override { return 1; }
    kj::Promise<void> waitUntil(uint64_t) override { return kj::NEVER_DONE; }
    std::string oldPage(uint64_t through, uint32_t n) override {
      KJ_REQUIRE(through == 1 && n == 1);
      return before;
    }
    RecordReader records() const override {
      return [this](uint64_t number) -> std::shared_ptr<const Commit> {
        auto entry = files.read(number);
        return entry ? std::make_shared<const Commit>(std::move(*entry)) : nullptr;
      };
    }
    kj::Promise<void> flush(const Commit& commit) override {
      files.append(commit);
      return kj::READY_NOW;
    }
    kj::Promise<void> send(std::string peer, const Commit& commit, bool prefix) override {
      KJ_IF_SOME(error, kj::runCatchingExceptions([&] {
        auto saved = files.read(commit.number);
        KJ_REQUIRE(peer == "peer" && prefix && saved && saved->payload.unixMs == commit.payload.unixMs &&
            files.evidence().exposed == commit.number, "send preceded the durable owner time");
        sent.fulfiller->fulfill(Commit(commit));
      })) {
        sent.fulfiller->reject(kj::mv(error));
      }
      return kj::READY_NOW;
    }
    kj::Promise<void> ensureFacet(Database, Term) override { KJ_UNREACHABLE; }
    void uploaded(std::string, const Database&, Term, uint64_t) override { KJ_UNREACHABLE; }
  };
  auto fs = kj::newDiskFilesystem();
  auto path = fs->getCurrentPath().evalNative(root.c_str()).eval("owner-records");
  auto dir = fs->getRoot().openSubdir(path, firstSend ? kj::WriteMode::CREATE : kj::WriteMode::MODIFY);
  state::NamespaceRegistration space{shard.namespaceId, "blue", state::NamespaceRegistration::CLASS, 1024, 1};
  auto target = prior.dataPeer("peer").value();
  auto source = old;
  source.partners = {"peer"};
  auto append = [&](Commit record, bool prefix) {
    auto owner = source;
    owner.number = record.term;
    return prior.transfer(std::make_shared<const OwnerTransfer>(OwnerTransfer{
        owner, target, OwnerTransfer::Append{std::make_shared<const Commit>(std::move(record)), prefix}}));
  };
  // A fresh sample at restart would be 30. Only the retained record
  // carries the original timestamp into the two concurrent retries.
  for (auto& entry: inputs(firstSend ? 10 : 30)) {
    OwnerFiles files(*dir, entry.database, previous, shard.number);
    if (firstSend) {
      auto image = test::replayDatabase(objects, entry.database, wait);
      KJ_REQUIRE(image.pages.size() == 1 && image.history.checksum() == entry.preChecksum);
      files.prepare(space, {File::CUT, 1, 1, previous}, image.history);
      Sender disk(files, image.pages.front());
      auto budget = makeNodeUploadBudget();
      OwnerLog owner(entry.database, source, {1, entry.preChecksum, 4096, 1}, {4096, {}},
          defaultPendingLimits(1000), disk, ltx::checksums(), *budget);
      auto ticket = std::get<Ticket>(owner.reserve(disk.recordBytes(entry.payload)));
      auto result = owner.append(std::move(ticket), entry.payload, 1000);
      auto sent = disk.sent.promise.wait(wait);
      KJ_REQUIRE(sent.number == 2 && sent.payload.unixMs == 10 && sent.postChecksum == entry.postChecksum);
      auto wrong = sent;
      ++wrong.term;
      reject([&] { append(wrong, true).wait(wait); });
      auto gap = append(sent, false).wait(wait);
      KJ_REQUIRE(gap.kind == TransferReply::RESUME && !gap.through && gap.current());
      auto lost = append(std::move(sent), true).wait(wait);
      KJ_REQUIRE(lost.kind == TransferReply::CONFIRMED && lost.through == 2 && lost.current() &&
          !result.poll(wait), "lost ACK confirmed the owner");
      continue;
    }
    auto saved = files.read(entry.number);
    KJ_REQUIRE(saved.has_value() && saved->payload.unixMs == 10 && saved->payload.frames == entry.payload.frames &&
        saved->preChecksum == entry.preChecksum && saved->postChecksum == entry.postChecksum,
        "owner restart changed the durable commit");
    // Two sends on the same pooled connection must not share a sink.
    auto both = kj::joinPromises(kj::arr(append(*saved, true), append(*saved, true))).wait(wait);
    for (const auto& reply: both) {
      KJ_REQUIRE(reply.kind == TransferReply::CONFIRMED && reply.through == entry.number && reply.current(),
          "peer did not confirm the retained commit");
    }
    KJ_REQUIRE(!both[0].connection.owner_before(both[1].connection) &&
        !both[1].connection.owner_before(both[0].connection));
    auto covered = PartnerPosition{entry.database, shard.number, previous, 1};
    auto notice = prior.transfer(std::make_shared<const OwnerTransfer>(
        OwnerTransfer{source, target, covered})).wait(wait);
    KJ_REQUIRE(notice.current() && notice.kind == TransferReply::NONE);
  }
}

void checkTakeoverHistory(PartnerFiles& disk) {
  for (auto& entry: inputs()) {
    auto row = disk.lookup({entry.database, shard.number, previous, 2});
    KJ_REQUIRE(row.has_value() && row->durable.through == 2 && row->firstRetained == 2 && row->lastRetained == 2 &&
        row->uploadedThrough == 1 && row->notifiedThrough == 1 && !row->uploadedPageSize);
    auto saved = disk.read(row->durable);
    KJ_REQUIRE(saved.payload.frames == entry.payload.frames && saved.preChecksum == entry.preChecksum &&
        saved.postChecksum == entry.postChecksum && saved.payload.unixMs == entry.payload.unixMs);
  }
}

void takeoverTest(kj::AsyncIoContext& io, ObjectStore& objects, NodeGrant& grant,
    BucketMembers& members, uint64_t format, std::shared_ptr<NamespaceRevocations> registry,
    unsigned& pins, bool retry, FinishProbe& probe, DurableLogPort* remote, const std::string& cluster,
    bool withdrew, bool autonomous) {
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
    KJ_REQUIRE(clue == termLocator(next) && !pins && (co_await terms.latest(shard)) == next);
    for (size_t i = 0; i < records.size(); ++i) co_await checkHint(i, nextTerm, 0, true);
    ++locators;
  };

  size_t page = 0;
  unsigned proposals = 0;
  claim.waitToDispatch = [&]() -> kj::Promise<void> {
    KJ_REQUIRE(retry && (remote || page == records.size()) && ++proposals == 1,
        "sent an opening before collecting all local finish pages");
    KJ_REQUIRE((co_await terms.latest(shard)) != next, "candidate was already published");
    for (size_t i = 0; i < records.size(); ++i) co_await checkHint(i, nextTerm, 0, true);
  };
  NodeFinish finish{io.provider->getTimer(), 2 * kj::SECONDS,
    [](const std::string&) -> std::optional<PeerIdentity> { KJ_UNREACHABLE; }, 1,
    [&](const std::string& cursor, const PartnerPage& answer) -> kj::Promise<void> {
      KJ_REQUIRE(!pins && answer.shard == shard && answer.term == previous &&
          answer.nodeId == local.nodeId && answer.next.empty() == (page == 1) &&
          answer.databases == std::vector{records.at(page).database});
      if (!page) {
        for (size_t i = 0; i < records.size(); ++i) {
          co_await checkHint(i, previous, 2, true);
          auto file = key(FileKey{records[i].database, {File::SMALL_LOG, 2, 2, previous}});
          KJ_REQUIRE((co_await objects.get(file)).status == 200, "premature first page");
        }
      } else {
        co_await checkHint(0, nextTerm, 0, true);
      }
      if (retry) {
        const auto& database = answer.databases.front();
        std::cout << "ox-finish-page {\"node\":" << json::quote(answer.nodeId)
                  << ",\"term\":" << answer.term
                  << ",\"cursor\":" << json::quote(cursor)
                  << ",\"next\":" << json::quote(answer.next)
                  << ",\"databases\":[{\"object\":" << json::quote(database.object.objectId)
                  << ",\"number\":" << database.number << "}]}" << std::endl;
      }
      if (++page == 2 && !retry) KJ_FAIL_REQUIRE("lost last partner page");
    }};
  if (remote) {
    auto target = remote->dataPeer("peer").value();
    KJ_REQUIRE(target.registration.clusterId == cluster && target.registration.known.contains("fixture"));
    finish.afterLocal = [](const std::string&, const PartnerPage&) -> kj::Promise<void> { KJ_FAIL_REQUIRE("local answer"); };
    // Generation 3 sends only the term to finish. Ask about the missing
    // second term, including on retries where the first already ended.
    auto wrong = next;
    wrong.number = 3;
    auto call = std::make_shared<const FinishTransfer>(FinishTransfer{wrong, target, nextTerm, {}, {}});
    auto refused = kj::runCatchingExceptions([&] { remote->finishPage(call).wait(wait); });
    KJ_REQUIRE(refused != kj::none && !pins && terms.latest(shard).wait(wait) != next);
    if (!retry) {
      for (size_t i = 0; i < records.size(); ++i) checkHint(i, previous, 2, false).wait(wait);
    }
  } else if (!retry && !autonomous) {
    // Only the first attempt creates the end. Each attempt then
    // consults CONTROL for the partner page. A matching namespace id alone is
    // insufficient. A failed deletion read cannot authorize the page.
    KJ_DEFER(probe.beforeRegistration = {});
    for (auto fault: {FinishProbe::CHANGED, FinishProbe::UNKNOWN}) {
      // The owner's own steps come before the question for the partner page. Without the notices they
      // read the namespace 6 times, and 24 times more while they end the term.
      const unsigned admission = terms.ended(shard, previous).wait(wait) ? 7 : 31;
      unsigned checks = 0;
      probe.beforeRegistration = [&]() -> kj::Promise<void> {
        if (++checks == admission) probe.fault = fault;
        return kj::READY_NOW;
      };
      auto denied = grant.acquire(members, claim, finish, next).wait(wait);
      probe.beforeRegistration = {};
      KJ_REQUIRE(denied.status == Takeover::WAITING && denied.received == 0 && checks == admission &&
          probe.fault == FinishProbe::NONE && !page && !pins && !locators, checks, admission);
      for (size_t i = 0; i < records.size(); ++i) checkHint(i, previous, 2, false).wait(wait);
    }

    // Hold both hint checks on CONTROL after LOG has persisted the
    // fence. Cancel the caller. Both uploads must independently reach
    // their own checks without a retry to drive them.
    auto entered = kj::newPromiseAndFulfiller<void>();
    auto release = kj::newPromiseAndFulfiller<void>();
    auto held = release.promise.fork();
    auto publishing = kj::newPromiseAndFulfiller<void>();
    unsigned checks = 0;
    probe.beforeRegistration = [&]() -> kj::Promise<void> {
      ++checks;
      if (checks == 9) entered.fulfiller->fulfill();
      if (checks == 11) publishing.fulfiller->fulfill();
      if (checks == 8 || checks == 9) return held.addBranch();
      return kj::READY_NOW;
    };
    {
      auto pending = grant.acquire(members, claim, finish, next).fork();
      finish.timer.timeoutAfter(10 * kj::SECONDS,
          entered.promise.exclusiveJoin(pending.addBranch().then([](Takeover) {
        KJ_FAIL_REQUIRE("finish completed before both hint checks");
      }))).wait(wait);
      KJ_REQUIRE(!pending.addBranch().poll(wait) && checks == 9 && !page);
    }
    for (size_t i = 0; i < records.size(); ++i) checkHint(i, previous, 2, false).wait(wait);
    release.fulfiller->fulfill();
    finish.timer.timeoutAfter(10 * kj::SECONDS, kj::mv(publishing.promise)).wait(wait);
    KJ_REQUIRE(checks == 11 && !page && !pins && !locators && terms.latest(shard).wait(wait) != next);
    probe.beforeRegistration = {};
    for (size_t i = 0; i < records.size(); ++i) {
      checkHint(i, previous, 2, true).wait(wait);
      checkHint(i, nextTerm, 0, false).wait(wait);
    }
  }
  auto result = grant.acquire(members, claim, finish, next).wait(wait);
  KJ_REQUIRE(page == (remote ? 0 : 2) && result.required == 1 && result.received == unsigned(retry) &&
      terms.ended(shard, next.number - 1).wait(wait) && pins == unsigned(retry) && locators == unsigned(retry) &&
      proposals == unsigned(retry));
  auto created = terms.latest(shard).wait(wait) == next;
  if (!retry) {
    KJ_REQUIRE(result.status == Takeover::WAITING && !created);
    if (withdrew) {
      for (size_t i = 0; i < records.size(); ++i) checkHint(i, previous, 2, false).wait(wait);
    }
    checkHint(0, nextTerm, 0, !withdrew).wait(wait);
    checkHint(1, nextTerm, 0, false).wait(wait);
    if (!remote && !autonomous) {
      // The full daemon uses its general before-start HTTP response.
      // Exercise the structured native refusal with the real failed finish.
      auto fs = kj::newDiskFilesystem();
      auto identity = fs->getCurrent().openSubdir(kj::Path({"waiting-identity"}), kj::WriteMode::CREATE);
      identity->openFile(kj::Path({"cluster-id"}), kj::WriteMode::CREATE)->writeAll(kj::str(cluster.c_str()));
      auto departure = makeDepartureStore(KJ_SYSCALL_FD(::open("waiting-identity", O_DIRECTORY | O_RDONLY | O_CLOEXEC)),
          {format, cluster}, local.nodeId, [] { return true; });
      ShardWaitTracker tracker(local.nodeId, *departure, local.nodeEpoch);
      tracker.recoverAdmissionState().wait(wait);
      auto predecessor = terms.lastOpen(result.lastOpen);
      tracker.observeTakeover(predecessor, result);
      auto response = tracker.checkRequest(shard);
      KJ_REQUIRE(response.action == ShardRequestAction::WAIT_ERROR && !response.writesAllowed);
      auto record = objects.get(key(TermKey{shard, nextTerm, TermKey::TERM})).wait(wait);
      KJ_REQUIRE(record.status == 404 && objectErrorCode(record.bytes) == "NoSuchKey");
      std::cout << "ox-finish-wait {\"status\":" << tracker.statusJson()
                << ",\"response\":{\"status\":" << response.httpStatus << ",\"body\":" << response.errorJson
                << "},\"candidateStatus\":" << record.status << '}' << std::endl;
    }
    return;
  }
  KJ_REQUIRE(result.status == Takeover::OPEN && created && !terms.ended(shard, next.number).wait(wait));
  auto fs = kj::newDiskFilesystem();
  auto& directory = fs->getCurrent();

  // The first open of either database must replay its own partner log,
  // then leave the next writer after that prefix and the original cut.
  for (auto& entry: records) {
    auto slot = std::make_shared<ProbeSlot>();
    slot->term = nextTerm;
    const File required{File::CUT, 3, 3, nextTerm, previous};
    auto prepare = [&](NodeImage image, std::span<const ListedObject> listing) -> kj::Promise<void> {
      auto& meta = image.image->recovered.database;
      auto name = key(FileKey{entry.database, {File::SMALL_LOG, 1, 1, previous}});
      auto second = key(FileKey{entry.database, {File::SMALL_LOG, 2, 2, previous}});
      KJ_REQUIRE(!slot->served && image.winner == next && image.cut == required &&
          listing.size() == 2 && listing.front().key == name && listing.back().key == second &&
          meta.through == 2 && meta.pageSize == 4096 && meta.pageCount == 1 &&
          meta.checksum == entry.postChecksum && image.image->history.checksum() == meta.checksum);
      auto body = co_await objects.get(second);
      KJ_REQUIRE(body.status == 200);
      auto metadata = ltx::read(body.bytes.size(), [&](uint64_t at, uint64_t n) {
        return body.bytes.substr(at, n);
      }, [](uint32_t, std::string_view) {});
      KJ_REQUIRE(metadata.header.timestampMs == entry.payload.unixMs, "partner upload changed the commit time");
      auto bytes = image.image->reader()->readAllBytes();
      KJ_REQUIRE(bytes.asChars() == kj::arrayPtr(entry.payload.frames.data() + 24, 4096));
      auto file = kj::str(entry.database.object.objectId.back(), ".sqlite");
      auto copy = directory.openFile(kj::Path({file}), kj::WriteMode::CREATE);
      copy->writeAll(bytes);
      copy->sync();
      co_return;
    };
    grant.openDatabase({entry.database, nextTerm, 4096, slot, {}, prepare}).wait(wait);
    LocalPosition replayed{previous, 2, entry.postChecksum};
    KJ_REQUIRE(slot->served && slot->answered == required && slot->position == replayed);
  }
  grant.release(nextTerm);
  KJ_REQUIRE(!pins);
}

}  // namespace coworkerd::data
