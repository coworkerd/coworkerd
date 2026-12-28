#include "owner-log.h"
#include "data-state.h"
#include "object-store.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <deque>
#include <functional>
#include <map>
#include <set>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd::data;

// A small checksum algebra lets the test recompute the entire database
// independently of the owner's incremental updates.
struct Checksums : ltx::Checksums {
  uint64_t pageChecksum(uint32_t page, std::string_view bytes) const override {
    uint64_t value = page;
    for (unsigned char b : bytes) value = value * 131 + b;
    return value | (uint64_t(1) << 63);
  }

  uint64_t replacePage(uint64_t db, uint64_t before, uint64_t after) const override {
    return (db ^ before ^ after) | (uint64_t(1) << 63);
  }

  uint64_t databaseChecksum(uint32_t size, std::span<const uint64_t> pages) const override {
    uint64_t db = 0;
    for (size_t i = 0; i < pages.size(); ++i) {
      if (i != 0x40000000u / size) db ^= pages[i];
    }
    return db | (uint64_t(1) << 63);
  }
};
const Checksums sums;

const Database root{{std::string(64, 'a'), std::string(64, 'b')}, 0};
const Database facet{root.object, 8};
constexpr uint32_t testShard = 0xbbbbbbbbbbbbbbbbull % 1024;
static_assert(testShard == 955);
constexpr Term first{17}, nextTerm{18};
constexpr uint32_t pageSize = 512;
constexpr uint64_t frameSize = 24 + pageSize;
constexpr uint64_t metadata = 71;
constexpr uint64_t recordSize = frameSize + metadata;
constexpr PendingLimits limits{1024 * 1024, 64, 1000};
constexpr auto yes = Confirmation::CONFIRMED;
constexpr auto no = Confirmation::NOT_CONFIRMED;

TermRecord record(unsigned nodes = 4, Term term = first) {
  TermRecord r{};
  r.shard = {root.object.namespaceId, testShard};
  r.number = term;
  r.owner = {"owner", 3};
  r.partners = {"p", "q", "r", "s", "t"};
  r.partners.resize(nodes - 1);
  r.confirmations = std::array{0, 1, 1, 2, 2, 3}.at(nodes - 1);
  return r;
}

void put32(char* p, uint32_t n) {
  for (int i = 3; i >= 0; --i, n >>= 8) p[i] = char(n);
}

CommitFrames transaction(std::initializer_list<std::pair<uint32_t, char>> pages,
    uint32_t count, int64_t time = 123456789) {
  CommitFrames result{time, pageSize, {}};
  for (auto [page, value] : pages) {
    auto offset = result.frames.size();
    result.frames.append(24, '\0').append(pageSize, value);
    put32(result.frames.data() + offset, page);
  }
  put32(result.frames.data() + result.frames.size() - frameSize + 4, count);
  return result;
}

CommitFrames writePage(char value = 'a') {
  return transaction({{1, value}}, 1);
}

// Recompute from the entire expected database, independently of the WAL
// parser, the order of updates and the incremental checksum calculation.
ltx::Sidecar sidecar(std::string_view contents) {
  ltx::Sidecar cache{pageSize, {}};
  for (char c : contents) {
    auto n = cache.checksums.size() + 1;
    cache.checksums.push_back(sums.pageChecksum(n, std::string(pageSize, c)));
  }
  return cache;
}

uint64_t checksum(std::string_view contents) {
  return sums.databaseChecksum(pageSize, sidecar(contents).checksums);
}

void position(OwnerLog& log, std::string peer, uint64_t through, Database db, Term term,
    uint32_t shard, bool refused, OwnerLog::ResumeReason reason = OwnerLog::ResumeReason::REFUSAL) {
  capnp::MallocMessageBuilder message;
  auto p = message.initRoot<rpc::Position>();
  auto s = p.initShard();
  s.setTerm(term);
  s.setNamespaceId(db.object.namespaceId.c_str());
  s.setShard(shard);
  auto d = p.initDatabase();
  d.setObjectId(db.object.objectId.c_str());
  d.setNumber(db.number);
  p.setCommit(through);
  if (refused) log.resume(std::move(peer), p.asReader(), reason);
  else log.confirm(std::move(peer), p.asReader());
}

void ack(OwnerLog& log, std::string peer, uint64_t through, Database db = root,
    Term term = first, uint32_t shard = testShard) {
  position(log, std::move(peer), through, db, term, shard, false);
}

void resume(OwnerLog& log, std::string peer, uint64_t through, Database db = root,
    Term term = first, uint32_t shard = testShard) {
  position(log, std::move(peer), through, db, term, shard, true);
}

FileKey file(const Database& db, Term term, uint64_t end, uint64_t start = 1) {
  return {db, {File::SMALL_LOG, start, end, term}};
}

// The adapter marks a proved mismatch of the facet entry.
kj::Exception mismatch(const char* why) {
  auto error = KJ_EXCEPTION(FAILED, why);
  markFacetMismatch(error);
  return error;
}

bool same(const Commit& a, const Commit& b) {
  return a.database == b.database && a.shard == b.shard && a.term == b.term &&
      a.number == b.number && a.preChecksum == b.preChecksum && a.postChecksum == b.postChecksum &&
      a.payload.pageSize == b.payload.pageSize && a.payload.unixMs == b.payload.unixMs &&
      a.payload.frames == b.payload.frames && a.payload.alarmDueUnixMs == b.payload.alarmDueUnixMs;
}

struct Disk : OwnerIO {
  using Gate = kj::Own<kj::PromiseFulfiller<void>>;
  uint64_t now = 10;
  bool holdRegistration = false;
  std::vector<Gate> registrations;
  bool failNotice = false;
  bool holdSends = false;
  bool disconnected = false;
  bool open = true;
  bool lease = true;
  bool admitting = true;
  bool mayConfirm() const override { return admitting; }
  // The node's lease judged by a lease clock (owner-log-test's uploadAnswerAfterPause); none: `lease` alone.
  std::function<bool()> leaseClock;
  mutable uint64_t membershipEpoch = 3;
  mutable bool expireOnRead = false;
  mutable unsigned readsToExpiry = 0;
  std::unique_ptr<NodeUploadBudget> budget = makeNodeUploadBudget(UINT64_MAX);
  std::map<std::string, std::vector<bool>> proof;
  uint32_t readSize = pageSize;
  std::string recovered;
  std::vector<uint64_t> readAt;
  std::vector<uint32_t> reads;
  std::vector<Commit> local;
  std::vector<Gate> flushes;
  std::map<std::string, std::vector<Commit>> sent;
  std::vector<Gate> sends;
  size_t completed = 0;
  std::map<std::string, std::vector<uint64_t>> notices;
  std::multimap<uint64_t, Gate> timers;

  uint64_t recordBytes(const CommitFrames& c) const override {
    return metadata + c.frames.size();
  }
  bool openAndLeased(const TermRecord& r) const override {
    return open && lease && (!leaseClock || leaseClock()) && r.owner.nodeEpoch == membershipEpoch &&
        r.shard.namespaceId == root.object.namespaceId && r.shard.number == testShard;
  }
  // The lease is in doubt while this is false and openAndLeased() still says yes. `doubtAt`: from this reading on.
  mutable bool held = true;
  mutable unsigned doubtAt = 0;
  bool leaseHeld(const TermRecord& r) const override {
    if (doubtAt && !--doubtAt) held = false;
    return held && openAndLeased(r);
  }
  std::string oldPage(uint64_t through, uint32_t page) override {
    readAt.push_back(through);
    reads.push_back(page);
    return std::string(readSize, recovered.at(page - 1));
  }
  kj::Promise<void> waitUntil(uint64_t deadline) override {
    if (deadline <= now) return kj::READY_NOW;
    auto pair = kj::newPromiseAndFulfiller<void>();
    timers.emplace(deadline, kj::mv(pair.fulfiller));
    return kj::mv(pair.promise);
  }

  kj::Promise<void> flush(const Commit& c) override {
    local.push_back(c);
    auto pair = kj::newPromiseAndFulfiller<void>();
    flushes.push_back(kj::mv(pair.fulfiller));
    return kj::mv(pair.promise);
  }

  kj::Promise<void> ensureFacet(Database db, Term term) override {
    KJ_REQUIRE(db.number != 0 && db == local.front().database && term == local.front().term);
    auto pair = kj::newPromiseAndFulfiller<void>();
    registrations.push_back(kj::mv(pair.fulfiller));
    if (!holdRegistration) registrations.back()->fulfill();
    return kj::mv(pair.promise);
  }

  kj::Promise<void> send(std::string peer, const Commit& c, bool prefixInBucket) override {
    proof[peer].push_back(prefixInBucket);
    sent[peer].push_back(c);
    if (disconnected) return KJ_EXCEPTION(DISCONNECTED, "offline");
    if (!holdSends) return kj::READY_NOW;
    auto pair = kj::newPromiseAndFulfiller<void>();
    sends.push_back(kj::mv(pair.fulfiller));
    // Read through the borrowed reference after a racing upload trims it.
    return pair.promise.then([this, &c, copy = c]() {
      KJ_REQUIRE(same(c, copy));
      ++completed;
    });
  }

  void uploaded(std::string peer, const Database& db, Term term, uint64_t through) override {
    KJ_REQUIRE(local.front().database == db && local.front().term == term);
    if (failNotice && peer == "p") throw std::runtime_error("notice disconnected");
    notices[peer].push_back(through);
  }

  uint64_t monotonicMs() const override {
    if (std::exchange(expireOnRead, false) || (readsToExpiry && !--readsToExpiry)) ++membershipEpoch;
    return now;
  }

  void advance(uint64_t time) {
    now = time;
    while (!timers.empty() && timers.begin()->first <= now) {
      auto timer = timers.extract(timers.begin());
      timer.mapped()->fulfill();
    }
  }

  void land(size_t index, kj::WaitScope& wait) {
    flushes.at(index)->fulfill();
    wait.poll();
  }
};

OwnerLog makeLog(Disk& disk, TermRecord term = record(), Database db = root,
    uint64_t through = 0, PendingLimits bound = limits, NodeUploadBudget* node = nullptr,
    bool facetBindingVerified = false) {
  RecoveredDatabase r{through, through == 0 ? 0 : checksum(disk.recovered),
      pageSize, uint32_t(disk.recovered.size()), facetBindingVerified};
  return OwnerLog(db, term, r, sidecar(disk.recovered), bound, disk, sums, node ? *node : *disk.budget);
}

auto append(OwnerLog& log, CommitFrames frames, uint64_t deadline = 100) {
  auto ticket = std::get<Ticket>(log.reserve(metadata + frames.frames.size()));
  return log.append(std::move(ticket), std::move(frames), deadline);
}

bool canAdmit(OwnerLog& log, uint64_t bytes) {
  return std::holds_alternative<Ticket>(log.reserve(bytes));
}

void framesAndRecovery(kj::WaitScope& wait) {
  Disk disk;
  disk.recovered = "abc";
  auto log = makeLog(disk, record(1), facet, 42);
  auto overwrite = transaction({{3, 'x'}, {2, 'y'}, {3, 'z'}}, 3, 123);
  auto a = append(log, overwrite);
  auto b = append(log, transaction({{2, 'Q'}, {1, 'w'}}, 1, 456));
  auto c = append(log, transaction({{3, 'c'}, {2, 'V'}}, 3, 789));
  KJ_REQUIRE(disk.local.size() == 3 && disk.reads == std::vector<uint32_t>({1, 2, 3}));
  KJ_REQUIRE(disk.readAt == std::vector<uint64_t>({42, 42, 42}));
  KJ_REQUIRE(same(disk.local[0], {facet, testShard, first, 43, checksum("abc"), checksum("ayz"), overwrite}));
  KJ_REQUIRE(disk.local[1].number == 44 && disk.local[1].payload.unixMs == 456);
  KJ_REQUIRE(disk.local[1].preChecksum == checksum("ayz") && disk.local[1].postChecksum == checksum("w"));
  KJ_REQUIRE(disk.local[2].preChecksum == checksum("w") && disk.local[2].postChecksum == checksum("wVc"));
  disk.land(2, wait);
  disk.land(0, wait);
  KJ_REQUIRE(a.wait(wait) == yes && !b.poll(wait) && !c.poll(wait));
  KJ_REQUIRE(log.unuploaded(0, 3).size() == 1);
  disk.land(1, wait);
  KJ_REQUIRE(b.wait(wait) == yes && c.wait(wait) == yes);
  KJ_REQUIRE(log.pending().count == 0 && disk.sent.empty());
  auto entries = log.unuploaded(0, 3);
  KJ_REQUIRE(entries.size() == 3);
  for (size_t i = 0; i < entries.size(); ++i) KJ_REQUIRE(same(entries[i], disk.local[i]));
  log.uploaded(file(facet, first, 44, 43));
  KJ_REQUIRE(log.unuploaded(0, 3).size() == 1 && log.unuploaded(0, 3)[0].number == 45);
}

void confirmations(kj::WaitScope& wait) {
  for (unsigned nodes = 1; nodes <= 4; ++nodes) {
    Disk disk;
    auto log = makeLog(disk, record(nodes));
    auto a = append(log, writePage());
    auto b = append(log, writePage('b'));
    disk.land(1, wait);
    KJ_REQUIRE(disk.sent.empty() && log.unuploaded(0, 3).empty() && !a.poll(wait) && !b.poll(wait));
    ack(log, "p", 2);
    ack(log, "q", 2);
    disk.land(0, wait);
    KJ_REQUIRE(disk.sent.size() == nodes - 1);
    for (const auto& [peer, sent] : disk.sent) {
      KJ_REQUIRE(sent.size() == 2 && same(sent[0], disk.local[0]) && same(sent[1], disk.local[1]));
    }
    if (nodes > 1) {
      ack(log, "unknown", 2);
      ack(log, "p", 2, facet);
      ack(log, "p", 2, root, first + 2);
      ack(log, "p", 2, root, first - 1);
      ack(log, "p", 2, root, first, 8);
      ack(log, "p", 2, {{root.object.namespaceId, "other"}, 0});
      ack(log, "p", 2, {{"other", root.object.objectId}, 0});
      ack(log, "p", 3);
      log.uploaded(file(root, nextTerm, 2));
      log.uploaded(file(root, first, 3));
      KJ_REQUIRE(!a.poll(wait) && !b.poll(wait));
      ack(log, "p", 2);
      if (nodes == 4) {
        ack(log, "p", 2);
        ack(log, "p", 1);
        KJ_REQUIRE(!a.poll(wait) && !b.poll(wait));
        ack(log, "q", 1);
        KJ_REQUIRE(a.poll(wait) && !b.poll(wait));
        ack(log, "r", 2);
      }
    }
    KJ_REQUIRE(a.wait(wait) == yes && b.wait(wait) == yes);
    KJ_REQUIRE(log.unuploaded(0, 3).size() == 2 && log.pending().count == 0);
  }
}

void largerTerms(kj::WaitScope& wait) {
  for (auto r : {record(5), record(6)}) {
    Disk disk;
    auto log = makeLog(disk, r);
    auto a = append(log, writePage());
    disk.land(0, wait);
    for (size_t i = 0; i + 1 < r.confirmations; ++i) {
      ack(log, r.partners[i], 1);
      ack(log, r.partners[i], 1);
      KJ_REQUIRE(!a.poll(wait));
    }
    ack(log, r.partners.back(), 1);
    KJ_REQUIRE(a.wait(wait) == yes);
  }
}

void lostReplies(kj::WaitScope& wait) {
  Disk disk;
  auto r = record(3);
  r.confirmations = 2;  // The recorded count wins even here.
  auto log = makeLog(disk, r);
  disk.disconnected = true;
  auto a = append(log, writePage(), 20);
  disk.land(0, wait);
  disk.advance(19);
  KJ_REQUIRE(!a.poll(wait));
  disk.advance(20);
  KJ_REQUIRE(a.wait(wait) == no && log.pending().count == 1);
  disk.disconnected = false;
  auto b = append(log, writePage('b'));
  disk.land(1, wait);
  KJ_REQUIRE(disk.local[1].number == 2 && disk.local[1].preChecksum == disk.local[0].postChecksum);
  ack(log, "p", 2);
  KJ_REQUIRE(!b.poll(wait));
  disk.sent.clear();
  resume(log, "p", 0, root, nextTerm);
  resume(log, "unknown", 0);
  resume(log, "q", 3);
  KJ_REQUIRE(disk.sent.empty());
  resume(log, "q", 0);
  wait.poll();
  KJ_REQUIRE(disk.sent["q"].size() == 2);
  KJ_REQUIRE(same(disk.sent["q"][0], disk.local[0]) && same(disk.sent["q"][1], disk.local[1]));
  ack(log, "q", 1);
  KJ_REQUIRE(log.pending().count == 1 && !b.poll(wait));
  disk.sent.clear();
  resume(log, "q", 1);
  wait.poll();
  KJ_REQUIRE(disk.sent["q"].size() == 1 && same(disk.sent["q"][0], disk.local[1]));
  ack(log, "q", 2);
  KJ_REQUIRE(b.wait(wait) == yes && log.pending().bytes == 0);
}

void uploadDuringSend(kj::WaitScope& wait) {
  Disk disk;
  auto log = makeLog(disk);
  disk.holdSends = true;
  { auto canceled = append(log, writePage()); }
  auto b = append(log, writePage('b'));
  disk.land(0, wait);
  disk.land(1, wait);
  KJ_REQUIRE(disk.sends.size() == 6);
  disk.admitting = false;
  log.uploaded(file(root, first, 2));
  log.uploaded(file(root, first, 1));
  log.uploaded(file(root, first, 2));
  KJ_REQUIRE(b.wait(wait) == yes && log.unuploaded(0, 3).empty());
  KJ_REQUIRE(log.pending().count == 0 && disk.notices.size() == 3);
  for (auto& [peer, notices] : disk.notices) KJ_REQUIRE(notices == std::vector<uint64_t>{2});
  for (auto& gate : disk.sends) KJ_REQUIRE(!gate->isWaiting());
  wait.poll();
  KJ_REQUIRE(disk.completed == 0);
  ack(log, "p", 1);
  resume(log, "q", 0);
  KJ_REQUIRE(disk.sent["q"].size() == 2 && log.pending().count == 0);
}

// The store's answer to an upload that was in flight while the hypervisor paused the owner's machine (issue 906). Its
// time goes into the lease clock (StoreTimeGauge) as the store client hands the answer over, before uploaded() counts
// the commit; the partners never answered. Paused 34 s with a TTL of 6 s: the lease has ended by the store's time, the
// upload counts nothing and the write is not confirmed. Not paused: the same answer confirms it.
void uploadAnswerAfterPause(kj::WaitScope& wait) {
  for (bool paused : {true, false}) {
    coworkerd::StoreTimeGauge gauge;
    double raw = 5000, store = 1772000000000.0 + 437;
    const double leaseEnd = 5000 + 6000;  // renewed at 5000, TTL 6 s
    auto answer = [&] { gauge.answered(raw, uint64_t((raw + store) / 1000) * 1000); };
    for (; raw < 5900; raw += 100) answer();
    Disk disk;
    disk.leaseClock = [&] { return raw + gauge.aheadMs() < leaseEnd; };
    auto log = makeLog(disk, record(3));
    auto a = append(log, writePage(), 100);
    disk.land(0, wait);
    disk.admitting = false;
    KJ_REQUIRE(!a.poll(wait) && log.unuploaded(0, 3).size() == 1);
    if (paused) store += 34000;
    raw += 600;
    KJ_REQUIRE(disk.leaseClock(), "by its own clocks the owner still holds its lease");
    answer();
    log.uploaded(file(root, first, 1));
    if (paused) {
      KJ_REQUIRE(!disk.leaseClock() && !a.poll(wait) && log.unuploaded(0, 3).size() == 1);
      disk.advance(100);
      KJ_REQUIRE(a.wait(wait) == no);
    } else {
      KJ_REQUIRE(a.wait(wait) == yes && log.unuploaded(0, 3).empty());
    }
  }
}

template <typename F>
void invalid(F&& f) {
  try {
    f();
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error("expected invalid input to fail");
}

void lockPageRecovery(kj::WaitScope& wait) {
  // Use a wide page so crossing SQLite's fixed lock byte only needs
  // 16,386 checksum slots. Generate pages on demand, without a GiB image.
  constexpr uint32_t size = 65536, lock = 0x40000000u / size + 1;
  struct WidePages final : Checksums {
    uint64_t pageChecksum(uint32_t page, std::string_view bytes) const override {
      KJ_REQUIRE(bytes.size() == 65536);
      return Checksums::pageChecksum(page, bytes.substr(0, 8));
    }
  } wide;
  Disk disk;
  disk.readSize = size;
  disk.recovered.assign(lock + 1, 'x');
  std::vector<uint64_t> values(lock + 1, 0);
  std::string old(size, 'x');
  for (uint32_t n = 1; n <= lock + 1; ++n) {
    if (n != lock) values[n - 1] = wide.pageChecksum(n, old);
  }
  RecoveredDatabase recovered{7, wide.databaseChecksum(size, values), size, lock + 1};
  OwnerLog log(root, record(1), recovered, {}, limits, disk, wide, *disk.budget);
  KJ_REQUIRE(disk.reads.size() == lock && disk.reads.back() == lock + 1);
  KJ_REQUIRE(std::find(disk.reads.begin(), disk.reads.end(), lock) == disk.reads.end());
  CommitFrames truncate{123, size, std::string(24, '\0') + std::string(size, 'z')};
  put32(truncate.frames.data(), 1);
  put32(truncate.frames.data() + 4, lock - 1);
  auto reply = append(log, std::move(truncate));
  values.resize(lock - 1);
  values.front() = wide.pageChecksum(1, std::string(size, 'z'));
  KJ_REQUIRE(disk.local.at(0).postChecksum == wide.databaseChecksum(size, values));
  disk.land(0, wait);
  KJ_REQUIRE(reply.wait(wait) == yes);
}

void recoverAlarm(kj::WaitScope& wait) {
  Disk disk;
  disk.budget = makeNodeUploadBudget(recordSize);
  {
    auto log = makeLog(disk, record(2));
    auto frames = writePage();
    frames.alarmDueUnixMs = 23456;
    auto reply = append(log, frames);
    disk.land(0, wait);
    disk.advance(100);
    KJ_REQUIRE(reply.wait(wait) == no);
  }
  // Recovery sees only the locally persisted record. Reattach its charge
  // and reconstruct the immutable hint before reporting coverage.
  auto& stored = disk.local.at(0);
  disk.budget->recover(stored.database, stored.term, stored.number, disk.recordBytes(stored.payload), false);
  KJ_REQUIRE(!disk.budget->reserve(facet, nextTerm, 1));
  AlarmHint hint{{stored.database.object.namespaceId, stored.shard}, stored.database.object.objectId,
      stored.term, stored.number, stored.payload.alarmDueUnixMs.value()};
  const AlarmHint expected{{root.object.namespaceId, testShard}, root.object.objectId, first, 1, 23456};
  KJ_REQUIRE(hint == expected);
  disk.budget->covered(file(root, first, 1));
  KJ_REQUIRE(bool(disk.budget->reserve(facet, nextTerm, recordSize)));
}

void exactAllowance(kj::WaitScope& wait) {
  Disk disk;
  disk.budget = makeNodeUploadBudget(2 * recordSize);
  {
    auto log = makeLog(disk, record(2), root, 0, {2 * recordSize, 3, 5000});
    auto ticket = std::get<Ticket>(log.reserve(2 * recordSize));
    auto a = log.append(std::move(ticket), writePage(), 100);
    KJ_REQUIRE(log.pending().bytes == recordSize && canAdmit(log, recordSize));
    disk.land(0, wait);
    ack(log, "p", 1);
    KJ_REQUIRE(a.wait(wait) == yes && !canAdmit(log, recordSize + 1));
  }
  disk.budget->recover(root, first, 1, recordSize, true);
  KJ_REQUIRE(bool(disk.budget->reserve(facet, first, recordSize)));

  Disk reverse;
  auto log = makeLog(reverse, record(2));
  auto ticket = std::get<Ticket>(log.reserve(2 * recordSize));
  reverse.advance(15);
  auto second = std::get<Ticket>(log.reserve(recordSize));
  auto a = log.append(std::move(second), writePage('a'), 100);
  auto b = log.append(std::move(ticket), writePage('b'), 100);
  reverse.land(1, wait);
  reverse.land(0, wait);
  KJ_REQUIRE(log.pending().bytes == 2 * recordSize && log.pending().oldestAgeMs == 5);
  ack(log, "p", 1);
  KJ_REQUIRE(a.wait(wait) == yes && !b.poll(wait) && log.pending().oldestAgeMs == 5);
  reverse.admitting = false;
  log.uploaded({root, {File::MERGED_LOG, 1, 2, first}});
  KJ_REQUIRE(b.wait(wait) == yes && log.unuploaded(0, 2).empty());
}

void drain(kj::WaitScope& wait) {
  for (bool expire : {false, true}) {
    Disk disk;
    disk.holdRegistration = true;
    disk.budget = makeNodeUploadBudget(2 * recordSize);
    auto log = makeLog(disk, record(2), facet);
    std::vector<uint64_t> covered;
    auto watch = log.observeConfirmed(facet, first, [&](uint64_t n) { covered.push_back(n); });
    auto a = append(log, writePage());
    auto b = append(log, writePage('b'));
    disk.land(0, wait);
    log.stopConfirming();
    log.stopConfirming();
    KJ_REQUIRE(a.wait(wait) == no && b.wait(wait) == no && !canAdmit(log, 1));
    KJ_REQUIRE(!log.drained() && log.unuploaded(0, 1).empty());
    disk.land(1, wait);
    disk.registrations.at(0)->fulfill();
    wait.poll();
    auto page = log.unuploaded(0, 2);
    KJ_REQUIRE(page.size() == 2 && same(page[1], disk.local[1]));
    resume(log, "p", 0, facet);
    ack(log, "p", 2, facet);
    KJ_REQUIRE(disk.sent.empty() && !log.drained() && log.pending().count == 2);
    if (expire) ++disk.membershipEpoch;
    log.uploaded(file(facet, first, 2));
    KJ_REQUIRE(log.drained() == !expire);
    KJ_REQUIRE((expire ? covered.empty() : covered == std::vector<uint64_t>{2}));
    KJ_REQUIRE(bool(disk.budget->reserve(root, nextTerm, 2 * recordSize)) == !expire);
    KJ_REQUIRE(log.unuploaded(0, 2).empty() == !expire);
  }
}

// The shard stops taking writes while two of them wait. Their partner's vote
// comes too late. The bucket still answers them, in time and under the lease.
void uploadIsNoAnswer(kj::WaitScope& wait) {
  // A record reaches the bucket while its write waits for the partners. The
  // write still waits. Its frames stay until it is answered or gives up.
  enum Case { VOTE, DEADLINE, STOP, CLOSE };
  for (auto test : {VOTE, DEADLINE, STOP, CLOSE}) {
    Disk disk;
    disk.budget = makeNodeUploadBudget(3 * recordSize);
    auto log = makeLog(disk, record(2));
    auto a = append(log, writePage());
    auto b = append(log, writePage('b'));
    auto c = append(log, writePage('c'));
    for (size_t i = 0; i < 3; ++i) disk.land(i, wait);
    ack(log, "p", 1);
    KJ_REQUIRE(a.wait(wait) == yes);
    log.uploaded(file(root, first, 3));
    KJ_REQUIRE(!b.poll(wait) && !c.poll(wait), "an upload answered a write");
    KJ_REQUIRE(disk.notices["p"] == std::vector<uint64_t>{1} && log.unuploaded(1, 3).size() == 2);
    KJ_REQUIRE(!disk.budget->reserve(facet, nextTerm, 2 * recordSize));
    if (test == VOTE) {
      ack(log, "p", 2);
      KJ_REQUIRE(b.wait(wait) == yes && !c.poll(wait) && disk.notices["p"].back() == 2);
      ack(log, "p", 3);
      KJ_REQUIRE(c.wait(wait) == yes);
    } else if (test == DEADLINE) {
      disk.advance(100);
      KJ_REQUIRE(b.wait(wait) == no && c.wait(wait) == no);
      disk.advance(2000);
      wait.poll();
    } else if (test == STOP) {
      // The change of partners has begun, and the file is there already.
      disk.admitting = false;
      log.settleUploads();
      KJ_REQUIRE(b.wait(wait) == yes && c.wait(wait) == yes);
    } else {
      log.stopConfirming();
      KJ_REQUIRE(b.wait(wait) == no && c.wait(wait) == no && log.drained());
    }
    KJ_REQUIRE(disk.notices["p"].back() == 3 && log.unuploaded(0, 3).empty() && !log.pending().count);
    KJ_REQUIRE(bool(disk.budget->reserve(facet, nextTerm, 3 * recordSize)));
  }
}

void answeredByBucket(kj::WaitScope& wait) {
  for (int fault: {0, 1, 2}) {
    Disk disk;
    auto log = makeLog(disk, record(2));
    auto a = append(log, writePage());
    auto b = append(log, writePage('b'));
    disk.land(0, wait);
    disk.land(1, wait);
    KJ_REQUIRE(log.answering());
    disk.admitting = false;
    ack(log, "p", 2);
    ack(log, "q", 2);
    KJ_REQUIRE(!a.poll(wait) && !b.poll(wait) && !canAdmit(log, 1), "a vote was counted after the stop");
    if (fault == 1) disk.now = 101;
    if (fault == 2) disk.lease = false;
    log.uploaded(file(root, first, 1));
    log.uploaded(file(root, first, 2, 2));
    // An answer from the store without the lease proves nothing.
    KJ_REQUIRE(log.answering() == (fault == 2));
    if (fault == 2) disk.advance(101);
    auto expected = fault ? no : yes;
    KJ_REQUIRE(a.wait(wait) == expected && b.wait(wait) == expected, fault);
  }
}

struct Recovery final : FlushRecovery {
  FlushCheck expected;
  std::vector<Disk::Gate> settling;
  std::vector<Disk::Gate> reads;
  std::optional<uint64_t> bytes;
  bool quiet = false;

  explicit Recovery(FlushCheck check): expected(std::move(check)) {}

  kj::Promise<void> settle(FlushCheck check) override {
    KJ_REQUIRE(check == expected);
    if (quiet) return kj::READY_NOW;
    auto pair = kj::newPromiseAndFulfiller<void>();
    settling.push_back(kj::mv(pair.fulfiller));
    return kj::mv(pair.promise);
  }

  kj::Promise<std::optional<uint64_t>> inspect(FlushCheck check) override {
    KJ_REQUIRE(check == expected);
    auto pair = kj::newPromiseAndFulfiller<void>();
    reads.push_back(kj::mv(pair.fulfiller));
    // Freeze the observed state now, even if the reply comes back late.
    return pair.promise.then([seen = bytes]() { return seen; });
  }

  void finish(std::optional<uint64_t> finalSize, kj::WaitScope& wait) {
    bytes = finalSize;
    quiet = true;
    for (auto& gate : settling) gate->fulfill();
    wait.poll();
  }
};

struct Retirement final : SuffixRecovery {
  Recovery& disk;
  bool invalidated = false, verified = false;
  bool acceptFence = true, imageValid = true;
  unsigned invalidations = 0;
  std::optional<Term> discarded;

  explicit Retirement(Recovery& disk): disk(disk) {}

  kj::Promise<void> fence(UnpublishedSuffix suffix) override {
    auto& write = *disk.expected;
    UnpublishedSuffix only{write.database, write.term, write.number, write.number};
    KJ_REQUIRE(disk.quiet && only == suffix);
    return kj::READY_NOW;
  }
  kj::Promise<SuffixProof> prove(UnpublishedSuffix) override {
    return disk.bytes ? SuffixProof::RECOVERABLE : SuffixProof::PREDECESSOR_LOST;
  }
  kj::Promise<PrefixEvidence> retainedPrefix(UnpublishedSuffix suffix) override {
    return PrefixEvidence{suffix.first == 1, false};
  }
  kj::Promise<void> invalidate(UnpublishedSuffix suffix) override {
    if (!acceptFence) return KJ_EXCEPTION(DISCONNECTED, "discard not established");
    KJ_REQUIRE(!disk.bytes && (!discarded || *discarded == suffix.term));
    ++invalidations;
    discarded = suffix.term;
    invalidated = true;
    return kj::READY_NOW;
  }
  kj::Promise<bool> verifyPrefix(UnpublishedSuffix) override {
    verified = invalidated && !disk.bytes && imageValid;
    return verified;
  }
};

void staleAbsence(kj::WaitScope& wait) {
  auto node = makeNodeUploadBudget(recordSize);
  auto failWrite = [&](Term term, char page) {
    Disk disk;
    auto log = makeLog(disk, record(2, term), root, 0, limits, node.get());
    auto reply = append(log, writePage(page));
    disk.flushes.front()->reject(KJ_EXCEPTION(FAILED, "not written"));
    KJ_REQUIRE(reply.wait(wait) == no);
  };
  failWrite(first, 'a');
  auto old = node->interrupted(root, first, 1);
  KJ_REQUIRE(bool(old) && old->recordBytes == recordSize);
  Recovery disk(old);
  Retirement retire(disk);
  disk.quiet = true;
  retire.acceptFence = false;
  auto uncertain = node->reconcile(old, disk, retire).eagerlyEvaluate(nullptr);
  wait.poll();
  disk.reads.at(0)->fulfill();
  auto error = kj::runCatchingExceptions([&]() { uncertain.wait(wait); });
  KJ_REQUIRE(error != nullptr && !retire.discarded && !node->reserve(facet, first, 1));
  KJ_REQUIRE(node->interrupted(root, first, 1) == old);
  disk.reads.clear();
  retire.acceptFence = true;
  auto proven = node->reconcile(old, disk, retire).eagerlyEvaluate(nullptr);
  auto late = node->reconcile(old, disk, retire).eagerlyEvaluate(nullptr);
  auto duplicate = node->reconcile(old, disk, retire).eagerlyEvaluate(nullptr);
  wait.poll();
  KJ_REQUIRE(disk.reads.size() == 3);
  disk.reads[0]->fulfill();
  proven.wait(wait);
  KJ_REQUIRE(retire.verified && retire.discarded == first && !node->reserve(root, first, 1));
  Disk reopened;
  RecoveredDatabase empty{0, 0, pageSize, 0, false, retire.discarded};
  invalid([&]() {
    OwnerLog stale(root, record(1), empty, {}, limits, reopened, sums, *reopened.budget);
    auto reused = append(stale, writePage('b'));
  });
  KJ_REQUIRE(reopened.local.empty());
  failWrite(nextTerm, 'b');
  auto current = node->interrupted(root, nextTerm, 1);
  KJ_REQUIRE(bool(current) && current != old);
  // Deliver the old answer twice after a later term uses the same number.
  disk.reads[1]->fulfill();
  late.wait(wait);
  disk.reads[2]->fulfill();
  duplicate.wait(wait);
  KJ_REQUIRE(!node->reserve(facet, first, 1));
  Recovery fresh(current);
  Retirement renew(fresh);
  fresh.quiet = true;
  auto missing = node->reconcile(current, fresh, renew).eagerlyEvaluate(nullptr);
  wait.poll();
  fresh.reads.at(0)->fulfill();
  missing.wait(wait);
  KJ_REQUIRE(bool(node->reserve(facet, first, recordSize)));
}

void retryVerification(kj::WaitScope& wait) {
  auto node = makeNodeUploadBudget(recordSize);
  {
    Disk disk;
    auto log = makeLog(disk, record(1), root, 0, limits, node.get());
    auto reply = append(log, writePage());
    disk.flushes.at(0)->reject(KJ_EXCEPTION(FAILED, "missing"));
    KJ_REQUIRE(reply.wait(wait) == no);
  }
  auto check = node->interrupted(root, first, 1);
  KJ_REQUIRE(bool(check));
  Recovery disk(check);
  Retirement retire(disk);
  disk.quiet = true;
  retire.imageValid = false;
  auto answer = node->reconcile(check, disk, retire).eagerlyEvaluate(nullptr);
  wait.poll();
  disk.reads.at(0)->fulfill();
  auto error = kj::runCatchingExceptions([&]() { answer.wait(wait); });
  KJ_REQUIRE(error != nullptr && retire.invalidated && !retire.verified);
  KJ_REQUIRE(!node->reserve(facet, first, 1));
  auto retry = node->interrupted(root, first, 1);
  KJ_REQUIRE(retry == check);
  retire.imageValid = true;
  auto second = node->reconcile(retry, disk, retire).eagerlyEvaluate(nullptr);
  wait.poll();
  disk.reads.at(1)->fulfill();
  second.wait(wait);
  KJ_REQUIRE(retire.verified && retire.invalidations == 2 && !node->interrupted(root, first, 1));
  KJ_REQUIRE(!node->reserve(root, first, 1));
  auto free = node->reserve(facet, first, recordSize);
  KJ_REQUIRE(bool(free) && !node->reserve(root, nextTerm, 1));
}

void interruptedFlush(kj::WaitScope& wait) {
  for (bool fail : {false, true}) {
    for (bool survived : {false, true}) {
      Disk disk;
      auto node = makeNodeUploadBudget(recordSize);
      {
        auto log = makeLog(disk, record(2), root, 0, limits, node.get());
        auto reply = append(log, writePage());
        if (fail) {
          disk.flushes.at(0)->reject(KJ_EXCEPTION(FAILED, "flush failed"));
          KJ_REQUIRE(reply.wait(wait) == no);
        }
        KJ_REQUIRE(!node->interrupted(root, first, 1) && !node->reserve(facet, first, 1));
      }
      KJ_REQUIRE(!disk.flushes.at(0)->isWaiting());
      auto check = node->interrupted(root, first, 1);
      KJ_REQUIRE(bool(check) && check->recordBytes == recordSize && check->number == 1);
      KJ_REQUIRE(!node->interrupted(facet, first, 1) && !node->interrupted(root, nextTerm, 1));
      KJ_REQUIRE(!node->interrupted(root, first, 2));
      Recovery recovery(check);
      Retirement retire(recovery);
      auto uncertain = node->reconcile(check, recovery, retire).eagerlyEvaluate(nullptr);
      wait.poll();
      KJ_REQUIRE(recovery.reads.empty() && !node->reserve(facet, first, 1));
      // A queued disk write may still land after log teardown. Ensure
      // recovery looks only after the last possible write has settled.
      recovery.finish(survived ? std::optional<uint64_t>(recordSize) : std::nullopt, wait);
      KJ_REQUIRE(recovery.reads.size() == 1);
      recovery.reads[0]->reject(KJ_EXCEPTION(FAILED, "disk unavailable"));
      auto failure = kj::runCatchingExceptions([&]() { uncertain.wait(wait); });
      KJ_REQUIRE(failure != nullptr && !node->reserve(facet, first, 1));
      KJ_REQUIRE(node->interrupted(root, first, 1) == check);
      auto answer = node->reconcile(check, recovery, retire).eagerlyEvaluate(nullptr);
      auto repeat = node->reconcile(check, recovery, retire).eagerlyEvaluate(nullptr);
      wait.poll();
      KJ_REQUIRE(recovery.reads.size() == 3);
      recovery.reads[1]->fulfill();
      answer.wait(wait);
      recovery.reads[2]->fulfill();
      repeat.wait(wait);
      KJ_REQUIRE(!node->interrupted(root, first, 1));
      if (survived) {
        node->recover(root, first, 1, recordSize, false);
        KJ_REQUIRE(!node->reserve(facet, first, 1));
        node->covered(file(root, first, 1));
      }
      auto other = node->reserve(facet, nextTerm, recordSize);
      KJ_REQUIRE(bool(other) && !node->reserve(root, first, 1));
    }
  }
  Disk disk;
  {
    auto log = makeLog(disk, record(2));
    auto reply = append(log, writePage());
    disk.land(0, wait);
  }
  KJ_REQUIRE(!disk.budget->interrupted(root, first, 1));
}

void concurrentCapacity() {
  auto budget = makeNodeUploadBudget();
  std::array<Disk, 32> disks;
  std::vector<std::unique_ptr<OwnerLog>> logs;
  std::vector<Ticket> tickets;
  auto policy = defaultPendingLimits(5000);
  for (uint32_t i = 0; i < disks.size(); ++i) {
    logs.emplace_back(new OwnerLog(makeLog(disks[i], record(), {root.object, i}, 0, policy, budget.get())));
    tickets.push_back(std::get<Ticket>(logs.back()->reserve(policy.bytes)));
  }
  Disk another;
  auto blocked = makeLog(another, record(), {root.object, 32}, 0, policy, budget.get());
  KJ_REQUIRE(std::get<Refusal>(blocked.reserve(1)) == Refusal::NODE_UNUPLOADED_BYTES);
  tickets.pop_back();
  KJ_REQUIRE(canAdmit(blocked, policy.bytes));
}

void exchangedImages(kj::WaitScope& wait) {
  struct ImageDisk final : Disk {
    std::array<std::string, 2> pages;
    std::string oldPage(uint64_t through, uint32_t page) override {
      KJ_REQUIRE(through == 9);
      return pages.at(page - 1);
    }
    ltx::Sidecar snapshot() const {
      return {pageSize, {sums.pageChecksum(1, pages[0]), sums.pageChecksum(2, pages[1])}};
    }
    uint64_t fullChecksum() const {
      return sums.databaseChecksum(pageSize, snapshot().checksums);
    }
  } disk;

  // These last bytes flip the same bit at either page number in the
  // test checksum. The old cache still has the right aggregate.
  disk.pages.fill(std::string(pageSize, '\0'));
  disk.pages[0].back() = 'a';
  disk.pages[1].back() = 'e';
  auto stale = disk.snapshot();
  auto before = disk.fullChecksum();
  std::swap(disk.pages[0], disk.pages[1]);
  KJ_REQUIRE(before == disk.fullChecksum() && stale.checksums != disk.snapshot().checksums);
  OwnerLog log(root, record(1), {9, before, pageSize, 2}, std::move(stale),
      limits, disk, sums, *disk.budget);
  auto reply = append(log, transaction({{1, 'z'}}, 2));
  disk.pages[0].assign(pageSize, 'z');
  KJ_REQUIRE(disk.local.at(0).postChecksum == disk.fullChecksum());
  disk.land(0, wait);
  KJ_REQUIRE(reply.wait(wait) == yes);
}

void recoverAndValidate(kj::WaitScope& wait) {
  const RecoveredDatabase r{9, checksum("ab"), pageSize, 2};
  for (auto stale : {ltx::Sidecar{}, sidecar("a"), sidecar("ac"), ltx::Sidecar{4096, sidecar("ab").checksums}}) {
    Disk disk;
    disk.recovered = "ab";
    OwnerLog log(root, record(1), r, stale, limits, disk, sums, *disk.budget);
    auto a = append(log, writePage('z'));
    KJ_REQUIRE(disk.reads == std::vector<uint32_t>({1, 2}));
    KJ_REQUIRE(disk.readAt == std::vector<uint64_t>({9, 9}));
    KJ_REQUIRE(disk.local[0].number == 10 && disk.local[0].postChecksum == checksum("z"));
    disk.land(0, wait);
    KJ_REQUIRE(a.wait(wait) == yes);
  }

  // XOR cannot distinguish a permutation of cached page checksums.
  Disk swapped;
  swapped.recovered = "ab";
  auto cache = sidecar("ab");
  std::swap(cache.checksums[0], cache.checksums[1]);
  OwnerLog verified(root, record(1), r, std::move(cache), limits, swapped, sums, *swapped.budget);
  auto reply = append(verified, transaction({{1, 'z'}}, 2));
  KJ_REQUIRE(swapped.local[0].postChecksum == checksum("zb"));
  swapped.land(0, wait);
  KJ_REQUIRE(reply.wait(wait) == yes);

  Disk wrong;
  wrong.recovered = "ac";
  bool rejected = false;
  try {
    OwnerLog log(root, record(), r, {}, limits, wrong, sums, *wrong.budget);
  } catch (const std::runtime_error&) {
    rejected = true;
  }
  KJ_REQUIRE(rejected && wrong.local.empty());
  // The initial pre-checksum is zero. A verified post-checksum of zero
  // pages has the checksum flag set, even if the cache is also empty.
  constexpr uint64_t emptyPost = uint64_t(1) << 63;
  KJ_REQUIRE(checksum("") == emptyPost);
  Disk cleared;
  for (auto bad : {RecoveredDatabase{0, emptyPost, pageSize, 0},
                   RecoveredDatabase{9, 0, pageSize, 0},
                   RecoveredDatabase{9, emptyPost + 1, pageSize, 0}}) {
    invalid([&]() { OwnerLog log(root, record(2), bad, {}, limits, cleared, sums, *cleared.budget); });
  }
  OwnerLog history(root, record(2), {9, emptyPost, pageSize, 0}, sidecar("stale"),
      limits, cleared, sums, *cleared.budget);
  auto a = append(history, writePage());
  KJ_REQUIRE(cleared.local[0].number == 10 && cleared.local[0].preChecksum == emptyPost);
  KJ_REQUIRE(cleared.local[0].postChecksum == checksum("a") && cleared.reads.empty());
  cleared.land(0, wait);
  KJ_REQUIRE(cleared.notices["p"] == std::vector<uint64_t>{9});
  ack(history, "p", 10);
  KJ_REQUIRE(a.wait(wait) == yes);

  Disk disk;
  auto log = makeLog(disk);
  auto shortFrame = writePage();
  shortFrame.frames.pop_back();
  auto twice = writePage();
  twice.frames += writePage('b').frames;
  for (auto bad : {shortFrame, twice, transaction({{0, 'a'}}, 1), transaction({{1, 'a'}}, 0),
                   transaction({{2, 'a'}}, 2), transaction({{1, 'a'}}, UINT32_MAX),
                   transaction({{0x40000000u / pageSize + 1, 'a'}}, 1)}) {
    invalid([&]() { auto unused = append(log, bad); });
  }
  KJ_REQUIRE(disk.local.empty() && log.pending().count == 0);
  auto firstWrite = append(log, transaction({{2, 'b'}, {1, 'a'}}, 2));
  KJ_REQUIRE(disk.local[0].number == 1 && disk.local[0].preChecksum == 0);
  KJ_REQUIRE(disk.local[0].postChecksum == checksum("ab"));
}

void reservations(kj::WaitScope& wait) {
  Disk disk, other;
  auto log = makeLog(disk, record(), root, 0, {2 * recordSize, 2, 10});
  auto second = makeLog(other, record(), root);
  auto ticket = std::get<Ticket>(log.reserve(recordSize));
  KJ_REQUIRE(ticket->covers(log, recordSize) && !ticket->covers(second, recordSize));
  KJ_REQUIRE(!ticket->covers(log, recordSize + 1));
  disk.advance(15);
  KJ_REQUIRE(canAdmit(log, recordSize));
  auto canceled = std::get<Ticket>(log.reserve(recordSize));
  KJ_REQUIRE(log.pending().count == 2 && log.pending().bytes == 2 * recordSize);
  KJ_REQUIRE(std::get<Refusal>(log.reserve(1)) == Refusal::PENDING_BYTES);
  ticket.reset();
  KJ_REQUIRE(log.pending().count == 1 && log.pending().bytes == recordSize);
  KJ_REQUIRE(log.pending().oldestAgeMs == 0);
  disk.advance(25);
  KJ_REQUIRE(!canAdmit(log, 1));
  KJ_REQUIRE(std::get<Refusal>(log.reserve(1)) == Refusal::PENDING_AGE);
  canceled.reset();

  // A raw frame fits but the whole record would exceed the reservation.
  auto small = std::get<Ticket>(log.reserve(recordSize - 1));
  invalid([&]() { auto unused = log.append(std::move(small), writePage(), 100); });
  auto foreign = std::get<Ticket>(second.reserve(recordSize));
  invalid([&]() { auto unused = log.append(std::move(foreign), writePage(), 100); });
  KJ_REQUIRE(log.pending().count == 0 && second.pending().count == 0 && disk.local.empty());
  Ticket stale;
  {
    auto prior = makeLog(other, record(4, nextTerm));
    stale = std::get<Ticket>(prior.reserve(recordSize));
  }
  auto live = std::get<Ticket>(log.reserve(recordSize));
  KJ_REQUIRE(!stale->covers(log, recordSize));
  stale.reset();
  KJ_REQUIRE(log.pending().count == 1 && log.pending().bytes == recordSize);
  KJ_REQUIRE(log.unconfirmed().count == 0);
  { auto dropped = log.append(std::move(live), writePage(), 30); }
  invalid([&]() { auto unused = log.append(std::move(live), writePage(), 100); });
  disk.land(0, wait);
  disk.advance(35);
  KJ_REQUIRE(log.pending().count == 1 && !canAdmit(log, recordSize));
  auto outstanding = log.unconfirmed();
  KJ_REQUIRE(outstanding.count == 1 && outstanding.bytes == recordSize && outstanding.oldestAgeMs == 10);
  log.uploaded(file(root, first, 1));
  auto next = std::get<Ticket>(log.reserve(recordSize));
  KJ_REQUIRE(log.unconfirmed().count == 0 && log.unconfirmed().bytes == 0);
  log.uploaded(file(root, first, 1));
  ack(log, "p", 1);
  ack(log, "q", 1);
  KJ_REQUIRE(log.pending().bytes == recordSize && log.pending().count == 1);
  disk.lease = false;
  KJ_REQUIRE(!next->covers(log, recordSize));
  KJ_REQUIRE(std::get<Refusal>(log.reserve(1)) == Refusal::TERM_INACTIVE);

  auto end = makeLog(other, record(1), root, UINT64_MAX - 1);
  auto last = std::get<Ticket>(end.reserve(recordSize));
  KJ_REQUIRE(std::get<Refusal>(end.reserve(1)) == Refusal::PENDING_COUNT);
  auto result = end.append(std::move(last), writePage(), 100);
  other.land(0, wait);
  KJ_REQUIRE(other.local[0].number == UINT64_MAX && result.wait(wait) == yes);
  KJ_REQUIRE(!canAdmit(end, 1));

  Disk full;
  auto maximum = makeLog(full, record(), root, 0, {UINT64_MAX, 3, 100});
  auto huge = std::get<Ticket>(maximum.reserve(UINT64_MAX - 1));
  KJ_REQUIRE(canAdmit(maximum, 1) && !canAdmit(maximum, 2));
}

void nodeBudget(kj::WaitScope& wait) {
  auto policy = defaultPendingLimits(5000);
  KJ_REQUIRE(policy.bytes == (128ull << 20) && policy.count == 1024 && policy.ageMs == 5000);
  KJ_REQUIRE(defaultPendingLimits(725).ageMs == 725);
  auto node = makeNodeUploadBudget(2 * recordSize);
  Disk a, b;
  auto one = makeLog(a, record(2), root, 0, limits, node.get());
  auto two = makeLog(b, record(2), facet, 0, limits, node.get());
  auto held = std::get<Ticket>(one.reserve(recordSize));
  auto rolledBack = std::get<Ticket>(two.reserve(recordSize));
  KJ_REQUIRE(std::get<Refusal>(one.reserve(1)) == Refusal::NODE_UNUPLOADED_BYTES);
  rolledBack.reset();
  KJ_REQUIRE(canAdmit(two, recordSize) && !canAdmit(two, recordSize + 1));
  auto firstReply = one.append(std::move(held), writePage(), 20);
  auto secondReply = append(two, writePage());
  a.land(0, wait);
  b.land(0, wait);
  a.advance(20);
  KJ_REQUIRE(firstReply.wait(wait) == no && !canAdmit(two, 1));
  ack(one, "p", 1);
  KJ_REQUIRE(one.pending().count == 0 && !canAdmit(one, 1));
  // Upload settles the second stream before a peer reply. Neither that
  // reply nor a duplicate upload can return the same headroom again.
  b.admitting = false;
  two.uploaded(file(facet, first, 1));
  b.admitting = true;
  KJ_REQUIRE(secondReply.wait(wait) == yes && canAdmit(one, recordSize));
  auto last = std::get<Ticket>(one.reserve(recordSize));
  ack(two, "p", 1, facet);
  two.uploaded(file(facet, first, 1));
  node->covered(file(facet, first, 1));
  node->covered(file(root, nextTerm, 1));
  KJ_REQUIRE(!canAdmit(two, 1));
  one.uploaded(file(root, first, 1));
  KJ_REQUIRE(canAdmit(two, recordSize) && !canAdmit(two, recordSize + 1));
  last.reset();
  KJ_REQUIRE(canAdmit(one, 2 * recordSize));

  // Losing the log cannot release outstanding bytes, even after timeout.
  // Recovery reattaches the exact positions and keeps distinct terms apart.
  Disk old;
  Ticket abandoned;
  {
    auto previous = makeLog(old, record(2), root, 7, limits, node.get());
    auto reply = append(previous, writePage());
    abandoned = std::get<Ticket>(previous.reserve(recordSize));
    old.land(0, wait);
    ack(previous, "p", 8);
    KJ_REQUIRE(reply.wait(wait) == yes);
  }
  KJ_REQUIRE(!canAdmit(two, 1));
  abandoned.reset();
  node->recover(root, first, 8, recordSize, true);
  node->recover(root, first, 8, recordSize, true);
  invalid([&]() { node->recover(root, first, 8, recordSize - 1, true); });
  invalid([&]() { node->recover(root, first, 8, recordSize, false); });
  KJ_REQUIRE(canAdmit(two, recordSize) && !canAdmit(two, recordSize + 1));
  node->recover(root, nextTerm, 8, recordSize, false);
  node->confirmed(root, nextTerm, 8);
  node->confirmed(root, nextTerm, 8);
  node->recover(root, nextTerm, 8, recordSize, true);
  KJ_REQUIRE(!canAdmit(two, 1));
  node->covered(file(root, first, 7));
  node->covered({root, {File::CUT, 8, 8, first}});
  KJ_REQUIRE(!canAdmit(two, 1));
  node->covered(file(root, first, 8, 8));
  node->covered(file(root, first, 8, 8));
  KJ_REQUIRE(canAdmit(two, recordSize) && !canAdmit(two, recordSize + 1));
  node->covered(file(root, nextTerm, 8, 8));
  KJ_REQUIRE(canAdmit(two, 2 * recordSize));
}

void nodeRecovery() {
  auto node = makeNodeUploadBudget();
  auto all = node->reserve(root, first, 4ull << 30);
  KJ_REQUIRE(bool(all) && !node->reserve(facet, first, 1));
  all->commit(1);
  invalid([&]() { all->commit(2); });
  all.reset();
  KJ_REQUIRE(!node->reserve(facet, first, 1));
  node->covered(file(root, first, 1));
  auto another = node->reserve(root, first, 1);
  KJ_REQUIRE(bool(another) && !node->reserve(root, first, UINT64_MAX));

  auto smaller = makeNodeUploadBudget(10);
  smaller->recover(root, first, 1, 10, true);
  smaller->recover(root, first, 2, 4, false);
  smaller->recover(root, first, 3, 2, false);
  KJ_REQUIRE(!smaller->reserve(root, first, 1));
  smaller->covered(file(root, first, 1));
  KJ_REQUIRE(bool(smaller->reserve(facet, first, 4)));
  KJ_REQUIRE(!smaller->reserve(facet, first, 5));
  smaller->covered(file(root, first, 2));
  KJ_REQUIRE(bool(smaller->reserve(facet, first, 8)));
  KJ_REQUIRE(!smaller->reserve(facet, first, 9));
  smaller->recover(root, first, 4, 3, false);
  smaller->covered(file(root, first, 4, 4));
  KJ_REQUIRE(bool(smaller->reserve(facet, first, 8)));
  KJ_REQUIRE(!smaller->reserve(facet, first, 9));
}

void coverageExpiresBetweenReplies(kj::WaitScope& wait) {
  Disk disk;
  disk.budget = makeNodeUploadBudget(2 * recordSize);
  auto log = makeLog(disk, record(2));
  auto a = append(log, writePage());
  auto b = append(log, writePage('b'));
  disk.land(0, wait);
  disk.land(1, wait);
  disk.admitting = false;
  disk.readsToExpiry = 2;
  log.uploaded(file(root, first, 2));
  KJ_REQUIRE(a.wait(wait) == yes && b.wait(wait) == no && disk.notices.empty());
  KJ_REQUIRE(log.pending().count == 0 && log.unuploaded(0, 2).empty());
  auto other = disk.budget->reserve(facet, nextTerm, 2 * recordSize);
  KJ_REQUIRE(bool(other));
  log.uploaded(file(root, first, 2));
  KJ_REQUIRE(!disk.budget->reserve(facet, nextTerm, 1));
}

void facetMismatch(kj::WaitScope& wait) {
  Disk disk;
  disk.holdRegistration = true;
  auto log = makeLog(disk, record(2), facet);
  auto a = append(log, writePage(), 5000);
  disk.land(0, wait);
  disk.registrations.front()->reject(mismatch("registry mismatch"));
  wait.poll();
  KJ_REQUIRE(a.poll(wait));
  auto failure = kj::runCatchingExceptions([&]() { (void)a.wait(wait); });
  KJ_IF_SOME(error, failure) {
    KJ_REQUIRE(error.getDescription().contains("post-commit NOT_CONFIRMED"));
    KJ_REQUIRE(error.getDescription().contains("registry mismatch"));
  } else {
    KJ_FAIL_REQUIRE("permanent registration error must surface");
  }
  auto uploadError = kj::runCatchingExceptions([&]() { (void)log.unuploaded(0, 1); });
  KJ_REQUIRE(uploadError != nullptr);
  disk.advance(3010);
  wait.poll();
  KJ_REQUIRE(!canAdmit(log, 1) && disk.registrations.size() == 1 && disk.sent.empty());
}

// A store timeout or server error is ordinary. Registration retries it on
// the stream's timer and keeps admission open.
void registrationStoreErrors(kj::WaitScope& wait) {
  for (bool timeout : {true, false}) {
    // The store client's timeout and its HTTP 500, 502, 503 and 504.
    auto error = timeout ? KJ_EXCEPTION(OVERLOADED, "object store request timeout") :
        coworkerd::storageFailure(kj::Exception::Type::FAILED, kj::str("HTTP 503 ServiceUnavailable"));
    Disk disk;
    disk.holdRegistration = true;
    auto log = makeLog(disk, record(1), facet);
    auto reply = append(log, writePage(), 5000);
    auto later = append(log, writePage('b'), 5000);
    disk.land(0, wait);
    disk.registrations.at(0)->reject(kj::mv(error));
    wait.poll();
    KJ_REQUIRE(!reply.poll(wait) && canAdmit(log, 1) && log.unuploaded(0, 1).empty());
    // A later flush waits for the timer instead of registering again.
    disk.advance(11);
    disk.land(1, wait);
    disk.advance(1009);
    wait.poll();
    KJ_REQUIRE(disk.registrations.size() == 1 && !reply.poll(wait) && !later.poll(wait));
    disk.advance(1010);
    wait.poll();
    KJ_REQUIRE(disk.registrations.size() == 2 && !reply.poll(wait));
    disk.registrations.at(1)->fulfill();
    KJ_REQUIRE(reply.poll(wait) && reply.wait(wait) == yes && later.wait(wait) == yes);
    KJ_REQUIRE(log.unuploaded(0, 2).size() == 2 && canAdmit(log, 1));
  }
}

// A snapshot answer past the flushed prefix returns no node bytes while
// the log still holds the frames. Other databases stay within the bound.
void retainedPastFlush(kj::WaitScope& wait) {
  auto node = makeNodeUploadBudget(recordSize);
  Disk disk, other;
  auto log = makeLog(disk, record(1), root, 0, limits, node.get());
  auto reply = append(log, writePage(), 5000);
  log.uploaded({root, {File::SNAPSHOT, 1, 1, first}});
  KJ_REQUIRE(!reply.poll(wait) && log.pending().count == 1);
  auto second = makeLog(other, record(1), facet, 0, limits, node.get());
  auto refused = second.reserve(1);
  auto refusal = std::get_if<Refusal>(&refused);
  KJ_REQUIRE(refusal && *refusal == Refusal::NODE_UNUPLOADED_BYTES);
  disk.land(0, wait);
  KJ_REQUIRE(reply.poll(wait) && reply.wait(wait) == yes && log.pending().count == 0);
  KJ_REQUIRE(canAdmit(second, recordSize));
}

// Coverage can settle the whole tail while registration is in flight.
// The drain waits for that attempt and starts no other.
void drainAfterCoverage(kj::WaitScope& wait) {
  Disk disk;
  disk.holdRegistration = true;
  auto log = makeLog(disk, record(2), facet);
  auto reply = append(log, writePage(), 5000);
  disk.land(0, wait);
  disk.admitting = false;
  log.uploaded({facet, {File::SNAPSHOT, 1, 1, first}});
  KJ_REQUIRE(reply.poll(wait) && reply.wait(wait) == yes);
  log.stopConfirming();
  KJ_REQUIRE(!log.drained() && disk.registrations.size() == 1);
  disk.registrations.at(0)->reject(
      coworkerd::storageFailure(kj::Exception::Type::FAILED, kj::str("HTTP 503 ServiceUnavailable")));
  wait.poll();
  KJ_REQUIRE(log.drained());
  disk.advance(1010);
  wait.poll();
  KJ_REQUIRE(log.drained() && disk.registrations.size() == 1 && disk.sent.empty());
}

// Runs a step right after each node coverage call returns capacity, as
// another writer's thread could at that moment.
struct PausingBudget final : NodeUploadBudget {
  std::unique_ptr<NodeUploadBudget> inner;
  std::function<void()> afterCovered;

  explicit PausingBudget(uint64_t limit): inner(makeNodeUploadBudget(limit)) {}
  std::unique_ptr<NodeUploadHold> reserve(Database db, Term term, uint64_t bytes) override {
    return inner->reserve(std::move(db), term, bytes);
  }
  void confirmed(const Database& db, Term term, uint64_t through) override {
    inner->confirmed(db, term, through);
  }
  void covered(const FileKey& key) override {
    inner->covered(key);
    if (afterCovered) afterCovered();
  }
  void published(const FileKey& key) override { inner->published(key); }
  void recover(const Database& db, Term term, uint64_t number, uint64_t bytes, bool confirmed,
      RecoveryExposure exposure) override {
    inner->recover(db, term, number, bytes, confirmed, exposure);
  }
  kj::Promise<bool> prepareExposure(UploadRecord record, RecoveryPublisher& publisher) override {
    return inner->prepareExposure(std::move(record), publisher);
  }
  FlushCheck interrupted(const Database& db, Term term, uint64_t number) override {
    return inner->interrupted(db, term, number);
  }
  kj::Promise<void> reconcile(FlushCheck check, FlushRecovery& disk, SuffixRecovery& suffix) override {
    return inner->reconcile(std::move(check), disk, suffix);
  }
  kj::Promise<bool> discardSuffix(UnpublishedSuffix suffix, SuffixRecovery& disk) override {
    return inner->discardSuffix(std::move(suffix), disk);
  }
  void recoverDeletion(const DeletedStream& target) override { inner->recoverDeletion(target); }
  void reclaimed(const OwnerEvidence& saved) override { inner->reclaimed(saved); }
  void recoverSuperseded(const OwnerEvidence& saved) override { inner->recoverSuperseded(saved); }
  kj::Promise<bool> settleDeleted(Database db, Term term, DeletionRecovery& recovery) override {
    return inner->settleDeleted(std::move(db), term, recovery);
  }
};

// Writer A fills the node budget, flushes and starts a partner send. When
// coverage returns its bytes, writer B takes the whole budget. By then A
// has retired the send and dropped the frames, so the node never retains
// more than its limit.
void capacityAfterDrop(kj::WaitScope& wait) {
  PausingBudget node(recordSize);
  Disk disk;
  disk.holdSends = true;
  auto log = makeLog(disk, record(2), root, 0, limits, &node);
  auto a = append(log, writePage(), 5000);
  disk.land(0, wait);
  KJ_REQUIRE(disk.sends.size() == 1 && disk.sends[0]->isWaiting() && !node.reserve(facet, first, 1));
  std::unique_ptr<NodeUploadHold> other;
  node.afterCovered = [&]() {
    other = node.reserve(facet, first, recordSize);
    KJ_REQUIRE(bool(other));
    KJ_REQUIRE(!disk.sends[0]->isWaiting() && log.unuploaded(0, 1).empty());
  };
  disk.admitting = false;
  log.uploaded(file(root, first, 1));
  KJ_REQUIRE(bool(other) && a.poll(wait) && a.wait(wait) == yes);
}

// A store answer confirms a commit only together with the owner's own
// contiguous flush. A flush that fails under an accepted snapshot answers
// NOT_CONFIRMED and keeps the hole, with partners (none confirmed 2) and
// without.
void failedFlushUnderSnapshot(kj::WaitScope& wait) {
  for (bool partners : {false, true}) {
    Disk disk;
    disk.budget = makeNodeUploadBudget(3 * recordSize);
    // Records still charged to the node.
    auto held = [&](uint64_t records) {
      auto left = (3 - records) * recordSize;
      KJ_REQUIRE(!left || bool(disk.budget->reserve(facet, nextTerm, left)));
      KJ_REQUIRE(!disk.budget->reserve(facet, nextTerm, left + 1));
    };
    {
      auto log = makeLog(disk, record(partners ? 2 : 1));
      // Node records, and this log's pending count.
      auto charged = [&](uint64_t records, uint64_t count) {
        held(records);
        KJ_REQUIRE(log.pending().count == count && log.pending().bytes == count * recordSize);
      };
      auto a = append(log, writePage(), 5000);
      auto b = append(log, writePage('b'), 5000);
      auto c = append(log, writePage('c'), 5000);
      disk.land(0, wait);
      if (partners) ack(log, "p", 1);
      KJ_REQUIRE(a.poll(wait) && a.wait(wait) == yes);
      charged(3, 2);
      const FileKey snapshot{root, {File::SNAPSHOT, 1, 2, first}};
      log.uploaded(snapshot);
      KJ_REQUIRE(!b.poll(wait) && !c.poll(wait));
      charged(2, 2);
      disk.flushes.at(1)->reject(KJ_EXCEPTION(FAILED, "flush failed"));
      wait.poll();
      KJ_REQUIRE(b.poll(wait) && b.wait(wait) == no);
      // No later flush or repeated answer passes the hole, and commits 2
      // and 3 keep their charges.
      disk.land(2, wait);
      log.uploaded(snapshot);
      KJ_REQUIRE(!c.poll(wait) && log.unuploaded(0, 3).empty() && !canAdmit(log, 1));
      charged(2, 2);
      if (partners) {
        KJ_REQUIRE(disk.notices.at("p") == std::vector<uint64_t>{1} && disk.sent["p"].size() == 1);
      } else {
        KJ_REQUIRE(disk.notices.empty() && disk.sent.empty());
      }
      disk.advance(5000);
      wait.poll();
      KJ_REQUIRE(c.poll(wait) && c.wait(wait) == no);
      charged(2, 2);
    }
    // Teardown ends the log's loan. The answer proved 2 published, so its
    // bytes return and it yields no never-exposed check. Commit 3 never
    // left the owner and stays charged for recovery.
    held(1);
    KJ_REQUIRE(!disk.budget->interrupted(root, first, 2) && !disk.budget->interrupted(root, first, 3));
  }
}

// Flushes land out of order behind a snapshot answer and a duplicate. In
// one run the lease expires before the first flush lands.
void snapshotBeforeFlushes(kj::WaitScope& wait) {
  for (bool expire : {false, true}) {
    Disk disk;
    disk.budget = makeNodeUploadBudget(3 * recordSize);
    auto log = makeLog(disk, record(2));
    auto a = append(log, writePage(), 5000);
    auto b = append(log, writePage('b'), 5000);
    auto c = append(log, writePage('c'), 5000);
    disk.admitting = false;
    const FileKey snapshot{root, {File::SNAPSHOT, 1, 3, first}};
    log.uploaded(snapshot);
    disk.land(2, wait);
    disk.land(1, wait);
    log.uploaded(snapshot);
    KJ_REQUIRE(!a.poll(wait) && !b.poll(wait) && !c.poll(wait) && log.pending().count == 3);
    KJ_REQUIRE(disk.notices.empty() && !disk.budget->reserve(facet, nextTerm, 1));
    if (expire) ++disk.membershipEpoch;
    disk.land(0, wait);
    auto result = expire ? no : yes;
    KJ_REQUIRE(a.poll(wait) && a.wait(wait) == result && b.wait(wait) == result && c.wait(wait) == result);
    KJ_REQUIRE(log.pending().count == 0 && log.unuploaded(0, 3).empty() && disk.sent.empty());
    KJ_REQUIRE(bool(disk.budget->reserve(facet, nextTerm, 3 * recordSize)));
    KJ_REQUIRE(expire ? disk.notices.empty() : disk.notices.at("p") == std::vector<uint64_t>{3});
  }
}

// A snapshot includes the unlogged tail (§11). Its answer settles the
// flushed prefix and then each later flush through its end on landing,
// also while the facet's registration is still pending.
void snapshotPastFlush(kj::WaitScope& wait) {
  for (bool held : {false, true}) {
    Disk disk;
    disk.holdRegistration = held;
    disk.budget = makeNodeUploadBudget(3 * recordSize);
    auto log = makeLog(disk, record(2), facet);
    // Node bytes left for other streams, and this log's pending charges.
    auto charged = [&](uint64_t node, uint64_t count) {
      KJ_REQUIRE(bool(disk.budget->reserve(facet, nextTerm, 3 * recordSize - node)));
      KJ_REQUIRE(!disk.budget->reserve(facet, nextTerm, 3 * recordSize - node + 1));
      KJ_REQUIRE(log.pending().count == count && log.pending().bytes == count * recordSize);
    };
    auto a = append(log, writePage(), 5000);
    disk.land(0, wait);
    auto b = append(log, writePage('b'), 5000);
    KJ_REQUIRE(log.unuploaded(0, 2).size() == (held ? 0 : 1));
    charged(2 * recordSize, 2);
    // Only an upload answers now, as at a change of partners.
    disk.admitting = false;
    const FileKey snapshot{facet, {File::SNAPSHOT, 1, 2, first}};
    log.uploaded(snapshot);
    KJ_REQUIRE(a.poll(wait) && a.wait(wait) == yes && !b.poll(wait));
    KJ_REQUIRE(disk.notices.at("p") == std::vector<uint64_t>{1});
    charged(recordSize, 1);
    log.uploaded(snapshot);
    KJ_REQUIRE(!b.poll(wait) && disk.notices.at("p") == std::vector<uint64_t>{1});
    charged(recordSize, 1);
    disk.land(1, wait);
    KJ_REQUIRE(b.poll(wait) && b.wait(wait) == yes);
    KJ_REQUIRE(disk.notices.at("p") == std::vector<uint64_t>({1, 2}) && log.unuploaded(0, 2).empty());
    charged(0, 0);
    disk.admitting = true;
    auto c = append(log, writePage('c'), 5000);
    disk.admitting = false;
    disk.land(2, wait);
    log.uploaded(file(facet, first, 3, 3));
    KJ_REQUIRE(c.poll(wait) && c.wait(wait) == yes && log.pending().count == 0);
    KJ_REQUIRE(disk.notices.at("p") == std::vector<uint64_t>({1, 2, 3}));
    KJ_REQUIRE(bool(disk.budget->reserve(facet, nextTerm, 3 * recordSize)));
    // Settlement exposes nothing past the registration check.
    KJ_REQUIRE(disk.sent["p"].size() == (held ? 0 : 1) && disk.registrations.size() == 1);
    if (held) disk.registrations.at(0)->fulfill();
    wait.poll();
    KJ_REQUIRE(log.unuploaded(0, 3).empty() && disk.sent["p"].size() == (held ? 0 : 1));
  }
}

void noticeFailure(kj::WaitScope& wait) {
  Disk disk;
  disk.failNotice = true;
  auto log = makeLog(disk, record(3), root, 9);
  auto reply = append(log, writePage(), 5000);
  disk.land(0, wait);
  KJ_REQUIRE(disk.sent.at("q").at(0).number == 10 && disk.notices.at("q").at(0) == 9);
  ack(log, "q", 10);
  KJ_REQUIRE(reply.wait(wait) == yes);
  log.uploaded(file(root, first, 10, 10));
  disk.failNotice = false;
  disk.advance(1010);
  wait.poll();
  KJ_REQUIRE(disk.notices.at("p") == std::vector<uint64_t>{10});
  KJ_REQUIRE(disk.notices.at("q") == std::vector<uint64_t>({9, 10}));
}

void reconnect(OwnerLog& log, std::string peer, uint64_t through) {
  position(log, std::move(peer), through, root, first, testShard, true, OwnerLog::ResumeReason::RECONNECTED);
}

void retryPressure(kj::WaitScope& wait) {
  Disk disk;
  auto log = makeLog(disk, record(2), root, 0, defaultPendingLimits(5000));
  for (int i = 0; i < 100; ++i) {
    auto canceled = append(log, writePage(), 5000);
    disk.land(i, wait);
  }
  for (int i = 1; i < 100; ++i) {
    resume(log, "p", 0);
    wait.poll();
  }
  KJ_REQUIRE(disk.sent["p"].size() == 200 && log.pending().count == 100);
  ack(log, "p", 1);
  resume(log, "p", 1);
  wait.poll();
  KJ_REQUIRE(disk.sent["p"].size() == 299 && disk.sent["p"][200].number == 2);

  Disk stalled;
  stalled.holdSends = true;
  auto another = makeLog(stalled, record(2));
  auto reply = append(another, writePage(), 5000);
  stalled.land(0, wait);
  stalled.advance(1010);
  wait.poll();
  KJ_REQUIRE(stalled.sends.size() == 2);
  reconnect(another, "p", 0);
  wait.poll();
  KJ_REQUIRE(stalled.sends.size() == 3 && !stalled.sends.front()->isWaiting());
  KJ_REQUIRE(!stalled.sends[1]->isWaiting() && stalled.sends[2]->isWaiting());
  stalled.sends[2]->fulfill();
  wait.poll();
  resume(another, "p", 0);
  wait.poll();
  KJ_REQUIRE(stalled.completed == 1 && stalled.sent["p"].size() == 3);
  KJ_REQUIRE(!reply.poll(wait) && same(stalled.sent["p"].back(), stalled.local.front()));
  ack(another, "p", 1);
  KJ_REQUIRE(reply.wait(wait) == yes);

  // If no reconnect event accompanies a repeated refusal, the
  // timer still has to escape two stuck promises without another report.
  Disk repeated;
  repeated.holdSends = true;
  auto recovered = makeLog(repeated, record(2));
  auto later = append(recovered, writePage(), 10000);
  repeated.land(0, wait);
  resume(recovered, "p", 0);
  resume(recovered, "p", 0);
  for (auto now : {1010, 2010, 3010, 4010, 5010}) {
    repeated.advance(now);
    wait.poll();
  }
  KJ_REQUIRE(repeated.sends.size() == 3 && repeated.sends.at(1)->isWaiting());
  KJ_REQUIRE(repeated.sends.back()->isWaiting() && !repeated.sends.front()->isWaiting());
  repeated.sends.back()->fulfill();
  wait.poll();
  ack(recovered, "p", 1);
  KJ_REQUIRE(later.wait(wait) == yes);
}

void reconnectAndRefuse(kj::WaitScope& wait) {
  Disk disk;
  disk.holdSends = true;
  auto log = makeLog(disk, record(2), root, 0, defaultPendingLimits(5000));
  auto a = append(log, writePage(), 5000);
  disk.land(0, wait);
  disk.advance(1010);
  wait.poll();
  KJ_REQUIRE(disk.sends.size() == 2);
  reconnect(log, "p", 0);
  wait.poll();
  KJ_REQUIRE(disk.sends.size() == 3 && disk.sends[2]->isWaiting());

  // Delivery of 2 repeatedly returns a gap at 0. Neither those replies
  // nor the next timer may interrupt the 1.5 s transfer of 1.
  auto b = append(log, writePage('b'), 5000);
  disk.land(1, wait);
  disk.sends.at(3)->fulfill();
  wait.poll();
  resume(log, "p", 0);
  disk.advance(2010);
  wait.poll();
  resume(log, "p", 0);
  disk.sends.at(4)->fulfill();
  wait.poll();
  KJ_REQUIRE(disk.sends[2]->isWaiting() && !a.poll(wait) && !b.poll(wait));
  auto& sent = disk.sent.at("p");
  KJ_REQUIRE(std::count_if(sent.begin(), sent.end(), [](const Commit& c) {
    return c.number == 1;
  }) == 3);
  disk.advance(2510);
  disk.sends[2]->fulfill();
  wait.poll();
  ack(log, "p", 1);
  KJ_REQUIRE(a.wait(wait) == yes && !b.poll(wait));
  // Both copies of 2 were refused and discarded. Only a fresh delivery
  // after 1 lands can produce a cumulative acknowledgement through 2.
  auto attempts = sent.size();
  disk.advance(3010);
  wait.poll();
  KJ_REQUIRE(sent.size() == attempts + 1 && same(sent.back(), disk.local.at(1)));
  disk.sends.back()->fulfill();
  wait.poll();
  ack(log, "p", 2);
  KJ_REQUIRE(b.wait(wait) == yes);
}

void cancelCovered(kj::WaitScope& wait) {
  auto node = makeNodeUploadBudget(recordSize);
  std::array<Disk, 32> disks;
  std::vector<std::unique_ptr<OwnerLog>> logs;
  for (uint32_t i = 0; i < disks.size(); ++i) {
    auto& disk = disks[i];
    Database db{root.object, i};
    disk.holdSends = true;
    logs.emplace_back(new OwnerLog(makeLog(disk, record(2), db, 0, limits, node.get())));
    auto& log = *logs.back();
    auto reply = append(log, writePage());
    disk.land(0, wait);
    resume(log, "p", 0, db);
    KJ_REQUIRE(disk.sends.size() == 2 && !node->reserve(root, first, 1));
    disk.admitting = false;
    log.uploaded(file(db, first, 1));
    KJ_REQUIRE(reply.wait(wait) == yes);
    for (auto& send : disk.sends) KJ_REQUIRE(!send->isWaiting());
  }
}

void uploadPages(kj::WaitScope& wait) {
  Disk disk;
  auto log = makeLog(disk, record(2));
  auto alarm = writePage('a');
  alarm.alarmDueUnixMs = 0;
  auto later = writePage('c');
  later.alarmDueUnixMs = 123456;
  auto a = append(log, alarm);
  auto b = append(log, writePage('b'));
  auto c = append(log, later);
  for (int i = 0; i < 3; ++i) disk.land(i, wait);
  KJ_REQUIRE(log.unuploaded(0, 0).empty() && log.unuploaded(UINT64_MAX, 1).empty());
  auto page = log.unuploaded(0, 2);
  KJ_REQUIRE(page.size() == 2 && page[0].number == 1 && page[1].number == 2);
  KJ_REQUIRE(page[0].payload.alarmDueUnixMs == 0 && !page[1].payload.alarmDueUnixMs);
  auto last = log.unuploaded(page.back().number, 2);
  KJ_REQUIRE(last.size() == 1 && last.front().number == 3);
  KJ_REQUIRE(last.front().payload.alarmDueUnixMs == 123456);
  KJ_REQUIRE(disk.local[2].payload.alarmDueUnixMs == 123456);
  KJ_REQUIRE(log.unuploaded(3, UINT32_MAX).empty());

  // The uploader reads each alarm from the persisted commit, publishes
  // its hint, then reports the file for which it got the store's answer.
  disk.admitting = false;
  log.uploaded(file(root, first, 3, 2));
  log.uploaded(file(facet, first, 3));
  log.uploaded(file(root, first, 4));
  log.uploaded(file(root, first, 2, 0));
  log.uploaded({root, {File::CUT, 1, 1, first}});
  KJ_REQUIRE(!a.poll(wait) && disk.notices.empty() && log.pending().count == 3);
  log.uploaded(file(root, first, 1));
  KJ_REQUIRE(a.wait(wait) == yes && !b.poll(wait) && !c.poll(wait));
  KJ_REQUIRE(log.unuploaded(0, 1).at(0).number == 2);
  log.uploaded(file(root, first, 3, 3));
  KJ_REQUIRE(!b.poll(wait) && !c.poll(wait));
  log.uploaded(file(root, first, 2, 2));
  log.uploaded(file(root, first, 3, 2));
  KJ_REQUIRE(b.wait(wait) == yes && c.wait(wait) == yes);
  KJ_REQUIRE(disk.notices["p"] == std::vector<uint64_t>({1, 2, 3}));
  KJ_REQUIRE(log.unuploaded(0, 3).empty());

  Disk child;
  auto other = makeLog(child, record(2), facet);
  invalid([&]() { auto denied = append(other, alarm); });
  KJ_REQUIRE(child.local.empty() && other.pending().count == 0);
}

void snapshotBeforeFirstLog(kj::WaitScope& wait) {
  for (bool expire : {false, true}) {
    Disk disk;
    disk.holdSends = true;
    disk.budget = makeNodeUploadBudget(3 * recordSize);
    auto log = makeLog(disk, record(2));
    auto a = append(log, writePage());
    auto alarm = writePage('b');
    alarm.alarmDueUnixMs = 87654;
    auto b = append(log, alarm);
    disk.land(0, wait);
    disk.land(1, wait);

    // Fake the uploader at its two I/O boundaries. Its read transaction
    // fixes the snapshot end before the next write. No log has gone up.
    auto page = log.unuploaded(1, 1);
    const auto& commit = page.at(0);
    KJ_REQUIRE(same(commit, disk.local[1]) && commit.payload.alarmDueUnixMs == 87654);
    const FileKey snapshot{commit.database, {File::SNAPSHOT, 1, commit.number, commit.term}};
    auto hint = kj::newPromiseAndFulfiller<void>();
    auto store = kj::newPromiseAndFulfiller<void>();
    bool writing = false;
    auto publication = hint.promise.then([&]() {
      writing = true;
      return kj::mv(store.promise);
    }).then([&]() { log.uploaded(snapshot); }).eagerlyEvaluate(nullptr);

    auto c = append(log, writePage('c'));
    disk.land(2, wait);
    auto held = [&]() {
      KJ_REQUIRE(!a.poll(wait) && !b.poll(wait) && !c.poll(wait));
      KJ_REQUIRE(disk.notices.empty() && log.pending().count == 3 && !canAdmit(log, 1));
    };
    held();
    KJ_REQUIRE(!writing);
    disk.admitting = false;
    hint.fulfiller->fulfill();
    wait.poll();
    held();
    KJ_REQUIRE(writing);
    if (expire) ++disk.membershipEpoch;
    store.fulfiller->fulfill();
    publication.wait(wait);
    if (expire) {
      held();
      KJ_REQUIRE(!disk.budget->reserve(facet, first, 1));
      disk.advance(100);
      KJ_REQUIRE(a.wait(wait) == no && b.wait(wait) == no && c.wait(wait) == no);
    } else {
      KJ_REQUIRE(a.wait(wait) == yes && b.wait(wait) == yes && !c.poll(wait));
      KJ_REQUIRE(disk.notices.at("p") == std::vector<uint64_t>{2});
      disk.admitting = true;
      KJ_REQUIRE(canAdmit(log, 2 * recordSize) && !canAdmit(log, 2 * recordSize + 1));
      auto rest = log.unuploaded(0, 3);
      KJ_REQUIRE(rest.size() == 1 && same(rest.front(), disk.local[2]));
    }
  }
}

void refusalAndProof(kj::WaitScope& wait) {
  Disk disk;
  disk.holdSends = true;
  auto log = makeLog(disk, record(2), root, 12);
  auto a = append(log, writePage(), 5000);
  auto b = append(log, writePage('b'), 5000);
  disk.land(0, wait);
  disk.land(1, wait);
  auto& proof = disk.proof["p"];
  KJ_REQUIRE(proof == std::vector<bool>({true, false}));
  resume(log, "p", 12, facet);
  resume(log, "p", 12, root, first + 2);
  resume(log, "p", 12, root, first, 8);
  KJ_REQUIRE(proof.size() == 2);
  // The second record reached the partner while the first was flushing.
  // Repeated refusals cannot cancel the still-useful slow retry.
  resume(log, "p", 12);
  resume(log, "p", 12);
  disk.advance(1010);
  wait.poll();
  KJ_REQUIRE(proof.size() == 4 && disk.sends.at(2)->isWaiting());
  KJ_REQUIRE(!proof.back() && !a.poll(wait) && !b.poll(wait));
  for (auto& gate : disk.sends) gate->fulfill();
  wait.poll();
  resume(log, "p", 13);
  KJ_REQUIRE(!a.poll(wait) && !b.poll(wait) && log.pending().count == 2);
  KJ_REQUIRE(proof.size() == 5 && !proof.back());
  disk.sends.back()->fulfill();
  wait.poll();
  // The first write gives up. Its record is in the bucket all the same.
  { auto gone = kj::mv(a); }
  log.uploaded(file(root, first, 13, 13));
  KJ_REQUIRE(log.pending().count == 1 && !b.poll(wait));
  resume(log, "p", 13);
  KJ_REQUIRE(proof.size() == 6 && proof.back());
  KJ_REQUIRE(same(disk.sent["p"].back(), disk.local[1]));
  ack(log, "p", 14);
  KJ_REQUIRE(b.wait(wait) == yes);
}

void lastLeaseCheck(kj::WaitScope& wait) {
  for (int source = 0; source < 3; ++source) {
    Disk disk;
    auto log = makeLog(disk, record(source == 0 ? 1 : 2));
    auto reply = append(log, writePage());
    if (source != 0) disk.land(0, wait);
    if (source == 2) disk.admitting = false;
    // The deadline check races expiry. Neither the event loop's time nor
    // the term check at entry to confirm/upload is sufficient evidence.
    disk.expireOnRead = true;
    if (source == 0) disk.land(0, wait);
    if (source == 1) ack(log, "p", 1);
    if (source == 2) log.uploaded(file(root, first, 1));
    KJ_REQUIRE(disk.membershipEpoch == 4 && disk.notices.empty());
    if (source != 2) { KJ_REQUIRE(!reply.poll(wait)); }
    disk.advance(100);
    KJ_REQUIRE(reply.wait(wait) == no && log.pending().count == (source == 2 ? 0 : 1));
  }
}

// Records are taken and flushed in doubt. What it holds back comes with the
// stream's timer once the same epoch holds its lease again.
void leaseInDoubt(kj::WaitScope& wait) {
  enum { ALONE, LANDS, ANSWERED, GONE };
  for (int kind: {ALONE, LANDS, ANSWERED, GONE}) {
    Disk disk;
    auto log = makeLog(disk, record(kind == ALONE ? 1 : 2));
    if (kind != ANSWERED) disk.held = false;
    auto reply = append(log, writePage(), 10000);
    disk.land(0, wait);
    if (kind == ANSWERED) {
      // The partner's answer still counts. The confirmation comes too late.
      KJ_REQUIRE(disk.sent["p"].size() == 1);
      disk.doubtAt = 2;
      ack(log, "p", 1);
    }
    auto second = append(log, writePage('b'), 10000);
    disk.land(1, wait);
    for (int i = 0; i < 3; ++i) {
      disk.advance(disk.now + 1000);
      KJ_REQUIRE(!disk.held && !reply.poll(wait) && !second.poll(wait), "confirmed in doubt");
    }
    KJ_REQUIRE(disk.sent["p"].size() == (kind == ANSWERED ? 1 : 0), "sent in doubt");
    if (kind == GONE) disk.lease = false;
    disk.held = true;
    disk.advance(disk.now + 1000);
    wait.poll();
    if (kind == GONE) {
      KJ_REQUIRE(disk.sent["p"].empty() && !reply.poll(wait) && !canAdmit(log, 1));
      disk.advance(20000);
      KJ_REQUIRE(reply.wait(wait) == no && second.wait(wait) == no && disk.sent["p"].empty());
      continue;
    }
    if (kind == ANSWERED) KJ_REQUIRE(reply.poll(wait) && !second.poll(wait), "forgot the partner's answer");
    if (kind != ALONE) ack(log, "p", 2);
    KJ_REQUIRE(reply.wait(wait) == yes && second.wait(wait) == yes && log.pending().count == 0);
  }
}

void laggingPartner(kj::WaitScope& wait) {
  Disk disk;
  auto log = makeLog(disk, record(3));
  // A long outage must not enqueue the entire tail on every retry.
  // No bucket publication, only the other partner confirms each write.
  for (unsigned i = 1; i <= 64; ++i) {
    auto reply = append(log, writePage(char(i)), 5000);
    disk.land(i - 1, wait);
    KJ_REQUIRE(disk.sent["q"].back().number == i);
    ack(log, "q", i);
    KJ_REQUIRE(reply.wait(wait) == yes);
  }
  auto batch = disk.sent["p"].size();
  KJ_REQUIRE(batch && batch < disk.local.size(), "lagging partner monopolized delivery");
  disk.advance(disk.now + 1000);
  wait.poll();
  KJ_REQUIRE(disk.sent["p"].size() == 2 * batch);
  // Cumulative answers restart delivery without waiting for a timer.
  for (unsigned i = 1; i <= disk.local.size(); ++i) {
    KJ_REQUIRE(same(disk.sent["p"].at(batch + i - 1), disk.local[i - 1]));
    ack(log, "p", i);
    wait.poll();
  }
  KJ_REQUIRE(disk.sent["p"].size() == batch + disk.local.size());
}

void cumulativeAfterReplay(kj::WaitScope& wait) {
  for (bool stopping: {true, false}) {
    Disk disk;
    disk.holdSends = true;
    auto log = makeLog(disk, record(3));
    // Both partners received the whole batch before p answered first.
    for (unsigned i = 0; i < 29; ++i) {
      auto canceled = append(log, writePage(char(i)), 5000);
      disk.land(i, wait);
    }
    auto last = append(log, writePage('x'), 5000);
    disk.land(29, wait);
    KJ_REQUIRE(disk.sent["q"].back().number == 30);
    ack(log, "p", 29);
    auto next = append(log, writePage('y'), 5000);
    if (stopping) log.partnerStopping("p");
    else disk.advance(disk.now + 1000);
    wait.poll();
    // Only a window is replayed. The answer to an earlier send can
    // cover more than that window, but never a position not yet sent.
    KJ_REQUIRE(disk.sent["q"].back().number < 30);
    disk.land(30, wait);
    KJ_REQUIRE(disk.sent["q"].back().number < 30);
    ack(log, "q", 31);
    KJ_REQUIRE(!last.poll(wait) && !next.poll(wait), "accepted an unsent position");
    ack(log, "q", 30);
    KJ_REQUIRE(last.poll(wait) && last.wait(wait) == yes && !next.poll(wait),
        "lost a cumulative answer across replay", stopping);
    KJ_REQUIRE(disk.sent["q"].back().number == 31);
    ack(log, "q", 31);
    KJ_REQUIRE(next.wait(wait) == yes && !log.pending().count);
  }
}

void remainingPartner(kj::WaitScope& wait) {
  Disk disk;
  disk.holdSends = true;
  auto log = makeLog(disk, record(3));
  auto reply = append(log, writePage(), 5000);
  disk.land(0, wait);
  KJ_REQUIRE(disk.sends.size() == 2 && !reply.poll(wait));
  log.partnerStopping("p");
  log.partnerStopping("p");
  wait.poll();
  KJ_REQUIRE(disk.sent["p"].size() == 1 && disk.sent["q"].size() == 2 &&
      same(disk.sent["q"].back(), disk.local.front()) && !reply.poll(wait),
      "stop must prompt one live retry without counting it as a vote");
  disk.sends.back()->fulfill();
  wait.poll();
  ack(log, "q", 1);
  KJ_REQUIRE(reply.wait(wait) == yes && disk.sends.front()->isWaiting());
  auto next = append(log, writePage('b'), 5000);
  disk.land(1, wait);
  KJ_REQUIRE(!next.poll(wait));
  ack(log, "q", 2);
  KJ_REQUIRE(next.wait(wait) == yes && !log.pending().count);
}

void slowRetry(kj::WaitScope& wait) {
  for (uint64_t deadline : {50, 3000}) {
    Disk disk;
    auto log = makeLog(disk, record(2));
    disk.disconnected = true;
    auto reply = append(log, writePage(), deadline);
    disk.land(0, wait);
    disk.disconnected = false;
    disk.holdSends = true;
    disk.advance(50);
    if (deadline == 50) { KJ_REQUIRE(reply.wait(wait) == no); }

    // The first retry needs 1.5 seconds. Crossing another timer boundary
    // must neither cancel it nor start an unbounded series of copies.
    disk.advance(1010);
    wait.poll();
    KJ_REQUIRE(disk.sends.size() == 1);
    disk.advance(2010);
    wait.poll();
    KJ_REQUIRE(disk.sends[0]->isWaiting() && disk.sends.size() == 1);
    disk.advance(2510);
    disk.sends[0]->fulfill();
    wait.poll();
    KJ_REQUIRE(disk.completed == 1 && log.pending().count == 1);
    ack(log, "p", 1);
    KJ_REQUIRE(log.pending().count == 0);
    if (deadline > 2510) { KJ_REQUIRE(reply.wait(wait) == yes); }
  }
}

struct SuffixDisk final : SuffixRecovery {
  UnpublishedSuffix expected;
  std::set<uint64_t> local, bucket;
  std::map<uint64_t, Commit> wal;
  std::optional<UnpublishedSuffix> retired;
  bool known = false, conflict = false, loseReply = false, valid = false;
  bool liveFacet = false, alreadyCovered = false;
  std::optional<FacetKey> permanentMark;
  bool gated = false;
  std::vector<Disk::Gate> gates;
  std::string order;

  explicit SuffixDisk(UnpublishedSuffix suffix): expected(suffix) {}
  kj::Promise<void> step(UnpublishedSuffix suffix, char call) {
    KJ_REQUIRE(suffix == expected);
    order += call;
    if (!gated) return kj::READY_NOW;
    auto pair = kj::newPromiseAndFulfiller<void>();
    gates.push_back(kj::mv(pair.fulfiller));
    return kj::mv(pair.promise);
  }
  kj::Promise<void> fence(UnpublishedSuffix suffix) override {
    return step(suffix, 'F');
  }
  kj::Promise<SuffixProof> prove(UnpublishedSuffix suffix) override {
    return step(suffix, 'P').then([this]() {
      if (!known) return SuffixProof::UNKNOWN;
      if (conflict) return SuffixProof::FACET_CONFLICT;
      return local.contains(expected.first) || bucket.contains(expected.first)
          ? SuffixProof::RECOVERABLE : SuffixProof::PREDECESSOR_LOST;
    });
  }
  kj::Promise<PrefixEvidence> retainedPrefix(UnpublishedSuffix suffix) override {
    return step(suffix, 'B').then([this]() -> PrefixEvidence {
      if (permanentMark) return {false, liveFacet, permanentMark, alreadyCovered};
      for (uint64_t n = 1; n < expected.first; ++n) {
        if (!local.contains(n) && !bucket.contains(n)) return {false, false};
      }
      return {true, liveFacet};
    });
  }
  kj::Promise<void> invalidate(UnpublishedSuffix suffix) override {
    return step(suffix, 'I').then([this, suffix]() -> kj::Promise<void> {
      KJ_REQUIRE(!retired || *retired == suffix);
      local.erase(local.lower_bound(suffix.first), local.end());
      wal.erase(wal.lower_bound(suffix.first), wal.end());
      retired = suffix;
      if (std::exchange(loseReply, false)) return KJ_EXCEPTION(DISCONNECTED, "lost discard reply");
      return kj::READY_NOW;
    });
  }
  kj::Promise<bool> verifyPrefix(UnpublishedSuffix suffix) override {
    return step(suffix, 'V').then([this]() {
      return valid && retired && local.lower_bound(expected.first) == local.end() &&
          (expected.first == 1 || local.contains(expected.first - 1) ||
              (permanentMark && alreadyCovered));
    });
  }
};

void confirmationWhileChecking(kj::WaitScope& wait) {
  // A late confirmation contradicts the recovered non-exposure evidence.
  // Never start a discard after observing it. A contradiction reported
  // during final verification must still stop the refund.
  for (size_t stage : {0u, 2u, 4u}) {
    auto node = makeNodeUploadBudget(2 * recordSize);
    node->recover(root, first, 1, recordSize, false, RecoveryExposure::NEVER_EXPOSED);
    node->recover(root, first, 2, recordSize, false, RecoveryExposure::NEVER_EXPOSED);
    SuffixDisk disk({root, first, 1, 2});
    disk.local.insert(2);
    disk.known = disk.valid = disk.gated = true;
    auto result = node->discardSuffix(disk.expected, disk).eagerlyEvaluate(nullptr);
    wait.poll();
    for (size_t i = 0; i < stage; ++i) {
      disk.gates.at(i)->fulfill();
      wait.poll();
    }
    node->confirmed(root, first, 2);
    disk.gated = false;
    disk.gates.at(stage)->fulfill();
    KJ_REQUIRE(!result.wait(wait) && !node->reserve(facet, first, 1));
    KJ_REQUIRE(disk.retired.has_value() == (stage == 4));
    KJ_REQUIRE(!node->discardSuffix(disk.expected, disk).wait(wait));
    KJ_REQUIRE(!node->reserve(facet, first, 1));
    // Only actual independent publication settles these charges.
    disk.bucket.insert({1, 2});
    node->covered(file(root, first, 2));
    KJ_REQUIRE(bool(node->reserve(facet, first, 2 * recordSize)));
  }
}

void coveredWhileChecking(kj::WaitScope& wait) {
  auto node = makeNodeUploadBudget(2 * recordSize);
  node->recover(root, first, 1, recordSize, true);
  node->recover(root, first, 2, recordSize, false, RecoveryExposure::NEVER_EXPOSED);
  SuffixDisk disk({root, first, 2, 2});
  disk.known = disk.valid = disk.gated = true;
  disk.local.insert(1);
  auto result = node->discardSuffix(disk.expected, disk).eagerlyEvaluate(nullptr);
  wait.poll();
  node->recover(root, first, 1, recordSize, true);
  disk.bucket.insert(1);
  node->covered(file(root, first, 1));
  auto prefix = node->reserve(facet, first, recordSize);
  KJ_REQUIRE(bool(prefix) && !node->reserve(facet, first, 1));
  invalid([&]() { node->recover(root, first, 1, recordSize, true); });
  disk.gated = false;
  disk.gates.at(0)->fulfill();
  KJ_REQUIRE(result.wait(wait));
  // A reattachment that started before coverage may acquire the budget
  // lock only after suffix verification has completed.
  invalid([&]() { node->recover(root, first, 1, recordSize, true); });
  auto suffix = node->reserve(facet, first, recordSize);
  KJ_REQUIRE(bool(suffix) && !node->reserve(facet, first, 1));
}

void locateBoundary(kj::WaitScope& wait) {
  auto node = makeNodeUploadBudget(2 * recordSize);
  {
    Disk disk;
    auto log = makeLog(disk, record(2), root, 0, limits, node.get());
    auto a = append(log, writePage());
    auto b = append(log, writePage('b'));
    for (auto& flush : disk.flushes) flush->reject(KJ_EXCEPTION(FAILED, "absent"));
    KJ_REQUIRE(a.wait(wait) == no && b.wait(wait) == no);
  }
  SuffixDisk disk({root, first, 2, 2});
  disk.known = disk.valid = true;
  KJ_REQUIRE(!node->discardSuffix(disk.expected, disk).wait(wait));
  KJ_REQUIRE(!disk.retired && !node->reserve(facet, first, 1));
  disk.expected.first = 1;
  KJ_REQUIRE(node->discardSuffix(disk.expected, disk).wait(wait));
  KJ_REQUIRE(disk.retired.has_value() && bool(node->reserve(facet, first, 2 * recordSize)));
}

void neverDiscardExposed(kj::WaitScope& wait) {
  for (bool confirmed : {false, true}) {
    Disk disk;
    auto node = makeNodeUploadBudget(recordSize);
    {
      auto log = makeLog(disk, record(2), facet, 0, limits, node.get());
      auto reply = append(log, writePage());
      disk.land(0, wait);
      KJ_REQUIRE(disk.sent.at("p").size() == 1);
      if (confirmed) {
        ack(log, "p", 1, facet);
        KJ_REQUIRE(reply.wait(wait) == yes);
      }
    }
    UnpublishedSuffix suffix{facet, first, 1, 1};
    SuffixDisk diskCheck(suffix);
    diskCheck.conflict = diskCheck.known = diskCheck.valid = true;
    KJ_REQUIRE(!node->discardSuffix(suffix, diskCheck).wait(wait));
    KJ_REQUIRE(diskCheck.order.empty() && !node->reserve(root, nextTerm, 1));
    node->covered(file(facet, first, 1));
    KJ_REQUIRE(bool(node->reserve(root, nextTerm, recordSize)));
  }
}

void suffixAfterHole(kj::WaitScope& wait) {
  for (bool keepPrefix : {false, true}) {
    auto prefix = uint64_t(keepPrefix);
    auto capacity = (prefix + 2) * recordSize;
    auto node = makeNodeUploadBudget(capacity);
    Disk failed;
    {
      auto hole = makeLog(failed, record(2), root, 0, limits, node.get());
      if (keepPrefix) {
        auto kept = append(hole, writePage('x'));
        failed.land(0, wait);
        ack(hole, "p", 1);
        KJ_REQUIRE(kept.wait(wait) == yes);
      }
      auto a = append(hole, writePage('a'));
      auto b = append(hole, writePage('b'));
      failed.land(prefix + 1, wait);
      failed.flushes[prefix]->reject(KJ_EXCEPTION(FAILED, "nothing reached disk"));
      wait.poll();
      KJ_REQUIRE(a.wait(wait) == no && !b.poll(wait) && failed.sent["p"].size() == prefix);
      KJ_REQUIRE(!canAdmit(hole, 1) && hole.unuploaded(prefix, 2).empty());
      failed.advance(100);
      KJ_REQUIRE(b.wait(wait) == no);
    }
    UnpublishedSuffix suffix{root, first, prefix + 1, prefix + 2};
    SuffixDisk disk(suffix);
    disk.local.insert(suffix.last);
    if (keepPrefix) disk.local.insert(1);
    KJ_REQUIRE(!node->interrupted(root, first, suffix.first));
    KJ_REQUIRE(!node->interrupted(root, first, suffix.last));
    KJ_REQUIRE(!node->discardSuffix({root, first, suffix.first, suffix.first}, disk).wait(wait));
    if (keepPrefix) {
      KJ_REQUIRE(!node->discardSuffix({root, first, 1, 3}, disk).wait(wait));
    }
    KJ_REQUIRE(disk.order.empty());
    KJ_REQUIRE(!node->discardSuffix(suffix, disk).wait(wait));
    disk.known = true;
    disk.bucket.insert(suffix.first);
    KJ_REQUIRE(!node->discardSuffix(suffix, disk).wait(wait));
    KJ_REQUIRE(disk.order == "FPFP" && !disk.retired && !node->reserve(facet, first, 1));
    disk.bucket.clear();
    disk.local.insert(suffix.first);  // A delayed write landed before the fence.
    KJ_REQUIRE(!node->discardSuffix(suffix, disk).wait(wait));
    KJ_REQUIRE(disk.order == "FPFPFP" && !disk.retired && !node->reserve(facet, first, 1));
    disk.local.erase(suffix.first);
    disk.loseReply = true;
    auto error = kj::runCatchingExceptions([&]() { (void)node->discardSuffix(suffix, disk).wait(wait); });
    KJ_REQUIRE(error != nullptr && disk.retired && !node->reserve(facet, first, 1));
    KJ_REQUIRE(!node->discardSuffix(suffix, disk).wait(wait));
    KJ_REQUIRE(!node->reserve(facet, first, 1));
    disk.valid = true;
    disk.gated = true;
    disk.order.clear();
    auto pending = node->discardSuffix(suffix, disk).eagerlyEvaluate(nullptr);
    for (size_t i = 0; i < 5; ++i) {
      wait.poll();
      KJ_REQUIRE(disk.gates.size() == i + 1 && !node->reserve(facet, first, 1));
      if (keepPrefix) {
        // Attaching the same retained charge cannot move the boundary,
        // change its evidence or turn a suffix entry into a survivor.
        node->recover(root, first, 1, recordSize, true);
        invalid([&]() { node->recover(root, first, 1, recordSize - 1, true); });
        invalid([&]() { node->recover(root, first, 1, recordSize, false); });
        invalid([&]() { node->recover(root, first, 2, recordSize, false); });
      }
      KJ_REQUIRE(!node->discardSuffix(suffix, disk).wait(wait));
      disk.gates[i]->fulfill();
    }
    KJ_REQUIRE(pending.wait(wait) && disk.order == "FPBIV");
    KJ_REQUIRE(disk.local.size() == prefix && !node->reserve(root, first, 1));
    KJ_REQUIRE(!node->discardSuffix(suffix, disk).wait(wait));
    auto free = node->reserve(root, nextTerm, 2 * recordSize);
    KJ_REQUIRE(bool(free) && !node->reserve(facet, nextTerm, 1));
    if (keepPrefix) {
      node->recover(root, first, 1, recordSize, true);
      node->covered(file(root, first, 1));
      KJ_REQUIRE(bool(node->reserve(facet, nextTerm, recordSize)));
    }
  }
}

// The journal survives independently of the WAL, including intents
// for flushes whose records never reached disk.
struct Receipt {
  UploadRecord position;
  bool exposed = false, confirmed = false;
};
struct JournalDisk final : Disk {
  bool loseFlushReply = false;
  SuffixDisk& disk;
  std::map<uint64_t, Receipt>& journal;
  JournalDisk(SuffixDisk& disk, std::map<uint64_t, Receipt>& journal)
      : disk(disk), journal(journal) {}
  kj::Promise<void> flush(const Commit& c) override {
    journal.emplace(c.number, Receipt{{c.database, c.term, c.number, recordBytes(c.payload)}});
    return Disk::flush(c).then([this, c]() -> kj::Promise<void> {
      disk.wal.emplace(c.number, c);
      disk.local.insert(c.number);
      if (loseFlushReply) return kj::NEVER_DONE;
      return kj::READY_NOW;
    });
  }
  kj::Promise<void> send(std::string peer, const Commit& c, bool proof) override {
    journal.at(c.number).exposed = true;
    return Disk::send(std::move(peer), c, proof);
  }
};

void replay(NodeUploadBudget& node, const std::map<uint64_t, Receipt>& journal) {
  for (auto& [number, row] : journal) {
    auto& p = row.position;
    auto evidence = row.exposed ? RecoveryExposure::UNKNOWN : RecoveryExposure::NEVER_EXPOSED;
    node.recover(p.database, p.term, number, p.recordBytes, row.confirmed, evidence);
  }
}

void localPrefix(kj::WaitScope& wait, Database db, bool verified) {
  enum Order { CRASH_AFTER_SECOND, SECOND_FIRST, IN_ORDER };
  for (auto order : {CRASH_AFTER_SECOND, SECOND_FIRST, IN_ORDER}) {
    SuffixDisk disk({db, first, 1, 2});
    std::map<uint64_t, Receipt> journal;
    {
      JournalDisk owner(disk, journal);
      owner.holdRegistration = true;
      RecoveredDatabase empty{0, 0, pageSize, 0, verified};
      std::optional<OwnerLog> log(std::in_place, db, record(1), empty, sidecar(""),
          limits, owner, sums, *owner.budget);
      auto a = append(*log, writePage('a'));
      auto b = append(*log, transaction({{2, 'b'}}, 2));
      bool bound = !db.number || verified;
      if (order == IN_ORDER) {
        owner.land(0, wait);
        KJ_REQUIRE(a.poll(wait) == bound && !b.poll(wait));
        owner.land(1, wait);
      } else {
        owner.land(1, wait);
        KJ_REQUIRE(!b.poll(wait) && !a.poll(wait) && log->unuploaded(0, 2).empty());
        if (order == CRASH_AFTER_SECOND) {
          log.reset();
          KJ_REQUIRE(b.wait(wait) == no && a.wait(wait) == no);
        } else {
          owner.land(0, wait);
        }
      }
      if (log) {
        KJ_REQUIRE(a.poll(wait) == bound && b.poll(wait) == bound);
        if (db.number) {
          KJ_REQUIRE(log->unuploaded(0, 2).empty());
          owner.registrations.at(0)->fulfill();
        }
        KJ_REQUIRE(a.wait(wait) == yes && b.wait(wait) == yes);
        KJ_REQUIRE(log->unuploaded(0, 2).size() == 2);
        continue;
      }
    }

    // The second record changes a different page. Its predecessor's
    // checksum survived in the record, but page 1 did not survive.
    KJ_REQUIRE(disk.wal.size() == 1 && disk.wal.at(2).preChecksum == checksum("a") &&
        disk.wal.at(2).postChecksum == checksum("ab"));
    auto node = makeNodeUploadBudget(2 * recordSize);
    replay(*node, journal);
    disk.known = disk.valid = true;
    KJ_REQUIRE(node->discardSuffix(disk.expected, disk).wait(wait));
    KJ_REQUIRE(disk.retired == disk.expected && disk.wal.empty());
    Disk cold;
    RecoveredDatabase image{0, 0, pageSize, 0, verified, disk.retired->term};
    OwnerLog reopened(db, record(1, nextTerm), image, {}, limits, cold, sums, *node);
    auto fresh = append(reopened, writePage('c'));
    cold.land(0, wait);
    KJ_REQUIRE(fresh.wait(wait) == yes && cold.local.at(0).number == 1 &&
        cold.local.at(0).term == nextTerm && cold.local.at(0).preChecksum == 0);
  }
}

void restartSuffix(kj::WaitScope& wait) {
  UnpublishedSuffix suffix{root, first, 2, 3};
  SuffixDisk disk(suffix);
  std::map<uint64_t, Receipt> journal;
  constexpr auto capacity = 3 * recordSize + frameSize;
  {
    JournalDisk owner(disk, journal);
    owner.budget = makeNodeUploadBudget(capacity);
    auto log = makeLog(owner, record(2));
    auto prefix = append(log, writePage('a'));
    owner.land(0, wait);
    ack(log, "p", 1);
    journal.at(1).confirmed = prefix.wait(wait) == yes;
    auto missing = append(log, writePage('x'));
    auto last = append(log, transaction({{1, 'y'}, {1, 'z'}}, 1));
    owner.land(2, wait);
    owner.flushes.at(1)->reject(KJ_EXCEPTION(FAILED, "lost predecessor"));
    KJ_REQUIRE(missing.wait(wait) == no && !last.poll(wait));
  }
  KJ_REQUIRE(journal.at(1).confirmed && journal.at(1).exposed && !journal.at(2).exposed &&
      !journal.at(3).exposed && !disk.wal.contains(2) && disk.wal.contains(3));
  disk.known = disk.loseReply = true;
  auto restart = [&]() {
    auto node = makeNodeUploadBudget(capacity);
    replay(*node, journal);
    replay(*node, journal);
    KJ_REQUIRE(!node->interrupted(root, first, 3) && !node->reserve(facet, first, 1));
    return node;
  };
  {
    auto node = restart();
    auto error = kj::runCatchingExceptions([&]() { (void)node->discardSuffix(suffix, disk).wait(wait); });
    KJ_REQUIRE(error != nullptr && disk.retired && !node->reserve(facet, first, 1));
    KJ_REQUIRE(disk.local == std::set<uint64_t>{1});
  }
  // Discard persisted, but the first process never saw its reply.
  // A second process fails image verification and then also exits.
  {
    auto node = restart();
    KJ_REQUIRE(disk.retired == suffix);
    KJ_REQUIRE(!node->discardSuffix(*disk.retired, disk).wait(wait));
    KJ_REQUIRE(!node->reserve(facet, first, 1));
  }
  auto node = restart();
  disk.valid = true;
  KJ_REQUIRE(disk.retired == suffix);
  KJ_REQUIRE(node->discardSuffix(*disk.retired, disk).wait(wait));
  KJ_REQUIRE(!node->reserve(root, first, 1));
  {
    auto free = node->reserve(facet, first, capacity - recordSize);
    KJ_REQUIRE(bool(free) && !node->reserve(facet, first, 1));
  }
  node->covered(file(root, first, 1));
  // Even a cold opener with an empty budget must respect the durable
  // fence. The prior process and all of its charges may already be gone.
  KJ_REQUIRE(disk.wal.size() == 1);
  auto& prefix = disk.wal.at(1);
  Disk cold;
  cold.recovered = prefix.payload.frames.at(24);
  RecoveredDatabase image{prefix.number, prefix.postChecksum, pageSize, 1, false, disk.retired->term};
  for (auto stale : {first, Term{first - 1}}) {
    invalid([&]() {
      OwnerLog closed(root, record(2, stale), image, {}, limits, cold, sums, *cold.budget);
    });
  }
  Disk recovered;
  recovered.recovered = cold.recovered;
  recovered.open = false;
  OwnerLog log(root, record(2, nextTerm), image, {}, limits, recovered, sums, *node);
  KJ_REQUIRE(std::get<Refusal>(log.reserve(recordSize)) == Refusal::TERM_INACTIVE);
  recovered.open = true;
  auto reply = append(log, writePage('z'));
  recovered.land(0, wait);
  auto& commit = recovered.local.at(0);
  KJ_REQUIRE(commit.number == 2 && commit.term == nextTerm && commit.preChecksum == checksum("a") &&
      commit.postChecksum == checksum("z"));
  node->covered(file(root, first, 3, 2));
  node->confirmed(root, first, 3);
  KJ_REQUIRE(!node->discardSuffix(suffix, disk).wait(wait));
  ack(log, "p", 2, root, first);
  KJ_REQUIRE(!reply.poll(wait));
  auto remaining = node->reserve(facet, first, capacity - recordSize);
  KJ_REQUIRE(bool(remaining) && !node->reserve(facet, first, 1));
  ack(log, "p", 2, root, nextTerm);
  KJ_REQUIRE(reply.wait(wait) == yes);
  log.uploaded(file(root, nextTerm, 2, 2));
  KJ_REQUIRE(bool(node->reserve(facet, first, recordSize)));
}

void incompleteProof(kj::WaitScope& wait) {
  constexpr auto never = RecoveryExposure::NEVER_EXPOSED;
  auto node = makeNodeUploadBudget(2 * recordSize);
  invalid([&]() { node->recover(root, first, 1, recordSize, true, never); });
  node->recover(root, first, 1, recordSize, false, never);
  node->recover(root, first, 2, recordSize, false);
  invalid([&]() { node->recover(root, first, 2, recordSize, false, never); });
  UnpublishedSuffix suffix{root, first, 1, 2};
  SuffixDisk disk(suffix);
  disk.known = disk.valid = true;
  KJ_REQUIRE(!node->discardSuffix(suffix, disk).wait(wait));
  KJ_REQUIRE(disk.order.empty() && !node->reserve(facet, first, 1));

  Disk pending;
  {
    auto log = makeLog(pending, record(2));
    auto a = append(log, writePage());
    auto b = append(log, writePage());
  }
  KJ_REQUIRE(!pending.budget->interrupted(root, first, 1));
  KJ_REQUIRE(!pending.budget->interrupted(root, first, 2));
}

void retryAndFence(kj::WaitScope& wait) {
  Disk disk;
  auto log = makeLog(disk, record(2));
  disk.disconnected = true;
  auto a = append(log, writePage(), 50);
  disk.land(0, wait);
  disk.advance(50);
  KJ_REQUIRE(a.wait(wait) == no);
  disk.disconnected = false;
  disk.advance(1010);
  wait.poll();
  disk.advance(2010);
  wait.poll();
  auto& sent = disk.sent["p"];
  KJ_REQUIRE(sent.size() == 3 && same(sent[0], sent[1]) && same(sent[1], sent[2]));
  ack(log, "p", 1);
  disk.advance(3010);
  wait.poll();
  KJ_REQUIRE(sent.size() == 3 && log.pending().count == 0);

  for (int nodes : {1, 4}) {
    Disk stale;
    auto old = makeLog(stale, record(nodes));
    stale.open = false;
    KJ_REQUIRE(std::get<Refusal>(old.reserve(recordSize)) == Refusal::TERM_INACTIVE);
    stale.open = true;
    auto late = append(old, writePage());
    stale.lease = false;
    stale.land(0, wait);
    resume(old, "p", 0);
    old.uploaded(file(root, first, 1));
    stale.advance(2000);
    KJ_REQUIRE(late.wait(wait) == no && stale.sent.empty() && stale.notices.empty());
  }

  Disk slow;
  slow.holdSends = true;
  auto retries = makeLog(slow, record(2));
  auto waiting = append(retries, writePage(), 3000);
  slow.land(0, wait);
  slow.advance(1010);
  wait.poll();
  KJ_REQUIRE(slow.sends.size() == 2);
  slow.sends[0]->fulfill();
  wait.poll();
  KJ_REQUIRE(slow.completed == 1 && !waiting.poll(wait));
  ack(retries, "p", 1);
  KJ_REQUIRE(waiting.wait(wait) == yes);

  Disk failed;
  auto hole = makeLog(failed);
  auto before = append(hole, writePage());
  auto after = append(hole, writePage('b'));
  failed.flushes[0]->reject(KJ_EXCEPTION(FAILED, "disk error"));
  failed.land(1, wait);
  KJ_REQUIRE(before.wait(wait) == no && !after.poll(wait) && failed.sent.empty());
  KJ_REQUIRE(!canAdmit(hole, 1) && hole.unuploaded(0, 3).empty());
  failed.advance(100);
  KJ_REQUIRE(after.wait(wait) == no);
}

void facetRegistration(kj::WaitScope& wait) {
  Disk disk;
  disk.holdRegistration = true;
  auto log = makeLog(disk, record(2), facet);
  auto firstWrite = append(log, writePage(), 30);
  auto second = append(log, writePage('b'), 5000);
  disk.land(1, wait);
  disk.land(0, wait);
  KJ_REQUIRE(disk.registrations.size() == 1);
  resume(log, "p", 0, facet);
  ack(log, "p", 2, facet);
  KJ_REQUIRE(log.unuploaded(0, 3).empty() && disk.sent.empty() && !second.poll(wait));
  disk.registrations[0]->reject(KJ_EXCEPTION(DISCONNECTED, "lost create reply"));
  wait.poll();
  disk.advance(30);
  KJ_REQUIRE(firstWrite.wait(wait) == no && log.pending().count == 2);
  KJ_REQUIRE(log.unuploaded(0, 3).empty() && disk.sent.empty());
  disk.advance(1010);
  wait.poll();
  KJ_REQUIRE(disk.registrations.size() == 2);
  disk.advance(2010);
  resume(log, "p", 0, facet);
  wait.poll();
  KJ_REQUIRE(disk.registrations.size() == 2 && log.unuploaded(0, 3).empty() && disk.sent.empty());
  disk.registrations[1]->fulfill();
  wait.poll();
  KJ_REQUIRE(log.unuploaded(0, 3).size() == 2 && disk.sent["p"].size() == 2);
  resume(log, "p", 0, facet);
  KJ_REQUIRE(disk.sent["p"].size() == 4 && same(disk.sent["p"][2], disk.local[0]));
  ack(log, "p", 2, facet);
  KJ_REQUIRE(second.wait(wait) == yes && log.pending().count == 0);

  for (bool changeTerm : {false, true}) {
    Disk late;
    late.holdRegistration = true;
    auto old = makeLog(late, record(2), facet);
    auto reply = append(old, writePage());
    late.land(0, wait);
    if (changeTerm) late.open = false;
    else ++late.membershipEpoch;
    late.registrations.at(0)->fulfill();
    wait.poll();
    resume(old, "p", 0, facet);
    late.advance(2000);
    KJ_REQUIRE(reply.wait(wait) == no && old.unuploaded(0, 3).empty() && late.sent.empty());
  }

  Disk solo;
  solo.holdRegistration = true;
  auto single = makeLog(solo, record(1), facet, 9, limits, nullptr, true);
  auto reply = append(single, writePage());
  solo.land(0, wait);
  KJ_REQUIRE(reply.wait(wait) == yes && single.unuploaded(0, 3).empty());
  solo.advance(200);
  KJ_REQUIRE(single.unuploaded(0, 3).empty() && solo.sent.empty());
  solo.registrations.at(0)->fulfill();
  wait.poll();
  KJ_REQUIRE(single.unuploaded(0, 3).at(0).number == 10);
}

// Store a conditional create independently of its acknowledgement. A
// restarted adapter must prove the same value at the same registry key.
struct RegistryDisk final : Disk {
  struct Binding {
    uint32_t parent;
    std::string name;
    bool operator==(const Binding&) const = default;
  };
  struct Registry {
    std::map<uint32_t, Binding> entries;
    std::set<uint32_t> deleted, unexcludedRequests;
  };
  Registry& registry;
  Binding wanted{3, "child"};
  bool loseAnswer = false;

  explicit RegistryDisk(Registry& store): registry(store) {}

  bool live(const Database& db) const {
    auto it = registry.entries.find(db.number);
    return db.object == facet.object && it != registry.entries.end() && it->second == wanted &&
        !registry.deleted.contains(db.number) && !registry.unexcludedRequests.contains(db.number);
  }

  kj::Promise<void> ensureFacet(Database db, Term term) override {
    return Disk::ensureFacet(db, term).then([this, db]() -> kj::Promise<void> {
      registry.entries.try_emplace(db.number, wanted);
      if (std::exchange(loseAnswer, false)) return KJ_EXCEPTION(DISCONNECTED, "lost create response");
      if (!live(db)) {
        // Another binding or the permanent mark rules this number out for
        // good. An unresolved deletion request can still be excluded (§2.1).
        if (db.object == facet.object && registry.entries.at(db.number) == wanted &&
            !registry.deleted.contains(db.number)) {
          return KJ_EXCEPTION(FAILED, "facet deletion request unresolved");
        }
        return mismatch("registry conflict");
      }
      return kj::READY_NOW;
    });
  }
};

// An unresolved deletion request leaves a matching binding closed to
// publication. It names no other binding, so registration retries until
// the request is excluded or the permanent mark settles it.
void unresolvedDeletion(kj::WaitScope& wait) {
  for (bool marked : {false, true}) {
    RegistryDisk::Registry registry;
    RegistryDisk disk(registry);
    disk.holdRegistration = true;
    // The facet opens with deletion resolved (§2.1). A request becomes
    // visible only while the first registration is in flight.
    auto log = makeLog(disk, record(2), facet);
    auto reply = append(log, writePage(), 5000);
    disk.land(0, wait);
    registry.unexcludedRequests.insert(facet.number);
    auto answer = [&](size_t attempt) {
      disk.registrations.at(attempt)->fulfill();
      wait.poll();
    };
    answer(0);
    auto closed = [&](size_t attempts) {
      KJ_REQUIRE(disk.registrations.size() == attempts && registry.entries.at(facet.number) == disk.wanted);
      KJ_REQUIRE(!reply.poll(wait) && log.unuploaded(0, 1).empty() && disk.sent.empty());
      // A mismatch closes the term. Only the age bound may refuse here.
      auto admission = log.reserve(1);
      auto refusal = std::get_if<Refusal>(&admission);
      KJ_REQUIRE(!refusal || *refusal == Refusal::PENDING_AGE);
    };
    closed(1);
    disk.advance(1010);
    wait.poll();
    answer(1);
    closed(2);
    if (marked) registry.deleted.insert(facet.number);
    else registry.unexcludedRequests.clear();
    disk.advance(2010);
    wait.poll();
    KJ_REQUIRE(disk.registrations.size() == 3);
    answer(2);
    if (marked) {
      KJ_REQUIRE(reply.poll(wait));
      auto failure = kj::runCatchingExceptions([&]() { (void)reply.wait(wait); });
      KJ_REQUIRE(failure != kj::none && !canAdmit(log, 1) && disk.sent.empty());
      disk.advance(3010);
      wait.poll();
      KJ_REQUIRE(disk.registrations.size() == 3);
    } else {
      KJ_REQUIRE(log.unuploaded(0, 1).size() == 1 && disk.sent["p"].size() == 1);
      ack(log, "p", 1, facet);
      KJ_REQUIRE(reply.poll(wait) && reply.wait(wait) == yes);
    }
  }
}

void inspectedConflict(kj::WaitScope& wait) {
  enum Reattach { NONE, ORDINARY, ATTESTED };
  for (auto reattach : {NONE, ORDINARY, ATTESTED}) {
    auto node = makeNodeUploadBudget(recordSize);
    RegistryDisk::Registry registry;
    RegistryDisk old(registry);
    {
      auto log = makeLog(old, record(1), facet, 0, limits, node.get());
      auto a = append(log, writePage());
      KJ_REQUIRE(!a.poll(wait) && old.registrations.empty());
    }
    auto check = node->interrupted(facet, first, 1);
    KJ_REQUIRE(bool(check));
    Recovery stale(check);
    Retirement staleRetire(stale);
    stale.quiet = true;
    auto late = node->reconcile(check, stale, staleRetire).eagerlyEvaluate(nullptr);
    Recovery inspect(check);
    Retirement inspected(inspect);
    inspect.quiet = true;
    inspect.bytes = recordSize;
    auto answer = node->reconcile(check, inspect, inspected).eagerlyEvaluate(nullptr);
    wait.poll();
    inspect.reads.at(0)->fulfill();
    answer.wait(wait);
    KJ_REQUIRE(!node->interrupted(facet, first, 1) && !node->reserve(root, first, 1));
    if (reattach != NONE) node->recover(facet, first, 1, recordSize, false);
    if (reattach == ATTESTED) {
      node->recover(facet, first, 1, recordSize, false, RecoveryExposure::NEVER_EXPOSED);
    }
    stale.reads.at(0)->fulfill();
    late.wait(wait);
    KJ_REQUIRE(!staleRetire.invalidated && !node->reserve(root, first, 1));
    SuffixDisk disk({facet, first, 1, 1});
    disk.local.insert(1);
    disk.known = disk.valid = true;
    KJ_REQUIRE(!node->discardSuffix(disk.expected, disk).wait(wait));
    KJ_REQUIRE(registry.entries.empty());
    registry.entries.emplace(facet.number, RegistryDisk::Binding{4, "child"});
    disk.conflict = registry.entries.at(facet.number) != old.wanted;
    KJ_REQUIRE(node->discardSuffix(disk.expected, disk).wait(wait));
    KJ_REQUIRE(disk.local.empty() && bool(node->reserve(root, first, recordSize)));
  }
}

struct Publisher final : RecoveryPublisher {
  SuffixDisk& disk;
  std::map<uint64_t, Receipt>& journal;
  RegistryDisk& binding;
  std::string order;
  bool loseReply = false, delay = false;
  bool namespaceDeleted = false;
  std::vector<Disk::Gate> durable;

  Publisher(SuffixDisk& disk, std::map<uint64_t, Receipt>& journal, RegistryDisk& binding)
      : disk(disk), journal(journal), binding(binding) {}

  kj::Promise<PrefixEvidence> publishable(UploadRecord record) override {
    KJ_REQUIRE(journal.at(record.number).position == record);
    order += 'P';
    bool complete = !namespaceDeleted && disk.wal.contains(record.number);
    for (uint64_t n = 1; n < record.number; ++n) {
      if (!disk.bucket.contains(n)) complete = false;
    }
    return PrefixEvidence{complete, binding.live(record.database)};
  }

  kj::Promise<void> persistExposure(UploadRecord record) override {
    order += 'E';
    journal.at(record.number).exposed = true;
    if (std::exchange(loseReply, false)) return KJ_EXCEPTION(DISCONNECTED, "lost journal reply");
    if (!delay) return kj::READY_NOW;
    auto pair = kj::newPromiseAndFulfiller<void>();
    durable.push_back(kj::mv(pair.fulfiller));
    return kj::mv(pair.promise);
  }

  kj::Promise<bool> upload(NodeUploadBudget& node, UploadRecord record) {
    if (!co_await node.prepareExposure(record, *this)) co_return false;
    KJ_REQUIRE(journal.at(record.number).exposed &&
        (record.database.number == 0 || binding.live(record.database)));
    KJ_REQUIRE(disk.wal.at(record.number).term == record.term);
    order += 'U';
    disk.bucket.insert(record.number);
    node.covered(file(record.database, record.term, record.number, record.number));
    co_return true;
  }
};

void recoveredPublication(kj::WaitScope& wait) {
  RegistryDisk::Registry registry;
  RegistryDisk binding(registry);
  SuffixDisk disk({facet, first, 1, 2});
  std::map<uint64_t, Receipt> journal;
  {
    JournalDisk owner(disk, journal);
    owner.holdRegistration = true;
    auto log = makeLog(owner, record(2), facet);
    auto a = append(log, writePage());
    auto b = append(log, writePage('b'));
    owner.land(1, wait);
    owner.land(0, wait);
    KJ_REQUIRE(!a.poll(wait) && !b.poll(wait) && owner.sent.empty());
    Publisher early(disk, journal, binding);
    KJ_REQUIRE(!early.upload(*owner.budget, journal.at(1).position).wait(wait));
    KJ_REQUIRE(early.order.empty());
  }
  auto node = makeNodeUploadBudget(2 * recordSize);
  replay(*node, journal);
  Publisher publisher(disk, journal, binding);
  auto a = journal.at(1).position, b = journal.at(2).position;
  auto wrong = a;
  ++wrong.recordBytes;
  KJ_REQUIRE(!publisher.upload(*node, wrong).wait(wait) && publisher.order.empty());
  registry.entries.emplace(8, binding.wanted);
  KJ_REQUIRE(!publisher.upload(*node, b).wait(wait));
  registry.unexcludedRequests.insert(8);
  KJ_REQUIRE(!publisher.upload(*node, a).wait(wait));
  KJ_REQUIRE(publisher.order == "PP" && !journal.at(1).exposed && !journal.at(2).exposed);
  registry.unexcludedRequests.clear();
  KJ_REQUIRE(publisher.upload(*node, a).wait(wait));
  KJ_REQUIRE(publisher.order == "PPPEU" && journal.at(1).exposed);
  publisher.delay = true;
  auto publish = publisher.upload(*node, b).eagerlyEvaluate(nullptr);
  wait.poll();
  KJ_REQUIRE(publisher.order == "PPPEUPE" && !publish.poll(wait));
  // The second publisher records exposure and writes 2 to the bucket
  // while the first still waits for its own journal reply.
  Publisher competing(disk, journal, binding);
  KJ_REQUIRE(competing.upload(*node, b).wait(wait));
  KJ_REQUIRE(competing.order == "PEU" && disk.bucket.contains(2));
  publisher.durable.at(0)->fulfill();
  KJ_REQUIRE(!publish.wait(wait) && publisher.order == "PPPEUPE");
  KJ_REQUIRE(bool(node->reserve(root, first, 2 * recordSize)));
}

void retainFacetPrefix(kj::WaitScope& wait) {
  for (bool won : {false, true}) {
    RegistryDisk::Registry registry;
    RegistryDisk binding(registry);
    auto node = makeNodeUploadBudget(2 * recordSize);
    SuffixDisk recovery({facet, first, 2, 2});
    std::map<uint64_t, Receipt> journal;
    {
      JournalDisk owner(recovery, journal);
      owner.holdRegistration = true;
      auto log = makeLog(owner, record(1), facet, 0, limits, node.get());
      auto a = append(log, writePage());
      auto b = append(log, writePage('b'));
      owner.land(0, wait);
      owner.flushes.at(1)->reject(KJ_EXCEPTION(FAILED, "second record missing"));
      KJ_REQUIRE(b.wait(wait) == no && !a.poll(wait) && log.unuploaded(0, 2).empty());
    }
    node->recover(facet, first, 1, recordSize, false);
    Publisher publisher(recovery, journal, binding);
    auto survivor = journal.at(1).position;
    KJ_REQUIRE(!publisher.upload(*node, survivor).wait(wait));
    KJ_REQUIRE(publisher.order == "P" && !journal.at(1).exposed);
    recovery.known = true;
    KJ_REQUIRE(!node->discardSuffix(recovery.expected, recovery).wait(wait));
    KJ_REQUIRE(!recovery.retired && !node->reserve(root, first, 1));
    registry.entries.emplace(8, won ? binding.wanted : RegistryDisk::Binding{4, "child"});
    recovery.liveFacet = binding.live(facet);
    recovery.conflict = registry.entries.at(8) != binding.wanted;
    if (!won) {
      KJ_REQUIRE(!publisher.upload(*node, survivor).wait(wait));
      KJ_REQUIRE(publisher.order == "PP" && !journal.at(1).exposed);
      KJ_REQUIRE(!node->discardSuffix(recovery.expected, recovery).wait(wait));
      // Contradictory evidence must not leave a prefix under the winner.
      recovery.liveFacet = true;
      KJ_REQUIRE(!node->discardSuffix(recovery.expected, recovery).wait(wait));
      recovery.liveFacet = false;
      recovery.expected.first = 1;
    }
    KJ_REQUIRE(!node->discardSuffix(recovery.expected, recovery).wait(wait));
    KJ_REQUIRE(recovery.retired == recovery.expected && !node->reserve(root, first, 1));
    // Reopen from the durable intents, with no old owner or request vector.
    node = makeNodeUploadBudget(2 * recordSize);
    replay(*node, journal);
    KJ_REQUIRE(!node->reserve(root, first, 1));
    recovery.valid = true;
    KJ_REQUIRE(node->discardSuffix(*recovery.retired, recovery).wait(wait));
    KJ_REQUIRE(!node->discardSuffix(*recovery.retired, recovery).wait(wait));
    KJ_REQUIRE(recovery.local.contains(1) == won && !node->reserve(facet, first, 1));
    {
      auto available = node->reserve(root, first, won ? recordSize : 2 * recordSize);
      KJ_REQUIRE(bool(available) && !node->reserve(root, first, 1));
    }
    if (won) {
      publisher.order.clear();
      publisher.loseReply = true;
      auto lost = kj::runCatchingExceptions([&]() { (void)publisher.upload(*node, survivor).wait(wait); });
      KJ_REQUIRE(lost != nullptr && publisher.order == "PE" && journal.at(1).exposed);
      invalid([&]() {
        node->recover(facet, first, 1, recordSize, false, RecoveryExposure::NEVER_EXPOSED);
      });
      publisher.delay = true;
      auto retry = publisher.upload(*node, survivor).eagerlyEvaluate(nullptr);
      wait.poll();
      KJ_REQUIRE(publisher.order == "PEPE" && !retry.poll(wait) && recovery.bucket.empty());
      publisher.durable.at(0)->fulfill();
      KJ_REQUIRE(retry.wait(wait) && publisher.order == "PEPEU" && recovery.bucket.contains(1));
    }
    KJ_REQUIRE(bool(node->reserve(root, first, 2 * recordSize)));
  }
}

void suffixAfterConflict(kj::WaitScope& wait) {
  RegistryDisk::Registry registry;
  RegistryDisk disk(registry);
  auto node = makeNodeUploadBudget(recordSize);
  {
    auto log = makeLog(disk, record(1), facet, 0, limits, node.get());
    disk.loseAnswer = true;
    auto a = append(log, writePage(), 5000);
    registry.entries.emplace(facet.number, RegistryDisk::Binding{4, "child"});
    disk.land(0, wait);
    KJ_REQUIRE(!a.poll(wait) && log.unuploaded(0, 1).empty());
    disk.advance(1010);
    wait.poll();
    auto error = kj::runCatchingExceptions([&]() { (void)a.wait(wait); });
    KJ_REQUIRE(error != nullptr && disk.local.size() == 1 && disk.sent.empty());
    KJ_REQUIRE(!node->reserve(root, first, 1));
  }
  UnpublishedSuffix suffix{facet, first, 1, 1};
  SuffixDisk recovery(suffix);
  recovery.local.insert(1);
  KJ_REQUIRE(!node->discardSuffix(suffix, recovery).wait(wait));
  recovery.known = true;
  KJ_REQUIRE(!node->discardSuffix(suffix, recovery).wait(wait));
  KJ_REQUIRE(!recovery.retired && !node->reserve(root, first, 1));
  recovery.conflict = registry.entries.at(facet.number) != disk.wanted;
  recovery.valid = true;
  KJ_REQUIRE(node->discardSuffix(suffix, recovery).wait(wait));
  KJ_REQUIRE(recovery.local.empty() && !node->reserve(facet, first, 1));
  auto other = node->reserve(root, first, recordSize);
  KJ_REQUIRE(bool(other) && !node->reserve(root, first, 1));
  other.reset();
  // A change of term does not transfer the winner's number to the loser.
  const RegistryDisk::Binding winner{4, "child"};
  RegistryDisk fresh(registry);
  Database replacement{facet.object, registry.entries.rbegin()->first + 1};
  auto log = makeLog(fresh, record(1, nextTerm), replacement, 0, limits, node.get());
  auto reply = append(log, writePage('z'));
  fresh.land(0, wait);
  KJ_REQUIRE(reply.wait(wait) == yes && fresh.live(replacement));
  KJ_REQUIRE(registry.entries.at(facet.number) == winner && !fresh.live(facet));
  KJ_REQUIRE(fresh.local.at(0).number == 1 && fresh.local.at(0).preChecksum == 0);
}

void deletedAfterTakeover(kj::WaitScope& wait) {
  RegistryDisk::Registry registry;
  RegistryDisk old(registry);
  registry.entries.emplace(facet.number, old.wanted);
  auto node = makeNodeUploadBudget(recordSize);
  {
    auto log = makeLog(old, record(2), facet, 0, limits, node.get(), old.live(facet));
    auto a = append(log, writePage());
    old.land(0, wait);
    ack(log, "p", 1, facet);
    log.uploaded(file(facet, first, 1));
    KJ_REQUIRE(a.wait(wait) == yes && old.notices.at("p").back() == 1);
    auto b = append(log, writePage('b'));
    old.flushes.at(1)->reject(KJ_EXCEPTION(FAILED, "missing tail"));
    KJ_REQUIRE(b.wait(wait) == no && old.sent.at("p").size() == 1);
    old.lease = false;
  }
  auto check = node->interrupted(facet, first, 2);
  KJ_REQUIRE(bool(check));
  SuffixDisk disk({facet, first, 2, 2});
  disk.known = disk.valid = true;
  disk.local.insert(1);
  // A successor requests deletion. Neither the request, a negative
  // lookup nor loss of files in a sweep proves permanent deletion.
  registry.unexcludedRequests.insert(8);
  KJ_REQUIRE(!node->discardSuffix(disk.expected, disk).wait(wait));
  disk.local.clear();
  KJ_REQUIRE(!node->discardSuffix(disk.expected, disk).wait(wait));
  disk.alreadyCovered = old.notices.at("p").back() == 1;
  Database replacement{facet.object, 9};
  disk.permanentMark = FacetKey{replacement, true};
  KJ_REQUIRE(!node->discardSuffix(disk.expected, disk).wait(wait));
  disk.permanentMark = FacetKey{facet, false};
  KJ_REQUIRE(!node->discardSuffix(disk.expected, disk).wait(wait));
  registry.deleted.insert(8);
  registry.entries.emplace(9, old.wanted);
  disk.permanentMark = FacetKey{facet, registry.deleted.contains(8)};
  disk.alreadyCovered = false;
  KJ_REQUIRE(!node->discardSuffix(disk.expected, disk).wait(wait));
  KJ_REQUIRE(!disk.retired && !node->reserve(root, nextTerm, 1));
  // A permanent mark alone cannot cover a disputed prefix.
  auto disputed = makeNodeUploadBudget(2 * recordSize);
  disputed->recover(facet, first, 1, recordSize, true);
  disputed->recover(facet, first, 2, recordSize, false, RecoveryExposure::NEVER_EXPOSED);
  KJ_REQUIRE(!disputed->discardSuffix(disk.expected, disk).wait(wait));
  KJ_REQUIRE(!disk.retired && !disputed->reserve(root, first, 1));
  disk.alreadyCovered = true;
  Recovery probe(check);
  probe.quiet = true;
  auto retire = node->reconcile(check, probe, disk).eagerlyEvaluate(nullptr);
  wait.poll();
  probe.reads.at(0)->fulfill();
  retire.wait(wait);
  KJ_REQUIRE(disk.retired == disk.expected && !node->reserve(facet, first, 1));
  KJ_REQUIRE(!node->discardSuffix(disk.expected, disk).wait(wait));
  KJ_REQUIRE(!old.live(facet) && old.live(replacement));
  auto free = node->reserve(replacement, nextTerm, recordSize);
  KJ_REQUIRE(bool(free) && !node->reserve(root, nextTerm, 1));
}

void coveredByPartner(kj::WaitScope& wait) {
  auto node = makeNodeUploadBudget(2 * recordSize);
  SuffixDisk recovery({facet, first, 2, 2});
  RegistryDisk::Registry registry;
  RegistryDisk old(registry);
  registry.entries.emplace(8, old.wanted);
  {
    auto log = makeLog(old, record(2), facet, 0, limits, node.get(), old.live(facet));
    auto a = append(log, writePage());
    old.land(0, wait);
    ack(log, "p", 1, facet);
    KJ_REQUIRE(a.wait(wait) == yes && old.notices.empty());
    auto b = append(log, writePage('b'));
    old.flushes.at(1)->reject(KJ_EXCEPTION(FAILED, "missing tail"));
    old.lease = false;
    KJ_REQUIRE(b.wait(wait) == no && !node->reserve(root, nextTerm, 1));
  }
  // The partner publishes 1 during takeover. Its accepted position
  // survives cleanup independently of any file or reply to the old owner.
  auto& prefix = old.sent.at("p").at(0);
  recovery.bucket.insert(prefix.number);
  auto accepted = file(prefix.database, prefix.term, prefix.number);
  registry.deleted.insert(8);
  recovery.bucket.clear();
  recovery.permanentMark = FacetKey{facet, registry.deleted.contains(8)};
  recovery.known = recovery.valid = true;
  KJ_REQUIRE(!node->discardSuffix(recovery.expected, recovery).wait(wait));
  KJ_REQUIRE(!recovery.retired && !node->reserve(root, first, 1));
  recovery.alreadyCovered = accepted.database == facet && accepted.file.term == first &&
      accepted.file.end == recovery.expected.first - 1;
  KJ_REQUIRE(node->discardSuffix(recovery.expected, recovery).wait(wait));
  KJ_REQUIRE(recovery.retired == recovery.expected && recovery.bucket.empty());
  KJ_REQUIRE(!node->reserve(facet, first, 1));
  auto free = node->reserve(root, nextTerm, 2 * recordSize);
  node->covered(accepted);
  KJ_REQUIRE(bool(free) && !node->reserve(root, nextTerm, 1));
}

struct Settlement final : DeletionRecovery {
  DeletedStream expected;
  DeletionProof observed;
  struct Decision {
    DeletedStream stream;
    DeletionProof proof;
    bool possiblyExposed;
  };
  const Receipt* evidence = nullptr;
  std::optional<Decision> persisted;
  std::string order;
  bool loseReply = false, delay = false;
  std::vector<Disk::Gate> gates, borrows, lookups;
  bool borrowed = false, holdFenceReply = false, failRead = false, holdProof = false;

  explicit Settlement(DeletedStream expected): expected(expected) {}
  kj::Promise<void> fence(Database db, Term term) override {
    KJ_REQUIRE(db == expected.database && term == expected.term);
    order += 'F';
    if (!borrowed && !holdFenceReply) return kj::READY_NOW;
    auto pair = kj::newPromiseAndFulfiller<void>();
    borrows.push_back(kj::mv(pair.fulfiller));
    return pair.promise.then([this]() { borrowed = holdFenceReply = false; });
  }
  kj::Promise<DeletionProof> prove(DeletedStream stream) override {
    KJ_REQUIRE(stream == expected && order.ends_with('F') && !borrowed);
    order += 'P';
    if (holdProof) {
      auto pair = kj::newPromiseAndFulfiller<void>();
      lookups.push_back(kj::mv(pair.fulfiller));
      co_await pair.promise;
    }
    if (failRead) throw std::runtime_error("mark read failed");
    if (!persisted) co_return DeletionProof(observed);
    KJ_REQUIRE(persisted->stream == stream);
    co_return DeletionProof(persisted->proof);
  }
  kj::Promise<void> persist(DeletedStream stream, DeletionProof proof) override {
    KJ_REQUIRE(stream == expected && order.ends_with("FP"));
    order += 'S';
    if (!persisted) persisted = Decision{stream, std::move(proof), evidence && evidence->exposed};
    if (std::exchange(loseReply, false)) return KJ_EXCEPTION(DISCONNECTED, "lost settlement reply");
    if (!delay) return kj::READY_NOW;
    auto pair = kj::newPromiseAndFulfiller<void>();
    gates.push_back(kj::mv(pair.fulfiller));
    return kj::mv(pair.promise);
  }
};

void admittedDuringDeletion(kj::WaitScope& wait) {
  Database other = root;
  other.object.namespaceId.assign(64, 'c');
  for (bool deleted : {false, true}) {
    auto node = makeNodeUploadBudget(4 * recordSize);
    Disk disk;
    auto log = makeLog(disk, record(1), facet, 0, limits, node.get());
    auto a = append(log, writePage());
    disk.land(0, wait);
    KJ_REQUIRE(a.wait(wait) == yes);
    auto ticket = std::get<Ticket>(log.reserve(recordSize));
    auto rollback = std::get<Ticket>(log.reserve(recordSize));
    Settlement check({facet, first, 2});
    check.borrowed = true;
    check.observed = FacetKey{facet, deleted};
    auto result = node->settleDeleted(facet, first, check).eagerlyEvaluate(nullptr);
    wait.poll();
    KJ_REQUIRE(check.order == "F" && !canAdmit(log, recordSize));
    log.stopConfirming();
    // SQLite committed before the fence. Its callback still owes a WAL
    // record even though the log can no longer issue a positive reply.
    auto b = log.append(std::move(ticket), writePage('b'), 100);
    KJ_REQUIRE(b.wait(wait) == no && disk.flushes.size() == 2 && disk.local.back().number == 2);
    disk.land(1, wait);
    rollback.reset();
    auto spare = node->reserve(other, first, 2 * recordSize);
    KJ_REQUIRE(bool(spare) && !node->reserve(other, first, 1) && !check.persisted);
    check.borrows.back()->fulfill();
    KJ_REQUIRE(result.wait(wait) == deleted && check.persisted.has_value() == deleted);
    KJ_REQUIRE(check.order == (deleted ? "FPS" : "FP"));
    if (deleted) {
      KJ_REQUIRE(check.persisted->stream.through == 2 && !node->reserve(facet, first, 1));
    } else {
      KJ_REQUIRE(log.unuploaded(0, 2).size() == 2 && !node->reserve(other, first, 1));
      log.uploaded(file(facet, first, 2));
      KJ_REQUIRE(log.drained());
    }
    auto restored = node->reserve(other, first, 2 * recordSize);
    KJ_REQUIRE(bool(restored) && !node->reserve(other, first, 1));
  }
}

void prematureFence(kj::WaitScope& wait) {
  for (bool rollback : {false, true}) {
    auto node = makeNodeUploadBudget(2 * recordSize);
    auto ticket = node->reserve(facet, first, recordSize);
    Settlement check({facet, first, 1});
    check.observed = FacetKey{facet, true};
    // The adapter incorrectly returns while the first ticket is still
    // outstanding. Keep admission closed until a complete fence retries.
    KJ_REQUIRE(!node->settleDeleted(facet, first, check).wait(wait));
    KJ_REQUIRE(check.order == "F" && !node->reserve(facet, first, 1));
    if (!rollback) {
      ticket->commit(1);
      ticket->flushed();
    }
    ticket.reset();
    KJ_REQUIRE(node->settleDeleted(facet, first, check).wait(wait) == !rollback);
    KJ_REQUIRE(check.order == (rollback ? "FF" : "FFPS"));
    KJ_REQUIRE(bool(node->reserve(root, nextTerm, 2 * recordSize)));
  }
}

// A log closes after a snapshot answer covered its only commit, whose
// flush is pending or failed. The answer is the proof of publication:
// no never-exposed check, and the bytes return at teardown, or when a
// deletion fence that waits on borrows completes.
void closeAfterCoverage(kj::WaitScope& wait) {
  Database other = root;
  other.object.namespaceId.assign(64, 'c');
  for (bool failed : {false, true}) {
    for (bool fenced : {false, true}) {
      auto node = makeNodeUploadBudget(recordSize);
      Settlement check({facet, first, 1});
      check.borrowed = check.holdProof = true;
      kj::Promise<bool> result = nullptr;
      {
        Disk disk;
        auto log = makeLog(disk, record(1), facet, 0, limits, node.get());
        auto reply = append(log, writePage(), 5000);
        log.uploaded({facet, {File::SNAPSHOT, 1, 1, first}});
        KJ_REQUIRE(!reply.poll(wait) && !node->reserve(other, first, 1));
        if (failed) {
          disk.flushes.at(0)->reject(KJ_EXCEPTION(FAILED, "flush failed"));
          wait.poll();
          KJ_REQUIRE(reply.poll(wait) && reply.wait(wait) == no);
        }
        if (fenced) {
          result = node->settleDeleted(facet, first, check).eagerlyEvaluate(nullptr);
          wait.poll();
          log.stopConfirming();
        }
      }
      KJ_REQUIRE(!node->interrupted(facet, first, 1));
      if (fenced) {
        // The fence still owns a borrow and keeps the charge.
        KJ_REQUIRE(!node->reserve(other, first, 1));
        check.borrows.back()->fulfill();
        wait.poll();
        // No borrower remains. Only the mark lookup is still outstanding.
        KJ_REQUIRE(!result.poll(wait) && check.lookups.size() == 1 && !check.persisted);
      }
      KJ_REQUIRE(bool(node->reserve(other, first, recordSize)));
    }
  }
}

void coverageDuringDeletion(kj::WaitScope& wait) {
  Database other = root;
  other.object.namespaceId.assign(64, 'c');
  enum Outcome { ABSENT, LOOKUP_ERROR, CANCEL_FENCE, LATE_COVERAGE, LOST_PERSIST };
  for (auto outcome : {ABSENT, LOOKUP_ERROR, CANCEL_FENCE, LATE_COVERAGE, LOST_PERSIST}) {
    auto node = makeNodeUploadBudget(2 * recordSize);
    Disk disk;
    auto log = makeLog(disk, record(1), facet, 0, limits, node.get());
    auto a = append(log, writePage());
    auto b = append(log, writePage('b'));
    disk.land(0, wait);
    disk.land(1, wait);
    KJ_REQUIRE(a.wait(wait) == yes && b.wait(wait) == yes);
    auto through = outcome == ABSENT || outcome == LOST_PERSIST ? 2u : 1u;
    KJ_REQUIRE(log.unuploaded(0, through).back().number == through);
    Settlement check({facet, first, 2});
    check.borrowed = check.holdProof = true;
    check.failRead = outcome == LOOKUP_ERROR;
    if (outcome == LOST_PERSIST) {
      check.observed = FacetKey{facet, true};
      check.loseReply = true;
    }
    auto result = node->settleDeleted(facet, first, check).eagerlyEvaluate(nullptr);
    wait.poll();
    log.stopConfirming();
    // The store answers while the fence still owns a borrow. The log
    // removes the covered records and will never report them again.
    log.uploaded(file(facet, first, through));
    KJ_REQUIRE(log.unuploaded(0, 2).size() == 2 - through && !node->reserve(other, first, 1));
    if (outcome == CANCEL_FENCE) {
      result = nullptr;
      KJ_REQUIRE(!node->reserve(other, first, 1));
      result = node->settleDeleted(facet, first, check).eagerlyEvaluate(nullptr);
      wait.poll();
      KJ_REQUIRE(check.borrows.size() == 2 && !node->reserve(other, first, 1));
    }
    check.borrows.back()->fulfill();
    wait.poll();
    // No borrower remains. Only the mark lookup is still outstanding.
    KJ_REQUIRE(!result.poll(wait) && check.lookups.size() == 1 && !check.persisted);
    KJ_REQUIRE(!node->reserve(facet, first, 1));
    auto released = node->reserve(other, first, through * recordSize);
    KJ_REQUIRE(bool(released) && !node->reserve(other, first, 1));
    if (outcome == LATE_COVERAGE) {
      log.uploaded(file(facet, first, 2, 2));
      KJ_REQUIRE(!node->reserve(facet, first, 1) && bool(node->reserve(other, first, recordSize)));
      KJ_REQUIRE(!result.poll(wait) && log.drained());
    }
    check.lookups.back()->fulfill();
    if (outcome == LOST_PERSIST) {
      auto lost = kj::runCatchingExceptions([&]() { (void)result.wait(wait); });
      KJ_REQUIRE(lost != nullptr && check.persisted && !node->reserve(other, first, 1));
      check.holdProof = false;
      check.observed = std::monostate{};
      KJ_REQUIRE(node->settleDeleted(facet, first, check).wait(wait));
      KJ_REQUIRE(!node->reserve(other, first, 1));
      released.reset();
      KJ_REQUIRE(!node->reserve(facet, first, 1) && bool(node->reserve(other, first, 2 * recordSize)));
      continue;
    }
    if (check.failRead) {
      auto error = kj::runCatchingExceptions([&]() { (void)result.wait(wait); });
      KJ_REQUIRE(error != nullptr);
    } else {
      KJ_REQUIRE(!result.wait(wait));
    }
    KJ_REQUIRE(!check.persisted);
    if (outcome == LATE_COVERAGE) {
      KJ_REQUIRE(bool(node->reserve(other, first, recordSize)));
      continue;
    }
    node->covered(file(facet, first, through));
    KJ_REQUIRE(!node->reserve(other, first, 1));
    if (through == 1) {
      log.uploaded(file(facet, first, 2, 2));
      KJ_REQUIRE(bool(node->reserve(other, first, recordSize)));
    }
    KJ_REQUIRE(log.drained());
  }
}

void coveredDuringPersistence(kj::WaitScope& wait) {
  Database other = root;
  other.object.namespaceId.assign(64, 'c');
  enum Arrival { DURING_PERSIST, AFTER_LOSS, DURING_RETRY };
  for (auto arrival : {DURING_PERSIST, AFTER_LOSS, DURING_RETRY}) {
    auto node = makeNodeUploadBudget(2 * recordSize);
    Disk owner;
    {
      auto log = makeLog(owner, record(2), root, 0, limits, node.get());
      auto a = append(log, writePage());
      auto b = append(log, writePage('b'));
      owner.land(0, wait);
      owner.land(1, wait);
      ack(log, "p", 2);
      KJ_REQUIRE(a.wait(wait) == yes && b.wait(wait) == yes);
      log.stopConfirming();
    }
    // The partner published both records before namespace deletion.
    // Delivery of the two independent store receipts was delayed.
    std::map<uint64_t, Commit> bucket;
    std::vector<FileKey> receipts;
    for (const auto& record : owner.sent.at("p")) {
      KJ_REQUIRE(bucket.emplace(record.number, record).second);
      receipts.push_back(file(record.database, record.term, record.number, record.number));
    }
    KJ_REQUIRE(receipts.size() == 2);
    Settlement check({root, first, 2});
    check.observed = NamespaceDeletion{root.object.namespaceId, NamespaceDeletion::MARK};
    check.delay = true;
    auto result = node->settleDeleted(root, first, check).eagerlyEvaluate(nullptr);
    wait.poll();
    KJ_REQUIRE(check.order == "FPS" && !result.poll(wait) && !node->reserve(other, first, 1));
    node->covered(receipts[0]);
    node->covered(receipts[0]);
    KJ_REQUIRE(!node->reserve(root, first, 1));
    auto one = node->reserve(other, first, recordSize);
    KJ_REQUIRE(bool(one) && !node->reserve(other, first, 1));
    if (arrival != DURING_PERSIST) {
      check.gates.front()->reject(KJ_EXCEPTION(DISCONNECTED, "settlement response lost"));
      auto lost = kj::runCatchingExceptions([&]() { (void)result.wait(wait); });
      KJ_REQUIRE(lost != nullptr && !node->reserve(other, first, 1));
    }
    if (arrival == DURING_RETRY) {
      // Hold the repeated fence response. No admission has reopened
      // since the first fence succeeded.
      check.holdFenceReply = true;
      result = node->settleDeleted(root, first, check).eagerlyEvaluate(nullptr);
      wait.poll();
      KJ_REQUIRE(check.order == "FPSF");
    }
    node->covered(receipts[1]);
    KJ_REQUIRE(!node->reserve(root, first, 1));
    auto two = node->reserve(other, first, recordSize);
    KJ_REQUIRE(bool(two) && !node->reserve(other, first, 1));
    check.observed = std::monostate{};
    if (arrival == AFTER_LOSS) {
      result = node->settleDeleted(root, first, check).eagerlyEvaluate(nullptr);
    } else if (arrival == DURING_RETRY) {
      check.borrows.back()->fulfill();
    }
    wait.poll();
    KJ_REQUIRE(!result.poll(wait));
    check.gates.back()->fulfill();
    KJ_REQUIRE(result.wait(wait) && !node->reserve(other, first, 1));
  }
}

void restartCoveredDeletion(kj::WaitScope& wait) {
  Database other = root;
  other.object.namespaceId.assign(64, 'c');
  constexpr auto capacity = 2 * recordSize;
  for (auto through : {2u, 1u, 0u}) {
    for (bool late : {false, true}) {
      SuffixDisk storage({facet, first, 1, 2});
      std::map<uint64_t, Receipt> journal;
      Settlement check({facet, first, 2});
      check.borrowed = check.holdProof = check.loseReply = true;
      // Namespace deletion can overtake an owner with unuploaded work.
      check.observed = NamespaceDeletion{facet.object.namespaceId, NamespaceDeletion::MARK};
      auto available = [&](NodeUploadBudget& budget, unsigned count) {
        KJ_REQUIRE(!budget.reserve(facet, first, 1));
        auto free = count ? budget.reserve(other, first, count * recordSize) : nullptr;
        KJ_REQUIRE(bool(free) == (count != 0) && !budget.reserve(other, first, 1));
      };
      {
        JournalDisk disk(storage, journal);
        disk.budget = makeNodeUploadBudget(capacity);
        auto log = makeLog(disk, record(1), facet);
        auto ticket = std::get<Ticket>(log.reserve(recordSize));
        invalid([&]() { disk.budget->recoverDeletion(check.expected); });
        auto a = log.append(std::move(ticket), writePage(), 100);
        auto b = append(log, writePage('b'));
        invalid([&]() { disk.budget->recoverDeletion(check.expected); });
        disk.land(0, wait);
        disk.land(1, wait);
        KJ_REQUIRE(a.wait(wait) == yes && b.wait(wait) == yes);
        for (auto& entry : log.unuploaded(0, 2)) {
          auto& row = journal.at(entry.number);
          row.confirmed = row.exposed = true;
          if (entry.number <= through) storage.bucket.insert(entry.number);
        }
        KJ_REQUIRE(journal.size() == 2 && storage.bucket.size() == through);
        check.evidence = &journal.at(2);
        auto pending = disk.budget->settleDeleted(facet, first, check).eagerlyEvaluate(nullptr);
        wait.poll();
        log.stopConfirming();
        if (through && !late) log.uploaded(file(facet, first, through));
        available(*disk.budget, 0);
        check.borrows.back()->fulfill();
        wait.poll();
        KJ_REQUIRE(check.order == "FP" && !pending.poll(wait));
        available(*disk.budget, late ? 0 : through);
        if (through && late) log.uploaded(file(facet, first, through));
        available(*disk.budget, through);
        check.lookups.back()->fulfill();
        auto lost = kj::runCatchingExceptions([&]() { (void)pending.wait(wait); });
        KJ_REQUIRE(lost != nullptr && check.persisted && check.persisted->possiblyExposed);
        available(*disk.budget, through);
      }

      // Reconstruct only outstanding debt. A fully covered stream has
      // no charges from which to infer the durable settlement endpoint.
      auto node = makeNodeUploadBudget(capacity);
      for (auto& [n, row] : journal) {
        if (!storage.bucket.contains(n)) {
          const auto& p = row.position;
          node->recover(p.database, p.term, p.number, p.recordBytes, row.confirmed);
        }
      }
      invalid([&]() { node->recoverDeletion({facet, first, 0}); });
      if (through < 2) invalid([&]() { node->recoverDeletion({facet, first, 1}); });
      node->recoverDeletion(check.persisted->stream);
      node->recoverDeletion(check.persisted->stream);
      invalid([&]() { node->recoverDeletion({facet, first, 3}); });
      available(*node, through);
      KJ_REQUIRE(std::holds_alternative<NamespaceDeletion>(check.persisted->proof));
      check.observed = std::monostate{};
      check.holdProof = false;
      check.delay = true;
      auto replayed = node->settleDeleted(facet, first, check).eagerlyEvaluate(nullptr);
      wait.poll();
      KJ_REQUIRE(check.order == "FPSFPS" && !replayed.poll(wait));
      available(*node, through);
      check.gates.back()->fulfill();
      KJ_REQUIRE(replayed.wait(wait) && check.persisted->stream == check.expected);
      node->recoverDeletion(check.persisted->stream);
      KJ_REQUIRE(!node->reserve(facet, first, 1));
      auto all = node->reserve(other, first, capacity);
      node->covered(file(facet, first, 2));
      KJ_REQUIRE(bool(all) && !node->reserve(other, first, 1));
      auto duplicate = node->settleDeleted(facet, first, check);
      KJ_REQUIRE(duplicate.poll(wait) && !duplicate.wait(wait));
    }
  }
}

void exposedThenDeleted(kj::WaitScope& wait, Database db, bool namespaceDeleted) {
  Database other = root;
  other.object.namespaceId.assign(64, 'c');
  RegistryDisk::Registry registry;
  RegistryDisk binding(registry);
  SuffixDisk disk({db, first, 1, 1});
  std::map<uint64_t, Receipt> journal;
  {
    JournalDisk owner(disk, journal);
    owner.loseFlushReply = true;
    auto log = makeLog(owner, record(2), db);
    auto pending = append(log, writePage());
    owner.land(0, wait);
    KJ_REQUIRE(!pending.poll(wait) && owner.sent.empty());
  }
  auto node = makeNodeUploadBudget(recordSize);
  replay(*node, journal);
  registry.entries.emplace(8, binding.wanted);
  Publisher publisher(disk, journal, binding);
  publisher.loseReply = true;
  auto& receipt = journal.at(1);
  auto error = kj::runCatchingExceptions([&]() { (void)publisher.upload(*node, receipt.position).wait(wait); });
  KJ_REQUIRE(error != nullptr && receipt.exposed && publisher.order == "PE");
  if (namespaceDeleted) {
    registry.entries.clear();
    publisher.namespaceDeleted = true;
  } else {
    registry.deleted.insert(db.number);
  }
  // Publication would have the complete WAL. Only the new eligibility
  // check should prevent a second handoff to the publisher.
  KJ_REQUIRE(disk.wal.contains(1) && !publisher.upload(*node, receipt.position).wait(wait));
  KJ_REQUIRE(publisher.order == "PEP" && disk.bucket.empty());
  disk.wal.clear();
  disk.local.clear();
  // Now the adapter can prove permanent loss and verify an empty image.
  // Exposure alone must prevent even starting the discard.
  disk.known = disk.valid = true;
  KJ_REQUIRE(!node->discardSuffix(disk.expected, disk).wait(wait));
  KJ_REQUIRE(disk.order.empty() && !disk.retired);
  Settlement settlement({db, first, 1});
  settlement.observed = FacetKey{Database{db.object, 9}, true};
  KJ_REQUIRE(!node->settleDeleted(db, first, settlement).wait(wait));
  settlement.observed = FacetKey{db, false};
  KJ_REQUIRE(!node->settleDeleted(db, first, settlement).wait(wait));
  KJ_REQUIRE(!settlement.persisted && !node->reserve(other, first, 1));
  if (namespaceDeleted) {
    settlement.observed = NamespaceDeletion{db.object.namespaceId, NamespaceDeletion::MARK};
  } else {
    settlement.observed = FacetKey{db, registry.deleted.contains(db.number)};
  }
  settlement.evidence = &receipt;
  settlement.borrowed = settlement.loseReply = true;
  auto pending = node->settleDeleted(db, first, settlement).eagerlyEvaluate(nullptr);
  wait.poll();
  KJ_REQUIRE(!pending.poll(wait) && settlement.order.ends_with('F') && !settlement.persisted);
  // No upload of this term reached the store. Coverage from another
  // term cannot release the charge, even after the borrow ends.
  node->covered(file(db, nextTerm, 1));
  KJ_REQUIRE(!node->reserve(other, first, 1));
  settlement.borrows.at(0)->fulfill();
  auto lost = kj::runCatchingExceptions([&]() { (void)pending.wait(wait); });
  KJ_REQUIRE(lost != nullptr && settlement.persisted.has_value() && !node->reserve(other, first, 1));
  KJ_REQUIRE(receipt.exposed && !receipt.confirmed && !disk.retired && disk.bucket.empty());
  KJ_REQUIRE(settlement.persisted->stream == settlement.expected && settlement.persisted->possiblyExposed);
  // Restore the debt and resume the durable operation. The sweep did
  // not create a store answer or erase the prior exposure evidence.
  node = makeNodeUploadBudget(recordSize);
  replay(*node, journal);
  settlement.observed = std::monostate{};
  settlement.delay = true;
  auto resumed = node->settleDeleted(db, first, settlement).eagerlyEvaluate(nullptr);
  wait.poll();
  KJ_REQUIRE(!resumed.poll(wait) && !node->reserve(other, first, 1));
  KJ_REQUIRE(!node->settleDeleted(db, first, settlement).wait(wait));
  settlement.gates.at(0)->fulfill();
  KJ_REQUIRE(resumed.wait(wait) && receipt.exposed && !receipt.confirmed &&
      settlement.persisted->possiblyExposed);
  KJ_REQUIRE(!node->reserve(db, first, 1));
  invalid([&]() { node->recover(db, first, 1, recordSize, false); });
  auto free = node->reserve(other, nextTerm, recordSize);
  node->covered(file(db, first, 1));
  KJ_REQUIRE(!node->settleDeleted(db, first, settlement).wait(wait));
  KJ_REQUIRE(bool(free) && !node->reserve(other, nextTerm, 1) && !disk.retired && disk.bucket.empty());
}

void namespaceGone(kj::WaitScope& wait) {
  Database other = root;
  other.object.namespaceId.assign(64, 'c');
  for (auto db : {root, facet}) {
    for (auto proof : {NamespaceDeletion::MARK, NamespaceDeletion::KNOWN_REGISTRATION_ABSENT}) {
      auto node = makeNodeUploadBudget(2 * recordSize);
      auto otherCharge = node->reserve(other, first, recordSize);
      {
        Disk disk;
        auto log = makeLog(disk, record(2), db, 0, limits, node.get());
        auto a = append(log, writePage());
        disk.land(0, wait);
        ack(log, "p", 1, db);
        log.uploaded(file(db, first, 1));
        KJ_REQUIRE(a.wait(wait) == yes);
        auto b = append(log, writePage('b'));
        disk.flushes.at(1)->reject(KJ_EXCEPTION(FAILED, "lost tail"));
        KJ_REQUIRE(b.wait(wait) == no);
      }
      auto late = node->interrupted(db, first, 2);
      KJ_REQUIRE(bool(late));
      // The entire database prefix, registry and facet marks are gone.
      Settlement recovery({db, first, 2});
      KJ_REQUIRE(!node->settleDeleted(db, first, recovery).wait(wait));
      recovery.observed = NamespaceDeletion{other.object.namespaceId, proof};
      KJ_REQUIRE(!node->settleDeleted(db, first, recovery).wait(wait));
      recovery.observed = NamespaceDeletion{db.object.namespaceId, NamespaceDeletion::UNKNOWN};
      KJ_REQUIRE(!node->settleDeleted(db, first, recovery).wait(wait));
      if (!db.number) {
        recovery.observed = FacetKey{db, true};
        KJ_REQUIRE(!node->settleDeleted(db, first, recovery).wait(wait));
      }
      KJ_REQUIRE(!recovery.persisted && !node->reserve(other, first, 1));
      recovery.observed = NamespaceDeletion{db.object.namespaceId, proof};
      KJ_REQUIRE(node->settleDeleted(db, first, recovery).wait(wait));
      KJ_REQUIRE(recovery.persisted.has_value() && !node->interrupted(db, first, 2));
      KJ_REQUIRE(!node->reserve(db, first, 1));
      auto free = node->reserve(other, nextTerm, recordSize);
      KJ_REQUIRE(bool(otherCharge) && bool(free) && !node->reserve(other, first, 1));
      Recovery probe(late);
      probe.quiet = true;
      Retirement stale(probe);
      auto answer = node->reconcile(late, probe, stale).eagerlyEvaluate(nullptr);
      wait.poll();
      probe.reads.at(0)->fulfill();
      answer.wait(wait);
      KJ_REQUIRE(!stale.invalidated && !node->reserve(other, first, 1));
    }
  }
}

void deleteWhileLeased(kj::WaitScope& wait) {
  RegistryDisk::Registry registry;
  RegistryDisk disk(registry);
  registry.entries.emplace(facet.number, disk.wanted);
  disk.holdRegistration = true;
  auto log = makeLog(disk, record(1), facet, 0, limits, nullptr, disk.live(facet));
  auto accepted = append(log, writePage());
  disk.land(0, wait);
  KJ_REQUIRE(accepted.wait(wait) == yes && log.unuploaded(0, 1).empty());
  auto pending = append(log, writePage('b'));
  auto reserved = std::get<Ticket>(log.reserve(recordSize));
  // The deletion coordinator fences only 8. Admission and successful
  // replies stop before it waits for admitted work or issues a request.
  log.stopConfirming();
  KJ_REQUIRE(!reserved->covers(log, recordSize) && !log.drained() && pending.wait(wait) == no);
  disk.land(1, wait);
  disk.registrations.at(0)->fulfill();
  wait.poll();
  KJ_REQUIRE(log.unuploaded(0, 2).size() == 2 && !log.drained());
  log.uploaded(file(facet, first, 2));
  KJ_REQUIRE(!log.drained());
  reserved.reset();
  KJ_REQUIRE(log.drained() && disk.openAndLeased(record(1)));
  registry.unexcludedRequests.insert(8);
  KJ_REQUIRE(!canAdmit(log, 1));
  registry.deleted.insert(8);
  disk.local.clear();
  RegistryDisk fresh(registry);
  Database replacement{facet.object, 9};
  auto next = makeLog(fresh, record(1), replacement);
  auto reply = append(next, writePage('c'));
  fresh.land(0, wait);
  KJ_REQUIRE(reply.wait(wait) == yes && fresh.live(replacement) && !disk.live(facet));
  KJ_REQUIRE(disk.openAndLeased(record(1)) && std::get<Refusal>(log.reserve(recordSize)) ==
      Refusal::TERM_INACTIVE && disk.local.empty());
}

void competingCreate(kj::WaitScope& wait) {
  using Binding = RegistryDisk::Binding;
  for (bool beforeFlush : {false, true}) {
    for (Binding competing : {Binding{3, "child"}, Binding{4, "child"}, Binding{3, "other"}}) {
      RegistryDisk::Registry registry;
      RegistryDisk disk(registry);
      disk.holdRegistration = disk.loseAnswer = true;
      auto log = makeLog(disk, record(1), facet);
      auto reply = append(log, writePage(), 5000);
      if (beforeFlush) registry.entries.emplace(facet.number, competing);
      disk.land(0, wait);
      if (!beforeFlush) registry.entries.emplace(facet.number, competing);
      disk.registrations.at(0)->fulfill();
      wait.poll();
      KJ_REQUIRE(registry.entries.at(facet.number) == competing);
      KJ_REQUIRE(!reply.poll(wait) && log.unuploaded(0, 1).empty());
      disk.advance(1010);
      wait.poll();
      disk.registrations.at(1)->fulfill();
      wait.poll();
      KJ_REQUIRE(registry.entries.at(facet.number) == competing && disk.sent.empty());
      if (competing == disk.wanted) {
        KJ_REQUIRE(reply.wait(wait) == yes && log.unuploaded(0, 1).size() == 1);
      } else {
        auto error = kj::runCatchingExceptions([&]() { (void)reply.wait(wait); });
        KJ_REQUIRE(error != nullptr && !canAdmit(log, 1));
      }
    }
  }

  RegistryDisk::Registry registry;
  RegistryDisk prior(registry);
  prior.loseAnswer = true;
  auto node = makeNodeUploadBudget(2 * recordSize);
  {
    auto old = makeLog(prior, record(1), facet, 0, limits, node.get());
    auto reply = append(old, writePage());
    prior.land(0, wait);
    KJ_REQUIRE(!reply.poll(wait) && old.unuploaded(0, 1).empty());
    KJ_REQUIRE(registry.entries.at(facet.number) == prior.wanted);
  }
  // The first create landed but the process lost its reply. The opener
  // checks the binding and covers the old local record before the new term.
  for (bool marked : {false, true}) {
    auto after = registry;
    Database replacement{facet.object, 9};
    if (marked) {
      after.deleted.insert(facet.number);
      after.entries.emplace(replacement.number, prior.wanted);
    } else {
      after.unexcludedRequests.insert(facet.number);
    }
    RegistryDisk blocked(after);
    blocked.local = prior.local;
    auto error = kj::runCatchingExceptions([&]() { blocked.ensureFacet(facet, first).wait(wait); });
    KJ_REQUIRE(error != nullptr && !blocked.live(facet));
    KJ_REQUIRE(after.entries.at(facet.number) == prior.wanted);
    RegistryDisk stale(after);
    stale.open = stale.live(facet);
    auto retired = makeLog(stale, record(1, nextTerm), facet, 1);
    KJ_REQUIRE(std::get<Refusal>(retired.reserve(recordSize)) == Refusal::TERM_INACTIVE);
    KJ_REQUIRE(stale.local.empty());
    if (marked) {
      RegistryDisk fresh(after);
      auto created = makeLog(fresh, record(1, nextTerm), replacement);
      auto reply = append(created, writePage('x'));
      fresh.land(0, wait);
      KJ_REQUIRE(reply.wait(wait) == yes && fresh.live(replacement));
      KJ_REQUIRE(fresh.local.at(0).number == 1 && fresh.local.at(0).preChecksum == 0);
    }
  }
  RegistryDisk restart(registry);
  restart.local = prior.local;
  restart.ensureFacet(facet, first).wait(wait);
  node->recover(facet, first, 1, recordSize, false);
  node->covered(file(facet, first, 1));
  restart.local.clear();
  restart.recovered = "a";
  restart.holdRegistration = true;
  auto reopened = makeLog(restart, record(1, nextTerm), facet, 1, limits, node.get(), restart.live(facet));
  auto reply = append(reopened, writePage('b'));
  restart.land(0, wait);
  restart.advance(500);
  KJ_REQUIRE(reply.wait(wait) == yes && reopened.unuploaded(0, 1).empty());
  restart.registrations.back()->fulfill();
  wait.poll();
  KJ_REQUIRE(reopened.unuploaded(0, 1).at(0).number == 2 && registry.entries.size() == 1);
}

void registrationProof(kj::WaitScope& wait) {
  // Neither an existing position nor a cached checksum proves a binding.
  for (uint64_t through : {0, 9}) {
    Disk disk;
    disk.holdRegistration = true;
    auto log = makeLog(disk, record(1), facet, through);
    auto a = append(log, writePage());
    auto b = append(log, writePage('b'), 3000);
    disk.land(1, wait);
    disk.land(0, wait);
    KJ_REQUIRE(!a.poll(wait) && !b.poll(wait) && log.unuploaded(0, 2).empty());
    disk.advance(100);
    KJ_REQUIRE(a.wait(wait) == no);
    disk.registrations.at(0)->fulfill();
    KJ_REQUIRE(b.wait(wait) == yes && log.unuploaded(0, 2).size() == 2);
    KJ_REQUIRE(log.pending().count == 0);
  }

  Disk verified;
  verified.holdRegistration = true;
  auto paired = makeLog(verified, record(2), facet, 9, limits, nullptr, true);
  auto write = append(paired, writePage());
  verified.land(0, wait);
  resume(paired, "p", 9, facet);
  ack(paired, "p", 10, facet);
  KJ_REQUIRE(verified.sent.empty() && !write.poll(wait) && paired.unuploaded(0, 1).empty());
  verified.registrations.at(0)->fulfill();
  wait.poll();
  KJ_REQUIRE(verified.sent.at("p").front().number == 10);
  ack(paired, "p", 10, facet);
  KJ_REQUIRE(write.wait(wait) == yes);

  Disk late;
  late.holdRegistration = true;
  auto fenced = makeLog(late, record(1), facet);
  auto reply = append(fenced, writePage());
  late.land(0, wait);
  ++late.membershipEpoch;
  late.registrations.front()->fulfill();
  wait.poll();
  late.advance(100);
  KJ_REQUIRE(reply.wait(wait) == no && fenced.unuploaded(0, 1).empty());
}

void independentFacets(kj::WaitScope& wait) {
  Disk firstDisk, secondDisk;
  auto main = makeLog(firstDisk, record(2));
  auto child = makeLog(secondDisk, record(2), facet);
  auto a = append(main, writePage());
  auto b = append(child, writePage('b'));
  firstDisk.land(0, wait);
  secondDisk.land(0, wait);
  KJ_REQUIRE(firstDisk.registrations.empty() && secondDisk.registrations.size() == 1);
  ack(main, "p", 1);
  ack(child, "p", 1, root);
  KJ_REQUIRE(a.wait(wait) == yes && !b.poll(wait));
  secondDisk.advance(100);
  KJ_REQUIRE(b.wait(wait) == no && main.pending().count == 0 && child.pending().count == 1);
  ack(child, "p", 1, facet);
  KJ_REQUIRE(child.pending().count == 0);
}

// The two streams commute except at the term boundary. Explore every
// reachable prefix state per stream and every outgoing transition (including
// self-loops), then weave both commit orders across the shared boundary.
struct Prefixes {
  int written = 0;
  unsigned flushed = 0;
  std::array<int, 3> held{};
  // The highest coverage the store answered. It can pass the flushed
  // prefix, which it settles only as far as that prefix.
  int bucket = 0;
  int expired = 0;
  // By the partners. Stays, even if one comes back with less.
  int confirmed = 0;
  // A fence lands every flush after the lease ends.
  bool fenced = false;
  auto operator<=>(const Prefixes&) const = default;

  int local() const {
    int n = 0;
    while (flushed & (1u << n)) ++n;
    return n;
  }
  // Coverage settles no position whose write still waits for its answer.
  int settled() const {
    return std::min({bucket, fenced ? bucket : local(), std::max(confirmed, expired)});
  }
  int durable() const {
    auto sorted = held;
    std::sort(sorted.begin(), sorted.end());
    return std::max(confirmed, sorted[1]);
  }
};

struct Event {
  enum Kind { APPEND, FLUSH, ACK, UPLOAD, EXPIRE, RECONNECT, DELIVER, FENCE } kind;
  int n = 0;
  int peer = 0;
};

constexpr std::array<const char*, 3> peers{"p", "q", "r"};

struct Stream {
  kj::WaitScope& wait;
  Database db;
  Disk disk;
  OwnerLog log;
  Prefixes model;
  std::vector<kj::Promise<Confirmation>> replies;
  int answered = 0;
  int confirmed = 0;

  Stream(kj::WaitScope& wait, Database db): wait(wait), db(db), log(makeLog(disk, record(), db)) {
    disk.holdSends = true;
  }

  void step(Event e) {
    auto& m = model;
    auto peer = peers[e.peer];
    switch (e.kind) {
      case Event::APPEND:
        replies.push_back(append(log, writePage('a' + m.written), disk.now + 1));
        ++m.written;
        break;
      case Event::FLUSH:
        disk.land(e.n - 1, wait);
        m.flushed |= 1u << (e.n - 1);
        break;
      case Event::ACK:
        ack(log, peer, e.n, db);
        m.held[e.peer] = std::max(m.held[e.peer], e.n);
        break;
      case Event::UPLOAD:
        // Only a snapshot covers commits past the flushed prefix (§11).
        log.uploaded(e.n > m.local() ? FileKey{db, {File::SNAPSHOT, 1, uint64_t(e.n), first}} :
            file(db, first, e.n));
        m.bucket = std::max(m.bucket, e.n);
        break;
      case Event::EXPIRE:
        disk.advance(disk.now + 1);
        m.expired = m.written;
        wait.poll();
        log.settleUploads();  // the retry timer does so within a second
        break;
      case Event::RECONNECT: {
        auto& sent = disk.sent[peer];
        auto offset = sent.size();
        position(log, peer, e.n, db, first, testShard, true, OwnerLog::ResumeReason::RECONNECTED);
        wait.poll();
        // It can have less than it confirmed if its machine lost its power.
        m.held[e.peer] = std::min(m.held[e.peer], e.n);
        for (int n = std::max(e.n, m.settled()); n < m.local(); ++n) {
          KJ_REQUIRE(offset < sent.size() && same(sent[offset], disk.local[n]));
          ++offset;
        }
        KJ_REQUIRE(offset == sent.size());
        break;
      }
      case Event::DELIVER:
        // Missing completions model lost replies. Complete outstanding
        // sends in reverse order. Coverage cancels obsolete sends.
        for (auto it = disk.sends.rbegin(); it != disk.sends.rend(); ++it) (*it)->fulfill();
        disk.sends.clear();
        break;
      case Event::FENCE: {
        disk.lease = false;
        confirmed = m.durable();
        m.fenced = true;
        bool registered = db.number == 0 || m.local() > 0;
        for (int n = 0; n < m.written; ++n) {
          if (m.flushed & (1u << n)) continue;
          disk.land(n, wait);
          if (registered) m.flushed |= 1u << n;
        }
        for (auto name : peers) {
          ack(log, name, m.local(), db);
          resume(log, name, 0, db);
        }
        log.uploaded(file(db, first, m.local()));
        break;
      }
    }
    wait.poll();
    if (!m.fenced) m.confirmed = m.durable();
    auto covered = m.fenced ? confirmed : m.durable();
    auto released = std::max(covered, m.settled());
    auto done = std::max(released, m.expired);
    for (int n = answered; n < m.written; ++n) {
      KJ_REQUIRE(replies[n].poll(wait) == (n < done));
      if (n < done) { KJ_REQUIRE(replies[n].wait(wait) == (n < covered ? yes : no)); }
    }
    answered = done;
    KJ_REQUIRE(log.pending().count == m.written - released);
    KJ_REQUIRE(log.pending().bytes == recordSize * (m.written - released));
    auto tail = log.unuploaded(0, 3);
    auto bucket = std::min(m.settled(), m.local());
    KJ_REQUIRE(tail.size() == m.local() - bucket);
    for (size_t i = 0; i < tail.size(); ++i) KJ_REQUIRE(same(tail[i], disk.local[bucket + i]));
    for (auto& [name, sent] : disk.sent) {
      for (auto& commit : sent) {
        KJ_REQUIRE(commit.number <= m.local() && same(commit, disk.local.at(commit.number - 1)));
      }
    }
  }
};

void explore(kj::WaitScope& wait, Database db) {
  using Path = std::vector<Event>;
  std::deque<Path> paths(1);
  std::set<Prefixes> seen{{}};
  while (!paths.empty()) {
    auto path = std::move(paths.front());
    paths.pop_front();
    auto visit = [&](Event e) {
      Stream stream(wait, db);
      for (auto previous : path) stream.step(previous);
      stream.step(e);
      // Before merging equivalent durable prefixes, reconnect again
      // with outstanding sends and once more after those sends finish.
      if (e.kind == Event::RECONNECT) {
        stream.step(e);
        stream.step({Event::DELIVER});
        stream.step(e);
      }
      auto state = stream.model;
      if (e.kind != Event::FENCE && seen.insert(state).second) {
        paths.push_back(path);
        paths.back().push_back(e);
      }
      return state;
    };
    auto m = visit({Event::DELIVER});
    visit({Event::FENCE});
    if (m.written < 3) visit({Event::APPEND});
    if (m.expired < m.written) visit({Event::EXPIRE});
    for (int n = 1; n <= m.written; ++n) {
      if (!(m.flushed & (1u << (n - 1)))) visit({Event::FLUSH, n});
    }
    for (int i = 0; i < 3; ++i) {
      for (int n = 0; n <= m.local(); ++n) visit({Event::RECONNECT, n, i});
      for (int n = 1; n <= m.local(); ++n) visit({Event::ACK, n, i});
    }
    for (int n = 1; n <= m.written; ++n) visit({Event::UPLOAD, n});
  }
  // For each written count and flush mask, each of the three partners
  // can hold any prefix up to the contiguous local one, and the bucket
  // any written prefix. A partner that comes back with less adds the
  // states in which more is confirmed than the partners hold now. What the
  // bucket covers confirms nothing, so the two vary independently.
  KJ_REQUIRE(seen.size() == 4537, seen.size());
}

void admissionDuringDrain(kj::WaitScope& wait) {
  for (bool fail : {false, true}) {
    Disk disk;
    auto log = makeLog(disk, record(2));
    auto ticket = std::get<Ticket>(log.reserve(recordSize));
    log.stopConfirming();
    KJ_REQUIRE(!log.drained() && !ticket->covers(log, recordSize));
    // SQLite committed under the reservation before the fence. Its
    // callback arrives after the fence but still owes the local record.
    auto reply = log.append(std::move(ticket), writePage(), 100);
    KJ_REQUIRE(reply.wait(wait) == no && !log.drained() && disk.local.size() == 1);
    if (fail) {
      disk.flushes.front()->reject(KJ_EXCEPTION(FAILED, "disk error during drain"));
      wait.poll();
      auto error = kj::runCatchingExceptions([&]() { (void)log.unuploaded(0, 1); });
      KJ_REQUIRE(error != nullptr && !log.drained());
    } else {
      disk.land(0, wait);
      KJ_REQUIRE(log.unuploaded(0, 1).size() == 1);
      log.uploaded(file(root, first, 1));
      KJ_REQUIRE(log.drained());
    }
    KJ_REQUIRE(disk.sent.empty());
  }
}

void transportOrders(kj::WaitScope& wait) {
  // Retain whole histories here. Delivery, refusal and reconnect can
  // leave the same durable prefix but different operations in flight.
  std::string events = "ADFRU";
  unsigned schedules = 0;
  do {
    for (const auto& db : {root, facet}) {
      Disk disk;
      disk.holdSends = true;
      auto log = makeLog(disk, record(2), db);
      auto a = append(log, writePage());
      auto b = append(log, writePage('b'));
      auto c = append(log, writePage('c'));
      for (int i = 0; i < 3; ++i) disk.land(i, wait);
      bool acknowledged = false;
      for (auto event : events) {
        switch (event) {
          case 'A': ack(log, "p", 2, db); acknowledged = true; break;
          case 'D':
            for (auto& send : disk.sends) if (send->isWaiting()) send->fulfill();
            disk.sends.clear();
            break;
          case 'F': resume(log, "p", 0, db); break;
          case 'R':
            position(log, "p", 0, db, first, testShard, true, OwnerLog::ResumeReason::RECONNECTED);
            break;
          case 'U': log.uploaded(file(db, first, 1)); break;
        }
        wait.poll();
        KJ_REQUIRE(a.poll(wait) == acknowledged && b.poll(wait) == acknowledged && !c.poll(wait));
        KJ_REQUIRE(log.pending().count == (acknowledged ? 1 : 3));
        for (const auto& record : disk.sent.at("p")) {
          KJ_REQUIRE(same(record, disk.local.at(record.number - 1)));
        }
      }
      ack(log, "p", 3, db);
      KJ_REQUIRE(a.wait(wait) == yes && b.wait(wait) == yes && c.wait(wait) == yes);
      ++schedules;
    }
  } while (std::next_permutation(events.begin(), events.end()));
  KJ_REQUIRE(schedules == 240);
}

void termChanges(kj::WaitScope& wait) {
  std::string order = "AAABBBT";
  int schedules = 0;
  do {
    std::array<Database, 2> db{root, facet};
    std::array<Disk, 2> old, fresh;
    std::array<std::unique_ptr<OwnerLog>, 2> logs, prior;
    std::array<std::vector<kj::Promise<Confirmation>>, 2> replies;
    std::array<unsigned, 2> count{};
    auto term = first;
    for (int i = 0; i < 2; ++i) {
      old[i].holdSends = true;
      logs[i].reset(new OwnerLog(makeLog(old[i], record(), db[i])));
    }
    for (char event : order) {
      if (event == 'T') {
        // Fence the whole shard before draining either database. A
        // deciding old acknowledgement can arrive between the uploads.
        for (auto& log : logs) log->stopConfirming();
        for (int i = 0; i < 2; ++i) {
          if (count[i]) logs[i]->uploaded(file(db[i], first, count[i]));
          if (!i && count[1]) ack(*logs[1], "q", count[1], facet, first);
          for (auto& reply : replies[i]) KJ_REQUIRE(reply.wait(wait) == no);
          KJ_REQUIRE(logs[i]->drained());
        }
        term = nextTerm;
        for (int i = 0; i < 2; ++i) {
          replies[i].clear();
          old[i].open = false;
          prior[i] = std::move(logs[i]);
          if (count[i]) fresh[i].recovered = std::string(1, 'a' + count[i] - 1);
          logs[i].reset(new OwnerLog(makeLog(fresh[i], record(4, term), db[i], count[i])));
        }
        continue;
      }

      int i = event - 'A';
      auto& log = *logs[i];
      auto& disk = term == first ? old[i] : fresh[i];
      replies[i].push_back(append(log, writePage('a' + count[i])));
      disk.land(disk.local.size() - 1, wait);
      auto n = ++count[i];
      const auto& c = disk.local.back();
      KJ_REQUIRE(c.number == n && c.term == term && c.database == db[i]);
      KJ_REQUIRE(c.preChecksum == (n == 1 ? 0 : checksum(std::string(1, 'a' + n - 2))));
      ack(log, "p", n, db[i], term);
      ack(log, "p", n, db[i], term);
      ack(log, "q", n, db[1 - i], term);
      if (term == nextTerm) {
        ack(log, "q", n, db[i], first);
        log.uploaded(file(db[i], first, n));
        resume(log, "q", 0, db[i]);
        for (auto& gate : old[i].sends) gate->fulfill();
        old[i].sends.clear();
        ack(*prior[i], "q", n, db[i], first);
      }
      for (auto& stream : replies) {
        for (auto& reply : stream) KJ_REQUIRE(!reply.poll(wait));
      }
    }
    for (int i = 0; i < 2; ++i) {
      ack(*logs[i], "r", count[i], db[i], nextTerm);
      for (auto& reply : replies[i]) KJ_REQUIRE(reply.wait(wait) == yes);
    }
    ++schedules;
  } while (std::next_permutation(order.begin(), order.end()));
  KJ_REQUIRE(schedules == 140);
}

// The caller's timeout leaves the writer history untouched. A later
// partner answer still settles the shrink before any drain or upload.
void inspectLateConfirmation(kj::WaitScope& wait) {
  Disk disk;
  disk.readSize = 4096;
  disk.recovered = "abc";
  ltx::Sidecar cache{4096, {}};
  for (uint32_t n = 1; n <= 3; ++n)
    cache.checksums.push_back(sums.pageChecksum(n, std::string(4096, disk.recovered[n - 1])));
  auto before = sums.databaseChecksum(4096, cache.checksums);
  OwnerLog log(root, record(2), {1, before, 4096, 3}, std::move(cache), limits, disk, sums, *disk.budget);
  SizeHistory history({root, first, 2, 1, 4096, 3});
  SizeHistory::Change shrink(history, 4096, 1);
  shrink.commit();
  CommitFrames frames{123, 4096, std::string(24, '\0') + std::string(4096, 'x')};
  put32(frames.frames.data(), 1);
  put32(frames.frames.data() + 4, 1);
  auto reply = append(log, std::move(frames), 50);
  disk.land(0, wait);
  disk.advance(50);
  KJ_REQUIRE(reply.wait(wait) == no && log.pending().count == 1);
  auto sample = [&] {
    DataAccounting snapshot;
    snapshot.add(history, 1024, log);
    return snapshot.pending(record(2).shard, first);
  };
  auto pending = sample();
  KJ_REQUIRE(pending.databases == 1 && pending.heldBytes == 8192);
  // An unrelated ledger cannot bind or replace a live observer. Once
  // detached, it must never be called by the original log's late vote.
  bool called = false;
  auto observe = [&](uint64_t) { called = true; };
  KJ_REQUIRE(kj::runCatchingExceptions([&] { (void)log.observeConfirmed(facet, first, observe); }) != kj::none);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { (void)log.observeConfirmed(root, nextTerm, observe); }) != kj::none);
  auto watch = log.observeConfirmed(root, first, observe);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { (void)log.observeConfirmed(root, first, observe); }) != kj::none);
  watch.reset();
  ack(log, "p", 2);
  auto settled = sample();
  KJ_REQUIRE(!called && !log.pending().count && !settled.databases && !settled.heldBytes &&
      history.writesPending() && log.unuploaded(0, 1).size() == 1, "late answer must settle the sample");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { log.confirmedThrough(facet, first); }) != kj::none);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { log.confirmedThrough(root, nextTerm); }) != kj::none);
}

void limitsAndTimeouts(kj::WaitScope& wait) {
  for (auto bound : {PendingLimits{2 * recordSize, 10, 1000}, PendingLimits{10 * recordSize, 2, 1000}}) {
    Disk disk;
    auto log = makeLog(disk, record(2), root, 0, bound);
    KJ_REQUIRE(canAdmit(log, recordSize) && !canAdmit(log, UINT64_MAX));
    auto a = append(log, writePage(), 50);
    KJ_REQUIRE(canAdmit(log, recordSize) && !canAdmit(log, UINT64_MAX));
    if (bound.bytes == 2 * recordSize) {
      KJ_REQUIRE(canAdmit(log, recordSize - 1) && !canAdmit(log, recordSize + 1));
    }
    auto b = append(log, writePage('b'), 80);
    auto reason = bound.count == 2 ? Refusal::PENDING_COUNT : Refusal::PENDING_BYTES;
    KJ_REQUIRE(!canAdmit(log, recordSize));
    KJ_REQUIRE(std::get<Refusal>(log.reserve(1)) == reason);
    KJ_REQUIRE(log.pending().count == 2 && log.pending().bytes == 2 * recordSize);
    disk.land(0, wait);
    disk.land(1, wait);
    disk.advance(50);
    KJ_REQUIRE(a.wait(wait) == no && !canAdmit(log, recordSize));
    ack(log, "p", 1);
    KJ_REQUIRE(canAdmit(log, recordSize) && !b.poll(wait));
    // The deadline wins even if the timer callback has not run yet.
    disk.now = 80;
    ack(log, "p", 2);
    KJ_REQUIRE(b.wait(wait) == no && log.pending().count == 0);
  }

  Disk disk;
  auto log = makeLog(disk, record(2), root, 0, {10 * recordSize, 10, 10});
  auto a = append(log, writePage());
  disk.land(0, wait);
  disk.advance(19);
  KJ_REQUIRE(canAdmit(log, recordSize) && log.pending().oldestAgeMs == 9);
  disk.advance(20);
  KJ_REQUIRE(!canAdmit(log, recordSize) && log.pending().oldestAgeMs == 10);
  disk.advance(21);
  KJ_REQUIRE(!canAdmit(log, recordSize));
  disk.admitting = false;
  log.uploaded(file(root, first, 1));
  disk.admitting = true;
  KJ_REQUIRE(a.wait(wait) == yes && canAdmit(log, recordSize) && log.pending().oldestAgeMs == 0);
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  coveredDuringPersistence(wait);
  restartCoveredDeletion(wait);
  admittedDuringDeletion(wait);
  prematureFence(wait);
  coverageDuringDeletion(wait);
  closeAfterCoverage(wait);
  localPrefix(wait, root, false);
  localPrefix(wait, facet, false);
  localPrefix(wait, facet, true);
  coverageExpiresBetweenReplies(wait);
  facetMismatch(wait);
  registrationStoreErrors(wait);
  unresolvedDeletion(wait);
  snapshotPastFlush(wait);
  retainedPastFlush(wait);
  drainAfterCoverage(wait);
  snapshotBeforeFlushes(wait);
  failedFlushUnderSnapshot(wait);
  capacityAfterDrop(wait);
  noticeFailure(wait);
  retryPressure(wait);
  reconnectAndRefuse(wait);
  cancelCovered(wait);
  nodeBudget(wait);
  nodeRecovery();
  uploadPages(wait);
  snapshotBeforeFirstLog(wait);
  refusalAndProof(wait);
  facetRegistration(wait);
  registrationProof(wait);
  coveredByPartner(wait);
  exposedThenDeleted(wait, facet, false);
  exposedThenDeleted(wait, facet, true);
  exposedThenDeleted(wait, root, true);
  namespaceGone(wait);
  deletedAfterTakeover(wait);
  deleteWhileLeased(wait);
  competingCreate(wait);
  independentFacets(wait);
  reservations(wait);
  exchangedImages(wait);
  recoverAndValidate(wait);
  lockPageRecovery(wait);
  recoverAlarm(wait);
  concurrentCapacity();
  exactAllowance(wait);
  interruptedFlush(wait);
  staleAbsence(wait);
  drain(wait);
  uploadIsNoAnswer(wait);
  answeredByBucket(wait);
  lastLeaseCheck(wait);
  leaseInDoubt(wait);
  laggingPartner(wait);
  cumulativeAfterReplay(wait);
  remainingPartner(wait);
  slowRetry(wait);
  retryAndFence(wait);
  confirmationWhileChecking(wait);
  coveredWhileChecking(wait);
  locateBoundary(wait);
  inspectedConflict(wait);
  retainFacetPrefix(wait);
  recoveredPublication(wait);
  retryVerification(wait);
  neverDiscardExposed(wait);
  suffixAfterHole(wait);
  restartSuffix(wait);
  incompleteProof(wait);
  suffixAfterConflict(wait);
  framesAndRecovery(wait);
  confirmations(wait);
  largerTerms(wait);
  lostReplies(wait);
  uploadDuringSend(wait);
  uploadAnswerAfterPause(wait);
  inspectLateConfirmation(wait);
  limitsAndTimeouts(wait);
  admissionDuringDrain(wait);
  transportOrders(wait);
  termChanges(wait);
  explore(wait, root);
  explore(wait, facet);
}
