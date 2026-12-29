#include "ox-file-peer.h"
#include "facet-marker.h"
#include "partner-disk.h"

#include <filesystem>
#include <sys/wait.h>
#include <unistd.h>

namespace {
using namespace coworkerd::data;
const Shard shard{std::string(64, 'a'), 3};
const Database db{{shard.namespaceId, std::string(64, 'b')}, 7};
const Term term{9};
constexpr uint64_t bit = uint64_t{1} << 63;

template <typename F>
void reject(F run) {
  try {
    run();
  } catch (...) {
    return;
  }
  KJ_FAIL_REQUIRE("accepted invalid partner evidence");
}

PartnerPosition at(uint64_t n, Database database = db, Term epoch = term) {
  return {std::move(database), shard.number, epoch, n};
}

Commit record(uint64_t n, Database database = db, Term epoch = term) {
  return {std::move(database), shard.number, epoch, n, n == 1 ? 0 : bit + n - 1, bit + n,
      {123, 4096, std::string(4120, char(n))}};
}

kj::Path find(const kj::Directory& dir, std::string_view suffix) {
  for (auto& item: dir.listNames()) {
    if (std::string_view(item.begin(), item.size()).ends_with(suffix)) return kj::Path::parse(item);
  }
  KJ_FAIL_REQUIRE("missing partner evidence");
}

std::string get(const kj::ReadableDirectory& dir, const kj::Path& path) {
  auto bytes = dir.openFile(path)->readAllBytes();
  return {reinterpret_cast<const char*>(bytes.begin()), bytes.size()};
}

void put(const kj::Directory& dir, const kj::Path& path, std::string_view text) {
  auto change = dir.replaceFile(path, kj::WriteMode::CREATE | kj::WriteMode::MODIFY);
  change->get().writeAll(kj::arrayPtr(text.data(), text.size()).asBytes());
  change->get().sync();
  change->commit();
  dir.sync();
}

void retries(const kj::Directory& dir) {
  PartnerFiles files(dir);
  files.append(record(1), true, 15);
  files.append(record(2), false, 13);
  KJ_REQUIRE(files.lookup(at(1))->firstReceiptMs == 13);
  files.append(record(2), true, 21);
  auto proof = files.lookup(at(0));
  KJ_REQUIRE(proof->uploadedThrough == 1 && proof->uploadedChecksum == bit + 1 &&
      proof->uploadedPageSize == 4096 && !proof->notifiedThrough);
  auto one = files.trim(at(1), true, 32);
  auto next = files.trim(at(2), true, 28);
  KJ_REQUIRE(one.lastNoticeMs == 32 && next.lastNoticeMs == 32 && next.notifiedThrough == 2);
  auto other = record(3);
  other.postChecksum = 42;
  reject([&] { files.append(other, false, 31); });
  auto outside = record(1);
  outside.term = uint64_t{UINT32_MAX} + 1;
  reject([&] { files.append(outside, false, 31); });
  reject([&] { files.trim(at(0), true, 31); });
  files.append(record(3), false, 33);
  files.reload();
  files.append(record(4), false, 40);
  KJ_REQUIRE(!files.lookup(at(4))->firstReceiptMs);
  files.append(record(5), false, 41);
  files.closeAdmission();
  files.reload();
  KJ_REQUIRE(files.admissionClosed() && files.read(at(5)).number == 5);
  auto advanced = files.trim(at(UINT64_MAX), true, 42);
  KJ_REQUIRE(advanced.durable.through == UINT64_MAX && !advanced.firstRetained);
  files.reload();
  KJ_REQUIRE(files.lookup(at(0))->notifiedThrough == UINT64_MAX);
}

template <typename Run>
void separate(Run work) {
  pid_t pid;
  KJ_SYSCALL(pid = fork());
  if (!pid) {
    try {
      work();
      _exit(1);  // Each case must exit with the journal still open.
    } catch (...) {
      _exit(2);
    }
  }
  int status = 0;
  KJ_SYSCALL(waitpid(pid, &status, 0));
  KJ_REQUIRE(WIFEXITED(status) && WEXITSTATUS(status) == 0, "partner child failed");
}

void deletedFacet(const kj::Directory& dir) {
  separate([&] {
    PartnerFiles files(dir);
    reject([&] { files.closeDeleted(at(1, {db.object, 0})); });
    reject([&] { files.settleDeleted(at(5)); });
    files.append(record(3), true, 10);
    files.append(record(4), false, 12);
    files.closeDeleted(at(5));
    _exit(0);  // The durable closure may have lost its reply.
  });
  PartnerFiles files(dir);
  auto head = find(dir, ".head");
  auto closed = get(dir, head);
  auto three = find(dir, ".3.record");
  auto four = find(dir, ".4.record");
  auto bytes = get(dir, four);
  files.closeDeleted(at(4));
  KJ_REQUIRE(get(dir, head) == closed);
  auto row = files.lookup(at(0));
  KJ_REQUIRE(row.has_value() && row->closedThrough == 5 && !row->settledThrough &&
      row->durable.through == 4 && row->firstRetained == 3 && row->lastRetained == 4 &&
      files.read(at(4)).postChecksum == bit + 4);
  reject([&] { files.append(record(5), false, 13); });
  reject([&] { files.append(record(3), true, 14); });
  reject([&] { files.trim(at(4), true, 15); });
  reject([&] { files.settleDeleted(at(4)); });
  KJ_REQUIRE(dir.exists(three) && dir.exists(four));

  // An unindexed successor cannot have been admitted past the closure.
  auto extra = four.toString();
  auto stem = extra.slice(0, extra.size() - kj::StringPtr("4.record").size());
  auto path = kj::Path::parse(kj::str(stem, "5.record"));
  journal::install(dir, path, record(5), false, true);
  reject([&] { files.reload(); });
  dir.remove(path);
  files.reload();
  files.fence(shard, term);
  reject([&] { files.uploadedFor(shard, term, "", 1); });
  files.settleDeleted(at(5));
  KJ_REQUIRE(!dir.exists(three) && !dir.exists(four));
  auto settled = get(dir, head);
  auto damaged = settled;
  damaged.back() ^= 1;
  put(dir, head, damaged);
  put(dir, four, bytes);
  reject([&] { files.reload(); });
  KJ_REQUIRE(dir.exists(four));

  // Crash after persisting settlement but before unlinking the last file.
  put(dir, head, settled);
  files.reload();
  files.settleDeleted(at(5));
  row = files.lookup(at(0));
  KJ_REQUIRE(!dir.exists(four) && row.has_value() && row->closedThrough == 5 && row->settledThrough == 5 &&
      row->durable.through == 4 && row->uploadedThrough == 2 && !row->notifiedThrough &&
      row->uploadedChecksum == bit + 2 && !row->firstRetained && !row->lastRetained &&
      files.uploadedFor(shard, term, "", 1).databases == std::vector{db});
  reject([&] { files.read(at(4)); });
  files.closeDeleted(at(6));
  files.reload();
  reject([&] { files.uploadedFor(shard, term, "", 1); });
  files.settleDeleted(at(6));
  KJ_REQUIRE(files.lookup(at(0))->settledThrough == 6);

  // Empty is still a decision. A pending row outside the first page
  // must block that page, even without a single retained frame.
  Database empty{db.object, 8};
  files.closeDeleted(at(0, empty));
  files.reload();
  reject([&] { files.uploadedFor(shard, term, "", 1); });
  files.settleDeleted(at(0, empty));
  files.reload();
  auto rows = files.recover(PartnerScope{shard, term}, "", 2);
  KJ_REQUIRE(rows.positions.size() == 2 && rows.positions[1].closedThrough == 0 &&
      rows.positions[1].settledThrough == 0 &&
      files.uploadedFor(shard, term, "", 2).databases == std::vector<Database>({db, empty}));
  files.discard(at(0), PartnerNamespace::REMOVED);
  files.reload();
  reject([&] { files.closeDeleted(at(6)); });
  KJ_REQUIRE(files.uploadedFor(shard, term, "", 2).databases == std::vector{empty});

  auto next = Term{term + 1};
  Database sibling{db.object, 9};
  files.append(record(3, sibling, next), true, 16);
  files.closeDeleted(at(1, sibling, next));
  files.settleDeleted(at(1, sibling, next));
  files.reload();
  auto saved = files.lookup(at(0, sibling, next));
  KJ_REQUIRE(saved.has_value() && saved->closedThrough == 1 && saved->settledThrough == 3 &&
      saved->uploadedThrough == 2 && !saved->lastRetained);
  reject([&] { files.append(record(4, sibling, next), false, 17); });
}

// Exercise O6 on the actual journal with two streams of one object.
// Lose each disk reply in turn. A closure or settlement of the facet
// can never account for the live root's separate publication.
const Database root{db.object, 0};
struct RestartPeer final: probe::FilePeer {
  using FilePeer::FilePeer;
  enum Failure { MARK, CLOSE, SETTLE, ROOT, ABSENT, NONE } fail = MARK;
  unsigned marks = 0, publications = 0, settled = 0;
  bool hinted = false;
  bool diskFull() const override { return false; }
  bool membershipValid() const override { return true; }
  PartnerNamespace namespaceState(std::string_view ns) const override {
    KJ_REQUIRE(ns == shard.namespaceId);
    return {PartnerNamespace::REGISTERED, 4};
  }
  bool acceptsRecord(rpc::Append::Reader) const override { KJ_UNREACHABLE; }
  kj::Promise<void> appendAndFlush(const Commit&, bool, uint64_t) override { KJ_UNREACHABLE; }
  kj::Promise<coworkerd::ObjectResponse> get(std::string name) {
    KJ_REQUIRE(name == key(FacetKey{db, true}));
    ++marks;
    if (fail == ABSENT) {
      co_return coworkerd::ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>", 0, 0, {}};
    }
    co_return coworkerd::ObjectResponse{fail == MARK ? 503u : 200u, {}, 0, 0, {}};
  }
  kj::Promise<bool> facetDeleted(Database target) override {
    KJ_REQUIRE(target == db);
    return facetMarkerPresent(*this, key(FacetKey{target, true}));
  }
  kj::Promise<void> closeDeleted(PartnerPosition pos) override {
    KJ_REQUIRE(pos.database == db && marks);
    co_await FilePeer::closeDeleted(pos);
    KJ_REQUIRE(fail != CLOSE, "lost closure reply");
  }
  kj::Promise<void> settleDeleted(PartnerPosition pos) override {
    KJ_REQUIRE(pos.database == db);
    co_await FilePeer::settleDeleted(pos);
    ++settled;
    KJ_REQUIRE(fail != SETTLE, "lost settlement reply");
  }
  kj::Promise<void> ensureHint(AlarmHint hint) override {
    KJ_REQUIRE(hint.commit == 1 && hint.objectId == root.object.objectId && !hint.dueUnixMs);
    hinted = true;
    return kj::READY_NOW;
  }
  kj::Promise<void> createSmallLog(FileKey file, std::string bytes) override {
    KJ_REQUIRE(file.database == root && hinted && file.file.term == term &&
        file.file.start == 1 && file.file.end == 1 && !bytes.empty());
    KJ_REQUIRE(fail == NONE, "root upload unavailable");
    ++publications;
    return kj::READY_NOW;
  }
  kj::Promise<PartnerRecovery> trim(PartnerPosition pos, bool notice, uint64_t now) override {
    KJ_REQUIRE(publications == 1 && !notice && pos.database == root && pos.through == 1);
    return files.trim(pos, false, now);
  }
};

void deletedOnFinish(const kj::Directory& dir) {
  {
    PartnerFiles disk(dir);
    for (const auto& which: {db, root}) {
      auto entry = record(1, which);
      auto& bytes = entry.payload.frames;
      bytes.replace(0, 24, 24, '\0');
      bytes[3] = bytes[7] = 1;
      auto page = ltx::pageChecksum(1, std::string_view(bytes).substr(24));
      entry.postChecksum = ltx::databaseChecksum(4096, {&page, 1});
      disk.append(entry, true, 4);
    }
  }
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  for (auto failure: {RestartPeer::MARK, RestartPeer::CLOSE, RestartPeer::SETTLE,
                     RestartPeer::ROOT, RestartPeer::NONE, RestartPeer::ABSENT, RestartPeer::NONE}) {
    RestartPeer disk(dir);
    disk.fail = failure;
    bool covered = disk.lookup(at(0, root))->uploadedThrough == 1;
    PartnerLog log("second", disk, 30000, 68u << 20, ltx::codec());
    auto finish = [&] {
      return log.finish(shard, term, term + 1, {}, 2).wait(wait);
    };
    if (failure != RestartPeer::NONE) {
      reject([&] { finish(); });
      KJ_REQUIRE(!disk.publications);
      if (failure == RestartPeer::ABSENT) {
        KJ_REQUIRE(covered && disk.lookup(at(0, root))->uploadedThrough == 1);
      } else {
        KJ_REQUIRE(disk.lookup(at(0, root))->firstRetained == 1);
      }
    } else {
      auto page = finish();
      KJ_REQUIRE(page.nodeId == "second" && page.next.empty() &&
          page.databases == std::vector<Database>({root, db}) &&
          disk.publications == (covered ? 0u : 1u) && disk.lookup(at(0, root))->uploadedThrough == 1);
    }
    auto row = disk.lookup(at(0));
    KJ_REQUIRE(disk.marks && disk.fenced(shard, term) && row.has_value() &&
        row->durable.through == 1 && !row->uploadedThrough && !row->notifiedThrough);
    if (failure == RestartPeer::MARK) {
      KJ_REQUIRE(!row->closedThrough && row->lastRetained == 1);
    } else if (failure == RestartPeer::CLOSE) {
      KJ_REQUIRE(row->closedThrough == 1 && !row->settledThrough && row->lastRetained == 1);
    } else {
      KJ_REQUIRE(row->closedThrough == 1 && row->settledThrough == 1 && !row->lastRetained);
      if (failure == RestartPeer::SETTLE) { KJ_REQUIRE(disk.settled == 1); }
    }
  }
}

void restart(const kj::Directory& dir) {
  separate([&] {
    PartnerFiles files(dir);
    files.append(record(3), true, 10);
    files.fence(shard, term);
    _exit(0);
  });
  separate([&] {
    PartnerFiles files(dir);
    auto old = files.lookup(at(0));
    KJ_REQUIRE(files.fenced(shard, term) && old.has_value() && !old->firstReceiptMs &&
        old->uploadedThrough == 2 && old->uploadedChecksum == bit + 2 && !old->uploadedPageSize &&
        files.read(at(3)).payload.frames == record(3).payload.frames);
    reject([&] { files.append(record(4), false, 1); });
    reject([&] { files.uploadedFor(shard, term, "", 1); });
    files.trim(at(3), false, 1);
    files.closeAdmission();
    _exit(0);
  });
  PartnerFiles reopened(dir);
  KJ_REQUIRE(reopened.admissionClosed() && reopened.fenced(shard, term));
  auto first = reopened.uploadedFor(shard, term, "", 1);
  KJ_REQUIRE(first.databases == std::vector{db} && first.next.empty());
  reopened.trim(at(3), true, 2);
  reopened.reload();
  KJ_REQUIRE(reopened.uploadedFor(shard, term, "", 1).databases.empty() &&
      reopened.lookup(at(0))->notifiedThrough == 3);
}

void history(const kj::Directory& dir) {
  PartnerFiles files(dir);
  KJ_REQUIRE(!files.lookup(at(9)) && !files.fenced(shard, term) && !files.admissionClosed());
  reject([&] { files.append(record(3), false, 12); });
  files.append(record(3), true, 12);
  auto proof = files.lookup(at(0));
  KJ_REQUIRE(proof.has_value() && proof->durable.through == 3 && proof->uploadedThrough == 2 &&
      proof->uploadedChecksum == bit + 2 && !proof->uploadedPageSize && !proof->notifiedThrough &&
      proof->firstReceiptMs == 12 && proof->firstRetained == 3 && proof->lastRetained == 3);
  auto broken = record(4);
  ++broken.preChecksum;
  reject([&] { files.append(broken, false, 13); });
  files.append(record(4), false, 14);
  files.append(record(4), false, 18);
  auto conflict = record(4);
  conflict.payload.frames[33] = 'x';
  reject([&] { files.append(conflict, false, 19); });
  KJ_REQUIRE(files.lookup(at(4))->firstReceiptMs == 12);
  KJ_REQUIRE(files.read(at(3)).number == 3 && files.read(at(4)).number == 4);
  reject([&] { files.trim(at(5), false, 20); });
  auto held = files.trim(at(3), false, 21);
  KJ_REQUIRE(held.uploadedChecksum == bit + 3 && held.uploadedPageSize == 4096 &&
      held.firstRetained == 4 && held.lastRetained == 4 && !held.notifiedThrough);
  reject([&] { files.read(at(3)); });
  reject([&] { files.read(at(5)); });
  PartnerFiles cold(dir);
  auto row = cold.lookup(at(1));
  KJ_REQUIRE(row.has_value() && row->durable.through == 4 && row->firstRetained == 4 &&
      row->uploadedThrough == 3 && row->uploadedChecksum == bit + 3 && row->uploadedPageSize == 4096 &&
      !row->firstReceiptMs && cold.read(at(4)).payload.frames == record(4).payload.frames);
  auto advanced = cold.trim(at(6), true, 23);
  KJ_REQUIRE(!advanced.firstRetained && !advanced.lastRetained && !advanced.uploadedChecksum &&
      !advanced.uploadedPageSize && advanced.uploadedThrough == 6 && advanced.notifiedThrough == 6 &&
      advanced.lastNoticeMs == 23 && advanced.durable.through == 6);
  cold.append(record(5), false, 24);
  cold.append(record(6), false, 25);
  auto stale = cold.trim(at(2), true, 26);
  KJ_REQUIRE(stale.uploadedChecksum == bit + 6 && stale.uploadedPageSize == 4096 &&
      stale.notifiedThrough == 6 && stale.lastNoticeMs == 23 && !stale.firstRetained);
  auto other = record(6);
  ++other.postChecksum;
  reject([&] { cold.append(other, false, 27); });
  other = record(6);
  other.payload.pageSize = 512;
  reject([&] { cold.append(other, false, 28); });
  cold.reload();
  KJ_REQUIRE(!cold.lookup(at(6))->lastNoticeMs && cold.lookup(at(6))->uploadedPageSize == 4096);
  reject([&] { cold.read(at(6)); });
  cold.append(record(7), false, 29);
  cold.append(record(8), true, 30);
  auto inherited = cold.lookup(at(0));
  KJ_REQUIRE(inherited->uploadedPageSize == 4096 && inherited->uploadedThrough == 7 &&
      inherited->notifiedThrough == 6 && inherited->firstReceiptMs == 30);
  cold.append(record(11), true, 31);
  cold.reload();
  auto jump = cold.lookup(at(0));
  KJ_REQUIRE(jump->firstRetained == 11 && jump->uploadedThrough == 10 && jump->uploadedChecksum == bit + 10 &&
      !jump->uploadedPageSize && jump->notifiedThrough == 6 && !jump->firstReceiptMs);
}

// The records reach the disk behind the answers. After a loss of power the
// last ones can be missing or unusable, and the stream ends before them.
void interrupted(const kj::Directory& dir) {
  std::vector<std::pair<kj::Own<const kj::Directory>, kj::Path>> later;
  unsigned rounds = 0;
  auto round = [&] {
    ++rounds;
    for (auto& [from, name]: later) from->tryRemove(name);
    later.clear();
  };
  unsigned written = 0;
  PartnerFiles files(dir, {[&] { ++written; }, [&](const kj::Directory& from, kj::Path name) {
    later.emplace_back(from.clone(), kj::mv(name));
  }});
  files.append(record(1), true, 1);
  auto a = find(dir, ".1.record");
  auto first = get(dir, a);
  KJ_REQUIRE(first.size() == ownerRecordBytes(4120) && first.starts_with("COWPRT01") && first[188] == 1);
  // The same path and payload are still the wrong journal kind.
  reject([&] { journal::read(dir, a, db, shard.number, term, 1); });
  bool prefix;
  reject([&] { journal::read(dir, a, db, 4, term, 1, &prefix); });
  reject([&] { journal::read(dir, a, db, shard.number, term, 2, &prefix); });
  auto conflict = record(1);
  conflict.payload.frames[73] ^= 1;
  reject([&] { journal::install(dir, a, conflict, true, true); });
  reject([&] { journal::install(dir, a, record(1), false, true); });
  files.append(record(2), false, 4);
  auto b = find(dir, ".2.record");
  auto second = get(dir, b);
  KJ_REQUIRE(second[188] == 0 && written == 2);
  reject([&] { journal::read(dir, b, db, shard.number, term, 2); });

  for (auto offset: {0u, 156u, 192u, 193u, 201u, 236u, unsigned(second.size() - 1)}) {
    auto bad = second;
    bad.at(offset) ^= 1;
    put(dir, b, bad);
    files.reload();
    KJ_REQUIRE(files.lookup(at(0))->durable.through == 1 && !dir.exists(b), "kept an unusable record");
    // The owner sends it again.
    files.append(record(2), false, 5);
    KJ_REQUIRE(files.read(at(2)).postChecksum == bit + 2);
  }
  files.append(record(3), false, 6);
  auto c = find(dir, ".3.record");
  auto third = get(dir, c);
  dir.remove(b);
  files.reload();
  KJ_REQUIRE(files.lookup(at(0))->durable.through == 1 && !dir.exists(c), "went on behind a gap");
  put(dir, b, second);
  put(dir, c, third);
  files.reload();
  KJ_REQUIRE(files.lookup(at(0))->durable.through == 3 && !files.lookup(at(0))->firstReceiptMs);

  // A covered record goes after the round that wrote back its position.
  files.trim(at(2), false, 6);
  KJ_REQUIRE(dir.exists(a) && dir.exists(b) && files.lookup(at(3))->firstRetained == 3);
  round();
  KJ_REQUIRE(!dir.exists(a) && !dir.exists(b) && dir.exists(c));
  auto head = find(dir, ".head");
  auto two = get(dir, head);
  auto corrupt = two;
  corrupt.back() ^= 1;
  put(dir, head, corrupt);
  reject([&] { files.reload(); });
  reject([&] { files.lookup(at(2)); });
  reject([&] { files.recover({}, "", 1); });
  reject([&] { files.fenced(shard, term); });
  reject([&] { files.admissionClosed(); });
  put(dir, head, two);
  // A retained file that already has coverage cannot regenerate a vote or
  // a new receipt.
  put(dir, b, second);
  files.reload();
  KJ_REQUIRE(!dir.exists(b) && files.lookup(at(3))->firstRetained == 3);

  // The proof in a record moves the position of the bucket, also if the
  // file with that position did not reach the disk.
  files.append(record(8), true, 7);
  round();
  KJ_REQUIRE(!dir.exists(c));
  put(dir, head, two);
  put(dir, c, third);
  files.reload();
  auto proof = files.lookup(at(8));
  KJ_REQUIRE(!dir.exists(c) && proof->durable.through == 8 && proof->uploadedThrough == 7 &&
      proof->uploadedChecksum == bit + 7 && proof->firstRetained == 8);
  reject([&] { files.read(at(3)); });

  // Without that bit a record cannot explain the jump.
  auto last = find(dir, ".8.record");
  dir.remove(last);
  put(dir, c, third);
  put(dir, head, two);
  journal::install(dir, last, record(8), false, true);
  files.reload();
  KJ_REQUIRE(files.lookup(at(0))->durable.through == 3 && !dir.exists(last));
  journal::install(dir, last, record(8), true, true);
  files.reload();
  KJ_REQUIRE(files.read(at(8)).preChecksum == bit + 7);
  // A refusal does not take back what was answered before it.
  files.append(record(9), false, 8);
  files.fence(shard, term);
  auto eight = get(dir, head);
  files.reload();
  KJ_REQUIRE(files.read(at(9)).number == 9 && files.fenced(shard, term) && get(dir, head) == eight);
}

void finish(const kj::Directory& dir) {
  PartnerFiles files(dir);
  auto b = Database{db.object, 8};
  auto c = Database{db.object, 9};
  auto epoch = Term{term + 1};
  auto old = PartnerScope{shard, term};
  files.append(record(1), true, 10);
  files.append(record(1, b), true, 11);
  files.append(record(1, c), true, 12);
  files.trim(at(1), false, 14);
  files.trim(at(1, b), false, 15);
  files.trim(at(1, c), false, 15);
  reject([&] { files.uploadedFor(shard, term, "", 1); });
  files.append(record(2, c), false, 16);
  files.fence(shard, term);
  files.fence(shard, term);
  // Outstanding c lies outside the first page. It blocks that page too.
  reject([&] { files.uploadedFor(shard, term, "", 1); });
  files.trim(at(2, c), false, 16);
  auto first = files.uploadedFor(shard, term, "", 1);
  KJ_REQUIRE(first.databases == std::vector{db} && !first.next.empty());
  auto prefix = files.recover(old, "", 1);
  KJ_REQUIRE(prefix.positions.size() == 1 && prefix.positions.front().durable.database == db && !prefix.next.empty());
  auto remaining = files.recover(old, prefix.next, 2);
  KJ_REQUIRE(remaining.positions.size() == 2 && remaining.positions[0].durable.database == b &&
      remaining.positions[1].durable.database == c && remaining.next.empty());
  auto second = files.uploadedFor(shard, term, first.next, 1);
  KJ_REQUIRE(second.databases == std::vector{b} && !second.next.empty());
  files.trim(at(1), true, 17);
  files.reload();
  KJ_REQUIRE(files.fenced(shard, term) && !files.fenced(shard, epoch));
  reject([&] { files.append(record(2), false, 20); });
  auto rest = files.uploadedFor(shard, term, first.next, 2);
  KJ_REQUIRE(rest.databases == std::vector<Database>({b, c}) && rest.next.empty());
  auto scan = files.recover(old, "", 8);
  KJ_REQUIRE(scan.positions.size() == 3 && scan.next.empty() && !scan.positions.front().firstRetained);
  reject([&] { files.recover(PartnerScope{shard, epoch}, prefix.next, 1); });
  reject([&] { files.recover(old, "", 0); });
  reject([&] { files.uploadedFor(shard, term, "", 0); });
  // The next term begins after that, and then nobody asks for this one again.
  files.append(record(1, db, epoch), true, 21);
  files.append(record(2, db, epoch), false, 21);
  KJ_REQUIRE(files.recover(old, "", 8).positions.empty() && files.recover({}, "", 8).positions.size() == 1);
  auto marked = find(dir, ".fence");
  auto seal = get(dir, marked);
  put(dir, marked, seal.substr(1));
  reject([&] { files.reload(); });
  put(dir, marked, seal);
  files.reload();
  KJ_REQUIRE(files.fenced(shard, term));
  files.closeAdmission();
  files.closeAdmission();
  files.reload();
  KJ_REQUIRE(files.admissionClosed());
  reject([&] { files.append(record(3, db, epoch), false, 22); });
  auto gate = find(dir, "closed");
  auto closed = get(dir, gate);
  put(dir, gate, "");
  reject([&] { files.reload(); });
  put(dir, gate, closed);
  files.reload();
  KJ_REQUIRE(files.admissionClosed());
  files.trim(at(2, db, epoch), false, 23);
  files.fence(shard, epoch);
  reject([&] { files.uploadedFor(shard, epoch, first.next, 1); });
}

void latestFence(const kj::Directory& dir) {
  // Each change of partners fences the term before. One file for each shard
  // says it for all earlier terms, also after a start with many of them.
  const Term later{term + 1}, last{term + 5};
  const Shard other{shard.namespaceId, shard.number + 1};
  auto count = [&] {
    unsigned n = 0;
    for (auto& name: dir.listNames()) n += name.endsWith(".fence");
    return n;
  };
  PartnerFiles files(dir);
  files.append(record(1), true, 1);
  files.append(record(1, db, later), true, 2);
  files.trim(at(1, db, later), false, 3);
  files.fence(shard, later);
  // The earlier term takes nothing more. What it still owes stays.
  KJ_REQUIRE(files.fenced(shard, term) && files.fenced(shard, later) && !files.fenced(shard, last));
  reject([&] { files.append(record(2), false, 4); });
  reject([&] { files.uploadedFor(shard, term, "", 8); });
  KJ_REQUIRE(files.read(at(1)).number == 1 && files.recover(PartnerScope{shard, term}, "", 8).positions.front().lastRetained == 1);
  files.fence(shard, term);
  KJ_REQUIRE(count() == 1);
  auto kept = get(dir, find(dir, ".fence"));
  auto name = find(dir, ".fence");
  files.fence(other, term);
  files.fence(shard, last);
  KJ_REQUIRE(count() == 2 && !dir.exists(name) && files.fenced(shard, last) && !files.fenced(other, later));
  // An older version kept them all.
  put(dir, name, kept);
  KJ_REQUIRE(count() == 3);
  files.reload();
  KJ_REQUIRE(count() == 2 && !dir.exists(name));
  KJ_REQUIRE(files.fenced(shard, term) && files.fenced(shard, last) && !files.fenced(shard, Term{last + 1}) &&
      files.fenced(other, term) && !files.fenced(other, later));
  KJ_REQUIRE(files.read(at(1)).number == 1);
  files.trim(at(1), false, 5);
  KJ_REQUIRE(files.uploadedFor(shard, term, "", 8).databases == std::vector{db});
}

void finishedTerms(const kj::Directory& stack) {
  // The position of a database in an earlier term goes when a later term of its
  // shard is refused, unless it still owes a record. It does not come back.
  auto journal = stack.openSubdir(kj::Path({"partner-records"}), kj::WriteMode::CREATE);
  auto& dir = *journal;
  const Term next{term + 1}, last{term + 2};
  const Database owing{db.object, 8}, closed{db.object, 9}, lost{db.object, 10};
  const Shard other{shard.namespaceId, shard.number + 1};
  auto head = [&](const Database& database, Term epoch) {
    for (auto& name: dir.listNames()) {
      auto text = std::string(name.cStr());
      if (text.starts_with(shard.namespaceId + "-" + std::to_string(shard.number) + "-" + termDigits(epoch) + "-") &&
          text.ends_with("-" + std::to_string(database.number) + ".head")) return true;
    }
    return false;
  };
  PartnerFiles files(dir);
  for (auto epoch: {term, next}) {
    files.append(record(1, db, epoch), true, 1);
    files.trim(at(1, db, epoch), epoch == term, 2);
  }
  files.append(record(1), true, 2);
  files.trim(at(1), true, 2);
  files.append(record(1, owing), true, 3);
  files.append(record(2, owing), false, 3);
  files.trim(at(1, owing), true, 4);
  files.append(record(1, closed), true, 5);
  files.trim(at(1, closed), true, 5);
  files.closeDeleted(at(1, closed));
  files.append(record(1, lost), true, 6);
  files.fence(shard, term);
  files.supersede(at(1, lost), stack);
  Commit beside{db, other.number, term, 1, 0, bit + 1, {123, 4096, std::string(4120, 'x')}};
  files.append(beside, true, 7);
  files.trim({db, other.number, term, 1}, true, 7);
  // The term that is refused now can still be asked for its databases.
  KJ_REQUIRE(head(db, term) && head(db, next) && find(dir, ".superseded").size());
  auto gone = files.fence(shard, next);
  KJ_REQUIRE(gone.size() == 1 && !head(db, term) && head(db, next) && head(owing, term) && head(closed, term));
  KJ_REQUIRE(!files.lookup(at(1)) && files.lookup(at(1, db, next)) && files.lookup({db, other.number, term, 1}));
  KJ_REQUIRE(files.uploadedFor(shard, next, "", 8).databases == std::vector{db});
  reject([&] { files.append(record(2), true, 8); });
  // What was owed reaches the bucket, the closed facet is settled.
  files.trim(at(2, owing), false, 9);
  files.settleDeleted(at(1, closed));
  KJ_REQUIRE(head(owing, term) && head(closed, term));
  put(dir, kj::Path("some.head~"), "cut short");
  files.reload();
  KJ_REQUIRE(!head(owing, term) && !head(closed, term) && head(db, next) && files.fenced(shard, term));
  for (auto& name: dir.listNames())
    KJ_REQUIRE(!name.endsWith(".superseded") && !name.endsWith("~"), name);
  KJ_REQUIRE(files.lookup({db, other.number, term, 1}).has_value());
  // A late notice of the owner leaves none again.
  auto late = files.trim(at(1), true, 10);
  KJ_REQUIRE(late.uploadedThrough == 1 && late.notifiedThrough == 1 && !head(db, term) && !files.lookup(at(1)));
  KJ_REQUIRE(files.fence(shard, last).size() == 1 && !head(db, next));
  files.reload();
  KJ_REQUIRE(files.recover({}, "", 8).positions.size() == 1);
}

void orderlyTerms(const kj::Directory& stack) {
  // An orderly change refuses no term. There the first record of a database in
  // the later term takes the positions of the earlier ones.
  auto journal = stack.openSubdir(kj::Path({"partner-records"}), kj::WriteMode::CREATE);
  auto& dir = *journal;
  const Term next{term + 1}, last{term + 2};
  const Database sibling{db.object, 8}, owing{db.object, 9};
  const uint32_t beside = shard.number + 1;
  auto heads = [&] {
    size_t n = 0;
    for (auto& name: dir.listNames()) n += name.endsWith(".head");
    return n;
  };
  auto view = std::make_shared<PartnerFileIndex>();
  {
    PartnerWorker worker(stack.clone(), dir.clone(), view);
    auto write = [&](Commit entry, bool uploaded) {
      PartnerPosition pos{entry.database, entry.shard, entry.term, entry.number};
      worker.run(PartnerWrite{std::move(entry), true, 1});
      if (uploaded) worker.run(PartnerTrim{pos, true, 1});
    };
    Commit other = record(1);
    other.shard = beside;
    write(other, true);
    write(record(1), true);
    write(record(1, sibling), true);
    write(record(1, owing), true);
    write(record(2, owing), false);
    KJ_REQUIRE(heads() == 4);
    write(record(1, db, next), false);
    KJ_REQUIRE(!view->lookup(at(1)) && !view->lookup(at(1, sibling)) && view->lookup(at(1, db, next)).has_value());
    KJ_REQUIRE(view->lookup(at(1, owing))->lastRetained == 2 && view->lookup({db, beside, term, 1}).has_value());
    KJ_REQUIRE(heads() == 2 && !view->fenced(shard, term));
    // Whatever comes late for them leaves no file again.
    for (bool notice: {false, true}) worker.run(PartnerTrim{at(1), notice, 2});
    reject([&] { write(record(1), false); });
    reject([&] { write(record(2), false); });
    KJ_REQUIRE(heads() == 2 && !view->lookup(at(1)) && view->lookup(at(1, db, next)).has_value());
    // What was owed reaches the bucket. The next database takes it.
    worker.run(PartnerTrim{at(2, owing), false, 3});
    KJ_REQUIRE(view->lookup(at(2, owing)).has_value());
    write(record(1, sibling, next), true);
    KJ_REQUIRE(!view->lookup(at(2, owing)) && heads() == 2);
  }
  {
    // An owner that opens a database with a history tells first what the bucket
    // has, and sends its record then.
    auto notices = stack.openSubdir(kj::Path({"notices"}), kj::WriteMode::CREATE);
    auto known = std::make_shared<PartnerFileIndex>();
    PartnerWorker worker(stack.clone(), notices->clone(), known);
    worker.run(PartnerWrite{record(1), true, 1});
    worker.run(PartnerTrim{at(1), true, 1});
    worker.run(PartnerWrite{record(1, sibling), true, 1});
    worker.run(PartnerTrim{at(1, sibling), true, 1});
    worker.run(PartnerTrim{at(1, db, next), true, 2});
    KJ_REQUIRE(!known->lookup(at(1)) && !known->lookup(at(1, sibling)) && notices->listNames().size() == 1);
    worker.run(PartnerWrite{record(2, db, next), false, 2});
    KJ_REQUIRE(known->lookup(at(2, db, next))->lastRetained == 2 && notices->listNames().size() == 2);
  }
  // An older version has left them. They go at the start, but for the latest
  // term of each shard and for those that owe a record.
  for (auto& [database, epoch, uploaded]: std::initializer_list<std::tuple<Database, Term, bool>>{
      {db, term, true}, {sibling, term, true}, {owing, term, false}, {db, last, true}}) {
    auto folder = kj::newInMemoryDirectory(kj::nullClock());
    PartnerFiles older(*folder);
    older.append(record(1, database, epoch), true, 1);
    if (uploaded) older.trim(at(1, database, epoch), true, 1);
    for (auto& name: folder->listNames()) put(dir, kj::Path({name}), get(*folder, kj::Path({name})));
  }
  KJ_REQUIRE(heads() == 5);
  PartnerFiles files(dir);
  KJ_REQUIRE(!files.lookup(at(1)) && !files.lookup(at(1, sibling)) && !files.lookup(at(1, sibling, next)));
  KJ_REQUIRE(files.lookup(at(1, owing))->lastRetained == 1 && files.lookup(at(1, db, last)).has_value());
  KJ_REQUIRE(files.lookup({db, beside, term, 1}).has_value() && !files.fenced(shard, term));
  // The one of the later term that owes its record stays too.
  KJ_REQUIRE(files.lookup(at(1, db, next))->lastRetained == 1 && heads() == 2);
}

void superseded(const kj::Directory& stack) {
  auto journal = stack.openSubdir(kj::Path({"partner-records"}), kj::WriteMode::CREATE);
  auto& dir = *journal;
  PartnerFiles files(dir);
  Database root{db.object, 0};
  files.append(record(2, root), true, 1);
  auto frame = find(dir, ".record"), head = find(dir, ".head");
  auto bytes = get(dir, frame), progress = get(dir, head);
  reject([&] { files.supersede(at(2, root), stack); });
  files.fence(shard, term);
  reject([&] { files.supersede(at(1, root), stack); });
  auto held = dir.openFile(frame);
  auto archive = files.supersede(at(2, root), stack);
  KJ_REQUIRE(archive.starts_with("partner-superseded/"));
  auto folder = stack.openSubdir(kj::Path::parse(archive.c_str()));
  auto copy = folder->openFile(frame);
  KJ_REQUIRE(copy->stat().hashCode == held->stat().hashCode && held->stat().linkCount == 1 &&
      get(*folder, frame) == bytes);
  stack.remove(kj::Path({"partner-superseded"}));
  KJ_REQUIRE(!dir.exists(frame) && !dir.exists(head));
  // Crash after receipt sync, before either removal.
  put(dir, head, progress);
  put(dir, frame, bytes);
  files.reload();
  KJ_REQUIRE(!dir.exists(frame) && !dir.exists(head) && !files.lookup(at(0, root)));
  // Crash after the records are gone, before head removal.
  put(dir, head, progress);
  files.reload();
  KJ_REQUIRE(!dir.exists(head) && !files.lookup(at(0, root)));
  // The removal of a record had failed, and the head is gone.
  put(dir, frame, bytes);
  files.reload();
  KJ_REQUIRE(!dir.exists(frame) && !files.lookup(at(0, root)));
  files.reload();
  reject([&] { files.append(record(3, root), false, 2); });
  reject([&] { files.uploadedFor(shard, term, "", 1); });
  auto settled = find(dir, ".superseded");
  auto corrupt = get(dir, settled);
  corrupt.back() ^= 1;
  put(dir, settled, corrupt);
  reject([&] { files.reload(); });
}

void discarded(const kj::Directory& dir) {
  PartnerFiles files(dir);
  auto b = Database{db.object, 8};
  files.append(record(1), true, 1);
  auto a = find(dir, ".record");
  auto bytes = get(dir, a);
  files.append(record(1, b), true, 2);
  auto first = files.recover({}, "", 1);
  KJ_REQUIRE(first.positions.size() == 1 && !first.next.empty());
  reject([&] { files.discard(at(0), PartnerNamespace::UNVERIFIED); });
  reject([&] { files.discard(at(0), PartnerNamespace::REGISTERED); });
  KJ_REQUIRE(files.read(at(1)).postChecksum == bit + 1);
  files.discard(at(0), PartnerNamespace::MARKED_DELETED);
  KJ_REQUIRE(!dir.exists(a));
  files.discard(at(0), PartnerNamespace::MARKED_DELETED);
  put(dir, a, bytes);
  files.reload();
  KJ_REQUIRE(!files.lookup(at(0)) && !dir.exists(a));
  auto rest = files.recover({}, first.next, 1);
  KJ_REQUIRE(rest.positions.size() == 1 && rest.positions.front().durable.database == b && rest.next.empty());
  reject([&] { files.append(record(1), true, 3); });
  reject([&] { files.trim(at(1), true, 4); });
  files.discard(at(0, b), PartnerNamespace::REMOVED);
  auto empty = Database{db.object, 10};
  files.discard(at(0, empty), PartnerNamespace::REMOVED);
  files.reload();
  reject([&] { files.append(record(1, empty), true, 5); });
  files.fence(shard, term);
  KJ_REQUIRE(files.recover({}, "", 1).positions.empty() && files.uploadedFor(shard, term, "", 1).databases.empty());
}
}  // namespace

int main() {
  std::string temp = (std::filesystem::temp_directory_path() / "cow-partner-XXXXXX").string();
  KJ_REQUIRE(::mkdtemp(temp.data()) != nullptr);
  KJ_DEFER({ std::error_code ignored; std::filesystem::remove_all(temp, ignored); });
  auto fs = kj::newDiskFilesystem();
  auto dir = fs->getRoot().openSubdir(fs->getCurrentPath().evalNative(temp.c_str()), kj::WriteMode::MODIFY);
  deletedOnFinish(*dir->openSubdir(kj::Path({"lost"}), kj::WriteMode::CREATE));
  deletedFacet(*dir->openSubdir(kj::Path({"facet"}), kj::WriteMode::CREATE));
  interrupted(*dir->openSubdir(kj::Path({"interrupted"}), kj::WriteMode::CREATE));
  finish(*dir->openSubdir(kj::Path({"finish"}), kj::WriteMode::CREATE));
  latestFence(*dir->openSubdir(kj::Path({"fences"}), kj::WriteMode::CREATE));
  finishedTerms(*dir->openSubdir(kj::Path({"finished"}), kj::WriteMode::CREATE));
  orderlyTerms(*dir->openSubdir(kj::Path({"orderly"}), kj::WriteMode::CREATE));
  superseded(*dir->openSubdir(kj::Path({"superseded"}), kj::WriteMode::CREATE));
  discarded(*dir->openSubdir(kj::Path({"discarded"}), kj::WriteMode::CREATE));
  retries(*dir->openSubdir(kj::Path({"retries"}), kj::WriteMode::CREATE));
  restart(*dir->openSubdir(kj::Path({"restart"}), kj::WriteMode::CREATE));
  history(*dir->openSubdir(kj::Path({"history"}), kj::WriteMode::CREATE));
}
