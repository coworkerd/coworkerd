#include "partner-files.h"

#include <filesystem>
#include <sys/wait.h>
#include <unistd.h>

namespace {
using namespace coworkerd::data;
const Shard shard{std::string(64, 'a'), 3};
const Database db{{shard.namespaceId, std::string(64, 'b')}, 7};
const Term term{WRITE_GENERATION, 9};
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

std::string get(const kj::Directory& dir, const kj::Path& path) {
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
  outside.term.generation = WRITE_GENERATION + 1;
  reject([&] { files.append(outside, false, 31); });
  reject([&] { files.trim(at(0), true, 31); });
  files.append(record(3), false, 33);
  files.reload();
  files.append(record(4), false, 40);
  KJ_REQUIRE(!files.lookup(at(4))->firstReceiptMs);
  auto head = find(dir, ".head");
  auto four = get(dir, head);
  files.append(record(5), false, 41);
  auto five = get(dir, head);
  files.closeAdmission();
  put(dir, head, four);
  reject([&] { files.reload(); });
  put(dir, head, five);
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

void interrupted(const kj::Directory& dir) {
  PartnerFiles files(dir);
  files.append(record(1), true, 1);
  auto head = find(dir, ".head");
  auto one = get(dir, head);
  auto a = find(dir, ".1.record");
  auto first = get(dir, a);
  KJ_REQUIRE(first.size() == ownerRecordBytes(4120) && first.starts_with("COWPRT01") && first[192] == 1);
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
  auto two = get(dir, head);
  auto b = find(dir, ".2.record");
  auto second = get(dir, b);
  KJ_REQUIRE(second[192] == 0);
  reject([&] { journal::read(dir, b, db, shard.number, term, 2); });

  // A lost file or an incomplete flush must not shorten the recovered
  // stream or let an older in-memory view answer.
  for (auto offset: {0u, 156u, 192u, 193u, 201u, 236u, unsigned(second.size() - 1)}) {
    auto bad = second;
    bad.at(offset) ^= 1;
    put(dir, b, bad);
    reject([&] { files.reload(); });
    reject([&] { files.lookup(at(2)); });
    reject([&] { files.recover({}, "", 1); });
    reject([&] { files.fenced(shard, term); });
    reject([&] { files.admissionClosed(); });
    put(dir, b, second);
    files.reload();
    KJ_REQUIRE(files.read(at(2)).postChecksum == bit + 2);
  }
  auto corrupt = two;
  corrupt.back() ^= 1;
  put(dir, head, corrupt);
  reject([&] { files.reload(); });
  put(dir, head, two);
  dir.remove(a);
  reject([&] { files.reload(); });
  put(dir, a, first);
  dir.remove(b);
  reject([&] { files.reload(); });
  put(dir, b, second);
  dir.remove(head);
  reject([&] { files.reload(); });

  // Replace the old head while the exact next file is already durable.
  put(dir, head, one);
  files.reload();
  auto imported = files.lookup(at(0));
  KJ_REQUIRE(imported->durable.through == 2 && !imported->firstReceiptMs && get(dir, head) == two);
  files.append(record(3), false, 5);
  auto three = get(dir, head);
  put(dir, head, one);
  reject([&] { files.reload(); });
  put(dir, head, three);
  files.reload();
  files.trim(at(2), false, 6);
  KJ_REQUIRE(!dir.exists(a) && !dir.exists(b));
  // Crash after the head sync and before unlink. A retained file that
  // already has coverage cannot regenerate a vote or a new receipt.
  put(dir, b, second);
  files.reload();
  KJ_REQUIRE(!dir.exists(b) && files.lookup(at(3))->firstRetained == 3);
  auto beforeJump = get(dir, head);
  auto c = find(dir, ".3.record");
  auto third = get(dir, c);
  files.append(record(8), true, 7);
  put(dir, head, beforeJump);
  put(dir, c, third);
  files.reload();
  auto proof = files.lookup(at(8));
  KJ_REQUIRE(!dir.exists(c) && proof->durable.through == 8 && proof->uploadedThrough == 7 &&
      proof->uploadedChecksum == bit + 7 && proof->firstRetained == 8);
  reject([&] { files.read(at(3)); });

  // Without that bit an unindexed record cannot explain the jump.
  auto last = find(dir, ".8.record");
  dir.remove(last);
  put(dir, c, third);
  put(dir, head, beforeJump);
  journal::install(dir, last, record(8), false, true);
  reject([&] { files.reload(); });
  dir.remove(last);
  journal::install(dir, last, record(8), true, true);
  files.reload();
  KJ_REQUIRE(files.read(at(8)).preChecksum == bit + 7);
  auto headAtEight = get(dir, head);
  files.append(record(9), false, 8);
  auto nine = get(dir, head);
  files.fence(shard, term);
  put(dir, head, headAtEight);
  reject([&] { files.reload(); });
  put(dir, head, nine);
  files.reload();
  KJ_REQUIRE(files.read(at(9)).number == 9);
}

void finish(const kj::Directory& dir) {
  PartnerFiles files(dir);
  auto b = Database{db.object, 8};
  auto c = Database{db.object, 9};
  auto epoch = Term{WRITE_GENERATION, term.number + 1};
  auto old = PartnerScope{shard, term};
  files.append(record(1), true, 10);
  files.append(record(1, b), true, 11);
  files.append(record(1, c), true, 12);
  files.append(record(1, db, epoch), true, 13);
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
  files.append(record(2, db, epoch), false, 21);
  auto rest = files.uploadedFor(shard, term, first.next, 2);
  KJ_REQUIRE(rest.databases == std::vector<Database>({b, c}) && rest.next.empty());
  auto scan = files.recover(old, "", 8);
  KJ_REQUIRE(scan.positions.size() == 3 && scan.next.empty() && !scan.positions.front().firstRetained);
  KJ_REQUIRE(files.recover({}, "", 8).positions.size() == 4);
  reject([&] { files.recover(PartnerScope{shard, epoch}, prefix.next, 1); });
  reject([&] { files.recover(old, "", 0); });
  reject([&] { files.uploadedFor(shard, term, "", 0); });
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
  interrupted(*dir->openSubdir(kj::Path({"interrupted"}), kj::WriteMode::CREATE));
  finish(*dir->openSubdir(kj::Path({"finish"}), kj::WriteMode::CREATE));
  discarded(*dir->openSubdir(kj::Path({"discarded"}), kj::WriteMode::CREATE));
  retries(*dir->openSubdir(kj::Path({"retries"}), kj::WriteMode::CREATE));
  restart(*dir->openSubdir(kj::Path({"restart"}), kj::WriteMode::CREATE));
  history(*dir->openSubdir(kj::Path({"history"}), kj::WriteMode::CREATE));
}
