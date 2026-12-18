#include "alarm-hints.h"
#include "node-opening.h"
#include "owner-files.h"
#include "ox-write-probe.h"
#include "restore-source.h"
#include "writer-admission.h"
#include "../durable-transaction.h"

#include <sys/wait.h>
#include <unistd.h>

namespace coworkerd::data {
namespace {

constexpr uint32_t WIDTH = 4096, STRIDE = WIDTH + 24;

struct Clock final: kj::Clock {
  int64_t ms = 9;
  kj::Date now() const noexcept override { return kj::UNIX_EPOCH + ms * kj::MILLISECONDS; }
};

// Only the test writer has this directory. Leave the second commit on
// disk and exit without sending the settlement notice.
pid_t writeTail(const kj::File& file, std::string_view frame) {
  auto fd = KJ_REQUIRE_NONNULL(file.getFd());
  pid_t pid;
  KJ_SYSCALL(pid = fork());
  if (pid == 0) {
    auto n = pwrite(fd, frame.data(), frame.size(), 32 + STRIDE);
    _exit(n == ssize_t(frame.size()) && fsync(fd) == 0 ? 0 : 1);
  }
  return pid;
}

struct Disk final: OwnerIO {
  OwnerFiles& files;
  explicit Disk(OwnerFiles& files): files(files) {}
  uint64_t recordBytes(const CommitFrames& data) const override { return ownerRecordBytes(data.frames.size()); }
  bool openAndLeased(const TermRecord&) const override { return true; }
  uint64_t monotonicMs() const override { return 1; }
  kj::Promise<void> waitUntil(uint64_t) override { return kj::NEVER_DONE; }
  kj::Promise<void> flush(const Commit& row) override {
    KJ_REQUIRE(files.read(row.number).has_value());
    return kj::READY_NOW;
  }
  std::string oldPage(uint64_t, uint32_t) override { KJ_UNREACHABLE; }
  kj::Promise<void> ensureFacet(Database, Term) override { KJ_UNREACHABLE; }
  kj::Promise<void> send(std::string, const Commit&, bool) override { KJ_UNREACHABLE; }
  void uploaded(std::string, const Database&, Term, uint64_t) override { KJ_UNREACHABLE; }
};

}  // namespace

// A separate database root in the disposable bucket. The owner and
// epoch are fixed here. SQLite supplied two distinct one-page commits.
void settlementRestoreTest(kj::WaitScope& wait, ObjectStore& objects, const state::Bucket& bucket) {
  auto fs = kj::newDiskFilesystem();
  auto& dir = fs->getCurrent();
  auto input = dir.openFile(kj::Path({"clock.wal"}))->readAllBytes();
  KJ_REQUIRE(input.size() == 32 + 2 * STRIDE);
  std::string wal(input.asChars().begin(), input.size());
  const std::string ns(64, 'e');
  Database db{{ns, state::databaseRootId(ns)}, 0};
  const Term term{WRITE_GENERATION, 1};
  TermRecord owner{{ns, 0}, 1, {"owner", 1}, "one", std::string(32, 'd'), "first", 1, {}, 0, {}, 0};
  ShardOpenings holder(owner.shard, 1, term);
  FileKey cut{db, {File::CUT, 1, 1, term}};
  auto marker = state::formatOnlyBody(bucket.format);
  KJ_REQUIRE(objects.createOnce(key(cut), marker).wait(wait).created);
  holder.answered(cut, term);
  std::vector<ListedObject> listing{{key(cut)}};
  auto history = std::get<VerifiedHistory>(VerifiedHistory::resolve(db, listing, {}));
  RecoveredImage empty{{0, 0, WIDTH, 0}, {WIDTH, {}}};
  state::NamespaceRegistration space{ns, "tenant", state::NamespaceRegistration::DATABASE, 1, 1};
  auto policy = writerPolicy(space);
  auto budget = makeNodeUploadBudget();
  auto journal = dir.openSubdir(kj::Path({"clock-records"}), kj::WriteMode::CREATE);
  OwnerFiles files(*journal, db, term, 0);
  files.prepare(space, cut.file, history);
  Disk disk(files);
  auto hints = std::make_shared<NamespaceRevocations>()->makeHintStore(objects, ns, marker, [] { return true; }, 1);
  PublicationHooks hooks;
  hooks.hint = [&](AlarmHint hint) { return hints->createOnce(std::move(hint)); };
  hooks.latest = [&](Term epoch) -> kj::Promise<bool> { return epoch == term; };
  OwnerStream stream(history, owner, {}, holder, objects, bucket, disk, *budget,
      defaultPendingLimits(1000), policy, std::move(hooks), empty, listing, {},
      [&](OwnerAction action) -> kj::Promise<void> {
        if (auto row = std::get_if<Commit>(&action)) files.append(*row);
        else {
          auto& coverage = std::get<OwnerCoverage>(action);
          files.published(coverage.accepted, coverage.previous);
        }
        return kj::READY_NOW;
      });
  Clock clock;
  probe::GuardedWrite writer(history, cut, holder, stream, policy, wait, "tenant", false, {}, clock);
  auto& writes = writer.writes;
  WriterAdmission gate(writes);
  auto grant = [&](KernelWrite offer) {
    using namespace admission;
    KJ_REQUIRE(gate.propose(offer, true) == Answer::ACCEPT &&
        gate.answer(Action::LIVE, offer.attempt, true) == Answer::ACCEPT);
  };
  auto publish = [&](uint32_t n, std::string frames) {
    auto batch = writes.deliveries(n, 1, 1, WIDTH, frames);
    auto& [offer, ms] = batch.at(0);
    auto ticket = writes.take(offer.attempt, n, WIDTH, frames);
    CommitFrames data{ms, WIDTH, std::move(frames), offer.alarmDueUnixMs};
    KJ_REQUIRE(stream.owner().append(std::move(ticket), std::move(data), 1000).wait(wait)
        == Confirmation::CONFIRMED);
    KJ_REQUIRE(writer.history.confirmed(db, term, n));
    auto saved = files.read(n);
    KJ_REQUIRE(saved.has_value() && saved->payload.unixMs == ms &&
        saved->payload.alarmDueUnixMs == offer.alarmDueUnixMs);
    stream.publish({db, {File::SMALL_LOG, n, n, term}}).wait(wait);
  };
  auto path = kj::Path({"writer.wal"});
  auto local = dir.openFile(path, kj::WriteMode::CREATE);
  grant({db, {7, 1}, WIDTH, 1, 1, 1, 1});
  local->writeAll(input.first(32 + STRIDE));
  local->sync();
  KJ_REQUIRE(gate.answer(admission::Action::COMMITTED, {7, 1}, true) == admission::Answer::ACCEPT);
  publish(1, wal.substr(32, STRIDE));

  clock.ms = 10;
  grant({db, {7, 2}, WIDTH, 1, 1, 2, 1, 1234});
  auto pid = writeTail(*local, std::string_view(wal).substr(32 + STRIDE));
  bool reaped = false;
  KJ_DEFER(if (!reaped) waitpid(pid, nullptr, 0));
  local = nullptr;
  gate.disconnect();
  auto check = writes.interrupted();
  KJ_REQUIRE(check != nullptr && check->before == 1 && check->offer.alarmDueUnixMs == 1234);
  std::string recovered;
  using Outcome = WriterRecovery::Outcome;
  WriterRestart restart;
  restart.exit = [&](WriteCheck original) -> kj::Promise<WriterExit> {
    int status;
    KJ_SYSCALL(waitpid(pid, &status, 0));
    reaped = true;
    KJ_REQUIRE(original == check && WIFEXITED(status) && !WEXITSTATUS(status));
    return WriterExit{original};
  };
  restart.current = [&](const WriteCheck& item) { return item == check && holder.owns(db, term); };
  restart.inspect = [&](WriteCheck original) -> kj::Promise<WriterRecovery::Result> {
    KJ_REQUIRE(reaped && original == check);
    auto bytes = dir.openFile(path)->readAllBytes();
    KJ_REQUIRE(bytes.asPtr() == input.asPtr());
    ShippedCommitBatch record;
    record.header.assign(bytes.asChars().begin(), 32);
    auto salt = [&](size_t at) {
      uint32_t value = 0;
      for (unsigned i = 0; i < 4; ++i) value = (value << 8) | bytes[at + i];
      return value;
    };
    record.salt1 = salt(16);
    record.salt2 = salt(20);
    record.pageSize = WIDTH;
    record.firstFrame = 1;
    record.frames = record.commits = 2;
    record.frameBytes.assign(bytes.asChars().begin() + 32, 2 * STRIDE);
    WalValidator verify;
    std::string error;
    KJ_REQUIRE(verify.apply(record, &error), error.c_str());
    recovered = record.frameBytes.substr(STRIDE);
    clock.ms = 30;
    return WriterRecovery::Result{original, Outcome::ADOPTED};
  };
  KJ_REQUIRE(reconcileWriterAdmission(writes, check, std::move(restart)).wait(wait) == Outcome::ADOPTED);
  clock.ms = 40;
  publish(2, std::move(recovered));
  for (int64_t at: {9, 20, 29, 30}) {
    auto result = lookupRestore(RestoreBucket::from(objects), dir, db, at,
        7ull * 24 * 60 * 60 * 1000, [] { return true; }).wait(wait);
    uint32_t n = at < 30 ? 1 : 2;
    KJ_REQUIRE(result != nullptr && result->image.through == n, "wrong restore position after lost settlement", at, n);
    auto page = result->read(1);
    KJ_REQUIRE(page == wal.substr(32 + n * STRIDE - WIDTH, WIDTH), "wrong restored SQL page", at, n);
    if (at == 20 || at == 30) {
      auto file = dir.openFile(kj::Path({kj::str("at-", at, ".sqlite")}), kj::WriteMode::CREATE);
      file->writeAll(kj::arrayPtr(page.data(), page.size()).asBytes());
    }
  }
}

}  // namespace coworkerd::data
