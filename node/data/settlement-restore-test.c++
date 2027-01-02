#include "alarm-hints.h"
#include "node-opening.h"
#include "owner-files.h"
#include "ox-write-probe.h"
#include "restore-source.h"
#include "writer-admission.h"
#include "../durable-transaction.h"

namespace coworkerd::data {
namespace {

constexpr uint32_t WIDTH = 4096, STRIDE = WIDTH + 24;

struct Clock final: kj::Clock {
  int64_t ms = 9;
  kj::Date now() const noexcept override { return kj::UNIX_EPOCH + ms * kj::MILLISECONDS; }
};

struct Disk final: OwnerIO {
  OwnerFiles& files;
  explicit Disk(OwnerFiles& files): files(files) {}
  uint64_t recordBytes(const CommitFrames& data) const override { return ownerRecordBytes(data.frames.size()); }
  bool openAndLeased(const TermRecord&) const override { return true; }
  uint64_t monotonicMs() const override { return 1; }
  kj::Promise<void> waitUntil(uint64_t) override { return kj::NEVER_DONE; }
  RecordReader records() const override {
    return [this](uint64_t number) -> std::shared_ptr<const Commit> {
      auto entry = files.read(number);
      return entry ? std::make_shared<const Commit>(std::move(*entry)) : nullptr;
    };
  }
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
  const Term term{1};
  TermRecord owner{{ns, 0}, 1, {"owner", 1}, "one", std::string(32, 'd'), {}, 0};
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
  grant({db, {7, 1}, WIDTH, 1, 1, 1, 1});
  KJ_REQUIRE(gate.answer(admission::Action::COMMITTED, {7, 1}, true) == admission::Answer::ACCEPT);
  publish(1, wal.substr(32, STRIDE));

  clock.ms = 10;
  grant({db, {7, 2}, WIDTH, 1, 1, 2, 1, 1234});
  clock.ms = 30;
  KJ_REQUIRE(gate.answer(admission::Action::COMMITTED, {7, 2}, true) == admission::Answer::ACCEPT);
  clock.ms = 40;
  publish(2, wal.substr(32 + STRIDE));
  for (int64_t at: {9, 20, 29, 30}) {
    auto result = lookupRestore(RestoreBucket::from(objects), dir, db, at,
        7ull * 24 * 60 * 60 * 1000, [] { return true; }).wait(wait);
    uint32_t n = at < 30 ? 1 : 2;
    KJ_REQUIRE(result != nullptr && result->image.through == n, "wrong restore position", at, n);
    auto page = result->read(1);
    KJ_REQUIRE(page == wal.substr(32 + n * STRIDE - WIDTH, WIDTH), "wrong restored SQL page", at, n);
    if (at == 20 || at == 30) {
      auto file = dir.openFile(kj::Path({kj::str("at-", at, ".sqlite")}), kj::WriteMode::CREATE);
      file->writeAll(kj::arrayPtr(page.data(), page.size()).asBytes());
    }
  }
}

}  // namespace coworkerd::data
