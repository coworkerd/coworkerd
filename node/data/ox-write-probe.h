#pragma once

#include "ox-local.h"
#include "owner-stream.h"
#include "owner-writes.h"
#include "append-transfer.h"

#include <fstream>

namespace coworkerd::data::probe {

using Disk = ProbeSlot;

// One actual kernel delivery in the isolated fixture. The
// frame copy is private to the case and never goes on the event pipe.
struct Delivery final: OwnerIO {
  Disk& local;
  const kj::Directory& directory;
  const kj::ReadableFile& image;
  OpenObserve observe;
  PublicationPoint prefix;
  uint64_t number = 0, before = 0, after = 0;

  Delivery(Disk& local, const kj::Directory& directory, const kj::ReadableFile& image,
      OpenObserve observe, PublicationPoint prefix)
      : local(local), directory(directory), image(image), observe(std::move(observe)), prefix(std::move(prefix)) {}

  uint64_t recordBytes(const CommitFrames& data) const override { return data.frames.size(); }
  bool openAndLeased(const TermRecord& record) const override {
    return local.openAndLeased({WRITE_GENERATION, record.number});
  }
  uint64_t monotonicMs() const override { return 1; }
  kj::Promise<void> waitUntil(uint64_t) override { return kj::NEVER_DONE; }
  kj::Promise<void> flush(const Commit& commit) override {
    KJ_REQUIRE(commit.database == prefix.image.database && commit.term == local.term);
    number = commit.number;
    before = commit.preChecksum;
    after = commit.postChecksum;
    if (observe) co_await observe({"commit", {}, {}, 0, 0, number, before, after, commit.payload.pageSize});
    auto path = prefix.image.through ? "delivered.frames" : (number == 1 ? "first.frames" : "second.frames");
    auto copy = directory.openFile(kj::Path({path}), kj::WriteMode::CREATE);
    copy->writeAll(kj::arrayPtr(commit.payload.frames.data(), commit.payload.frames.size()).asBytes());
    copy->sync();
    directory.sync();
  }
  std::string oldPage(uint64_t through, uint32_t page) override {
    KJ_REQUIRE(through == prefix.image.through && page && page <= prefix.image.pageCount);
    std::string bytes(prefix.image.pageSize, 0);
    auto buffer = kj::arrayPtr(reinterpret_cast<kj::byte*>(bytes.data()), bytes.size());
    KJ_REQUIRE(image.read(uint64_t(page - 1) * bytes.size(), buffer) == bytes.size());
    return bytes;
  }
  kj::Promise<void> ensureFacet(Database, Term) override { KJ_UNREACHABLE; }
  AppendSender* sender = nullptr;
  std::optional<kj::Promise<void>>* notification = nullptr;
  kj::Promise<void> send(std::string peer, const Commit& commit, bool prefixInBucket) override {
    KJ_REQUIRE(sender != nullptr);
    return sender->send(std::move(peer), commit, prefixInBucket);
  }
  void uploaded(std::string peer, const Database& db, Term term, uint64_t n) override {
    KJ_REQUIRE(sender != nullptr && notification != nullptr && n == number);
    notification->emplace(sender->uploaded(std::move(peer), db, term, n).eagerlyEvaluate(nullptr));
  }
};

// A guarded test starts the writer separately. Its synchronous WAL
// callback waits for the exact admission-live receipt. Only the test
// worker exchanges files in the case directory.
struct GuardedWrite {
  GrowthAccount growth;
  SizeHistory& history;
  ObjectSize sizes;
  OwnerWrites writes;
  KernelWrite request{};

  GuardedWrite(const VerifiedHistory& image, const FileKey& cut, ShardOpenings& holder,
      OwnerStream& stream, const UploadPolicy& policy, kj::WaitScope& wait,
      std::string tenant = "fixture", bool fileOffer = true)
      : history(stream.sizes()),
        sizes(cut.database.object, cut.file.term, tenant, hooks(holder)),
        writes(history, sizes, growth, stream.owner(),
            PublicationPolicy(ltxBlockEncoder(policy.singleRequestBytes)),
            [&stream](uint64_t frames) { return stream.recordBytes(frames); },
            image.plan().through ? OwnerWrites::Image::RECORDED : OwnerWrites::Image::NEW_SQLITE_FILE) {
    KJ_REQUIRE(history.current().database == cut.database && history.current().term == cut.file.term &&
        history.current().through == image.plan().through);
    growth.bindNamespace(cut.database.object.namespaceId, tenant);
    sizes.prepare().wait(wait);
    // The complete inventory installs cold balances. Move only this
    // database to the resident ledger before admitting the writer.
    growth.reopenEvictedDatabase(cut.database, history.current().charge()->currentBytes);
    if (fileOffer) readOffer(cut.database);
  }
  void readOffer(const Database& expected) {
    auto& db = request.database;
    auto& id = request.attempt;
    std::ifstream in("next.offer");
    in >> db.object.namespaceId >> db.object.objectId >> db.number >> id.open >> id.sequence
       >> request.pageSize >> request.previousPageCount >> request.finalPageCount
       >> request.firstFrame >> request.frameCount;
    KJ_REQUIRE(bool(in) && db == expected, "foreign WAL proposal");
  }

  ObjectSizeHooks hooks(ShardOpenings& holder) {
    ObjectSizeHooks h;
    h.current = [this, &holder](auto&, Term term, auto) {
      return holder.owns(history.current().database, term);
    };
    // This fixture provisions only the root and never creates facets.
    h.facets = [](Object) -> kj::Promise<std::vector<Database>> { return std::vector<Database>{}; };
    h.local = [this](auto&) { return std::vector{history.current()}; };
    h.coldVersion = [this](auto& ns) { return growth.coldVersion(ns); };
    h.install = [this](auto& object, auto, auto, auto charges) {
      KJ_REQUIRE(charges.size() == 1 && charges.contains(0));
      growth.loadVerifiedObject(object, {{0, charges.at(0).currentBytes}});
    };
    h.update = [this](auto& db, auto charge) {
      return growth.databaseBytes(db) == charge.currentBytes;
    };
    return h;
  }

  void settle() {
    enum class Outcome { COMMITTED, ROLLED_BACK, RECOVERY_REQUIRED };
    std::ifstream in("next.result");
    WriteAttempt id{};
    std::string result;
    in >> id.open >> id.sequence >> result;
    KJ_REQUIRE(bool(in) && id == request.attempt, "wrong WAL settlement");
    auto outcome = result == "committed" ? Outcome::COMMITTED :
        result == "rolled-back" ? Outcome::ROLLED_BACK : Outcome::RECOVERY_REQUIRED;
    KJ_REQUIRE(writes.settle(id, outcome) && outcome == Outcome::COMMITTED);
  }
};

}  // namespace coworkerd::data::probe
