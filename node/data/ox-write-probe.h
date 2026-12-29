#pragma once

#include "ox-local.h"
#include "owner-stream.h"
#include "owner-writes.h"
#include "append-transfer.h"

#include <fstream>

namespace coworkerd::data::probe {

using Disk = ProbeSlot;

inline OpenEvent commitEvent(std::string operation, const Commit& commit, std::string partner = {}) {
  return {std::move(operation), std::move(partner), {}, static_cast<uint64_t>(commit.payload.unixMs),
      commit.payload.frames.size(), commit.number, commit.preChecksum, commit.postChecksum,
      commit.payload.pageSize};
}

// One actual kernel delivery in the isolated fixture. The
// frame copy is private to the case and never goes on the event pipe.
struct Delivery final: OwnerIO {
  // What was flushed, in the place of the files.
  std::shared_ptr<std::map<uint64_t, std::shared_ptr<const Commit>>> written =
      std::make_shared<std::map<uint64_t, std::shared_ptr<const Commit>>>();
  RecordReader records() const override {
    return [files = written](uint64_t number) -> std::shared_ptr<const Commit> {
      auto found = files->find(number);
      return found == files->end() ? nullptr : found->second;
    };
  }
  kj::Promise<void> readFiles(std::function<void()> work) override {
    work();
    return kj::READY_NOW;
  }
  Disk& local;
  const kj::Directory& directory;
  const kj::ReadableFile& image;
  OpenObserve observe;
  PublicationPoint prefix;
  bool observeFlush;
  uint64_t number = 0, before = 0, after = 0;

  Delivery(Disk& local, const kj::Directory& directory, const kj::ReadableFile& image,
      OpenObserve observe, PublicationPoint prefix, bool observeFlush = false)
      : local(local), directory(directory), image(image), observe(std::move(observe)), prefix(std::move(prefix)),
        observeFlush(observeFlush) {}

  uint64_t recordBytes(const CommitFrames& data) const override { return data.frames.size(); }
  bool openAndLeased(const TermRecord& record) const override {
    return local.openAndLeased(record.number);
  }
  uint64_t monotonicMs() const override { return 1; }
  kj::Promise<void> waitUntil(uint64_t) override { return kj::NEVER_DONE; }
  kj::Promise<void> flush(const Commit& commit) override {
    KJ_REQUIRE(commit.database == prefix.image.database && commit.term == local.term);
    (*written)[commit.number] = std::make_shared<const Commit>(commit);
    number = commit.number;
    before = commit.preChecksum;
    after = commit.postChecksum;
    if (observe) co_await observe(commitEvent("commit", commit));
    auto path = prefix.image.through ? "delivered.frames" : (number == 1 ? "first.frames" : "second.frames");
    auto copy = directory.openFile(kj::Path({path}), kj::WriteMode::CREATE);
    copy->writeAll(kj::arrayPtr(commit.payload.frames.data(), commit.payload.frames.size()).asBytes());
    copy->sync();
    directory.sync();
    if (observeFlush) co_await observe(commitEvent("flush", commit));
  }
  std::string oldPage(uint64_t through, uint32_t page) override {
    KJ_REQUIRE(through == prefix.image.through && page && page <= prefix.image.pageCount);
    std::string bytes(prefix.image.pageSize, 0);
    auto buffer = kj::arrayPtr(reinterpret_cast<kj::byte*>(bytes.data()), bytes.size());
    KJ_REQUIRE(image.read(uint64_t(page - 1) * bytes.size(), buffer) == bytes.size());
    return bytes;
  }
  kj::Promise<void> ensureFacet(Database, Term) override { KJ_UNREACHABLE; }
  kj::Promise<void> send(std::string, const Commit&, bool) override { KJ_UNREACHABLE; }
  void uploaded(std::string, const Database&, Term, uint64_t) override { KJ_UNREACHABLE; }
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

  using BindSizes = std::function<ObjectSizeHooks(ObjectSizeHooks)>;
  GuardedWrite(const VerifiedHistory& image, const FileKey& cut, ShardOpenings& holder,
      OwnerStream& stream, const UploadPolicy& policy, kj::WaitScope& wait,
      std::string tenant = "fixture", bool fileOffer = true, BindSizes bind = {},
      const kj::Clock& clock = kj::systemPreciseCalendarClock())
      : history(stream.sizes()),
        sizes(cut.database.object, cut.file.term, tenant, bind ? bind(hooks(holder)) : hooks(holder)),
        writes(history, sizes, growth, stream.owner(),
            PublicationPolicy(ltxBlockEncoder(policy.singleRequestBytes)),
            [&stream](uint64_t frames) { return stream.recordBytes(frames); },
            image.plan().through ? OwnerWrites::Image::RECORDED : OwnerWrites::Image::NEW_SQLITE_FILE, clock) {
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
    // The standalone root probe has no catalog. Node tests bind the actual registry.
    h.facets = [](Object) -> kj::Promise<std::vector<Database>> { return std::vector<Database>{}; };
    h.local = [this](auto&) { return std::vector{history.current()}; };
    h.coldVersion = [this](auto& ns) { return growth.coldVersion(ns); };
    h.install = [this](auto& object, auto, auto, auto charges) {
      KJ_REQUIRE(charges.contains(0));
      std::vector<std::pair<uint32_t, uint64_t>> live;
      for (auto& [number, charge]: charges) live.emplace_back(number, charge.currentBytes);
      growth.loadVerifiedObject(object, live);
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
