#pragma once

#include "owner-publication.h"
#include "owner-files.h"

namespace coworkerd::data {

// The live writer and retained publisher both need the whole listing.
// Only a verified, strictly newer boundary rules out a deletion request.
template <class Objects, class Check>
kj::Promise<bool> pendingFacetRequest(Objects& objects, const Database& db, Term boundary, Check check) {
  auto prefix = facetIntentPrefix(db);
  bool pending = false;
  ListingProgress progress;
  std::string cursor;
  do {
    auto page = co_await objects.listPage(prefix, 1000, cursor);
    check();
    progress.advance(page.nextToken);
    requireStorage(page.commonPrefixes.empty(), "incomplete facet request listing");
    for (auto& item: page.objects) {
      requireStorage(item.key.starts_with(prefix), "unrelated facet request prefix");
      auto parsed = parseKey(item.key);
      auto intent = parsed ? std::get_if<FacetIntentKey>(&*parsed) : nullptr;
      if (!intent) continue;
      requireStorage(intent->database == db, "unrelated facet request");
      if (intent->term >= boundary) pending = true;
    }
    cursor = std::move(page.nextToken);
  } while (!cursor.empty());
  co_return pending;
}

// FacetRegistry allocates the immutable entry before first open. On
// flush, verify that exact number. A retry cannot allocate a new number,
// recreate an absent entry or change the original cut decision.
template <class Objects>
class RegisteredOwner final: public OwnerIO {
public:
  RegisteredOwner(OwnerIO& disk, Objects& objects, uint64_t format, ShardOpenings& holder,
      Database db, TermRecord record, std::optional<FacetName> name,
      std::function<kj::Promise<bool>(Term)> latest)
      : disk(disk), objects(objects), format(format), holder(holder), db(std::move(db)),
        term{record.number}, record(std::move(record)), name(std::move(name)),
        latest(std::move(latest)) {
    KJ_REQUIRE(bool(this->db.number) == this->name.has_value() && (!this->name || this->latest),
        "incomplete owner registration");
  }
  KJ_DISALLOW_COPY_AND_MOVE(RegisteredOwner);

  // Install after synchronous firstOpen, before the stream can escape
  // to a caller. A prepared stream cannot admit until its slot is served.
  void requireAuthority(std::function<bool()> check) { authorized = std::move(check); }
  void persistWith(WriteOwnerFile persist) { files = std::move(persist); }

  // The node installs the log port's transport before serving. A
  // standalone owner can still supply a complete OwnerIO on one loop.
  struct Outbound {
    std::function<kj::Promise<void>(std::string, const Commit&, bool)> send;
    std::function<void(std::string, const Database&, Term, uint64_t)> uploaded;
  };
  void routeTo(Outbound outbound) {
    KJ_REQUIRE(!remote.send && outbound.send && outbound.uploaded);
    remote = std::move(outbound);
  }

  PublicationHooks bind(PublicationHooks hooks) {
    hooks.registration = [this]() -> std::optional<LiveFacet> {
      if (!verified || !current()) return {};
      return LiveFacet{db, term, *name};
    };
    return hooks;
  }

  kj::Promise<void> ensureFacet(Database requested, Term epoch) override {
    KJ_REQUIRE(requested == db && epoch == term && name.has_value() && current());
    auto pending = checking.lock();
    if (!pending) {
      pending = std::make_shared<kj::ForkedPromise<void>>(verifyFacet().fork());
      checking = pending;
    }
    co_await pending->addBranch();
  }

private:
  // Only callers own the check. Cancelling one branch does not invalidate
  // a concurrent flush, and the next independent check reads fresh proof.
  std::weak_ptr<kj::ForkedPromise<void>> checking;
  kj::Promise<void> verifyFacet() {
    verified = false;
    auto cut = holder.answeredCut(db);
    KJ_REQUIRE(cut.has_value(), "facet without an answered cut");
    auto check = [&] {
      KJ_REQUIRE(current() && holder.answeredCut(db) == cut, "lost facet authority");
    };
    // Only the cut already answered for this holder can exclude a
    // delayed request. Its term can predate a change of partners.
    bool pending = co_await pendingFacetRequest(objects, db, cut->term, check);
    auto deleted = co_await facetMarkerPresent(objects, key(FacetKey{db, true}));
    check();
    if (deleted) mismatch();
    auto value = co_await objects.get(key(FacetKey{db, false}));
    check();
    requireStorage(value.status == 200, "cannot verify facet registration");
    auto entry = decodeFacet(value.bytes, format);
    requireStorage(entry.has_value() && entry->parent < db.number, "invalid facet registration");
    if (*entry != *name) mismatch();
    KJ_REQUIRE(!pending, "unresolved facet request");
    KJ_REQUIRE(co_await latest(term), "superseded facet owner");
    check();
    // A permanent mark can arrive during the entry or term read.
    deleted = co_await facetMarkerPresent(objects, key(FacetKey{db, true}));
    check();
    if (deleted) mismatch();
    verified = true;
  }

public:
  uint64_t checksumAt(uint64_t through) const {
    KJ_REQUIRE(through && through == flushed);
    return checksum;
  }

  RecordReader records() const override { return disk.records(); }
  kj::Promise<void> readFiles(std::function<void()> work) override { return disk.readFiles(std::move(work)); }
  uint64_t recordBytes(const CommitFrames& data) const override {
    return files ? ownerRecordBytes(data.frames.size()) : disk.recordBytes(data);
  }
  kj::Promise<void> flush(const Commit& commit) override {
    if (files) {
      KJ_REQUIRE(current() && commit.database == db && commit.term == term, "foreign owner record");
      co_await files(commit);
      KJ_REQUIRE(current(), "owner expired during file sync");
    }
    // Only now can the local index and its receipt observe this record.
    co_await disk.flush(commit);
    if (commit.number > flushed) {
      flushed = commit.number;
      checksum = commit.postChecksum;
    }
  }
  void flushFailed(const Commit& commit, const kj::Exception& error) override { disk.flushFailed(commit, error); }
  kj::Promise<void> send(std::string peer, const Commit& commit, bool prefix) override {
    if (remote.send) return remote.send(std::move(peer), commit, prefix);
    return disk.send(std::move(peer), commit, prefix);
  }
  void uploaded(std::string peer, const Database& scope, Term epoch, uint64_t through) override {
    if (remote.uploaded) return remote.uploaded(std::move(peer), scope, epoch, through);
    disk.uploaded(std::move(peer), scope, epoch, through);
  }
  uint64_t monotonicMs() const override { return disk.monotonicMs(); }
  kj::Promise<void> waitUntil(uint64_t deadline) override { return disk.waitUntil(deadline); }
  bool mayConfirm() const override { return disk.mayConfirm(); }
  void writesPending(bool value) override { disk.writesPending(value); }
  bool openAndLeased(const TermRecord& owner) const override { return owner == record && current(); }
  bool leaseHeld(const TermRecord& owner) const override { return openAndLeased(owner) && disk.leaseHeld(record); }
  std::string oldPage(uint64_t through, uint32_t page) override { return disk.oldPage(through, page); }

private:
  OwnerIO& disk;
  Objects& objects;
  uint64_t format;
  ShardOpenings& holder;
  Database db;
  Term term;
  TermRecord record;
  std::optional<FacetName> name;
  std::function<kj::Promise<bool>(Term)> latest;
  std::function<bool()> authorized;
  WriteOwnerFile files;
  Outbound remote;
  bool verified = false;
  uint64_t flushed = 0, checksum = 0;

  bool current() const {
    return (!authorized || authorized()) && holder.owns(db, term) && disk.openAndLeased(record);
  }
  [[noreturn]] static void mismatch() {
    auto error = KJ_EXCEPTION(FAILED, "facet replaced or permanently deleted");
    markFacetMismatch(error);
    kj::throwFatalException(kj::mv(error));
  }
};

}  // namespace coworkerd::data
