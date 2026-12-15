#pragma once

#include "ox-peer-probe.h"
#include "open-image.h"
#include "partner-publication.h"
#include "bucket-terms.h"

namespace coworkerd::data::probe {

// A new process with no owner, no open image and no event pipe from the
// former owner. The fixture has one root and one served registration.
class Drain final: public Receipt {
public:
  Drain(const Commit& entry, const kj::Directory& directory, const kj::Directory& journal,
      PartnerPublication<ObjectStore>& writer, OpenObserve observe)
      : Receipt(entry.database, entry.term, directory, journal), entry(entry),
        writer(writer), observe(std::move(observe)) {}

  kj::Promise<void> ensureHint(AlarmHint hint) override {
    auto name = key(hint);
    KJ_REQUIRE(hint.commit == entry.number && !hint.dueUnixMs);
    co_await event("partner-hint-before", name);
    co_await writer.ensureHint(std::move(hint));
    co_await event("partner-hint-after", name);
  }

  kj::Promise<void> createSmallLog(FileKey file, std::string bytes) override {
    auto name = key(file);
    KJ_REQUIRE(file.file.start == entry.number && file.file.end == entry.number);
    co_await event("partner-log-before", name);
    co_await writer.createSmallLog(std::move(file), std::move(bytes));
    co_await event("partner-log-after", name);
    published = true;
  }

  kj::Promise<PartnerRecovery> trim(PartnerPosition pos, bool notice, uint64_t now) override {
    KJ_REQUIRE(published && !notice && pos.term == entry.term && pos.through == entry.number &&
        pos.database == entry.database && pos.shard == entry.shard);
    return journalFiles().trim(std::move(pos), false, now);
  }

  kj::Promise<void> event(std::string operation, std::string name = {}) {
    return observe({std::move(operation), std::move(name), {}, 0, 0, entry.number,
        entry.preChecksum, entry.postChecksum, entry.payload.pageSize});
  }

private:
  const Commit& entry;
  PartnerPublication<ObjectStore>& writer;
  OpenObserve observe;
  bool published = false;
};

inline std::vector<std::string> partnerNames(ObjectStore& objects, const Database& db, kj::WaitScope& wait) {
  auto prefix = databasePrefix(db);
  ListingProgress progress;
  std::vector<std::string> names;
  std::string cursor;
  do {
    // Force pagination across the snapshot, cut and any lost create.
    auto page = objects.listPage(prefix, 1, std::move(cursor)).wait(wait);
    progress.advance(page.nextToken);
    KJ_REQUIRE(page.commonPrefixes.empty());
    for (auto& object: page.objects) {
      KJ_REQUIRE(object.key.starts_with(prefix));
      auto name = object.key.substr(prefix.size());
      KJ_REQUIRE(names.empty() || names.back() < name);
      names.push_back(std::move(name));
    }
    cursor = std::move(page.nextToken);
  } while (!cursor.empty());
  return names;
}

inline void drainPartner(const Database& db, const Shard& shard, Term epoch, const state::Bucket& expected,
    ObjectStore& objects, kj::WaitScope& wait, OpenBoundary::Check check, OpenObserve observe) {
  TermChecks checks{};
  checks.marker = check;
  checks.live = [] { return true; };
  BucketTerms<ObjectStore, TermCodecs> terms(objects, {expected.format}, shard, partner, checks);
  auto term = terms.latest(shard).wait(wait);
  KJ_REQUIRE(term.has_value() && term->number == epoch.number && term->partners == std::vector{partner.nodeId} &&
      terms.start(shard, epoch.number).wait(wait) == Start::OPEN, "foreign partner term");

  auto fs = kj::newDiskFilesystem();
  const auto& directory = fs->getCurrent();
  auto journal = directory.openSubdir(kj::Path({"partner-records"}), kj::WriteMode::MODIFY);
  auto entry = [&] {
    PartnerFiles disk(*journal);
    auto row = disk.lookup({db, shard.number, epoch, 0});
    KJ_REQUIRE(row.has_value() && row->firstRetained > 1 && row->firstRetained == row->lastRetained &&
        row->notifiedThrough == row->uploadedThrough && !row->uploadedPageSize);
    auto c = disk.read(row->durable);
    KJ_REQUIRE(row->uploadedChecksum == c.preChecksum);
    return c;
  }();
  auto names = partnerNames(objects, db, wait);
  for (;;) {
    auto next = partnerNames(objects, db, wait);
    if (names == next) break;
    names = std::move(next);
  }
  auto image = directory.createTemporary();
  auto predecessor = stagePartnerPrefix(db, epoch, entry.number - 1, names,
      objects, *image, wait, [] {});
  KJ_REQUIRE(predecessor.has_value() && predecessor->image.through == entry.number - 1 &&
      predecessor->checksum == entry.preChecksum && predecessor->image.pageSize == entry.payload.pageSize,
      "unverified partner predecessor");

  auto live = [] { return true; };
  auto hints = makeHintStore(objects, state::formatOnlyBody(expected.format), live, 1,
      std::make_shared<NamespaceRevocations>());
  constexpr uint64_t limit = 68u << 20;
  PartnerFacetReads marks(objects);
  PartnerPublication<ObjectStore> writer(marks, *hints, db, shard, epoch, limit,
      {std::move(check), live, [] { return PartnerNamespace{PartnerNamespace::REGISTERED, 1}; }});
  Drain disk(entry, directory, *journal, writer, std::move(observe));
  disk.event("partner-recovered").wait(wait);
  PartnerLog log(partner.nodeId, disk, 30000, limit, ltx::codec());
  log.leavePermanently().wait(wait);
  PartnerFiles final(*journal);
  auto row = final.lookup({db, shard.number, epoch, 0});
  KJ_REQUIRE(final.admissionClosed() && row && row->uploadedThrough == entry.number &&
      row->notifiedThrough == entry.number - 1 && row->uploadedChecksum == entry.postChecksum &&
      !row->firstRetained && !row->lastRetained, "partner publication not settled");
  disk.event("partner-settled").wait(wait);
}

}  // namespace coworkerd::data::probe
