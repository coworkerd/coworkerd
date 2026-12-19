#pragma once

#include "ox-peer-probe.h"
#include "open-image.h"
#include "partner-publication.h"
#include "bucket-terms.h"

#include <kj/thread.h>

namespace coworkerd::data::probe {

// A new process with no owner, no open image and no event pipe from the
// former owner. The fixture has one root and one served registration.
class Drain final: public Receipt {
public:
  Drain(const Commit& entry, const kj::Directory& directory, const kj::Directory& journal,
      PartnerPublication<ObjectStore>& writer, ObjectStore& objects, ObjectStoreConfig config,
      OpenObserve observe)
      : Receipt(entry.database, entry.term, directory, journal), entry(entry), writer(writer),
        objects(objects), config(std::move(config)), observe(std::move(observe)) {}

  kj::Promise<PartnerListingPage> listDatabase(Database db, std::string cursor) override {
    KJ_REQUIRE(db == entry.database);
    if (cursor.empty()) progress = {};
    else KJ_REQUIRE(cursor == continuation);
    auto prefix = databasePrefix(db);
    // Force pagination across the snapshot, cut and any lost create.
    auto page = co_await objects.listPage(prefix, 1, std::move(cursor));
    progress.advance(page.nextToken);
    KJ_REQUIRE(page.commonPrefixes.empty());
    PartnerListingPage result;
    for (auto& object: page.objects) {
      KJ_REQUIRE(object.key.starts_with(prefix));
      result.files.push_back({object.key.substr(prefix.size()), std::move(object.etag), object.size});
    }
    continuation = result.next = std::move(page.nextToken);
    co_return result;
  }

  kj::Promise<std::optional<PartnerImage>> verifyChain(PartnerPosition pos,
      std::vector<PartnerListedFile> files) override {
    KJ_REQUIRE(pos.database == entry.database && pos.shard == entry.shard &&
        pos.term == entry.term && pos.through == entry.number - 1);
    auto pair = kj::newPromiseAndCrossThreadFulfiller<std::optional<PartnerImage>>();
    kj::Thread worker([config = config, pos = std::move(pos), files = std::move(files),
        done = kj::mv(pair.fulfiller)]() mutable {
      try {
        auto point = readPartnerPrefix(std::move(config), std::filesystem::current_path(),
            pos.database, pos.term, pos.through, files, [] {});
        std::optional<PartnerImage> image;
        if (point) image = PartnerImage{point->image.through, point->checksum, point->image.pageSize};
        done->fulfill(std::move(image));
      } catch (...) {
        done->reject(kj::getCaughtExceptionAsKj());
      }
    });
    auto image = co_await pair.promise;
    KJ_REQUIRE(image.has_value() && image->through == entry.number - 1 &&
        image->pageSize == entry.payload.pageSize, "unexpected fixture boundary");
    verified = true;
    co_return image;
  }

  kj::Promise<void> ensureHint(AlarmHint hint) override {
    auto name = key(hint);
    KJ_REQUIRE(hint.commit == entry.number && !hint.dueUnixMs);
    // O6 has checked the predecessor against the held record at this point.
    KJ_REQUIRE(verified);
    co_await event("partner-recovered");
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
  ObjectStore& objects;
  ObjectStoreConfig config;
  ListingProgress progress;
  std::string continuation;
  OpenObserve observe;
  bool verified = false, published = false;
};

inline void drainPartner(const Database& db, const Shard& shard, Term epoch, const state::Bucket& expected,
    ObjectStore& objects, ObjectStoreConfig config, kj::WaitScope& wait,
    OpenBoundary::Check check, OpenObserve observe) {
  TermChecks checks{};
  checks.marker = check;
  checks.active = []() -> kj::Promise<bool> { return true; };
  checks.retired = [](std::string) -> kj::Promise<bool> { return false; };
  checks.live = [] { return true; };
  BucketTerms<ObjectStore, TermCodecs> terms(objects, {expected.format}, shard, partner, checks);
  auto term = terms.latest(shard).wait(wait);
  KJ_REQUIRE(term.has_value() && term->number == epoch.number && term->partners == std::vector{partner.nodeId} &&
      !terms.ended(shard, epoch.number).wait(wait), "foreign partner term");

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
  auto live = [] { return true; };
  auto hints = std::make_shared<NamespaceRevocations>()->makeHintStore(objects, shard.namespaceId,
      state::formatOnlyBody(expected.format), live, 1);
  constexpr uint64_t limit = 68u << 20;
  PartnerFacetReads marks(objects);
  PartnerPublication<ObjectStore> writer(marks, *hints, db, shard, epoch, limit,
      {std::move(check), live, [] { return PartnerNamespace{PartnerNamespace::REGISTERED, 1}; }});
  Drain disk(entry, directory, *journal, writer, objects, std::move(config), std::move(observe));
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
