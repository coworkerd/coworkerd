#pragma once

#include "owner-registration.h"
#include "owner-maintenance.h"
#include "owner-delivery.h"
#include "object-size.h"
#include "open-boundary.h"
#include "recovered-position.h"

#include <deque>

namespace coworkerd::data {

// The owner and its uploader use one recovered position and one immutable
// history. Keep the store, log and publication source alive through the last
// asynchronous upload. Destruction is in the reverse order of these borrows.
class OwnerStream {
public:
  OwnerStream(const VerifiedHistory& image, TermRecord record, std::optional<FacetName> name,
      ShardOpenings& holder, ObjectStore& objects, const state::Bucket& expected,
      OwnerIO& io, NodeUploadBudget& budget, PendingLimits limits, UploadPolicy policy,
      PublicationHooks hooks, RecoveredImage recovered, std::span<const ListedObject> capture,
      std::function<bool()> authority = {}, WriteOwnerFile persist = {},
      std::shared_ptr<OwnerDelivery> outbound = {})
      : files(std::move(persist)), history(recoveredSize(image.database(), record, holder, recovered.database)),
        store(makeUploadStore(objects, state::formatOnlyBody(expected.format))),
        registered(io, objects, expected.format, holder, image.database(), record, name, hooks.latest),
        log(image.database(), record, recovered.database, std::move(recovered.sidecar), limits,
            registered, ltx::checksums(), budget),
        source(image.database(), record, std::move(name), recovered.database, holder, log, registered,
            registered.bind(std::move(hooks)), [this](const FileKey& file, uint64_t previous) {
          if (files) coverage.push_back({file, previous});
        }),
        writer(image.database(), {WRITE_GENERATION, record.number}, policy, *store, source,
            ltx::codec(), bucketReadRules(), ltx::checksums()),
        maintenance(source, writer, policy, [this] { return saveCoverage(); }) {
    const auto& position = recovered.database;
    KJ_REQUIRE(position.through == image.plan().through && image.checksum() == position.checksum,
        "different recovered history");
    if (auto& boundary = image.boundary()) {
      KJ_REQUIRE(position.pageSize == boundary->pageSize && position.pageCount == boundary->pageCount,
          "different recovered image");
    }
    std::vector<ListedObject> logs;
    auto prefix = databasePrefix(image.database());
    for (const auto& item: capture) {
      KJ_REQUIRE(item.key.starts_with(prefix), "foreign opening directory");
      auto file = parseFileName(std::string_view(item.key).substr(prefix.size()));
      if (file && (file->kind == File::SMALL_LOG || file->kind == File::MERGED_LOG) &&
          (!image.plan().snapshot || file->end > image.plan().snapshot->end)) {
        logs.push_back(item);
      }
    }
    source.firstOpen(writer, logs, image.plan());
    registered.requireAuthority(std::move(authority));
    registered.persistWith(files);
    if (outbound) registered.routeTo({
      [outbound](std::string name, const Commit& commit, bool prefix) {
        return outbound->send(std::move(name), commit, prefix);
      },
      [outbound](std::string name, const Database& db, Term term, uint64_t through) {
        outbound->uploaded(std::move(name), db, term, through);
      }
    });
  }
  KJ_DISALLOW_COPY_AND_MOVE(OwnerStream);
  OwnerLog& owner() { return log; }
  SizeHistory& sizes() { return history; }
  uint64_t recordBytes(uint64_t frameBytes) const {
    return files ? ownerRecordBytes(frameBytes) : frameBytes;
  }
  bool accepting() const { return !stopped; }
  uint64_t checksumAt(uint64_t through) const { return registered.checksumAt(through); }
  bool checkpointable(uint64_t through, uint64_t checksum) const {
    return accepting() && !history.writesPending() && history.current().through == through &&
        registered.matches(through, checksum);
  }

  OwnerMaintenance& startMaintenance(kj::Timer& timer, OwnerMaintenance::Report report) {
    return maintenance.start(timer, std::move(report));
  }

  void stop() {
    stopped = true;
    maintenance.stop();
    log.stopConfirming();
  }

  // One scheduled small-log range. The uploader may split between
  // commits. Observe completion only after contiguous coverage reaches
  // this range's end, even when an earlier PUT reply was lost.
  kj::Promise<void> publish(FileKey file, OpenObserve observe = {}) {
    return maintenance.exclusive([this, file = std::move(file), observe = std::move(observe)] {
      return publishRange(file, observe);
    });
  }

private:
  kj::Promise<void> publishRange(const FileKey& file, const OpenObserve& observe) {
    co_await saveCoverage();
    const auto& range = file.file;
    KJ_REQUIRE(range.kind == File::SMALL_LOG && range.start && range.start <= range.end &&
        source.prefixInBucket(file.database, range.term, range.start - 1));
    if (observe) co_await observe({"small-log-before", key(file), {}, 0, 0, range.end});
    auto current = co_await source.latest(range.term);
    KJ_REQUIRE(current, "superseded owner before upload");
    co_await writer.upload(file, {});
    co_await saveCoverage();
    KJ_REQUIRE(source.prefixInBucket(file.database, range.term, range.end), "unpublished owner range");
    if (observe) co_await observe({"small-log-after", key(file), {}, 0, 0, range.end});
  }

public:
  // A stopped log can still receive a settlement for a live grant.
  // Resample its endpoint on retry. An empty page is insufficient while
  // an admission, registration, flush or scheduled upload is outstanding.
  kj::Promise<void> drain() {
    KJ_REQUIRE(stopped && !publishing, "owner upload still active");
    publishing = true;
    KJ_DEFER(publishing = false);
    co_await maintenance.join();
    co_await saveCoverage();
    auto last = history.current().through;
    co_await source.drain(writer, last);
    co_await saveCoverage();
    auto& end = history.current();
    KJ_REQUIRE(end.through == last && log.drained(), "owner changed during drain");
    if (history.writesPending()) {
      KJ_REQUIRE(history.confirmed(end.database, end.term, last), "unsettled owner history");
    }
  }

private:
  // A request can split. Retain each exact accepted key across cancellation
  // and disk failures, even if the log has already freed the frames.
  kj::Promise<void> saveCoverage() {
    // The small-log path can run during a snapshot. Only the first
    // callback writes receipts. It also consumes any appended meanwhile.
    if (saving) co_return;
    saving = true;
    KJ_DEFER(saving = false);
    while (!coverage.empty()) {
      co_await files(coverage.front());
      coverage.pop_front();
    }
  }

  // A continuous holder may inherit an earlier cut after changing
  // partners. The recovered prefix is already entirely in the bucket.
  static DatabaseSize recoveredSize(const Database& db, const TermRecord& record,
      ShardOpenings& holder, const RecoveredDatabase& base) {
    Term owner{WRITE_GENERATION, record.number};
    auto cut = holder.answeredCut(db);
    KJ_REQUIRE(cut.has_value() && holder.cutAnswered(db, owner), "missing owner cut");
    return {db, owner, cut->start, base.through, base.pageSize, base.pageCount,
        uint64_t(base.pageSize) * base.pageCount};
  }

  bool stopped = false, publishing = false, saving = false;
  WriteOwnerFile files;
  std::deque<OwnerCoverage> coverage;
  SizeHistory history;
  std::unique_ptr<UploadStore> store;
  RegisteredOwner<ObjectStore> registered;
  OwnerLog log;
  OwnerPublication source;
  Uploader writer;
  OwnerMaintenance maintenance;
};

}  // namespace coworkerd::data
