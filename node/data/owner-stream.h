#pragma once

#include "owner-registration.h"
#include "owner-maintenance.h"
#include "owner-delivery.h"
#include "object-size.h"
#include "open-boundary.h"
#include "recovered-position.h"
#include "replay-job.h"
#include "upload-test-policy.h"

namespace coworkerd::data {

// The owner and its uploader use one recovered position and one immutable
// history. Keep the store, log and publication source alive through the last
// asynchronous upload. Destruction is in the reverse order of these borrows.
template <class Objects>
class OwnerStreamFor {
public:
  OwnerStreamFor(const VerifiedHistory& image, TermRecord record, std::optional<FacetName> name,
      ShardOpenings& holder, Objects& objects, const state::Bucket& expected,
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
            registered.bind(std::move(hooks))),
        writer(image.database(), record.number, policy, *store, source,
            ltx::codec(), bucketReadRules(), ltx::checksums()),
        maintenance(source, writer, policy) {
    if (files) source.persistWith([this](const FileKey& file, uint64_t previous) {
      return files(OwnerCoverage{file, previous});
    });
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
    // Exercise the same boundary miss as local reuse after a real process
    // restart. Only discard cache entries, never bypass image verification.
    if (testUploadTipOnly()) {
      source.firstOpen(writer, logs, image.plan());
    } else {
      source.firstOpen(writer, logs, image.plan(), image.fileEnds());
    }
    if (!recovered.sweep) writer.swept();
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
  KJ_DISALLOW_COPY_AND_MOVE(OwnerStreamFor);
  OwnerLog& owner() { return log; }
  SizeHistory& sizes() { return history; }
  uint64_t smallLogs() const { return writer.smallLogs(); }
  uint64_t recordBytes(uint64_t frameBytes) const {
    return files ? ownerRecordBytes(frameBytes) : frameBytes;
  }
  bool cacheReady() const {
    const auto& last = history.current();
    return !stopped && !publishing && !maintenance.busy() && !history.writesPending() &&
        !log.pending().count && log.publication().released == last.through && source.settledAt(last.through);
  }
  // The state for the next term of this owner, or why that one has to read
  // the bucket.
  std::variant<CarriedDatabase, const char*> carry(const File& cut) const {
    auto& end = history.current();
    if (publishing || maintenance.busy() || history.writesPending() || log.answering() || log.granted() ||
        log.pending().count || log.publication().released != end.through || !source.atRest(end.through))
      return "records without an answer from the store";
    auto chosen = writer.selected();
    if (auto reason = std::get_if<const char*>(&chosen)) return *reason;
    auto& files = std::get<Uploader::Selected>(chosen);
    if (files.plan.through != end.through) return "an upload outside the plan";
    LocalPosition position{};
    std::optional<PageBoundary> last;
    if (end.through) {
      auto& known = source.fileEnds();
      if (known.empty() || known.rbegin()->first != end.through) return "an unknown endpoint";
      position = {files.plan.logs.empty() ? files.plan.snapshot->term : files.plan.logs.back().term,
          end.through, known.rbegin()->second.checksum};
      last = PageBoundary{end.database, position.term, end.through, end.pageSize, end.pageCount};
    }
    RecoveredImage image{recoverPosition(position, end.pageSize, end.pageCount, ltx::checksums()),
        {end.pageSize, log.pageChecksums()}, files.sweep};
    image.database.sidecarKept = true;
    auto result = std::make_shared<const ReplayResult>(VerifiedHistory::continued(end.database,
        std::move(files.plan), position.checksum, std::move(last), source.fileEnds()), std::move(image), ReplayFd{});
    return CarriedDatabase{cut, std::move(result), std::move(files.logs)};
  }
  bool accepting() const { return !stopped; }
  uint64_t checksumAt(uint64_t through) const { return registered.checksumAt(through); }

  OwnerMaintenance& startMaintenance(kj::Timer& timer, OwnerMaintenance::Report report) {
    return maintenance.start(timer, std::move(report));
  }

  void stop() {
    close();
    log.stopConfirming();
  }
  // No more commits and no more maintenance. Writes that wait for their
  // answer still get it, from publish().
  void close() {
    stopped = true;
    maintenance.stop();
  }
  // Uploads what has landed. Every write in it is confirmed by that.
  kj::Promise<void> publish() {
    KJ_REQUIRE(stopped && !publishing, "owner upload still active");
    publishing = true;
    KJ_DEFER(publishing = false);
    co_await maintenance.join();
    co_await source.saveCoverage();
    co_await source.publish(writer);
  }

  // An expired owner cannot run a final upload. Wait for the existing
  // publication jobs before settling its receipts and releasing the slot.
  kj::Promise<void> joinMaintenance() { return maintenance.join(); }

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
    co_await source.saveCoverage();
    const auto& range = file.file;
    KJ_REQUIRE(range.kind == File::SMALL_LOG && range.start && range.start <= range.end &&
        source.prefixInBucket(file.database, range.term, range.start - 1));
    if (observe) co_await observe({"small-log-before", key(file), {}, 0, 0, range.end});
    auto current = co_await source.latest(range.term);
    KJ_REQUIRE(current, "superseded owner before upload");
    co_await writer.upload(file, {});
    co_await source.saveCoverage();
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
    co_await source.saveCoverage();
    auto last = history.current().through;
    co_await source.drain(writer, last);
    co_await source.saveCoverage();
    auto& end = history.current();
    KJ_REQUIRE(end.through == last && log.drained(), "owner changed during drain");
    if (history.writesPending()) {
      KJ_REQUIRE(history.confirmed(end.database, end.term, last), "unsettled owner history");
    }
  }

private:
  // A continuous holder may inherit an earlier cut after changing
  // partners. The recovered prefix is already entirely in the bucket.
  static DatabaseSize recoveredSize(const Database& db, const TermRecord& record,
      ShardOpenings& holder, const RecoveredDatabase& base) {
    Term owner{record.number};
    auto cut = holder.answeredCut(db);
    KJ_REQUIRE(cut.has_value() && holder.cutAnswered(db, owner), "missing owner cut");
    return {db, owner, cut->start, base.through, base.pageSize, base.pageCount,
        uint64_t(base.pageSize) * base.pageCount};
  }

  bool stopped = false, publishing = false;
  WriteOwnerFile files;
  SizeHistory history;
  std::unique_ptr<UploadStore> store;
  RegisteredOwner<Objects> registered;
  OwnerLog log;
  OwnerPublication source;
  Uploader writer;
  OwnerMaintenance maintenance;
};

using OwnerStream = OwnerStreamFor<ObjectStore>;

}  // namespace coworkerd::data
