#pragma once

#include "replay-job.h"

namespace coworkerd::data {

// An unpublished installation on CONTROL. The shard owns the cut, even
// when an opener is cancelled and retried with a different local slot.
// The worker writes the same pages it sends to O8. The verified position
// reaches the public slot only after the worker and owner are both ready.
class OpeningImage final: public LocalDatabase {
public:
  OpeningImage(LocalDatabase& local, ShardOpenings& holder, ReplayJob job, uint32_t emptyPageSize,
      bool measuring, std::function<bool()> admitted, RunReplay run)
      : local(local), holder(holder), job(std::move(job)), emptyPageSize(emptyPageSize),
        measuring(measuring), admitted(std::move(admitted)), run(std::move(run)) {
    KJ_REQUIRE(this->job.current() && holder.owns(this->job.db, this->job.term));
  }

  bool openAndLeased(Term term) const override {
    return term == job.term && job.current() && holder.owns(job.db, term) &&
        local.openAndLeased(term) && admitted();
  }
  std::optional<File> sentCut(Term term) const override {
    KJ_REQUIRE(openAndLeased(term));
    return holder.pendingCut(job.db, term);
  }
  std::optional<File> answeredCut() const override {
    live();
    return holder.answeredCut(job.db);
  }
  void rememberCut(File cut) override {
    live();
    holder.remember({job.db, cut}, job.term);
    local.rememberCut(cut);
  }
  void acknowledgeCut(File cut) override {
    live();
    if (local.sentCut(job.term) != cut) local.rememberCut(cut);
    local.acknowledgeCut(cut);
    holder.answered({job.db, cut}, job.term);
  }

  void reset() override {
    live();
    KJ_REQUIRE(!measuring && !synced && !prepared);
    job.staging.reset();
    job.point = {};
    job.pageSize = emptyPageSize;
    job.pageCount = 0;
    endpoint.reset();
    ends.clear();
    pending = false;
    pages = 0;
  }

  kj::Promise<std::optional<ltx::Metadata>> read(kj::LowLevelAsyncIoProvider& io,
      FileKey file, ListedObject item, const ltx::Codec& codec, ltx::Page page) {
    live();
    KJ_REQUIRE(!pending && !synced && &codec == &ltx::codec());
    auto result = co_await streamSelected(io, job, file, item, measuring, std::move(page), run);
    live();
    if (!measuring && result) {
      auto& h = result->header;
      KJ_REQUIRE(bool(job.staging) && pages == result->index.size(), "incomplete page delivery");
      endpoint = VerifiedEndpoint{file, std::move(item.etag), item.size,
          result->trailer.postChecksum, h.pageSize, h.pageCount};
      fileTime = h.timestampMs;
      pending = true;
    }
    co_return result;
  }
  void stagePage(uint32_t n, std::string_view bytes) override {
    live();
    KJ_REQUIRE(!measuring && !pending && !synced && n && !bytes.empty());
    ++pages;
  }
  void finishFile(uint32_t size, uint32_t count) override {
    live();
    KJ_REQUIRE(pending && endpoint && endpoint->pageSize == size && endpoint->pageCount == count);
    auto& file = endpoint->key.file;
    job.point = {file.term, file.end, endpoint->checksum};
    // O8 calls finishFile only after checking the resulting page checksums.
    ends.emplace(file.end, ChainEnd{size, endpoint->checksum, count, fileTime});
    job.pageSize = size;
    job.pageCount = count;
    pending = false;
    pages = 0;
  }

  kj::Promise<void> checkpoint() override {
    live();
    KJ_REQUIRE(!measuring && !pending && !synced && !pages);
    synced = co_await run(std::make_shared<const ReplayJob>(job));
    live();
    KJ_REQUIRE(bool(synced) && synced->staging && synced->verified && !synced->metadata);
  }

  void save(LocalCheckpoint check, ltx::Sidecar sums) override {
    live();
    KJ_REQUIRE(bool(synced) && !saved && check.position == job.point &&
        check.endpoint.has_value() == endpoint.has_value());
    if (endpoint) {
      auto& a = *check.endpoint;
      auto& b = *endpoint;
      KJ_REQUIRE(a.key == b.key && a.etag == b.etag && a.bytes == b.bytes &&
          a.pageSize == b.pageSize && a.pageCount == b.pageCount && a.checksum == b.checksum &&
          sums.pageSize == b.pageSize, "opening evidence changed");
    } else {
      KJ_REQUIRE(!sums.pageSize && sums.checksums.empty() && !job.point.through);
      sums.pageSize = emptyPageSize;
    }
    KJ_REQUIRE(sums.pageSize == synced->verified->pageSize && sums.checksums == synced->verified->checksums,
        "staged image differs from the verified stream");
    saved = std::move(check);
    sidecar = std::move(sums);
  }

  void install(std::span<const ListedObject> logs, const ReadPlan& plan) {
    live();
    KJ_REQUIRE(saved.has_value() && !image && plan.through == saved->position.through &&
        logs.size() == plan.logs.size(), "incomplete first open");
    std::optional<PageBoundary> boundary;
    if (endpoint) {
      const File* end = plan.logs.empty() ? (plan.snapshot ? &*plan.snapshot : nullptr) : &plan.logs.back();
      KJ_REQUIRE(end && *end == endpoint->key.file, "unselected checkpoint");
      boundary = PageBoundary{job.db, job.point.term, job.point.through, job.pageSize, job.pageCount};
    }
    VerifiedHistory history(job.db, plan, job.point.checksum, std::move(boundary), std::move(ends));
    auto recovered = recoverPosition(job.point, job.pageSize, job.pageCount, ltx::checksums());
    image = std::make_shared<const ReplayResult>(std::move(history),
        RecoveredImage{recovered, std::move(sidecar)}, synced->staging);
    logsForOwner = std::make_shared<const std::vector<ListedObject>>(logs.begin(), logs.end());
  }
  void serve() override {
    live();
    KJ_REQUIRE(bool(image) && !prepared);
    prepared = true;
  }
  // The process still has this database open. What its former stream left
  // takes the place of everything that an opening reads and rebuilds.
  LocalPosition adopt(const CarriedDatabase& kept) {
    live();
    auto& history = kept.image->history;
    KJ_REQUIRE(!measuring && !synced && !image && !prepared && !job.staging && history.database() == job.db &&
        holder.answeredCut(job.db) == kept.cut, "unrelated kept database");
    auto position = verifiedPosition(history);
    saved = LocalCheckpoint{position, {}};
    if (auto& last = history.boundary()) {
      auto& plan = history.plan();
      auto file = plan.logs.empty() ? *plan.snapshot : plan.logs.back();
      auto item = std::ranges::find(kept.logs, key(FileKey{job.db, file}), &ListedObject::key);
      saved->endpoint = VerifiedEndpoint{{job.db, file}, {}, item == kept.logs.end() ? 0 : item->size,
          history.checksum(), last->pageSize, last->pageCount};
    }
    sidecar = kept.image->recovered.sidecar;
    logsForOwner = std::make_shared<const std::vector<ListedObject>>(kept.logs);
    job.point = position;
    image = kept.image;
    prepared = true;
    return position;
  }
  void evict() override { KJ_FAIL_REQUIRE("cannot evict a private installation"); }

  std::shared_ptr<const ReplayResult> result(LocalPosition position) const {
    live();
    KJ_REQUIRE(prepared && position == job.point);
    return image;
  }
  void publish() {
    live();
    KJ_REQUIRE(prepared && saved);
    auto cut = answeredCut();
    KJ_REQUIRE(cut.has_value());
    if (local.answeredCut() != cut) {
      local.rememberCut(*cut);
      local.acknowledgeCut(*cut);
    }
    local.save(std::move(*saved), image->recovered.sidecar);
    saved.reset();
  }
  const std::shared_ptr<const std::vector<ListedObject>>& window() const { return logsForOwner; }

private:
  LocalDatabase& local;
  ShardOpenings& holder;
  ReplayJob job;
  uint32_t emptyPageSize;
  bool measuring;
  std::function<bool()> admitted;
  RunReplay run;
  bool pending = false, prepared = false;
  size_t pages = 0;
  std::optional<VerifiedEndpoint> endpoint;
  FileEnds ends;
  int64_t fileTime = 0;
  std::shared_ptr<const ReplayReply> synced;
  std::optional<LocalCheckpoint> saved;
  ltx::Sidecar sidecar{};
  std::shared_ptr<const ReplayResult> image;
  std::shared_ptr<const std::vector<ListedObject>> logsForOwner;

  void live() const { KJ_REQUIRE(openAndLeased(job.term), "expired database installation"); }
};

}  // namespace coworkerd::data
