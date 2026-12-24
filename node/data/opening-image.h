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
      bool measuring, std::function<bool()> admitted, RunReplay run, ReopenKernel reopen = {})
      : local(local), holder(holder), job(std::move(job)), emptyPageSize(emptyPageSize),
        measuring(measuring), admitted(std::move(admitted)), run(std::move(run)),
        reopen(std::move(reopen)) {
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

  // Only a protected return may ask for the old owner's receipt.
  // O8 still requires an exact match in the selected listing before
  // asking the slot to clip its WAL under an exclusive kernel open.
  kj::Promise<void> restore(CachedPosition previous) {
    KJ_REQUIRE(!measuring && !previous.save && !pending && !job.staging && !candidate);
    auto request = job;
    auto serving = previous.serving;
    request.position = std::move(previous);
    auto reply = co_await run(std::make_shared<const ReplayJob>(std::move(request)));
    live();
    candidate = reply->candidate;
    if (candidate && candidate->position.term == serving)
      cursor = reply->cursor;
  }
  kj::Promise<void> persist(const state::Bucket& bucket) {
    live();
    KJ_REQUIRE(prepared && saved);
    if (!saved->endpoint) co_return;
    auto request = job;
    request.staging.reset();
    request.position = CachedPosition{bucket, job.owner, job.term, *saved};
    co_await run(std::make_shared<const ReplayJob>(std::move(request)));
    live();
  }
  std::optional<LocalCheckpoint> recorded() override {
    live();
    return candidate;
  }
  kj::Promise<std::optional<PinnedImage>> truncateAndVerify(LocalPosition position) override {
    live();
    KJ_REQUIRE(candidate.has_value() && candidate->position == position && candidate->endpoint &&
        !measuring && !job.staging && !pending && !synced);
    std::optional<PinnedImage> pin;
    if (reopen) {
      if (!cursor || cursor->tip.through != position.through || cursor->checksum != position.checksum ||
          cursor->tip.pageSize != candidate->endpoint->pageSize) co_return std::nullopt;
      pin = co_await reopen(position, *cursor);
    } else {
      pin = co_await local.truncateAndVerify(position);
    }
    live();
    if (!pin || !pin->pages || pin->pageSize != candidate->endpoint->pageSize ||
        pin->pageCount != candidate->endpoint->pageCount) co_return std::nullopt;
    endpoint = candidate->endpoint;
    ends.emplace(position.through, ChainEnd{pin->pageSize, position.checksum});
    job.point = position;
    job.pageSize = pin->pageSize;
    job.pageCount = pin->pageCount;
    // Stage exactly the bytes that O8 hashes. The prefix also needs a
    // complete private image when there are no newer logs to replay.
    auto pages = [this, read = std::move(pin->pages)](
        uint32_t first, uint32_t count, ltx::Page visit) -> kj::Promise<void> {
      live();
      KJ_REQUIRE(first && first <= job.pageCount && count && count <= job.pageCount - first + 1);
      const auto width = job.pageSize;
      const auto lock = 0x40000000u / width + 1;
      ReplayJob::Seed batch{first, std::string(size_t(count) * width, 0)};
      co_await read(first, count, [&](uint32_t n, std::string_view bytes) {
        visit(n, bytes);
        if (n >= first && n - first < count && n != lock && bytes.size() == width)
          bytes.copy(batch.bytes.data() + size_t(n - first) * width, width);
      });
      live();
      auto request = job;
      request.seed = std::move(batch);
      auto reply = co_await run(std::make_shared<const ReplayJob>(std::move(request)));
      live();
      KJ_REQUIRE(bool(reply->staging) && (!job.staging || job.staging == reply->staging));
      job.staging = reply->staging;
    };
    co_return PinnedImage{job.pageSize, job.pageCount, std::move(pages)};
  }
  void reset() override {
    live();
    KJ_REQUIRE(!measuring && !synced && !prepared);
    candidate.reset();
    cursor.reset();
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
        RecoveredImage{recovered, std::move(sidecar)}, synced->staging,
        candidate ? std::optional(candidate->position) : std::nullopt,
        reopen && candidate && candidate->position == job.point ? cursor : std::nullopt);
    logsForOwner = std::make_shared<const std::vector<ListedObject>>(logs.begin(), logs.end());
  }
  // An ordered tree reset can retire a ledger without advancing it.
  // The owner retains O8's private immutable image, never the process's
  // writable SQLite file. Publish the same evidence to the new slot.
  void reuse(std::shared_ptr<const ReplayResult> prior, LocalCheckpoint check,
      const std::vector<ListedObject>& logs) {
    live();
    KJ_REQUIRE(!measuring && !image && !saved && !job.staging && !candidate && !prior->physical &&
        prior->history.database() == job.db && verifiedPosition(prior->history) == check.position &&
        logs.size() == prior->history.plan().logs.size(), "different verified facet");
    job.point = check.position;
    saved = std::move(check);
    image = std::move(prior);
    logsForOwner = std::make_shared<const std::vector<ListedObject>>(logs);
    serve();
  }
  void serve() override {
    live();
    KJ_REQUIRE(bool(image) && !prepared);
    prepared = true;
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
  ReopenKernel reopen;
  std::optional<WalCursor> cursor;
  bool pending = false, prepared = false;
  size_t pages = 0;
  std::optional<VerifiedEndpoint> endpoint;
  FileEnds ends;
  int64_t fileTime = 0;
  std::shared_ptr<const ReplayReply> synced;
  std::optional<LocalCheckpoint> saved, candidate;
  ltx::Sidecar sidecar{};
  std::shared_ptr<const ReplayResult> image;
  std::shared_ptr<const std::vector<ListedObject>> logsForOwner;

  void live() const { KJ_REQUIRE(openAndLeased(job.term), "expired database installation"); }
};

}  // namespace coworkerd::data
