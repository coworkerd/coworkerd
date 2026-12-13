#include "restore.h"

#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>

namespace coworkerd::data {

std::optional<Bookmark> restorePoint(const Database& database, std::span<const KeptFile> page,
    int64_t targetUnixMs, std::optional<Bookmark> best) {
  if (best && best->database != database) throw std::invalid_argument("restore page changed database");
  for (const auto& entry : page) {
    // A cut can share its position with a log, but has no database image.
    if (entry.file.kind == File::CUT || entry.unixMs > targetUnixMs) continue;
    if (!best || entry.file.end > best->through) {
      best = Bookmark{database, entry.file.end, entry.postChecksum};
    }
  }
  return best;
}

namespace restore_detail {

kj::Promise<void> Capture::append(RestoreSource::Page page) {
  if (page.empty()) co_return;
  if (page.size() > PAGE_SIZE) throw std::length_error("oversized restore batch");
  co_await storage->append(std::move(page));
  ++pages;
}

kj::Promise<RestoreSource::Page> Capture::read(std::size_t index) const {
  auto page = co_await storage->read(index);
  if (page.empty() || page.size() > PAGE_SIZE) throw std::runtime_error("invalid restore scratch page");
  co_return page;
}

kj::Promise<bool> sameListing(const Capture& a, const Capture& b) {
  // Compare every name, including unknown ones. Page boundaries and store
  // dates may advance. The second complete scan supplies the evidence.
  std::size_t next = 0, offset = 0;
  RestoreSource::Page previous;
  for (std::size_t i = 0; i < b.pages; ++i) {
    auto page = co_await b.read(i);
    for (const auto& row : page) {
      if (offset == previous.size()) {
        if (next == a.pages) co_return false;
        previous = co_await a.read(next++);
        offset = 0;
      }
      const auto& x = previous[offset++].object;
      const auto& y = row.object;
      if (x.key != y.key || x.etag != y.etag || x.lastModifiedUnixMs != y.lastModifiedUnixMs) co_return false;
    }
  }
  co_return next == a.pages && offset == previous.size();
}

kj::Promise<void> appendPage(Capture& capture, ObjectListingPage& page, std::string_view prefix,
    std::string& last) {
  if (!page.commonPrefixes.empty()) throw std::runtime_error("incomplete restore directory");
  RestoreSource::Page batch;
  for (auto& item : page.objects) {
    if (!item.key.starts_with(prefix)) throw std::runtime_error("restore listing outside database");
    item.key.erase(0, prefix.size());
    if ((capture.pages || !batch.empty()) && item.key <= last)
      throw std::runtime_error("unordered restore listing");
    last = item.key;
    item.pageDateUnixMs = page.dateUnixMs;
    batch.push_back({std::move(item), parseFileName(last)});
    if (batch.size() == PAGE_SIZE) {
      co_await capture.append(std::move(batch));
      batch.clear();
    }
  }
  co_await capture.append(std::move(batch));
}

// The skeleton planner accepts the two groups in one pass. The shared
// planner resolves boundaries first so even a sparse covered history fits.
template <class Planner>
void beginLogs(Planner& planner) {
  if constexpr (requires { planner.beginLogs(); }) planner.beginLogs();
}

template <class Failure>
void checkLimit(const Failure& error) {
  if constexpr (requires { Failure::LIMIT; }) {
    if (error.reason == Failure::LIMIT) throw std::length_error("restore plan exceeds the reader budget");
  }
}

kj::Promise<std::optional<ReadPlan>> planFiles(ReadPlanner& planner, const Capture& capture,
    Evidence* evidence, uint64_t lastEligible) {
  for (bool logs : {false, true}) {
    if (logs) beginLogs(planner);
    for (std::size_t i = 0; i < capture.pages; ++i) {
      auto page = co_await capture.read(i);
      for (const auto& row : page) {
        if (!row.file) continue;
        const auto& file = *row.file;
        if (logs != (file.kind == File::SMALL_LOG || file.kind == File::MERGED_LOG)) continue;
        if (evidence) {
          evidence->latest = std::max(evidence->latest, file.term);
          if (file.kind == File::SNAPSHOT) evidence->snapshots.include(i);
          if (file.kind == File::MERGED_LOG) evidence->merges.include(i);
        }
        if (row.replayOnly && file.end >= lastEligible) continue;
        std::string_view name = row.object.key;
        planner.add({&name, 1});
      }
    }
  }
  auto result = planner.finish();
  if (auto* error = std::get_if<ReadFailure>(&result)) {
    checkLimit(*error);
    co_return std::nullopt;
  }
  co_return std::get<ReadPlan>(std::move(result));
}

kj::Promise<std::optional<RestoreRequest>> resolve(RestoreSource& source, std::unique_ptr<ReadPlanner> directory,
    std::unique_ptr<ReadPlanner> retained, Database database, std::variant<int64_t, Bookmark> requested,
    Capture listing, CoverFiles covers) {
  Evidence evidence{listing};
  {
    auto plan = co_await planFiles(*directory, listing, &evidence, 0);
    if (!plan) co_return std::nullopt;
    for (const auto& item : plan->excluded) evidence.excluded.insert(fileName(item.file));
    evidence.cuts = std::move(plan->cutChain);
    directory.reset();
  }

  auto bookmark = std::get_if<Bookmark>(&requested);
  auto target = std::get_if<int64_t>(&requested);
  uint64_t lastEligible = 0;
  Capture candidates{source.newScratch()};
  for (std::size_t i = 0; i < listing.pages; ++i) {
    auto page = co_await listing.read(i);
    std::vector<ListedFile> files;
    std::vector<RestoreSource::Row*> rows;
    for (auto& row : page) {
      if (!row.file || row.file->kind == File::CUT || evidence.excluded.contains(row.object.key)) continue;
      files.push_back({*row.file, row.object.lastModifiedUnixMs, row.object.pageDateUnixMs});
      rows.push_back(&row);
    }
    RestoreSource::Page kept;
    for (std::size_t start = 0; start < files.size();) {
      // A wide page can span too many competing merges. Retry a smaller
      // query over the same evidence. A single-file overflow fails closed.
      auto batch = std::span<const ListedFile>(files).subspan(start);
      auto filter = co_await covers(batch, evidence);
      while (!filter) {
        batch = batch.first(batch.size() / 2);
        filter = co_await covers(batch, evidence);
      }
      for (auto& item : batch) {
        auto& row = *rows[start++];
        const auto& file = item.file;
        const auto& name = row.object.key;
        if (filter->unavailable.contains(name) || (bookmark && file.end > bookmark->through)) continue;
        const auto& listed = row.object.etag;
        auto tag = '"' + listed + '"';
        if (listed.empty() || !ObjectStore::strongETag(tag)) co_return std::nullopt;
        FileKey key{database, file};
        row.end = co_await source.inspect(std::move(key), tag);
        if (target && row.end.unixMs > *target) continue;
        row.replayOnly = filter->replayOnly.contains(name);
        if (!row.replayOnly) lastEligible = std::max(lastEligible, file.end);
        kept.push_back(std::move(row));
      }
    }
    co_await candidates.append(std::move(kept));
  }
  if (!lastEligible) co_return std::nullopt;
  listing.storage.reset();

  // A kept intermediate can bridge a gap but cannot supply an expired
  // endpoint. Only retain metadata for files selected by the bounded plan.
  auto replay = co_await planFiles(*retained, candidates, nullptr, lastEligible);
  if (!replay) co_return std::nullopt;
  retained.reset();
  std::map<std::string, std::optional<RestoreSource::End>> ends;
  if (replay->snapshot) ends.try_emplace(fileName(*replay->snapshot));
  for (const auto& file : replay->logs) ends.try_emplace(fileName(file));
  for (std::size_t i = 0; i < candidates.pages; ++i) {
    auto page = co_await candidates.read(i);
    for (const auto& row : page) {
      auto found = ends.find(row.object.key);
      if (found != ends.end()) found->second = row.end;
    }
  }
  std::optional<Bookmark> point;
  auto accept = [&](const File& file) {
    const auto& end = ends.at(fileName(file)).value();
    if (point && file.start == point->through + 1 && end.preChecksum != point->checksum) return false;
    KeptFile kept{file, end.unixMs, end.postChecksum};
    point = restorePoint(database, {&kept, 1}, target ? *target : INT64_MAX, point);
    return true;
  };
  if (replay->snapshot && !accept(*replay->snapshot)) co_return std::nullopt;
  for (const auto& log : replay->logs) if (!accept(log)) co_return std::nullopt;
  if (!point || (bookmark && *bookmark != *point)) co_return std::nullopt;
  co_return RestoreRequest{database.object.namespaceId, std::move(requested), *point};
}

}  // namespace restore_detail
}  // namespace coworkerd::data
