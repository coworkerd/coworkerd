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

bool sameListing(std::span<const ListedObject> a, std::span<const ListedObject> b) {
  // Page boundaries and store time may advance between scans. A change
  // to the file itself invalidates the earlier evidence.
  return std::ranges::equal(a, b, [](const ListedObject& x, const ListedObject& y) {
    return x.key == y.key && x.etag == y.etag && x.lastModifiedUnixMs == y.lastModifiedUnixMs;
  });
}

void appendPage(std::vector<ListedObject>& entries, ObjectListingPage& page, std::string_view prefix) {
  if (!page.commonPrefixes.empty()) throw std::runtime_error("incomplete restore directory");
  if (page.objects.size() > MAX_RESTORE_NAMES - entries.size())
    throw std::length_error("too many names in restore directory");
  for (auto& item : page.objects) {
    if (!item.key.starts_with(prefix)) throw std::runtime_error("restore listing outside database");
    item.key.erase(0, prefix.size());
    if (!entries.empty() && item.key <= entries.back().key)
      throw std::runtime_error("unordered restore listing");
    item.pageDateUnixMs = page.dateUnixMs;
    entries.push_back(std::move(item));
  }
}

kj::Promise<std::optional<RestoreRequest>> resolve(RestoreSource& source, std::unique_ptr<ReadPlanner> directory,
    std::unique_ptr<ReadPlanner> retained, Database database, std::variant<int64_t, Bookmark> requested,
    std::vector<ListedObject> entries, CoverFiles covers) {
  // Resolve all lines before applying a time or position bound. A later
  // snapshot or cut can exclude history that predates the request.
  for (const auto& entry : entries) {
    std::string_view name = entry.key;
    directory->add({&name, 1});
  }
  auto result = directory->finish();
  auto plan = std::get_if<ReadPlan>(&result);
  if (!plan) co_return std::nullopt;

  std::set<std::string> excluded;
  for (const auto& item : plan->excluded) excluded.insert(fileName(item.file));
  Term latest{};
  std::vector<ListedFile> files;
  std::map<std::string_view, const ListedObject*> objects;
  for (const auto& entry : entries) {
    auto file = parseFileName(entry.key);
    if (!file) continue;
    latest = std::max(latest, file->term);
    if (file->kind == File::CUT || excluded.contains(entry.key)) continue;
    objects.emplace(entry.key, &entry);
    files.push_back({*file, entry.lastModifiedUnixMs, entry.pageDateUnixMs});
  }

  const auto filter = covers(files, latest, std::move(plan->cutChain));
  auto bookmark = std::get_if<Bookmark>(&requested);
  auto target = std::get_if<int64_t>(&requested);
  uint64_t lastEligible = 0;
  std::map<std::string, RestoreSource::End> ends;
  for (const auto& item : files) {
    const auto& file = item.file;
    auto name = fileName(file);
    if (filter.unavailable.contains(name) || (bookmark && file.end > bookmark->through)) continue;
    // listPage strips the quotes. A range request requires them.
    const auto& listed = objects.at(name)->etag;
    auto tag = '"' + listed + '"';
    if (listed.empty() || !ObjectStore::strongETag(tag)) co_return std::nullopt;
    FileKey key{database, file};
    auto end = co_await source.inspect(std::move(key), tag);
    if (target && end.unixMs > *target) continue;
    if (!filter.replayOnly.contains(name)) lastEligible = std::max(lastEligible, file.end);
    ends.emplace(std::move(name), end);
  }
  if (!lastEligible) co_return std::nullopt;

  // A retained small log can bridge a gap on the way to a later end.
  // It cannot supply an expired last position, even when a different
  // file (for example a retained merge) offers that same position.
  for (const auto& item : files) {
    auto name = fileName(item.file);
    if (!ends.contains(name) || (filter.replayOnly.contains(name) && item.file.end >= lastEligible)) continue;
    std::string_view relative = name;
    retained->add({&relative, 1});
  }

  // Cuts already excluded the old branch. Including their positions in
  // this shorter plan would demand commits beyond the requested point.
  auto bounded = retained->finish();
  auto replay = std::get_if<ReadPlan>(&bounded);
  if (!replay) co_return std::nullopt;
  std::optional<Bookmark> point;
  auto accept = [&](const File& file) {
    const auto& end = ends.at(fileName(file));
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
