#include "open-boundary.h"

namespace coworkerd::data {

kj::Promise<OpenBoundary::Directory> OpenBoundary::capture(OpenStore& store,
    std::optional<File> pending) {
  const auto prefix = databasePrefix(db);
  std::optional<uint64_t> previousStop;
  for (;;) {
    std::vector<ListedObject> objects;
    bool found = false;
    std::string cursor;
    do {
      live();
      auto page = co_await store.list(db, std::move(cursor));
      co_await emit({"listing", prefix, {}, objects.size(), page.objects.size()});
      for (auto& object: page.objects) {
        requireStorage(object.key.starts_with(prefix) &&
            (objects.empty() || objects.back().key < object.key), "invalid directory order");
        auto file = parseFileName(std::string_view(object.key).substr(prefix.size()));
        if (!file) continue;
        requireStorage(file->term <= term, "newer term in database directory");
        if (pending && file->kind == File::CUT && file->term >= pending->term) {
          requireStorage(*file == *pending, "different cut while awaiting the original");
          found = true;
        }
        object.pageDateUnixMs = page.dateUnixMs;
        objects.push_back(std::move(object));
      }
      cursor = std::move(page.nextToken);
    } while (!cursor.empty());
    // A gap in the suffix that the pending cut will exclude cannot
    // prevent sending its original name. Plan only after it is visible.
    if (pending && !found) co_return Directory{};
    auto planner = bucketReadRules().newPlanner();
    do {
      for (auto& object: objects) {
        auto relative = std::string_view(object.key).substr(prefix.size());
        planner->add({&relative, 1});
      }
    } while (planner->repeat());
    auto selected = planner->finish();
    if (auto failure = std::get_if<ReadFailure>(&selected)) {
      // A partner can publish behind a page cursor and then ahead
      // of it. Only the same stop on consecutive complete walks
      // establishes a gap. Never combine their keys or witnesses.
      if (failure->reason == ReadFailure::GAP && previousStop != failure->through) {
        previousStop = failure->through;
        co_await kj::yield();
        continue;
      }
      failStorage("cannot resolve database history");
    }
    co_return Directory{std::move(objects), std::get<ReadPlan>(std::move(selected))};
  }
}

kj::Promise<std::string> OpenBoundary::readPinned(const Database& db, ObjectStore& objects,
    const ListedObject& item, uint64_t offset, uint64_t size) {
  requireStorage(item.key.starts_with(databasePrefix(db)) && ObjectStore::strongETag(item.etag) &&
      size && offset <= item.size && size <= item.size - offset, "invalid pinned range");
  auto response = co_await objects.getRange(item.key, offset, size, item.etag);
  requireStorage(response.status == 206 && response.etag == item.etag && response.bytes.size() == size,
      "changed object during recovery");
  co_return std::move(response.bytes);
}

kj::Promise<std::string> OpenBoundary::range(ObjectStore& objects, const ListedObject& item,
    uint64_t offset, uint64_t size) const {
  live();
  auto bytes = co_await readPinned(db, objects, item, offset, size);
  co_await emit({"read", item.key, item.etag, offset, size});
  co_return std::move(bytes);
}

}  // namespace coworkerd::data
