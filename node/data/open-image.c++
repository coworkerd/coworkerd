#include "open-image.h"

#include <set>

namespace coworkerd::data {

static VerifiedHistory stage(const OpenBoundary::Directory& directory, const Database& db,
    ObjectStore& objects, const kj::File& staging, kj::WaitScope& wait,
    const std::function<void()>& live, OpenBoundary* observed) {
  live();
  requireStorage(staging.stat().size == 0, "recovery image is not empty");
  uint32_t pageSize = 0;
  std::vector<uint64_t> slots;
  const auto& sums = ltx::checksums();
  auto apply = [&](const FileKey& file, const ListedObject& item) {
    auto read = [&](uint64_t offset, uint64_t length) {
      live();
      auto bytes = (observed ? observed->range(objects, item, offset, length)
          : OpenBoundary::readPinned(db, objects, item, offset, length)).wait(wait);
      live();
      return bytes;
    };
    uint32_t size = 0;
    std::set<uint32_t> changed;
    auto result = ltx::codec().read(item.size, read, [&](uint32_t page, std::string_view data) {
      if (!size) size = data.size();
      requireStorage(page && data.size() == size && changed.insert(page).second,
          "invalid recovery page");
      // Stage pages as they arrive. The decoder validates the entire
      // file before the slots or resulting image can be trusted.
      staging.write(uint64_t(page - 1) * size, kj::arrayPtr(
          reinterpret_cast<const kj::byte*>(data.data()), data.size()));
    });
    auto& h = result.header;
    requireStorage(h.first == file.file.start && h.last == file.file.end &&
        (!size || size == h.pageSize), "mismatched recovery file");
    if (pageSize != h.pageSize) slots.clear();
    pageSize = h.pageSize;
    auto lock = 0x40000000u / pageSize + 1;
    requireStorage(h.pageCount <= slots.size() + changed.size() + 1, "missing recovery pages");
    auto previous = slots.size();
    slots.resize(h.pageCount);
    for (uint64_t i = previous + 1; i <= h.pageCount; ++i)
      requireStorage(i == lock || changed.contains(i), "missing new page");
    staging.truncate(uint64_t(pageSize) * h.pageCount);
    std::string bytes(pageSize, 0);
    auto buffer = kj::arrayPtr(reinterpret_cast<kj::byte*>(bytes.data()), bytes.size());
    for (auto page: changed) {
      requireStorage(page <= h.pageCount && page != lock &&
          staging.read(uint64_t(page - 1) * pageSize, buffer) == pageSize, "invalid staged page");
      slots[page - 1] = sums.pageChecksum(page, bytes);
    }
    if (lock <= slots.size()) {
      slots[lock - 1] = 0;
      staging.zero(uint64_t(lock - 1) * pageSize, pageSize);
    }
    return AppliedFile{{true, h.preChecksum, result.trailer.postChecksum,
        sums.databaseChecksum(pageSize, slots)}, pageSize, h.pageCount, changed.size()};
  };
  auto result = VerifiedHistory::resolve(db, directory.objects, apply, [&](const std::string& key) {
    live();
    auto head = objects.headObject(key).wait(wait);
    live();
    return head;
  });
  auto image = std::get_if<VerifiedHistory>(&result);
  requireStorage(image && image->plan().through == directory.plan.through &&
      image->plan().cutChain == directory.plan.cutChain && image->plan().snapshot == directory.plan.snapshot &&
      image->plan().logs == directory.plan.logs, "opening history changed during replay");
  staging.sync();
  live();
  return std::move(*image);
}

VerifiedHistory stageOpening(const OpenBoundary::Directory& directory, const Database& db,
    OpenBoundary& open, ObjectStore& objects, const kj::File& staging, kj::WaitScope& wait) {
  return stage(directory, db, objects, staging, wait, [&] { open.live(); }, &open);
}

VerifiedHistory stageHistory(const OpenBoundary::Directory& directory, const Database& db,
    ObjectStore& objects, const kj::File& staging, kj::WaitScope& wait,
    const std::function<void()>& live) {
  return stage(directory, db, objects, staging, wait, live, nullptr);
}

}  // namespace coworkerd::data
