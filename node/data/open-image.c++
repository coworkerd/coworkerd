#include "open-image.h"

#include <kj/async-io.h>
#include <fcntl.h>
#include <map>
#include <set>
#include <algorithm>

namespace coworkerd::data {

static VerifiedHistory stage(const OpenBoundary::Directory& directory, const Database& db,
    ObjectStore& objects, const kj::File* staging, kj::WaitScope& wait,
    const std::function<void()>& live, OpenBoundary* observed,
    const std::function<void(const File&, const AppliedFile&)>& applied = {}) {
  live();
  requireStorage(!staging || staging->stat().size == 0, "recovery image is not empty");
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
    std::map<uint32_t, uint64_t> changed;
    auto result = ltx::codec().read(item.size, read, [&](uint32_t page, std::string_view data) {
      if (!size) size = data.size();
      requireStorage(page && data.size() == size, "invalid recovery page");
      // An opening needs the actual bytes read back from its staged
      // image. A returning holder needs only their verified checksums.
      auto checksum = staging ? 0 : sums.pageChecksum(page, data);
      requireStorage(changed.emplace(page, checksum).second, "duplicate recovery page");
      if (staging) staging->write(uint64_t(page - 1) * size, kj::arrayPtr(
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
    if (staging) staging->truncate(uint64_t(pageSize) * h.pageCount);
    std::string bytes(pageSize, 0);
    auto buffer = kj::arrayPtr(reinterpret_cast<kj::byte*>(bytes.data()), bytes.size());
    for (auto [page, checksum]: changed) {
      requireStorage(page <= h.pageCount && page != lock, "invalid staged page");
      if (staging) {
        requireStorage(staging->read(uint64_t(page - 1) * pageSize, buffer) == pageSize, "short staged page");
        checksum = sums.pageChecksum(page, bytes);
      }
      slots[page - 1] = checksum;
    }
    if (lock <= slots.size()) {
      slots[lock - 1] = 0;
      if (staging) staging->zero(uint64_t(lock - 1) * pageSize, pageSize);
    }
    AppliedFile resultFile{{true, h.preChecksum, result.trailer.postChecksum,
        sums.databaseChecksum(pageSize, slots)}, pageSize, h.pageCount, changed.size(), h.timestampMs};
    if (applied) applied(file.file, resultFile);
    return resultFile;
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
  if (staging) staging->sync();
  live();
  return std::move(*image);
}

VerifiedHistory stageOpening(const OpenBoundary::Directory& directory, const Database& db,
    OpenBoundary& open, ObjectStore& objects, const kj::File& staging, kj::WaitScope& wait) {
  return stage(directory, db, objects, &staging, wait, [&] { open.live(); }, &open);
}

VerifiedHistory verifyPriorHistory(const OpenBoundary::Directory& directory, const Database& db,
    ObjectStore& objects, kj::WaitScope& wait, const std::function<void()>& live) {
  return stage(directory, db, objects, nullptr, wait, live, nullptr);
}

std::optional<PartnerImage> stagePartnerPrefix(const Database& db, Term term, uint64_t previous,
    std::span<const PartnerListedFile> files, ObjectStore& objects, const kj::File& staging,
    kj::WaitScope& wait, const std::function<void()>& live, uint64_t held) {
  live();
  const auto prefix = databasePrefix(db);
  OpenBoundary::Directory capture;
  for (const auto& file: files) {
    requireStorage(capture.objects.empty() || capture.objects.back().key < prefix + file.name,
        "partner listing out of order");
    capture.objects.push_back({prefix + file.name, 0, file.etag, file.size});
  }
  // No re-list between selection and replay. Pin each selected file
  // with HEAD and use that strong validator on every range.
  auto planner = bucketReadRules().newPlanner();
  do {
    for (auto& file: files) {
      std::string_view relative = file.name;
      planner->add({&relative, 1});
    }
  } while (planner->repeat());
  auto result = planner->finish();
  if (auto error = std::get_if<ReadFailure>(&result); error && error->reason == ReadFailure::GAP)
    return std::nullopt;
  requireStorage(std::holds_alternative<ReadPlan>(result), "invalid partner history");
  auto& plan = capture.plan = std::get<ReadPlan>(std::move(result));
  std::optional<PartnerImage> point, later;
  std::map<std::string, PartnerOriginal> selected;
  auto observe = [&](const File& file, const AppliedFile& image) {
    // At every position that it covers, a selected log of a later term wins
    // over all files of this one (§3, rule 3).
    if (held && file.kind != File::SNAPSHOT && file.term > term &&
        file.start - 1 <= (later ? later->through : previous) && file.end > previous)
      later = PartnerImage{file.end, image.checks.actualAfterApply, image.pageSize};
    if (held && file.term == term && file.end > previous && file.start <= held)
      selected.emplace(fileName(file), PartnerOriginal{file, image.checks.preChecksum,
          image.checks.actualAfterApply, image.pageSize, image.pageCount, true});
    if (file.end == previous || (!point && file.term == term && file.end > previous &&
        file.start - 1 <= previous))
      point = PartnerImage{file.end, image.checks.actualAfterApply, image.pageSize};
  };
  auto history = stage(capture, db, objects, &staging, wait, live, nullptr, observe);
  if (!held) return point;

  // §6.3. A verified higher snapshot covers its own prefix and its
  // line excludes everything after it. Only linked cuts draw lines.
  uint64_t excluded = 0;
  for (auto& cut: plan.cutChain)
    if (cut.term > term && (!excluded || cut.start < excluded)) excluded = cut.start;
  PartnerImage proof = point.value_or(PartnerImage{});
  proof.snapshot = plan.snapshot && plan.snapshot->term > term;
  proof.supersededFrom = proof.snapshot ? 1 : excluded;
  if (!proof.snapshot && excluded && excluded <= previous + 1) return proof;

  // A merge's range is not proof of the old term. Look up its original
  // endpoints in this capture only, never an excluded or later file.
  std::set<std::string> rejected;
  for (auto& entry: plan.excluded)
    if (entry.file.term == term) rejected.insert(fileName(entry.file));
  for (auto& item: capture.objects) {
    auto name = std::string_view(item.key).substr(prefix.size());
    auto file = parseFileName(name);
    if (!file || file->kind == File::CUT || file->term != term ||
        file->end <= previous || file->start > held || file->end > plan.through ||
        (excluded && file->end >= excluded) || rejected.contains(std::string(name))) continue;
    requireStorage(proof.originals.size() < MAX_PLANNING_RECORDS, "too many original partner files");
    if (auto found = selected.find(std::string(name)); found != selected.end()) {
      proof.originals.push_back(found->second);
      continue;
    }
    live();
    auto head = objects.headObject(item.key).wait(wait);
    live();
    requireStorage(head && head->key == item.key && item.size && item.size == head->size &&
        ObjectStore::strongETag(head->etag) && (item.etag == head->etag ||
            item.etag == std::string_view(head->etag).substr(1, head->etag.size() - 2)),
        "partner original changed after listing");
    auto input = ltx::codec().read(item.size, [&](uint64_t offset, uint64_t length) {
      live();
      auto bytes = OpenBoundary::readPinned(db, objects, *head, offset, length).wait(wait);
      live();
      return bytes;
    }, [](uint32_t, std::string_view) {});
    auto& h = input.header;
    requireStorage(h.first == file->start && h.last == file->end, "mismatched original partner file");
    auto end = history.fileEnds().find(file->end);
    bool agrees = end == history.fileEnds().end() || (end->second.pageSize == h.pageSize &&
        end->second.pageCount == h.pageCount && end->second.checksum == input.trailer.postChecksum);
    proof.originals.push_back({*file, h.preChecksum, input.trailer.postChecksum, h.pageSize,
        h.pageCount, end != history.fileEnds().end(), agrees});
  }
  std::ranges::sort(proof.originals, {}, [](const PartnerOriginal& value) {
    return std::pair(value.file.start, value.file.end);
  });
  // An original inside the snapshot must still agree when present.
  // An absent original cannot invalidate an independently verified line.
  if (proof.snapshot) return proof;
  if (proof.originals.empty() || proof.originals.front().file.start - 1 > previous) {
    // The originals can be gone once such a log holds what was in them.
    if (later && later->through < held && !(excluded && excluded - 1 <= later->through)) return later;
    if (later) {
      // Cleanup may have removed some of the originals and not yet the
      // others. What is left proves nothing and stands in nobody's way.
      proof.originals.clear();
      proof.merged = true;
      proof.supersededFrom = previous + 1;
      return proof;
    }
    if (point && point->through > previous) return point;
    if (plan.through != previous) return std::nullopt;
    return proof;
  }
  return proof;
}

std::optional<PartnerImage> readPartnerPrefix(ObjectStoreConfig config, const std::filesystem::path& scratch,
    const Database& db, Term term, uint64_t previous, std::span<const PartnerListedFile> files,
    const std::function<void()>& live, uint64_t held) {
  live();
  auto io = kj::setupAsyncIo();
  ObjectStore objects(std::move(config), io.provider->getNetwork(), io.provider->getTimer());
  auto directory = kj::newDiskDirectory(KJ_SYSCALL_FD(open(scratch.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC)));
  auto staging = directory->createTemporary();
  auto result = stagePartnerPrefix(db, term, previous, files, objects, *staging, io.waitScope, live, held);
  live();
  return result;
}

}  // namespace coworkerd::data
