#include "bucket-history.h"

#include <kj/debug.h>

#include <algorithm>
#include <bit>

namespace coworkerd::data {
namespace {

bool validPageSize(uint32_t bytes) {
  return bytes >= 512 && bytes <= 65536 && std::has_single_bit(bytes);
}

class BucketRules final: public ReadRules {
public:
  std::unique_ptr<ReadPlanner> newPlanner() const override {
    return data::newPlanner();
  }
  std::optional<ReadFailure> verify(const ReadPlan& plan,
      const std::function<Verification(const File&)>& apply) const override {
    return data::verify(plan, apply);
  }
  std::vector<Covered> coveredFiles(std::span<const ListedFile> page, Term owner,
      CoverageState& state) const override {
    return data::coveredFiles(page, owner, state);
  }
};

}  // namespace

uint32_t PageBoundary::sizeAt(const Database& db, Term expected, uint64_t position) const {
  KJ_REQUIRE(database == db && term == expected && through && through == position &&
      validPageSize(pageSize), "missing verified page size at this position");
  return pageSize;
}

bool validPageJoin(const std::optional<PageBoundary>& previous, const FileKey& input,
    const AppliedFile& image) {
  const auto& file = input.file;
  if (!validPageSize(image.pageSize) || file.kind == File::CUT || !file.start ||
      file.start > file.end) return false;
  if (previous) {
    if (previous->database != input.database || !validTerm(previous->term) ||
        !previous->through || !validPageSize(previous->pageSize) ||
        previous->through < file.start - 1 || previous->through >= file.end) return false;
  } else if (file.start != 1) {
    return false;
  }
  auto lock = 0x40000000u / image.pageSize + 1;
  auto pages = image.pageCount - (image.pageCount >= lock);
  if (image.images > pages) return false;
  return image.images == pages ||
      (previous && file.start > 1 && previous->pageSize == image.pageSize);
}

const ReadRules& bucketReadRules() {
  static const BucketRules rules;
  return rules;
}

std::variant<VerifiedHistory, ReadFailure> VerifiedHistory::resolve(
    Database db, std::span<const ListedObject> capture, const Apply& apply, const Pin& pin) {
  auto prefix = databasePrefix(db);
  std::string_view previous;
  for (const auto& item: capture) {
    KJ_REQUIRE(item.key.starts_with(prefix) && previous < item.key, "invalid database capture");
    previous = item.key;
  }

  const auto& rules = bucketReadRules();
  auto planner = rules.newPlanner();
  // Rewind this exact capture when the planner needs another window.
  // A fresh LIST could mix different cuts, even with the same key count.
  do {
    for (const auto& item: capture) {
      auto relative = std::string_view(item.key).substr(prefix.size());
      planner->add({&relative, 1});
    }
  } while (planner->repeat());
  auto result = planner->finish();
  if (auto failure = std::get_if<ReadFailure>(&result)) return *failure;
  auto& plan = std::get<ReadPlan>(result);
  uint64_t checksum = 0;
  std::optional<PageBoundary> previousImage;
  FileEnds ends;
  auto failed = rules.verify(plan, [&](const File& file) {
    FileKey id{db, file};
    auto name = key(id);
    auto item = std::ranges::lower_bound(capture, name, {}, &ListedObject::key);
    requireStorage(item != capture.end() && item->key == name && item->size && !item->etag.empty(),
        "missing selected file or LIST metadata");
    auto selected = *item;
    if (pin) {
      auto head = pin(name);
      requireStorage(head && head->key == name && item->size == head->size &&
          ObjectStore::strongETag(head->etag) && (item->etag == head->etag ||
           item->etag == std::string_view(head->etag).substr(1, head->etag.size() - 2)),
          "selected file changed after listing");
      selected.etag = std::move(head->etag);
    }
    KJ_REQUIRE(selected.size && ObjectStore::strongETag(selected.etag), "missing pinned file");
    auto checked = apply(id, selected);
    if (!validPageJoin(previousImage, id, checked)) checked.checks.valid = false;
    previousImage = PageBoundary{db, file.term, file.end, checked.pageSize, checked.pageCount};
    checksum = checked.checks.actualAfterApply;
    ends.emplace(file.end, ChainEnd{checked.pageSize, checksum, checked.pageCount, checked.unixMs});
    return checked.checks;
  });
  if (failed) return *failed;
  return VerifiedHistory(std::move(db), std::move(plan), checksum, std::move(previousImage), std::move(ends));
}

}  // namespace coworkerd::data
