#include "bucket-history.h"

#include <kj/debug.h>

#include <algorithm>

namespace coworkerd::data {
namespace {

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

const ReadRules& bucketReadRules() {
  static const BucketRules rules;
  return rules;
}

std::variant<VerifiedHistory, ReadFailure> VerifiedHistory::resolve(
    Database db, std::span<const ListedObject> capture, const Apply& apply) {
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
  auto failed = rules.verify(plan, [&](const File& file) {
    FileKey id{db, file};
    auto name = key(id);
    auto item = std::ranges::lower_bound(capture, name, {}, &ListedObject::key);
    KJ_REQUIRE(item != capture.end() && item->key == name && item->size &&
        ObjectStore::strongETag(item->etag), "missing pinned file");
    auto checked = apply(id, *item);
    checksum = checked.actualAfterApply;
    return checked;
  });
  if (failed) return *failed;
  return VerifiedHistory(std::move(db), std::move(plan), checksum);
}

}  // namespace coworkerd::data
