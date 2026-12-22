#pragma once

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <map>
#include <string>
#include <vector>

namespace coworkerd::data {

// LOG supplies only closed, fully published images. Paths come from the
// registered dispatch, including its local facet slot and data epoch.
struct IdleImage {
  std::string database;
  uint64_t term, through, sinceMs;
  bool operator==(const IdleImage&) const = default;
};
using CacheInventory = std::map<std::filesystem::path, IdleImage>;

struct CacheSample {
  struct Files {
    IdleImage image;
    uint64_t bytes = 0;
    bool blocked = false;
  };
  std::map<std::filesystem::path, Files> files;

  explicit CacheSample(CacheInventory inventory) {
    for (auto& [path, image]: inventory) files.emplace(path, Files{std::move(image)});
  }

  // Called during the existing disk walk. Unknown files and journals
  // still count against the limit, but can never offset pressure.
  void observe(std::filesystem::path path, uint64_t bytes, bool regular) {
    auto ext = path.extension().string();
    if (ext != ".sqlite" && ext != ".sqlite-wal" && ext != ".sqlite-shm" &&
        ext != ".sqlite-journal" && ext != ".sqlite-wal-pending") return;
    auto it = files.find(path.replace_extension(".sqlite"));
    if (it == files.end()) return;
    if (!regular || ext == ".sqlite-wal-pending") it->second.blocked = true;
    else it->second.bytes += bytes;
  }

  // Recheck after the background walk. A dispatch, new close or change of
  // term during the walk invalidates the measurement for this candidate.
  template <typename Report>
  void preview(const CacheInventory& current, uint64_t now, uint64_t used, uint64_t limit,
      CacheInventory& reported, Report report) const {
    constexpr uint64_t idleMs = 5 * 60 * 1000;
    std::vector<const decltype(files)::value_type*> eligible;
    for (const auto& entry: files) {
      auto& [path, sample] = entry;
      if (!sample.bytes || sample.blocked || sample.image.sinceMs > now) continue;
      auto it = current.find(path);
      if (it != current.end() && it->second == sample.image) eligible.push_back(&entry);
    }
    std::stable_sort(eligible.begin(), eligible.end(), [](auto a, auto b) {
      return a->second.image.sinceMs < b->second.image.sinceMs;
    });
    for (auto entry: eligible) {
      auto& [path, sample] = *entry;
      auto age = now - sample.image.sinceMs;
      if (age < idleMs && (!limit || used < limit)) break;
      // A maintenance pass or a moving pressure cutoff must not reset
      // the record. Already reported images still count in this estimate.
      auto old = reported.find(path);
      if (old == reported.end() || old->second != sample.image) {
        report(path, sample.image, age, sample.bytes, age >= idleMs ? "idle" : "pressure");
        reported.insert_or_assign(path, sample.image);
      }
      used -= std::min(used, sample.bytes);
    }
  }
};

}  // namespace coworkerd::data
