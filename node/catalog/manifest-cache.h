#pragma once

#include "state/change-list.h"

#include <filesystem>
#include <memory>
#include <optional>
#include <string>

namespace coworkerd::catalog {

// A private, disposable copy of the bucket's encoded manifests. The caller
// first recovers from checkpoint(), finishing every invalidate() before
// advance(). A crash between them can only cause a miss or a second replay.
// Ordered on one disk thread. The caller fences reads racing a change.
class ManifestCache final {
public:
  struct Checkpoint {
    state::Cursor cursor;
    uint64_t dateUnixMs = 0;
    bool operator==(const Checkpoint&) const = default;
  };
  struct Entry {
    uint64_t revision;
    std::string bytes;
    bool operator==(const Entry&) const = default;
  };

  ManifestCache(std::filesystem::path directory, std::string clusterId,
      uint64_t maxBytes = 512 * 1024 * 1024);
  ~ManifestCache();
  KJ_DISALLOW_COPY_AND_MOVE(ManifestCache);

  kj::Promise<Checkpoint> checkpoint();
  kj::Promise<bool> advance(Checkpoint next, bool reset);
  // A zero floor removes any revision of that tenant.
  kj::Promise<bool> invalidate(std::map<std::string, uint64_t> floors);
  kj::Promise<std::optional<Entry>> read(std::string id);
  kj::Promise<bool> write(std::string id, Entry entry);

private:
  struct Owner;
  std::unique_ptr<Owner> owner;
};

}  // namespace coworkerd::catalog
