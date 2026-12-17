#pragma once

#include "fresh-bucket.h"

#include <atomic>
#include <filesystem>

namespace coworkerd::state::integration {

// For check --config only. Check a complete marker round and any existing
// directory binding without creating one. Carry the result across probes.
kj::Promise<Bucket> inspectNodeBucket(ObjectStore&, std::string nodeId,
    std::filesystem::path directory, std::optional<Bucket> previous = {});

// One node control loop, one fixed object client and one exclusively
// owned data directory. Check before reading change heads or local data.
// Pass the checked proposal to the data adapters. Each term attempt and
// periodic check must await a new check, even when another is in flight.
class NodeBucket {
public:
  NodeBucket(MarkerStore&, Bucket proposed, MemberFeatures local, std::filesystem::path directory);
  KJ_DISALLOW_COPY_AND_MOVE(NodeBucket);

  kj::Promise<void> checkMarker();
  const Bucket& checked() const;
  bool stopped() const { return fenced; }
  void stop() { fenced = true; }

private:
  MarkerStore& markers;
  const Bucket proposed;
  const MemberFeatures local;
  const std::filesystem::path directory;
  bool bound = false;
  // Accepting loops check the same stop before admitting a resident asset.
  std::atomic<bool> fenced = false;
};

}  // namespace coworkerd::state::integration
