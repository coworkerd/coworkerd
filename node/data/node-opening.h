#pragma once

#include "facet-registry.h"
#include "replay-job.h"

namespace coworkerd::data {

// The uploader and writer keep this same holder alive after the first
// request finishes. Release or epoch rotation revokes its cuts in place.
struct NodeImage {
  std::shared_ptr<const ReplayResult> image;
  std::shared_ptr<ShardOpenings> holder;
  File cut;
  TermRecord winner;
  state::Bucket expected;
};

// One local slot per database. Concurrent callers share its first open.
// prepare stages the verified prefix and hands its listing to the uploader.
// The slot must stay private until serve() and discard failed preparations.
// An existing stream with local debt must be settled before replacing it.
struct NodeOpen {
  Database db;
  Term term;
  uint32_t emptyPageSize;
  std::shared_ptr<LocalDatabase> slot;
  std::optional<FacetName> facet;
  std::function<kj::Promise<void>(NodeImage, std::span<const ListedObject>)> prepare;
  OpenObserve observe = {};
};

}  // namespace coworkerd::data
