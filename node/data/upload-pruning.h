#pragma once

#include "uploader.h"

#include <map>

namespace coworkerd::data {

// One such record per verified plan and sweep. Its cut chain stays
// immutable across pages, even as the selected merged cover advances.
struct PruningProgress {
  std::optional<bool> validChain;
  size_t cutComparisons = 0;
  // Positive retention only. Seed from the same complete scan as the
  // planner, keeping one version per merge or snapshot and no log pages.
  // A disengaged value defers this exact name for the rest of this sweep.
  std::map<std::string, std::optional<ListedObject>> versions;
};

// One database and one continuous ownership. The uploader owns these dependencies
// and awaits one pruning operation before reusing the page cursor.
struct PruningContext {
  Database db;
  Term term;
  uint64_t retentionMs;
  UploadStore& store;
  UploadSource& source;
  const ReadRules& rules;
  bool& paused;  // set before requesting deletion, including an unresolved attempt
  bool& deleted;  // latched when the immutable facet mark is confirmed
  PruningProgress* progress = nullptr;  // omit for a single independent page
};

// Pass one listing page at a time. Seed carry with the verified complete
// plan's linked cuts, the owner's answered cut and any selected covers.
// Keep carry only for this sweep. A new sweep must observe fresh page dates.
kj::Promise<void> pruneUploads(PruningContext, std::vector<ListedObject> page, CoverageState& carry);
// The caller serializes opening and deletion, drains admitted work and
// keeps unresolved requests closed across eviction and partner changes.
kj::Promise<void> removeFacet(PruningContext);
// Supply the verified successor cut or its covering snapshot from the
// opener's directory scan. This operation never deletes the directory.
kj::Promise<void> removeExcludedFacetIntent(PruningContext, FacetIntentKey, File boundary);

}  // namespace coworkerd::data
