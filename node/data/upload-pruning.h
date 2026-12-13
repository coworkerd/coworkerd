#pragma once

#include "uploader.h"

namespace coworkerd::data {

// One database and one continuous ownership. The uploader owns these dependencies
// and awaits one pruning operation before reusing the page cursor.
struct PruningContext {
  Database db;
  Term term;
  uint64_t retentionMs;
  UploadStore& store;
  UploadSource& source;
  const ReadRules& rules;
  bool& deleted;  // latched when the immutable facet mark is confirmed
};

// Pass one listing page at a time. Seed carry with the verified complete
// plan's linked cuts, the owner's answered cut and any selected covers.
// Keep carry only for this sweep. A new sweep must observe fresh page dates.
kj::Promise<void> pruneUploads(PruningContext, std::vector<ListedObject> page, CoverageState& carry);
kj::Promise<void> removeFacet(PruningContext);

}  // namespace coworkerd::data
