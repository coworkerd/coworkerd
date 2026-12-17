#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace coworkerd {

// One MSG_FRAMES body from a registered process. Each commit in this
// batch must also match its settled proposal on the same writer.
struct ShippedCommitBatch {
  std::string objectName, storageId, facetName;
  uint32_t facetId = 0, parentFacetId = 0;
  uint64_t generation = 0;
  uint32_t salt1 = 0, salt2 = 0, pageSize = 0, firstFrame = 0, frames = 0, commits = 0;
  std::string header, frameBytes;
};

ShippedCommitBatch readShippedCommitBatch(std::string_view message, uint64_t open, uint64_t& request);

// Verify SQLite WAL continuity on one open. Only a verified reopen
// can supply an initial cursor past the first frame.
class WalValidator {
public:
  bool resumeValidation(std::string_view header, uint32_t width, uint32_t frames, std::string_view end);
  bool apply(const ShippedCommitBatch& batch, std::string* error);

private:
  bool generationHeader(std::string_view bytes, std::string* error);
  std::string walHeader;
  uint32_t magic = 0, pageSize = 0, salt1 = 0, salt2 = 0, cksum1 = 0, cksum2 = 0;
  uint64_t nextFrame = 0;
};

}  // namespace coworkerd
