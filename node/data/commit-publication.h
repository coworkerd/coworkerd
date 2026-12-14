#pragma once

#include "ltx.h"

#include <algorithm>
#include <bit>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

namespace coworkerd::data {

// Inputs to the independent small-log check in commit-guard (§8).
// The peer record, including its envelope, has a separate size limit.
struct CommitPublication {
  uint64_t encodedBytes, singleRequestBytes;
};

struct CommitEncoder {
  using Bound = std::optional<uint64_t> (*)(uint32_t pageSize, uint64_t frames);
  uint64_t singleRequestBytes = 0;
  Bound bound = nullptr;
};

// Only for the pinned v3 block writer. Bind the format and the request
// limit from the same codec and policy that the uploader will use.
inline CommitEncoder ltxBlockEncoder(ltx::Format format, uint64_t singleRequestBytes) {
  if (format.version != 3 || format.flags != 0) return {singleRequestBytes, nullptr};
  return {singleRequestBytes, [](uint32_t pageSize, uint64_t frames) -> std::optional<uint64_t> {
    // Header, zero page, zero index entry, index length and two checksums.
    constexpr uint64_t fixed = 100 + 6 + 1 + 8 + 16;
    // LZ4_compressBound for a SQLite page. One tuple per page uses at
    // most 5, 10 and 10 varint bytes for its number, offset and length.
    uint64_t block = uint64_t{pageSize} + pageSize / 255 + 16;
    uint64_t perFrame = 6 + 4 + block + 5 + 10 + 10;
    if (frames > (std::numeric_limits<uint64_t>::max() - fixed) / perFrame) return {};
    return fixed + frames * perFrame;
  }};
}

inline CommitEncoder ltxBlockEncoder(uint64_t singleRequestBytes) {
  return ltxBlockEncoder(ltx::codec().outputFormat(), singleRequestBytes);
}

// K2 supplies the full WAL frame group (24-byte frame headers, no WAL
// file header). Counting repeated and truncated pages is conservative.
// Always include the owner, even for a solo term. No proof means refusal.
inline std::optional<CommitPublication> commitPublication(uint32_t pageSize, uint64_t frameBytes,
    const CommitEncoder& owner, std::span<const CommitEncoder> partners = {}) {
  if (pageSize < 512 || pageSize > 65536 || !std::has_single_bit(pageSize)) return {};
  uint64_t stride = 24 + pageSize;
  if (!frameBytes || frameBytes % stride) return {};
  auto frames = frameBytes / stride;
  CommitPublication result{0, owner.singleRequestBytes};
  auto include = [&](const CommitEncoder& encoder) {
    if (!encoder.bound || !encoder.singleRequestBytes) return false;
    auto size = encoder.bound(pageSize, frames);
    if (!size || !*size) return false;
    result.encodedBytes = std::max(result.encodedBytes, *size);
    result.singleRequestBytes = std::min(result.singleRequestBytes, encoder.singleRequestBytes);
    return true;
  };
  if (!include(owner)) return {};
  for (auto& partner: partners) if (!include(partner)) return {};
  return result;
}

// One immutable policy for the lifetime of the admission and upload
// paths. Switch them together only after proving compatibility or draining
// the old paths (§9.4). The peer record limit never enters this calculation.
class PublicationPolicy {
public:
  explicit PublicationPolicy(CommitEncoder owner, std::vector<CommitEncoder> partners = {})
      : owner(owner), partners(std::move(partners)), limit(owner.singleRequestBytes) {
    auto include = [&](const CommitEncoder& writer) {
      if (!writer.bound || !writer.singleRequestBytes) {
        throw std::invalid_argument("missing conditional publication policy");
      }
      limit = std::min(limit, writer.singleRequestBytes);
    };
    include(owner);
    for (auto& partner: this->partners) include(partner);
  }

  // Configure GrowthLimits, UploadPolicy and the PartnerLog constructor
  // together. The factory binds the other partner arguments.
  template <class Limits, class Upload, class Factory>
  auto configure(Limits& admission, Upload& upload, Factory makePartner) const {
    admission.encodedSmallLogLimit = limit;
    upload.singleRequestBytes = limit;
    return makePartner(limit);
  }

  // Before reserveCommit. A missing bound or mismatched account must
  // refuse the commit, even if the guard could fall back to recordBytes.
  template <class Budget, class Proposal>
  bool prepare(const Budget& budget, Proposal& proposal, uint64_t frameBytes) const {
    if (budget.encodedSmallLogLimit != limit) return false;
    auto proof = commitPublication(proposal.pageSize, frameBytes, owner, partners);
    if (!proof || proof->singleRequestBytes != limit) return false;
    proposal.encodedSmallLogBytes = proof->encodedBytes;
    return true;
  }

private:
  CommitEncoder owner;
  std::vector<CommitEncoder> partners;
  uint64_t limit;
};

}  // namespace coworkerd::data
