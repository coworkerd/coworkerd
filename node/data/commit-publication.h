#pragma once

#include "ltx.h"

#include <kj/async.h>
#include <kj/debug.h>

#include <algorithm>
#include <bit>
#include <functional>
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
    const CommitEncoder& owner, std::span<const CommitEncoder> partners = {}, bool cleared = false) {
  if (pageSize < 512 || pageSize > 65536 || !std::has_single_bit(pageSize)) return {};
  uint64_t stride = 24 + pageSize;
  if ((!frameBytes && !cleared) || frameBytes % stride) return {};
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
    proposal.encodedSmallLogBytes = 0;
    if (budget.encodedSmallLogLimit != limit || !proposal.recordBytes ||
        proposal.recordBytes > budget.recordLimit) return false;
    auto proof = commitPublication(proposal.pageSize, frameBytes, owner, partners, proposal.finalPageCount == 0);
    if (!proof || proof->singleRequestBytes != limit || proof->encodedBytes > limit) return false;
    proposal.encodedSmallLogBytes = proof->encodedBytes;
    return true;
  }

  // For records still owed after restart, including pending reservations.
  bool fits(uint64_t peerLimit, uint64_t recordBytes, uint32_t pageSize, uint64_t frameBytes,
      bool cleared = false) const {
    if (!recordBytes || recordBytes > peerLimit) return false;
    auto proof = commitPublication(pageSize, frameBytes, owner, partners, cleared);
    return proof && proof->encodedBytes <= limit;
  }

private:
  CommitEncoder owner;
  std::vector<CommitEncoder> partners;
  uint64_t limit;
};

// One serialized switch on the admission event loop. Inventory covers both
// owner and partner debt, including every admitted write still in flight.
// Return false for a partial scan or unknown size. A conservative bound for
// a whole writer version can stand in for its individual records.
struct PublicationSwitch {
  using Check = std::function<bool(uint64_t recordBytes, uint32_t pageSize, uint64_t frameBytes, bool cleared)>;
  // Change this generation on admission and on every change to the set
  // being scanned, including late disk callbacks. Never reuse a generation.
  std::function<uint64_t()> revision;
  std::function<kj::Promise<bool>(Check)> inventory;
  std::function<void()> stopAdmission;
  std::function<kj::Promise<void>()> settle;
  std::function<kj::Promise<void>()> drain;
  std::function<bool()> empty;
  // Atomically replace admission and both publishers. A failed drain leaves
  // the original policy and its outstanding records in place.
  std::function<void(PublicationPolicy, uint64_t peerLimit)> install;

  kj::Promise<void> change(PublicationPolicy next, uint64_t peerLimit) const {
    auto before = revision();
    bool compatible = true;
    auto complete = co_await inventory([&](uint64_t record, uint32_t size, uint64_t frames, bool cleared) {
      compatible = compatible && next.fits(peerLimit, record, size, frames, cleared);
      return compatible;
    });
    if (!complete || !compatible || revision() != before) {
      stopAdmission();
      co_await settle();
      co_await drain();
      KJ_REQUIRE(empty(), "outstanding publication at policy change");
    }
    install(std::move(next), peerLimit);
  }
};

// One of the two LOG inventories. The service scans original reservations
// as well as durable records (including those from restart). It must return
// false if a size, page, stream or pending disk operation is unaccounted for.
struct PublicationPath {
  std::function<kj::Promise<bool>(PublicationSwitch::Check)> inventory;
  std::function<void()> stop;
  std::function<kj::Promise<void>()> settle;
  std::function<kj::Promise<void>()> drain;
  std::function<bool()> empty;
};

// The revision is shared by both paths. Advance it even for a replacement
// that leaves the record count unchanged. Stop both admissions in one LOG
// turn and wait for both sets of disk callbacks before draining either one.
// Installation is a single synchronous replacement of all three policies.
class NodePublicationSwitch {
public:
  NodePublicationSwitch(std::function<uint64_t()> revision, PublicationPath owners,
      PublicationPath partners, std::function<void(PublicationPolicy, uint64_t)> install)
      : owners(std::move(owners)), partners(std::move(partners)),
        gate{std::move(revision),
          [this](PublicationSwitch::Check check) -> kj::Promise<bool> {
            if (fenced || !co_await this->owners.inventory(check)) co_return false;
            co_return co_await this->partners.inventory(check);
          },
          [this] {
            fenced = true;
            this->owners.stop();
            this->partners.stop();
          },
          [this]() -> kj::Promise<void> {
            co_await this->owners.settle();
            co_await this->partners.settle();
          },
          [this]() -> kj::Promise<void> {
            co_await this->owners.drain();
            co_await this->partners.drain();
          },
          [this] { return this->owners.empty() && this->partners.empty(); },
          std::move(install)} {}
  KJ_DISALLOW_COPY_AND_MOVE(NodePublicationSwitch);

  kj::Promise<void> change(PublicationPolicy next, uint64_t peerLimit) {
    KJ_REQUIRE(!changing && peerLimit, "overlapping or invalid publication change");
    changing = true;
    KJ_DEFER(changing = false);
    // After a cancellation or failed drain, even a new, apparently
    // compatible scan cannot bypass the unfinished fence. Stop is idempotent.
    co_await gate.change(std::move(next), peerLimit);
    fenced = false;
  }

private:
  PublicationPath owners, partners;
  bool changing = false, fenced = false;
  PublicationSwitch gate;
};

}  // namespace coworkerd::data
