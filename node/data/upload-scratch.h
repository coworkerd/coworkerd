#pragma once

#include "commit-publication.h"
#include "object-store.h"

#include <kj/debug.h>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <map>
#include <mutex>

namespace coworkerd::data {

// Take one reading at node startup. Opening and uploading each get
// one quarter of available scratch. Each leaves half for other tenants.
inline uint64_t scratchPoolBytes() {
  static const auto bytes = std::filesystem::space(P_tmpdir).available / 4;
  return bytes;
}

// Preflight the entire v3 snapshot before touching the pinned pages.
// At startup, use 512-byte pages for the worst framing overhead.
inline uint64_t imageScratchBytes(uint32_t pageSize, uint64_t pages) {
  auto bound = ltxBlockEncoder({3, 0}, UINT64_MAX).bound(pageSize, pages);
  KJ_REQUIRE(bound.has_value() && *bound <= UINT64_MAX - 65535);
  return (*bound + 65535) / 65536 * 65536;
}

class UploadScratch {
public:
  enum class Operation { WRITE, READ };
  using BeforeIO = std::function<void(Operation, uint64_t)>;
  UploadScratch(uint64_t bytes, uint64_t perTenant, BeforeIO before = {})
      : before(std::move(before)), limit(bytes), perTenant(perTenant) {
    KJ_REQUIRE(perTenant && perTenant <= bytes / 2);
  }

  uint64_t tenantLimit() const { return perTenant; }

  uint64_t reserved() const {
    std::lock_guard guard(lock);
    return used;
  }

  void acquire(const std::string& tenant, uint64_t bytes) {
    std::lock_guard guard(lock);
    if (bytes > limit - used || bytes > perTenant || bytes > perTenant - tenants[tenant])
      kj::throwFatalException(storageFailure(kj::Exception::Type::OVERLOADED,
          kj::str("upload scratch exhausted")));
    tenants[tenant] += bytes;
    used += bytes;
  }

  void release(const std::string& tenant, uint64_t bytes) {
    std::lock_guard guard(lock);
    auto entry = tenants.find(tenant);
    KJ_REQUIRE(entry != tenants.end() && bytes <= entry->second && bytes <= used,
        "invalid upload scratch release");
    used -= bytes;
    if (!(entry->second -= bytes)) tenants.erase(entry);
  }

  const BeforeIO before;

private:
  const uint64_t limit, perTenant;
  mutable std::mutex lock;
  uint64_t used = 0;
  std::map<std::string, uint64_t> tenants;
};

}  // namespace coworkerd::data
