#pragma once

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

class UploadScratch {
public:
  enum class Operation { WRITE, READ };
  using BeforeIO = std::function<void(Operation, uint64_t)>;
  UploadScratch(uint64_t bytes, uint64_t perTenant, BeforeIO before = {})
      : before(std::move(before)), limit(bytes), perTenant(perTenant) {
    KJ_REQUIRE(perTenant && perTenant <= bytes / 2);
  }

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
    used -= bytes;
    if (!(tenants.at(tenant) -= bytes)) tenants.erase(tenant);
  }

  const BeforeIO before;

private:
  const uint64_t limit, perTenant;
  mutable std::mutex lock;
  uint64_t used = 0;
  std::map<std::string, uint64_t> tenants;
};

}  // namespace coworkerd::data
