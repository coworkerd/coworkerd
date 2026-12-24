#pragma once

#include "object-store.h"
#include "state/manifest.h"
#include "support.h"

#include <string>
#include <string_view>

namespace coworkerd::catalog {

inline std::string trialLogPrefix(const std::string& node, const std::string& worker, const std::string& version) {
  return R"([trial-load] {"nodeId":")" + jsonEscape(node) + R"(","target":")" +
      jsonEscape(worker + "@" + version) + '"';
}

// Node log only. Never retain exception descriptions, storage bodies, or refusal reasons.
struct TrialDiagnostic {
  const char* kind = nullptr;
  unsigned storageStatus = 0;

  // A damaged record cannot establish that a valid base is merely behind.
  static const char* storedRevisionFailure(const state::Manifest& record, std::string_view tenant, uint64_t wanted) {
    if (record.tenantId != tenant || !record.revision) return "invalid-manifest";
    return record.revision < wanted ? "base-behind" : "revision-mismatch";
  }

  static TrialDiagnostic exception(const kj::Exception& error) {
    if (!isStorageFailure(error)) return {"exception"};
    return {"storage", describeObjectCreateFailure(error).status};
  }

  // LiveCatalog turns preparation errors into refusals. The surrounding
  // Timer::timeoutAfter raises OVERLOADED if it wins the race.
  static TrialDiagnostic timedTrialException(const kj::Exception& error) {
    if (!isStorageFailure(error) && error.getType() == kj::Exception::Type::OVERLOADED) return {"deadline"};
    return exception(error);
  }

  std::string fields(std::string_view code = {}) const {
    std::string out = R"(,"proposalFailure":")";
    out += kind ? kind : "refusal";
    out += '"';
    if (storageStatus) out += R"(,"storageStatus":)" + std::to_string(storageStatus);
    for (auto known : {"STORAGE_UNAVAILABLE", "WORKER_INVALID", "INVALID_TRIAL",
                       "CACHE_FULL", "MISS_LIMIT", "ROUTE_NOT_FOUND"}) {
      if (code == known) out += std::string(R"(,"refusalCode":")") + known + '"';
    }
    return out;
  }
};

}  // namespace coworkerd::catalog
