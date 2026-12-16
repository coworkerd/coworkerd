#pragma once

#include "tenant-identity.h"

#include <functional>

namespace coworkerd::control {

// The same admitted client is used for publication and trial discovery.
// The launcher retains its client, views and transport through settlement.
struct TrialService {
  ObjectStore& storage;
  kj::Timer& timer;
  kj::Network& network;
  const kj::HttpHeaderTable& headers;
  std::string managementToken;
  uint32_t ttlSeconds, graceMs;
  std::function<bool()> admitted;
};

struct TrialResult {
  // Operator diagnostics can include addresses. Do not forward to tenants.
  std::string record;
  std::optional<TenantRefusal> refusal;
  // Only the matched node's verdict can supply the public load diagnostic.
  std::string category, message;
  bool loaded = false;  // Unchanged pointers and asset-only versions skip loading.
};

// The target is a stored definition, including the directory digest. The
// caller publishes only if this succeeds and the base is still current.
kj::Promise<TrialResult> tryActivation(TrialService& service, const state::Manifest& base,
    const state::Manifest& proposed, std::shared_ptr<const VersionDefinition> target,
    state::ManifestLimits limits);

}  // namespace coworkerd::control
