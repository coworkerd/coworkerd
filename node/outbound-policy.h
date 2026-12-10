#pragma once

#include "tenancy.h"

#include <cstdint>
#include <memory>
#include <set>
#include <string>

namespace coworkerd {

// One immutable attachment snapshot. Parameter names are extracted once when
// the tenant record changes, then checked against each selected target version.
struct OutboundPolicyAttachment {
  TenantOutbound config;
  std::set<std::string> environmentNames;
};

struct OutboundRequestSource {
  std::string tenant, worker, version;
};

// Bound by the node when it publishes an execution, independently of any
// invocation metadata sent by the runtime.
struct InvocationExecutionSource {
  std::string worker, version, processId;
  uint64_t processGeneration = 0;
  bool operator==(const InvocationExecutionSource&) const = default;
};

struct OutboundEgressOperation;

// Presence on a node-owned invocation lease is the outbound role. The env
// descriptor carries values only; ordinary child allocations start without it.
struct OutboundPolicyInvocation {
  std::shared_ptr<const OutboundPolicyAttachment> attachment;
  OutboundRequestSource source;
  std::shared_ptr<OutboundEgressOperation> operation;
};

}  // namespace coworkerd
