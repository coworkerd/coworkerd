#pragma once
#include "resident-http-stream.h"
#include "invocation-rejection.h"

#include <deque>
#include <mutex>
#include <string>

namespace coworkerd::resident_http {

// Only the supervisor can supply a cause when the worker lost its reply.
// The normal path carries the native measurement on the lane itself.
inline std::mutex limitLock;
inline std::deque<std::pair<std::string, Outcome>> limits;
inline void recordLimit(const std::string& id, Outcome cause) {
  std::lock_guard lock(limitLock);
  if (limits.size() >= 4096) limits.pop_front();
  limits.emplace_back(id, cause);
}
inline Outcome takeLimit(const std::string& id) {
  std::lock_guard lock(limitLock);
  for (auto it = limits.begin(); it != limits.end(); ++it) {
    if (it->first == id) {
      auto cause = it->second;
      limits.erase(it);
      return cause;
    }
  }
  return Outcome::UNCERTAIN;
}

inline InvocationRejection rejection(Outcome code, const std::string& feature = {}) {
  switch (code) {
    case Outcome::CAPACITY:
    case Outcome::RETIRED: {
      InvocationRejection result{503, "OVERLOADED", code == Outcome::CAPACITY
          ? "child capacity" : "ordinary execution owner retiring"};
      result.notExecuted = result.retryable = true;
      return result;
    }
    case Outcome::EXPIRED: {
      InvocationRejection result{410, "LEASE_EXPIRED", "lease expired before dispatch"};
      result.notExecuted = true;
      return result;
    }
    case Outcome::UNSUPPORTED:
      return {501, "NOT_SUPPORTED", feature.empty() ? "operation is not supported" : "NOT_SUPPORTED: " + feature};
    case Outcome::CPU: return {503, "CPU_LIMIT_EXCEEDED", "CPU limit exceeded during execution"};
    case Outcome::MEMORY: return {503, "MEMORY_LIMIT_EXCEEDED", "Memory limit exceeded during execution"};
    case Outcome::PRESSURE: return {503, "PROCESS_MEMORY_PRESSURE", "process memory pressure"};
    default: return {503, "RESULT_UNCERTAIN", "worker result unavailable after dispatch"};
  }
}
}  // namespace coworkerd::resident_http
