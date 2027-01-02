#pragma once

#include <cstddef>
#include <deque>
#include <map>
#include <memory>
#include <string>
#include <utility>

namespace coworkerd {

// A cold recipient (including old runtimes) needs the original definition.
// CONTROL records the splice positions while encoding. Never look for JSON
// member names in user-provided data on the forwarding thread.
struct LoadFallback {
  std::shared_ptr<const std::string> definition;
  std::string secrets;  // Per admission only. Never published in the cache.
  size_t prefixBytes = 0;
  // For tenant objects the entire routing tail survives, with an updated
  // byte count for the full descriptor. Ordinary calls replace their suffix.
  size_t queuedBegin = 0, queuedEnd = 0;

  size_t additionalBytes() const {
    return definition ? definition->size() + secrets.size() : 0;
  }

  std::string full(const std::string& invocation) const {
    std::string out;
    out.reserve((queuedBegin ? invocation.size() : prefixBytes + 1) + additionalBytes());
    out.append(invocation, 0, prefixBytes);
    out += *definition;
    out += secrets;
    if (queuedBegin) {
      out.append(invocation, prefixBytes, queuedBegin - prefixBytes);
      out += std::to_string(prefixBytes + 1 + additionalBytes());
      out.append(invocation, queuedEnd);
    } else {
      out += '}';
    }
    return out;
  }
};

namespace resident_http { struct Admission; }

struct OrdinaryLoad: LoadFallback {
  // CONTROL identified the deployment and issued the lease. Transport must not
  // rediscover those inputs by parsing the generated wire descriptor.
  // Non-empty only for a catalog-authorized plain HTTP target.
  std::shared_ptr<resident_http::Admission> httpAdmission;
  std::string httpWorker;
  std::string route;
  double expiresAtMonotonicMs = 0;
};

// Only CONTROL accesses the index. The admitted plan fingerprint includes the
// tenant-qualified version, effective limits, bindings and environment revision.
// Namespace IDs and call-tree selections travel separately on every invocation.
// No mutable catalog, secret value, request or KJ object crosses owners here.
class OrdinaryDefinitions {
public:
  static constexpr size_t MAX_BYTES = 4u << 20;
  static constexpr size_t MAX_ENTRIES = 2048;

  template <typename Build>
  std::shared_ptr<const std::string> get(const std::string& revision, Build&& build) {
    if (auto at = entries.find(revision); at != entries.end()) return at->second;
    auto value = std::make_shared<const std::string>(build());
    const auto amount = value->capacity() + 1;
    if (revision.empty() || amount > MAX_BYTES) return value;
    while (entries.size() >= MAX_ENTRIES || bytes + amount > MAX_BYTES) {
      auto at = entries.find(order.front());
      bytes -= at->second->capacity() + 1;
      order.pop_front();
      entries.erase(at);
    }
    auto at = entries.emplace(revision, value).first;
    try {
      order.push_back(at->first);
    } catch (...) {
      entries.erase(at);
      throw;
    }
    bytes += amount;
    return value;
  }

private:
  std::map<std::string, std::shared_ptr<const std::string>> entries;
  std::deque<std::string> order;
  size_t bytes = 0;
};

}  // namespace coworkerd
