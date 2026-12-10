#pragma once

#include "ingress-routing.h"
#include "invocation-rejection.h"
#include "native-resource-plan.h"

#include <kj/compat/http.h>
#include <map>
#include <mutex>

namespace coworkerd {

inline std::string ingressHost(std::string host) {
  if (host.starts_with('[')) {
    const auto close = host.find(']');
    return close == std::string::npos ? host : host.substr(0, close + 1);
  }
  return host.substr(0, host.find(':'));
}

inline std::string ingressPath(const std::string& url) { return url.substr(0, url.find('?')); }

// The credit is acquired before retaining a version and survives owner handoff.
// No event-loop objects or mutable deployment state cross this boundary.
struct SelectedIngressRequest {
  std::string host, path;
  DeploymentState::Selection selection;
  std::unique_ptr<NativeExecutionByteCredit> memory;
};

inline std::shared_ptr<const SelectedIngressRequest> selectIngressRequest(
    IngressRoutingPublication::Reader& reader, std::shared_ptr<NativeExecutionByteBudget> budget,
    std::string host, std::string path, uint64_t bytes) {
  auto credit = std::make_unique<NativeExecutionByteCredit>(
      std::move(budget), NativeExecutionBytes::INGRESS, std::max<uint64_t>(4096, bytes));
  if (!credit->isAcquired()) return {};
  const auto* view = reader.get();
  KJ_REQUIRE(view != nullptr, "ingress routing requires a published view");
  return std::make_shared<const SelectedIngressRequest>(SelectedIngressRequest{
      host, path, view->select(host, path), std::move(credit)});
}

// A ticket is consumed at most once. The sender owns the record while waiting;
// cancellation removes its weak entry without retaining its version or credit.
class SelectedIngressMailbox {
public:
  uint64_t put(const std::shared_ptr<const SelectedIngressRequest>& request) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(next != UINT64_MAX, "selected ingress ticket exhausted");
    const auto id = ++next;
    pending.emplace(id, request);
    return id;
  }
  std::shared_ptr<const SelectedIngressRequest> take(uint64_t id) {
    std::lock_guard lock(mutex);
    auto found = pending.find(id);
    if (found == pending.end()) return {};
    auto request = found->second.lock();
    pending.erase(found);
    return request;
  }
  void cancel(uint64_t id) { std::lock_guard lock(mutex); pending.erase(id); }
  size_t size() const { std::lock_guard lock(mutex); return pending.size(); }
private:
  mutable std::mutex mutex;
  uint64_t next = 0;
  std::map<uint64_t, std::weak_ptr<const SelectedIngressRequest>> pending;
};

// Read only on the control owner; a snapshot selection is not live authority.
inline std::pair<std::string, std::string> selectedIngressRefusal(
    const DeploymentState& deployment, const TenantView* tenants,
    const DeploymentState::Selection& selected) {
  if (selected.kind != DeploymentState::Selection::Kind::SELECTED) return {};
  const auto* worker = deployment.worker(selected.workerId);
  if (worker == nullptr) return {"WORKER_INVALID", "Worker was deleted before ingress admission"};
  if (!worker->valid) return {"WORKER_INVALID", worker->reason};
  if (tenants) {
    auto reason = tenants->unavailable(tenantOf(selected.workerId));
    if (!reason.empty()) return {"TENANT_UNAVAILABLE", std::move(reason)};
  }
  return {};
}

class SelectedIngressOwner: public kj::HttpService {
public:
  // Called only on the control owner, including the final drain flush.
  virtual void observeForwardingRefusals(uint64_t count) = 0;
  virtual kj::Promise<void> requestSelected(std::shared_ptr<const SelectedIngressRequest> selected,
      kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) = 0;
};

}  // namespace coworkerd
