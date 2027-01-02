#pragma once

#include "../asset-layer.h"
#include "../selected-ingress.h"
#include "../request-lease.h"
#include "availability.h"
#include "resident-secrets.h"
#include "worker-source.h"
#include "support.h"

#include <kj/timer.h>

namespace coworkerd::catalog {

// Keep the execution on the control loop. Only the immutable version
// and its pins need to travel with the accepting loop's selection.
struct AdmittedIngress {
  DeploymentState::Selection selection;
  RuntimeRequest request;
  RuntimeExecution execution;
  // Release after placement or on cancellation. The two request views
  // and executable closures must survive through the last response use.
  std::unique_ptr<PendingPlacement> placement;

  std::shared_ptr<const WorkerSource> takeSource() {
    KJ_REQUIRE(placement != nullptr && selection.version && selection.pins &&
        execution.source.revision && selection.workerId == selection.version->workerId,
        "incomplete Worker admission");
    KJ_REQUIRE(execution.source.workers.contains(selection.workerId) &&
        &execution.source.definition(selection.workerId) == selection.version.get(),
        "changed ingress definition");
    KJ_REQUIRE(selection.pins->size() == execution.source.workers.size(), "changed ingress closure");
    for (const auto& [id, worker]: execution.source.workers) {
      auto it = selection.pins->find(id);
      KJ_REQUIRE(it != selection.pins->end() && it->second == worker.pin, "changed ingress pin");
    }
    return WorkerSource::take(std::move(execution), versionPin(*selection.version));
  }
};

// Select once on CONTROL after the management, drain and resource checks.
// Direct HTTP has a response already. Native preparation only has metadata.
class GatewayIngress {
public:
  virtual ~GatewayIngress() noexcept(false) = default;
  virtual void publishGet(const Tenant&, const std::string&, const std::string&, const std::string&,
      uint32_t, uint64_t, std::shared_ptr<const WorkerSource>) {}
  using Resolution = kj::OneOf<AdmittedIngress, kj::Own<PreparedHttpReply>>;
  virtual kj::Promise<Resolution> resolve(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, double deadline) = 0;

  kj::Promise<std::optional<AdmittedIngress>> accept(kj::HttpMethod method,
      kj::StringPtr url, const kj::HttpHeaders& headers, kj::HttpService::Response& response,
      double deadline) {
    auto result = co_await resolve(method, url, headers, deadline);
    if (result.is<AdmittedIngress>()) co_return kj::mv(result.get<AdmittedIngress>());
    co_await result.get<kj::Own<PreparedHttpReply>>()->send(response);
    co_return std::nullopt;
  }

  using PreparedBinding = std::variant<std::shared_ptr<const WorkerSource>, Refusal>;
  virtual kj::Promise<PreparedBinding> bindPolicy(std::shared_ptr<const WorkerSource> child) = 0;
  virtual std::shared_ptr<const WorkerSource> actorSource(
      const std::string& worker, const std::string& version) = 0;

  // A normal service call made by a policy Worker can wait for another
  // tenant. The pending call ends with its caller or its original lease.
  kj::Promise<PreparedBinding> bindPolicyUntil(std::shared_ptr<const WorkerSource> child,
      kj::Timer& timer, double deadline, std::shared_ptr<RequestLease> caller = {}) {
    auto ended = []() -> PreparedBinding {
      return Refusal{410, "LEASE_EXPIRED", "Lease expired during policy lookup", false, {}};
    };
    const auto remaining = deadline - monotonicTimeMs();
    if (!(remaining > 0 && deadline < double(INT64_MAX) / 1000000) ||
        (caller && caller->remainingMs() == 0)) co_return ended();
    auto timeout = timer.afterDelay(static_cast<int64_t>(remaining * 1000) * kj::MICROSECONDS).then(ended);
    auto pending = bindPolicy(std::move(child)).exclusiveJoin(kj::mv(timeout));
    if (caller) pending = pending.exclusiveJoin(caller->whenPendingCallInterrupted().then(ended));
    auto result = co_await kj::mv(pending);
    if (caller && caller->remainingMs() == 0) co_return ended();
    co_return std::move(result);
  }

  using Received = std::variant<ReceivedWorker, Refusal>;
  virtual const ResidentSecrets& currentSecrets() const = 0;
  virtual const RuntimeConsumers& installedRuntime() const = 0;

  // Pool accounting looks up the installed limits without a cold read.
  // A forwarded definition absent here only inherits the tenant defaults.
  // Dispatch itself uses the limits bound to its immutable source.
  WorkerLimits namedLimits(const std::string& id) const {
    if (!workerFullName(id)) return {};
    auto ticket = installedRuntime().current(tenantOf(id));
    if (!ticket) return {};
    const auto& manifest = ticket->revision->view()->manifest;
    auto limits = manifest.defaultLimits;
    auto worker = manifest.workers.find(workerNameOf(id));
    if (worker != manifest.workers.end() && worker->second.active) {
      const auto& named = worker->second.active->limits;
      if (named.cpuMs) limits.cpuMs = named.cpuMs;
      if (named.memoryMiB) limits.memoryMiB = named.memoryMiB;
    }
    return limits;
  }

  // Local plan changes invalidate caches. Only per-writer positions
  // and pending refreshes can confirm a deployment.
  struct DeploymentStatus {
    uint64_t generation;
    std::string json;
  };
  virtual DeploymentStatus deploymentStatus(bool full) const = 0;
  // Include all enclosing fields and delimiters in bytesUsed. A stopped
  // catalog or an envelope without room for progress cannot acknowledge.
  virtual std::optional<std::string> memberDeployment(size_t bytesUsed) const = 0;
  virtual uint64_t manifestReadBudget() const = 0;
  virtual kj::Promise<Received> trial(VersionPin pin, state::Manifest edit,
      TrialDiagnostic* diagnostic = nullptr) = 0;
  virtual bool trialCurrent(const PendingPlacement& placement) const = 0;
  virtual kj::Promise<bool> verifyTrial(const PendingPlacement& placement) = 0;
  virtual kj::Promise<Received> receive(
      std::string worker, SharedVersionPins pins) = 0;

  // Cancel a slow private read with the peer lease. No placement pins
  // or retries survive the canceled coroutine. Never cast a remote time
  // outside the clock's nanosecond range to an integer.
  kj::Promise<Received> receiveUntil(std::string worker, SharedVersionPins pins,
      kj::Timer& timer, double deadline) {
    auto expired = []() -> Received {
      return Refusal{410, "LEASE_EXPIRED", "lease expired during peer lookup", false, {}};
    };
    const auto remaining = deadline - monotonicTimeMs();
    if (!(remaining > 0 && deadline < double(INT64_MAX) / 1000000)) return expired();
    auto timeout = timer.afterDelay(static_cast<int64_t>(remaining * 1000) * kj::MICROSECONDS).then(expired);
    return receive(std::move(worker), std::move(pins)).exclusiveJoin(kj::mv(timeout));
  }

  static void checkRequest(SelectedIngressOwner& owner,
      const std::shared_ptr<const SelectedIngressRequest>& selected) {
    KJ_REQUIRE(owner.selectsIngressOnControl() && selected != nullptr && selected->http.has_value());
    KJ_REQUIRE(selected->memory != nullptr && selected->memory->isAcquired(), "missing ingress memory");
    KJ_REQUIRE(!selected->selection.version && !selected->selection.pins &&
        !selected->assetRouteDeadline && !selected->mayServeAssets, "catalog request was already routed");
  }

  // Keep the wait and memory reservations through the HTTP handoff.
  static PreparedIngressResult prepare(SelectedIngressOwner& owner,
      std::shared_ptr<const SelectedIngressRequest> selected) {
    checkRequest(owner, selected);
    return PreparedIngressHttp{kj::heap<Handoff>(owner, std::move(selected))};
  }

private:
  class Handoff final: public kj::HttpService {
  public:
    Handoff(SelectedIngressOwner& owner, std::shared_ptr<const SelectedIngressRequest> selected)
        : owner(owner), selected(std::move(selected)) {}

    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      auto captured = std::exchange(selected, {});
      KJ_REQUIRE(captured != nullptr && captured->http->method == method && captured->http->url == url.cStr(),
          "missing or changed ingress request");
      std::string host = "localhost";
      KJ_IF_SOME(value, headers.get(kj::HttpHeaderId::HOST)) { host = value.cStr(); }
      KJ_REQUIRE(captured->host == ingressHost(std::move(host)), "changed ingress host");
      return owner.requestSelected(std::move(captured), method, url, headers, body, response);
    }

  private:
    SelectedIngressOwner& owner;
    std::shared_ptr<const SelectedIngressRequest> selected;
  };
};

}  // namespace coworkerd::catalog
