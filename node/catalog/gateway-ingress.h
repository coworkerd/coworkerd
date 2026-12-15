#pragma once

#include "../selected-ingress.h"
#include "worker-source.h"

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
    std::shared_ptr<const RuntimeClosure> policy;
    if (execution.outbound) policy = std::make_shared<const RuntimeClosure>(std::move(*execution.outbound));
    return std::make_shared<const WorkerSource>(
        std::make_shared<const RuntimeClosure>(std::move(execution.source)),
        versionPin(*selection.version), std::move(policy));
  }
};

// Both listener handoffs and direct HTTP calls enter accept() on CONTROL
// after management, draining and memory checks. A missing result means
// the catalog already answered (assets or a refusal).
class GatewayIngress {
public:
  virtual ~GatewayIngress() noexcept(false) = default;
  virtual kj::Promise<std::optional<AdmittedIngress>> accept(kj::HttpMethod method,
      kj::StringPtr url, const kj::HttpHeaders& headers, kj::HttpService::Response& response,
      double deadline) = 0;

  // Keep the wait and memory reservations through the HTTP handoff.
  // The gateway exchanges the wait for its active count without yielding.
  static PreparedIngressResult prepare(SelectedIngressOwner& owner,
      std::shared_ptr<const SelectedIngressRequest> selected) {
    KJ_REQUIRE(owner.selectsIngressOnControl() && selected != nullptr && selected->http.has_value());
    KJ_REQUIRE(selected->memory != nullptr && selected->memory->isAcquired(), "missing ingress memory");
    KJ_REQUIRE(!selected->selection.version && !selected->selection.pins &&
        !selected->assetRouteDeadline && !selected->mayServeAssets, "catalog request was already routed");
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
