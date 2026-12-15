#pragma once

#include "../selected-ingress.h"

namespace coworkerd::catalog {

// The control loop owns the catalog and the Worker dispatcher. Both a
// direct request and a listener handoff enter serve() after the gateway's
// management, drain and resource checks. A return always ends the request.
class GatewayIngress {
public:
  virtual ~GatewayIngress() noexcept(false) = default;
  virtual kj::Promise<void> serve(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, kj::AsyncInputStream& body,
      kj::HttpService::Response& response, double deadline) = 0;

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
