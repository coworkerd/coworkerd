#pragma once

#include "gateway-ingress.h"
#include "live-catalog.h"
#include "../asset-layer.h"

namespace coworkerd::catalog {

// Call on the control loop after the management split and resource checks,
// before any asset lookup or placement. A prepared reply ends routing.
// On success hand the admission itself to placement, without selecting again.
template <typename Objects>
class HttpIngress final: public GatewayIngress {
public:
  HttpIngress(LiveCatalog<Objects>& live, WorkerLimits limits, OpenSecret open,
      AssetStats& stats, kj::Timer& timer, const kj::HttpHeaderTable& table)
      : live(live), limits(limits), open(std::move(open)), stats(stats), timer(timer), table(table) {}
  KJ_DISALLOW_COPY_AND_MOVE(HttpIngress);

  kj::Promise<PreparedBinding> bindPolicy(std::shared_ptr<const WorkerSource> child) override {
    return live.bindPolicy(std::move(child), limits, open);
  }

  std::shared_ptr<const WorkerSource> actorSource(
      const std::string& worker, const std::string& version) override {
    try {
      auto request = live.actorRequest(worker, version);
      if (!request) return {};
      auto execution = bind(*request);
      if (!execution) return {};
      auto pin = execution->source.workers.at(worker).pin;
      return WorkerSource::take(std::move(*execution), pin);
    } catch (const kj::Exception&) {
      return {};
    } catch (const std::exception&) {
      return {};
    }
  }

  const RuntimeConsumers& installedRuntime() const override { return live.consumers(); }
  const ResidentSecrets& currentSecrets() const override { return live.currentSecrets(); }
  uint64_t manifestReadBudget() const override { return live.manifestReadBudget(); }

  DeploymentStatus deploymentStatus(bool full) const override {
    auto generation = live.deployment().planVersion();
    return {generation, "{\"backend\":\"objectStore\",\"coverage\":\"loaded\",\"generation\":" +
        std::to_string(generation) + "," + live.statusFields(full) + "}"};
  }

  std::optional<std::string> memberDeployment(size_t bytesUsed) const override {
    std::string out = live.watchConnected()
        ? "{\"watchConnected\":true,\"progress\":" : "{\"watchConnected\":false,\"progress\":";
    if (bytesUsed >= NODE_SUMMARY_MAX_BYTES) return std::nullopt;
    auto report = live.deploymentReport(bytesUsed + out.size() + 1);
    if (!report) return std::nullopt;
    return out + report->json() + "}";
  }

  kj::Promise<Received> trial(VersionPin pin, state::Manifest edit,
      TrialDiagnostic* diagnostic = nullptr) override {
    return live.trial(std::move(pin), std::move(edit), limits, open, diagnostic);
  }

  bool trialCurrent(const PendingPlacement& placement) const override { return live.trialCurrent(placement); }
  kj::Promise<bool> verifyTrial(const PendingPlacement& placement) override { return live.verifyTrial(placement); }

  kj::Promise<Received> receive(
      std::string worker, SharedVersionPins pins) override {
    return live.receive(std::move(worker), std::move(pins), limits, open);
  }

  void publishGet(const Tenant& tenant, const std::string& host, const std::string& path,
      const std::string& route, uint32_t subrequests, uint64_t ttl, std::shared_ptr<const WorkerSource> admitted) override {
    live.publishGet(tenant, host, path, route, subrequests, ttl, std::move(admitted));
  }

  kj::Promise<Resolution> resolve(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, double deadline) override {
    std::string host = "localhost";
    KJ_IF_SOME(value, headers.get(kj::HttpHeaderId::HOST)) { host = value.cStr(); }
    auto path = requestPath(url);
    auto prepared = co_await live.prepare(host, path);
    if (auto error = std::get_if<Refusal>(&prepared)) {
      co_return refuse(*error, method, deadline);
    }
    auto request = std::get<RuntimeRequest>(std::move(prepared));
    auto id = workerFullId(request.views().source->manifest.tenantId, request.worker());
    auto execution = bind(request);
    if (!execution) {
      Refusal error{503, "WORKER_INVALID", "Cannot prepare Worker " + id, false, {}};
      co_return refuse(error, method, deadline);
    }

    auto& source = execution->source;
    auto pins = std::make_shared<VersionPins>();
    for (const auto& [worker, bound]: source.workers) pins->emplace(worker, bound.pin);
    // The local definition belongs to the selected immutable revision.
    auto version = std::shared_ptr<const VersionDefinition>(source.revision, &source.definition(id));
    DeploymentState::Selection selected{DeploymentState::Selection::Kind::SELECTED,
        {}, id, {}, version, std::move(pins)};
    AdmittedIngress admission{std::move(selected), std::move(request), std::move(*execution), {}};
    if (version->assets) {
      auto reader = std::make_shared<PackageAssets>(admission.execution.source, *version);
      live.publishAsset(runtimeHostname(std::move(host)), admission.request.views().source, {version, reader});
      AssetLayer layer(*reader, stats, timer, 0, table);
      auto reply = co_await layer.prepare(*version, AssetLayer::Source::INGRESS, method, path, headers, deadline);
      KJ_IF_SOME(http, reply) { co_return kj::mv(http); }
    }
    admission.placement = PendingPlacement::admit(live.tenants(), admission.request);
    if (!admission.placement) {
      Refusal error{503, "STORAGE_UNAVAILABLE", "Cannot retain selected tenants", true, {}};
      co_return refuse(error, method, deadline);
    }
    co_return std::move(admission);
  }

private:
  LiveCatalog<Objects>& live;
  WorkerLimits limits;
  OpenSecret open;
  AssetStats& stats;
  kj::Timer& timer;
  const kj::HttpHeaderTable& table;

  std::optional<RuntimeExecution> bind(const RuntimeRequest& request) {
    // Never include a thrown secret or storage diagnostic in the response.
    try {
      return live.consumers().bind(request, limits, live.trackSecrets(open));
    } catch (const kj::Exception&) {
      return {};
    } catch (const std::exception&) {
      return {};
    }
  }

  kj::Own<PreparedHttpReply> refuse(const Refusal& error, kj::HttpMethod method, double deadline) {
    kj::HttpHeaders out(table);
    out.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto body = live.refusalBody(error, deadline, out);
    const auto length = body.size();
    if (method == kj::HttpMethod::HEAD) body.clear();
    return kj::heap<PreparedHttpReply>(error.status, error.status == 404 ? "Not Found" : "Service Unavailable",
        out, std::move(body), length);
  }
};

}  // namespace coworkerd::catalog
