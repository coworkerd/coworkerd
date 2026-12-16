#pragma once

#include "gateway-ingress.h"
#include "live-catalog.h"
#include "../asset-layer.h"

namespace coworkerd::catalog {

// Call on the control loop after the management split and resource checks,
// before any asset lookup or placement. An empty result has sent the reply.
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

  kj::Promise<Received> trial(VersionPin pin, state::Manifest edit) override {
    return live.trial(std::move(pin), std::move(edit), limits, open);
  }

  bool trialCurrent(const PendingPlacement& placement) const override { return live.trialCurrent(placement); }
  kj::Promise<bool> verifyTrial(const PendingPlacement& placement) override { return live.verifyTrial(placement); }

  kj::Promise<Received> receive(
      std::string worker, SharedVersionPins pins) override {
    return live.receive(std::move(worker), std::move(pins), limits, open);
  }

  kj::Promise<std::optional<AdmittedIngress>> accept(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, kj::HttpService::Response& response, double deadline) override {
    std::string host = "localhost";
    KJ_IF_SOME(value, headers.get(kj::HttpHeaderId::HOST)) { host = value.cStr(); }
    auto path = requestPath(url);
    auto prepared = co_await live.prepare(std::move(host), path);
    if (auto error = std::get_if<Refusal>(&prepared)) {
      co_await refuse(*error, method, response, deadline);
      co_return std::nullopt;
    }
    auto request = std::get<RuntimeRequest>(std::move(prepared));
    auto id = workerFullId(request.views().source->manifest.tenantId, request.worker());
    auto execution = bind(request);
    if (!execution) {
      Refusal error{503, "WORKER_INVALID", "Cannot prepare Worker " + id, false, {}};
      co_await refuse(error, method, response, deadline);
      co_return std::nullopt;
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
      PackageAssets reader(admission.execution.source.revision, *version);
      AssetLayer layer(reader, stats, timer, 0, table);
      if (co_await layer.serve(*version, AssetLayer::Source::INGRESS, method, path, headers, response, deadline))
        co_return std::nullopt;
    }
    admission.placement = PendingPlacement::admit(live.tenants(), admission.request);
    if (!admission.placement) {
      Refusal error{503, "STORAGE_UNAVAILABLE", "Cannot retain selected tenants", true, {}};
      co_await refuse(error, method, response, deadline);
      co_return std::nullopt;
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

  kj::Promise<void> refuse(const Refusal& error, kj::HttpMethod method,
      kj::HttpService::Response& response, double deadline) {
    kj::HttpHeaders out(table);
    out.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto body = live.refusalBody(error, deadline, out);
    auto stream = response.send(error.status, error.status == 404 ? "Not Found" : "Service Unavailable",
        out, body.size());
    if (method != kj::HttpMethod::HEAD) co_await stream->write(kj::arrayPtr(body.data(), body.size()).asBytes());
  }
};

}  // namespace coworkerd::catalog
