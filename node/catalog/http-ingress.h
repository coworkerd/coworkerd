#pragma once

#include "gateway-ingress.h"
#include "live-catalog.h"
#include "../asset-layer.h"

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
};

// Give the ordinary HTTP asset layer a reader restricted to one selected
// package. A hash alone is never enough to cross the package boundary.
class IngressAssets final: public AssetReader {
public:
  explicit IngressAssets(const AdmittedIngress& admission)
      : revision(admission.execution.source.revision), package(admission.selection.version->contentHash) {}

  kj::Promise<AssetIndexRead> readAssetIndex(std::string hash, double) override {
    if (hash != package) co_return AssetIndexRead{nullptr, "unselected package"};
    auto object = revision->content({tenant(), state::CodeKey::PACKAGE, package});
    if (!object) co_return AssetIndexRead{nullptr, "missing selected package"};
    auto contents = state::readDirectory(*object);
    auto index = std::make_shared<AssetIndex>();
    index->bytes = contents.assetBytes;
    for (auto& asset: contents.assets) {
      sizes.emplace(asset.sha256, asset.bytes);
      index->byPath.emplace(asset.path, std::move(asset));
    }
    co_return AssetIndexRead{std::move(index), {}};
  }

  kj::Promise<AssetRead> readAssetBytes(std::string hash, double) override {
    auto size = sizes.find(hash);
    if (size == sizes.end()) co_return AssetRead{{}, "unlisted asset"};
    auto object = revision->content({tenant(), state::CodeKey::MODULE, hash});
    if (!object || object->bytes.size() != size->second || !state::verifyContent(*object))
      co_return AssetRead{{}, "unavailable asset"};
    co_return AssetRead{object->bytes, {}};
  }

private:
  Revision revision;
  std::string package;
  std::map<std::string, uint64_t> sizes;
  const std::string& tenant() const { return revision->view()->manifest.tenantId; }
};

// Call on the control loop after the management split and resource checks,
// before any asset lookup or placement. An empty result has sent the reply.
// On success hand the admission itself to placement, without selecting again.
template <typename Objects>
class HttpIngress final: public GatewayIngress {
public:
  using Dispatch = std::function<kj::Promise<void>(AdmittedIngress, kj::HttpMethod, kj::StringPtr,
      const kj::HttpHeaders&, kj::AsyncInputStream&, kj::HttpService::Response&, double)>;

  HttpIngress(LiveCatalog<Objects>& live, WorkerLimits limits, OpenSecret open,
      AssetStats& stats, kj::Timer& timer, const kj::HttpHeaderTable& table, Dispatch dispatch)
      : live(live), limits(limits), open(std::move(open)), stats(stats), timer(timer), table(table),
        dispatch(std::move(dispatch)) {
    KJ_REQUIRE(bool(this->dispatch), "missing tenant ingress dispatch");
  }
  KJ_DISALLOW_COPY_AND_MOVE(HttpIngress);

  kj::Promise<void> serve(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, kj::HttpService::Response& response, double deadline) override {
    auto admitted = co_await accept(method, url, headers, response, deadline);
    if (!admitted) co_return;
    co_await dispatch(std::move(*admitted), method, url, headers, body, response, deadline);
  }

  kj::Promise<std::optional<AdmittedIngress>> accept(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, kj::HttpService::Response& response, double deadline) {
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
      IngressAssets reader(admission);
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
  Dispatch dispatch;

  std::optional<RuntimeExecution> bind(const RuntimeRequest& request) {
    // Never include a thrown secret or storage diagnostic in the response.
    try {
      return live.consumers().bind(request, limits, open);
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
