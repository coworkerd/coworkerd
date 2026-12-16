#include "control.h"
#include "support.h"

#include <kj/encoding.h>

#include <iostream>
#include <sstream>
#include <strings.h>

using namespace coworkerd;

namespace {
class Store final: public kj::HttpService {
public:
  explicit Store(const kj::HttpHeaderTable& table): table(table) {}
  std::map<std::string, std::string> objects;
  uint32_t tenantPuts = 0;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& input, Response& response) override {
    std::string target = url.cStr(), key = target.substr(0, target.find('?'));
    if (key == "/coworkerd") key.clear();
    else {
      KJ_REQUIRE(key.starts_with("/coworkerd/"));
      key.erase(0, std::string("/coworkerd/").size());
    }
    uint status = 200;
    std::string bytes;
    if (method == kj::HttpMethod::GET && target.find("list-type=2") != std::string::npos) {
      std::string prefix;
      if (const auto at = target.find("prefix="); at != std::string::npos) {
        auto encoded = target.substr(at + 7, target.find('&', at) - (at + 7));
        prefix = kj::decodeUriComponent(kj::arrayPtr(encoded.data(), encoded.size())).cStr();
      }
      bytes = "<ListBucketResult><IsTruncated>false</IsTruncated>";
      for (const auto& [name, value] : objects) if (name.starts_with(prefix)) {
        bytes += "<Contents><Key>" + name + "</Key><Size>" + std::to_string(value.size()) + "</Size>"
            "<LastModified>2026-01-01T00:00:00Z</LastModified></Contents>";
      }
      bytes += "</ListBucketResult>";
    } else if (method == kj::HttpMethod::GET) {
      if (auto found = objects.find(key); found != objects.end()) bytes = found->second;
      else status = 404;
    } else if (method == kj::HttpMethod::HEAD) {
      status = objects.contains(key) ? 200 : 404;
    } else if (method == kj::HttpMethod::DELETE) {
      objects.erase(key);
      status = 204;
    } else if (method == kj::HttpMethod::PUT) {
      auto data = co_await input.readAllText();
      bool conditional = false;
      headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
        if (strcasecmp(name.cStr(), "if-none-match") == 0 && value == "*") conditional = true;
      });
      if (key.starts_with("tenants/")) ++tenantPuts;
      if (conditional && objects.contains(key)) status = 412;
      else objects[key] = data.cStr();
    } else KJ_FAIL_REQUIRE("unexpected store method");
    kj::HttpHeaders answerHeaders(table);
    auto output = response.send(status, "fixture", answerHeaders, uint64_t(bytes.size()));
    if (!bytes.empty()) co_await output->write(kj::arrayPtr(bytes.data(), bytes.size()).asBytes());
  }
private:
  const kj::HttpHeaderTable& table;
};

void withStore(auto test, auto... args) {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto& network = io.provider->getNetwork();
  auto address = network.parseAddress("127.0.0.1", 0).wait(io.waitScope);
  auto listener = address->listen();
  kj::HttpHeaderTable headers;
  Store service(headers);
  kj::HttpServer server(timer, headers, service);
  auto http = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
  ObjectStoreConfig config;
  config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
  config.accessKey = "fixture";
  config.secretKey = "fixture";
  ObjectStore storage(config, network, timer);
  std::ostringstream log;
  ManifestStore state(storage, timer, std::nullopt, log);
  ControlContext context{storage, state, timer, network, headers, "fixture"};
  test(context, service, io, args...);
}

void systemTenant(ControlContext& context, Store& service, kj::AsyncIoContext& io) {
  auto& state = context.state;
  auto& wait = io.waitScope;
  auto create = createTenant(state, R"({"name":"default"})").wait(wait);
  KJ_REQUIRE(create.status == 400 && create.code == "INVALID_REQUEST" && service.objects.empty());

  // A refused first revision normally rolls back by removing the tenant
  // prefix. A hostname conflict must never do that to the system tenant.
  auto other = createTenant(state, R"({"id":"other","hostnames":["owned.example"]})").wait(wait);
  KJ_REQUIRE(other.status == 200 && state.index().tenants.contains("other"));
  auto conflict = kj::runCatchingExceptions([&] {
    state.writeTenant(DEFAULT_TENANT, [](TenantManifest& next) -> kj::Promise<void> {
      auto& record = next.record.emplace();
      record.name = DEFAULT_TENANT;
      record.hostnames = {"owned.example"};
      co_return;
    }, true).wait(wait);
  });
  KJ_REQUIRE(conflict != kj::none && state.tenant(DEFAULT_TENANT) != nullptr);
  KJ_REQUIRE(service.objects.contains(revisionKey(tenantManifestPrefix(DEFAULT_TENANT), 1)));
  state.writeTenant(DEFAULT_TENANT, [](TenantManifest& next) -> kj::Promise<void> {
    next.record.emplace().name = DEFAULT_TENANT;
    co_return;
  }, true).wait(wait);

  // Even a stale index entry must not confer access to the system tenant.
  CredentialToken token{std::string(16, 'a'), std::string(64, 'b')};
  state.writeCredentials([&](CredentialIndex& index) -> kj::Promise<void> {
    auto& record = index.credentials[token.keyId];
    record.keyId = token.keyId;
    record.scope = "tenant:default";
    record.sha256 = sha256Hex(token.secret);
    co_return;
  }).wait(wait);
  kj::HttpHeaders request(context.headers);
  request.addPtr("Authorization", kj::str("Bearer ", credentialText(token).c_str()));
  auto auth = authenticate(state, "", request);
  KJ_REQUIRE(!auth.caller && auth.refusal.status == 401);

  const auto before = service.objects;
  auto forbidden = [](ApiAnswer answer) {
    KJ_REQUIRE(answer.status == 403 && answer.code == "FORBIDDEN");
  };
  forbidden(updateTenant(state, DEFAULT_TENANT, R"({"quotas":{"workers":1}})").wait(wait));
  forbidden(createCredential(state, DEFAULT_TENANT, "{}").wait(wait));
  forbidden(deleteTenant(context, DEFAULT_TENANT).wait(wait));
  forbidden(createDatabase(state, DEFAULT_TENANT, "blocked").wait(wait));
  forbidden(deleteDatabase(state, DEFAULT_TENANT, "blocked").wait(wait));
  forbidden(deleteNamespaceRecord(state, DEFAULT_TENANT, "app", "Counter").wait(wait));
  auto refused = [](const std::string& answer) {
    KJ_REQUIRE(answer.find("\"ok\":false") != std::string::npos && answer.find("system tenant") != std::string::npos);
  };
  refused(controlRemove(context, "default/app").wait(wait));
  refused(controlDeleteTenantObjects(context, DEFAULT_TENANT).wait(wait));

  auto cannotDelete = [&](auto operation) {
    auto failure = kj::runCatchingExceptions([&] { operation.wait(wait); });
    KJ_REQUIRE(failure != kj::none);
    KJ_REQUIRE(service.objects == before && state.index().tenants.contains(DEFAULT_TENANT));
  };
  cannotDelete(state.writeTenant(DEFAULT_TENANT, [](TenantManifest& next) -> kj::Promise<void> {
    next.record->status = "deleting";
    co_return;
  }, false));
  cannotDelete(state.writeTenant(DEFAULT_TENANT, [](TenantManifest& next) -> kj::Promise<void> {
    next.record.reset();
    co_return;
  }, true));
  cannotDelete(state.writeTenant(DEFAULT_TENANT, [](TenantManifest& next) -> kj::Promise<void> {
    next.record->deletion = "{}";
    co_return;
  }, false));
  cannotDelete(state.forgetTenant(DEFAULT_TENANT));
  KJ_REQUIRE(state.tenant(DEFAULT_TENANT)->record->status == "active");
}

void activationDuringDeletion(ControlContext& context, Store& service, kj::AsyncIoContext& io, bool remove) {
  auto& state = context.state;
  VersionDefinition version;
  version.workerId = "gone/app";
  version.versionId = "v1";
  version.format = "v2";
  version.compatibilityDate = "2026-01-01";
  version.mainModule = "index.js";
  version.contentHash = deploymentSha256(version.key());
  version.definitionHash = deploymentSha256(definitionEncoding(version));
  state.rememberDefinition(version);
  state.writeTenant("gone", [&](TenantManifest& next) -> kj::Promise<void> {
    next.record.emplace();
    next.record->name = "gone";
    next.workers["app"].versions["v1"] = {version.definitionHash, 1};
    next.workers["app"].active = {"v1", version.definitionHash, {}};
    co_return;
  }, true).wait(io.waitScope);
  const auto unchanged = controlActivate(context, "gone/app", "v1", std::nullopt).wait(io.waitScope);
  KJ_REQUIRE(unchanged.find("\"unchanged\":true") != std::string::npos, unchanged.c_str());

  // Hold the tenant's turn while the mirror still names an active tenant. Queue
  // deletion before activation, then let activation read that mirror and block
  // behind deletion. No timer or network speed determines this ordering.
  auto release = kj::newPromiseAndFulfiller<void>();
  auto held = state.writeTenant("gone", [&](TenantManifest&) -> kj::Promise<void> {
    co_await kj::mv(release.promise);
  }, false).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!held.poll(io.waitScope));
  auto deleting = state.writeTenant("gone", [](TenantManifest& next) -> kj::Promise<void> {
    next.record->status = "deleting";
    co_return;
  }, false).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!deleting.poll(io.waitScope));
  kj::Promise<void> forgotten = kj::READY_NOW;
  if (remove) {
    forgotten = state.forgetTenant("gone").then([](ManifestStore::Forgotten result) {
      KJ_REQUIRE(result.failed == 0 && result.removed > 0);
    }).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!forgotten.poll(io.waitScope));
  }
  const auto putsBefore = service.tenantPuts;
  auto activation = controlActivate(context, "gone/app", "v1", std::nullopt).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!activation.poll(io.waitScope), "activation must wait behind deletion");
  KJ_REQUIRE(service.tenantPuts == putsBefore, "the blocked activation must not write");
  release.fulfiller->fulfill();
  held.wait(io.waitScope);
  deleting.wait(io.waitScope);
  forgotten.wait(io.waitScope);
  const auto answer = activation.wait(io.waitScope);
  if (remove) {
    for (const auto& [key, bytes] : service.objects)
      KJ_REQUIRE(!key.starts_with("tenants/gone/"), "activation must not recreate deleted tenant objects", key.c_str());
    KJ_REQUIRE(state.tenant("gone") == nullptr, "the deleted tenant must stay absent");
  }
  const auto reason = remove ? "there is no tenant gone" : "tenant gone is being deleted; nothing written";
  KJ_REQUIRE(answer.find("\"ok\":false") != std::string::npos && answer.find(reason) != std::string::npos,
      "activation must refuse the tenant state seen under its turn", answer.c_str());
  KJ_REQUIRE(answer.find("unchanged") == std::string::npos);
}
void limitsDuringCeilingChange(ControlContext& context, Store&, kj::AsyncIoContext& io, bool cpu) {
  auto& state = context.state;
  state.writeTenant("limits", [](TenantManifest& next) -> kj::Promise<void> {
    next.record.emplace();
    next.record->name = "limits";
    next.record->quotas.maxWorkerCpuMs = 1000;
    next.record->quotas.maxWorkerMemoryMiB = 512;
    next.workers["app"].active = {"v1", std::string(64, 'a'), {100, 64}};
    co_return;
  }, true).wait(io.waitScope);
  const WorkerLimits requested{500, 256};
  KJ_REQUIRE(workerLimitsRefusal(*state.tenant("limits")->record, requested).empty(), "the handler's earlier check passes");

  auto release = kj::newPromiseAndFulfiller<void>();
  auto held = state.writeTenant("limits", [&](TenantManifest&) -> kj::Promise<void> {
    co_await kj::mv(release.promise);
  }, false).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!held.poll(io.waitScope));
  auto lowering = state.writeTenant("limits", [&](TenantManifest& next) -> kj::Promise<void> {
    if (cpu) next.record->quotas.maxWorkerCpuMs = 400;
    else next.record->quotas.maxWorkerMemoryMiB = 128;
    co_return;
  }, false).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!lowering.poll(io.waitScope));
  auto updating = controlLimits(context, "limits/app", requested).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!updating.poll(io.waitScope), "the limits write waits behind the ceiling change");
  release.fulfiller->fulfill();
  held.wait(io.waitScope);
  const auto lowered = lowering.wait(io.waitScope);
  const auto answer = updating.wait(io.waitScope);
  const std::string quota = cpu ? "maxWorkerCpuMs" : "maxWorkerMemoryMiB";
  KJ_REQUIRE(answer.find("\"ok\":false") != std::string::npos &&
      answer.find("\"kind\":\"failed\"") != std::string::npos &&
      answer.find("\"reason\":\"" + quota + ": ") != std::string::npos,
      "the refusal must begin with the quota name for the API's 422 QUOTA_EXCEEDED mapping", answer.c_str());
  KJ_REQUIRE(tenantManifestJson(*state.tenant("limits")) == tenantManifestJson(lowered.manifest),
      "a refused limits write must not change the manifest or advance its revision");

  const auto& ceilings = state.tenant("limits")->record->quotas;
  const WorkerLimits boundary{static_cast<uint32_t>(ceilings.maxWorkerCpuMs), static_cast<uint32_t>(ceilings.maxWorkerMemoryMiB)};
  for (const auto limits : {boundary, WorkerLimits{}}) {
    const auto allowed = controlLimits(context, "limits/app", limits).wait(io.waitScope);
    KJ_REQUIRE(allowed.find("\"ok\":true") != std::string::npos, allowed.c_str());
    KJ_REQUIRE(state.tenant("limits")->workers.at("app").active->limits == limits,
        "values at the ceilings and explicit inheritance remain allowed");
  }
}
}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc == 2 && std::string_view(argv[1]) == "limits") {
      withStore(limitsDuringCeilingChange, true);
      withStore(limitsDuringCeilingChange, false);
    } else {
      KJ_REQUIRE(argc == 1);
      withStore(systemTenant);
      withStore(activationDuringDeletion, true);
      withStore(activationDuringDeletion, false);
    }
    return 0;
  } catch (const kj::Exception& error) {
    std::cerr << error.getDescription().cStr() << '\n';
    return 1;
  }
}
