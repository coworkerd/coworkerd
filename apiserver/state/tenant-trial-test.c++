#include "tenant-trial.h"
#include "object-state.h"
#include "state/activation-trial.h"
#include "state/bucket-marker.h"

#include <kj/debug.h>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;

void check(bool value, const char* why) {
  if (!value) throw std::runtime_error(why);
}

struct Peer final: kj::HttpService {
  const kj::HttpHeaderTable& table;
  explicit Peer(const kj::HttpHeaderTable& table): table(table) {}
  std::string address;
  const std::string token = newBucket(1).clusterId;
  const std::string heartbeat = memberHeartbeatKey("fixture", 1);
  enum Mode { OK, REJECT, BUSY, STALE, OTHER, DUPLICATE, DRAINING, NO_MEMBER,
              STALE_REJECTION, OTHER_REJECTION, LOST_BEFORE_SEND, LOST_AFTER_SEND };
  Mode mode = OK;
  unsigned lists = 0, trials = 0, unexpected = 0;
  bool live = true, authenticated = false;
  std::optional<ActivationTrial> received;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    std::string path(url.begin(), url.size()), answer;
    auto target = path.substr(0, path.find('?'));
    if (method == kj::HttpMethod::GET && (target == "/fresh" || target == "/fresh/") &&
        path.find("list-type=2") != path.npos) {
      ++lists;
      answer = "<ListBucketResult><IsTruncated>false</IsTruncated>";
      if (mode != NO_MEMBER) answer += "<Contents><Key>" + heartbeat +
          "</Key><Size>100</Size><LastModified>2025-01-01T00:00:00Z</LastModified></Contents>";
      if (mode == DRAINING) answer += "<Contents><Key>" + heartbeat +
          ".draining</Key><Size>1</Size><LastModified>2025-01-01T00:00:00Z</LastModified></Contents>";
      answer += "</ListBucketResult>";
    } else if (method == kj::HttpMethod::GET && target == "/fresh/" + heartbeat) {
      if (mode == LOST_BEFORE_SEND) live = false;
      answer = memberRecordJson({"fixture", address, "active", "instance", 1, 1, 1});
    } else if (method == kj::HttpMethod::POST && path == "/__coworkerd/trial-load") {
      ++trials;
      headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
        if (name == "Authorization" && value == kj::str("Bearer ", token.c_str())) authenticated = true;
      });
      auto type = headers.get(kj::HttpHeaderId::CONTENT_TYPE);
      KJ_REQUIRE(KJ_REQUIRE_NONNULL(type) == ActivationTrial::MEDIA_TYPE);
      auto request = co_await body.readAllText(64 * 1024);
      received = ActivationTrial::decode({request.begin(), request.size()}, 64 * 1024);
      if (mode == LOST_AFTER_SEND) live = false;
      const auto& pin = received->target;
      const bool other = mode == OTHER || mode == OTHER_REJECTION;
      const bool stale = mode == STALE || mode == STALE_REJECTION;
      const bool rejected = mode == REJECT || mode == OTHER_REJECTION || mode == STALE_REJECTION;
      answer = std::string(R"({"nodeId":")") + (other ? "different" : "fixture") +
          R"(","workerId":")" + pin.workerId + R"(","versionId":")" + pin.versionId +
          R"(","definitionHash":")" + pin.definitionHash + R"(","requestedRevision":"7","viewRevision":")" +
          (stale ? "6" : "7") + R"(",)" +
          (mode == BUSY ? R"("ok":false,"category":"UNAVAILABLE"})" :
           rejected ? R"("ok":false,"category":"STARTUP","message":"bad module","processId":"private"})"
                    : R"("ok":true})");
      if (mode == DUPLICATE) answer.insert(1, R"("ok":true,)");
    } else {
      ++unexpected;
      KJ_FAIL_REQUIRE("unexpected request", target.c_str());
    }
    kj::HttpHeaders reply(table);
    reply.addPtr("Date", kj::str("Wed, 01 Jan 2025 00:00:01 GMT"));
    auto stream = response.send(200, "OK", reply, answer.size());
    co_await stream->write(kj::arrayPtr(answer.data(), answer.size()).asBytes());
  }
};

void sendTrial() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto& network = io.provider->getNetwork();
  auto headers = kj::HttpHeaderTable::Builder().build();
  Peer peer(*headers);
  auto listener = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
  peer.address = "127.0.0.1:" + std::to_string(listener->getPort());
  kj::HttpServer server(timer, *headers, peer);
  auto listening = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
  ObjectStoreConfig config;
  config.endpoint = "http://" + peer.address;
  config.bucket = "fresh";
  config.accessKey = newBucket(1).clusterId;
  config.secretKey = newBucket(1).clusterId;
  ObjectStore store(config, network, timer);
  TrialService service{store, timer, network, *headers, peer.token, 15, 10000, [&] { return peer.live; }};

  Manifest base{};
  base.tenantId = "org";
  base.revision = 7;
  base.writer = std::string(16, 'a');
  base.computation.front() = 1;
  base.generation = 3;
  base.deletion = "null";
  base.status = "active";
  VersionDefinition version;
  version.versionId = "v1";
  version.compatibilityDate = "2025-01-01";
  version.mainModule = "index.js";
  version.contentHash = deploymentSha256("directory");
  auto target = std::make_shared<VersionDefinition>(readDefinition(definition("org", "app", version)));
  auto proposed = base;
  auto& worker = proposed.workers["app"];
  worker.versions["v1"] = {target->definitionHash, 8};
  worker.active = ManifestPointer{"v1", target->definitionHash, WorkerLimits{50}};
  worker.routes.push_back({"*", "/org/"});

  auto request = [&](Peer::Mode mode) {
    peer.mode = mode;
    return tryActivation(service, base, proposed, target, {}).wait(io.waitScope);
  };
  auto result = request(Peer::OK);
  check(!peer.unexpected, "unexpected discovery request");
  check(peer.lists == 1, "missing member listing");
  check(peer.trials == 1, "trial not dispatched");
  check(peer.authenticated, "trial did not authenticate");
  check(peer.received.has_value(), "invalid trial body");
  check(!result.refusal && result.loaded, "valid trial refused or skipped");
  check(peer.received->target == versionPin(*target) && peer.received->routed &&
      peer.received->edit == proposed && result.record.find("\"trial\":") != std::string::npos,
      "trial failed to send exact proposal to admitted destination");
  for (auto mode: {Peer::REJECT, Peer::STALE, Peer::OTHER, Peer::STALE_REJECTION, Peer::OTHER_REJECTION,
                    Peer::BUSY, Peer::DUPLICATE, Peer::DRAINING, Peer::NO_MEMBER}) {
    auto before = peer.trials;
    auto refused = request(mode);
    check(refused.category == (mode == Peer::REJECT ? "STARTUP" : "") &&
        refused.message == (mode == Peer::REJECT ? "bad module" : ""), "mixed verdict or missing load diagnostic");
    check(refused.refusal && refused.refusal->status == (mode == Peer::REJECT ? 422 : 503) &&
        refused.refusal->code == (mode == Peer::REJECT ? "LOAD_FAILED" : "TRIAL_UNAVAILABLE") &&
        peer.trials == before + (mode != Peer::NO_MEMBER && mode != Peer::DRAINING), "wrong trial refusal or missing discovery");
  }
  for (auto mode: {Peer::LOST_BEFORE_SEND, Peer::LOST_AFTER_SEND}) {
    peer.live = true;
    auto before = peer.trials;
    bool stopped = false;
    try { request(mode); } catch (const kj::Exception& e) { stopped = isStorageFailure(e); }
    check(stopped && peer.trials == before + (mode == Peer::LOST_AFTER_SEND), "used a withdrawn admission");
  }
  auto before = peer.lists;
  bool stopped = false;
  try { request(Peer::OK); } catch (const kj::Exception& e) { stopped = isStorageFailure(e); }
  check(stopped && peer.lists == before, "listed members after withdrawal");
  peer.live = true;
  auto saved = base;
  base = proposed;
  base.workers["app"].versions.at("v1").uploadedRevision = 7;
  auto skipped = request(Peer::OK);
  check(!skipped.refusal && !skipped.loaded && peer.lists == before, "retried an unchanged active pointer");
  base = saved;
  proposed.computation.back() = 2;
  bool changed = false;
  try { request(Peer::OK); } catch (const kj::Exception&) { changed = true; }
  check(changed && peer.lists == before, "used a proposal with another base");
  check(!peer.unexpected, "trial used unrelated objects");
}

}  // namespace

int main() {
  sendTrial();
}
