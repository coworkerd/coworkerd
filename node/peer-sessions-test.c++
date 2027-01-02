#include "execution-completions.h"
#include "execution-grant.h"
#include "forwarding-loop.h"
#include "short-http.h"
#include "member-directory.h"
#include "native-execution-transport.h"
#include "native-execution-owner.h"
#include "peer-auth.h"
#include "peer-avoidance.h"
#include "peer-execution.h"
#include "peer-liveness.h"
#include "peer-purpose-router.h"
#include "peer-session-budget.h"
#include "peer-session-pool.h"
#include "rpc-clock.h"
#include "rpc-error.h"
#include "support.h"
#include "coworkerd.capnp.h"

#include <capnp/compat/http-over-capnp.h>
#include <capnp/compat/json.h>
#include <capnp/membrane.h>
#include <capnp/serialize.h>
#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/debug.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <set>
#include <sstream>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

namespace fs = std::filesystem;
namespace rpc = coworkerd::v1::rpc;

const std::string KEY1_SECRET =
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const std::string KEY2_SECRET =
    "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

struct TempKeyFile {
  fs::path dir;
  fs::path path;

  explicit TempKeyFile(const std::string& tag) {
    dir = fs::temp_directory_path() /
        ("coworkerd-peer-sessions-test-" + tag + "-" + std::to_string(::getpid()) + "-" +
         std::to_string(static_cast<uint64_t>(coworkerd::monotonicTimeMs() * 1000.0)));
    fs::create_directories(dir);
    path = dir / "peer-keys.json";
  }

  ~TempKeyFile() {
    std::error_code ec;
    fs::remove_all(dir, ec);
  }

  void writeKeys(const std::vector<std::pair<std::string, std::string>>& keys) {
    // Write to a sibling temp file and rename so stat(ino, size, mtime) always
    // changes deterministically even within the same filesystem tick.
    const auto staging = dir / ("peer-keys.tmp." + std::to_string(++serial));
    {
      std::ofstream out(staging, std::ios::binary | std::ios::trunc);
      KJ_REQUIRE(out.good(), "failed to write temp key file");
      out << "{\"keys\":[";
      for (size_t i = 0; i < keys.size(); ++i) {
        if (i) out << ',';
        out << "{\"id\":\"" << keys[i].first << "\",\"secret\":\"" << keys[i].second << "\"}";
      }
      out << "]}";
    }
    KJ_SYSCALL(::chmod(staging.c_str(), 0600));
    KJ_SYSCALL(::rename(staging.c_str(), path.c_str()));
  }

  uint64_t serial = 0;
};

std::string headerValue(const kj::HttpHeaders& headers, std::string_view key) {
  std::string out;
  headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    if (name.size() == key.size() && strncasecmp(name.cStr(), key.data(), key.size()) == 0) {
      out.assign(value.cStr(), value.size());
    }
  });
  return out;
}

class TestSessionFence final: public rpc::PeerSessionFence::Server {
public:
  TestSessionFence(coworkerd::PeerAuth& auth, std::string tag, kj::ForkedPromise<void> retired)
      : auth(auth), tag(std::move(tag)), retired(kj::mv(retired)) {}

  kj::Promise<void> waitRetired(WaitRetiredContext) override {
    co_await retired.addBranch();
    auth.sessionRetired(tag);
  }

private:
  coworkerd::PeerAuth& auth;
  std::string tag;
  kj::ForkedPromise<void> retired;
};

class DummyDurableLogSink final: public rpc::DurableLogSink::Server {
public:
  explicit DummyDurableLogSink(std::atomic<uint64_t>& appends): appends(appends) {}
  kj::Promise<void> append(AppendContext context) override {
    const auto count = ++appends;
    context.getResults().setAccepted(count);
    return kj::READY_NOW;
  }
  kj::Promise<void> trim(TrimContext) override { return kj::READY_NOW; }
  kj::Promise<void> drop(DropContext) override { return kj::READY_NOW; }

private:
  std::atomic<uint64_t>& appends;
};

class DummyEventDispatcher final: public rpc::EventDispatcher::Server {
public:
  DummyEventDispatcher(capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable,
      std::string tag)
      : factory(factory), headerTable(headerTable), tag(std::move(tag)) {}

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    class Service final: public kj::HttpService {
    public:
      Service(const kj::HttpHeaderTable& table, std::string tag): table(table), tag(std::move(tag)) {}
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
          kj::AsyncInputStream&, Response& response) override {
        kj::HttpHeaders out(table);
        out.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "text/plain");
        auto stream = response.send(200, "OK", out, tag.size());
        co_await stream->write(kj::arrayPtr(tag.data(), tag.size()).asBytes());
      }
    private:
      const kj::HttpHeaderTable& table;
      std::string tag;
    };
    context.initResults().setHttp(factory.kjToCapnp(kj::heap<Service>(headerTable, tag)));
    return kj::READY_NOW;
  }

  kj::Promise<void> jsRpcSession(JsRpcSessionContext) override {
    KJ_UNIMPLEMENTED("not used in this test");
  }

private:
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  std::string tag;
};

class MockPeerServer final: public rpc::PeerServer::Server {
public:
  struct Hooks {
    std::atomic<uint64_t> keepAlives{0};
    std::atomic<uint64_t> durableLogs{0};
    std::atomic<uint64_t> durableTails{0};
    std::atomic<uint64_t> objectOpens{0};
    std::atomic<uint64_t> invocationOpens{0};
    std::atomic<uint64_t> logAppends{0};
    std::function<void()> onAnyCall;
    std::function<kj::Promise<void>()> beforeInvocationReply;
    std::string responseTag = "mock-peer";
  };

  MockPeerServer(capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable,
      std::shared_ptr<Hooks> hooks)
      : factory(factory), headerTable(headerTable), hooks(std::move(hooks)) {}

  kj::Promise<void> keepAlive(KeepAliveContext) override {
    ++hooks->keepAlives;
    if (hooks->onAnyCall) hooks->onAnyCall();
    return kj::READY_NOW;
  }

  kj::Promise<void> openDurableLog(OpenDurableLogContext context) override {
    ++hooks->durableLogs;
    if (hooks->onAnyCall) hooks->onAnyCall();
    context.getResults().setSink(kj::heap<DummyDurableLogSink>(hooks->logAppends));
    context.getResults().setPersistentAppend(context.getParams().getSession().getRequirePersistentAppend());
    return kj::READY_NOW;
  }

  kj::Promise<void> fetchDurableTail(FetchDurableTailContext context) override {
    ++hooks->durableTails;
    if (hooks->onAnyCall) hooks->onAnyCall();
    auto res = context.getResults().initResult();
    res.setFirstSeq(1);
    res.setLastSeq(1);
    res.setCount(0);
    res.setMore(false);
    return kj::READY_NOW;
  }

  kj::Promise<void> openObjectInvocation(OpenObjectInvocationContext context) override {
    ++hooks->objectOpens;
    if (hooks->onAnyCall) hooks->onAnyCall();
    context.getResults().initResult().setAccepted(
        kj::heap<DummyEventDispatcher>(factory, headerTable, hooks->responseTag + ":object"));
    return kj::READY_NOW;
  }

  kj::Promise<void> openInvocation(OpenInvocationContext context) override {
    ++hooks->invocationOpens;
    if (hooks->onAnyCall) hooks->onAnyCall();
    if (hooks->beforeInvocationReply) co_await hooks->beforeInvocationReply();
    context.getResults().initResult().setAccepted(
        kj::heap<DummyEventDispatcher>(factory, headerTable, hooks->responseTag + ":invocation"));
  }

private:
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  std::shared_ptr<Hooks> hooks;
};

class MinimalIngressOwner final: public coworkerd::SelectedIngressOwner {
public:
  explicit MinimalIngressOwner(const kj::HttpHeaderTable& table): table(table) {}
  bool usesNativeIngressPreparation() const override { return true; }
  void observeForwardingRefusals(uint64_t) override {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    kj::HttpHeaders out(table);
    auto body = response.send(200, "OK", out, 2);
    co_await body->write(kj::StringPtr("ok").asBytes());
  }
  kj::Promise<void> requestSelected(std::shared_ptr<const coworkerd::SelectedIngressRequest>,
      kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    return request(method, url, headers, body, response);
  }
private:
  const kj::HttpHeaderTable& table;
};

class TestPeerControl final: public rpc::PeerControl::Server {
public:
  TestPeerControl(coworkerd::PeerAuth& auth, capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable, std::shared_ptr<MockPeerServer::Hooks> legacyHooks,
      std::shared_ptr<coworkerd::PeerInvocationMailbox> mailbox)
      : auth(auth), factory(factory), headerTable(headerTable),
        legacyHooks(std::move(legacyHooks)), mailbox(std::move(mailbox)) {}

  kj::Promise<void> signConnect(SignConnectContext context) override {
    auto params = context.getParams();
    kj::HttpHeaders headers(headerTable);
    auto challenge = auth.signConnect(headers, params.getTargetServerId().cStr(), params.getCapabilities());
    auto results = context.getResults();
    results.setSigningGeneration(auth.signingGeneration());
    auto outChallenge = results.initChallenge();
    outChallenge.setKeyTag(challenge.keyTag.c_str());
    outChallenge.setTarget(challenge.target.c_str());
    outChallenge.setNonce(challenge.nonce.c_str());
    std::vector<std::pair<std::string, std::string>> pairs;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      pairs.emplace_back(std::string(name.cStr(), name.size()), std::string(value.cStr(), value.size()));
    });
    auto list = results.initHeaders(pairs.size());
    for (size_t i = 0; i < pairs.size(); ++i) {
      list[i].setName(pairs[i].first.c_str());
      list[i].setValue(pairs[i].second.c_str());
    }
    return kj::READY_NOW;
  }

  kj::Promise<void> verifyConnectResponse(VerifyConnectResponseContext context) override {
    auto params = context.getParams();
    auto inChallenge = params.getChallenge();
    coworkerd::PeerAuth::ConnectChallenge challenge{
        inChallenge.getKeyTag().cStr(), inChallenge.getTarget().cStr(), inChallenge.getNonce().cStr()};
    kj::HttpHeaders headers(headerTable);
    for (auto header : params.getHeaders()) {
      headers.addPtrPtr(header.getName().cStr(), header.getValue().cStr());
    }
    context.getResults().setCapabilities(auth.verifyConnectCapabilities(
        headers, challenge, coworkerd::PeerAuth::ConnectDirection::RESPONSE));
    return kj::READY_NOW;
  }

  kj::Promise<void> authorizeConnect(AuthorizeConnectContext context) override {
    auto params = context.getParams();
    const auto host = params.getHost();
    KJ_REQUIRE(host == "coworkerd-peer");
    kj::HttpHeaders headers(headerTable);
    for (auto header : params.getHeaders()) {
      headers.addPtrPtr(header.getName().cStr(), header.getValue().cStr());
    }
    auto verdict = auth.verify(headers, "CONNECT", host);
    auto results = context.getResults();
    if (!verdict.refusal.empty()) {
      auth.refused("peer", "CONNECT", verdict);
      results.setStatus(401);
      return kj::READY_NOW;
    }
    if (headerValue(headers, "x-coworkerd-peer-protocol") != "2") {
      results.setStatus(409);
      return kj::READY_NOW;
    }
    kj::HttpHeaders accepted(headerTable);
    accepted.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
    accepted.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
    const auto local = coworkerd::PEER_SOCKET_HANDOFF;
    const auto remote = auth.verifyConnectCapabilities(
        headers, verdict.connect, coworkerd::PeerAuth::ConnectDirection::REQUEST);
    auth.addConnectCapabilities(accepted, verdict.connect, coworkerd::PeerAuth::ConnectDirection::RESPONSE, local);

    results.setStatus(200);
    results.setAuthenticated(!verdict.keyTag.empty());
    results.setCapabilities(local & remote);
    std::vector<std::pair<std::string, std::string>> pairs;
    accepted.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      pairs.emplace_back(std::string(name.cStr(), name.size()), std::string(value.cStr(), value.size()));
    });
    auto list = results.initResponseHeaders(pairs.size());
    for (size_t i = 0; i < pairs.size(); ++i) {
      list[i].setName(pairs[i].first.c_str());
      list[i].setValue(pairs[i].second.c_str());
    }
    if (!verdict.keyTag.empty()) {
      auto retired = auth.retired(verdict.keyTag).fork();
      results.setFence(kj::heap<TestSessionFence>(auth, verdict.keyTag, kj::mv(retired)));
    }
    return kj::READY_NOW;
  }

  kj::Promise<void> managementHttp(ManagementHttpContext context) override {
    class MgmtService final: public kj::HttpService {
    public:
      explicit MgmtService(const kj::HttpHeaderTable& table): table(table) {}
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders& headers,
          kj::AsyncInputStream&, Response& response) override {
        std::string authVal;
        headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
          if (strcasecmp(name.cStr(), "authorization") == 0) authVal.assign(value.cStr(), value.size());
        });
        auto body = authVal.empty() ? kj::str("mgmt") : kj::str("auth:", authVal.c_str());
        kj::HttpHeaders out(table);
        auto stream = response.send(200, "OK", out, body.size());
        co_await stream->write(body.asBytes());
      }
    private:
      const kj::HttpHeaderTable& table;
    };
    context.getResults().setHttp(factory.kjToCapnp(kj::heap<MgmtService>(headerTable)));
    return kj::READY_NOW;
  }

  kj::Promise<void> legacyPeer(LegacyPeerContext context) override {
    context.getResults().setPeer(kj::heap<MockPeerServer>(factory, headerTable, legacyHooks));
    return kj::READY_NOW;
  }

  kj::Promise<void> preparePeerInvocation(PreparePeerInvocationContext context) override {
    auto req = mailbox->take(context.getParams().getTicket());
    KJ_REQUIRE(req != nullptr);
    auto results = context.getResults();
    results.setOutcome(rpc::PeerControl::PeerPreparationOutcome::LEGACY);
    return kj::READY_NOW;
  }

private:
  coworkerd::PeerAuth& auth;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  std::shared_ptr<MockPeerServer::Hooks> legacyHooks;
  std::shared_ptr<coworkerd::PeerInvocationMailbox> mailbox;
};

struct RawConnectResult {
  uint statusCode = 0;
  kj::Own<kj::NetworkAddress> address;
  kj::Own<kj::HttpClient> connector;
  kj::Own<kj::AsyncIoStream> connection;
};

kj::Promise<RawConnectResult> sendSignedConnect(kj::Network& network, kj::Timer& timer,
    const kj::HttpHeaderTable& headerTable, const std::string& addressText,
    const std::vector<std::pair<std::string, std::string>>& headers) {
  auto address = co_await network.parseAddress(addressText.c_str());
  auto connector = kj::newHttpClient(timer, headerTable, *address);
  kj::HttpHeaders h(headerTable);
  for (const auto& [k, v] : headers) h.addPtrPtr(k.c_str(), v.c_str());
  auto tunnel = connector->connect("coworkerd-peer", h, {});
  auto status = co_await timer.timeoutAfter(5 * kj::SECONDS, kj::mv(tunnel.status));
  co_return RawConnectResult{status.statusCode, kj::mv(address), kj::mv(connector), kj::mv(tunnel.connection)};
}

// ============================================================================
// (a) Same nonce presented on two loops (concurrently and sequentially):
//     accepted at most once, second refused with 401 replayed.
// ============================================================================
void testNonceReplay() {
  TempKeyFile keyFile("nonce");
  keyFile.writeKeys({{"k1", KEY1_SECRET}});

  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headerTable = builder.build();

  coworkerd::PeerAuth receiverAuth({keyFile.path.string(), 30000}, "node-b", timer);
  coworkerd::PeerAuth senderAuth({keyFile.path.string(), 30000}, "node-a", timer);

  coworkerd::IngressRoutingPublication routing;
  routing.publish(coworkerd::IngressRoutingView(coworkerd::DeploymentState::fromInput({}, 1, 1), nullptr));
  coworkerd::MemberDirectoryPublication directory;
  auto sockets = std::make_shared<coworkerd::InvocationSocketBudget>(1024, 32);
  auto memory = std::make_shared<coworkerd::NativeExecutionByteBudget>(64u << 20);
  auto inboundBudget = std::make_shared<coworkerd::PeerInboundSessionBudget>(4);
  auto purposeRouter = std::make_shared<coworkerd::PeerPurposeRouter>();
  auto peerMailbox = std::make_shared<coworkerd::PeerInvocationMailbox>();
  auto legacyHooks = std::make_shared<MockPeerServer::Hooks>();

  MinimalIngressOwner ingressOwner(*headerTable);
  coworkerd::ForwardingPeerConfig peerConfig;
  peerConfig.memberDirectory = &directory;
  peerConfig.peerAuth = &receiverAuth;
  peerConfig.inboundBudget = inboundBudget;
  peerConfig.purposeRouter = purposeRouter;
  peerConfig.peerInvocationMailbox = peerMailbox;
  peerConfig.advertisedCapabilities = coworkerd::PEER_SOCKET_HANDOFF;
  peerConfig.createPeerControl = [&]() {
    return rpc::PeerControl::Client(kj::heap<TestPeerControl>(
        receiverAuth, factory, *headerTable, legacyHooks, peerMailbox));
  };

  coworkerd::ForwardingLoops loops(*io.lowLevelProvider, ingressOwner, factory, routing,
      std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0", "127.0.0.1:0"),
        2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, nullptr,
      std::vector<std::string>{}, std::move(peerConfig));
  const auto peerAddr = "127.0.0.1:" + std::to_string(loops.peerPort());

  // 1. Concurrent presentation of the EXACT same signed CONNECT nonce across 2 clients.
  kj::HttpHeaders signedHeaders(*headerTable);
  signedHeaders.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
  signedHeaders.addPtrPtr("X-Coworkerd-Peer-Purpose", coworkerd::PEER_PURPOSE_CALLS);
  senderAuth.signConnect(signedHeaders, "node-b", coworkerd::PEER_SOCKET_HANDOFF);
  std::vector<std::pair<std::string, std::string>> rawHeaders;
  signedHeaders.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    rawHeaders.emplace_back(std::string(name.cStr(), name.size()), std::string(value.cStr(), value.size()));
  });

  auto c1 = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, peerAddr, rawHeaders);
  auto c2 = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, peerAddr, rawHeaders);
  auto pair = kj::joinPromises(kj::arr(kj::mv(c1), kj::mv(c2))).wait(io.waitScope);

  uint accepted = 0, rejected = 0;
  for (const auto& res : pair) {
    if (res.statusCode == 200) ++accepted;
    else if (res.statusCode == 401) ++rejected;
    else KJ_FAIL_REQUIRE("unexpected CONNECT status", res.statusCode);
  }
  KJ_REQUIRE(accepted == 1 && rejected == 1, "same nonce must succeed once and replay-refuse once",
      accepted, rejected);

  // 2. Third replay attempt sequentially must also be refused with 401.
  auto c3 = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, peerAddr, rawHeaders)
      .wait(io.waitScope);
  KJ_REQUIRE(c3.statusCode == 401, "subsequent replay must be refused with 401", c3.statusCode);

  const auto authJson = receiverAuth.json();
  KJ_REQUIRE(authJson.find("\"replayed\":2") != std::string::npos,
      "PeerAuth replay counter must record both replayed nonces", authJson.c_str());

  // 3. Verify the one accepted session is live (keepAlive works on the loop).
  auto& winner = pair[0].statusCode == 200 ? pair[0] : pair[1];
  coworkerd::CoarseTwoPartyClient rpcClient(*winner.connection);
  auto peer = rpcClient.bootstrap().castAs<rpc::PeerServer>();
  peer.keepAliveRequest().send().wait(io.waitScope);
  std::cout << "[pass] nonce-replay" << std::endl;
}

// ============================================================================
// (b) Key retired before and during a handshake + outbound signing rotation.
// ============================================================================
void testKeyRetirement() {
  TempKeyFile keyFile("retire");
  keyFile.writeKeys({{"k1", KEY1_SECRET}, {"k2", KEY2_SECRET}});

  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headerTable = builder.build();

  // Short 150ms retirement window so real PeerAuth reload + advanceRetirements runs fast.
  coworkerd::PeerAuth receiverAuth({keyFile.path.string(), 150}, "node-b", timer);
  coworkerd::PeerAuth senderK1({keyFile.path.string(), 30000}, "node-a", timer);

  coworkerd::IngressRoutingPublication routing;
  routing.publish(coworkerd::IngressRoutingView(coworkerd::DeploymentState::fromInput({}, 1, 1), nullptr));
  coworkerd::MemberDirectoryPublication directory;
  auto sockets = std::make_shared<coworkerd::InvocationSocketBudget>(1024, 32);
  auto memory = std::make_shared<coworkerd::NativeExecutionByteBudget>(64u << 20);
  auto inboundBudget = std::make_shared<coworkerd::PeerInboundSessionBudget>(4);
  auto purposeRouter = std::make_shared<coworkerd::PeerPurposeRouter>();
  auto peerMailbox = std::make_shared<coworkerd::PeerInvocationMailbox>();
  auto legacyHooks = std::make_shared<MockPeerServer::Hooks>();

  MinimalIngressOwner ingressOwner(*headerTable);
  coworkerd::ForwardingPeerConfig peerConfig;
  peerConfig.memberDirectory = &directory;
  peerConfig.peerAuth = &receiverAuth;
  peerConfig.inboundBudget = inboundBudget;
  peerConfig.purposeRouter = purposeRouter;
  peerConfig.peerInvocationMailbox = peerMailbox;
  peerConfig.advertisedCapabilities = coworkerd::PEER_SOCKET_HANDOFF;
  peerConfig.createPeerControl = [&]() {
    return rpc::PeerControl::Client(kj::heap<TestPeerControl>(
        receiverAuth, factory, *headerTable, legacyHooks, peerMailbox));
  };

  coworkerd::ForwardingLoops loops(*io.lowLevelProvider, ingressOwner, factory, routing,
      std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0", "127.0.0.1:0"),
        2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, nullptr,
      std::vector<std::string>{}, std::move(peerConfig));
  const auto peerAddr = "127.0.0.1:" + std::to_string(loops.peerPort());

  // 1. Open a session authenticated with k1 (active before retirement).
  auto buildHeaders = [&](coworkerd::PeerAuth& signer) {
    kj::HttpHeaders h(*headerTable);
    h.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
    h.addPtrPtr("X-Coworkerd-Peer-Purpose", coworkerd::PEER_PURPOSE_CALLS);
    signer.signConnect(h, "node-b", coworkerd::PEER_SOCKET_HANDOFF);
    std::vector<std::pair<std::string, std::string>> pairs;
    h.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      pairs.emplace_back(std::string(name.cStr(), name.size()), std::string(value.cStr(), value.size()));
    });
    return pairs;
  };

  auto liveConn = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, peerAddr, buildHeaders(senderK1))
      .wait(io.waitScope);
  KJ_REQUIRE(liveConn.statusCode == 200);
  coworkerd::CoarseTwoPartyClient liveRpc(*liveConn.connection);
  auto livePeer = liveRpc.bootstrap().castAs<rpc::PeerServer>();
  livePeer.keepAliveRequest().send().wait(io.waitScope);

  // 2. Also test synchronous retirement fence during handshake transit:
  //    call authorizeConnect directly, then remove k1 and advanceRetirements
  //    BEFORE calling fence.waitRetired()!
  rpc::PeerControl::Client directControl = kj::heap<TestPeerControl>(
      receiverAuth, factory, *headerTable, legacyHooks, peerMailbox);
  auto inFlightHeaders = buildHeaders(senderK1);
  auto authReq = directControl.authorizeConnectRequest();
  authReq.setHost("coworkerd-peer");
  auto list = authReq.initHeaders(inFlightHeaders.size());
  for (size_t i = 0; i < inFlightHeaders.size(); ++i) {
    list[i].setName(inFlightHeaders[i].first.c_str());
    list[i].setValue(inFlightHeaders[i].second.c_str());
  }
  auto authRes = authReq.send().wait(io.waitScope);
  KJ_REQUIRE(authRes.getStatus() == 200 && authRes.hasFence());
  auto inFlightFence = authRes.getFence();

  // 3. Remove k1 from the key file (leaving only k2), reload receiverAuth.
  keyFile.writeKeys({{"k2", KEY2_SECRET}});
  KJ_REQUIRE(receiverAuth.checkReload(), "receiverAuth must reload updated key file");
  KJ_REQUIRE(receiverAuth.signingGenerationAtomic() == 2,
      "atomic signing generation must increment when signing key rotates");

  // 4. Key retired BEFORE handshake: new CONNECT signed with k1 must be refused 401 (unknown-key).
  auto refusedConn = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, peerAddr, buildHeaders(senderK1))
      .wait(io.waitScope);
  KJ_REQUIRE(refusedConn.statusCode == 401, "CONNECT signed with removed key must be refused with 401",
      refusedConn.statusCode);
  KJ_REQUIRE(receiverAuth.json().find("\"unknown-key\":1") != std::string::npos,
      "refusal reason must be unknown-key");

  // 5. Wait past windowMs (150ms) and advance retirements.
  timer.afterDelay(200 * kj::MILLISECONDS).wait(io.waitScope);
  receiverAuth.advanceRetirements();

  // 5a. The fence whose authorizeConnect finished before retirement must resolve immediately now.
  timer.timeoutAfter(1 * kj::SECONDS, inFlightFence.waitRetiredRequest().send().ignoreResult())
      .wait(io.waitScope);

  // 5b. The live session on the forwarding loop must disconnect promptly due to key retirement.
  timer.timeoutAfter(2 * kj::SECONDS, liveRpc.onDisconnect()).wait(io.waitScope);
  KJ_REQUIRE(receiverAuth.json().find("\"retiredSessions\":2") != std::string::npos,
      "both retired sessions must be accounted", receiverAuth.json().c_str());

  // 6. Verify outbound PeerSessionPool opens a fresh session after signing key rotation.
  TempKeyFile senderKeyFile("sender-rot");
  senderKeyFile.writeKeys({{"k2", KEY2_SECRET}});
  coworkerd::PeerAuth poolAuth({senderKeyFile.path.string(), 30000}, "node-a", timer);
  coworkerd::MemberDirectoryView view;
  view.members["node-b"] = {"node-b", peerAddr, "1"};
  directory.publish(view);
  coworkerd::DirectPeerAuthClient authClient(poolAuth, *headerTable);
  coworkerd::PeerSessionPool pool(io.provider->getNetwork(), timer, *headerTable, directory,
      authClient, sockets, coworkerd::PEER_PURPOSE_CALLS, coworkerd::PEER_SOCKET_HANDOFF);
  auto s1 = pool.getSession("node-b", peerAddr, peerAddr + "#1", 3000).wait(io.waitScope);
  s1->client().keepAliveRequest().send().wait(io.waitScope);
  KJ_REQUIRE(s1->getSigningGeneration() == 1);
  coworkerd::RemoteSocketOffer offer("0123456789abcdef0123456789abcdef");
  KJ_REQUIRE(!offer.current(1));
  KJ_REQUIRE(offer.bind(s1->handoffSigningGeneration()) && offer.current(1));

  // Rotate sender's signing key to k1 (also add k1 back on receiver so k1 is accepted).
  keyFile.writeKeys({{"k1", KEY1_SECRET}, {"k2", KEY2_SECRET}});
  KJ_REQUIRE(receiverAuth.checkReload());
  senderKeyFile.writeKeys({{"k1", KEY1_SECRET}, {"k2", KEY2_SECRET}});
  KJ_REQUIRE(poolAuth.checkReload());
  KJ_REQUIRE(poolAuth.signingGeneration() == 2);
  KJ_REQUIRE(!offer.current(poolAuth.signingGeneration()));

  auto s2 = pool.getSession("node-b", peerAddr, peerAddr + "#1", 3000).wait(io.waitScope);
  KJ_REQUIRE(s2.get() != s1.get() && s2->getSigningGeneration() == 2,
      "session pool must not reuse session signed with an older key");
  KJ_REQUIRE(!offer.current(1) && !offer.current(2) && !offer.bind(s2->handoffSigningGeneration()));
  coworkerd::RemoteSocketOffer replacement("abcdef0123456789abcdef0123456789");
  KJ_REQUIRE(replacement.bind(s2->handoffSigningGeneration()) && replacement.current(2));
  // Old in-flight session handle remains usable until its own calls finish.
  s1->client().keepAliveRequest().send().wait(io.waitScope);
  s2->client().keepAliveRequest().send().wait(io.waitScope);
  std::cout << "[pass] key-retirement" << std::endl;
}

// ============================================================================
// (c) Peer replaced with a new epoch/address while loop 1 is dialing it and
//     loop 2 is sending on an existing session.
// ============================================================================
void testPeerReplacement() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headerTable = builder.build();

  coworkerd::PeerAuth openAuth({}, "node-a", timer);
  coworkerd::DirectPeerAuthClient authClient(openAuth, *headerTable);
  coworkerd::MemberDirectoryPublication directory;
  auto sockets = std::make_shared<coworkerd::InvocationSocketBudget>(1024, 32);

  // Gated OldPeer: first CONNECT succeeds immediately (for loop 2); second CONNECT
  // pauses on connectGate (for loop 1's in-flight dial); openInvocation pauses on
  // rpcGate (for loop 2's in-flight send).
  auto connectGate = kj::newPromiseAndFulfiller<void>();
  auto connectArrived = kj::newPromiseAndFulfiller<void>();
  auto connectGateFork = connectGate.promise.fork();

  auto rpcGate = kj::newPromiseAndFulfiller<void>();
  auto rpcArrived = kj::newPromiseAndFulfiller<void>();
  auto rpcGateFork = rpcGate.promise.fork();

  auto oldHooks = std::make_shared<MockPeerServer::Hooks>();
  oldHooks->responseTag = "old-peer";
  oldHooks->beforeInvocationReply = [&]() -> kj::Promise<void> {
    if (rpcArrived.fulfiller->isWaiting()) rpcArrived.fulfiller->fulfill();
    return rpcGateFork.addBranch();
  };
  auto newHooks = std::make_shared<MockPeerServer::Hooks>();
  newHooks->responseTag = "new-peer";

  class GatedPeerHttpService final: public kj::HttpService {
  public:
    GatedPeerHttpService(capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& table,
        std::shared_ptr<MockPeerServer::Hooks> hooks,
        kj::ForkedPromise<void>* connectGate,
        kj::PromiseFulfiller<void>* connectArrived)
        : factory(factory), table(table), hooks(std::move(hooks)),
          connectGate(connectGate), connectArrived(connectArrived) {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      return response.sendError(404, "CONNECT required", table);
    }
    kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders&,
        kj::AsyncIoStream& conn, ConnectResponse& response, kj::HttpConnectSettings) override {
      KJ_REQUIRE(host == "coworkerd-peer");
      const auto n = ++connectCount;
      if (connectGate != nullptr && n == 2) {
        if (connectArrived != nullptr && connectArrived->isWaiting()) connectArrived->fulfill();
        co_await connectGate->addBranch();
      }
      kj::HttpHeaders out(table);
      out.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
      out.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
      response.accept(200, "OK", out);
      coworkerd::CoarseTwoPartyServer rpcServer(rpc::PeerServer::Client(
          kj::heap<MockPeerServer>(factory, table, hooks)));
      co_await rpcServer.accept(conn);
    }
    std::atomic<uint64_t> connectCount{0};
  private:
    capnp::HttpOverCapnpFactory& factory;
    const kj::HttpHeaderTable& table;
    std::shared_ptr<MockPeerServer::Hooks> hooks;
    kj::ForkedPromise<void>* connectGate;
    kj::PromiseFulfiller<void>* connectArrived;
  };

  GatedPeerHttpService oldService(factory, *headerTable, oldHooks, &connectGateFork, connectArrived.fulfiller.get());
  GatedPeerHttpService newService(factory, *headerTable, newHooks, nullptr, nullptr);
  kj::HttpServer oldServer(timer, *headerTable, oldService);
  kj::HttpServer newServer(timer, *headerTable, newService);

  auto oldListener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
  auto newListener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
  const auto oldAddr = "127.0.0.1:" + std::to_string(oldListener->getPort());
  const auto newAddr = "127.0.0.1:" + std::to_string(newListener->getPort());

  auto servingOld = oldServer.listenHttp(*oldListener).eagerlyEvaluate(nullptr);
  auto servingNew = newServer.listenHttp(*newListener).eagerlyEvaluate(nullptr);

  coworkerd::MemberDirectoryView v1;
  v1.members["node-b"] = {"node-b", oldAddr, "1"};
  directory.publish(v1);

  // Two independent loop-style PeerSessionPools sharing the same MemberDirectoryPublication.
  coworkerd::PeerSessionPool pool1(io.provider->getNetwork(), timer, *headerTable, directory,
      authClient, sockets, coworkerd::PEER_PURPOSE_CALLS, 0);
  coworkerd::PeerSessionPool pool2(io.provider->getNetwork(), timer, *headerTable, directory,
      authClient, sockets, coworkerd::PEER_PURPOSE_CALLS, 0);

  // Step 1: Pool 2 opens a session to OldPeer#1 and starts an in-flight openInvocation (pauses at rpcGate).
  auto session2Old = pool2.getSession("node-b", oldAddr, oldAddr + "#1", 5000).wait(io.waitScope);
  const auto oldHandoff = session2Old->handoffSigningGeneration();
  KJ_REQUIRE(!oldHandoff.expired());
  auto invReq = session2Old->client().openInvocationRequest();
  invReq.initInvocation().setWorkerId("t/w");
  auto inFlightSend = invReq.send();
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(rpcArrived.promise)).wait(io.waitScope);

  // Step 2: Pool 1 starts dialing OldPeer#1 (pauses inside CONNECT at connectGate).
  auto inFlightDial = pool1.getSession("node-b", oldAddr, oldAddr + "#1", 5000);
  timer.timeoutAfter(2 * kj::SECONDS, kj::mv(connectArrived.promise)).wait(io.waitScope);

  // Step 3: Replace node-b in MemberDirectoryPublication with NewPeer#2 while both are in flight!
  coworkerd::MemberDirectoryView v2;
  v2.members["node-b"] = {"node-b", newAddr, "2"};
  directory.publish(v2);

  // Step 4: Release connectGate so OldPeer answers 200 to pool 1's stale dial.
  //         Pool 1 MUST NOT cache the stale dial and MUST fail it retryably.
  connectGate.fulfiller->fulfill();
  auto dialOutcome = kj::runCatchingExceptions([&] {
    timer.timeoutAfter(2 * kj::SECONDS, kj::mv(inFlightDial)).wait(io.waitScope);
  });
  KJ_REQUIRE(dialOutcome != kj::none, "stale dial completing after peer replacement must fail retryably");
  auto pool1Metrics = pool1.metrics();
  KJ_REQUIRE(!pool1Metrics["node-b"].connected && pool1Metrics["node-b"].successfulConnections == 0,
      "stale dial must NEVER be cached as connected");

  // Step 5: Release rpcGate so pool 2's in-flight send on OldPeer#1 settles cleanly!
  rpcGate.fulfiller->fulfill();
  auto inFlightRes = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(inFlightSend)).wait(io.waitScope);
  KJ_REQUIRE(inFlightRes.getResult().isAccepted(), "in-flight send on old session must settle cleanly");

  // Step 6: Both pool 1 and pool 2 now dial NewPeer#2 on their next calls!
  {
    auto session1New = pool1.getSession("node-b", newAddr, newAddr + "#2", 5000).wait(io.waitScope);
    auto session2New = pool2.getSession("node-b", newAddr, newAddr + "#2", 5000).wait(io.waitScope);
    KJ_REQUIRE(session2New.get() != session2Old.get(), "pool 2 must replace old session after epoch change");
    KJ_REQUIRE(oldHandoff.expired() && !session2New->handoffSigningGeneration().expired());
    session1New->client().keepAliveRequest().send().wait(io.waitScope);
    session2New->client().keepAliveRequest().send().wait(io.waitScope);
    KJ_REQUIRE(newHooks->keepAlives.load() == 2, "both loops must talk to NewPeer#2", newHooks->keepAlives.load());
  }

  // Step 7: Verify directory observer drops idle session when peer disappears.
  coworkerd::MemberDirectoryView v3;  // node-b removed
  directory.publish(v3);
  timer.afterDelay(50 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(!pool1.metrics()["node-b"].connected && !pool2.metrics()["node-b"].connected,
      "directory observer must fence idle sessions promptly when peer leaves");

  // Step 8: Abandoned dial whose ONLY waiter was dropped MUST NOT self-destruct
  // its own ForkHub when the signing key or member epoch changes before the dial
  // finishes, and the next getSession() must open a fresh session.
  {
    class GatedAuthClient final: public coworkerd::PeerAuthClient {
    public:
      uint64_t currentSigningGeneration() const override { return gen.load(); }
      kj::Promise<coworkerd::SignedPeerConnect> signConnect(
          const std::string&, coworkerd::PeerCapabilities) override {
        auto myGen = gen.load();
        auto pendingHold = kj::mv(holdSign);
        holdSign = kj::none;
        KJ_IF_SOME(p, pendingHold) {
          co_await kj::mv(p);
        }
        coworkerd::SignedPeerConnect out;
        out.signingGeneration = myGen;
        co_return out;
      }
      kj::Promise<coworkerd::PeerCapabilities> verifyConnectResponse(
          const coworkerd::SignedPeerConnect&,
          const std::vector<std::pair<std::string, std::string>>&) override {
        return coworkerd::PeerCapabilities{0};
      }
      std::atomic<uint64_t> gen{1};
      kj::Maybe<kj::Promise<void>> holdSign;
    };

    auto isolatedSockets = std::make_shared<coworkerd::InvocationSocketBudget>(64, 4);
    coworkerd::MemberDirectoryPublication dir2;
    coworkerd::MemberDirectoryView dv1;
    dv1.members["node-b"] = {"node-b", newAddr, "10"};
    dir2.publish(dv1);
    GatedAuthClient gatedAuth;
    coworkerd::PeerSessionPool pool3(io.provider->getNetwork(), timer, *headerTable, dir2,
        gatedAuth, isolatedSockets, coworkerd::PEER_PURPOSE_CALLS, 0);

    // Case A: hold dial, drop its ONLY waiter, rotate signing key, release dial.
    {
      auto gate = kj::newPromiseAndFulfiller<void>();
      gatedAuth.holdSign = kj::mv(gate.promise);
      auto abandoned = pool3.getSession("node-b", newAddr, newAddr + "#10", 5000);
      timer.afterDelay(20 * kj::MILLISECONDS).wait(io.waitScope);
      abandoned = kj::NEVER_DONE;  // Drop the only caller branch!
      gatedAuth.gen.store(2);
      gate.fulfiller->fulfill();
      timer.afterDelay(40 * kj::MILLISECONDS).wait(io.waitScope);
      auto fresh = pool3.getSession("node-b", newAddr, newAddr + "#10", 5000).wait(io.waitScope);
      KJ_REQUIRE(fresh->getSigningGeneration() == 2 && !fresh->isDisconnected(),
          "next getSession() after abandoned key-rotated dial must open fresh session");
    }

    // Case B: hold dial, drop its ONLY waiter, replace member epoch, release dial.
    {
      coworkerd::MemberDirectoryView dv2;
      dv2.members["node-b"] = {"node-b", newAddr, "11"};
      dir2.publish(dv2);
      timer.afterDelay(20 * kj::MILLISECONDS).wait(io.waitScope);

      auto gate = kj::newPromiseAndFulfiller<void>();
      gatedAuth.holdSign = kj::mv(gate.promise);
      auto abandoned = pool3.getSession("node-b", newAddr, newAddr + "#11", 5000);
      timer.afterDelay(20 * kj::MILLISECONDS).wait(io.waitScope);
      abandoned = kj::NEVER_DONE;  // Drop the only caller branch!

      coworkerd::MemberDirectoryView dv3;
      dv3.members["node-b"] = {"node-b", newAddr, "12"};
      dir2.publish(dv3);
      gate.fulfiller->fulfill();
      timer.afterDelay(40 * kj::MILLISECONDS).wait(io.waitScope);

      auto fresh = pool3.getSession("node-b", newAddr, newAddr + "#12", 5000).wait(io.waitScope);
      KJ_REQUIRE(fresh->identity() == newAddr + "#12" && !fresh->isDisconnected(),
          "next getSession() after abandoned epoch-changed dial must open fresh session");
    }

    // Step 9: Natural disconnect must release the settled fork and its PEER_OUTBOUND
    // descriptor on the next event-loop turn without waiting for another getSession().
    {
      auto killGate = kj::newPromiseAndFulfiller<void>();
      class ClosingPeer final: public kj::HttpService {
      public:
        ClosingPeer(capnp::HttpOverCapnpFactory& f, const kj::HttpHeaderTable& t,
            std::shared_ptr<MockPeerServer::Hooks> h, kj::Promise<void> kill)
            : f(f), t(t), h(std::move(h)), kill(kj::mv(kill).fork()) {}
        kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
            kj::AsyncInputStream&, Response& r) override { return r.sendError(404, "CONNECT", t); }
        kj::Promise<void> connect(kj::StringPtr, const kj::HttpHeaders&, kj::AsyncIoStream& conn,
            ConnectResponse& resp, kj::HttpConnectSettings) override {
          kj::HttpHeaders out(t);
          out.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
          resp.accept(200, "OK", out);
          coworkerd::CoarseTwoPartyServer rpcServer(rpc::PeerServer::Client(kj::heap<MockPeerServer>(f, t, h)));
          co_await rpcServer.accept(conn).exclusiveJoin(kill.addBranch());
        }
      private:
        capnp::HttpOverCapnpFactory& f;
        const kj::HttpHeaderTable& t;
        std::shared_ptr<MockPeerServer::Hooks> h;
        kj::ForkedPromise<void> kill;
      };
      auto closingHooks = std::make_shared<MockPeerServer::Hooks>();
      ClosingPeer closingPeer(factory, *headerTable, closingHooks, kj::mv(killGate.promise));
      kj::HttpServer closingServer(timer, *headerTable, closingPeer);
      auto closingListener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
      const auto closingAddr = "127.0.0.1:" + std::to_string(closingListener->getPort());
      auto servingClosing = closingServer.listenHttp(*closingListener).eagerlyEvaluate(nullptr);

      auto discSockets = std::make_shared<coworkerd::InvocationSocketBudget>(64, 4);
      coworkerd::MemberDirectoryPublication discDir;
      coworkerd::MemberDirectoryView ddv;
      ddv.members["node-close"] = {"node-close", closingAddr, "1"};
      discDir.publish(ddv);
      coworkerd::PeerSessionPool discPool(io.provider->getNetwork(), timer, *headerTable, discDir,
          authClient, discSockets, coworkerd::PEER_PURPOSE_CALLS, 0);
      {
        auto s = discPool.getSession("node-close", closingAddr, closingAddr + "#1", 3000).wait(io.waitScope);
        s->client().keepAliveRequest().send().wait(io.waitScope);
        KJ_REQUIRE(discSockets->snapshot().owned(coworkerd::InvocationSocket::PEER_OUTBOUND) == 1);
      }
      // Drop server side naturally; do NOT call getSession() again.
      killGate.fulfiller->fulfill();
      for (int i = 0; i < 40 && discSockets->snapshot().owned(coworkerd::InvocationSocket::PEER_OUTBOUND) > 0; ++i) {
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_REQUIRE(discSockets->snapshot().owned(coworkerd::InvocationSocket::PEER_OUTBOUND) == 0,
          "natural disconnect must release settled fork and PEER_OUTBOUND descriptor without next lookup");
    }
  }
  std::cout << "[pass] peer-replacement" << std::endl;
}

// ============================================================================
// (d) Session loss before vs after submission, isolation between loops, and
//     coalesced avoidance across simultaneous session drops.
// ============================================================================
void testLossAndAvoidance() {
  // Part 1: Coalesced avoidance table semantics.
  {
    coworkerd::PeerAvoidanceTable table;
    const std::string id = "10.0.0.2:8934#1";
    // 8 loops opened sessions at t=1000 and all die in the same outage wave at t=2000..2020.
    auto first = table.recordFailure("node-b", {2000, 1998, 1000, id, 0, true, 100, 2000});
    KJ_REQUIRE(!first.coalesced && first.failures == 1 && first.until == 2100);
    for (int loop = 1; loop < 8; ++loop) {
      auto dup = table.recordFailure("node-b", {2000.0 + loop * 2, 1999.0, 1000.0, id, 0, true, 100, 2000});
      KJ_REQUIRE(dup.coalesced && dup.failures == 1 && dup.until == 2100,
          "simultaneous drops of sessions opened before recordedAt must coalesce", loop, dup.failures);
    }
    // After avoidance expires, a fresh attempt started AFTER recordedAt advances backoff to failures=2 (200ms).
    auto next = table.recordFailure("node-b", {2200, 2150, 0, id, 0, true, 100, 2000});
    KJ_REQUIRE(!next.coalesced && next.failures == 2 && next.until == 2400,
        "fresh failure after avoidance expiry must advance backoff normally", next.failures, next.until);
    // Replacement incarnation resets failure count back to 1.
    auto replaced = table.recordFailure("node-b", {2450, 2440, 0, "10.0.0.3:8934#2", 0, true, 100, 2000});
    KJ_REQUIRE(!replaced.coalesced && replaced.failures == 1 && replaced.until == 2550);
    table.clear("node-b");
    KJ_REQUIRE(!table.avoided("node-b", 2450));
  }

  // Part 2: Loop isolation & pre-send vs post-send loss classification.
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headerTable = builder.build();

  coworkerd::PeerAuth openAuth({}, "node-a", timer);
  coworkerd::DirectPeerAuthClient authClient(openAuth, *headerTable);
  coworkerd::MemberDirectoryPublication directory;
  auto sockets = std::make_shared<coworkerd::InvocationSocketBudget>(1024, 32);

  // Controllable peer that can forcibly sever session #1 while keeping session #2 alive,
  // and on session #3 drops TCP right AFTER receiving openInvocation (post-send loss).
  kj::Own<kj::PromiseFulfiller<void>> killSession1;
  auto killSession1Promise = kj::newPromiseAndFulfiller<void>();
  killSession1 = kj::mv(killSession1Promise.fulfiller);
  auto killSession1Fork = killSession1Promise.promise.fork();

  class FaultPeerService final: public kj::HttpService {
  public:
    FaultPeerService(capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& table,
        kj::ForkedPromise<void>& killFirst)
        : factory(factory), table(table), killFirst(killFirst) {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      return response.sendError(404, "CONNECT required", table);
    }
    kj::Promise<void> connect(kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncIoStream& conn, ConnectResponse& response, kj::HttpConnectSettings) override {
      const auto n = ++acceptedCount;
      kj::HttpHeaders out(table);
      out.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
      out.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
      response.accept(200, "OK", out);
      if (n == 3) {
        // Post-send drop: abort the TCP stream right when openInvocation arrives.
        auto dropNow = kj::newPromiseAndFulfiller<void>();
        auto hooks = std::make_shared<MockPeerServer::Hooks>();
        hooks->beforeInvocationReply = [f = dropNow.fulfiller.get()]() -> kj::Promise<void> {
          if (f->isWaiting()) f->fulfill();
          return kj::NEVER_DONE;
        };
        coworkerd::CoarseTwoPartyServer rpcServer(rpc::PeerServer::Client(
            kj::heap<MockPeerServer>(factory, table, hooks)));
        co_await rpcServer.accept(conn).exclusiveJoin(kj::mv(dropNow.promise));
        co_return;
      }
      auto hooks = std::make_shared<MockPeerServer::Hooks>();
      coworkerd::CoarseTwoPartyServer rpcServer(rpc::PeerServer::Client(
          kj::heap<MockPeerServer>(factory, table, hooks)));
      if (n == 1) {
        co_await rpcServer.accept(conn).exclusiveJoin(killFirst.addBranch());
        co_return;
      }
      co_await rpcServer.accept(conn);
    }
    std::atomic<uint64_t> acceptedCount{0};
  private:
    capnp::HttpOverCapnpFactory& factory;
    const kj::HttpHeaderTable& table;
    kj::ForkedPromise<void>& killFirst;
  };

  FaultPeerService faultService(factory, *headerTable, killSession1Fork);
  kj::HttpServer faultServer(timer, *headerTable, faultService);
  auto listener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
  const auto addr = "127.0.0.1:" + std::to_string(listener->getPort());
  auto serving = faultServer.listenHttp(*listener).eagerlyEvaluate(nullptr);

  // Also grab an unused closed port for pre-send connect failure.
  uint16_t closedPort = 0;
  {
    auto tempListener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
    closedPort = tempListener->getPort();
  }
  const auto closedAddr = "127.0.0.1:" + std::to_string(closedPort);

  coworkerd::MemberDirectoryView dir;
  dir.members["node-b"] = {"node-b", addr, "1"};
  dir.members["node-dead"] = {"node-dead", closedAddr, "1"};
  directory.publish(dir);

  coworkerd::PeerSessionPool loopA(io.provider->getNetwork(), timer, *headerTable, directory,
      authClient, sockets, coworkerd::PEER_PURPOSE_CALLS, 0);
  coworkerd::PeerSessionPool loopB(io.provider->getNetwork(), timer, *headerTable, directory,
      authClient, sockets, coworkerd::PEER_PURPOSE_CALLS, 0);

  // Pre-send failure: dialing dead address fails BEFORE any openInvocation is sent.
  auto preSendErr = kj::runCatchingExceptions([&] {
    loopA.getSession("node-dead", closedAddr, closedAddr + "#1", 1000).wait(io.waitScope);
  });
  KJ_REQUIRE(preSendErr != kj::none, "pre-send connect to closed port must fail");

  // Loop isolation: both loops connect independently to node-b.
  auto sessA = loopA.getSession("node-b", addr, addr + "#1", 3000).wait(io.waitScope);
  auto sessB = loopB.getSession("node-b", addr, addr + "#1", 3000).wait(io.waitScope);
  sessA->client().keepAliveRequest().send().wait(io.waitScope);
  sessB->client().keepAliveRequest().send().wait(io.waitScope);

  const auto handoffA = sessA->handoffSigningGeneration();
  const auto handoffB = sessB->handoffSigningGeneration();
  KJ_REQUIRE(!handoffA.expired() && !handoffB.expired());
  // Kill Loop A's session #1. Loop A observes disconnect; Loop B stays healthy and unaffected!
  killSession1->fulfill();
  timer.afterDelay(50 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(handoffA.expired() && !handoffB.expired());
  KJ_REQUIRE(sessA->isDisconnected() && loopA.metrics()["node-b"].disconnects == 1,
      "Loop A session must detect disconnect");
  KJ_REQUIRE(!sessB->isDisconnected() && loopB.metrics()["node-b"].disconnects == 0,
      "Loop B session must remain isolated and connected");
  sessB->client().keepAliveRequest().send().wait(io.waitScope);

  // Post-send failure: Loop A redials (session #3) and sends openInvocation; peer drops TCP mid-call.
  auto sessA2 = loopA.getSession("node-b", addr, addr + "#1", 3000).wait(io.waitScope);
  KJ_REQUIRE(sessA2.get() != sessA.get());
  auto invReq = sessA2->client().openInvocationRequest();
  invReq.initInvocation().setWorkerId("t/w");
  auto postSendErr = kj::runCatchingExceptions([&] {
    timer.timeoutAfter(2 * kj::SECONDS, invReq.send()).wait(io.waitScope);
  });
  KJ_REQUIRE(postSendErr != kj::none, "post-send drop must surface as uncertain failure");
  loopA.markDisconnected("node-b", sessA2);
  KJ_REQUIRE(sessA2->isDisconnected());
  // Loop B STILL unaffected!
  sessB->client().keepAliveRequest().send().wait(io.waitScope);
  KJ_REQUIRE(!sessB->isDisconnected() && loopB.metrics()["node-b"].disconnects == 0);
  std::cout << "[pass] loss-and-avoidance" << std::endl;
}

kj::Promise<void> serveMockHandoff(kj::LowLevelAsyncIoProvider& provider, kj::HttpServer& server,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable,
    std::shared_ptr<MockPeerServer::Hooks> hooks, coworkerd::PeerHandoffSocket handoff) {
  class DirectConnect final: public kj::HttpService {
  public:
    DirectConnect(capnp::HttpOverCapnpFactory& f, const kj::HttpHeaderTable& t,
        std::shared_ptr<MockPeerServer::Hooks> h, std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot> s)
        : f(f), t(t), h(std::move(h)), s(std::move(s)) {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& r) override { return r.sendError(404, "CONNECT required", t); }
    kj::Promise<void> connect(kj::StringPtr, const kj::HttpHeaders&, kj::AsyncIoStream& conn,
        ConnectResponse& resp, kj::HttpConnectSettings) override {
      if (s) s->promote();
      kj::HttpHeaders out(t);
      out.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
      out.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
      resp.accept(200, "OK", out);
      coworkerd::CoarseTwoPartyServer rpcServer(rpc::PeerServer::Client(kj::heap<MockPeerServer>(f, t, h)));
      co_await rpcServer.accept(conn);
    }
  private:
    capnp::HttpOverCapnpFactory& f;
    const kj::HttpHeaderTable& t;
    std::shared_ptr<MockPeerServer::Hooks> h;
    std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot> s;
  };
  auto headerTableHold = std::move(handoff.headerTable);
  auto stream = provider.wrapSocketFd(kj::mv(handoff.fd));
  auto credit = std::move(handoff.socketCredit);
  auto slot = std::move(handoff.inboundSlot);
  auto fac = [&](kj::HttpServer::SuspendableRequest&) -> kj::Maybe<kj::Own<kj::HttpService>> {
    return kj::heap<DirectConnect>(factory, headerTable, hooks, std::move(slot));
  };
  co_await server.listenHttpCleanDrain(*stream, kj::mv(fac), kj::mv(handoff.suspended));
}

kj::Promise<void> drainMockHandoffInbox(kj::LowLevelAsyncIoProvider& provider, kj::HttpServer& server,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable,
    std::shared_ptr<MockPeerServer::Hooks> hooks, coworkerd::PeerSocketInbox& inbox, kj::TaskSet& tasks) {
  for (;;) {
    auto item = co_await inbox.pop();
    KJ_IF_SOME(h, item) {
      tasks.add(serveMockHandoff(provider, server, factory, headerTable, hooks, std::move(h))
          .catch_([](kj::Exception&&) {}));
    } else {
      co_return;
    }
  }
}

// ============================================================================
// (e) Purpose header handoff (zero proxy crossing for "control" and custom
//     "#436" purpose), 0.6.3 legacy compatibility (absent header), and
//     receiver inbound session budget sized independently of receiver loops.
// ============================================================================
void testPurposeAndBudget() {
  // Part 1: Inbound session budget & descriptor math.
  {
    KJ_REQUIRE(coworkerd::forwardingFixedDescriptors(1) == 7);
    KJ_REQUIRE(coworkerd::forwardingFixedDescriptors(2) == 16);
    KJ_REQUIRE(coworkerd::PEER_INBOUND_STEADY_PER_PEER == 18);
    KJ_REQUIRE(coworkerd::PEER_INBOUND_MAX_PER_PEER == 36);
    KJ_REQUIRE(coworkerd::peerInboundSessionCapacity(1) == 4 * 36);
    KJ_REQUIRE(coworkerd::peerInboundSessionCapacity(10) == 10 * 36);

    // 16-loop sender talking to a 2-loop receiver: 18 steady + 18 rotation = 36 sessions all admitted!
    auto budget = std::make_shared<coworkerd::PeerInboundSessionBudget>(1);
    std::vector<std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot>> held;
    for (int i = 0; i < 36; ++i) {
      auto slot = budget->tryAcquirePending();
      KJ_REQUIRE(slot != nullptr);
      slot->promote();
      held.push_back(std::move(slot));
    }
    KJ_REQUIRE(budget->snapshot().activeSessions == 36 && budget->snapshot().pendingHandshakes == 0);

    // Verify pending cap refuses above limit without leaking slots.
    auto capped = std::make_shared<coworkerd::PeerInboundSessionBudget>(1, 2, 4);
    auto p1 = capped->tryAcquirePending();
    auto p2 = capped->tryAcquirePending();
    auto p3 = capped->tryAcquirePending();
    KJ_REQUIRE(p1 != nullptr && p2 != nullptr && p3 == nullptr && capped->snapshot().refused == 1);
    p1->promote();
    auto p4 = capped->tryAcquirePending();
    KJ_REQUIRE(p4 != nullptr && capped->snapshot().activeSessions == 1 && capped->snapshot().pendingHandshakes == 2);

    // Verify PEER_INBOUND and PEER_OUTBOUND use their own peerSessionReserve
    // (never stealing acceptedFromReserve), reduce remaining once the peer
    // reserve is full (blocking oversubscription of tenant NATIVE/EGRESS_UPSTREAM),
    // and still allow bounded peer dials when remaining == 0.
    auto sockBudget = std::make_shared<coworkerd::InvocationSocketBudget>(2, 1, 1);
    coworkerd::InvocationSocketCredit in1(sockBudget, coworkerd::InvocationSocket::PEER_INBOUND);
    coworkerd::InvocationSocketCredit out1(sockBudget, coworkerd::InvocationSocket::PEER_OUTBOUND);
    coworkerd::InvocationSocketCredit out2(sockBudget, coworkerd::InvocationSocket::PEER_OUTBOUND);
    coworkerd::InvocationSocketCredit native1(sockBudget, coworkerd::InvocationSocket::NATIVE);
    coworkerd::InvocationSocketCredit upstream1(sockBudget, coworkerd::InvocationSocket::EGRESS_UPSTREAM);
    coworkerd::InvocationSocketCredit out3(sockBudget, coworkerd::InvocationSocket::PEER_OUTBOUND);
    KJ_REQUIRE(in1.isAcquired() && out1.isAcquired() && out2.isAcquired() &&
        !native1.isAcquired() && !upstream1.isAcquired() && out3.isAcquired());
    KJ_REQUIRE(sockBudget->snapshot().remaining == 0);
    KJ_REQUIRE(sockBudget->snapshot().acceptedFromReserve == 0);
    KJ_REQUIRE(sockBudget->snapshot().peerFromReserve == 1);
    KJ_REQUIRE(sockBudget->snapshot().owned(coworkerd::InvocationSocket::PEER_INBOUND) == 1);
    KJ_REQUIRE(sockBudget->snapshot().owned(coworkerd::InvocationSocket::PEER_OUTBOUND) == 3);
  }

  // Part 2: Real 2-loop ForwardingLoops with PeerPurposeRouter handing off:
  //   - X-Coworkerd-Peer-Purpose: control -> directly to CONTROL thread (zero proxy)
  //   - X-Coworkerd-Peer-Purpose: durable-log -> directly to a separate dedicated thread (#436 readiness!)
  //   - Absent X-Coworkerd-Peer-Purpose (0.6.3 legacy) -> served in full on accepting loop + legacy proxy
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  const auto controlThreadId = std::this_thread::get_id();
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headerTable = builder.build();

  coworkerd::PeerAuth openAuth({}, "node-b", timer);
  coworkerd::IngressRoutingPublication routing;
  routing.publish(coworkerd::IngressRoutingView(coworkerd::DeploymentState::fromInput({}, 1, 1), nullptr));
  coworkerd::MemberDirectoryPublication directory;
  auto sockets = std::make_shared<coworkerd::InvocationSocketBudget>(1024, 32);
  auto memory = std::make_shared<coworkerd::NativeExecutionByteBudget>(64u << 20);
  auto inboundBudget = std::make_shared<coworkerd::PeerInboundSessionBudget>(4);
  auto purposeRouter = std::make_shared<coworkerd::PeerPurposeRouter>();
  auto peerMailbox = std::make_shared<coworkerd::PeerInvocationMailbox>();

  auto legacyHooks = std::make_shared<MockPeerServer::Hooks>();
  legacyHooks->responseTag = "legacy-proxy";
  auto controlDirectHooks = std::make_shared<MockPeerServer::Hooks>();
  controlDirectHooks->responseTag = "control-direct";
  std::atomic<bool> controlDirectOnControlThread{false};
  controlDirectHooks->onAnyCall = [&]() {
    if (std::this_thread::get_id() == controlThreadId) controlDirectOnControlThread = true;
  };

  // Register CONTROL inbox for "control" purpose.
  auto controlInbox = std::make_shared<coworkerd::PeerSocketInbox>();
  purposeRouter->setOwner(coworkerd::PEER_PURPOSE_CONTROL, controlInbox);

  // Register a separate dedicated thread's inbox for "durable-log" (#436 loop-agnostic test).
  auto durabilityInbox = std::make_shared<coworkerd::PeerSocketInbox>();
  purposeRouter->setOwner("durable-log", durabilityInbox);
  std::atomic<uint64_t> durabilityHandled{0};
  std::atomic<bool> durabilityOnOwnThread{false};
  std::promise<void> durabilityStarted;
  std::thread durabilityThread([&]() {
    auto dio = kj::setupAsyncIo();
    auto& dtimer = dio.provider->getTimer();
    const auto dThreadId = std::this_thread::get_id();
    capnp::ByteStreamFactory dbytes;
    kj::HttpHeaderTable::Builder dbuilder;
    capnp::HttpOverCapnpFactory dfactory(dbytes, dbuilder, capnp::HttpOverCapnpFactory::LEVEL_2);
    auto dhooks = std::make_shared<MockPeerServer::Hooks>();
    dhooks->onAnyCall = [&]() {
      if (std::this_thread::get_id() == dThreadId && dThreadId != controlThreadId) {
        durabilityOnOwnThread = true;
      }
      ++durabilityHandled;
    };
    class NoopService final: public kj::HttpService {
    public:
      explicit NoopService(const kj::HttpHeaderTable& t): t(t) {}
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
          kj::AsyncInputStream&, Response& r) override { return r.sendError(404, "nope", t); }
    private:
      const kj::HttpHeaderTable& t;
    };
    NoopService noop(*headerTable);
    kj::HttpServer dserver(dtimer, *headerTable, noop);
    class Errors final: public kj::TaskSet::ErrorHandler { void taskFailed(kj::Exception&&) override {} } errs;
    kj::TaskSet tasks(errs);
    durabilityStarted.set_value();
    drainMockHandoffInbox(*dio.lowLevelProvider, dserver, dfactory, *headerTable, dhooks, *durabilityInbox, tasks)
        .wait(dio.waitScope);
  });
  durabilityStarted.get_future().get();
  KJ_DEFER({
    durabilityInbox->close();
    durabilityThread.join();
  });

  // Start CONTROL inbox drainer.
  class ControlNoop final: public kj::HttpService {
  public:
    explicit ControlNoop(const kj::HttpHeaderTable& t): t(t) {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& r) override { return r.sendError(404, "nope", t); }
  private:
    const kj::HttpHeaderTable& t;
  };
  ControlNoop controlNoop(*headerTable);
  kj::HttpServer controlPeerServer(timer, *headerTable, controlNoop);
  class ControlErrs final: public kj::TaskSet::ErrorHandler { void taskFailed(kj::Exception&&) override {} } controlErrs;
  kj::TaskSet controlTasks(controlErrs);
  auto controlDrain = drainMockHandoffInbox(
      *io.lowLevelProvider, controlPeerServer, factory, *headerTable, controlDirectHooks, *controlInbox, controlTasks)
      .eagerlyEvaluate(nullptr);
  KJ_DEFER(controlInbox->close());

  MinimalIngressOwner ingressOwner(*headerTable);
  coworkerd::ForwardingPeerConfig peerConfig;
  peerConfig.memberDirectory = &directory;
  peerConfig.peerAuth = &openAuth;
  peerConfig.inboundBudget = inboundBudget;
  peerConfig.purposeRouter = purposeRouter;
  peerConfig.peerInvocationMailbox = peerMailbox;
  peerConfig.advertisedCapabilities = coworkerd::PEER_SOCKET_HANDOFF;
  peerConfig.createPeerControl = [&]() {
    return rpc::PeerControl::Client(kj::heap<TestPeerControl>(
        openAuth, factory, *headerTable, legacyHooks, peerMailbox));
  };

  coworkerd::ForwardingLoops loops(*io.lowLevelProvider, ingressOwner, factory, routing,
      std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0", "127.0.0.1:0"),
        2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, nullptr,
      std::vector<std::string>{}, std::move(peerConfig));
  const auto peerAddr = "127.0.0.1:" + std::to_string(loops.peerPort());

  coworkerd::MemberDirectoryView dir;
  dir.members["node-b"] = {"node-b", peerAddr, "1"};
  directory.publish(dir);
  coworkerd::DirectPeerAuthClient authClient(openAuth, *headerTable);

  // 1. Purpose = "control": lands directly on CONTROL thread with zero legacy proxy calls!
  {
    coworkerd::PeerSessionPool controlPool(io.provider->getNetwork(), timer, *headerTable, directory,
        authClient, sockets, coworkerd::PEER_PURPOSE_CONTROL, 0);
    auto sess = controlPool.getSession("node-b", peerAddr, peerAddr + "#1", 3000).wait(io.waitScope);
    auto logRes = sess->client().openDurableLogRequest().send().wait(io.waitScope);
    auto appRes = logRes.getSink().appendRequest().send().wait(io.waitScope);
    KJ_REQUIRE(appRes.getAccepted() == 1);
    auto tailRes = sess->client().fetchDurableTailRequest().send().wait(io.waitScope);
    KJ_REQUIRE(tailRes.getResult().getFirstSeq() == 1);
    auto objRes = sess->client().openObjectInvocationRequest().send().wait(io.waitScope);
    KJ_REQUIRE(objRes.getResult().isAccepted());
    KJ_REQUIRE(controlDirectOnControlThread.load(), "purpose=control must execute directly on CONTROL");
    KJ_REQUIRE(controlDirectHooks->durableLogs.load() == 1 && controlDirectHooks->durableTails.load() == 1 &&
        controlDirectHooks->objectOpens.load() == 1);
    KJ_REQUIRE(legacyHooks->durableLogs.load() == 0 && legacyHooks->durableTails.load() == 0 &&
        legacyHooks->objectOpens.load() == 0, "purpose=control must NOT cross through legacy proxy");
  }

  // 2. Purpose = "durable-log": lands directly on the dedicated durability thread (#436 readiness)!
  {
    coworkerd::PeerSessionPool durPool(io.provider->getNetwork(), timer, *headerTable, directory,
        authClient, sockets, "durable-log", 0);
    auto sess = durPool.getSession("node-b", peerAddr, peerAddr + "#1", 3000).wait(io.waitScope);
    auto logRes = sess->client().openDurableLogRequest().send().wait(io.waitScope);
    auto appRes = logRes.getSink().appendRequest().send().wait(io.waitScope);
    KJ_REQUIRE(appRes.getAccepted() == 1);
    KJ_REQUIRE(durabilityOnOwnThread.load() && durabilityHandled.load() >= 1,
        "custom purpose must hand off directly to its registered owner loop");
  }

  // 2b. Purpose = "durable-log" while nobody owns it (before the log registers, after it has gone): the accepting loop
  //     answers 503 and serves no session for it; the CONNECT keeps no place in the inbound budget, its socket none
  //     once it is closed.
  {
    purposeRouter->clearOwner(coworkerd::PEER_PURPOSE_DURABLE_LOG);
    const auto quiet = [&]() {
      const auto budget = inboundBudget->snapshot();
      return budget.pendingHandshakes == 0 && budget.activeSessions == 0 &&
          sockets->snapshot().owned(coworkerd::InvocationSocket::PEER_INBOUND) == 0;
    };
    const auto settle = [&](const char* what) {
      for (int i = 0; i < 1000 && !quiet(); ++i) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
      const auto budget = inboundBudget->snapshot();
      KJ_REQUIRE(quiet(), what, budget.pendingHandshakes, budget.activeSessions,
          sockets->snapshot().owned(coworkerd::InvocationSocket::PEER_INBOUND));
    };
    settle("the sessions before are not given back");
    const auto handled = durabilityHandled.load();
    {
      coworkerd::PeerSessionPool durPool(io.provider->getNetwork(), timer, *headerTable, directory,
          authClient, sockets, coworkerd::PEER_PURPOSE_DURABLE_LOG, 0);
      std::string refusal;
      try {
        durPool.getSession("node-b", peerAddr, peerAddr + "#1", 3000).wait(io.waitScope);
      } catch (const kj::Exception& error) {
        refusal = error.getDescription().cStr();
      }
      KJ_REQUIRE(refusal.find("statusCode = 503") != std::string::npos,
          "a CONNECT for the durable log without an owner must be refused with 503", refusal.c_str());
    }
    settle("a refused CONNECT for the durable log keeps what it took");
    KJ_REQUIRE(durabilityHandled.load() == handled && legacyHooks->durableLogs.load() == 0);
    purposeRouter->setOwner(coworkerd::PEER_PURPOSE_DURABLE_LOG, durabilityInbox);
  }

  // 3. Legacy 0.6.3 session (NO X-Coworkerd-Peer-Purpose header): serves every call but the durable log's, which only
  //    the log's own loop serves (purpose "durable-log"); the forwarding loop does not pass them to the control loop.
  {
    coworkerd::PeerSessionPool legacyPool(io.provider->getNetwork(), timer, *headerTable, directory,
        authClient, sockets, "", 0);
    auto sess = legacyPool.getSession("node-b", peerAddr, peerAddr + "#1", 3000).wait(io.waitScope);
    sess->client().keepAliveRequest().send().wait(io.waitScope);
    const auto unimplemented = [&](auto request) {
      try {
        request.send().wait(io.waitScope);
      } catch (const kj::Exception& error) {
        return error.getType() == kj::Exception::Type::UNIMPLEMENTED;
      }
      return false;
    };
    KJ_REQUIRE(unimplemented(sess->client().openDurableLogRequest()) &&
        unimplemented(sess->client().fetchDurableTailRequest()), "a session without a purpose serves the log's calls");
    KJ_REQUIRE(sess->client().openObjectInvocationRequest().send().wait(io.waitScope).getResult().isAccepted());
    auto invReq = sess->client().openInvocationRequest();
    auto inv = invReq.initInvocation();
    inv.setWorkerId("t/w");
    inv.setVersionId("v1");
    inv.setContentHash(KEY1_SECRET.c_str());
    inv.setDefinitionHash(KEY1_SECRET.c_str());
    inv.setTreeId("tree-1");
    inv.setOriginServerId("node-a");
    inv.setIngressRoot(true);
    inv.setIngressServerId("node-a");
    inv.setAlreadyPlaced(true);
    inv.setRemainingMs(5000);
    auto pin = inv.initVersionPins(1)[0];
    pin.setWorkerId("t/w");
    pin.setVersionId("v1");
    pin.setContentHash(KEY1_SECRET.c_str());
    pin.setDefinitionHash(KEY1_SECRET.c_str());
    KJ_REQUIRE(invReq.send().wait(io.waitScope).getResult().isAccepted());
    KJ_REQUIRE(legacyHooks->durableLogs.load() == 0 && legacyHooks->durableTails.load() == 0 &&
        legacyHooks->objectOpens.load() == 1 && legacyHooks->invocationOpens.load() == 1,
        "headerless 0.6.3 peer session must serve every PeerServer RPC but the log's");
  }

  // 4. Management HTTP with Authorization header through a forwarding loop's
  //    peer listener must preserve exact header names across the loop's single
  //    HttpHeaderTable (no Authorization ID scrambling).
  {
    auto peerNetAddr = io.provider->getNetwork().parseAddress(peerAddr.c_str()).wait(io.waitScope);
    auto mgmtClient = kj::newHttpClient(timer, *headerTable, *peerNetAddr);
    kj::HttpHeaders reqHeaders(*headerTable);
    reqHeaders.setPtr(kj::HttpHeaderId::HOST, "peer.test");
    reqHeaders.addPtrPtr("Authorization", "Bearer peer-mgmt-secret-437");
    auto resp = mgmtClient->request(kj::HttpMethod::GET, "/__coworkerd/state", reqHeaders)
                    .response.wait(io.waitScope);
    KJ_REQUIRE(resp.statusCode == 200);
    auto body = resp.body->readAllText(4096).wait(io.waitScope);
    KJ_REQUIRE(body == "auth:Bearer peer-mgmt-secret-437",
        "Authorization header must arrive intact on CONTROL managementHttp", body.cStr());
  }

  // 5. Hostname resolution for peerListenAddress ("localhost:0") + pre-CONNECT
  //    pending handshake cap at TCP accept (while plain HTTP releases its slot).
  {
    auto tightBudget = std::make_shared<coworkerd::PeerInboundSessionBudget>(1, 2, 4);
    coworkerd::ForwardingPeerConfig hostCfg;
    hostCfg.memberDirectory = &directory;
    hostCfg.peerAuth = &openAuth;
    hostCfg.inboundBudget = tightBudget;
    hostCfg.purposeRouter = purposeRouter;
    hostCfg.peerInvocationMailbox = peerMailbox;
    hostCfg.advertisedCapabilities = 0;
    hostCfg.createPeerControl = [&]() {
      return rpc::PeerControl::Client(kj::heap<TestPeerControl>(
          openAuth, factory, *headerTable, legacyHooks, peerMailbox));
    };
    coworkerd::ForwardingLoops hostLoops(*io.lowLevelProvider, ingressOwner, factory, routing,
        std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0", "localhost:0"),
        2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, nullptr,
        std::vector<std::string>{}, std::move(hostCfg));
    KJ_REQUIRE(hostLoops.peerPort() != 0, "hostname peerListenAddress must resolve and bind");
    const auto hostPeerAddr = "localhost:" + std::to_string(hostLoops.peerPort());
    auto netAddr = io.provider->getNetwork().parseAddress(hostPeerAddr.c_str()).wait(io.waitScope);

    // Open 2 silent TCP connections (send zero bytes) -> both occupy pending slots.
    auto silent1 = netAddr->connect().wait(io.waitScope);
    auto silent2 = netAddr->connect().wait(io.waitScope);
    for (int i = 0; i < 40 && tightBudget->snapshot().pendingHandshakes < 2; ++i) {
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }
    KJ_REQUIRE(tightBudget->snapshot().pendingHandshakes == 2,
        "pre-CONNECT silent TCP sockets must occupy pending handshake slots at accept",
        tightBudget->snapshot().pendingHandshakes);
    // 3rd TCP connection exceeds maxPending=2 -> immediately refused at accept!
    auto rejected = netAddr->connect().wait(io.waitScope);
    for (int i = 0; i < 40 && tightBudget->snapshot().refused == 0; ++i) {
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }
    KJ_REQUIRE(tightBudget->snapshot().refused >= 1,
        "excess pre-CONNECT TCP connection must be refused at accept");
    rejected = nullptr;

    // Close one silent socket -> plain HTTP management request succeeds and
    // releases its pending slot once parsed as non-CONNECT.
    silent2 = nullptr;
    for (int i = 0; i < 40 && tightBudget->snapshot().pendingHandshakes != 1; ++i) {
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }
    auto mgmtClient = kj::newHttpClient(timer, *headerTable, *netAddr);
    kj::HttpHeaders reqHeaders(*headerTable);
    reqHeaders.addPtrPtr("Authorization", "Bearer host-ok");
    auto resp = mgmtClient->request(kj::HttpMethod::GET, "/__coworkerd/state", reqHeaders)
                    .response.wait(io.waitScope);
    KJ_REQUIRE(resp.statusCode == 200);
    KJ_REQUIRE(resp.body->readAllText(4096).wait(io.waitScope) == "auth:Bearer host-ok");
    KJ_REQUIRE(tightBudget->snapshot().pendingHandshakes == 1,
        "plain HTTP must release its pending handshake slot while keep-alive stays open");
    silent1 = nullptr;
  }

  // Step 5 (Part of #439): Dedicated OTHER_PEER_SESSION_DESCRIPTORS reserve:
  // with the peer reserve in use up to its end (64) and the tenant budget full,
  // the first 32 accepted streams still pass without tripping acceptedOverBudget;
  // peer sessions beyond the reserve reduce remaining.
  {
    auto budget = std::make_shared<coworkerd::InvocationSocketBudget>(
        3, coworkerd::OTHER_ACCEPTED_STREAM_DESCRIPTORS, coworkerd::OTHER_PEER_SESSION_DESCRIPTORS);
    coworkerd::InvocationSocketCredit native1(budget, coworkerd::InvocationSocket::NATIVE);
    coworkerd::InvocationSocketCredit egress1(budget, coworkerd::InvocationSocket::EGRESS_UPSTREAM);
    coworkerd::InvocationSocketCredit egress2(budget, coworkerd::InvocationSocket::EGRESS_UPSTREAM);
    KJ_REQUIRE(native1.isAcquired() && egress1.isAcquired() && egress2.isAcquired());
    KJ_REQUIRE(budget->snapshot().remaining == 0 && !budget->acceptedOverBudget());

    // Fill the entire 64-descriptor peer reserve (32 inbound + 32 outbound).
    std::vector<std::unique_ptr<coworkerd::InvocationSocketCredit>> peerHold;
    for (uint64_t i = 0; i < coworkerd::OTHER_PEER_SESSION_DESCRIPTORS / 2; ++i) {
      peerHold.push_back(std::make_unique<coworkerd::InvocationSocketCredit>(
          budget, coworkerd::InvocationSocket::PEER_INBOUND));
      peerHold.push_back(std::make_unique<coworkerd::InvocationSocketCredit>(
          budget, coworkerd::InvocationSocket::PEER_OUTBOUND));
      KJ_REQUIRE(peerHold.back()->isAcquired());
    }
    auto snap = budget->snapshot();
    KJ_REQUIRE(snap.peerFromReserve == coworkerd::OTHER_PEER_SESSION_DESCRIPTORS);
    KJ_REQUIRE(snap.acceptedFromReserve == 0 && snap.remaining == 0 && !budget->acceptedOverBudget());

    // With peer reserve full and tenant budget full, all 32 accepted streams still pass.
    std::vector<std::unique_ptr<coworkerd::InvocationSocketCredit>> acceptedHold;
    for (uint64_t i = 0; i < coworkerd::OTHER_ACCEPTED_STREAM_DESCRIPTORS; ++i) {
      acceptedHold.push_back(std::make_unique<coworkerd::InvocationSocketCredit>(
          budget, coworkerd::InvocationSocket::INGRESS));
      KJ_REQUIRE(acceptedHold.back()->isAcquired());
      KJ_REQUIRE(!budget->acceptedOverBudget(),
          "first 32 accepted streams must pass even when peer reserve and tenant budget are full");
    }
    snap = budget->snapshot();
    KJ_REQUIRE(snap.acceptedFromReserve == coworkerd::OTHER_ACCEPTED_STREAM_DESCRIPTORS &&
        snap.peerFromReserve == coworkerd::OTHER_PEER_SESSION_DESCRIPTORS &&
        snap.remaining == 0 && !budget->acceptedOverBudget());

    // A 33rd accepted stream exceeds acceptedStreamReserve and trips acceptedOverBudget.
    {
      coworkerd::InvocationSocketCredit extraAccepted(budget, coworkerd::InvocationSocket::INGRESS);
      KJ_REQUIRE(budget->acceptedOverBudget());
    }
    KJ_REQUIRE(!budget->acceptedOverBudget());

    // A 65th peer session beyond the 64 peer reserve spills into the budget and trips acceptedOverBudget.
    {
      coworkerd::InvocationSocketCredit extraPeer(budget, coworkerd::InvocationSocket::PEER_OUTBOUND);
      KJ_REQUIRE(extraPeer.isAcquired() && budget->acceptedOverBudget());
    }
    acceptedHold.clear();
    peerHold.clear();

    // Verify peer sessions beyond the 64 reserve reduce remaining on a non-full budget.
    auto budget2 = std::make_shared<coworkerd::InvocationSocketBudget>(
        5, coworkerd::OTHER_ACCEPTED_STREAM_DESCRIPTORS, coworkerd::OTHER_PEER_SESSION_DESCRIPTORS);
    std::vector<std::unique_ptr<coworkerd::InvocationSocketCredit>> peers2;
    for (uint64_t i = 0; i < coworkerd::OTHER_PEER_SESSION_DESCRIPTORS; ++i) {
      peers2.push_back(std::make_unique<coworkerd::InvocationSocketCredit>(
          budget2, i % 2 == 0 ? coworkerd::InvocationSocket::PEER_INBOUND
                              : coworkerd::InvocationSocket::PEER_OUTBOUND));
    }
    KJ_REQUIRE(budget2->snapshot().peerFromReserve == coworkerd::OTHER_PEER_SESSION_DESCRIPTORS &&
        budget2->snapshot().remaining == 5);
    coworkerd::InvocationSocketCredit overflow1(budget2, coworkerd::InvocationSocket::PEER_INBOUND);
    coworkerd::InvocationSocketCredit overflow2(budget2, coworkerd::InvocationSocket::PEER_OUTBOUND);
    KJ_REQUIRE(budget2->snapshot().peerFromReserve == coworkerd::OTHER_PEER_SESSION_DESCRIPTORS &&
        budget2->snapshot().remaining == 3,
        "peer sessions beyond the peer reserve must reduce remaining");
  }

  std::cout << "[pass] purpose-and-budget" << std::endl;
}

// ============================================================================
// (f) Full ForwardingLoops sender-side openPeerAttempt + direct HTTP relay:
//     pre-send failure -> retryable CONNECT_FAILED; explicit refusal -> REJECTED;
//     post-send drop -> non-retryable UNCERTAIN; accepted -> direct HTTP relay.
// ============================================================================
void testIngressPeerForward() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headerTable = builder.build();

  coworkerd::PeerAuth openAuth({}, "node-a", timer);
  coworkerd::MemberDirectoryPublication directory;
  auto sockets = std::make_shared<coworkerd::InvocationSocketBudget>(1024, 32);
  auto memory = std::make_shared<coworkerd::NativeExecutionByteBudget>(64u << 20);
  auto inboundBudget = std::make_shared<coworkerd::PeerInboundSessionBudget>(4);
  auto purposeRouter = std::make_shared<coworkerd::PeerPurposeRouter>();
  auto peerMailbox = std::make_shared<coworkerd::PeerInvocationMailbox>();
  auto legacyHooks = std::make_shared<MockPeerServer::Hooks>();

  // Start two mock target peers:
  //   - GoodPeer: answers openInvocation with an HTTP echo service ("peer-echo:<body...>"),
  //               or returns OVERLOADED rejection when workerId == "t/reject".
  //   - DropPeer: drops TCP right AFTER receiving openInvocation (post-send UNCERTAIN).
  class EchoHttpService final: public kj::HttpService {
  public:
    explicit EchoHttpService(const kj::HttpHeaderTable& t): t(t) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
        kj::AsyncInputStream& body, Response& response) override {
      auto text = method == kj::HttpMethod::POST ? co_await body.readAllText(4096) : kj::str("");
      auto reply = kj::str("peer-echo:", url, ":", text);
      kj::HttpHeaders out(t);
      out.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "text/plain");
      auto stream = response.send(200, "OK", out, reply.size());
      co_await stream->write(reply.asBytes());
    }
  private:
    const kj::HttpHeaderTable& t;
  };

  class EchoDispatcher final: public rpc::EventDispatcher::Server {
  public:
    EchoDispatcher(capnp::HttpOverCapnpFactory& f, const kj::HttpHeaderTable& t): f(f), t(t) {}
    kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
      context.initResults().setHttp(f.kjToCapnp(kj::heap<EchoHttpService>(t)));
      return kj::READY_NOW;
    }
    kj::Promise<void> jsRpcSession(JsRpcSessionContext) override { KJ_UNIMPLEMENTED("unused"); }
  private:
    capnp::HttpOverCapnpFactory& f;
    const kj::HttpHeaderTable& t;
  };

  class TargetPeerService final: public kj::HttpService {
  public:
    TargetPeerService(capnp::HttpOverCapnpFactory& f, const kj::HttpHeaderTable& t, bool dropPostSend)
        : f(f), t(t), dropPostSend(dropPostSend) {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& r) override { return r.sendError(404, "CONNECT", t); }
    kj::Promise<void> connect(kj::StringPtr, const kj::HttpHeaders&, kj::AsyncIoStream& conn,
        ConnectResponse& resp, kj::HttpConnectSettings) override {
      if (holdConnect.exchange(false)) {
        auto pair = kj::newPromiseAndFulfiller<void>();
        releaseConnect = kj::mv(pair.fulfiller);
        KJ_IF_SOME(entered, connectEntered) {
          entered->fulfill();
          connectEntered = kj::none;
        }
        co_await kj::mv(pair.promise);
      }
      kj::HttpHeaders out(t);
      out.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
      out.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
      resp.accept(200, "OK", out);
      auto dropSignal = kj::newPromiseAndFulfiller<void>();
      class Peer final: public rpc::PeerServer::Server {
      public:
        Peer(capnp::HttpOverCapnpFactory& f, const kj::HttpHeaderTable& t, bool drop,
            kj::PromiseFulfiller<void>* trigger, std::atomic<uint64_t>& opens, std::atomic<uint64_t>& objectOpens)
            : f(f), t(t), drop(drop), trigger(trigger), opens(opens), objectOpens(objectOpens) {}
        kj::Promise<void> keepAlive(KeepAliveContext) override { return kj::READY_NOW; }
        kj::Promise<void> openDurableLog(OpenDurableLogContext) override { KJ_UNIMPLEMENTED("unused"); }
        kj::Promise<void> fetchDurableTail(FetchDurableTailContext) override { KJ_UNIMPLEMENTED("unused"); }
        kj::Promise<void> openObjectInvocation(OpenObjectInvocationContext) override {
          ++objectOpens;
          if (drop && trigger->isWaiting()) trigger->fulfill();
          return kj::NEVER_DONE;
        }
        kj::Promise<void> openInvocation(OpenInvocationContext context) override {
          ++opens;
          if (drop) {
            if (trigger->isWaiting()) trigger->fulfill();
            return kj::NEVER_DONE;
          }
          auto inv = context.getParams().getInvocation();
          if (std::string_view(inv.getWorkerId().cStr()) == "t/reject") {
            auto rej = context.initResults().initResult().initRejected();
            rej.setCode("OVERLOADED");
            rej.setReason("synthetic overload");
            rej.setStatus(503);
            rej.setAvoidMs(150);
            rej.setNotExecuted(true);
            rej.setRetryable(true);
            return kj::READY_NOW;
          }
          context.initResults().initResult().setAccepted(kj::heap<EchoDispatcher>(f, t));
          return kj::READY_NOW;
        }
      private:
        capnp::HttpOverCapnpFactory& f;
        const kj::HttpHeaderTable& t;
        bool drop;
        kj::PromiseFulfiller<void>* trigger;
        std::atomic<uint64_t>& opens;
        std::atomic<uint64_t>& objectOpens;
      };
      coworkerd::CoarseTwoPartyServer rpcServer(rpc::PeerServer::Client(
          kj::heap<Peer>(f, t, dropPostSend, dropSignal.fulfiller.get(), opens, objectOpens)));
      co_await rpcServer.accept(conn).exclusiveJoin(kj::mv(dropSignal.promise));
    }
    std::atomic<uint64_t> opens{0};
    std::atomic<uint64_t> objectOpens{0};
    std::atomic<bool> holdConnect{false};
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> connectEntered;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> releaseConnect;
  private:
    capnp::HttpOverCapnpFactory& f;
    const kj::HttpHeaderTable& t;
    bool dropPostSend;
  };

  TargetPeerService goodPeer(factory, *headerTable, false);
  TargetPeerService dropPeer(factory, *headerTable, true);
  TargetPeerService gatedPeer(factory, *headerTable, false);
  kj::HttpServer goodServer(timer, *headerTable, goodPeer);
  kj::HttpServer dropServer(timer, *headerTable, dropPeer);
  kj::HttpServer gatedServer(timer, *headerTable, gatedPeer);
  auto goodListener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
  auto dropListener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
  auto gatedListener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
  auto silentListener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
  const auto goodAddr = "127.0.0.1:" + std::to_string(goodListener->getPort());
  const auto dropAddr = "127.0.0.1:" + std::to_string(dropListener->getPort());
  const auto gatedAddr = "127.0.0.1:" + std::to_string(gatedListener->getPort());
  const auto silentAddr = "127.0.0.1:" + std::to_string(silentListener->getPort());
  auto servingGood = goodServer.listenHttp(*goodListener).eagerlyEvaluate(nullptr);
  auto servingDrop = dropServer.listenHttp(*dropListener).eagerlyEvaluate(nullptr);
  auto servingGated = gatedServer.listenHttp(*gatedListener).eagerlyEvaluate(nullptr);
  std::atomic<uint64_t> silentAccepted{0};
  std::vector<kj::Own<kj::AsyncIoStream>> silentConns;
  auto acceptSilent = [](kj::ConnectionReceiver& listener,
      std::vector<kj::Own<kj::AsyncIoStream>>& conns,
      std::atomic<uint64_t>& count) -> kj::Promise<void> {
    for (;;) {
      auto conn = co_await listener.accept();
      conns.push_back(kj::mv(conn));
      ++count;
    }
  };
  auto servingSilent = acceptSilent(*silentListener, silentConns, silentAccepted)
                           .eagerlyEvaluate([](kj::Exception&&) {});

  uint16_t deadPort = 0;
  {
    auto tmp = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
    deadPort = tmp->getPort();
  }
  const auto deadAddr = "127.0.0.1:" + std::to_string(deadPort);

  coworkerd::MemberDirectoryView dir;
  dir.members["node-dead"] = {"node-dead", deadAddr, "1"};
  dir.members["node-good"] = {"node-good", goodAddr, "1"};
  dir.members["node-drop"] = {"node-drop", dropAddr, "1"};
  dir.members["node-gated"] = {"node-gated", gatedAddr, "1"};
  dir.members["node-silent"] = {"node-silent", silentAddr, "1"};
  directory.publish(dir);

  class DummyPolicy final: public coworkerd::IngressExecutionPolicy {
  public:
    kj::Promise<void> watchExit() override { return kj::NEVER_DONE; }
    kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure) override {
      co_return coworkerd::IngressFailureResolution{};
    }
    void responseDone(int64_t, uint64_t) override { ++doneCount; }
    void lateFailure(coworkerd::IngressExecutionFailure, uint64_t) override {}
    std::atomic<uint64_t>& doneCount;
    explicit DummyPolicy(std::atomic<uint64_t>& doneCount): doneCount(doneCount) {}
  };

  std::atomic<uint64_t> doneCount{0};
  std::atomic<uint64_t> compatibilityHits{0};

  class PeerForwardOwner final: public coworkerd::SelectedIngressOwner {
  public:
    PeerForwardOwner(const kj::HttpHeaderTable& table, std::string deadAddr, std::string goodAddr,
        std::string dropAddr, std::string gatedAddr, std::string silentAddr,
        std::shared_ptr<coworkerd::NativeExecutionByteBudget> memory,
        std::atomic<uint64_t>& doneCount, std::atomic<uint64_t>& compatHits)
        : table(table), deadAddr(std::move(deadAddr)), goodAddr(std::move(goodAddr)),
          dropAddr(std::move(dropAddr)), gatedAddr(std::move(gatedAddr)), silentAddr(std::move(silentAddr)),
          memory(std::move(memory)), doneCount(doneCount), compatHits(compatHits) {}

    bool usesNativeIngressPreparation() const override { return true; }
    void observeForwardingRefusals(uint64_t) override {}

    coworkerd::RemotePeerAttempt makeAttempt(const std::string& targetId, const std::string& addr,
        const std::string& workerId) {
      coworkerd::RemotePeerAttempt a;
      a.targetServerId = targetId;
      a.targetAddress = addr;
      a.destinationEpoch = "1";
      a.memberIdentity = addr + "#1";
      a.peerTimeoutMs = 3000;
      a.workerId = workerId;
      a.versionId = "v1";
      a.contentHash = KEY1_SECRET;
      a.definitionHash = KEY1_SECRET;
      a.treeId = "tree-1";
      a.expiresAtMonotonicMs = coworkerd::monotonicTimeMs() + 10000;
      a.originServerId = "node-a";
      a.ingressRoot = true;
      a.ingressServerId = "node-a";
      auto pins = std::make_shared<coworkerd::VersionPins>();
      pins->emplace(workerId, coworkerd::VersionPin{workerId, "v1", KEY1_SECRET, KEY1_SECRET});
      a.pins = std::move(pins);
      return a;
    }

    kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareSelectedWithTransport(
        std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
        coworkerd::IngressAttemptOpener& opener) override {
      KJ_REQUIRE(opener.supportsPeerAttempts(), "peer attempts must be enabled");
      using Outcome = coworkerd::RemotePeerAttemptResult::Outcome;
      if (selected->path == "/retry-then-succeed") {
        // 1. Pre-send connect failure to dead node (retryable CONNECT_FAILED).
        auto r1 = co_await opener.openPeer(makeAttempt("node-dead", deadAddr, "t/w"),
            kj::heap<DummyPolicy>(doneCount));
        KJ_REQUIRE(r1.outcome == Outcome::CONNECT_FAILED);
        // 2. Explicit rejection from good node (retryable REJECTED).
        auto r2 = co_await opener.openPeer(makeAttempt("node-good", goodAddr, "t/reject"),
            kj::heap<DummyPolicy>(doneCount));
        KJ_REQUIRE(r2.outcome == Outcome::REJECTED && r2.rejection.has_value() &&
            r2.rejection->code == "OVERLOADED" && r2.rejection->retryable && r2.rejection->avoidMs == 150);
        // 3. Accepted attempt on good node -> direct HTTP relay on forwarding loop!
        auto r3 = co_await opener.openPeer(makeAttempt("node-good", goodAddr, "t/w"),
            kj::heap<DummyPolicy>(doneCount));
        KJ_REQUIRE(r3.outcome == Outcome::ACCEPTED);
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressOpened{});
      }
      if (selected->path == "/post-send-drop" || selected->path == "/object-open-drop" ||
          selected->path == "/object-open-timeout") {
        const bool object = selected->path != "/post-send-drop";
        const bool timeout = selected->path == "/object-open-timeout";
        auto attempt = timeout ? makeAttempt("node-good", goodAddr, "t/w") : makeAttempt("node-drop", dropAddr, "t/w");
        if (object) attempt.object.emplace();
        if (timeout) attempt.peerTimeoutMs = 1000;
        auto r = co_await opener.openPeer(std::move(attempt), kj::heap<DummyPolicy>(doneCount));
        KJ_REQUIRE(r.outcome == (object ? Outcome::OBJECT_OPEN_LOST : Outcome::UNCERTAIN),
            "loss of an object open reply must stay distinct from an uncertain ordinary invocation");
        class FailureService final: public kj::HttpService {
        public:
          FailureService(const kj::HttpHeaderTable& t, kj::StringPtr code): t(t), code(code) {}
          kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
              kj::AsyncInputStream&, Response& response) override {
            kj::HttpHeaders out(t);
            auto body = response.send(503, "Service Unavailable", out, code.size());
            co_await body->write(code.asBytes());
          }
        private:
          const kj::HttpHeaderTable& t;
          kj::StringPtr code;
        };
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressHttp{
            kj::heap<FailureService>(table, object ? "OBJECT_OPEN_LOST" : "RESULT_UNCERTAIN")});
      }
      if (selected->path == "/replacement-object-open") {
        auto attempt = makeAttempt("node-gated", gatedAddr, "t/w");
        attempt.object.emplace();
        attempt.destinationEpoch = "2";
        attempt.memberIdentity = gatedAddr + "#2";
        auto r = co_await opener.openPeer(std::move(attempt), kj::heap<DummyPolicy>(doneCount));
        KJ_REQUIRE(r.outcome == Outcome::STALE_MEMBER, "the unpublished replacement must be fenced before open");
        unsigned controlOpens = 0;
        auto result = co_await coworkerd::retryStaleDurablePeerOpen(
            coworkerd::InvocationAttempt{.failure = coworkerd::InvocationRejection{503, "PEER_UNAVAILABLE"},
              .staleMemberBeforeSend = r.outcome == Outcome::STALE_MEMBER},
            [&]() -> kj::Promise<coworkerd::InvocationAttempt> {
          ++controlOpens;
          return coworkerd::InvocationAttempt{};
        });
        KJ_REQUIRE(!result.failure && controlOpens == 1, "the stale object open must use CONTROL exactly once");
        co_return std::nullopt;
      }
      if (selected->path == "/local-overload") {
        // Exhaust remaining budget right before openPeer() so local attempt
        // memory reservation fails -> must return LOCAL_OVERLOAD, not CONNECT_FAILED.
        uint64_t used = 0;
        for (auto v : memory->snapshot()) used += v;
        auto filler = std::make_unique<coworkerd::NativeExecutionByteCredit>(
            memory, coworkerd::NativeExecutionBytes::INGRESS, memory->limit - used);
        KJ_REQUIRE(filler->isAcquired());
        auto r = co_await opener.openPeer(makeAttempt("node-good", goodAddr, "t/w"),
            kj::heap<DummyPolicy>(doneCount));
        filler.reset();
        KJ_REQUIRE(r.outcome == Outcome::LOCAL_OVERLOAD,
            "local attempt memory shortage must classify as LOCAL_OVERLOAD, not CONNECT_FAILED");
        class OverloadService final: public kj::HttpService {
        public:
          explicit OverloadService(const kj::HttpHeaderTable& t): t(t) {}
          kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
              kj::AsyncInputStream&, Response& response) override {
            kj::HttpHeaders out(t);
            auto body = response.send(503, "Service Unavailable", out, 14);
            co_await body->write(kj::StringPtr("LOCAL_OVERLOAD").asBytes());
          }
        private:
          const kj::HttpHeaderTable& t;
        };
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressHttp{
            kj::heap<OverloadService>(table)});
      }
      if (selected->path == "/stale-epoch-same-addr") {
        // Attempt targets node-gated at gatedAddr#1; directory moves to gatedAddr#2 while dial is held!
        auto r = co_await opener.openPeer(makeAttempt("node-gated", gatedAddr, "t/w"),
            kj::heap<DummyPolicy>(doneCount));
        KJ_REQUIRE(r.outcome == Outcome::STALE_MEMBER || r.outcome == Outcome::CONNECT_FAILED,
            "stale epoch at same IP:port during in-flight dial must not dispatch to replacement");
        class StaleService final: public kj::HttpService {
        public:
          explicit StaleService(const kj::HttpHeaderTable& t): t(t) {}
          kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
              kj::AsyncInputStream&, Response& response) override {
            kj::HttpHeaders out(t);
            auto body = response.send(503, "Service Unavailable", out, 12);
            co_await body->write(kj::StringPtr("STALE_MEMBER").asBytes());
          }
        private:
          const kj::HttpHeaderTable& t;
        };
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressHttp{
            kj::heap<StaleService>(table)});
      }
      if (selected->path == "/dial-silent") {
        auto a = makeAttempt("node-silent", silentAddr, "t/w");
        a.peerTimeoutMs = 30000;
        (void)co_await opener.openPeer(std::move(a), kj::heap<DummyPolicy>(doneCount));
        co_return std::nullopt;
      }
      co_return std::nullopt;
    }

    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      ++compatHits;
      kj::HttpHeaders out(table);
      auto body = response.send(200, "OK", out, 6);
      co_await body->write(kj::StringPtr("compat").asBytes());
    }
    kj::Promise<void> requestSelected(std::shared_ptr<const coworkerd::SelectedIngressRequest>,
        kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      return request(method, url, headers, body, response);
    }

  private:
    const kj::HttpHeaderTable& table;
    std::string deadAddr, goodAddr, dropAddr, gatedAddr, silentAddr;
    std::shared_ptr<coworkerd::NativeExecutionByteBudget> memory;
    std::atomic<uint64_t>& doneCount;
    std::atomic<uint64_t>& compatHits;
  };

  coworkerd::IngressRoutingPublication routing;
  routing.publish(coworkerd::IngressRoutingView(coworkerd::DeploymentState::fromInput({}, 1, 1), nullptr));
  PeerForwardOwner owner(*headerTable, deadAddr, goodAddr, dropAddr, gatedAddr, silentAddr,
      memory, doneCount, compatibilityHits);
  coworkerd::ForwardingPeerConfig peerConfig;
  peerConfig.memberDirectory = &directory;
  peerConfig.peerAuth = &openAuth;
  peerConfig.inboundBudget = inboundBudget;
  peerConfig.purposeRouter = purposeRouter;
  peerConfig.peerInvocationMailbox = peerMailbox;
  peerConfig.advertisedCapabilities = 0;
  peerConfig.createPeerControl = [&]() {
    return rpc::PeerControl::Client(kj::heap<TestPeerControl>(
        openAuth, factory, *headerTable, legacyHooks, peerMailbox));
  };

  auto loops = std::make_unique<coworkerd::ForwardingLoops>(*io.lowLevelProvider, owner, factory, routing,
      std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0", "127.0.0.1:0"),
        2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, nullptr,
      std::vector<std::string>{}, std::move(peerConfig));
  const auto ingressAddr = "127.0.0.1:" + std::to_string(loops->port());
  auto addr = io.provider->getNetwork().parseAddress(ingressAddr.c_str()).wait(io.waitScope);
  auto client = kj::newHttpClient(timer, *headerTable, *addr);

  // 1. POST through retry-then-succeed: pre-send fail -> overload refusal -> accepted direct relay!
  {
    kj::HttpHeaders h(*headerTable);
    h.setPtr(kj::HttpHeaderId::HOST, "example.test");
    auto req = client->request(kj::HttpMethod::POST, "/retry-then-succeed", h, 11);
    req.body->write(kj::StringPtr("hello-world").asBytes()).wait(io.waitScope);
    req.body = nullptr;
    auto resp = req.response.wait(io.waitScope);
    KJ_REQUIRE(resp.statusCode == 200, "direct peer HTTP relay must succeed", resp.statusCode);
    auto body = resp.body->readAllText(4096).wait(io.waitScope);
    KJ_REQUIRE(body == "peer-echo:http://example.test/retry-then-succeed:hello-world",
        "unexpected direct relay body", body.cStr());
    KJ_REQUIRE(compatibilityHits.load() == 0, "HTTP body must NOT cross CONTROL compatibility service");
    KJ_REQUIRE(loops->peerMessagesSent() > 0 && loops->peerMessagesReceived() > 0);
  }

  // 2. GET through post-send-drop: peer drops TCP after openInvocation -> non-retryable UNCERTAIN.
  {
    kj::HttpHeaders h(*headerTable);
    h.setPtr(kj::HttpHeaderId::HOST, "example.test");
    auto resp = client->request(kj::HttpMethod::GET, "/post-send-drop", h).response.wait(io.waitScope);
    KJ_REQUIRE(resp.statusCode == 503);
    auto body = resp.body->readAllText(4096).wait(io.waitScope);
    KJ_REQUIRE(body == "RESULT_UNCERTAIN");
    KJ_REQUIRE(dropPeer.opens.load() == 1, "post-send uncertain drop must NOT be retried");
  }

  for (const auto* path : {"/object-open-drop", "/object-open-timeout"}) {
    kj::HttpHeaders h(*headerTable);
    h.setPtr(kj::HttpHeaderId::HOST, "example.test");
    auto resp = client->request(kj::HttpMethod::GET, path, h).response.wait(io.waitScope);
    KJ_REQUIRE(resp.statusCode == 503, "object open loss must reach its distinct failure response", path, resp.statusCode);
    KJ_REQUIRE(resp.body->readAllText(4096).wait(io.waitScope) == "OBJECT_OPEN_LOST");
  }
  KJ_REQUIRE(dropPeer.objectOpens.load() == 1 && goodPeer.objectOpens.load() == 1,
      "both failure paths must send open and lose its answer before dispatch");
  {
    kj::HttpHeaders h(*headerTable);
    h.setPtr(kj::HttpHeaderId::HOST, "example.test");
    auto resp = client->request(kj::HttpMethod::GET, "/replacement-object-open", h).response.wait(io.waitScope);
    KJ_REQUIRE(resp.statusCode == 200, "stale replacement open did not reach the CONTROL fallback", resp.statusCode);
    KJ_REQUIRE(resp.body->readAllText(4096).wait(io.waitScope) == "compat");
    KJ_REQUIRE(gatedPeer.objectOpens.load() == 0, "the stale loop session must never receive object open");
  }

  // 3. Exhaust attempt memory inside prepareSelectedWithTransport -> openPeer must return LOCAL_OVERLOAD.
  {
    kj::HttpHeaders h(*headerTable);
    h.setPtr(kj::HttpHeaderId::HOST, "example.test");
    auto resp = client->request(kj::HttpMethod::GET, "/local-overload", h).response.wait(io.waitScope);
    KJ_REQUIRE(resp.statusCode == 503);
    KJ_REQUIRE(resp.body->readAllText(4096).wait(io.waitScope) == "LOCAL_OVERLOAD");
  }

  // 4. Same address with a new epoch in MemberDirectoryPublication WHILE the dial is held
  //    must NOT dispatch openInvocation to the replacement.
  {
    auto entered = kj::newPromiseAndFulfiller<void>();
    gatedPeer.connectEntered = kj::mv(entered.fulfiller);
    gatedPeer.holdConnect = true;

    kj::HttpHeaders h(*headerTable);
    h.setPtr(kj::HttpHeaderId::HOST, "example.test");
    auto pending = client->request(kj::HttpMethod::GET, "/stale-epoch-same-addr", h).response;
    // Wait until the dial has actually reached gatedPeer's CONNECT handler (past initial check!).
    timer.timeoutAfter(3 * kj::SECONDS, kj::mv(entered.promise)).wait(io.waitScope);

    coworkerd::MemberDirectoryView dir2 = dir;
    dir2.members["node-gated"] = {"node-gated", gatedAddr, "2"};
    directory.publish(dir2);
    timer.afterDelay(30 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_IF_SOME(rel, gatedPeer.releaseConnect) { rel->fulfill(); gatedPeer.releaseConnect = kj::none; }

    auto resp = timer.timeoutAfter(3 * kj::SECONDS, kj::mv(pending)).wait(io.waitScope);
    KJ_REQUIRE(resp.statusCode == 503);
    KJ_REQUIRE(resp.body->readAllText(4096).wait(io.waitScope) == "STALE_MEMBER");
    KJ_REQUIRE(gatedPeer.opens.load() == 0,
        "stale epoch at same IP:port changed mid-dial must not send openInvocation to replacement");
  }

  // Wait briefly for background responseDone RPC to reach CONTROL.
  timer.afterDelay(50 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(doneCount.load() >= 1, "responseDone must be delivered to CONTROL policy");

  // 5. Stop ForwardingLoops while an openPeerAttempt dial is waiting on an address
  //    that accepts TCP and never answers (must cancel dial before pool/RecoveryGate teardown!).
  {
    auto silentClient = kj::newHttpClient(timer, *headerTable, *addr);
    kj::HttpHeaders h(*headerTable);
    h.setPtr(kj::HttpHeaderId::HOST, "example.test");
    auto pending = silentClient->request(kj::HttpMethod::GET, "/dial-silent", h).response
                       .ignoreResult().eagerlyEvaluate([](kj::Exception&&) {});
    for (int i = 0; i < 60 && silentAccepted.load() == 0; ++i) {
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }
    KJ_REQUIRE(silentAccepted.load() >= 1, "silent dial must be in-flight before stopping loops");
    loops.reset();
    pending = kj::NEVER_DONE;
    silentConns.clear();
  }
  std::cout << "[pass] ingress-peer-forward" << std::endl;
}

// ============================================================================
// (g) Receiver & sender lease lifecycle and JS RPC session passthrough:
//     - Gone caller lease before openGranted() -> LEASE_EXPIRED, zero Worker open
//     - Complete HTTP response while waitUntil stays open -> receiver mirrors
//       clean drain (NOT abandoned!), admission slot returns immediately
//     - Client disconnects mid-upload -> sender abandons exported callerLease,
//       receiver sees lease end promptly
//     - JS RPC session through LoopPeerExecutionDispatcher passes `session`
//       through unchanged and releases admission when the first top-level call
//       settles (both on success with a live child stub and on failure)
// ============================================================================
struct MockKernelState {
  capnp::HttpOverCapnpFactory* factory = nullptr;
  const kj::HttpHeaderTable* headers = nullptr;
  std::shared_ptr<coworkerd::native::BulkTransport> bulk;
  std::atomic<uint64_t> opens{0};
  std::atomic<bool> failNextJsFirstCall{false};
  std::atomic<bool> uploadStarted{false};
  std::atomic<bool> uploadBodyCanceled{false};
  // Captured from the latest open():
  std::mutex mutex;
  std::string lastOpenedInvId;
  std::set<std::string> endedInvIds;
  std::atomic<uint64_t> jsBindChecks{0};
  std::atomic<bool> holdNextJsFirstCall{false};
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> openEntered, releaseOpen;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> jsCallEntered;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> releaseJsCall;
  kj::Canceler leaseCanceler;
  // Session fulfiller for JS RPC session lifetime verification (resolved externally):
  kj::Own<kj::CrossThreadPromiseFulfiller<void>> crossResolveJsSession;

  std::string latestInvId() {
    std::lock_guard lock(mutex);
    return lastOpenedInvId;
  }
  bool isEnded(const std::string& id) {
    std::lock_guard lock(mutex);
    return endedInvIds.contains(id);
  }
};

class MockJsChildStub final: public rpc::JsRpcTarget::Server {
public:
  kj::Promise<void> call(CallContext) override { return kj::READY_NOW; }
};

class MockJsTopLevel final: public rpc::JsRpcTarget::Server {
public:
  MockJsTopLevel(MockKernelState& state, bool shouldFail): state(state), shouldFail(shouldFail) {}
  kj::Promise<void> call(CallContext context) override {
    auto params = context.getParams();
    KJ_REQUIRE(params.which() == rpc::JsRpcTarget::CallParams::METHOD_NAME &&
        std::string_view(params.getMethodName().cStr()) == "coworkerd-bind",
        "receiver loop must rewrite top-level JS RPC bind method");
    KJ_REQUIRE(params.getOperation().isGetProperty(),
        "receiver loop must rewrite top-level JS RPC bind operation to getProperty");
    ++state.jsBindChecks;
    if (state.holdNextJsFirstCall.exchange(false)) {
      auto pair = kj::newPromiseAndFulfiller<void>();
      state.releaseJsCall = kj::mv(pair.fulfiller);
      KJ_IF_SOME(entered, state.jsCallEntered) {
        entered->fulfill();
        state.jsCallEntered = kj::none;
      }
      co_await kj::mv(pair.promise);
    }
    if (shouldFail) {
      kj::throwRecoverableException(KJ_EXCEPTION(FAILED, "synthetic first JS RPC call failure"));
    }
    context.getResults().setCallPipeline(kj::heap<MockJsChildStub>());
  }
private:
  MockKernelState& state;
  bool shouldFail;
};

class MockKernelHttp final: public kj::HttpService {
public:
  explicit MockKernelHttp(MockKernelState& state): state(state) {}
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
      kj::AsyncInputStream& body, Response& response) override {
    if (std::string_view(url.cStr()).find("/upload-drop") != std::string_view::npos) {
      state.uploadStarted = true;
      bool finished = false;
      KJ_DEFER(if (!finished) state.uploadBodyCanceled = true);
      co_await body.readAllText(1 << 20);
      kj::HttpHeaders out(*state.headers);
      auto stream = response.send(200, "OK", out, 2);
      co_await stream->write(kj::StringPtr("ok").asBytes());
      finished = true;
      co_return;
    }
    (void)method;
    kj::HttpHeaders out(*state.headers);
    out.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "text/plain");
    auto stream = response.send(200, "OK", out, 9);
    co_await stream->write(kj::StringPtr("waituntil").asBytes());
  }
private:
  MockKernelState& state;
};

class MockKernelDispatcher final: public rpc::EventDispatcher::Server {
public:
  MockKernelDispatcher(MockKernelState& state, std::shared_ptr<coworkerd::native::BulkTransport> bulk)
      : state(state), bulk(std::move(bulk)) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    context.getResults().setHttp(kj::heap<coworkerd::native::HttpBridge>(
        state.factory->kjToCapnp(kj::heap<MockKernelHttp>(state)),
        bulk, coworkerd::native::HttpSide::EXECUTOR));
    return kj::READY_NOW;
  }
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    auto results = context.initResults(capnp::MessageSize{4, 2});
    results.setTopLevel(kj::heap<MockJsTopLevel>(state, state.failNextJsFirstCall.load()));
    auto pair = kj::newPromiseAndCrossThreadFulfiller<void>();
    {
      std::lock_guard lock(state.mutex);
      state.crossResolveJsSession = kj::mv(pair.fulfiller);
    }
    // Unresolved session capability that resolves to null ONLY when fulfilled.
    results.setSession(pair.promise.then([]() -> rpc::JsRpcSession::Client { return nullptr; }));
    return kj::READY_NOW;
  }
private:
  MockKernelState& state;
  std::shared_ptr<coworkerd::native::BulkTransport> bulk;
};

class MockKernelSession final: public rpc::NativeExecutionSession::Server {
public:
  MockKernelSession(MockKernelState& state, coworkerd::NativeExecutionEndpoint endpoint,
      std::shared_ptr<coworkerd::native::BulkTransport> bulk, kj::TaskSet& tasks)
      : state(state), endpoint(std::move(endpoint)), bulk(std::move(bulk)), tasks(tasks) {}
  kj::Promise<void> open(OpenContext context) override {
    const auto params = context.getParams();
    const std::string invId = params.getAttempt().getInvocationId().cStr();
    {
      std::lock_guard lock(state.mutex);
      state.lastOpenedInvId = invId;
    }
    ++state.opens;
    KJ_IF_SOME(entered, state.openEntered) {
      auto held = kj::newPromiseAndFulfiller<void>();
      state.releaseOpen = kj::mv(held.fulfiller);
      entered->fulfill();
      state.openEntered = kj::none;
      co_await kj::mv(held.promise);
    }
    if (params.hasLease()) {
      auto lease = params.getLease();
      tasks.add(state.leaseCanceler.wrap(
          lease.whenEndedRequest().send().then([this, invId](auto&&) {
            std::lock_guard lock(state.mutex);
            state.endedInvIds.insert(invId);
          }).catch_([this, invId](kj::Exception&&) {
            std::lock_guard lock(state.mutex);
            state.endedInvIds.insert(invId);
          }).attach(kj::mv(lease))).catch_([](kj::Exception&&) {}));
    }
    auto result = context.getResults().initResult();
    result.setAttempt(params.getAttempt());
    auto prepared = result.initPrepared();
    rpc::EventDispatcher::Client dispatcher = kj::heap<MockKernelDispatcher>(state, bulk);
    if (bulk) {
      dispatcher = capnp::membrane(kj::mv(dispatcher),
          kj::refcounted<coworkerd::native::ValueMembrane>(bulk));
    }
    prepared.setDispatcher(kj::mv(dispatcher));
    prepared.setBudgetAccepted(true);
    co_return;
  }
  kj::Promise<void> observeDrain(ObserveDrainContext) override { return kj::NEVER_DONE; }
private:
  MockKernelState& state;
  coworkerd::NativeExecutionEndpoint endpoint;
  std::shared_ptr<coworkerd::native::BulkTransport> bulk;
  kj::TaskSet& tasks;
};

kj::Promise<void> serveMockKernel(kj::ConnectionReceiver& listener, MockKernelState& state, kj::TaskSet& tasks) {
  for (;;) {
    auto stream = co_await listener.accept();
    auto handle = [](kj::Own<kj::AsyncIoStream> stream, MockKernelState& state, kj::TaskSet& tasks)
        -> kj::Promise<void> {
      kj::byte ch = 0;
      co_await stream->read(kj::arrayPtr(&ch, 1));
      KJ_REQUIRE(ch == 'S');
      std::string body;
      do {
        co_await stream->read(kj::arrayPtr(&ch, 1));
        KJ_REQUIRE(body.size() < 4096);
        if (ch != '\n') body.push_back(ch);
      } while (ch != '\n');
      capnp::MallocMessageBuilder message;
      auto offer = message.initRoot<rpc::NativeExecutionRegistration>();
      capnp::JsonCodec().decode(kj::arrayPtr(body.data(), body.size()), offer);
      auto endpoint = coworkerd::NativeExecutionEndpoint::read(offer.getEndpoint());
      endpoint.executionOwner = 3;
      endpoint.executionIncarnation = 4;
      endpoint.sessionIncarnation = 5;
      capnp::MallocMessageBuilder reply;
      endpoint.write(reply.initRoot<rpc::NativeExecutionEndpoint>());
      const kj::byte accepted = 'A';
      co_await stream->write(kj::arrayPtr(&accepted, 1));
      co_await capnp::writeMessage(*stream, reply);
      auto bulk = std::make_shared<coworkerd::native::BulkTransport>(stream->getFd(),
          [](size_t bytes, bool) -> kj::Own<void> { return kj::heap<size_t>(bytes); });
      coworkerd::CoarseTwoPartyServer server(
          rpc::NativeExecutionSession::Client(kj::heap<MockKernelSession>(state, endpoint, bulk, tasks)));
      co_await server.accept(*stream);
    };
    tasks.add(handle(kj::mv(stream), state, tasks).catch_([](kj::Exception&&) {}));
  }
}

void testBindingPeerAttemptRaces() {
  using coworkerd::RemotePeerAttempt;
  using coworkerd::RemotePeerAttemptMailbox;
  using coworkerd::RemotePeerAttemptResult;
  using Outcome = RemotePeerAttemptResult::Outcome;
  RemotePeerAttemptMailbox mailbox;

  const auto cancelled = mailbox.put(RemotePeerAttempt{});
  std::promise<void> taken, releaseDial;
  bool sent = false;
  std::jthread peer([&] {
    KJ_REQUIRE(mailbox.take(cancelled).has_value());
    taken.set_value();
    releaseDial.get_future().wait();
    sent = mailbox.beginSend(cancelled);
  });
  taken.get_future().wait();
  mailbox.cancel(cancelled);
  releaseDial.set_value();
  peer.join();
  KJ_REQUIRE(!sent, "cancellation during connect must prevent the peer send");
  KJ_REQUIRE(!mailbox.takeResult(cancelled));

  const auto uncertain = mailbox.put(RemotePeerAttempt{});
  KJ_REQUIRE(mailbox.take(uncertain).has_value() && mailbox.beginSend(uncertain));
  KJ_REQUIRE(mailbox.complete(uncertain, RemotePeerAttemptResult{Outcome::UNCERTAIN}));
  KJ_REQUIRE(!mailbox.complete(uncertain, RemotePeerAttemptResult{Outcome::ACCEPTED}),
      "a held acceptance cannot overwrite session loss");
  auto lost = mailbox.takeResult(uncertain);
  KJ_REQUIRE(lost.has_value() && lost->outcome == Outcome::UNCERTAIN && !mailbox.takeResult(uncertain));

  const auto inFlight = mailbox.put(RemotePeerAttempt{});
  KJ_REQUIRE(mailbox.take(inFlight).has_value() && mailbox.beginSend(inFlight));
  mailbox.cancel(inFlight);
  const auto neighbor = mailbox.put(RemotePeerAttempt{});
  KJ_REQUIRE(!mailbox.complete(inFlight, RemotePeerAttemptResult{Outcome::ACCEPTED}),
      "completion from an open abandoned by drain cannot reach the next ticket");
  KJ_REQUIRE(mailbox.take(neighbor).has_value() && mailbox.beginSend(neighbor));
  KJ_REQUIRE(mailbox.complete(neighbor, RemotePeerAttemptResult{Outcome::ACCEPTED}));
  auto accepted = mailbox.takeResult(neighbor);
  KJ_REQUIRE(accepted.has_value() && accepted->outcome == Outcome::ACCEPTED);
}

void testLeaseAndJsRpc(bool objectOnly = false) {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headerTable = builder.build();

  // Start mock native kernel on a Unix domain socket.
  const fs::path sockPath = fs::temp_directory_path() /
      ("cow-peer-kernel-" + std::to_string(getpid()) + "-" +
       std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".sock");
  ::unlink(sockPath.c_str());
  KJ_DEFER(::unlink(sockPath.c_str()));

  MockKernelState kernelState;
  kernelState.factory = &factory;
  kernelState.headers = headerTable.get();
  class KernelErrors final: public kj::TaskSet::ErrorHandler { void taskFailed(kj::Exception&&) override {} } kernelErrors;
  kj::TaskSet kernelTasks(kernelErrors);
  auto kernelListener = io.provider->getNetwork().parseAddress(("unix:" + sockPath.string()).c_str())
                            .wait(io.waitScope)->listen();
  auto servingKernel = serveMockKernel(*kernelListener, kernelState, kernelTasks).eagerlyEvaluate(nullptr);

  // Build receiver ForwardingLoops wired to a PeerControl that issues real ExecutionGrants
  // targeting the mock kernel!
  coworkerd::PeerAuth openAuth({}, "node-b", timer);
  coworkerd::IngressRoutingPublication routing;
  routing.publish(coworkerd::IngressRoutingView(coworkerd::DeploymentState::fromInput({}, 1, 1), nullptr));
  coworkerd::MemberDirectoryPublication directory;
  auto sockets = std::make_shared<coworkerd::InvocationSocketBudget>(1024, 32);
  auto memory = std::make_shared<coworkerd::NativeExecutionByteBudget>(64u << 20);
  auto inboundBudget = std::make_shared<coworkerd::PeerInboundSessionBudget>(4);
  auto purposeRouter = std::make_shared<coworkerd::PeerPurposeRouter>();
  auto peerMailbox = std::make_shared<coworkerd::PeerInvocationMailbox>();
  auto objectMailbox = std::make_shared<coworkerd::SelectedIngressMailbox>();
  auto peerCallerLeases = std::make_shared<coworkerd::PeerCallerLeaseControl>(timer);
  auto incarnation = std::make_shared<coworkerd::ExecutionIncarnationPublication>();
  incarnation->publish("epoch");
  auto destination = std::make_shared<coworkerd::ExecutionDestination>(
      "ordinary", 9, "unix:" + sockPath.string());
  coworkerd::NativeStartReports nativeStarts(memory);
  coworkerd::ExecutionBudgetReturns budgetReturns(memory);

  struct ControlObs {
    std::atomic<uint64_t> finishHttpCalls{0};
    std::atomic<uint64_t> cancelBeforeOpenCalls{0};
    std::atomic<uint64_t> controlDestructions{0};
    std::atomic<uint64_t> drainCalls{0};
    std::atomic<uint64_t> abandonedDrainCalls{0};
    std::atomic<uint64_t> endCalls{0};
    std::atomic<uint64_t> sequence{0};
    std::atomic<bool> gatePrepare{false};
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> releasePrepare;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> prepareEntered;
    bool shortProtocol = false;
    uint64_t admissions = 0, claims = 0;
    uint64_t objectRoutes = 0, objectDispatches = 0, objectSettlements = 0;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> objectCanContinue, objectDispatchEntered;
    kj::Maybe<kj::Promise<void>> objectExit;
    std::shared_ptr<coworkerd::RequestLease> latestControlLease;
    bool initialControlAbandoned = false;
  } obs;

  auto watchControlCallerLease = [&](const std::shared_ptr<coworkerd::PeerCallerLeaseOffer>& offer) {
    auto lease = peerCallerLeases->attach(offer);
    std::weak_ptr<coworkerd::RequestLease> weak = lease;
    kernelTasks.add(lease->whenClosing().then([&obs, weak]() {
      if (auto current = weak.lock()) {
        ++obs.drainCalls;
        if (current->wasAbandoned()) ++obs.abandonedDrainCalls;
      }
    }).catch_([](kj::Exception&&) {}));
    kernelTasks.add(lease->whenClosed().then([&obs]() {
      ++obs.endCalls;
    }).catch_([](kj::Exception&&) {}));
    return lease;
  };

  class MockPeerExecControl final: public rpc::PeerExecutionControl::Server {
  public:
    explicit MockPeerExecControl(ControlObs& obs): obs(obs) {}
    ~MockPeerExecControl() noexcept(false) { ++obs.controlDestructions; }
    kj::Promise<void> watchExit(WatchExitContext) override { return kj::NEVER_DONE; }
    kj::Promise<void> openFailure(OpenFailureContext context) override {
      auto rej = context.getResults().initRejection();
      rej.setCode("RESULT_UNCERTAIN");
      rej.setReason(context.getParams().getDetail());
      rej.setStatus(503);
      return kj::READY_NOW;
    }
    kj::Promise<void> runtimeFailure(RuntimeFailureContext) override { return kj::READY_NOW; }
    kj::Promise<void> finishHttp(FinishHttpContext) override {
      ++obs.finishHttpCalls;
      return kj::READY_NOW;
    }
    kj::Promise<void> cancelBeforeOpen(CancelBeforeOpenContext context) override {
      ++obs.cancelBeforeOpenCalls;
      auto rej = context.getResults().initRejection();
      rej.setCode("LEASE_EXPIRED");
      rej.setReason("the direct caller is gone");
      rej.setStatus(410);
      rej.setNotExecuted(true);
      return kj::READY_NOW;
    }
  private:
    ControlObs& obs;
  };

  class GrantPeerControl final: public rpc::PeerControl::Server {
  public:
    GrantPeerControl(coworkerd::PeerAuth& auth, capnp::HttpOverCapnpFactory& factory,
        const kj::HttpHeaderTable& table, std::shared_ptr<coworkerd::PeerInvocationMailbox> mailbox,
        std::shared_ptr<coworkerd::SelectedIngressMailbox> objectMailbox,
        std::shared_ptr<const coworkerd::ExecutionDestination> dest,
        std::shared_ptr<const coworkerd::ExecutionIncarnationPublication> inc,
        std::shared_ptr<coworkerd::NativeExecutionByteBudget> memory,
        coworkerd::NativeStartReports& starts,
        coworkerd::ExecutionBudgetReturns& budgets,
        std::function<std::shared_ptr<coworkerd::RequestLease>(const std::shared_ptr<coworkerd::PeerCallerLeaseOffer>&)> watchLease,
        ControlObs& obs)
        : auth(auth), factory(factory), table(table), mailbox(std::move(mailbox)),
          objectMailbox(std::move(objectMailbox)),
          dest(std::move(dest)), inc(std::move(inc)), memory(std::move(memory)),
          starts(starts), budgets(budgets), watchLease(std::move(watchLease)), obs(obs) {}

    kj::Promise<void> signConnect(SignConnectContext context) override {
      auto results = context.getResults();
      results.setSigningGeneration(auth.signingGeneration());
      return kj::READY_NOW;
    }
    kj::Promise<void> verifyConnectResponse(VerifyConnectResponseContext context) override {
      context.getResults().setCapabilities(0);
      return kj::READY_NOW;
    }
    kj::Promise<void> authorizeConnect(AuthorizeConnectContext context) override {
      auto results = context.getResults();
      results.setStatus(200);
      results.setAuthenticated(obs.shortProtocol);
      results.setCapabilities(obs.shortProtocol ? coworkerd::PEER_SHORT_OBJECT : 0);
      auto out = results.initResponseHeaders(2);
      out[0].setName("X-Coworkerd-Tail-Owner"); out[0].setValue("1");
      out[1].setName("X-Coworkerd-Peer-Protocol"); out[1].setValue("2");
      return kj::READY_NOW;
    }
    kj::Promise<void> managementHttp(ManagementHttpContext context) override {
      context.getResults().setHttp(factory.kjToCapnp(kj::heap<MinimalIngressOwner>(table)));
      return kj::READY_NOW;
    }
    kj::Promise<void> legacyPeer(LegacyPeerContext) override { KJ_UNIMPLEMENTED("unused"); }
    kj::Promise<void> preparePeerInvocation(PreparePeerInvocationContext context) override {
      auto req = mailbox->take(context.getParams().getTicket());
      KJ_REQUIRE(req != nullptr);
      KJ_REQUIRE(!context.getParams().hasCallerLease(),
          "preparePeerInvocation must mirror caller leases without exporting CallerLease RPCs");
      if (req->callerLease) {
        obs.latestControlLease = watchLease(req->callerLease);
        obs.initialControlAbandoned = obs.latestControlLease->wasAbandoned();
      }
      if (obs.gatePrepare.exchange(false)) {
        auto pair = kj::newPromiseAndFulfiller<void>();
        obs.releasePrepare = kj::mv(pair.fulfiller);
        KJ_IF_SOME(entered, obs.prepareEntered) {
          entered->fulfill();
          obs.prepareEntered = kj::none;
        }
        co_await kj::mv(pair.promise);
      }
      auto grant = newGrant();
      KJ_REQUIRE(req->grantReturn.publish(std::move(grant)) == coworkerd::ExecutionGrantHandoff::Published::ACCEPTED);
      auto results = context.getResults();
      results.setOutcome(rpc::PeerControl::PeerPreparationOutcome::NATIVE_GRANT);
      results.setControl(kj::heap<MockPeerExecControl>(obs));
    }
    kj::Promise<void> preparePeerObject(PreparePeerObjectContext context) override {
      auto selected = objectMailbox->take(context.getParams().getTicket());
      KJ_REQUIRE(selected != nullptr);
      KJ_REQUIRE(!context.getParams().getInvocation().hasCallerLease(),
          "preparePeerObject must mirror caller leases without exporting CallerLease RPCs");
      if (selected->callerLease) {
        obs.latestControlLease = watchLease(selected->callerLease);
      }
      auto transport = context.getParams().getTransport();
      KJ_DEFER(++obs.objectSettlements);
      ++obs.objectRoutes;
      co_await transport.awaitObjectDispatchRequest().send();
      ++obs.objectDispatches;
      KJ_IF_SOME(entered, obs.objectDispatchEntered) {
        auto pause = kj::newPromiseAndFulfiller<void>();
        obs.objectCanContinue = kj::mv(pause.fulfiller);
        entered->fulfill();
        obs.objectDispatchEntered = kj::none;
        co_await kj::mv(pause.promise);
      }

      class Policy final: public coworkerd::IngressExecutionPolicy {
      public:
        explicit Policy(kj::Promise<void> exit): exit(kj::mv(exit)) {}
        kj::Promise<void> watchExit() override { return kj::mv(exit); }
        kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure) override {
          co_return coworkerd::IngressFailureResolution{};
        }
        void responseDone(int64_t, uint64_t) override {}
        void lateFailure(coworkerd::IngressExecutionFailure, uint64_t) override {}
      private:
        kj::Promise<void> exit;
      };
      auto opener = coworkerd::newControlIngressAttemptOpener(
          kj::mv(transport), selected, factory, memory, selected->callerLease != nullptr);
      auto grant = newGrant();
      grant.reportRequestLease = false;
      kj::Promise<void> exit = kj::NEVER_DONE;
      KJ_IF_SOME(observed, obs.objectExit) {
        exit = kj::mv(observed);
        obs.objectExit = kj::none;
      }
      co_await opener->open({std::move(grant), kj::heap<Policy>(kj::mv(exit))});
      context.initResults().initResult().setAccepted(nullptr);
    }
  private:
    coworkerd::ExecutionGrant newGrant() {
      const auto seq = ++obs.sequence;
      const auto invId = "inv-" + std::to_string(seq);
      const auto descriptor = "{\"workerId\":\"t/w\",\"versionId\":\"v1\",\"definitionHash\":\"hash\","
          "\"invocationId\":\"" + invId + "\",\"rootSelection\":{},\"rootPlan\":{\"versionFingerprint\":\"rev\"},"
          "\"lease\":{\"expiresAtMonotonicMs\":" + std::to_string(coworkerd::monotonicTimeMs() + 30000) + "}}";
      coworkerd::ExecutionGrant grant(invId, seq, 1, "ordinary", 9, "hash", descriptor, false);
      grant.destination = dest;
      grant.nodeIncarnation = inc;
      auto sender = starts.reserve(seq, 1, 9);
      auto budget = budgets.reserve(grant.invocationId, seq, 1, 9);
      KJ_REQUIRE(sender.has_value() && budget.has_value());
      grant.clientState = coworkerd::ExecutionClientState::reserve(memory, sender->identity());
      KJ_REQUIRE(grant.clientState != nullptr);
      grant.nativeStart = std::move(*sender);
      grant.budgetReturn = std::move(*budget);
      return grant;
    }
    coworkerd::PeerAuth& auth;
    capnp::HttpOverCapnpFactory& factory;
    const kj::HttpHeaderTable& table;
    std::shared_ptr<coworkerd::PeerInvocationMailbox> mailbox;
    std::shared_ptr<coworkerd::SelectedIngressMailbox> objectMailbox;
    std::shared_ptr<const coworkerd::ExecutionDestination> dest;
    std::shared_ptr<const coworkerd::ExecutionIncarnationPublication> inc;
    std::shared_ptr<coworkerd::NativeExecutionByteBudget> memory;
    coworkerd::NativeStartReports& starts;
    coworkerd::ExecutionBudgetReturns& budgets;
    std::function<std::shared_ptr<coworkerd::RequestLease>(const std::shared_ptr<coworkerd::PeerCallerLeaseOffer>&)> watchLease;
    ControlObs& obs;
  };

  class CountingRecvOwner final: public coworkerd::SelectedIngressOwner {
  public:
    explicit CountingRecvOwner(const kj::HttpHeaderTable& table): table(table) {}
    void observeForwardingRefusals(uint64_t) override {}
    void observePeerForwardingRefusals(uint64_t ingress, uint64_t binding) override {
      peerIngressRefusals += ingress;
      peerBindingRefusals += binding;
    }
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      kj::HttpHeaders out(table);
      auto stream = response.send(200, "OK", out, 2);
      return stream->write(kj::StringPtr("ok").asBytes()).attach(kj::mv(stream));
    }
    kj::Promise<void> requestSelected(std::shared_ptr<const coworkerd::SelectedIngressRequest>,
        kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      return request(method, url, headers, body, response);
    }
    std::atomic<uint64_t> peerIngressRefusals{0};
    std::atomic<uint64_t> peerBindingRefusals{0};
  private:
    const kj::HttpHeaderTable& table;
  };

  CountingRecvOwner recvIngressOwner(*headerTable);
  coworkerd::ForwardingPeerConfig recvPeerCfg;
  recvPeerCfg.memberDirectory = &directory;
  recvPeerCfg.peerAuth = &openAuth;
  recvPeerCfg.inboundBudget = inboundBudget;
  recvPeerCfg.purposeRouter = purposeRouter;
  recvPeerCfg.peerInvocationMailbox = peerMailbox;
  if (objectOnly) recvPeerCfg.peerObjectMailbox = objectMailbox;
  recvPeerCfg.peerCallerLeases = peerCallerLeases->mailbox();
  recvPeerCfg.advertisedCapabilities = 0;
  recvPeerCfg.createPeerControl = [&]() {
    return rpc::PeerControl::Client(kj::heap<GrantPeerControl>(
        openAuth, factory, *headerTable, peerMailbox, objectMailbox, destination, incarnation, memory,
        nativeStarts, budgetReturns, watchControlCallerLease, obs));
  };
  if (objectOnly) {
    class ShortControl final: public coworkerd::ShortObjectAdmission {
      class Prepared final: public rpc::EventDispatcher::Server {
      public:
        explicit Prepared(ShortControl& owner): owner(owner) {}
        kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
          ++owner.obs.claims;
          context.getResults().setHttp(owner.factory.kjToCapnp(kj::heap<MinimalIngressOwner>(owner.table)));
          return kj::READY_NOW;
        }
      private:
        ShortControl& owner;
      };
    public:
      ShortControl(coworkerd::SelectedIngressMailbox& mailbox, coworkerd::PeerCallerLeaseControl& leases,
          capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& table, ControlObs& obs)
          : mailbox(mailbox), leases(leases), factory(factory), table(table), obs(obs) {}
      kj::Promise<void> admitShort(Params::Reader params, rpc::InvocationOpenResult::Builder result) override {
        auto selected = mailbox.take(params.getTicket());
        KJ_REQUIRE(selected != nullptr && selected->callerLease && selected->grantReturn->isWaiting() &&
            selected->objectReceiver && params.getAuthenticated() && !params.hasTransport() &&
            params.totalSize().capCount == 0 && selected->callerLease->hasShortObject());
        auto scope = leases.attach(selected->callerLease);
        if (++obs.admissions == 1) {
          auto rejection = result.initRejected();
          rejection.setCode("TEST_REFUSAL");
          rejection.setStatus(503);
          co_return;
        }
        KJ_REQUIRE(selected->callerLease->admitShortObject(kj::systemPreciseMonotonicClock().now()));
        // A legacy choice can arrive after the peer has been admitted.
        // Only the prepared dispatcher is transferable, never a second open.
        co_await kj::evalLater([] {});
        result.setAccepted(kj::heap<Prepared>(*this));
      }
    private:
      coworkerd::SelectedIngressMailbox& mailbox;
      coworkerd::PeerCallerLeaseControl& leases;
      capnp::HttpOverCapnpFactory& factory;
      const kj::HttpHeaderTable& table;
      ControlObs& obs;
    };
    recvPeerCfg.createShortAdmission = [&]() {
      return kj::heap<ShortControl>(*objectMailbox, *peerCallerLeases, factory, *headerTable, obs);
    };
  }
  coworkerd::ForwardingLoops receiver(*io.lowLevelProvider, recvIngressOwner, factory, routing,
      std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0", "127.0.0.1:0"),
        2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, nullptr,
        std::vector<std::string>{}, std::move(recvPeerCfg));
  auto runningReceiver = receiver.run(timer).eagerlyEvaluate([](kj::Exception&&) {});
  const auto recvPeerAddr = "127.0.0.1:" + std::to_string(receiver.peerPort());

  coworkerd::MemberDirectoryView dir;
  dir.members["node-b"] = {"node-b", recvPeerAddr, "1"};
  directory.publish(dir);

  if (objectOnly) {
    {
      obs.shortProtocol = true;
      auto wire = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, recvPeerAddr, {}).wait(io.waitScope);
      KJ_REQUIRE(wire.statusCode == 200);
      coworkerd::CoarseTwoPartyClient client(*wire.connection);
      auto peer = client.bootstrap().castAs<rpc::PeerServer>();
      for (uint64_t id: {1, 2}) {
        auto req = peer.shortObjectRequest();
        req.setAttempt(id);
        req.setReplyBudgetMs(50);
        req.initInvocation().setRemainingMs(5000);
        req.initHttp().setUrl("https://example.test/short");
        auto res = timer.timeoutAfter(2 * kj::SECONDS, req.send().dropPipeline()).wait(io.waitScope);
        auto result = res.getResult();
        if (id == 1) {
          KJ_REQUIRE(result.isRejected() && result.getRejected().getCode() == "TEST_REFUSAL" &&
              result.getRejected().getNotExecuted());
        } else {
          KJ_REQUIRE(result.isHttp());
          // Both a prompt value and a continuation after the receipt
          // budget expires must consume the very same fallback.
          auto service = coworkerd::short_http::replay(result.getHttp(), factory, *headerTable);
          auto http = kj::newHttpClient(*service);
          kj::HttpHeaders headers(*headerTable);
          auto call = http->request(kj::HttpMethod::GET, "https://example.test/short", headers, uint64_t{0});
          auto reply = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(call.response)).wait(io.waitScope);
          KJ_REQUIRE(reply.statusCode == 200 && reply.body->readAllText().wait(io.waitScope) == "ok");
        }
      }
      KJ_REQUIRE(obs.admissions == 2 && obs.claims == 1 && obs.objectRoutes == 0 && kernelState.opens == 0);
      obs.shortProtocol = false;
    }
    auto openObject = [&](rpc::PeerServer::Client peer, double remainingMs = 5000,
        const std::shared_ptr<coworkerd::RequestLease>& caller = {}) {
      auto request = peer.openObjectInvocationRequest();
      auto invocation = request.initInvocation();
      invocation.setRemainingMs(remainingMs);
      if (caller) invocation.setCallerLease(kj::heap<coworkerd::CallerLeaseServer>(caller));
      auto response = request.send().wait(io.waitScope);
      auto result = response.getResult();
      KJ_REQUIRE(result.isAccepted());
      return result.getAccepted();
    };
    auto untilSettled = [&](uint64_t count, const char* reason = "peer object preparation must settle exactly once") {
      const auto deadline = timer.now() + 2 * kj::SECONDS;
      while (obs.objectSettlements < count && timer.now() < deadline)
        timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(obs.objectSettlements == count, reason);
    };
    uint64_t settled = 0;
    for (const bool leaseEndsFirst : {false, true}) {
      auto wire = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, recvPeerAddr, {}).wait(io.waitScope);
      KJ_REQUIRE(wire.statusCode == 200);
      coworkerd::CoarseTwoPartyClient client(*wire.connection);
      const auto baseline = memory->snapshot();
      auto caller = std::make_shared<coworkerd::RequestLease>(timer);
      auto dispatcher = openObject(client.bootstrap().castAs<rpc::PeerServer>(),
          leaseEndsFirst ? 5000 : 500, caller);
      KJ_REQUIRE(memory->snapshot() != baseline, "the unused dispatcher must hold its reservations");
      if (leaseEndsFirst) caller->close();
      untilSettled(++settled, "unused peer object dispatcher must settle on expiry");
      const auto wait = timer.now() + 2 * kj::SECONDS;
      while (memory->snapshot() != baseline && timer.now() < wait) {
        timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_REQUIRE(memory->snapshot() == baseline, "an expired dispatcher must return all reservations while retained");
      KJ_REQUIRE(obs.objectRoutes == settled && obs.objectDispatches == 0 && kernelState.opens == 0);
      KJ_REQUIRE(nativeStarts.size() == 0 && budgetReturns.size() == 0);
      auto opened = dispatcher.getHttpServiceRequest().send().getHttp();
      auto failure = opened.whenResolved().then([] { return std::string(); },
          [](kj::Exception&& error) { return coworkerd::rpcFailureCode(error); });
      KJ_REQUIRE(timer.timeoutAfter(2 * kj::SECONDS, kj::mv(failure)).wait(io.waitScope) == "LEASE_EXPIRED");
      obs.latestControlLease.reset();
    }
    {
      auto wire = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, recvPeerAddr, {}).wait(io.waitScope);
      KJ_REQUIRE(wire.statusCode == 200);
      coworkerd::CoarseTwoPartyClient client(*wire.connection);
      auto peer = client.bootstrap().castAs<rpc::PeerServer>();
      auto dispatcher = openObject(peer);
      KJ_REQUIRE(obs.objectRoutes == settled + 1 && obs.objectDispatches == 0 && kernelState.opens == 0,
          "acknowledging an object route must not trigger a native open");
      // A cancelled call drops the dispatcher while CONTROL waits for its use.
    }
    untilSettled(++settled);
    KJ_REQUIRE(obs.objectDispatches == 0 && nativeStarts.size() == 0 && budgetReturns.size() == 0);

    {
      auto wire = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, recvPeerAddr, {}).wait(io.waitScope);
      KJ_REQUIRE(wire.statusCode == 200);
      coworkerd::CoarseTwoPartyClient client(*wire.connection);
      auto dispatcher = openObject(client.bootstrap().castAs<rpc::PeerServer>());
      auto entered = kj::newPromiseAndFulfiller<void>();
      obs.objectDispatchEntered = kj::mv(entered.fulfiller);
      auto promise = dispatcher.getHttpServiceRequest().send();
      auto service = promise.getHttp();
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(entered.promise)).wait(io.waitScope);
      KJ_REQUIRE(kernelState.opens == 0);
      // Lose the peer while the reserved transport waits for the native grant.
      wire.connection->abortRead();
      wire.connection->shutdownWrite();
    }
    untilSettled(++settled);
    KJ_IF_SOME(late, obs.objectCanContinue) {
      KJ_REQUIRE(!late->isWaiting() && kernelState.opens == 0,
          "peer loss must cancel a pending grant, even if preparation later continues");
      obs.objectCanContinue = kj::none;
    }

    {
      auto wire = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, recvPeerAddr, {}).wait(io.waitScope);
      KJ_REQUIRE(wire.statusCode == 200);
      coworkerd::CoarseTwoPartyClient client(*wire.connection);
      auto dispatcher = openObject(client.bootstrap().castAs<rpc::PeerServer>());
      auto drain = kj::newPromiseAndFulfiller<void>();
      obs.objectExit = kj::mv(drain.promise);
      auto entered = kj::newPromiseAndFulfiller<void>();
      kernelState.openEntered = kj::mv(entered.fulfiller);
      auto opened = dispatcher.getHttpServiceRequest().send().getHttp();
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(entered.promise)).wait(io.waitScope);
      drain.fulfiller->fulfill();
      auto refused = opened.whenResolved().then([] { return false; }, [](kj::Exception&&) { return true; });
      KJ_REQUIRE(timer.timeoutAfter(2 * kj::SECONDS, kj::mv(refused)).wait(io.waitScope),
          "drain must withdraw a peer object with a held native open reply");
    }
    untilSettled(++settled);
    KJ_REQUIRE(kernelState.opens == 1);
    KJ_IF_SOME(reply, kernelState.releaseOpen) {
      if (reply->isWaiting()) reply->fulfill();
      kernelState.releaseOpen = kj::none;
    }
    // The native request may have left. Drain is an end, never a non-send proof.
    auto terminal = timer.now() + 2 * kj::SECONDS;
    unsigned terminalReports = 0;
    while (timer.now() < terminal && terminalReports == 0) {
      if (auto update = nativeStarts.take(); update && update->terminal) {
        ++terminalReports;
        KJ_REQUIRE(update->report.submitted && !update->report.provesNeverSent());
      }
      if (terminalReports == 0) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
    }
    KJ_REQUIRE(terminalReports == 1 && nativeStarts.size() == 0);

    {
      auto wire = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, recvPeerAddr, {}).wait(io.waitScope);
      KJ_REQUIRE(wire.statusCode == 200);
      coworkerd::CoarseTwoPartyClient client(*wire.connection);
      auto dispatcher = openObject(client.bootstrap().castAs<rpc::PeerServer>());
      auto request = dispatcher.getHttpServiceRequest().send();
      auto service = factory.capnpToKj(request.getHttp());
      KJ_REQUIRE(obs.objectDispatches == 2, "route acknowledgement cannot open even on a reused listener");
      kj::HttpHeaders headers(*headerTable);
      auto clientHttp = kj::newHttpClient(*service);
      auto response = clientHttp->request(kj::HttpMethod::GET, "/object", headers, uint64_t{0});
      auto received = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(response.response)).wait(io.waitScope);
      KJ_REQUIRE(received.statusCode == 200 && received.body->readAllText().wait(io.waitScope) == "waituntil");
    }
    untilSettled(++settled);
    KJ_REQUIRE(obs.objectRoutes == settled && obs.objectDispatches == 3 && kernelState.opens == 2);

    // Mirrored peer-object caller lease: drain/abandon/end propagate over
    // PeerCallerLeaseControl with zero CallerLease RPCs on PeerControl, and
    // dropping CONTROL's mirror promptly reaps the forwarding loop's source
    // watch even while the upstream peer lease stays open.
    {
      class TrackedCallerLease final: public coworkerd::CallerLeaseServer {
      public:
        TrackedCallerLease(std::shared_ptr<coworkerd::RequestLease> lease, std::atomic<uint64_t>& destroyed)
            : coworkerd::CallerLeaseServer(std::move(lease)), destroyed(destroyed) {}
        ~TrackedCallerLease() noexcept(false) { ++destroyed; }
      private:
        std::atomic<uint64_t>& destroyed;
      };
      auto wire = sendSignedConnect(io.provider->getNetwork(), timer, *headerTable, recvPeerAddr, {}).wait(io.waitScope);
      KJ_REQUIRE(wire.statusCode == 200);
      coworkerd::CoarseTwoPartyClient client(*wire.connection);
      auto peer = client.bootstrap().castAs<rpc::PeerServer>();

      // 1) Normal completion: CONTROL drops its mirror while the upstream caller
      //    stays open -> forwarding loop reaps its source lease promptly.
      std::atomic<uint64_t> serverDestroyed{0};
      auto liveCaller = std::make_shared<coworkerd::RequestLease>(timer);
      {
        auto req = peer.openObjectInvocationRequest();
        auto inv = req.initInvocation();
        inv.setRemainingMs(5000);
        inv.setCallerLease(kj::heap<TrackedCallerLease>(liveCaller, serverDestroyed));
        auto res = req.send().wait(io.waitScope);
        KJ_REQUIRE(res.getResult().isAccepted());
        auto getHttp = res.getResult().getAccepted().getHttpServiceRequest().send();
        auto service = factory.capnpToKj(getHttp.getHttp());
        kj::HttpHeaders headers(*headerTable);
        auto clientHttp = kj::newHttpClient(*service);
        auto response = clientHttp->request(kj::HttpMethod::GET, "/object", headers, uint64_t{0});
        auto received = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(response.response)).wait(io.waitScope);
        KJ_REQUIRE(received.statusCode == 200 && received.body->readAllText().wait(io.waitScope) == "waituntil");
      }
      untilSettled(++settled);
      KJ_REQUIRE(obs.latestControlLease != nullptr && !obs.latestControlLease->isClosing());
      kernelState.leaseCanceler.cancel("object caller reap check");
      obs.latestControlLease.reset();
      for (int i = 0; i < 100 && serverDestroyed.load() == 0; ++i) {
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_REQUIRE(serverDestroyed.load() == 1,
          "dropping CONTROL mirror must release the forwarding loop's upstream CallerLease watch");
      KJ_REQUIRE(peerCallerLeases->activeMirrorCountForTest() == 0);

      // 2) Normal drain then end after dispatcher drops while CONTROL retains its mirror.
      const auto drainBefore = obs.drainCalls.load();
      const auto endBefore = obs.endCalls.load();
      auto drainingCaller = std::make_shared<coworkerd::RequestLease>(timer);
      {
        auto dispatcher = openObject(peer, 5000, drainingCaller);
        auto getHttp = dispatcher.getHttpServiceRequest().send();
        auto service = factory.capnpToKj(getHttp.getHttp());
        kj::HttpHeaders headers(*headerTable);
        auto clientHttp = kj::newHttpClient(*service);
        auto response = clientHttp->request(kj::HttpMethod::GET, "/object", headers, uint64_t{0});
        auto received = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(response.response)).wait(io.waitScope);
        KJ_REQUIRE(received.statusCode == 200);
      }
      untilSettled(++settled);
      kernelState.leaseCanceler.cancel("object caller drain check");
      drainingCaller->beginDrain(10 * kj::SECONDS);
      for (int i = 0; i < 100 && obs.drainCalls.load() == drainBefore; ++i) {
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_REQUIRE(obs.drainCalls.load() == drainBefore + 1);
      KJ_REQUIRE(obs.latestControlLease != nullptr && obs.latestControlLease->isClosing() &&
          !obs.latestControlLease->isClosed() && !obs.latestControlLease->wasAbandoned());
      drainingCaller->close();
      for (int i = 0; i < 100 && obs.endCalls.load() == endBefore; ++i) {
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_REQUIRE(obs.endCalls.load() == endBefore + 1 && obs.latestControlLease->isClosed());
      obs.latestControlLease.reset();

      // 3) Abandoned drain propagates abandoned=true to CONTROL's mirror.
      const auto abandonedBefore = obs.abandonedDrainCalls.load();
      auto abandonedCaller = std::make_shared<coworkerd::RequestLease>(timer);
      {
        auto dispatcher = openObject(peer, 5000, abandonedCaller);
        auto getHttp = dispatcher.getHttpServiceRequest().send();
        auto service = factory.capnpToKj(getHttp.getHttp());
        kj::HttpHeaders headers(*headerTable);
        auto clientHttp = kj::newHttpClient(*service);
        auto response = clientHttp->request(kj::HttpMethod::GET, "/object", headers, uint64_t{0});
        auto received = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(response.response)).wait(io.waitScope);
        KJ_REQUIRE(received.statusCode == 200);
      }
      untilSettled(++settled);
      abandonedCaller->abandon(10 * kj::SECONDS);
      for (int i = 0; i < 100 && obs.abandonedDrainCalls.load() == abandonedBefore; ++i) {
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_REQUIRE(obs.abandonedDrainCalls.load() == abandonedBefore + 1 &&
          obs.latestControlLease != nullptr && obs.latestControlLease->wasAbandoned());
      abandonedCaller->close();
      obs.latestControlLease.reset();
    }

    // Drain cuts subsequent accepts without replaying the earlier open.
    receiver.beginDrain();
    receiver.stopAccepting();
    timer.timeoutAfter(2 * kj::SECONDS, receiver.drain()).wait(io.waitScope);
    kernelState.leaseCanceler.cancel("object test finished");
    timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    return;
  }

  // ---- Test 2 (Item #2): Caller lease ends while preparePeerInvocation is suspended ----
  // Receiver must check loopLease BEFORE calling openGranted(), refuse LEASE_EXPIRED (410),
  // invoke cancelBeforeOpen, and NEVER open the Worker!
  {
    coworkerd::DirectPeerAuthClient directAuth(openAuth, *headerTable);
    coworkerd::PeerSessionPool directPool(io.provider->getNetwork(), timer, *headerTable, directory,
        directAuth, sockets, coworkerd::PEER_PURPOSE_CALLS, 0);
    auto sess = directPool.getSession("node-b", recvPeerAddr, recvPeerAddr + "#1", 3000).wait(io.waitScope);

    class ManualCallerLease final: public rpc::CallerLease::Server {
    public:
      kj::Promise<void> waitForDrain(WaitForDrainContext context) override {
        drainSeen = true;
        if (!ended) {
          auto pair = kj::newPromiseAndFulfiller<void>();
          drainFulfiller = kj::mv(pair.fulfiller);
          co_await kj::mv(pair.promise);
        }
        context.getResults().setRemainingMs(0);
        context.getResults().setAbandoned(true);
      }
      kj::Promise<void> waitForEnd(WaitForEndContext) override {
        endSeen = true;
        if (!ended) {
          auto pair = kj::newPromiseAndFulfiller<void>();
          endFulfiller = kj::mv(pair.fulfiller);
          co_await kj::mv(pair.promise);
        }
      }
      void endNow() {
        ended = true;
        KJ_IF_SOME(f, drainFulfiller) { f->fulfill(); drainFulfiller = kj::none; }
        KJ_IF_SOME(f, endFulfiller) { f->fulfill(); endFulfiller = kj::none; }
      }
      bool ended = false;
      bool drainSeen = false;
      bool endSeen = false;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> drainFulfiller;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> endFulfiller;
    };
    auto manualLease = kj::heap<ManualCallerLease>();
    auto* manualLeasePtr = manualLease.get();

    auto entered = kj::newPromiseAndFulfiller<void>();
    obs.prepareEntered = kj::mv(entered.fulfiller);
    obs.gatePrepare = true;

    auto req = sess->client().openInvocationRequest();
    auto inv = req.initInvocation();
    inv.setWorkerId("t/w"); inv.setVersionId("v1");
    inv.setContentHash(KEY1_SECRET.c_str()); inv.setDefinitionHash(KEY1_SECRET.c_str());
    inv.setTreeId("tree-gone"); inv.setOriginServerId("node-a");
    inv.setIngressRoot(true); inv.setIngressServerId("node-a"); inv.setAlreadyPlaced(true);
    inv.setRemainingMs(5000);
    inv.setCallerLease(kj::mv(manualLease));
    auto pin = inv.initVersionPins(1)[0];
    pin.setWorkerId("t/w"); pin.setVersionId("v1");
    pin.setContentHash(KEY1_SECRET.c_str()); pin.setDefinitionHash(KEY1_SECRET.c_str());
    auto pendingOpen = req.send();

    // Wait until preparePeerInvocation is suspended on CONTROL, then end the caller lease!
    timer.timeoutAfter(3 * kj::SECONDS, kj::mv(entered.promise)).wait(io.waitScope);
    manualLeasePtr->endNow();
    // Wait until the receiver loop's watchCallerLease RPCs have arrived and been answered.
    for (int i = 0; i < 60 && (!manualLeasePtr->drainSeen || !manualLeasePtr->endSeen); ++i) {
      timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
    }
    timer.afterDelay(30 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_IF_SOME(rel, obs.releasePrepare) { rel->fulfill(); obs.releasePrepare = kj::none; }

    auto openRes = timer.timeoutAfter(3 * kj::SECONDS, kj::mv(pendingOpen)).wait(io.waitScope);
    KJ_REQUIRE(openRes.getResult().isRejected(), "gone caller must be rejected before openGranted()");
    auto rej = openRes.getResult().getRejected();
    KJ_REQUIRE(std::string(rej.getCode().cStr()) == "LEASE_EXPIRED",
        rej.getCode().cStr(), rej.getReason().cStr());
    KJ_REQUIRE(rej.getStatus() == 410);
    KJ_REQUIRE(obs.cancelBeforeOpenCalls.load() == 1, "cancelBeforeOpen must settle the unsubmitted grant");
    KJ_REQUIRE(kernelState.opens.load() == 0, "Worker must NEVER start for a gone caller");
    obs.latestControlLease.reset();
  }

  // ---- Test 2b (Item #1 component test): CONTROL's watched lease stays open after
  //      dispatcher, PeerExecutionControl, and runtime NativeLeaseControl are ALL gone,
  //      and ends ONCE when the direct caller ends its lease! ----
  {
    coworkerd::DirectPeerAuthClient directAuth(openAuth, *headerTable);
    coworkerd::PeerSessionPool directPool(io.provider->getNetwork(), timer, *headerTable, directory,
        directAuth, sockets, coworkerd::PEER_PURPOSE_CALLS, 0);
    auto sess = directPool.getSession("node-b", recvPeerAddr, recvPeerAddr + "#1", 3000).wait(io.waitScope);

    class DrainThenEndLease final: public rpc::CallerLease::Server {
    public:
      kj::Promise<void> waitForDrain(WaitForDrainContext context) override {
        if (!draining && !ended) {
          auto pair = kj::newPromiseAndFulfiller<void>();
          drainFulfiller = kj::mv(pair.fulfiller);
          co_await kj::mv(pair.promise);
        }
        context.getResults().setRemainingMs(ended ? 0 : 30000);
        context.getResults().setAbandoned(false);
      }
      kj::Promise<void> waitForEnd(WaitForEndContext) override {
        if (!ended) {
          auto pair = kj::newPromiseAndFulfiller<void>();
          endFulfiller = kj::mv(pair.fulfiller);
          co_await kj::mv(pair.promise);
        }
      }
      void beginDrainNow() {
        draining = true;
        KJ_IF_SOME(f, drainFulfiller) { f->fulfill(); drainFulfiller = kj::none; }
      }
      void endNow() {
        ended = true;
        KJ_IF_SOME(f, drainFulfiller) { f->fulfill(); drainFulfiller = kj::none; }
        KJ_IF_SOME(f, endFulfiller) { f->fulfill(); endFulfiller = kj::none; }
      }
      bool draining = false, ended = false;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> drainFulfiller;
      kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> endFulfiller;
    };
    auto callerLease = kj::heap<DrainThenEndLease>();
    auto* callerLeasePtr = callerLease.get();
    const auto destructionsBefore = obs.controlDestructions.load();
    const auto drainBefore = obs.drainCalls.load();
    const auto endBefore = obs.endCalls.load();

    auto req = sess->client().openInvocationRequest();
    auto inv = req.initInvocation();
    inv.setWorkerId("t/w"); inv.setVersionId("v1");
    inv.setContentHash(KEY1_SECRET.c_str()); inv.setDefinitionHash(KEY1_SECRET.c_str());
    inv.setTreeId("tree-control-lease"); inv.setOriginServerId("node-a");
    inv.setIngressRoot(true); inv.setIngressServerId("node-a"); inv.setAlreadyPlaced(true);
    inv.setRemainingMs(5000);
    inv.setCallerLease(kj::mv(callerLease));
    auto pin = inv.initVersionPins(1)[0];
    pin.setWorkerId("t/w"); pin.setVersionId("v1");
    pin.setContentHash(KEY1_SECRET.c_str()); pin.setDefinitionHash(KEY1_SECRET.c_str());

    // Complete HTTP response and drop BOTH the HTTP service and the dispatcher.
    {
      auto opened = req.send().wait(io.waitScope);
      KJ_REQUIRE(opened.getResult().isAccepted());
      auto httpCall = opened.getResult().getAccepted().getHttpServiceRequest().send();
      auto svc = factory.capnpToKj(httpCall.getHttp()).attach(kj::mv(httpCall));
      kj::HttpHeaders h(*headerTable);
      class EmptyAsyncInput final: public kj::AsyncInputStream {
      public:
        kj::Promise<size_t> tryRead(void*, size_t, size_t) override { return size_t(0); }
        kj::Maybe<uint64_t> tryGetLength() override { return uint64_t(0); }
      } body;
      std::string outBody;
      class CaptureResp final: public kj::HttpService::Response {
      public:
        explicit CaptureResp(std::string& out): out(out) {}
        kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr,
            const kj::HttpHeaders&, kj::Maybe<uint64_t>) override {
          KJ_REQUIRE(status == 200);
          class Sink final: public kj::AsyncOutputStream {
          public:
            explicit Sink(std::string& out): out(out) {}
            kj::Promise<void> write(kj::ArrayPtr<const kj::byte> data) override {
              out.append(reinterpret_cast<const char*>(data.begin()), data.size());
              return kj::READY_NOW;
            }
            kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
              for (auto p : pieces) co_await write(p);
            }
            kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
          private:
            std::string& out;
          };
          return kj::heap<Sink>(out);
        }
        kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_UNIMPLEMENTED("unused"); }
      private:
        std::string& out;
      };
      CaptureResp resp(outBody);
      svc->request(kj::HttpMethod::GET, "http://example.test/waituntil", h, body, resp).wait(io.waitScope);
      KJ_REQUIRE(outBody == "waituntil");
    }

    // Caller enters normal drain; mock runtime releases its NativeLeaseControl capability.
    callerLeasePtr->beginDrainNow();
    kernelState.leaseCanceler.cancel("runtime finished without background work");
    for (int i = 0; i < 60 && (obs.drainCalls.load() == drainBefore ||
                               obs.controlDestructions.load() == destructionsBefore); ++i) {
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }
    KJ_REQUIRE(obs.drainCalls.load() == drainBefore + 1, "CONTROL lease must observe caller drain");
    KJ_REQUIRE(obs.controlDestructions.load() > destructionsBefore,
        "PeerExecutionControl must be freed once HTTP finishes without waiting for drain");
    // Give loop & CONTROL time to verify CONTROL's lease is NOT closed prematurely.
    timer.afterDelay(50 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(obs.latestControlLease != nullptr && !obs.latestControlLease->isClosed(),
        "CONTROL lease must stay open after dispatcher, control object, and runtime lease cap are gone");
    KJ_REQUIRE(!obs.latestControlLease->wasAbandoned(),
        "CONTROL lease must not be marked abandoned during normal drain");
    KJ_REQUIRE(obs.endCalls.load() == endBefore, "CONTROL lease must not end before caller ends");

    // Now end the upstream caller's lease -> CONTROL's lease ends ONCE!
    callerLeasePtr->endNow();
    for (int i = 0; i < 60 && obs.endCalls.load() == endBefore; ++i) {
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }
    timer.afterDelay(30 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(obs.latestControlLease->isClosed(), "CONTROL lease must close when caller ends");
    KJ_REQUIRE(obs.endCalls.load() == endBefore + 1,
        "CONTROL lease must end exactly once, at the caller's end");
    obs.latestControlLease.reset();
  }

  // ---- Test 2c (Item #3d): Receipt-time memory exhaustion counts once as peer refusal ----
  {
    coworkerd::DirectPeerAuthClient directAuth(openAuth, *headerTable);
    coworkerd::PeerSessionPool directPool(io.provider->getNetwork(), timer, *headerTable, directory,
        directAuth, sockets, coworkerd::PEER_PURPOSE_CALLS, 0);
    auto sess = directPool.getSession("node-b", recvPeerAddr, recvPeerAddr + "#1", 3000).wait(io.waitScope);
    const auto beforeRefusals = recvIngressOwner.peerIngressRefusals.load();
    uint64_t used = 0;
    for (auto v : memory->snapshot()) used += v;
    auto filler = std::make_unique<coworkerd::NativeExecutionByteCredit>(
        memory, coworkerd::NativeExecutionBytes::INGRESS, memory->limit - used);
    KJ_REQUIRE(filler->isAcquired());
    auto req = sess->client().openInvocationRequest();
    auto inv = req.initInvocation();
    inv.setWorkerId("t/w"); inv.setVersionId("v1");
    inv.setContentHash(KEY1_SECRET.c_str()); inv.setDefinitionHash(KEY1_SECRET.c_str());
    inv.setTreeId("tree-oom"); inv.setOriginServerId("node-a");
    inv.setIngressRoot(true); inv.setIngressServerId("node-a"); inv.setAlreadyPlaced(true);
    inv.setRemainingMs(5000);
    auto pin = inv.initVersionPins(1)[0];
    pin.setWorkerId("t/w"); pin.setVersionId("v1");
    pin.setContentHash(KEY1_SECRET.c_str()); pin.setDefinitionHash(KEY1_SECRET.c_str());
    auto res = req.send().wait(io.waitScope);
    filler.reset();
    KJ_REQUIRE(res.getResult().isRejected() &&
        std::string(res.getResult().getRejected().getCode().cStr()) == "OVERLOADED");
    for (int i = 0; i < 30 && recvIngressOwner.peerIngressRefusals.load() == beforeRefusals; ++i) {
      timer.afterDelay(20 * kj::MILLISECONDS).wait(io.waitScope);
    }
    KJ_REQUIRE(recvIngressOwner.peerIngressRefusals.load() == beforeRefusals + 1,
        "receipt-time peer memory refusal must be counted once");
  }

  // ---- Test 5 (Item #5): JS RPC session passthrough + first-call admission release ----
  {
    coworkerd::DirectPeerAuthClient directAuth(openAuth, *headerTable);
    coworkerd::PeerSessionPool directPool(io.provider->getNetwork(), timer, *headerTable, directory,
        directAuth, sockets, coworkerd::PEER_PURPOSE_CALLS, 0);
    auto sess = directPool.getSession("node-b", recvPeerAddr, recvPeerAddr + "#1", 3000).wait(io.waitScope);

    auto openJs = [&](bool failFirstCall) {
      kernelState.failNextJsFirstCall = failFirstCall;
      const auto finishBefore = obs.finishHttpCalls.load();
      auto req = sess->client().openInvocationRequest();
      auto inv = req.initInvocation();
      inv.setWorkerId("t/rpc"); inv.setVersionId("v1");
      inv.setContentHash(KEY1_SECRET.c_str()); inv.setDefinitionHash(KEY1_SECRET.c_str());
      inv.setTreeId("tree-rpc"); inv.setOriginServerId("node-a");
      inv.setIngressRoot(true); inv.setIngressServerId("node-a"); inv.setAlreadyPlaced(true);
      inv.setRemainingMs(5000);
      class KeepLease final: public rpc::CallerLease::Server {
        kj::Promise<void> waitForDrain(WaitForDrainContext) override { return kj::NEVER_DONE; }
        kj::Promise<void> waitForEnd(WaitForEndContext) override { return kj::NEVER_DONE; }
      };
      inv.setCallerLease(kj::heap<KeepLease>());
      auto pin = inv.initVersionPins(1)[0];
      pin.setWorkerId("t/rpc"); pin.setVersionId("v1");
      pin.setContentHash(KEY1_SECRET.c_str()); pin.setDefinitionHash(KEY1_SECRET.c_str());
      auto opened = req.send().wait(io.waitScope);
      KJ_REQUIRE(opened.getResult().isAccepted(),
          opened.getResult().isRejected() ? opened.getResult().getRejected().getReason().cStr() : "not accepted");
      auto js = opened.getResult().getAccepted().jsRpcSessionRequest().send().wait(io.waitScope);
      auto sessionCap = js.getSession();
      auto top = js.getTopLevel();

      // 1. Verify `session` capability is NOT resolved yet (passed through unchanged!).
      bool resolvedEarly = false;
      auto sessionResolved = sessionCap.whenResolved().then([&]() { resolvedEarly = true; }).eagerlyEvaluate(nullptr);
      timer.afterDelay(30 * kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(!resolvedEarly, "JS RPC session capability must remain unresolved until runtime resolves it");

      // 2. Hold the first call on topLevel: admission MUST STILL BE HELD while the
      //    first call is in flight, and MUST release as soon as it settles (both on
      //    success while child stub stays alive, and on failure)!
      auto entered = kj::newPromiseAndFulfiller<void>();
      kernelState.jsCallEntered = kj::mv(entered.fulfiller);
      kernelState.holdNextJsFirstCall = true;
      auto callReq = top.callRequest();
      callReq.setMethodName("bind");
      auto pendingCall = callReq.send();
      timer.timeoutAfter(3 * kj::SECONDS, kj::mv(entered.promise)).wait(io.waitScope);
      timer.afterDelay(30 * kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(obs.finishHttpCalls.load() == finishBefore,
          "JS RPC admission must remain held while the first top-level call is in flight");
      KJ_IF_SOME(rel, kernelState.releaseJsCall) { rel->fulfill(); kernelState.releaseJsCall = kj::none; }

      capnp::Capability::Client heldChildStub = nullptr;
      if (failFirstCall) {
        auto err = kj::runCatchingExceptions([&] { kj::mv(pendingCall).wait(io.waitScope); });
        KJ_REQUIRE(err != kj::none, "expected synthetic first-call failure");
      } else {
        auto callRes = kj::mv(pendingCall).wait(io.waitScope);
        heldChildStub = callRes.getCallPipeline();
      }
      for (int i = 0; i < 40 && obs.finishHttpCalls.load() == finishBefore; ++i) {
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_REQUIRE(obs.finishHttpCalls.load() == finishBefore + 1,
          "JS RPC admission must release as soon as first top-level call settles (even with live child stub)");

      // 3. Session stays unresolved until the mock runtime resolves it to null!
      KJ_REQUIRE(!resolvedEarly, "JS RPC session must still be open before runtime resolves it");
      {
        std::lock_guard lock(kernelState.mutex);
        kernelState.crossResolveJsSession->fulfill();
      }
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(sessionResolved)).wait(io.waitScope);
      KJ_REQUIRE(resolvedEarly, "JS RPC session must resolve once runtime resolves it");
      heldChildStub = nullptr;
      obs.latestControlLease.reset();
    };

    openJs(/*failFirstCall=*/false);
    openJs(/*failFirstCall=*/true);
    KJ_REQUIRE(kernelState.jsBindChecks.load() == 2,
        "receiver loop must rewrite both JS RPC top-level calls to coworkerd-bind getProperty");
  }

  // ---- Test 4a & 4b (Item #4): Full 2-loop sender -> receiver HTTP lease lifecycle ----
  {
    class LeaseDummyPolicy final: public coworkerd::IngressExecutionPolicy {
    public:
      kj::Promise<void> watchExit() override { return kj::NEVER_DONE; }
      kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure) override {
        co_return coworkerd::IngressFailureResolution{};
      }
      void responseDone(int64_t, uint64_t) override {}
      void lateFailure(coworkerd::IngressExecutionFailure, uint64_t) override {}
    };

    class SenderOwner final: public coworkerd::SelectedIngressOwner {
    public:
      explicit SenderOwner(std::string targetAddr): targetAddr(std::move(targetAddr)) {}
      bool usesNativeIngressPreparation() const override { return true; }
      void observeForwardingRefusals(uint64_t) override {}
      kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareSelectedWithTransport(
          std::shared_ptr<const coworkerd::SelectedIngressRequest>,
          coworkerd::IngressAttemptOpener& opener) override {
        coworkerd::RemotePeerAttempt a;
        a.targetServerId = "node-b";
        a.targetAddress = targetAddr;
        a.destinationEpoch = "1";
        a.memberIdentity = targetAddr + "#1";
        a.peerTimeoutMs = 3000;
        a.workerId = "t/w";
        a.versionId = "v1";
        a.contentHash = KEY1_SECRET;
        a.definitionHash = KEY1_SECRET;
        a.treeId = "tree-lease";
        a.expiresAtMonotonicMs = coworkerd::monotonicTimeMs() + 10000;
        a.originServerId = "node-a";
        a.ingressRoot = true;
        a.ingressServerId = "node-a";
        auto pins = std::make_shared<coworkerd::VersionPins>();
        pins->emplace("t/w", coworkerd::VersionPin{"t/w", "v1", KEY1_SECRET, KEY1_SECRET});
        a.pins = std::move(pins);
        auto res = co_await opener.openPeer(std::move(a), kj::heap<LeaseDummyPolicy>());
        KJ_REQUIRE(res.outcome == coworkerd::RemotePeerAttemptResult::Outcome::ACCEPTED);
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressOpened{});
      }
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
          kj::AsyncInputStream&, Response&) override { KJ_UNIMPLEMENTED("unused"); }
      kj::Promise<void> requestSelected(std::shared_ptr<const coworkerd::SelectedIngressRequest>,
          kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&, kj::AsyncInputStream&, Response&) override {
        KJ_UNIMPLEMENTED("unused");
      }
    private:
      std::string targetAddr;
    };

    SenderOwner senderOwner(recvPeerAddr);
    auto senderPeerMailbox = std::make_shared<coworkerd::PeerInvocationMailbox>();
    auto senderInbound = std::make_shared<coworkerd::PeerInboundSessionBudget>(4);
    auto senderRouter = std::make_shared<coworkerd::PeerPurposeRouter>();
    auto senderLegacyHooks = std::make_shared<MockPeerServer::Hooks>();
    coworkerd::ForwardingPeerConfig senderCfg;
    senderCfg.memberDirectory = &directory;
    senderCfg.peerAuth = &openAuth;
    senderCfg.inboundBudget = senderInbound;
    senderCfg.purposeRouter = senderRouter;
    senderCfg.peerInvocationMailbox = senderPeerMailbox;
    senderCfg.advertisedCapabilities = 0;
    senderCfg.createPeerControl = [&]() {
      return rpc::PeerControl::Client(kj::heap<TestPeerControl>(
          openAuth, factory, *headerTable, senderLegacyHooks, senderPeerMailbox));
    };
    coworkerd::ForwardingLoops sender(*io.lowLevelProvider, senderOwner, factory, routing,
        std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0", "127.0.0.1:0"),
        2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, nullptr,
        std::vector<std::string>{}, std::move(senderCfg));
    const auto senderIngressAddr = "127.0.0.1:" + std::to_string(sender.port());
    auto netAddr = io.provider->getNetwork().parseAddress(senderIngressAddr.c_str()).wait(io.waitScope);

    // Let prior Test 5 leases finish closing after directPool teardown so
    // obs counters are completely quiet before measuring Test 4a & 4b.
    for (int i = 0; i < 40 && obs.endCalls.load() < 2; ++i) {
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }

    // 4a: Complete HTTP response while waitUntil stays open -> receiver mirrors
    //     clean drain (NOT abandoned!), admission slot returns immediately.
    {
      const auto finishBefore = obs.finishHttpCalls.load();
      const auto drainBefore = obs.drainCalls.load();
      const auto abandonedBefore = obs.abandonedDrainCalls.load();
      const auto endBefore = obs.endCalls.load();
      auto client = kj::newHttpClient(timer, *headerTable, *netAddr);
      kj::HttpHeaders h(*headerTable);
      h.setPtr(kj::HttpHeaderId::HOST, "example.test");
      auto resp = client->request(kj::HttpMethod::GET, "/waituntil", h).response.wait(io.waitScope);
      KJ_REQUIRE(resp.statusCode == 200);
      KJ_REQUIRE(resp.body->readAllText(4096).wait(io.waitScope) == "waituntil");
      const auto inv4 = kernelState.latestInvId();

      for (int i = 0; i < 40 && (obs.finishHttpCalls.load() == finishBefore ||
                                 obs.drainCalls.load() == drainBefore); ++i) {
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      timer.afterDelay(30 * kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(obs.finishHttpCalls.load() == finishBefore + 1, "HTTP admission must return on completion");
      KJ_REQUIRE(obs.drainCalls.load() == drainBefore + 1,
          "receiver must receive caller drain notice after complete response");
      KJ_REQUIRE(obs.abandonedDrainCalls.load() == abandonedBefore,
          "complete response must NOT mark receiver lease abandoned while waitUntil runs");
      KJ_REQUIRE(obs.endCalls.load() == endBefore && !kernelState.isEnded(inv4),
          "complete response must keep receiver lease draining (not ended) during waitUntil");
    }

    // 4b: Client disconnects in the middle of an upload -> sender abandons exported
    //     CallerLease and receiver observes abandoned drain + upload cancellation!
    {
      kernelState.uploadStarted = false;
      kernelState.uploadBodyCanceled = false;
      const auto finishBefore = obs.finishHttpCalls.load();
      const auto abandonedBefore = obs.abandonedDrainCalls.load();

      auto rawConn = netAddr->connect().wait(io.waitScope);
      const std::string partialPost =
          "POST /upload-drop HTTP/1.1\r\n"
          "Host: example.test\r\n"
          "Content-Length: 65536\r\n"
          "\r\n"
          "partial-chunk";
      rawConn->write(kj::arrayPtr(partialPost.data(), partialPost.size()).asBytes()).wait(io.waitScope);
      for (int i = 0; i < 60 && !kernelState.uploadStarted.load(); ++i) {
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_REQUIRE(kernelState.uploadStarted.load(), "upload must reach receiver Worker before client disconnects");

      // Abruptly disconnect client mid-upload!
      rawConn = nullptr;
      for (int i = 0; i < 80 && (obs.abandonedDrainCalls.load() == abandonedBefore ||
                                 obs.finishHttpCalls.load() == finishBefore ||
                                 !kernelState.uploadBodyCanceled.load()); ++i) {
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      KJ_REQUIRE(obs.abandonedDrainCalls.load() == abandonedBefore + 1,
          "mid-upload client disconnect must abandon sender CallerLease and notify receiver");
      KJ_REQUIRE(obs.finishHttpCalls.load() == finishBefore + 1,
          "mid-upload disconnect must release receiver HTTP admission slot");
      KJ_REQUIRE(kernelState.uploadBodyCanceled.load(),
          "mid-upload disconnect must cancel receiver request body stream");
    }
  }

  // The initial state crosses the receiving loop and its owned CONTROL mailbox
  // before either can receive a drain notice from the origin.
  {
    class EndOnlyLease final: public rpc::CallerLease::Server {
    public:
      explicit EndOnlyLease(kj::Promise<void> end): end(kj::mv(end)) {}
      kj::Promise<void> waitForDrain(WaitForDrainContext) override { return kj::NEVER_DONE; }
      kj::Promise<void> waitForEnd(WaitForEndContext) override { return kj::mv(end); }
    private:
      kj::Promise<void> end;
    };
    coworkerd::DirectPeerAuthClient directAuth(openAuth, *headerTable);
    coworkerd::PeerSessionPool directPool(io.provider->getNetwork(), timer, *headerTable, directory,
        directAuth, sockets, coworkerd::PEER_PURPOSE_CALLS, 0);
    auto sess = directPool.getSession("node-b", recvPeerAddr, recvPeerAddr + "#1", 3000).wait(io.waitScope);
    auto ended = kj::newPromiseAndFulfiller<void>();
    auto entered = kj::newPromiseAndFulfiller<void>();
    obs.prepareEntered = kj::mv(entered.fulfiller);
    obs.gatePrepare = true;
    const auto opensBefore = kernelState.opens.load();
    auto req = sess->client().openInvocationRequest();
    auto inv = req.initInvocation();
    inv.setWorkerId("t/w"); inv.setVersionId("v1");
    inv.setContentHash(KEY1_SECRET.c_str()); inv.setDefinitionHash(KEY1_SECRET.c_str());
    inv.setTreeId("tree-already-abandoned"); inv.setOriginServerId("node-a");
    inv.setIngressRoot(false); inv.setIngressServerId("node-a"); inv.setAlreadyPlaced(true);
    inv.setRemainingMs(5000);
    inv.setCallerLease(kj::heap<EndOnlyLease>(kj::mv(ended.promise)));
    auto origin = std::make_shared<coworkerd::RequestLease>(timer);
    origin->abandon(5 * kj::SECONDS);
    coworkerd::writeCallerLeaseState(timer, coworkerd::snapshotCallerLease(timer, *origin),
        inv.initCallerLeaseState());
    auto pin = inv.initVersionPins(1)[0];
    pin.setWorkerId("t/w"); pin.setVersionId("v1");
    pin.setContentHash(KEY1_SECRET.c_str()); pin.setDefinitionHash(KEY1_SECRET.c_str());
    auto opening = req.send();
    timer.timeoutAfter(3 * kj::SECONDS, kj::mv(entered.promise)).wait(io.waitScope);
    KJ_REQUIRE(obs.initialControlAbandoned,
        "CONTROL must see initial abandonment synchronously before its first wait");
    auto pending = obs.latestControlLease->whenPendingCallInterrupted();
    timer.afterDelay(50 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(!pending.poll(io.waitScope) && obs.latestControlLease->remainingMs() < 5000,
        "CONTROL keeps a new pending call and charges time spent in its handoff");
    KJ_IF_SOME(release, obs.releasePrepare) { release->fulfill(); obs.releasePrepare = kj::none; }
    auto opened = timer.timeoutAfter(3 * kj::SECONDS, kj::mv(opening)).wait(io.waitScope);
    KJ_REQUIRE(opened.getResult().isAccepted() && kernelState.opens.load() == opensBefore + 1,
        "a new remote call during abandonment reaches native execution");
    ended.fulfiller->fulfill();
    timer.timeoutAfter(3 * kj::SECONDS, obs.latestControlLease->whenClosed()).wait(io.waitScope);
    KJ_REQUIRE(pending.poll(io.waitScope), "the origin's end still reaches CONTROL through the loop");
    obs.latestControlLease.reset();
  }

  std::cout << "[pass] lease-and-rpc" << std::endl;
}

void testPublishedPeerMetrics() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headerTable = builder.build();

  coworkerd::PeerAuth openAuth({}, "node-a", timer);
  coworkerd::MemberDirectoryPublication directory;
  auto sockets = std::make_shared<coworkerd::InvocationSocketBudget>(1024, 32);

  class EchoHttpService final: public kj::HttpService {
  public:
    explicit EchoHttpService(const kj::HttpHeaderTable& t): t(t) {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      kj::HttpHeaders out(t);
      auto stream = response.send(200, "OK", out, 2);
      co_await stream->write(kj::StringPtr("ok").asBytes());
    }
  private:
    const kj::HttpHeaderTable& t;
  };

  class EchoDispatcher final: public rpc::EventDispatcher::Server {
  public:
    EchoDispatcher(capnp::HttpOverCapnpFactory& f, const kj::HttpHeaderTable& t): f(f), t(t) {}
    kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
      context.initResults().setHttp(f.kjToCapnp(kj::heap<EchoHttpService>(t)));
      return kj::READY_NOW;
    }
    kj::Promise<void> jsRpcSession(JsRpcSessionContext) override { KJ_UNIMPLEMENTED("unused"); }
  private:
    capnp::HttpOverCapnpFactory& f;
    const kj::HttpHeaderTable& t;
  };

  class ControllablePeerService final: public kj::HttpService {
  public:
    ControllablePeerService(capnp::HttpOverCapnpFactory& f, const kj::HttpHeaderTable& t, bool dropOnOpen)
        : f(f), t(t), dropOnOpen(dropOnOpen) {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& r) override { return r.sendError(404, "CONNECT", t); }
    kj::Promise<void> connect(kj::StringPtr, const kj::HttpHeaders&, kj::AsyncIoStream& conn,
        ConnectResponse& resp, kj::HttpConnectSettings) override {
      if (holdConnect.exchange(false)) {
        auto pair = kj::newPromiseAndFulfiller<void>();
        releaseConnect = kj::mv(pair.fulfiller);
        KJ_IF_SOME(entered, connectEntered) {
          entered->fulfill();
          connectEntered = kj::none;
        }
        co_await kj::mv(pair.promise);
      }
      kj::HttpHeaders out(t);
      out.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
      resp.accept(200, "OK", out);
      auto dropSignal = kj::newPromiseAndFulfiller<void>();
      activeDrops.push_back(kj::mv(dropSignal.fulfiller));
      auto* dropPtr = activeDrops.back().get();
      class Peer final: public rpc::PeerServer::Server {
      public:
        Peer(capnp::HttpOverCapnpFactory& f, const kj::HttpHeaderTable& t, bool dropOnOpen,
            kj::PromiseFulfiller<void>* trigger)
            : f(f), t(t), dropOnOpen(dropOnOpen), trigger(trigger) {}
        kj::Promise<void> keepAlive(KeepAliveContext) override { return kj::READY_NOW; }
        kj::Promise<void> openDurableLog(OpenDurableLogContext) override { KJ_UNIMPLEMENTED("unused"); }
        kj::Promise<void> fetchDurableTail(FetchDurableTailContext) override { KJ_UNIMPLEMENTED("unused"); }
        kj::Promise<void> openObjectInvocation(OpenObjectInvocationContext) override { KJ_UNIMPLEMENTED("unused"); }
        kj::Promise<void> openInvocation(OpenInvocationContext context) override {
          if (dropOnOpen) {
            if (trigger->isWaiting()) trigger->fulfill();
            return kj::NEVER_DONE;
          }
          context.initResults().initResult().setAccepted(kj::heap<EchoDispatcher>(f, t));
          return kj::READY_NOW;
        }
      private:
        capnp::HttpOverCapnpFactory& f;
        const kj::HttpHeaderTable& t;
        bool dropOnOpen;
        kj::PromiseFulfiller<void>* trigger;
      };
      coworkerd::CoarseTwoPartyServer rpcServer(rpc::PeerServer::Client(
          kj::heap<Peer>(f, t, dropOnOpen, dropPtr)));
      co_await rpcServer.accept(conn).exclusiveJoin(kj::mv(dropSignal.promise));
    }

    void dropAllActive() {
      for (auto& fulfiller : activeDrops) {
        if (fulfiller->isWaiting()) fulfiller->fulfill();
      }
      activeDrops.clear();
    }

    std::atomic<bool> holdConnect{false};
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> connectEntered;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> releaseConnect;
  private:
    capnp::HttpOverCapnpFactory& f;
    const kj::HttpHeaderTable& t;
    bool dropOnOpen;
    std::vector<kj::Own<kj::PromiseFulfiller<void>>> activeDrops;
  };

  ControllablePeerService goodPeer(factory, *headerTable, false);
  ControllablePeerService dropPeer(factory, *headerTable, true);
  kj::HttpServer goodServer(timer, *headerTable, goodPeer);
  kj::HttpServer dropServer(timer, *headerTable, dropPeer);
  auto goodListener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
  auto dropListener = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
  const auto goodAddr = "127.0.0.1:" + std::to_string(goodListener->getPort());
  const auto dropAddr = "127.0.0.1:" + std::to_string(dropListener->getPort());
  auto servingGood = goodServer.listenHttp(*goodListener).eagerlyEvaluate(nullptr);
  auto servingDrop = dropServer.listenHttp(*dropListener).eagerlyEvaluate(nullptr);

  uint16_t deadPort = 0;
  {
    auto tmp = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope)->listen();
    deadPort = tmp->getPort();
  }
  const auto deadAddr = "127.0.0.1:" + std::to_string(deadPort);

  coworkerd::MemberDirectoryView dir;
  dir.members["node-good"] = {"node-good", goodAddr, "1"};
  dir.members["node-drop"] = {"node-drop", dropAddr, "1"};
  dir.members["node-dead"] = {"node-dead", deadAddr, "1"};
  directory.publish(dir);

  // 1. Direct PeerSessionPool::MetricsPublication tracks in-flight dials,
  //    connections, idle disconnects, failed dials, directory fencing and teardown.
  {
    coworkerd::DirectPeerAuthClient authClient(openAuth, *headerTable);
    auto published = std::make_shared<coworkerd::PeerSessionPool::MetricsPublication>();
    KJ_REQUIRE(published->snapshot() == nullptr, "unused publication starts empty");
    {
      coworkerd::PeerSessionPool pool(io.provider->getNetwork(), timer, *headerTable, directory,
          authClient, sockets, coworkerd::PEER_PURPOSE_CALLS, 0, 4, published);

      // Hold the first CONNECT so connecting=true is observable before it completes.
      auto entered = kj::newPromiseAndFulfiller<void>();
      goodPeer.connectEntered = kj::mv(entered.fulfiller);
      goodPeer.holdConnect.store(true);
      auto dialing = pool.getSession("node-good", goodAddr, goodAddr + "#1", 3000);
      entered.promise.wait(io.waitScope);
      {
        auto snap = published->snapshot();
        KJ_REQUIRE(snap != nullptr && snap->count("node-good") == 1);
        const auto& m = snap->at("node-good");
        KJ_REQUIRE(!m.connected && m.connecting && m.connectAttempts == 1 &&
            m.successfulConnections == 0 && m.disconnects == 0,
            "in-flight dial must publish connecting=true and connectAttempts=1");
      }
      KJ_ASSERT_NONNULL(goodPeer.releaseConnect)->fulfill();
      goodPeer.releaseConnect = kj::none;
      auto session = dialing.wait(io.waitScope);
      KJ_REQUIRE(!session->isDisconnected());
      {
        auto snap = published->snapshot();
        const auto& m = snap->at("node-good");
        KJ_REQUIRE(m.connected && !m.connecting && m.connectAttempts == 1 &&
            m.successfulConnections == 1 && m.disconnects == 0,
            "completed connect must publish connected=true and successfulConnections=1");
      }

      // Drop the idle session on the server side without making another call.
      goodPeer.dropAllActive();
      for (int i = 0; i < 60; ++i) {
        auto snap = published->snapshot();
        if (snap != nullptr && !snap->at("node-good").connected && snap->at("node-good").disconnects == 1) break;
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      {
        auto snap = published->snapshot();
        const auto& m = snap->at("node-good");
        KJ_REQUIRE(!m.connected && !m.connecting && m.disconnects == 1,
            "idle server disconnect must publish connected=false and disconnects=1");
      }

      // Reconnect, then fence the peer via MemberDirectoryPublication (watchDirectory -> reconcileDirectory).
      session = pool.getSession("node-good", goodAddr, goodAddr + "#1", 3000).wait(io.waitScope);
      {
        auto snap = published->snapshot();
        const auto& m = snap->at("node-good");
        KJ_REQUIRE(m.connected && m.connectAttempts == 2 && m.successfulConnections == 2 && m.disconnects == 1);
      }
      coworkerd::MemberDirectoryView rotated = dir;
      rotated.members["node-good"].epoch = "2";
      directory.publish(rotated);
      for (int i = 0; i < 60; ++i) {
        auto snap = published->snapshot();
        if (snap != nullptr && !snap->at("node-good").connected) break;
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      {
        auto snap = published->snapshot();
        const auto& m = snap->at("node-good");
        KJ_REQUIRE(!m.connected && !m.connecting && m.connectAttempts == 2 &&
            m.successfulConnections == 2 && m.disconnects == 1,
            "directory rotation must clear connected without waiting for a new call");
      }

      // A failed dial increments connectAttempts and clears connecting on failure.
      auto failed = pool.getSession("node-dead", deadAddr, deadAddr + "#1", 1000)
          .then([](kj::Rc<coworkerd::PeerSession>) { return false; },
                [](kj::Exception&&) { return true; }).wait(io.waitScope);
      KJ_REQUIRE(failed, "dead peer dial must fail");
      {
        auto snap = published->snapshot();
        KJ_REQUIRE(snap != nullptr && snap->count("node-dead") == 1);
        const auto& m = snap->at("node-dead");
        KJ_REQUIRE(!m.connected && !m.connecting && m.connectAttempts == 1 &&
            m.successfulConnections == 0 && m.disconnects == 0,
            "failed dial must leave connectAttempts=1 and connecting=false");
      }

      // Re-establish on epoch 2 and verify pool destructor clears connected while retaining counts.
      session = pool.getSession("node-good", goodAddr, goodAddr + "#2", 3000).wait(io.waitScope);
      KJ_REQUIRE(published->snapshot()->at("node-good").connected);
    }
    {
      auto snap = published->snapshot();
      const auto& m = snap->at("node-good");
      KJ_REQUIRE(!m.connected && !m.connecting && m.connectAttempts == 3 && m.successfulConnections == 3,
          "pool teardown must clear connected while preserving cumulative counters");
    }
  }

  // Restore epoch 1 for the multi-pool aggregation and ForwardingLoops tests below.
  directory.publish(dir);
  goodPeer.dropAllActive();

  // 1b. Two independent PeerSessionPools aggregate cleanly per peer (connected + connecting + counters).
  {
    coworkerd::DirectPeerAuthClient authClient(openAuth, *headerTable);
    auto pub1 = std::make_shared<coworkerd::PeerSessionPool::MetricsPublication>();
    auto pub2 = std::make_shared<coworkerd::PeerSessionPool::MetricsPublication>();
    coworkerd::PeerSessionPool pool1(io.provider->getNetwork(), timer, *headerTable, directory,
        authClient, sockets, coworkerd::PEER_PURPOSE_CALLS, 0, 4, pub1);
    coworkerd::PeerSessionPool pool2(io.provider->getNetwork(), timer, *headerTable, directory,
        authClient, sockets, coworkerd::PEER_PURPOSE_CALLS, 0, 4, pub2);

    auto s1 = pool1.getSession("node-good", goodAddr, goodAddr + "#1", 3000).wait(io.waitScope);
    auto s2 = pool2.getSession("node-good", goodAddr, goodAddr + "#1", 3000).wait(io.waitScope);
    auto totals = coworkerd::PeerSessionPool::aggregateMetrics({pub1, pub2});
    const auto& both = totals.at("node-good");
    KJ_REQUIRE(both.connected == 2 && both.connecting == 0 && both.connectAttempts == 2 &&
        both.successfulConnections == 2 && both.disconnects == 0,
        "two connected pools must aggregate to connected=2, successfulConnections=2");

    // Mark pool1 disconnected, verify immediate publication before any redial,
    // then start a held redial on pool1 while pool2 stays connected.
    pool1.markDisconnected("node-good", s1);
    {
      auto afterDrop = coworkerd::PeerSessionPool::aggregateMetrics({pub1, pub2});
      const auto& d = afterDrop.at("node-good");
      KJ_REQUIRE(d.connected == 1 && d.connecting == 0 && d.connectAttempts == 2 &&
          d.successfulConnections == 2 && d.disconnects == 1,
          "markDisconnected must immediately publish connected=1 and disconnects=1 before redial");
    }
    auto entered = kj::newPromiseAndFulfiller<void>();
    goodPeer.connectEntered = kj::mv(entered.fulfiller);
    goodPeer.holdConnect.store(true);
    auto redial = pool1.getSession("node-good", goodAddr, goodAddr + "#1", 3000);
    entered.promise.wait(io.waitScope);

    auto mixed = coworkerd::PeerSessionPool::aggregateMetrics({pub1, pub2});
    const auto& m = mixed.at("node-good");
    KJ_REQUIRE(m.connected == 1 && m.connecting == 1 && m.connectAttempts == 3 &&
        m.successfulConnections == 2 && m.disconnects == 1,
        "one connected pool plus one redialing pool must aggregate to connected=1, connecting=1, attempts=3, disconnects=1");
    const auto expectedJson =
        "{\"node-good\":{\"connected\":1,\"connecting\":1,\"connectAttempts\":3,"
        "\"successfulConnections\":2,\"disconnects\":1}}";
    KJ_REQUIRE(coworkerd::PeerSessionPool::aggregatedMetricsJson(mixed) == expectedJson,
        "unexpected aggregated peer JSON", coworkerd::PeerSessionPool::aggregatedMetricsJson(mixed).c_str());

    KJ_ASSERT_NONNULL(goodPeer.releaseConnect)->fulfill();
    goodPeer.releaseConnect = kj::none;
    s1 = redial.wait(io.waitScope);
    (void)s2;
    goodPeer.dropAllActive();
  }

  // 2. ForwardingLoops publishes per-peer totals across loops without blocking any loop.
  {
    auto memory = std::make_shared<coworkerd::NativeExecutionByteBudget>(64u << 20);
    auto inboundBudget = std::make_shared<coworkerd::PeerInboundSessionBudget>(8);
    auto purposeRouter = std::make_shared<coworkerd::PeerPurposeRouter>();
    auto peerMailbox = std::make_shared<coworkerd::PeerInvocationMailbox>();
    auto legacyHooks = std::make_shared<MockPeerServer::Hooks>();

    class DummyPolicy final: public coworkerd::IngressExecutionPolicy {
    public:
      kj::Promise<void> watchExit() override { return kj::NEVER_DONE; }
      kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure) override {
        co_return coworkerd::IngressFailureResolution{};
      }
      void responseDone(int64_t, uint64_t) override {}
      void lateFailure(coworkerd::IngressExecutionFailure, uint64_t) override {}
    };

    class MetricsForwardOwner final: public coworkerd::SelectedIngressOwner {
    public:
      MetricsForwardOwner(const kj::HttpHeaderTable& t, std::string goodAddr, std::string dropAddr)
          : t(t), goodAddr(std::move(goodAddr)), dropAddr(std::move(dropAddr)) {}
      bool usesNativeIngressPreparation() const override { return true; }
      void observeForwardingRefusals(uint64_t) override {}
      kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareSelectedWithTransport(
          std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
          coworkerd::IngressAttemptOpener& opener) override {
        const bool toDrop = selected->path == "/drop";
        coworkerd::RemotePeerAttempt a;
        a.targetServerId = toDrop ? "node-drop" : "node-good";
        a.targetAddress = toDrop ? dropAddr : goodAddr;
        a.destinationEpoch = "1";
        a.memberIdentity = a.targetAddress + "#1";
        a.peerTimeoutMs = 3000;
        a.workerId = "t/w";
        a.versionId = "v1";
        a.contentHash = KEY1_SECRET;
        a.definitionHash = KEY1_SECRET;
        a.treeId = "tree-metrics";
        a.expiresAtMonotonicMs = coworkerd::monotonicTimeMs() + 10000;
        a.originServerId = "node-a";
        a.ingressRoot = true;
        a.ingressServerId = "node-a";
        auto pins = std::make_shared<coworkerd::VersionPins>();
        pins->emplace("t/w", coworkerd::VersionPin{"t/w", "v1", KEY1_SECRET, KEY1_SECRET});
        a.pins = std::move(pins);
        auto r = co_await opener.openPeer(std::move(a), kj::heap<DummyPolicy>());
        if (r.outcome == coworkerd::RemotePeerAttemptResult::Outcome::ACCEPTED) {
          co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressOpened{});
        }
        class ErrService final: public kj::HttpService {
        public:
          explicit ErrService(const kj::HttpHeaderTable& t): t(t) {}
          kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
              kj::AsyncInputStream&, Response& response) override {
            kj::HttpHeaders out(t);
            auto stream = response.send(503, "Service Unavailable", out, 4);
            co_await stream->write(kj::StringPtr("drop").asBytes());
          }
        private:
          const kj::HttpHeaderTable& t;
        };
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressHttp{kj::heap<ErrService>(t)});
      }
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
          kj::AsyncInputStream&, Response& r) override {
        return r.sendError(500, "unexpected compatibility", t);
      }
      kj::Promise<void> requestSelected(std::shared_ptr<const coworkerd::SelectedIngressRequest>,
          kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
          kj::AsyncInputStream& body, Response& response) override {
        return request(method, url, headers, body, response);
      }
    private:
      const kj::HttpHeaderTable& t;
      std::string goodAddr, dropAddr;
    };

    coworkerd::IngressRoutingPublication routing;
    routing.publish(coworkerd::IngressRoutingView(coworkerd::DeploymentState::fromInput({}, 1, 1), nullptr));
    MetricsForwardOwner owner(*headerTable, goodAddr, dropAddr);
    coworkerd::ForwardingPeerConfig peerConfig;
    peerConfig.memberDirectory = &directory;
    peerConfig.peerAuth = &openAuth;
    peerConfig.inboundBudget = inboundBudget;
    peerConfig.purposeRouter = purposeRouter;
    peerConfig.peerInvocationMailbox = peerMailbox;
    peerConfig.advertisedCapabilities = 0;
    peerConfig.createPeerControl = [&]() {
      return rpc::PeerControl::Client(kj::heap<TestPeerControl>(
          openAuth, factory, *headerTable, legacyHooks, peerMailbox));
    };

    coworkerd::ForwardingLoops loops(*io.lowLevelProvider, owner, factory, routing,
        std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0", "127.0.0.1:0"),
        2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, nullptr,
        std::vector<std::string>{}, std::move(peerConfig));
    KJ_REQUIRE(loops.peerConnectionMetrics().empty() && loops.peerConnectionsJson() == "{}",
        "fresh forwarding loops must publish empty peer connections");

    const auto ingressAddr = "127.0.0.1:" + std::to_string(loops.port());
    auto addr = io.provider->getNetwork().parseAddress(ingressAddr.c_str()).wait(io.waitScope);
    auto client = kj::newHttpClient(timer, *headerTable, *addr);

    // Hold CONNECT to node-good so the forwarding loop publishes connecting=1 while dialing.
    auto entered = kj::newPromiseAndFulfiller<void>();
    goodPeer.connectEntered = kj::mv(entered.fulfiller);
    goodPeer.holdConnect.store(true);
    kj::HttpHeaders h(*headerTable);
    h.setPtr(kj::HttpHeaderId::HOST, "example.test");
    auto pending = client->request(kj::HttpMethod::GET, "/good", h).response;
    entered.promise.wait(io.waitScope);
    for (int i = 0; i < 60; ++i) {
      auto metrics = loops.peerConnectionMetrics();
      if (metrics.count("node-good") && metrics.at("node-good").connecting == 1) break;
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }
    {
      auto metrics = loops.peerConnectionMetrics();
      KJ_REQUIRE(metrics.count("node-good") == 1);
      const auto& m = metrics.at("node-good");
      KJ_REQUIRE(m.connected == 0 && m.connecting == 1 && m.connectAttempts == 1 &&
          m.successfulConnections == 0 && m.disconnects == 0,
          "forwarding loop must publish connecting=1 while dialing peer");
    }
    KJ_ASSERT_NONNULL(goodPeer.releaseConnect)->fulfill();
    goodPeer.releaseConnect = kj::none;
    auto resp = pending.wait(io.waitScope);
    KJ_REQUIRE(resp.statusCode == 200 && resp.body->readAllText(4096).wait(io.waitScope) == "ok");
    {
      auto metrics = loops.peerConnectionMetrics();
      const auto& m = metrics.at("node-good");
      KJ_REQUIRE(m.connected == 1 && m.connecting == 0 && m.connectAttempts == 1 &&
          m.successfulConnections == 1 && m.disconnects == 0);
      const auto expectedJson =
          "{\"node-good\":{\"connected\":1,\"connecting\":0,\"connectAttempts\":1,"
          "\"successfulConnections\":1,\"disconnects\":0}}";
      KJ_REQUIRE(loops.peerConnectionsJson() == expectedJson,
          "unexpected forwarding peerConnectionsJson", loops.peerConnectionsJson().c_str());
    }

    // Forward to node-drop -> connects then drops post-send -> disconnects=1, connected=0.
    {
      auto dropResp = client->request(kj::HttpMethod::GET, "/drop", h).response.wait(io.waitScope);
      KJ_REQUIRE(dropResp.statusCode == 503 && dropResp.body->readAllText(4096).wait(io.waitScope) == "drop");
      for (int i = 0; i < 60; ++i) {
        auto metrics = loops.peerConnectionMetrics();
        if (metrics.count("node-drop") && !metrics.at("node-drop").connected && metrics.at("node-drop").disconnects >= 1) break;
        timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
      }
      auto metrics = loops.peerConnectionMetrics();
      const auto& d = metrics.at("node-drop");
      KJ_REQUIRE(d.connected == 0 && d.connecting == 0 && d.connectAttempts == 1 &&
          d.successfulConnections == 1 && d.disconnects == 1);
    }

    // Drop node-good's idle session -> forwarding loop updates its published snapshot asynchronously.
    goodPeer.dropAllActive();
    for (int i = 0; i < 60; ++i) {
      auto metrics = loops.peerConnectionMetrics();
      if (metrics.at("node-good").connected == 0 && metrics.at("node-good").disconnects == 1) break;
      timer.afterDelay(10 * kj::MILLISECONDS).wait(io.waitScope);
    }
    {
      auto metrics = loops.peerConnectionMetrics();
      const auto& g = metrics.at("node-good");
      KJ_REQUIRE(g.connected == 0 && g.connecting == 0 && g.disconnects == 1,
          "idle disconnect on forwarding loop must update published metrics");
    }
  }

  std::cout << "[pass] published-peer-metrics" << std::endl;
}

}  // namespace

int main(int argc, char** argv) {
  const std::string which = argc > 1 ? argv[1] : "all";
  if (which == "all" || which == "nonce-replay") testNonceReplay();
  if (which == "all" || which == "key-retirement") testKeyRetirement();
  if (which == "all" || which == "peer-replacement") testPeerReplacement();
  if (which == "all" || which == "loss-and-avoidance") testLossAndAvoidance();
  if (which == "all" || which == "purpose-and-budget") testPurposeAndBudget();
  if (which == "all" || which == "ingress-peer-forward") testIngressPeerForward();
  if (which == "all" || which == "lease-and-rpc") testLeaseAndJsRpc();
  if (which == "all" || which == "binding-peer-attempt-races") testBindingPeerAttemptRaces();
  if (which == "all" || which == "peer-object-dispatch-races") testLeaseAndJsRpc(true);
  if (which == "all" || which == "published-peer-metrics") testPublishedPeerMetrics();
  if (which != "all" && which != "nonce-replay" && which != "key-retirement" &&
      which != "peer-replacement" && which != "loss-and-avoidance" &&
      which != "purpose-and-budget" && which != "ingress-peer-forward" &&
      which != "lease-and-rpc" && which != "binding-peer-attempt-races" &&
      which != "peer-object-dispatch-races" && which != "published-peer-metrics") {
    KJ_FAIL_REQUIRE("unknown peer-sessions test case", which.c_str());
  }
  return 0;
}
