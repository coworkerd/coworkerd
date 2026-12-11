#include "forwarding-loop.h"
#include "member-directory.h"
#include "peer-auth.h"
#include "peer-avoidance.h"
#include "peer-execution.h"
#include "peer-liveness.h"
#include "peer-purpose-router.h"
#include "peer-session-budget.h"
#include "peer-session-pool.h"
#include "rpc-clock.h"
#include "support.h"
#include "coworkerd.capnp.h"

#include <capnp/compat/http-over-capnp.h>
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
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
          kj::AsyncInputStream&, Response& response) override {
        kj::HttpHeaders out(table);
        auto stream = response.send(200, "OK", out, 4);
        co_await stream->write(kj::StringPtr("mgmt").asBytes());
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
    ++legacyHooks->invocationOpens;
    auto results = context.getResults();
    results.setOutcome(rpc::PeerControl::PeerPreparationOutcome::FALLBACK);
    results.setFallback(kj::heap<DummyEventDispatcher>(factory, headerTable, "prepared-fallback"));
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
  peerConfig.peerListenAddress = "127.0.0.1:0";
  peerConfig.peerHeaderTable = headerTable.get();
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
      "127.0.0.1:0", 2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, std::move(peerConfig));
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
  peerConfig.peerListenAddress = "127.0.0.1:0";
  peerConfig.peerHeaderTable = headerTable.get();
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
      "127.0.0.1:0", 2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, std::move(peerConfig));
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

  // Rotate sender's signing key to k1 (also add k1 back on receiver so k1 is accepted).
  keyFile.writeKeys({{"k1", KEY1_SECRET}, {"k2", KEY2_SECRET}});
  KJ_REQUIRE(receiverAuth.checkReload());
  senderKeyFile.writeKeys({{"k1", KEY1_SECRET}, {"k2", KEY2_SECRET}});
  KJ_REQUIRE(poolAuth.checkReload());
  KJ_REQUIRE(poolAuth.signingGeneration() == 2);

  auto s2 = pool.getSession("node-b", peerAddr, peerAddr + "#1", 3000).wait(io.waitScope);
  KJ_REQUIRE(s2.get() != s1.get() && s2->getSigningGeneration() == 2,
      "session pool must not reuse session signed with an older key");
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

  // Kill Loop A's session #1. Loop A observes disconnect; Loop B stays healthy and unaffected!
  killSession1->fulfill();
  timer.afterDelay(50 * kj::MILLISECONDS).wait(io.waitScope);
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
    KJ_REQUIRE(coworkerd::forwardingFixedDescriptors(0) == 0);
    KJ_REQUIRE(coworkerd::forwardingFixedDescriptors(2) > 0);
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

    // Verify PEER_INBOUND and PEER_OUTBOUND count against InvocationSocketBudget
    // (reducing remaining so tenant NATIVE/EGRESS_UPSTREAM cannot oversubscribe),
    // do not steal acceptedFromReserve, and still allow bounded peer dials when
    // local tenant work has already filled remaining == 0.
    auto sockBudget = std::make_shared<coworkerd::InvocationSocketBudget>(2, 1);
    coworkerd::InvocationSocketCredit in1(sockBudget, coworkerd::InvocationSocket::PEER_INBOUND);
    coworkerd::InvocationSocketCredit out1(sockBudget, coworkerd::InvocationSocket::PEER_OUTBOUND);
    coworkerd::InvocationSocketCredit native1(sockBudget, coworkerd::InvocationSocket::NATIVE);
    coworkerd::InvocationSocketCredit upstream1(sockBudget, coworkerd::InvocationSocket::EGRESS_UPSTREAM);
    coworkerd::InvocationSocketCredit out2(sockBudget, coworkerd::InvocationSocket::PEER_OUTBOUND);
    KJ_REQUIRE(in1.isAcquired() && out1.isAcquired() && !native1.isAcquired() &&
        !upstream1.isAcquired() && out2.isAcquired());
    KJ_REQUIRE(sockBudget->snapshot().remaining == 0);
    KJ_REQUIRE(sockBudget->snapshot().acceptedFromReserve == 0);
    KJ_REQUIRE(sockBudget->snapshot().owned(coworkerd::InvocationSocket::PEER_INBOUND) == 1);
    KJ_REQUIRE(sockBudget->snapshot().owned(coworkerd::InvocationSocket::PEER_OUTBOUND) == 2);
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
  peerConfig.peerListenAddress = "127.0.0.1:0";
  peerConfig.peerHeaderTable = headerTable.get();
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
      "127.0.0.1:0", 2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, std::move(peerConfig));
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

  // 3. Legacy 0.6.3 session (NO X-Coworkerd-Peer-Purpose header): works in full!
  {
    coworkerd::PeerSessionPool legacyPool(io.provider->getNetwork(), timer, *headerTable, directory,
        authClient, sockets, "", 0);
    auto sess = legacyPool.getSession("node-b", peerAddr, peerAddr + "#1", 3000).wait(io.waitScope);
    sess->client().keepAliveRequest().send().wait(io.waitScope);
    auto logRes = sess->client().openDurableLogRequest().send().wait(io.waitScope);
    KJ_REQUIRE(logRes.getSink().appendRequest().send().wait(io.waitScope).getAccepted() == 1);
    KJ_REQUIRE(sess->client().fetchDurableTailRequest().send().wait(io.waitScope).getResult().getFirstSeq() == 1);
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
    KJ_REQUIRE(legacyHooks->durableLogs.load() == 1 && legacyHooks->durableTails.load() == 1 &&
        legacyHooks->objectOpens.load() == 1 && legacyHooks->invocationOpens.load() == 1,
        "headerless 0.6.3 peer session must serve every PeerServer RPC in full");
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
      kj::HttpHeaders out(t);
      out.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
      out.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
      resp.accept(200, "OK", out);
      auto dropSignal = kj::newPromiseAndFulfiller<void>();
      class Peer final: public rpc::PeerServer::Server {
      public:
        Peer(capnp::HttpOverCapnpFactory& f, const kj::HttpHeaderTable& t, bool drop,
            kj::PromiseFulfiller<void>* trigger, std::atomic<uint64_t>& opens)
            : f(f), t(t), drop(drop), trigger(trigger), opens(opens) {}
        kj::Promise<void> keepAlive(KeepAliveContext) override { return kj::READY_NOW; }
        kj::Promise<void> openDurableLog(OpenDurableLogContext) override { KJ_UNIMPLEMENTED("unused"); }
        kj::Promise<void> fetchDurableTail(FetchDurableTailContext) override { KJ_UNIMPLEMENTED("unused"); }
        kj::Promise<void> openObjectInvocation(OpenObjectInvocationContext) override { KJ_UNIMPLEMENTED("unused"); }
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
      };
      coworkerd::CoarseTwoPartyServer rpcServer(rpc::PeerServer::Client(
          kj::heap<Peer>(f, t, dropPostSend, dropSignal.fulfiller.get(), opens)));
      co_await rpcServer.accept(conn).exclusiveJoin(kj::mv(dropSignal.promise));
    }
    std::atomic<uint64_t> opens{0};
  private:
    capnp::HttpOverCapnpFactory& f;
    const kj::HttpHeaderTable& t;
    bool dropPostSend;
  };

  TargetPeerService goodPeer(factory, *headerTable, false);
  TargetPeerService dropPeer(factory, *headerTable, true);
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
  dir.members["node-dead"] = {"node-dead", deadAddr, "1"};
  dir.members["node-good"] = {"node-good", goodAddr, "1"};
  dir.members["node-drop"] = {"node-drop", dropAddr, "1"};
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
        std::string dropAddr, std::atomic<uint64_t>& doneCount, std::atomic<uint64_t>& compatHits)
        : table(table), deadAddr(std::move(deadAddr)), goodAddr(std::move(goodAddr)),
          dropAddr(std::move(dropAddr)), doneCount(doneCount), compatHits(compatHits) {}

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
      a.pins = {{workerId, "v1", KEY1_SECRET, KEY1_SECRET}};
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
      if (selected->path == "/post-send-drop") {
        auto r = co_await opener.openPeer(makeAttempt("node-drop", dropAddr, "t/w"),
            kj::heap<DummyPolicy>(doneCount));
        KJ_REQUIRE(r.outcome == Outcome::UNCERTAIN,
            "drop after openInvocation send MUST classify as non-retryable UNCERTAIN");
        class UncertainService final: public kj::HttpService {
        public:
          explicit UncertainService(const kj::HttpHeaderTable& t): t(t) {}
          kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
              kj::AsyncInputStream&, Response& response) override {
            kj::HttpHeaders out(t);
            auto body = response.send(503, "Service Unavailable", out, 16);
            co_await body->write(kj::StringPtr("RESULT_UNCERTAIN").asBytes());
          }
        private:
          const kj::HttpHeaderTable& t;
        };
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressHttp{
            kj::heap<UncertainService>(table)});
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
    std::string deadAddr, goodAddr, dropAddr;
    std::atomic<uint64_t>& doneCount;
    std::atomic<uint64_t>& compatHits;
  };

  coworkerd::IngressRoutingPublication routing;
  routing.publish(coworkerd::IngressRoutingView(coworkerd::DeploymentState::fromInput({}, 1, 1), nullptr));
  PeerForwardOwner owner(*headerTable, deadAddr, goodAddr, dropAddr, doneCount, compatibilityHits);
  coworkerd::ForwardingPeerConfig peerConfig;
  peerConfig.peerListenAddress = "127.0.0.1:0";
  peerConfig.peerHeaderTable = headerTable.get();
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
      "127.0.0.1:0", 2, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory, std::move(peerConfig));
  const auto ingressAddr = "127.0.0.1:" + std::to_string(loops.port());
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
    KJ_REQUIRE(loops.peerMessagesSent() > 0 && loops.peerMessagesReceived() > 0);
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

  // Wait briefly for background responseDone RPC to reach CONTROL.
  timer.afterDelay(50 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(doneCount.load() >= 1, "responseDone must be delivered to CONTROL policy");
  std::cout << "[pass] ingress-peer-forward" << std::endl;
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
  if (which != "all" && which != "nonce-replay" && which != "key-retirement" &&
      which != "peer-replacement" && which != "loss-and-avoidance" &&
      which != "purpose-and-budget" && which != "ingress-peer-forward") {
    KJ_FAIL_REQUIRE("unknown peer-sessions test case", which.c_str());
  }
  return 0;
}
