#include "egress.h"
#include "egress-address-table.h"
#include "egress-lease.h"
#include "log-cleaning.h"
#include "native-resource-plan.h"
#include "rpc-error.h"

#include <capnp/compat/http-over-capnp.h>
#include <kj/compat/tls.h>
#include <kj/debug.h>
#include <kj/timer.h>

#include <array>
#include <cstring>
#include <functional>
#include <iostream>
#include <memory>
#include <random>
#include <sstream>
#include <string>

#include <openssl/ec.h>
#include <openssl/pem.h>
#include <openssl/x509v3.h>
#include <unistd.h>

namespace {
using namespace coworkerd;

class NoNetwork final: public kj::Network {
public:
  uint resolutions = 0, connections = 0;
  kj::Promise<kj::Own<kj::NetworkAddress>> parseAddress(kj::StringPtr, uint) override {
    ++resolutions;
    KJ_FAIL_REQUIRE("the fixture does not resolve network addresses");
  }
  kj::Own<kj::NetworkAddress> getSockaddr(const void*, uint) override {
    ++connections;
    KJ_FAIL_REQUIRE("the fixture does not create connections");
  }
  kj::Own<kj::Network> restrictPeers(kj::ArrayPtr<const kj::StringPtr>,
      kj::ArrayPtr<const kj::StringPtr>) override { KJ_UNREACHABLE; }
};

class Capture final: public kj::HttpService::Response {
  class Sink final: public kj::AsyncOutputStream {
  public:
    explicit Sink(Capture& owner): owner(owner), bytes(owner.bytes) {}
    ~Sink() { if (!aborted) owner.ended = true; }
    void abortWrite(kj::Exception&&) override { owner.aborted = aborted = true; }
    kj::Promise<void> write(kj::ArrayPtr<const kj::byte> data) override {
      bytes.append(reinterpret_cast<const char*>(data.begin()), data.size());
      return kj::READY_NOW;
    }
    kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
      for (auto piece : pieces) bytes.append(reinterpret_cast<const char*>(piece.begin()), piece.size());
      return kj::READY_NOW;
    }
    kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
  private:
    Capture& owner;
    std::string& bytes;
    bool aborted = false;
  };
public:
  uint status = 0;
  // A writer dropped without abortWrite() ends its body, as KJ's HTTP writers do.
  bool ended = false, aborted = false;
  std::string bytes, error, contentLength, etag;
  kj::Maybe<uint64_t> announced;
  kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> length) override {
    this->status = status;
    announced = length;
    KJ_IF_SOME(value, headers.get(kj::HttpHeaderId::CONTENT_LENGTH)) contentLength = value.cStr();
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (name == "x-coworkerd-egress-error") error = value.cStr();
      if (name == "etag" || name == "ETag") etag = value.cStr();
    });
    return kj::heap<Sink>(*this);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_UNREACHABLE; }
};

class Policy final: public kj::HttpService {
public:
  using Handler = std::function<kj::Promise<void>(const kj::HttpHeaders&, Response&)>;
  explicit Policy(Handler handler): handler(std::move(handler)) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders& headers,
      kj::AsyncInputStream&, Response& response) override { return handler(headers, response); }
private:
  Handler handler;
};

kj::HttpHeaders sourceHeaders(const kj::HttpHeaderTable& table, bool policy) {
  kj::HttpHeaders headers(table);
  headers.addPtrPtr("x-coworkerd-egress-source", policy ?
      "fixture {\"workerId\":\"platform/policy\",\"versionId\":\"v1\",\"invocationId\":\"policy\"}" :
      "fixture {\"workerId\":\"customer/api\",\"versionId\":\"v2\",\"invocationId\":\"ordinary\"}");
  return headers;
}

std::optional<EgressSource> process(const std::string& token) {
  if (token == "fixture") return EgressSource{"copy", 1, false};
  return std::nullopt;
}

void intercept(const std::string& mode, bool wire = false) {
  std::ostringstream logs;
  auto* originalOutput = std::cout.rdbuf(logs.rdbuf());
  KJ_DEFER(std::cout.rdbuf(originalOutput));
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  NoNetwork network;
  kj::HttpHeaderTable table;
  EgressConfig config;
  config.systemTrustStore = false;
  config.defaultPolicy = "deny";
  config.timeoutMs = 20;
  if (mode == "off") config.mode = "off";
  unsigned calls = 0, debits = 0;
  bool cancelled = false;
  EgressService service(config, "fixture", network, timer, table, [] { return std::vector<std::string>{}; }, process,
      [&](const EgressInvocation&) {
        EgressRoute route;
        route.charge = [&](const EgressInvocation& invocation) {
          KJ_REQUIRE(invocation.execution.worker == "customer/api" && invocation.execution.version == "v2");
          ++debits;
          return EgressDebit::charged;
        };
        route.policyWorker = "platform/policy";
        route.attachmentRevision = 37;
        route.policy = [&](std::shared_ptr<OutboundEgressOperation>, double, const EgressCharge&) -> EgressPolicyDispatch {
          ++calls;
          if (mode == "timeout") kj::throwFatalException(tagRpcError(
              KJ_EXCEPTION(OVERLOADED, "fixture header deadline"), "OUTBOUND_TIMEOUT"));
          if (mode == "untagged-timeout") kj::throwFatalException(KJ_EXCEPTION(OVERLOADED, "fixture admission timer"));
          if (mode == "tagged-overloaded") kj::throwFatalException(tagRpcError(
              KJ_EXCEPTION(OVERLOADED, "fixture typed refusal"), "OUTBOUND_UNAVAILABLE"));
          if (mode == "depth") kj::throwFatalException(tagRpcError(
              KJ_EXCEPTION(FAILED, "fixture depth exhaustion"), "BINDING_HOP_LIMIT"));
          if (mode == "unavailable") kj::throwFatalException(tagRpcError(
              KJ_EXCEPTION(FAILED, "native configuration refusal"), "OUTBOUND_UNAVAILABLE"));
          return {kj::heap<Policy>([&](const kj::HttpHeaders& incoming, kj::HttpService::Response& response)
              -> kj::Promise<void> {
            KJ_DEFER(cancelled = true);
            incoming.forEach([](kj::StringPtr name, kj::StringPtr) {
              KJ_REQUIRE(!name.startsWith("x-coworkerd-egress"));
            });
            if (mode == "thrown") KJ_FAIL_REQUIRE("OUTBOUND_UNAVAILABLE");
            kj::HttpHeaders headers(table);
            headers.addPtrPtr("x-coworkerd-egress-error", "EGRESS_FAILED: fabricated");
            if (mode == "head" || mode == "not-modified" || mode == "no-content") {
              const auto status = mode == "head" ? 200u : mode == "not-modified" ? 304u : 204u;
              const auto length = mode == "head" || mode == "not-modified" ? 15u : 0u;
              if (length) headers.set(kj::HttpHeaderId::CONTENT_LENGTH, "15");
              if (mode == "not-modified") headers.addPtrPtr("etag", "\"v1\"");
              // HTTP-over-Cap'n Proto carries zero body bytes separately from
              // the representation length in the response header.
              auto output = response.send(status, "Bodyless", headers, uint64_t(0));
              co_return;
            }
            auto output = response.send(503, "Service Unavailable", headers, kj::none);
            co_await output->write("policy response"_kj.asBytes());
            if (mode == "stalled") co_await kj::Promise<void>(kj::NEVER_DONE);
          }), "selected-version"};
        };
        return route;
      });
  auto headers = sourceHeaders(table, false);
  kj::NullStream body;
  Capture response;
  bool failed = false;
  try {
    const auto method = mode == "head" ? kj::HttpMethod::HEAD : kj::HttpMethod::GET;
    if (wire) {
      auto pipe = io.provider->newTwoWayPipe();
      kj::HttpServer server(timer, table, service);
      auto served = server.listenHttp(kj::mv(pipe.ends[0])).eagerlyEvaluate(nullptr);
      auto client = kj::newHttpClient(table, *pipe.ends[1]);
      auto remote = kj::newHttpService(*client);
      remote->request(method, "http://unresolved.invalid/", headers, body, response).wait(io.waitScope);
    } else {
      service.request(method, "http://unresolved.invalid/", headers, body, response).wait(io.waitScope);
    }
  } catch (const kj::Exception&) { failed = true; }
  KJ_REQUIRE(service.json().find("\"lookups\":0") != std::string::npos);
  KJ_REQUIRE(service.egressBytes("customer") == 0);
  KJ_REQUIRE(network.resolutions == 0 && network.connections == 0);
  const auto state = service.json();
  if (mode != "off") {
    KJ_REQUIRE(state.find("\"totals\":{\"requests\":0,\"allowed\":0,\"denied\":0,\"failed\":0") != std::string::npos);
    KJ_REQUIRE(state.find("\"policy\":{\"requests\":1") != std::string::npos);
    const auto log = logs.str();
    KJ_REQUIRE(log.find("\"host\":\"unresolved.invalid\"") != std::string::npos);
    KJ_REQUIRE(log.find("\"policyWorker\":\"platform/policy\"") != std::string::npos);
    KJ_REQUIRE(log.find("\"attachmentRevision\":37") != std::string::npos);
    if (mode == "response") {
      KJ_REQUIRE(log.find("\"policyVersion\":\"selected-version\"") != std::string::npos);
      KJ_REQUIRE(state.find("\"policy\":{\"requests\":1,\"responses\":1,\"denied\":0,\"failed\":0}") != std::string::npos);
    }
    if (mode == "unavailable") {
      KJ_REQUIRE(log.find("\"policyVersion\":null") != std::string::npos);
      KJ_REQUIRE(state.find("\"policy\":{\"requests\":1,\"responses\":0,\"denied\":0,\"failed\":1}") != std::string::npos);
    }
  }
  if (mode == "off") {
    KJ_REQUIRE(calls == 0 && debits == 0 && response.status == 403 && response.error == "EGRESS_DENIED: mode-off");
  } else {
    KJ_REQUIRE(calls == 1 && debits == 1);
    if (mode == "response") {
      KJ_REQUIRE(!failed && response.status == 503 && response.error.empty() &&
          response.bytes == "policy response", "an ordinary policy 503 remains an ordinary response");
    } else if (mode == "unavailable" || mode == "tagged-overloaded") {
      KJ_REQUIRE(!failed && response.error == "EGRESS_FAILED: outbound-unavailable");
    } else if (mode == "thrown") {
      KJ_REQUIRE(!failed && response.error == "EGRESS_FAILED: outbound-error");
    } else if (mode == "stalled") {
      KJ_REQUIRE(failed && cancelled && response.bytes == "policy response");
    } else if (mode == "timeout" || mode == "untagged-timeout") {
      KJ_REQUIRE(!failed && response.error == "EGRESS_FAILED: timeout");
    } else if (mode == "depth") {
      KJ_REQUIRE(!failed && response.status == 508 && response.error.starts_with("BINDING_HOP_LIMIT:"));
    } else if (mode == "head" || mode == "not-modified" || mode == "no-content") {
      KJ_REQUIRE(!failed && response.error.empty() && response.bytes.empty());
      KJ_REQUIRE(response.status == (mode == "head" ? 200u : mode == "not-modified" ? 304u : 204u));
      KJ_REQUIRE(response.announced.orDefault(1) == (wire && mode == "head" ? 15u : 0u));
      if (mode == "not-modified") KJ_REQUIRE(response.etag == "\"v1\"");
      else KJ_REQUIRE(response.contentLength == (mode == "head" ? "15" : ""));
    } else {
      KJ_FAIL_REQUIRE("unknown isolated egress test mode", mode.c_str());
    }
    KJ_REQUIRE(service.json().find("\"inFlight\":0") != std::string::npos);
  }
}

void reservation(bool background) {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  NoNetwork network;
  kj::HttpHeaderTable table;
  EgressConfig config;
  config.systemTrustStore = false;
  // Give the hard refusal an explicit, host-independent classification.
  config.clusterAddresses = {"127.0.0.1"};
  config.concurrency = 1;
  config.requestsPerSecond = 1;
  std::shared_ptr<OutboundEgressOperation> operation;
  EgressService* running = nullptr;
  unsigned customerDebits = 0, policyDebits = 0;
  auto physical = [&]() -> kj::Promise<void> {
    auto headers = sourceHeaders(table, true);
    kj::NullStream body;
    Capture first, second;
    co_await running->request(kj::HttpMethod::GET, "http://127.0.0.1/", headers, body, first);
    KJ_REQUIRE(first.error == "EGRESS_DENIED: cluster", first.error.c_str());
    co_await running->request(kj::HttpMethod::GET, "http://127.0.0.1/", headers, body, second);
    KJ_REQUIRE(second.error == (background ? "EGRESS_DENIED: rate-limit" : "EGRESS_DENIED: concurrency-limit"),
        second.error.c_str());
  };
  EgressService service(config, "fixture", network, timer, table, [] { return std::vector<std::string>{}; }, process,
      [&](const EgressInvocation& invocation) {
        EgressRoute route;
        route.charge = [&](const EgressInvocation& caller) {
          if (caller.execution.worker == "customer/api") ++customerDebits;
          else ++policyDebits;
          return EgressDebit::charged;
        };
        if (invocation.execution.worker == "platform/policy") {
          route.operation = operation;
          route.privateNetwork = true;
          return route;
        }
        route.policy = [&](std::shared_ptr<OutboundEgressOperation> value, double, const EgressCharge&) -> EgressPolicyDispatch {
          operation = std::move(value);
          return {kj::heap<Policy>([&](const kj::HttpHeaders&, kj::HttpService::Response& response) -> kj::Promise<void> {
            if (!background) co_await physical();
            kj::HttpHeaders headers(table);
            auto output = response.send(200, "OK", headers, uint64_t(0));
          }), "policy-version"};
        };
        return route;
      });
  running = &service;
  auto updates = service.run().eagerlyEvaluate(nullptr);
  auto headers = sourceHeaders(table, false);
  kj::NullStream body;
  Capture response;
  service.request(kj::HttpMethod::GET, "http://unresolved.invalid/", headers, body, response).wait(io.waitScope);
  KJ_REQUIRE(response.status == 200 && response.error.empty());
  if (background) {
    KJ_REQUIRE(operation->reservation.expired(), "the completed response released its concurrency slot");
    physical().wait(io.waitScope);
  }
  KJ_REQUIRE(customerDebits == 1 && policyDebits == 2);
  const auto state = service.json();
  KJ_REQUIRE(state.find("\"totals\":{\"requests\":2,\"allowed\":0,\"denied\":2") != std::string::npos);
  KJ_REQUIRE(state.find("\"policy\":{\"requests\":1,\"responses\":1,\"denied\":0,\"failed\":0}") != std::string::npos);
  KJ_REQUIRE(network.resolutions == 0 && network.connections == 0);
  KJ_REQUIRE(service.json().find("\"inFlight\":0") != std::string::npos);
  KJ_REQUIRE(service.egressBytes("customer") == 0 && service.egressBytes("platform") == 0);
}
void privateGrant(bool enabled) {
  auto io = kj::setupAsyncIo();
  NoNetwork network;
  kj::HttpHeaderTable table;
  EgressConfig config;
  config.systemTrustStore = false;
  config.defaultPolicy = "deny";
  EgressService service(config, "fixture", network, io.provider->getTimer(), table,
      [] { return std::vector<std::string>{}; }, process,
      [enabled](const EgressInvocation&) {
        EgressRoute route;
        route.charge = [](const EgressInvocation&) { return EgressDebit::charged; };
        route.privateNetwork = enabled;
        return route;
      });
  auto updates = service.run().eagerlyEvaluate(nullptr);
  auto headers = sourceHeaders(table, false);
  kj::NullStream body;
  Capture response;
  // The network implementation above never creates a socket. Count whether
  // permission reaches that boundary for an otherwise public address/port.
  service.request(kj::HttpMethod::GET, "http://1.1.1.1:8443/", headers, body, response).wait(io.waitScope);
  KJ_REQUIRE(network.resolutions == 0 && network.connections == (enabled ? 1u : 0u));
  KJ_REQUIRE(response.error == (enabled ? "EGRESS_FAILED: connect" : "EGRESS_DENIED: default-deny"));
}

void expiredEvent() {
  auto io = kj::setupAsyncIo();
  NoNetwork network;
  kj::HttpHeaderTable table;
  EgressConfig config;
  config.systemTrustStore = false;
  const auto pins = std::make_shared<const VersionPins>();
  InvocationLeaseState lease{"tree", {3, 1}, 2, 100, pins, "fixture"};
  lease.executionSource = InvocationExecutionSource{"customer/api", "v2", "copy", 1};
  lease.budgetHeld = true;
  unsigned policySelections = 0;
  EgressService service(config, "fixture", network, io.provider->getTimer(), table,
      [] { return std::vector<std::string>{}; },
      [](const std::string& token) -> std::optional<EgressSource> {
        if (token == "fixture") return EgressSource{"copy", 1, true};
        return std::nullopt;
      }, [&](const EgressInvocation&) {
        EgressRoute route;
        route.charge = [&](const EgressInvocation& invocation) {
          KJ_REQUIRE(lease.hasActiveBudget(100) && !lease.live(100));
          return debitEgressEvent(invocation, &lease, true, false, 100);
        };
        route.policyWorker = "platform/policy";
        route.policy = [&](std::shared_ptr<OutboundEgressOperation>, double, const EgressCharge&) -> EgressPolicyDispatch {
          ++policySelections;
          KJ_FAIL_REQUIRE("an expired event cannot select a policy or create an actor root");
        };
        return route;
      });
  kj::NullStream body;
  Capture response;
  service.request(kj::HttpMethod::GET, "http://unresolved.invalid/", sourceHeaders(table, false),
      body, response).wait(io.waitScope);
  KJ_REQUIRE(response.status == 410 && response.error == "LEASE_EXPIRED: the calling invocation has ended",
      response.error.c_str());
  KJ_REQUIRE(policySelections == 0 && network.resolutions == 0 && network.connections == 0);
  KJ_REQUIRE(lease.budget.remaining == 3, "refusal neither refreshes nor spends the retained budget");
  const EgressInvocation event{*lease.executionSource, "ordinary", true, false};
  KJ_REQUIRE(debitEgressEvent(event, &lease, true, false, 99) == EgressDebit::charged);
  KJ_REQUIRE(lease.budget.remaining == 2);
  KJ_REQUIRE(debitEgressEvent(event, &lease, false, false, 100) == EgressDebit::charged,
      "direct durable egress keeps its existing expired-event behavior");
  KJ_REQUIRE(lease.budget.remaining == 1);
  lease.requestLease = std::make_shared<RequestLease>(io.provider->getTimer());
  lease.requestLease->close();
  KJ_REQUIRE(debitEgressEvent(event, &lease, true, false, 99) == EgressDebit::expired);
  KJ_REQUIRE(lease.budget.remaining == 1);
  KJ_REQUIRE(debitEgressEvent(event, nullptr, true, false, 99) == EgressDebit::expired);
}

// ---- The bodies fetch() carries, whole and cut -----------------------------------------------------------------
// Both connections are real and their bytes are compared: a chunked body that lacks its end mark, on a connection
// that then closes, is all a receiver has to tell a cut body from a whole one.
class OneDestination final: public kj::Network {
  class Address final: public kj::NetworkAddress {
  public:
    explicit Address(OneDestination& owner): owner(owner) {}
    kj::Promise<kj::Own<kj::AsyncIoStream>> connect() override { return kj::mv(owner.connection); }
    kj::Own<kj::ConnectionReceiver> listen() override { KJ_UNREACHABLE; }
    kj::Own<kj::NetworkAddress> clone() override { KJ_UNREACHABLE; }
    kj::String toString() override { return kj::str("the fixture's destination"); }
  private:
    OneDestination& owner;
  };
public:
  explicit OneDestination(kj::Own<kj::AsyncIoStream> connection): connection(kj::mv(connection)) {}
  bool dialled() const { return connection.get() == nullptr; }
  kj::Promise<kj::Own<kj::NetworkAddress>> parseAddress(kj::StringPtr, uint) override { KJ_UNREACHABLE; }
  kj::Own<kj::NetworkAddress> getSockaddr(const void*, uint) override { return kj::heap<Address>(*this); }
  kj::Own<kj::Network> restrictPeers(kj::ArrayPtr<const kj::StringPtr>,
      kj::ArrayPtr<const kj::StringPtr>) override { KJ_UNREACHABLE; }
private:
  kj::Own<kj::AsyncIoStream> connection;
};

// The destination's TLS identity, made anew by each run: the repository holds no key, and none expires in it.
class TargetIdentity {
  template <typename T> using Owned = std::unique_ptr<T, void (*)(T*)>;
public:
  TargetIdentity() {
    Owned<EVP_PKEY> key(EVP_EC_gen("P-256"), EVP_PKEY_free);
    Owned<X509> made(X509_new(), X509_free);
    KJ_REQUIRE(key.get() && made.get(), "cannot make the fixture's certificate");
    auto* name = X509_get_subject_name(made.get());
    Owned<X509_EXTENSION> address(X509V3_EXT_conf_nid(nullptr, nullptr, NID_subject_alt_name, "IP:1.1.1.1"),
        X509_EXTENSION_free);
    KJ_REQUIRE(address.get() && X509_set_version(made.get(), 2) && ASN1_INTEGER_set(X509_get_serialNumber(made.get()), 1) &&
        X509_gmtime_adj(X509_getm_notBefore(made.get()), -3600) && X509_gmtime_adj(X509_getm_notAfter(made.get()), 3600) &&
        X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>("fixture"), -1, -1, 0) &&
        X509_set_issuer_name(made.get(), name) && X509_set_pubkey(made.get(), key.get()) &&
        X509_add_ext(made.get(), address.get(), -1) && X509_sign(made.get(), key.get(), EVP_sha256()),
        "cannot make the fixture's certificate");
    const auto certificate = pem([&](BIO* out) { return PEM_write_bio_X509(out, made.get()); });
    kj::TlsKeypair pair{kj::TlsPrivateKey(kj::StringPtr(pem([&](BIO* out) {
      return PEM_write_bio_PrivateKey(out, key.get(), nullptr, nullptr, 0, nullptr, nullptr);
    }).c_str())), kj::TlsCertificate(kj::StringPtr(certificate.c_str()))};
    kj::TlsContext::Options options;
    options.useSystemTrustStore = false;
    options.defaultKeypair = pair;
    context = kj::heap<kj::TlsContext>(kj::mv(options));
    const int file = mkstemp(path);
    KJ_REQUIRE(file >= 0 && write(file, certificate.data(), certificate.size()) == ssize_t(certificate.size()) &&
        close(file) == 0, "cannot write the fixture's certificate");
  }
  KJ_DISALLOW_COPY_AND_MOVE(TargetIdentity);
  kj::Own<kj::TlsContext> context;
  char path[32] = "/tmp/egress-target-XXXXXX";  // the certificate, for egress.caFile
private:
  template <typename Write>
  static std::string pem(Write&& write) {
    Owned<BIO> out(BIO_new(BIO_s_mem()), [](BIO* bio) { BIO_free(bio); });
    KJ_REQUIRE(out.get() && write(out.get()) == 1, "cannot encode the fixture's certificate");
    char* bytes = nullptr;
    const auto size = BIO_get_mem_data(out.get(), &bytes);
    return std::string(bytes, size);
  }
};

struct BodyRelay {
  // Also the limit for connecting, TLS and the response headers together, which a busy machine has to keep. Only the
  // cases that wait for it get the short one.
  static constexpr auto LIMIT = 500 * kj::MILLISECONDS;
  explicit BodyRelay(bool reachesLimit, Policy::Handler answer = {}, bool overRpc = false,
      TargetIdentity* identity = nullptr, std::shared_ptr<NativeExecutionByteBudget> memory = {})
      : answer(std::move(answer)), overRpc(overRpc), identity(identity), timer(io.provider->getTimer()),
        runtime(io.provider->newTwoWayPipe()), outbound(io.provider->newTwoWayPipe()),
        script(kj::mv(runtime.ends[0])), target(kj::mv(outbound.ends[0])), network(kj::mv(outbound.ends[1])),
        factory(streams, builder, capnp::HttpOverCapnpFactory::LEVEL_2), table(builder.build()),
        service(configuration(reachesLimit, identity), "fixture", network, timer, *table, [] { return std::vector<std::string>{}; }, process,
            [this](const EgressInvocation&) { return route(); }, {}, std::move(memory)),
        updates(service.run().eagerlyEvaluate(nullptr)), server(timer, *table, service) {
    if (identity) unlink(identity->path);  // the service has read it
  }

  static EgressConfig configuration(bool reachesLimit, TargetIdentity* identity) {
    EgressConfig config;
    config.systemTrustStore = false;
    if (identity) config.caFile = identity->path;
    if (reachesLimit) config.timeoutMs = LIMIT / kj::MILLISECONDS;
    return config;
  }
  EgressRoute route() {
    EgressRoute route;
    route.charge = [](const EgressInvocation&) { return EgressDebit::charged; };
    if (answer) route.policy = [this](std::shared_ptr<OutboundEgressOperation>, double, const EgressCharge&) {
      kj::Own<kj::HttpService> policy = kj::heap<Policy>(answer);
      if (overRpc) policy = factory.capnpToKj(factory.kjToCapnp(kj::mv(policy)));
      return EgressPolicyDispatch{kj::mv(policy), "v1"};
    };
    return route;
  }
  void serve() { serving = server.listenHttp(kj::mv(runtime.ends[1])).eagerlyEvaluate([](kj::Exception&&) {}); }
  void sendRequest(kj::StringPtr method, kj::StringPtr headersAndBody) {
    script->write(kj::str(method, identity ? " https" : " http", "://1.1.1.1/ HTTP/1.1\r\nHost: 1.1.1.1\r\n"
        "x-coworkerd-egress-source: fixture "
        "{\"workerId\":\"customer/api\",\"versionId\":\"v2\",\"invocationId\":\"ordinary\"}\r\n", headersAndBody).asBytes())
        .wait(io.waitScope);
    if (identity) {
      wire = kj::mv(target);
      target = identity->context->wrapServer(kj::Own<kj::AsyncIoStream>(wire.get(), kj::NullDisposer::instance))
          .wait(io.waitScope);
    }
  }

  Policy::Handler answer;
  bool overRpc;
  TargetIdentity* identity;
  kj::AsyncIoContext io = kj::setupAsyncIo();
  kj::Timer& timer;
  kj::TwoWayPipe runtime, outbound;
  kj::Own<kj::AsyncIoStream> wire;            // under `target` when that speaks TLS
  kj::Own<kj::AsyncIoStream> script, target;  // the runtime's end of its connection, the destination's of its own
  OneDestination network;
  capnp::ByteStreamFactory streams;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory;
  kj::Own<kj::HttpHeaderTable> table;
  EgressService service;
  kj::Promise<void> updates;
  kj::HttpServer server;
  kj::Promise<void> serving = nullptr;
};

struct Message {
  std::string head, body;
  bool closed = false;
};

// Reads one message as its receiver would: to the end of its body, or until the connection closes.
kj::Promise<void> receive(kj::AsyncIoStream& from, Message& message) {
  std::string wire;
  kj::byte buffer[4096];
  while (true) {
    const auto size = co_await from.tryRead(buffer, 1, sizeof(buffer));
    if (size == 0) { message.closed = true; co_return; }
    wire.append(reinterpret_cast<const char*>(buffer), size);
    const auto end = wire.find("\r\n\r\n");
    if (end == std::string::npos) continue;
    message.head = wire.substr(0, end + 2);
    message.body = wire.substr(end + 4);
    const auto length = message.head.find("Content-Length: ");
    if (length == std::string::npos ? message.body.ends_with("0\r\n\r\n")
        : message.body.size() >= std::stoul(message.head.substr(length + 16))) co_return;
  }
}

struct BodyCase { const char* name; const char* header; const char* sent; const char* received; bool whole; };
constexpr BodyCase BODY_CASES[] = {
  {"whole", "Transfer-Encoding: chunked", "a\r\n0123456789\r\n0\r\n\r\n", "a\r\n0123456789\r\n0\r\n\r\n", true},
  {"whole-length", "Content-Length: 10", "0123456789", "0123456789", true},
  {"empty", "Transfer-Encoding: chunked", "0\r\n\r\n", "0\r\n\r\n", true},
  {"empty-length", "Content-Length: 0", "", "", true},
  {"cut-inside-chunk", "Transfer-Encoding: chunked", "14\r\n0123456789", "a\r\n0123456789\r\n", false},
  {"cut-between-chunks", "Transfer-Encoding: chunked", "a\r\n0123456789\r\n", "a\r\n0123456789\r\n", false},
  {"cut-length", "Content-Length: 20", "0123456789", "0123456789", false},
  {"cut-connection", "Transfer-Encoding: chunked", "a\r\n0123456789\r\n", "a\r\n0123456789\r\n", false},
  // Over TLS a connection can end without the message that closes the session.
  {"cut-without-notice", "Transfer-Encoding: chunked", "a\r\n0123456789\r\n", "a\r\n0123456789\r\n", false},
  {"pause", "Transfer-Encoding: chunked", "a\r\n0123456789\r\n", "a\r\n0123456789\r\n", false},
  {"pause-length", "Content-Length: 20", "0123456789", "0123456789", false},
  // An outbound Worker's answer only: how its stream and its call end. A failing call releases its stream first,
  // which alone looks like the end of the body.
  {"call-fails", "", "0123456789", "a\r\n0123456789\r\n", false},
  {"call-fails-after-stream", "", "0123456789", "a\r\n0123456789\r\n", false},
  {"call-fails-length", "Content-Length: 20", "0123456789", "0123456789", false},
  {"call-ends-after-stream", "", "0123456789", "a\r\n0123456789\r\n0\r\n\r\n", true},
  {"call-never-ends", "", "0123456789", "a\r\n0123456789\r\n0\r\n\r\n", true},
};

const BodyCase& bodyCase(const std::string& name) {
  for (auto& test : BODY_CASES) if (name == test.name) return test;
  KJ_FAIL_REQUIRE("unknown relayed body", name.c_str());
}

bool reachesLimit(const BodyCase& test) {
  const std::string name = test.name;
  return name.starts_with("pause") || name == "call-never-ends";
}

void check(const BodyCase& test, const Message& message) {
  KJ_REQUIRE(message.body == test.received, test.name, message.head.c_str(), message.body.c_str());
  KJ_REQUIRE(message.closed != test.whole, test.name, "a cut body's connection closes, a whole one's stays");
}

constexpr size_t EGRESS = static_cast<size_t>(NativeExecutionBytes::EGRESS);
constexpr size_t HOST_BYTES = sizeof("1.1.1.1");  // normalized Host value including its trailing NUL

// The target's answer to the script; `upgrade`: an ordinary answer to a WebSocket handshake.
void responseBody(const BodyCase& test, bool upgrade, TargetIdentity* identity = nullptr) {
  auto memory = std::make_shared<NativeExecutionByteBudget>(65536);
  BodyRelay relay(reachesLimit(test), {}, false, identity, memory);
  auto& wait = relay.io.waitScope;
  relay.serve();
  relay.sendRequest("GET", upgrade ? "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n"
      "Sec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n\r\n" : "\r\n");
  relay.target->write(kj::str("HTTP/1.1 200 OK\r\n", test.header, "\r\n\r\n", test.sent).asBytes()).wait(wait);
  if (std::string(test.name) == "cut-without-notice") relay.wire->shutdownWrite();
  else if (std::string(test.name).starts_with("cut")) relay.target->shutdownWrite();
  Message script;
  receive(*relay.script, script).wait(wait);
  KJ_REQUIRE(script.head.starts_with("HTTP/1.1 200 "), script.head.c_str());
  check(test, script);
  if (std::string(test.name) == "whole-length") KJ_REQUIRE(memory->peak()[EGRESS] == 10);
  if (std::string(test.name) == "empty-length") KJ_REQUIRE(memory->peak()[EGRESS] == HOST_BYTES);
}

// The script's body on its way to the target. The node sees only the runtime's connection: it ends for writing, is
// lost (`cut-connection`) or falls silent in the middle of the body. When the script's own body stream fails, the
// runtime itself sends the end mark, which is a whole body to the node; no case here stands for that.
void uploadBody(const BodyCase& test, TargetIdentity* identity = nullptr) {
  auto memory = std::make_shared<NativeExecutionByteBudget>(2 * 65536);
  BodyRelay relay(reachesLimit(test), {}, false, identity, memory);
  auto& wait = relay.io.waitScope;
  relay.serve();
  relay.sendRequest("POST", kj::str(test.header, "\r\n\r\n", test.sent));
  Message target;
  kj::Promise<void> answer = kj::READY_NOW;
  if (std::string(test.name).starts_with("pause")) {
    // The wait for an answer has the same limit and began earlier. Only a target that answers first, and keeps
    // sending, lets the upload reach its own limit while the exchange goes on. It stops only once it sees the cut.
    answer = [](kj::AsyncIoStream& stream, const Message& upload, kj::Timer& timer) -> kj::Promise<void> {
      co_await stream.write("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"_kjb);
      while (!upload.closed) {
        co_await timer.afterDelay(BodyRelay::LIMIT / 5);
        co_await stream.write("1\r\n.\r\n"_kjb);
      }
      co_await stream.write("0\r\n\r\n"_kjb);
    }(*relay.target, target, relay.timer).eagerlyEvaluate(nullptr);
  }
  auto received = receive(*relay.target, target).eagerlyEvaluate(nullptr);
  if (std::string(test.name).starts_with("cut")) {
    while (target.body != test.received) relay.timer.afterDelay(kj::MILLISECONDS).wait(wait);
    if (std::string(test.name) == "cut-connection") relay.script = nullptr;
    else relay.script->shutdownWrite();
  }
  received.wait(wait);
  KJ_REQUIRE(target.head.starts_with("POST / "), target.head.c_str());
  check(test, target);
  if (std::string(test.name) == "pause") KJ_REQUIRE(memory->peak()[EGRESS] == 2 * 65536);
  if (std::string(test.name) == "pause-length") KJ_REQUIRE(memory->peak()[EGRESS] == 65536 + 20);
  if (!test.whole && relay.script.get() != nullptr) {
    // The end of the upload's direction leaves the other one open: the target's answer still reaches the script.
    if (std::string(test.name).starts_with("cut"))
      relay.target->write("HTTP/1.1 400 Bad Request\r\nContent-Length: 2\r\n\r\nno"_kjb).wait(wait);
    Message script;
    receive(*relay.script, script).wait(wait);
    KJ_REQUIRE(script.body.ends_with(script.head.starts_with("HTTP/1.1 400 ") ? "no" : "0\r\n\r\n"),
        script.head.c_str(), script.body.c_str());
  } else if (test.whole) {
    relay.target->write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"_kjb).wait(wait);
    Message script;
    receive(*relay.script, script).wait(wait);
    KJ_REQUIRE(script.head.starts_with("HTTP/1.1 200 ") && script.body == "ok", script.head.c_str());
  }
}

// An outbound Worker's answer to the script, from a service of this process or over the RPC that carries it in a
// node. The RPC keeps the stream open until the call returns, so there `call-never-ends` is a pause, not an end.
void outboundBody(const BodyCase& test, bool overRpc) {
  const std::string name = test.name, header = test.header;
  kj::Maybe<uint64_t> length;
  if (header.starts_with("Content-Length: ")) length = std::stoul(header.substr(16));
  const std::string bytes = name.starts_with("empty") ? "" : "0123456789";
  kj::Timer* timer = nullptr;
  const kj::HttpHeaderTable* table = nullptr;
  BodyRelay relay(reachesLimit(test), [&](const kj::HttpHeaders&, kj::HttpService::Response& response)
      -> kj::Promise<void> {
    auto output = response.send(200, "OK", kj::HttpHeaders(*table), length);
    if (!bytes.empty()) co_await output->write(kj::StringPtr(bytes.c_str()).asBytes());
    if (test.whole && !name.starts_with("call")) co_return;
    if (name.starts_with("pause")) co_await kj::Promise<void>(kj::NEVER_DONE);
    co_await timer->afterDelay(BodyRelay::LIMIT / 10);
    if (name == "call-fails-after-stream" || test.whole) {
      output = nullptr;
      co_await timer->afterDelay(BodyRelay::LIMIT / 10);
    }
    if (name == "call-ends-after-stream") co_return;
    if (name == "call-never-ends") co_await kj::Promise<void>(kj::NEVER_DONE);
    KJ_FAIL_REQUIRE("the outbound Worker's answer failed");
  }, overRpc);
  timer = &relay.timer;
  table = relay.table.get();
  auto& wait = relay.io.waitScope;
  relay.serve();
  relay.sendRequest("GET", "\r\n");
  Message script;
  receive(*relay.script, script).wait(wait);
  KJ_REQUIRE(script.head.starts_with("HTTP/1.1 200 "), script.head.c_str());
  check(test, script);
}

// The exchange is dropped in the middle of a body: no error passes through the relay, only its destruction.
void cancelledBody(const std::string& path) {
  auto memory = std::make_shared<NativeExecutionByteBudget>(2 * 65536);
  BodyRelay relay(false, path == "outbound" ? Policy::Handler([&relay](const kj::HttpHeaders&, kj::HttpService::Response& response)
      -> kj::Promise<void> {
    auto output = response.send(200, "OK", kj::HttpHeaders(*relay.table), kj::none);
    co_await output->write("0123456789"_kjb);
    co_await kj::Promise<void>(kj::NEVER_DONE);
  }) : Policy::Handler(), false, nullptr, memory);
  class Upload final: public kj::AsyncInputStream {
  public:
    kj::Promise<size_t> tryRead(void* buffer, size_t, size_t) override {
      if (sent) return kj::NEVER_DONE;
      sent = true;
      memcpy(buffer, "0123456789", 10);
      return size_t(10);
    }
  private:
    bool sent = false;
  } upload;
  kj::NullStream none;
  auto& wait = relay.io.waitScope;
  auto headers = sourceHeaders(*relay.table, false);
  Capture response;
  Message target;
  const bool uploads = path == "upload";
  auto received = receive(*relay.target, target).eagerlyEvaluate(nullptr);
  auto exchange = relay.service.request(uploads ? kj::HttpMethod::POST : kj::HttpMethod::GET, "http://1.1.1.1/", headers,
      uploads ? static_cast<kj::AsyncInputStream&>(upload) : none, response).eagerlyEvaluate(nullptr);
  if (path == "response")
    relay.target->write("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\na\r\n0123456789\r\n"_kjb).wait(wait);
  while (uploads ? target.body.empty() : response.bytes.empty()) relay.timer.afterDelay(kj::MILLISECONDS).wait(wait);
  KJ_REQUIRE(!response.ended && !response.aborted && !target.closed);
  KJ_REQUIRE(memory->snapshot()[EGRESS] == 65536 + (uploads ? HOST_BYTES : 0));
  exchange = nullptr;
  KJ_REQUIRE(memory->snapshot()[EGRESS] == 0);
  if (uploads) {
    received.wait(wait);
    KJ_REQUIRE(target.closed && target.body == "a\r\n0123456789\r\n", target.body.c_str());
  } else {
    KJ_REQUIRE(response.aborted && !response.ended && response.bytes == "0123456789");
  }
}

void relayedBody(const std::string& path, const std::string& name) {
  if (path.ends_with("-tls")) {
    TargetIdentity identity;
    if (path == "response-tls") responseBody(bodyCase(name), false, &identity);
    else uploadBody(bodyCase(name), &identity);
  } else if (name == "cancelled") cancelledBody(path);
  else if (path == "response" || path == "refused-upgrade") responseBody(bodyCase(name), path == "refused-upgrade");
  else if (path == "upload") uploadBody(bodyCase(name));
  else if (path == "outbound" || path == "outbound-rpc") outboundBody(bodyCase(name), path == "outbound-rpc");
  else KJ_FAIL_REQUIRE("unknown relay path", path.c_str());
}

// A bodyless GET waiting for the origin retains the forwarded header strings.
// Exercise an exact fit, a shortfall before dialing, and every way out of the wait.
void pendingHeaders() {
  enum End { HOST_ONLY, EXTRA, REFUSED_HEADER, REFUSED_UPLOAD, FAILED, CANCELLED };
  for (auto end : {HOST_ONLY, EXTRA, REFUSED_HEADER, REFUSED_UPLOAD, FAILED, CANCELLED}) {
    const size_t bytes = HOST_BYTES + (end == HOST_ONLY ? 0 : sizeof("X-Test") + sizeof("forwarded"));
    auto memory = std::make_shared<NativeExecutionByteBudget>(bytes - (end == REFUSED_HEADER));
    BodyRelay relay(false, {}, false, nullptr, memory);
    auto& wait = relay.io.waitScope;
    auto headers = sourceHeaders(*relay.table, false);
    headers.setPtr(kj::HttpHeaderId::HOST, "ignored.example");
    if (end != HOST_ONLY) headers.addPtrPtr("X-Test", "forwarded");
    kj::NullStream empty;
    auto upload = kj::newOneWayPipe(uint64_t{1});
    Capture response;
    Message target;
    auto reading = receive(*relay.target, target).eagerlyEvaluate(nullptr);
    auto exchange = relay.service.request(end == REFUSED_UPLOAD ? kj::HttpMethod::POST : kj::HttpMethod::GET,
        "http://1.1.1.1/", headers, end == REFUSED_UPLOAD ? *upload.in : static_cast<kj::AsyncInputStream&>(empty),
        response).eagerlyEvaluate(nullptr);
    if (end == REFUSED_HEADER || end == REFUSED_UPLOAD) {
      relay.timer.timeoutAfter(3 * kj::SECONDS, kj::mv(exchange)).wait(wait);
      KJ_REQUIRE(!relay.network.dialled() && response.status == 502);
      KJ_REQUIRE(response.error == "EGRESS_FAILED: node egress memory", response.error.c_str());
      KJ_REQUIRE(memory->peak()[EGRESS] == (end == REFUSED_HEADER ? 0 : bytes));
    } else {
      const auto until = relay.timer.now() + 3 * kj::SECONDS;
      while (target.head.empty()) {
        KJ_REQUIRE(relay.timer.now() < until && !target.closed);
        relay.timer.afterDelay(kj::MILLISECONDS).wait(wait);
      }
      KJ_REQUIRE(target.head.find("Host: 1.1.1.1\r\n") != std::string::npos, target.head.c_str());
      KJ_REQUIRE(target.head.find("ignored.example") == std::string::npos);
      KJ_REQUIRE(target.head.find("x-coworkerd-egress") == std::string::npos);
      if (end != HOST_ONLY) KJ_REQUIRE(target.head.find("X-Test: forwarded\r\n") != std::string::npos);
      KJ_REQUIRE(response.status == 0 && memory->snapshot()[EGRESS] == bytes);
      if (end == CANCELLED) {
        exchange = nullptr;
      } else {
        if (end == FAILED) relay.target->shutdownWrite();
        else relay.target->write("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"_kjb).wait(wait);
        relay.timer.timeoutAfter(3 * kj::SECONDS, kj::mv(exchange)).wait(wait);
        KJ_REQUIRE(response.status == (end == FAILED ? 502u : 200u));
      }
    }
    KJ_REQUIRE(memory->snapshot()[EGRESS] == 0);
  }
}

// A non-101 response still needs an ordinary HTTP body. Decline before
// forwarding headers if the actual buffer would exceed the shared capacity.
void refusedBodyCapacity() {
  auto memory = std::make_shared<NativeExecutionByteBudget>(9);
  BodyRelay relay(false, {}, false, nullptr, memory);
  auto& wait = relay.io.waitScope;
  relay.serve();
  relay.sendRequest("GET", "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n"
      "Sec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n\r\n");
  relay.target->write("HTTP/1.1 400 Bad Request\r\nContent-Length: 10\r\n\r\n0123456789"_kjb).wait(wait);
  Message script;
  relay.timer.timeoutAfter(5 * kj::SECONDS, receive(*relay.script, script)).wait(wait);
  KJ_REQUIRE(script.head.starts_with("HTTP/1.1 502 "), script.head.c_str());
  KJ_REQUIRE(script.head.find("EGRESS_FAILED: node egress memory") != std::string::npos, script.head.c_str());
  KJ_REQUIRE(memory->snapshot()[EGRESS] == 0);
}

void policyBodyCapacity() {
  for (bool overRpc : {false, true}) {
    auto memory = std::make_shared<NativeExecutionByteBudget>(9);
    BodyRelay relay(false, [&relay](const kj::HttpHeaders&, kj::HttpService::Response& response)
        -> kj::Promise<void> {
      auto output = response.send(200, "OK", kj::HttpHeaders(*relay.table), uint64_t(10));
      co_await output->write("0123456789"_kjb);
    }, overRpc, nullptr, memory);
    Capture response;
    kj::NullStream body;
    auto headers = sourceHeaders(*relay.table, false);
    relay.timer.timeoutAfter(3 * kj::SECONDS,
        relay.service.request(kj::HttpMethod::GET, "http://1.1.1.1/", headers, body, response)).wait(relay.io.waitScope);
    KJ_REQUIRE(response.status == 502 && response.error == "EGRESS_FAILED: node egress memory", response.error.c_str());
    KJ_REQUIRE(memory->snapshot()[EGRESS] == 0);
  }
}

void upgradedCapacity() {
  auto memory = std::make_shared<NativeExecutionByteBudget>(4096);
  BodyRelay relay(false, {}, false, nullptr, memory);
  auto& wait = relay.io.waitScope;
  Policy echo([&](const kj::HttpHeaders&, kj::HttpService::Response& response) -> kj::Promise<void> {
    auto socket = response.acceptWebSocket(kj::HttpHeaders(*relay.table));
    auto message = co_await socket->receive();
    co_await socket->send(message.get<kj::String>().asArray());
    co_await kj::Promise<void>(kj::NEVER_DONE);
  });
  kj::HttpServer target(relay.timer, *relay.table, echo);
  auto serving = target.listenHttp(kj::mv(relay.target)).eagerlyEvaluate(nullptr);
  relay.serve();
  class Entropy final: public kj::EntropySource {
    void generate(kj::ArrayPtr<kj::byte> buffer) override { std::memset(buffer.begin(), 7, buffer.size()); }
  } entropy;
  auto client = kj::newHttpClient(*relay.table, *relay.script, {.entropySource = entropy});
  auto headers = sourceHeaders(*relay.table, false);
  headers.set(kj::HttpHeaderId::HOST, kj::str("1.1.1.1"));
  auto response = relay.timer.timeoutAfter(5 * kj::SECONDS,
      client->openWebSocket("http://1.1.1.1/", headers)).wait(wait);
  KJ_REQUIRE(response.statusCode == 101 && memory->snapshot()[EGRESS] == 0);
  const auto handshake = memory->peak()[EGRESS];
  KJ_REQUIRE(handshake == HOST_BYTES);
  auto& socket = *response.webSocketOrBody.get<kj::Own<kj::WebSocket>>();
  socket.send(kj::StringPtr("echo").asArray()).wait(wait);
  auto message = relay.timer.timeoutAfter(5 * kj::SECONDS, socket.receive()).wait(wait);
  KJ_REQUIRE(message.get<kj::String>() == "echo");
  KJ_REQUIRE(memory->peak()[EGRESS] > handshake);
  // Masked binary frame, 1024 bytes declared, only its first byte sent. The
  // decoder must hold its buffer while stalled and release it on cancellation.
  relay.script->write("\x82\xfe\x04\x00\x01\x02\x03\x04x"_kjb).wait(wait);
  auto until = relay.timer.now() + 5 * kj::SECONDS;
  while (memory->snapshot()[EGRESS] < 1024) {
    KJ_REQUIRE(relay.timer.now() < until);
    relay.timer.afterDelay(kj::MILLISECONDS).wait(wait);
  }
  relay.serving = nullptr;
  KJ_REQUIRE(memory->snapshot()[EGRESS] == 0);
}

void heldSocket() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  for (bool before: {false, true}) {
    InvocationLeaseState lease{"tree", {1, 1}, 0, 30000, {}, "fixture"};
    lease.executionSource = InvocationExecutionSource{"customer/api", "v2", "copy", 1};
    const EgressInvocation event{*lease.executionSource, "socket", false, false};
    auto account = lease.budget.share();
    account->onMessage();
    if (before) { KJ_REQUIRE(lease.budget.debit(false) == BudgetDebit::charged); }
    EnqueuedDebit submitted(account, false);
    account->onMessage();
    InvocationLeaseState other{"tree", {1, 1}, 0, 30000, {}, "fixture"};
    other.executionSource = lease.executionSource;
    other.budget.share();
    KJ_REQUIRE(debitEgressEvent(event, &other, false, false, 1, &submitted) == EgressDebit::expired);
    KJ_REQUIRE(debitEgressEvent(event, &lease, false, true, 1, &submitted) == EgressDebit::outboundUnavailable);
    const auto decision = before ? EgressDebit::exhausted : EgressDebit::charged;
    KJ_REQUIRE(debitEgressEvent(event, &lease, false, false, 1, &submitted) == decision);
    KJ_REQUIRE(debitEgressEvent(event, &lease, false, false, 1, &submitted) == EgressDebit::expired);
    KJ_REQUIRE(account->balance().subrequests == 1 && other.budget.balance().subrequests == 1);
  }
  for (const bool abandoned: {false, true}) {
    InvocationLeases leases(timer);
    InvocationLeaseState original{"tree", {5, 1}, 2, 30'000, {}, "fixture"};
    original.executionSource = InvocationExecutionSource{"customer/api", "v2", "copy", 1};
    auto http = std::make_shared<RequestLease>(timer);
    original.requestLease = http;
    const auto generation = leases.add("socket", std::move(original));
    leases.holdBudget("socket", generation);
    leases.holdSocket("socket", generation, 30'000);
    auto* lease = leases.find("socket");
    const EgressInvocation event{*lease->executionSource, "socket", false, false};
    http->beginDrain();
    timer.advanceTo(timer.now() + 40 * kj::SECONDS);
    KJ_REQUIRE(http->whenClosed().poll(wait));
    KJ_REQUIRE(lease->held && !lease->requestLease && lease->live(40'000));
    for (bool attached : {false, true}) {
      KJ_REQUIRE(debitEgressEvent(event, lease, attached, false, 40'000) == EgressDebit::charged);
    }
    KJ_REQUIRE(lease->budget.remaining == 3);
    // A fetch can reach CONTROL before the progress notification. The
    // notification must not refill twice after that fetch consumed credit.
    auto reports = WebSocketPolicyReports::reserve(std::make_shared<NativeExecutionByteBudget>(4096));
    for (uint64_t sequence: {1u, 2u}) {
      while (lease->budget.remaining) {
        KJ_REQUIRE(debitEgressEvent(event, lease, true, false, 40'000) == EgressDebit::charged);
      }
      KJ_REQUIRE(reports->publish({sequence, timer.now()}));
      auto frame = reports->publishedFrame();
      using Result = InvocationLeases::SocketMessage;
      KJ_REQUIRE(leases.receiveSocketProgress("socket", generation, frame.sequence, 70'000, [] {}) != Result::STALE);
      KJ_REQUIRE(debitEgressEvent(event, lease, true, false, 40'000) == EgressDebit::charged);
      KJ_REQUIRE(leases.receiveSocketProgress("socket", generation, sequence, 70'000, [] {}) == Result::STALE);
      KJ_REQUIRE(lease->budget.remaining == 4);
    }
    KJ_REQUIRE(debitEgressEvent(event, lease, false, false, 40'000) == EgressDebit::charged);
    const auto limits = outboundDeadlines(event, *lease, 40'000, 30'000, 100'000);
    KJ_REQUIRE(limits.preparation == 70'000 && limits.headers == 100'000);

    KJ_REQUIRE(!lease->requestLease, "accounting alone does not own a socket task");
    auto connection = leases.shareTaskLease(*lease);
    leases.releaseSocket("socket", generation, timer.now(), 40'000, abandoned);
    KJ_REQUIRE(!lease->held && lease->socketDraining && connection->wasAbandoned() == abandoned);
    for (bool attached : {false, true}) {
      KJ_REQUIRE(debitEgressEvent(event, lease, attached, false, 40'000) == EgressDebit::charged);
    }
    KJ_REQUIRE(lease->budget.remaining == 1, "drain uses the remaining event budget without refilling it");
    const auto draining = outboundDeadlines(event, *lease, 40'000, 30'000, 100'000);
    KJ_REQUIRE(draining.preparation == 70'000 && draining.headers == 70'000);
    timer.advanceTo(timer.now() + 29 * kj::SECONDS);
    leases.releaseSocket("socket", generation, timer.now(), 69'000, !abandoned);
    const auto repeated = outboundDeadlines(event, *lease, 69'000, 30'000, 100'000);
    KJ_REQUIRE(repeated.preparation == 70'000 && repeated.headers == 70'000);
    KJ_REQUIRE(leases.expire(69'999) == 0);
    timer.advanceTo(timer.now() + kj::SECONDS);
    KJ_REQUIRE(connection->whenClosed().poll(wait));
    for (bool attached : {false, true}) {
      KJ_REQUIRE(debitEgressEvent(event, lease, attached, false, 70'000) == EgressDebit::expired);
    }
    KJ_REQUIRE(lease->budget.remaining == 1, "expired calls do not spend or restore budget");
    KJ_REQUIRE(leases.expire(70'000) == 1 && leases.find("socket") == nullptr);
    KJ_REQUIRE(!leases.releaseBudget("socket", generation, 70'000));
  }
}

void deadlines() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  InvocationLeaseState lease{"tree", {3, 0}, 0, 30'000, {}, "fixture"};
  lease.requestLease = std::make_shared<RequestLease>(timer);
  EgressInvocation event{{"customer/api", "v1", "copy", 1}, "event", false, false};
  auto limits = outboundDeadlines(event, lease, 0, 30'000, 120'000);
  KJ_REQUIRE(limits.preparation == 30'000 && limits.headers == 120'000);
  timer.advanceTo(timer.now() + 40 * kj::SECONDS);
  KJ_REQUIRE(!lease.requestLease->isClosed() && limits.headers > 40'000,
      "a live request's response-header budget outlasts preparation");
  event.durable = true;
  event.actorOwned = true;
  limits = outboundDeadlines(event, lease, 40'000, 30'000, 160'000);
  KJ_REQUIRE(limits.preparation == 70'000 && limits.headers == 160'000);
  event.actorOwned = false;
  lease.requestLease->startFixed(10 * kj::SECONDS);
  limits = outboundDeadlines(event, lease, 40'000, 30'000, 160'000);
  KJ_REQUIRE(limits.preparation == 50'000 && limits.headers == 50'000,
      "the event's own remaining deadline bounds both phases");
  lease.requestLease.reset();
  lease.expiresAtMonotonicMs = 45'000;
  limits = outboundDeadlines(event, lease, 40'000, 30'000, 160'000);
  KJ_REQUIRE(limits.preparation == 45'000 && limits.headers == 45'000);
  event.actorOwned = true;
  limits = outboundDeadlines(event, lease, 40'000, 30'000, 41'000);
  KJ_REQUIRE(limits.preparation == 41'000 && limits.headers == 41'000,
      "preparation never extends the original egress deadline");
}

void actorBudget() {
  auto io = kj::setupAsyncIo();
  NoNetwork network;
  kj::HttpHeaderTable table;
  EgressConfig config;
  config.systemTrustStore = false;
  for (bool attached : {false, true}) {
    for (const std::string kind : {"live", "exhausted", "expired", "missing", "closed", "mismatch"}) {
      InvocationLeaseState lease{"event-tree", InvocationBudget{3, 0}, 7,
          kind == "expired" ? 100.0 : 101.0, {}, "fixture"};
      lease.executionSource = InvocationExecutionSource{"customer/actor", "v1", "copy", 1};
      lease.budgetHeld = true;
      if (kind == "exhausted") lease.budget.remaining = 0;
      if (kind == "mismatch") lease.executionSource->version = "other";
      if (kind == "closed") {
        lease.requestLease = std::make_shared<RequestLease>(io.provider->getTimer());
        lease.requestLease->close();
      }
      unsigned policies = 0;
      std::optional<EgressCharge> admission;
      EgressService service(config, "fixture", network, io.provider->getTimer(), table,
          [] { return std::vector<std::string>{}; },
          [](const std::string& token) -> std::optional<EgressSource> {
            if (token == "fixture") return EgressSource{"copy", 1, true};
            return std::nullopt;
          }, [&](const EgressInvocation&) {
            EgressRoute route;
            route.charge = [&](const EgressInvocation& invocation) {
              admission = debitEgressActor(invocation, kind == "missing" ? nullptr : &lease,
                  attached, false, 100, attached ? std::optional(InvocationBudget{3, 0}) : std::nullopt);
              // End the event between debit and dispatch. Its payer must not change.
              lease.expiresAtMonotonicMs = 99;
              return *admission;
            };
            if (attached) {
              route.policy = [&](std::shared_ptr<OutboundEgressOperation>, double, const EgressCharge& charged) {
                ++policies;
                KJ_REQUIRE(charged.actorBudget.has_value());
                KJ_REQUIRE(charged.actorBudget->remaining == (kind == "live" ? 3 : 2));
                return EgressPolicyDispatch{kj::heap<Policy>([&](const kj::HttpHeaders&, kj::HttpService::Response& response)
                    -> kj::Promise<void> {
                  auto output = response.send(200, "OK", kj::HttpHeaders(table), uint64_t{0});
                  co_return;
                }), "v1"};
              };
            }
            return route;
          });
      auto updates = service.run().eagerlyEvaluate(nullptr);
      kj::HttpHeaders headers(table);
      headers.add("x-coworkerd-egress-source", kj::str(
          "fixture {\"workerId\":\"customer/actor\",\"versionId\":\"v1\",\"invocationId\":\"",
          kind == "missing" ? "" : "event", "\",\"actorOwned\":true}"));
      kj::NullStream body;
      Capture response;
      service.request(kj::HttpMethod::GET, "http://127.0.0.1/", headers, body, response).wait(io.waitScope);
      KJ_REQUIRE(admission.has_value());
      if (kind == "exhausted") {
        KJ_REQUIRE(response.status == 429 && admission->result == EgressDebit::exhausted);
        KJ_REQUIRE(lease.budget.remaining == 0 && policies == 0);
      } else if (kind == "mismatch") {
        KJ_REQUIRE(response.status == 403 && admission->result == EgressDebit::unknownSource);
        KJ_REQUIRE(lease.budget.remaining == 3 && policies == 0);
      } else {
        KJ_REQUIRE(admission->result == EgressDebit::charged);
        KJ_REQUIRE(lease.budget.remaining == (kind == "live" ? 2 : 3));
        KJ_REQUIRE(response.status == (attached ? 200 : 403));
        KJ_REQUIRE(policies == (attached ? 1 : 0));
        KJ_REQUIRE(admission->actorBudget.has_value() == attached);
      }
      KJ_REQUIRE(network.resolutions == 0 && network.connections == 0);
    }
  }
}

void sourceOwnership() {
  auto io = kj::setupAsyncIo();
  NoNetwork network;
  kj::HttpHeaderTable table;
  EgressConfig config;
  config.systemTrustStore = false;
  config.mode = "off";
  struct Case { bool durable; const char* fields; bool accepted; };
  for (const auto& test : {
      Case{true, "\"invocationId\":\"\",\"actorOwned\":true", true},
      Case{false, "\"invocationId\":\"\",\"actorOwned\":true", false},
      Case{true, "\"invocationId\":\"event\",\"actorOwned\":true", true},
      Case{true, "\"invocationId\":\"event\",\"actorOwned\":false", true},
      Case{false, "\"invocationId\":\"event\",\"actorOwned\":false", true},
      Case{true, "\"invocationId\":\"event\"", true},
      Case{true, "\"actorOwned\":\"true\"", false},
      Case{true, "\"actorOwned\":true,\"actorOwned\":true", false}}) {
    EgressService service(config, "fixture", network, io.provider->getTimer(), table,
        [] { return std::vector<std::string>{}; },
        [&](const std::string& token) -> std::optional<EgressSource> {
          if (token == "fixture") return EgressSource{"copy", 1, test.durable};
          return std::nullopt;
        }, [](const EgressInvocation&) -> EgressRoute {
          KJ_FAIL_REQUIRE("mode-off must not debit or dispatch");
        });
    kj::HttpHeaders headers(table);
    headers.add("x-coworkerd-egress-source", kj::str(
        "fixture {\"workerId\":\"customer/actor\",\"versionId\":\"v1\",", test.fields, "}"));
    kj::NullStream body;
    Capture response;
    service.request(kj::HttpMethod::GET, "http://unresolved.invalid/", headers, body, response).wait(io.waitScope);
    KJ_REQUIRE(response.status == 403);
    KJ_REQUIRE(response.error == (test.accepted ? "EGRESS_DENIED: mode-off" : "EGRESS_DENIED: unknown-source"),
        test.fields, response.error.c_str());
  }
  KJ_REQUIRE(network.resolutions == 0 && network.connections == 0);
}

// ---- Where fetch() reaches (egress-address-table.h) -----------------------------------------------------------
struct Destinations {
  explicit Destinations(bool grant, egress::Lookup lookup,
      std::vector<std::string> endpoints = egress::table::clusterEndpoints())
      : io(kj::setupAsyncIo()), service(configuration(), "fixture", network, io.provider->getTimer(), headers,
            [endpoints = std::move(endpoints)] { return endpoints; }, process, [grant](const EgressInvocation&) {
              EgressRoute route;
              route.charge = [](const EgressInvocation&) { return EgressDebit::charged; };
              route.privateNetwork = grant;
              return route;
            }, {}, {}, {}, std::move(lookup)),
        updates(service.run().eagerlyEvaluate(nullptr)) {}
  static EgressConfig configuration() {
    EgressConfig config;
    config.systemTrustStore = false;
    config.dnsCacheMs = 0;
    config.clusterAddresses = egress::table::configuredClusterAddresses();
    return config;
  }
  // The refusal's name, "" when the request got as far as the dialling, which connects to nothing here.
  std::string fetch(const std::string& authority) {
    network.dialled.clear();
    kj::NullStream body;
    Capture response;
    service.request(kj::HttpMethod::GET, kj::str("http://", authority.c_str(), "/"), sourceHeaders(headers, false),
        body, response).wait(io.waitScope);
    if (response.error == "EGRESS_FAILED: connect") {
      KJ_REQUIRE(!network.dialled.empty() && response.status == 502, authority.c_str());
      return "";
    }
    KJ_REQUIRE(network.dialled.empty(), "a refused destination was dialled", authority.c_str(), response.error.c_str());
    KJ_REQUIRE(response.error.starts_with("EGRESS_DENIED: ") && response.status == 403,
        authority.c_str(), response.error.c_str());
    return response.error.substr(strlen("EGRESS_DENIED: "));
  }
  kj::AsyncIoContext io;
  kj::HttpHeaderTable headers;
  egress::table::DialRecorder network;
  EgressService service;
  kj::Promise<void> updates;
};

void addresses(bool grant) {
  egress::table::Names names;
  Destinations destinations(grant, names.lookup());
  for (const auto& row : egress::table::rows()) {
    const auto& expected = grant ? row.withGrant : row.withoutGrant;
    names.addresses["tenant.test"] = {row.address};
    for (const std::string host : {egress::table::asHost(row.address), std::string("tenant.test"), std::string("Tenant.Test.")}) {
      names.asked.erase("tenant.test");
      const auto refused = destinations.fetch(host);
      KJ_REQUIRE(refused == expected, host.c_str(), row.address.c_str(), grant, refused.c_str(), expected.c_str());
      KJ_REQUIRE(names.asked["tenant.test"] == (host[0] == 't' || host[0] == 'T' ? 1u : 0u), "one lookup for a name", host.c_str());
      if (expected.empty()) {
        const auto text = egress::parseIp(row.address).value().text() + " 80";
        KJ_REQUIRE(destinations.network.dialled == std::vector<std::string>{text}, "the checked address is dialled", host.c_str());
      }
    }
    // A name with a permitted and a refused address is refused, in either order.
    if (expected.empty()) continue;
    for (const auto& both : {std::vector<std::string>{"1.1.1.1", row.address}, std::vector<std::string>{row.address, "1.1.1.1"}}) {
      names.addresses["tenant.test"] = both;
      const auto refused = destinations.fetch("tenant.test");
      KJ_REQUIRE(refused == expected, row.address.c_str(), refused.c_str(), expected.c_str());
    }
  }
  // A cluster address is refused on every port, not only on its own.
  for (const std::string port : {"80", "443", "5432", "8934", "8940", "9000"})
    for (const auto& endpoint : {egress::table::CLUSTER_NODE, egress::table::CLUSTER_STORE, egress::table::CLUSTER_CONTROL_PLANE,
             egress::table::CLUSTER_CONTROL_NAME, egress::table::CLUSTER_CONTROL_NAMED})
      KJ_REQUIRE(destinations.fetch(std::string(endpoint) + ":" + port) == "cluster", endpoint, port.c_str());
  const auto own = destinations.fetch("[::1]");
  KJ_REQUIRE(own == "cluster" || own == "loopback", own.c_str());  // a host without IPv6 has no such interface
}

// Entries of the operator's list: one that is not valid stops the start, and the check reports it with the same words.
void clusterEntries() {
  for (const std::string entry : {"5.6.7.4", "5.6.8.0/24", "10.1.2.3/8", "2600::5", "[2600::5]", "[fd00:1::5]:8930", "2600:1234:1::/48", "::ffff:5.6.7.6", "10.0.0.5:8934",
           "control-plane", "control-plane:8940", "cp.example.com", "CP.Example.com:443", "node-1.internal.", "node_1", "n1.example.c0m"}) {
    EgressConfig config = Destinations::configuration();
    config.clusterAddresses = {entry};
    EgressService::check(config);
  }
  const std::string without = "write the host alone", port = " is no port from 1 to 65535; write the host alone or HOST:PORT: ",
      neither = "it is neither an address nor a name; write every address as an entry of its own, or a network such as 10.0.0.0/24",
      brackets = "write an IPv6 address alone or as [ADDRESS]:PORT", network = "it is no network; write ADDRESS/BITS, such as 10.0.0.0/24",
      any = "write an address, a network such as 10.0.0.0/24, or a name, with or without a port";
  for (const auto& [entry, advice] : std::vector<std::pair<std::string, std::string>>{
           {"https://cp.example.com", "it is a URL; " + without + ": cp.example.com"},
           {"http://10.0.0.5:9000/bucket", "it is a URL; " + without + ": 10.0.0.5:9000"}, {"https://*.example.com", "it is a URL; " + without},
           {"10.0.0.1-10.0.0.9", neither}, {"10.0.0", neither}, {"10.0.0.256", neither}, {"10.0.0.5.6", neither}, {"10.0.0.5.", neither},
           {"node2.example:89340", "\"89340\"" + port + "node2.example"}, {"node2.example:abc", "\"abc\"" + port + "node2.example"},
           {"node2.example:8934/x", "\"8934/x\"" + port + "node2.example"}, {"10.0.0.5:0", "\"0\"" + port + "10.0.0.5"},
           {"node2.example:", "\"\"" + port + "node2.example"},
           {"[2600::5]:89340", brackets + ": 2600::5"}, {"[2600::5", brackets + ": 2600::5"}, {"[2600::5]/64", brackets + ": 2600::5"}, {"2600:1:2:3:4:5:6:7:8934", brackets + ": 2600:1:2:3:4:5:6:7"},
           {"10.0.0.0/33", network}, {"node2.example/24", network}, {"2600::5/200", network}, {"*.example.com", any}, {"", any}}) {
    EgressConfig config = Destinations::configuration();
    config.clusterAddresses = {"5.6.7.4", entry};
    auto io = kj::setupAsyncIo();
    egress::table::DialRecorder network;
    const std::string expected = "the entry \"" + entry + "\" of egress.clusterAddresses or COWORKERD_EGRESS_CLUSTER_ADDRESSES is not "
        "valid: " + advice;
    auto checked = KJ_ASSERT_NONNULL(kj::runCatchingExceptions([&] { EgressService::check(config); }), entry.c_str());
    auto started = KJ_ASSERT_NONNULL(kj::runCatchingExceptions([&] {
      egress::EgressDestinations(config, network, io.provider->getTimer(), [] { return std::vector<std::string>(); }, nullptr);
    }), entry.c_str());
    KJ_REQUIRE(checked.getDescription() == expected.c_str(), checked.getDescription(), expected.c_str());
    KJ_REQUIRE(cleanReason(started.getDescription().cStr()) == cleanReason(checked.getDescription().cStr()), started.getDescription());
  }
}

// The destinations alone, for what a refresh of the cluster's addresses does.
struct Refreshed {
  explicit Refreshed(egress::Lookup lookup, std::vector<std::string> endpoints)
      : io(kj::setupAsyncIo()), endpoints(std::move(endpoints)), destinations(EgressConfig{}, network, io.provider->getTimer(),
            [this] { return this->endpoints; }, nullptr, std::move(lookup)) {}
  // The refusal's reason, "connect" for a destination that was dialled.
  kj::Promise<std::string> open(std::string address, egress::EgressDestinations::View view = egress::EgressDestinations::View::BACKGROUND,
      std::string tenant = "a", kj::Duration limit = 5 * kj::SECONDS) {
    auto opened = co_await destinations.open(egress::parseAuthority(address).value(), 443, [](egress::Reach) { return std::string(); },
        io.provider->getTimer().now() + limit, view, tenant);
    co_return opened.reason;
  }
  kj::AsyncIoContext io;
  std::vector<std::string> endpoints;
  egress::table::DialRecorder network;
  egress::EgressDestinations destinations;
};

// A name of the cluster keeps the addresses that it had when a later lookup fails or gives none.
void unresolvedName() {
  egress::table::Names names;
  names.addresses["was.cluster.test"] = {"5.6.9.13"};
  Refreshed f(names.lookup(), {"gone.cluster.test", "was.cluster.test"});
  for (const std::string later : {"resolves", "fails", "is empty"}) {
    if (later == "fails") names.addresses.erase("was.cluster.test");
    if (later == "is empty") names.addresses["was.cluster.test"] = {};
    f.destinations.refreshCluster().wait(f.io.waitScope);
    f.destinations.markReady();
    KJ_REQUIRE(f.open("1.1.1.1").wait(f.io.waitScope) == "connect", later.c_str());
    KJ_REQUIRE(f.open("5.6.9.13").wait(f.io.waitScope) == "cluster", later.c_str());
  }
}

// Refreshes that are asked for at the same time are one, so no older answer takes the place of a newer one.
void oneRefresh() {
  using Answer = std::vector<egress::Address>;
  std::vector<kj::Own<kj::PromiseFulfiller<Answer>>> asked;
  Refreshed f([&](std::string, egress::Place) {
    auto pair = kj::newPromiseAndFulfiller<Answer>();
    asked.push_back(kj::mv(pair.fulfiller));
    return kj::mv(pair.promise);
  }, {"moving.cluster.test"});
  auto& wait = f.io.waitScope;
  const auto answer = [&](size_t at, const char* address) {
    wait.poll();
    asked.at(at)->fulfill(Answer{egress::parseIp(address).value()});
  };
  const auto refresh = [&] { return f.destinations.refreshCluster().eagerlyEvaluate(nullptr); };
  auto first = refresh();
  answer(0, "5.6.9.1");
  first.wait(wait);
  f.destinations.markReady();
  auto timed = refresh();
  f.endpoints.push_back("5.6.9.9:8934");
  auto raw = f.open("5.6.9.3", egress::EgressDestinations::View::CURRENT).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(f.open("5.6.9.1").wait(wait) == "cluster");
  auto again = refresh();
  wait.poll();
  KJ_REQUIRE(asked.size() == 2, "a refresh beside a running one", asked.size());
  answer(1, "5.6.9.2");
  timed.wait(wait);
  again.wait(wait);
  // That one began before the member joined: the raw connection waits for the next.
  wait.poll();
  KJ_REQUIRE(asked.size() == 3 && !raw.poll(wait));
  answer(2, "5.6.9.3");
  KJ_REQUIRE(raw.wait(wait) == "cluster" && f.open("5.6.9.3").wait(wait) == "cluster" && f.open("5.6.9.9").wait(wait) == "cluster");
  KJ_REQUIRE(f.open("5.6.9.2").wait(wait) == "connect" && asked.size() == 3);
}

// The cluster's names have lookup places of their own, and a tenant at most eight of the others. A lookup holds its place
// until the resolver has answered, whoever still waits for it.
void lookupPlaces() {
  using Answer = std::vector<egress::Address>;
  using View = egress::EgressDestinations::View;
  struct Asked { std::string host; egress::Place place; kj::Own<kj::PromiseFulfiller<Answer>> answer; };
  std::vector<Asked> slow;
  std::map<std::string, unsigned> asked;
  Refreshed f([&](std::string host, egress::Place place) -> kj::Promise<Answer> {
    ++asked[host];
    KJ_REQUIRE(host != "broken.test", "no thread");
    if (!host.starts_with("slow-")) return Answer{egress::parseIp(host == "store.cluster.test" ? "5.6.9.1" : "1.1.1.1").value()};
    auto pair = kj::newPromiseAndFulfiller<Answer>();
    slow.push_back({host, std::move(place), kj::mv(pair.fulfiller)});
    return kj::mv(pair.promise);
  }, {"https://store.cluster.test/bucket"});
  auto& wait = f.io.waitScope;
  const auto pause = [&](uint64_t ms) { f.io.provider->getTimer().afterDelay(ms * kj::MILLISECONDS).wait(wait); };
  const auto dns = [&](const std::string& text) { return f.destinations.dnsJson().find(text) != std::string::npos; };
  const auto answer = [&](size_t at) {
    slow.at(at).answer->fulfill(Answer{egress::parseIp("1.1.1.1").value()});
    slow.erase(slow.begin() + at);
    pause(30);
  };
  f.destinations.refreshCluster().wait(wait);
  f.destinations.markReady();
  kj::Vector<kj::Promise<std::string>> held;
  for (unsigned i = 0; i < 200; ++i)
    held.add(f.open("slow-" + std::to_string(i) + ".test", i % 2 ? View::CURRENT : View::BACKGROUND, "a", 60 * kj::SECONDS).eagerlyEvaluate(nullptr));
  pause(30);
  KJ_REQUIRE(slow.size() == 8 && slow[7].host == "slow-7.test", slow.size());
  for (const auto view : {View::BACKGROUND, View::CURRENT}) {
    KJ_REQUIRE(f.open("other.test", view, "b").wait(wait) == "connect" && f.open("1.1.1.1", view, "b").wait(wait) == "connect");
    f.endpoints.push_back("5.6.9.9:8934");
    KJ_REQUIRE(f.open("5.6.9.1", view, "b").wait(wait) == "cluster");
  }
  f.destinations.refreshCluster().wait(wait);
  KJ_REQUIRE(asked["store.cluster.test"] >= 3 && dns("\"resolverThreads\":8,") && dns("\"resolverTenants\":1}"));
  // In their order, one for one.
  answer(0);
  KJ_REQUIRE(held[0].wait(wait) == "connect" && slow.size() == 8 && slow[7].host == "slow-8.test");
  // One that waits leaves at its own time, and takes no place with it.
  KJ_REQUIRE(f.open("slow-late.test", View::CURRENT, "a", 50 * kj::MILLISECONDS).wait(wait) == "timeout" && !asked.contains("slow-late.test"));
  // Nobody waits any more, and the eight still run.
  held.clear();
  KJ_REQUIRE(f.open("quick.test", View::BACKGROUND, "a", 50 * kj::MILLISECONDS).wait(wait) == "timeout" && dns("\"resolverThreads\":8,"));
  slow.clear();
  KJ_REQUIRE(f.open("quick.test").wait(wait) == "connect" && f.open("broken.test").wait(wait) == "dns");
  KJ_REQUIRE(dns("\"resolverThreads\":0,") && dns("\"resolverTenants\":0}"));
  // Thirty-two in all. The next free place is for the tenant that holds the fewest.
  for (const std::string tenant : {"c", "d", "e", "g", "h"})
    for (unsigned i = 0; i < 10; ++i)
      held.add(f.open("slow-" + tenant + std::to_string(i) + ".test", View::BACKGROUND, tenant, 60 * kj::SECONDS).eagerlyEvaluate(nullptr));
  pause(30);
  KJ_REQUIRE(slow.size() == 32 && slow[31].host == "slow-g7.test");
  // Every place of the tenants is taken, and the cluster's names are asked for at once all the same.
  const auto before = asked["store.cluster.test"];
  const auto since = f.io.provider->getTimer().now();
  f.destinations.refreshCluster().wait(wait);
  const auto took = (f.io.provider->getTimer().now() - since) / kj::MILLISECONDS;
  KJ_REQUIRE(asked["store.cluster.test"] == before + 1 && took < 1000, asked["store.cluster.test"] - before, took);
  for (unsigned i = 0; i < 2; ++i) {
    answer(0);
    KJ_REQUIRE(slow.size() == 32 && slow[31].host == "slow-h" + std::to_string(i) + ".test", slow[31].host.c_str());
  }
}

// 64:ff9b:1:XXXX::/96 with every XXXX: the IPv4 address after it decides. And whatever stands in the other bits, an address
// that a prefix of any length finds is seen.
void localNat64() {
  const std::vector<std::string> open = {"8.8.8.8", "1.1.1.1", "1.0.0.1", "93.184.216.34", "223.255.0.1"},
      refused = {"127.0.0.1", "169.254.169.254", "10.0.0.5", "192.168.1.1", "100.64.0.1", "5.6.7.1"};
  const std::array<std::array<size_t, 4>, 4> places = {{{6, 7, 9, 10}, {7, 9, 10, 11}, {9, 10, 11, 12}, {12, 13, 14, 15}}};
  egress::Cluster cluster;
  cluster.addresses.insert(egress::parseIp("5.6.7.1").value());
  const auto refusal = [&](const egress::Address& address) {
    return egress::refusal({address}, cluster, [](egress::Reach reach) { return std::string(reach == egress::Reach::PRIVATE ? "private-network" : ""); });
  };
  const auto put = [&](egress::Address& address, size_t length, const std::string& v4) {
    const auto inner = egress::parseIp(v4).value();
    for (size_t i = 0; i < 4; ++i) address.bytes[places[length][i]] = inner.bytes[i];
  };
  const auto prefix = egress::parseIp("64:ff9b:1::").value();
  for (unsigned group = 0; group < 65536; ++group) {
    auto address = prefix;
    address.bytes[6] = group >> 8;
    address.bytes[7] = group & 0xff;
    for (const auto& v4 : open) { put(address, 3, v4); KJ_REQUIRE(refusal(address).empty(), address.text().c_str()); }
    for (const auto& v4 : refused) { put(address, 3, v4); KJ_REQUIRE(!refusal(address).empty(), address.text().c_str()); }
  }
  std::mt19937_64 random(7);
  for (unsigned round = 0; round < 400000; ++round) {
    auto address = prefix;
    for (size_t at = 6; at < 16; ++at) if (at != 8 && random() % 3) address.bytes[at] = random();
    put(address, round % 4, refused[random() % refused.size()]);
    KJ_REQUIRE(!refusal(address).empty(), address.text().c_str(), round);
  }
}

// The nodes' own ports on private addresses.
void nodePorts() {
  for (const auto& listening : egress::table::nodePorts()) {
    for (const bool grant : {true, false}) {
      egress::table::Names names;
      Destinations destinations(grant, names.lookup(), listening.endpoints);
      for (const auto& row : listening.rows) {
        const bool own = row.address == "fd00::5432", open = row.address == "1.1.1.1" || row.address == "2600::1";
        const bool listed = row.port == 80 || row.port == 443;  // egress.publicPorts
        const std::string expected = own ? "cluster" : !grant ? open ? listed ? "" : "port" : "private-network" :
            row.fetchRefused ? "cluster" : "";
        names.addresses["tenant.test"] = {row.address};
        for (const std::string host : {egress::table::asHost(row.address), std::string("tenant.test")}) {
          const auto refused = destinations.fetch(host + ":" + std::to_string(row.port));
          KJ_REQUIRE(refused == expected, host.c_str(), row.address.c_str(), row.port, grant, refused.c_str(), expected.c_str());
        }
      }
    }
  }
}

// Every address of a permitted name is a candidate, in the resolver's order; a name's next lookup is judged anew.
void changedName() {
  egress::table::Names names;
  Destinations destinations(true, names.lookup());
  names.addresses["tenant.test"] = {"1.1.1.1", "2600::1", "10.0.0.5"};
  KJ_REQUIRE(destinations.fetch("tenant.test:8443") == "");
  KJ_REQUIRE((destinations.network.dialled == std::vector<std::string>{"1.1.1.1 8443", "2600::1 8443", "10.0.0.5 8443"}));
  names.addresses["tenant.test"] = {"169.254.169.254"};
  KJ_REQUIRE(destinations.fetch("tenant.test:8443") == "metadata");
}

// What the system's resolver takes for an address, though it is not written as one, is judged like any other.
void shortForms() {
  Destinations destinations(true, {});
  for (const char* host : {"127.1", "127.0.1", "2130706434", "0x7f.0.0.2", "0x7f000002", "127.0.0.2."}) {
    const auto refused = destinations.fetch(host);
    KJ_REQUIRE(refused == "loopback" || refused == "cluster", host, refused.c_str());
  }
  // A leading zero is octal for some resolvers and decimal for others: what was judged is what is dialled.
  if (destinations.fetch("0177.0.0.2").empty())
    KJ_REQUIRE(destinations.network.dialled == std::vector<std::string>{"177.0.0.2 80"});
  KJ_REQUIRE(destinations.fetch("0") == "unspecified");
  KJ_REQUIRE(destinations.fetch("0xa9fea9fe") == "metadata");
  for (const char* host : {"", ":80", "[]", "[::1", "::1", "[127.0.0.1]", "[::1]80", "user@1.1.1.1", "1.1.1.1:0",
           "1.1.1.1:65536", "1.1.1.1:+80", "a..b", ".", "-a", "1.1.1.1:80:80"})
    KJ_REQUIRE(destinations.fetch(host) == "url", host);
  const auto zone = destinations.fetch("[fe80::7%25lo0]");
  KJ_REQUIRE(zone == "url" || zone == "link-local", zone.c_str());  // some systems parse the zone, which is not kept
}

}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
  const std::string mode = argv[1];
  if (const auto colon = mode.find(':'); colon != std::string::npos) {
    relayedBody(mode.substr(0, colon), mode.substr(colon + 1));
    return 0;
  }
  if (mode == "reservation" || mode == "background-reservation") reservation(mode == "background-reservation");
  else if (mode == "private-grant" || mode == "without-private-grant") privateGrant(mode == "private-grant");
  else if (mode == "source-ownership") sourceOwnership();
  else if (mode == "addresses" || mode == "addresses-without-grant") addresses(mode == "addresses");
  else if (mode == "changed-name") changedName();
  else if (mode == "node-ports") nodePorts();
  else if (mode == "cluster-entries") clusterEntries();
  else if (mode == "unresolved-name") unresolvedName();
  else if (mode == "one-refresh") oneRefresh();
  else if (mode == "local-nat64") localNat64();
  else if (mode == "lookup-places") lookupPlaces();
  else if (mode == "short-forms") shortForms();
  else if (mode == "expired-event") expiredEvent();
  else if (mode == "actor-budget") actorBudget();
  else if (mode == "held-socket") {
    heldSocket();
    pendingHeaders();
    refusedBodyCapacity();
    policyBodyCapacity();
    upgradedCapacity();
  }
  else if (mode == "deadlines") deadlines();
  else if (mode.ends_with("-wire")) intercept(mode.substr(0, mode.size() - 5), true);
  else intercept(mode);
}
