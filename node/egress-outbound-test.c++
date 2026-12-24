#include "egress.h"
#include "egress-address-table.h"
#include "egress-lease.h"
#include "rpc-error.h"

#include <kj/debug.h>
#include <kj/timer.h>

#include <cstring>
#include <functional>
#include <iostream>
#include <sstream>
#include <string>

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
    explicit Sink(std::string& bytes): bytes(bytes) {}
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
    std::string& bytes;
  };
public:
  uint status = 0;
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
    return kj::heap<Sink>(bytes);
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

void heldSocket() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  for (const bool abandoned: {false, true}) {
    InvocationLeases leases;
    InvocationLeaseState original{"tree", {5, 1}, 2, 30'000, {}, "fixture"};
    original.executionSource = InvocationExecutionSource{"customer/api", "v2", "copy", 1};
    auto http = std::make_shared<RequestLease>(timer);
    original.requestLease = http;
    const auto generation = leases.add("socket", std::move(original));
    leases.holdBudget("socket", generation);
    auto connection = std::make_shared<RequestLease>(timer);
    leases.holdSocket("socket", generation, 30'000, connection);
    auto* lease = leases.find("socket");
    const EgressInvocation event{*lease->executionSource, "socket", false, false};
    http->beginDrain();
    timer.advanceTo(timer.now() + 40 * kj::SECONDS);
    KJ_REQUIRE(http->whenClosed().poll(wait));
    KJ_REQUIRE(lease->held && lease->requestLease == connection && lease->live(40'000));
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
  explicit Destinations(bool grant, egress::Lookup lookup)
      : io(kj::setupAsyncIo()), service(configuration(), "fixture", network, io.provider->getTimer(), headers,
            egress::table::clusterEndpoints, process, [grant](const EgressInvocation&) {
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
  if (mode == "reservation" || mode == "background-reservation") reservation(mode == "background-reservation");
  else if (mode == "private-grant" || mode == "without-private-grant") privateGrant(mode == "private-grant");
  else if (mode == "source-ownership") sourceOwnership();
  else if (mode == "addresses" || mode == "addresses-without-grant") addresses(mode == "addresses");
  else if (mode == "changed-name") changedName();
  else if (mode == "short-forms") shortForms();
  else if (mode == "expired-event") expiredEvent();
  else if (mode == "actor-budget") actorBudget();
  else if (mode == "held-socket") heldSocket();
  else if (mode == "deadlines") deadlines();
  else if (mode.ends_with("-wire")) intercept(mode.substr(0, mode.size() - 5), true);
  else intercept(mode);
}
