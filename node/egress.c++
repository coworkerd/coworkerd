// Tenant Workers' outbound requests: see egress.h.
#include "egress.h"
#include "egress-buffer.h"
#include "egress-connection.h"
#include "egress-destination.h"
#include "egress-tcp.h"
#include "rpc-error.h"
#include "native-resource-plan.h"
#include "support.h"
#include "tenancy.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <kj/compat/tls.h>
#include <kj/debug.h>
#include <openssl/rand.h>

#include <strings.h>

#include <algorithm>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <variant>

namespace coworkerd {
namespace {

using namespace egress;

constexpr const char* SOURCE_HEADER = "x-coworkerd-egress-source";
constexpr const char* ERROR_HEADER = "x-coworkerd-egress-error";
constexpr size_t PUMP_BUFFER_BYTES = 65536;
constexpr uint64_t CLUSTER_REFRESH_MS = 5000;
// Limit refusals are counted each, but logged at most once a second per tenant (with the count of the others).
constexpr double LIMIT_LINE_INTERVAL_MS = 1000;

bool sameText(kj::StringPtr a, const char* b) { return strcasecmp(a.cStr(), b) == 0; }
bool startsWithText(kj::StringPtr a, const char* prefix) { return strncasecmp(a.cStr(), prefix, strlen(prefix)) == 0; }

// ---- The destination of a request -----------------------------------------------------------------------------
struct Destination {
  bool tls = false;
  std::string scheme, authority, target;  // authority: host[:port] as written; target: path and query
  Authority host;
  uint16_t port = 0;
};
// The request line's URL in the proxy form: http(s)://authority/path?query (a fragment is never sent). Empty
// optional with the rule's name on failure.
std::variant<Destination, std::string> parseDestination(const std::string& url) {
  Destination d;
  const auto schemeEnd = url.find("://");
  if (schemeEnd == std::string::npos) return std::string("scheme");
  d.scheme = lower(url.substr(0, schemeEnd));
  if (d.scheme == "https") d.tls = true;
  else if (d.scheme != "http") return std::string("scheme");
  const auto authorityStart = schemeEnd + 3;
  const auto authorityEnd = url.find_first_of("/?#", authorityStart);
  d.authority = url.substr(authorityStart, authorityEnd == std::string::npos ? std::string::npos : authorityEnd - authorityStart);
  std::string rest = authorityEnd == std::string::npos ? std::string() : url.substr(authorityEnd);
  if (auto hash = rest.find('#'); hash != std::string::npos) rest.resize(hash);
  d.target = rest.empty() || rest.front() != '/' ? "/" + rest : rest;
  auto host = parseAuthority(d.authority);
  if (!host) return std::string("url");
  d.host = std::move(*host);
  if (d.host.port.empty()) d.port = d.tls ? 443 : 80;
  else if (auto value = parsePort(d.host.port)) d.port = *value;
  else return std::string("url");
  return d;
}

// The host of a URL the destination parser refused, for the [egress] line: what follows the scheme up to the path,
// without user information and port, lower case; "" when it is not a host name or address.
std::string hostOf(const std::string& url) {
  const auto scheme = url.find("://");
  std::string rest = scheme == std::string::npos ? url : url.substr(scheme + 3);
  rest = rest.substr(0, rest.find_first_of("/?#"));
  if (const auto at = rest.rfind('@'); at != std::string::npos) rest = rest.substr(at + 1);
  if (rest.starts_with('[')) {
    const auto close = rest.find(']');
    rest = close == std::string::npos ? std::string() : rest.substr(1, close - 1);
  } else if (const auto colon = rest.rfind(':'); colon != std::string::npos) {
    rest.resize(colon);
  }
  rest = lower(rest);
  const bool plain = rest.size() <= MAX_HOST_BYTES && std::all_of(rest.begin(), rest.end(), [](char c) {
    return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_' || c == ':';
  });
  return plain ? rest : std::string();
}

// Headers that belong to one connection (RFC 9110, section 7.6.1), or that KJ writes itself.
bool connectionHeader(kj::StringPtr name) {
  for (const char* header : {"connection", "keep-alive", "proxy-connection", "proxy-authenticate", "proxy-authorization", "te",
           "trailer", "transfer-encoding", "upgrade", "content-length", "host"})
    if (sameText(name, header)) return true;
  return false;
}

// The WebSocket client's keys (KJ needs an entropy source to open one).
class RandomBytes final: public kj::EntropySource {
public:
  void generate(kj::ArrayPtr<kj::byte> buffer) override {
    KJ_REQUIRE(RAND_bytes(buffer.begin(), static_cast<int>(buffer.size())) == 1, "cannot draw random bytes");
  }
};

struct PolicyCounts {
  uint64_t requests = 0, responses = 0, denied = 0, failed = 0;
  std::string json() const {
    return "{\"requests\":" + std::to_string(requests) + ",\"responses\":" + std::to_string(responses) +
        ",\"denied\":" + std::to_string(denied) + ",\"failed\":" + std::to_string(failed) + "}";
  }
};

struct Counts {
  PolicyCounts policy;
  uint64_t requests = 0, allowed = 0, deniedTotal = 0, failedTotal = 0, requestBytes = 0, responseBytes = 0;
  uint32_t inFlight = 0, maxInFlight = 0;
  std::map<std::string, uint64_t> denied, failed;
  uint64_t suppressedLines = 0;
  double tokens = -1, refilledAtMs = 0, lastLimitLineMs = -1e18;
};

std::string countsJson(const std::map<std::string, uint64_t>& values) {
  std::string out = "{";
  for (const auto& [name, count] : values) {
    if (out.size() > 1) out += ',';
    out += "\"" + jsonEscape(name) + "\":" + std::to_string(count);
  }
  return out + "}";
}

}  // namespace

// ---- The service ----------------------------------------------------------------------------------------------
struct EgressService::Impl final: private kj::TaskSet::ErrorHandler {
  Impl(const EgressConfig& config, std::string serverId, kj::Network& network, kj::Timer& timer,
      const kj::HttpHeaderTable& headerTable, std::function<std::vector<std::string>()> clusterEndpoints,
      std::function<std::optional<EgressSource>(const std::string&)> source,
      std::function<EgressRoute(const EgressInvocation&)> route,
      std::function<void(const std::string&, uint64_t)> metered,
      std::shared_ptr<NativeExecutionByteBudget> memory, std::shared_ptr<InvocationSocketBudget> sockets, Lookup lookup)
      : config(config), serverId(std::move(serverId)), timer(timer), headerTable(headerTable),
        source(std::move(source)), route(std::move(route)),
        metered(std::move(metered)), memory(std::move(memory)), sockets(sockets),
        destinations(this->config, network, timer, std::move(clusterEndpoints), sockets, std::move(lookup)),
        tcp(this->config, this->serverId, timer, headerTable, destinations, this->route, this->metered, this->memory, sockets) {
    destinations.reportNames([this](const std::string& name, const std::string& problem, const std::string& ports,
        const std::string& source) {
      std::cout << "[egress] {\"serverId\":\"" << jsonEscape(this->serverId) << "\",\"event\":\"cluster-name\",\"name\":\""
                << jsonEscape(name) << "\",\"resolved\":" << (problem.empty() ? "true" : "false");
      if (!problem.empty()) std::cout << ",\"reason\":\"" << jsonEscape(problem.substr(0, 300)) << "\",\"tcpPortsRefused\":\"" << ports << "\"";
      if (!source.empty()) std::cout << ",\"source\":\"" << jsonEscape(source) << "\",\"warning\":\"this name of the cluster has not "
          "resolved since the node started: every raw TCP connection is refused until it does, since any address could be its own\"";
      std::cout << "}" << std::endl;
    });
    kj::TlsContext::Options options;
    options.useSystemTrustStore = config.systemTrustStore;
    if (!config.caFile.empty()) {
      std::ifstream input(config.caFile);
      KJ_REQUIRE(input.good(), "cannot read egress.caFile", config.caFile.c_str());
      std::stringstream text;
      text << input.rdbuf();
      const std::string pem = text.str();
      const std::string begin = "-----BEGIN CERTIFICATE-----", end = "-----END CERTIFICATE-----";
      for (size_t at = pem.find(begin); at != std::string::npos; at = pem.find(begin, at + 1)) {
        const auto stop = pem.find(end, at);
        KJ_REQUIRE(stop != std::string::npos, "egress.caFile holds a truncated certificate", config.caFile.c_str());
        const std::string one = pem.substr(at, stop + end.size() - at);
        certificates.emplace_back(kj::StringPtr(one.c_str()));
      }
      KJ_REQUIRE(!certificates.empty(), "egress.caFile holds no PEM certificate", config.caFile.c_str());
    }
    options.trustedCertificates = kj::arrayPtr(certificates.data(), certificates.size());
    tls = kj::heap<kj::TlsContext>(kj::mv(options));
  }

  // ---- Limits ----
  std::string limit(Counts& counts, bool consumeStart = true) {
    const uint32_t concurrency = config.concurrency;
    if (concurrency > 0 && counts.inFlight >= concurrency) return "concurrency-limit";
    const uint32_t perSecond = config.requestsPerSecond;
    if (perSecond == 0 || !consumeStart) return "";
    const double now = monotonicTimeMs();
    if (counts.tokens < 0) counts.tokens = perSecond;
    else counts.tokens = std::min<double>(perSecond, counts.tokens + (now - counts.refilledAtMs) * perSecond / 1000.0);
    counts.refilledAtMs = now;
    if (counts.tokens < 1) return "rate-limit";
    counts.tokens -= 1;
    return "";
  }

  // ---- The policy ----
  // A tenant's explicit private-network grant opens the private addresses and every public port, never the
  // unconditional denials (egress::refusal).
  Rule rule(uint16_t port, bool privateNetwork) const {
    return [this, port, privateNetwork](Reach reach) -> std::string {
      if (privateNetwork) return "";
      if (reach == Reach::PRIVATE) return "private-network";
      if (config.defaultPolicy != "public") return "default-deny";
      return std::find(config.publicPorts.begin(), config.publicPorts.end(), port) != config.publicPorts.end() ? "" : "port";
    };
  }

  // ---- One exchange ----
  struct Exchange {
    std::string tenant = "-", workerId, versionId, processId = "-", method, scheme, host, address, result, rule;
    uint16_t port = 0;
    uint32_t status = 0;
    uint64_t requestBytes = 0, responseBytes = 0;
    double startedAt = monotonicTimeMs();
    bool websocket = false, policy = false;
    std::string policyWorker, policyVersion;
    uint64_t attachmentRevision = 0;
  };

  void log(Exchange& ex, Counts* counts) {
    const bool limitRefusal = ex.result == "denied" && (ex.rule == "concurrency-limit" || ex.rule == "rate-limit");
    uint64_t suppressed = 0;
    if (counts && limitRefusal) {
      const double now = monotonicTimeMs();
      if (now - counts->lastLimitLineMs < LIMIT_LINE_INTERVAL_MS) { ++counts->suppressedLines; return; }
      counts->lastLimitLineMs = now;
      suppressed = counts->suppressedLines;
      counts->suppressedLines = 0;
    }
    std::ostringstream line;
    line << std::setprecision(6) << "[egress] {\"serverId\":\"" << jsonEscape(serverId) << "\",\"tenant\":\"" << jsonEscape(ex.tenant)
         << "\",\"workerId\":\"" << jsonEscape(ex.workerId) << "\",\"versionId\":\"" << jsonEscape(ex.versionId)
         << "\",\"processId\":\"" << jsonEscape(ex.processId) << "\",\"method\":\"" << jsonEscape(ex.method)
         << "\",\"scheme\":\"" << jsonEscape(ex.scheme) << "\",\"host\":\"" << jsonEscape(ex.host.substr(0, MAX_HOST_BYTES))
         << "\",\"port\":" << ex.port << ",\"address\":\"" << jsonEscape(ex.address) << "\",\"result\":\"" << ex.result
         << "\",\"rule\":" << (ex.rule.empty() ? std::string("null") : "\"" + jsonEscape(ex.rule) + "\"")
         << ",\"status\":" << ex.status << ",\"websocket\":" << (ex.websocket ? "true" : "false")
         << ",\"requestBytes\":" << ex.requestBytes << ",\"responseBytes\":" << ex.responseBytes
         << ",\"durationMs\":" << (monotonicTimeMs() - ex.startedAt);
    line << ",\"kind\":\"" << (ex.policy ? "policy" : "network") << "\"";
    if (ex.policy) line << ",\"policyWorker\":\"" << jsonEscape(ex.policyWorker)
        << "\",\"policyVersion\":" << (ex.policyVersion.empty() ? "null" : "\"" + jsonEscape(ex.policyVersion) + "\"")
        << ",\"attachmentRevision\":" << ex.attachmentRevision;
    if (limitRefusal) line << ",\"suppressedSinceLastLine\":" << suppressed;
    line << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}";
    std::cout << line.str() << std::endl;
  }

  kj::Promise<void> refuse(kj::HttpService::Response& response, Exchange& ex, Counts* counts, const char* code,
      std::string reason, uint32_t status) {
    const bool denied = std::string(code) == "EGRESS_DENIED";
    ex.result = denied ? "denied" : "failed";
    ex.rule = reason;
    ex.status = status;
    if (ex.policy) {
      if (counts) ++(denied ? counts->policy.denied : counts->policy.failed);
      ++(denied ? policyCounts.denied : policyCounts.failed);
    } else {
      if (counts) {
        ++(denied ? counts->deniedTotal : counts->failedTotal);
        ++(denied ? counts->denied : counts->failed)[reason];
      }
      ++(denied ? totalDenied : totalFailed);
    }
    log(ex, counts);
    kj::HttpHeaders headers(headerTable);
    headers.add(kj::str(ERROR_HEADER), kj::str(code, ": ", reason.c_str()));
    auto body = response.send(status, status == 429 ? "Too Many Requests" : status == 410 ? "Gone" :
        denied ? "Forbidden" : "Bad Gateway",
        headers, uint64_t(0));
    co_return;
  }

  // A dropped HTTP body writer ends a chunked body as if it were complete. Declared in a copy, this aborts the
  // destination however the copy ends early: a failed read or write, the read's limit, or its cancellation, which
  // runs no catch block. The copy calls cancel() on it once the body is whole.
  static auto abortUnlessWhole(kj::AsyncOutputStream& to) {
    return kj::defer([to = &to] { to->abortWrite(KJ_EXCEPTION(DISCONNECTED, "the relayed body ended early")); });
  }

  // KJ may invalidate the incoming headers on the first body read. Store the
  // forwarded strings in one checked allocation, including each trailing NUL.
  // A policy sees the original Host. For a physical request we supply the
  // normalized authority and filter hop-by-hop and handshake fields.
  kj::Maybe<kj::HttpHeaders> tryRequestHeaders(const kj::HttpHeaders& source, const Destination* destination,
      bool websocket) const {
    auto visit = [&](auto&& add) {
      source.forEach([&](kj::StringPtr name, kj::StringPtr value) {
        if (startsWithText(name, "x-coworkerd-egress")) return;
        if (destination && (connectionHeader(name) ||
            (websocket && startsWithText(name, "sec-websocket-") && !sameText(name, "sec-websocket-protocol")))) return;
        add(name, value);
      });
    };
    size_t bytes = destination ? destination->authority.size() + 1 : 0;
    visit([&](kj::StringPtr name, kj::StringPtr value) { bytes += name.size() + value.size() + 2; });
    auto buffer = tryEgressBuffer(memory, bytes);
    if (buffer == kj::none) return kj::none;
    auto& storage = KJ_ASSERT_NONNULL(buffer);
    auto remaining = storage.asChars();
    auto copy = [&](kj::StringPtr text) {
      auto place = remaining.first(text.size() + 1);
      std::memcpy(place.begin(), text.cStr(), place.size());
      remaining = remaining.slice(place.size());
      return kj::StringPtr(place.begin(), text.size());
    };
    kj::HttpHeaders result(headerTable);
    visit([&](kj::StringPtr name, kj::StringPtr value) { result.addPtrPtr(copy(name), copy(value)); });
    if (destination) result.setPtr(kj::HttpHeaderId::HOST, copy(destination->authority.c_str()));
    if (bytes) result.takeOwnership(storage.releaseAsChars());
    return kj::mv(result);
  }

  // Response::send() and acceptWebSocket() consume these synchronously.
  kj::HttpHeaders responseHeaders(const kj::HttpHeaders& source, bool websocket) const {
    kj::HttpHeaders result(headerTable);
    source.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (connectionHeader(name) || startsWithText(name, "x-coworkerd-egress") ||
          (websocket && startsWithText(name, "sec-websocket-") && !sameText(name, "sec-websocket-protocol"))) return;
      result.addPtrPtr(name, value);
    });
    return result;
  }

  // A known short body needs only its own length. Allocate before committing
  // the request or response so a capacity failure can still return a 502.
  kj::Maybe<kj::Array<kj::byte>> tryBodyBuffer(kj::Maybe<uint64_t> length) const {
    return tryEgressBuffer(memory, std::min<uint64_t>(PUMP_BUFFER_BYTES, length.orDefault(PUMP_BUFFER_BYTES)));
  }

  // Copies until the end, counting what was written; each read waits at most timeoutMs.
  // `upload`: the target's connection under `to`. HTTP/1.1 has no mark for a cut body, so when the source fails the
  // target learns of it from the end of that direction, and may still answer. Otherwise it could wait for the rest
  // of the body, and the exchange for the end of its answer, without a limit.
  kj::Promise<void> pump(kj::Array<kj::byte> storage, kj::AsyncInputStream& from, kj::AsyncOutputStream& to,
      uint64_t& counted, Counts& counts, bool request, const std::string& tenant, kj::AsyncIoStream* upload = nullptr) {
    // Release on exit, even if the upload promise is still held for the response.
    auto buffer = kj::mv(storage);
    if (buffer.size() == 0) co_return;
    auto cut = abortUnlessWhole(to);
    while (true) {
      size_t read = 0;
      try {
        read = co_await timer.timeoutAfter(config.timeoutMs * kj::MILLISECONDS,
            from.tryRead(buffer.begin(), 1, buffer.size()));
      } catch (const kj::Exception&) {
        if (upload) kj::runCatchingExceptions([&] { upload->shutdownWrite(); });
        throw;
      }
      if (read == 0) {
        cut.cancel();
        co_return;
      }
      co_await to.write(buffer.first(read));
      counted += read;
      (request ? counts.requestBytes : counts.responseBytes) += read;
      (request ? totalRequestBytes : totalResponseBytes) += read;
      if (metered) metered(tenant, read);
    }
  }

  kj::Promise<void> pumpMessages(kj::WebSocket& from, kj::WebSocket& to, uint64_t& counted, Counts& counts, bool request,
      const std::string& tenant) {
    // A successful upgrade has no HTTP body pumps. Charge incoming payloads
    // in the decoder, before it allocates, until the matching send finishes.
    if (memory) {
      KJ_REQUIRE(from.setReceiveAllocator([memory = memory](size_t size) {
        // Even a zero-length fragment holds an array entry and its credit.
        return tryEgressBuffer(memory, size, sizeof(kj::Array<kj::byte>) + sizeof(NativeExecutionByteCredit));
      }), "egress WebSocket lacks a budgeted decoder");
    }
    while (true) {
      auto message = co_await from.receive();
      KJ_SWITCH_ONEOF(message) {
        KJ_CASE_ONEOF(text, kj::String) {
          co_await to.send(text);
          counted += text.size();
          (request ? counts.requestBytes : counts.responseBytes) += text.size();
          (request ? totalRequestBytes : totalResponseBytes) += text.size();
          if (metered) metered(tenant, text.size());
        }
        KJ_CASE_ONEOF(bytes, kj::Array<kj::byte>) {
          co_await to.send(bytes);
          counted += bytes.size();
          (request ? counts.requestBytes : counts.responseBytes) += bytes.size();
          (request ? totalRequestBytes : totalResponseBytes) += bytes.size();
          if (metered) metered(tenant, bytes.size());
        }
        KJ_CASE_ONEOF(close, kj::WebSocket::Close) {
          co_await to.close(close.code, close.reason);
          co_return;
        }
      }
    }
  }

  struct CountsCredit final: OutboundEgressCredit {
    explicit CountsCredit(std::shared_ptr<Counts> counts): counts(std::move(counts)) {
      ++this->counts->inFlight;
      this->counts->maxInFlight = std::max(this->counts->maxInFlight, this->counts->inFlight);
    }
    ~CountsCredit() override { --counts->inFlight; }
    std::shared_ptr<Counts> counts;
  };

  // Internal policy transport is unmetered. Only the physical network pumps
  // charge bytes. The pipe gives response bodies the same per-read timeout as
  // a direct response, including when a policy stops producing data.
  class PolicyResponse final: public kj::HttpService::Response {
  public:
    PolicyResponse(Impl& owner, kj::HttpService::Response& inner, Exchange& exchange, Counts& counts, kj::HttpMethod method)
        : owner(owner), inner(inner), exchange(exchange), counts(counts), method(method) {}
    kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
        kj::Maybe<uint64_t> length) override {
      const bool noBody = method == kj::HttpMethod::HEAD || status == 204 || status == 304;
      auto bodyLength = noBody ? kj::Maybe<uint64_t>(uint64_t{0}) : length;
      auto buffer = owner.tryBodyBuffer(bodyLength);
      if (buffer == kj::none) {
        memoryRefused = true;
        auto error = KJ_EXCEPTION(OVERLOADED, "node egress memory");
        // A policy may catch the write error. The waiting response must still finish.
        completion.fulfiller->reject(error.clone());
        kj::throwFatalException(kj::mv(error));
      }
      mark(status);
      auto clean = filtered(headers);
      auto output = inner.send(status, text, clean, length);
      auto pipe = kj::newOneWayPipe(bodyLength);
      transfer = copy(kj::mv(KJ_ASSERT_NONNULL(buffer)), kj::mv(pipe.in), kj::mv(output))
          .then([this] { completion.fulfiller->fulfill(); }, [this](kj::Exception&& error) {
            completion.fulfiller->reject(kj::mv(error));
          }).eagerlyEvaluate(nullptr);
      return kj::mv(pipe.out);
    }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
      mark(101);
      auto clean = filtered(headers);
      auto socket = inner.acceptWebSocket(clean);
      completion.fulfiller->fulfill();
      return socket;
    }
    kj::Promise<void> whenDone() { return kj::mv(completion.promise); }
    // The policy's call returned without an error, so the end of its body is a real one.
    void callReturned() { returned.fulfiller->fulfill(); }
    bool started = false;
    bool memoryRefused = false;
  private:
    void mark(uint status) {
      KJ_REQUIRE(!started);
      started = true;
      exchange.status = status;
      exchange.result = "allowed";
      ++counts.policy.responses;
      ++owner.policyCounts.responses;
    }
    kj::HttpHeaders filtered(const kj::HttpHeaders& headers) {
      kj::HttpHeaders clean(owner.headerTable);
      headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
        if (!startsWithText(name, "x-coworkerd-egress")) clean.addPtrPtr(name, value);
      });
      return clean;
    }
    kj::Promise<void> copy(kj::Array<kj::byte> buffer, kj::Own<kj::AsyncInputStream> input,
        kj::Own<kj::AsyncOutputStream> output) {
      auto cut = abortUnlessWhole(*output);
      const auto limit = owner.config.timeoutMs * kj::MILLISECONDS;
      while (buffer.size() != 0) {
        auto size = co_await owner.timer.timeoutAfter(limit, input->tryRead(buffer.begin(), 1, buffer.size()));
        if (size == 0) break;
        co_await output->write(buffer.first(size));
      }
      buffer = nullptr;
      // A failing call drops its stream first, which also reads as an end here; its error then cancels this
      // copy. A call reports its failure at once: one that still runs after the limit has only background work
      // left and does not hold back the end of a whole body.
      co_await returned.promise.exclusiveJoin(owner.timer.afterDelay(limit));
      cut.cancel();
    }
    Impl& owner;
    kj::HttpService::Response& inner;
    Exchange& exchange;
    Counts& counts;
    kj::HttpMethod method;
    kj::PromiseFulfillerPair<void> completion = kj::newPromiseAndFulfiller<void>();
    kj::PromiseFulfillerPair<void> returned = kj::newPromiseAndFulfiller<void>();
    kj::Promise<void> transfer = kj::READY_NOW;  // destroyed first: it uses the members above
  };

  // Who sent it: the runtime's header, with the token of a live process. The tenant stays "-" when there is none.
  EgressInvocation identify(const kj::HttpHeaders& headers, Exchange& ex) {
    std::optional<std::string> sourceHeader;
    EgressInvocation invocation;
    bool repeated = false;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (!sameText(name, SOURCE_HEADER)) return;
      if (sourceHeader) repeated = true; else sourceHeader = std::string(value.cStr());
    });
    if (sourceHeader && !repeated) {
      const auto space = sourceHeader->find(' ');
      const auto token = sourceHeader->substr(0, space);
      if (auto process = source(token); process && space != std::string::npos) {
        bool validOwnership = true, ownershipSeen = false;
        try {
          capnp::MallocMessageBuilder message;
          auto json = message.initRoot<capnp::JsonValue>();
          const auto text = sourceHeader->substr(space + 1);
          capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.data(), text.size()), json);
          if (json.isObject()) for (auto field : json.getObject()) {
            if (field.getName() == "actorOwned") {
              validOwnership = validOwnership && !ownershipSeen && field.getValue().isBoolean();
              ownershipSeen = true;
              if (validOwnership) invocation.actorOwned = field.getValue().getBoolean();
              continue;
            }
            if (!field.getValue().isString()) continue;
            const std::string name = field.getName().cStr(), value = field.getValue().getString().cStr();
            if (name == "workerId") ex.workerId = value;
            else if (name == "versionId") ex.versionId = value;
            else if (name == "invocationId") invocation.invocationId = value;
          }
        } catch (const kj::Exception&) {}
        // The Worker's full name: its tenant is whose limits, rules and usage this request counts against.
        if (invocation.actorOwned && !process->durable)
          validOwnership = false;
        if (validOwnership && workerFullName(ex.workerId) && safeName(ex.versionId)) {
          ex.processId = process->processId + ":" + std::to_string(process->generation);
          ex.tenant = tenantOf(ex.workerId);
          invocation.execution = {ex.workerId, ex.versionId, process->processId, process->generation};
          invocation.durable = process->durable;
        }
      }
    }
    return invocation;
  }

  // One for each connection of the kernel.
  struct Connected final: public kj::HttpService {
    Connected(Impl& owner, KernelConnection& socket): owner(owner), socket(socket) {}
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& requestBody, Response& response) override {
      return owner.handle(method, url, headers, requestBody, response);
    }
    kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders& headers, kj::AsyncIoStream& connection,
        ConnectResponse& response, kj::HttpConnectSettings) override {
      Exchange ex;
      auto invocation = owner.identify(headers, ex);
      const bool known = ex.tenant != "-";
      return owner.tcp.connect(host, {std::move(invocation), ex.tenant, ex.workerId, ex.versionId, ex.processId, known},
          connection, socket, response);
    }
    Impl& owner;
    KernelConnection& socket;
  };
  void taskFailed(kj::Exception&& error) override { KJ_LOG(ERROR, "unhandled exception in the egress server", error); }

  kj::Promise<void> handle(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody, kj::HttpService::Response& response) {
    Exchange ex;
    ex.method = kj::str(method).cStr();
    ex.host = hostOf(url.cStr());
    ex.websocket = headers.isWebSocket();
    EgressInvocation invocation = identify(headers, ex);
    if (ex.tenant == "-") {
      ++unknownSources;
      ++totalRequests;
      co_return co_await refuse(response, ex, nullptr, "EGRESS_DENIED", "unknown-source", 403);
    }
    if (!config.on()) {
      ++totalRequests;
      co_return co_await refuse(response, ex, nullptr, "EGRESS_DENIED", "mode-off", 403);
    }
    auto plan = route(invocation);
    if (plan.operation) ex.tenant = plan.operation->source.tenant;
    auto& ledger = tenantCounts[ex.tenant];
    if (!ledger) ledger = std::make_shared<Counts>();
    auto& counts = *ledger;
    ex.policy = bool(plan.policy);
    if (ex.policy) {
      ex.policyWorker = plan.policyWorker;
      ex.attachmentRevision = plan.attachmentRevision;
      ++counts.policy.requests;
      ++policyCounts.requests;
      // This parses only the log fields; it does not resolve or authorize the
      // original destination before the policy can answer it.
      auto parsed = parseDestination(url.cStr());
      if (auto* destination = std::get_if<Destination>(&parsed)) {
        ex.scheme = destination->scheme;
        ex.port = destination->port;
      }
    } else {
      ++counts.requests;
      ++totalRequests;
    }
    if (sockets && sockets->acceptedOverBudget())
      co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", "node descriptors", 502);
    const auto charged = plan.charge(invocation);
    plan.charge = {};
    switch (charged.result) {
      case EgressDebit::charged: break;
      case EgressDebit::unknownSource:
        co_return co_await refuse(response, ex, &counts, "EGRESS_DENIED", "unknown-source", 403);
      case EgressDebit::outboundUnavailable:
        co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", "outbound-unavailable", 503);
      case EgressDebit::exhausted:
        co_return co_await refuse(response, ex, &counts, "SUBREQUEST_BUDGET_EXHAUSTED",
            "this invocation has no remaining subrequests", 429);
      case EgressDebit::expired:
        co_return co_await refuse(response, ex, &counts, "LEASE_EXPIRED", "the calling invocation has ended", 410);
    }
    const auto deadline = timer.now() + config.timeoutMs * kj::MILLISECONDS;
    std::shared_ptr<OutboundEgressCredit> reservation;
    bool reuseStart = false;
    if (plan.operation && !plan.operation->firstConnectionTaken) {
      plan.operation->firstConnectionTaken = true;
      reuseStart = true;
      reservation = plan.operation->reservation.lock();
    }
    if (!reservation) {
      if (auto refused = limit(counts, !reuseStart); !refused.empty())
        co_return co_await refuse(response, ex, &counts, "EGRESS_DENIED", refused, 429);
      reservation = std::make_shared<CountsCredit>(ledger);
    }
    if (plan.policy) {
      auto policyHeaders = tryRequestHeaders(headers, nullptr, ex.websocket);
      if (policyHeaders == kj::none)
        co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", "node egress memory", 502);
      auto operation = std::make_shared<OutboundEgressOperation>();
      operation->source = {ex.tenant, ex.workerId, ex.versionId};
      operation->reservation = reservation;
      PolicyResponse tracked(*this, response, ex, counts, method);
      std::string failed;
      uint status = 502;
      try {
        auto selected = plan.policy(std::move(operation), monotonicTimeMs() + config.timeoutMs, charged);
        ex.policyVersion = std::move(selected.version);
        auto call = selected.service->request(method, url, KJ_ASSERT_NONNULL(policyHeaders), requestBody, tracked)
            .then([&tracked] { tracked.callReturned(); });
        co_await kj::joinPromisesFailFast(kj::arr(kj::mv(call), tracked.whenDone()));
        log(ex, &counts);
        co_return;
      } catch (const kj::Exception& error) {
        if (tracked.started) {
          ex.rule = "closed";
          log(ex, &counts);
          throw;
        }
        const auto code = rpcFailureCode(error);
        const bool untagged = error.getDetail(COWORKERD_CODE_DETAIL_ID) == kj::none;
        failed = tracked.memoryRefused ? "node egress memory" :
            code == "BINDING_HOP_LIMIT" ? "depth" : code == "OUTBOUND_LIMIT" ? "outbound-limit" :
            code == "OUTBOUND_TIMEOUT" || (untagged && error.getType() == kj::Exception::Type::OVERLOADED) ? "timeout" :
            code == "OUTBOUND_UNAVAILABLE" ? "outbound-unavailable" : "outbound-error";
        status = failed == "depth" ? 508 : failed == "outbound-limit" ? 429 : failed == "outbound-unavailable" ? 503 : 502;
      }
      if (failed == "depth") co_return co_await refuse(response, ex, &counts, "BINDING_HOP_LIMIT",
          "more than 8 nested calls to a Worker in one tree", status);
      co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", failed, status);
    }
    // Only physical network requests resolve and check the destination. A
    // policy can answer without resolving the original URL at all.
    auto parsed = parseDestination(url.cStr());
    if (auto* rule = std::get_if<std::string>(&parsed)) {
      // The host the URL names, never its user information, path or query.
      ex.host = hostOf(url.cStr());
      co_return co_await refuse(response, ex, &counts, "EGRESS_DENIED", *rule, 403);
    }
    auto d = std::get<Destination>(kj::mv(parsed));
    ex.scheme = d.scheme;
    ex.host = d.host.host;
    ex.port = d.port;
    ex.websocket = headers.isWebSocket();
    auto upstreamHeaders = tryRequestHeaders(headers, &d, ex.websocket);
    if (upstreamHeaders == kj::none)
      co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", "node egress memory", 502);
    auto expected = ex.websocket ? kj::Maybe<uint64_t>(uint64_t{0}) : requestBody.tryGetLength();
    auto upload = tryBodyBuffer(expected);
    if (upload == kj::none)
      co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", "node egress memory", 502);
    auto opened = co_await destinations.open(d.host, d.port, rule(d.port, plan.privateNetwork), deadline,
        EgressDestinations::View::BACKGROUND, ex.tenant);
    ex.address = opened.address;
    if (!opened.stream) {
      if (opened.denied) co_return co_await refuse(response, ex, &counts, "EGRESS_DENIED", opened.reason, 403);
      co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", opened.reason, 502);
    }
    auto stream = kj::mv(opened.stream);
    if (d.tls) {
      std::string failed;
      try {
        stream = co_await timer.timeoutAt(deadline, tls->wrapClient(kj::mv(stream), kj::StringPtr(d.host.host.c_str())));
      } catch (const kj::Exception& error) {
        failed = error.getType() == kj::Exception::Type::OVERLOADED ? "timeout" : "tls";
      }
      if (!failed.empty()) co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", failed, 502);
    }
    kj::HttpClientSettings settings;
    settings.entropySource = entropy;
    auto client = kj::newHttpClient(headerTable, *stream, settings);
    if (ex.websocket) {
      kj::HttpClient::WebSocketResponse opened;
      std::string failed;
      try {
        opened = co_await timer.timeoutAt(deadline, client->openWebSocket(d.target.c_str(), KJ_ASSERT_NONNULL(upstreamHeaders)));
      } catch (const kj::Exception& error) {
        failed = error.getType() == kj::Exception::Type::OVERLOADED ? "timeout" : "protocol";
      }
      if (!failed.empty()) co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", failed, 502);
      // Destroy the owner. HttpHeaders::clear() only resets the index.
      upstreamHeaders = kj::none;
      d = {};
      ex.status = opened.statusCode;
      KJ_SWITCH_ONEOF(opened.webSocketOrBody) {
        KJ_CASE_ONEOF(upstream, kj::Own<kj::WebSocket>) {
          ++counts.allowed;
          ++totalAllowed;
          auto downstream = response.acceptWebSocket(responseHeaders(*opened.headers, true));
          ex.result = "allowed";
          try {
            co_await kj::joinPromisesFailFast(kj::arr(
                pumpMessages(*downstream, *upstream, ex.requestBytes, counts, true, ex.tenant),
                pumpMessages(*upstream, *downstream, ex.responseBytes, counts, false, ex.tenant)));
          } catch (const kj::Exception& error) {
            ex.rule = error.getType() == kj::Exception::Type::OVERLOADED ? "node egress memory" : "closed";
          }
          log(ex, &counts);
          co_return;
        }
        KJ_CASE_ONEOF(body, kj::Own<kj::AsyncInputStream>) {
          auto length = body->tryGetLength();
          auto buffer = tryBodyBuffer(length);
          if (buffer == kj::none)
            co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", "node egress memory", 502);
          ++counts.allowed;
          ++totalAllowed;
          ex.result = "allowed";
          auto out = response.send(opened.statusCode, opened.statusText, responseHeaders(*opened.headers, true), length);
          try {
            co_await pump(kj::mv(KJ_ASSERT_NONNULL(buffer)), *body, *out, ex.responseBytes, counts, false, ex.tenant);
          } catch (const kj::Exception&) {
            ex.rule = "closed";
          }
          log(ex, &counts);
          co_return;
        }
      }
      KJ_UNREACHABLE;
    }
    auto call = client->request(method, d.target.c_str(), KJ_ASSERT_NONNULL(upstreamHeaders), expected);
    // The request body goes out while the response is awaited (a destination may answer before it read it all).
    auto sent = pump(kj::mv(KJ_ASSERT_NONNULL(upload)), requestBody, *call.body, ex.requestBytes, counts, true,
        ex.tenant, stream.get())
        .then([body = kj::mv(call.body)]() mutable { body = nullptr; }).fork();
    kj::HttpClient::Response upstream;
    std::string failed;
    try {
      upstream = co_await timer.timeoutAt(deadline, kj::mv(call.response));
    } catch (const kj::Exception& error) {
      failed = error.getType() == kj::Exception::Type::OVERLOADED ? "timeout" : "protocol";
    }
    if (!failed.empty()) co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", failed, 502);
    upstreamHeaders = kj::none;
    d = {};
    auto length = upstream.body->tryGetLength();
    auto download = tryBodyBuffer(method == kj::HttpMethod::HEAD ? kj::Maybe<uint64_t>(uint64_t{0}) : length);
    if (download == kj::none)
      co_return co_await refuse(response, ex, &counts, "EGRESS_FAILED", "node egress memory", 502);
    ex.status = upstream.statusCode;
    ex.result = "allowed";
    ++counts.allowed;
    ++totalAllowed;
    // A HEAD response keeps the length the destination announced (KJ sends it, and no body).
    if (method == kj::HttpMethod::HEAD) {
      length = uint64_t(0);
      KJ_IF_SOME(announced, upstream.headers->get(kj::HttpHeaderId::CONTENT_LENGTH)) {
        KJ_IF_SOME(value, announced.tryParseAs<uint64_t>()) length = value;
      }
    }
    auto out = response.send(upstream.statusCode, upstream.statusText, responseHeaders(*upstream.headers, false), length);
    try {
      co_await pump(kj::mv(KJ_ASSERT_NONNULL(download)), *upstream.body, *out, ex.responseBytes, counts, false, ex.tenant);
      co_await sent.addBranch();
    } catch (const kj::Exception&) {
      ex.rule = "closed";
    }
    log(ex, &counts);
  }

  std::string json() const {
    std::ostringstream out;
    out << "{\"mode\":\"" << config.mode << "\",\"defaultPolicy\":\"" << config.defaultPolicy << "\",\"publicPorts\":[";
    for (size_t i = 0; i < config.publicPorts.size(); ++i) out << (i ? "," : "") << config.publicPorts[i];
    out << "],\"timeoutMs\":" << config.timeoutMs << ",\"concurrency\":" << config.concurrency
        << ",\"requestsPerSecond\":" << config.requestsPerSecond << ",\"dnsCacheMs\":" << config.dnsCacheMs
        << ",\"caFile\":\"" << jsonEscape(config.caFile) << "\",\"trustedCertificates\":" << certificates.size()
        << ",\"systemTrustStore\":" << (config.systemTrustStore ? "true" : "false");
    out << ",\"cluster\":" << destinations.clusterJson() << ",\"dns\":" << destinations.dnsJson();
    out << ",\"tcp\":" << tcp.json();
    out << ",\"totals\":{\"requests\":" << totalRequests << ",\"allowed\":" << totalAllowed << ",\"denied\":" << totalDenied
        << ",\"failed\":" << totalFailed << ",\"unknownSources\":" << unknownSources << ",\"requestBytes\":" << totalRequestBytes
        << ",\"responseBytes\":" << totalResponseBytes << ",\"egressBytes\":" << totalRequestBytes + totalResponseBytes
        << "},\"policy\":" << policyCounts.json() << ",\"tenants\":{";
    size_t index = 0;
    for (const auto& [tenant, ledger] : tenantCounts) {
      const auto& c = *ledger;
      out << (index++ ? "," : "") << "\"" << jsonEscape(tenant) << "\":{\"requests\":" << c.requests << ",\"allowed\":" << c.allowed
          << ",\"denied\":" << countsJson(c.denied) << ",\"failed\":" << countsJson(c.failed) << ",\"inFlight\":" << c.inFlight
          << ",\"maxInFlight\":" << c.maxInFlight << ",\"requestBytes\":" << c.requestBytes << ",\"responseBytes\":" << c.responseBytes
          << ",\"egressBytes\":" << c.requestBytes + c.responseBytes << ",\"suppressedLines\":" << c.suppressedLines
          << ",\"policy\":" << c.policy.json() << "}";
    }
    out << "}}";
    return out.str();
  }

  const EgressConfig config;
  const std::string serverId;
  kj::Timer& timer;
  const kj::HttpHeaderTable& headerTable;
  std::function<std::optional<EgressSource>(const std::string&)> source;
  std::function<EgressRoute(const EgressInvocation&)> route;
  std::function<void(const std::string&, uint64_t)> metered;
  std::shared_ptr<NativeExecutionByteBudget> memory;
  std::shared_ptr<InvocationSocketBudget> sockets;
  EgressDestinations destinations;
  EgressTcp tcp;
  std::vector<kj::TlsCertificate> certificates;
  kj::Own<kj::TlsContext> tls;
  RandomBytes entropy;
  std::map<std::string, std::shared_ptr<Counts>> tenantCounts;
  PolicyCounts policyCounts;
  uint64_t totalRequests = 0, totalAllowed = 0, totalDenied = 0, totalFailed = 0, unknownSources = 0;
  uint64_t totalRequestBytes = 0, totalResponseBytes = 0;
  kj::HttpServer server{timer, headerTable, [this](kj::AsyncIoStream& connection) -> kj::Own<kj::HttpService> {
    return kj::heap<Connected>(*this, kj::downcast<KernelConnection>(connection));
  }};
  kj::TaskSet serving{*this};
};

EgressService::EgressService(const EgressConfig& config, std::string serverId, kj::Network& network, kj::Timer& timer,
    const kj::HttpHeaderTable& headerTable, std::function<std::vector<std::string>()> clusterEndpoints,
    std::function<std::optional<EgressSource>(const std::string&)> source,
    std::function<EgressRoute(const EgressInvocation&)> route,
    std::function<void(const std::string& tenant, uint64_t bytes)> metered,
    std::shared_ptr<NativeExecutionByteBudget> memory, std::shared_ptr<InvocationSocketBudget> sockets,
    egress::Lookup lookup)
    : impl(kj::heap<Impl>(config, std::move(serverId), network, timer, headerTable, std::move(clusterEndpoints), std::move(source),
          std::move(route), std::move(metered), std::move(memory), std::move(sockets), std::move(lookup))) {}
EgressService::~EgressService() noexcept(false) {}

kj::Promise<void> EgressService::request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
    kj::AsyncInputStream& requestBody, Response& response) {
  return impl->handle(method, url, headers, requestBody, response);
}

kj::Promise<void> EgressService::serve(kj::Own<kj::AsyncIoStream> connection) {
  return impl->server.listenHttp(kj::heap<KernelConnection>(kj::mv(connection)));
}

kj::Promise<void> EgressService::listen(kj::ConnectionReceiver& socket) {
  while (true) impl->serving.add(serve(co_await socket.accept()));
}

kj::Promise<void> EgressService::endConnections(std::string reason) { return impl->tcp.endAll(std::move(reason)); }

kj::Promise<void> EgressService::run() {
  while (true) {
    co_await impl->destinations.refreshCluster();
    if (impl->destinations.markReady()) {
      const auto& cluster = impl->destinations.clusterAddresses();
      std::cout << "[egress] {\"serverId\":\"" << jsonEscape(impl->serverId) << "\",\"event\":\"ready\",\"clusterAddresses\":"
                << cluster.addresses.size() << ",\"clusterRanges\":" << cluster.ranges.size()
                << ",\"defaultPolicy\":\"" << impl->config.defaultPolicy << "\",\"tcpPublicPorts\":\""
                << portListText(impl->config.tcpPublicPorts) << "\",\"tcpPrivatePorts\":\"" << portListText(impl->config.tcpPrivatePorts)
                << "\"}" << std::endl;
      if (const auto ports = impl->destinations.otherNodePorts(); !ports.empty())
        std::cout << "[egress] {\"serverId\":\"" << jsonEscape(impl->serverId) << "\",\"event\":\"warning\",\"ports\":\"" << ports
                  << "\",\"warning\":\"the nodes listen on ports other than 8930 and 8934: list every address of every node in "
                     "egress.clusterAddresses, since a node knows only its own addresses and the advertised ones of the others\"}" << std::endl;
      if (!impl->config.tcpPublicPorts.empty() && !impl->destinations.publicAddressConfigured())
        std::cout << "[egress] {\"serverId\":\"" << jsonEscape(impl->serverId) << "\",\"event\":\"warning\",\"warning\":\"egress."
                     "tcpPublicPorts opens ports, and egress.clusterAddresses holds no public address: a node cannot see its own "
                     "public address behind a NAT, so these ports are open to tenants there too until it is listed\"}" << std::endl;
    }
    co_await impl->timer.afterDelay(CLUSTER_REFRESH_MS * kj::MILLISECONDS);
  }
}

std::string EgressService::json() const { return impl->json(); }

uint64_t EgressService::egressBytes(const std::string& tenant) const {
  auto found = impl->tenantCounts.find(tenant);
  return found == impl->tenantCounts.end() ? 0 : found->second->requestBytes + found->second->responseBytes;
}

void EgressService::check(const EgressConfig& config) {
  for (const auto& text : config.clusterAddresses) requireClusterEntry(text);
}

}  // namespace coworkerd
