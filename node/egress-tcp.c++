// Raw TCP for tenant code: see egress-tcp.h.
#include "egress-tcp.h"
#include "native-resource-plan.h"
#include "support.h"

#include <kj/debug.h>

#include <algorithm>
#include <iomanip>
#include <iostream>
#include <sstream>

namespace coworkerd {
namespace {

using namespace egress;

constexpr const char* ERROR_HEADER = "x-coworkerd-egress-error";
constexpr const char* PROXY_STATUS_HEADER = "proxy-status";
constexpr const char *DENIED = "EGRESS_DENIED", *FAILED = "EGRESS_FAILED";
constexpr uint16_t SMTP_PORT = 25;
// All tunnels of a node together: at most this part of the descriptors and of the memory that requests share.
constexpr uint64_t NODE_SHARE = 4;
constexpr uint64_t DESCRIPTORS = 2;  // the kernel's connection and the target's
// An open tunnel is ended when this many looks one after another give the same reason.
constexpr auto LOOK_INTERVAL = 250 * kj::MILLISECONDS;
constexpr unsigned LOOKS = 2;
constexpr double LIMIT_LINE_INTERVAL_MS = 1000;

bool contains(const std::vector<PortRange>& ports, uint16_t port) {
  return port != SMTP_PORT && std::any_of(ports.begin(), ports.end(), [port](const PortRange& range) {
    return range.first <= port && port <= range.last;
  });
}

std::string countsJson(const std::map<std::string, uint64_t>& values) {
  std::string out = "{";
  for (const auto& [name, count] : values)
    out += std::string(out.size() > 1 ? "," : "") + "\"" + jsonEscape(name) + "\":" + std::to_string(count);
  return out + "}";
}
}  // namespace

struct EgressTcp::Ledger {
  uint64_t connects = 0, opened = 0, toTargetBytes = 0, toScriptBytes = 0;
  uint32_t open = 0, maxOpen = 0;
  std::map<std::string, uint64_t> refused, ended;
  uint64_t suppressedLines = 0;
  double tokens = -1, refilledAtMs = 0, lastLimitLineMs = -1e18;
};

// Counts against the tenant's limit until the target's connection is closed.
struct EgressTcp::Slot {
  explicit Slot(std::shared_ptr<Ledger> ledger): ledger(std::move(ledger)) {
    this->ledger->maxOpen = std::max(this->ledger->maxOpen, ++this->ledger->open);
  }
  ~Slot() { --ledger->open; }
  std::shared_ptr<Ledger> ledger;
};

struct EgressTcp::Connection {
  Connection(EgressTcp& owner, EgressCaller caller): owner(owner), caller(std::move(caller)) {
    at = owner.connections.insert(owner.connections.end(), this);
  }
  ~Connection() {
    owner.connections.erase(at);
    if (logged) return;
    // The kernel hung up before the answer, or the node stops.
    rule = result.empty() ? "abandoned" : "closed";
    if (result.empty()) result = "failed";
    owner.log(*this);
  }

  EgressTcp& owner;
  std::list<Connection*>::iterator at;
  EgressCaller caller;
  std::string tenant = "-", host, address, result, rule;
  uint16_t port = 0;
  uint32_t status = 0;
  bool logged = false;
  uint64_t toTargetBytes = 0, toScriptBytes = 0;
  const double startedAt = monotonicTimeMs();
  std::shared_ptr<Ledger> ledger;
  std::function<bool()> held;
  std::function<std::optional<EgressStanding>()> standing;
  bool privateNetwork = false;
  // In the order of release, last to first: the tunnel (its target's descriptor), then what it counted against.
  kj::Own<Slot> slot;
  kj::Own<Tunnel> tunnel;
  kj::Promise<void> watching = nullptr;
};

EgressTcp::EgressTcp(const EgressConfig& config, std::string serverId, kj::Timer& timer,
    const kj::HttpHeaderTable& headerTable, EgressDestinations& destinations,
    std::function<EgressRoute(const EgressInvocation&)> route,
    std::function<void(const std::string& tenant, uint64_t bytes)> metered,
    std::shared_ptr<NativeExecutionByteBudget> memory, std::shared_ptr<InvocationSocketBudget> sockets)
    : config(config), serverId(std::move(serverId)), timer(timer), headerTable(headerTable), destinations(destinations),
      route(std::move(route)), metered(std::move(metered)), memory(std::move(memory)),
      recordShare(this->memory ? std::make_shared<NativeExecutionByteBudget>(this->memory->limit / NODE_SHARE) : nullptr),
      sockets(std::move(sockets)), finishing(*this) {}
EgressTcp::~EgressTcp() noexcept(false) {}

void EgressTcp::taskFailed(kj::Exception&& error) {
  std::cerr << "[egress] a connection did not end in order: " << error.getDescription().cStr() << std::endl;
}

Rule EgressTcp::rule(uint16_t port, bool privateNetwork) const {
  return [this, port, privateNetwork](Reach reach) -> std::string {
    if (reach == Reach::PRIVATE) {
      if (!privateNetwork) return "private-network";
      return contains(config.tcpPrivatePorts, port) ? "" : "port";
    }
    if (config.defaultPolicy != "public") return "default-deny";
    return contains(config.tcpPublicPorts, port) ? "" : "port";
  };
}

std::string EgressTcp::limit(Ledger& ledger) {
  if (config.tcpConcurrency > 0 && ledger.open >= config.tcpConcurrency) return "concurrency-limit";
  const double perSecond = config.tcpConnectsPerSecond;
  if (perSecond == 0) return "";
  const double now = monotonicTimeMs();
  ledger.tokens = ledger.tokens < 0 ? perSecond :
      std::min(perSecond, ledger.tokens + (now - ledger.refilledAtMs) * perSecond / 1000.0);
  ledger.refilledAtMs = now;
  if (ledger.tokens < 1) return "rate-limit";
  ledger.tokens -= 1;
  return "";
}

void EgressTcp::log(Connection& c) {
  c.logged = true;
  const bool limited = c.rule == "concurrency-limit" || c.rule == "rate-limit";
  uint64_t suppressed = 0;
  if (limited && c.ledger) {
    const double now = monotonicTimeMs();
    if (now - c.ledger->lastLimitLineMs < LIMIT_LINE_INTERVAL_MS) { ++c.ledger->suppressedLines; return; }
    c.ledger->lastLimitLineMs = now;
    suppressed = std::exchange(c.ledger->suppressedLines, 0);
  }
  std::ostringstream line;
  line << std::setprecision(6) << "[egress] {\"serverId\":\"" << jsonEscape(serverId) << "\",\"tenant\":\"" << jsonEscape(c.tenant)
       << "\",\"workerId\":\"" << jsonEscape(c.caller.workerId) << "\",\"versionId\":\"" << jsonEscape(c.caller.versionId)
       << "\",\"processId\":\"" << jsonEscape(c.caller.processId) << "\",\"method\":\"CONNECT\",\"scheme\":\"tcp\",\"host\":\""
       << jsonEscape(c.host) << "\",\"port\":" << c.port << ",\"address\":\"" << jsonEscape(c.address) << "\",\"result\":\""
       << c.result << "\",\"rule\":" << (c.rule.empty() ? std::string("null") : "\"" + jsonEscape(c.rule) + "\"")
       << ",\"status\":" << c.status << ",\"requestBytes\":" << c.toTargetBytes << ",\"responseBytes\":" << c.toScriptBytes
       << ",\"durationMs\":" << (monotonicTimeMs() - c.startedAt) << ",\"kind\":\"tcp\"";
  if (limited) line << ",\"suppressedSinceLastLine\":" << suppressed;
  line << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}";
  std::cout << line.str() << std::endl;
}

void EgressTcp::refuse(kj::HttpService::ConnectResponse& response, Connection& c, Refusal refusal) {
  c.result = refusal.code == FAILED ? "failed" : "denied";
  c.rule = refusal.reason;
  c.status = refusal.status;
  if (c.ledger) ++c.ledger->refused[refusal.reason];
  log(c);
  kj::HttpHeaders headers(headerTable);
  headers.add(kj::str(ERROR_HEADER), kj::str(refusal.code, ": ", refusal.reason.c_str()));
  headers.add(kj::str(PROXY_STATUS_HEADER), kj::str("coworkerd; error=", refusal.proxyError));
  response.reject(refusal.status, refusal.status == 403 ? "Forbidden"_kj : refusal.status == 410 ? "Gone"_kj :
      refusal.status == 429 ? "Too Many Requests"_kj : refusal.status == 503 ? "Service Unavailable"_kj : "Bad Gateway"_kj,
      headers, uint64_t(0));
}

// Both limits apply to the same allocation. Give the two credits back with that
// direction's buffer, even when the other direction is still draining.
kj::Array<kj::byte> EgressTcp::tryRecordBuffer() const {
  if (!memory) return kj::heapArray<kj::byte>(MAX_RECORD_BYTES);
  auto share = kj::heap<NativeExecutionByteCredit>(recordShare, NativeExecutionBytes::EGRESS, MAX_RECORD_BYTES);
  if (!share->isAcquired()) return nullptr;
  auto credit = kj::heap<NativeExecutionByteCredit>(memory, NativeExecutionBytes::EGRESS, MAX_RECORD_BYTES);
  if (!credit->isAcquired()) return nullptr;
  return kj::heapArray<kj::byte>(MAX_RECORD_BYTES).attach(kj::mv(share), kj::mv(credit));
}

kj::Promise<void> EgressTcp::connect(kj::StringPtr authority, EgressCaller caller, kj::AsyncIoStream& connection,
    KernelConnection& socket, kj::HttpService::ConnectResponse& response) {
  auto c = kj::heap<Connection>(*this, std::move(caller));
  // For the log, and nothing else yet: what is refused before the checks also names its destination.
  auto destination = parseAuthority(authority.cStr());
  const auto port = destination ? parsePort(destination->port) : std::nullopt;
  if (destination) c->host = destination->host;
  c->port = port.value_or(0);
  if (!c->caller.known) {
    ++unknownSources;
    co_return refuse(response, *c, {DENIED, "unknown-source", 403, "http_request_denied"});
  }
  c->tenant = c->caller.tenant;
  if (!config.on()) co_return refuse(response, *c, {DENIED, "mode-off", 403, "http_request_denied"});
  auto plan = route(c->caller.invocation);
  // As for fetch(): what an outbound Worker connects to for a customer counts against the customer, so that one customer
  // cannot use up the others' connections. The grant is the outbound Worker's own.
  if (plan.operation) c->tenant = plan.operation->source.tenant;
  c->held = std::move(plan.held);
  c->standing = std::move(plan.standing);
  auto& ledger = ledgers[c->tenant];
  if (!ledger) ledger = std::make_shared<Ledger>();
  c->ledger = ledger;
  ++c->ledger->connects;
  // The node's share. `connections` holds this one already, and those that are still being opened or finished.
  if (sockets && (sockets->acceptedOverBudget() || connections.size() * DESCRIPTORS > sockets->limit / NODE_SHARE))
    co_return refuse(response, *c, {FAILED, "node descriptors", 502, "connection_limit_reached"});
  // Cover concurrent lookups and dials too. No target sees a connection
  // until we have both buffers, and a failed open releases them here.
  auto fromScript = tryRecordBuffer();
  auto fromTarget = fromScript.size() ? tryRecordBuffer() : kj::Array<kj::byte>(nullptr);
  if (fromTarget.size() == 0)
    co_return refuse(response, *c, {FAILED, "node egress memory", 502, "connection_limit_reached"});
  switch (plan.charge(c->caller.invocation).result) {
    case EgressDebit::charged: break;
    case EgressDebit::unknownSource:
      co_return refuse(response, *c, {DENIED, "unknown-source", 403, "http_request_denied"});
    case EgressDebit::outboundUnavailable:
      co_return refuse(response, *c, {FAILED, "outbound-unavailable", 503, "http_request_denied"});
    case EgressDebit::exhausted:
      co_return refuse(response, *c, {"SUBREQUEST_BUDGET_EXHAUSTED", "this invocation has no remaining subrequests", 429,
          "http_request_denied"});
    case EgressDebit::expired:
      co_return refuse(response, *c, {"LEASE_EXPIRED", "the calling invocation has ended", 410, "http_request_denied"});
  }
  const auto now = c->standing ? c->standing() : std::nullopt;
  if (now && now->deleted) co_return refuse(response, *c, {DENIED, "tenant-deleted", 403, "http_request_denied"});
  c->privateNetwork = plan.privateNetwork && (!now || now->privateNetwork);
  // An outbound Worker sees requests, and a raw connection would pass it by.
  if (plan.policy || (now && now->outbound)) co_return refuse(response, *c, {DENIED, "outbound-worker", 403, "http_request_denied"});
  if (auto refused = limit(*c->ledger); !refused.empty())
    co_return refuse(response, *c, {DENIED, refused, 429, "connection_limit_reached"});
  c->slot = kj::heap<Slot>(c->ledger);
  if (!destination || !port) co_return refuse(response, *c, {DENIED, "url", 403, "http_request_denied"});
  if (!contains(config.tcpPublicPorts, *port) && !contains(config.tcpPrivatePorts, *port))
    co_return refuse(response, *c, {DENIED, "port", 403, "http_request_denied"});
  if (!closing.empty()) co_return refuse(response, *c, {FAILED, closing, 502, "connection_limit_reached"});

  auto opened = co_await destinations.open(std::move(*destination), *port, rule(*port, c->privateNetwork),
      timer.now() + config.timeoutMs * kj::MILLISECONDS, EgressDestinations::View::CURRENT, c->tenant);
  c->address = opened.address;
  if (!opened.stream) {
    if (opened.denied) co_return refuse(response, *c, {DENIED, opened.reason, 403,
        opened.reason == "port" || opened.reason == "default-deny" ? "http_request_denied" : "destination_ip_prohibited"});
    co_return refuse(response, *c, {FAILED, opened.reason, 502, opened.reason == "dns" ? "dns_error" :
        opened.reason == "timeout" ? "connection_timeout" : opened.reason == "node descriptors" ? "connection_limit_reached" :
        opened.unroutable ? "destination_ip_unroutable" : "connection_refused"});
  }
  if (!closing.empty()) co_return refuse(response, *c, {FAILED, closing, 502, "connection_limit_reached"});
  ++c->ledger->opened;
  c->result = "allowed";
  c->status = 200;
  c->tunnel = kj::heap<Tunnel>(kj::mv(opened.stream), kj::mv(fromTarget), timer,
      Tunnel::Times{config.tcpIdleMs * kj::MILLISECONDS, config.timeoutMs * kj::MILLISECONDS},
      [this, &c = *c](bool toTarget, size_t bytes) {
        (toTarget ? c.toTargetBytes : c.toScriptBytes) += bytes;
        (toTarget ? c.ledger->toTargetBytes : c.ledger->toScriptBytes) += bytes;
        if (metered) metered(c.tenant, bytes);
      });
  c->watching = watch(*c).eagerlyEvaluate(nullptr);
  // Until here a kernel that hangs up ends this coroutine, and with it the lookup or the dialling.
  socket.startTunnel();
  response.accept(200, "OK", kj::HttpHeaders(headerTable));
  co_await c->tunnel->relay(connection, kj::mv(fromScript));
  // The kernel's connection closes with the return, and the target's when it has what was sent.
  finishing.add(finish(kj::mv(c)));
}

kj::Promise<void> EgressTcp::finish(kj::Own<Connection> c) {
  co_await c->tunnel->settle();
  c->rule = c->tunnel->outcome();
  ++c->ledger->ended[c->rule.empty() ? "closed" : c->rule];
  log(*c);
}

// Why this connection would not be opened now, "" when it would. The node's own knowledge is asked, never the object store,
// and what it does not know at this moment is no reason.
std::string EgressTcp::objection(const Connection& c) const {
  // An object can go on running here for a while after its shard went to another node: nothing tells its process, and only
  // its next write is refused. Its connections must not go on beside those of the new owner.
  if (c.held && !c.held()) return "owner-lost";
  const auto now = c.standing ? c.standing() : std::nullopt;
  if (now && now->deleted) return "tenant-deleted";
  if (now && now->outbound) return "outbound-worker";
  const auto address = parseIp(c.address);
  if (!address) return "";
  const auto refused = destinations.refusedNow(*address, c.port, rule(c.port, c.privateNetwork && (!now || now->privateNetwork)));
  return refused == "private-network" ? "grant-withdrawn" : refused;
}

kj::Promise<void> EgressTcp::watch(Connection& c) {
  std::string reason;
  for (unsigned looks = 0; looks < LOOKS;) {
    co_await timer.afterDelay(LOOK_INTERVAL);
    auto found = objection(c);
    looks = found.empty() ? 0 : found == reason ? looks + 1 : 1;
    reason = std::move(found);
  }
  c.tunnel->end(std::move(reason));
}

kj::Promise<void> EgressTcp::endAll(std::string reason) {
  closing = std::move(reason);
  for (auto* c : connections) if (c->tunnel.get() != nullptr) c->tunnel->end(closing);
  const auto until = timer.now() + Tunnel::NODE_END_LIMIT + 100 * kj::MILLISECONDS;
  while (!connections.empty() && timer.now() < until) co_await timer.afterDelay(5 * kj::MILLISECONDS);
}

std::string EgressTcp::json() const {
  std::ostringstream out;
  out << "{\"publicPorts\":\"" << portListText(config.tcpPublicPorts) << "\",\"privatePorts\":\""
      << portListText(config.tcpPrivatePorts) << "\",\"idleMs\":" << config.tcpIdleMs << ",\"concurrency\":" << config.tcpConcurrency
      << ",\"connectsPerSecond\":" << config.tcpConnectsPerSecond << ",\"connections\":" << connections.size()
      << ",\"unknownSources\":" << unknownSources << ",\"tenants\":{";
  bool first = true;
  for (const auto& [tenant, ledger] : ledgers) {
    out << (first ? "" : ",") << "\"" << jsonEscape(tenant) << "\":{\"connects\":" << ledger->connects << ",\"opened\":" << ledger->opened
        << ",\"open\":" << ledger->open << ",\"maxOpen\":" << ledger->maxOpen << ",\"refused\":" << countsJson(ledger->refused)
        << ",\"ended\":" << countsJson(ledger->ended) << ",\"requestBytes\":" << ledger->toTargetBytes << ",\"responseBytes\":"
        << ledger->toScriptBytes << ",\"suppressedLines\":" << ledger->suppressedLines << "}";
    first = false;
  }
  out << "}}";
  return out.str();
}

}  // namespace coworkerd
