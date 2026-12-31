#include "egress.h"
#include "egress-address-table.h"
#include "native-resource-plan.h"
#include "support.h"

#include <kj/debug.h>
#include <kj/timer.h>

#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <csignal>
#include <functional>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

// The node's side of the contract for raw TCP, against a plain client on a Unix socket in place of the kernel. The client
// writes and reads the request, the answer and the records as bytes, with no code of the node.
namespace {
using namespace coworkerd;
using egress::table::DialRecorder;
using egress::table::Names;

const std::string PUBLIC = "1.1.1.1", OTHER_PUBLIC = "5.6.7.0", PRIVATE = "10.0.0.5";

// Dials what the table says in place of the checked address. The rest is what the node does.
class Redirect final: public kj::Network {
public:
  explicit Redirect(kj::Network& real, kj::WaitScope& wait): real(real), wait(wait) {}
  std::vector<std::string> dialled;
  std::map<std::string, std::string> targets;  // "ADDRESS PORT" to a real address, or "hang", "unroutable"
  std::function<void()> onDial = [] {};
  kj::Promise<kj::Own<kj::NetworkAddress>> parseAddress(kj::StringPtr text, uint) override {
    KJ_FAIL_REQUIRE("a name or an address's text reached the dialling", text);
  }
  kj::Own<kj::NetworkAddress> getSockaddr(const void* sockaddr, uint length) override {
    DialRecorder recorder;
    kj::runCatchingExceptions([&] { recorder.getSockaddr(sockaddr, length); });
    dialled.push_back(recorder.dialled.at(0));
    onDial();
    auto found = targets.find(dialled.back());
    KJ_REQUIRE(found != targets.end(), "the fixture has no such target", dialled.back().c_str());
    return kj::heap<Target>(found->second, real, wait);
  }
  kj::Own<kj::Network> restrictPeers(kj::ArrayPtr<const kj::StringPtr>, kj::ArrayPtr<const kj::StringPtr>) override {
    KJ_UNREACHABLE;
  }
private:
  struct Target final: public kj::NetworkAddress {
    Target(std::string to, kj::Network& real, kj::WaitScope&): to(std::move(to)), real(real) {}
    kj::Promise<kj::Own<kj::AsyncIoStream>> connect() override {
      if (to == "hang") return kj::NEVER_DONE;
      if (to == "unroutable") return KJ_EXCEPTION(DISCONNECTED, "connect()", strerror(EHOSTUNREACH));
      return real.parseAddress(to.c_str()).then([](kj::Own<kj::NetworkAddress> address) {
        auto connecting = address->connect();
        return connecting.attach(kj::mv(address));
      });
    }
    kj::Promise<kj::AuthenticatedStream> connectAuthenticated() override { KJ_UNREACHABLE; }
    kj::Own<kj::ConnectionReceiver> listen() override { KJ_UNREACHABLE; }
    kj::Own<kj::NetworkAddress> clone() override { KJ_UNREACHABLE; }
    kj::String toString() override { return kj::str(to.c_str()); }
    const std::string to;
    kj::Network& real;
  };
  kj::Network& real;
  kj::WaitScope& wait;
};

std::string record(const std::string& content) {
  std::string out;
  for (int shift : {24, 16, 8, 0}) out.push_back(static_cast<char>(content.size() >> shift & 0xff));
  return out + content;
}
const std::string END = record("");
std::string pattern(size_t size) {
  std::string out(size, 0);
  for (size_t i = 0; i < size; ++i) out[i] = static_cast<char>('a' + (i * 7 + i / 251) % 26);
  return out;
}
std::string records(const std::string& content) {
  std::string out;
  for (size_t at = 0; at < content.size(); at += 16384) out += record(content.substr(at, 16384));
  return out;
}

struct Received {
  std::string bytes;
  bool reset = false;  // and not an end of data
};
struct Relayed {
  std::string content;
  bool ended = false, torn = false, more = false;
};
Relayed parse(const std::string& bytes) {
  Relayed out;
  size_t at = 0;
  while (at < bytes.size()) {
    if (out.ended) { out.more = true; break; }
    if (bytes.size() - at < 4) { out.torn = true; break; }
    size_t size = 0;
    for (int i = 0; i < 4; ++i) size = size << 8 | static_cast<unsigned char>(bytes[at + i]);
    at += 4;
    KJ_REQUIRE(size <= 16384, "a longer record than the contract allows", size);
    if (size == 0) { out.ended = true; continue; }
    if (bytes.size() - at < size) { out.torn = true; break; }
    out.content += bytes.substr(at, size);
    at += size;
  }
  return out;
}

struct Options {
  EgressConfig config = [] {
    EgressConfig c;
    c.systemTrustStore = false;
    c.dnsCacheMs = 0;
    c.clusterAddresses = egress::table::configuredClusterAddresses();
    c.tcpPublicPorts = c.tcpPrivatePorts = {{1, 65535}};
    c.tcpConcurrency = c.tcpConnectsPerSecond = 0;
    return c;
  }();
  bool grant = true, durable = false;
  std::vector<std::string> endpoints = egress::table::clusterEndpoints();
  std::function<EgressDebit(const EgressInvocation&)> charge = [](const EgressInvocation&) { return EgressDebit::charged; };
  std::function<void(EgressRoute&, const EgressInvocation&)> route = [](EgressRoute&, const EgressInvocation&) {};
  std::shared_ptr<NativeExecutionByteBudget> memory;
  std::shared_ptr<InvocationSocketBudget> sockets;
};

struct Fixture;
// The kernel's end.
struct Client {
  kj::Own<kj::AsyncIoStream> stream;
  uint status = 0;
  std::string error, proxyStatus;
  std::string early;  // bytes that came with the answer
};

struct Fixture {
  explicit Fixture(Options given = {}, kj::Network* other = nullptr)
      : options(std::move(given)), logs(), original(std::cout.rdbuf(logs.rdbuf())), io(kj::setupAsyncIo()), wait(io.waitScope),
        timer(io.provider->getTimer()), network(io.provider->getNetwork(), wait),
        service(kj::heap<EgressService>(options.config, "fixture", other ? *other : static_cast<kj::Network&>(network), timer, table,
            [this] { return endpoints; },
            [this](const std::string& token) -> std::optional<EgressSource> {
              if (token == "fixture") return EgressSource{"copy", 1, options.durable};
              return std::nullopt;
            },
            [this](const EgressInvocation& invocation) {
              EgressRoute route;
              route.charge = [this](const EgressInvocation& caller) { ++charges; return options.charge(caller); };
              route.privateNetwork = options.grant;
              options.route(route, invocation);
              return route;
            },
            [this](const std::string& tenant, uint64_t bytes) { metered[tenant] += bytes; }, options.memory, options.sockets,
            names.lookup())),
        updates(service->run().eagerlyEvaluate(nullptr)) {
    names.addresses["tenant.test"] = {PUBLIC};
  }
  ~Fixture() { std::cout.rdbuf(original); }

  // A real target. Its receive buffer can be a small one.
  struct Target {
    kj::Own<kj::ConnectionReceiver> receiver;
    std::string address;
  };
  Target listen(int receiveBuffer = 0) {
    auto receiver = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(wait)->listen();
    if (receiveBuffer) receiver->setsockopt(SOL_SOCKET, SO_RCVBUF, &receiveBuffer, sizeof(receiveBuffer));
    const auto address = "127.0.0.1:" + std::to_string(receiver->getPort());
    return {kj::mv(receiver), address};
  }
  void send(kj::AsyncOutputStream& to, const std::string& bytes) {
    to.write(kj::arrayPtr(reinterpret_cast<const kj::byte*>(bytes.data()), bytes.size())).wait(wait);
  }
  // The node stops: first what it does for its connections, then the service.
  void stop() {
    servers.clear();
    updates = nullptr;
    service = nullptr;
  }
  std::string source(const std::string& worker = "customer/api", const std::string& fields = "") {
    return "fixture {\"workerId\":\"" + worker + "\",\"versionId\":\"v2\",\"invocationId\":\"one\"" + fields + "}";
  }
  Client open(const std::string& authority, std::string header) {
    auto pipe = io.provider->newTwoWayPipe();
    servers.add(service->serve(kj::mv(pipe.ends[0])).eagerlyEvaluate([](kj::Exception&& e) { KJ_LOG(ERROR, e); }));
    Client client{kj::mv(pipe.ends[1]), 0, {}, {}, {}};
    send(*client.stream, "CONNECT " + authority + " HTTP/1.1\r\n" +
        (header.empty() ? "" : "x-coworkerd-egress-source: " + header + "\r\n") + "\r\n");
    return client;
  }
  void answer(Client& client) {
    std::string text;
    while (text.find("\r\n\r\n") == std::string::npos) {
      char buffer[4096];
      const auto size = timer.timeoutAfter(20 * kj::SECONDS, client.stream->tryRead(buffer, 1, sizeof(buffer))).wait(wait);
      KJ_REQUIRE(size > 0, "no answer", text.c_str());
      text.append(buffer, size);
    }
    const auto end = text.find("\r\n\r\n");
    client.early = text.substr(end + 4);
    std::istringstream lines(text.substr(0, end));
    std::string line, version;
    std::getline(lines, line);
    std::istringstream(line) >> version >> client.status;
    unsigned lengths = 0;
    while (std::getline(lines, line)) {
      if (line.ends_with('\r')) line.pop_back();
      const auto colon = line.find(": ");
      auto name = egress::lower(line.substr(0, colon));
      if (name == "x-coworkerd-egress-error") client.error = line.substr(colon + 2);
      if (name == "proxy-status") client.proxyStatus = line.substr(colon + 2);
      if (name == "content-length") { ++lengths; KJ_REQUIRE(line.substr(colon + 2) == "0", "a refusal has no body"); }
      KJ_REQUIRE(name != "transfer-encoding");
    }
    if (client.status == 200) KJ_REQUIRE(client.error.empty() && client.proxyStatus.empty() && lengths == 0 && client.early.empty());
    else KJ_REQUIRE(client.early.empty());
  }
  Client connect(const std::string& authority, const std::string& worker = "customer/api") {
    auto client = open(authority, source(worker));
    answer(client);
    return client;
  }
  // "STATUS ERROR | PROXY-STATUS" of a refusal.
  std::string refusal(const std::string& authority, const std::string& worker = "customer/api") {
    auto client = connect(authority, worker);
    return std::to_string(client.status) + " " + client.error + " | " + client.proxyStatus;
  }
  kj::Promise<Received> receive(kj::AsyncInputStream& from, size_t portion = 65536, kj::Duration pause = 0 * kj::MILLISECONDS,
      size_t most = kj::maxValue) {
    Received out;
    auto buffer = kj::heapArray<char>(portion);
    while (out.bytes.size() < most) {
      if (pause > 0 * kj::MILLISECONDS) co_await timer.afterDelay(pause);
      size_t size = 0;
      try {
        size = co_await from.tryRead(buffer.begin(), 1, kj::min(portion, most - out.bytes.size()));
      } catch (const kj::Exception& error) {
        KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED, error);
        out.reset = true;
      }
      if (size == 0) break;
      out.bytes.append(buffer.begin(), size);
    }
    co_return out;
  }
  template <typename T> T soon(kj::Promise<T> promise, kj::Duration limit = 8 * kj::SECONDS) {
    return timer.timeoutAfter(limit, kj::mv(promise)).wait(wait);
  }
  void pause(uint64_t ms) { timer.afterDelay(ms * kj::MILLISECONDS).wait(wait); }
  // Waits for the log line of a connection that has ended, and gives its rule.
  std::string ended(size_t count = 1) {
    const auto until = timer.now() + 8 * kj::SECONDS;
    while (true) {
      std::vector<std::string> rules;
      std::istringstream log(logs.str());
      for (std::string line; std::getline(log, line);) {
        if (line.find("\"result\":\"allowed\"") == std::string::npos || line.find("\"kind\":\"tcp\"") == std::string::npos) continue;
        const auto at = line.find("\"rule\":") + 7;
        rules.push_back(line.substr(at, line.find(',', at) - at));
      }
      if (rules.size() >= count) { KJ_REQUIRE(rules.size() == count); return rules.back(); }
      const auto lines = logs.str();
      KJ_REQUIRE(timer.now() < until, "no line for a connection that has ended", lines.c_str());
      pause(2);
    }
  }
  bool said(const std::string& text) { return logs.str().find(text) != std::string::npos; }

  Options options;
  std::ostringstream logs;
  std::streambuf* original;
  kj::AsyncIoContext io;
  kj::WaitScope& wait;
  kj::Timer& timer;
  kj::HttpHeaderTable table;
  std::vector<std::string> endpoints = options.endpoints;
  Names names;
  Redirect network;
  std::map<std::string, uint64_t> metered;
  unsigned charges = 0;
  kj::Own<EgressService> service;
  kj::Promise<void> updates;
  kj::Vector<kj::Promise<void>> servers;
};

// ---- Which destinations ---------------------------------------------------------------------------------------
std::string denied(const std::string& reason) {
  const bool general = reason == "port" || reason == "default-deny" || reason == "url" || reason == "outbound-worker";
  return "403 EGRESS_DENIED: " + reason + " | coworkerd; error=" + (general ? "http_request_denied" : "destination_ip_prohibited");
}
const std::string DIALLED = "502 EGRESS_FAILED: connect | coworkerd; error=connection_refused";

void addresses(bool grant) {
  Options options;
  options.grant = grant;
  DialRecorder recorder;
  Fixture f(options, &recorder);
  for (const auto& row : egress::table::rows()) {
    const auto& reason = grant ? row.withGrant : row.withoutGrant;
    f.names.addresses["tenant.test"] = {row.address};
    for (const std::string host : {egress::table::asHost(row.address), std::string("tenant.test"), std::string("Tenant.Test.")}) {
      recorder.dialled.clear();
      f.names.asked.erase("tenant.test");
      const auto answer = f.refusal(host + ":5432");
      KJ_REQUIRE(answer == (reason.empty() ? DIALLED : denied(reason)), host.c_str(), row.address.c_str(), answer.c_str(), reason.c_str());
      KJ_REQUIRE(f.names.asked["tenant.test"] == (host[0] == 't' || host[0] == 'T' ? 1u : 0u), "one lookup for a name", host.c_str());
      if (reason.empty()) {
        const auto checked = egress::parseIp(row.address).value().text() + " 5432";
        KJ_REQUIRE(recorder.dialled == std::vector<std::string>{checked}, "the checked address is dialled", host.c_str());
      } else {
        KJ_REQUIRE(recorder.dialled.empty(), "a refused address was dialled", host.c_str());
      }
    }
    if (reason.empty()) continue;
    for (const auto& both : {std::vector<std::string>{PUBLIC, row.address}, std::vector<std::string>{row.address, PUBLIC}}) {
      f.names.addresses["tenant.test"] = both;
      KJ_REQUIRE(f.refusal("tenant.test:5432") == denied(reason), row.address.c_str());
      KJ_REQUIRE(recorder.dialled.empty());
    }
  }
  recorder.dialled.clear();
  // The cluster's own addresses on their own ports too.
  for (const std::string port : {"5432", "8934", "8940", "9000", "443"})
    for (const auto& endpoint : {egress::table::CLUSTER_NODE, egress::table::CLUSTER_STORE, egress::table::CLUSTER_CONTROL_PLANE,
             egress::table::CLUSTER_CONTROL_NAME, egress::table::CLUSTER_CONTROL_NAMED})
      KJ_REQUIRE(f.refusal(std::string(endpoint) + ":" + port) == denied("cluster"), endpoint, port.c_str());
  // A name of the cluster is refused as a name.
  f.names.addresses[egress::table::CLUSTER_CONTROL_NAME] = {OTHER_PUBLIC};
  KJ_REQUIRE(f.refusal(std::string(egress::table::CLUSTER_CONTROL_NAME) + ".:5432") == denied("cluster"));
  KJ_REQUIRE(recorder.dialled.empty());
}

// What is no HOST:PORT, and what only the system's resolver takes for an address.
void authorities() {
  DialRecorder recorder;
  Fixture f({}, &recorder);
  f.names.addresses["127.1"] = f.names.addresses["0x7f000002"] = {"127.0.0.2"};
  for (const std::string host : {"127.1", "0x7f000002", "127.0.0.2.", "[::ffff:127.0.0.2]"})
    KJ_REQUIRE(f.refusal(host + ":5432") == denied("loopback"), host.c_str());
  for (const std::string host : {"1.1.1.1", "1.1.1.1:", "1.1.1.1:0", "1.1.1.1:65536", "1.1.1.1:+80", "1.1.1.1:5432x", "tenant.test",
           "[::1]", "::1:5432", "[1.1.1.1]:5432", "user@1.1.1.1:5432", ":5432", "a..b:5432", "http://1.1.1.1:5432", "1.1.1.1:5432/x"})
    KJ_REQUIRE(f.refusal(host) == denied("url"), host.c_str());
  KJ_REQUIRE(recorder.dialled.empty());
}

// The port lists: each for its kind of address, port 25 in neither, and the grant opens no public port.
void ports() {
  struct Case {
    std::vector<PortRange> publicPorts, privatePorts;
    bool grant;
    std::string policy, address;
    uint16_t port;
    std::string reason;  // "" where it is dialled
  };
  const std::vector<PortRange> all = {{1, 65535}}, none;
  const std::vector<Case> cases = {
    // The default configuration.
    {none, none, false, "public", PUBLIC, 443, "port"}, {none, none, true, "public", PUBLIC, 443, "port"},
    {none, none, true, "public", PRIVATE, 443, "port"}, {none, none, true, "public", PUBLIC, 5432, "port"},
    {none, none, true, "public", "127.0.0.1", 5432, "port"},
    // A port in the other list only.
    {{{5432, 5432}}, none, true, "public", PUBLIC, 5432, ""}, {{{5432, 5432}}, none, true, "public", PRIVATE, 5432, "port"},
    {none, {{5432, 5432}}, true, "public", PUBLIC, 5432, "port"}, {none, {{5432, 5432}}, true, "public", PRIVATE, 5432, ""},
    // The grant is needed for a private address, and adds nothing on a public one.
    {{{5432, 5432}}, {{5432, 5432}}, false, "public", PRIVATE, 5432, "private-network"},
    {{{5432, 5432}}, {{6379, 6379}}, true, "public", PUBLIC, 6379, "port"},
    {{{5432, 5432}}, {{6379, 6379}}, true, "public", PUBLIC, 443, "port"},
    {{{5432, 5432}}, {{6379, 6379}}, false, "public", PUBLIC, 5432, ""},
    // Ranges.
    {{{9000, 9100}}, none, false, "public", PUBLIC, 8999, "port"}, {{{9000, 9100}}, none, false, "public", PUBLIC, 9000, ""},
    {{{9000, 9100}}, none, false, "public", PUBLIC, 9100, ""}, {{{9000, 9100}}, none, false, "public", PUBLIC, 9101, "port"},
    // Port 25, whatever the lists say.
    {all, all, true, "public", PUBLIC, 25, "port"}, {all, all, true, "public", PRIVATE, 25, "port"},
    {{{25, 25}}, {{25, 25}}, true, "public", PUBLIC, 25, "port"}, {{{24, 26}}, none, true, "public", PUBLIC, 26, ""},
    // deny closes the public addresses, also with the grant.
    {all, all, true, "deny", PUBLIC, 5432, "default-deny"}, {all, all, false, "deny", PUBLIC, 5432, "default-deny"},
    {all, all, true, "deny", PRIVATE, 5432, ""}, {all, all, false, "deny", PRIVATE, 5432, "private-network"},
  };
  for (const auto& test : cases) {
    Options options;
    options.config.tcpPublicPorts = test.publicPorts;
    options.config.tcpPrivatePorts = test.privatePorts;
    options.config.defaultPolicy = test.policy;
    options.grant = test.grant;
    DialRecorder recorder;
    Fixture f(options, &recorder);
    f.names.addresses["tenant.test"] = {test.address};
    for (const std::string host : {test.address, std::string("tenant.test")}) {
      recorder.dialled.clear();
      const auto answer = f.refusal(host + ":" + std::to_string(test.port));
      KJ_REQUIRE(answer == (test.reason.empty() ? DIALLED : denied(test.reason)), host.c_str(), test.port, test.grant, answer.c_str());
      KJ_REQUIRE(recorder.dialled.size() == (test.reason.empty() ? 1u : 0u));
    }
  }
}

// The nodes' own ports on private addresses, and what a node says at its start when they are not the default ones.
void nodePorts() {
  for (const auto& listening : egress::table::nodePorts()) {
    for (const bool grant : {true, false}) {
      Options options;
      options.grant = grant;
      options.endpoints = listening.endpoints;
      DialRecorder recorder;
      Fixture f(options, &recorder);
      for (const auto& row : listening.rows) {
        const bool open = row.address == "1.1.1.1" || row.address == "2600::1";
        const bool peers = row.tcpRefused && listening.rows.end() != std::find_if(listening.rows.begin(), listening.rows.end(),
            [&](const auto& other) { return other.address == "1.1.1.1" && other.port == row.port && other.tcpRefused; });
        const std::string reason = peers || row.address == "fd00::5432" ? "cluster" : open ? "" : !grant ? "private-network" :
            row.tcpRefused ? "cluster" : "";
        f.names.addresses["tenant.test"] = {row.address};
        for (const std::string host : {egress::table::asHost(row.address), std::string("tenant.test")}) {
          const auto answer = f.refusal(host + ":" + std::to_string(row.port));
          KJ_REQUIRE(answer == (reason.empty() ? DIALLED : denied(reason)), host.c_str(), row.address.c_str(), row.port, grant, answer.c_str());
        }
      }
      const bool other = listening.endpoints[0] == "ingress://0.0.0.0:8080";
      KJ_REQUIRE(f.said("list every address of every node") == other);
      if (other) KJ_REQUIRE(f.said("\"event\":\"warning\",\"ports\":\"80,7000,8080\""));
    }
  }
}

// ---- The other refusals ---------------------------------------------------------------------------------------
void refusals() {
  {
    Options options;
    options.config.timeoutMs = 60;
    Fixture f(options);
    auto closed = f.listen();
    f.network.targets = {{"1.1.1.1 1", closed.address}, {"1.1.1.1 2", "hang"}, {"1.1.1.1 3", "unroutable"}};
    closed.receiver = nullptr;
    KJ_REQUIRE(f.refusal("nowhere.test:1") == "502 EGRESS_FAILED: dns | coworkerd; error=dns_error");
    KJ_REQUIRE(f.refusal("1.1.1.1:1") == "502 EGRESS_FAILED: connect | coworkerd; error=connection_refused");
    KJ_REQUIRE(f.refusal("1.1.1.1:2") == "502 EGRESS_FAILED: timeout | coworkerd; error=connection_timeout");
    KJ_REQUIRE(f.refusal("1.1.1.1:3") == "502 EGRESS_FAILED: connect | coworkerd; error=destination_ip_unroutable");
    KJ_REQUIRE(f.charges == 4, "each request costs one subrequest");
    for (const std::string header : {"", "other {\"workerId\":\"customer/api\",\"versionId\":\"v2\"}", "fixture", "fixture {}"}) {
      auto client = f.open("1.1.1.1:1", header);
      f.answer(client);
      KJ_REQUIRE(client.status == 403 && client.error == "EGRESS_DENIED: unknown-source" &&
          client.proxyStatus == "coworkerd; error=http_request_denied");
    }
    KJ_REQUIRE(f.charges == 4);
    // A refusal closes nothing else: the same service still serves fetch().
    KJ_REQUIRE(f.service->json().find("\"totals\":{\"requests\":0,") != std::string::npos, "fetch()'s counts are its own");
  }
  struct Case { EgressDebit debit; const char* answer; };
  for (const auto& test : {
      Case{EgressDebit::exhausted, "429 SUBREQUEST_BUDGET_EXHAUSTED: this invocation has no remaining subrequests | coworkerd; error=http_request_denied"},
      Case{EgressDebit::expired, "410 LEASE_EXPIRED: the calling invocation has ended | coworkerd; error=http_request_denied"},
      Case{EgressDebit::unknownSource, "403 EGRESS_DENIED: unknown-source | coworkerd; error=http_request_denied"},
      Case{EgressDebit::outboundUnavailable, "503 EGRESS_FAILED: outbound-unavailable | coworkerd; error=http_request_denied"}}) {
    Options options;
    options.charge = [&](const EgressInvocation&) { return test.debit; };
    Fixture f(options);
    KJ_REQUIRE(f.refusal("tenant.test:5432") == test.answer);
    KJ_REQUIRE(f.names.asked.count("tenant.test") == 0 && f.network.dialled.empty());
  }
  {
    Options options;
    options.config.mode = "off";
    Fixture f(options);
    KJ_REQUIRE(f.refusal("tenant.test:5432") == "403 EGRESS_DENIED: mode-off | coworkerd; error=http_request_denied");
    KJ_REQUIRE(f.charges == 0 && f.names.asked.count("tenant.test") == 0);
  }
  {
    // An attached outbound Worker: refused before a name is resolved. Its own connections are not, and take its own
    // tenant's grant, but count against the customer.
    Options options;
    auto operation = std::make_shared<OutboundEgressOperation>();
    operation->source = {"customer", "customer/api", "v2"};
    options.route = [&](EgressRoute& route, const EgressInvocation& invocation) {
      if (invocation.execution.worker == "platform/policy") {
        route.operation = operation;
        return;
      }
      route.policyWorker = "platform/policy";
      route.policy = [](std::shared_ptr<OutboundEgressOperation>, double, const EgressCharge&) -> EgressPolicyDispatch {
        KJ_FAIL_REQUIRE("a raw connection must not start the outbound Worker");
      };
    };
    Fixture f(options);
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    KJ_REQUIRE(f.refusal("tenant.test:5432") == denied("outbound-worker"));
    KJ_REQUIRE(f.refusal("127.0.0.1:5432") == denied("outbound-worker"));
    KJ_REQUIRE(f.names.asked.count("tenant.test") == 0 && f.network.dialled.empty());
    auto client = f.connect("tenant.test:5432", "platform/policy");
    const auto state = f.service->json();
    KJ_REQUIRE(client.status == 200 && state.find("\"customer\":{\"connects\":3,\"opened\":1,\"open\":1") != std::string::npos, state.c_str());
  }
}

// ---- The bytes, the counts and the lines ----------------------------------------------------------------------
void bytes() {
  Fixture f;
  auto target = f.listen();
  f.network.targets = {{"1.1.1.1 5432", target.address}};
  auto client = f.connect("Tenant.Test:5432");
  KJ_REQUIRE(client.status == 200);
  auto remote = target.receiver->accept().wait(f.wait);
  const auto there = pattern(100000), back = pattern(150000);
  auto arrived = f.receive(*remote).eagerlyEvaluate(nullptr);
  auto answered = f.receive(*client.stream).eagerlyEvaluate(nullptr);
  f.send(*client.stream, records(there) + record("x") + END);
  auto got = f.soon(kj::mv(arrived));
  KJ_REQUIRE(got.bytes == there + "x" && !got.reset, "the script's end is the target's end");
  f.send(*remote, back);
  remote->shutdownWrite();
  auto relayed = parse(f.soon(kj::mv(answered)).bytes);
  KJ_REQUIRE(relayed.content == back && relayed.ended && !relayed.more, "the other direction goes on after the script's end");
  KJ_REQUIRE(f.ended() == "null");
  KJ_REQUIRE(f.metered["customer"] == 250001 && f.metered.size() == 1, "content only, not the lengths");
  const auto lines = f.logs.str();
  KJ_REQUIRE(f.said("\"tenant\":\"customer\",\"workerId\":\"customer/api\",\"versionId\":\"v2\",\"processId\":\"copy:1\",\"method\":\"CONNECT\","
      "\"scheme\":\"tcp\",\"host\":\"tenant.test\",\"port\":5432,\"address\":\"1.1.1.1\",\"result\":\"allowed\",\"rule\":null,\"status\":200,"
      "\"requestBytes\":100001,\"responseBytes\":150000,"), lines.c_str());
  KJ_REQUIRE(f.said("\"event\":\"ready\"") && f.said("\"tcpPublicPorts\":\"1-65535\",\"tcpPrivatePorts\":\"1-65535\""));
  const auto state = f.service->json();
  KJ_REQUIRE(state.find("\"tcp\":{\"publicPorts\":\"1-65535\",\"privatePorts\":\"1-65535\",\"idleMs\":900000,") != std::string::npos);
  KJ_REQUIRE(state.find("\"customer\":{\"connects\":1,\"opened\":1,\"open\":0,\"maxOpen\":1,\"refused\":{},\"ended\":{\"closed\":1},"
      "\"requestBytes\":100001,\"responseBytes\":150000,") != std::string::npos, state.c_str());
}

void reset(kj::Own<kj::AsyncIoStream>& remote);

// ---- How a connection ends ------------------------------------------------------------------------------------
// Seen from the script, each with a reader that reads at once and with one that reads late.
void ends() {
  const auto data = pattern(40000);
  enum Form { NORMAL, CUT, NORMAL_AFTER_SCRIPT, CUT_AFTER_SCRIPT };
  for (const bool late : {false, true}) {
    for (const auto form : {NORMAL, CUT, NORMAL_AFTER_SCRIPT, CUT_AFTER_SCRIPT}) {
      Fixture f;
      auto target = f.listen();
      f.network.targets = {{"1.1.1.1 5432", target.address}};
      auto client = f.connect("1.1.1.1:5432");
      auto remote = target.receiver->accept().wait(f.wait);
      kj::Maybe<kj::Promise<Received>> reading;
      if (!late) reading = f.receive(*client.stream).eagerlyEvaluate(nullptr);
      if (form == NORMAL_AFTER_SCRIPT || form == CUT_AFTER_SCRIPT) {
        f.send(*client.stream, record("question") + END);
        auto got = f.soon(f.receive(*remote));
        KJ_REQUIRE(got.bytes == "question" && !got.reset);
      }
      f.send(*remote, data);
      // The late reader finds the end already there, and here the node has closed as well in three of the forms.
      if (form == CUT || form == CUT_AFTER_SCRIPT) {
        f.pause(50);  // a reset must not overtake the data on its way to the node
        const struct linger now { .l_onoff = 1, .l_linger = 0 };
        remote->setsockopt(SOL_SOCKET, SO_LINGER, &now, sizeof(now));
        remote = nullptr;
      } else {
        remote->shutdownWrite();
      }
      if (late) {
        f.pause(100);
        reading = f.receive(*client.stream).eagerlyEvaluate(nullptr);
      }
      if (form == NORMAL) {
        // The other direction is still open. The script's end closes the tunnel.
        f.pause(50);
        f.send(*client.stream, record("thanks") + END);
        auto got = f.soon(f.receive(*remote));
        KJ_REQUIRE(got.bytes == "thanks" && !got.reset);
      }
      auto got = parse(f.soon(kj::mv(KJ_ASSERT_NONNULL(reading))).bytes);
      const bool cut = form == CUT || form == CUT_AFTER_SCRIPT;
      KJ_REQUIRE(got.content == data && got.ended == !cut && !got.torn && !got.more, late, int(form), got.content.size(), got.ended);
      KJ_REQUIRE(f.ended() == (cut ? "\"reset\"" : "null"), late, int(form));
    }
  }
}

// Seen from the target: only a script that ended its side gives it an end.
void targetSees() {
  const auto data = pattern(200000);
  for (const std::string how : {"close", "cut", "cut-in-a-record", "protocol", "after-end"}) {
    for (const bool slow : {false, true}) {
      Fixture f;
      auto target = f.listen(slow ? 4096 : 0);
      f.network.targets = {{"1.1.1.1 5432", target.address}};
      auto client = f.connect("1.1.1.1:5432");
      auto remote = target.receiver->accept().wait(f.wait);
      auto arrived = f.receive(*remote, slow ? 4096 : 65536, (slow ? 2 : 0) * kj::MILLISECONDS).eagerlyEvaluate(nullptr);
      std::string sent = records(data);
      if (how == "close" || how == "after-end") sent += END;
      if (how == "after-end") sent += "x";
      if (how == "cut-in-a-record") sent += record("incomplete").substr(0, 9);
      if (how == "protocol") sent += std::string("\0\0\x40\x01", 4) + "too long";
      f.send(*client.stream, sent);
      client.stream = nullptr;  // at once: a socket that is closed still holds what was written to it
      auto got = f.soon(kj::mv(arrived), 20 * kj::SECONDS);
      const bool normal = how == "close" || how == "after-end";
      if (how != "protocol" || !slow) KJ_REQUIRE(got.bytes == data, how.c_str(), slow, got.bytes.size());
      KJ_REQUIRE(got.reset == !normal, how.c_str(), slow);
      KJ_REQUIRE(f.ended() == (how == "close" ? "null" : how.starts_with("cut") ? "\"cut\"" : "\"protocol\""), how.c_str());
      if (normal) {
        // Nothing comes after the end either: a reset would leave an error in the target's socket.
        f.pause(20);
        int error = 0;
        uint length = sizeof(error);
        remote->getsockopt(SOL_SOCKET, SO_ERROR, &error, &length);
        KJ_REQUIRE(error == 0, "a reset behind a normal end", how.c_str(), slow, error);
      }
      KJ_REQUIRE(data.starts_with(got.bytes));
    }
  }
  // A target that answers everything stops reading when nobody takes the answers. They are taken until it has all.
  for (const bool cut : {false, true}) {
    Fixture f;
    auto target = f.listen(4096);
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    size_t echoed = 0;
    auto echo = [&]() -> kj::Promise<void> {
      kj::byte buffer[1000];
      while (true) {
        size_t size = 0;
        try {
          size = co_await remote->tryRead(buffer, 1, sizeof(buffer));
          echoed += size;
          if (size > 0) co_await remote->write(kj::arrayPtr(buffer, size));
        } catch (const kj::Exception&) {
          size = 0;
        }
        if (size == 0) co_return;
      }
    };
    auto echoing = echo().eagerlyEvaluate(nullptr);
    const auto since = f.timer.now();
    f.send(*client.stream, records(data) + (cut ? "" : END));
    client.stream = nullptr;
    f.soon(kj::mv(echoing), 20 * kj::SECONDS);
    KJ_REQUIRE(f.ended() == (cut ? "\"cut\"" : "null") && echoed > 0, echoed);
    KJ_REQUIRE(f.timer.now() - since < 10 * kj::SECONDS, "not given up after egress.timeoutMs");
  }
}

// A script that writes, ends and closes at once, against targets that answer: unread answers must not cost it a byte.
void answers() {
  enum Kind { A_FEW, ALL, ALL_THROUGH_SMALL_BUFFERS };
  const auto shortly = pattern(200000), much = pattern(4 << 20);
  for (const auto kind : {A_FEW, ALL, ALL_THROUGH_SMALL_BUFFERS}) {
    const bool echo = kind != A_FEW;
    const auto& data = kind == ALL ? much : shortly;
    Fixture f;
    auto target = f.listen(kind == ALL ? 0 : 4096);
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    if (kind == ALL_THROUGH_SMALL_BUFFERS) {
      // Nothing else can hold the answers: the target stops receiving as soon as nobody reads them.
      const int size = 4096;
      remote->setsockopt(SOL_SOCKET, SO_SNDBUF, &size, sizeof(size));
    }
    std::string got;
    bool reset = false;
    // Goes on reading when its answers find nobody any more.
    auto serve = [&]() -> kj::Promise<void> {
      kj::byte buffer[4096];
      bool answering = true;
      if (!echo) co_await remote->write(kj::arrayPtr(buffer, 1000));
      while (true) {
        if (!echo) co_await f.timer.afterDelay(3 * kj::MILLISECONDS);
        size_t size = 0;
        try {
          size = co_await remote->tryRead(buffer, 1, sizeof(buffer));
        } catch (const kj::Exception&) {
          reset = true;
        }
        if (size == 0) co_return;
        got.append(reinterpret_cast<const char*>(buffer), size);
        try {
          if (echo && answering) co_await remote->write(kj::arrayPtr(buffer, size));
        } catch (const kj::Exception&) {
          answering = false;
        }
      }
    };
    auto serving = serve().eagerlyEvaluate(nullptr);
    // A script that did not read while it writes several megabytes would hold itself up.
    auto reading = kind == ALL ? f.receive(*client.stream).ignoreResult().eagerlyEvaluate(nullptr) : kj::Promise<void>(kj::READY_NOW);
    const auto sent = records(data) + END;
    f.soon(client.stream->write(kj::arrayPtr(reinterpret_cast<const kj::byte*>(sent.data()), sent.size())), 20 * kj::SECONDS);
    reading = nullptr;
    client.stream = nullptr;
    const auto since = f.timer.now();
    f.soon(kj::mv(serving), 20 * kj::SECONDS);
    KJ_REQUIRE(got == data, int(kind), got.size());
#ifndef __linux__
    // One that goes on sending to a closed connection gets a reset for it. Not every system still gives it the end first.
    if (echo) reset = false;
#endif
    KJ_REQUIRE(!reset, int(kind));
    KJ_REQUIRE(f.ended() == "null" && f.timer.now() - since < 10 * kj::SECONDS, int(kind));
  }
}

// After a cut the target's program gets time to read before the reset comes: within the limits, reading on meanwhile, with
// the place taken until the connection is closed, and not when the target is gone. A normal end is not held up.
void resetPause() {
  const auto busy = "429 EGRESS_DENIED: concurrency-limit | coworkerd; error=connection_limit_reached";
  for (const std::string how : {"cut", "answered", "gone", "short-limit", "drain"}) {
    Options options;
    options.config.tcpConcurrency = 1;
    if (how == "short-limit") options.config.timeoutMs = 25;
    Fixture f(options);
    const auto since = [&timer = f.timer](kj::TimePoint start) { return static_cast<int64_t>((timer.now() - start) / kj::MILLISECONDS); };
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    f.send(*client.stream, record("hello"));
    auto ending = kj::Promise<void>(kj::READY_NOW);
    const auto started = f.timer.now();
    if (how == "drain") ending = f.service->endConnections("drain").eagerlyEvaluate(nullptr);
    else client.stream = nullptr;
    KJ_REQUIRE(f.soon(f.receive(*remote, 5, 0 * kj::MILLISECONDS, 5)).bytes == "hello");
    // The target's system has acknowledged what its program has read.
    const auto read = f.timer.now();
    if (how == "gone") {
      reset(remote);
      const auto rule = f.ended();  // whichever the node saw first
      KJ_REQUIRE((rule == "\"cut\"" || rule == "\"reset\"") && since(read) < 45, rule.c_str(), since(read));
      continue;
    }
    auto rest = f.receive(*remote).eagerlyEvaluate(nullptr);
    if (how == "cut") KJ_REQUIRE(f.refusal("1.1.1.1:5432") == busy, "the place is taken until the reset");
    if (how == "answered") {
      f.pause(20);
      f.send(*remote, pattern(1000));
    }
    auto end = f.soon(kj::mv(rest));
    KJ_REQUIRE(end.reset && end.bytes.empty(), how.c_str());
    if (how == "short-limit") KJ_REQUIRE(since(read) < 45, "the pause lies inside egress.timeoutMs", since(read));
    else KJ_REQUIRE(since(read) >= 45, how.c_str(), since(read));
    if (how == "drain") {
      f.soon(kj::mv(ending), 1 * kj::SECONDS);
      KJ_REQUIRE(since(started) < 1000);
      continue;
    }
    f.ended();
    if (how == "answered") KJ_REQUIRE(f.metered["customer"] == 1005, "what the target sends meanwhile is read");
    if (how == "cut") KJ_REQUIRE(f.connect("1.1.1.1:5432").status == 200);
  }
  // The place after a normal end, which waits for the acknowledgement alone. That can itself take 40 ms and more. The
  // shortest of a few, because the machine that runs this may be busy.
  int64_t shortest = 1000;
  for (int i = 0; i < 10; ++i) {
    Fixture f;
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    const auto started = f.timer.now();
    f.send(*client.stream, record("hello") + END);
    client.stream = nullptr;
    auto got = f.soon(f.receive(*remote));
    KJ_REQUIRE(got.bytes == "hello" && !got.reset && f.ended() == "null");
    shortest = std::min(shortest, static_cast<int64_t>((f.timer.now() - started) / kj::MILLISECONDS));
  }
  KJ_REQUIRE(shortest < 95, "a normal end waits for the acknowledgement only", shortest);
}

// What a target does not take: egress.timeoutMs after the script has gone, a second when the node ends the tunnel.
void limits() {
  // More than all the buffers on the way hold, some of which are larger than asked for.
  const auto data = pattern(24 << 20);
  for (const std::string how : {"cut", "close", "both-ended", "idle", "drain", "owner-lost"}) {
    const bool scriptGone = how == "cut" || how == "close" || how == "both-ended";
    Options options;
    bool held = true;
    options.durable = how == "owner-lost";
    options.route = [&](EgressRoute& route, const EgressInvocation&) { if (how == "owner-lost") route.held = [&] { return held; }; };
    options.config.timeoutMs = 2500;
    if (how == "idle") options.config.tcpIdleMs = 300;
    Fixture f(options);
    auto target = f.listen(4096);
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    // The target reads nothing at all. Whatever the sockets do not hold stays with the client.
    const auto sent = records(data) + (how == "close" || how == "both-ended" ? END : "");
    if (how == "both-ended") remote->shutdownWrite();
    auto writing = client.stream->write(kj::arrayPtr(reinterpret_cast<const kj::byte*>(sent.data()), sent.size()))
        .eagerlyEvaluate([](kj::Exception&&) {});
    f.pause(100);
    const auto since = f.timer.now();
    auto ending = kj::Promise<void>(kj::READY_NOW);
    if (scriptGone) { writing = nullptr; client.stream = nullptr; }
    if (how == "drain") ending = f.service->endConnections("drain").eagerlyEvaluate(nullptr);
    if (how == "owner-lost") held = false;
    const auto rule = f.ended();
    const auto took = (f.timer.now() - since) / kj::MILLISECONDS;
    KJ_REQUIRE(rule == (scriptGone ? "\"timeout\"" : "\"" + how + "\""), how.c_str(), rule.c_str());
    if (scriptGone) KJ_REQUIRE(took >= 2300 && took < 4000, how.c_str(), took);
    else KJ_REQUIRE(took >= 900 && took < 2300, how.c_str(), took);
    ending.wait(f.wait);
    auto got = f.soon(f.receive(*remote));
    KJ_REQUIRE(got.reset, "the rest is missing, and the target must know", how.c_str());
    if (how == "drain") KJ_REQUIRE(f.refusal("1.1.1.1:5432") == "502 EGRESS_FAILED: drain | coworkerd; error=connection_limit_reached");
    if (!scriptGone) {
      writing = nullptr;
      KJ_REQUIRE(!parse(f.soon(f.receive(*client.stream)).bytes).ended, "the script sees a lost connection");
    }
  }
  // The node ends a quiet tunnel: both sides know at once, and an end that was told before stays one.
  for (const bool scriptEnded : {false, true}) {
    Options options;
    options.config.tcpIdleMs = 200;
    Fixture f(options);
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    // Traffic in either direction keeps it open.
    for (int i = 0; i < 6; ++i) {
      f.pause(80);
      if (i % 2) f.send(*client.stream, record("ping"));
      else f.send(*remote, "pong");
    }
    KJ_REQUIRE(!f.said("\"kind\":\"tcp\""));
    if (scriptEnded) f.send(*client.stream, END);
    auto got = f.soon(f.receive(*remote));
    KJ_REQUIRE(got.bytes == "pingpingping" && got.reset == !scriptEnded, scriptEnded);
    auto back = parse(f.soon(f.receive(*client.stream)).bytes);
    KJ_REQUIRE(back.content == "pongpongpong" && !back.ended, "an idle connection is lost, not ended");
    KJ_REQUIRE(f.ended() == "\"idle\"");
  }
}

// What was decided when a connection was opened is asked again while it is open. It ends for each reason by its name, after
// two looks that say so, and for nothing else.
void withdrawn() {
  using Standing = std::optional<EgressStanding>;
  const Standing granted = EgressStanding{false, true, false}, deleted = EgressStanding{true}, ungranted = EgressStanding{},
      policy = EgressStanding{false, true, true};
  struct Case { std::string address, reason; Standing now; std::string member, next; };
  for (const auto& one : std::vector<Case>{
           {PRIVATE, "tenant-deleted", deleted, "", "tenant-deleted"}, {PUBLIC, "tenant-deleted", deleted, "", "tenant-deleted"},
           {PRIVATE, "outbound-worker", policy, "", "outbound-worker"}, {PUBLIC, "outbound-worker", policy, "", "outbound-worker"},
           {PRIVATE, "grant-withdrawn", ungranted, "", "private-network"},
           {PRIVATE, "cluster", granted, PRIVATE + ":8934", "cluster"}, {PUBLIC, "cluster", granted, PUBLIC + ":8934", "cluster"},
           {PUBLIC, "cluster", granted, "5.6.9.9:5432", "cluster"}}) {
    Standing now = granted;
    Options options;
    options.route = [&](EgressRoute& route, const EgressInvocation&) { route.standing = [&] { return now; }; };
    Fixture f(options);
    auto target = f.listen();
    f.network.targets = {{one.address + " 5432", target.address}};
    auto client = f.connect(one.address + ":5432");
    KJ_REQUIRE(client.status == 200, client.error.c_str());
    auto remote = target.receiver->accept().wait(f.wait);
    f.pause(600);
    KJ_REQUIRE(!f.said("\"kind\":\"tcp\""));
    now = one.now;
    if (!one.member.empty()) f.endpoints.push_back(one.member);
    const auto since = f.timer.now();
    const auto status = one.reason == "outbound-worker" || one.reason == "tenant-deleted" ? "http_request_denied" : "destination_ip_prohibited";
    KJ_REQUIRE(f.refusal(one.address + ":5432") == "403 EGRESS_DENIED: " + one.next + " | coworkerd; error=" + status, one.reason.c_str());
    KJ_REQUIRE(f.ended() == "\"" + one.reason + "\"", one.reason.c_str());
    const auto took = (f.timer.now() - since) / kj::MILLISECONDS;
    KJ_REQUIRE(took >= 230 && took < 1500, "two looks", took);
    KJ_REQUIRE(f.soon(f.receive(*remote)).reset, one.reason.c_str());
    KJ_REQUIRE(!parse(f.soon(f.receive(*client.stream)).bytes).ended, "the script sees a lost connection");
    KJ_REQUIRE(f.service->json().find("\"ended\":{\"" + one.reason + "\":1}") != std::string::npos);
  }
  // Goes on: nothing is known for a while, a single look says something else, the grant goes and the address needs none,
  // a call that has none, the cluster changes elsewhere, and a name of the cluster stops resolving.
  for (const std::string how : {"unknown", "one-look", "public", "nothing-asked", "elsewhere", "unresolved"}) {
    Standing now = granted;
    unsigned wrong = 0;
    Options options;
    options.route = [&](EgressRoute& route, const EgressInvocation&) {
      if (how != "nothing-asked") route.standing = [&]() -> Standing { return wrong && wrong-- % 2 ? deleted : now; };
    };
    Fixture f(options);
    f.names.addresses["later.cluster.test"] = {"5.6.9.20"};
    const auto address = how == "public" ? PUBLIC : PRIVATE;
    auto target = f.listen();
    f.network.targets = {{address + " 5432", target.address}, {"5.6.9.21 5432", target.address}};
    auto client = f.connect(address + ":5432");
    auto remote = target.receiver->accept().wait(f.wait);
    if (how == "unknown") now = std::nullopt;
    if (how == "one-look") wrong = 5;
    if (how == "public") now = ungranted;
    if (how == "elsewhere" || how == "unresolved") {
      f.endpoints.push_back(how == "elsewhere" ? "10.0.0.6:8934" : "http://gone.cluster.test:5432");
      const auto refused = f.refusal("5.6.9.21:5432");
      KJ_REQUIRE((refused == denied("cluster-name-unresolved")) == (how == "unresolved"), refused.c_str());
    }
    const auto before = f.logs.str().size();
    f.pause(1600);
    KJ_REQUIRE(f.logs.str().find("\"address\":\"" + address + "\"", before) == std::string::npos, how.c_str());
    f.send(*client.stream, record("still") + END);
    remote->shutdownWrite();
    auto got = f.soon(f.receive(*remote));
    KJ_REQUIRE(got.bytes == "still" && !got.reset, how.c_str());
    KJ_REQUIRE(wrong == 0);
  }
}

// The node's process is killed, by the system or by hand: none of its code runs any more, and the system closes the
// connection. The target must see that nobody ended it.
void killed() {
  for (const bool sending : {false, true}) {
    const int listener = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t length = sizeof(address);
    KJ_SYSCALL(::bind(listener, reinterpret_cast<sockaddr*>(&address), length));
    KJ_SYSCALL(::listen(listener, 1));
    KJ_SYSCALL(::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &length));
    const pid_t node = ::fork();
    KJ_REQUIRE(node >= 0);
    if (node == 0) {
      ::close(listener);
      Fixture f;
      f.network.targets = {{"1.1.1.1 5432", "127.0.0.1:" + std::to_string(ntohs(address.sin_port))}};
      auto client = f.connect("1.1.1.1:5432");
      do {
        f.send(*client.stream, record("hello"));
        f.pause(sending ? 1 : 60000);
      } while (true);
    }
    const int target = ::accept(listener, nullptr, nullptr);
    KJ_REQUIRE(target >= 0);
    char buffer[5];
    KJ_REQUIRE(::recv(target, buffer, sizeof(buffer), MSG_WAITALL) == 5);
    KJ_SYSCALL(::kill(node, SIGKILL));
    int status = 0;
    KJ_SYSCALL(::waitpid(node, &status, 0));
    ssize_t size;
    while ((size = ::recv(target, buffer, sizeof(buffer), 0)) > 0) {}
    KJ_REQUIRE(size == -1 && errno == ECONNRESET, "an end of data that nobody told", sending, size);
    ::close(target);
    ::close(listener);
  }
}

// The node leaves.
void leaving() {
  // It stops with connections open: one in use, one whose script has ended its side, and two whose target has not taken
  // everything, one cut and one ended by its script.
  {
    Fixture f;
    auto target = f.listen(4096);
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    std::vector<Client> clients;
    std::vector<kj::Own<kj::AsyncIoStream>> remotes;
    for (int i = 0; i < 4; ++i) {
      clients.push_back(f.connect("1.1.1.1:5432"));
      remotes.push_back(target.receiver->accept().wait(f.wait));
      f.send(*clients[i].stream, record("hello"));
      KJ_REQUIRE(f.soon(f.receive(*remotes[i], 5, 0 * kj::MILLISECONDS, 5)).bytes == "hello");
    }
    f.send(*clients[1].stream, END);
    f.send(*clients[2].stream, records(pattern(400000)));
    clients[2].stream = nullptr;
    f.send(*clients[3].stream, records(pattern(400000)) + END);
    clients[3].stream = nullptr;
    f.pause(50);
    f.stop();
    KJ_REQUIRE(f.soon(f.receive(*remotes[0])).reset, "in use");
    KJ_REQUIRE(!f.soon(f.receive(*remotes[1])).reset, "ended by its script");
    auto rest = f.soon(f.receive(*remotes[3]));
    KJ_REQUIRE(!rest.reset && rest.bytes.size() == 400000, "ended by its script, and still on the way", rest.bytes.size());
#ifdef __linux__
    // With data on the way to a target that takes none, some systems ignore the reset that others make of this close.
    KJ_REQUIRE(f.soon(f.receive(*remotes[2])).reset, "cut by its script");
#endif
    KJ_REQUIRE(!parse(f.soon(f.receive(*clients[0].stream)).bytes).ended, "the script sees a lost connection");
  }
  // It begins to leave while a destination is dialled.
  {
    Fixture f;
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    kj::Maybe<kj::Promise<void>> ending;
    f.network.onDial = [&] { ending = f.service->endConnections("drain").eagerlyEvaluate(nullptr); };
    KJ_REQUIRE(f.refusal("1.1.1.1:5432") == "502 EGRESS_FAILED: drain | coworkerd; error=connection_limit_reached");
    auto remote = target.receiver->accept().wait(f.wait);
    KJ_REQUIRE(f.soon(f.receive(*remote)).bytes.empty());
    f.soon(kj::mv(KJ_ASSERT_NONNULL(ending)), 1 * kj::SECONDS);
  }
}

void reset(kj::Own<kj::AsyncIoStream>& remote) {
  const struct linger now { .l_onoff = 1, .l_linger = 0 };
  remote->setsockopt(SOL_SOCKET, SO_LINGER, &now, sizeof(now));
  remote = nullptr;
}

// The target fails while the script is not looking.
void failures() {
  // It resets while the node writes to it: the error is the write's, and a read then finds only an end of data.
  for (int round = 0; round < 40; ++round) {
    Fixture f;
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    const auto sent = records(pattern(400000));
    auto writing = client.stream->write(kj::arrayPtr(reinterpret_cast<const kj::byte*>(sent.data()), sent.size()))
        .eagerlyEvaluate([](kj::Exception&&) {});
    f.send(*remote, "partial answer");
    if (round % 4) f.pause(round % 4);
    reset(remote);
    auto got = parse(f.soon(f.receive(*client.stream)).bytes);
    KJ_REQUIRE(!got.ended, "a reset is no end", round);
    KJ_REQUIRE(f.ended() == "\"reset\"");
  }
  // The same on a loop that is far behind: what the write knows must not come too late for the read.
  for (int round = 0; round < 6; ++round) {
    Fixture f;
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    const auto sent = records(pattern(4 << 20));
    auto writing = client.stream->write(kj::arrayPtr(reinterpret_cast<const kj::byte*>(sent.data()), sent.size()))
        .eagerlyEvaluate([](kj::Exception&&) {});
    // Read up to the reset, so that the node is always about to write.
    f.receive(*remote, 65536, 0 * kj::MILLISECONDS, 200000 + round * 100000).wait(f.wait);
    bool busy = true;
    auto burn = [&]() -> kj::Promise<void> {
      while (busy) {
        const auto until = monotonicTimeMs() + 2;
        while (monotonicTimeMs() < until) {}
        co_await kj::evalLater([] {});
      }
    };
    kj::Vector<kj::Promise<void>> load;
    for (int i = 0; i < 8; ++i) load.add(burn().eagerlyEvaluate(nullptr));
    f.wait.setBusyPollInterval(64);
    reset(remote);
    auto got = parse(f.soon(f.receive(*client.stream), 20 * kj::SECONDS).bytes);
    busy = false;
    KJ_REQUIRE(!got.ended, "a reset is no end", round);
  }
  // It ends normally, and resets when the script goes on sending: the end stands, and the connection closes.
  {
    Fixture f;
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    f.send(*remote, "answer");
    remote->shutdownWrite();
    f.pause(30);
    reset(remote);
    f.pause(30);
    kj::runCatchingExceptions([&] { f.send(*client.stream, record("late")); });
    auto got = parse(f.soon(f.receive(*client.stream)).bytes);
    KJ_REQUIRE(got.content == "answer" && got.ended && !got.more);
    KJ_REQUIRE(f.ended() == "\"reset\"");
  }
#ifdef __linux__
  // The target has ended its side, takes nothing, and then resets. Nothing is acknowledged any more, and a read still
  // finds the end that the target had told before. (Elsewhere the buffers of the system take everything.)
  for (const bool cut : {false, true}) {
    Options options;
    options.config.tcpConcurrency = 1;
    Fixture f(options);
    auto target = f.listen(4096);
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    f.send(*remote, "answer");
    remote->shutdownWrite();
    auto got = parse(f.soon(f.receive(*client.stream, 65536, 0 * kj::MILLISECONDS, 14)).bytes);
    KJ_REQUIRE(got.content == "answer" && got.ended && !got.more, "the node has read the target's end");
    f.send(*client.stream, records(pattern(200000)) + (cut ? "" : END));
    client.stream = nullptr;
    f.pause(100);
    KJ_REQUIRE(!f.said("\"kind\":\"tcp\""), "it waits for the acknowledgement");
    const auto since = f.timer.now();
    reset(remote);
    KJ_REQUIRE(f.ended() == "\"reset\"" && f.timer.now() - since < 1 * kj::SECONDS, "the place is free at once", cut);
    KJ_REQUIRE(f.connect("1.1.1.1:5432").status == 200);
  }
#endif
  // It resets while the script takes nothing: who waits only for the end is told, after egress.timeoutMs.
  {
    Options options;
    options.config.timeoutMs = 500;
    Fixture f(options);
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    const auto much = pattern(8 << 20);
    auto writing = remote->write(kj::arrayPtr(reinterpret_cast<const kj::byte*>(much.data()), much.size()))
        .eagerlyEvaluate([](kj::Exception&&) {});
    f.pause(200);
    writing = nullptr;
    reset(remote);
    KJ_REQUIRE(f.ended() == "\"reset\"");
    auto got = parse(f.soon(f.receive(*client.stream)).bytes);
    KJ_REQUIRE(!got.ended && much.starts_with(got.content));
  }
}

// ---- Limits, and one tenant beside another --------------------------------------------------------------------
kj::uint fetchStatus(Fixture& f, const std::string& worker, std::string& error);

void tenants() {
  const std::string busy = "429 EGRESS_DENIED: concurrency-limit | coworkerd; error=connection_limit_reached";
  const std::string fast = "429 EGRESS_DENIED: rate-limit | coworkerd; error=connection_limit_reached";
  const auto others = [](Fixture& f, Fixture::Target& target) {
    auto client = f.connect("1.1.1.1:5432", "neighbour/api");
    KJ_REQUIRE(client.status == 200);
    auto remote = target.receiver->accept().wait(f.wait);
    f.send(*client.stream, record("hello") + END);
    KJ_REQUIRE(f.soon(f.receive(*remote)).bytes == "hello");
    std::string error;
    fetchStatus(f, "neighbour/api", error);
    KJ_REQUIRE(error == "EGRESS_FAILED: connect", "the neighbour's fetch() goes on", error.c_str());
    fetchStatus(f, "customer/api", error);
    KJ_REQUIRE(error == "EGRESS_FAILED: connect", "the limits of raw connections are not fetch()'s", error.c_str());
  };
  {
    Options options;
    options.config.tcpConcurrency = 2;
    Fixture f(options);
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    std::vector<Client> open;
    std::vector<kj::Own<kj::AsyncIoStream>> remotes;
    for (int i = 0; i < 2; ++i) {
      open.push_back(f.connect("1.1.1.1:5432"));
      KJ_REQUIRE(open.back().status == 200);
      remotes.push_back(target.receiver->accept().wait(f.wait));
    }
    for (int i = 0; i < 5; ++i) KJ_REQUIRE(f.refusal("1.1.1.1:5432") == busy);
    KJ_REQUIRE(f.service->json().find("\"suppressedLines\":4") != std::string::npos, "one line a second for a tenant at its limit");
    others(f, target);
    // A place is free when the target's connection is closed, not when the script's is.
    f.send(*open[0].stream, END);
    remotes[0]->shutdownWrite();
    KJ_REQUIRE(f.ended(2) == "null");
    KJ_REQUIRE(f.connect("1.1.1.1:5432").status == 200);
  }
  {
    Options options;
    options.config.tcpConnectsPerSecond = 3;
    Fixture f(options);
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    std::vector<Client> open;
    for (int i = 0; i < 3; ++i) {
      open.push_back(f.connect("1.1.1.1:5432"));
      KJ_REQUIRE(open.back().status == 200);
      target.receiver->accept().wait(f.wait);
    }
    KJ_REQUIRE(f.refusal("1.1.1.1:5432") == fast);
    others(f, target);
    f.pause(400);
    KJ_REQUIRE(f.connect("1.1.1.1:5432").status == 200);
  }
  // A place stays taken until the target's connection is closed, however fast the scripts are gone.
  {
    Options options;
    options.config.tcpConcurrency = 2;
    Fixture f(options);
    auto target = f.listen(4096);
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    std::vector<uint> answers;
    std::vector<kj::Own<kj::AsyncIoStream>> remotes;
    for (int i = 0; i < 4; ++i) {
      auto client = f.connect("1.1.1.1:5432");
      answers.push_back(client.status);
      if (client.status != 200) continue;
      remotes.push_back(target.receiver->accept().wait(f.wait));  // and reads nothing
      f.send(*client.stream, records(pattern(400000)) + END);
      client.stream = nullptr;
      f.pause(50);
    }
    KJ_REQUIRE((answers == std::vector<uint>{200, 200, 429, 429}));
    for (auto& remote : remotes) KJ_REQUIRE(f.soon(f.receive(*remote)).bytes.size() == 400000);
    f.ended(2);
    KJ_REQUIRE(f.connect("1.1.1.1:5432").status == 200);
  }
  constexpr auto kind = static_cast<size_t>(NativeExecutionBytes::EGRESS);
  constexpr uint64_t tunnelBytes = 2 * 16384;
  // Refuse before resolving or dialing. A failed dial must release both credits.
  for (const auto share : {uint64_t{0}, tunnelBytes - 1, tunnelBytes}) {
    Options options;
    options.sockets = std::make_shared<InvocationSocketBudget>(16);
    options.memory = std::make_shared<NativeExecutionByteBudget>(4 * share);
    Fixture f(options);
    if (share < tunnelBytes) {
      KJ_REQUIRE(f.refusal("tenant.test:5432") ==
          "502 EGRESS_FAILED: node egress memory | coworkerd; error=connection_limit_reached");
      KJ_REQUIRE(f.names.asked.count("tenant.test") == 0 && f.network.dialled.empty());
    } else {
      KJ_REQUIRE(f.refusal("tenant.test:5432") == DIALLED && f.network.dialled.size() == 1);
    }
    KJ_REQUIRE(options.memory->peak()[kind] == (share == tunnelBytes ? tunnelBytes : share ? tunnelBytes / 2 : 0));
    KJ_REQUIRE(options.memory->snapshot()[kind] == 0);
    KJ_REQUIRE(options.sockets->snapshot().owned(InvocationSocket::EGRESS_UPSTREAM) == 0);
  }
  // Exhaust the shared pool on the second buffer. Releasing the competing
  // allocation must allow a whole tunnel with the same TCP share.
  {
    Options options;
    options.memory = std::make_shared<NativeExecutionByteBudget>(4 * tunnelBytes);
    Fixture f(options);
    {
      NativeExecutionByteCredit competing(options.memory, NativeExecutionBytes::INGRESS, 3 * tunnelBytes + 1);
      KJ_REQUIRE(competing.isAcquired());
      KJ_REQUIRE(f.refusal("tenant.test:5432") ==
          "502 EGRESS_FAILED: node egress memory | coworkerd; error=connection_limit_reached");
      KJ_REQUIRE(f.names.asked.count("tenant.test") == 0 && f.network.dialled.empty());
      KJ_REQUIRE(options.memory->peak()[kind] == tunnelBytes / 2 && options.memory->snapshot()[kind] == 0);
    }
    KJ_REQUIRE(f.refusal("tenant.test:5432") == DIALLED && f.network.dialled.size() == 1);
    KJ_REQUIRE(options.memory->snapshot()[kind] == 0);
  }
  // A pending dial holds a place just like an open tunnel. Cancellation
  // releases the upstream descriptor and both memory credits.
  for (const bool descriptors : {true, false}) {
    Options options;
    options.sockets = std::make_shared<InvocationSocketBudget>(descriptors ? 8 : 16);
    options.memory = std::make_shared<NativeExecutionByteBudget>(4 * (descriptors ? 2 : 1) * tunnelBytes);
    Fixture f(options);
    f.network.targets = {{"1.1.1.1 5432", "hang"}};
    auto pending = f.open("1.1.1.1:5432", f.source());
    auto until = f.timer.now() + 3 * kj::SECONDS;
    while (f.network.dialled.empty()) {
      KJ_REQUIRE(f.timer.now() < until);
      f.pause(1);
    }
    KJ_REQUIRE(options.memory->snapshot()[kind] == tunnelBytes);
    KJ_REQUIRE(options.sockets->snapshot().owned(InvocationSocket::EGRESS_UPSTREAM) == 1);
    KJ_REQUIRE(f.refusal("tenant.test:5432", "neighbour/api") == std::string("502 EGRESS_FAILED: ") +
        (descriptors ? "node descriptors" : "node egress memory") + " | coworkerd; error=connection_limit_reached");
    KJ_REQUIRE(f.names.asked.count("tenant.test") == 0 && f.network.dialled.size() == 1);
    pending.stream = nullptr;
    until = f.timer.now() + 3 * kj::SECONDS;
    while (options.memory->snapshot()[kind] != 0) {
      KJ_REQUIRE(f.timer.now() < until);
      f.pause(1);
    }
    KJ_REQUIRE(options.sockets->snapshot().owned(InvocationSocket::EGRESS_UPSTREAM) == 0);
    auto target = f.listen();
    f.network.targets["1.1.1.1 5432"] = target.address;
    auto next = f.connect("1.1.1.1:5432", "neighbour/api");
    KJ_REQUIRE(next.status == 200);
    f.stop();
    KJ_REQUIRE(options.memory->snapshot()[kind] == 0);
  }
#ifdef __linux__
  // The script is done while the target has yet to acknowledge the last
  // records. The target buffer and descriptor still belong to settle().
  {
    Options options;
    options.sockets = std::make_shared<InvocationSocketBudget>(16);
    options.memory = std::make_shared<NativeExecutionByteBudget>(4 * tunnelBytes);
    Fixture f(options);
    auto target = f.listen(4096);
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto client = f.connect("1.1.1.1:5432");
    KJ_REQUIRE(client.status == 200);
    auto remote = target.receiver->accept().wait(f.wait);
    remote->shutdownWrite();
    f.send(*client.stream, records(pattern(200000)) + END);
    KJ_REQUIRE(parse(f.soon(f.receive(*client.stream)).bytes).ended);
    KJ_REQUIRE(options.memory->snapshot()[kind] == tunnelBytes / 2);
    KJ_REQUIRE(options.sockets->snapshot().owned(InvocationSocket::EGRESS_UPSTREAM) == 1);
    KJ_REQUIRE(f.refusal("1.1.1.1:5432", "neighbour/api") ==
        "502 EGRESS_FAILED: node egress memory | coworkerd; error=connection_limit_reached");
    KJ_REQUIRE(f.network.dialled.size() == 1 && options.memory->snapshot()[kind] == tunnelBytes / 2);
    KJ_REQUIRE(f.soon(f.receive(*remote)).bytes.size() == 200000);
    KJ_REQUIRE(f.ended() == "null");
    KJ_REQUIRE(options.memory->snapshot()[kind] == 0);
    KJ_REQUIRE(options.sockets->snapshot().owned(InvocationSocket::EGRESS_UPSTREAM) == 0);
  }
#endif
  // The node's share: a quarter of the descriptors, a quarter of the memory.
  for (const bool descriptors : {true, false}) {
    Options options;
    options.sockets = std::make_shared<InvocationSocketBudget>(descriptors ? 16 : 32);
    options.memory = std::make_shared<NativeExecutionByteBudget>(4 * (descriptors ? 16 : 2) * tunnelBytes);
    Fixture f(options);
    auto target = f.listen();
    f.network.targets = {{"1.1.1.1 5432", target.address}};
    auto one = f.connect("1.1.1.1:5432"), two = f.connect("1.1.1.1:5432", "neighbour/api");
    KJ_REQUIRE(one.status == 200 && two.status == 200);
    KJ_REQUIRE(f.refusal("1.1.1.1:5432", "third/api") == std::string("502 EGRESS_FAILED: ") +
        (descriptors ? "node descriptors" : "node egress memory") + " | coworkerd; error=connection_limit_reached");
    KJ_REQUIRE(f.network.dialled.size() == 2);
    KJ_REQUIRE(options.memory->snapshot()[kind] == 2 * tunnelBytes);
    KJ_REQUIRE(options.sockets->snapshot().owned(InvocationSocket::EGRESS_UPSTREAM) == 2);
    std::string error;
    fetchStatus(f, "third/api", error);
    KJ_REQUIRE(error == "EGRESS_FAILED: connect", "three quarters are left for fetch()", error.c_str());
    KJ_REQUIRE(f.network.dialled.size() == 3 && f.network.dialled.back() == "1.1.1.1 80");
    KJ_REQUIRE(options.memory->snapshot()[kind] == 2 * tunnelBytes);
    KJ_REQUIRE(options.sockets->snapshot().owned(InvocationSocket::EGRESS_UPSTREAM) == 2);
    one.stream = nullptr;
    f.ended();
    KJ_REQUIRE(options.memory->snapshot()[kind] == tunnelBytes);
    auto third = f.connect("1.1.1.1:5432", "third/api");
    KJ_REQUIRE(third.status == 200);
    f.stop();
    KJ_REQUIRE(options.memory->snapshot()[kind] == 0);
    KJ_REQUIRE(options.sockets->snapshot().owned(InvocationSocket::EGRESS_UPSTREAM) == 0);
  }
}

kj::uint fetchStatus(Fixture& f, const std::string& worker, std::string& error) {
  auto pipe = f.io.provider->newTwoWayPipe();
  auto served = f.service->serve(kj::mv(pipe.ends[0])).eagerlyEvaluate(nullptr);
  auto client = kj::newHttpClient(f.table, *pipe.ends[1]);
  kj::HttpHeaders headers(f.table);
  headers.addPtr("x-coworkerd-egress-source"_kj, kj::str(f.source(worker).c_str()));
  auto response = client->request(kj::HttpMethod::GET, "http://1.1.1.1/", headers).response.wait(f.wait);
  error.clear();
  response.headers->forEach([&](kj::StringPtr name, kj::StringPtr value) {
    if (name == "x-coworkerd-egress-error") error = value.cStr();
  });
  return response.statusCode;
}

// The lookups of a tenant count together: of its raw connections, of its fetch(), and of an outbound Worker for it.
void lookupPlaces() {
  Options options;
  auto operation = std::make_shared<OutboundEgressOperation>();
  operation->source = {"customer", "customer/api", "v2"};
  options.route = [&](EgressRoute& route, const EgressInvocation& invocation) {
    if (invocation.execution.worker == "platform/policy") route.operation = operation;
  };
  DialRecorder recorder;
  Fixture f(options, &recorder);
  const auto slow = [](int i) { return "slow-" + std::to_string(i) + ".test"; };
  for (int i = 0; i < 10; ++i) f.names.silent.insert(slow(i));
  std::vector<Client> clients;
  const auto raw = [&](int i, const std::string& worker) { clients.push_back(f.open(slow(i) + ":5432", f.source(worker))); f.pause(20); };
  for (int i = 0; i < 7; ++i) raw(i, i % 3 == 0 ? "customer/api" : i % 3 == 1 ? "customer/other" : "platform/policy");
  auto pipe = f.io.provider->newTwoWayPipe();
  f.servers.add(f.service->serve(kj::mv(pipe.ends[0])).eagerlyEvaluate([](kj::Exception&&) {}));
  f.send(*pipe.ends[1], "GET http://" + slow(7) + "/ HTTP/1.1\r\nx-coworkerd-egress-source: " + f.source() + "\r\n\r\n");
  f.pause(20);
  raw(8, "platform/policy");
  raw(9, "customer/api");
  for (int i = 0; i < 10; ++i) KJ_REQUIRE(f.names.asked[slow(i)] == (i < 8 ? 1 : 0), i);
  KJ_REQUIRE(f.refusal("tenant.test:5432", "neighbour/api") == DIALLED && f.refusal("tenant.test:5432", "platform/api") == DIALLED);
  clients[0].stream = nullptr;
  f.pause(50);
  KJ_REQUIRE(f.names.asked[slow(8)] == 1 && f.names.asked[slow(9)] == 0);
}

// ---- A node that has just joined ------------------------------------------------------------------------------
void members() {
  Options options;
  options.config.timeoutMs = 400;
  DialRecorder recorder;
  Fixture f(options, &recorder);
  KJ_REQUIRE(f.refusal("5.6.9.9:5432") == DIALLED);
  // The new member's address counts for the first connection after it is known.
  f.endpoints.push_back("5.6.9.9:8934");
  KJ_REQUIRE(f.refusal("5.6.9.9:5432") == denied("cluster"));
  f.endpoints.push_back("node-9.cluster.test:8934");
  f.names.addresses["node-9.cluster.test"] = {"5.6.9.10"};
  KJ_REQUIRE(f.refusal("5.6.9.10:5432") == denied("cluster"));
  KJ_REQUIRE(f.refusal("5.6.9.11:5432") == DIALLED);
  // One that joins while the refresh for another one runs, after that has taken its list.
  bool joined = false;
  f.names.addresses["node-11.cluster.test"] = {"5.6.9.15"};
  f.names.onAsk = [&](const std::string& name) {
    if (name == "node-11.cluster.test" && !std::exchange(joined, true)) f.endpoints.push_back("5.6.9.14:8934");
  };
  f.endpoints.push_back("node-11.cluster.test:8934");
  recorder.dialled.clear();
  KJ_REQUIRE(f.refusal("5.6.9.14:5432") == denied("cluster") && joined && recorder.dialled.empty());
  // A refresh that does not finish in time: refused, not judged by an older set.
  f.names.silent = {"node-10.cluster.test"};
  f.endpoints.push_back("node-10.cluster.test:8934");
  recorder.dialled.clear();
  KJ_REQUIRE(f.refusal("5.6.9.11:5432") == "502 EGRESS_FAILED: timeout | coworkerd; error=connection_timeout");
  KJ_REQUIRE(recorder.dialled.empty());
}

// The members change between the decision and the connection.
void joinedWhileDialling() {
  Options options;
  options.config.timeoutMs = 1000;
  for (const std::string joining : {"5.6.9.12:8934", "5.6.9.9:8934", "node-9.cluster.test:8934"}) {
    Fixture f(options);
    auto target = f.listen();
    // Two addresses, and the first one does not answer.
    f.names.addresses["tenant.test"] = {"5.6.9.11", "5.6.9.12"};
    f.names.silent = {"node-9.cluster.test"};
    f.network.targets = {{"5.6.9.11 5432", "unroutable"}, {"5.6.9.12 5432", target.address}};
    f.network.onDial = [&] { if (f.network.dialled.size() == 2) f.endpoints.push_back(joining); };
    auto client = f.connect("tenant.test:5432");
    auto remote = target.receiver->accept().wait(f.wait);
    KJ_REQUIRE((f.network.dialled == std::vector<std::string>{"5.6.9.11 5432", "5.6.9.12 5432"}));
    if (joining == "5.6.9.9:8934") {
      KJ_REQUIRE(client.status == 200, "another address joined");
      f.send(*client.stream, record("hello") + END);
      KJ_REQUIRE(f.soon(f.receive(*remote)).bytes == "hello");
      continue;
    }
    KJ_REQUIRE(client.error == (joining == "5.6.9.12:8934" ? "EGRESS_DENIED: cluster" : "EGRESS_FAILED: timeout"), client.error.c_str());
    auto got = f.soon(f.receive(*remote));
    KJ_REQUIRE(got.reset && got.bytes.empty(), "the target sees a reset, and no byte of the script");
  }
}

// A name of the cluster that does not resolve: what it could hide is refused, and nothing else.
void unresolvedName() {
  const auto count = [](Fixture& f, const std::string& text) {
    size_t found = 0;
    const auto lines = f.logs.str();
    for (size_t at = lines.find(text); at != std::string::npos; at = lines.find(text, at + 1)) ++found;
    return found;
  };
  const std::string gone = "\"event\":\"cluster-name\",\"name\":\"gone.cluster.test\",\"resolved\":";
  {
    Options options;
    options.config.clusterAddresses.push_back("gone.cluster.test:8941");
    DialRecorder recorder;
    Fixture f(options, &recorder);
    for (const std::string port : {"8940", "8941", "9000"}) KJ_REQUIRE(f.refusal("1.1.1.1:" + port) == denied("cluster-name-unresolved"), port.c_str());
    KJ_REQUIRE(f.refusal("1.1.1.1:8934") == denied("cluster") && f.refusal("5.6.7.1:9000") == denied("cluster"));
    KJ_REQUIRE(f.refusal("tenant.test:8934") == denied("cluster") && recorder.dialled.empty());
    for (const std::string port : {"5432", "443", "6379"}) KJ_REQUIRE(f.refusal("1.1.1.1:" + port) == DIALLED, port.c_str());
    KJ_REQUIRE(f.service->json().find("\"unresolvedNames\":1,") != std::string::npos);
    // One line, however often it is tried again.
    f.endpoints.push_back("5.6.9.9:8934");
    KJ_REQUIRE(f.refusal("1.1.1.1:5432") == DIALLED);
    KJ_REQUIRE(f.names.asked["gone.cluster.test"] == 2 && count(f, gone + "false,\"reason\":") == 1);
    KJ_REQUIRE(f.said("\"tcpPortsRefused\":\"8934,8940,8941,9000\""));
    f.names.addresses["gone.cluster.test"] = {"5.6.9.13"};
    f.endpoints.push_back("5.6.9.10:8934");
    KJ_REQUIRE(f.refusal("1.1.1.1:9000") == DIALLED && f.refusal("5.6.9.13:5432") == denied("cluster"));
    KJ_REQUIRE(f.said("\"tcpClosedBy\"") == false && f.service->json().find("\"tcpClosedBy\":[]") != std::string::npos);
    KJ_REQUIRE(count(f, gone + "true}") == 1 && count(f, gone) == 2);
    KJ_REQUIRE(f.service->json().find("\"unresolvedNames\":0,") != std::string::npos);
  }
  {
    // Without a port there is nothing to tell a destination by, whoever names it: all are closed until it has resolved once.
    // A name whose lookup fails later has the addresses that it had.
    for (const std::string source : {"egress.clusterAddresses", "a control plane's registration"}) {
      Options options;
      (source.starts_with("egress") ? options.config.clusterAddresses : options.endpoints).push_back("gone.cluster.test");
      DialRecorder recorder;
      Fixture f(options, &recorder);
      const std::string named = "\"tcpClosedBy\":[{\"name\":\"gone.cluster.test\",\"source\":\"" + source + "\"}]";
      for (const std::string host : {"1.1.1.1:9000", "1.1.1.1:5432", "tenant.test:443", "10.0.0.5:5432"})
        KJ_REQUIRE(f.refusal(host) == denied("cluster-name-unresolved") && recorder.dialled.empty(), host.c_str());
      KJ_REQUIRE(f.refusal("5.6.7.1:5432") == denied("cluster"));
      KJ_REQUIRE(f.service->json().find(named) != std::string::npos);
      KJ_REQUIRE(count(f, gone + "false,\"reason\":") == 1 && count(f, "\"tcpPortsRefused\":\"all\",\"source\":\"" + source +
          "\",\"warning\":\"this name of the cluster has not resolved since the node started") == 1);
      f.names.addresses["gone.cluster.test"] = {"5.6.9.13"};
      f.endpoints.push_back("5.6.9.10:8934");
      KJ_REQUIRE(f.refusal("1.1.1.1:9000") == DIALLED && f.refusal("5.6.9.13:5432") == denied("cluster"));
      KJ_REQUIRE(f.service->json().find("\"tcpClosedBy\":[]") != std::string::npos && count(f, gone + "true}") == 1);
      for (const bool empty : {false, true}) {
        if (empty) f.names.addresses["gone.cluster.test"] = {};
        else f.names.addresses.erase("gone.cluster.test");
        f.endpoints.push_back(empty ? "5.6.9.12:8934" : "5.6.9.11:8934");
        KJ_REQUIRE(f.refusal("1.1.1.1:9000") == DIALLED && f.refusal("5.6.9.13:5432") == denied("cluster"), empty);
      }
      KJ_REQUIRE(count(f, gone + "false,\"reason\":") == 2 && f.said("\"tcpPortsRefused\":\"\"}"));
    }
  }
  {
    // An endpoint's port can be the one of its scheme.
    DialRecorder recorder;
    Fixture f({}, &recorder);
    f.endpoints.push_back("https://store.cluster.test/bucket");
    KJ_REQUIRE(f.refusal("1.1.1.1:443") == denied("cluster-name-unresolved") && f.refusal("1.1.1.1:5432") == DIALLED);
  }
}

}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
  const std::string mode = argv[1];
  if (mode == "addresses" || mode == "addresses-without-grant") addresses(mode == "addresses");
  else if (mode == "authorities") authorities();
  else if (mode == "ports") ports();
  else if (mode == "node-ports") nodePorts();
  else if (mode == "refusals") refusals();
  else if (mode == "bytes") bytes();
  else if (mode == "ends") ends();
  else if (mode == "target-sees") targetSees();
  else if (mode == "answers") answers();
  else if (mode == "reset-pause") resetPause();
  else if (mode == "limits") limits();
  else if (mode == "withdrawn") withdrawn();
  else if (mode == "leaving") leaving();
  else if (mode == "killed") killed();
  else if (mode == "failures") failures();
  else if (mode == "tenants") tenants();
  else if (mode == "members") members();
  else if (mode == "joined-while-dialling") joinedWhileDialling();
  else if (mode == "unresolved-name") unresolvedName();
  else if (mode == "lookup-places") lookupPlaces();
  else KJ_FAIL_REQUIRE("unknown case", mode.c_str());
}
