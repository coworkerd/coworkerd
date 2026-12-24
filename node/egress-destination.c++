// Where tenant code may connect to: see egress-destination.h.
#include "egress-destination.h"
#include "egress-connection.h"
#include "event-loop.h"
#include "native-resource-plan.h"
#include "support.h"

#include <kj/debug.h>

#include <arpa/inet.h>
#include <ifaddrs.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstring>
#include <sstream>
#include <thread>

namespace coworkerd::egress {
namespace {

constexpr size_t DNS_CACHE_ENTRIES = 4096;
// A cluster name's resolution in a refresh (the names are resolved together, each within this), and the getaddrinfo
// threads at most at once (a lookup beyond them waits for one to end, within its caller's deadline; a thread a deadline
// abandoned counts until it ends).
constexpr uint32_t CLUSTER_NAME_RESOLUTION_MS = 2000;
constexpr uint32_t TENANT_LOOKUPS = 32, LOOKUPS_OF_ONE_TENANT = 8;
constexpr uint32_t CLUSTER_LOOKUPS = 16, LOOKUPS_OF_ONE_NAME = 4;
kj::Promise<std::vector<Address>> systemLookup(std::string host, Place place);
// Where a node's ingress and its peer listener are unless the configuration says otherwise (listenAddress,
// peerListenAddress). The control plane's port needs no such rule: when it listens on every address it registers those of all
// its interfaces, up to 64, and when it listens on one, only that one answers (controlAddresses() in apiserver/main.c++).
constexpr uint16_t DEFAULT_PEER_PORT = 8934;
const std::set<uint16_t> DEFAULT_NODE_PORTS = {8930, DEFAULT_PEER_PORT};

std::optional<Address> fromSockaddr(const sockaddr* value) {
  Address address;
  if (value->sa_family == AF_INET) {
    memcpy(address.bytes.data(), &reinterpret_cast<const sockaddr_in*>(value)->sin_addr, 4);
    return address;
  }
  if (value->sa_family == AF_INET6) {
    address.v6 = true;
    memcpy(address.bytes.data(), &reinterpret_cast<const sockaddr_in6*>(value)->sin6_addr, 16);
    return address;
  }
  return std::nullopt;
}
Address v4At(const Address& address, size_t offset) {
  Address inner;
  memcpy(inner.bytes.data(), address.bytes.data() + offset, 4);
  return inner;
}
Range range(const char* text) {
  auto value = parseRange(text);
  KJ_ASSERT(value.has_value(), "a built-in range", text);
  return *value;
}

// The IPv4 addresses an IPv6 form carries, judged in its place: an IPv4-mapped address, NAT64's well-known prefix and
// 6to4 carry one. The local-use NAT64 prefix 64:ff9b:1::/48 may carry one at any of the places RFC 6052 allows inside
// it (a /48, /56, /64 or /96 translator prefix), and which one a translator uses is not known here, so every reading
// counts, and an address that reads as several is judged by all of them. The bits after the address should be zero, but a
// translator ignores them (RFC 6052, section 2.2). Two readings are none, but bits of a longer prefix: an address in
// 0.0.0.0/8, which is nobody's, with other bits after it, and one that ends in two zero octets, so that the fourth group of
// a prefix 64:ff9b:1:XXXX::/96 may have any value. A prefix with bits in the fifth or sixth group cannot be told from an
// address there, and it can be refused for that. None for any other address.
std::vector<Address> carried(const Address& address) {
  if (!address.v6) return {};
  static const Range MAPPED = range("::ffff:0:0/96"), NAT64 = range("64:ff9b::/96"), LOCAL_NAT64 = range("64:ff9b:1::/48"),
      SIX_TO_FOUR = range("2002::/16");
  if (MAPPED.contains(address) || NAT64.contains(address)) return {v4At(address, 12)};
  if (SIX_TO_FOUR.contains(address)) return {v4At(address, 2)};
  if (!LOCAL_NAT64.contains(address)) return {};
  if (address.bytes[8] != 0) return {};  // RFC 6052: the byte at bits 64 to 71 is zero in every embedding
  std::vector<Address> inner;
  // {the bytes of the address} with {the bytes after it}, by translator prefix length.
  static const std::vector<std::pair<std::array<int, 4>, std::array<int, 5>>> READINGS = {
    {{6, 7, 9, 10}, {11, 12, 13, 14, 15}},   // /48
    {{7, 9, 10, 11}, {12, 13, 14, 15, 8}},   // /56
    {{9, 10, 11, 12}, {13, 14, 15, 8, 8}},   // /64
    {{12, 13, 14, 15}, {8, 8, 8, 8, 8}},     // /96 (nothing follows it)
  };
  for (const auto& [bytes, after] : READINGS) {
    Address one;
    for (size_t i = 0; i < bytes.size(); ++i) one.bytes[i] = address.bytes[bytes[i]];
    if (one.bytes[2] == 0 && one.bytes[3] == 0) continue;
    if (one.bytes[0] == 0 && std::any_of(after.begin(), after.end(), [&](int at) { return address.bytes[at] != 0; })) continue;
    if (std::find(inner.begin(), inner.end(), one) == inner.end()) inner.push_back(one);
  }
  return inner;
}
// An IPv4-mapped address of the cluster is the IPv4 address: the plain form of it is judged as such, and so is every form
// that carries it.
Address plain(const Address& address) {
  static const Range MAPPED = range("::ffff:0:0/96");
  return MAPPED.contains(address) ? v4At(address, 12) : address;
}
Range plain(const Range& given) {
  return given.bits >= 96 && !plain(given.base).v6 ? Range{plain(given.base), given.bits - 96} : given;
}
// What a destination address is judged as: the IPv4 addresses it carries, else itself.
std::vector<Address> judged(const Address& address) {
  auto inner = carried(address);
  return inner.empty() ? std::vector<Address>{address} : inner;
}

bool validHost(const std::string& host) {
  if (host.empty() || host.size() > MAX_HOST_BYTES || host.front() == '.' || host.front() == '-') return false;
  if (host.find("..") != std::string::npos) return false;
  return std::all_of(host.begin(), host.end(), [](char c) {
    return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_';
  });
}

std::pair<std::string, std::string> splitHostPort(const std::string& text) {
  if (text.starts_with('[')) return {"", ""};
  const auto colon = text.rfind(':');
  if (colon == std::string::npos) return {lower(text), ""};
  return {lower(text.substr(0, colon)), text.substr(colon + 1)};
}

// No name ends in a number: such a host is an address, or nothing.
bool endsInNumber(std::string host) {
  while (host.ends_with('.')) host.pop_back();
  const auto last = host.substr(host.rfind('.') + 1);
  return !last.empty() && std::all_of(last.begin(), last.end(), [](char c) { return c >= '0' && c <= '9'; });
}

// What is wrong with a cluster entry that is not valid, and what to write instead.
std::string entryAdvice(const std::string& text) {
  const auto instead = [](const std::string& entry) { return parseClusterEntry(entry).valid() ? ": " + entry : std::string(); };
  if (auto scheme = text.find("://"); scheme != std::string::npos) {
    auto host = text.substr(scheme + 3);
    return "it is a URL; write the host alone" + instead(host.substr(0, host.find('/')));
  }
  auto [host, port] = splitHostPort(text);
  const auto colons = std::count(text.begin(), text.end(), ':');
  if (text.starts_with('[') || (colons > 1 && parseIp(host)))
    return "write an IPv6 address alone or as [ADDRESS]:PORT" + instead(host.empty() ? text.substr(1, text.find(']') - 1) : host);
  if (colons == 1 && parseClusterEntry(host).valid())
    return "\"" + port + "\" is no port from 1 to 65535; write the host alone or HOST:PORT" + instead(host);
  if (text.find('/') != std::string::npos) return "it is no network; write ADDRESS/BITS, such as 10.0.0.0/24";
  if (validHost(host) && endsInNumber(host))
    return "it is neither an address nor a name; write every address as an entry of its own, or a network such as 10.0.0.0/24";
  return "write an address, a network such as 10.0.0.0/24, or a name, with or without a port";
}

}  // namespace

std::string lower(std::string value) {
  for (auto& c : value) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return value;
}

std::string Address::text() const {
  char buffer[INET6_ADDRSTRLEN] = {};
  inet_ntop(v6 ? AF_INET6 : AF_INET, bytes.data(), buffer, sizeof(buffer));
  return buffer;
}

std::optional<Address> parseIp(const std::string& text) {
  Address address;
  if (inet_pton(AF_INET, text.c_str(), address.bytes.data()) == 1) return address;
  address.v6 = true;
  if (inet_pton(AF_INET6, text.c_str(), address.bytes.data()) == 1) return address;
  return std::nullopt;
}

bool Range::contains(const Address& address) const {
  if (address.v6 != base.v6) return false;
  const int whole = bits / 8, rest = bits % 8;
  if (memcmp(address.bytes.data(), base.bytes.data(), whole) != 0) return false;
  if (rest == 0) return true;
  const uint8_t mask = static_cast<uint8_t>(0xff << (8 - rest));
  return (address.bytes[whole] & mask) == (base.bytes[whole] & mask);
}

std::optional<Range> parseRange(const std::string& text) {
  const auto slash = text.find('/');
  auto address = parseIp(text.substr(0, slash));
  if (!address) return std::nullopt;
  const int limit = address->v6 ? 128 : 32;
  int bits = limit;
  if (slash != std::string::npos) {
    const auto digits = text.substr(slash + 1);
    if (digits.empty() || digits.size() > 3 || !std::all_of(digits.begin(), digits.end(), [](char c) { return c >= '0' && c <= '9'; }))
      return std::nullopt;
    bits = std::stoi(digits);
    if (bits > limit) return std::nullopt;
  }
  return Range{*address, bits};
}

bool Cluster::contains(const Address& address) const {
  return addresses.contains(address) || std::any_of(ranges.begin(), ranges.end(), [&](const Range& r) { return r.contains(address); });
}

std::string classify(const Address& address, const Cluster& cluster) {
  if (cluster.contains(address)) return "cluster";
  static const std::vector<std::pair<Range, const char*>> V4 = {
    {range("169.254.169.254/32"), "metadata"}, {range("169.254.170.2/32"), "metadata"},
    {range("169.254.169.253/32"), "metadata"}, {range("100.100.100.200/32"), "metadata"},
    {range("168.63.129.16/32"), "metadata"},
    {range("0.0.0.0/8"), "unspecified"}, {range("127.0.0.0/8"), "loopback"}, {range("169.254.0.0/16"), "link-local"},
    {range("10.0.0.0/8"), "private-network"}, {range("172.16.0.0/12"), "private-network"},
    {range("192.168.0.0/16"), "private-network"}, {range("100.64.0.0/10"), "private-network"},
    {range("198.18.0.0/15"), "private-network"},
    {range("192.0.0.0/24"), "reserved"}, {range("192.0.2.0/24"), "reserved"}, {range("198.51.100.0/24"), "reserved"},
    {range("203.0.113.0/24"), "reserved"}, {range("192.88.99.0/24"), "reserved"}, {range("224.0.0.0/4"), "reserved"},
    {range("240.0.0.0/4"), "reserved"},
  };
  // The clouds' IPv6 metadata services sit in the unique-local range, which a private-network grant could otherwise open: Amazon
  // EC2's instance metadata, DNS and time services, Compute Engine's, Akamai's (Linode) and Oracle Cloud's metadata.
  static const std::vector<std::pair<Range, const char*>> V6 = {
    {range("fd00:ec2::254/128"), "metadata"}, {range("fd00:ec2::253/128"), "metadata"}, {range("fd00:ec2::123/128"), "metadata"},
    {range("fd00:ec2::23/128"), "metadata"}, {range("fd20:ce::254/128"), "metadata"}, {range("fd00:a9fe:a9fe::1/128"), "metadata"},
    {range("fd00:c1::a9fe:a9fe/128"), "metadata"},
    {range("::/128"), "unspecified"}, {range("::1/128"), "loopback"}, {range("fe80::/10"), "link-local"},
    {range("fc00::/7"), "private-network"}, {range("fec0::/10"), "private-network"},
    {range("2001::/32"), "reserved"}, {range("2001:db8::/32"), "reserved"}, {range("3fff::/20"), "reserved"},
    {range("100::/64"), "reserved"}, {range("ff00::/8"), "reserved"},
  };
  if (!address.v6) {
    for (const auto& [r, name] : V4) if (r.contains(address)) return name;
    return "";
  }
  // An IPv6 form that carries an IPv4 address is classified by it (callers judge such addresses first).
  if (auto inner = carried(address); !inner.empty()) {
    std::string worst = "";
    for (const auto& one : inner) {
      auto name = classify(one, cluster);
      if (!name.empty() && (worst.empty() || worst == "private-network")) worst = name;
    }
    return worst;
  }
  for (const auto& [r, name] : V6) if (r.contains(address)) return name;
  // Outside 2000::/3, the global unicast space, nothing is public.
  if ((address.bytes[0] & 0xe0) != 0x20) return "reserved";
  return "";
}

std::optional<uint16_t> parsePort(const std::string& text) {
  if (text.empty() || text.size() > 5 || !std::all_of(text.begin(), text.end(), [](char c) { return c >= '0' && c <= '9'; }))
    return std::nullopt;
  const int value = std::stoi(text);
  if (value < 1 || value > 65535) return std::nullopt;
  return static_cast<uint16_t>(value);
}

std::optional<Authority> parseAuthority(const std::string& text) {
  Authority a;
  if (text.empty() || text.find('@') != std::string::npos) return std::nullopt;
  if (text.front() == '[') {
    const auto close = text.find(']');
    if (close == std::string::npos) return std::nullopt;
    a.host = lower(text.substr(1, close - 1));
    const auto rest = text.substr(close + 1);
    if (!rest.empty()) {
      if (rest.front() != ':') return std::nullopt;
      a.port = rest.substr(1);
    }
    a.literal = parseIp(a.host);
    if (!a.literal || !a.literal->v6) return std::nullopt;
  } else {
    const auto colon = text.rfind(':');
    a.host = lower(colon == std::string::npos ? text : text.substr(0, colon));
    if (colon != std::string::npos) a.port = text.substr(colon + 1);
    while (!a.host.empty() && a.host.back() == '.') a.host.pop_back();  // the absolute form of a name
    a.literal = parseIp(a.host);
    if (a.literal && a.literal->v6) return std::nullopt;
    if (!a.literal && !validHost(a.host)) return std::nullopt;
  }
  return a;
}

ClusterEntry parseClusterEntry(const std::string& text) {
  if (auto value = parseRange(text)) return {plain(*value), "", std::nullopt};
  if (text.starts_with('[')) {
    auto given = parseAuthority(text);
    if (!given || !(given->port.empty() || parsePort(given->port))) return {};
    return {plain(Range{*given->literal, 128}), "", std::nullopt};
  }
  auto [host, digits] = splitHostPort(text);
  const auto port = parsePort(digits);
  if (!validHost(host) || (endsInNumber(host) && !parseIp(host)) || (text.find(':') != std::string::npos && !port)) return {};
  return {std::nullopt, host, port};
}

ClusterEntry requireClusterEntry(const std::string& text) {
  auto entry = parseClusterEntry(text);
  if (!entry.valid()) {
    kj::throwFatalException(kj::Exception(kj::Exception::Type::FAILED, __FILE__, __LINE__,
        kj::str("the entry \"", text.c_str(), "\" of egress.clusterAddresses or COWORKERD_EGRESS_CLUSTER_ADDRESSES is not valid: ",
            entryAdvice(text).c_str())));
  }
  return entry;
}

std::string refusal(const std::vector<Address>& addresses, const Cluster& cluster, const Rule& rule) {
  for (const auto& given : addresses) {
    if (cluster.contains(given)) return "cluster";
    for (const auto& address : judged(given)) {
      const auto builtIn = classify(address, cluster);
      if (!builtIn.empty() && builtIn != "private-network") return builtIn;
      if (auto refused = rule(builtIn.empty() ? Reach::PUBLIC : Reach::PRIVATE); !refused.empty()) return refused;
    }
  }
  return "";
}

EgressDestinations::EgressDestinations(const EgressConfig& config, kj::Network& network, kj::Timer& timer,
    std::function<std::vector<std::string>()> clusterEndpoints, std::shared_ptr<InvocationSocketBudget> sockets,
    Lookup lookup)
    : dnsCacheMs(config.dnsCacheMs), network(network), timer(timer), clusterEndpoints(std::move(clusterEndpoints)),
      sockets(std::move(sockets)), lookup(lookup ? std::move(lookup) : Lookup(systemLookup)),
      tenantPlaces(std::make_shared<LookupPlaces>(TENANT_LOOKUPS, LOOKUPS_OF_ONE_TENANT)),
      clusterPlaces(std::make_shared<LookupPlaces>(CLUSTER_LOOKUPS, LOOKUPS_OF_ONE_NAME)) {
  for (const auto& text : config.clusterAddresses) {
    auto entry = requireClusterEntry(text);
    if (entry.range) staticCluster.ranges.push_back(*entry.range);
    else configuredNames.push_back(entry);
  }
  auto ready = kj::newPromiseAndFulfiller<void>();
  readyPromise = ready.promise.fork();
  readyFulfiller = kj::mv(ready.fulfiller);
}

// ---- Resolution (the node's own; getaddrinfo off the event loop, on a thread for each lookup that has a place) ------
LookupPlaces::Summary LookupPlaces::summary() const {
  std::lock_guard lock(mutex);
  return {running, tenants.size(), waits};
}

kj::Promise<Place> LookupPlaces::take(kj::Timer& timer, std::string tenant) {
  const auto self = shared_from_this();
  uint64_t ticket;
  {
    std::lock_guard lock(mutex);
    ticket = ++tickets;
    tenants[tenant].waiting.insert(ticket);
  }
  KJ_DEFER(release(tenant, ticket));
  auto place = turn(tenant, ticket);
  if (!place) {
    std::lock_guard lock(mutex);
    ++waits;
  }
  while (!place) {
    co_await timer.afterDelay(5 * kj::MILLISECONDS);
    place = turn(tenant, ticket);
  }
  co_return place;
}

Place LookupPlaces::turn(const std::string& tenant, uint64_t ticket) {
  std::unique_lock lock(mutex);
  auto& mine = tenants.at(tenant);
  if (running >= most || mine.running >= each || *mine.waiting.begin() != ticket) return nullptr;
  for (const auto& [name, other] : tenants) if (!other.waiting.empty() && other.running < mine.running) return nullptr;
  ++running;
  ++mine.running;
  lock.unlock();
  return Place(this, [self = shared_from_this(), tenant](void*) { self->release(tenant, std::nullopt); });
}

// Of a lookup that has ended, or of a ticket that waits no more.
void LookupPlaces::release(const std::string& tenant, std::optional<uint64_t> ticket) {
  std::lock_guard lock(mutex);
  auto found = tenants.find(tenant);
  if (ticket) found->second.waiting.erase(*ticket);
  else --running, --found->second.running;
  if (found->second.running == 0 && found->second.waiting.empty()) tenants.erase(found);
}

namespace {
kj::Promise<std::vector<Address>> systemLookup(std::string host, Place place) {
  auto pair = kj::newPromiseAndCrossThreadFulfiller<std::vector<Address>>();
  // Held through a shared_ptr: the thread's state must be destructible without throwing (KJ's Own may throw).
  auto fulfiller = std::make_shared<kj::Own<kj::CrossThreadPromiseFulfiller<std::vector<Address>>>>(kj::mv(pair.fulfiller));
  // The thread has the place until it ends, whoever still waits for its answer. One that cannot start gives it back.
  std::thread([host = std::move(host), fulfiller, place = std::move(place)]() {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_ADDRCONFIG;
    addrinfo* result = nullptr;
    const int code = getaddrinfo(host.c_str(), nullptr, &hints, &result);
    if (code != 0) {
      (*fulfiller)->reject(KJ_EXCEPTION(FAILED, "name resolution failed", gai_strerror(code)));
      return;
    }
    std::vector<Address> addresses;
    for (auto* entry = result; entry != nullptr; entry = entry->ai_next) {
      auto address = fromSockaddr(entry->ai_addr);
      if (address && std::find(addresses.begin(), addresses.end(), *address) == addresses.end()) addresses.push_back(*address);
    }
    freeaddrinfo(result);
    if (addresses.empty()) (*fulfiller)->reject(KJ_EXCEPTION(FAILED, "name resolution gave no address"));
    else (*fulfiller)->fulfill(kj::mv(addresses));
  }).detach();
  return kj::mv(pair.promise);
}
}  // namespace

kj::Promise<std::vector<Address>> EgressDestinations::resolve(const std::string& host, const std::string& tenant) {
  const auto cached = [&] {
    auto found = dnsCache.find(host);
    return dnsCacheMs > 0 && found != dnsCache.end() && found->second.second > monotonicTimeMs() ? &found->second.first : nullptr;
  };
  if (auto* known = cached()) { ++dnsHits; co_return *known; }
  auto place = co_await tenantPlaces->take(timer, tenant);
  // Another lookup of the name may have answered meanwhile.
  if (auto* known = cached()) { ++dnsHits; co_return *known; }
  ++dnsLookups;
  std::vector<Address> addresses;
  try {
    addresses = co_await lookup(host, kj::mv(place));
    KJ_REQUIRE(!addresses.empty(), "name resolution gave no address");
  } catch (const kj::Exception&) {
    ++dnsFailures;
    throw;
  }
  if (dnsCacheMs > 0) {
    if (dnsCache.size() >= DNS_CACHE_ENTRIES) dnsCache.clear();
    dnsCache[host] = {addresses, monotonicTimeMs() + dnsCacheMs};
  }
  co_return addresses;
}

// ---- The cluster's own addresses --------------------------------------------------------------------------------
std::string EgressDestinations::endpointsSignature() {
  std::string text;
  for (const auto& endpoint : clusterEndpoints()) text += endpoint + "\n";
  return text;
}

// The endpoints as the node knows them now; a connection that sees others than the last refresh did (a member joined)
// starts a refresh and is judged against the set as it is until that refresh ends: no connection waits for one (but the
// first, which every connection waits for: open()).
void EgressDestinations::refreshIfChanged() {
  if (endpointsSignature() != refreshedSignature && startRefresh()) ++backgroundRefreshes;
}

// Every refresh starts here, and none beside another: one that began earlier and ends later would put an older set back.
// False when one is running, which the caller joins.
bool EgressDestinations::startRefresh() {
  // A settled refresh is released here, never from its own continuation (KJ's fork must outlive that).
  if (refreshSettled) { refreshing = kj::none; refreshSettled = false; }
  if (refreshing != kj::none) return false;
  refreshing = refreshOnce().then([this]() { refreshSettled = true; }, [this](kj::Exception&& error) {
    refreshSettled = true;
    ++failedRefreshes;
    clusterLastError = error.getDescription().cStr();
  }).fork();
  return true;
}

kj::Promise<void> EgressDestinations::refreshCluster() {
  startRefresh();
  const auto failures = failedRefreshes;
  co_await KJ_ASSERT_NONNULL(refreshing).addBranch();
  KJ_REQUIRE(failedRefreshes == failures, "the cluster's addresses could not be refreshed", clusterLastError.c_str());
}

// Waits for the refresh that the present endpoints call for, or for the one that is running. False when that takes too
// long or fails. Whether they have changed again meanwhile is for judge() to see.
kj::Promise<bool> EgressDestinations::refreshed(kj::TimePoint deadline) {
  const auto failures = failedRefreshes;
  refreshIfChanged();
  bool late = false;
  try {
    co_await timer.timeoutAt(deadline, KJ_ASSERT_NONNULL(refreshing).addBranch());
  } catch (const kj::Exception&) {
    late = true;
  }
  co_return !late && failedRefreshes == failures;
}

kj::Promise<void> EgressDestinations::refreshOnce() {
  const auto signature = endpointsSignature();
  Cluster next = staticCluster;
  // This node's own interfaces: whatever it listens on is reachable there.
  ifaddrs* interfaces = nullptr;
  if (getifaddrs(&interfaces) == 0) {
    for (auto* entry = interfaces; entry != nullptr; entry = entry->ifa_next) {
      if (entry->ifa_addr == nullptr) continue;
      if (auto address = fromSockaddr(entry->ifa_addr)) next.addresses.insert(*address);
    }
    freeifaddrs(interfaces);
  }
  std::set<std::string> names, namesWithPort;
  std::map<std::string, std::string> namesWithoutPort;  // and who names them
  std::set<uint16_t> ports, daemons = DEFAULT_NODE_PORTS, peers = {DEFAULT_PEER_PORT};
  const auto addName = [&](const std::string& name, std::optional<uint16_t> port, const char* source) {
    names.insert(name);
    if (port) namesWithPort.insert(name);
    else namesWithoutPort.emplace(name, source);
  };
  for (const auto& entry : configuredNames) {
    addName(entry.name, entry.port, "egress.clusterAddresses");
    if (entry.port) ports.insert(*entry.port);
  }
  for (const auto& endpoint : clusterEndpoints()) {
    std::string text = endpoint;
    std::string scheme;
    std::optional<uint16_t> port;
    if (auto end = text.find("://"); end != std::string::npos) {
      scheme = lower(text.substr(0, end));
      text = text.substr(end + 3);
      if (scheme != INGRESS_SCHEME) port = scheme == "https" ? 443 : 80;
    }
    if (auto slash = text.find('/'); slash != std::string::npos) text.resize(slash);
    // An address alone, as a control plane announces its own: the last group of an IPv6 one is no port.
    if (auto address = parseIp(text)) {
      next.addresses.insert(*address);
      if (port) ports.insert(*port);
      continue;
    }
    const auto addPort = [&] {
      if (!port) return;
      ports.insert(*port);
      if (scheme.empty()) peers.insert(*port);
      if (scheme.empty() || scheme == INGRESS_SCHEME) daemons.insert(*port);
    };
    if (text.starts_with('[')) {
      if (auto close = text.find(']'); close != std::string::npos) {
        if (auto address = parseIp(text.substr(1, close - 1))) next.addresses.insert(*address);
        if (close + 1 < text.size()) if (auto given = parsePort(text.substr(close + 2))) port = given;
      }
      addPort();
      continue;
    }
    auto [host, digits] = splitHostPort(text);
    if (auto given = parsePort(digits)) port = given;
    addPort();
    if (auto address = parseIp(host)) next.addresses.insert(*address);
    else if (validHost(host)) addName(host, port, "a control plane's registration");
  }
  // Every name at once, each within CLUSTER_NAME_RESOLUTION_MS. A name that does not resolve now keeps the addresses it
  // had: the set never shrinks on a failure.
  std::map<std::string, std::string> failed;
  kj::Vector<kj::Promise<void>> lookups;
  for (const auto& name : names) {
    auto answer = clusterPlaces->take(timer, name).then([this, name](Place place) {
      return lookup(name, kj::mv(place));
    }).then([](std::vector<Address> addresses) {
      KJ_REQUIRE(!addresses.empty(), "name resolution gave no address");
      return addresses;
    });
    lookups.add(timer.timeoutAfter(CLUSTER_NAME_RESOLUTION_MS * kj::MILLISECONDS, kj::mv(answer)).then(
        [this, name](std::vector<Address> addresses) { clusterNames[name] = std::move(addresses); },
        [&failed, name](kj::Exception&& error) { failed[name] = error.getDescription().cStr(); }));
  }
  co_await kj::joinPromises(lookups.releaseAsArray());
  std::string failures;
  for (const auto& [name, reason] : failed) failures += (failures.empty() ? "" : "; ") + name + ": " + reason;
  for (const auto& name : names) {
    auto known = clusterNames.find(name);
    if (known != clusterNames.end()) next.addresses.insert(known->second.begin(), known->second.end());
  }
  std::set<Address> addresses;
  for (const auto& address : next.addresses) addresses.insert(plain(address));
  next.addresses = std::move(addresses);
  cluster = std::move(next);
  currentNames.clear();
  for (auto name : names) {
    while (name.ends_with('.')) name.pop_back();  // as parseAuthority() has a tenant's
    currentNames.insert(std::move(name));
  }
  // An unresolved name has an address that is not in the set. On these ports a destination could be that one.
  const bool hiding = std::any_of(failed.begin(), failed.end(), [&](const auto& one) { return namesWithPort.contains(one.first); });
  hidingPorts = hiding ? ports : std::set<uint16_t>();
  nodePorts = std::move(daemons);
  peerPorts = std::move(peers);
  std::string portsText;
  for (auto port : ports) portsText += (portsText.empty() ? "" : ",") + std::to_string(port);
  // Nothing at all is known of a name that has not resolved once since the start. With no port to tell by, any destination
  // could be that one.
  closingNames.clear();
  for (const auto& [name, source] : namesWithoutPort)
    if (failed.contains(name) && !clusterNames.contains(name)) closingNames.emplace(name, source);
  for (const auto& [name, problem] : failed) {
    if (!unresolvedNames.insert(name).second) continue;
    if (auto closing = closingNames.find(name); closing != closingNames.end()) nameReport(name, problem, "all", closing->second);
    else nameReport(name, problem, namesWithPort.contains(name) ? portsText : "", "");
  }
  std::erase_if(unresolvedNames, [&](const std::string& name) {
    if (failed.contains(name)) return false;
    if (names.contains(name)) nameReport(name, "", "", "");  // else the cluster no longer has it
    return true;
  });
  refreshedSignature = signature;
  clusterRefreshedAtUnixMs = wallTimeMsForTest();
  ++clusterRefreshes;
  clusterLastError = failures;
}

bool EgressDestinations::markReady() {
  if (!readyFulfiller->isWaiting()) return false;
  readyFulfiller->fulfill();
  return true;
}

// ---- Connecting -------------------------------------------------------------------------------------------------
kj::Promise<void> EgressDestinations::judge(Opened& result, const Authority& destination, uint16_t port,
    const std::vector<Address>& addresses, const Rule& rule, kj::TimePoint deadline, View view) {
  if (view == View::CURRENT) {
    // Again when a member has joined while the refresh ran.
    while (endpointsSignature() != refreshedSignature) {
      if (co_await refreshed(deadline)) continue;
      result.reason = "timeout";
      co_return;
    }
  }
  if (view == View::CURRENT && !destination.literal && currentNames.contains(destination.host)) result.reason = "cluster";
  else result.reason = refusedNow(addresses, port, rule, view);
  // What is left could be the address of a name of the cluster that does not resolve.
  if (view == View::CURRENT && result.reason.empty() && (!closingNames.empty() || hidingPorts.contains(port)))
    result.reason = "cluster-name-unresolved";
  result.denied = !result.reason.empty();
}

std::string EgressDestinations::refusedNow(const std::vector<Address>& addresses, uint16_t port, const Rule& rule, View view) const {
  // Nobody but the nodes uses the peer port, so it is closed on public addresses too: a node's second one, for example.
  if (view == View::CURRENT && peerPorts.contains(port)) return "cluster";
  // A node does not know every address of the other nodes, so no private address is open on the ports of their daemons.
  // For fetch() these are the default ones only: a service of the tenant's own may well share a port that an operator has
  // chosen, 8080 or 80. Asked last, so that it only adds refusals.
  const auto& daemons = view == View::CURRENT ? nodePorts : DEFAULT_NODE_PORTS;
  return refusal(addresses, cluster, [&](Reach reach) {
    auto refused = rule(reach);
    return refused.empty() && reach == Reach::PRIVATE && daemons.contains(port) ? std::string("cluster") : refused;
  });
}

kj::Promise<EgressDestinations::Opened> EgressDestinations::open(Authority destination, uint16_t port, Rule rule,
    kj::TimePoint deadline, View view, std::string tenant) {
  Opened result;
  if (view == View::CURRENT) {
    try {
      co_await timer.timeoutAt(deadline, readyPromise.addBranch());
    } catch (const kj::Exception&) {
      result.reason = "timeout";
    }
    if (!result.reason.empty()) co_return kj::mv(result);
  } else {
    co_await readyPromise.addBranch();
    refreshIfChanged();
  }
  std::vector<Address> addresses;
  if (destination.literal) addresses = {*destination.literal};
  else {
    try {
      addresses = co_await timer.timeoutAt(deadline, resolve(destination.host, tenant));
    } catch (const kj::Exception& error) {
      result.reason = error.getType() == kj::Exception::Type::OVERLOADED ? "timeout" : "dns";
    }
    if (!result.reason.empty()) co_return kj::mv(result);
  }
  // Every address the name has now is checked; the connection goes only to these.
  result.address = addresses.front().text();
  co_await judge(result, destination, port, addresses, rule, deadline, view);
  if (!result.reason.empty()) co_return kj::mv(result);
  std::vector<Address> connected;
  for (const auto& address : addresses) {
    sockaddr_storage storage{};
    uint length;
    if (address.v6) {
      auto* in = reinterpret_cast<sockaddr_in6*>(&storage);
      in->sin6_family = AF_INET6;
      in->sin6_port = htons(port);
      memcpy(&in->sin6_addr, address.bytes.data(), 16);
      length = sizeof(sockaddr_in6);
    } else {
      auto* in = reinterpret_cast<sockaddr_in*>(&storage);
      in->sin_family = AF_INET;
      in->sin_port = htons(port);
      memcpy(&in->sin_addr, address.bytes.data(), 4);
      length = sizeof(sockaddr_in);
    }
    kj::Own<InvocationSocketCredit> upstream;
    if (sockets) {
      upstream = kj::heap<InvocationSocketCredit>(sockets, InvocationSocket::EGRESS_UPSTREAM);
      if (!upstream->isAcquired()) {
        result.reason = "node descriptors";
        break;
      }
    }
    try {
      auto target = network.getSockaddr(&storage, length);
      auto stream = co_await timer.timeoutAt(deadline, target->connect());
      if (upstream.get() != nullptr) stream = kj::mv(stream).attach(kj::mv(upstream));
      if (view == View::CURRENT) resetOnClose(*stream);
      result.stream = kj::mv(stream);
      result.address = address.text();
      connected = {address};
      result.reason.clear();
      break;
    } catch (const kj::Exception& error) {
      if (descriptorLimitError(error)) {
        result.reason = "node descriptors";
        break;
      }
      result.reason = error.getType() == kj::Exception::Type::OVERLOADED ? "timeout" : "connect";
      if (result.reason == "timeout") break;
      const auto text = error.getDescription();
      result.unroutable = text.contains(strerror(EHOSTUNREACH)) || text.contains(strerror(ENETUNREACH));
    }
  }
  if (view == View::CURRENT && !connected.empty()) {
    // The members may have changed while it was dialled.
    co_await judge(result, destination, port, connected, rule, deadline, view);
    if (!result.reason.empty()) result.stream = nullptr;
  }
  co_return kj::mv(result);
}

std::string EgressDestinations::otherNodePorts() const {
  std::string out;
  for (auto port : nodePorts)
    if (!DEFAULT_NODE_PORTS.contains(port)) out += (out.empty() ? "" : ",") + std::to_string(port);
  return out;
}

bool EgressDestinations::publicAddressConfigured() const {
  const auto isPublic = [](const Address& address) { return classify(address, {}).empty(); };
  for (const auto& range : staticCluster.ranges) if (isPublic(range.base)) return true;
  for (const auto& entry : configuredNames) {
    auto known = clusterNames.find(entry.name);
    if (known != clusterNames.end() && std::any_of(known->second.begin(), known->second.end(), isPublic)) return true;
  }
  return false;
}

std::string EgressDestinations::clusterJson() const {
  std::ostringstream out;
  out << "{\"refreshes\":" << clusterRefreshes << ",\"backgroundRefreshes\":" << backgroundRefreshes
      << ",\"refreshedAtUnixMs\":" << clusterRefreshedAtUnixMs
      << ",\"names\":" << clusterNames.size() << ",\"unresolvedNames\":" << unresolvedNames.size() << ",\"ranges\":" << cluster.ranges.size() << ",\"addresses\":[";
  size_t index = 0;
  for (const auto& address : cluster.addresses) {
    if (index == 64) { out << ",\"...\""; break; }
    out << (index++ ? "," : "") << "\"" << address.text() << "\"";
  }
  out << "],\"tcpClosedBy\":[";
  for (auto it = closingNames.begin(); it != closingNames.end(); ++it)
    out << (it == closingNames.begin() ? "" : ",") << "{\"name\":\"" << jsonEscape(it->first) << "\",\"source\":\"" << jsonEscape(it->second) << "\"}";
  out << "],\"lastError\":\"" << jsonEscape(clusterLastError.substr(0, 500)) << "\"}";
  return out.str();
}

std::string EgressDestinations::dnsJson() const {
  const auto tenants = tenantPlaces->summary(), names = clusterPlaces->summary();
  std::ostringstream out;
  out << "{\"lookups\":" << dnsLookups << ",\"cacheHits\":" << dnsHits << ",\"failures\":" << dnsFailures
      << ",\"entries\":" << dnsCache.size() << ",\"resolverThreads\":" << tenants.running + names.running
      << ",\"resolverWaits\":" << tenants.waits + names.waits << ",\"resolverTenants\":" << tenants.tenants << "}";
  return out.str();
}

}  // namespace coworkerd::egress
