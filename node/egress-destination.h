#pragma once

#include "config.h"

#include <kj/async-io.h>
#include <kj/timer.h>

#include <array>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

// Where tenant code may connect to. Everything between a destination as the tenant wrote it and a connected stream is
// here, for each kind of outbound connection alike: parsing, the node's own resolution, the classes of addresses, the
// cluster's own addresses, and dialling. EgressDestinations::open() is the only way to a connection: it dials the
// addresses it has checked, never a name, and it checks every address a name has.
namespace coworkerd {

struct InvocationSocketBudget;

namespace egress {

constexpr size_t MAX_HOST_BYTES = 253;
// Marks this node's ingress among the cluster's endpoints: "ingress://HOST:PORT".
constexpr const char* INGRESS_SCHEME = "ingress";

std::string lower(std::string value);

struct Address {
  bool v6 = false;
  std::array<uint8_t, 16> bytes{};  // IPv4: the first four
  bool operator<(const Address& other) const { return std::tie(v6, bytes) < std::tie(other.v6, other.bytes); }
  bool operator==(const Address& other) const { return v6 == other.v6 && bytes == other.bytes; }
  std::string text() const;
};
std::optional<Address> parseIp(const std::string& text);

struct Range {
  Address base;
  int bits = 0;
  bool contains(const Address& address) const;
};
std::optional<Range> parseRange(const std::string& text);  // ADDRESS or CIDR

struct Cluster {
  std::set<Address> addresses;
  std::vector<Range> ranges;
  bool contains(const Address& address) const;
};

// The class of an address: "" for a public one; "private-network" for an internal one, which only a tenant's
// private-network grant opens; any other name is a denial nothing opens (docs/egress-and-auth.md, section 3). An IPv6
// form that carries IPv4 addresses has the class of these.
std::string classify(const Address& address, const Cluster& cluster);

// The host and port of a destination, from HOST[:PORT] as the tenant wrote it. `host` is lower case, without brackets
// and without the trailing dots of a name's absolute form; `port` is what follows the colon, unparsed.
struct Authority {
  std::string host, port;
  std::optional<Address> literal;
};
std::optional<Authority> parseAuthority(const std::string& text);
std::optional<uint16_t> parsePort(const std::string& text);  // 1 to 65535

// An egress.clusterAddresses entry: a range, denied as written, or a name, resolved at every refresh. Neither when it
// is not valid.
struct ClusterEntry {
  std::optional<Range> range;
  std::string name;
  std::optional<uint16_t> port;  // of a name
  bool valid() const { return range || !name.empty(); }
};
ClusterEntry parseClusterEntry(const std::string& text);
// Throws for an entry that is not valid, and says what to write instead.
ClusterEntry requireClusterEntry(const std::string& text);

// What a rule decides about: the addresses that no unconditional denial covers are public or private ones.
enum class Reach { PUBLIC, PRIVATE };
// "" where the tenant may connect to an address of this reach (on the port the caller has in mind), else the name of
// the refusal.
using Rule = std::function<std::string(Reach)>;

// "" when each of `addresses`, and each address one of them carries, may be connected to; else the name of the first
// refusal. The unconditional denials come before the rule.
std::string refusal(const std::vector<Address>& addresses, const Cluster& cluster, const Rule& rule);

// Places for lookups. Each lookup that runs holds one, and with it a thread, until the system's resolver has answered,
// whoever still waits for the answer: the place goes back with the last copy of it, on any thread.
using Place = std::shared_ptr<void>;
class LookupPlaces final: public std::enable_shared_from_this<LookupPlaces> {
public:
  // `most` in all, and `each` for the lookups of one tenant.
  LookupPlaces(uint32_t most, uint32_t each): most(most), each(each) {}
  // A tenant's lookups take their turn in order. A free place goes to the tenant that holds the fewest.
  kj::Promise<Place> take(kj::Timer& timer, std::string tenant);
  struct Summary { uint64_t running, tenants, waits; };
  Summary summary() const;

private:
  struct Tenant {
    uint32_t running = 0;
    std::set<uint64_t> waiting;
  };
  Place turn(const std::string& tenant, uint64_t ticket);
  void release(const std::string& tenant, std::optional<uint64_t> ticket);
  const uint32_t most, each;
  mutable std::mutex mutex;
  uint32_t running = 0;
  uint64_t tickets = 0, waits = 0;
  std::map<std::string, Tenant> tenants;  // that have a lookup now
};

// How a name is resolved: a promise of every address it has now. Replaced only by tests.
using Lookup = std::function<kj::Promise<std::vector<Address>>(std::string host, Place place)>;

class EgressDestinations {
public:
  // `clusterEndpoints`: what this node knows of the cluster, asked at every refresh. HOST:PORT is a peer listener (its own
  // and the members'), ingress://HOST:PORT its own ingress, any other URL the object store, and an address alone a
  // control plane's.
  EgressDestinations(const EgressConfig& config, kj::Network& network, kj::Timer& timer,
      std::function<std::vector<std::string>()> clusterEndpoints, std::shared_ptr<InvocationSocketBudget> sockets,
      Lookup lookup = {});

  struct Opened {
    kj::Own<kj::AsyncIoStream> stream;  // null when refused
    std::string address;                // the one connected to; of a refusal the first the name has, "" without any
    bool denied = false;                // a refusal by the policy (EGRESS_DENIED), else a failure (EGRESS_FAILED)
    std::string reason;
    bool unroutable = false;            // the reason is "connect", and there is no way to the address
  };
  enum class View {
    // For fetch(). A change of the endpoints starts a refresh in the background. A private address is refused on the
    // default ports of the nodes' daemons.
    BACKGROUND,
    // For raw connections. A destination is judged by a set that a refresh has made of the present endpoints, once before
    // it is dialled, and the address that was connected to once more before it is handed out. Without such a set before
    // the deadline the result is "timeout". A name of the cluster is refused as a name. While a name of the cluster does
    // not resolve, every destination on a port of the cluster's endpoints is refused as "cluster-name-unresolved": it could
    // be that one; and every destination, while a name without a port has not resolved once since the start. A private
    // address is refused on every port where the nodes' daemons listen, and any address on the ports where they listen for
    // each other. The connection resets when it is closed (egress-connection.h).
    CURRENT,
  };
  // Resolves the host once unless it is an address, checks every address against the cluster's own, the built-in
  // classes and `rule`, and connects to the first checked one that answers, all before `deadline`. Waits for the first
  // refresh of the cluster's addresses. Policy and network failures are results, not exceptions. `tenant`: whose lookups
  // this one counts with (LookupPlaces).
  kj::Promise<Opened> open(Authority destination, uint16_t port, Rule rule, kj::TimePoint deadline,
      View view = View::BACKGROUND, std::string tenant = "");

  // Whether an open raw connection to `address` would be refused now, by what the last refresh knew: the refusal's name, or
  // "". A name that does not resolve now closes no open connection.
  std::string refusedNow(const Address& address, uint16_t port, const Rule& rule) const {
    return refusedNow({address}, port, rule, View::CURRENT);
  }

  // Refreshes the cluster's addresses, resolving their names, or waits for the refresh that is running.
  kj::Promise<void> refreshCluster();
  // Called when a name of the cluster stops resolving, with the problem and the ports that raw connections do not get
  // meanwhile ("" for none, "all" with the `source` of the name), and when it resolves again, with the name alone.
  using NameReport = std::function<void(const std::string& name, const std::string& problem, const std::string& ports,
      const std::string& source)>;
  void reportNames(NameReport report) { nameReport = std::move(report); }
  // After the first refresh: lets the waiting connections go on. True the first time.
  bool markReady();

  const Cluster& clusterAddresses() const { return cluster; }
  // The ports of the nodes' daemons that are not the default ones, "8080,8081".
  std::string otherNodePorts() const;
  // Whether egress.clusterAddresses holds a public address, as far as its names have resolved.
  bool publicAddressConfigured() const;
  std::string clusterJson() const;
  std::string dnsJson() const;

private:
  kj::Promise<std::vector<Address>> resolve(const std::string& host, const std::string& tenant);
  std::string endpointsSignature();
  void refreshIfChanged();
  bool startRefresh();
  kj::Promise<void> refreshOnce();
  kj::Promise<bool> refreshed(kj::TimePoint deadline);
  std::string refusedNow(const std::vector<Address>& addresses, uint16_t port, const Rule& rule, View view) const;
  // Puts a refusal into `result`, or leaves its reason empty.
  kj::Promise<void> judge(Opened& result, const Authority& destination, uint16_t port, const std::vector<Address>& addresses,
      const Rule& rule, kj::TimePoint deadline, View view);

  const uint32_t dnsCacheMs;
  kj::Network& network;
  kj::Timer& timer;
  std::function<std::vector<std::string>()> clusterEndpoints;
  std::shared_ptr<InvocationSocketBudget> sockets;
  Lookup lookup;
  // The cluster's names have places of their own, where each name counts as a tenant does.
  const std::shared_ptr<LookupPlaces> tenantPlaces, clusterPlaces;
  uint64_t backgroundRefreshes = 0, failedRefreshes = 0;
  Cluster staticCluster, cluster;
  std::string refreshedSignature;
  kj::Maybe<kj::ForkedPromise<void>> refreshing;
  bool refreshSettled = false;
  std::vector<ClusterEntry> configuredNames;
  std::map<std::string, std::vector<Address>> clusterNames;
  std::set<std::string> currentNames;  // of the last refresh, resolved or not
  std::set<std::string> unresolvedNames;
  std::map<std::string, std::string> closingNames;  // close every destination to raw connections, with who names them
  std::set<uint16_t> hidingPorts;      // where an address could be the one of an unresolved name
  std::set<uint16_t> nodePorts;        // of the nodes' daemons: the default ones, this node's listeners' and the members'
  std::set<uint16_t> peerPorts;        // those of them where the nodes listen for each other
  NameReport nameReport = [](const auto&, const auto&, const auto&, const auto&) {};
  uint64_t clusterRefreshes = 0, clusterRefreshedAtUnixMs = 0;
  std::string clusterLastError;
  kj::ForkedPromise<void> readyPromise = nullptr;
  kj::Own<kj::PromiseFulfiller<void>> readyFulfiller;
  std::map<std::string, std::pair<std::vector<Address>, double>> dnsCache;
  uint64_t dnsLookups = 0, dnsHits = 0, dnsFailures = 0;
};

}  // namespace egress
}  // namespace coworkerd
