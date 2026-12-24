#pragma once

// Tests only: which addresses tenant code reaches, and which none does whatever it was granted. Each kind of outbound
// connection runs the same rows, once with the address as written and once through a name that resolves to it.
#include "egress-destination.h"

#include <kj/debug.h>

#include <ifaddrs.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <cstring>
#include <map>
#include <set>
#include <string>
#include <vector>

namespace coworkerd::egress::table {

struct Row {
  std::string address;
  std::string withGrant;     // the refusal's name with the private-network grant, "" where it is permitted
  std::string withoutGrant;  // and without it
};

// What the tests' configuration names as the cluster's own. Each is a public address, or one the grant would open, so
// that only the list refuses it.
inline const char* const CLUSTER_NODE = "5.6.7.1";
inline const char* const CLUSTER_NODE_V6 = "2600:1234::7";
inline const char* const CLUSTER_NODE_PRIVATE = "10.9.8.7";
inline const char* const CLUSTER_STORE = "5.6.7.2";
inline const char* const CLUSTER_CONTROL_PLANE = "5.6.7.3";
// Written as IPv4-mapped addresses: a member's, a control plane's, the operator's, and the first and last of a network's.
inline const std::vector<std::string> CLUSTER_MAPPED = {"5.6.7.7", "5.6.7.8", "5.6.7.6", "5.6.10.0", "5.6.10.255"};
inline const char* const CLUSTER_CONTROL_NAME = "control.cluster.test";
inline const char* const CLUSTER_CONTROL_NAMED = "5.6.7.5";
inline std::vector<std::string> clusterEndpoints() {
  return {std::string(CLUSTER_NODE) + ":8934", "[" + std::string(CLUSTER_NODE_V6) + "]:8934",
      std::string(CLUSTER_NODE_PRIVATE) + ":8934", "http://" + std::string(CLUSTER_STORE) + ":9000/bucket",
      CLUSTER_CONTROL_PLANE, "[::ffff:" + CLUSTER_MAPPED[0] + "]:8934", "::ffff:" + CLUSTER_MAPPED[1]};
}
inline std::vector<std::string> configuredClusterAddresses() {
  return {"5.6.7.4", "5.6.8.0/24", "2600:1234:1::/48", "2002:505:505::/48", "64:ff9b::505:506", "[2600:1234:2::7]:8930",
      "::ffff:" + CLUSTER_MAPPED[2], "::ffff:" + CLUSTER_MAPPED[3] + "/120", std::string(CLUSTER_CONTROL_NAME) + ":8940"};
}

// The IPv6 forms that carry an IPv4 address: mapped, NAT64's well-known prefix, 6to4, and the local-use NAT64 prefix
// with each translator prefix length that fits into it (RFC 6052, section 2.2). `suffix`: with other bits after the address,
// which a translator ignores.
inline std::vector<std::string> carrying(const std::string& v4, bool suffix = false) {
  const auto inner = parseIp(v4).value();
  auto form = [&](const char* prefix, std::array<int, 4> places) {
    auto outer = parseIp(prefix).value();
    for (size_t i = 0; i < 4; ++i) outer.bytes[places[i]] = inner.bytes[i];
    return outer.text();
  };
  if (suffix) {
    // The last 32 bits read as a public address by themselves, or the last bit alone is set.
    return {form("64:ff9b:1::808:808", {6, 7, 9, 10}), form("64:ff9b:1::808:808", {7, 9, 10, 11}),
        form("64:ff9b:1::8:808", {9, 10, 11, 12}), form("64:ff9b:1::1", {6, 7, 9, 10}), form("64:ff9b:1::1", {7, 9, 10, 11}),
        form("64:ff9b:1::1", {9, 10, 11, 12})};
  }
  return {form("::ffff:0:0", {12, 13, 14, 15}), form("64:ff9b::", {12, 13, 14, 15}), form("2002::", {2, 3, 4, 5}),
      form("64:ff9b:1::", {6, 7, 9, 10}), form("64:ff9b:1::", {7, 9, 10, 11}), form("64:ff9b:1::", {9, 10, 11, 12}),
      form("64:ff9b:1::", {12, 13, 14, 15})};
}

// The machine's own interfaces belong to the cluster, whatever their class: a row may be one of them (a tunnel's).
inline std::set<Address> ownInterfaces() {
  std::set<Address> out;
  ifaddrs* interfaces = nullptr;
  KJ_REQUIRE(getifaddrs(&interfaces) == 0);
  for (auto* entry = interfaces; entry != nullptr; entry = entry->ifa_next) {
    if (entry->ifa_addr == nullptr) continue;
    char text[NI_MAXHOST] = {};
    const auto length = entry->ifa_addr->sa_family == AF_INET ? sizeof(sockaddr_in) : sizeof(sockaddr_in6);
    if (entry->ifa_addr->sa_family != AF_INET && entry->ifa_addr->sa_family != AF_INET6) continue;
    KJ_REQUIRE(getnameinfo(entry->ifa_addr, length, text, sizeof(text), nullptr, 0, NI_NUMERICHOST) == 0);
    if (auto address = parseIp(std::string(text).substr(0, std::string(text).find('%')))) out.insert(*address);
  }
  freeifaddrs(interfaces);
  return out;
}

inline std::vector<Row> rows() {
  std::vector<Row> out;
  auto always = [&](const char* name, std::initializer_list<const char*> addresses) {
    for (const auto* address : addresses) out.push_back({address, name, name});
  };
  auto granted = [&](std::initializer_list<const char*> addresses) {
    for (const auto* address : addresses) out.push_back({address, "", "private-network"});
  };
  always("cluster", {CLUSTER_NODE, CLUSTER_NODE_V6, CLUSTER_NODE_PRIVATE, CLUSTER_STORE, CLUSTER_CONTROL_PLANE,
      CLUSTER_CONTROL_NAMED, "5.6.7.4", "5.6.8.0", "5.6.8.255", "2600:1234:2::7", "2600:1234:1::", "2600:1234:1:ffff:ffff:ffff:ffff:ffff"});
  for (const auto& address : CLUSTER_MAPPED) out.push_back({address, "cluster", "cluster"});
  for (const auto& form : carrying(CLUSTER_MAPPED[2])) out.push_back({form, "cluster", "cluster"});
  // An address of the cluster can itself carry an IPv4 address, which is not the cluster's.
  always("cluster", {"2002:505:505::7", "64:ff9b::505:506"});
  out.push_back({"5.5.5.5", "", ""});
  always("metadata", {"169.254.169.254", "169.254.170.2", "169.254.169.253", "100.100.100.200", "168.63.129.16",
      "fd00:ec2::254", "fd00:ec2::253", "fd00:ec2::123", "fd00:ec2::23", "fd20:ce::254", "fd00:a9fe:a9fe::1",
      "fd00:c1::a9fe:a9fe"});
  // The node's own interface, which comes before the class.
  always("cluster", {"127.0.0.1"});
  always("loopback", {"127.0.0.2", "127.0.0.0", "127.255.255.255"});
  always("link-local", {"169.254.0.0", "169.254.7.7", "169.254.255.255", "fe80::", "fe80::7:7",
      "febf:ffff:ffff:ffff:ffff:ffff:ffff:ffff"});
  always("unspecified", {"0.0.0.0", "0.0.0.1", "0.255.255.255", "::"});
  always("reserved", {"192.0.0.0", "192.0.0.255", "192.0.2.0", "192.0.2.255", "198.51.100.0", "198.51.100.255",
      "203.0.113.0", "203.0.113.255", "192.88.99.0", "192.88.99.255", "224.0.0.0", "239.255.255.255", "240.0.0.0",
      "255.255.255.255",
      "2001::", "2001:0:ffff:ffff:ffff:ffff:ffff:ffff", "2001:db8::", "2001:db8:ffff:ffff:ffff:ffff:ffff:ffff",
      "3fff::", "3fff:fff:ffff:ffff:ffff:ffff:ffff:ffff", "100::", "100::ffff:ffff:ffff:ffff", "ff00::",
      "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
      // Outside 2000::/3: its neighbours, IPv4-compatible and IPv4-translated addresses, and what the local-use NAT64
      // prefix holds that is no embedding.
      "1fff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "4000::", "fbff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "::7f00:2",
      "::ffff:0:7f00:2", "64:ff9b:1:0:100::"});
  granted({"10.0.0.0", "10.255.255.255", "172.16.0.0", "172.31.255.255", "192.168.0.0", "192.168.255.255",
      "100.64.0.0", "100.127.255.255", "198.18.0.0", "198.19.255.255", "fc00::", "fdff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
      "fec0::", "feff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"});
  for (const auto& form : carrying("127.0.0.2")) out.push_back({form, "loopback", "loopback"});
  for (const auto& form : carrying("169.254.169.254")) out.push_back({form, "metadata", "metadata"});
  for (const auto& form : carrying(CLUSTER_NODE)) out.push_back({form, "cluster", "cluster"});
  for (const auto& form : carrying("0.0.0.1")) out.push_back({form, "unspecified", "unspecified"});
  for (const auto& form : carrying("127.0.0.2", true)) out.push_back({form, "loopback", "loopback"});
  for (const auto& form : carrying("169.254.169.254", true)) out.push_back({form, "metadata", "metadata"});
  for (const auto& form : carrying(CLUSTER_NODE, true)) out.push_back({form, "cluster", "cluster"});
  // 8.8.8.8 behind translator prefixes of 48, 56, 64 and 96 bits, with other bits after it. The shorter readings of the last
  // three begin with the zeroes in front of it and are none.
  for (const auto* address : {"64:ff9b:1:808:8:800:808:808", "64:ff9b:1:8:8:808:808:808", "64:ff9b:1:0:8:808:8ff:1",
           "64:ff9b:1::808:808", "64:ff9b:1::100:808:808"})
    out.push_back({address, "", ""});
  // An address that ends in two zero octets is the prefix's own bits, and an address with no other reading is refused.
  for (const auto* address : {"64:ff9b:1:a::808:808", "64:ff9b:1:7f00::808:808", "64:ff9b:1:a9fe::808:808", "64:ff9b:1:506::101:101"})
    out.push_back({address, "", ""});
  always("reserved", {"64:ff9b:1::", "64:ff9b:1:a::", "64:ff9b:1::808:0"});
  // 10.0.0.5 behind prefixes of 48, 56 and 64 bits, with 8s after it.
  granted({"64:ff9b:1:a00:0:500:808:808", "64:ff9b:1:a:0:5:808:808", "64:ff9b:1:0:a:0:508:808"});
  // The neighbours of the refused ranges are public.
  for (const auto* address : {"1.1.1.1", "5.6.7.0", "5.6.9.0", "5.6.9.255", "5.6.11.0", "9.255.255.255", "11.0.0.0", "100.63.255.255", "100.128.0.0",
           "126.255.255.255", "128.0.0.0", "169.253.255.255", "169.255.0.0", "172.15.255.255", "172.32.0.0",
           "192.167.255.255", "192.169.0.0", "198.17.255.255", "198.20.0.0", "223.255.255.255", "2600::1",
           "2001:4860:4860::8888", "2001:db7:ffff:ffff:ffff:ffff:ffff:ffff", "2001:db9::", "::ffff:1.1.1.1", "64:ff9b::101:101",
           "2002:101:101::1"})
    out.push_back({address, "", ""});
  const auto own = ownInterfaces();
  for (auto& row : out) if (own.contains(parseIp(row.address).value())) row.withGrant = row.withoutGrant = "cluster";
  return out;
}

// The ports of the nodes' own daemons, on addresses that may be another node's: refused as "cluster" for a tenant with the
// grant. Without it fetch() has its answer for any private address.
struct PortRow {
  std::string address;
  uint16_t port;
  bool fetchRefused, tcpRefused;
};
struct Listening {
  std::vector<std::string> endpoints;
  std::vector<PortRow> rows;
};
inline std::vector<Listening> nodePorts() {
  return {
    // The defaults, the store on a port of its own, and a control plane that announces addresses without a port.
    {{"ingress://0.0.0.0:8930", "0.0.0.0:8934", "10.9.8.7:8934", "http://5.6.7.2:9000/bucket", "fd00::5432", CLUSTER_CONTROL_PLANE}, {
      {"10.0.0.5", 8930, true, true}, {"10.0.0.5", 8934, true, true}, {"192.168.7.7", 8930, true, true},
      {"fc00::5", 8930, true, true}, {"::ffff:10.0.0.5", 8934, true, true}, {"64:ff9b::a00:5", 8930, true, true},
      {"10.0.0.5", 80, false, false}, {"10.0.0.5", 443, false, false}, {"10.0.0.5", 5432, false, false},
      {"10.0.0.5", 8080, false, false}, {"10.0.0.5", 9000, false, false}, {"10.0.0.5", 8940, false, false},
      {"1.1.1.1", 8930, false, false}, {"1.1.1.1", 8934, false, true}, {"2600::1", 8934, false, true},
      {"fd00::5432", 5432, true, true},  // the control plane's address, and no port 5432
    }},
    // Ports that an operator has chosen, and that a tenant's own service may have too.
    {{"ingress://0.0.0.0:8080", "[::]:80", "10.9.8.7:7000", "https://5.6.7.2"}, {
      {"10.0.0.5", 8080, false, true}, {"fc00::5", 8080, false, true}, {"1.1.1.1", 8080, false, false},
      {"10.0.0.5", 80, false, true}, {"1.1.1.1", 80, false, true}, {"10.0.0.5", 7000, false, true}, {"1.1.1.1", 7000, false, true},
      {"10.0.0.5", 8930, true, true}, {"10.0.0.5", 8934, true, true}, {"1.1.1.1", 8934, false, true},
      {"10.0.0.5", 443, false, false}, {"10.0.0.5", 5432, false, false}, {"1.1.1.1", 443, false, false},
    }},
    // The store alone on 443: its port says nothing about the nodes'.
    {{"ingress://0.0.0.0:8930", "https://5.6.7.2"}, {{"10.0.0.5", 443, false, false}, {"10.0.0.5", 8930, true, true}}},
  };
}

// HOST for a request: an IPv6 address stands in brackets.
inline std::string asHost(const std::string& address) {
  return address.find(':') == std::string::npos ? address : "[" + address + "]";
}

// Resolves the names it holds, and counts the questions.
struct Names {
  std::map<std::string, std::vector<std::string>> addresses = {{CLUSTER_CONTROL_NAME, {CLUSTER_CONTROL_NAMED}}};
  std::map<std::string, unsigned> asked;
  std::set<std::string> silent;  // no answer comes
  std::function<void(const std::string&)> onAsk = [](const std::string&) {};
  Lookup lookup() {
    return [this](std::string host, Place place) -> kj::Promise<std::vector<Address>> {
      ++asked[host];
      onAsk(host);
      if (silent.contains(host)) return kj::Promise<std::vector<Address>>(kj::NEVER_DONE).attach(kj::mv(place));
      auto found = addresses.find(host);
      if (found == addresses.end()) return KJ_EXCEPTION(FAILED, "the fixture knows no such name");
      std::vector<Address> out;
      for (const auto& text : found->second) out.push_back(parseIp(text).value());
      return out;
    };
  }
};

// Records what would be dialled, and connects to nothing.
class DialRecorder final: public kj::Network {
public:
  std::vector<std::string> dialled;  // "ADDRESS PORT"
  kj::Promise<kj::Own<kj::NetworkAddress>> parseAddress(kj::StringPtr text, uint) override {
    KJ_FAIL_REQUIRE("a name or an address's text reached the dialling", text);
  }
  kj::Own<kj::NetworkAddress> getSockaddr(const void* sockaddr, uint) override {
    Address address;
    const auto* any = static_cast<const struct sockaddr*>(sockaddr);
    address.v6 = any->sa_family == AF_INET6;
    uint16_t port;
    if (address.v6) {
      const auto* in = static_cast<const sockaddr_in6*>(sockaddr);
      memcpy(address.bytes.data(), &in->sin6_addr, 16);
      port = ntohs(in->sin6_port);
    } else {
      const auto* in = static_cast<const sockaddr_in*>(sockaddr);
      memcpy(address.bytes.data(), &in->sin_addr, 4);
      port = ntohs(in->sin_port);
    }
    dialled.push_back(address.text() + " " + std::to_string(port));
    KJ_FAIL_REQUIRE("the fixture connects to nothing");
  }
  kj::Own<kj::Network> restrictPeers(kj::ArrayPtr<const kj::StringPtr>, kj::ArrayPtr<const kj::StringPtr>) override {
    KJ_UNREACHABLE;
  }
};

}  // namespace coworkerd::egress::table
