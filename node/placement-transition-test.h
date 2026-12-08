#pragma once
#include "placement-contract.h"
#include <array>
#include <kj/debug.h>
#include <map>

namespace coworkerd {
// Replays the policy inputs of the old placement scenarios. A synthetic peer reply
// lets the table vary transport outcomes without claiming to cover the transport.
inline void placementTransitions() {
  enum class Reply { Good, Capacity, Offline, Expired, Uncertain, Package, FatalLoad };
  using enum Reply;
  struct Row {
    const char* name;
    std::array<Reply, 3> reply; // Home s1, ingress/parent s2, other s3
    const char* tried;
    const char* result;
    uint8_t hops = 8;
    bool root = true;
    bool hotLocal = false;
    bool chooseHome = false;
    const char* avoided = "";
    const char* absent = "";
    bool selfExpired = false;
  };
  constexpr Row rows[] = {
    {"cold placement with three members", {Good,Good,Good}, "1", "s1"},
    {"placement after Home removal", {Good,Good,Good}, "3", "s3", 8,true,false,false,"","1"},
    {"placement after Home rejoins", {Good,Good,Good}, "1", "s1"},
    {"cold binding uses Home", {Good,Good,Good}, "1", "s1", 8,false},
    {"hot binding stays local", {Good,Good,Good}, "2", "s2", 8,false,true},
    {"binding falls back when Home is offline", {Offline,Good,Good}, "12", "s2", 8,false},
    {"subsequent binding call avoids offline Home", {Offline,Good,Good}, "2", "s2", 8,false,false,false,"1"},
    {"binding falls back when Home refuses resources", {Capacity,Good,Good}, "12", "s2", 8,false},
    {"binding still avoids Home after recovery", {Good,Good,Good}, "2", "s2", 8,false,true,false,"1"},
    {"binding returns to Home after avoidance expires", {Good,Good,Good}, "1", "s1", 8,false},
    {"binding stops after an uncertain result", {Uncertain,Good,Good}, "1", "RESULT_UNCERTAIN", 8,false},
    {"all candidates reject the binding", {Capacity,Capacity,Capacity}, "123", "PLACEMENT_EXHAUSTED", 8,false},
    {"binding stops after two failed hops", {Capacity,Capacity,Capacity}, "12", "PLACEMENT_EXHAUSTED/hops", 2,false},
    {"binding falls back when snapshot Home is stale", {Offline,Good,Good}, "12", "s2", 8,false},
    {"binding skips the ineligible peer", {Good,Good,Good}, "3", "s3", 8,false,false,false,"","1"},
    {"binding retries after confirmed pre-dispatch failure", {Offline,Good,Good}, "12", "s2", 8,false},
    {"binding stops when dispatch is uncertain", {Uncertain,Good,Good}, "1", "RESULT_UNCERTAIN", 8,false},
    {"binding tries candidates in order when all are avoided", {Offline,Good,Good}, "12", "s2", 8,false,false,false,"123"},
    {"binding starts with local while refused Home is avoided", {Capacity,Good,Good}, "2", "s2", 8,false,false,false,"1"},
    {"cold binding keeps Home affinity", {Good,Good,Good}, "1", "s1", 8,false},
    {"binding falls back when Home refuses resources", {Capacity,Good,Good}, "12", "s2", 8,false},
    {"cold ingress uses Home", {Good,Good,Good}, "1", "s1"},
    {"hot ingress stays local", {Good,Good,Good}, "2", "s2", 8,true,true},
    {"Home policy overrides hot local ingress", {Good,Good,Good}, "1", "s1", 8,true,true,true},
    {"Home policy falls back to ingress when Home refuses resources", {Capacity,Good,Good}, "12", "s2", 8,true,true,true},
    {"root falls back when Home refuses for memory", {Capacity,Good,Good}, "12", "s2"},
    {"root falls back after a failed connection", {Offline,Good,Good}, "12", "s2"},
    {"nested call falls back from a resource-refused Home", {Capacity,Good,Good}, "12", "s2", 8,false},
    {"nested call falls back when Home refuses for descriptors", {Capacity,Good,Good}, "12", "s2", 8,false},
    {"nested call falls back after a failed connection", {Offline,Good,Good}, "12", "s2", 8,false},
    {"third candidate runs after Home and ingress refuse", {Capacity,Capacity,Good}, "123", "s3"},
    {"all candidates refuse or are offline", {Capacity,Capacity,Offline}, "123", "PLACEMENT_EXHAUSTED"},
    {"hop budget runs out before the third candidate", {Capacity,Capacity,Good}, "12", "PLACEMENT_EXHAUSTED/hops", 2},
    {"one hop is enough for a successful forward", {Good,Good,Good}, "1", "s1", 1},
    {"one failed hop leaves no fallback", {Capacity,Good,Good}, "1", "PLACEMENT_EXHAUSTED/hops", 1},
    {"forward succeeds on the first of two hops", {Good,Good,Good}, "1", "s1", 2},
    {"two hops allow a fallback after refusal", {Capacity,Good,Good}, "12", "s2", 2},
    {"expired lease stops retry", {Expired,Good,Good}, "1", "LEASE_EXPIRED"},
    {"missing exact package allows fallback", {Package,Good,Good}, "12", "s2"},
    {"uncertain root result stops retry", {Uncertain,Good,Good}, "1", "RESULT_UNCERTAIN"},
    {"ingress race with confirmed pre-dispatch failure allows retry", {Offline,Good,Good}, "12", "s2"},
    {"root traffic tries another node after a resource refusal", {Capacity,Good,Good}, "12", "s2"},
    {"cold copy uses stable Home", {Good,Good,Good}, "1", "s1"},
    {"stale ingress loses hot-local priority", {Good,Good,Good}, "1", "s1", 8,true,true,false,"","",true},
    {"all nodes return proven resource refusal", {Capacity,Capacity,Capacity}, "123", "PLACEMENT_EXHAUSTED", 8,false,false,false,"","",false},
  };
  static_assert(std::size(rows) == 45);
  struct Member { std::string state; };
  for (const auto& row : rows) {
    std::map<std::string, Member> members;
    for (char n : std::string_view("123")) if (std::string_view(row.absent).find(n) == std::string_view::npos)
      members.emplace(std::string("s") + n, Member{"active"});
    const auto ranked = rankPlacementMembers("light-0", members, "s2", row.selfExpired);
    auto order = placementOrder(ranked, "s2", row.selfExpired, ranked.empty() ? "" : ranked.front(), members.contains("s2"));
    bool localFirst = chooseHotLocalPlacement(row.selfExpired, members.contains("s2"), [&] { return row.hotLocal; },
        [] { return true; });
    if (localFirst && !order.empty() && order.front() != "s2" && row.chooseHome) localFirst = false;
    if (localFirst) prioritizePlacementNode(order, "s2");
    orderByPlacementAvoidance(order, localFirst, [&](const auto& id) { return std::string_view(row.avoided).find(id.back()) == std::string_view::npos; });
    uint8_t hops = row.hops;
    std::string tried, result, lastRefusal;
    for (const auto& id : order) {
      if (!consumePlacementHop(hops)) break;
      tried += id.back();
      const auto reply = row.reply[id.back() - '1'];
      lastRefusal = reply == Expired ? "LEASE_EXPIRED" :
          reply == Capacity ? "OVERLOADED" : reply == Offline ? "PEER_UNAVAILABLE" :
          reply == Uncertain ? "RESULT_UNCERTAIN" : reply == Package || reply == FatalLoad ? "LOAD_FAILED" : "";
      if (lastRefusal.empty()) { result = id; break; }
      if (!placementRetryable(lastRefusal, reply == Package ? PACKAGE_UNAVAILABLE : "") || lastRefusal == "LEASE_EXPIRED") {
        result = lastRefusal; break;
      }
    }
    if (result.empty()) result = std::string_view(placementExhaustionReason(hops)) == "placement hops exhausted" ?
        "PLACEMENT_EXHAUSTED/hops" : "PLACEMENT_EXHAUSTED";
    KJ_REQUIRE(tried == row.tried && result == row.result, row.name, tried.c_str(), result.c_str(), lastRefusal.c_str(), unsigned(hops));
  }
}
} // namespace coworkerd
