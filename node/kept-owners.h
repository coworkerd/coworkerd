#pragma once

#include "membership.h"

#include <cstdint>
#include <list>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace coworkerd {

// The owners that took this node's requests, one for each shard (docs/cluster-state.md §12). A request to a shard of
// another node goes to the owner kept here and asks the store nothing. The owner decides: it runs the request only while
// it holds the shard, and a refusal comes before anything ran. On CONTROL only.
//
// An owner stays until it says that it does not hold the shard or cannot be reached, until this node's member table no
// longer lists it as active under the same epoch, until this node takes the shard itself or its own registration ends.
// No time limit ends it.
class KeptOwners {
public:
  using Key = std::pair<std::string, uint32_t>;
  struct Owner {
    std::string nodeId;
    uint64_t nodeEpoch = 0;
    uint64_t term = 0;
    bool operator==(const Owner&) const = default;
  };

  explicit KeptOwners(size_t limit = 65536): limit(limit) {}

  // The owner took a request. An answer that comes late replaces nothing newer: terms of a shard only grow. A node that
  // was asked to take the shard (term 0) is no owner yet. It can accept the request while it still looks in the store,
  // and refuse in its answer when another node was first.
  void accepted(const Key& key, Owner owner) {
    if (!owner.term) return;
    if (auto it = owners.find(key); it != owners.end()) {
      if (it->second.owner.term > owner.term) return;
      it->second.owner = std::move(owner);
      touch(it->second);
      return;
    }
    if (!limit) return;
    if (owners.size() >= limit) erase(owners.find(order.front()));
    owners.emplace(key, Entry{std::move(owner), order.insert(order.end(), key)});
  }

  // It refused before the request ran, or could not be reached. These say nothing about the shard: the owner is full,
  // rebuilds the object or changes its code, the code does not load, the store does not answer it, or the caller's own
  // time is over. Any other refusal can come from a node that has lost the shard.
  static bool stillHolds(std::string_view code) {
    return code == "OVERLOADED" || code == "PROCESS_UNAVAILABLE" || code == "PROCESS_MEMORY_PRESSURE" ||
        code == "DO_RECOVERING" || code == "DO_CODE_UPDATED" || code == "DO_VERSION_DRAINING" ||
        code == "LOAD_FAILED" || code == "STORAGE_UNAVAILABLE" || code == "LEASE_EXPIRED" || code == "RESULT_UNCERTAIN";
  }
  void refused(const Key& key, const Owner& owner, std::string_view code) {
    auto it = owners.find(key);
    if (it != owners.end() && it->second.owner == owner && !stillHolds(code)) erase(it);
  }

  // The member that `find` returned gives the address.
  struct Found {
    Owner owner;
    std::string address;
  };
  std::optional<Found> find(const Key& key, const MemberTable& table) {
    auto it = owners.find(key);
    if (it == owners.end()) {
      ++missed;
      return std::nullopt;
    }
    auto& owner = it->second.owner;
    auto member = table.members.find(owner.nodeId);
    if (member == table.members.end() || member->second.epoch != std::to_string(owner.nodeEpoch) ||
        member->second.state != "active" || member->second.address.empty() || !member->second.durableProcesses) {
      erase(it);
      ++missed;
      return std::nullopt;
    }
    ++used;
    touch(it->second);
    return Found{owner, member->second.address};
  }

  void drop(const Key& key) {
    if (auto it = owners.find(key); it != owners.end()) erase(it);
  }
  void clear() {
    owners.clear();
    order.clear();
  }

  size_t size() const { return owners.size(); }
  uint64_t hits() const { return used; }
  uint64_t misses() const { return missed; }

private:
  struct Entry {
    Owner owner;
    std::list<Key>::iterator position;  // least recently used first
  };
  size_t limit;
  std::list<Key> order;
  std::map<Key, Entry> owners;
  uint64_t used = 0, missed = 0;

  void touch(Entry& entry) { order.splice(order.end(), order, entry.position); }
  void erase(std::map<Key, Entry>::iterator it) {
    order.erase(it->second.position);
    owners.erase(it);
  }
};

}  // namespace coworkerd
