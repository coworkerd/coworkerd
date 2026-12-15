#pragma once

#include "../membership.h"
#include "state/bucket-marker.h"

#include <charconv>
#include <map>
#include <memory>
#include <optional>

namespace coworkerd::data {

// The port coalesces member tables when the log loop is busy. Keep one
// lifetime per continuous registration on CONTROL. Even an omission and
// return between deliveries must invalidate a dial or a queued ACK.
// Only CONTROL owns these records. Other threads check expired() and
// never take a strong reference, including while an RPC is in flight.
class PeerRegistrations {
  struct Registration {
    std::string epoch, instance, address;
    uint32_t generation;

    bool matches(const coworkerd::Member& member) const {
      return epoch == member.epoch && instance == member.instance &&
          address == member.address && generation == member.interNodeGeneration;
    }
  };
  using Token = std::weak_ptr<const Registration>;
public:
  PeerRegistrations() = default;
  KJ_DISALLOW_COPY_AND_MOVE(PeerRegistrations);

  struct Pair {
    Token local, remote;
    bool current() const { return !local.expired() && !remote.expired(); }
  };

  struct View {
    std::map<std::string, Token> tokens;
    Pair pair(const std::string& local, const std::string& remote) const {
      auto a = tokens.find(local), b = tokens.find(remote);
      if (a == tokens.end() || b == tokens.end()) return {};
      return {a->second, b->second};
    }
  };

  Pair pair(const std::string& local, const std::string& remote) const {
    auto a = registrations.find(local), b = registrations.find(remote);
    if (a == registrations.end() || b == registrations.end()) return {};
    return {a->second, b->second};
  }

  std::optional<state::NodeRegistration> key(const std::string& id) const {
    auto it = registrations.find(id);
    if (it == registrations.end()) return std::nullopt;
    auto& row = *it->second;
    auto begin = row.epoch.data();
    auto end = begin + row.epoch.size();
    uint64_t epoch = 0;
    auto parsed = std::from_chars(begin, end, epoch);
    if (parsed.ec != std::errc{} || parsed.ptr != end || !epoch || row.epoch.front() == '0') return std::nullopt;
    return state::NodeRegistration{id, row.instance, epoch};
  }

  // Check on CONTROL before handing out a lifetime. The receiver only
  // observes expiry after this point and never refreshes the pair in place.
  bool matches(const std::string& id, uint64_t epoch, const std::string& instance, uint32_t generation) const {
    auto it = registrations.find(id);
    return it != registrations.end() && epoch && it->second->epoch == std::to_string(epoch) &&
        it->second->instance == instance && it->second->generation == generation;
  }

  View update(const MemberTable& table) {
    View next;
    for (auto& [id, entry]: table.members) {
      if (id != entry.id || !entry.durableProcesses || entry.epoch.empty() ||
          entry.instance.empty() || entry.address.empty()) continue;
      auto& slot = registrations[id];
      if (!slot || !slot->matches(entry)) {
        slot = std::make_shared<const Registration>(Registration{
            entry.epoch, entry.instance, entry.address, entry.interNodeGeneration});
      }
      next.tokens.emplace(id, slot);
    }
    std::erase_if(registrations, [&](const auto& item) { return !next.tokens.contains(item.first); });
    return next;
  }

private:
  std::map<std::string, std::shared_ptr<const Registration>> registrations;
};

struct PeerTable {
  MemberTable members;
  PeerRegistrations::View registrations;
};

}  // namespace coworkerd::data
