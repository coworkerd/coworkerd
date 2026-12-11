#pragma once

#include "peer-capabilities.h"

#include <kj/debug.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace coworkerd {

// Immutable member record projected from MembershipView for cross-loop readers
// (peer session pools, durability loops, and recovery readers). Fields can be
// added here so all non-control loops share one published member table.
struct PublishedMember {
  std::string id;
  std::string address;
  std::string epoch;
  std::string state = "active";
  uint64_t startedAtUnixMs = 0;
  uint32_t durableProcesses = 1;
  std::string instance;
  PeerCapabilities peerCapabilities = 0;

  std::string memberIdentity() const { return address + "#" + epoch; }
  friend bool operator==(const PublishedMember&, const PublishedMember&) = default;
};

struct MemberDirectoryView {
  std::string selfEpoch;
  std::set<std::string> heldEpochs;
  std::map<std::string, PublishedMember> members;
  std::map<std::string, PublishedMember> recoveryMembers;
  bool recoveryHistoryIncomplete = false;

  const PublishedMember* member(const std::string& id) const {
    auto found = members.find(id);
    return found == members.end() ? nullptr : &found->second;
  }

  const PublishedMember* recoveryMember(const std::string& id) const {
    auto found = recoveryMembers.find(id);
    return found == recoveryMembers.end() ? nullptr : &found->second;
  }

  bool holdsEpoch(const std::string& epoch) const {
    return !epoch.empty() && heldEpochs.contains(epoch);
  }

  template <typename MemberT>
  static PublishedMember project(const MemberT& source) {
    return PublishedMember{
        source.id,
        source.address,
        source.epoch,
        source.state,
        source.startedAtUnixMs,
        source.durableProcesses,
        source.instance,
        source.peerCapabilities,
    };
  }

  template <typename MembershipViewT>
  static MemberDirectoryView fromMembership(const MembershipViewT& view) {
    MemberDirectoryView out;
    out.selfEpoch = view.epoch;
    out.heldEpochs = view.heldEpochs;
    for (const auto& [id, member] : view.members) out.members.emplace(id, project(member));
    for (const auto& [id, member] : view.recoveryMembers) out.recoveryMembers.emplace(id, project(member));
    out.recoveryHistoryIncomplete = view.recoveryHistoryIncomplete;
    return out;
  }

  friend bool operator==(const MemberDirectoryView&, const MemberDirectoryView&) = default;
};

// One control-loop writer publishes immutable member snapshots. Each reader
// belongs to a single loop and refreshes lock-free when the revision advances.
// Loops can also register lightweight wake callbacks to fence idle sessions as
// soon as a peer changes incarnation or leaves membership.
class MemberDirectoryPublication {
public:
  class Reader {
  public:
    explicit Reader(const MemberDirectoryPublication& publication): publication(publication) {}
    KJ_DISALLOW_COPY_AND_MOVE(Reader);

    const MemberDirectoryView* get() {
      if (seen != publication.revision.load(std::memory_order_acquire)) {
        std::shared_ptr<const MemberDirectoryView> refreshed;
        {
          std::lock_guard lock(publication.mutex);
          refreshed = publication.current;
          seen = publication.revision.load(std::memory_order_relaxed);
        }
        cached = std::move(refreshed);
      }
      return cached.get();
    }

    uint64_t revision() const { return seen; }

  private:
    const MemberDirectoryPublication& publication;
    std::shared_ptr<const MemberDirectoryView> cached;
    uint64_t seen = 0;
  };

  void publish(MemberDirectoryView view) {
    std::vector<std::function<void()>> wakes;
    {
      std::lock_guard lock(mutex);
      if (current && *current == view) return;
      auto next = std::make_shared<const MemberDirectoryView>(std::move(view));
      const auto previous = revision.load(std::memory_order_relaxed);
      KJ_REQUIRE(previous != UINT64_MAX, "member directory publication revision exhausted");
      current.swap(next);
      revision.store(previous + 1, std::memory_order_release);
      wakes.reserve(observers.size());
      for (const auto& [id, wake] : observers) wakes.push_back(wake);
    }
    for (const auto& wake : wakes) wake();
  }

  template <typename MembershipViewT>
  void publishView(const MembershipViewT& view) {
    publish(MemberDirectoryView::fromMembership(view));
  }

  std::shared_ptr<const MemberDirectoryView> snapshot() const {
    std::lock_guard lock(mutex);
    return current;
  }

  uint64_t currentRevision() const { return revision.load(std::memory_order_acquire); }

  uint64_t addObserver(std::function<void()> wake) const {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(nextObserverId != UINT64_MAX, "member directory observer id exhausted");
    const auto id = ++nextObserverId;
    observers.emplace(id, std::move(wake));
    return id;
  }

  void removeObserver(uint64_t id) const {
    std::lock_guard lock(mutex);
    observers.erase(id);
  }

private:
  mutable std::mutex mutex;
  std::shared_ptr<const MemberDirectoryView> current;
  std::atomic<uint64_t> revision{0};
  mutable uint64_t nextObserverId = 0;
  mutable std::map<uint64_t, std::function<void()>> observers;
};

}  // namespace coworkerd
