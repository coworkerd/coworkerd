#pragma once

#include "bucket-terms.h"
#include "leaving.h"
#include "restart-marks.h"
#include "object-state.h"
#include "shard-state.h"

#include <map>

namespace coworkerd::data {

// A complete bucket read for one control-loop decision. The node supplies
// its latest recovery anchor and decodes restart marks on the same listing.
// A failed read must reject, even if the last good view still looks usable.
class BucketMembers {
public:
  struct Recovery {
    uint64_t untilUnixMs = 0;
    std::vector<Member> previous;
  };
  using Restart = RestartMark;
  struct Candidate {
    Member member;
    bool heartbeat;
    std::string recordKey() const {
      return heartbeat ? memberHeartbeatKey(member.nodeId, member.nodeEpoch)
                       : memberRegistrationKey(member.nodeId, member.nodeEpoch);
    }
    bool operator==(const Candidate&) const = default;
  };
  using Restarts = std::function<kj::Promise<std::vector<Restart>>(const ObjectListing&)>;

  BucketMembers(ObjectStore& store, uint64_t format, Member self,
      uint32_t ttlSeconds, uint32_t graceMs, std::function<Recovery()> recovery, Restarts restarts,
      std::string instance = {}, RetirementView retirements = {})
      : store(store), format(format), self(std::move(self)), ttlSeconds(ttlSeconds), graceMs(graceMs),
        recovery(std::move(recovery)), restarts(std::move(restarts)), instance(std::move(instance)),
        retirements(std::move(retirements)) {
    KJ_REQUIRE(bool(this->recovery) && bool(this->restarts) && ttlSeconds && this->self.nodeEpoch);
  }
  KJ_DISALLOW_COPY_AND_MOVE(BucketMembers);

  TermChecks bind(Shard shard, TermChecks checks) const {
    checks.retirements = retirements;
    checks.retired = [this](std::string id) { return retired(std::move(id)); };
    checks.members = [this, shard = std::move(shard)] { return read(shard); };
    return checks;
  }

  kj::Promise<bool> retired(std::string id) const {
    if (retirements.seen(id)) co_return true;
    auto record = co_await readRetirement(store, id, format);
    co_return retirements.observe(id, record.has_value());
  }

  kj::Promise<std::vector<Member>> read(Shard shard) const {
    // ObjectStore::list drains the pages with ListingProgress. Preserve
    // each heartbeat's own page date for the membership TTL calculation.
    auto listing = co_await store.list(MEMBERS_PREFIX);
    auto anchor = recovery();
    auto marks = co_await restarts(listing);
    auto candidates = select(listing, self, ttlSeconds, graceMs, anchor, marks);
    std::vector<Member> result;
    for (auto& candidate: candidates) {
      auto& member = candidate.member;
      if (co_await retired(member.nodeId)) continue;
      // Even a missing heartbeat after LIST is uncertainty, never a
      // reason to assume fewer members or reduce the confirmation count.
      // A protected restart can outlive its heartbeat. In that case
      // verify the original registration for the protected epoch.
      auto response = co_await store.get(candidate.recordKey());
      requireStorage(response.status == 200, "cannot verify listed member");
      auto expected = member == self ? std::string_view(instance) : std::string_view{};
      if (participates(member, response.bytes, expected)) result.push_back(member);
    }
    std::erase_if(result, [&](const Member& m) { return retirements.seen(m.nodeId); });
    requireStorage(includesOwner(result, self), "local epoch absent from shard membership");
    co_return ordered(shard, result);
  }

  static std::vector<Candidate> select(const ObjectListing& listing, const Member& self,
      uint32_t ttlSeconds, uint32_t graceMs, const Recovery& anchor, std::span<const Restart> restarts) {
    KJ_REQUIRE(listing.pages && listing.dateUnixMs, "missing membership clock");
    auto nodes = readMemberListing(listing);
    std::map<std::string, uint64_t> epochs;
    for (auto& [id, node]: nodes) {
      for (auto& [epoch, entry]: node.epochs) {
        if (entry.heartbeat) {
          KJ_REQUIRE(entry.pageDateUnixMs && entry.heartbeatUnixMs, "undated heartbeat");
        }
      }
    }
    for (auto& member: liveMembers(nodes, ttlSeconds, graceMs)) epochs.emplace(member.id, member.epoch);
    KJ_REQUIRE(epochs.contains(self.nodeId) && epochs.at(self.nodeId) == self.nodeEpoch,
        "incomplete membership listing");
    // A recovery anchor retains only previously present heartbeat objects.
    // A new live epoch takes precedence and the anchor cannot resurrect self.
    if (listing.dateUnixMs < anchor.untilUnixMs) {
      for (auto& previous: anchor.previous) {
        auto node = nodes.find(previous.nodeId);
        if (node == nodes.end()) continue;
        auto entry = node->second.epochs.find(previous.nodeEpoch);
        if (entry != node->second.epochs.end() && entry->second.heartbeat)
          epochs.emplace(previous.nodeId, previous.nodeEpoch);
      }
    }
    for (auto& mark: restarts) {
      if (!restartProtected(listing.dateUnixMs, mark.backByUnixMs)) continue;
      KJ_REQUIRE(mark.member.nodeEpoch && nodeIdName(mark.member.nodeId));
      auto& epoch = epochs[mark.member.nodeId];
      epoch = std::max(epoch, mark.member.nodeEpoch);
    }
    std::vector<Candidate> result;
    for (auto& [id, epoch]: epochs) {
      auto node = nodes.find(id);
      KJ_REQUIRE(node != nodes.end() && node->second.epochs.contains(epoch), "unknown restart epoch");
      auto& entry = node->second.epochs.at(epoch);
      KJ_REQUIRE(entry.heartbeat || entry.registered, "restart without a registration");
      result.push_back({{id, epoch}, entry.heartbeat});
    }
    return result;
  }

  static bool participates(const Member& expected, const std::string& bytes, std::string_view instance = {}) {
    auto record = parseMemberRecord(bytes);
    KJ_REQUIRE(record.has_value() && record->nodeId == expected.nodeId && record->epoch == expected.nodeEpoch &&
        (instance.empty() || record->instance == instance),
        "unverified membership record");
    return record->durableProcesses != 0;
  }

  static std::vector<Member> ordered(const Shard& shard, std::span<const Member> members) {
    std::vector<std::string> ids;
    std::map<std::string, uint64_t> epochs;
    for (auto& member: members) {
      ids.push_back(member.nodeId);
      KJ_REQUIRE(epochs.emplace(member.nodeId, member.nodeEpoch).second);
    }
    std::vector<Member> result;
    for (auto& id: rendezvousOrder(shard.namespaceId + "/" + std::to_string(shard.number), ids))
      result.push_back({id, epochs.at(id)});
    return result;
  }

private:
  ObjectStore& store;
  uint64_t format;
  Member self;
  uint32_t ttlSeconds, graceMs;
  std::function<Recovery()> recovery;
  Restarts restarts;
  std::string instance;
  RetirementView retirements;
};

}  // namespace coworkerd::data
