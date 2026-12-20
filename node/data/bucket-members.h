#pragma once

#include "bucket-terms.h"
#include "leaving.h"
#include "object-state.h"
#include "shard-state.h"

#include <map>

namespace coworkerd::data {

// A complete bucket read for one control-loop decision. The node supplies
// its recovery anchor and may observe the complete listing.
// A failed read must reject, even if the last good view still looks usable.
class BucketMembers {
public:
  struct Recovery {
    uint64_t untilUnixMs = 0;
    std::vector<Member> previous;
  };
  struct Snapshot {
    std::vector<Member> participants, present, able, draining;
  };
  struct Candidate {
    Member member;
    bool heartbeat;
    std::string recordKey() const {
      return heartbeat ? memberHeartbeatKey(member.nodeId, member.nodeEpoch)
                       : memberRegistrationKey(member.nodeId, member.nodeEpoch);
    }
    bool operator==(const Candidate&) const = default;
  };
  using Observe = std::function<kj::Promise<void>(const ObjectListing&)>;

  BucketMembers(ObjectStore& store, uint64_t format, Member self,
      uint32_t ttlSeconds, uint32_t graceMs, std::function<Recovery()> recovery, Observe observe,
      std::string instance = {}, RetirementView retirements = {})
      : store(store), format(format), self(std::move(self)), ttlSeconds(ttlSeconds), graceMs(graceMs),
        recovery(std::move(recovery)), observe(std::move(observe)), instance(std::move(instance)),
        retirements(std::move(retirements)) {
    KJ_REQUIRE(bool(this->recovery) && ttlSeconds && this->self.nodeEpoch);
  }
  KJ_DISALLOW_COPY_AND_MOVE(BucketMembers);

  TermChecks bind(Shard shard, TermChecks checks) const {
    checks.retirements = retirements;
    checks.retired = [this](std::string id) { return retired(std::move(id)); };
    checks.present = [this, shard](std::string id) -> kj::Promise<bool> {
      auto snapshot = co_await readView(shard);
      co_return memberEpoch(snapshot.present, id).has_value();
    };
    checks.members = [this, shard = std::move(shard)] { return read(shard); };
    return checks;
  }

  kj::Promise<bool> retired(std::string id) const {
    if (retirements.seen(id)) co_return true;
    auto record = co_await readRetirement(store, id, format);
    co_return retirements.observe(id, record.has_value());
  }

  kj::Promise<std::vector<Member>> read(Shard shard) const {
    auto snapshot = co_await readView(shard);
    co_return std::move(snapshot.participants);
  }

  // Only a routing lookup can start over. The checks at term and end
  // dispatch still reject an incomplete observation immediately.
  kj::Promise<Snapshot> routingView(Shard shard) const {
    return readView(std::move(shard), true);
  }

  kj::Promise<Snapshot> readView(Shard shard, bool refreshOnExit = false) const {
    // ObjectStore::list drains the pages with ListingProgress. Preserve
    // each heartbeat's own page date for the membership TTL calculation.
    auto listing = co_await store.list(MEMBERS_PREFIX);
    auto anchor = recovery();
    if (observe) co_await observe(listing);
    auto candidates = select(listing, self, ttlSeconds, graceMs, anchor);
    Snapshot result;
    auto nodes = readMemberListing(listing);
    for (auto& candidate: candidates) {
      auto& member = candidate.member;
      if (co_await retired(member.nodeId)) continue;
      // Even a missing heartbeat after LIST is uncertainty, never a
      // reason to assume fewer members or reduce the confirmation count.
      auto response = co_await store.get(candidate.recordKey());
      if (response.status != 200) {
        // A departing node removes its heartbeat. Discard every result
        // from this LIST, including earlier members and the recovery
        // anchor. A second missing object still fails closed.
        if (refreshOnExit && candidate.heartbeat && response.status == 404 &&
            objectErrorCode(response.bytes) == "NoSuchKey") {
          co_return co_await readView(std::move(shard));
        }
        failStorage(std::string("cannot verify listed member (") +
            (candidate.heartbeat ? "heartbeat" : "registration") + " HTTP " +
            std::to_string(response.status) + ")");
      }
      auto expected = member == self ? std::string_view(instance) : std::string_view{};
      result.present.push_back(member);
      if (!participates(member, response.bytes, expected)) continue;
      result.participants.push_back(member);
      auto heartbeat = parseMemberRecord(response.bytes);
      if (heartbeat->state == "draining" || nodes.at(member.nodeId).epochs.at(member.nodeEpoch).draining) {
        result.draining.push_back(member);
      } else if (heartbeat->state == "active" && !heartbeat->address.empty()) {
        result.able.push_back(member);
      }
    }
    for (auto* group: {&result.present, &result.able, &result.participants, &result.draining}) {
      std::erase_if(*group, [&](const Member& m) { return retirements.seen(m.nodeId); });
      *group = ordered(shard, *group);
    }
    requireStorage(includesOwner(result.participants, self), "local epoch absent from shard membership");
    co_return result;
  }

  static std::vector<Candidate> select(const ObjectListing& listing, const Member& self,
      uint32_t ttlSeconds, uint32_t graceMs, const Recovery& anchor) {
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
  Observe observe;
  std::string instance;
  RetirementView retirements;
};

// S1-S3. Presence prevents a takeover even if the owner cannot
// receive a request. An ended term can only select an able node.
inline std::optional<Member> selectOwner(const TermTip& tip, const BucketMembers::Snapshot& view) {
  if (tip.damaged || tip.exhausted() || view.able.empty()) return {};
  if (!tip.term) return view.able.front();
  auto& prior = tip.term->owner;
  if (!tip.end) {
    if (auto epoch = memberEpoch(view.present, prior.nodeId)) {
      Member owner{prior.nodeId, *epoch};
      if (*epoch >= prior.nodeEpoch && includesOwner(view.able, owner)) return owner;
      return {};
    }
  } else if (tip.end->kind != EndMark::RELEASED) {
    auto& id = tip.end->writer.nodeId;
    if (auto epoch = memberEpoch(view.able, id)) return Member{id, *epoch};
  }
  std::vector<std::string> ids;
  for (auto& member: view.able) ids.push_back(member.nodeId);
  if (!memberEpoch(view.able, prior.nodeId)) ids.push_back(prior.nodeId);
  auto& shard = tip.term->shard;
  auto order = rendezvousOrder(shard.namespaceId + "/" + std::to_string(shard.number), ids);
  return successor(order, prior.nodeId, view.able);
}

// S3 still selects nobody while an incumbent drains. A shared route
// lookup may wait briefly for its release before returning that refusal.
// Only a fresh, complete observation can change the selection.
template <class Refresh>
kj::Promise<void> awaitRelease(const TermTip& tip, const BucketMembers::Snapshot& view, Refresh refresh) {
  if (!tip.term) co_return;
  const auto owner = tip.term->owner;
  for (unsigned ms: {25u, 50u, 100u, 200u, 250u, 250u, 250u, 250u, 250u, 250u}) {
    if (tip.damaged || tip.exhausted() || tip.end || !tip.term || tip.term->owner != owner ||
        !includesOwner(view.draining, owner)) co_return;
    co_await refresh(ms);
  }
}

}  // namespace coworkerd::data
