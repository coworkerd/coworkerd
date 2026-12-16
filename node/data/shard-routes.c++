#include "shard-routes.h"
#include "node-grant.h"
#include "node-finish.h"
#include "../durable-shards.h"
#include "../durable-log-port.h"

#include <cstdlib>

namespace coworkerd {

// These objects never leave CONTROL. The holder of a successful OPEN
// lives in NodeControl, not in a route cache or in a waiting request.
struct DurableShards::Registered final: Routes {
  explicit Registered(DurableShards& owner): service(owner) {}

  uint64_t current(const Key& key) const override {
    auto control = service.dataControl.lock();
    if (!control || !service.eligible() ||
        !control->peers.ready({service.settings.nodeId, service.ownEpoch()})) return 0;
    auto number = control->heldTerm({key.first, key.second});
    auto fence = service.ownerFenceThrough.find(key);
    return fence == service.ownerFenceThrough.end() || number > fence->second ? number : 0;
  }

  void fence(const Key& key, uint64_t through) override {
    if (auto control = service.dataControl.lock())
      control->fenceOpening({key.first, key.second}, through);
  }

  void drop() override {
    session = std::make_shared<const uint8_t>();
    pending.clear();
    if (auto control = service.dataControl.lock()) control->releaseOpenings();
  }

  kj::Promise<ShardRoute> resolve(Key key) override {
    auto& slot = pending[key];
    auto flight = slot.lock();
    if (!flight) {
      flight = std::make_shared<Flight>(Flight{select(key, session).fork()});
      slot = flight;
    } else {
      ++service.waits;
    }
    KJ_DEFER({
      auto it = pending.find(key);
      if (it != pending.end() && flight.use_count() == 1 && it->second.lock() == flight)
        pending.erase(it);
    });
    co_return co_await flight->work.addBranch();
  }

private:
  struct Flight { kj::ForkedPromise<ShardRoute> work; };
  DurableShards& service;
  std::map<Key, std::weak_ptr<Flight>> pending;
  std::shared_ptr<const uint8_t> session = std::make_shared<const uint8_t>();
  // A cancelled or unanswered PUT may still win. A new lease may
  // discover it too, but cannot adopt the old membership's proposal.
  std::map<Key, data::TermRecord> unresolved;

  data::BucketMembers::Recovery anchor() const {
    auto& view = service.membership;
    data::BucketMembers::Recovery state{view.recoveredUntilUnixMs, {}};
    if (state.untilUnixMs) {
      for (auto& [id, entry]: view.members) {
        auto epoch = std::strtoull(entry.epoch.c_str(), nullptr, 10);
        KJ_REQUIRE(epoch && std::to_string(epoch) == entry.epoch, "missing membership anchor");
        state.previous.push_back({id, epoch});
      }
    }
    return state;
  }

  ShardRoute forward(const data::Member& selected, uint64_t term) const {
    auto& table = service.membership.members;
    auto entry = table.find(selected.nodeId);
    if (entry == table.end() || entry->second.epoch != std::to_string(selected.nodeEpoch) ||
        entry->second.address.empty() || !entry->second.durableProcesses ||
        entry->second.state != "active")
      return ShardRoute::refuse(503, "DO_UNAVAILABLE", "the selected owner is unavailable");
    ShardRoute route;
    route.kind = ShardRoute::Kind::FORWARD;
    route.nodeId = selected.nodeId;
    route.address = entry->second.address;
    route.nodeEpoch = selected.nodeEpoch;
    route.epoch = route.dataEpoch = term;
    route.source = term ? "listing" : "designated";
    return route;
  }

  kj::Promise<ShardRoute> select(Key key, std::weak_ptr<const uint8_t> original) {
    auto control = service.dataControl.lock();
    KJ_REQUIRE(bool(control) && control->revocations && control->routes,
        "incomplete shard authority");
    const auto& inputs = *control->routes;
    const auto& view = service.membership;
    const auto instance = view.instance;
    const data::Member self{service.settings.nodeId, service.ownEpoch()};
    data::Shard shard{key.first, key.second};
    KJ_REQUIRE(!instance.empty() && control->peers.ready(self));
    auto ticket = control->peers.ticket(self);
    auto live = [&] {
      return !original.expired() && !ticket.expired() && service.eligible() &&
          service.ownEpoch() == self.nodeEpoch && view.instance == instance && control->peers.ready(self) &&
          !control->revocations->isNamespaceDeleted(key.first);
    };
    auto grant = co_await service.dataGrant(shard);
    KJ_REQUIRE(live() && grant->live());
    auto ttl = view.grantedTtlSeconds ? view.grantedTtlSeconds : service.settings.ttlSeconds;
    auto grace = view.grantedTtlSeconds ? view.livenessGraceMs : service.settings.livenessGraceMs;
    data::BucketMembers members(*service.store, control->peers.bucket().format, self, ttl, grace,
        [this] { return anchor(); },
        [&](const ObjectListing& listing) -> kj::Promise<std::vector<data::RestartMark>> {
      if (inputs.observeListing) co_await inputs.observeListing(listing);
      co_return data::readRestartMarks(listing);
    }, instance);
    data::NodeClaim claim{control->revocations, [&](const data::TermRecord& candidate) {
      auto fence = service.ownerFenceThrough.find(key);
      return !live() || candidate.instance != instance || candidate.owner != self ||
          (fence != service.ownerFenceThrough.end() && candidate.number <= fence->second);
    }};
    auto terms = grant->terms(claim.checks());
    auto latest = co_await terms.latest(shard);
    KJ_REQUIRE(live());
    auto pendingPut = unresolved.find(key);
    if (pendingPut != unresolved.end()) {
      KJ_REQUIRE(latest.has_value() && latest->number >= pendingPut->second.number, "unanswered term create");
      if (latest->number > pendingPut->second.number || latest->owner != self ||
          latest->instance != instance) {
        unresolved.erase(pendingPut);
      } else {
        KJ_REQUIRE(*latest == pendingPut->second, "different local proposal");
      }
    }

    bool released = false;
    std::optional<data::Start> start;
    if (latest) {
      auto marker = co_await terms.release(shard, latest->number);
      released = marker.has_value();
      if (released) { KJ_REQUIRE(marker->owner == latest->owner, "foreign term release"); }
      start = co_await terms.start(shard, latest->number);
    }
    auto ordered = co_await members.read(shard);
    KJ_REQUIRE(live() && !ordered.empty() && ordered.size() <= UINT32_MAX);
    bool retry = latest && !released && latest->owner == self;
    data::TermRecord proposal;
    if (retry) {
      // Re-read the actual winning bytes, including the original nonce
      // and partner policy. Neither a join nor a retry changes them.
      auto found = unresolved.find(key);
      KJ_REQUIRE(found != unresolved.end() && found->second == *latest &&
          latest->instance == instance && start != data::Start::VOID, "unrelated or closed local term");
      proposal = *latest;
    } else {
      auto selected = ordered.front();
      if (latest) {
        auto previous = latest->owner;
        auto active = data::memberEpoch(ordered, previous.nodeId);
        if (active && !released) {
          // A returning holder must settle its own retained records
          // before proposing the next term.
          if (previous.nodeId == self.nodeId)
            co_return ShardRoute::refuse(503, "DO_SHARD_WAITING", "owner recovery is pending");
          auto destination = *active == previous.nodeEpoch && start == data::Start::OPEN ? latest->number : 0;
          co_return forward({previous.nodeId, *active}, destination);
        }
        std::vector<std::string> ids;
        for (auto& member: ordered) ids.push_back(member.nodeId);
        if (!active) ids.push_back(previous.nodeId);
        auto order = rendezvousOrder(key.first + "/" + std::to_string(key.second), ids);
        selected = data::successor(order, previous.nodeId, ordered).value();
      }
      if (selected != self) co_return forward(selected, 0);
      auto previous = latest ? latest->number : 0;
      KJ_REQUIRE(previous < UINT64_MAX);
      auto policy = data::quorum(ordered.size(), inputs.policy.partners, inputs.policy.confirmations);
      proposal = {shard, previous + 1, self, instance, termNonce(),
          !latest ? "first" : released ? "released" : "timeout", realClockUnixMs(),
          latest ? std::optional(latest->owner) : std::nullopt, previous,
          data::choosePartners(ordered, self.nodeId, {}, policy.partners), policy.confirmations};
    }
    claim.selection = std::move(ordered);
    claim.sending = [this, key](const data::TermRecord& proposal, bool sending) {
      if (sending) {
        KJ_REQUIRE(unresolved.emplace(key, proposal).second, "concurrent term create");
      } else if (auto it = unresolved.find(key); it != unresolved.end() && it->second == proposal) {
        unresolved.erase(it);
      }
    };
    data::NodeFinish finish{service.timer, inputs.finishTimeout,
      [&](const std::string& id) { return control->port.dataPeer(id); }};
    auto answer = co_await grant->acquire(members, std::move(claim), std::move(finish), proposal, inputs.policy);
    if (answer.status == data::Takeover::WAITING)
      co_return ShardRoute::refuse(503, "DO_SHARD_WAITING", "waiting for the previous term to finish");
    if (answer.status != data::Takeover::OPEN || !live() || current(key) != proposal.number)
      co_return ShardRoute::refuse(409, "DO_SHARD_EPOCH_MISMATCH", "the selected term could not open");
    unresolved.erase(key);
    auto& reason = proposal.reason;
    service.held[key] = {proposal.number, proposal.number, self.nodeEpoch, proposal.acquiredAtUnixMs, reason};
    ++service.takeovers[reason];
    ShardRoute route;
    route.kind = ShardRoute::Kind::LOCAL;
    route.nodeId = self.nodeId;
    route.nodeEpoch = self.nodeEpoch;
    route.epoch = route.dataEpoch = proposal.number;
    route.source = "acquired";
    co_return route;
  }
};

void DurableShards::useDataRoutes() {
  KJ_REQUIRE(!routes && held.empty() && acquiring.empty() && !dataControl.expired());
  routes = std::make_unique<Registered>(*this);
}

}  // namespace coworkerd
