#include "shard-routes.h"
#ifdef COWORKERD_DURABLE_CHANNEL_TEST
#include "test-node-port.h"
#endif
#include "node-grant.h"
#include "upload-test-policy.h"
#include "node-opening.h"
#include "node-partners.h"
#include "owner-restart.h"
#include "departure-store.h"
#include "node-finish.h"
#include "../durable-shards.h"
#include "../durable-log-port.h"
#include "../alarm-schedule.h"
#include "json.h"

#include <cstdlib>
#include <deque>
#include <iostream>

namespace coworkerd {

namespace {
ShardRoute forward(const MembershipView& view, const data::Member& selected, uint64_t term) {
  auto& table = view.members;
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
  return route;
}
}  // namespace

void DurableShards::useReadOnlyRoutes(uint64_t format) {
  KJ_REQUIRE(!settings.processes && store && !routes && !readOnly);
  readOnly = [this, format](data::Shard shard) -> kj::Promise<ShardRoute> {
    const data::Member self{settings.nodeId, ownEpoch()};
    data::TermChecks checks;
    checks.live = [this, epoch = self.nodeEpoch] {
      return epoch && ownEpoch() == epoch && !membership.selfExpired && !membership.identityTaken;
    };
    // A zero-process node never dispatches. Its forwarding decision is
    // advisory. The receiving node rechecks the namespace and membership.
    checks.active = []() -> kj::Promise<bool> { return true; };
    checks.retired = [this, format](std::string id) -> kj::Promise<bool> {
      co_return (co_await data::readRetirement(*store, std::move(id), format)).has_value();
    };
    data::BucketTerms<ObjectStore, data::TermCodecs> terms(*store, {format}, shard, self, std::move(checks));
    auto tip = co_await terms.tip(shard);
    data::BucketMembers::Snapshot snapshot;
    for (auto& [id, member]: membership.members) {
      auto epoch = std::strtoull(member.epoch.c_str(), nullptr, 10);
      KJ_REQUIRE(epoch && std::to_string(epoch) == member.epoch, "invalid member epoch");
      snapshot.present.push_back({id, epoch});
      if (member.state == "active" && !member.address.empty() && member.durableProcesses)
        snapshot.able.push_back({id, epoch});
    }
    snapshot.able = data::BucketMembers::ordered(shard, snapshot.able);
    auto selected = selectOwner(tip, snapshot);
    if (!selected) co_return ShardRoute::refuse(503, "DO_UNAVAILABLE", "no able shard owner");
    auto number = tip.term && !tip.end && tip.term->owner == *selected ? tip.term->number : 0;
    co_return forward(membership, *selected, number);
  };
}

// These objects never leave CONTROL. The holder of a successful OPEN
// lives in NodeControl, not in a route cache or in a waiting request.
struct DurableShards::Registered final: Routes {
  explicit Registered(DurableShards& owner): service(owner) {
    auto control = service.dataControl.lock();
    KJ_REQUIRE(bool(control));
    // No shard is owned yet. Check the same callbacks installed at OPEN
    // without starting a schedule or requesting a grant.
    scheduleHooks(nullptr).requireComplete();
    control->alarms.useRegisteredAlarms(
        [this](uint32_t concurrency) { return discover(concurrency); },
        [this](std::string ns, uint32_t number, uint64_t term) {
          return scanHints({std::move(ns), number}, term);
        });
  }

  uint64_t current(const Key& key) const override {
    auto control = service.dataControl.lock();
    if (!control || service.closing || !service.registeredForData() ||
        (control->routes && control->routes->departure && !control->routes->departure->mayOpenOrOwnShard()) ||
        !control->peers.ready({service.settings.nodeId, service.ownEpoch()})) return 0;
    auto number = control->heldTerm({key.first, key.second});
    auto fence = service.ownerFenceThrough.find(key);
    return fence == service.ownerFenceThrough.end() || number > fence->second ? number : 0;
  }

  uint64_t home(const Key& key) const override {
    auto control = service.dataControl.lock();
    return current(key) ? control->homeTerm({key.first, key.second}) : 0;
  }

  bool switching(const Key& key) const override {
    auto it = serving.find(key);
    return it != serving.end() && it->second->binding->switching();
  }

  void membersChanged() override {
    // A heartbeat timestamp alone does not require a fresh LIST for
    // every shard. The address cache can wake a check but cannot select
    // a partner. Each binding rereads complete ordered bucket membership.
    std::map<std::string, std::string> active;
    for (auto& [id, member]: service.membership.members)
      if (member.state == "active" && member.durableProcesses) active.emplace(id, member.epoch);
    if (active == observed) return;
    // A registration that ended can have left shards that need an owner. Its
    // locators lead there. A term that ended before it had one confirmed
    // nothing. The clue of the term before it is still there, unless that one
    // was released without an alarm. Then nothing needs an owner either.
    // A peer disconnect or a new address alone cannot trigger takeover.
    if (std::any_of(observed.begin(), observed.end(), [&](auto& prior) {
      auto member = active.find(prior.first);
      return member == active.end() || member->second != prior.second;
    })) {
      if (auto control = service.dataControl.lock()) control->alarms.requestDiscovery();
    }
    observed = std::move(active);
    for (auto& [_, owner]: serving) owner->schedule.wake();
  }

  void pendingWrite(const data::Shard& shard, uint64_t term) override {
    auto it = serving.find({shard.namespaceId, shard.number});
    if (it != serving.end() && it->second->binding->active() && it->second->binding->winner().number == term)
      it->second->schedule.peerChanged();
  }

  void used(const Key& key, uint64_t nowMs) override { turns.used(key, nowMs); }

  void fence(const Key& key, uint64_t through) override {
    auto it = serving.find(key);
    if (it != serving.end() && it->second->binding->winner().number <= through) serving.erase(it);
    if (auto control = service.dataControl.lock())
      control->fenceOpening({key.first, key.second}, through);
  }

  void drop() override {
    session = std::make_shared<const uint8_t>();
    observed.clear();
    serving.clear();
    pending.clear();
    returning.clear();
    if (auto control = service.dataControl.lock()) control->releaseOpenings();
  }

  kj::Promise<void> maintain(double deadline, Released& result) override {
    auto node = service.dataControl.lock();
    KJ_REQUIRE(bool(node) && service.draining() && service.store && node->routes &&
        node->routes->directory && node->routes->departure && node->revocations &&
        node->departure.expired(), "missing data departure registration");
    const data::Member self{service.settings.nodeId, service.ownEpoch()};
    auto ticket = node->peers.ticket(self);
    const auto instance = service.membership.instance;
    auto& objects = *service.store;
    auto format = node->peers.bucket().format;
    auto leased = [this, node, self, ticket, deadline, instance] {
      auto& view = service.membership;
      return !ticket.expired() && node->peers.ready(self) && !view.selfExpired && !view.identityTaken &&
          service.ownEpoch() == self.nodeEpoch && view.instance == instance && monotonicTimeMs() < deadline;
    };
    auto informed = [node, self] { return node->informed(self); };
    auto retirement = data::makeRetirementStore(objects, format);
    data::DepartureAuthority authority(*node->routes->directory, *retirement,
        {self.nodeId, instance, self.nodeEpoch}, node->retirements, leased,
        [node, self] { node->ended(self.nodeEpoch); }, informed, [node, self] { return node->inform(self); });
    auto departure = std::make_shared<data::DepartureSession>(
        *node->routes->departure, *retirement);
    data::StopPlan plan{self, data::StopReason::MAINTENANCE, {}, {}};
    for (auto& [id, member]: service.membership.members) {
      if (id != self.nodeId && member.durableProcesses) {
        if (auto peer = node->port.dataPeer(id)) plan.ownersToNotify.push_back({id, peer->epoch});
      }
    }
    // Fence acquisition and partner switches before the first wait. Keep
    // the exact installed writers and their LOG epoch until settlement.
    session.reset();
    serving.clear();
    node->stopOwners();
    node->departure = departure;
    KJ_DEFER(node->departure.reset());
    auto active = [&](std::string id, bool ask) -> kj::Promise<bool> {
      auto watch = node->revocations->watch(id);
      if (!ask && co_await node->inform(self)) {
        // A registration that the node keeps hears of the deletion by itself.
        auto found = co_await node->dispatch.resolve(id);
        if (std::holds_alternative<catalog::NamespaceOwner>(found) && authority.live() &&
            !node->revocations->isNamespaceDeleted(id)) co_return true;
      }
      auto& reader = node->dispatch.checkedReader();
      auto record = co_await reader.registration(id);
      KJ_REQUIRE(authority.live() && (!record || record->namespaceId == id),
          "unverified departure namespace");
      if (!record || co_await reader.deleted(id)) co_return false;
      KJ_REQUIRE(authority.live() && !node->revocations->isNamespaceDeleted(id), "lost departure namespace");
      co_return true;
    };
    auto grant = [&](data::Shard shard) {
      return data::NodeGrant::resolve(node, std::move(shard), self, objects, leased);
    };
    auto terms = [&](const data::Shard& shard, bool ask) -> std::unique_ptr<data::TermStore> {
      data::TermChecks checks;
      checks.live = leased;
      checks.marker = [&, ask]() -> kj::Promise<void> {
        return ask ? node->peers.check(self) : node->inform(self).ignoreResult();
      };
      checks.active = [&, shard, ask]() -> kj::Promise<bool> {
        if (!co_await active(shard.namespaceId, ask)) co_return false;
        auto held = co_await grant(shard);
        co_return held->live();
      };
      checks.retirements = node->retirements;
      checks.ending = &node->ending[{shard.namespaceId, shard.number}];
      checks.fenced = [](const auto&) { return false; }; // replay only, never a serving grant
      checks.dispatched = [&](const data::TermRecord& term) {
        auto it = node->partnered.find({term.shard.namespaceId, term.shard.number});
        return it != node->partnered.end() && *it->second == term;
      };
      checks.retired = [&, ask](std::string id) -> kj::Promise<bool> {
        if (id == self.nodeId && !ask) {
          co_await node->inform(self);
          co_return false;
        }
        co_return (co_await data::readRetirement(objects, std::move(id), format)).has_value();
      };
      checks.grant = [&, shard, ask](data::TermChecks::Attempt attempt) -> kj::Promise<bool> {
        auto held = co_await grant(shard);
        const bool known = !ask && co_await node->inform(self);
        co_return co_await node->dispatch.createTerm(shard, held->registration().tenantId, std::move(attempt), known);
      };
      checks.receipt = [&, shard](const data::TermRecord& term, bool install) -> kj::Promise<void> {
        KJ_REQUIRE(!install, "new proposal while leaving");
        auto held = co_await grant(shard);
        co_await held->receipt(term, false);
      };
      return std::make_unique<data::BucketTerms<ObjectStore, data::TermCodecs>>(
          objects, data::TermCodecs{format}, shard, self, std::move(checks));
    };
    std::set<Key> confirmed;
    data::DepartureWork work{
      .stopOwners = [&] { node->stopOwners(); },
      .stopConfirming = [&](const data::TermRecord& term) { node->stopConfirming(term); },
      .settleAndFreeze = [&] { return node->freezeOwners(self); },
      .closePartner = [&] { return node->port.departPartner(self, data::PartnerDeparture::CLOSE); },
      .settlePartner = [&] { return node->port.departPartner(self, data::PartnerDeparture::SETTLE); },
      .drainPartner = [&] { return node->port.departPartner(self, data::PartnerDeparture::UPLOAD); },
      .active = [&](std::string id) { return active(std::move(id), false); },
      .reclaim = [&](std::string id) -> kj::Promise<void> {
        auto watch = node->revocations->watch(id);
        node->dispatch.noticeDeletion(id);
        co_await node->port.reclaimOwners(self, std::move(id));
      },
      .handover = [&](data::TermRecord old) -> kj::Promise<data::Handover> {
        auto held = co_await grant(old.shard);
        co_return co_await held->handover(std::move(old), data::NodeGrant::HandoverMode::DEPARTURE, instance);
      },
      .publish = [&](data::TermRecord old, const data::Handover& index,
          const data::OwnerInventory& inventory, data::PublicationSend send) -> kj::Promise<void> {
        auto held = co_await grant(old.shard);
        data::RetainedPublisher publisher{*held, old, index,
            data::writerPolicy(held->registration()), std::move(send)};
        co_await publisher.publishDatabases(inventory);
      },
      .notify = [&](data::Member owner, std::optional<uint64_t> by) {
        return node->port.notifyOwner(self, std::move(owner), by);
      },
      .terms = [&](const data::Shard& shard) { return terms(shard, false); },
      .asking = [&](const data::Shard& shard) { return terms(shard, true); },
      .clock = [] { return realClockUnixMs(); },
      .released = [&](const data::TermRecord& term) {
        Key key{term.shard.namespaceId, term.shard.number};
        auto entry = service.held.find(key);
        // A continuation may win just before the fence without moving
        // the held route to its new number. Count that shard only once.
        if (entry != service.held.end() && term.owner == self && entry->second.epoch <= term.number &&
            confirmed.insert(key).second) ++result.written;
      },
      .lastUsed = [&](const data::Shard& shard) -> uint64_t {
        auto entry = service.held.find({shard.namespaceId, shard.number});
        return entry == service.held.end() ? 0 : entry->second.lastUsedMs;
      },
      .discover = [&](data::DepartureWork::Visit visit) -> kj::Promise<void> {
        co_await data::visitShardGroups(objects, leased,
            [&](std::vector<data::Shard> page) -> kj::Promise<void> {
          for (auto& shard: page) co_await visit(std::move(shard));
        });
      }
    };
    co_await node->peers.check(self);
    co_await departure->run(std::move(plan), authority, std::move(work));
  }

  kj::Promise<ShardRoute> reserve(std::shared_ptr<data::RestoreGrant> grant) override {
    auto shard = grant->shard();
    Key key{shard.namespaceId, shard.number};
    KJ_REQUIRE(!current(key) && !pending.contains(key), "restore route already opening");
    const char* step = "restore";
    co_return co_await select(key, session, step, std::move(grant));
  }

  // Independent of the acquisition session, which maintenance cancels.
  // Never replay receipts, end a term, or start a local OPEN here.
  kj::Promise<ShardRoute> duringDrain(Key key) override {
    auto control = service.dataControl.lock();
    KJ_REQUIRE(bool(control) && control->routes && service.draining());
    data::Shard shard{key.first, key.second};
    const data::Member self{service.settings.nodeId, service.ownEpoch()};
    auto grant = co_await service.registeredGrant(shard);
    auto members = readMembers(*control, self);
    auto terms = grant->terms(members->bind(shard, {}));
    co_await terms.checkMarker();
    auto tip = co_await terms.tip(shard);
    auto snapshot = co_await members->routingView(shard);
    // The local fence can precede the drain announcement in the bucket.
    if (!data::includesOwner(snapshot.draining, self)) snapshot.draining.push_back(self);
    co_await data::awaitRelease(tip, snapshot, [&](unsigned ms) -> kj::Promise<void> {
      co_await service.timer.afterDelay(ms * kj::MILLISECONDS);
      tip = co_await terms.tip(shard);
      snapshot = co_await members->routingView(shard);
      if (!data::includesOwner(snapshot.draining, self)) snapshot.draining.push_back(self);
    });
    std::erase(snapshot.able, self);
    auto selected = selectOwner(tip, snapshot);
    if (!selected) co_return ShardRoute::refuse(503, "DO_SHARD_WAITING", "no able shard owner");
    const auto& view = service.membership;
    auto it = view.members.find(selected->nodeId);
    if (control->routes->refreshMembers && (it == view.members.end() ||
        it->second.epoch != std::to_string(selected->nodeEpoch))) co_await control->routes->refreshMembers();
    KJ_REQUIRE(grant->live() && !control->revocations->isNamespaceDeleted(key.first));
    auto number = tip.term && !tip.end && tip.term->owner == *selected ? tip.term->number : 0;
    co_return forward(view, *selected, number);
  }

  kj::Promise<ShardRoute> resolve(Key key, uint64_t expected) override {
    if (service.closing) return mismatch();
    if (expected) {
      // Only a proposal dispatched by this registration can be joined
      // or settled on behalf of a numbered forward.
      auto sent = unresolved.find(key);
      if (sent == unresolved.end()) {
        revisit(key);
        return mismatch();
      }
      if (sent->second.proposal.number != expected ||
          sent->second.proposal.owner != data::Member{service.settings.nodeId, service.ownEpoch()} ||
          sent->second.proposal.instance != service.membership.instance) return mismatch();
    }
    if (auto it = pending.find(key); it != pending.end()) {
      ++service.waits;
      return it->second.addBranch();
    }
    auto result = kj::newPromiseAndFulfiller<ShardRoute>();
    auto& work = pending.emplace(key, kj::mv(result.promise).fork()).first->second;
    auto waiter = work.addBranch();
    selections.add(settle(std::move(key), session, expected, kj::mv(result.fulfiller)));
    return waiter;
  }

  void stopSelections() override {
    selections.clear();
    if (reader) reader->stopReads();
  }

private:
  // Only the first insertion wakes discovery. A failed pass leaves the
  // key for the next periodic pass without scheduling a tight retry loop.
  std::set<Key> revisits;
  void revisit(const Key& key) {
    if (revisits.insert(key).second) {
      if (auto control = service.dataControl.lock()) control->alarms.requestDiscovery();
    }
  }

  // The task owns the selection. Waiters share only its result.
  kj::Promise<void> settle(Key key, std::weak_ptr<const uint8_t> original, uint64_t expected,
      kj::Own<kj::PromiseFulfiller<ShardRoute>> result) {
    const char* step = "grant";
    auto report = [&](const char* event, const std::string& reason = {}) {
      auto fields = "\"step\":" + json::quote(step);
      if (!reason.empty()) fields += ",\"reason\":" + json::quote(reason);
      service.log(event, key.first, key.second, fields);
    };
    auto warning = service.timer.afterDelay(60 * kj::SECONDS)
        .then([&] { report("selection-slow"); }).eagerlyEvaluate(nullptr);
    KJ_DEFER(if (!original.expired()) pending.erase(key));
    auto unattended = [&] { return !original.expired() && !pending.at(key).hasBranches(); };
    try {
      auto route = co_await select(key, original, step, {}, 2, expected);
      if (route.kind == ShardRoute::Kind::REFUSE && unattended())
        report("selection-failed", route.reason.empty() ? route.code : route.reason);
      result->fulfill(kj::mv(route));
    } catch (kj::Exception& e) {
      if (unattended()) report("selection-failed", e.getDescription().cStr());
      result->reject(kj::mv(e));
    }
    if (!original.expired() && unresolved.contains(key) && !current(key)) revisit(key);
  }

  uint64_t nowMs() const { return (service.timer.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS; }

  // Locators that lead nowhere any more (§11), each removed by its exact name
  // and beside the work. What fails stays for a pass over the lost owners.
  std::deque<data::AlarmLocator> obsolete;
  unsigned removers = 0;
  void remove(data::AlarmLocator name) {
    obsolete.push_back(std::move(name));
    if (removers < 8) selections.add(removeObsolete());
  }
  kj::Promise<void> removeObsolete() {
    ++removers;
    KJ_DEFER(--removers);
    auto locators = data::makeLocatorStore(*service.store,
        [this, original = std::weak_ptr(session)] { return !original.expired() && service.eligible(); });
    while (!obsolete.empty()) {
      auto name = std::move(obsolete.front());
      obsolete.pop_front();
      try {
        co_await locators->removeLocator(std::move(name));
      } catch (kj::Exception& error) {
        service.taskFailed(kj::mv(error));
      }
    }
  }

  data::PartnerTurns turns;

  DurableShards& service;
  std::map<Key, kj::ForkedPromise<ShardRoute>> pending;
  std::shared_ptr<const uint8_t> session = std::make_shared<const uint8_t>();
  // The same connection history follows successive OPENs of one
  // registration. Cancel the task before destroying any of its borrows.
  struct Serving {
    Registered& routes;
    Key key;
    std::unique_ptr<data::NodeGrant> grant;
    std::shared_ptr<data::BucketMembers> members;
    std::function<bool()> live;
    data::NodeClaim claim;
    data::NamespaceRevocations::Proof servingProof;
    data::PartnerSchedule<> schedule;
    data::PartnerLinks links;
    std::shared_ptr<data::NodePartners> binding;
    kj::Maybe<kj::Promise<void>> running;

    Serving(Registered& r, Key k, std::unique_ptr<data::NodeGrant> source,
        const data::TermRecord& open, std::shared_ptr<data::NodeControl> node)
        : routes(r), key(std::move(k)), grant(std::move(source)),
          members(r.readMembers(*node, open.owner)),
          live([this, original = std::weak_ptr(r.session), ticket = node->peers.ticket(open.owner),
              instance = open.instance, departure = node->routes->departure] {
            return !original.expired() && !ticket.expired() && grant->keeps() &&
                routes.service.membership.instance == instance && (!departure || departure->mayOpenOrOwnShard()) &&
                !claim.revocations->isNamespaceDeleted(key.first);
          }),
          claim{node->revocations, [this, instance = open.instance, self = open.owner](const auto& term) {
            return !live() || term.instance != instance || term.owner != self || fenced(term.number);
          }},
          schedule(open.shard, open.owner, r.scheduleHooks(this)),
          links(open, r.service.membership, [this]() -> uint64_t {
            return (routes.service.timer.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS;
          }, [this] { schedule.peerChanged(); }, node->routes->policy) {
      adopt(open);
      running = schedule.run().eagerlyEvaluate(nullptr);
    }

    bool fenced(uint64_t number) const {
      auto it = routes.service.ownerFenceThrough.find(key);
      return (it != routes.service.ownerFenceThrough.end() && number <= it->second) ||
          (!claim.revocations->valid(servingProof, {key.first, key.second}, number) &&
           !claim.revocations->valid(claim.candidate, {key.first, key.second}, number));
    }
    void adopt(const data::TermRecord& open) {
      servingProof = claim.revocations->begin(open.shard, open.number);
      claim.candidate = open.number >= UINT32_MAX ? nullptr :
          claim.revocations->begin(open.shard, open.number + 1);
      binding = data::NodePartners::bind(*grant, *members, claim, links);
      schedule.adopt(open, links, binding);
    }
  };

  data::PartnerSchedule<>::Hooks scheduleHooks(Serving* active) {
    return {
      [active] { return KJ_REQUIRE_NONNULL(active).live(); },
      [active](uint64_t number) { return KJ_REQUIRE_NONNULL(active).fenced(number); },
      {}, {},  // Registered routes already own idle and foreground acquisition.
      [this, active](auto prior, data::Takeover answer, uint64_t epoch) {
        if (answer.status != data::Takeover::OPEN) return;
        auto& owner = KJ_REQUIRE_NONNULL(active);
        const auto& next = owner.binding->winner();
        KJ_REQUIRE(prior.has_value() && next.number == prior->number + 1 && next.number == answer.candidate &&
            next.owner.nodeEpoch == epoch && current(owner.key) == next.number, "obsolete partner change");
        opened(owner.key, next, answer.status, prior, true);
        owner.adopt(next);
      },
      [this](std::optional<uint64_t> ms) {
        return service.timer.afterDelay(ms.value_or(1000) * kj::MILLISECONDS);
      },
      [] { return termNonce(); }, [] { return realClockUnixMs(); },
      [this](const kj::Exception& failure) { service.taskFailed(failure.clone()); },
      [this, active] {
        auto& key = KJ_REQUIRE_NONNULL(active).key;
        auto it = service.held.find(key);
        return turns.next(key, it == service.held.end() ? 0 : it->second.lastUsedMs);
      }
    };
  }
  std::map<Key, std::unique_ptr<Serving>> serving;
  std::map<std::string, std::string> observed;

  void monitor(const Key& key, std::unique_ptr<data::NodeGrant> grant, const data::TermRecord& open) override {
    // OwnerRestart can also OPEN a reserved copy. Only checkRoot can
    // adopt the activated namespace and supply its serving grant.
    if (grant->restoring()) return;
    auto node = service.dataControl.lock();
    KJ_REQUIRE(bool(node) && current(key) == open.number);
    serving[key] = std::make_unique<Serving>(*this, key, std::move(grant), open, std::move(node));
  }

  // A cancelled or unanswered PUT may still win. A new lease may
  // discover it too, but cannot adopt the old membership's proposal.
  struct Dispatched {
    data::TermRecord proposal;
    // Only a partnered return uses ordinary acquisition on the original
    // directory. Keep its receipt identity across a lost PUT or OPEN reply.
    std::optional<state::NodeRegistration> original;
    data::NamespaceRevocations::Proof proof;
  };
  std::map<Key, Dispatched> unresolved;

  // OwnerRestart borrows the grant and membership reader. The route
  // waiter may disappear at any await, including after sending the PUT.
  struct Return {
    data::TermRecord before, proposal;
    std::unique_ptr<data::NodeGrant> grant;
    std::shared_ptr<data::BucketMembers> members;
    std::optional<data::OwnerRestart> restart;
    Return(data::TermRecord before, data::TermRecord proposal, std::unique_ptr<data::NodeGrant> grant,
        std::shared_ptr<data::BucketMembers> members)
        : before(std::move(before)), proposal(std::move(proposal)), grant(std::move(grant)),
          members(std::move(members)) {}
  };
  std::map<Key, std::shared_ptr<Return>> returning;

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

  // One reader for a registration and its settings, so that all shards share its reads.
  struct Readers {
    data::Member self;
    std::string instance;
    uint32_t ttl = 0, grace = 0;
    bool operator==(const Readers&) const = default;
  };
  Readers readers;
  std::shared_ptr<data::BucketMembers> reader;

  std::shared_ptr<data::BucketMembers> readMembers(data::NodeControl& control, const data::Member& self) {
    const auto& view = service.membership;
    data::BucketMembers::Observe observe;
#ifdef COWORKERD_DURABLE_CHANNEL_TEST
    observe = data::test::observeListing;
#endif
    auto ttl = view.grantedTtlSeconds ? view.grantedTtlSeconds : service.settings.ttlSeconds;
    auto grace = view.grantedTtlSeconds ? view.livenessGraceMs : service.settings.livenessGraceMs;
    if (Readers wanted{self, view.instance, ttl, grace}; !reader || readers != wanted) {
      reader = std::make_shared<data::BucketMembers>(
          *service.store, control.peers.bucket().format, self, ttl, grace,
          [this] { return anchor(); },
          std::move(observe), view.instance, control.retirements);
      readers = std::move(wanted);
    }
    return reader;
  }

  kj::Promise<void> scanHints(data::Shard shard, uint64_t epoch) {
    auto grant = co_await service.dataGrant(shard);
    if (current({shard.namespaceId, shard.number}) == epoch)
      co_await grant->scanAlarmHints(epoch);
  }

  // Sees to it that the shard gets an owner if it needs one. Returns the term
  // up to which its locators lead nowhere any more (§11): the one before the
  // latest, if that has a locator of its own, or the latest of a shard that
  // nobody uses. That one is released, and no alarm waits under it.
  // Everything of it was in the bucket before the mark, the hints too, and
  // the next request finds the shard by its key.
  // Sets `wanted` if the shard needed an owner. The next pass shows whether
  // it has one.
  kj::Promise<std::optional<uint64_t>> follow(data::AlarmLocator clue, data::Member self,
      data::LocatorStore& locators, bool& wanted) {
    auto control = service.dataControl.lock();
    KJ_REQUIRE(bool(control) && control->routes);
    // What serves here has confirmed its locator before.
    if (auto epoch = current({clue.shard.namespaceId, clue.shard.number})) co_return epoch - 1;
    auto grant = co_await service.dataGrant(clue.shard);
    if (auto epoch = current({clue.shard.namespaceId, clue.shard.number})) co_return epoch - 1;
    data::TermChecks checks;
    checks.live = [&] { return service.ownEpoch() == self.nodeEpoch; };
    auto terms = grant->terms(std::move(checks));
    co_await terms.checkMarker();
    if (!co_await terms.active(clue.shard)) co_return {};
    auto tip = co_await terms.tip(clue.shard);
    KJ_REQUIRE(!tip.damaged && tip.term && tip.term->number >= clue.shardEpoch, "missing locator history");
    if (tip.end && tip.end->kind == data::EndMark::RELEASED && !co_await alarmWaits(clue.shard)) {
      KJ_REQUIRE(service.ownEpoch() == self.nodeEpoch, "obsolete look at a released shard");
      co_return tip.term->number;
    }
    std::vector<data::Member> ordered;
    data::LocatorRecovery<decltype(terms)> recovery(terms, {
      [&](const data::Member& owner) { return data::ownerLost(ordered, owner); },
      [&](data::TermRecord latest) -> kj::Promise<void> {
        // The clue confers no rights. Use the normal route, including
        // directory receipts, predecessor finish and OPEN verification.
        if (grant->live()) co_await service.lookUp(latest.shard.namespaceId, latest.shard.number);
      },
      [&](data::AlarmLocator name) { return locators.locatorPresent(std::move(name)); }
    });
    std::optional<uint64_t> through;
    if (clue.shardEpoch == tip.term->number || co_await recovery.replacement(clue, tip.term))
      through = tip.term->number - 1;
    if (auto it = observed.find(tip.term->owner.nodeId); !tip.end && it != observed.end() &&
        tip.term->owner.nodeId != self.nodeId && it->second == std::to_string(tip.term->owner.nodeEpoch)) {
      // This node's own list shows the owner alive. Its loss starts a new pass.
      co_return through;
    }
    auto members = readMembers(*control, self);
    ordered = co_await members->read(clue.shard);
    wanted = true;
    co_await recovery.follow(std::move(clue), self);
    co_return through;
  }

  kj::Promise<bool> alarmWaits(const data::Shard& shard) {
    auto prefix = data::alarmsPrefix(shard);
    ListingProgress listing;
    std::string token;
    do {
      auto page = co_await service.store->listPage(prefix, 1, std::move(token));
      if (!page.objects.empty()) co_return true;
      listing.advance(page.nextToken);
      token = std::move(page.nextToken);
    } while (!token.empty());
    co_return false;
  }

  kj::Promise<void> considerIdle(data::Shard shard, data::Member self) {
    Key key{shard.namespaceId, shard.number};
    if (switching(key) || pending.contains(key)) co_return;
    auto grant = co_await service.dataGrant(shard);
    auto terms = grant->terms({});
    co_await terms.checkMarker();
    auto tip = co_await terms.tip(shard);
    auto& latest = tip.term;
    if (tip.damaged || tip.exhausted() || !grant->live() || service.ownEpoch() != self.nodeEpoch) co_return;
    if (pending.contains(key)) co_return;
    if (latest) {
      auto owner = observed.find(latest->owner.nodeId);
      if (latest->owner != self && owner != observed.end() &&
          owner->second == std::to_string(latest->owner.nodeEpoch) && !tip.end) {
        revisits.erase(key);
        co_return;
      }
    } else if (!unresolved.contains(key)) {
      // A forward alone cannot propose a first term.
      revisits.erase(key);
      co_return;
    }
    if (switching(key) || current(key)) co_return;
    // The node owns settlement. Drop only our waiter so a slow selection
    // cannot hold up this pass or the next locator search.
    (void)resolve(key, 0);
  }

  kj::Promise<bool> discover(uint32_t concurrency) {
    KJ_REQUIRE(service.eligible(), "alarm discovery requires live membership");
    const data::Member self{service.settings.nodeId, service.ownEpoch()};
    std::weak_ptr<const uint8_t> original = session;
    auto live = [&] { return !original.expired() && service.eligible() && service.ownEpoch() == self.nodeEpoch; };
    auto control = service.dataControl.lock();
    KJ_REQUIRE(bool(control) && control->revocations);
    bool left = false;  // for the next pass
    auto visit = [&](std::vector<data::Shard> page) -> kj::Promise<void> {
      auto work = [&]() -> kj::Promise<void> {
        while (!page.empty() && live()) {
          auto shard = std::move(page.back());
          page.pop_back();
          Key key{shard.namespaceId, shard.number};
          if (!revisits.contains(key)) continue;
          if (current(key)) {
            revisits.erase(key);
            continue;
          }
          // Keep a positive deletion visible after the grant lookup unwinds.
          auto watch = control->revocations->watch(key.first);
          try {
            co_await considerIdle(std::move(shard), self);
          } catch (kj::Exception& error) {
            if (!live()) co_return;
            if (!control->revocations->isNamespaceDeleted(key.first)) {
              left = true;
              service.taskFailed(kj::mv(error));
            }
          }
          if (live() && control->revocations->isNamespaceDeleted(key.first)) revisits.erase(key);
        }
      };
      kj::Vector<kj::Promise<void>> readers;
      for (size_t i = 0, n = std::min<size_t>(concurrency, page.size()); i < n; ++i)
        readers.add(work());
      co_await kj::joinPromises(readers.releaseAsArray());
    };
    auto locators = data::makeLocatorStore(*service.store, live);
    // The first clue of a shard decides for all of them in this pass.
    struct Clues {
      std::vector<data::AlarmLocator> names;
      uint64_t through = 0;
      bool decided = false;
    };
    std::map<Key, Clues> seen;
    size_t read = 0, old = 0;
    std::deque<data::AlarmLocator> queue;
    auto forget = [&](data::AlarmLocator name, uint64_t through) {
      if (name.shardEpoch > through) return;
      ++old;
      remove(std::move(name));
    };
    uint32_t active = 0;
    auto drain = [&]() -> kj::Promise<void> {
      ++active;
      KJ_DEFER(--active);
      while (!queue.empty() && live()) {
        auto clue = std::move(queue.front());
        queue.pop_front();
        try {
          Key key{clue.shard.namespaceId, clue.shard.number};
          auto& clues = seen.at(key);
          clues.names.push_back(clue);
          clues.through = (co_await follow(std::move(clue), self, *locators, left)).value_or(0);
          clues.decided = true;
          for (auto& name: std::exchange(clues.names, {})) forget(std::move(name), clues.through);
        } catch (kj::Exception& error) {
          left = true;
          service.taskFailed(kj::mv(error));
        }
      }
    };
    kj::TaskSet jobs(service);
    co_await data::discoverLostOwnerLocators(*locators,
        [&](const std::string& id, uint64_t epoch) {
      auto it = service.membership.members.find(id);
      return live() && (it == service.membership.members.end() || it->second.state != "active" ||
          it->second.epoch != std::to_string(epoch));
    }, [&](data::AlarmLocator clue) {
      Key key{clue.shard.namespaceId, clue.shard.number};
      ++read;
      // A takeover is per shard. Each obsolete clue has its own name,
      // including late PUTs after the predecessor check on OPEN.
      if (auto held = current(key)) return forget(std::move(clue), held - 1);
      if (auto [it, first] = seen.try_emplace(key); !first) {
        if (it->second.decided) forget(std::move(clue), it->second.through);
        else it->second.names.push_back(std::move(clue));
        return;
      }
      queue.push_back(std::move(clue));
      if (active < concurrency) jobs.add(drain());
    });
    if (!jobs.isEmpty()) co_await jobs.onEmpty();
    if (!live()) co_return true;
    service.log("alarm-discovery", "", 0, "\"locators\":" + std::to_string(read) +
        ",\"old\":" + std::to_string(old));
    // Snapshot before yielding. OPEN and new requests can modify the set.
    if (!revisits.empty()) {
      std::vector<data::Shard> batch;
      for (auto& [ns, number]: revisits) batch.push_back({ns, number});
      co_await visit(std::move(batch));
    }
    co_return left || !revisits.empty();
  }

  ShardRoute opened(const Key& key, const data::TermRecord& proposal, data::Takeover::Status status,
      const std::optional<data::TermRecord>& before, bool continues = false) {
    if (status == data::Takeover::WAITING)
      return ShardRoute::refuse(503, "DO_SHARD_WAITING", "waiting for the previous term to finish");
    if (status != data::Takeover::OPEN || current(key) != proposal.number)
      return ShardRoute::refuse(409, "DO_SHARD_EPOCH_MISMATCH", "the selected term could not open");
    unresolved.erase(key);
    revisits.erase(key);
    // The term that serves now has confirmed a locator of its own.
    if (before && before->number < proposal.number) remove(data::termLocator(*before));
    const uint64_t continuedFrom = continues ? before->number : 0;
    auto& self = proposal.owner;
    const std::string reason = proposal.number == 1 ? "first" : "takeover";
    // The kernel name and SQLite path follow the original opening.
    // Only O2 can carry them forward. Authority always uses the new term.
    auto dataEpoch = home(key);
    auto lastUsed = nowMs();
    if (continuedFrom) {
      auto& prior = service.held.at(key);
      lastUsed = prior.lastUsedMs;
      KJ_REQUIRE(prior.epoch == continuedFrom && prior.nodeEpoch == self.nodeEpoch && prior.dataEpoch == dataEpoch);
    }
    service.held[key] = {proposal.number, dataEpoch, self.nodeEpoch, realClockUnixMs(), reason, lastUsed};
    ++service.takeovers[reason];
    if (service.shardTaken) service.shardTaken(key.first, key.second, proposal.number, continuedFrom, dataEpoch);
    ShardRoute route;
    route.kind = ShardRoute::Kind::LOCAL;
    route.nodeId = self.nodeId;
    route.nodeEpoch = self.nodeEpoch;
    route.epoch = proposal.number;
    route.dataEpoch = dataEpoch;
    return route;
  }

  kj::Promise<ShardRoute> resume(Key key, std::shared_ptr<Return> attempt) {
    auto answer = co_await attempt->restart->run();
    auto it = returning.find(key);
    KJ_REQUIRE(it != returning.end() && it->second == attempt && attempt->grant->live(),
        "obsolete return attempt");
    // Only an unresolved PUT or an unfinished partner round needs the same attempt.
    if (!answer || answer->status == data::Takeover::OPEN ||
        (answer->status != data::Takeover::WAITING && !unresolved.contains(key))) {
      returning.erase(it);
    }
    if (!answer) {
      unresolved.erase(key);
      co_return ShardRoute::refuse(503, "DO_SHARD_WAITING", "previous owner released to a successor");
    }
    if (answer->status == data::Takeover::OPEN) monitor(key, std::move(attempt->grant), attempt->proposal);
    co_return opened(key, attempt->proposal, answer->status, attempt->before);
  }

  kj::Promise<ShardRoute> select(Key key, std::weak_ptr<const uint8_t> original, const char*& step,
      std::shared_ptr<data::RestoreGrant> restore = {}, unsigned reselections = 2, uint64_t expected = 0) {
    auto control = service.dataControl.lock();
    KJ_REQUIRE(bool(control) && control->revocations && control->routes,
        "incomplete shard authority");
    const auto& inputs = *control->routes;
    KJ_REQUIRE(!inputs.departure || inputs.departure->mayOpenOrOwnShard(), "closed shard admission");
    const auto& view = service.membership;
    const auto instance = view.instance;
    const data::Member self{service.settings.nodeId, service.ownEpoch()};
    data::Shard shard{key.first, key.second};
    KJ_REQUIRE(!instance.empty() && control->peers.ready(self));
    auto ticket = control->peers.ticket(self);
    auto live = [this, original, ticket, self, instance, control, key] {
      auto& view = service.membership;
      return !original.expired() && !ticket.expired() && !service.closing && service.eligible() &&
          (!control->routes->departure || control->routes->departure->mayOpenOrOwnShard()) &&
          service.ownEpoch() == self.nodeEpoch && view.instance == instance && control->peers.ready(self) &&
          !control->revocations->isNamespaceDeleted(key.first);
    };
    if (auto it = returning.find(key); it != returning.end()) {
      if (it->second->proposal.owner == self && it->second->proposal.instance == instance) {
        step = "resume";
        co_return co_await resume(key, it->second);
      }
      returning.erase(it);
    }
    std::unique_ptr<data::NodeGrant> grant;
    step = "grant";
    if (restore) grant = data::NodeGrant::forRestore(control, self, *service.store, live, std::move(restore));
    else grant = co_await service.dataGrant(shard);
    KJ_REQUIRE(live() && grant->live());
    auto members = readMembers(*control, self);
    data::NodeClaim claim{control->revocations,
        [this, key, live, self, instance](const data::TermRecord& candidate) {
      auto fence = service.ownerFenceThrough.find(key);
      return !live() || candidate.instance != instance || candidate.owner != self ||
          (fence != service.ownerFenceThrough.end() && candidate.number <= fence->second);
    }};
    claim.dispatched = [this, key](const data::TermRecord& term) {
      auto sent = unresolved.find(key);
      return sent != unresolved.end() && sent->second.proposal == term;
    };
    auto terms = grant->terms(members->bind(shard, claim.checks()));
    // R1. Never select fresh bytes while a sole-holder PUT may land.
    step = "receipts";
    for (auto& receipt: co_await grant->proposals()) {
      auto proof = control->revocations->begin(shard, receipt.number);
      auto replay = grant->terms(claim.checks(proof));
      auto outcome = co_await replay.propose(receipt, {});
      KJ_REQUIRE(live());
      if (outcome == data::TermStore::Creation::MATCH && receipt.owner == self) {
        unresolved.try_emplace(key, Dispatched{receipt, {}, proof});
      }
    }
    step = "tip";
    auto tip = co_await terms.tip(shard);
    KJ_REQUIRE(live());
    if (tip.damaged || tip.exhausted()) co_return ShardRoute::refuse(503, "DO_UNAVAILABLE",
        tip.damaged ? "damaged shard" : "exhausted shard");
    auto latest = tip.term;
    auto pendingPut = unresolved.find(key);
    if (pendingPut != unresolved.end()) {
      auto sent = pendingPut->second.proposal;
      if (sent.owner != self || sent.instance != instance || (latest && (latest->number > sent.number ||
          (latest->number == sent.number && (tip.end || *latest != sent))))) {
        unresolved.erase(pendingPut);
      } else if (!latest || latest->number < sent.number) {
        step = "replay";
        auto replay = grant->terms(claim.checks(pendingPut->second.proof));
        auto outcome = co_await replay.propose(sent, {});
        KJ_REQUIRE(live());
        if (outcome != data::TermStore::Creation::MATCH) {
          unresolved.erase(key);
          co_return ShardRoute::refuse(409, "DO_SHARD_EPOCH_MISMATCH", "lost proposal");
        }
        tip = co_await terms.tip(shard);
        latest = tip.term;
      }
    }
    if (expected) {
      auto sent = unresolved.find(key);
      if (sent == unresolved.end() || !latest || tip.end || latest->number != expected ||
          *latest != sent->second.proposal) co_return mismatch();
    }
    step = "membership";
    auto snapshot = co_await members->routingView(shard);
    if (latest && latest->owner != self) {
      // The drain marker can precede the release by the time it takes
      // to finish calls and publish their writes. No event has been sent.
      step = "release";
      co_await data::awaitRelease(tip, snapshot, [&](unsigned ms) -> kj::Promise<void> {
        co_await service.timer.afterDelay(ms * kj::MILLISECONDS);
        KJ_REQUIRE(live() && grant->live(), "expired during maintenance");
        tip = co_await terms.tip(shard);
        snapshot = co_await members->routingView(shard);
        KJ_REQUIRE(live() && grant->live(), "expired maintenance view");
      });
      latest = tip.term;
    }
    auto& ordered = snapshot.participants;
    KJ_REQUIRE(live() && !ordered.empty() && ordered.size() <= UINT32_MAX);
    // Placement uses the complete bucket view. If an address or peer
    // registration lags it, refresh through the normal membership reader
    // once. Never trim the proposed partner list to the address cache.
    if (inputs.refreshMembers && std::any_of(ordered.begin(), ordered.end(), [&](const data::Member& m) {
      auto it = view.members.find(m.nodeId);
      return it == view.members.end() || it->second.epoch != std::to_string(m.nodeEpoch);
    })) {
      step = "refresh";
      co_await inputs.refreshMembers();
      KJ_REQUIRE(live() && grant->live(), "expired during member refresh");
    }
    data::NodeFinish finish{service.timer, inputs.finishTimeout,
      [control](const std::string& id) { return control->port.dataPeer(id); }};
    auto returnWork = [&] {
      // The writers of an earlier registration ended and the inventory was
      // rebuilt before this one was installed (LogSide::restoreOwners).
      // Settlement only checks that the inventory is this registration's.
      data::OwnerRestart::Work work;
      work.stop = [control, live, key](const data::TermRecord&) {
        KJ_REQUIRE(live() && !control->openings.contains(key),
            "previous writer is still active");
      };
      work.settle = [owner = grant.get()](data::TermRecord prior) {
        return owner->settlePreviousWriters(std::move(prior));
      };
      work.policy = data::writerPolicy(grant->registration());
      return work;
    };
    auto selected = selectOwner(tip, snapshot);
    if (!selected) co_return ShardRoute::refuse(503, "DO_SHARD_WAITING", "no able shard owner");
    if (*selected != self) {
      auto number = latest && !tip.end && latest->owner == *selected ? latest->number : 0;
      co_return forward(view, *selected, number);
    }
    // A protected return can stall after its taken mark. Retain the
    // directory checks on a subsequent attempt to finish that handover.
    bool restart = latest && latest->owner.nodeId == self.nodeId && latest->owner != self &&
        (!tip.end || (!latest->partners.empty() && tip.end->kind == data::EndMark::TAKEN &&
            tip.end->writer == self));
    std::optional<state::NodeRegistration> originalOwner;
    data::TermRecord proposal;
    auto pending = unresolved.find(key);
    if (latest && !tip.end && latest->owner == self && pending != unresolved.end()) {
      KJ_REQUIRE(pending->second.proposal == *latest && latest->instance == instance,
          "unrelated local term");
      originalOwner = pending->second.original;
      claim.candidate = pending->second.proof;
      proposal = *latest;
    } else {
      if (latest && !tip.end && latest->owner == self) {
        // O4. A dropped term in this process must not reopen from memory.
        KJ_REQUIRE(!control->openings.contains(key) && latest->instance == instance, "unrelated dropped owner");
        data::Term prior{latest->number};
        auto fence = control->revocations->hold(shard, prior);
        control->revocations->revokeTerm(shard, prior);
        step = "handover";
        auto proof = co_await grant->handover(*latest, data::NodeGrant::HandoverMode::DROPPED);
        step = "inventory";
        auto inventory = co_await control->port.departureInventory(self);
        auto stopped = [&] {
          return live() && grant->live() && !control->openings.contains(key) &&
              control->revocations->isRevoked(shard, prior);
        };
        data::RetainedPublisher publisher{*grant, *latest, proof, data::writerPolicy(grant->registration()),
            [&](std::function<kj::Promise<void>()> send) -> kj::Promise<void> {
          co_await terms.checkMarker();
          KJ_REQUIRE(!(co_await terms.declaredLost(self.nodeId)), "retired dropped owner");
          auto now = co_await terms.tip(shard);
          KJ_REQUIRE(stopped() && !now.damaged && !now.end && now.term == latest &&
              !tip.validator.empty() && now.validator == tip.validator, "lost dropped owner");
          co_await send();
        }};
        step = "publish";
        co_await publisher.publishDatabases(inventory.retained);
        step = "verify";
        co_await proof.verify(*latest);
        KJ_REQUIRE(stopped(), "expired dropped term handover");
        step = "end";
        tip = co_await terms.end(*latest, data::EndMark::CONTINUED, true);
        if (tip.damaged || !tip.end || tip.end->writer != self || tip.term != latest)
          co_return ShardRoute::refuse(409, "DO_SHARD_EPOCH_MISMATCH", "term ended elsewhere");
      }
      if (restart) {
        if (!inputs.directory || !inputs.departure || control->restoredAt.expired())
          co_return ShardRoute::refuse(503, "DO_SHARD_WAITING", "owner recovery is pending");
        if (!latest->partners.empty()) originalOwner = state::NodeRegistration{
            latest->owner.nodeId, latest->instance, latest->owner.nodeEpoch};
      }
      auto previous = latest ? latest->number : 0;
      if (previous >= UINT32_MAX) {
        if (control->waits) control->waits->observeChain(shard, data::ShardWaitTracker::Chain::EXHAUSTED);
        co_return ShardRoute::refuse(503, "DO_UNAVAILABLE", "exhausted shard");
      }
      auto policy = data::quorum(ordered.size(), inputs.policy.partners, inputs.policy.confirmations);
      proposal = {shard, previous + 1, self, instance, termNonce(),
          data::choosePartners(ordered, self.nodeId, {}, policy.partners), policy.confirmations};
    }
    claim.begin(proposal);
    if (originalOwner) {
      // Recheck both receipts even when OPEN already exists. takeOver
      // checks the latest term, release and partner answers. No local
      // upload proof or cached writer can stand in for that round.
      state::NodeRegistration current{self.nodeId, instance, self.nodeEpoch};
      auto& directory = inputs.directory;
      KJ_REQUIRE(bool(directory) && inputs.departure && !control->restoredAt.expired(),
          "missing partnered startup inventory");
      step = "directory";
      KJ_REQUIRE(co_await directory->newest(self.nodeId) == current, "obsolete returning registration");
      KJ_REQUIRE(!(co_await directory->retired(self.nodeId)), "retired returning owner");
      KJ_REQUIRE(directory->boundNodeId() == self.nodeId && directory->recorded(*originalOwner) &&
          directory->recorded(current) && live() && grant->live(), "unverified partnered return");
    }
    claim.selection = std::move(ordered);
    claim.sending = [this, key, original, originalOwner, proof = claim.candidate](
        const data::TermRecord& proposal, bool sending) {
      KJ_REQUIRE(!original.expired(), "obsolete selection");
      if (sending) {
        auto [it, fresh] = unresolved.emplace(key, Dispatched{proposal, originalOwner, proof});
        KJ_REQUIRE(fresh || it->second.proposal == proposal,
            "concurrent term create");
      } else if (auto it = unresolved.find(key); it != unresolved.end() && it->second.proposal == proposal) {
        unresolved.erase(it);
      }
    };
    if (restart && !originalOwner) {
      auto work = returnWork();
      auto attempt = std::make_shared<Return>(*latest, proposal, std::move(grant), std::move(members));
      attempt->restart.emplace(*attempt->grant, *attempt->members, std::move(claim), std::move(finish),
          *inputs.directory, state::NodeRegistration{self.nodeId, instance, self.nodeEpoch},
          *inputs.departure, *latest, proposal, std::move(work), inputs.policy);
      KJ_REQUIRE(returning.emplace(key, attempt).second);
      step = "resume";
      co_return co_await resume(key, std::move(attempt));
    }
    step = "acquire";
    auto answer = co_await grant->acquire(*members, std::move(claim), std::move(finish), proposal, inputs.policy);
    KJ_REQUIRE(live());
    // A departing registration can disappear between S2 and the
    // conditional create. INELIGIBLE sent no proposal. Re-read both
    // sources in the same flight, before any request has been sent.
    if (answer.status == data::Takeover::INELIGIBLE && reselections && !grant->restoring() &&
        tip.end && tip.end->kind == data::EndMark::RELEASED && !unresolved.contains(key))
      co_return co_await select(key, original, step, {}, reselections - 1);
    if (answer.status == data::Takeover::OPEN) monitor(key, std::move(grant), proposal);
    co_return opened(key, proposal, answer.status, latest);
  }

  // Cancel before the maps and session used by settle() are destroyed.
  kj::TaskSet selections{service};
};

kj::Promise<std::optional<int64_t>> DurableShards::restoreDatabase(catalog::CatalogSource& source,
    data::RestoreWorkers& workers, std::string tenant, std::string database, std::string destination,
    std::string operation) {
  auto control = dataControl.lock();
  KJ_REQUIRE(bool(control) && routes && eligible() && restoring.insert(destination).second,
      "restore unavailable or in progress");
  KJ_DEFER(restoring.erase(destination));
  auto watch = control->revocations->watch(destination);
  auto grant = co_await data::RestoreGrant::bind(control->dispatch.checkedReader(), control->tenants,
      source, std::move(tenant), std::move(database), destination, std::move(operation));
  auto shard = grant->shard();
  Key key{destination, shard.number};
  const data::Member local{settings.nodeId, ownEpoch()};
  auto ticket = control->peers.ticket(local);
  auto live = [this, local, ticket, control, shard] {
    return !ticket.expired() && eligible() && ownEpoch() == local.nodeEpoch &&
        !control->revocations->isNamespaceDeleted(shard.namespaceId) &&
        (!control->routes->departure || control->routes->departure->mayOpenOrOwnShard());
  };
  KJ_REQUIRE(live() && (co_await waitForAtomic()).kind != ShardRoute::Kind::REFUSE && live());
  auto number = routes->current(key);
  if (!number) {
    auto selected = co_await routes->reserve(grant);
    if (selected.kind == ShardRoute::Kind::FORWARD) co_return std::nullopt;
    KJ_REQUIRE(selected.kind == ShardRoute::Kind::LOCAL && selected.nodeEpoch == local.nodeEpoch,
        "restore shard unavailable");
    number = selected.epoch;
  }
  KJ_REQUIRE(number && live() && routes->current(key) == number, "lost restore route");
  auto owner = data::NodeGrant::forRestore(control, local, *store, live, std::move(grant));
  co_return co_await owner->copyRestore(workers, number);
}

void DurableShards::monitorRestored(std::unique_ptr<data::NodeGrant> grant, const data::TermRecord& open) {
  KJ_REQUIRE(bool(routes) && grant && grant->live());
  routes->monitor({open.shard.namespaceId, open.shard.number}, std::move(grant), open);
}

void DurableShards::useDataRoutes() {
  KJ_REQUIRE(!routes && !readOnly && held.empty() && !dataControl.expired());
  routes = std::make_unique<Registered>(*this);
}

}  // namespace coworkerd
