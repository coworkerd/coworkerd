#include "shard-routes.h"
#include "node-grant.h"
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
    // Always read the winning record, including on a refused forward.
    // Never repair a hint or grant a term on the caller's behalf.
    data::BucketTerms<ObjectStore, data::TermCodecs> terms(*store, {format}, shard, self, std::move(checks));
    auto latest = co_await terms.latest(shard);
    bool released = false;
    std::optional<data::Start> start;
    if (latest) {
      released = (co_await terms.release(shard, latest->number)).has_value();
      start = co_await terms.start(shard, latest->number);
    }

    // The receiving host checks the authoritative membership and term.
    // A newer registration or an undecided start must get a designation
    // (epoch zero), never an assertion that it already holds the OPEN.
    auto order = candidates(shard.namespaceId, shard.number);
    if (order.empty())
      co_return ShardRoute::refuse(503, "DO_UNAVAILABLE", "no member that runs durable processes can own the shard");
    std::vector<data::Member> members;
    for (auto& id: order) {
      const auto& text = membership.members.at(id).epoch;
      auto epoch = std::strtoull(text.c_str(), nullptr, 10);
      KJ_REQUIRE(epoch && std::to_string(epoch) == text, "invalid member epoch");
      members.push_back({id, epoch});
    }
    if (!latest) co_return forward(membership, members.front(), 0);
    auto& previous = latest->owner;
    auto active = data::memberEpoch(members, previous.nodeId);
    if (active && !released) {
      KJ_REQUIRE(*active >= previous.nodeEpoch, "obsolete owner registration");
      auto term = *active == previous.nodeEpoch && start == data::Start::OPEN ? latest->number : 0;
      co_return forward(membership, {previous.nodeId, *active}, term);
    }
    if (!active) {
      order.push_back(previous.nodeId);
      order = rendezvousOrder(shard.namespaceId + "/" + std::to_string(shard.number), order);
    }
    co_return forward(membership, data::successor(order, previous.nodeId, members).value(), 0);
  };
}

// These objects never leave CONTROL. The holder of a successful OPEN
// lives in NodeControl, not in a route cache or in a waiting request.
struct DurableShards::Registered final: Routes {
  explicit Registered(DurableShards& owner): service(owner) {
    auto control = service.dataControl.lock();
    KJ_REQUIRE(bool(control));
    control->alarms.useRegisteredAlarms(
        [this](uint32_t concurrency) { return discover(concurrency); },
        [this](std::string ns, uint32_t number, uint64_t term) {
          return scanHints({std::move(ns), number}, term);
        });
  }

  uint64_t current(const Key& key) const override {
    auto control = service.dataControl.lock();
    if (!control || !service.eligible() ||
        (control->routes && control->routes->departure && !control->routes->departure->mayOpenOrOwnShard()) ||
        !control->peers.ready({service.settings.nodeId, service.ownEpoch()})) return 0;
    auto number = control->heldTerm({key.first, key.second});
    auto fence = service.ownerFenceThrough.find(key);
    return fence == service.ownerFenceThrough.end() || number > fence->second ? number : 0;
  }

  void membersChanged() override {
    // A heartbeat timestamp alone does not require a fresh LIST for
    // every shard. The address cache can wake a check but cannot select
    // a partner. Each binding rereads complete ordered bucket membership.
    std::map<std::string, std::string> active;
    for (auto& [id, member]: service.membership.members)
      if (member.state == "active" && member.durableProcesses) active.emplace(id, member.epoch);
    if (active == observed) return;
    // A registration can disappear before its term gets a locator.
    // A peer disconnect or a new address alone cannot trigger takeover.
    if (std::any_of(observed.begin(), observed.end(), [&](auto& prior) {
      auto member = active.find(prior.first);
      return member == active.end() || member->second != prior.second;
    })) {
      scanShards = true;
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

  void fence(const Key& key, uint64_t through) override {
    auto it = serving.find(key);
    if (it != serving.end() && it->second->binding->winner().number <= through) serving.erase(it);
    if (auto control = service.dataControl.lock())
      control->fenceOpening({key.first, key.second}, through);
  }

  void drop() override {
    session = std::make_shared<const uint8_t>();
    observed.clear();
    scanShards = true;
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
    auto retirement = data::makeRetirementStore(objects, format);
    data::DepartureAuthority authority(*node->routes->directory, *retirement,
        {self.nodeId, instance, self.nodeEpoch}, node->retirements, leased,
        [node, self] { node->ended(self.nodeEpoch); });
    auto departure = std::make_shared<data::DepartureSession>(
        objects, format, *node->routes->departure, *retirement);
    data::StopPlan plan{self, data::StopReason::MAINTENANCE, {}, {}, {}};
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
    auto active = [&](std::string id) -> kj::Promise<bool> {
      auto watch = node->revocations->watch(id);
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
    std::set<Key> confirmed;
    data::DepartureWork work{
      .stopOwners = [&] { node->stopOwners(); },
      .stopConfirming = [&](const data::TermRecord& term) { node->stopConfirming(term); },
      .settleAndFreeze = [&] { return node->freezeOwners(self); },
      .closePartner = [&] { return node->port.departPartner(self, data::PartnerDeparture::CLOSE); },
      .settlePartner = [&] { return node->port.departPartner(self, data::PartnerDeparture::SETTLE); },
      .drainPartner = [&] { return node->port.departPartner(self, data::PartnerDeparture::UPLOAD); },
      .active = active,
      .reclaim = [&](std::string id) -> kj::Promise<void> {
        auto watch = node->revocations->watch(id);
        node->dispatch.noticeDeletion(id);
        co_await node->port.reclaimOwners(self, std::move(id));
      },
      .handover = [&](data::TermRecord old) -> kj::Promise<data::Handover> {
        auto held = co_await grant(old.shard);
        co_return co_await held->handover(std::move(old));
      },
      .publish = [&](data::TermRecord old, const data::Handover& index,
          const data::OwnerInventory& inventory, data::PublicationSend send) -> kj::Promise<void> {
        auto held = co_await grant(old.shard);
        data::RetainedPublisher publisher{*held, old, index,
            data::writerPolicy(held->registration()), std::move(send)};
        co_await publisher.publishRoots(inventory);
      },
      .notify = [&](data::Member owner, std::optional<uint64_t> by) {
        return node->port.notifyOwner(self, std::move(owner), by);
      },
      .terms = [&](const data::Shard& shard) {
        data::TermChecks checks;
        checks.live = leased;
        checks.marker = [&] { return node->peers.check(self); };
        checks.active = [&, shard]() -> kj::Promise<bool> {
          if (!co_await active(shard.namespaceId)) co_return false;
          auto held = co_await grant(shard);
          co_return held->live();
        };
        checks.retirements = node->retirements;
        return std::make_unique<data::BucketTerms<ObjectStore, data::TermCodecs>>(
            objects, data::TermCodecs{format}, shard, self, std::move(checks));
      },
      .clock = [] { return realClockUnixMs(); },
      .released = [&](const data::TermRecord& term) {
        Key key{term.shard.namespaceId, term.shard.number};
        auto entry = service.held.find(key);
        if (entry != service.held.end() && entry->second.epoch == term.number &&
            confirmed.insert(key).second) ++result.written;
      }
    };
    co_await node->peers.check(self);
    co_await departure->run(std::move(plan), authority, std::move(work));
  }

  kj::Promise<ShardRoute> reserve(std::shared_ptr<data::RestoreGrant> grant) override {
    auto shard = grant->shard();
    Key key{shard.namespaceId, shard.number};
    KJ_REQUIRE(!current(key) && !pending.contains(key), "restore route already opening");
    return select(key, session, std::move(grant));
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
  // The same connection history follows successive OPENs of one
  // registration. Cancel the task before destroying any of its borrows.
  struct Serving {
    Registered& routes;
    Key key;
    std::unique_ptr<data::NodeGrant> grant;
    std::unique_ptr<data::BucketMembers> members;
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
            return !original.expired() && !ticket.expired() && grant->live() &&
                routes.service.membership.instance == instance && (!departure || departure->mayOpenOrOwnShard()) &&
                !claim.revocations->isNamespaceDeleted(key.first);
          }),
          claim{node->revocations, [this, instance = open.instance, self = open.owner](const auto& term) {
            return !live() || term.instance != instance || term.owner != self || fenced(term.number);
          }},
          schedule(open.shard, open.owner, {
            live,
            [this](uint64_t number) { return fenced(number); },
            {}, {},  // Registered routes already own idle and foreground acquisition.
            [this](auto prior, data::Takeover answer, uint64_t epoch) {
              if (answer.status != data::Takeover::OPEN) return;
              const auto& next = binding->winner();
              KJ_REQUIRE(prior.has_value() && next.previousTerm == prior->number && next.number == answer.candidate &&
                  next.owner.nodeEpoch == epoch && routes.current(key) == next.number,
                  "obsolete partner change");
              routes.opened(key, next, answer.status);
              adopt(next);
            },
            [this](std::optional<uint64_t> ms) {
              return routes.service.timer.afterDelay(ms.value_or(1000) * kj::MILLISECONDS);
            },
            [] { return termNonce(); }, [] { return realClockUnixMs(); },
            [this](const kj::Exception& failure) { routes.service.taskFailed(failure.clone()); }
          }),
          links(open, r.service.membership, [this]() -> uint64_t {
            return (routes.service.timer.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS;
          }, [this] { schedule.peerChanged(); }, node->routes->policy) {
      adopt(open);
      running = schedule.run().eagerlyEvaluate(nullptr);
    }

    bool fenced(uint64_t number) const {
      auto it = routes.service.ownerFenceThrough.find(key);
      return (it != routes.service.ownerFenceThrough.end() && number <= it->second) ||
          (!claim.revocations->valid(servingProof, {key.first, key.second}, {data::WRITE_GENERATION, number}) &&
           !claim.revocations->valid(claim.candidate, {key.first, key.second}, {data::WRITE_GENERATION, number}));
    }
    void adopt(const data::TermRecord& open) {
      servingProof = claim.revocations->begin(open.shard, {data::WRITE_GENERATION, open.number});
      claim.candidate = open.number == UINT64_MAX ? nullptr :
          claim.revocations->begin(open.shard, {data::WRITE_GENERATION, open.number + 1});
      binding = data::NodePartners::bind(*grant, *members, claim, links);
      schedule.adopt(open, links, binding);
    }
  };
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
    data::TermRecord proposal;
    std::unique_ptr<data::NodeGrant> grant;
    std::unique_ptr<data::BucketMembers> members;
    std::optional<data::OwnerRestart> restart;
    Return(data::TermRecord proposal, std::unique_ptr<data::NodeGrant> grant,
        std::unique_ptr<data::BucketMembers> members)
        : proposal(std::move(proposal)), grant(std::move(grant)), members(std::move(members)) {}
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

  std::unique_ptr<data::BucketMembers> readMembers(data::NodeControl& control, const data::Member& self) {
    const auto& view = service.membership;
    const auto& inputs = *control.routes;
    auto ttl = view.grantedTtlSeconds ? view.grantedTtlSeconds : service.settings.ttlSeconds;
    auto grace = view.grantedTtlSeconds ? view.livenessGraceMs : service.settings.livenessGraceMs;
    return std::make_unique<data::BucketMembers>(
        *service.store, control.peers.bucket().format, self, ttl, grace,
        [this] { return anchor(); },
        [observe = inputs.observeListing](const ObjectListing& listing)
            -> kj::Promise<std::vector<data::RestartMark>> {
      if (observe) co_await observe(listing);
      co_return data::readRestartMarks(listing);
    }, view.instance, control.retirements);
  }

  kj::Promise<void> scanHints(data::Shard shard, uint64_t epoch) {
    auto grant = co_await service.dataGrant(shard);
    if (current({shard.namespaceId, shard.number}) == epoch)
      co_await grant->scanAlarmHints({data::WRITE_GENERATION, epoch});
  }

  kj::Promise<void> follow(data::AlarmLocator clue, data::Member self, data::LocatorStore& locators) {
    auto control = service.dataControl.lock();
    KJ_REQUIRE(bool(control) && control->routes);
    auto grant = co_await service.dataGrant(clue.shard);
    data::TermChecks checks;
    checks.live = [&] { return service.ownEpoch() == self.nodeEpoch; };
    auto terms = grant->terms(std::move(checks));
    co_await terms.checkMarker();
    auto members = readMembers(*control, self);
    auto ordered = co_await members->read(clue.shard);
    data::LocatorRecovery<decltype(terms)> recovery(terms, {
      [&](const data::Member& owner) { return data::ownerLost(ordered, owner); },
      [&](data::TermRecord latest) -> kj::Promise<void> {
        // The clue confers no rights. Use the normal route, including
        // directory receipts, predecessor finish and OPEN verification.
        if (grant->live()) co_await service.route(latest.shard.namespaceId, latest.shard.number);
      },
      [&](data::AlarmLocator name) { return locators.locatorPresent(std::move(name)); }
    });
    co_await recovery.follow(std::move(clue), self);
  }

  bool scanShards = true;

  kj::Promise<void> considerIdle(data::Shard shard, data::Member self) {
    auto grant = co_await service.dataGrant(shard);
    auto terms = grant->terms({});
    co_await terms.checkMarker();
    auto latest = co_await terms.latest(shard);
    if (!latest || !grant->live() || service.ownEpoch() != self.nodeEpoch) co_return;
    auto owner = observed.find(latest->owner.nodeId);
    if (owner != observed.end() && owner->second == std::to_string(latest->owner.nodeEpoch) &&
        !(co_await terms.release(shard, latest->number))) co_return;
    // The ordinary route rereads the bucket membership, checks the
    // successor's rank and joins any concurrent foreground acquisition.
    if (!grant->live() || service.ownEpoch() != self.nodeEpoch) co_return;
    auto route = co_await service.route(shard.namespaceId, shard.number);
    if (route.kind == ShardRoute::Kind::REFUSE) scanShards = true;
  }

  kj::Promise<void> discover(uint32_t concurrency) {
    KJ_REQUIRE(service.eligible(), "alarm discovery requires live membership");
    const data::Member self{service.settings.nodeId, service.ownEpoch()};
    std::weak_ptr<const uint8_t> original = session;
    auto live = [&] { return !original.expired() && service.eligible() && service.ownEpoch() == self.nodeEpoch; };
    auto locators = data::makeLocatorStore(*service.store, live);
    std::set<Key> seen;
    std::deque<data::AlarmLocator> queue;
    uint32_t active = 0;
    auto drain = [&]() -> kj::Promise<void> {
      ++active;
      KJ_DEFER(--active);
      while (!queue.empty() && live()) {
        auto clue = std::move(queue.front());
        queue.pop_front();
        try {
          co_await follow(std::move(clue), self, *locators);
        } catch (kj::Exception& error) {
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
      if (current(key) || !seen.insert(key).second) return;
      queue.push_back(std::move(clue));
      if (active < concurrency) jobs.add(drain());
    });
    if (!jobs.isEmpty()) co_await jobs.onEmpty();
    if (!live() || !std::exchange(scanShards, false)) co_return;
    KJ_ON_SCOPE_FAILURE(scanShards = true);
    co_await data::visitShardGroups(*service.store, live, [&](std::vector<data::Shard> page) -> kj::Promise<void> {
      auto work = [&]() -> kj::Promise<void> {
        while (!page.empty() && live()) {
          auto shard = std::move(page.back());
          page.pop_back();
          if (current({shard.namespaceId, shard.number})) continue;
          try {
            co_await considerIdle(std::move(shard), self);
          } catch (kj::Exception& error) {
            scanShards = true;
            service.taskFailed(kj::mv(error));
          }
        }
      };
      kj::Vector<kj::Promise<void>> readers;
      for (size_t i = 0, n = std::min<size_t>(concurrency, page.size()); i < n; ++i)
        readers.add(work());
      co_await kj::joinPromises(readers.releaseAsArray());
    });
  }

  static kj::Promise<void> writeHint(DurableShards& service, std::string key, std::string bytes) {
    try {
      co_await service.store->put(std::move(key), std::move(bytes));
      ++service.hintsWritten;
    } catch (const kj::Exception& error) {
      ++service.hintFailures;
      std::cerr << "[do-shard] hint write failed node=" << service.settings.nodeId
                << " error=" << error.getDescription().cStr() << std::endl;
    }
  }

  ShardRoute opened(const Key& key, const data::TermRecord& proposal, data::Takeover::Status status) {
    if (status == data::Takeover::WAITING)
      return ShardRoute::refuse(503, "DO_SHARD_WAITING", "waiting for the previous term to finish");
    if (status != data::Takeover::OPEN || current(key) != proposal.number)
      return ShardRoute::refuse(409, "DO_SHARD_EPOCH_MISMATCH", "the selected term could not open");
    unresolved.erase(key);
    auto& self = proposal.owner;
    auto& reason = proposal.reason;
    service.held[key] = {proposal.number, proposal.number, self.nodeEpoch, proposal.acquiredAtUnixMs, reason};
    // The namespace API displays this hint. Route selection still reads
    // the winning term, its start and release, never the hint.
    auto bytes = "{\"epoch\":" + json::quote(std::to_string(proposal.number)) + ",\"nodeId\":" + json::quote(self.nodeId) +
        ",\"nodeEpoch\":" + json::quote(std::to_string(self.nodeEpoch)) + ",\"released\":false,\"writtenAtUnixMs\":" +
        std::to_string(realClockUnixMs()) + "}";
    service.tasks.add(writeHint(service, data::key(data::OwnerHint{proposal.shard}), std::move(bytes)));
    ++service.takeovers[reason];
    if (service.shardTaken) service.shardTaken(key.first, key.second, proposal.number);
    ShardRoute route;
    route.kind = ShardRoute::Kind::LOCAL;
    route.nodeId = self.nodeId;
    route.nodeEpoch = self.nodeEpoch;
    route.epoch = route.dataEpoch = proposal.number;
    return route;
  }

  kj::Promise<ShardRoute> resume(Key key, std::shared_ptr<Return> attempt) {
    auto answer = co_await attempt->restart->run();
    auto it = returning.find(key);
    KJ_REQUIRE(it != returning.end() && it->second == attempt && attempt->grant->live(),
        "obsolete return attempt");
    // If a competing proposal won during create, rerun the same holder
    // to prove and release the old prefix before selecting its successor.
    if (!answer || answer->status == data::Takeover::OPEN ||
        (answer->status != data::Takeover::WAITING && answer->status != data::Takeover::SUPERSEDED &&
            !unresolved.contains(key))) {
      returning.erase(it);
    }
    if (!answer) {
      unresolved.erase(key);
      co_return ShardRoute::refuse(503, "DO_SHARD_WAITING", "previous owner released to a successor");
    }
    if (answer->status == data::Takeover::OPEN) monitor(key, std::move(attempt->grant), attempt->proposal);
    co_return opened(key, attempt->proposal, answer->status);
  }

  kj::Promise<ShardRoute> select(Key key, std::weak_ptr<const uint8_t> original,
      std::shared_ptr<data::RestoreGrant> restore = {}) {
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
      return !original.expired() && !ticket.expired() && service.eligible() &&
          (!control->routes->departure || control->routes->departure->mayOpenOrOwnShard()) &&
          service.ownEpoch() == self.nodeEpoch && view.instance == instance && control->peers.ready(self) &&
          !control->revocations->isNamespaceDeleted(key.first);
    };
    if (auto it = returning.find(key); it != returning.end()) {
      if (it->second->proposal.owner == self && it->second->proposal.instance == instance)
        co_return co_await resume(key, it->second);
      returning.erase(it);
    }
    std::unique_ptr<data::NodeGrant> grant;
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
    auto terms = grant->terms(claim.checks());
    auto latest = co_await terms.latest(shard);
    KJ_REQUIRE(live());
    auto pendingPut = unresolved.find(key);
    if (pendingPut != unresolved.end()) {
      auto& sent = pendingPut->second.proposal;
      KJ_REQUIRE(latest.has_value() && latest->number >= sent.number, "unanswered term create");
      if (latest->number > sent.number || latest->owner != self || latest->instance != instance) {
        unresolved.erase(pendingPut);
      } else {
        KJ_REQUIRE(*latest == sent, "different local proposal");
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
    auto ordered = co_await members->read(shard);
    KJ_REQUIRE(live() && !ordered.empty() && ordered.size() <= UINT32_MAX);
    // Placement uses the complete bucket view. If an address or peer
    // registration lags it, refresh through the normal membership reader
    // once. Never trim the proposed partner list to the address cache.
    if (inputs.refreshMembers && std::any_of(ordered.begin(), ordered.end(), [&](const data::Member& m) {
      auto it = view.members.find(m.nodeId);
      return it == view.members.end() || it->second.epoch != std::to_string(m.nodeEpoch);
    })) {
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
    if (latest && !start && latest->owner != self && inputs.directory && inputs.departure) {
      // The successor cannot get past a sole OPEN until its holder
      // returns. Follow only decided VOID links. Never decide a start
      // on behalf of the successor or use a locator as an upload grant.
      auto cursor = *latest;
      while (cursor.previousTerm) {
        auto prior = co_await terms.previous(shard, cursor.number);
        KJ_REQUIRE(prior.has_value() && prior->shard == shard && prior->number == cursor.previousTerm &&
            prior->owner == cursor.previousOwner, "inconsistent predecessor");
        auto opened = co_await terms.start(shard, prior->number);
        if (opened == data::Start::VOID) {
          cursor = std::move(*prior);
          continue;
        }
        if (opened == data::Start::OPEN && prior->owner.nodeId == self.nodeId &&
            prior->owner.nodeEpoch < self.nodeEpoch && prior->partners.empty() &&
            !(co_await terms.release(shard, prior->number))) {
          KJ_REQUIRE(live() && grant->live());
          data::OwnerRestart holder(*grant, *members, claim, finish, *inputs.directory,
              {self.nodeId, instance, self.nodeEpoch}, *inputs.departure, *prior,
              std::nullopt, returnWork(), inputs.policy);
          auto answer = co_await holder.run();
          KJ_REQUIRE(!answer && live() && grant->live(), "obsolete sole-holder return");
        }
        break;
      }
    }
    bool retry = latest && !released && latest->owner == self;
    bool restart = false;
    std::optional<state::NodeRegistration> originalOwner;
    data::TermRecord proposal;
    if (retry) {
      // Re-read the actual winning bytes, including the original nonce
      // and partner policy. Neither a join nor a retry changes them.
      auto found = unresolved.find(key);
      KJ_REQUIRE(found != unresolved.end() && found->second.proposal == *latest &&
          latest->instance == instance && start != data::Start::VOID, "unrelated or closed local term");
      originalOwner = found->second.original;
      claim.candidate = found->second.proof;
      KJ_REQUIRE(latest->reason != "restart" || originalOwner, "missing returning holder");
      proposal = *latest;
    } else {
      auto selected = ordered.front();
      if (latest) {
        auto previous = latest->owner;
        auto active = data::memberEpoch(ordered, previous.nodeId);
        if (active && !released) {
          if (previous.nodeId != self.nodeId) {
            auto destination = *active == previous.nodeEpoch && start == data::Start::OPEN ? latest->number : 0;
            co_return forward(view, {previous.nodeId, *active}, destination);
          }
          if (*active != self.nodeEpoch || previous.nodeEpoch >= self.nodeEpoch ||
              start != data::Start::OPEN || !inputs.directory || !inputs.departure ||
              control->restoredAt.expired())
            co_return ShardRoute::refuse(503, "DO_SHARD_WAITING", "owner recovery is pending");
          restart = true;
          if (!latest->partners.empty())
            originalOwner = state::NodeRegistration{previous.nodeId, latest->instance, previous.nodeEpoch};
          selected = self;
        } else {
          std::vector<std::string> ids;
          for (auto& member: ordered) ids.push_back(member.nodeId);
          if (!active) ids.push_back(previous.nodeId);
          auto order = rendezvousOrder(key.first + "/" + std::to_string(key.second), ids);
          selected = data::successor(order, previous.nodeId, ordered).value();
        }
      }
      if (selected != self) co_return forward(view, selected, 0);
      auto previous = latest ? latest->number : 0;
      KJ_REQUIRE(previous < UINT64_MAX);
      auto policy = data::quorum(ordered.size(), inputs.policy.partners, inputs.policy.confirmations);
      proposal = {shard, previous + 1, self, instance, termNonce(),
          !latest ? "first" : released ? "released" : restart ? "restart" : "timeout", realClockUnixMs(),
          latest ? std::optional(latest->owner) : std::nullopt, previous,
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
      KJ_REQUIRE(co_await directory->newest(self.nodeId) == current, "obsolete returning registration");
      KJ_REQUIRE(!(co_await directory->retired(self.nodeId)), "retired returning owner");
      KJ_REQUIRE(directory->boundNodeId() == self.nodeId && directory->recorded(*originalOwner) &&
          directory->recorded(current) && live() && grant->live(), "unverified partnered return");
    }
    claim.selection = std::move(ordered);
    claim.sending = [this, key, originalOwner, proof = claim.candidate](
        const data::TermRecord& proposal, bool sending) {
      if (sending) {
        auto [it, fresh] = unresolved.emplace(key, Dispatched{proposal, originalOwner, proof});
        KJ_REQUIRE(fresh || (returning.contains(key) && it->second.proposal == proposal),
            "concurrent term create");
      } else if (auto it = unresolved.find(key); it != unresolved.end() && it->second.proposal == proposal) {
        unresolved.erase(it);
      }
    };
    if (restart && !originalOwner) {
      auto work = returnWork();
      auto attempt = std::make_shared<Return>(proposal, std::move(grant), std::move(members));
      attempt->restart.emplace(*attempt->grant, *attempt->members, std::move(claim), std::move(finish),
          *inputs.directory, state::NodeRegistration{self.nodeId, instance, self.nodeEpoch},
          *inputs.departure, *latest, proposal, std::move(work), inputs.policy);
      KJ_REQUIRE(returning.emplace(key, attempt).second);
      co_return co_await resume(key, std::move(attempt));
    }
    auto answer = co_await grant->acquire(*members, std::move(claim), std::move(finish), proposal, inputs.policy);
    KJ_REQUIRE(live());
    if (answer.status == data::Takeover::OPEN) monitor(key, std::move(grant), proposal);
    co_return opened(key, proposal, answer.status);
  }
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
  co_return co_await owner->copyRestore(workers, {data::WRITE_GENERATION, number});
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
