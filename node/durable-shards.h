#pragma once

#include "kept-owners.h"
#include "membership.h"
#include "data/data-hooks.h"
#include "object-store.h"

#include <kj/async-io.h>

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

// Durable Object routing on CONTROL. Hosts use the data module's registered
// owners. A node without durable processes can only forward to a host.
namespace coworkerd {

// The shard of an object: the first 8 bytes of its id (64 hexadecimal digits) as a big-endian number, modulo the
// namespace's shards -- the same on every node.
uint32_t durableShardOf(const std::string& objectId, uint32_t shards);
// The object id a namespace's idFromName(name) gives: the SHA-256 of the
// namespace id's 32 bytes followed by "name" and the name, as 64 hexadecimal digits.
std::string durableObjectIdFromName(const std::string& namespaceId, const std::string& name);
// Only for a supplied name. The existing namespace and routed ID are authoritative.
std::optional<std::string> checkedDurableObjectName(
    const std::string& namespaceId, const std::string& objectId, kj::StringPtr name);

// What a node decided for a request to an object of one shard.
struct ShardRoute {
  enum class Kind { LOCAL, FORWARD, REFUSE };
  Kind kind = Kind::REFUSE;
  // LOCAL: the epoch this node holds the shard at and its data epoch. FORWARD: the node, its membership epoch, and the
  // shard's epoch it is expected to hold (0: it is asked to take the shard).
  std::string nodeId, address;
  uint64_t nodeEpoch = 0, epoch = 0, dataEpoch = 0;
  // FORWARD: from the kept owners, without a look at the store.
  bool kept = false;
  // REFUSE: the answer.
  uint status = 503;
  std::string code, reason;
  static ShardRoute refuse(uint status, std::string code, std::string reason) {
    ShardRoute route;
    route.status = status; route.code = std::move(code); route.reason = std::move(reason);
    return route;
  }
};

class DurableShards final: private kj::TaskSet::ErrorHandler {
public:
  struct Settings {
    std::string nodeId;
    // This node's durable processes: none, and it takes no shard and is no shard's default owner.
    uint32_t processes = 1;
    // The membership is on the object store (a shard's terms need it).
    bool objectStore = true;
    uint32_t ttlSeconds = 15, livenessGraceMs = 10000;
  };
  DurableShards(Settings settings, const ObjectStoreConfig& store, kj::Network& network, kj::Timer& timer,
      const MembershipView& membership, std::function<bool()> draining);
  ~DurableShards() noexcept(false);

  // A node without durable children can only ask a hosting node to
  // serve the current term or to complete an acquisition.
  void useReadOnlyRoutes(uint64_t format);

  // Resolve on CONTROL before opening a term store. The grant and its
  // pending operations belong to this shard service and end before it.
  kj::Promise<std::unique_ptr<data::NodeGrant>> dataGrant(data::Shard shard, uint64_t serving = 0);
  void closeLocalRoutes() {
    closing = true;
    if (routes) routes->stopSelections();
  }
  void monitorRestored(std::unique_ptr<data::NodeGrant>, const data::TermRecord&);

  // On CONTROL. Only a definite non-owner result before copying is empty.
  kj::Promise<std::optional<int64_t>> restoreDatabase(catalog::CatalogSource&, data::RestoreWorkers&,
      std::string tenant, std::string database, std::string destination, std::string operation);

  // For a request. A held shard and a kept owner answer without the store. Without either the lookup below decides.
  kj::Promise<ShardRoute> route(std::string namespaceId, uint32_t shard);
  // In the store. Foreground requests, retries and idle takeover share the same lookup.
  kj::Promise<ShardRoute> lookUp(std::string namespaceId, uint32_t shard);
  // A forwarding node names the term it expects, or zero to ask us to take the shard.
  kj::Promise<ShardRoute> accept(std::string namespaceId, uint32_t shard, uint64_t expectedEpoch);
  // How a request sent along a FORWARD route ended: "accepted" by the owner, or the code of the refusal before it ran.
  // The one keeps the owner for the next request, the other can end it.
  void forwarded(const std::string& namespaceId, uint32_t shard, const ShardRoute& route, const std::string& outcome);
  void countRefusal(const std::string& code);

  // Give up every held shard without writing to the store on lease loss.
  uint32_t dropAll(const std::string& reason);
  // On drain, settle registered owners while the membership lease is still live.
  struct Released {
    uint32_t shards = 0, written = 0, failed = 0;
    double elapsedMs = 0;
    uint64_t atUnixMs = 0;
    std::string json() const;
  };
  kj::Promise<Released> releaseAll(double deadlineMonotonicMs);
  bool registeredOwners() const { return bool(routes); }

  void fenceOwner(const std::string& namespaceId, uint32_t shard, uint64_t through);
  // Called for every shard this node stops holding (released, fenced, lost or dropped), so its objects' data is left
  // alone, their alarms are no longer fired here and their connections go to the new owner.
  // `shardEpoch` is the epoch it held the shard at: nothing of a later one may be touched.
  using ShardGone = std::function<void(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
      const std::string& reason)>;
  void onShardGone(ShardGone callback) { shardGone = std::move(callback); }
  // Only a local O2 opening carries a previous term and its home.
  using ShardTaken = std::function<void(const std::string& ns, uint32_t shard, uint64_t term,
      uint64_t continuedFrom, uint64_t dataEpoch)>;
  void onShardTaken(ShardTaken callback);

  // Whether this node may hold shards ("" when it may): processes, the store's create-if-absent, the membership.
  std::string unavailable() const;
  uint64_t heldShardEpoch(const std::string& ns, uint32_t shard) const {
    return routes ? routes->current({ns, shard}) : 0;
  }
  // Whether an object of the shard may go on here, from what this node knows without asking the store. A change of
  // partner under the same owner is no loss.
  bool stillHolds(const std::string& ns, uint32_t shard) const {
    return !routes || routes->current({ns, shard}) != 0 || routes->switching({ns, shard});
  }
  // A kernel home can outlive a partner change. Resolve its physical
  // epochs to the current local term before checking the exact WAL open.
  uint64_t heldHomeTerm(const std::string& ns, uint32_t shard, uint64_t dataEpoch, uint64_t homeEpoch) const;
  // Only for a local relay. Never resolve a new owner for this home.
  kj::Promise<ShardRoute> acceptHome(const std::string& ns, uint32_t shard, uint64_t dataEpoch);
  size_t heldCount() const { return held.size(); }
  std::string json() const;

private:
  friend class DurableLogPort;
  friend class data::NodeFinishReceiver;
  friend void data::bindDataHooks(DurableShards&, DurableLogPort&, AlarmSchedule&, data::DataHooks);
  std::weak_ptr<data::NodeControl> dataControl;
  using Key = std::pair<std::string, uint32_t>;
  // Installed once on hosts. Standalone placement targets do not link
  // the node's log or storage implementations.
  struct Routes {
    virtual ~Routes() noexcept(false) = default;
    virtual kj::Promise<ShardRoute> resolve(Key, uint64_t expected) = 0;
    virtual kj::Promise<ShardRoute> duringDrain(Key) = 0;
    virtual kj::Promise<ShardRoute> reserve(std::shared_ptr<data::RestoreGrant>) = 0;
    virtual uint64_t current(const Key&) const = 0;
    virtual uint64_t home(const Key&) const = 0;  // of the same turn as current()
    virtual bool switching(const Key&) const = 0;
    virtual void fence(const Key&, uint64_t through) = 0;
    virtual void stopSelections() = 0;
    virtual void drop() = 0;
    virtual kj::Promise<void> maintain(double deadline, Released&) = 0;
    virtual void membersChanged() = 0;
    virtual void monitor(const Key&, std::unique_ptr<data::NodeGrant>, const data::TermRecord&) = 0;
    virtual void pendingWrite(const data::Shard&, uint64_t term) = 0;
    virtual void used(const Key&, uint64_t nowMs) {}  // a call came for a shard held here
  };
  struct Registered;
  std::function<kj::Promise<ShardRoute>(data::Shard)> readOnly;
  std::set<std::string> restoring;
  static std::string termNonce();
  void useDataRoutes();
  static ShardRoute mismatch() {
    return ShardRoute::refuse(409, "DO_SHARD_EPOCH_MISMATCH", "the selected shard is no longer held");
  }
  kj::Promise<ShardRoute> registeredRoute(Key, std::optional<uint64_t> incoming, uint64_t home = 0);
  struct Held {
    uint64_t epoch = 0, dataEpoch = 0, nodeEpoch = 0, acquiredAtUnixMs = 0;
    std::string reason;
    uint64_t lastUsedMs = 0;  // when the last call was routed here, on this node's timer
  };
  void taskFailed(kj::Exception&& error) override;
  bool storeAtomic() const;
  // This node may take a shard now.
  bool eligible() const;
  bool registeredForData() const;
  bool closing = false;
  kj::Promise<std::unique_ptr<data::NodeGrant>> registeredGrant(data::Shard);
  uint64_t ownEpoch() const;
  kj::Promise<ShardRoute> waitForAtomic();
  void log(const std::string& event, const std::string& namespaceId, uint32_t shard, const std::string& fields);

  Settings settings;
  // The node's own identity on the store (none without the object store membership).
  std::optional<ObjectStore> store;
  kj::Timer& timer;
  const MembershipView& membership;
  std::function<bool()> draining;
  std::map<Key, Held> held;
  std::map<Key, uint64_t> ownerFenceThrough;
  std::map<std::string, uint64_t> takeovers, refusals, forwards;
  KeptOwners owners;
  ShardGone shardGone;
  ShardTaken shardTaken;
  uint64_t acquireFailures = 0;
  uint64_t releases = 0, releaseFailures = 0, dropped = 0, drops = 0;
  uint64_t waits = 0;
  std::string lastRelease = "null", lastDrop = "null";
  // Destroy outstanding route work before its store and callbacks.
  std::unique_ptr<Routes> routes;
};

}  // namespace coworkerd
