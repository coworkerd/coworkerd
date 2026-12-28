#pragma once

#include "control-peers.h"
#include "retirement-view.h"

#include <kj/debug.h>

#include <map>
#include <set>
#include <vector>

namespace kj { class LowLevelAsyncIoProvider; }

namespace coworkerd {
class ControlRounds;
class DurableShards;
class DurableLogPort;
class AlarmSchedule;
namespace catalog { class NamespaceDispatch; class TenantAccess; class CatalogSource; }

namespace data {

class NodeGrant;
class RestoreGrant;
class RestoreWorkers;
class NodeFinishReceiver;
class NamespaceRevocations;
class PartnerGrants;
class LocalPartner;
struct LocalFinish;
struct PartnerAuthority;
struct PartnerRegistration;
enum class PartnerDeparture { CLOSE, SETTLE, UPLOAD };
struct OpenedShard;
struct DataState;
struct RouteInputs;
struct WriterOpening;
struct CarriedDatabase;
class DepartureSession;
struct DepartureInventory;
struct TermRecord;
struct OwnerInventory;
class NodeUploadBudget;
class WriterQuotas;
class ServingOpens;
class ShardWaitTracker;
class OpenScratch;

// One reserved scratch pool and the CONTROL loop's file descriptor
// provider. The node keeps both alive until the last open has stopped.
struct NodeRecovery {
  kj::LowLevelAsyncIoProvider& io;
  OpenScratch& scratch;
};

// A synchronous lookup of an already admitted member on CONTROL.
// Missing evidence disables peer calls. The shared reader stops the
// node on a confirmed cluster mismatch.
using PeerLookup = std::function<std::optional<state::MemberFeatures>(const state::NodeRegistration&)>;

// Install once on CONTROL before the port starts. XW owns the shared
// marker store, dispatch and tenant catalog until the port has stopped.
struct DataHooks {
  state::Bucket expected;
  std::function<kj::Promise<void>()> checkMarker;
  catalog::NamespaceDispatch& dispatch;
  catalog::TenantAccess& tenants;
  NodeRecovery recovery;
  // optional: a standalone log without registered routes cannot call peers.
  PeerLookup lookup = {};
  std::shared_ptr<const RouteInputs> routes = {};
  // optional: without both, or with durableObjects.partnerGrants off, a
  // partner verifies every append in full.
  std::shared_ptr<ControlRounds> rounds = {};
  std::function<bool()> catalogRunning = {};

  void requireComplete() const {
    KJ_REQUIRE(bool(checkMarker) && lookup && routes && rounds && catalogRunning, "incomplete writer channel hooks");
  }
};

struct NodeControl {
  ControlPeers peers;
  catalog::NamespaceDispatch& dispatch;
  catalog::TenantAccess& tenants;
  AlarmSchedule& alarms;
  DurableLogPort& port;
  NodeRecovery recovery;
  PeerLookup lookup;
  DurableShards& shards;
  std::shared_ptr<NamespaceRevocations> revocations;
  std::shared_ptr<const RouteInputs> routes;
  // One node account across the grants and databases of a registration.
  std::shared_ptr<NodeUploadBudget> uploads = {};
  std::shared_ptr<const OwnerInventory> retained = {};
  // The registration whose start built `retained` and `uploads`: at the
  // daemon start, and again at each later registration of this daemon
  // after every writer of the earlier one has ended. Expired while a new
  // registration is still rebuilding them.
  std::weak_ptr<const Member> restoredAt = {};
  // A cold sibling lookup never walks another object's inventory.
  std::map<std::string, std::vector<size_t>> pendingSizes = {};  // indices in retained->streams
  RetirementView retirements = {};
  std::shared_ptr<ShardWaitTracker> waits = {};
  std::shared_ptr<WriterQuotas> quotas = {};
  std::shared_ptr<ServingOpens> serving = {};
  std::shared_ptr<PartnerGrants> grants = {};  // null: switched off
  std::shared_ptr<ControlRounds> rounds = {};
  // Survives rotation of the registration and all short-lived grants.
  std::map<std::pair<std::string, uint32_t>, EndDispatch> ending = {};
  // Keep the last partnered PUT per shard across cancellation, OPEN
  // eviction and re-registration. Sole holders have durable receipts.
  std::map<std::pair<std::string, uint32_t>, std::shared_ptr<const TermRecord>> partnered = {};
  void beginTakeover(const Member&);
  DataState dataState() const;
  bool rotate(uint64_t epoch);
  void ended(uint64_t epoch);
  void releaseOpenings();
  kj::Promise<void> selectFacet(std::shared_ptr<const WriterOpening> parent, uint32_t slot,
      kj::Promise<void> bind);
  kj::Promise<void> restoreFacets(std::shared_ptr<const WriterOpening> root);
  uint64_t heldTerm(const Shard&) const;
  uint64_t homeTerm(const Shard&) const;  // the term under which the held shard was opened
  // The lease holds beyond doubt, and what the node's own rounds read of the
  // members, its own retirement, the bucket marker and the change notices is
  // fresh. Then none of it is asked again for each shard (§6.2).
  bool informed(const Member& local) const;
  // Returns with that known: from fresh rounds, or from a renewal that began
  // after this question. One renewal serves the whole node, whoever and
  // however many ask. Rejects without the marker and the own retirement.
  // False: a change notice is missing or unreadable, so the caller has to
  // read the namespace itself.
  kj::Promise<bool> inform(Member local) const;
  std::set<std::string> missingPeers(const Member& local, const MemberTable&) const;
  void fenceOpening(const Shard&, uint64_t through);
  std::map<std::pair<std::string, uint32_t>, std::shared_ptr<OpenedShard>> openings = {};
  std::weak_ptr<DepartureSession> departure = {};
  void stopOwners();
  void stopConfirming(const TermRecord&);
  kj::Promise<DepartureInventory> freezeOwners(Member);
  kj::Promise<void> authorizeDeparture(const std::shared_ptr<const WriterOpening>&);
  // Whether this node is stopping, drains this writer and knows by itself that
  // nobody has a later term of the shard. If not, the full question stands.
  kj::Promise<bool> settles(std::shared_ptr<const WriterOpening>);
};

void bindDataHooks(DurableShards&, DurableLogPort&, AlarmSchedule&, DataHooks);

}  // namespace data
}  // namespace coworkerd
