#pragma once

#include "departure.h"
#include "leaving.h"
#include "owner-files.h"
#include "owner-receipt.h"
#include "retirement-view.h"
#include "shard-state.h"

#include <kj/io.h>

namespace coworkerd::data {

// On CONTROL, pass a duplicate of the registration fence's locked directory
// and its live ownership check. Membership and the departure controller
// borrow this store. Destroy both and the store before the fence.
std::unique_ptr<VoluntaryDepartureStore> makeDepartureStore(kj::AutoCloseFd directory,
    state::Bucket expected, std::string nodeId, std::function<bool()> owns);

// Read on the owner file worker. An idle sole holder may have a roster but
// no database journal. State 0 still needs an exact read-back.
std::vector<OwnerReceipt> readDepartureRosters(const kj::Directory& ownerRecords, uint64_t format);

class DepartureAuthority {
public:
  DepartureAuthority(state::NodeDirectory&, RetirementStore&, state::NodeRegistration,
      RetirementView, std::function<bool()> leased, std::function<void()> stopForGood,
      std::function<bool()> informed = [] { return false; },  // NodeControl::informed()
      // NodeControl::inform(). Without it every check asks the store.
      std::function<kj::Promise<bool>()> inform = {});
  KJ_DISALLOW_COPY_AND_MOVE(DepartureAuthority);

  Member member() const { return {registration.nodeId, registration.epoch}; }
  bool live() const;
  // Call when membership independently observes a verified retirement.
  // A stale absent result cannot reopen service.
  bool observe(bool verified) const;
  // `ask`: read it from the bucket also while the node's rounds know it.
  kj::Promise<bool> retired(bool ask = false) const;
  // What the node's rounds say holds now, renewed for the node if it was old.
  kj::Promise<bool> known() const;
  kj::Promise<void> check(bool ask = false) const;
  bool recorded(const TermRecord&) const;

private:
  state::NodeDirectory& directory;
  RetirementStore& retirement;
  state::NodeRegistration registration;
  RetirementView view;
  std::function<bool()> leased;
  std::function<void()> stopForGood;
  std::function<bool()> informed;
  std::function<kj::Promise<bool>()> inform;
  mutable bool stopped = false;
};

struct DepartureInventory {
  std::vector<TermRecord> owned;
  OwnerInventory retained;
  std::vector<OwnerReceipt> rosters;
  std::vector<TermRecord> partnered = {};  // Sent before the ownership fence, possibly never installed.
  // Of `owned`: after its last writer no record is left without the store's
  // answer, and no deletion of a facet is left to compare with the bucket.
  std::set<OwnedPosition> settled = {};
};

// The node supplies the loop-bound operations. Inventory comes from the
// settled CONTROL ownership table and the serialized owner file worker.
// Bound writer/file callbacks use Send at each actual hint or log PUT.
struct DepartureWork {
  using Inventory = DepartureInventory;
  using Send = PublicationSend;
  std::function<void()> stopOwners;
  std::function<void(const TermRecord&)> stopConfirming;
  std::function<kj::Promise<Inventory>()> settleAndFreeze;
  std::function<kj::Promise<void>()> closePartner;
  std::function<kj::Promise<void>()> settlePartner;
  std::function<kj::Promise<void>()> drainPartner;
  // False requires authoritative namespace deletion, including confirmed
  // removal of a previously registered namespace. Uncertainty rejects.
  std::function<kj::Promise<bool>(std::string)> active;
  std::function<kj::Promise<void>(std::string)> reclaim;
  std::function<kj::Promise<Handover>(TermRecord)> handover;
  std::function<kj::Promise<void>(TermRecord, const Handover&, const OwnerInventory&, Send)> hints;
  std::function<kj::Promise<void>(TermRecord, const Handover&, const OwnerInventory&, Send)> publish;
  std::function<kj::Promise<void>(Member, std::optional<uint64_t>)> notify;
  std::function<std::unique_ptr<TermStore>(const Shard&)> terms;
  // The same, but reads everything from the bucket. For the uploads of a
  // writer that is still open: such an answer can still confirm a write.
  // Empty: `terms` reads everything as well.
  std::function<std::unique_ptr<TermStore>(const Shard&)> asking = {};
  std::function<uint64_t()> clock;
  std::function<void(const TermRecord&)> released = {};
  // optional: a time, later for a shard that had a call later. It only orders
  // the marks.
  std::function<uint64_t(const Shard&)> lastUsed = {};
  using Visit = std::function<kj::Promise<void>(Shard)>;
  std::function<kj::Promise<void>(Visit)> discover = {};
};

// Kept by CONTROL across a retry. The old-term reader and upload grant
// remain usable after closing new ownership and writer admission.
class NodeDeparture final: private LeavingIO {
public:
  NodeDeparture(VoluntaryDepartureController&, RetirementStore&,
      DepartureAuthority&, DepartureWork);
  KJ_DISALLOW_COPY_AND_MOVE(NodeDeparture);
  kj::Promise<void> run(StopPlan);
  // CONTROL uses this in the final upload grant for an existing writer.
  // The immutable writer opening and its LOG-side lease must still match.
  kj::Promise<void> authorizePublication(TermRecord);
  kj::Promise<bool> undisputed(TermRecord);

private:
  friend class DepartureSession;
  struct Publication {
    TermRecord term;
    Handover handover;
    bool verified = false;
  };
  VoluntaryDepartureController& local;
  RetirementStore& retirement;
  DepartureAuthority& authority;
  DepartureWork work;
  std::optional<StopReason> reason;
  std::optional<Retirement> retirementRequest;
  std::optional<DepartureWork::Inventory> inventory;
  DepartureTerms::Index owned, retained, superseded;
  std::set<OwnedPosition> published, proposals;
  // Terms that an ordinary stop has done with. A repeated pass, for a shard
  // that another node took in between, does not begin again with them.
  std::set<OwnedPosition> finished;
  std::set<std::string> reclaimed;
  std::optional<Publication> publication;
  bool running = false, ownersStopped = false, partnersClosed = false, partnersSettled = false;

  std::set<std::pair<std::string, uint32_t>> failed;
  std::exception_ptr firstFailure;
  void ownerFailed(const Shard&, std::exception_ptr) override;
  bool skipped(const Shard& shard) const { return failed.contains({shard.namespaceId, shard.number}); }
  void closeOwners();
  bool settled(const TermRecord&, const DepartureInventory&) const;
  kj::Promise<void> freeze(bool durable);
  kj::Promise<void> authorizeUpload(const TermRecord&, bool requireHighest, bool ask = false);
  kj::Promise<void> clear(const OwnedPosition&);
  kj::Promise<void> completeRetirement();
  kj::Promise<void> finishEarlierTerms();
  kj::Promise<void> endEarlier(TermStore&, const TermRecord&);
  kj::Promise<void> sendOwned(TermRecord, std::weak_ptr<const bool>, std::function<kj::Promise<void>()>);
  DepartureWork::Send sender(const TermRecord&, std::weak_ptr<const bool>);
  std::optional<Member> selfMember() const override;
  bool leaseValid() const override;
  kj::Promise<bool> isRetired(std::string) override;
  kj::Promise<void> notify(Member, rpc::Stopping::Reader) override;
  kj::Promise<bool> namespaceActive(std::string) override;
  kj::Promise<void> reclaimDeletedNamespace(std::string) override;
  void stopConfirming(const TermRecord&) override;
  kj::Promise<void> publishHintsBeforeUpload(TermRecord) override;
  kj::Promise<void> uploadAll(TermRecord) override;
  kj::Promise<bool> releaseIfHighest(Release) override;
  kj::Promise<std::optional<TermRecord>> latest(Shard) override;
  kj::Promise<void> uploadPartnerRecords() override;
  kj::Promise<void> drainPartnersForDeparture(const Member&) override;
  kj::Promise<void> closePartnerAdmissionDurably() override;
  bool partnerAdmissionClosed() const override;
  kj::Promise<void> settleAdmittedAppends() override;
  kj::Promise<void> excludeNewOwnershipAndSettleChanges() override;
  kj::Promise<void> excludeNewOwnershipDurablyAndSettleChanges() override;
  bool ownershipExcludedDurably() const override;
  kj::Promise<OwnedTermPage> ownedTermsPage(std::string, size_t) override;
  kj::Promise<void> releaseSettledTerms() override;
  kj::Promise<OwnedTermPage> retainedOwnerLogsPage(std::string, size_t) override;
  kj::Promise<void> ownerTermDrained(TermRecord) override;
  kj::Promise<void> retire(Member) override;
};

// CONTROL keeps one attempt with the registration across retries.
class DepartureSession {
public:
  DepartureSession(VoluntaryDepartureController& local, RetirementStore& retirement)
      : local(local), retirement(retirement) {}
  KJ_DISALLOW_COPY_AND_MOVE(DepartureSession);
  kj::Promise<void> run(StopPlan, DepartureAuthority&, DepartureWork);
  kj::Promise<void> authorizePublication(TermRecord);
  // Whether the node knows by itself that the term is still the last one. It
  // stands before an upload that confirms no write. If not, ask as above.
  kj::Promise<bool> undisputed(TermRecord);
  bool superseded(const TermRecord&) const;
  void ownerFailed(const Shard&, std::exception_ptr);

private:
  VoluntaryDepartureController& local;
  RetirementStore& retirement;
  std::optional<NodeDeparture> attempt;
  DepartureAuthority* bound = nullptr;
  bool running = false;
  kj::Canceler grants;
};

}  // namespace coworkerd::data
