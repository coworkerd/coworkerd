#pragma once

#include "control-peers.h"
#include "partner-disk.h"
#include "peer-identity.h"
#include "partner-publication.h"
#include "state/namespaces.h"

#include <set>

namespace coworkerd {
class DurableLog;

namespace data {

// The epoch has a single strong owner on CONTROL. The shared deletion
// registry only exposes synchronized reads to LOG.
struct PartnerAuthority {
  SessionStart start;
  state::NamespaceRegistration registration;
  std::shared_ptr<NamespaceRevocations> revocations;
  // Only the initial check is on behalf of a remote requester.
  std::optional<PeerIdentity> requester = {};
  NamespaceRevocations::Proof watch = revocations ? revocations->watch(registration.namespaceId) : nullptr;
};

struct LocalFinish {
  PartnerAuthority authority;
  std::string instance;
  Shard shard;
  Term previous, successor;
  std::string cursor;
  uint32_t limit;
  std::weak_ptr<const uint8_t> attempt;

  // Only a remote caller has a socket and two membership lifetimes.
  // Neither an unanswered mailbox call nor a newly identical member
  // table proves that the original requester is still connected.
  struct Origin {
    PeerRegistrations::Pair registrations;
    std::weak_ptr<const uint8_t> connection;
  };
  std::optional<Origin> origin = std::nullopt;
  bool requested() const {
    return !attempt.expired() && (!origin ||
        (origin->registrations.current() && !origin->connection.expired()));
  }
};

// Only a namespace already present in the durable partner inventory
// can use an exact registration miss as evidence of permanent removal.
struct PartnerRegistration {
  std::shared_ptr<NamespaceRevocations> revocations;
  std::optional<state::NamespaceRegistration> record;
  NamespaceRevocations::Proof watch;
};

// One per LOG loop. All candidates use the same fence decisions, worker,
// upload slots and publication checks, even after their waiters disappear.
class LocalPartner final: private PartnerDisk {
public:
  using Check = std::function<kj::Promise<void>(PartnerAuthority)>;
  // Told of every term that this journal closes, before the refusal is on the disk.
  using Closed = std::function<void(const Shard&, Term)>;
  LocalPartner(DurableLog&, kj::TaskSet& commands, Check, Closed closed = {});
  KJ_DISALLOW_COPY_AND_MOVE(LocalPartner);
  kj::Promise<PartnerPage> finish(LocalFinish);
  using Lookup = std::function<kj::Promise<PartnerRegistration>(SessionStart, std::string)>;
  uint32_t intervalMs() const;
  void pulse(SessionStart, Lookup);
  kj::Promise<void> drainForDeparture(SessionStart, Lookup);
  PartnerLog& journal() { return partner; }
  // A notice came: ask about it again, also with nothing left to upload.
  void namespaceDeleted(const std::string& id) { live.erase(id); }
  kj::Own<void> hold(const PartnerAuthority&);

private:
  using Publication = PartnerPublication<ObjectStore>;
  struct Scan {
    std::string prefix, token;
    ListingProgress progress;
  };
  uint64_t sequence = 0;
  struct Active {
    std::map<std::string, Scan> scans;
    PartnerAuthority authority;
    size_t users = 0;
    std::unique_ptr<HintStore> hints;
    // Between O6's hint and log calls. A covered batch can skip its PUT.
    std::map<std::pair<std::string, Term>, std::unique_ptr<Publication>> ready;
  };
  DurableLog& log;
  kj::TaskSet& commands;
  Check check;
  Closed closed;
  PartnerFacetReads<ObjectStore> marks;
  std::map<std::string, Active, std::less<>> active;
  std::shared_ptr<NamespaceRevocations> revocations;
  static constexpr size_t INVENTORY_PAGE = 32;
  bool full = false;  // the last append found no room on the disk
  bool reopening = false;
  // A write that fails in the middle closes the list of what this partner
  // holds, if the disk does not even take the positions. No append and no
  // round gets past that. So ask again until the disk works.
  kj::Promise<void> reopenList();
  bool scanning = false;
  bool draining = false;
  // Namespaces that CONTROL has called live in this registration of the node.
  std::set<std::string, std::less<>> live;
  std::weak_ptr<const Member> liveIn;
  std::set<std::string> checking;
  size_t pulses = 0;
  PartnerLog partner;

  kj::Promise<void> tick(SessionStart, Lookup);
  kj::Promise<void> inventory(const SessionStart&, const Lookup&, std::vector<kj::Own<void>>&);

  bool current(const PartnerAuthority&) const;
  kj::Promise<PartnerPage> accept(LocalFinish);
  std::unique_ptr<Publication> writer(const Database&, Term);
  PartnerNamespace namespaceState(std::string_view) const override;
  kj::Promise<bool> facetDeleted(Database) override;
  kj::Promise<PartnerListingPage> listDatabase(Database, std::string) override;
  kj::Promise<std::optional<PartnerImage>> verifyChain(PartnerPosition, std::vector<PartnerListedFile>) override;
  kj::Promise<bool> hasSuccessor(Shard, Term) override;
  kj::Promise<std::optional<PartnerImage>> verifyRetained(PartnerPosition, uint64_t,
      std::vector<PartnerListedFile>) override;
  void reportSettlement(const PartnerPosition&, uint64_t, const char*, bool, const std::string&) override;
  kj::Promise<void> fenceAndFlush(Shard, Term) override;
  kj::Promise<void> appendAndFlush(const Commit&, bool prefix, uint64_t now) override;
  bool diskFull() const override { return full; }
  bool membershipValid() const override;
  kj::Promise<void> ensureHint(AlarmHint) override;
  kj::Promise<void> createSmallLog(FileKey, std::string) override;
  kj::Promise<void> answer(LocalFinish, kj::Own<kj::PromiseFulfiller<PartnerPage>>);
};

}  // namespace data
}  // namespace coworkerd
