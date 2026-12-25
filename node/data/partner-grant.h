#pragma once

#include "alarm-hints.h"
#include "control-peers.h"
#include "peer-identity.h"
#include "retirement-view.h"
#include "terms.h"
#include "../catalog/tenant-catalog.h"
#include "../control-rounds.h"
#include "object-store.h"
#include "state/namespaces.h"

#include <kj/async.h>
#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>

namespace coworkerd::data {

// docs/durable-data-format.md §6.3. A partner remembers an append that it
// verified in full against the store and admits later appends of the same
// owner, session, shard and term without asking the store again. One table
// per node, on CONTROL only. Nothing here is persisted.
//
// A grant never refuses. Whenever anything about it is not certain it ends,
// and the append takes the full verification, which alone decides. The
// partner's journal and its durable fence stand behind both.
class PartnerGrants {
public:
  // The default lease. Control information older than this grants nothing.
  static constexpr double FRESH_MS = 15000;
  // A tenant for which this node only keeps copies need not be loaded, and a
  // grant takes no place for it in the catalog. Then nothing but a change
  // notice tells of a change, and a notice can be lost. Such a grant serves
  // as long as a loaded tenant goes between two checks of its manifest,
  // counted from the last time that its tenant was verified or seen loaded.
  static constexpr double UNLOADED_MS = 60000;
  // The first append after this time goes on under the grant and starts one
  // verification beside it. The partners of a term make their grants at the
  // same write. Without this they would all end at the same write too, and
  // the client would wait. Nothing happens without an append.
  static constexpr double RENEW_MS = 45000;

  struct Environment {
    std::shared_ptr<NamespaceRevocations> revocations;
    std::shared_ptr<ControlRounds> rounds;
    RetirementView retirements;
    catalog::TenantAccess& tenants;
    // The catalog still runs: a marker check that found the bucket changed
    // or incompatible stops it for good.
    std::function<bool()> catalogRunning;
    // The node leaves. Its polls stop while it still takes appends.
    std::function<bool()> draining;
    // Runs a renewal. The tasks end before this table does.
    std::function<void(kj::Promise<void>)> background;
  };

  // Everything of the request that a later append must repeat exactly.
  struct Subject {
    SessionStart start;                     // bucket, local member and its epoch ticket
    PeerIdentity sender;                    // the owner's admitted registration and epoch
    std::string instance;                   // the owner's process instance
    PeerRegistrations::Pair registrations;  // both original membership lifetimes
    std::weak_ptr<const uint8_t> socket;    // the signed connection the request arrived on
    Shard shard;
    Term term;

    bool same(const Subject& other) const {
      return start.expected == other.start.expected && start.local == other.start.local &&
          lifetime(start.epoch, other.start.epoch) && sender == other.sender && instance == other.instance &&
          lifetime(registrations.local, other.registrations.local) &&
          lifetime(registrations.remote, other.registrations.remote) && lifetime(socket, other.socket) &&
          shard == other.shard && term == other.term;
    }

  private:
    // The same lifetime, never an equal copy made by a later registration.
    template <class T>
    static bool lifetime(const std::weak_ptr<T>& a, const std::weak_ptr<T>& b) {
      return !a.expired() && !b.expired() && !a.owner_before(b) && !b.owner_before(a);
    }
  };

  // What the full verification read: the namespace's registration, the
  // complete term record and the state of the tenant. Nothing where the
  // reads of one verification met more than one state of the tenant.
  struct Proof {
    state::NamespaceRegistration registration;
    TermRecord term;
    std::optional<catalog::TenantAccess::Identity> tenant;
    bool operator==(const Proof&) const = default;
  };

  // Why an append took the full verification.
  enum Reason {
    NO_GRANT,            // the first append of this owner, session and term, or the first after a grant ended
    TERM_ENDED,          // this node knows that the term is over or the namespace deleted
    DRAINING,
    MEMBERS_TOO_OLD,
    RETIREMENT_TOO_OLD,  // the read of this node's own retirement record
    CATALOG_TOO_OLD,     // the marker check or the change poll
    UNKNOWN_CHANGE,      // a change notice was lost, unreadable or of an unknown kind
    OWNER_RETIRED,
    TENANT_NOT_LOADED,   // its grant was not renewed within UNLOADED_MS
    TENANT_CHANGED,      // or was not at one revision throughout the verification
  };
  static constexpr std::array<const char*, 10> REASONS{"noGrant", "termEnded", "draining", "membersTooOld",
      "retirementTooOld", "catalogTooOld", "unknownChange", "ownerRetired", "tenantNotLoaded", "tenantChanged"};

  struct Counters {
    uint64_t hits = 0;      // appends admitted under a grant, no store request
    uint64_t granted = 0, ended = 0;
    uint64_t refused = 0;   // full verifications that refused the append
    uint64_t renewals = 0, renewalsFailed = 0;  // beside an append, which did not wait
    std::array<uint64_t, REASONS.size()> full{};
    uint64_t verifications() const {
      uint64_t sum = 0;
      for (auto n: full) sum += n;
      return sum;
    }
  };

  explicit PartnerGrants(Environment env): env(std::move(env)) {
    KJ_REQUIRE(bool(this->env.revocations) && this->env.rounds && this->env.catalogRunning && this->env.draining &&
        this->env.background,
        "incomplete partner grants");
  }
  KJ_DISALLOW_COPY_AND_MOVE(PartnerGrants);

  // Call each of these in the turn that observes the event, before
  // anything about it is handed to another loop.

  // The node's registration or epoch changed or ended.
  void endNode() {
    ++node;
    env.rounds->newGeneration();
    for (auto it = slots.begin(); it != slots.end();) it = clear(it);
  }

  void endNamespace(const std::string& namespaceId) {
    for (auto it = slots.lower_bound({namespaceId, 0}); it != slots.end() && it->first.first == namespaceId;)
      it = clear(it);
  }

  // A change notice names this tenant.
  void endTenant(const std::string& tenantId) {
    for (auto* attempt: attempts) attempt->changed.insert(tenantId);
    for (auto it = slots.begin(); it != slots.end();)
      it = it->second.grant && it->second.grant->proof.registration.tenantId == tenantId ? clear(it) : std::next(it);
  }

  // A `finish`, a fence, an end mark or a later term was seen. No grant
  // for this or an earlier term of the shard holds after it, and no
  // verification that is under way may install one.
  void endThrough(const Shard& shard, Term term) {
    auto it = slots.find(key(shard));
    if (it == slots.end()) return;
    it->second.over = std::max(it->second.over, term);
    if (it->second.grant && it->second.grant->proof.term.number <= term) clear(it);
  }

  // The one entry for an append. `local` is the caller's own synchronous
  // admission check, which has just passed. `verify` is the complete
  // verification. It returns what it read and throws to refuse. Both own
  // what they use, for a renewal goes on when the append is answered.
  template <class Verify>
  kj::Promise<state::NamespaceRegistration> admit(Subject subject, std::string objectId,
      std::function<bool()> local, Verify verify) {
    // Whoever asks for a later term says that the earlier ones are over.
    if (subject.term > 1) endThrough(subject.shard, subject.term - 1);
    Reason why = NO_GRANT;
    if (auto* grant = usable(subject, objectId, why)) {
      ++count.hits;
      auto registration = grant->proof.registration;
      const auto now = grant->usedMs = env.rounds->nowMs();
      if (now - grant->checkedMs > RENEW_MS && !std::exchange(grant->renewing, true))
        env.background(renew(grant->serial, std::move(subject), std::move(local), std::move(verify)));
      co_return registration;
    }
    Attempt attempt(*this, subject, why);
    try {
      Proof proof = co_await verify();
      attempt.install(subject, proof, local);
      co_return std::move(proof.registration);
    } catch (...) {
      ++count.refused;
      throw;
    }
  }

  const Counters& counters() const { return count; }
  size_t held() const {
    return std::ranges::count_if(slots, [](const auto& entry) { return entry.second.grant.has_value(); });
  }

  // durableLog.partnerGrants in node state.
  std::string json() const {
    auto field = [](const char* name, auto value) {
      return std::string("\"") + name + "\":" + std::to_string(value);
    };
    std::string reasons, ages;
    for (size_t i = 0; i < REASONS.size(); ++i) reasons += (i ? "," : "") + field(REASONS[i], count.full[i]);
    // Since the start of the newest applied round. -1: none.
    constexpr std::array<const char*, ControlRounds::KINDS.size()> names{"members", "retirement", "marker", "changes"};
    for (auto kind: ControlRounds::KINDS)
      ages += (ages.empty() ? "" : ",") + field(names[kind], int64_t(env.rounds->ageMs(kind)));
    return "{\"enabled\":true," + field("held", held()) + "," + field("hits", count.hits) + "," +
        field("granted", count.granted) + "," + field("ended", count.ended) +
        "," + field("renewals", count.renewals) + "," + field("renewalsFailed", count.renewalsFailed) +
        ",\"fullVerifications\":{" + field("total", count.verifications()) + "," + field("refused", count.refused) +
        ",\"reasons\":{" + reasons + "}},\"ageMs\":{" + ages + "}}";
  }

private:
  using Key = std::pair<std::string, uint32_t>;
  static Key key(const Shard& shard) { return {shard.namespaceId, shard.number}; }

  struct Grant {
    Subject subject;
    Proof proof;
    uint64_t serial;
    double sinceMs;         // the start of its verification
    double checkedMs;       // the same, or when its tenant was last seen loaded
    double usedMs;
    uint64_t misses;        // of change notices, when the verification started
    // Keeps the registry's entries for the namespace and this exact term,
    // so a revocation recorded at any time stays visible to isRevoked().
    NamespaceRevocations::Proof hold;
    bool renewing = false;
  };
  // One per shard with a grant or a verification in flight.
  struct Slot {
    Term over = 0;  // the highest term seen to be over
    size_t pending = 0;
    std::optional<Grant> grant;
  };

  Environment env;
  uint64_t node = 0, serials = 0;
  std::map<Key, Slot> slots;
  Counters count;
  static constexpr size_t SWEEP_MIN = 1024;
  size_t sweepAt = SWEEP_MIN;
  class Attempt;
  std::set<Attempt*> attempts;

  std::map<Key, Slot>::iterator clear(std::map<Key, Slot>::iterator it) {
    if (it->second.grant) {
      it->second.grant.reset();
      ++count.ended;
    }
    return it->second.pending ? std::next(it) : slots.erase(it);
  }

  // A shard that is not written any more leaves its grant behind. Look for
  // such grants whenever the table has doubled.
  void sweep() {
    if (slots.size() < sweepAt) return;
    const auto now = env.rounds->nowMs();
    for (auto it = slots.begin(); it != slots.end();)
      it = it->second.grant && !(now - it->second.grant->usedMs <= UNLOADED_MS) ? clear(it) : std::next(it);
    sweepAt = std::max(SWEEP_MIN, 2 * slots.size());
  }

  // The one list of what forbids a grant, for its use and for its making.
  std::optional<Reason> obstacle(const Subject& subject, const Proof& proof, double checkedMs, uint64_t misses) const {
    if (env.draining()) return DRAINING;
    if (env.revocations->isRevoked(subject.shard, subject.term)) return TERM_ENDED;
    if (env.rounds->changesMissed() != misses || env.rounds->missing()) return UNKNOWN_CHANGE;
    if (!env.catalogRunning()) return CATALOG_TOO_OLD;
    if (auto kind = env.rounds->stale(FRESH_MS)) {
      return *kind == ControlRounds::MEMBERS ? MEMBERS_TOO_OLD :
          *kind == ControlRounds::RETIREMENT ? RETIREMENT_TOO_OLD : CATALOG_TOO_OLD;
    }
    // The caller refuses every append once this node has read its own
    // retirement. That of another partner needs no answer here: whoever
    // takes over has the refusals of enough of the others (§6.3, step 4).
    if (env.retirements.seen(subject.sender.registration.memberId)) return OWNER_RETIRED;
    if (!proof.tenant) return TENANT_CHANGED;
    if (auto loaded = env.tenants.identity(proof.registration.tenantId)) {
      if (loaded != proof.tenant) return TENANT_CHANGED;
    } else if (!(env.rounds->nowMs() - checkedMs <= UNLOADED_MS)) {
      return TENANT_NOT_LOADED;
    }
    return std::nullopt;
  }

  static bool names(const Proof& proof, const Subject& subject) {
    const auto& term = proof.term;
    return term.shard == subject.shard && term.number == subject.term &&
        term.owner == Member{subject.sender.registration.memberId, subject.sender.epoch} &&
        term.instance == subject.instance &&
        std::ranges::find(term.partners, subject.start.local.nodeId) != term.partners.end() &&
        proof.registration.namespaceId == subject.shard.namespaceId;
  }

  Grant* usable(const Subject& subject, const std::string& objectId, Reason& why) {
    auto it = slots.find(key(subject.shard));
    if (it == slots.end() || !it->second.grant) return nullptr;
    auto& grant = *it->second.grant;
    // Another owner, epoch, instance, session or term proves nothing about
    // this grant, and an object of another shard has no place in it. The
    // full verification decides for that request.
    if (!grant.subject.same(subject) || shardOf(objectId, grant.proof.registration.shards) != subject.shard.number)
      return nullptr;
    if (auto found = obstacle(subject, grant.proof, grant.checkedMs, grant.misses)) {
      why = *found;
      clear(it);
      return nullptr;
    }
    if (env.tenants.identity(grant.proof.registration.tenantId)) grant.checkedMs = env.rounds->nowMs();
    return &grant;
  }

  // Under the rules of a first verification. It extends the grant that
  // started it, if that is still held and everything read is the same.
  // Otherwise that grant ends, and the next append is verified in full.
  // Only where the store gave no answer does the grant serve out its time.
  template <class Verify>
  kj::Promise<void> renew(uint64_t serial, Subject subject, std::function<bool()> local, Verify verify) {
    Attempt attempt(*this, subject);
    std::optional<Proof> proof;
    bool answered = true;
    try {
      proof = co_await verify();
    } catch (const kj::Exception& error) {
      answered = !isStorageFailure(error);
    } catch (...) {}
    bool allowed = proof && attempt.allowed(subject, *proof, local);
    auto it = slots.find(key(subject.shard));
    if (it != slots.end() && it->second.grant && it->second.grant->serial == serial) {
      auto& grant = *it->second.grant;
      if (allowed && grant.proof == *proof) {
        grant.sinceMs = grant.checkedMs = attempt.sinceMs;
        grant.renewing = false;
        co_return;
      }
      if (answered) clear(it);
      else grant.renewing = false;
    }
    ++count.renewalsFailed;
  }

  // One full verification, for an append or to renew. The generations and
  // the registry hold are taken before its first store request.
  class Attempt {
  public:
    Attempt(PartnerGrants& table, const Subject& subject, std::optional<Reason> why = {})
        : sinceMs(table.env.rounds->nowMs()), table(table), slot(key(subject.shard)), node(table.node),
          misses(table.env.rounds->changesMissed()),
          hold(table.env.revocations->hold(subject.shard, subject.term)), why(why) {
      ++table.slots[slot].pending;
      table.attempts.insert(this);
    }
    ~Attempt() {
      table.attempts.erase(this);
      ++(why ? table.count.full[*why] : table.count.renewals);
      auto it = table.slots.find(slot);
      if (it != table.slots.end() && !--it->second.pending && !it->second.grant) table.slots.erase(it);
    }
    KJ_DISALLOW_COPY_AND_MOVE(Attempt);

    // In the turn in which the verification returned.
    bool allowed(const Subject& subject, const Proof& proof, const std::function<bool()>& local) {
      if (node != table.node || table.slots.at(slot).over >= subject.term || !local() || !names(proof, subject))
        return false;
      auto found = changed.contains(proof.registration.tenantId) ? std::optional(TENANT_CHANGED) :
          table.obstacle(subject, proof, sinceMs, misses);
      // Without a grant before it, this is why there is still none.
      if (found && why == NO_GRANT) why = *found;
      return !found;
    }

    void install(const Subject& subject, const Proof& proof, const std::function<bool()>& local) {
      if (!allowed(subject, proof, local)) return;
      auto& entry = table.slots.at(slot);
      // A verification that started later has been here already.
      if (entry.grant && entry.grant->sinceMs > sinceMs) return;
      if (entry.grant) ++table.count.ended;
      entry.grant.emplace(Grant{subject, proof, ++table.serials, sinceMs, sinceMs, table.env.rounds->nowMs(), misses,
          std::move(hold)});
      ++table.count.granted;
      table.sweep();
    }

    std::set<std::string> changed;  // tenants that a notice named meanwhile
    const double sinceMs;

  private:
    PartnerGrants& table;
    Key slot;
    uint64_t node, misses;
    NamespaceRevocations::Proof hold;
    std::optional<Reason> why;  // nothing for a renewal
  };
};

}  // namespace coworkerd::data
