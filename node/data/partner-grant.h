#pragma once

#include "alarm-hints.h"
#include "control-peers.h"
#include "peer-identity.h"
#include "retirement-view.h"
#include "terms.h"
#include "../catalog/tenant-catalog.h"
#include "../control-rounds.h"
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
  // as long as a loaded tenant goes between two checks of its manifest.
  static constexpr double UNLOADED_MS = 60000;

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
  };

  // Why an append took the full verification.
  enum Reason {
    NO_GRANT,            // the first append of this owner, session and term, or the first after a grant ended
    TERM_ENDED,          // this node knows that the term is over or the namespace deleted
    DRAINING,
    MEMBERS_TOO_OLD,
    RETIREMENTS_TOO_OLD,
    CATALOG_TOO_OLD,     // the marker check or the change poll
    UNKNOWN_CHANGE,      // a change notice was lost, unreadable or of an unknown kind
    NODE_RETIRED,        // this node, the owner or a partner of the term
    TENANT_NOT_LOADED,   // its grant served for UNLOADED_MS
    TENANT_CHANGED,      // or was not at one revision throughout the verification
  };
  static constexpr std::array<const char*, 10> REASONS{"noGrant", "termEnded", "draining", "membersTooOld",
      "retirementsTooOld", "catalogTooOld", "unknownChange", "nodeRetired", "tenantNotLoaded", "tenantChanged"};

  struct Counters {
    uint64_t hits = 0;      // appends admitted under a grant, no store request
    uint64_t granted = 0, ended = 0;
    uint64_t refused = 0;   // full verifications that refused the append
    std::array<uint64_t, REASONS.size()> full{};
    uint64_t verifications() const {
      uint64_t sum = 0;
      for (auto n: full) sum += n;
      return sum;
    }
  };

  explicit PartnerGrants(Environment env): env(std::move(env)) {
    KJ_REQUIRE(bool(this->env.revocations) && this->env.rounds && this->env.catalogRunning && this->env.draining,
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
  // verification. It returns what it read and throws to refuse.
  template <class Verify>
  kj::Promise<state::NamespaceRegistration> admit(Subject subject, std::string objectId,
      std::function<bool()> local, Verify verify) {
    // Whoever asks for a later term says that the earlier ones are over.
    if (subject.term > 1) endThrough(subject.shard, subject.term - 1);
    Reason why = NO_GRANT;
    if (auto* grant = usable(subject, objectId, why)) {
      ++count.hits;
      grant->usedMs = env.rounds->nowMs();
      co_return grant->proof.registration;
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
    constexpr std::array<const char*, ControlRounds::KINDS.size()> names{"members", "retirements", "marker", "changes"};
    for (auto kind: ControlRounds::KINDS)
      ages += (ages.empty() ? "" : ",") + field(names[kind], int64_t(env.rounds->ageMs(kind)));
    return "{\"enabled\":true," + field("held", held()) + "," + field("hits", count.hits) + "," +
        field("granted", count.granted) + "," + field("ended", count.ended) +
        ",\"fullVerifications\":{" + field("total", count.verifications()) + "," + field("refused", count.refused) +
        ",\"reasons\":{" + reasons + "}},\"ageMs\":{" + ages + "}}";
  }

private:
  using Key = std::pair<std::string, uint32_t>;
  static Key key(const Shard& shard) { return {shard.namespaceId, shard.number}; }

  struct Grant {
    Subject subject;
    Proof proof;
    double sinceMs;         // the start of its verification
    uint64_t misses;        // of change notices, when it started
    double usedMs;
    // Keeps the registry's entries for the namespace and this exact term,
    // so a revocation recorded at any time stays visible to isRevoked().
    NamespaceRevocations::Proof hold;
  };
  // One per shard with a grant or a verification in flight.
  struct Slot {
    Term over = 0;  // the highest term seen to be over
    size_t pending = 0;
    std::optional<Grant> grant;
  };

  Environment env;
  uint64_t node = 0;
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
  std::optional<Reason> obstacle(const Subject& subject, const Proof& proof, double sinceMs, uint64_t misses) const {
    if (env.draining()) return DRAINING;
    if (env.revocations->isRevoked(subject.shard, subject.term)) return TERM_ENDED;
    if (env.rounds->changesMissed() != misses || env.rounds->missing()) return UNKNOWN_CHANGE;
    if (!env.catalogRunning()) return CATALOG_TOO_OLD;
    if (auto kind = env.rounds->stale(FRESH_MS)) {
      return *kind == ControlRounds::MEMBERS ? MEMBERS_TOO_OLD :
          *kind == ControlRounds::RETIREMENTS ? RETIREMENTS_TOO_OLD : CATALOG_TOO_OLD;
    }
    auto retired = [&](const std::string& id) { return env.retirements.seen(id) || env.rounds->isRetired(id); };
    // This node is one of the partners.
    if (retired(subject.sender.registration.memberId) || std::ranges::any_of(proof.term.partners, retired))
      return NODE_RETIRED;
    if (!proof.tenant) return TENANT_CHANGED;
    if (auto loaded = env.tenants.identity(proof.registration.tenantId)) {
      if (loaded != proof.tenant) return TENANT_CHANGED;
    } else if (!(env.rounds->nowMs() - sinceMs <= UNLOADED_MS)) {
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
    if (auto found = obstacle(subject, grant.proof, grant.sinceMs, grant.misses)) {
      why = *found;
      clear(it);
      return nullptr;
    }
    return &grant;
  }

  // One full verification. The generations and the registry hold are
  // taken before its first store request.
  class Attempt {
  public:
    Attempt(PartnerGrants& table, const Subject& subject, Reason why)
        : table(table), slot(key(subject.shard)), sinceMs(table.env.rounds->nowMs()), node(table.node),
          misses(table.env.rounds->changesMissed()),
          hold(table.env.revocations->hold(subject.shard, subject.term)), why(why) {
      ++table.slots[slot].pending;
      table.attempts.insert(this);
    }
    ~Attempt() {
      table.attempts.erase(this);
      ++table.count.full[why];
      auto it = table.slots.find(slot);
      if (it != table.slots.end() && !--it->second.pending && !it->second.grant) table.slots.erase(it);
    }
    KJ_DISALLOW_COPY_AND_MOVE(Attempt);

    // In the turn in which the verification returned.
    void install(const Subject& subject, const Proof& proof, const std::function<bool()>& local) {
      auto& entry = table.slots.at(slot);
      if (node != table.node || entry.over >= subject.term || !local() || !names(proof, subject)) return;
      auto found = changed.contains(proof.registration.tenantId) ? std::optional(TENANT_CHANGED) :
          table.obstacle(subject, proof, sinceMs, misses);
      if (found) {
        // Without a grant before it, this is why there is still none.
        if (why == NO_GRANT) why = *found;
        return;
      }
      if (entry.grant) ++table.count.ended;
      entry.grant.emplace(Grant{subject, proof, sinceMs, misses, table.env.rounds->nowMs(), std::move(hold)});
      ++table.count.granted;
      table.sweep();
    }

    std::set<std::string> changed;  // tenants that a notice named meanwhile

  private:
    PartnerGrants& table;
    Key slot;
    double sinceMs;
    uint64_t node, misses;
    NamespaceRevocations::Proof hold;
    Reason why;
  };
};

}  // namespace coworkerd::data
