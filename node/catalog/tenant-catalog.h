#pragma once

#include "state/change-list.h"
#include "state/hostname-claims.h"
#include "state/manifest.h"
#include "state/namespaces.h"

#include <kj/async.h>

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace coworkerd { class StoredFiles; }

// docs/bucket-format.md §§5, 6.1–6.2, 7.1–7.2, 13. Load by claim or the first path
// segment. For an unclaimed hostname consult only the path tenant and
// default. Keep default resident and pin tenants while owning their objects.
namespace coworkerd::catalog {

struct LoadedTenant {
  state::Manifest manifest;
  std::vector<state::Claim> verified;
  // Active definitions and any inline package directories. Non-null in
  // every published view. With a package store the verified directories
  // move out before publication, independently of this tenant's lifetime.
  std::shared_ptr<const std::vector<state::CodeObject>> content;
  // Where the bytes of modules and static files are read. Outlives every view.
  StoredFiles* files = nullptr;
  // Package hash to v2 loader hash. Admission needs only these identities.
  using Packages = std::map<std::string, std::string>;
  std::shared_ptr<const Packages> packages = {};
};
using Tenant = std::shared_ptr<const LoadedTenant>;
enum class LookupError { NOT_FOUND, MISS_LIMIT, CACHE_FULL, STORAGE_UNAVAILABLE };
using Lookup = std::variant<Tenant, LookupError>;
struct CatalogLimits {
  // The age from which the use of a miss has it looked up again, beside the
  // request. Zero for this or the number of entries: no misses are kept.
  uint64_t maxResidentBytes, maxNegativeEntries, negativeTtlMs;
  uint64_t missesPerWindow, windowMs, recheckMs;
  // Independent of residency. A large working set must not start as many
  // store operations when a change gap requires a complete recheck.
  uint64_t maxConcurrentLoads = 256, maxConcurrentHosts = 256, maxRefreshes = 16;
  uint64_t minResidentBytes = 4096;  // minimum charge for the per-tenant indexes
};

struct CatalogUsage {
  uint64_t residentBytes = 0, pinnedBytes = 0, evictions = 0, refusals = 0;
  uint64_t residentCount = 0, pinnedCount = 0;
};

// Fake tenant-scoped reads, delayed revisions, absent objects, a clock and a
// disconnected store. A miss over budget does no I/O. Store errors must
// not become negative cache entries. Already loaded tenants keep serving.
class CatalogSource {
public:
  virtual ~CatalogSource() = default;
  virtual uint64_t monotonicMs() const = 0;
  // List all pages after the hinted claim and take the maximum including
  // that claim. With no usable hint list from the start. Skip current.
  // Verify the winning tenant, random number and original slot against
  // the same hostname in its latest active manifest.
  // Both reads return nullopt only on a proved miss. Fail uncertain reads.
  virtual kj::Promise<std::optional<state::Claim>> latest(std::string hostname) = 0;
  // Check registration and deletion. Read the hinted revision, then list
  // to the end after it. Read the largest successor and repeat until the
  // listing after a read finds none. Restart from a full directory listing
  // for a missing hint or target, or if current exceeds the byte budget.
  // Apply the same budget independently to current and to each revision.
  // An exact fit is allowed. Stop reading an oversized candidate but list after its
  // number. Check deletion again after the final listing, even an empty
  // one (§5). A permanent mark wins over size. An oversized live head
  // fails the read. Never substitute an earlier revision.
  // Only for that proved live head, attach its positive uint64 revision as
  // decimal ASCII bytes without leading zeros or a terminator. An uncertain
  // read or a size error on a hint has no such detail.
  static constexpr kj::Exception::DetailTypeId OVERSIZED_HEAD_DETAIL = 0x636f776b2d6d737aull;
  virtual kj::Promise<std::optional<state::Manifest>> read(std::string tenantId) = 0;
  // Only for an ordinary cold ID lookup. Ownership proofs, explicit
  // revision floors and refreshes always use read().
  virtual kj::Promise<std::optional<state::Manifest>> cold(std::string id) { return read(std::move(id)); }
  // For each active namespace check the live registration's tenant before
  // publication. Return nullopt for an absent or deleted registration.
  // Never open a term there or serve a restoring or deleting entry.
  virtual kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string namespaceId) = 0;
  // Only the definitions and directories of this tenant's active versions.
  // The bytes of modules and static files stay out (cluster-state.md §6).
  // Omit only confirmed absent objects. Continue across independent roots
  // and branches. Trace each missing key (including a missing ancestor) to
  // every affected tenant/Worker/version and report each by name (§6.1).
  // Uncertain I/O, timeout or a partial read fails the promise. Verify hashes
  // and decode before publication. Missing or corrupt content prevents
  // publication and execution. Return STORAGE_UNAVAILABLE without caching
  // a miss. Dependencies::resolve pairs outbound versions per request.
  virtual kj::Promise<std::vector<state::CodeObject>> content(const state::Manifest&) = 0;
  // The same after an edit. Take what is known already, it was verified and
  // a name never gets other bytes. Read only the rest. Keep the versions
  // that this edit replaces: for some seconds other nodes send calls that
  // are locked to them.
  virtual kj::Promise<std::vector<state::CodeObject>> contentAfter(const state::Manifest& next,
      const LoadedTenant& old) { return content(next); }
  // After verification, prefetch the code of newly activated packages
  // and drop the directory bytes that can be recovered by hash.
  virtual kj::Promise<void> prepareContent(LoadedTenant& next, const LoadedTenant* old) { return kj::READY_NOW; }
  virtual StoredFiles* files() const { return nullptr; }
  // Bind the decoded definition to its tenant, Worker and version label.
  // The storage adapter uses state::matchesDefinition for this check.
  virtual bool matchesDefinition(const state::Manifest&, const state::CodeObject&) const = 0;
  // A claimed host has exactly one candidate, even on a route miss.
  // Otherwise compare the path tenant and default under the injected rule.
  // Select installed routes even when new path writes are disabled.
  // Match the query-free path by longest prefix, then exact host, then
  // default on a tie. Return an empty pointer on no match (§7.2).
  virtual Tenant selectRoute(std::string_view hostname, std::string_view path,
      std::span<const Tenant> candidates) const = 0;
};

// Namespace ownership and outbound resolution can substitute these
// operations without linking the catalog.
class TenantAccess {
public:
  TenantAccess() = default;
  TenantAccess(const TenantAccess&) = delete;
  TenantAccess& operator=(const TenantAccess&) = delete;
  virtual ~TenantAccess() = default;
  virtual kj::Promise<Lookup> byId(std::string tenantId) = 0;
  // For synchronous admission after the last wait. A pin keeps a slot
  // resident across replacements and cannot prove this view is current.
  // Adapters without that proof must decline. Do not load or touch the LRU.
  virtual bool isCurrent(const Tenant&) const { return false; }
  // The state of a tenant's manifest. Revision 0: a loaded tenant that a
  // failed check has withdrawn.
  struct Identity {
    uint64_t revision = 0;
    state::ComputationId computation{};
    bool operator==(const Identity&) const = default;
  };
  // What is loaded, if anything. Neither loads nor touches the LRU.
  virtual std::optional<Identity> identity(const std::string&) const { return std::nullopt; }
  virtual void pin(const Tenant&) = 0;
  virtual void unpin(std::string tenantId) = 0;

  struct Admission {
    std::optional<LookupError> refusal;
  };

  // The catalog outlives its observers. On this event loop a withdrawal
  // invalidates local results synchronously. No I/O, catalog reentry or
  // subscription changes from the callback. Recompute afterwards (§7.2).
  class WithdrawalObserver {
  protected:
    explicit WithdrawalObserver(TenantAccess& catalog): catalog(catalog) {
      catalog.observers.push_back(this);
    }
    ~WithdrawalObserver() { std::erase(catalog.observers, this); }
    WithdrawalObserver(const WithdrawalObserver&) = delete;
    WithdrawalObserver& operator=(const WithdrawalObserver&) = delete;
    TenantAccess& catalog;

    // A decorator can delay delivery after byId has decided admission.
    // Pass a per-request receipt only during the synchronous call. Restore
    // the previous scope before yielding, including on a nested call.
    kj::Promise<Lookup> startLookup(const std::string& id, std::shared_ptr<Admission> admission) {
      auto previous = std::move(catalog.starting);
      KJ_DEFER(catalog.starting = std::move(previous));
      catalog.starting = {id, std::move(admission)};
      return catalog.byId(id);
    }

  private:
    friend class TenantAccess;
    virtual void withdrawn(const std::string& tenantId) noexcept = 0;
    // A successful recheck can replace one caller while the rest of the
    // batch is still pending. Retire only obsolete caller selections.
    virtual void replaced(const state::Manifest& current) noexcept = 0;
  };

protected:
  // Take the request's receipt at entry, before the first suspension.
  std::shared_ptr<Admission> takeAdmission(std::string_view id) {
    return starting.id == id ? std::move(starting.admission) : nullptr;
  }

  void notifyWithdrawal(const std::string& id) noexcept {
    for (auto* observer : observers) observer->withdrawn(id);
  }
  void notifyReplacement(const state::Manifest& current) noexcept {
    for (auto* observer : observers) observer->replaced(current);
  }

private:
  struct {
    std::string_view id;
    std::shared_ptr<Admission> admission;
  } starting;
  std::vector<WithdrawalObserver*> observers;
};

// Synchronous callbacks on the catalog loop. One serial per shared ID
// attempt, including retries. Never reenter the catalog from a callback.
// A host probe can disprove a serving claim before its tenant load ends.
class CatalogEvents {
public:
  virtual ~CatalogEvents() noexcept(false) = default;
  // Called once before starting a new nonresident ID load. A waiter
  // joining an admitted load needs no second reservation.
  virtual bool admitsLoad() const = 0;
  virtual uint64_t loading(const std::string& id) = 0;
  virtual bool checking(uint64_t serial, const state::Manifest&) = 0;
  virtual void observed(const state::Claim&) = 0;
  virtual void observed(const state::Manifest&) = 0;
  virtual void forgotten(const std::string& host) = 0;
  virtual void withdrawn(const std::string& id) = 0;
  virtual void retired(const std::string& id, bool deleted) = 0;
  // Check the ticket and return the authorized snapshot before installing.
  // A null pointer vetoes the publication. No wait before installed().
  virtual Tenant accept(uint64_t serial, Tenant, uint64_t checkedAt) = 0;
  virtual void installed(uint64_t serial, const Tenant&) = 0;
  virtual void failedRead(uint64_t serial, const std::string& id) = 0;
};

struct TrialDiagnostic;

class TenantCatalog: public TenantAccess {
public:
  TenantCatalog(CatalogSource&, CatalogLimits, std::string defaultHost, const state::ContentGraph&,
      CatalogEvents* events = nullptr);
  ~TenantCatalog() override;
  kj::Promise<void> start(state::Cursor heads);
  // Share concurrent loads. Never publish a stale result over a newer
  // revision or a deletion. Request references survive refresh and eviction.
  kj::Promise<Lookup> byId(std::string tenantId) override;
  // An activation can follow its upload before the next poll. Require
  // the committed base without admitting the proposed edit to the cache.
  kj::Promise<Lookup> trialBase(std::string tenantId, uint64_t minimum, TrialDiagnostic* diagnostic = nullptr);
  // Lowercase the hostname and strip port and trailing dot before lookup.
  // An invalid name has no owner. Never construct a claim key for it.
  // Exclude the query before choosing tenants and matching routes.
  kj::Promise<Lookup> route(std::string hostname, std::string path);
  // Only the FIFO owns a cached miss. A reader can observe its lifetime,
  // never extend it across a claim, eviction or the original expiry.
  struct PathProof {
    std::weak_ptr<const void> miss;
    uint64_t at = 0, ttl = 0;
    bool valid(uint64_t now) const { return !ttl || (now - at < ttl && !miss.expired()); }
  };
  std::optional<PathProof> absentPathTenant(const std::string& id) const;
  std::optional<PathProof> pathProof(const std::string& canonicalHost) const;
  // Record the cursor before first load. Treat an in-flight load as loaded
  // and reread its latest revision if named during loading. Invalidate both
  // positive and negative hostname results even at the same manifest revision.
  // Recheck all loaded tenants after gaps.
  // Periodic rechecks cover a lost entry without loading unrelated tenants.
  kj::Promise<void> refresh(state::Changes);
  kj::Promise<void> recheckDue();
  kj::Promise<void> retryFailed(const std::set<std::string>& ids);
  bool unavailable() const;  // whether recheckDue() has a tenant that could not be verified
  state::Cursor applied() const;
  // For MISS_LIMIT. Zero if the node can already admit another miss.
  uint64_t missRetryAfterMs() const;
  // Synchronous admission without a load or a change to the eviction order.
  Tenant resident(const std::string& id) const;
  // A hostname admitted from the progress index bypasses route().
  void noteRequest(const std::string& id);
  bool isCurrent(const Tenant&) const override;
  std::optional<Identity> identity(const std::string&) const override;
  // Includes default and unavailable views that must keep ownership pins.
  CatalogUsage usage() const;
  // Pin per owned shard until the last release. Count a tenant's bytes
  // once, regardless of how many shards or admissions hold it.
  void pin(const Tenant&) override;
  void unpin(std::string tenantId) override;
  void evict();
  std::vector<std::string> loadedIds() const;

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::catalog
