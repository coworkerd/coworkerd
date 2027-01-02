#pragma once

#include "tenant-catalog.h"
#include "../data/alarm-hints.h"
#include "state/namespaces.h"

#include <kj/async.h>

#include <functional>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <variant>

namespace coworkerd { struct AlarmNamespace; }

// docs/bucket-format.md §§5, 7.2, 9 and docs/durable-data-format.md §§6.3,
// 11. A name belongs to one immutable request view. Re-resolve the id for
// the next event, including after waiting for a lease or a socket grant.
namespace coworkerd::catalog {

struct NamespaceOwner {
  Tenant tenant;
  state::NamespaceRegistration registration;
  std::string worker, classOrDatabase;  // full Worker id, class or database name
  std::optional<VersionPin> version;     // only a runnable tenant class has one

  bool database() const { return registration.kind == state::NamespaceRegistration::DATABASE; }
  bool active() const { return database() || version.has_value(); }
  DeploymentState::NamespaceOwner deployment() const;
  bool owns(const data::Shard&) const;
  bool owns(const data::Shard&, const data::Object&) const;
};

// Only positive deletion evidence permits discarding an alarm. NOT_FOUND
// includes cold misses, orphan registrations and inactive restore targets.
// A mapped class without a usable active version is paused. Keep its alarm.
struct NamespaceDeleted {};
using OwnerLookup = std::variant<NamespaceOwner, LookupError, NamespaceDeleted>;

kj::Promise<OwnerLookup> namespaceOwner(state::NamespaceReader&, TenantAccess&, std::string namespaceId);

AlarmNamespace alarmNamespace(const OwnerLookup&);

// One control loop. The bucket reader, catalog and node-wide alarm
// revocations outlive this object and its calls. Pin once per namespace
// until its last shard leaves.
class NamespaceDispatch final: public data::TenantResolver {
public:
  // The backend must read the exact registration key. Only confirmed
  // absence returns nullopt. An inconclusive read must fail the promise.
  NamespaceDispatch(state::NamespaceReader&, TenantAccess&, data::NamespaceRevocations&);
  ~NamespaceDispatch() override;
  KJ_DISALLOW_COPY_AND_MOVE(NamespaceDispatch);

  // Cold discovery, scheduling, takeover and usage attribution resolve
  // before calling synchronous consumers. Charge only registration.tenantId.
  // Held shards and forwarding nodes reuse the immutable registration.
  // Every use selects the current tenant view. A validated name and
  // version can be reused only while that exact view is still current.
  // Feed namespace deletion notices to noticeDeletion() synchronously. Pass
  // only checkedReader() to other node-side term and grant checks. The
  // constructor's reader supplies storage and does not receive notices.
  kj::Promise<OwnerLookup> resolve(std::string namespaceId);
  std::optional<std::string> loadedTenant(const std::string& namespaceId) const override;
  kj::Promise<std::optional<data::ResolvedNamespace>> resolveRegistration(std::string namespaceId) override;
  // Queue cleanup only. The notification runs during revocation, before
  // the caller has finished using its grant.
  std::function<void(const std::string&)> onDeletion;
  void noticeDeletion(const std::string& namespaceId) { revocations.revokeNamespaceDeleted(namespaceId); }
  // For every tenant that a change notice names, loaded here or not, in
  // the turn in which the notice is delivered. No wait and no reentry.
  std::function<void(const std::string& tenantId)> onTenantChange;
  std::shared_ptr<data::NamespaceRevocations> alarmRegistry() const { return revocations.shared_from_this(); }
  state::NamespaceReader& checkedReader() { return reader; }
  // A change notice was lost: what it deleted is unknown. The next use of a
  // namespace without a shard here reads its registration again.
  void forgetKept();

  // Supply only the conditional term create. After OPEN (including on
  // retry), adopt rechecks the namespace and synchronously checks the
  // local lease, exact term and release state at the point of pinning.
  // `known`: the change notices are fresh, so a kept registration answers
  // before the create. It is read from the store after the create in any case.
  kj::Promise<bool> createTerm(data::Shard, std::string tenantId, std::function<kj::Promise<bool>()> create,
      bool known = false);
  using Proof = data::NamespaceRevocations::Proof;
  Proof beginGrant(const data::Shard& shard, data::Term term) { return revocations.begin(shard, term); }
  kj::Promise<OwnerLookup> adopt(data::Shard, data::Term, Proof, std::function<bool()> eligible,
      bool known = false);
  void release(const data::Shard&, data::Term);

  // A periodic catalog recheck installs a new view of an unchanged
  // revision. After a wait, move a selected owner to the resident view
  // only if its binding is identical. False for any other change.
  kj::Promise<bool> current(NamespaceOwner&);

  // Call in the same turn as resolve(), at final admission. On any wait
  // resolve again and retain the original request's pin for comparison.
  bool alarm(const NamespaceOwner&, const data::Shard&, data::Term, const data::Object&,
      const std::string& tenantId) const;
  bool forwarded(const NamespaceOwner&, const data::Shard&, data::Term, const data::Object&,
      const DeploymentState::NamespaceOwner& target, const VersionPin* pinned) const;
  bool socket(const NamespaceOwner&, const data::Shard&, data::Term, const data::Object&,
      const std::string& tenantId, const VersionPin& pinned) const;

  uint64_t builtBindings() const { return bindingBuilds; }
  uint64_t reusedBindings() const { return bindingReuses; }

private:
  friend kj::Promise<OwnerLookup> namespaceOwner(state::NamespaceReader&, TenantAccess&, std::string);
  friend struct NamespaceDispatchTest;
  kj::Promise<OwnerLookup> select(std::string id, bool verifyRegistration);

  // Keep one pending-check list for lookups and conditional term creates.
  // Observe a mark before the shared confirm() reduces its result to bool.
  class CheckedReader final: public state::NamespaceReader {
  public:
    CheckedReader(NamespaceDispatch& dispatch, state::NamespaceReader& source)
        : dispatch(dispatch), source(source) {}
    kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override;
    kj::Promise<bool> deleted(std::string id) override;
    void withdraw(const std::string& id);
    NamespaceDispatch& dispatch;

  private:
    state::NamespaceReader& source;
  } reader;
  TenantAccess& tenants;
  data::NamespaceRevocations& revocations;
  // Exists while a lookup is pending, a shard is owned or the registration
  // is kept. The first adoption can race a deletion before there is a pin.
  struct Entry {
    size_t pending = 0;
    bool registered = false;  // evidence can precede the first tenant load
    state::NamespaceRegistration registration{};
    // A lower bound for overlapping completions, even after a miss.
    uint64_t revision = 0;
    state::ComputationId computation{};
    // Reuse the name and pin only within one immutable publication.
    // Neither the tenant nor its content should stay resident for this.
    struct Binding {
      std::weak_ptr<const LoadedTenant> view;
      std::string worker, classOrDatabase;
      std::optional<VersionPin> version;
    };
    std::optional<Binding> bound;
    uint64_t invalidatedThrough = 0;
    struct Held { data::Term term; Proof proof; };
    std::map<uint32_t, Held> terms;
    // Its place in `kept`: the registration was verified and serves lookups
    // without a shard as well.
    std::optional<std::list<std::string>::iterator> kept;
  };
  std::map<std::string, Entry> entries;
  static constexpr size_t MAX_KEPT = 16384;
  std::list<std::string> kept;  // least recently used first
  uint64_t gaps = 0;            // a lookup from before the last forgetKept() keeps nothing
  void keep(const std::string& id, Entry&);
  void forget(Entry&);
  void settle(const std::string& id, Entry&);  // drops an entry nobody needs
  uint64_t issued = 0;
  uint64_t bindingBuilds = 0, bindingReuses = 0;
};

}  // namespace coworkerd::catalog
