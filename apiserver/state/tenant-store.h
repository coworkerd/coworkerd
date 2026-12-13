#pragma once

#include "state/change-list.h"
#include "state/hostname-claims.h"
#include "state/manifest.h"
#include "state/namespaces.h"
#include "state/tenant-ids.h"

#include <kj/async.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

// docs/bucket-format.md §§2–6, 7.1, 9. Read a single tenant per request.
// Administration lists tenant ids by page. No global index or mirror.
namespace coworkerd::control {

struct TenantPage {
  std::vector<std::string> tenantIds;
  std::string continuation;
};
struct Revision {
  state::Manifest manifest;
  std::vector<state::CodeObject> content;
  std::vector<state::NamespaceRegistration> registrations;
  std::vector<state::Claim> claims;
  state::Change change;
};
using Edit = std::function<Revision(const state::Manifest&)>;
struct Publication {
  Revision revision;
  state::ChangeKey changeKey;
};
struct MaintenanceEntry {
  state::Key key;
  uint64_t ageMs;  // measured on the store clock
};
struct MaintenancePage {
  std::vector<MaintenanceEntry> entries;
  std::string continuation;
};

class TenantStorage {
public:
  virtual ~TenantStorage() = default;
  // Refuse incompatible rewrites and multiple writers without reliable
  // conditional creation. Fakes may change features between attempts.
  virtual kj::Promise<void> checkWriter() = 0;
  virtual kj::Promise<bool> registered(std::string tenantId) = 0;
  virtual kj::Promise<bool> deleted(std::string tenantId) = 0;
  virtual kj::Promise<std::optional<uint64_t>> current(std::string tenantId) = 0;
  virtual kj::Promise<std::optional<state::Manifest>> read(state::ManifestKey) = 0;
  virtual kj::Promise<TenantPage> list(std::string continuation, uint32_t limit) = 0;
  virtual kj::Promise<void> upload(state::CodeObject) = 0;
  virtual kj::Promise<std::optional<state::CodeObject>> fetch(state::CodeKey) = 0;
  // Validate quotas and return the complete deterministic encoding, writer
  // identity included. Check the actual stored bytes after an ambiguous PUT.
  virtual std::string encode(const state::Manifest&, state::ManifestLimits) const = 0;
  virtual kj::Promise<bool> createRevision(state::ManifestKey, std::string bytes) = 0;
  virtual kj::Promise<std::optional<std::string>> readBytes(state::ManifestKey) = 0;
  virtual kj::Promise<void> publishCurrent(state::ManifestKey) = 0;
  virtual kj::Promise<MaintenancePage> scan(std::string tenantId, std::string continuation, uint32_t limit) = 0;
  virtual kj::Promise<bool> stillReferenced(state::Key) = 0;
  virtual kj::Promise<void> remove(state::Key) = 0;
};

class TenantStore {
public:
  TenantStore(TenantStorage&, state::NamespaceStore&, state::ClaimStore&, state::ChangeStore&,
      state::ChangeKey nextChange, state::ManifestLimits, const state::ContentGraph&);
  ~TenantStore();
  // Check registration and deletion, then probe upward from current. Only a
  // definite absence yields nullopt. An uncertain read must fail, including
  // when early revisions might be gone. Repair by listing is separate.
  kj::Promise<std::optional<state::Manifest>> read(std::string tenantId);

  // Register namespaces and verify the tenant's full code closure first.
  // Store the exact proposal in attempt before creating the next revision.
  // The caller retains this context for one logical edit across awaits and
  // retries. Compare all bytes on read-back. Absence cannot rule out a late
  // create: retry only that identity. Only a proven different winner permits
  // rerunning Edit and revalidating. After success finish claims, current
  // and the change entry without reapplying the mutation.
  // With lost context after restart, repair facts under a new writer id.
  // The change list cannot deduplicate an arbitrary edit across restarts.
  kj::Promise<state::Manifest> commit(std::string tenantId, Edit, std::optional<Publication>& attempt);
  kj::Promise<TenantPage> list(std::string continuation, uint32_t limit);
  // Administrative pages only. Filter deleted registrations. Restore hints
  // from facts. Sweep only old staged code or orphan registrations after a
  // fresh reference check. Return the next continuation, empty at the end.
  kj::Promise<std::string> repair(std::string tenantId, std::string continuation, uint32_t limit);
  kj::Promise<std::string> sweep(std::string tenantId, std::string continuation, uint32_t limit,
      uint64_t minimumAgeMs);

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::control
