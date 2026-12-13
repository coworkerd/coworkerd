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
#include <variant>
#include <vector>

// docs/bucket-format.md §§2–6, 7.1, 9, 13. Read a single tenant per request.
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
struct StoredCode {
  state::CodeObject content;
  uint64_t ageMs;  // store clock, from the very read that supplied content
};
struct StoredManifest {
  state::Manifest manifest;
  std::string bytes, etag;
};
struct CreatedRevision {
  bool created;
  std::string etag;
};
struct Publication {
  Revision revision;
  state::ChangeKey changeKey;
  std::optional<std::string> baseEtag;  // absent only for revision one
  std::optional<std::string> createdEtag;
};
struct LateRevision {
  state::ManifestKey key;  // conflict requiring a fresh read, outcome uncertain
};
using CommitResult = std::variant<state::Manifest, LateRevision>;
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
  virtual kj::Promise<std::optional<StoredManifest>> read(state::ManifestKey) = 0;
  // Start strictly after this revision (zero for the entire directory).
  // Continue with the returned token when the listing spans pages.
  virtual kj::Promise<ObjectListingPage> listRevisions(std::string tenantId, uint64_t after,
      std::string continuation) = 0;
  virtual kj::Promise<TenantPage> list(std::string continuation, uint32_t limit) = 0;
  // One configured minimum age for both commit preparation and sweeping.
  // Missing age metadata fails fetch. On refresh, upload must put the same
  // verified bytes even if the hash already exists.
  virtual uint64_t sweepAgeMs() const = 0;
  virtual kj::Promise<void> upload(state::CodeObject) = 0;
  virtual kj::Promise<std::optional<StoredCode>> fetch(state::CodeKey) = 0;
  // Validate quotas and return the complete deterministic encoding, writer
  // identity included. Check the actual stored bytes after an ambiguous PUT.
  virtual std::string encode(const state::Manifest&, state::ManifestLimits) const = 0;
  virtual kj::Promise<CreatedRevision> createRevision(state::ManifestKey, std::string bytes) = 0;
  virtual kj::Promise<void> publishCurrent(state::ManifestKey) = 0;
  virtual kj::Promise<MaintenancePage> scan(std::string tenantId, std::string continuation, uint32_t limit) = 0;
  // Walk this tenant's full content closure across every retained revision,
  // including the current one. An uncertain check fails the promise.
  virtual kj::Promise<bool> stillReferenced(state::Key) = 0;
  virtual kj::Promise<void> remove(state::Key) = 0;
};

class TenantStore {
public:
  TenantStore(TenantStorage&, state::NamespaceStore&, state::ClaimStore&, state::ChangeStore&,
      state::ChangeKey nextChange, state::ManifestLimits, const state::ContentGraph&);
  ~TenantStore();
  // Check registration and deletion. List after current in one request and
  // take the largest revision, including the hint if it exists. With no
  // hint or a missing target list the tenant's entire manifest directory.
  // Never stop on a gap. Only definite absence yields nullopt.
  kj::Promise<std::optional<state::Manifest>> read(std::string tenantId);

  // Register namespaces and check the tenant id on every registration.
  // Verify the full code closure under the tenant. Before committing,
  // re-upload each object that no earlier revision references and whose
  // store age exceeds half the sweep age. Revalidate on a new proposal.
  // Store the exact proposal in attempt before creating the next revision.
  // The caller retains this context for one logical edit across awaits and
  // retries. Compare all bytes on read-back. Absence cannot rule out a late
  // create: retry only that identity. Only a proven different winner permits
  // rerunning Edit and revalidating. After creation confirm the predecessor
  // still has baseEtag. For revision one confirm it is the directory maximum.
  // Failed confirmation returns LateRevision. The caller rereads. Never
  // delete the proposal or publish claims, current or changes on this path.
  // A successor may already depend on it. On success finish those steps
  // without reapplying the mutation.
  // With lost context after restart, repair facts under a new writer id.
  // The change list cannot deduplicate an arbitrary edit across restarts.
  kj::Promise<CommitResult> commit(std::string tenantId, Edit, std::optional<Publication>& attempt);
  kj::Promise<TenantPage> list(std::string continuation, uint32_t limit);
  // Keep at least the latest two. Remove all older revisions, including
  // late creates below the retained range, one at a time in ascending order.
  // Confirm the preceding one is gone before the next delete. No unordered
  // batch and no writer-side cleanup after failed confirmation.
  kj::Promise<void> prune(std::string tenantId, uint64_t keep);
  // Administrative pages only. Filter deleted registrations. Restore hints
  // from facts. Return the next continuation, empty at the end.
  // For staged code and orphan registrations, age and a fresh reference
  // check alone cannot exclude concurrent reuse. Defer physical removal
  // without proof that all writers, including delayed creates, are excluded
  // through completion of the delete. A timeout gives no such proof.
  // Reclaim registrations through the namespace deletion flow (§9).
  kj::Promise<std::string> repair(std::string tenantId, std::string continuation, uint32_t limit);
  kj::Promise<std::string> sweep(std::string tenantId, std::string continuation, uint32_t limit);

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::control
