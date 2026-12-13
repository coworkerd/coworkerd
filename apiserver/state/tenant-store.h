#pragma once

#include "state/change-list.h"
#include "state/hostname-claims.h"
#include "state/manifest.h"
#include "state/namespaces.h"
#include "state/tenant-ids.h"

#include <kj/async.h>

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

// docs/bucket-format.md §§3–6, 7.1, 9. Read a single tenant per request.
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

class TenantStorage {
public:
  virtual ~TenantStorage() = default;
  virtual kj::Promise<bool> deleted(std::string tenantId) = 0;
  virtual kj::Promise<std::optional<uint64_t>> current(std::string tenantId) = 0;
  virtual kj::Promise<std::optional<state::Manifest>> read(state::ManifestKey) = 0;
  virtual kj::Promise<TenantPage> list(std::string continuation, uint32_t limit) = 0;
  virtual kj::Promise<void> upload(state::CodeObject) = 0;
  virtual kj::Promise<bool> exists(state::CodeKey) = 0;
  virtual kj::Promise<bool> createRevision(state::Manifest) = 0;
  virtual kj::Promise<void> publishCurrent(state::ManifestKey) = 0;
};

// Fakes delay the hint, race the next revision and interrupt each phase.
// Probe upward by name from current. The deleted mark dominates any revision.
// Upload and verify tenant-local content and register namespaces first.
// Losing a conditional create reruns Edit against the winner. Once committed,
// finish claims, current and the writer's change entry before reporting done.
// A retry of unfinished publication must preserve committed identities.
class TenantStore {
public:
  TenantStore(TenantStorage&, state::NamespaceStore&, state::ClaimStore&, state::ChangeStore&,
      state::ChangeKey nextChange, state::ManifestLimits);
  ~TenantStore();
  kj::Promise<std::optional<state::Manifest>> read(std::string tenantId);
  kj::Promise<state::Manifest> commit(std::string tenantId, Edit);
  kj::Promise<TenantPage> list(std::string continuation, uint32_t limit);

private:
  struct State;
  std::unique_ptr<State> state;
};

}  // namespace coworkerd::control
