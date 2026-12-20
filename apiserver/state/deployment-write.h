#pragma once

#include "object-store.h"
#include "tenant-store.h"

#include <kj/debug.h>

namespace coworkerd::control {

// The tenant revision and the processed position have different domains.
// An unchanged edit can return a current manifest without a notice.
struct PublishedTenant {
  state::Manifest manifest;
  std::optional<state::ChangeKey> change;

  std::string changeJson() const {
    if (!change) return "null";
    state::key(*change);  // validates the writer alphabet and the nonzero position
    return "{\"writer\":\"" + change->writer + "\",\"sequence\":\"" + std::to_string(change->sequence) + "\"}";
  }
};

// One request, including any explicit resumption of the same publication.
// The admitted writer and its operation outlive all outstanding promises.
class DeploymentWrite {
public:
  KJ_DISALLOW_COPY_AND_MOVE(DeploymentWrite);

  kj::Promise<PublishedTenant> publish() {
    KJ_REQUIRE(!busy && !finished, "deployment already active or settled");
    busy = true;
    KJ_DEFER(busy = false);
    // A refusal before the next read does not settle a prior lost PUT.
    // A proven loss can replace the proposal, even at the same number.
    std::optional<state::ComputationId> pending;
    if (attempt && !attempt->confirmed) pending = attempt->revision.manifest.computation;
    CommitResult result;
    try {
      result = co_await store.commit(id, [this](const auto& base) { return edit(base); }, attempt);
    } catch (kj::Exception& error) {
      // A lost content write during staging has no manifest attempt.
      // Once committed, publication can fail even with a definite refusal
      // at the hint or change object. Never infer success from a position.
      if (!attempt) throw;
      if (attempt->correctionSettled || changes.locallyConfirmed(attempt->changeKey)) {
        // A losing hostname or invalid mapping can already have a
        // published correction, even after the original reply was lost.
        finished = true;
      } else if (isWriteOutcomeUnknown(error) || attempt->confirmed ||
          pending == attempt->revision.manifest.computation) {
        state::markTenantRevisionUnknown(error, {id, attempt->revision.manifest.revision});
      }
      throw;
    }
    // Fence reentry before the reread. Losing that read cannot grant
    // permission to replay a revision with two successors.
    finished = true;
    if (auto late = std::get_if<LateRevision>(&result)) {
      try {
        co_await store.read(late->key.tenantId);
        failConflict("late deployment revision");
      } catch (kj::Exception& error) {
        state::markTenantRevisionUnknown(error, late->key);
        throw;
      }
    }

    PublishedTenant published{std::move(std::get<state::Manifest>(result)), {}};
    if (attempt) {
      // A nonzero sequence alone only means that dispatch was attempted.
      // The writer may have rotated between committing and announcing.
      const auto& revisions = attempt->revision.change.revisions;
      const auto& key = attempt->changeKey;
      KJ_REQUIRE(attempt->confirmed && key.sequence && attempt->revision.manifest.writer == published.manifest.writer &&
          published.manifest.tenantId == id && revisions.contains(id) &&
          revisions.at(id) == published.manifest.revision, "incomplete deployment publication");
      published.change = key;
    }
    co_return std::move(published);
  }

private:
  template <typename> friend class BucketRegistry;
  DeploymentWrite(TenantStore& store, state::ChangeStore& changes, std::string id, ConditionalEdit edit)
      : store(store), changes(changes), id(std::move(id)), edit(std::move(edit)) {}

  TenantStore& store;
  state::ChangeStore& changes;
  std::string id;
  ConditionalEdit edit;
  std::optional<Publication> attempt;
  bool busy = false, finished = false;
};

}  // namespace coworkerd::control
