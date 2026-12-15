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
    auto result = co_await store.commit(id, [this](const auto& base) { return edit(base); }, attempt);
    // Fence reentry before the reread. Losing that read cannot grant
    // permission to replay a revision with two successors.
    finished = true;
    if (auto late = std::get_if<LateRevision>(&result)) {
      try {
        co_await store.read(late->key.tenantId);
        failConflict("late deployment revision");
      } catch (kj::Exception& error) {
        markWriteOutcomeUnknown(error);
        throw;
      }
    }

    PublishedTenant published{std::move(std::get<state::Manifest>(result)), {}};
    if (attempt) {
      // A nonzero sequence alone only means that dispatch was attempted.
      // TenantStore has now completed the hint and the change publication.
      const auto& revisions = attempt->revision.change.revisions;
      const auto& key = attempt->changeKey;
      KJ_REQUIRE(attempt->confirmed && key.sequence && key.writer == published.manifest.writer &&
          published.manifest.tenantId == id && revisions.contains(id) &&
          revisions.at(id) == published.manifest.revision, "incomplete deployment publication");
      published.change = key;
    }
    co_return std::move(published);
  }

private:
  template <typename> friend class BucketRegistry;
  DeploymentWrite(TenantStore& store, std::string id, ConditionalEdit edit)
      : store(store), id(std::move(id)), edit(std::move(edit)) {}

  TenantStore& store;
  std::string id;
  ConditionalEdit edit;
  std::optional<Publication> attempt;
  bool busy = false, finished = false;
};

}  // namespace coworkerd::control
