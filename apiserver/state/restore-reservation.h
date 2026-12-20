#pragma once

#include "tenant-store.h"
#include "../../node/data/restore.h"

#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <variant>

namespace coworkerd::control {

// docs/bucket-format.md §§6.1 and 9. The original request is available
// before history lookup, even when the source no longer has that history.
using RestorePoint = std::variant<int64_t, data::Bookmark>;
struct RestoreOperation {
  std::string tenantId, name, operationId;
  data::Database source;
  RestorePoint requested;
  bool operator==(const RestoreOperation&) const = default;
};
using SelectRestore = std::function<kj::Promise<std::optional<data::RestoreRequest>>(
    data::Database, RestorePoint)>;

struct RestoreBinding {
  data::RestoreIO::Reservation reservation;
  // A receipt completes a retry. Never copy over an active database.
  bool active;
};

// Keep one of these with the tenant writer on its event loop. Only an
// outstanding edit needs process-local state. A new writer recovers the
// binding from the manifest, never from a proposed destination.
class RestoreReservations {
public:
  // The API server reads and selects on a shared reader. Only the
  // conditional publication borrows one of its serial writers.
  using Commit = std::function<kj::Promise<CommitResult>(
      std::string, ConditionalEdit, std::optional<Publication>&)>;
  RestoreReservations(TenantStore& store, state::NamespaceReader& reader, Commit commit = {})
      : store(store), reader(reader), commit(std::move(commit)) {}
  RestoreReservations(const RestoreReservations&) = delete;

  // Pass expected when resuming work already tied to one destination. If the
  // name or operation has since been released, only a new request may use it.
  // The caller rechecks this binding before activation. No copy starts here.
  kj::Promise<RestoreBinding> reserve(RestoreOperation, SelectRestore,
      std::optional<data::RestoreIO::Reservation> expected = {});

private:
  TenantStore& store;
  state::NamespaceReader& reader;
  Commit commit;
  struct Pending {
    RestoreOperation op;
    std::optional<Publication> publication;
    std::weak_ptr<kj::ForkedPromise<RestoreBinding>> active;
  };
  // Only the manifest binds an operation id. After release, a different
  // request can use it while the previous publication is still unresolved.
  std::multimap<std::pair<std::string, std::string>, Pending> pending;
  kj::Promise<RestoreBinding> publish(Pending&, SelectRestore);
};

}  // namespace coworkerd::control
