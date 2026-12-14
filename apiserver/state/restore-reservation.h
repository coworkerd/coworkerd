#pragma once

#include "tenant-store.h"
#include "../../node/data/restore.h"

#include <functional>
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
};
using SelectRestore = std::function<kj::Promise<std::optional<data::RestoreRequest>>(
    data::Database, RestorePoint)>;

struct RestoreBinding {
  data::RestoreIO::Reservation reservation;
  // A receipt completes a retry. Never copy over an active database.
  bool active;
};

// Pass expected when resuming work already tied to one destination. If the
// name or operation has since been released, only a new request may use it.
// The caller rechecks this binding before activation. No copy starts here.
kj::Promise<RestoreBinding> reserveRestore(TenantStore&, state::NamespaceReader&,
    RestoreOperation, SelectRestore, std::optional<data::RestoreIO::Reservation> expected = {});

}  // namespace coworkerd::control
