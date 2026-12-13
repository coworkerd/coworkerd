#pragma once

#include "tenant-catalog.h"
#include "state/namespaces.h"

#include <kj/async.h>

#include <string>
#include <variant>

// docs/bucket-format.md §§5, 7.2, 9 and docs/durable-data-format.md §§6.3,
// 11. Alarm recovery and other namespace-only calls have no hostname. Read
// the immutable registration, reject a deleted id and load only its tenant.
// Check that tenant's current manifest for a matching active class or
// database. Names can change while the namespace identity stays fixed.
namespace coworkerd::catalog {

struct NamespaceOwner {
  Tenant tenant;
  state::NamespaceRegistration registration;
  std::string worker, classOrDatabase;
};
using OwnerLookup = std::variant<NamespaceOwner, LookupError>;

// Fake a registration without a manifest reference, a rename, deletion
// during a load and a cold tenant during an outage. Keep the selected
// tenant revision alive for the duration of this request.
kj::Promise<OwnerLookup> namespaceOwner(state::NamespaceReader&, TenantCatalog&, std::string namespaceId);

}  // namespace coworkerd::catalog
