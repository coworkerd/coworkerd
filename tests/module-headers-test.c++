#include "apiserver/state/credentials.h"
#include "apiserver/state/tenant-store.h"
#include "common/state/bucket-marker.h"
#include "common/state/change-list.h"
#include "common/state/hostname-claims.h"
#include "common/state/keys.h"
#include "common/state/manifest.h"
#include "common/state/namespaces.h"
#include "common/state/route-rule.h"
#include "common/state/tenant-ids.h"
#include "node/catalog/dependencies.h"
#include "node/catalog/namespace-owner.h"
#include "node/catalog/tenant-catalog.h"
#include "node/data/alarm-hints.h"
#include "node/data/commit-guard.h"
#include "node/data/keys.h"
#include "node/data/lazy-open.h"
#include "node/data/leaving.h"
#include "node/data/ltx.h"
#include "node/data/owner-log.h"
#include "node/data/partner-log.h"
#include "node/data/read-rules.h"
#include "node/data/restore.h"
#include "node/data/shard-state.h"
#include "node/data/terms.h"
#include "node/data/uploader.h"
#include "peer-messages.capnp.h"

#include <type_traits>

// This translation unit must link without implementations of the contracts.
static_assert(std::is_abstract_v<coworkerd::data::TermStore>);
static_assert(std::is_abstract_v<coworkerd::data::TermPartners>);
static_assert(std::is_abstract_v<coworkerd::data::ltx::Codec>);
static_assert(std::is_abstract_v<coworkerd::data::ltx::Checksums>);
static_assert(std::is_abstract_v<coworkerd::data::ReadRules>);
static_assert(std::is_abstract_v<coworkerd::data::ReadPlanner>);
static_assert(std::is_abstract_v<coworkerd::data::OpenStore>);
static_assert(std::is_abstract_v<coworkerd::data::HintStore>);
static_assert(std::is_abstract_v<coworkerd::data::NodeUploadBudget>);
static_assert(std::is_abstract_v<coworkerd::state::NodeDirectory>);
static_assert(sizeof(coworkerd::state::ComputationId) == 16);
static_assert(std::is_abstract_v<coworkerd::data::UploadStore>);
static_assert(std::is_base_of_v<coworkerd::data::PendingAdmission, coworkerd::data::OwnerLog>);
static_assert(!std::is_copy_constructible_v<coworkerd::data::ReservedCommit>);
static_assert(std::is_move_constructible_v<coworkerd::data::ReservedCommit>);
static_assert(std::is_abstract_v<coworkerd::state::ContentGraph>);
static_assert(std::is_abstract_v<coworkerd::state::ClaimStore>);
static_assert(std::is_abstract_v<coworkerd::control::TenantStorage>);
static_assert(std::is_abstract_v<coworkerd::catalog::CatalogSource>);

int main() {}
