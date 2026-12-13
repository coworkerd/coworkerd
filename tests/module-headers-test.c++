#include "peer-messages.capnp.h"
#include "common/state/keys.h"
#include "node/data/keys.h"
#include "node/data/ltx.h"
#include "node/data/read-rules.h"
#include "node/data/terms.h"

#include <type_traits>

// This translation unit must link without implementations of the contracts.
static_assert(std::is_abstract_v<coworkerd::data::TermStore>);
static_assert(std::is_abstract_v<coworkerd::data::TermPartners>);

int main() {}
