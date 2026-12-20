#pragma once

#include <cstdint>

namespace coworkerd {
// Bump manually when an inter-node protocol change requires a whole-cluster
// upgrade. Generation 0 is the field-less record used through 0.6.3; generation
// 1 introduced the durable log's dedicated peer sessions (#458).
// Generation 2 uses a separate data log sink for each partner send (#536).
// Generation 3 requests finish for an ended term without a successor.
inline constexpr uint32_t INTER_NODE_GENERATION = 3;
}
