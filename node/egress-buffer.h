#pragma once

#include "native-resource-plan.h"

#include <kj/array.h>

#include <memory>

namespace coworkerd::egress {

// Only charge when allocating a buffer. The bytes stay charged through a blocked
// write and are returned with the array, including on cancellation.
inline kj::Maybe<kj::Array<kj::byte>> tryEgressBuffer(
    const std::shared_ptr<NativeExecutionByteBudget>& memory, size_t size, size_t metadata = 0) {
  if (size == 0 && metadata == 0) return kj::Array<kj::byte>(nullptr);
  if (!memory) return kj::heapArray<kj::byte>(size);
  if (size > UINT64_MAX - metadata) return kj::none;
  auto credit = kj::heap<NativeExecutionByteCredit>(memory, NativeExecutionBytes::EGRESS, size + metadata);
  if (!credit->isAcquired()) return kj::none;
  return kj::heapArray<kj::byte>(size).attach(kj::mv(credit));
}

}  // namespace coworkerd::egress
