#pragma once

#include "native-resource-plan.h"
#include <capnp/message.h>
#include <memory>

namespace coworkerd {

inline std::shared_ptr<NativeExecutionByteCredit> reserveBindingMemory(
    std::shared_ptr<NativeExecutionByteBudget> budget, uint64_t bytes = 4096) {
  auto credit = std::make_shared<NativeExecutionByteCredit>(std::move(budget), NativeExecutionBytes::INGRESS, bytes);
  KJ_REQUIRE(credit->isAcquired(), "node Binding capability memory");
  return credit;
}

// The copied props may outlive the preparation RPC. Attach their reservation
// to the message itself, including capabilities, rather than to its envelope.
inline std::shared_ptr<capnp::MallocMessageBuilder> copyBindingProps(
    capnp::AnyPointer::Reader value, std::shared_ptr<NativeExecutionByteBudget> memory) {
  if (value.isNull()) return {};
  const auto size = value.targetSize();
  const uint64_t caps = uint64_t(size.capCount) * 64;
  KJ_REQUIRE(size.wordCount <= (UINT64_MAX - 4096 - caps) / 8, "Binding props size overflow");
  auto credit = reserveBindingMemory(std::move(memory), 4096 + size.wordCount * 8 + caps);
  auto result = std::shared_ptr<capnp::MallocMessageBuilder>(new capnp::MallocMessageBuilder,
      [credit = std::move(credit)](capnp::MallocMessageBuilder* message) { delete message; });
  result->initRoot<capnp::AnyPointer>().set(value);
  return result;
}

}  // namespace coworkerd
