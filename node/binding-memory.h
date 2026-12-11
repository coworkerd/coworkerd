#pragma once

#include "native-resource-plan.h"
#include <capnp/message.h>
#include <kj/compat/http.h>
#include <memory>
#include <limits>

namespace coworkerd {

inline std::shared_ptr<NativeExecutionByteCredit> reserveBindingMemory(
    std::shared_ptr<NativeExecutionByteBudget> budget, uint64_t bytes = 4096) {
  auto credit = std::make_shared<NativeExecutionByteCredit>(std::move(budget), NativeExecutionBytes::BINDING, bytes);
  KJ_REQUIRE(credit->isAcquired(), "node Binding capability memory");
  return credit;
}

inline std::shared_ptr<NativeExecutionByteCredit> reserveBindingHttpMetadata(
    std::shared_ptr<NativeExecutionByteBudget> budget, kj::StringPtr url, const kj::HttpHeaders& headers) {
  uint64_t bytes = 4096;
  const auto add = [&](uint64_t value) {
    KJ_REQUIRE(value <= UINT64_MAX - bytes, "Binding HTTP metadata size overflow");
    bytes += value;
  };
  add(url.size());
  headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    add(name.size()); add(value.size()); add(256);
  });
  return reserveBindingMemory(std::move(budget), bytes);
}

// The copied props may outlive the preparation RPC. Attach their reservation
// to the message itself, including capabilities, rather than to its envelope.
inline std::shared_ptr<capnp::MallocMessageBuilder> copyBindingProps(
    capnp::AnyPointer::Reader value, std::shared_ptr<NativeExecutionByteBudget> memory) {
  if (value.isNull()) return {};
  const auto size = value.targetSize();
  const uint64_t caps = uint64_t(size.capCount) * 64;
  KJ_REQUIRE(size.wordCount < std::numeric_limits<unsigned>::max(), "Binding props size overflow");
  // Include the root pointer and size the first allocation to the full copy.
  // The default builder reserves 8 KiB even for tiny props and can leave that
  // segment unused when the payload is larger than it; neither fits a charge
  // based only on the serialized payload plus the metadata allowance.
  const auto words = static_cast<unsigned>(size.wordCount + 1);
  auto credit = reserveBindingMemory(std::move(memory), 4096 + uint64_t(words) * 8 + caps);
  auto result = std::shared_ptr<capnp::MallocMessageBuilder>(
      new capnp::MallocMessageBuilder(words, capnp::AllocationStrategy::FIXED_SIZE),
      [credit = std::move(credit)](capnp::MallocMessageBuilder* message) { delete message; });
  result->initRoot<capnp::AnyPointer>().set(value);
  return result;
}

}  // namespace coworkerd
