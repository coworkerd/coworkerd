#pragma once

#include "native-resource-plan.h"
#include "invocation-rejection.h"
#include "rpc-error.h"
#include <capnp/message.h>
#include <kj/compat/http.h>
#include <memory>
#include <limits>
#include <functional>

namespace coworkerd {

struct BindingMemoryRefused {
  const char* reason;
  kj::Exception rpcError() const {
    return tagRpcError(KJ_EXCEPTION(OVERLOADED, kj::str("jsg.Error: OVERLOADED: ", reason)), "OVERLOADED");
  }
};

inline kj::Promise<void> sendBindingMemoryRefusal(const BindingMemoryRefused& failure,
    kj::HttpMethod method, const kj::HttpHeaders& headers, kj::HttpService::Response& response,
    std::function<void(uint, kj::StringPtr)> outcome = {}, std::function<void()> release = {}) {
  if (outcome) outcome(503, "OVERLOADED");
  if (release) release();
  InvocationRejection refusal{503, "OVERLOADED", failure.reason};
  refusal.notExecuted = refusal.retryable = true;
  auto out = headers.cloneShallow(); out.clear();
  out.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
  const auto body = invocationRefusalBody(refusal, monotonicTimeMs(), refusal.reason);
  auto stream = response.send(503, "Service Unavailable", out, body.size());
  if (method != kj::HttpMethod::HEAD)
    co_await stream->write(kj::arrayPtr(body.data(), body.size()).asBytes());
}

inline std::shared_ptr<NativeExecutionByteCredit> reserveBindingMemory(
    std::shared_ptr<NativeExecutionByteBudget> budget, uint64_t bytes) {
  auto credit = std::make_shared<NativeExecutionByteCredit>(std::move(budget), NativeExecutionBytes::BINDING, bytes);
  if (!credit->isAcquired()) throw BindingMemoryRefused{"node Binding capability memory"};
  return credit;
}

inline std::shared_ptr<NativeExecutionByteCredit> reserveBindingHttpMetadata(
    std::shared_ptr<NativeExecutionByteBudget> budget, kj::StringPtr url, const kj::HttpHeaders& headers) {
  uint64_t bytes = sizeof(kj::HttpHeaders);
  const auto add = [&](uint64_t value) {
    KJ_REQUIRE(value <= UINT64_MAX - bytes, "Binding HTTP metadata size overflow");
    bytes += value;
  };
  add(url.size());
  headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    add(name.size()); add(value.size()); add(sizeof(std::pair<std::string, std::string>));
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
  auto credit = reserveBindingMemory(std::move(memory), sizeof(capnp::MallocMessageBuilder) + uint64_t(words) * sizeof(capnp::word) + caps);
  auto result = std::shared_ptr<capnp::MallocMessageBuilder>(
      new capnp::MallocMessageBuilder(words, capnp::AllocationStrategy::FIXED_SIZE),
      [credit = std::move(credit)](capnp::MallocMessageBuilder* message) { delete message; });
  result->initRoot<capnp::AnyPointer>().set(value);
  return result;
}

}  // namespace coworkerd
