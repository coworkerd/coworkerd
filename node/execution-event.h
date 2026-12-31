#pragma once

#include "coworkerd.capnp.h"
#include "invocation-contract.h"
#include "execution-http-events.h"
#include <kj/async.h>
#include <functional>
#include <memory>

namespace coworkerd {

struct NativeExecutionLifetime;

struct OpenEvent {
  v1::rpc::EventDispatcher::Client dispatcher;
  kj::Promise<void> ready;
  // The threaded durable child can confirm a refusal before issuing the event dispatcher.
  kj::Promise<PreExecutionRefusal> preExecutionRefusal = PreExecutionRefusal::NONE;
  // Owner-local producer: the argument is nanoseconds from the KJ monotonic
  // origin. Its return channel carries values, never a RequestLease pointer.
  std::function<void(int64_t)> responseCompleted;
  std::function<void(int64_t)> requestReleased;
  ExecutionHttpCallbacks httpEvents;
  // Owner-local SQL cancellation. The HTTP service consumes this and calls it
  // only when its request fails/cancels, preserving the existing upload rule.
  std::function<void()> sqlClientDisconnected;
  // Local to the transport loop. Only a public ordinary upgrade installs
  // an endpoint before invoking the prepared HTTP service.
  std::weak_ptr<NativeExecutionLifetime> ordinary;
  // A known HTTP ingress can receive the single-use service at admission.
  // Other callers continue to select an event through dispatcher.
  kj::Maybe<capnp::HttpService::Client> http;
};

}  // namespace coworkerd
