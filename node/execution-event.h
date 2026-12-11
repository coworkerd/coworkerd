#pragma once

#include "coworkerd.capnp.h"
#include "invocation-contract.h"
#include "execution-http-events.h"
#include <kj/async.h>
#include <functional>

namespace coworkerd {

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
};

}  // namespace coworkerd
