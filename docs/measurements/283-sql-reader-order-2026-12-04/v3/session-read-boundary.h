// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#pragma once

#include <capnp/serialize-async.h>
#include <kj/debug.h>
#include <capnp/rpc.capnp.h>
#include <capnp/message.h>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <pthread.h>

namespace workerd::threaded {

// Yield each held read for at most one completed write, without changing RPC flow control.
// The peer must keep reading independently of its writes: the node implements this
// in common/rpc-clock.h, CountedRpcStream::tryReadMessage(), which calls its inner
// AsyncIoMessageStream directly and never waits for RpcWriteObservation.
// This adapter must outlive its read/write promises, as in serveExecutionSocket().
class SessionReadBoundary final: public capnp::MessageStream {
 public:
  SessionReadBoundary(capnp::MessageStream& inner, kj::Function<bool()> queued)
      : inner(inner),
        queued(kj::mv(queued)) {}

  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> tryReadMessage(kj::ArrayPtr<kj::OwnFd> fds,
      capnp::ReaderOptions options,
      kj::ArrayPtr<capnp::word> scratch) override {
    KJ_IF_SOME(error, failed) {
      return error.clone();
    }
    const bool pending = queued();
    trace("read-request", pending);
    if (!writing && !pending) return readInner(fds, options, scratch);
    trace("read-held", pending);
    KJ_IF_SOME(waiter, waitingRead) {
      KJ_REQUIRE(!waiter->isWaiting(), "concurrent session message reads");
    }
    auto gate = kj::newPromiseAndFulfiller<void>();
    waitingRead = kj::mv(gate.fulfiller);
    // One completed write admits this read even if more replies arrived meanwhile.
    // In particular a continuous producer cannot keep an incoming Finish behind it.
    return gate.promise.then([this, fds, options, scratch]() mutable {
      KJ_IF_SOME(error, failed) {
        return kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>>(error.clone());
      }
      trace("read-released");
      return readInner(fds, options, scratch);
    });
  }

  kj::Promise<void> writeMessage(kj::ArrayPtr<const int> fds,
      kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>> segments) override {
    traceOutgoing(segments);
    return track(inner.writeMessage(fds, segments));
  }

  kj::Promise<void> writeMessages(
      kj::ArrayPtr<kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>> messages) override {
    for (auto segments: messages) traceOutgoing(segments);
    return track(inner.writeMessages(messages));
  }

  kj::Maybe<int> getSendBufferSize() override {
    return inner.getSendBufferSize();
  }
  kj::Promise<void> end() override {
    return inner.end();
  }

 private:
  capnp::MessageStream& inner;
  kj::Function<bool()> queued;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> waitingRead;
  kj::Maybe<kj::Exception> failed;
  bool writing = false;

  bool tracing = std::getenv("COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST") != nullptr;
  void trace(const char* phase, unsigned long long value = 0, unsigned long long detail = 0) {
    if (!tracing) return;
    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
    std::fprintf(stderr, "[reader-order] ns=%lld boundary=%p phase=%s writing=%d value=%llu detail=%llu thread=%llu\n",
        static_cast<long long>(ns), static_cast<void*>(this), phase, writing, value, detail, static_cast<unsigned long long>(pthread_self()));
  }
  void traceOutgoing(kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>> segments) {
    if (!tracing) return;
    capnp::SegmentArrayMessageReader reader(segments);
    auto message = reader.getRoot<capnp::rpc::Message>();
    unsigned long long id = 0;
    if (message.isCall()) id = message.getCall().getQuestionId();
    else if (message.isReturn()) id = message.getReturn().getAnswerId();
    else if (message.isFinish()) id = message.getFinish().getQuestionId();
    trace("write-message", static_cast<unsigned>(message.which()), id);
  }
  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> readInner(kj::ArrayPtr<kj::OwnFd> fds,
      capnp::ReaderOptions options, kj::ArrayPtr<capnp::word> scratch) {
    if (!tracing) return inner.tryReadMessage(fds, options, scratch);
    trace("read-start");
    return inner.tryReadMessage(fds, options, scratch).then([this](kj::Maybe<capnp::MessageReaderAndFds>&& result) {
      if (tracing) {
        KJ_IF_SOME(value, result) {
          auto message = value.reader->getRoot<capnp::rpc::Message>();
          unsigned long long id = 0;
          if (message.isCall()) id = message.getCall().getQuestionId();
          else if (message.isReturn()) id = message.getReturn().getAnswerId();
          else if (message.isFinish()) id = message.getFinish().getQuestionId();
          trace("read-message", static_cast<unsigned>(message.which()), id);
        }
      }
      return kj::mv(result);
    });
  }

  void failWrite(const kj::Exception& error) {
    writing = false;
    failed = error.clone();
    KJ_IF_SOME(waiter, waitingRead) {
      if (waiter->isWaiting()) waiter->reject(error.clone());
    }
    waitingRead = kj::none;
  }

  struct WriteLifetime {
    SessionReadBoundary& boundary;
    bool settled = false;
    explicit WriteLifetime(SessionReadBoundary& boundary): boundary(boundary) {}
    ~WriteLifetime() noexcept(false) {
      if (!settled) boundary.failWrite(KJ_EXCEPTION(DISCONNECTED, "session write canceled"));
    }
  };

  kj::Promise<void> track(kj::Promise<void> write) {
    KJ_REQUIRE(!writing, "concurrent session message writes");
    writing = true;
    trace("write-start");
    auto lifetime = kj::heap<WriteLifetime>(*this);
    auto* state = lifetime.get();
    return write
        .then([this, state]() {
      state->settled = true;
      trace("write-complete");
      writing = false;
      KJ_IF_SOME(waiter, waitingRead) {
        if (waiter->isWaiting()) waiter->fulfill();
      }
      waitingRead = kj::none;
    }, [this, state](kj::Exception&& error) {
      state->settled = true;
      failWrite(error);
      kj::throwRecoverableException(kj::mv(error));
    }).attach(kj::mv(lifetime));
  }
};

}  // namespace workerd::threaded
