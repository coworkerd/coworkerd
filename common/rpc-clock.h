#pragma once

#include <capnp/rpc-twoparty.h>
#include <capnp/serialize.h>
#include <kj/async-io.h>
#include <kj/debug.h>
#include <kj/time.h>

// Cap'n Proto two-party connections whose network times its outgoing messages with the coarse monotonic clock.
// TwoPartyVatNetwork reads its clock once per message sent, only to say how long the oldest queued message has
// waited; capnp::TwoPartyClient and TwoPartyServer always give it the precise clock, which on a host whose clock
// source has no vDSO reading (hpet: 1.4 microseconds a read) is a system call per message -- about ten
// per request on the node's main thread. The coarse clock is read from the vDSO whatever the clock
// source (14 ns there), at a resolution of one kernel tick.
namespace coworkerd {

struct RpcMessageCounts {
  uint64_t sent = 0, received = 0;
};

struct RpcWriteObservation {
  size_t activeBytes = 0;
  kj::Maybe<kj::ForkedPromise<void>> finished;

  kj::Promise<void> whenActiveWriteFinishes() {
    KJ_IF_SOME(write, finished) { return write.addBranch(); }
    return kj::READY_NOW;
  }
};

class CountedRpcStream final: public capnp::MessageStream {
public:
  CountedRpcStream(kj::AsyncIoStream& connection, RpcMessageCounts* counts, RpcWriteObservation* writes = nullptr)
      : stream(connection), counts(counts), writes(writes) {}
  kj::Promise<kj::Maybe<capnp::MessageReaderAndFds>> tryReadMessage(
      kj::ArrayPtr<kj::OwnFd> fdSpace, capnp::ReaderOptions options, kj::ArrayPtr<capnp::word> scratch) override {
    return stream.tryReadMessage(fdSpace, options, scratch).then([this](auto message) {
      if (counts != nullptr && message != kj::none) ++counts->received;
      return message;
    });
  }
  kj::Promise<void> writeMessage(kj::ArrayPtr<const int> fds,
      kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>> segments) override {
    if (counts != nullptr) ++counts->sent;
    auto result = stream.writeMessage(fds, segments);
    if (writes == nullptr) return result;
    return observeWrite(kj::mv(result), capnp::computeSerializedSizeInWords(segments) * sizeof(capnp::word));
  }
  kj::Promise<void> writeMessages(kj::ArrayPtr<kj::ArrayPtr<const kj::ArrayPtr<const capnp::word>>> messages) override {
    if (counts != nullptr) counts->sent += messages.size();
    auto result = stream.writeMessages(messages);
    if (writes == nullptr) return result;
    size_t bytes = 0;
    for (auto segments: messages) bytes += capnp::computeSerializedSizeInWords(segments) * sizeof(capnp::word);
    return observeWrite(kj::mv(result), bytes);
  }
  kj::Maybe<int> getSendBufferSize() override { return stream.getSendBufferSize(); }
  kj::Promise<void> end() override { return stream.end(); }
private:
  kj::Promise<void> observeWrite(kj::Promise<void> result, size_t bytes) {
    KJ_ASSERT(writes != nullptr && writes->finished == kj::none);
    auto signal = kj::newPromiseAndFulfiller<void>();
    writes->activeBytes = bytes;
    writes->finished = signal.promise.fork();
    return result.attach(kj::defer([state = writes, complete = kj::mv(signal.fulfiller)]() mutable {
      state->activeBytes = 0;
      state->finished = kj::none;
      complete->fulfill();
    }));
  }
  capnp::AsyncIoMessageStream stream;
  RpcMessageCounts* counts;
  RpcWriteObservation* writes;
};

class CoarseTwoPartyClient {
public:
  explicit CoarseTwoPartyClient(kj::AsyncIoStream& connection, capnp::ReaderOptions options = {})
      : network(connection, capnp::rpc::twoparty::Side::CLIENT, options, kj::systemCoarseMonotonicClock()),
        rpcSystem(capnp::makeRpcClient(network)) {}
  CoarseTwoPartyClient(kj::AsyncIoStream& connection, RpcMessageCounts& counts)
      : counted(kj::heap<CountedRpcStream>(connection, &counts)),
        network(*counted, capnp::rpc::twoparty::Side::CLIENT, capnp::ReaderOptions(), kj::systemCoarseMonotonicClock()),
        rpcSystem(capnp::makeRpcClient(network)) {}
  CoarseTwoPartyClient(kj::AsyncIoStream& connection, capnp::ReaderOptions options, RpcWriteObservation& writes)
      : counted(kj::heap<CountedRpcStream>(connection, nullptr, &writes)),
        network(*counted, capnp::rpc::twoparty::Side::CLIENT, options, kj::systemCoarseMonotonicClock()),
        rpcSystem(capnp::makeRpcClient(network)) {}
  KJ_DISALLOW_COPY_AND_MOVE(CoarseTwoPartyClient);
  // As capnp::TwoPartyClient::bootstrap().
  capnp::Capability::Client bootstrap() {
    capnp::word scratch[4]{};
    capnp::MallocMessageBuilder message(scratch);
    auto vatId = message.getRoot<capnp::rpc::twoparty::VatId>();
    vatId.setSide(capnp::rpc::twoparty::Side::SERVER);
    return rpcSystem.bootstrap(vatId);
  }
  kj::Promise<void> onDisconnect() { return network.onDisconnect(); }
  size_t queuedWriteBytes() { return network.getCurrentQueueSize(); }

private:
  kj::Own<CountedRpcStream> counted;
  capnp::TwoPartyVatNetwork network;
  capnp::RpcSystem<capnp::rpc::twoparty::VatId> rpcSystem;
};

// As capnp::TwoPartyServer::accept(kj::AsyncIoStream&): the returned promise resolves when the client disconnects;
// dropping it cancels the connection's RPC.
class CoarseTwoPartyServer {
public:
  explicit CoarseTwoPartyServer(capnp::Capability::Client bootstrapInterface)
      : bootstrapInterface(kj::mv(bootstrapInterface)) {}
  kj::Promise<void> accept(kj::AsyncIoStream& connection, RpcMessageCounts* counts = nullptr) {
    auto state = counts ? kj::heap<Accepted>(connection, bootstrapInterface, *counts)
        : kj::heap<Accepted>(connection, bootstrapInterface);
    auto done = state->network.onDisconnect();
    return done.attach(kj::mv(state));
  }

private:
  struct Accepted {
    Accepted(kj::AsyncIoStream& connection, capnp::Capability::Client& bootstrap)
        : network(connection, capnp::rpc::twoparty::Side::SERVER, capnp::ReaderOptions(), kj::systemCoarseMonotonicClock()),
          rpcSystem(capnp::makeRpcServer(network, kj::cp(bootstrap))) {}
    Accepted(kj::AsyncIoStream& connection, capnp::Capability::Client& bootstrap, RpcMessageCounts& counts)
        : counted(kj::heap<CountedRpcStream>(connection, &counts)),
          network(*counted, capnp::rpc::twoparty::Side::SERVER, capnp::ReaderOptions(), kj::systemCoarseMonotonicClock()),
          rpcSystem(capnp::makeRpcServer(network, kj::cp(bootstrap))) {}
    kj::Own<CountedRpcStream> counted;
    capnp::TwoPartyVatNetwork network;
    capnp::RpcSystem<capnp::rpc::twoparty::VatId> rpcSystem;
  };
  capnp::Capability::Client bootstrapInterface;
};

}  // namespace coworkerd
