// Count underlying read calls for complete, preloaded Cap'n Proto messages.
// This diagnostic uses the real network and project stream adapter without Docker.
#include "common/rpc-clock.h"

#include <capnp/rpc.capnp.h>
#include <cstdio>
#include <cstring>
#include <vector>

namespace {
class PreloadedStream final: public kj::AsyncIoStream {
public:
  explicit PreloadedStream(kj::ArrayPtr<const kj::byte> bytes): bytes(bytes) {}

  kj::Promise<size_t> tryRead(void* buffer, size_t, size_t maxBytes) override {
    ++reads;
    const size_t size = kj::min(maxBytes, bytes.size());
    if (size > 0) std::memcpy(buffer, bytes.begin(), size);
    bytes = bytes.slice(size);
    return size;
  }

  kj::Promise<void> write(kj::ArrayPtr<const kj::byte>) override {
    return KJ_EXCEPTION(FAILED, "unexpected write in read probe");
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>>) override {
    return KJ_EXCEPTION(FAILED, "unexpected write in read probe");
  }
  kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
  void shutdownWrite() override {}

  size_t reads = 0;

private:
  kj::ArrayPtr<const kj::byte> bytes;
};

void receive(capnp::TwoPartyVatNetwork& network, size_t messages, kj::WaitScope& wait) {
  auto connection = network.accept().wait(wait);
  for (size_t next = 0; next < messages; ++next) {
    auto received = connection->receiveIncomingMessage().wait(wait);
    auto root = KJ_ASSERT_NONNULL(received)->getBody().getAs<capnp::rpc::Message>();
    KJ_REQUIRE(root.getFinish().getQuestionId() == next);
  }
}

void compare(size_t messages, kj::WaitScope& wait) {
  std::vector<kj::byte> wire;
  for (size_t i = 0; i < messages; ++i) {
    capnp::MallocMessageBuilder message;
    message.initRoot<capnp::rpc::Message>().initFinish().setQuestionId(i);
    KJ_REQUIRE(message.getSegmentsForOutput().size() == 1);
    auto flat = capnp::messageToFlatArray(message);
    auto frame = flat.asBytes();
    wire.insert(wire.end(), frame.begin(), frame.end());
  }
  auto wireBytes = kj::arrayPtr(wire.data(), wire.size());
  const auto side = capnp::rpc::twoparty::Side::SERVER;
  const auto& clock = kj::systemCoarseMonotonicClock();

  PreloadedStream bufferedInput(wireBytes);
  capnp::TwoPartyVatNetwork buffered(bufferedInput, side, {}, clock);
  receive(buffered, messages, wait);

  PreloadedStream observedInput(wireBytes);
  coworkerd::RpcWriteObservation writes;
  coworkerd::CountedRpcStream observedStream(observedInput, nullptr, &writes);
  capnp::TwoPartyVatNetwork observed(observedStream, side, {}, clock);
  receive(observed, messages, wait);

  KJ_REQUIRE(bufferedInput.reads == 1 && observedInput.reads == 2 * messages);
  std::printf("frames=%zu wire_bytes=%zu buffered_reads=%zu observed_reads=%zu\n",
      messages, wire.size(), bufferedInput.reads, observedInput.reads);
}
}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  compare(1, io.waitScope);
  compare(8, io.waitScope);
  compare(32, io.waitScope);
}
