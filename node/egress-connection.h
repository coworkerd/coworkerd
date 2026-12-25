#pragma once

#include <kj/async-io.h>

#include <sys/socket.h>

namespace coworkerd::egress {

// How the connection to a target ends when its socket is closed. A raw connection resets from the dialling on, and ends
// normally only when that is asked for at its normal end. So whatever else closes it is a reset, also the system when the
// node's process is killed and none of its code runs. A socket whose connection is gone already may refuse the option,
// and needs none.
inline void setClose(kj::AsyncIoStream& stream, bool reset) {
  kj::runCatchingExceptions([&] {
    const struct linger option { .l_onoff = reset, .l_linger = 0 };
    stream.setsockopt(SOL_SOCKET, SO_LINGER, &option, sizeof(option));
  });
}
inline void resetOnClose(kj::AsyncIoStream& stream) { setClose(stream, true); }
inline void endOnClose(kj::AsyncIoStream& stream) { setClose(stream, false); }

// A connection of the kernel to the egress socket. KJ's HTTP server drops a connection, and cancels what it is doing for
// it, as soon as the other side has hung up. That is right for fetch(). A tunnel, though, still has to read what waits in
// the socket: a script that writes, ends and closes hangs up long before the target has everything. From startTunnel() on
// a hang-up is told to the tunnel only.
class KernelConnection final: public kj::AsyncIoStream {
public:
  explicit KernelConnection(kj::Own<kj::AsyncIoStream> inner): inner(kj::mv(inner)) {}

  void startTunnel() { tunnel = true; }

  kj::Promise<void> whenWriteDisconnected() override {
    if (tunnel) return inner->whenWriteDisconnected();
    return inner->whenWriteDisconnected().then([this]() -> kj::Promise<void> {
      if (tunnel) return kj::NEVER_DONE;
      return kj::READY_NOW;
    });
  }

  kj::Promise<size_t> tryRead(void* buffer, size_t minBytes, size_t maxBytes) override {
    return inner->tryRead(buffer, minBytes, maxBytes);
  }
  kj::Maybe<uint64_t> tryGetLength() override { return inner->tryGetLength(); }
  kj::Promise<uint64_t> pumpTo(kj::AsyncOutputStream& output, uint64_t amount) override { return inner->pumpTo(output, amount); }
  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> buffer) override { return inner->write(buffer); }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override { return inner->write(pieces); }
  kj::Maybe<kj::Promise<uint64_t>> tryPumpFrom(kj::AsyncInputStream& input, uint64_t amount) override {
    return inner->tryPumpFrom(input, amount);
  }
  void abortWrite(kj::Exception&& exception) override { inner->abortWrite(kj::mv(exception)); }
  void shutdownWrite() override { inner->shutdownWrite(); }
  void abortRead() override { inner->abortRead(); }
  void getsockopt(int level, int option, void* value, kj::uint* length) override { inner->getsockopt(level, option, value, length); }
  void setsockopt(int level, int option, const void* value, kj::uint length) override {
    inner->setsockopt(level, option, value, length);
  }
  void getsockname(struct sockaddr* address, kj::uint* length) override { inner->getsockname(address, length); }
  void getpeername(struct sockaddr* address, kj::uint* length) override { inner->getpeername(address, length); }
  kj::Maybe<int> getFd() const override { return inner->getFd(); }
  kj::Promise<void> whenPeerClosedWrite() override { return inner->whenPeerClosedWrite(); }

private:
  kj::Own<kj::AsyncIoStream> inner;
  bool tunnel = false;
};

}  // namespace coworkerd::egress
