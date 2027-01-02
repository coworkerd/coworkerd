#pragma once

#include "resident-http-account.h"
#include "native-execution-transport.h"

namespace coworkerd::resident_http {

// The ordinary RPC session owns the attachment. No lane can travel to a
// different executor. An old kernel simply declines this extra registration.
class Channel {
 public:
  Channel(std::shared_ptr<Admission> admission, std::shared_ptr<Report> report, uint64_t session)
      : admission(std::move(admission)), report(std::move(report)), session(session) {}
  ~Channel() noexcept(false) {
    report->available = false;
    report->closed = true;
    bus->stop();
  }

  const std::shared_ptr<Admission> admission;
  const std::shared_ptr<Report> report;
  const uint64_t session;
  const std::shared_ptr<Bus> bus = std::make_shared<Bus>();
  std::vector<Stream> idle;

  void start(NativeExecutionTransport& owner, NativeExecutionEndpoint endpoint, std::string route) {
    auto credit = kj::heap<InvocationSocketCredit>(owner.nativeSockets, InvocationSocket::NATIVE);
    if (!credit->isAcquired()) return;
    auto connecting = owner.timer->timeoutAfter(
        2 * kj::SECONDS, handshake(owner.connectNative(kj::mv(credit)), owner.destination->identity,
                                   std::move(endpoint), std::move(route)));
    reader = kj::mv(connecting)
                 .then([this]() {
                   bus->observe = [row = report](Totals next) { row->publish(next); };
                   admission->announce(report);
                   return bus->readLoop();
                 })
                 .then([this]() { close(); })
                 .eagerlyEvaluate([this](kj::Exception&&) { close(); });
  }

  Stream take() {
    if (idle.empty()) return bus->open();
    auto stream = kj::mv(idle.back());
    idle.pop_back();
    return kj::mv(stream);
  }
  void park(Stream stream) {
    auto& lane = static_cast<Lane&>(*stream);
    lane.releaseIdleBuffer();
    if (!bus->dead && !lane.incomingDone && idle.size() < admission->limit) idle.push_back(kj::mv(stream));
  }

 private:
  kj::Maybe<kj::Promise<void>> reader;
  void close() {
    report->available = false;
    report->closed = true;
    bus->stop();
  }
  kj::Promise<void> handshake(kj::Promise<Stream> opening, std::string identity, NativeExecutionEndpoint endpoint,
                              std::string route) {
    auto stream = co_await kj::mv(opening);
    capnp::MallocMessageBuilder message;
    auto registration = message.initRoot<v1::rpc::NativeExecutionRegistration>();
    registration.setProcessIdentity(identity.c_str());
    registration.setProtocol(v1::rpc::NATIVE_EXECUTION_SESSION_PROTOCOL);
    endpoint.write(registration.initEndpoint());
    registration.setOrdinaryRoute(route.c_str());
    registration.setResidentHttp(report->resident);
    auto preface = kj::str("S", capnp::JsonCodec().encode(registration.asReader()), "\n");
    KJ_REQUIRE(preface.size() <= 4096);
    co_await stream->write(preface.asBytes());
    uint64_t ready[4];
    co_await stream->read(kj::arrayPtr(ready, 4).asBytes());
    KJ_REQUIRE(ready[0] == VERSION && ready[1] == session && ready[2] == report->resident &&
               ready[3] <= UINT32_MAX);
    report->allowance = ready[3];
    bus->wire = kj::mv(stream);
  }
};

struct Installation {
  std::weak_ptr<NativeRpcSession> session;
  std::weak_ptr<NativeExecutionTransport> transport;
};
inline thread_local std::map<std::string, Installation> installed;

// The old session can still own slow requests. Withdraw only its routing
// hint, and only if a replacement did not win while awaiting the response.
inline void withdrawRetired(const std::string& route, const std::shared_ptr<NativeRpcSession>& session,
                            const std::shared_ptr<Channel>& channel) {
  auto current = installed.find(route);
  if (current != installed.end() && current->second.session.lock() == session &&
      session->residentHttp == channel) installed.erase(current);
}
}  // namespace coworkerd::resident_http
