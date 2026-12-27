#include "short-caller.h"

#include <capnp/rpc-twoparty.h>
#include <kj/debug.h>
#include <kj/timer.h>

namespace {

using namespace coworkerd;
using namespace coworkerd::short_call;
namespace rpc = coworkerd::v1::rpc;

struct Peer final: rpc::PeerServer::Server {
  Peer(kj::Timer& timer, IncomingCallers& incoming): timer(timer), incoming(incoming) {}
  kj::Promise<void> updateShortCaller(UpdateShortCallerContext context) override {
    ++updates;
    if (fail) return KJ_EXCEPTION(DISCONNECTED, "update failed");
    auto p = context.getParams();
    incoming.update(timer, p.getAttempt(), readCallerLeaseState(timer, p.getState()), p.getClosed());
    if (holdDrain && !p.getClosed()) return kj::NEVER_DONE;
    return kj::READY_NOW;
  }

  kj::Promise<void> shortObject(ShortObjectContext context) override {
    auto id = context.getParams().getAttempt();
    auto entry = incoming.begin(timer, id, {});
    if (id == 2) {
      work = entry->lease;
      co_await kj::Promise<void>(kj::NEVER_DONE);
    }
    if (id == 3) work = watchCallerLease(timer, kj::heap<CallerLeaseServer>(entry->lease));
    auto result = context.initResults().initResult();
    result.initHttp().initValue().setStatus(200);
    KJ_IF_SOME(tail, entry->answered()) { result.setTail(kj::mv(tail)); }
  }

  std::shared_ptr<RequestLease> work;
  kj::Timer& timer;
  IncomingCallers& incoming;
  unsigned updates = 0;
  bool fail = false;
  bool holdDrain = false;
};

void session(kj::Timer& timer) {
  auto calls = kj::heap<IncomingCallers>();
  KJ_REQUIRE(kj::runCatchingExceptions([&] { calls->begin(timer, 0, {}); }) != kj::none);
  auto first = calls->begin(timer, 3, {});
  KJ_REQUIRE(kj::runCatchingExceptions([&] { calls->begin(timer, 3, {}); }) != kj::none);
  auto canceled = first->lease;
  first = nullptr;
  KJ_REQUIRE(canceled->isClosed());
  KJ_REQUIRE(kj::runCatchingExceptions([&] { calls->begin(timer, 2, {}); }) != kj::none);
  auto second = calls->begin(timer, 4, {});
  calls->update(timer, 3, {}, true);
  KJ_REQUIRE(!second->lease->isClosing());
  calls = nullptr;
  KJ_REQUIRE(second->lease->isClosed());
  second = nullptr;
}

void normal(kj::Timer& timer, kj::WaitScope& wait) {
  IncomingCallers calls;
  auto receiver = kj::heap<Peer>(timer, calls);
  auto& peer = *receiver;
  rpc::PeerServer::Client client = kj::mv(receiver);
  auto parent = std::make_shared<RequestLease>(timer);
  for (unsigned i = 1; i <= 100; ++i) {
    auto entry = calls.begin(timer, i, {});
    OutgoingCaller outgoing(timer, client, i, parent);
    KJ_REQUIRE(!outgoing.whenBroken().poll(wait));
    KJ_REQUIRE(entry->answered() == kj::none);
  }
  parent->close();
  wait.poll();
  KJ_REQUIRE(peer.updates == 0, "ordinary short replies sent a caller update");
}

void transitions(kj::TimerImpl& timer, kj::WaitScope& wait) {
  IncomingCallers calls;
  auto receiver = kj::heap<Peer>(timer, calls);
  auto& peer = *receiver;
  rpc::PeerServer::Client client = kj::mv(receiver);
  auto parent = std::make_shared<RequestLease>(timer);
  auto a = calls.begin(timer, 1, {});
  auto b = calls.begin(timer, 2, {});
  OutgoingCaller first(timer, client, 1, parent);
  OutgoingCaller second(timer, client, 2, parent);
  auto pending = a->lease->whenPendingCallInterrupted();
  peer.holdDrain = true;
  parent->abandon(9 * kj::SECONDS);
  wait.poll();
  KJ_REQUIRE(peer.updates == 2 && pending.poll(wait));
  KJ_REQUIRE(a->lease->wasAbandoned() && b->lease->wasAbandoned());
  auto initial = snapshotCallerLease(timer, *parent);
  timer.advanceTo(timer.now() + 3 * kj::SECONDS);
  auto c = calls.begin(timer, 3, initial);
  OutgoingCaller third(timer, client, 3, parent);
  auto background = c->lease->whenPendingCallInterrupted();
  KJ_REQUIRE(!background.poll(wait) && c->lease->remainingMs() == 6000);
  calls.update(timer, 3, {true, false, initial.deadlineNanos + 5000000000}, false);
  KJ_REQUIRE(c->lease->remainingMs() == 6000 && peer.updates == 2);
  parent->close();
  wait.poll();
  KJ_REQUIRE(peer.updates == 5, "an outstanding drain blocked a close");
  KJ_REQUIRE(a->lease->isClosed() && b->lease->isClosed() && c->lease->isClosed());
  KJ_REQUIRE(background.poll(wait));
  KJ_REQUIRE(!first.whenBroken().poll(wait));
}

void background(kj::TimerImpl& timer, kj::WaitScope& wait) {
  IncomingCallers calls;
  auto receiver = kj::heap<Peer>(timer, calls);
  auto& peer = *receiver;
  rpc::PeerServer::Client client = kj::mv(receiver);
  auto parent = std::make_shared<RequestLease>(timer);
  auto entry = calls.begin(timer, 1, {});
  OutgoingCaller outgoing(timer, client, 1, parent);
  auto work = entry->lease;
  auto tail = KJ_REQUIRE_NONNULL(entry->answered());
  entry = nullptr;
  auto retained = outgoing.retain(kj::mv(tail));
  KJ_REQUIRE(!retained.poll(wait) && !work->isClosing() && peer.updates == 0);
  parent->beginDrain(9 * kj::SECONDS);
  wait.poll();
  KJ_REQUIRE(peer.updates == 1 && work->isClosing() && !work->wasAbandoned());
  KJ_REQUIRE(work->remainingMs() == 9000);
  work.reset();
  KJ_REQUIRE(retained.poll(wait), "waiting for the tail kept the lease alive");
  retained.wait(wait);
  KJ_REQUIRE(!parent->isClosed());
  auto next = calls.begin(timer, 2, snapshotCallerLease(timer, *parent));
  auto body = next->lease;
  OutgoingCaller streaming(timer, client, 2, parent);
  auto stream = streaming.retain(KJ_REQUIRE_NONNULL(next->answered()));
  next = nullptr;
  KJ_REQUIRE(!stream.poll(wait) && !body->isClosed());
  timer.advanceTo(timer.now() + 9 * kj::SECONDS);
  wait.poll();
  KJ_REQUIRE(stream.poll(wait) && body->isClosed());
  stream.wait(wait);
}

// Exercise the actual cancellation and capability lifetimes across RPC. In
// particular an already returned value can have a live owner-side mirror.
void wire(kj::Timer& timer, kj::WaitScope& wait) {
  IncomingCallers calls;
  auto receiver = kj::heap<Peer>(timer, calls);
  auto& peer = *receiver;
  capnp::TwoPartyServer server(rpc::PeerServer::Client(kj::mv(receiver)));
  auto pipe = kj::newTwoWayPipe();
  server.accept(kj::mv(pipe.ends[0]));
  capnp::TwoPartyClient transport(*pipe.ends[1]);
  auto client = transport.bootstrap().castAs<rpc::PeerServer>();
  auto parent = std::make_shared<RequestLease>(timer);
  auto send = [&](uint64_t id) {
    auto request = client.shortObjectRequest();
    request.setAttempt(id);
    return request.send();
  };
  {
    auto normal = send(1);
    OutgoingCaller caller(timer, client, 1, parent);
    KJ_REQUIRE(!normal.wait(wait).getResult().hasTail());
  }
  {
    auto pending = send(2);
    OutgoingCaller caller(timer, client, 2, parent);
    KJ_REQUIRE(!pending.poll(wait) && peer.work && !peer.work->isClosing());
  }
  wait.poll();
  KJ_REQUIRE(peer.work->isClosed() && !parent->isClosing() && !peer.updates);
  auto request = send(3);
  OutgoingCaller caller(timer, client, 3, parent);
  auto follow = [&] {
    auto answer = request.wait(wait);
    KJ_REQUIRE(answer.getResult().hasTail());
    return caller.retain(answer.getResult().getTail());
  }();
  KJ_REQUIRE(!follow.poll(wait) && !peer.work->isClosing());
  parent->beginDrain(7 * kj::SECONDS);
  wait.poll();
  KJ_REQUIRE(peer.updates == 1 && peer.work->remainingMs() == 7000);
  parent->close();
  wait.poll();
  KJ_REQUIRE(peer.updates == 2 && peer.work->isClosed());
  KJ_REQUIRE(follow.poll(wait));
  follow.wait(wait);
}

void finalRelease(kj::Timer& timer, kj::WaitScope& wait) {
  IncomingCallers calls;
  auto entry = calls.begin(timer, 1, {});
  auto control = entry->lease;
  auto result = entry->finishValue(kj::NEVER_DONE);
  KJ_REQUIRE(!result.poll(wait));
  control.reset();
  KJ_REQUIRE(result.wait(wait) == kj::none);

  auto slow = calls.begin(timer, 2, {});
  auto work = slow->lease;
  auto tail = KJ_REQUIRE_NONNULL(slow->finishValue(kj::READY_NOW).wait(wait));
  auto done = tail.waitForEndRequest().send();
  KJ_REQUIRE(!done.poll(wait) && !work->isClosing());
  calls.update(timer, 2, {}, true);
  KJ_REQUIRE(work->isClosed());
  done.wait(wait);

  auto cancel = calls.begin(timer, 3, {});
  auto running = cancel->lease;
  {
    auto pending = cancel->finishValue(kj::NEVER_DONE);
    KJ_REQUIRE(!pending.poll(wait));
  }
  KJ_REQUIRE(running->isClosed());
}

void failure(kj::Timer& timer, kj::WaitScope& wait) {
  IncomingCallers calls;
  auto receiver = kj::heap<Peer>(timer, calls);
  receiver->fail = true;
  rpc::PeerServer::Client client = kj::mv(receiver);
  auto parent = std::make_shared<RequestLease>(timer);
  auto entry = calls.begin(timer, 1, {});
  auto work = entry->lease;
  OutgoingCaller outgoing(timer, client, 1, parent);
  auto tail = outgoing.retain(KJ_REQUIRE_NONNULL(entry->answered()));
  entry = nullptr;
  KJ_REQUIRE(!tail.poll(wait));
  parent->abandon();
  KJ_REQUIRE(tail.poll(wait));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { tail.wait(wait); }) != kj::none);
  wait.poll();
  KJ_REQUIRE(work->isClosed() && !parent->isClosed());
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>() + 10 * kj::SECONDS);
  session(timer);
  normal(timer, wait);
  transitions(timer, wait);
  background(timer, wait);
  finalRelease(timer, wait);
  failure(timer, wait);
  wire(timer, wait);
}
