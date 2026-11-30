#include "native-rpc-session.h"
#include "native-resource-plan.h"

#include <kj/timer.h>
#include <sys/socket.h>

#include <future>

namespace {
namespace rpc = coworkerd::v1::rpc;

class TaskErrors final: public kj::TaskSet::ErrorHandler {
  void taskFailed(kj::Exception&& error) override {
    kj::throwRecoverableException(kj::mv(error));
  }
};

class WaitingLease final: public rpc::NativeLeaseControl::Server {
public:
  WaitingLease(kj::PromiseFulfiller<void>& called, kj::PromiseFulfiller<void>& canceled)
      : called(called), canceled(canceled) {}

  kj::Promise<void> whenEnded(WhenEndedContext) override {
    called.fulfill();
    return kj::Promise<void>(kj::NEVER_DONE).attach(kj::defer([&signal = canceled] { signal.fulfill(); }));
  }

private:
  kj::PromiseFulfiller<void>& called;
  kj::PromiseFulfiller<void>& canceled;
};

class EndedLease final: public rpc::NativeLeaseControl::Server {
public:
  explicit EndedLease(uint& called): called(called) {}

  kj::Promise<void> whenEnded(WhenEndedContext) override {
    ++called;
    return kj::READY_NOW;
  }

private:
  uint& called;
};

class Dispatcher final: public rpc::EventDispatcher::Server {
public:
  explicit Dispatcher(uint& dispatches): dispatches(dispatches) {}

  kj::Promise<void> getHttpService(GetHttpServiceContext) override {
    ++dispatches;
    return kj::READY_NOW;
  }

private:
  uint& dispatches;
};

class Bootstrap final: public rpc::ThreadedBootstrap::Server {
public:
  explicit Bootstrap(uint& dispatches): dispatches(dispatches) {}

  kj::Promise<void> startNativeEvent(StartNativeEventContext context) override {
    auto lease = context.getParams().getLease();
    return lease.whenEndedRequest().send().ignoreResult().then(
        [this, context = kj::mv(context)]() mutable {
      context.getResults().setDispatcher(kj::heap<Dispatcher>(dispatches));
    });
  }

private:
  uint& dispatches;
};

void exerciseSession() {
  int fds[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
  kj::AutoCloseFd nodeFd(fds[0]);
  kj::AutoCloseFd childFd(fds[1]);
  auto child = std::async(std::launch::async, [fd = fds[1]] {
    kj::AutoCloseFd accepted(fd);
    auto io = kj::setupAsyncIo();
    auto stream = io.lowLevelProvider->wrapSocketFd(kj::mv(accepted));
    uint dispatches = 0;
    coworkerd::CoarseTwoPartyServer server(rpc::ThreadedBootstrap::Client(kj::heap<Bootstrap>(dispatches)));
    server.accept(*stream).wait(io.waitScope);
    return dispatches;
  });
  (void)childFd.release();

  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  TaskErrors errors;
  kj::TaskSet deferredDeletes(errors);
  uint reverseCalls = 0;
  auto called = kj::newPromiseAndFulfiller<void>();
  auto canceled = kj::newPromiseAndFulfiller<void>();
  auto session = coworkerd::NativeRpcSession::create(deferredDeletes);
  constexpr auto kind = coworkerd::InvocationSocket::NATIVE;
  auto budget = std::make_shared<coworkerd::InvocationSocketBudget>(1);
  auto credit = kj::heap<coworkerd::InvocationSocketCredit>(budget, kind);
  KJ_REQUIRE(credit->isAcquired());
  session->setStream(io.lowLevelProvider->wrapSocketFd(kj::mv(nodeFd)).attach(kj::mv(credit)));
  std::weak_ptr<coworkerd::NativeRpcSession> weakSession = session;
  {
    auto bootstrap = session->start({}).castAs<rpc::ThreadedBootstrap>();
    auto open = [&] {
      auto request = bootstrap.startNativeEventRequest();
      request.setLease(kj::heap<EndedLease>(reverseCalls));
      auto response = timer.timeoutAfter(5 * kj::SECONDS, request.send()).wait(io.waitScope);
      return session->retainInvocation(response.getDispatcher());
    };
    rpc::EventDispatcher::Client retained = nullptr;
    {
      auto request = bootstrap.startNativeEventRequest();
      request.setLease(kj::heap<WaitingLease>(*called.fulfiller, *canceled.fulfiller));
      auto waiting = request.send();
      timer.timeoutAfter(5 * kj::SECONDS, kj::mv(called.promise)).wait(io.waitScope);
      retained = open();
      timer.timeoutAfter(5 * kj::SECONDS, retained.getHttpServiceRequest().send()).wait(io.waitScope);
      KJ_REQUIRE(!waiting.poll(io.waitScope) && reverseCalls == 1);
      KJ_REQUIRE(budget->snapshot().owned(kind) == 1, "overlapping requests use one node descriptor");
    }
    // Dropping one open cancels its reverse capability call without ending
    // the RPC session or interfering with a subsequent open.
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(canceled.promise)).wait(io.waitScope);
    auto third = open();
    KJ_REQUIRE(reverseCalls == 2);
    session.reset();
    KJ_REQUIRE(!weakSession.expired(), "both dispatchers can retain the session");
    third = nullptr;
    timer.timeoutAfter(5 * kj::SECONDS, retained.getHttpServiceRequest().send()).wait(io.waitScope);
  }
  KJ_REQUIRE(weakSession.expired(), "last invocation releases the session");
  KJ_REQUIRE(budget->snapshot().owned(kind) == 1, "deferred teardown still owns the descriptor");
  timer.timeoutAfter(5 * kj::SECONDS, deferredDeletes.onEmpty()).wait(io.waitScope);
  KJ_REQUIRE(budget->snapshot().owned(kind) == 0, "socket close returns the descriptor credit");
  KJ_REQUIRE(child.get() == 2);
}
}  // namespace

int main() {
  exerciseSession();
}
