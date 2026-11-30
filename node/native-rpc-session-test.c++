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

class ExecutionBootstrap final: public rpc::NativeExecutionSession::Server {
public:
  ExecutionBootstrap(coworkerd::NativeExecutionEndpoint endpoint, uint& dispatches, uint& opens)
      : endpoint(endpoint), dispatches(dispatches), opens(opens) {}

  kj::Promise<void> open(OpenContext context) override {
    const auto params = context.getParams();
    const auto attempt = params.getAttempt();
    KJ_REQUIRE(coworkerd::NativeExecutionEndpoint::read(attempt.getEndpoint()) == endpoint);
    KJ_REQUIRE(attempt.getSequence() > lastSequence);
    lastSequence = attempt.getSequence();
    ++opens;
    auto result = context.getResults().initResult();
    result.setAttempt(attempt);
    const auto descriptor = params.getCfBlobJson();
    if (descriptor == "capacity" || descriptor == "stale") {
      if (descriptor == "stale") {
        result.getAttempt().getEndpoint().setExecutionIncarnation(endpoint.executionIncarnation + 1);
      }
      auto refused = result.initRefused();
      refused.setReason(rpc::NativeExecutionRefusal::CAPACITY);
      refused.setResource("mailbox-memory");
      return kj::READY_NOW;
    }
    if (descriptor == "unset") return kj::READY_NOW;
    if (params.hasLease()) {
      return params.getLease().whenEndedRequest().send().ignoreResult().then(
          [this, context = kj::mv(context)]() mutable {
        context.getResults().getResult().initPrepared().setDispatcher(kj::heap<Dispatcher>(dispatches));
      });
    }
    auto prepared = result.initPrepared();
    prepared.setDispatcher(kj::heap<Dispatcher>(dispatches));
    prepared.setBudgetAccepted(params.getBudgetTicket() != 0);
    return kj::READY_NOW;
  }

private:
  coworkerd::NativeExecutionEndpoint endpoint;
  uint& dispatches;
  uint& opens;
  uint64_t lastSequence = 0;
};

void exerciseExecutionReceipts() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  TaskErrors errors;
  kj::TaskSet deferredDeletes(errors);
  uint dispatches = 0;
  uint opens = 0;
  int fds[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
  auto session = coworkerd::NativeRpcSession::create(deferredDeletes);
  session->setStream(io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0])));
  auto peer = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]));
  const coworkerd::NativeExecutionEndpoint endpoint{0, 1, 42, 3, 2, 1};
  coworkerd::CoarseTwoPartyServer server(
      rpc::NativeExecutionSession::Client(kj::heap<ExecutionBootstrap>(endpoint, dispatches, opens)));
  auto listening = server.accept(*peer).eagerlyEvaluate(nullptr);
  session->startExecution({}, endpoint);

  auto open = [&](kj::StringPtr id, kj::StringPtr descriptor, uint64_t ticket = 0) {
    return timer.timeoutAfter(5 * kj::SECONDS,
        session->sendOpen(session->newAttempt(id), descriptor, kj::none, nullptr, ticket)).wait(io.waitScope);
  };
  auto expectFailure = [&](kj::Promise<coworkerd::NativeExecutionOpenResult> response, kj::StringPtr expected) {
    try {
      (void)timer.timeoutAfter(5 * kj::SECONDS, kj::mv(response)).wait(io.waitScope);
    } catch (const kj::Exception& error) {
      KJ_REQUIRE(error.getDescription().contains(expected), error);
      return;
    }
    KJ_FAIL_REQUIRE("native open unexpectedly returned a receipt");
  };

  auto started = kj::newPromiseAndFulfiller<void>();
  auto canceled = kj::newPromiseAndFulfiller<void>();
  {
    auto waiting = session->sendOpen(session->newAttempt("first"), "held", kj::none, nullptr, 0,
        rpc::NativeLeaseControl::Client(kj::heap<WaitingLease>(*started.fulfiller, *canceled.fulfiller)));
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(started.promise)).wait(io.waitScope);
    auto prepared = open("second", "accepted", 7);
    auto& ready = prepared.get<coworkerd::NativeExecutionPrepared>();
    KJ_REQUIRE(ready.budgetAccepted);
    timer.timeoutAfter(5 * kj::SECONDS, ready.dispatcher.getHttpServiceRequest().send()).wait(io.waitScope);
    KJ_REQUIRE(!waiting.poll(io.waitScope) && dispatches == 1);
  }
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(canceled.promise)).wait(io.waitScope);

  auto capacityAttempt = session->newAttempt("third");
  coworkerd::NativeExecutionAttempt duplicate{capacityAttempt.endpoint, kj::str(capacityAttempt.invocationId),
    capacityAttempt.sequence};
  auto capacity = timer.timeoutAfter(5 * kj::SECONDS,
      session->sendOpen(kj::mv(capacityAttempt), "capacity")).wait(io.waitScope);
  auto& refusal = capacity.get<coworkerd::NativeExecutionRefused>();
  KJ_REQUIRE(refusal.reason == rpc::NativeExecutionRefusal::CAPACITY && refusal.resource == "mailbox-memory");
  try {
    auto unexpected = session->sendOpen(kj::mv(duplicate), "capacity");
    KJ_FAIL_REQUIRE("the node submitted the same native attempt twice");
  } catch (const kj::Exception& error) {
    KJ_REQUIRE(error.getDescription().contains("already submitted"), error);
  }
  expectFailure(session->sendOpen(session->newAttempt("fourth"), "stale"), "different attempt");
  expectFailure(session->sendOpen(session->newAttempt("fifth"), "unset"), "no disposition");

  auto received = kj::newPromiseAndFulfiller<void>();
  auto dropped = kj::newPromiseAndFulfiller<void>();
  auto unanswered = session->sendOpen(session->newAttempt("sixth"), "held", kj::none, nullptr, 0,
      rpc::NativeLeaseControl::Client(kj::heap<WaitingLease>(*received.fulfiller, *dropped.fulfiller)));
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(received.promise)).wait(io.waitScope);
  listening = nullptr;
  peer = nullptr;
  try {
    (void)timer.timeoutAfter(5 * kj::SECONDS, kj::mv(unanswered)).wait(io.waitScope);
    KJ_FAIL_REQUIRE("an unanswered open had a receipt after disconnect");
  } catch (const kj::Exception& error) {
    KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED, error);
  }
  KJ_REQUIRE(opens == 6 && dispatches == 1);
  session.reset();
  timer.timeoutAfter(5 * kj::SECONDS, deferredDeletes.onEmpty()).wait(io.waitScope);
}
}  // namespace

int main() {
  exerciseSession();
  exerciseExecutionReceipts();
}
