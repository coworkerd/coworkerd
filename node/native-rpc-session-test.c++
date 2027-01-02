#include "native-rpc-session.h"
#include "resident-http-channel.h"
#include "resident-http-limits.h"
#include "native-resource-plan.h"

#include <capnp/rpc.capnp.h>
#include <kj/timer.h>
#include <sys/socket.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <future>
#include <string>
#include <vector>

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

void exerciseWriteObservation() {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  capnp::MallocMessageBuilder call, reply;
  call.initRoot<capnp::rpc::Message>().initCall().setQuestionId(17);
  reply.initRoot<capnp::rpc::Message>().initReturn().setAnswerId(19);
  auto messages = kj::arr(call.getSegmentsForOutput(), reply.getSegmentsForOutput());
  for (bool counted: {false, true}) {
    // The in-process pipe cannot complete a write until the other end reads it.
    auto pipe = kj::newTwoWayPipe();
    coworkerd::RpcMessageCounts counts;
    coworkerd::RpcWriteObservation writes;
    coworkerd::CountedRpcStream writer(*pipe.ends[0], nullptr, &writes);
    coworkerd::RpcWriteObservation reverse;
    auto reader = counted ? kj::heap<coworkerd::CountedRpcStream>(*pipe.ends[1], &counts)
                          : kj::heap<coworkerd::CountedRpcStream>(*pipe.ends[1], reverse);
    writes.whenActiveWriteFinishes().wait(wait);
    auto batch = writer.writeMessages(messages);
    KJ_REQUIRE(!batch.poll(wait) && writes.activeBytes != 0 && writes.waiters == kj::none);
    if (counted) {
      // Multiple opens can finish while the same batch is still active.
      auto abandoned = writes.whenActiveWriteFinishes();
      KJ_REQUIRE(!abandoned.poll(wait));
    }
    auto first = reader->readMessage().wait(wait);
    kj::Promise<void> one = kj::READY_NOW, two = kj::READY_NOW;
    if (counted) {
      one = writes.whenActiveWriteFinishes();
      two = writes.whenActiveWriteFinishes();
      KJ_REQUIRE(!one.poll(wait) && !two.poll(wait));
    }
    auto second = reader->readMessage().wait(wait);
    KJ_REQUIRE(first->getRoot<capnp::rpc::Message>().getCall().getQuestionId() == 17);
    KJ_REQUIRE(second->getRoot<capnp::rpc::Message>().getReturn().getAnswerId() == 19);
    if (!counted) { KJ_REQUIRE(writes.waiters == kj::none); }
    batch.wait(wait);
    one.wait(wait);
    two.wait(wait);
    KJ_REQUIRE(writes.activeBytes == 0 && writes.waiters == kj::none);
    writer.end().wait(wait);
    KJ_REQUIRE(reader->tryReadMessage(nullptr, {}, nullptr).wait(wait) == kj::none);
    KJ_REQUIRE(counts.received == (counted ? 2 : 0));
  }
  for (bool cancel: {false, true}) {
    auto pipe = kj::newTwoWayPipe();
    coworkerd::RpcWriteObservation writes;
    coworkerd::CountedRpcStream writer(*pipe.ends[0], nullptr, &writes);
    auto write = writer.writeMessage(nullptr, call.getSegmentsForOutput());
    auto settled = writes.whenActiveWriteFinishes();
    KJ_REQUIRE(!settled.poll(wait));
    if (cancel) {
      write = nullptr;
    } else {
      pipe.ends[1]->abortRead();
      KJ_REQUIRE(kj::runCatchingExceptions([&] { write.wait(wait); }) != kj::none);
    }
    // The observer tracks memory lifetime. The write itself carries the failure.
    settled.wait(wait);
    KJ_REQUIRE(writes.activeBytes == 0 && writes.waiters == kj::none);
  }
}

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
  using Opens = std::vector<std::pair<std::string, uint64_t>>;

  ExecutionBootstrap(coworkerd::NativeExecutionEndpoint endpoint, uint& dispatches, Opens& opens)
      : endpoint(endpoint), dispatches(dispatches), opens(opens) {}

  kj::Promise<void> open(OpenContext context) override {
    const auto params = context.getParams();
    const auto attempt = params.getAttempt();
    KJ_REQUIRE(coworkerd::NativeExecutionEndpoint::read(attempt.getEndpoint()) == endpoint);
    KJ_REQUIRE(params.getOrdinaryReselected() == (attempt.getInvocationId() == "B"));
    KJ_REQUIRE(attempt.getSequence() > lastSequence);
    lastSequence = attempt.getSequence();
    opens.emplace_back(attempt.getInvocationId().cStr(), lastSequence);
    auto result = context.getResults().initResult();
    result.setAttempt(attempt);
    const auto descriptor = params.getCfBlobJson();
    if (descriptor.startsWith("wal-unavailable")) {
      auto refused = result.initRefused();
      refused.setReason(rpc::NativeExecutionRefusal::WAL_UNAVAILABLE);
      if (descriptor == "wal-unavailable-owner") refused.setOwner(rpc::NativeResourceOwner::PROCESS);
      if (descriptor == "wal-unavailable-resource") refused.setResource(rpc::NativeResource::MEMORY);
      return kj::READY_NOW;
    }
    if (descriptor == "capacity" || descriptor == "stale" || descriptor == "unknown-owner" ||
        descriptor == "unknown-refusal") {
      if (descriptor == "stale") {
        result.getAttempt().getEndpoint().setExecutionIncarnation(endpoint.executionIncarnation + 1);
      }
      auto refused = result.initRefused();
      refused.setReason(descriptor == "unknown-refusal" ? static_cast<rpc::NativeExecutionRefusal>(65535)
          : rpc::NativeExecutionRefusal::CAPACITY);
      refused.setOwner(descriptor == "unknown-owner" ? static_cast<rpc::NativeResourceOwner>(65535)
          : rpc::NativeResourceOwner::MAILBOX);
      refused.setResource(rpc::NativeResource::MEMORY);
      return kj::READY_NOW;
    }
    if (descriptor == "unset") return kj::READY_NOW;
    if (descriptor == "mixed-endpoint" || descriptor == "unsolicited-http") {
      class UnusedHttp final: public capnp::HttpService::Server {};
      auto pair = result.initPrepared();
      pair.setHttp(kj::heap<UnusedHttp>());
      if (descriptor == "mixed-endpoint") pair.setDispatcher(kj::heap<Dispatcher>(dispatches));
      return kj::READY_NOW;
    }
    if (params.hasLease()) {
      return params.getLease().whenEndedRequest().send().ignoreResult().then(
          [this, context = kj::mv(context)]() mutable {
        context.getResults().getResult().initPrepared().setDispatcher(kj::heap<Dispatcher>(dispatches));
      });
    }
    auto prepared = result.initPrepared();
    prepared.setDispatcher(kj::heap<Dispatcher>(dispatches));
    prepared.setBudgetAccepted(params.getBudgetTicket() != 0);
    if (attempt.getInvocationId() == "A") prepared.setResidentInstance(37);
    if (descriptor == "compact") KJ_REQUIRE(params.getResidentInstance() == 37);
    return kj::READY_NOW;
  }

private:
  coworkerd::NativeExecutionEndpoint endpoint;
  uint& dispatches;
  Opens& opens;
  uint64_t lastSequence = 0;
};

kj::Promise<void> acknowledgeRegistration(kj::AsyncIoStream& stream, coworkerd::NativeExecutionEndpoint endpoint,
    bool stale = false, bool durable = false, kj::byte accepted = 'A') {
  kj::byte byte;
  co_await stream.read(kj::arrayPtr(&byte, 1));
  KJ_REQUIRE(byte == 'S');
  std::string body;
  do {
    co_await stream.read(kj::arrayPtr(&byte, 1));
    KJ_REQUIRE(body.size() < 4096);
    if (byte != '\n') body.push_back(byte);
  } while (byte != '\n');
  capnp::MallocMessageBuilder request;
  auto offer = request.initRoot<rpc::NativeExecutionRegistration>();
  capnp::JsonCodec().decode(kj::arrayPtr(body.data(), body.size()), offer);
  KJ_REQUIRE(offer.getProcessIdentity() == "fixture:42" &&
      offer.getProtocol() == rpc::NATIVE_EXECUTION_SESSION_PROTOCOL);
  if (durable) {
    KJ_REQUIRE(offer.getDurableRouteJson() == "route" && offer.getReuseRegisteredSession());
  } else {
    KJ_REQUIRE(offer.getOrdinaryRoute() == "route" && offer.getReuseRegisteredSession());
  }
  auto requested = endpoint;
  requested.executionOwner = requested.executionIncarnation = 0;
  requested.sessionIncarnation = 0;
  KJ_REQUIRE(coworkerd::NativeExecutionEndpoint::read(offer.getEndpoint()) == requested);
  if (stale) ++endpoint.processGeneration;
  co_await stream.write(kj::arrayPtr(&accepted, 1));
  capnp::MallocMessageBuilder reply;
  auto receipt = reply.initRoot<rpc::NativeExecutionEndpoint>();
  endpoint.write(receipt);
  // A registration hint is not proof for a particular tenant object's route.
  if (accepted == 'A') receipt.setRegistrationResident(26);
  co_await capnp::writeMessage(stream, reply);
}

void exerciseRetiredHttpOwner() {
  using namespace coworkerd::resident_http;
  auto io = kj::setupAsyncIo();
  TaskErrors errors;
  kj::TaskSet deletes(errors);
  auto gate = std::make_shared<Admission>(2);
  auto old = coworkerd::NativeRpcSession::create(deletes);
  auto next = coworkerd::NativeRpcSession::create(deletes);
  auto slow = old->use();
  auto channel = old->residentHttp =
      std::make_shared<Channel>(gate, std::make_shared<Report>("w", "p", 1, 1), 1);
  next->residentHttp = std::make_shared<Channel>(gate, std::make_shared<Report>("w", "p", 1, 2), 2);
  installed["route"] = {old, {}};
  withdrawRetired("route", old, channel);
  KJ_REQUIRE(!installed.contains("route") && slow->residentHttp == channel && !channel->bus->dead);
  installed["route"] = {next, {}};
  withdrawRetired("route", old, channel);
  KJ_REQUIRE(installed.at("route").session.lock() == next);
  installed.erase("route");
  slow.reset();
  old.reset();
  next.reset();
  deletes.onEmpty().wait(io.waitScope);
}

void exerciseResidentFailureEvidence() {
  using namespace coworkerd::resident_http;
  for (auto cause : {Outcome::CAPACITY, Outcome::RETIRED}) {
    auto refused = rejection(cause);
    KJ_REQUIRE(refused.status == 503 && refused.code == "OVERLOADED");
    KJ_REQUIRE(refused.json().find("\"dispatched\":false,\"retryable\":true") != std::string::npos);
  }
  auto unsupported = rejection(Outcome::UNSUPPORTED, "cache");
  KJ_REQUIRE(unsupported.status == 501 && unsupported.code == "NOT_SUPPORTED" &&
             unsupported.reason == "NOT_SUPPORTED: cache" && !unsupported.retryable);
  auto expired = rejection(Outcome::EXPIRED);
  KJ_REQUIRE(expired.status == 410 && expired.code == "LEASE_EXPIRED");
  KJ_REQUIRE(expired.json().find("\"dispatched\":false,\"retryable\":false") != std::string::npos);
  for (auto cause : {Outcome::CPU, Outcome::MEMORY, Outcome::PRESSURE}) {
    recordLimit("first", cause);
    KJ_REQUIRE(takeLimit("other") == Outcome::UNCERTAIN);
    auto failure = rejection(takeLimit("first"));
    KJ_REQUIRE(failure.code == (cause == Outcome::CPU ? "CPU_LIMIT_EXCEEDED" :
        cause == Outcome::MEMORY ? "MEMORY_LIMIT_EXCEEDED" : "PROCESS_MEMORY_PRESSURE"));
    KJ_REQUIRE(failure.json().find("retryable") == std::string::npos);
    auto lost = rejection(takeLimit("first"));
    KJ_REQUIRE(lost.code == "RESULT_UNCERTAIN" && !lost.notExecuted);
  }
}

void exerciseIdleEviction() {
  auto io = kj::setupAsyncIo();
  TaskErrors errors;
  kj::TaskSet deferredDeletes(errors);
  auto budget = std::make_shared<coworkerd::NativeSessionIdleBudget>(1);
  auto oldest = coworkerd::NativeRpcSession::create(deferredDeletes);
  auto cached = coworkerd::NativeRpcSession::create(deferredDeletes);
  bool oldEvicted = false, newEvicted = false;
  auto oldUse = oldest->use();
  oldest->enableIdleCache(budget, [&] { oldEvicted = true; oldest.reset(); });
  oldUse.reset();
  auto caller = cached->use();
  cached->enableIdleCache(budget, [&] { newEvicted = true; cached.reset(); });
  uint dispatches = 0;
  auto dispatcher = cached->retainInvocation(kj::heap<Dispatcher>(dispatches));
  caller.reset();
  KJ_REQUIRE(!oldEvicted && !newEvicted && budget->used() == 1);
  dispatcher.getHttpServiceRequest().send().wait(io.waitScope);
  dispatcher = nullptr;
  KJ_REQUIRE(dispatches == 1 && oldEvicted && !newEvicted && cached,
      "returning a hot session evicts the oldest idle session, not itself");
  cached->disableIdleCache(); cached.reset();
  deferredDeletes.onEmpty().wait(io.waitScope);
  KJ_REQUIRE(budget->used() == 0);
}

void exerciseExecutionReceipts() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  TaskErrors errors;
  kj::TaskSet deferredDeletes(errors);
  uint dispatches = 0;
  ExecutionBootstrap::Opens opens;
  int fds[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
  auto session = coworkerd::NativeRpcSession::create(deferredDeletes);
  session->setStream(io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0])));
  auto peer = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]));
  const coworkerd::NativeExecutionEndpoint endpoint{0, "fixture-epoch", 42, 3, 2, 1};
  coworkerd::CoarseTwoPartyServer server(
      rpc::NativeExecutionSession::Client(kj::heap<ExecutionBootstrap>(endpoint, dispatches, opens)));
  auto listening = acknowledgeRegistration(*peer, endpoint).then([&] { return server.accept(*peer); })
      .eagerlyEvaluate(nullptr);
  auto requested = endpoint;
  requested.executionOwner = requested.executionIncarnation = 0;
  requested.sessionIncarnation = 0;
  auto registration = timer.timeoutAfter(5 * kj::SECONDS,
      session->registerExecution({}, "fixture:42", requested, "route", false)).wait(io.waitScope);
  const auto& result = KJ_REQUIRE_NONNULL(registration);
  KJ_REQUIRE(result.endpoint == endpoint && !result.reuseRegisteredSession);
  KJ_REQUIRE(session->residentInstance("route") == 26 && session->residentInstance("other") == 0);

  auto idleBudget = std::make_shared<coworkerd::NativeSessionIdleBudget>(32);
  {
    auto registering = session->use();
    session->enableIdleCache(idleBudget, [] { KJ_FAIL_REQUIRE("single session exhausted idle cache"); });
    KJ_REQUIRE(idleBudget->used() == 0);
  }
  KJ_REQUIRE(idleBudget->used() == 1);

  auto submitted = session->whenFirstOpenSubmitted();
  ExecutionBootstrap::Opens registered;
  auto registerAttempt = [&](const coworkerd::NativeExecutionAttempt& attempt) {
    KJ_REQUIRE(attempt.endpoint == endpoint);
    registered.emplace_back(attempt.invocationId.cStr(), attempt.sequence);
  };
  {
    auto a = session->prepareOpen("A", "accepted");
    KJ_REQUIRE(idleBudget->used() == 0, "unsent preparation pins session");
    {
      auto abandoned = session->prepareOpen("abandoned", "accepted");
      timer.afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
    }
    KJ_REQUIRE(!submitted.poll(io.waitScope));
    auto b = session->prepareOpen("B", "accepted", kj::none, nullptr, 0, kj::none, false, true);
    auto sentB = b.send([&](const coworkerd::NativeExecutionAttempt& attempt) {
      KJ_REQUIRE(opens.empty(), "the attempt must be registered before the peer can see it");
      registerAttempt(attempt);
      try {
        (void)a.send(registerAttempt);
        KJ_FAIL_REQUIRE("attempt registration submitted another request reentrantly");
      } catch (const kj::Exception& error) {
        KJ_REQUIRE(error.getDescription().contains("during attempt registration"), error);
      }
    });
    auto sentA = a.send(registerAttempt);
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(submitted)).wait(io.waitScope);
    KJ_REQUIRE(!session->abandonUnopened());
    auto firstReady = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(sentB)).wait(io.waitScope);
    auto secondReady = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(sentA)).wait(io.waitScope);
    KJ_REQUIRE(firstReady.is<coworkerd::NativeExecutionPrepared>() &&
        secondReady.is<coworkerd::NativeExecutionPrepared>());
    auto instance = secondReady.get<coworkerd::NativeExecutionPrepared>().residentInstance;
    KJ_REQUIRE(instance == 37 && firstReady.get<coworkerd::NativeExecutionPrepared>().residentInstance == 0);
    KJ_REQUIRE(session->residentInstance("route") == 26);
    session->noteResident("route", 2, instance);
    session->noteResident("route", 1, 0);
    KJ_REQUIRE(session->residentInstance("route") == instance &&
        session->residentInstance("new-version") == 0);
    const ExecutionBootstrap::Opens expected{{"B", 1}, {"A", 2}};
    KJ_REQUIRE(opens == expected && registered == expected,
        "every submitted open arrives in submission order, and an abandoned open consumes no sequence");
    KJ_REQUIRE(idleBudget->used() == 0, "prepared dispatchers pin their session after receipt");
  }

  KJ_REQUIRE(idleBudget->used() == 1, "final dispatcher release returns session to idle");
  {
    auto compact = session->prepareOpen("compact", "compact", kj::none, nullptr, 0,
        kj::none, false, false, session->residentInstance("route"));
    auto reply = compact.send(registerAttempt).wait(io.waitScope);
    KJ_REQUIRE(reply.is<coworkerd::NativeExecutionPrepared>());
    session->noteResident("route", registered.back().second, 0);
    KJ_REQUIRE(session->residentInstance("route") == 0);
  }

  auto open = [&](kj::StringPtr id, kj::StringPtr descriptor, uint64_t ticket = 0) {
    return timer.timeoutAfter(5 * kj::SECONDS,
        session->prepareOpen(id, descriptor, kj::none, nullptr, ticket).send(registerAttempt)).wait(io.waitScope);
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
  using coworkerd::NativeExecutionBytes;
  auto nodeOpenMemory = std::make_shared<coworkerd::NativeExecutionByteBudget>(4ull << 20);
  const auto openKind = static_cast<size_t>(NativeExecutionBytes::OPEN);
  constexpr uint64_t heldOpenBytes = 4096 + 4;
  {
    auto heldOpenCredit = session->reserveOpenWrite(nodeOpenMemory, heldOpenBytes);
    auto waiting = session->prepareOpen("first", "held", kj::none, nullptr, 0,
        rpc::NativeLeaseControl::Client(kj::heap<WaitingLease>(*started.fulfiller, *canceled.fulfiller)))
        .send(registerAttempt).fork();
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(started.promise)).wait(io.waitScope);
    auto busyRemainder = session->reserveOpenWrite(nodeOpenMemory,
        coworkerd::NativeRpcSession::OPEN_WRITE_LIMIT - heldOpenBytes);
    KJ_REQUIRE(nodeOpenMemory->snapshot()[openKind] == coworkerd::NativeRpcSession::OPEN_WRITE_LIMIT);
    const auto sentBefore = registered.size();
    try {
      (void)session->reserveOpenWrite(nodeOpenMemory, heldOpenBytes);
      KJ_FAIL_REQUIRE("a busy session admitted another open after using its entire memory budget");
    } catch (const kj::Exception& error) {
      KJ_REQUIRE(error.getType() == kj::Exception::Type::OVERLOADED &&
          error.getDescription().contains("node native open memory"), error);
    }
    KJ_REQUIRE(registered.size() == sentBefore && opens.size() == sentBefore);
    KJ_REQUIRE(nodeOpenMemory->snapshot()[openKind] == coworkerd::NativeRpcSession::OPEN_WRITE_LIMIT,
        "refusal must return the node side of the failed reservation");
    busyRemainder.reset();
    KJ_REQUIRE(nodeOpenMemory->snapshot()[openKind] == heldOpenBytes);
    expectFailure(timer.timeoutAfter(1 * kj::MILLISECONDS, waiting.addBranch()), "timed out");
    auto receiptObserver = waiting.addBranch();
    auto prepared = open("second", "accepted", 7);
    auto& ready = prepared.get<coworkerd::NativeExecutionPrepared>();
    KJ_REQUIRE(ready.budgetAccepted);
    timer.timeoutAfter(5 * kj::SECONDS, ready.dispatcher.getHttpServiceRequest().send()).wait(io.waitScope);
    KJ_REQUIRE(!receiptObserver.poll(io.waitScope) && dispatches == 1);
    prepared = coworkerd::NativeExecutionRefused{rpc::NativeExecutionRefusal::UNAVAILABLE,
        rpc::NativeResourceOwner::UNSPECIFIED, rpc::NativeResource::UNSPECIFIED};
    KJ_REQUIRE(idleBudget->used() == 0, "pending receipt observer pins session after other dispatchers end");
    KJ_REQUIRE(std::count_if(opens.begin(), opens.end(),
        [](const auto& open) { return open.first == "first"; }) == 1);
  }
  KJ_REQUIRE(nodeOpenMemory->snapshot()[openKind] == 0);
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(canceled.promise)).wait(io.waitScope);

  KJ_REQUIRE(idleBudget->used() == 1, "canceling final receipt observer restores idle slot");

  auto capacityAttempt = session->prepareOpen("third", "capacity");
  auto capacity = timer.timeoutAfter(5 * kj::SECONDS,
      capacityAttempt.send(registerAttempt)).wait(io.waitScope);
  auto& refusal = capacity.get<coworkerd::NativeExecutionRefused>();
  KJ_REQUIRE(refusal.reason == rpc::NativeExecutionRefusal::CAPACITY &&
      refusal.owner == rpc::NativeResourceOwner::MAILBOX && refusal.resource == rpc::NativeResource::MEMORY);
  try {
    (void)capacityAttempt.send(registerAttempt);
    KJ_FAIL_REQUIRE("the node submitted the same native attempt twice");
  } catch (const kj::Exception& error) {
    KJ_REQUIRE(error.getDescription().contains("already submitted"), error);
  }
  expectFailure(session->prepareOpen("fourth", "stale").send(registerAttempt), "different attempt");
  expectFailure(session->prepareOpen("fifth", "unset").send(registerAttempt), "no disposition");
  expectFailure(session->prepareOpen("future-refusal", "unknown-refusal").send(registerAttempt), "unknown refusal");
  expectFailure(session->prepareOpen("future-owner", "unknown-owner").send(registerAttempt), "known owner and resource");
  expectFailure(session->prepareOpen("unready-wal", "wal-unavailable").send(registerAttempt),
      "received a durable refusal on an ordinary execution session");

  uint extraLeaseCalls = 0;
  expectFailure(session->prepareOpen("mixed", "mixed-endpoint", kj::none, nullptr, 0,
      rpc::NativeLeaseControl::Client(kj::heap<EndedLease>(extraLeaseCalls)), false, false, 0, false, true)
      .send(registerAttempt), "ambiguous HTTP execution receipt");
  expectFailure(session->prepareOpen("unexpected", "unsolicited-http").send(registerAttempt),
      "unexpected or ambiguous HTTP execution receipt");
  KJ_REQUIRE(extraLeaseCalls == 0);
  auto received = kj::newPromiseAndFulfiller<void>();
  auto dropped = kj::newPromiseAndFulfiller<void>();
  auto unanswered = session->prepareOpen("sixth", "held", kj::none, nullptr, 0,
      rpc::NativeLeaseControl::Client(kj::heap<WaitingLease>(*received.fulfiller, *dropped.fulfiller)))
      .send(registerAttempt);
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(received.promise)).wait(io.waitScope);
  listening = nullptr;
  peer = nullptr;
  try {
    (void)timer.timeoutAfter(5 * kj::SECONDS, kj::mv(unanswered)).wait(io.waitScope);
    KJ_FAIL_REQUIRE("an unanswered open had a receipt after disconnect");
  } catch (const kj::Exception& error) {
    KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED, error);
  }
  KJ_REQUIRE(opens.size() == 14 && opens == registered && dispatches == 1);
  session.reset();
  timer.timeoutAfter(5 * kj::SECONDS, deferredDeletes.onEmpty()).wait(io.waitScope);
}

void exerciseDurableExecutionRefusals() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  TaskErrors errors;
  kj::TaskSet deferredDeletes(errors);
  uint dispatches = 0;
  ExecutionBootstrap::Opens opens;
  int fds[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
  auto session = coworkerd::NativeRpcSession::create(deferredDeletes);
  session->setStream(io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0])));
  auto peer = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]));
  const coworkerd::NativeExecutionEndpoint endpoint{0, "fixture-epoch", 42, 3, 2, 1};
  coworkerd::CoarseTwoPartyServer server(
      rpc::NativeExecutionSession::Client(kj::heap<ExecutionBootstrap>(endpoint, dispatches, opens)));
  auto listening = acknowledgeRegistration(*peer, endpoint, false, true)
      .then([&] { return server.accept(*peer); }).eagerlyEvaluate(nullptr);
  const coworkerd::NativeExecutionEndpoint requested{0, "fixture-epoch", 42, 0, 0, 0};
  auto registered = timer.timeoutAfter(5 * kj::SECONDS,
      session->registerExecution({}, "fixture:42", requested, "route", true)).wait(io.waitScope);
  KJ_REQUIRE(KJ_REQUIRE_NONNULL(registered).endpoint == endpoint);
  {
    auto route = session->newObjectRoute();
    KJ_REQUIRE(route.residentInstance() == 0 && route.objectTree() == 0);
    auto submit = [&](kj::StringPtr id, kj::StringPtr descriptor, uint64_t instance) {
      auto pending = session->prepareOpen(id, descriptor, kj::none, nullptr, 0, kj::none, false, false,
          instance, false, false, kj::none, &route);
      auto result = timer.timeoutAfter(5 * kj::SECONDS,
          pending.send([](const auto&) {})).wait(io.waitScope);
      return result.get<coworkerd::NativeExecutionPrepared>().residentInstance;
    };
    const auto instance = submit("A", "accepted", 0);
    KJ_REQUIRE(instance == 37);
    session->noteResident(route, 1, instance);
    KJ_REQUIRE(route.residentInstance() == 37 && session->newObjectRoute().residentInstance() == 0);
    auto oldPeer = submit("compact", "compact", route.residentInstance());
    KJ_REQUIRE(oldPeer == 0);
    session->noteResident(route, 2, oldPeer);
    session->noteResident(route, 1, instance);
    KJ_REQUIRE(route.residentInstance() == 0, "delayed proof must not restore a stale route");
  }
  auto open = [&](kj::StringPtr descriptor) {
    auto request = session->prepareOpen("unready-wal", descriptor);
    return timer.timeoutAfter(5 * kj::SECONDS,
        request.send([](const auto&) {})).wait(io.waitScope);
  };
  KJ_REQUIRE(open("wal-unavailable").get<coworkerd::NativeExecutionRefused>().reason ==
      rpc::NativeExecutionRefusal::WAL_UNAVAILABLE);
  for (auto descriptor: {"wal-unavailable-owner", "wal-unavailable-resource"}) {
    auto error = kj::runCatchingExceptions([&] { (void)open(descriptor); });
    KJ_REQUIRE(error != kj::none, "invalid durable capacity fields yielded a receipt", descriptor);
    KJ_REQUIRE(KJ_ASSERT_NONNULL(error).getDescription().contains("unexpected capacity fields"));
  }
  KJ_REQUIRE(dispatches == 0 && opens.size() == 5);
  session.reset();
  timer.timeoutAfter(5 * kj::SECONDS, deferredDeletes.onEmpty()).wait(io.waitScope);
}

void exerciseExistingExecutionHint() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  TaskErrors errors;
  kj::TaskSet deferredDeletes(errors);
  const coworkerd::NativeExecutionEndpoint endpoint{0, "fixture-epoch", 42, 3, 2, 1};
  const coworkerd::NativeExecutionEndpoint requested{0, "fixture-epoch", 42, 0, 0, 0};
  for (auto [durable, stale]: {std::pair{false, false}, std::pair{false, true},
                                  std::pair{true, false}, std::pair{true, true}}) {
    int fds[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
    auto session = coworkerd::NativeRpcSession::create(deferredDeletes);
    session->setStream(io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0])));
    auto peer = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]));
    auto listening = acknowledgeRegistration(*peer, endpoint, stale, durable, 'H').eagerlyEvaluate(nullptr);
    try {
      auto reply = timer.timeoutAfter(5 * kj::SECONDS,
          session->registerExecution({}, "fixture:42", requested, "route", durable)).wait(io.waitScope);
      KJ_REQUIRE(!stale && KJ_REQUIRE_NONNULL(reply).endpoint == endpoint &&
          KJ_REQUIRE_NONNULL(reply).reuseRegisteredSession);
    } catch (const kj::Exception& error) {
      KJ_REQUIRE(stale && error.getDescription().contains("different generation or session"), error);
    }
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(listening)).wait(io.waitScope);
    KJ_REQUIRE(session->getFd() == kj::none, "a route confirmation does not retain its lookup socket");
  }
}

kj::Promise<void> refuseRegistration(kj::AsyncIoStream& stream, kj::ArrayPtr<const kj::byte> receipt) {
  char byte;
  do {
    co_await stream.read(kj::arrayPtr(&byte, 1).asBytes());
  } while (byte != '\n');
  co_await stream.write(receipt);
  stream.shutdownWrite();
}

void reportRegistrationResource() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  TaskErrors errors;
  kj::TaskSet deferredDeletes(errors);
  using Resource = coworkerd::v1::rpc::NativeResource;
  for (auto resource: {Resource::DESCRIPTORS, Resource::MEMORY, Resource::UNSPECIFIED}) {
    int fds[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
    auto session = coworkerd::NativeRpcSession::create(deferredDeletes);
    session->setStream(io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0])));
    auto peer = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]));
    const kj::byte reply[] = {'L', static_cast<kj::byte>(resource)};
    auto listening = refuseRegistration(*peer, kj::arrayPtr(reply, 2)).eagerlyEvaluate(nullptr);
    const coworkerd::NativeExecutionEndpoint requested{0, "fixture-epoch", 42, 0, 0, 0};
    try {
      (void)timer.timeoutAfter(5 * kj::SECONDS,
          session->registerExecution({}, "fixture:42", requested, "route", false)).wait(io.waitScope);
      KJ_FAIL_REQUIRE("resource refusal became a registered session");
    } catch (const kj::Exception& error) {
      const auto code = coworkerd::rpcFailureCode(error);
      if (resource == Resource::UNSPECIFIED) {
        KJ_REQUIRE(code == coworkerd::NATIVE_REGISTRATION_UNCERTAIN);
        KJ_REQUIRE(error.getDescription().contains("invalid native execution registration resource"));
      } else {
        KJ_REQUIRE(code == coworkerd::NATIVE_REGISTRATION_CAPACITY);
        KJ_REQUIRE(error.getType() == kj::Exception::Type::OVERLOADED);
        KJ_REQUIRE(error.getDescription().contains(
            resource == Resource::MEMORY ? "memory" : "descriptors"));
      }
    }
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(listening)).wait(io.waitScope);
    KJ_REQUIRE(session->getFd() == kj::none);
  }
}

void reportRegistrationUnavailable() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  TaskErrors errors;
  kj::TaskSet deferredDeletes(errors);
  using Cause = coworkerd::v1::rpc::NativeRegistrationUnavailableCause;
  const kj::byte timeout[] = {'U', static_cast<kj::byte>(Cause::COPY_HANDOFF_TIMEOUT)};
  const kj::byte loadTimeout[] = {'U', static_cast<kj::byte>(Cause::COPY_LOAD_TIMEOUT)};
  const kj::byte startup[] = {'U', static_cast<kj::byte>(Cause::STARTUP)};
  const kj::byte unknownCause[] = {'U', 255};
  const kj::byte unknownKind[] = {'?', static_cast<kj::byte>(Cause::COPY_HANDOFF_TIMEOUT)};
  const kj::byte truncatedUnavailable[] = {'U'};
  const kj::byte truncatedCapacity[] = {'L'};
  struct TestCase {
    kj::ArrayPtr<const kj::byte> reply;
    const char* code;
    const char* reason;
  };
  const TestCase cases[] = {
    {kj::arrayPtr(timeout, 2), coworkerd::NATIVE_REGISTRATION_UNAVAILABLE, "copy-handoff-timeout"},
    {kj::arrayPtr(loadTimeout, 2), coworkerd::NATIVE_REGISTRATION_UNAVAILABLE, "copy-load-timeout"},
    {kj::arrayPtr(startup, 2), coworkerd::NATIVE_REGISTRATION_UNAVAILABLE, "startup"},
    {kj::arrayPtr(unknownCause, 2), coworkerd::NATIVE_REGISTRATION_UNAVAILABLE,
        "native execution owner unavailable before submission"},
    {kj::arrayPtr(unknownKind, 2), coworkerd::NATIVE_REGISTRATION_UNCERTAIN,
        "invalid native execution registration receipt"},
    {kj::arrayPtr(truncatedUnavailable, 1), coworkerd::NATIVE_REGISTRATION_UNCERTAIN, nullptr},
    {kj::arrayPtr(truncatedCapacity, 1), coworkerd::NATIVE_REGISTRATION_UNCERTAIN, nullptr},
  };
  for (const auto& test: cases) {
    int fds[2];
    KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
    auto session = coworkerd::NativeRpcSession::create(deferredDeletes);
    session->setStream(io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0])));
    auto peer = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]));
    auto listening = refuseRegistration(*peer, test.reply).eagerlyEvaluate(nullptr);
    const coworkerd::NativeExecutionEndpoint requested{0, "fixture-epoch", 42, 0, 0, 0};
    try {
      (void)timer.timeoutAfter(5 * kj::SECONDS,
          session->registerExecution({}, "fixture:42", requested, "route", false)).wait(io.waitScope);
      KJ_FAIL_REQUIRE("refused registration became a session");
    } catch (const kj::Exception& error) {
      KJ_REQUIRE(coworkerd::rpcFailureCode(error) == test.code, error);
      if (test.reason != nullptr) KJ_REQUIRE(error.getDescription() == test.reason, error);
    }
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(listening)).wait(io.waitScope);
    KJ_REQUIRE(session->getFd() == kj::none);
  }
}

void rejectStaleRegistration() {
  auto io = kj::setupAsyncIo();
  TaskErrors errors;
  kj::TaskSet deferredDeletes(errors);
  int fds[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
  auto session = coworkerd::NativeRpcSession::create(deferredDeletes);
  session->setStream(io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0])));
  auto peer = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]));
  const coworkerd::NativeExecutionEndpoint endpoint{0, "fixture-epoch", 42, 3, 2, 1};
  const coworkerd::NativeExecutionEndpoint requested{0, "fixture-epoch", 42, 0, 0, 0};
  auto stale = acknowledgeRegistration(*peer, endpoint, true).eagerlyEvaluate(nullptr);
  auto& timer = io.provider->getTimer();
  try {
    (void)timer.timeoutAfter(5 * kj::SECONDS,
        session->registerExecution({}, "fixture:42", requested, "route", false)).wait(io.waitScope);
    KJ_FAIL_REQUIRE("node accepted the wrong process generation");
  } catch (const kj::Exception& error) {
    KJ_REQUIRE(error.getDescription().contains("different generation or session"), error);
  }
  timer.timeoutAfter(5 * kj::SECONDS, kj::mv(stale)).wait(io.waitScope);
  KJ_REQUIRE(session->getFd() == kj::none, "the failed registration owns no transport");
}
void exerciseSocketOffer() {
  using Route = coworkerd::native::UpgradeRoute;
  using Context = Route::Context;
  auto io = kj::setupAsyncIo();
  struct Sink final: Context::Server {
    explicit Sink(uint& calls): calls(calls) {}
    kj::Promise<void> startWebSocket(StartWebSocketContext context) override {
      ++calls;
      auto headers = context.getParams().getHeaders();
      KJ_REQUIRE(headers.size() == 1 && headers[0].getUncommon().getValue() == "hello");
      return kj::READY_NOW;
    }
    uint& calls;
  };
  uint calls = 0;
  auto invoke = [&](Context::Client& offer, bool accept) {
    auto request = offer.startWebSocketRequest();
    request.initHeaders(1)[0].initUncommon().setValue("hello");
    bool success = false;
    try {
      request.send().wait(io.waitScope);
      success = true;
    } catch (const kj::Exception& error) {
      KJ_REQUIRE(!accept && error.getType() == kj::Exception::Type::FAILED, error);
    }
    KJ_REQUIRE(success == accept);
  };
  auto route = std::make_shared<Route>();
  Context::Client early = kj::heap<Route::Offer>(route);
  invoke(early, false);
  route->target = Context::Client(kj::heap<Sink>(calls));
  invoke(early, false);
  Context::Client live = kj::heap<Route::Offer>(route);
  invoke(live, true);
  KJ_REQUIRE(route->target == kj::none);
  invoke(live, false);
  Context::Client expired = kj::heap<Route::Offer>(route);
  route.reset();
  invoke(expired, false);
  KJ_REQUIRE(calls == 1);
}

class WholeSocket final: public capnp::WebSocket::Server {
public:
  WholeSocket(size_t& messages, bool& stalled, kj::Promise<void> blocked,
      size_t textBytes, size_t binaryBytes)
      : messages(messages), stalled(stalled), blocked(kj::mv(blocked)),
        textBytes(textBytes), binaryBytes(binaryBytes) {}

  kj::Promise<void> sendText(SendTextContext context) override {
    auto text = context.getParams().getText();
    const size_t expected = messages == 0 ? 137 : textBytes;
    KJ_REQUIRE(text.size() == expected);
    for (auto byte: text) KJ_REQUIRE(byte == 'z');
    ++messages;
    return kj::READY_NOW;
  }

  kj::Promise<void> sendData(SendDataContext context) override {
    auto data = context.getParams().getData();
    KJ_REQUIRE(data.size() == binaryBytes);
    for (auto byte: data) KJ_REQUIRE(byte == 73);
    stalled = true;
    ++messages;
    return kj::mv(blocked).attach(kj::defer([&pending = stalled] { pending = false; }));
  }

private:
  size_t& messages;
  bool& stalled;
  kj::Promise<void> blocked;
  size_t textBytes;
  size_t binaryBytes;
};

void exerciseNativeWebSocket(size_t textBytes = 79'001, size_t binaryBytes = 95'731,
    kj::Duration completionTimeout = 2 * kj::SECONDS, bool cancelComplete = false, bool direct = false) {
  namespace native = coworkerd::native;
  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, pair));
  auto io = kj::setupAsyncIo();
  auto left = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(pair[0]));
  auto right = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(pair[1]));
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  std::array<size_t, 2> used = {};
  auto createTransfer = [&](kj::Maybe<int> fd) {
    return std::make_shared<native::BulkTransport>(fd, [&used](size_t bytes, bool outgoing) -> kj::Own<void> {
      used[outgoing] += bytes;
      return kj::heap<size_t>(bytes).attach(kj::defer([&used, bytes, outgoing] { used[outgoing] -= bytes; }));
    });
  };
  auto sending = createTransfer(left->getFd());
  auto receiving = createTransfer(right->getFd());
  size_t messages = 0;
  bool stalled = false;
  auto hold = kj::newPromiseAndFulfiller<void>();
  capnp::WebSocket::Client deliver = kj::heap<WholeSocket>(
      messages, stalled, kj::mv(hold.promise), textBytes, binaryBytes);
  coworkerd::CoarseTwoPartyServer server(capnp::Capability::Client(
      kj::heap<native::SocketReceiver>(kj::mv(deliver), receiving)));
  TaskErrors errors;
  kj::TaskSet tasks(errors);
  tasks.add(server.accept(*right));
  coworkerd::CoarseTwoPartyClient client(*left);
  auto receiver = client.bootstrap().castAs<native::WireSocket>();
  capnp::WebSocket::Client source = kj::refcounted<native::SocketSender>(kj::cp(receiver), sending, direct);
  for (const size_t messageBytes: {size_t(137), textBytes}) {
    auto message = source.sendTextRequest();
    auto chars = message.initText(messageBytes).asArray();
    std::memset(chars.begin(), 'z', chars.size());
    timer.timeoutAfter(completionTimeout, message.send()).wait(wait);
    KJ_REQUIRE(used[0] == 0 && used[1] == 0, "complete text releases both directions");
  }
  KJ_REQUIRE(messages == 2);
  {
    if (cancelComplete && direct) {
      auto start = receiver.deliverRequest();
      start.setSequence(3);
      auto data = start.initData(binaryBytes);
      std::memset(data.begin(), 73, data.size());
      auto pending = start.send();
      const auto limit = timer.now() + completionTimeout;
      while (!stalled && timer.now() < limit) timer.afterDelay(kj::MILLISECONDS).wait(wait);
      KJ_REQUIRE(stalled && !pending.poll(wait) && messages == 3 && used[0] > 0);
      for (uint64_t seq: {2u, 3u}) {
        auto cancel = receiver.cancelDeliveryRequest();
        cancel.setSequence(seq);
        timer.timeoutAfter(completionTimeout, cancel.send()).wait(wait);
        if (seq == 2) { KJ_REQUIRE(!pending.poll(wait) && used[0] > 0); }
      }
      KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(wait); }) != kj::none);
      KJ_REQUIRE(!used[0] && !used[1]);
      hold.fulfiller->fulfill();
      return;
    }
    if (cancelComplete) {
      // The receipt must be callable across a real two-party stream before
      // startMessage returns. Otherwise a stalled writer could never be aborted.
      auto start = receiver.startMessageRequest();
      start.setSequence(3);
      start.setBytes(binaryBytes);
      auto bytes = start.initComplete(binaryBytes);
      std::memset(bytes.begin(), 73, bytes.size());
      auto pending = start.send();
      const auto limit = timer.now() + completionTimeout;
      while (!stalled && timer.now() < limit) timer.afterDelay(kj::MILLISECONDS).wait(wait);
      KJ_REQUIRE(stalled && !pending.poll(wait) && messages == 3 && used[0] > 0);
      timer.timeoutAfter(completionTimeout, pending.getReceipt().abortRequest().send()).wait(wait);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(wait); }) != kj::none);
      KJ_REQUIRE(used[0] == 0 && used[1] == 0);
      hold.fulfiller->fulfill();
      return;
    }
    auto request = source.sendDataRequest();
    auto data = request.initData(binaryBytes);
    std::memset(data.begin(), 73, data.size());
    auto completed = request.send();
    const auto limit = timer.now() + completionTimeout;
    while (!stalled && timer.now() < limit) timer.afterDelay(kj::MILLISECONDS).wait(wait);
    KJ_REQUIRE(stalled, "the complete binary message reached the slow consumer");
    const auto socketWindow = sending->writeCredits().window;
    const auto window = binaryBytes <= native::BulkTransport::FRAGMENT_BYTES ? binaryBytes + 4096 :
        socketWindow + socketWindow / 128 + 2 * (native::BulkTransport::FRAGMENT_BYTES + 512);
    KJ_REQUIRE(messages == 3 && !completed.poll(wait));
    KJ_REQUIRE(used[0] == 2 * binaryBytes + (16 << 10) && used[1] == binaryBytes + (16 << 10) + window);
    hold.fulfiller->fulfill();
    timer.timeoutAfter(completionTimeout, kj::mv(completed)).wait(wait);
  }
  KJ_REQUIRE(used[0] == 0 && used[1] == 0);

  auto start = receiver.startMessageRequest();
  start.setSequence(4);
  start.setBytes(20'000);
  auto assembling = timer.timeoutAfter(completionTimeout, start.send()).wait(wait);
  auto part = assembling.getBody().writeRequest();
  part.initBytes(8192);
  part.send().wait(wait);
  KJ_REQUIRE(used[0] > 20'000 && messages == 3);
  assembling.getReceipt().abortRequest().send().wait(wait);
  KJ_REQUIRE(used[0] == 0 && used[1] == 0 && messages == 3, "partial message cancelled without delivery");
}

class HeldBody final: public capnp::ByteStream::Server {
public:
  HeldBody(size_t& received, kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>>& acknowledge)
      : received(received), acknowledge(acknowledge) {}

  kj::Promise<void> write(WriteContext context) override {
    KJ_REQUIRE(acknowledge == kj::none);
    received = context.getParams().getBytes().size();
    auto write = kj::newPromiseAndFulfiller<void>();
    acknowledge = kj::mv(write.fulfiller);
    return write.promise.attach(kj::defer([&pending = acknowledge] { pending = kj::none; }));
  }

private:
  size_t& received;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>>& acknowledge;
};

// The local HTTP adapter owns the only downstream writer. Test it through
// the native callback, including cancellation while that writer is blocked.
void exerciseInlineResponse() {
  namespace native = coworkerd::native;
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory::HeaderIdBundle ids(builder);
  auto table = builder.build();
  capnp::ByteStreamFactory streams;
  capnp::HttpOverCapnpFactory factory(streams, kj::mv(ids), capnp::HttpOverCapnpFactory::LEVEL_2);
  enum Mode { SUCCESS, FAIL, CANCEL, DROP, BAD_LENGTH, DEFAULT_STREAM };
  struct Writer final: kj::AsyncOutputStream {
    explicit Writer(kj::PromiseFulfillerPair<void>& pending): pending(pending) {}
    kj::PromiseFulfillerPair<void>& pending;
    kj::Promise<void> write(kj::ArrayPtr<const kj::byte> data) override {
      KJ_REQUIRE(data.size() == 3 && memcmp(data.begin(), "abc", 3) == 0);
      return kj::mv(pending.promise);
    }
    kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>>) override {
      KJ_FAIL_REQUIRE("expected one bounded write");
    }
    kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
  };
  struct Receiver final: kj::HttpService::Response {
    kj::PromiseFulfillerPair<void> pending = kj::newPromiseAndFulfiller<void>();
    uint writes = 0, completed = 0;
    size_t charged = 0;
    kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr, const kj::HttpHeaders&,
        kj::Maybe<uint64_t> size) override {
      ++writes;
      KJ_REQUIRE(status == 201 && size.orDefault(0) == 3 && writes == 1);
      return kj::heap<Writer>(pending);
    }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
      KJ_FAIL_REQUIRE("unexpected upgrade");
    }
  };
  struct Source final: capnp::HttpService::Server {
    explicit Source(Mode mode): mode(mode) {}
    Mode mode;
    rpc::NativeHttpReply::Client reply = nullptr;
    kj::Promise<void> request(RequestContext context) override {
      if (mode == BAD_LENGTH || mode == DEFAULT_STREAM) {
        auto start = context.getParams().getContext().startResponseRequest();
        auto metadata = start.initResponse();
        metadata.setStatusCode(201);
        metadata.setStatusText("Created");
        metadata.getBodySize().setFixed(3);
        start.setInlineBody(kj::StringPtr("ab").asBytes());
        return start.send().then([this](auto result) -> kj::Promise<void> {
          // Without explicit opt-in even an invalid inline offer is ignored.
          KJ_REQUIRE(mode == DEFAULT_STREAM && !result.getInlineAccepted() && result.hasBody());
          auto body = result.getBody();
          auto request = body.writeRequest();
          request.setBytes(kj::StringPtr("abc").asBytes());
          return request.send().then([body = kj::mv(body)]() mutable {
            return body.endRequest().send().ignoreResult();
          });
        });
      }
      reply = context.getParams().getContext().castAs<rpc::NativeHttpReply>();
      auto send = reply.deliverFixedRequest();
      auto response = send.initResponse();
      response.setStatusCode(201);
      response.setStatusText("Created");
      response.getBodySize().setFixed(3);
      send.setBytes(kj::StringPtr("abc").asBytes());
      return send.send().ignoreResult();
    }
  };
  for (auto mode: {SUCCESS, FAIL, CANCEL, DROP, BAD_LENGTH, DEFAULT_STREAM}) {
    const bool successful = mode == SUCCESS || mode == DEFAULT_STREAM;
    Receiver response;
    auto source = kj::heap<Source>(mode);
    auto& ref = *source;
    auto bulk = std::make_shared<native::BulkTransport>(kj::none,
        [&](size_t amount, bool outgoing) -> kj::Own<void> {
      KJ_REQUIRE(!outgoing && response.charged == 0);
      response.charged += amount;
      return kj::heap<size_t>(amount).attach(kj::defer([&, amount] { response.charged -= amount; }));
    });
    capnp::HttpService::Client upstream = kj::mv(source);
    if (mode != BAD_LENGTH && mode != DEFAULT_STREAM) upstream = kj::heap<native::HttpBridge>(
        kj::mv(upstream), bulk, native::HttpSide::DIALER);
    auto service = factory.capnpToKj(kj::mv(upstream), {},
        kj::Function<void()>([&] { ++response.completed; }), mode != DEFAULT_STREAM);
    kj::NullStream body;
    kj::HttpHeaders headers(*table);
    auto request = service->request(kj::HttpMethod::GET, "http://local/", headers, body, response);
    if (mode != BAD_LENGTH) {
      KJ_REQUIRE(!request.poll(wait) && response.writes == 1 && response.completed == 0);
      KJ_REQUIRE(response.charged == (mode == DEFAULT_STREAM ? 0u : 4102u));
      KJ_REQUIRE(response.pending.fulfiller->isWaiting());
      if (successful) response.pending.fulfiller->fulfill();
      if (mode == FAIL) response.pending.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "client left"));
      if (mode == CANCEL) ref.reply.cancelFixedRequest().send().wait(wait);
      if (mode == DROP) request = nullptr;
    }
    if (mode != DROP) {
      auto failure = kj::runCatchingExceptions([&] {
        io.provider->getTimer().timeoutAfter(2 * kj::SECONDS, kj::mv(request)).wait(wait);
      });
      if (successful) {
        KJ_REQUIRE(failure == kj::none);
      } else {
        auto& error = KJ_REQUIRE_NONNULL(failure);
        KJ_REQUIRE(error.getType() != kj::Exception::Type::OVERLOADED);
      }
    }
    wait.poll();
    KJ_REQUIRE(response.charged == 0 && response.completed == (successful ? 1u : 0u));
    KJ_REQUIRE(response.writes == (mode == BAD_LENGTH ? 0u : 1u));
    if (mode != BAD_LENGTH) { KJ_REQUIRE(!response.pending.fulfiller->isWaiting()); }
  }
}


void exerciseNativeFixedReply() {
  namespace native = coworkerd::native;
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  struct State {
    uint starts = 0;
    uint ends = 0;
    size_t charged = 0;
    std::string received;
    kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> pending;
  };
  struct Body final: capnp::ByteStream::Server {
    explicit Body(State& state): state(state) {}
    kj::Promise<void> write(WriteContext context) override {
      auto bytes = context.getParams().getBytes();
      state.received.append(reinterpret_cast<const char*>(bytes.begin()), bytes.size());
      return pause();
    }
    kj::Promise<void> end(EndContext) override {
      KJ_REQUIRE(state.pending == kj::none);
      ++state.ends;
      return pause();
    }
    kj::Promise<void> pause() {
      auto pair = kj::newPromiseAndFulfiller<void>();
      state.pending = kj::mv(pair.fulfiller);
      return pair.promise.attach(kj::defer([&state = state] { state.pending = kj::none; }));
    }
    State& state;
  };
  struct Response final: capnp::HttpService::ClientRequestContext::Server {
    explicit Response(State& state): state(state) {}
    kj::Promise<void> startResponse(StartResponseContext context) override {
      auto metadata = context.getParams().getResponse();
      KJ_REQUIRE(metadata.getStatusCode() == 201 && metadata.getBodySize().getFixed() == 3);
      ++state.starts;
      context.getResults().setBody(kj::heap<Body>(state));
      return kj::READY_NOW;
    }
    State& state;
  };
  enum class Outcome { COMPLETE, ABORT, DROP, DOWNSTREAM_ERROR };
  for (bool single: {false, true}) for (auto outcome: {Outcome::COMPLETE, Outcome::ABORT, Outcome::DROP, Outcome::DOWNSTREAM_ERROR}) {
    State state;
    auto bulk = std::make_shared<native::BulkTransport>(kj::none,
        [&state](size_t amount, bool outgoing) -> kj::Own<void> {
      KJ_REQUIRE(!outgoing);
      state.charged += amount;
      return kj::heap<size_t>(amount).attach(kj::defer([&state, amount] { state.charged -= amount; }));
    });
    auto started = std::make_shared<native::HttpReplyStart>();
    rpc::NativeHttpReply::Client reply = kj::heap<native::SocketContext>(
        capnp::HttpService::ClientRequestContext::Client(kj::heap<Response>(state)),
        bulk, native::HttpSide::DIALER, false, started);
    auto expectFailure = [&](kj::Promise<void> result) {
      auto failure = kj::runCatchingExceptions([&] {
        timer.timeoutAfter(2 * kj::SECONDS, kj::mv(result)).wait(wait);
      });
      auto& error = KJ_REQUIRE_NONNULL(failure);
      KJ_REQUIRE(error.getType() != kj::Exception::Type::OVERLOADED, error);
    };
    if (single) {
      auto deliver = [&](kj::StringPtr text) {
        auto request = reply.deliverFixedRequest();
        auto metadata = request.initResponse();
        metadata.setStatusCode(201);
        metadata.getBodySize().setFixed(3);
        request.setBytes(text.asBytes());
        return request.send().ignoreResult();
      };
      expectFailure(deliver("xy"));
      KJ_REQUIRE(!started->started && state.charged == 0);
      auto writing = deliver("abc");
      KJ_REQUIRE(!writing.poll(wait) && started->started && state.starts == 1);
      KJ_REQUIRE(state.pending != kj::none && state.charged == 4102 && state.ends == 0);
      expectFailure(deliver("abc"));
      if (outcome == Outcome::ABORT) {
        reply.cancelFixedRequest().send().wait(wait);
        expectFailure(kj::mv(writing));
      } else {
        KJ_ASSERT_NONNULL(state.pending)->fulfill();
        KJ_REQUIRE(!writing.poll(wait) && state.ends == 1 && state.charged == 4102);
        if (outcome == Outcome::COMPLETE) {
          KJ_ASSERT_NONNULL(state.pending)->fulfill();
          timer.timeoutAfter(2 * kj::SECONDS, kj::mv(writing)).wait(wait);
        } else {
          if (outcome == Outcome::DROP) reply.cancelFixedRequest().send().wait(wait);
          else KJ_ASSERT_NONNULL(state.pending)->reject(KJ_EXCEPTION(DISCONNECTED, "closed"));
          expectFailure(kj::mv(writing));
        }
      }
      reply.cancelFixedRequest().send().wait(wait);
      KJ_REQUIRE(state.received == "abc" && state.starts == 1 && state.charged == 0);
      KJ_REQUIRE(state.pending == kj::none && state.ends == (outcome == Outcome::ABORT ? 0u : 1u));
      continue;
    }
    auto start = reply.startFixedRequest();
    auto metadata = start.initResponse();
    metadata.setStatusCode(201);
    metadata.getBodySize().setFixed(3);
    auto receipt = start.send().wait(wait).getReceipt();
    KJ_REQUIRE(state.starts == 1 && started->started && state.received.empty());
    auto write = [&](kj::StringPtr bytes) {
      auto request = reply.writeFixedRequest();
      request.setBytes(bytes.asBytes());
      return request.send().ignoreResult();
    };
    for (auto part: {kj::StringPtr("a"), kj::StringPtr("bc")}) {
      auto writing = write(part);
      KJ_REQUIRE(!writing.poll(wait) && state.pending != kj::none && state.ends == 0);
      KJ_REQUIRE(state.charged == 2 * part.size() + 4096);
      if (outcome != Outcome::COMPLETE) {
        if (outcome == Outcome::DROP) {
          // No separate abort is possible if the RPC peer disappears.
          writing = nullptr;
          kj::Promise<void> idle = kj::NEVER_DONE;
          KJ_REQUIRE(!idle.poll(wait));
        } else {
          if (outcome == Outcome::ABORT) receipt.abortRequest().send().wait(wait);
          else KJ_ASSERT_NONNULL(state.pending)->reject(KJ_EXCEPTION(DISCONNECTED, "closed"));
          expectFailure(kj::mv(writing));
        }
        KJ_REQUIRE(state.ends == 0 && state.charged == 0 && state.pending == kj::none &&
            state.received == "a");
        break;
      }
      KJ_ASSERT_NONNULL(state.pending)->fulfill();
      if (part.size() == 2) {
        KJ_REQUIRE(!writing.poll(wait) && state.ends == 1 && state.pending != kj::none);
        KJ_REQUIRE(state.charged == 2 * part.size() + 4096);
        KJ_ASSERT_NONNULL(state.pending)->fulfill();
      }
      timer.timeoutAfter(2 * kj::SECONDS, kj::mv(writing)).wait(wait);
      KJ_REQUIRE(state.charged == 0 && state.ends == (part.size() == 2 ? 1u : 0u));
    }
    expectFailure(write("x"));
    KJ_REQUIRE(state.starts == 1 && (outcome != Outcome::COMPLETE || state.received == "abc"));
  }
}

void exerciseNativeBodyWindow() {
  namespace native = coworkerd::native;
  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, pair));
  auto io = kj::setupAsyncIo();
  auto left = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(pair[0]));
  auto right = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(pair[1]));
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  std::array<size_t, 2> used = {};
  auto capacity = [&used](size_t bytes, bool outgoing) -> kj::Own<void> {
    used[outgoing] += bytes;
    return kj::heap<size_t>(bytes).attach(kj::defer([&used, bytes, outgoing] { used[outgoing] -= bytes; }));
  };
  auto sender = std::make_shared<native::BulkTransport>(left->getFd(), capacity);
  auto receiver = std::make_shared<native::BulkTransport>(right->getFd(), capacity);
  size_t received = 0;
  kj::Maybe<kj::Own<kj::PromiseFulfiller<void>>> acknowledge;
  capnp::ByteStream::Client downstream = kj::heap<HeldBody>(received, acknowledge);
  coworkerd::CoarseTwoPartyServer server(capnp::Capability::Client(
      kj::heap<native::BodyReceiver>(kj::mv(downstream), receiver)));
  TaskErrors errors;
  kj::TaskSet tasks(errors);
  tasks.add(server.accept(*right));
  coworkerd::CoarseTwoPartyClient client(*left);
  auto source = native::crossBody(client.bootstrap().castAs<capnp::ByteStream>(), sender, true);
  auto borrow = source.getSubstreamRequest();
  borrow.setCallback(kj::heap<capnp::ByteStream::SubstreamCallback::Server>());
  auto substream = timer.timeoutAfter(2 * kj::SECONDS, borrow.send()).wait(wait).getSubstream();

  // Acknowledging a small write returns both byte charges while the stream stays open.
  constexpr size_t smallBytes = 137;
  {
    KJ_REQUIRE(used[0] == 0 && used[1] == 0);
    auto write = substream.writeRequest();
    write.initBytes(smallBytes);
    auto written = write.send().eagerlyEvaluate(nullptr);
    const auto deadline = timer.now() + 2 * kj::SECONDS;
    while (acknowledge == kj::none && timer.now() < deadline) timer.afterDelay(kj::MILLISECONDS).wait(wait);
    KJ_REQUIRE(acknowledge != kj::none && received == smallBytes && !written.poll(wait));
    KJ_REQUIRE(used[0] == 2 * smallBytes + 4096 && used[1] == 2 * smallBytes + 4096);
    KJ_REQUIRE(sender->writeCredits().bytes == smallBytes + 4096 && sender->writeCredits().senders == 1);
    KJ_ASSERT_NONNULL(acknowledge)->fulfill();
    timer.timeoutAfter(2 * kj::SECONDS, kj::mv(written)).wait(wait);
    KJ_REQUIRE(acknowledge == kj::none && used[0] == 0 && used[1] == 0);
    KJ_REQUIRE(sender->writeCredits().bytes == 0 && sender->writeCredits().senders == 0);
  }

  auto streamWrite = substream.writeRequest();
  streamWrite.initBytes(native::BulkTransport::BODY_WRITE_BYTES);
  auto pendingWrite = streamWrite.send().eagerlyEvaluate(nullptr);
  const auto deadline = timer.now() + 2 * kj::SECONDS;
  while (acknowledge == kj::none && timer.now() < deadline) timer.afterDelay(kj::MILLISECONDS).wait(wait);
  KJ_REQUIRE(acknowledge != kj::none && received == native::BulkTransport::BODY_WRITE_BYTES);
  constexpr auto singleWindow = 2 * native::BulkTransport::BODY_WRITE_BYTES + 4096;
  KJ_REQUIRE(used[0] == singleWindow && used[1] == singleWindow);

  std::vector<kj::Own<void>> others;
  kj::Maybe<kj::Promise<kj::Own<void>>> waiting;
  for (size_t i = 0; i < 128; ++i) {
    auto next = sender->reserveBodyChunk(native::BulkTransport::BODY_WRITE_BYTES);
    if (!next.poll(wait)) {
      waiting = kj::mv(next);
      break;
    }
    others.push_back(next.wait(wait));
  }
  KJ_REQUIRE(waiting != kj::none && !others.empty());
  KJ_REQUIRE(used[1] == singleWindow * (others.size() + 1));
  KJ_REQUIRE(sender->writeCredits().bytes < (8 << 20));
  // Synthetic credit owners leave the protected space for both kinds of small writes.
  const auto bulkWire = sender->writeCredits().bytes;
  const auto bulkMemory = used[1];
  constexpr size_t smallBodyBytes = 32;
  constexpr size_t smallBodyWire = smallBodyBytes + 4096;
  constexpr size_t smallValueWire = smallBytes + 4096;
  constexpr size_t smallValueSource = smallBytes + (16 << 10);
  auto neighbor = timer.timeoutAfter(2 * kj::SECONDS, sender->reserveBodyChunk(smallBodyBytes)).wait(wait);
  auto message = timer.timeoutAfter(2 * kj::SECONDS, sender->reserveOutgoingMessage(smallBytes)).wait(wait);
  KJ_REQUIRE(sender->writeCredits().bytes == bulkWire + smallBodyWire + smallValueWire);
  KJ_REQUIRE(sender->writeCredits().bytes <= (8 << 20));
  KJ_REQUIRE(used[1] == bulkMemory + 2 * smallBodyBytes + 4096 + smallValueSource + smallValueWire);
  KJ_REQUIRE(!KJ_ASSERT_NONNULL(waiting).poll(wait));
  message = nullptr;
  neighbor = nullptr;
  KJ_REQUIRE(sender->writeCredits().bytes == bulkWire && used[1] == bulkMemory);

  // One release admits the waiting chunk without dropping the original write.
  others.pop_back();
  others.push_back(timer.timeoutAfter(2 * kj::SECONDS, kj::mv(KJ_ASSERT_NONNULL(waiting))).wait(wait));
  constexpr size_t bulkValueBytes = native::BulkTransport::FRAGMENT_BYTES + 1;
  constexpr size_t bulkValueSource = bulkValueBytes + (16 << 10);
  {
    auto canceled = sender->reserveOutgoingMessage(bulkValueBytes);
    KJ_REQUIRE(!canceled.poll(wait));
    KJ_REQUIRE(used[1] == bulkMemory + bulkValueSource);
    canceled = nullptr;
    KJ_REQUIRE(used[1] == bulkMemory && sender->writeCredits().bytes == bulkWire);
  }
  auto whole = sender->reserveOutgoingMessage(bulkValueBytes);
  KJ_REQUIRE(!whole.poll(wait));
  KJ_REQUIRE(used[1] == bulkMemory + bulkValueSource);
  others.clear();
  auto wholeCredit = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(whole)).wait(wait);
  const auto socketWindow = sender->writeCredits().window;
  const auto wholeWire = socketWindow + socketWindow / 128 + 2 * (native::BulkTransport::FRAGMENT_BYTES + 512);
  KJ_REQUIRE(sender->writeCredits().bytes == native::BulkTransport::BODY_WRITE_BYTES + 4096 + wholeWire);
  KJ_REQUIRE(used[0] == singleWindow && used[1] == singleWindow + bulkValueSource + wholeWire);
  wholeCredit = nullptr;
  KJ_REQUIRE(used[1] == singleWindow);

  pendingWrite = nullptr;
  substream = nullptr;
  source = nullptr;
  const auto refunded = timer.now() + 2 * kj::SECONDS;
  while ((used[0] != 0 || used[1] != 0 || acknowledge != kj::none) && timer.now() < refunded)
    timer.afterDelay(kj::MILLISECONDS).wait(wait);
  KJ_REQUIRE(acknowledge == kj::none && used[0] == 0 && used[1] == 0,
      "body cancellation acknowledges and refunds both endpoints");
  KJ_REQUIRE(sender->writeCredits().bytes == 0 && sender->writeCredits().senders == 0);
}

class SmallJsCall final: public rpc::JsRpcTarget::Server {
public:
  explicit SmallJsCall(size_t& calls): calls(calls) {}

  kj::Promise<void> call(CallContext context) override {
    ++calls;
    context.getResults().getResult().setAs<capnp::Text>("callback");
    return kj::READY_NOW;
  }

private:
  size_t& calls;
};

class ObjectOwner final: public rpc::NativeExecutionSession::Server {
public:
  ObjectOwner(coworkerd::NativeExecutionEndpoint endpoint, ExecutionBootstrap::Opens& received,
      kj::Maybe<int> fd): endpoint(endpoint), received(received),
      bulk(std::make_shared<coworkerd::native::BulkTransport>(fd,
          [](size_t bytes, bool) -> kj::Own<void> { return kj::heap<size_t>(bytes); })) {}

  kj::Promise<void> open(OpenContext context) override {
    auto attempt = context.getParams().getAttempt();
    record(attempt);
    const bool other = attempt.getInvocationId() == "B/load";
    KJ_REQUIRE(other || attempt.getInvocationId() == "load", "delivery fell back to open");
    auto result = context.getResults().initResult();
    result.setAttempt(attempt);
    auto prepared = result.initPrepared();
    prepared.setDispatcher(kj::heap<Dispatcher>(dispatches));
    prepared.setResidentInstance(other ? 38 : 37);
    prepared.setObjectTree(other ? 92 : 91);
    return kj::READY_NOW;
  }

  kj::Promise<void> deliver(DeliverContext context) override {
    auto params = context.getParams();
    auto attempt = params.getAttempt();
    record(attempt);
    auto id = attempt.getInvocationId();
    const bool other = id.startsWith("B/");
    KJ_REQUIRE(params.getObjectTree() == (other ? 92 : 91) && params.getResidentInstance() == (other ? 38 : 37) &&
        params.getBudgetTicket() == 100 + attempt.getSequence() && params.getCfBlobJson() == "compact");
    auto result = context.getResults().initResult();
    result.setAttempt(attempt);
    if (id == "fenced") {
      result.initRefused().setReason(rpc::NativeExecutionRefusal::FENCED);
      return kj::READY_NOW;
    }
    if (id == "stale") result.getAttempt().setSequence(attempt.getSequence() - 1);
    auto prepared = result.initPrepared();
    prepared.setResidentInstance(id == "wrong-instance" ? 38 : params.getResidentInstance());
    prepared.setObjectTree(id == "wrong-tree" ? 92 : params.getObjectTree());
    prepared.setBudgetAccepted(id != "no-budget");
    if (id == "mixed") prepared.setDispatcher(kj::heap<Dispatcher>(dispatches));
    auto action = params.getAction();
    KJ_REQUIRE(params.getInlineGet() == action.isGet() && params.getInlineMethod() == action.isMethod());
    if (id == "value" || id == "value-and-http" || id == "value-and-method" || id == "oversize-value") {
      auto value = prepared.initHttpValue();
      value.setStatus(201);
      value.setStatusText("Stored");
      auto header = value.initHeaders(1)[0];
      header.setName("X-Example");
      header.setValue("test");
      value.setBody(kj::StringPtr("ok").asBytes());
      if (id == "oversize-value") value.initBody(16385);
      if (id == "value" || id == "oversize-value") return kj::READY_NOW;
    }
    if (action.isMethod()) {
      KJ_REQUIRE(action.getMethod().getMethodName() == "read" && action.totalSize().capCount == 0);
      rpc::JsRpcTarget::Client method = kj::heap<Continuation>();
      if (id.startsWith("ready-")) {
        auto reply = prepared.initMethodValue();
        reply.getResult().initAs<rpc::ShortJsValueShape>().setSerialized(kj::StringPtr("payload").asBytes());
        reply.setHasDisposer(id == "ready-disposer");
        if (id != "ready-missing") {
          rpc::JsRpcTarget::Client pipeline = kj::heap<SmallJsCall>(pipelined);
          reply.setCallPipeline(capnp::membrane(kj::mv(pipeline),
              kj::refcounted<coworkerd::native::ValueMembrane>(bulk)));
        }
        if (id == "ready-mixed") prepared.setMethod(kj::mv(method));
      } else {
        prepared.setMethod(capnp::membrane(kj::mv(method),
            kj::refcounted<coworkerd::native::ValueMembrane>(bulk)));
      }
      class Session final: public rpc::JsRpcSession::Server {};
      if (id != "no-session") prepared.setSession(kj::heap<Session>());
    } else {
      KJ_REQUIRE(action.getGet().getUrl() == "https://object/read");
      class Http final: public capnp::HttpService::Server {};
      prepared.setHttp(kj::heap<Http>());
    }
    return kj::READY_NOW;
  }

private:
  // The action already carried the arguments. Only the real result pusher
  // is needed to release this running answer, including its large JS value.
  class Continuation final: public rpc::JsRpcTarget::Server {
    kj::Promise<void> call(CallContext context) override {
      auto params = context.getParams();
      KJ_REQUIRE(!params.hasMethodName() && !params.getOperation().hasCallWithArgs());
      auto callback = params.getResultsStreamHandler().getExternalPusher().castAs<rpc::JsRpcTarget>();
      auto result = co_await callback.callRequest().send();
      KJ_REQUIRE(result.getResult().getAs<capnp::Text>() == "callback");
      auto data = context.getResults().getResult().initAs<capnp::Data>(1'048'593);
      data[data.size() - 1] = 71;
    }
  };

  void record(rpc::NativeExecutionAttempt::Reader attempt) {
    received.emplace_back(attempt.getInvocationId().cStr(), attempt.getSequence());
    KJ_REQUIRE(coworkerd::NativeExecutionEndpoint::read(attempt.getEndpoint()) == endpoint &&
        attempt.getSequence() == received.size());
  }

  coworkerd::NativeExecutionEndpoint endpoint;
  ExecutionBootstrap::Opens& received;
  std::shared_ptr<coworkerd::native::BulkTransport> bulk;
  size_t pipelined = 0;
  uint dispatches = 0;
};

void exerciseObjectDelivery() {
  using Prepared = coworkerd::NativeExecutionPrepared;
  auto io = kj::setupAsyncIo();
  auto wait = [&](auto promise) {
    return io.provider->getTimer().timeoutAfter(5 * kj::SECONDS, kj::mv(promise)).wait(io.waitScope);
  };
  auto fails = [](auto run, kj::StringPtr expected) {
    auto error = kj::runCatchingExceptions(run);
    KJ_REQUIRE(KJ_REQUIRE_NONNULL(error).getDescription().contains(expected), expected);
  };
  TaskErrors errors;
  kj::TaskSet deferredDeletes(errors);
  ExecutionBootstrap::Opens registered, received;
  int fds[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, fds));
  auto session = coworkerd::NativeRpcSession::create(deferredDeletes);
  session->setStream(io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[0])));
  auto peer = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(fds[1]));
  const coworkerd::NativeExecutionEndpoint endpoint{0, "fixture-epoch", 42, 3, 2, 1};
  coworkerd::CoarseTwoPartyServer server(rpc::NativeExecutionSession::Client(
      kj::heap<ObjectOwner>(endpoint, received, peer->getFd())));
  auto listening = acknowledgeRegistration(*peer, endpoint, false, true)
      .then([&] { return server.accept(*peer); }).eagerlyEvaluate(nullptr);
  const coworkerd::NativeExecutionEndpoint requested{0, "fixture-epoch", 42, 0, 0, 0};
  auto registration = wait(session->registerExecution({}, "fixture:42", requested, "route", true));
  KJ_REQUIRE(KJ_REQUIRE_NONNULL(registration).endpoint == endpoint);
  session->enableBulkTransfer(std::make_shared<coworkerd::NativeExecutionByteBudget>(32 << 20));
  auto record = [&](const coworkerd::NativeExecutionAttempt& attempt) {
    KJ_REQUIRE(attempt.endpoint == endpoint && attempt.sequence == registered.size() + 1);
    registered.emplace_back(attempt.invocationId.cStr(), attempt.sequence);
  };
  auto route = session->newObjectRoute();
  auto other = session->newObjectRoute();
  auto prepare = [&](kj::StringPtr id, bool method = false, bool budget = true) {
    capnp::MallocMessageBuilder message;
    auto action = message.initRoot<rpc::NativeObjectAction>();
    if (method) action.initMethod().setMethodName("read");
    else action.initGet().setUrl("https://object/read");
    const auto& receiver = id.startsWith("B/") ? other : route;
    return session->prepareOpen(id, "compact", kj::none, nullptr, budget ? 101 + registered.size() : 0,
        kj::none, false, false, receiver.residentInstance(), false, false, action.asReader(), &receiver);
  };
  fails([&] { (void)prepare("cold"); }, "resident object tree");
  {
    auto result = wait(session->prepareOpen("load", "full").send(record));
    auto& loaded = result.get<Prepared>();
    session->noteResident(route, 1, loaded.residentInstance, loaded.objectTree);
    KJ_REQUIRE(route.objectTree() == 91 && other.objectTree() == 0);
  }
  fails([&] { (void)prepare("unticketed", false, false); }, "budget ticket");
  {
    auto delayed = session->prepareOpen("B/load", "full").send(record);
    auto result = wait(prepare("get").send(record));
    auto& get = result.get<Prepared>();
    KJ_REQUIRE(get.budgetAccepted && get.residentInstance == 37 && get.objectTree == 91 && get.http == kj::none);
    session->noteResident(route, 3, get.residentInstance, get.objectTree);
    auto previous = wait(kj::mv(delayed));
    auto& loaded = previous.get<Prepared>();
    KJ_REQUIRE(session->noteResident(other, 2, loaded.residentInstance, loaded.objectTree));
    KJ_REQUIRE(route.objectTree() == 91 && other.objectTree() == 92);
    // A new registration for a previously evicted key must ignore every
    // reply to attempts already issued when that registration was installed.
    auto replacement = session->newObjectRoute();
    KJ_REQUIRE(!session->noteResident(replacement, 3, 37, 91) && replacement.objectTree() == 0);
    auto service = wait(get.dispatcher.getHttpServiceRequest().send());
    KJ_REQUIRE(service.hasHttp());
    fails([&] { wait(get.dispatcher.getHttpServiceRequest().send()); }, "already consumed");
  }
  auto checkOther = [&](kj::StringPtr id) {
    auto result = wait(prepare(id).send(record));
    auto& get = result.get<Prepared>();
    KJ_REQUIRE(get.residentInstance == 38 && get.objectTree == 92);
    session->noteResident(other, registered.back().second, get.residentInstance, get.objectTree);
    KJ_REQUIRE(wait(get.dispatcher.getHttpServiceRequest().send()).hasHttp());
  };
  checkOther("B/get");
  {
    struct Sink final: capnp::HttpService::ClientRequestContext::Server {
      explicit Sink(uint& starts): starts(starts) {}
      kj::Promise<void> startResponse(StartResponseContext context) override {
        auto fields = context.getParams().getResponse();
        KJ_REQUIRE(fields.getStatusCode() == 201 && fields.getStatusText() == "Stored");
        KJ_REQUIRE(fields.getHeaders().size() == 1 &&
            fields.getHeaders()[0].getUncommon().getValue() == "test");
        KJ_REQUIRE(fields.getBodySize().getFixed() == 2 &&
            context.getParams().getInlineBody() == kj::StringPtr("ok").asBytes());
        context.getResults().setInlineAccepted(true);
        ++starts;
        return kj::READY_NOW;
      }
      uint& starts;
    };
    auto take = [&] {
      auto result = wait(prepare("value").send(record));
      auto& dispatcher = result.get<Prepared>().dispatcher;
      return wait(dispatcher.getHttpServiceRequest().send()).getHttp();
    };
    // The borrowed delivery response must survive the prepared dispatcher.
    auto http = take();
    uint starts = 0;
    auto consume = [&] {
      auto request = http.requestRequest();
      request.setContext(kj::heap<Sink>(starts));
      wait(request.send());
    };
    consume();
    fails(consume, "already consumed");
    KJ_REQUIRE(starts == 1);
  }
  for (kj::StringPtr id: {"value-and-http", "value-and-method", "oversize-value"}) {
    auto pending = prepare(id, id == "value-and-method");
    fails([&] { wait(pending.send(record)); },
        id == "oversize-value" ? "invalid completed object GET" : "invalid native object delivery receipt");
    KJ_REQUIRE(received == registered);
  }
  {
    size_t callbacks = 0;
    auto result = wait(prepare("method", true).send(record));
    auto& dispatcher = result.get<Prepared>().dispatcher;
    auto started = wait(dispatcher.jsRpcSessionRequest().send());
    KJ_REQUIRE(started.hasSession() && started.hasTopLevel());
    auto target = started.getTopLevel();
    auto request = target.callRequest();
    request.setMethodName("read");
    request.getResultsStreamHandler().setExternalPusher(kj::heap<SmallJsCall>(callbacks));
    auto answer = wait(request.send());
    auto data = answer.getResult().getAs<capnp::Data>();
    KJ_REQUIRE(data.size() == 1'048'593 && data[data.size() - 1] == 71 && callbacks == 1);
    fails([&] { wait(target.callRequest().send()); }, "already taken");
    fails([&] { wait(dispatcher.jsRpcSessionRequest().send()); }, "already consumed");
  }
  {
    auto result = wait(prepare("ready-value", true).send(record));
    auto started = wait(result.get<Prepared>().dispatcher.jsRpcSessionRequest().send());
    auto target = started.getTopLevel();
    auto sent = target.callRequest().send();
    auto pending = sent.getCallPipeline().callRequest().send();
    auto value = wait(kj::mv(sent));
    KJ_REQUIRE(value.getResult().getAs<rpc::ShortJsValueShape>().getSerialized() == kj::StringPtr("payload").asBytes());
    KJ_REQUIRE(wait(kj::mv(pending)).getResult().getAs<capnp::Text>() == "callback");
    fails([&] { wait(target.callRequest().send()); }, "already consumed");
  }
  for (kj::StringPtr id: {"ready-disposer", "ready-mixed", "ready-missing"}) {
    auto pending = prepare(id, true);
    fails([&] { wait(pending.send(record)); },
        id == "ready-mixed" ? "invalid native object delivery receipt" : "invalid completed method value");
    KJ_REQUIRE(received == registered);
  }
  for (kj::StringPtr id: {"stale", "wrong-tree", "wrong-instance", "no-budget", "mixed", "no-session"}) {
    auto pending = prepare(id, id == "no-session");
    fails([&] { wait(pending.send(record)); },
        id == "stale" ? "different attempt" : "invalid native object delivery receipt");
    fails([&] { (void)pending.send(record); }, "already submitted");
    KJ_REQUIRE(received == registered, "invalid delivery must not trigger a retry", id);
  }
  auto result = wait(prepare("fenced").send(record));
  KJ_REQUIRE(result.get<coworkerd::NativeExecutionRefused>().reason == rpc::NativeExecutionRefusal::FENCED);
  session->noteResident(route, registered.back().second, 0);
  KJ_REQUIRE(!session->noteResident(route, 3, 37, 91));
  KJ_REQUIRE(route.objectTree() == 0 && route.residentInstance() == 0);
  fails([&] { (void)prepare("revoked"); }, "resident object tree");
  KJ_REQUIRE(!session->noteResident(other, 2, 0), "a delayed fence cannot evict a fresh receiver");
  checkOther("B/survives");
  KJ_REQUIRE(received == registered && received.size() == 21);
  session.reset();
  wait(deferredDeletes.onEmpty());
}

void exerciseInlineNativeJsEncoding() {
  namespace native = coworkerd::native;
  auto io = kj::setupAsyncIo();
  std::array<size_t, 2> used = {};
  auto bulk = std::make_shared<native::BulkTransport>(kj::none,
      [&used](size_t bytes, bool outgoing) -> kj::Own<void> {
    used[outgoing] += bytes;
    return kj::heap<size_t>(bytes).attach(kj::defer([&used, bytes, outgoing] { used[outgoing] -= bytes; }));
  });
  auto policy = kj::refcounted<native::ValueMembrane>(bulk);
  capnp::MallocMessageBuilder input;
  auto value = input.initRoot<rpc::JsRpcTarget::CallParams>();
  value.setMethodName("read");
  size_t callbacks = 0;
  value.getResultsStreamHandler().setExternalPusher(kj::heap<SmallJsCall>(callbacks));
  auto checkEncoding = [&](bool supported, bool expectedInline) {
    capnp::MallocMessageBuilder output;
    auto meta = output.initRoot<native::PackedValue>();
    native::InlineJsValue::put(meta, value.asReader(), bulk, policy->addRef(), supported);
    KJ_REQUIRE(meta.hasSource() != expectedInline && meta.hasInlineValue() == expectedInline &&
        meta.hasInlineCredit() == expectedInline && used[1] > 0);
    if (expectedInline) {
      KJ_REQUIRE(meta.getCapabilities() == 1 && bulk->writeCredits().senders == 1);
      auto received = native::InlineJsValue::check(meta.asReader(), *bulk);
      KJ_REQUIRE(used[0] > 0 && received.get() != nullptr);
    }
  };
  checkEncoding(false, false);
  checkEncoding(true, true);
  KJ_REQUIRE(used[0] == 0 && used[1] == 0 && bulk->writeCredits().senders == 0);
  {
    // A full window sends the same operation once on the streaming path.
    std::vector<kj::Own<void>> held;
    for (;;) {
      KJ_IF_SOME(credit, bulk->tryReserveSmallMessage(0)) {
        held.push_back(kj::mv(credit));
      } else {
        break;
      }
    }
    checkEncoding(true, false);
  }
  KJ_REQUIRE(used[0] == 0 && used[1] == 0 && bulk->writeCredits().bytes == 0);
  {
    capnp::MallocMessageBuilder output;
    auto meta = output.initRoot<native::PackedValue>();
    native::InlineJsValue::put(meta, value.asReader(), bulk, policy->addRef(), true);
    auto reject = [&] {
      auto error = kj::runCatchingExceptions([&] { (void)native::InlineJsValue::check(meta.asReader(), *bulk); });
      KJ_REQUIRE(error != kj::none && used[0] == 0);
    };
    auto count = meta.getBytes();
    meta.setBytes(count + 8);
    reject();
    meta.setBytes(count);
    meta.setCapabilities(0);
    reject();
    meta.setCapabilities(1);
    meta.setSource(kj::heap<native::PackedSource>(value.asReader(), bulk, policy->addRef()));
    reject();
  }
  value.getOperation().initCallWithArgs().initAs<rpc::JsRpcTarget::CallResults>().setCallPipeline(
      kj::heap<SmallJsCall>(callbacks));
  checkEncoding(true, false);
  value.getOperation().initCallWithArgs().initAs<capnp::Data>(8192);
  checkEncoding(true, false);
  KJ_REQUIRE(callbacks == 0 && used[0] == 0 && used[1] == 0);
}

class RoundTripJsCall final: public rpc::JsRpcTarget::Server {
public:
  RoundTripJsCall(rpc::JsRpcTarget::Client next, size_t length): next(kj::mv(next)), length(length) {}

  kj::Promise<void> call(CallContext context) override {
    auto params = context.getParams();
    auto bytes = params.getOperation().getCallWithArgs().getAs<capnp::Data>();
    KJ_REQUIRE(bytes.size() == length && bytes[length - 1] == 71);
    auto external = params.getResultsStreamHandler().getExternalPusher().castAs<rpc::JsRpcTarget>();
    auto back = co_await external.callRequest().send();
    KJ_REQUIRE(back.getResult().getAs<capnp::Text>() == "callback");
    auto value = context.getResults().getResult().initAs<rpc::JsRpcTarget::CallParams>();
    value.getOperation().initCallWithArgs().setAs<capnp::Data>(bytes);
    if (length > 512) value.getResultsStreamHandler().setExternalPusher(kj::cp(next));
    context.getResults().setCallPipeline(kj::cp(next));
  }

private:
  rpc::JsRpcTarget::Client next;
  size_t length;
};

void exerciseNativeJsValue(size_t length, bool sendInline) {
  namespace native = coworkerd::native;
  int pair[2];
  KJ_SYSCALL(socketpair(AF_UNIX, SOCK_STREAM, 0, pair));
  auto io = kj::setupAsyncIo();
  auto left = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(pair[0]));
  auto right = io.lowLevelProvider->wrapSocketFd(kj::AutoCloseFd(pair[1]));
  auto& wait = io.waitScope;
  auto& timer = io.provider->getTimer();
  std::array<size_t, 2> used = {};
  auto charge = [&used](size_t bytes, bool outgoing) -> kj::Own<void> {
    used[outgoing] += bytes;
    return kj::heap<size_t>(bytes).attach(kj::defer([&used, bytes, outgoing] { used[outgoing] -= bytes; }));
  };
  auto dialer = std::make_shared<native::BulkTransport>(left->getFd(), charge);
  auto executor = std::make_shared<native::BulkTransport>(right->getFd(), charge);
  size_t callbacks = 0;
  size_t targets = 0;
  auto receiving = kj::refcounted<native::ValueMembrane>(executor);
  rpc::JsRpcTarget::Client target = kj::heap<RoundTripJsCall>(
      rpc::JsRpcTarget::Client(kj::heap<SmallJsCall>(targets)), length);
  coworkerd::CoarseTwoPartyServer server(
      capnp::membrane(kj::mv(target), kj::mv(receiving)));
  TaskErrors errors;
  kj::TaskSet tasks(errors);
  tasks.add(server.accept(*right));
  coworkerd::CoarseTwoPartyClient client(*left);
  auto sending = kj::refcounted<native::ValueMembrane>(dialer, sendInline);
  auto entry = capnp::reverseMembrane(client.bootstrap().castAs<rpc::JsRpcTarget>(), kj::mv(sending));
  auto req = entry.callRequest();
  auto bytes = req.getOperation().initCallWithArgs().initAs<capnp::Data>(length);
  std::memset(bytes.begin(), 71, bytes.size());
  req.getResultsStreamHandler().setExternalPusher(kj::heap<SmallJsCall>(callbacks));
  auto sent = req.send();
  auto pipelined = sent.getCallPipeline().callRequest().send();
  KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, kj::mv(pipelined)).wait(wait)
      .getResult().getAs<capnp::Text>() == "callback");
  auto answer = timer.timeoutAfter(5 * kj::SECONDS, kj::mv(sent)).wait(wait);
  const auto output = answer.getResult().getAs<rpc::JsRpcTarget::CallParams>();
  const auto returned = output.getOperation().getCallWithArgs().getAs<capnp::Data>();
  KJ_REQUIRE(returned.size() == length);
  for (auto c: returned) KJ_REQUIRE(c == 71);
  auto returnedCap = length > 512
      ? output.getResultsStreamHandler().getExternalPusher().castAs<rpc::JsRpcTarget>()
      : answer.getCallPipeline();
  KJ_REQUIRE(timer.timeoutAfter(5 * kj::SECONDS, returnedCap.callRequest().send()).wait(wait)
      .getResult().getAs<capnp::Text>() == "callback");
  // The last response credit is returned when the sender sees the release.
  const auto deadline = timer.now() + 2 * kj::SECONDS;
  while ((used[0] != 0 || used[1] != 0) && timer.now() < deadline)
    timer.afterDelay(kj::MILLISECONDS).wait(wait);
  KJ_REQUIRE(callbacks == 1 && targets == 2 && used[0] == 0 && used[1] == 0);
  KJ_REQUIRE(dialer->writeCredits().senders == 0 && executor->writeCredits().senders == 0);
}
}  // namespace

int main() {
  auto run = [](const char* name, auto&& test) {
    KJ_CONTEXT(name);
    const auto start = std::chrono::steady_clock::now();
    std::fprintf(stderr, "RUN %s\n", name);
    test();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    std::fprintf(stderr, "PASS %s (%lld ms)\n", name, static_cast<long long>(elapsed));
  };
  run("write observation", exerciseWriteObservation);
  run("session", exerciseSession);
  run("retired resident HTTP owner", exerciseRetiredHttpOwner);
  run("resident HTTP failure evidence", exerciseResidentFailureEvidence);
  run("idle eviction", exerciseIdleEviction);
  run("execution receipts", exerciseExecutionReceipts);
  run("durable execution refusals", exerciseDurableExecutionRefusals);
  run("object delivery", exerciseObjectDelivery);
  run("existing execution hint", exerciseExistingExecutionHint);
  run("stale registration", rejectStaleRegistration);
  run("registration resource", reportRegistrationResource);
  run("registration unavailable", reportRegistrationUnavailable);
  run("one-shot WebSocket offer", exerciseSocketOffer);
  run("direct WebSocket across fragmentation boundary", [] {
    exerciseNativeWebSocket(8193, 8192, 2 * kj::SECONDS, false, true);
  });
  run("direct WebSocket cancellation", [] {
    exerciseNativeWebSocket(8192, 23, 2 * kj::SECONDS, true, true);
  });
  run("native WebSocket", [] { exerciseNativeWebSocket(); });
  run("native single fragment", [] { exerciseNativeWebSocket(8193, 8192); });
  run("native complete cancellation", [] { exerciseNativeWebSocket(8192, 23, 2 * kj::SECONDS, true); });
  // The advertised logical-message maximum crosses the bounded native wire
  // window in fragments. Both payload kinds retain credit until delivery.
  // This is a byte/credit/ordering test, not a throughput bound. Its two
  // 32 MiB messages take several seconds with all transport dependencies under
  // TSan; retain the short timeout for the small-message fixture.
  run("maximum native WebSocket", [] {
    exerciseNativeWebSocket(32u << 20, 32u << 20, 30 * kj::SECONDS);
  });
  run("native inline response", exerciseInlineResponse);
  run("native fixed reply", exerciseNativeFixedReply);
  run("native body window", exerciseNativeBodyWindow);
  run("native JS encoding and window", exerciseInlineNativeJsEncoding);
  run("native JS small bidirectional", [] { exerciseNativeJsValue(2, true); });
  run("native JS small reply only", [] { exerciseNativeJsValue(2, false); });
  run("large native JS value", [] { exerciseNativeJsValue(1'048'593, true); });
}
