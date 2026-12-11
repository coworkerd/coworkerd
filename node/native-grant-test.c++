#include "native-execution-transport.h"
#include "native-execution-owner.h"
#include "request-lease.h"
#include <capnp/compat/json.h>
#include <algorithm>
#include <chrono>
#include <future>
#include <thread>

namespace {
using namespace coworkerd;
namespace rpc = coworkerd::v1::rpc;
class Errors final: public kj::TaskSet::ErrorHandler {
  void taskFailed(kj::Exception&& error) override { kj::throwRecoverableException(kj::mv(error)); }
};
class GatedNetwork final: public kj::Network {
public:
  explicit GatedNetwork(kj::Network& inner): inner(inner) {}
  kj::Promise<kj::Own<kj::NetworkAddress>> parseAddress(kj::StringPtr address, uint portHint) override {
    auto gate = kj::newPromiseAndFulfiller<void>();
    gates.push_back(kj::mv(gate.fulfiller));
    return gate.promise.then([this, address = kj::str(address), portHint] {
      return inner.parseAddress(address, portHint);
    });
  }
  kj::Own<kj::NetworkAddress> getSockaddr(const void* addr, uint len) override {
    return inner.getSockaddr(addr, len);
  }
  kj::Own<kj::Network> restrictPeers(kj::ArrayPtr<const kj::StringPtr> allow,
      kj::ArrayPtr<const kj::StringPtr> deny) override { return inner.restrictPeers(allow, deny); }
  void complete(size_t i) { gates.at(i)->fulfill(); }
  void fail(size_t i) { gates.at(i)->reject(KJ_EXCEPTION(FAILED, "test address resolution failed")); }
  size_t calls() const { return gates.size(); }
private:
  kj::Network& inner;
  std::vector<kj::Own<kj::PromiseFulfiller<void>>> gates;
};

void ownerCaches(unsigned count) {
  auto memory = std::make_shared<NativeExecutionByteBudget>(64ull << 20);
  auto sockets = std::make_shared<InvocationSocketBudget>(64);
  auto epoch = std::make_shared<ExecutionIncarnationPublication>(); epoch->publish("owner-cache-test");
  auto old = std::make_shared<ExecutionDestination>("ordinary", 9, "127.0.0.1:9");
  auto next = std::make_shared<ExecutionDestination>("ordinary", 10, "127.0.0.1:10");
  // Published identity values are shared by 1/2/4 real loops. Every registry
  // constructs its own promises, address and transport; no socket is dialed.
  std::vector<std::future<void>> owners;
  for (unsigned i = 0; i < count; ++i) owners.push_back(std::async(std::launch::async, [&, i] {
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    Errors errors; kj::TaskSet deletes(errors);
    GatedNetwork network(io.provider->getNetwork());
    {
      NativeExecutionOwner runtimes(network, timer, deletes, i + 1, sockets, memory);
      {
        auto abandoned = runtimes.get(old, epoch);
        // Cancelling one requester must not cancel another or start a second
        // resolution for the same exact destination publication.
      }
      auto first = runtimes.get(old, epoch), other = runtimes.get(old, epoch);
      KJ_REQUIRE(network.calls() == 1 && runtimes.size() == 1);
      network.complete(0);
      auto transport = first.wait(io.waitScope);
      KJ_REQUIRE(other.wait(io.waitScope) == transport && transport->nodeOwner == i + 1 &&
          transport->destination == old && transport->address.get() != nullptr);
      auto successor = runtimes.get(next, epoch);
      KJ_REQUIRE(network.calls() == 2);
      network.complete(1);
      auto replacement = successor.wait(io.waitScope);
      KJ_REQUIRE(replacement != transport && replacement->destination == next && transport->destination == old);

      auto distinct = std::make_shared<ExecutionDestination>("ordinary", 10, "127.0.0.1:11");
      auto failing = runtimes.get(distinct, epoch);
      network.fail(2);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { failing.wait(io.waitScope); }) != kj::none);
      auto retry = runtimes.get(distinct, epoch);
      KJ_REQUIRE(network.calls() == 4, "a failed address lookup must be replaceable");
      network.complete(3);
      auto retried = retry.wait(io.waitScope);
      KJ_REQUIRE(retried != replacement && retried->destination == distinct,
          "equal labels must not alias different published destinations");

      auto retiring = std::make_shared<ExecutionDestination>("other", 20, "127.0.0.1:12");
      auto waiting = runtimes.get(retiring, epoch);
      retiring->retire(); runtimes.collectRetired();
      network.complete(4);
      auto retired = waiting.wait(io.waitScope);
      KJ_REQUIRE(retired->destination == retiring && retired->destination->isRetired(),
          "retirement during address resolution cannot redirect the waiter");
    }
    timer.timeoutAfter(3 * kj::SECONDS, deletes.onEmpty()).wait(io.waitScope);
  }));
  for (auto& owner: owners) owner.get();
  KJ_REQUIRE(std::ranges::all_of(memory->snapshot(), [](uint64_t bytes) { return bytes == 0; }));
  KJ_REQUIRE(sockets->snapshot().owned(InvocationSocket::NATIVE) == 0);
}

void ownerCacheBudget() {
  auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
  Errors errors; kj::TaskSet deletes(errors);
  auto epoch = std::make_shared<ExecutionIncarnationPublication>(); epoch->publish("budget-test");
  auto old = std::make_shared<ExecutionDestination>("ordinary", 9, "127.0.0.1:9");
  auto next = std::make_shared<ExecutionDestination>("ordinary", 10, "127.0.0.1:9");
  auto memory = std::make_shared<NativeExecutionByteBudget>(NativeExecutionOwner::ENTRY_BYTES + old->address.size());
  auto sockets = std::make_shared<InvocationSocketBudget>(64);
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    NativeExecutionOwner invalid(io.provider->getNetwork(), timer, deletes, 0, sockets, memory);
  }) != kj::none);
  {
    NativeExecutionOwner runtimes(io.provider->getNetwork(), timer, deletes, 1, sockets, memory);
    auto transport = runtimes.get(old, epoch).wait(io.waitScope);
    old->retire(); runtimes.collectRetired();
    KJ_REQUIRE(runtimes.size() == 0);
    KJ_REQUIRE(kj::runCatchingExceptions([&] { runtimes.get(next, epoch).wait(io.waitScope); }) != kj::none,
        "eviction cannot refund memory retained by a live runtime");
    transport.reset();
    auto replacement = runtimes.get(next, epoch).wait(io.waitScope);
    KJ_REQUIRE(replacement->destination == next);
  }
  timer.timeoutAfter(3 * kj::SECONDS, deletes.onEmpty()).wait(io.waitScope);
  KJ_REQUIRE(std::ranges::all_of(memory->snapshot(), [](uint64_t bytes) { return bytes == 0; }));
  {
    GatedNetwork network(io.provider->getNetwork());
    kj::Promise<std::shared_ptr<NativeExecutionTransport>> pending = kj::NEVER_DONE;
    {
      NativeExecutionOwner transient(network, timer, deletes, 2, sockets, memory);
      pending = transient.get(next, epoch);
    }
    network.complete(0);
    auto result = pending.wait(io.waitScope);
    KJ_REQUIRE(result->destination == next && result->nodeOwner == 2,
        "an outstanding resolution must not borrow its destroyed cache");
  }
  KJ_REQUIRE(std::ranges::all_of(memory->snapshot(), [](uint64_t bytes) { return bytes == 0; }));
}
struct ChildState {
  unsigned registrations = 0, opens = 0, calls = 0;
  capnp::Capability::Client budget = nullptr;
  rpc::NativeLeaseControl::Client lease = nullptr;
};
class Dispatcher final: public rpc::EventDispatcher::Server {
public:
  explicit Dispatcher(ChildState& state): state(state) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext) override {
    ++state.calls;
    return kj::READY_NOW;
  }
private:
  ChildState& state;
};
class Child final: public rpc::NativeExecutionSession::Server {
public:
  Child(ChildState& state, NativeExecutionEndpoint endpoint): state(state), endpoint(std::move(endpoint)) {}
  kj::Promise<void> open(OpenContext context) override {
    const auto params = context.getParams();
    KJ_REQUIRE(NativeExecutionEndpoint::read(params.getAttempt().getEndpoint()) == endpoint);
    KJ_REQUIRE((params.getOrdinaryCpuHeadroom() == (endpoint.nodeOwner == 1)) && params.hasBudgetLifetime() && params.hasLease());
    KJ_REQUIRE(params.getAttempt().getInvocationId() == "grant-test" && params.getAttempt().getSequence() == 1);
    ++state.opens;
    state.budget = params.getBudgetLifetime();
    state.lease = params.getLease();
    auto result = context.getResults().initResult();
    result.setAttempt(params.getAttempt());
    auto prepared = result.initPrepared();
    prepared.setDispatcher(kj::heap<Dispatcher>(state));
    prepared.setBudgetAccepted(true);
    return kj::READY_NOW;
  }
  kj::Promise<void> observeDrain(ObserveDrainContext) override { return kj::NEVER_DONE; }
private:
  ChildState& state;
  NativeExecutionEndpoint endpoint;
};
kj::Promise<void> serve(kj::ConnectionReceiver& listener, ChildState& state, uint64_t owner) {
  auto stream = co_await listener.accept();
  ++state.registrations;
  kj::byte ch;
  co_await stream->read(kj::arrayPtr(&ch, 1));
  KJ_REQUIRE(ch == 'S');
  std::string body;
  do {
    co_await stream->read(kj::arrayPtr(&ch, 1));
    KJ_REQUIRE(body.size() < 4096);
    if (ch != '\n') body.push_back(ch);
  } while (ch != '\n');
  capnp::MallocMessageBuilder message;
  auto offer = message.initRoot<rpc::NativeExecutionRegistration>();
  capnp::JsonCodec().decode(kj::arrayPtr(body.data(), body.size()), offer);
  KJ_REQUIRE(offer.getProcessIdentity() == "ordinary:9" && offer.getOrdinaryRoute().size() > 0);
  auto endpoint = NativeExecutionEndpoint::read(offer.getEndpoint());
  KJ_REQUIRE(endpoint.nodeOwner == owner && endpoint.nodeIncarnation == "epoch" && endpoint.processGeneration == 9);
  endpoint.executionOwner = 3; endpoint.executionIncarnation = 4; endpoint.sessionIncarnation = 5;
  capnp::MallocMessageBuilder reply;
  endpoint.write(reply.initRoot<rpc::NativeExecutionEndpoint>());
  const kj::byte accepted = 'A';
  co_await stream->write(kj::arrayPtr(&accepted, 1));
  co_await capnp::writeMessage(*stream, reply);
  CoarseTwoPartyServer server(rpc::NativeExecutionSession::Client(kj::heap<Child>(state, endpoint)));
  co_await server.accept(*stream);
}

void runGrant(uint64_t owner, bool retire, bool releaseFirst = false) {
  auto memory = std::make_shared<NativeExecutionByteBudget>(64ull << 20);
  auto sockets = std::make_shared<InvocationSocketBudget>(64);
  NativeStartReports reports(memory);
  ExecutionBudgetReturns budgets(memory);
  auto epoch = std::make_shared<ExecutionIncarnationPublication>(); epoch->publish("epoch");
  std::promise<std::string> address;
  std::promise<ExecutionGrant> deliver;
  std::promise<int64_t> observed;
  std::promise<void> release;
  const auto control = std::this_thread::get_id();
  auto worker = std::async(std::launch::async, [&] {
    try {
      KJ_REQUIRE(std::this_thread::get_id() != control);
      auto io = kj::setupAsyncIo();
      auto& network = io.provider->getNetwork();
      auto& timer = io.provider->getTimer();
      Errors errors;
      kj::TaskSet deletes(errors);
      {
        auto listener = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
        address.set_value("127.0.0.1:" + std::to_string(listener->getPort()));
        auto grant = deliver.get_future().get();
        NativeExecutionOwner runtimes(network, timer, deletes, owner, sockets, memory);
        auto transport = runtimes.get(grant.destination, grant.nodeIncarnation).wait(io.waitScope);
        if (!retire) {
          KJ_REQUIRE(runtimes.get(grant.destination, grant.nodeIncarnation).wait(io.waitScope) == transport);
        }
        ChildState child;
        auto serving = serve(*listener, child, owner).eagerlyEvaluate(nullptr);
        auto lease = std::make_shared<RequestLease>(timer);
        {
          // No ProcessPool, ProcessCall, control callback or foreign KJ object
          // is available to this owner. The grant alone authorizes the open.
          auto opened = transport->openGranted(std::move(grant), {}, lease);
          if (retire) {
            bool denied = false;
            try { timer.timeoutAfter(3 * kj::SECONDS, kj::mv(opened.ready)).wait(io.waitScope); }
            catch (const kj::Exception& e) { denied = e.getDescription().contains("retiring"); }
            KJ_REQUIRE(denied && child.registrations == 0 && child.opens == 0, "retired grant must not dial or submit");
          } else {
            timer.timeoutAfter(3 * kj::SECONDS, kj::mv(opened.ready)).wait(io.waitScope);
            timer.timeoutAfter(3 * kj::SECONDS, opened.dispatcher.getHttpServiceRequest().send())
                .wait(io.waitScope);
            KJ_REQUIRE(child.opens == 1 && child.calls == 1);
            if (releaseFirst) opened.httpEvents.requestFinished();
            opened.httpEvents.responseStarted();
            opened.httpEvents.requestFinished();
            opened.httpEvents.outcome(204, "");
            const auto at = timer.now();
            const auto nanos = (at - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS;
            if (releaseFirst) opened.requestReleased(nanos);
            opened.responseCompleted(nanos);
            opened.requestReleased(nanos);
            KJ_REQUIRE(lease->remainingMs() <= 30000 && lease->wasAbandoned() == releaseFirst && !lease->isClosed(),
                "local lease must advance while CONTROL consumption is paused");
          }
          observed.set_value((timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
          release.get_future().get();
        }
        // The child's budget/lease exports survive the caller's dispatcher.
        auto retained = std::weak_ptr<NativeExecutionTransport>(transport);
        transport.reset();
        runtimes.collectRetired();
        if (!retire) {
          KJ_REQUIRE(runtimes.size() == 1 && !retained.expired(),
              "retirement must retain runtime tasks through exported child lifetimes");
        }
        child.budget = nullptr; child.lease = nullptr;
        const auto deadline = timer.now() + 3 * kj::SECONDS;
        while (runtimes.size() != 0 && timer.now() < deadline) {
          timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
          runtimes.collectRetired();
        }
        KJ_REQUIRE(runtimes.size() == 0 && retained.expired(),
            "retired idle runtime should release its cache and accounting");
      }
      timer.timeoutAfter(3 * kj::SECONDS, deletes.onEmpty()).wait(io.waitScope);
    } catch (...) {
      auto error = std::current_exception();
      try { address.set_exception(error); } catch (...) {}
      try { observed.set_exception(error); } catch (...) {}
      throw;
    }
  });
  auto unblock = kj::defer([&] {
    try { deliver.set_exception(std::make_exception_ptr(std::runtime_error("control test ended"))); } catch (...) {}
    try { release.set_value(); } catch (...) {}
  });
  auto destination = std::make_shared<ExecutionDestination>("ordinary", 9, address.get_future().get());
  if (retire) destination->retire();
  auto start = reports.reserve(7, 80, 9); KJ_REQUIRE(start.has_value());
  const auto id = start->identity();
  auto client = ExecutionClientState::reserve(memory, id); KJ_REQUIRE(client != nullptr);
  const auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count();
  const auto descriptor = "{\"workerId\":\"tenant/app\",\"versionId\":\"v1\",\"definitionHash\":\"hash\","
      "\"invocationId\":\"grant-test\",\"rootSelection\":{},\"rootPlan\":{\"versionFingerprint\":\"revision\"},"
      "\"lease\":{\"expiresAtMonotonicMs\":" + std::to_string(ms + 30000) + "}}";
  ExecutionGrant grant("grant-test", 7, 80, "ordinary", 9, "hash", descriptor, false);
  grant.ordinaryCpuHeadroom = owner == 1; grant.destination = destination; grant.nodeIncarnation = epoch;
  grant.nativeStart = std::move(start); grant.clientState = client;
  grant.budgetReturn = budgets.reserve("grant-test", 7, 80, 9); KJ_REQUIRE(grant.budgetReturn.has_value());
  deliver.set_value(std::move(grant));
  (void)observed.get_future().get();
  auto report = reports.take(); KJ_REQUIRE(report.has_value() && report->id == id && !report->terminal);
  if (retire) {
    KJ_REQUIRE(!report->report.submitted && report->report.refusal == PreExecutionRefusal::RETIRING);
  } else {
    KJ_REQUIRE(report->report.submitted && report->report.admitted && report->report.hasOutcomes);
    KJ_REQUIRE(report->report.outcomes.openCount == 1 &&
        report->report.outcomes.opens[0].outcome == NativeOpenAttempt::Outcome::PREPARED);
    KJ_REQUIRE(report->report.leaseEvents.responseEnded && report->report.leaseEvents.requestReleased &&
        report->report.leaseEvents.releaseBeforeResponse == releaseFirst);
    KJ_REQUIRE(report->report.httpEvents.responseStarted && report->report.httpEvents.requestFinished &&
        report->report.httpEvents.finishBeforeResponse == releaseFirst && report->report.httpEvents.status == 204);
    KJ_REQUIRE(!budgets.take(), "HTTP response completion cannot return the retained child budget");
  }
  if (!retire) destination->retire();
  release.set_value(); worker.get();
  bool terminal = false;
  while (auto next = reports.take()) { KJ_REQUIRE(next->id == id); terminal |= next->terminal; }
  KJ_REQUIRE(terminal && reports.size() == 0);
  auto returned = budgets.take();
  KJ_REQUIRE(returned.has_value() && returned->invocation == "grant-test" && !budgets.take());
  client.reset();
  KJ_REQUIRE(std::ranges::all_of(memory->snapshot(), [](uint64_t bytes) { return bytes == 0; }) && sockets->snapshot().owned(InvocationSocket::NATIVE) == 0,
      "owner teardown must return all grant, invocation and socket credits");
}
}  // namespace
int main() {
  ownerCaches(1); ownerCaches(2); ownerCaches(4); ownerCacheBudget();
  runGrant(1, false); runGrant(2, false, true); runGrant(3, true);
}
