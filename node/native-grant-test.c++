#include "native-execution-transport.h"
#include "native-execution-owner.h"
#include <cmath>
#include "request-lease.h"
#include "execution-http.h"
#include "ingress-execution-http.h"
#include "forwarding-loop.h"
#include "ordinary-websocket-transport.h"
#include "execution-grant-handoff.h"
#include "durable-parent-control.h"
#include "rpc-error.h"
#include <capnp/compat/http-over-capnp.h>
#include <cstring>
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
  bool durable = false;
  uint64_t resident = 0, session = 5;
  bool fence = false;
  std::vector<std::pair<uint64_t, std::string>>* received = nullptr;
  uint64_t budgetTicket = 0;
  bool holdOpen = false, failOpen = false;
  unsigned cancels = 0;
  kj::Own<kj::PromiseFulfiller<void>> openGate;
  bool staleReuse = false, sameSession = false, controlLocal = false;
  bool holdRegistration = false;
  kj::Own<kj::PromiseFulfiller<void>> registrationGate;
  bool refuseFreshRegistration = false;
  capnp::Capability::Client budget = nullptr;
  rpc::NativeLeaseControl::Client lease = nullptr;
  capnp::HttpOverCapnpFactory* factory = nullptr;
  const kj::HttpHeaderTable* headers = nullptr;
  std::string upload;
  kj::Own<kj::PromiseFulfiller<void>> httpFinished, socketArrived;
  unsigned httpCalls = 0;
  bool expectHttp = false, legacyReply = false;
  std::shared_ptr<native::BulkTransport> bulk;
};
class ChildHttp final: public kj::HttpService {
public:
  explicit ChildHttp(ChildState& state): state(state) {}
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders&, kj::AsyncInputStream& body, Response& response) override {
    ++state.httpCalls;
    auto bytes = co_await body.readAllBytes();
    state.upload.assign(reinterpret_cast<const char*>(bytes.begin()), bytes.size());
    kj::HttpHeaders headers(*state.headers);
    if (state.durable && url == "http://coworkerd-node/__coworkerd/durable-socket") {
      KJ_REQUIRE(method == kj::HttpMethod::POST);
      auto responseGate = kj::newPromiseAndFulfiller<void>();
      state.httpFinished = kj::mv(responseGate.fulfiller);
      state.socketArrived->fulfill();
      co_await responseGate.promise;
      response.send(204, "No Content", headers, uint64_t{0});
      co_return;
    }
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/octet-stream");
    auto gate = kj::newPromiseAndFulfiller<void>();
    state.httpFinished = kj::mv(gate.fulfiller);
    auto output = response.send(200, "OK", headers, state.upload.size());
    if (method != kj::HttpMethod::HEAD)
      co_await output->write(kj::arrayPtr(state.upload.data(), state.upload.size()).asBytes());
    co_await gate.promise;
  }
private:
  ChildState& state;
};
class Dispatcher final: public rpc::EventDispatcher::Server {
public:
  explicit Dispatcher(ChildState& state): state(state) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    ++state.calls;
    if (state.factory) {
      context.getResults().setHttp(kj::heap<native::HttpBridge>(
          state.factory->kjToCapnp(kj::heap<ChildHttp>(state)), state.bulk, native::HttpSide::EXECUTOR));
    }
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
    if (state.durable) {
      KJ_REQUIRE(!params.getOrdinaryCpuHeadroom() && !params.hasBudgetLifetime() && !params.hasLease());
      state.budgetTicket = params.getBudgetTicket(); KJ_REQUIRE(state.budgetTicket != 0);
    } else if (state.controlLocal) {
      KJ_REQUIRE(endpoint.nodeOwner == 0 && !params.hasBudgetLifetime() && !params.hasLease());
    } else {
      KJ_REQUIRE((params.getOrdinaryCpuHeadroom() == (endpoint.nodeOwner == 1)) && params.hasBudgetLifetime() && params.hasLease());
    }
    KJ_REQUIRE(params.getAttempt().getInvocationId() == "grant-test" &&
        params.getAttempt().getSequence() == (state.sameSession ? state.opens + 1 : 1));
    ++state.opens;
    if (state.received) state.received->emplace_back(params.getResidentInstance(), params.getCfBlobJson().cStr());
    if (!state.durable && !state.controlLocal) { state.budget = params.getBudgetLifetime(); state.lease = params.getLease(); }
    if (state.holdOpen) {
      auto gate = kj::newPromiseAndFulfiller<void>(); state.openGate = kj::mv(gate.fulfiller);
      co_await gate.promise;
    }
    if (state.failOpen) throw KJ_EXCEPTION(DISCONNECTED, "held open reply lost");
    auto result = context.getResults().initResult();
    result.setAttempt(params.getAttempt());
    if (state.fence) {
      result.initRefused().setReason(rpc::NativeExecutionRefusal::FENCED);
      co_return;
    }
    auto prepared = result.initPrepared();
    if (state.resident) prepared.setResidentInstance(state.resident);
    KJ_REQUIRE(params.getIngressHttp() == state.expectHttp);
    if (params.getIngressHttp() && !state.legacyReply) {
      capnp::HttpService::Client http = kj::heap<native::HttpBridge>(
          state.factory->kjToCapnp(kj::heap<ChildHttp>(state)), state.bulk, native::HttpSide::EXECUTOR);
      prepared.setHttp(capnp::membrane(kj::mv(http), kj::refcounted<native::ValueMembrane>(state.bulk)));
      co_return;
    }
    rpc::EventDispatcher::Client dispatcher = kj::heap<Dispatcher>(state);
    if (state.bulk) dispatcher = capnp::membrane(kj::mv(dispatcher),
        kj::refcounted<native::ValueMembrane>(state.bulk));
    prepared.setDispatcher(kj::mv(dispatcher));
    prepared.setBudgetAccepted(true);
    co_return;
  }
  kj::Promise<void> cancel(CancelContext context) override {
    ++state.cancels;
    auto actual = context.getParams().getAttempt();
    KJ_REQUIRE(NativeExecutionEndpoint::read(actual.getEndpoint()) == endpoint && actual.getSequence() == 1);
    context.getResults().setAttempt(actual);
    context.getResults().setDisposition(rpc::NativeExecutionCancelDisposition::UNKNOWN);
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
  KJ_REQUIRE(offer.getProcessIdentity() == "ordinary:9");
  KJ_REQUIRE(state.durable ? offer.isDurableRouteJson() && offer.getDurableRouteJson().size() > 0
      : offer.isOrdinaryRoute() && offer.getOrdinaryRoute().size() > 0);
  auto endpoint = NativeExecutionEndpoint::read(offer.getEndpoint());
  KJ_REQUIRE(endpoint.nodeOwner == owner && endpoint.nodeIncarnation == "epoch" && endpoint.processGeneration == 9);
  endpoint.executionOwner = 3; endpoint.executionIncarnation = 4; endpoint.sessionIncarnation = state.session;
  const bool stale = state.staleReuse && state.registrations == 2;
  if (state.staleReuse) {
    KJ_REQUIRE(offer.getReuseRegisteredSession() == (state.registrations != 3));
    if (state.registrations == 3) endpoint.sessionIncarnation = 6;
  }
  if (state.holdRegistration) {
    auto gate = kj::newPromiseAndFulfiller<void>(); state.registrationGate = kj::mv(gate.fulfiller);
    co_await gate.promise;
  }
  if (state.refuseFreshRegistration && state.registrations == 3) {
    // Match serveExecutionSocket when the registry has not consumed the old
    // session end: a no-reuse registration cannot replace that live entry.
    const kj::byte unavailable[] = {'U', static_cast<kj::byte>(rpc::NativeRegistrationUnavailableCause::UNSPECIFIED)};
    co_await stream->write(kj::arrayPtr(unavailable, 2));
    co_return;
  }
  capnp::MallocMessageBuilder reply;
  endpoint.write(reply.initRoot<rpc::NativeExecutionEndpoint>());
  const kj::byte accepted = stale ? 'H' : 'A';
  co_await stream->write(kj::arrayPtr(&accepted, 1));
  co_await capnp::writeMessage(*stream, reply);
  if (stale) {
    // The child registry has not consumed the old close yet. The single fresh
    // retry either sees that end or receives the real unavailable reply.
    stream = nullptr;
    co_await serve(listener, state, owner);
    co_return;
  }
  if (state.factory) state.bulk = std::make_shared<native::BulkTransport>(stream->getFd(),
      [](size_t bytes, bool) -> kj::Own<void> { return kj::heap<size_t>(bytes); });
  CoarseTwoPartyServer server(rpc::NativeExecutionSession::Client(kj::heap<Child>(state, endpoint)));
  co_await server.accept(*stream);
}

struct HttpBytes {
  std::string value;
  unsigned closed = 0;
  const std::thread::id owner = std::this_thread::get_id();
};
class HttpInput final: public kj::AsyncInputStream {
public:
  explicit HttpInput(std::string value): bytes(std::move(value)) {}
  kj::Promise<size_t> tryRead(void* out, size_t, size_t max) override {
    KJ_REQUIRE(owner == std::this_thread::get_id());
    const auto n = std::min(max, bytes.size() - offset);
    memcpy(out, bytes.data() + offset, n); offset += n; return n;
  }
  kj::Maybe<uint64_t> tryGetLength() override { return bytes.size() - offset; }
private:
  std::string bytes;
  size_t offset = 0;
  const std::thread::id owner = std::this_thread::get_id();
};
class HttpOutput final: public kj::AsyncOutputStream {
public:
  explicit HttpOutput(HttpBytes& bytes): bytes(bytes) {}
  ~HttpOutput() { KJ_REQUIRE(bytes.owner == std::this_thread::get_id()); ++bytes.closed; }
  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> data) override {
    KJ_REQUIRE(bytes.owner == std::this_thread::get_id());
    bytes.value.append(reinterpret_cast<const char*>(data.begin()), data.size()); return kj::READY_NOW;
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    for (auto piece: pieces) co_await write(piece);
  }
  kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
private:
  HttpBytes& bytes;
};
class HttpResponse final: public kj::HttpService::Response {
public:
  explicit HttpResponse(HttpBytes& bytes): bytes(bytes) {}
  kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr,
      const kj::HttpHeaders&, kj::Maybe<uint64_t>) override {
    KJ_REQUIRE(status == 200 && bytes.owner == std::this_thread::get_id());
    return kj::heap<HttpOutput>(bytes);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
    KJ_FAIL_REQUIRE("HTTP fixture cannot upgrade");
  }
private:
  HttpBytes& bytes;
};

// A local stand-in for the policy capability in this native transport fixture.
// The separate ingress policy tests exercise the actual TwoParty CONTROL RPC.
struct PolicyState { unsigned watches = 0, ended = 0, completions = 0; };
class FixturePolicy final: public rpc::IngressExecutionControl::Server {
public:
  explicit FixturePolicy(PolicyState& state): state(state) {}
  kj::Promise<void> watchExit(WatchExitContext) override {
    KJ_REQUIRE(state.watches++ == 0);
    return kj::Promise<void>(kj::NEVER_DONE).attach(kj::defer([this] { ++state.ended; }));
  }
  kj::Promise<void> failure(FailureContext) override { KJ_FAIL_REQUIRE("unexpected native fixture failure"); }
  kj::Promise<void> responseDone(ResponseDoneContext context) override {
    KJ_REQUIRE(state.completions++ == 0 && context.getParams().getObservedAtNanos() >= 0 &&
        context.getParams().getCompletedAtUnixMs() != 0);
    context.getResults().setAccepted(true); return kj::READY_NOW;
  }
  kj::Promise<void> lateFailure(LateFailureContext) override { KJ_FAIL_REQUIRE("unexpected native fixture late failure"); }
private:
  PolicyState& state;
};

enum class SocketReceipt { NONE, FINISH, DROP, REFUSE };

struct AdoptedEndpoint final: NativeSocketEndpoint {
  explicit AdoptedEndpoint(SocketReceipt receipt): receipt(receipt) {}
  kj::Promise<bool> adoptSocket(Lease::SocketOwner::Client owner) override {
    if (receipt == SocketReceipt::REFUSE) return false;
    held = kj::mv(owner);
    return true;
  }
  void endSocket(Lease::SocketEnd end) override {
    ++ended;
    KJ_REQUIRE(end == (receipt == SocketReceipt::DROP ? Lease::SocketEnd::DISCONNECTED
                                                     : Lease::SocketEnd::COMPLETED));
  }
  SocketReceipt receipt;
  Lease::SocketOwner::Client held = nullptr;
  uint ended = 0;
};

void runGrant(uint64_t owner, bool retire, bool releaseFirst = false, bool http = false, bool binding = false,
    bool durable = false, SocketReceipt socketReceipt = SocketReceipt::NONE) {
  auto memory = std::make_shared<NativeExecutionByteBudget>(64ull << 20);
  auto sockets = std::make_shared<InvocationSocketBudget>(64);
  NativeStartReports reports(memory);
  ExecutionBudgetReturns budgets(memory);
  auto epoch = std::make_shared<ExecutionIncarnationPublication>(); epoch->publish("epoch");
  std::promise<std::string> address;
  auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
  std::promise<void> deliver;
  std::promise<int64_t> observed;
  std::promise<uint64_t> parentTicket;
  auto parent = durable ? std::make_shared<DurableParentControl>() : nullptr;
  std::promise<void> release;
  std::promise<void> eventReleased;
  std::promise<void> releaseChild;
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
        deliver.get_future().get();
        auto delivery = receiver->take(); KJ_REQUIRE(delivery.has_value());
        KJ_REQUIRE(!receiver->take(), "native grant can be consumed only once");
        auto grant = std::move(delivery->grant);
        NativeExecutionOwner runtimes(network, timer, deletes, owner, sockets, memory);
        auto transport = runtimes.get(grant.destination, grant.nodeIncarnation).wait(io.waitScope);
        if (!retire) {
          KJ_REQUIRE(runtimes.get(grant.destination, grant.nodeIncarnation).wait(io.waitScope) == transport);
        }
        capnp::ByteStreamFactory bytes;
        kj::HttpHeaderTable::Builder builder;
        capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
        auto headers = builder.build();
        ChildState child; child.durable = durable;
        if (http || socketReceipt != SocketReceipt::NONE) { child.factory = &factory; child.headers = headers.get(); }
        auto serving = serve(*listener, child, owner).eagerlyEvaluate(nullptr);
        kj::TimerImpl leaseClock(timer.now());
        auto lease = std::make_shared<RequestLease>(binding ? static_cast<kj::Timer&>(leaseClock) : timer);
        PolicyState policyState;
        kj::TaskSet background(errors);
        std::shared_ptr<IngressExecutionHttp> policy;
        if (http) policy = std::make_shared<IngressExecutionHttp>(
            kj::heap<FixturePolicy>(policyState), factory, timer, background, memory);
        {
          // No ProcessPool, ProcessCall, control callback or foreign KJ object
          // is available to this owner. The grant alone authorizes the open.
          using Delivery = NativeExecutionState::Delivery;
          const bool offerSocket = socketReceipt != SocketReceipt::NONE;
          child.expectHttp = (http && !binding) || offerSocket;
          // Owner four emulates a pre-extension child. The same open must
          // still deliver the HTTP request without a second submission.
          child.legacyReply = owner == 4;
          auto opened = transport->openGranted(std::move(grant), {}, lease, {},
              offerSocket ? Delivery::PUBLIC_UPGRADE : child.expectHttp ? Delivery::PUBLIC_HTTP : Delivery::EVENT);
          if (http) opened.ready = policy->watchOpening(kj::mv(opened.ready));
          if (retire) {
            bool denied = false;
            try { timer.timeoutAfter(3 * kj::SECONDS, kj::mv(opened.ready)).wait(io.waitScope); }
            catch (const kj::Exception& e) { denied = e.getDescription().contains("retiring"); }
            KJ_REQUIRE(denied && child.registrations == 0 && child.opens == 0, "retired grant must not dial or submit");
          } else {
            timer.timeoutAfter(3 * kj::SECONDS, kj::mv(opened.ready)).wait(io.waitScope);
            if (http) {
              auto service = takeExecutionHttp(factory, opened);
              const std::string payload(64 * 1024, static_cast<char>('a' + owner));
              HttpInput input(payload); HttpBytes received; HttpResponse response(received);
              service = policy->wrapNative(kj::mv(service), opened, lease);
              timer.timeoutAfter(3 * kj::SECONDS, relayExecutionHttp(background, kj::mv(service),
                  std::move(opened), lease, timer,
                  owner == 2 ? kj::HttpMethod::HEAD : kj::HttpMethod::POST,
                  kj::str("http://fixture/native"), kj::HttpHeaders(*headers), input, response, policy->hooks())).wait(io.waitScope);
              KJ_REQUIRE(child.httpCalls == 1 && child.upload == payload && received.closed == 1 &&
                  received.value == (owner == 2 ? "" : payload), "native HTTP bytes stay on their accepting owner");
              KJ_REQUIRE(child.httpFinished.get() != nullptr && !background.isEmpty(),
                  "complete response must retain unfinished backend work");
              if (binding) {
                leaseClock.advanceTo(leaseClock.now() + 31 * kj::SECONDS);
                io.waitScope.poll();
                KJ_REQUIRE(std::isinf(lease->remainingMs()) && !lease->wasAbandoned() && !lease->isClosed(),
                    "Binding background work follows the still-streaming parent");
              } else KJ_REQUIRE(lease->remainingMs() <= 30000 && !lease->wasAbandoned() && !lease->isClosed());
              child.httpFinished->fulfill();
              timer.timeoutAfter(3 * kj::SECONDS, background.onEmpty()).wait(io.waitScope);
              KJ_REQUIRE(policyState.watches == 1 && policyState.completions == 1);
              policy.reset();
              const auto policyEnd = timer.now() + 3 * kj::SECONDS;
              while (policyState.ended == 0 && timer.now() < policyEnd)
                timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
              KJ_REQUIRE(policyState.ended == 1, "finished native HTTP must release its policy watch");
            } else if (!offerSocket) {
              timer.timeoutAfter(3 * kj::SECONDS, opened.dispatcher.getHttpServiceRequest().send())
                  .wait(io.waitScope);
            }
            const auto lookups = child.expectHttp && !child.legacyReply ? 0u : 1u;
            KJ_REQUIRE(child.opens == 1 && child.calls == lookups, "unexpected event lookup or replay");
            if (!http) {
            if (releaseFirst) opened.httpEvents.requestFinished();
            opened.httpEvents.responseStarted();
            opened.httpEvents.requestFinished();
            opened.httpEvents.outcome(204, "");
            const auto at = timer.now();
            const auto nanos = (at - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS;
            if (releaseFirst) opened.requestReleased(nanos);
            opened.responseCompleted(nanos);
            opened.requestReleased(nanos);
            if (binding) {
              leaseClock.advanceTo(leaseClock.now() + 31 * kj::SECONDS);
              io.waitScope.poll();
              KJ_REQUIRE(!lease->isClosed() && !lease->wasAbandoned() && std::isinf(lease->remainingMs()),
                  "a child response cannot start a drain while its parent still streams");
            } else {
              KJ_REQUIRE(lease->remainingMs() <= 30000 && lease->wasAbandoned() == releaseFirst && !lease->isClosed(),
                  "local lease must advance while CONTROL consumption is paused");
            }
            }
          }
          if (offerSocket) {
            using Wire = rpc::NativeLeaseControl;
            struct Token final: Wire::SocketOwner::Server {};
            auto endpoint = std::make_shared<AdoptedEndpoint>(socketReceipt);
            KJ_REQUIRE(!opened.ordinary.expired());
            opened.ordinary.lock()->socket = endpoint;
            auto offer = child.lease.adoptWebSocketRequest();
            offer.setOwner(kj::heap<Token>());
            const bool accepted = offer.send().wait(io.waitScope).getAccepted();
            KJ_REQUIRE(accepted == (socketReceipt != SocketReceipt::REFUSE));
            lease->close();
            const auto by = timer.now() + 2 * kj::SECONDS;
            if (accepted) {
              while (!opened.ordinary.expired() && timer.now() < by)
                timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
              KJ_REQUIRE(opened.ordinary.expired() && child.cancels == 0 && endpoint->ended == 0,
                  "the socket kept the HTTP execution alive or lost the handoff race");
              if (socketReceipt == SocketReceipt::FINISH) {
                auto finish = child.lease.finishWebSocketRequest();
                finish.setEnd(Wire::SocketEnd::COMPLETED);
                finish.send().wait(io.waitScope);
              }
              child.lease = nullptr;
              while (!endpoint->ended && timer.now() < by) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
              KJ_REQUIRE(endpoint->ended == 1 && child.cancels == 0);
            } else {
              while (child.cancels == 0 && timer.now() < by) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
              KJ_REQUIRE(child.cancels == 1 && !endpoint->ended, "declining must retain HTTP cancellation");
            }
          }
          parentTicket.set_value(child.budgetTicket);
          observed.set_value((timer.now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
          release.get_future().get();
        }
        eventReleased.set_value();
        auto childMayRelease = releaseChild.get_future();
        while (childMayRelease.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready)
          timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
        // The child's budget/lease exports survive the caller's dispatcher.
        auto retained = std::weak_ptr<NativeExecutionTransport>(transport);
        transport.reset();
        runtimes.collectRetired();
        if (!retire && !durable) {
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
      try { eventReleased.set_exception(error); } catch (...) {}
      throw;
    }
  });
  auto unblock = kj::defer([&] {
    try { deliver.set_exception(std::make_exception_ptr(std::runtime_error("control test ended"))); } catch (...) {}
    try { release.set_value(); } catch (...) {}
    try { releaseChild.set_value(); } catch (...) {}
  });
  auto destination = std::make_shared<ExecutionDestination>("ordinary", 9, address.get_future().get(), parent);
  if (retire) destination->retire();
  auto start = reports.reserve(7, 80, 9); KJ_REQUIRE(start.has_value());
  const auto id = start->identity();
  auto client = ExecutionClientState::reserve(memory, id); KJ_REQUIRE(client != nullptr);
  const auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count();
  auto descriptor = "{\"workerId\":\"tenant/app\",\"versionId\":\"v1\",\"definitionHash\":\"hash\","
      "\"invocationId\":\"grant-test\",\"rootSelection\":{},\"rootPlan\":{\"versionFingerprint\":\"revision\"},"
      "\"lease\":{\"expiresAtMonotonicMs\":" + std::to_string(ms + 30000) + "}}";
  if (durable) descriptor.insert(1, "\"durableTestRoute\":{\"namespaceId\":\"ns\",\"objectId\":\"object\",\"dataEpoch\":1,\"shardEpoch\":1,\"openId\":1,\"definition\":\"hash\"},");
  ExecutionGrant grant("grant-test", 7, 80, "ordinary", 9, "hash", descriptor, false);
  grant.ordinaryCpuHeadroom = owner == 1; grant.destination = destination; grant.nodeIncarnation = epoch;
  grant.nativeStart = std::move(start); grant.clientState = client;
  grant.reportRequestLease = !binding;
  grant.budgetReturn = budgets.reserve("grant-test", 7, 80, 9); KJ_REQUIRE(grant.budgetReturn.has_value());
  KJ_REQUIRE(receiver->sender().publish(std::move(grant)) == ExecutionGrantHandoff::Published::ACCEPTED);
  deliver.set_value();
  (void)observed.get_future().get();
  auto report = reports.take(); KJ_REQUIRE(report.has_value() && report->id == id);
  bool terminal = report->terminal;
  if (terminal) KJ_REQUIRE(report->report.provesNeverSent() == retire,
      "only an unused grant can undo the object's dispatch expectation");
  if (retire) {
    KJ_REQUIRE(!report->report.submitted && report->report.refusal == PreExecutionRefusal::RETIRING);
  } else {
    KJ_REQUIRE(report->report.submitted && report->report.admitted && report->report.hasOutcomes);
    KJ_REQUIRE(report->report.outcomes.openCount == 1 &&
        report->report.outcomes.opens[0].outcome == NativeOpenAttempt::Outcome::PREPARED);
    const auto& attempt = report->report.outcomes.opens[0];
    KJ_REQUIRE(attempt.nodeOwner == owner && attempt.owner == 3 && attempt.ownerIncarnation == 4 && attempt.session == 5,
        "confirmed node transport and kernel execution owners must remain distinct in CONTROL reports");
    if (binding) {
      KJ_REQUIRE(!report->report.leaseEvents.responseEnded && !report->report.leaseEvents.requestReleased,
          "a completed or cancelled Binding must not end its parent's CONTROL lease");
    } else {
      KJ_REQUIRE(report->report.leaseEvents.responseEnded && report->report.leaseEvents.requestReleased &&
          report->report.leaseEvents.releaseBeforeResponse == releaseFirst);
    }
    KJ_REQUIRE(report->report.httpEvents.responseStarted && report->report.httpEvents.requestFinished &&
        report->report.httpEvents.finishBeforeResponse == releaseFirst && report->report.httpEvents.status == (http ? 200 : 204));
    KJ_REQUIRE(!budgets.take(), "HTTP response completion cannot return the retained child budget");
  }
  if (!retire) destination->retire();
  release.set_value();
  eventReleased.get_future().get();
  const auto eventEnd = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (!terminal && std::chrono::steady_clock::now() < eventEnd) {
    while (auto next = reports.take()) {
      KJ_REQUIRE(next->id == id); terminal |= next->terminal;
      if (next->terminal) KJ_REQUIRE(next->report.provesNeverSent() == retire,
          "only an unused grant can undo the object's dispatch expectation");
    }
    if (!terminal) std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  KJ_REQUIRE(terminal && reports.size() == 0,
      "the last event returns its report while the child still holds its request lease");
  if (!retire) {
    KJ_REQUIRE(!budgets.take(), "report completion cannot release the child's retained budget");
  }
  releaseChild.set_value(); worker.get();
  if (durable && !retire) {
    KJ_REQUIRE(!budgets.take(), "dropping the receiving transport cannot return a durable parent ticket");
    const auto ticket = parentTicket.get_future().get();
    KJ_REQUIRE(ticket != 0); parent->finish(ticket); parent->finish(ticket);
  }
  auto returned = budgets.take();
  KJ_REQUIRE(returned.has_value() && returned->invocation == "grant-test" && !budgets.take());
  client.reset();
  receiver.reset();
  KJ_REQUIRE(std::ranges::all_of(memory->snapshot(), [](uint64_t bytes) { return bytes == 0; }) && sockets->snapshot().owned(InvocationSocket::NATIVE) == 0,
      "owner teardown must return all grant, invocation and socket credits");
}
void durableSqlGrant(unsigned mode) {
  auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
  Errors errors; kj::TaskSet deletes(errors);
  auto memory = std::make_shared<NativeExecutionByteBudget>(64ull << 20);
  auto sockets = std::make_shared<InvocationSocketBudget>(64);
  NativeStartReports reports(memory); ExecutionBudgetReturns budgets(memory);
  auto parent = std::make_shared<DurableParentControl>();
  std::weak_ptr<NativeExecutionTransport> retained;
  {
    auto epoch = std::make_shared<ExecutionIncarnationPublication>(); epoch->publish("epoch");
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    auto destination = std::make_shared<ExecutionDestination>("ordinary", 9,
        "127.0.0.1:" + std::to_string(listener->getPort()), parent);
    NativeExecutionOwner owner(io.provider->getNetwork(), timer, deletes, 2, sockets, memory);
    auto transport = owner.get(destination, epoch).wait(io.waitScope);
    retained = transport;
    ChildState child; child.durable = true; child.holdOpen = true; child.failOpen = mode == 2;
    auto serving = serve(*listener, child, 2).eagerlyEvaluate(nullptr);
    {
      const std::string descriptor = R"({"invocationId":"grant-test","durableTestRoute":{"namespaceId":"ns","objectId":"object","dataEpoch":1,"shardEpoch":1,"openId":1,"definition":"hash"},"lease":{"expiresAtMonotonicMs":)" +
          std::to_string(monotonicTimeMs() + 30000) + "}}";
      ExecutionGrant grant("grant-test", 7, 80, "ordinary", 9, "hash", descriptor, true);
      grant.reportRequestLease = false; grant.destination = destination; grant.nodeIncarnation = epoch;
      grant.nativeStart = reports.reserve(7, 80, 9);
      grant.clientState = ExecutionClientState::reserve(memory, grant.nativeStart->identity());
      grant.budgetReturn = budgets.reserve("grant-test", 7, 80, 9);
      auto opened = transport->openGranted(std::move(grant), {}, std::make_shared<RequestLease>(timer));
      auto ready = kj::mv(opened.ready).eagerlyEvaluate(nullptr);
      auto until = timer.now() + 3 * kj::SECONDS;
      while (child.openGate.get() == nullptr && timer.now() < until) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(child.openGate.get() != nullptr && child.opens == 1 && child.budgetTicket != 0);
      if (mode == 0 || mode == 4) {
        opened.sqlClientDisconnected();
        while (child.cancels == 0 && timer.now() < until) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
        KJ_REQUIRE(child.cancels > 0 && !parent->takeSql(), "pre-ACK cancellation stays on the original session");
      }
      if (mode == 4) {
        // Drop every HTTP-owned observer before the receipt. The transport must
        // still consume that receipt and settle admission/SQL metadata once.
        ready = kj::READY_NOW;
        opened = OpenEvent{nullptr, kj::READY_NOW};
        KJ_REQUIRE(child.openGate->isWaiting());
      }
      if (mode == 5) {
        ready = kj::READY_NOW;
        opened = OpenEvent{nullptr, kj::READY_NOW};
        KJ_REQUIRE(child.openGate->isWaiting());
        owner.stop();
      } else {
      if (mode == 3) parent->returned(child.budgetTicket);
      child.openGate->fulfill();
      auto error = kj::runCatchingExceptions([&] {
        timer.timeoutAfter(3 * kj::SECONDS, kj::mv(ready)).wait(io.waitScope);
      });
      if (mode == 0 || mode == 2) { KJ_REQUIRE(error != kj::none); }
      else if (mode != 4) {
        KJ_REQUIRE(error == kj::none && child.cancels == 0);
        opened.sqlClientDisconnected();
      }
      if (mode == 4) {
        std::shared_ptr<const DurableParentControl::SqlFrame> canceled;
        while (!(canceled = parent->takeSql()) && timer.now() < until)
          timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
        KJ_REQUIRE(canceled != nullptr && canceled->ticket == child.budgetTicket && !parent->takeSql(),
            "a withdrawn caller still consumes its held SQL receipt exactly once");
      }
      if (mode < 2) {
        auto frame = parent->takeSql();
        KJ_REQUIRE(frame != nullptr && frame->ticket == child.budgetTicket && !parent->takeSql(),
            "ACK reaches prepaid cancellation exactly once on the parent channel");
        if (mode == 1) KJ_REQUIRE(child.cancels == 0, "post-ACK cancel uses only the parent channel");
      }
      if (mode != 3) { KJ_REQUIRE(!budgets.take(), "neither cancellation nor lost reply proves child budget release"); }
      else { KJ_REQUIRE(!parent->takeSql() && child.cancels == 0, "a parent return before ACK proves cancellation is unnecessary"); }
    }
    }
    destination->retire();
    transport.reset();
  }
  timer.timeoutAfter(3 * kj::SECONDS, deletes.onEmpty()).wait(io.waitScope);
  KJ_REQUIRE(retained.expired(), "owner shutdown must release a transport with an unacknowledged durable receipt");
  if (mode == 3) {
    auto returned = budgets.take(); KJ_REQUIRE(returned.has_value() && !budgets.take());
    parent->disconnect(); KJ_REQUIRE(!budgets.take());
  } else {
    KJ_REQUIRE(!budgets.take(), "owner teardown cannot refund an uncertain parent ticket");
    parent->disconnect();
    auto returned = budgets.take(); KJ_REQUIRE(returned.has_value() && !budgets.take());
  }
  while (auto report = reports.take()) {
    KJ_REQUIRE(!report->report.provesNeverSent(), "a lost SQL reply is not non-submission proof");
  }
  KJ_REQUIRE(reports.size() == 0 && memory->snapshot() == NativeExecutionByteBudget::Totals{} &&
      sockets->snapshot().owned(InvocationSocket::NATIVE) == 0);
}

// Exercise the real grant transport, including registration, the pre-entry
// fence and the single complete retry on a new session.
void durableResidentGrant() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto memory = std::make_shared<NativeExecutionByteBudget>(64ull << 20);
  auto sockets = std::make_shared<InvocationSocketBudget>(64);
  auto parent = std::make_shared<DurableParentControl>();
  auto epoch = std::make_shared<ExecutionIncarnationPublication>();
  epoch->publish("epoch");
  auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
  auto destination = std::make_shared<ExecutionDestination>("ordinary", 9,
      "127.0.0.1:" + std::to_string(listener->getPort()), parent);
  Errors errors;
  kj::TaskSet deletes(errors);
  NativeExecutionOwner owner(io.provider->getNetwork(), timer, deletes, 2, sockets, memory);
  auto transport = owner.get(destination, epoch).wait(io.waitScope);
  NativeStartReports reports(memory);
  ExecutionBudgetReturns budgets(memory);
  using Received = std::vector<std::pair<uint64_t, std::string>>;
  Received received;
  ChildState first, second;
  first.durable = second.durable = first.sameSession = second.sameSession = true;
  first.received = second.received = &received;
  second.session = 6;
  auto serving = serve(*listener, first, 2).eagerlyEvaluate(nullptr);
  const auto expiry = monotonicTimeMs() + 15000;
  const std::string prefix = R"({"invocationId":"grant-test","lease":{"expiresAtMonotonicMs":)" +
      std::to_string(expiry) + R"(},"rootSelection":{},"rootPlan":{"versionFingerprint":"hash"})";
  const std::string marker = R"(,"hasNodeSockets":true,"durableTestRoute":)";
  const std::string route = R"({"namespaceId":"ns","objectId":"obj","queuedBytes":")";
  const std::string end = R"(","definition":"hash"}})";
  const auto count = std::to_string(prefix.size() + 1);
  const auto definition = std::make_shared<const std::string>(
      R"(,"variables":[{"name":"TEST","type":"text","value":")" + std::string(4096, 'x') + R"("}])");
  const auto small = prefix + marker + route + count + end;
  const auto full = prefix + *definition + marker + route + std::to_string(prefix.size() + 1 + definition->size()) + end;
  uint64_t sequence = 0;
  auto open = [&] {
    ++sequence;
    auto start = reports.reserve(sequence, sequence, 9);
    KJ_REQUIRE(start.has_value());
    ExecutionGrant grant("grant-test", sequence, sequence, "ordinary", 9, "hash", small, false);
    const auto begin = prefix.size() + marker.size();
    const auto queued = begin + route.size();
    grant.load = DurableOpen{"ns\nobj\n1\n1\n1\nhash", begin, expiry, false, false,
        {definition, {}, prefix.size(), queued, queued + count.size()}};
    grant.destination = destination;
    grant.nodeIncarnation = epoch;
    grant.clientState = ExecutionClientState::reserve(memory, start->identity());
    grant.nativeStart = std::move(start);
    grant.budgetReturn = budgets.reserve("grant-test", sequence, sequence, 9);
    KJ_REQUIRE(grant.budgetReturn.has_value());
    auto call = transport->openGranted(std::move(grant), {}, std::make_shared<RequestLease>(timer));
    timer.timeoutAfter(3 * kj::SECONDS, kj::mv(call.ready)).wait(io.waitScope);
  };
  open();  // An old peer confirms nothing.
  parent->finish(first.budgetTicket);
  first.resident = 81;
  open();
  parent->finish(first.budgetTicket);
  open();
  parent->finish(first.budgetTicket);
  first.fence = true;
  auto replacement = serve(*listener, second, 2).eagerlyEvaluate(nullptr);
  open();
  parent->finish(second.budgetTicket);
  const Received expected{{0, full}, {0, full}, {81, small}, {81, small}, {0, full}};
  KJ_REQUIRE(received == expected && first.registrations == 1 && second.registrations == 1,
      "only an exact prepared receipt permits abbreviation, never a reselected attempt");
}

void durableRegistrationDeadline() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto memory = std::make_shared<NativeExecutionByteBudget>(64ull << 20);
  auto sockets = std::make_shared<InvocationSocketBudget>(64);
  auto parent = std::make_shared<DurableParentControl>();
  auto epoch = std::make_shared<ExecutionIncarnationPublication>();
  epoch->publish("epoch");
  auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
  auto destination = std::make_shared<ExecutionDestination>("ordinary", 9,
      "127.0.0.1:" + std::to_string(listener->getPort()), parent);
  Errors errors;
  kj::TaskSet deletes(errors);
  NativeExecutionOwner owner(io.provider->getNetwork(), timer, deletes, 2, sockets, memory);
  auto transport = owner.get(destination, epoch).wait(io.waitScope);
  NativeStartReports reports(memory);
  ExecutionBudgetReturns budgets(memory);
  auto open = [&](uint64_t sequence, double deadline) {
    auto start = reports.reserve(sequence, sequence, 9);
    KJ_REQUIRE(start.has_value());
    const auto id = start->identity();
    const auto descriptor = R"({"invocationId":"grant-test","durableTestRoute":{"namespaceId":"ns","objectId":"object","dataEpoch":1,"shardEpoch":1,"openId":1,"definition":"hash"},"lease":{"expiresAtMonotonicMs":)" +
        std::to_string(deadline) + "}}";
    ExecutionGrant grant("grant-test", sequence, sequence, "ordinary", 9, "hash", descriptor, false);
    grant.destination = destination;
    grant.nodeIncarnation = epoch;
    grant.nativeStart = std::move(start);
    grant.clientState = ExecutionClientState::reserve(memory, id);
    grant.budgetReturn = budgets.reserve("grant-test", sequence, sequence, 9);
    KJ_REQUIRE(grant.budgetReturn.has_value());
    return transport->openGranted(std::move(grant), {}, std::make_shared<RequestLease>(timer));
  };
  auto bytes = [&](NativeExecutionBytes resource) { return memory->snapshot()[static_cast<size_t>(resource)]; };

  ChildState held, fresh;
  held.durable = true;
  held.holdRegistration = true;
  fresh.durable = true;
  auto firstSocket = serve(*listener, held, 2).eagerlyEvaluate(nullptr);
  auto shortCall = open(7, monotonicTimeMs() + 2000);
  const auto joinBy = timer.now() + kj::SECONDS;
  while (held.registrationGate.get() == nullptr && timer.now() < joinBy)
    timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(held.registrationGate.get() != nullptr);
  const auto waiting = bytes(NativeExecutionBytes::WAITER);
  const auto registration = bytes(NativeExecutionBytes::REGISTRATION);
  auto secondSocket = serve(*listener, fresh, 2).eagerlyEvaluate(nullptr);
  auto longCall = open(8, monotonicTimeMs() + 10000);
  while (bytes(NativeExecutionBytes::WAITER) == waiting && timer.now() < joinBy)
    timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(bytes(NativeExecutionBytes::WAITER) > waiting &&
      bytes(NativeExecutionBytes::REGISTRATION) == registration && fresh.registrations == 0,
      "the longer call first joins the pending registration");

  KJ_REQUIRE(timer.timeoutAfter(3 * kj::SECONDS, kj::mv(shortCall.preExecutionRefusal)).wait(io.waitScope) ==
      PreExecutionRefusal::LEASE_EXPIRED);
  timer.timeoutAfter(3 * kj::SECONDS, kj::mv(longCall.ready)).wait(io.waitScope);
  KJ_REQUIRE(held.opens == 0 && fresh.registrations == 1 && fresh.opens == 1,
      "only the live caller submits after the expired preface is replaced");
  KJ_REQUIRE(bytes(NativeExecutionBytes::WAITER) == 0 && bytes(NativeExecutionBytes::REGISTRATION) == 0);
}

void bindingDrainDuringOpen() {
  auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
  Errors errors; kj::TaskSet deletes(errors);
  auto memory = std::make_shared<NativeExecutionByteBudget>(64ull << 20);
  auto sockets = std::make_shared<InvocationSocketBudget>(64);
  NativeStartReports reports(memory); ExecutionBudgetReturns budgets(memory);
  {
    auto epoch = std::make_shared<ExecutionIncarnationPublication>(); epoch->publish("epoch");
    auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    auto destination = std::make_shared<ExecutionDestination>("ordinary", 9,
        "127.0.0.1:" + std::to_string(listener->getPort()));
    auto transport = std::make_shared<NativeExecutionTransport>();
    transport->destination = destination; transport->executionIncarnation = epoch;
    transport->nodeOwner = 1; transport->nativeSockets = sockets; transport->sharedMemory = memory;
    transport->timer = &timer; transport->deferredDeletes = &deletes;
    transport->address = io.provider->getNetwork().parseAddress(destination->address.c_str()).wait(io.waitScope);
    ChildState child; child.holdRegistration = true;
    auto serving = serve(*listener, child, 1).eagerlyEvaluate(nullptr);
    const auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count();
    const auto descriptor = "{\"workerId\":\"tenant/app\",\"versionId\":\"v1\",\"definitionHash\":\"hash\","
        "\"invocationId\":\"grant-test\",\"rootSelection\":{},\"rootPlan\":{\"versionFingerprint\":\"revision\"},"
        "\"lease\":{\"expiresAtMonotonicMs\":" + std::to_string(ms + 30000) + "}}";
    {
      ExecutionGrant grant("grant-test", 7, 80, "ordinary", 9, "hash", descriptor, false);
      grant.reportRequestLease = false; grant.ordinaryCpuHeadroom = true;
      grant.destination = destination; grant.nodeIncarnation = epoch;
      grant.nativeStart = reports.reserve(7, 80, 9);
      grant.clientState = ExecutionClientState::reserve(memory, grant.nativeStart->identity());
      grant.budgetReturn = budgets.reserve("grant-test", 7, 80, 9);
      auto opened = transport->openGranted(std::move(grant), {}, std::make_shared<RequestLease>(timer));
      auto ready = kj::mv(opened.ready).eagerlyEvaluate(nullptr);
      const auto end = timer.now() + 3 * kj::SECONDS;
      while (child.registrationGate.get() == nullptr && timer.now() < end)
        timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(child.registrationGate.get() != nullptr && child.registrations == 1 && child.opens == 0,
          "hold an actual Binding registration before its reply");
      destination->retire();
      child.registrationGate->fulfill();
      auto error = kj::runCatchingExceptions([&] {
        timer.timeoutAfter(3 * kj::SECONDS, kj::mv(ready)).wait(io.waitScope);
      });
      KJ_REQUIRE(error != kj::none && child.opens == 0,
          "drain during Binding open must not submit the handler");
    }
    child.budget = nullptr; child.lease = nullptr;
    transport.reset();
  }
  timer.timeoutAfter(3 * kj::SECONDS, deletes.onEmpty()).wait(io.waitScope);
  auto report = reports.take();
  KJ_REQUIRE(report.has_value() && report->terminal && !report->report.submitted && !report->report.admitted &&
      !report->report.leaseEvents.requestReleased && !report->report.leaseEvents.responseEnded);
  KJ_REQUIRE(!reports.take());
  auto budget = budgets.take(); KJ_REQUIRE(budget.has_value() && !budgets.take());
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{} &&
      sockets->snapshot().owned(InvocationSocket::NATIVE) == 0,
      "a drained Binding open returns every reservation exactly once");
}

// Mirror loadProbe: CONTROL, no budget token or lease. A different named
// entry point on the same version can reuse the same probe session. Once
// ordinary work uses it, a later check cannot make it evictable again.
void controlProbeReuse() {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  class TransportTimer final: public kj::Timer {
  public:
    explicit TransportTimer(kj::Timer& timer): timer(timer) {}
    kj::TimePoint now() const override { return timer.now(); }
    kj::Promise<void> atTime(kj::TimePoint at) override { ++deadlines; return timer.atTime(at); }
    kj::Promise<void> afterDelay(kj::Duration delay) override { return timer.afterDelay(delay); }
    unsigned deadlines = 0;
  private:
    kj::Timer& timer;
  } clock(timer);
  Errors errors; kj::TaskSet deletes(errors), children(errors);
  auto epoch = std::make_shared<ExecutionIncarnationPublication>(); epoch->publish("epoch");
  auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
  auto destination = std::make_shared<ExecutionDestination>("ordinary", 9,
      "127.0.0.1:" + std::to_string(listener->getPort()));
  ChildState child; child.controlLocal = true; child.sameSession = true;
  auto transport = std::make_shared<NativeExecutionTransport>();
  transport->destination = destination; transport->executionIncarnation = epoch;
  transport->nativeSockets = std::make_shared<InvocationSocketBudget>(64);
  transport->sharedMemory = std::make_shared<NativeExecutionByteBudget>(64ull << 20);
  transport->timer = &clock; transport->deferredDeletes = &deletes;
  transport->address = io.provider->getNetwork().parseAddress(destination->address.c_str()).wait(io.waitScope);
  transport->idleSessions = std::make_shared<NativeSessionIdleBudget>(1);
  children.add(serve(*listener, child, 0));
  for (unsigned i = 0; i < 4; ++i) {
    auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count();
    auto descriptor = std::string(i == 2 ? "{" : "{\"trial\":true,\"loadCheck\":true,") +
        "\"workerId\":\"tenant/app\",\"versionId\":\"v1\",\"definitionHash\":\"hash\","
        "\"invocationId\":\"grant-test\",\"rootSelection\":{},\"rootPlan\":{\"versionFingerprint\":\"revision\"},"
        "\"entrypoint\":\"" + (i == 1 ? "named" : "default") + "\","
        "\"lease\":{\"expiresAtMonotonicMs\":" + std::to_string(ms + 30000) + "}}";
    if (i == 2) {
      // A cached route never authorizes a withdrawn caller to submit.
      auto closed = std::make_shared<RequestLease>(timer);
      closed->close();
      auto op = std::make_shared<NativeExecutionState>("grant-test", 9,
          std::make_shared<NativeInvocationOutcomes>(), false, std::make_shared<NativeExecutionLifetime>(),
          [] { KJ_FAIL_REQUIRE("closed call was admitted"); });
      auto refused = PreExecutionRefusal::NONE;
      auto rejected = transport->open(descriptor, {}, kj::none, [] { KJ_FAIL_REQUIRE("closed call submitted"); },
          [&](PreExecutionRefusal reason, kj::StringPtr) { refused = reason; }, false, closed, std::move(op), {});
      const auto error = kj::runCatchingExceptions([&] {
        timer.timeoutAfter(3 * kj::SECONDS, kj::mv(rejected.ready)).wait(io.waitScope);
      });
      KJ_REQUIRE(error != kj::none && refused == PreExecutionRefusal::LEASE_EXPIRED && child.opens == i);
    }
    const auto before = clock.deadlines;
    bool submitted = false, admitted = false;
    {
      auto op = std::make_shared<NativeExecutionState>("grant-test", 9,
          std::make_shared<NativeInvocationOutcomes>(), false, std::make_shared<NativeExecutionLifetime>(),
          [&] { admitted = true; });
      auto opened = transport->open(std::move(descriptor), {}, kj::none, [&] { submitted = true; },
          [](PreExecutionRefusal, kj::StringPtr) { KJ_FAIL_REQUIRE("unexpected refusal"); },
          false, {}, std::move(op), {});
      timer.timeoutAfter(3 * kj::SECONDS, kj::mv(opened.ready)).wait(io.waitScope);
      timer.timeoutAfter(3 * kj::SECONDS, opened.dispatcher.getHttpServiceRequest().send().ignoreResult())
          .wait(io.waitScope);
      KJ_REQUIRE(admitted && submitted && !transport->idleSessions->used());
      // Registration has no wait on a hit. The actual Open receipt still has its deadline.
      if (i == 0) { KJ_REQUIRE(clock.deadlines > before + 1); }
      else { KJ_REQUIRE(clock.deadlines == before + 1); }
    }
    auto end = timer.now() + 3 * kj::SECONDS;
    while (i < 2 && !transport->idleSessions->used() && timer.now() < end)
      timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(transport->idleSessions->used() == (i < 2 ? 1u : 0u));
  }
  KJ_REQUIRE(child.registrations == 1 && child.opens == 4 && child.calls == 4);
  transport.reset();
  timer.timeoutAfter(3 * kj::SECONDS, deletes.onEmpty()).wait(io.waitScope);
}

enum class RegistrationUse { INGRESS, LOAD_ONLY, ALSO_APPLICATION };
void evictedRegistration(bool refuseFresh, RegistrationUse usage = RegistrationUse::INGRESS) {
  const bool ingress = usage == RegistrationUse::INGRESS;
  const bool shared = usage == RegistrationUse::ALSO_APPLICATION;
  const unsigned owner = ingress ? 1 : 0;
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  Errors errors; kj::TaskSet deletes(errors), children(errors);
  auto memory = std::make_shared<NativeExecutionByteBudget>(64ull << 20);
  auto sockets = std::make_shared<InvocationSocketBudget>(64);
  auto epoch = std::make_shared<ExecutionIncarnationPublication>(); epoch->publish("epoch");
  auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
  auto destination = std::make_shared<ExecutionDestination>("ordinary", 9,
      "127.0.0.1:" + std::to_string(listener->getPort()));
  NativeStartReports reports(memory); ExecutionBudgetReturns budgets(memory);
  ChildState child; child.staleReuse = !shared; child.sameSession = shared; child.refuseFreshRegistration = refuseFresh;

  auto transport = std::make_shared<NativeExecutionTransport>();
  transport->destination = destination; transport->executionIncarnation = epoch;
  transport->nodeOwner = owner; transport->nativeSockets = sockets; transport->sharedMemory = memory;
  transport->timer = &timer; transport->deferredDeletes = &deletes;
  transport->address = io.provider->getNetwork().parseAddress(destination->address.c_str()).wait(io.waitScope);
  transport->idleSessions = std::make_shared<NativeSessionIdleBudget>(0);
  for (unsigned i = 0; i < 2; ++i) {
    if (!shared || i == 0) children.add(serve(*listener, child, owner));
    auto start = reports.reserve(7 + i, 80 + i, 9); KJ_REQUIRE(start.has_value());
    const auto id = start->identity();
    auto client = ExecutionClientState::reserve(memory, start->identity());
    const auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count();
    const bool probe = !ingress && (!shared || i == 0);
    const auto descriptor = std::string(probe ? "{\"loadCheck\":true,\"trial\":true," : "{") +
        "\"workerId\":\"tenant/app\",\"versionId\":\"v1\",\"definitionHash\":\"hash\","
        "\"invocationId\":\"grant-test\",\"rootSelection\":{},\"rootPlan\":{\"versionFingerprint\":\"revision\"},"
        "\"lease\":{\"expiresAtMonotonicMs\":" + std::to_string(ms + 30000) + "}}";
    {
      ExecutionGrant grant("grant-test", 7 + i, 80 + i, "ordinary", 9, "hash", descriptor, false);
      grant.ordinaryCpuHeadroom = ingress; grant.destination = destination; grant.nodeIncarnation = epoch;
      grant.nativeStart = std::move(start); grant.clientState = client;
      grant.budgetReturn = budgets.reserve("grant-test", 7 + i, 80 + i, 9);
      auto opened = transport->openGranted(std::move(grant), {}, std::make_shared<RequestLease>(timer));
      bool unavailable = false;
      try { timer.timeoutAfter(3 * kj::SECONDS, kj::mv(opened.ready)).wait(io.waitScope); }
      catch (const kj::Exception& error) {
        KJ_REQUIRE(refuseFresh && i == 1 && rpcFailureCode(error) == "PROCESS_UNAVAILABLE",
            "the registration refusal must remain a safe caller-visible failure", error);
        unavailable = true;
      }
      KJ_REQUIRE(unavailable == (refuseFresh && i == 1));
      if (unavailable) {
        auto report = reports.take();
        KJ_REQUIRE(report.has_value() && report->id == id && !report->report.submitted &&
            !report->report.admitted && report->report.refusal == PreExecutionRefusal::UNAVAILABLE);
        KJ_REQUIRE(report->report.hasOutcomes && report->report.outcomes.openCount == 1 &&
            report->report.outcomes.opens[0].outcome == NativeOpenAttempt::Outcome::NOT_SENT &&
            report->report.outcomes.opens[0].refusal == rpc::NativeExecutionRefusal::UNAVAILABLE,
            "a refused fresh registration must not become an uncertain native open");
      }
    }
    // The first peer still owns both capabilities even after the local
    // reply is dropped. An ordinary Open can reuse and promote this session.
    if (shared && i == 0) {
      timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(transport->awaitingSharedDrain());
      continue;
    }
    child.budget = nullptr; child.lease = nullptr;
    if (shared) {
      auto end = timer.now() + 3 * kj::SECONDS;
      unsigned returned = 0;
      while (returned < 2 && timer.now() < end) {
        timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
        while (budgets.take()) ++returned;
      }
      KJ_REQUIRE(returned == 2 && transport->awaitingSharedDrain(),
          "the application must retain its normal cache after both budget capabilities return");
      continue;
    }
    auto end = timer.now() + 3 * kj::SECONDS;
    while (transport->awaitingSharedDrain() && timer.now() < end)
      timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(!transport->awaitingSharedDrain(), "idle session must actually be evicted");
    while (reports.take()) {} while (budgets.take()) {}
  }
  KJ_REQUIRE(child.registrations == (shared ? 1u : 3u) && child.opens == (refuseFresh ? 1 : 2),
      "a stale reuse answer permits exactly one fresh retry and no open for a refused registration");
  transport.reset();
  timer.timeoutAfter(3 * kj::SECONDS, deletes.onEmpty()).wait(io.waitScope);
}

void socketOutput(kj::WaitScope& wait) {
  auto memory = std::make_shared<NativeExecutionByteBudget>(1024);
  const auto idle = memory->snapshot();
  capnp::MallocMessageBuilder arena;
  auto command = arena.initRoot<rpc::ThreadedSocketFrame>();
  auto channel = kj::newWebSocketPipe();
  auto previous = kj::newWebSocketPipe();
  auto slot = std::make_shared<ManagedSocketWriteSlot>();
  auto endpoint = std::make_shared<ManagedSocketWriteOwner::Endpoint>();
  endpoint->socket = kj::mv(channel.ends[0]);
  rpc::ManagedSocketOutput::Client owner(kj::heap<ManagedSocketWriteOwner>(slot, endpoint));
  WebSocketWriter writer;
  writer.setOutput(kj::heap<ManagedSocketOutput>(slot, kj::cp(owner)));
  auto oldRead = previous.ends[1]->receive();
  for (bool text: {true, false}) {
    auto payload = kj::heapArray<kj::byte>(300);
    for (size_t i = 0; i < payload.size(); ++i) payload[i] = i % 119;
    if (text) command.setText(kj::str(payload.asChars()));
    else command.setBinary(payload);
    auto output = copyManagedSocketOutput(command.asReader(), memory);
    auto pending = writer.send(*previous.ends[0], kj::mv(KJ_ASSERT_NONNULL(output)));
    KJ_REQUIRE(!pending.poll(wait));
    KJ_REQUIRE(memory->snapshot() != idle && copyManagedSocketOutput(command.asReader(), memory) == kj::none,
        "a pending managed write must hold node credit until the client reads");
    auto close = command.initClose();
    close.setCode(1001);
    close.setReason("leaving");
    auto terminal = copyManagedSocketOutput(command.asReader(), memory);
    KJ_REQUIRE(KJ_ASSERT_NONNULL(terminal).get<kj::WebSocket::Close>().code == 1001);
    auto received = channel.ends[1]->receive().wait(wait);
    if (text) {
      KJ_REQUIRE(received.get<kj::String>().asBytes() == payload.asPtr());
    } else {
      KJ_REQUIRE(received.get<kj::Array<kj::byte>>().asPtr() == payload.asPtr());
    }
    pending.wait(wait);
    KJ_REQUIRE(memory->snapshot() == idle, "managed write retained credit after completion");
  }

  // Canceling the RPC drops a waiter, not the writer's ordered queue.
  command.setText("queued");
  {
    auto output = copyManagedSocketOutput(command.asReader(), memory);
    auto pending = writer.send(*previous.ends[0], kj::mv(KJ_ASSERT_NONNULL(output)));
    KJ_REQUIRE(!pending.poll(wait));
  }
  KJ_REQUIRE(memory->snapshot() != idle, "canceling a waiter released a queued frame");
  auto closed = writer.close(*previous.ends[0], 1000, "done");
  KJ_REQUIRE(channel.ends[1]->receive().wait(wait).get<kj::String>() == "queued");
  KJ_REQUIRE(channel.ends[1]->receive().wait(wait).get<kj::WebSocket::Close>().code == 1000);
  closed.wait(wait);
  KJ_REQUIRE(memory->snapshot() == idle);
  KJ_REQUIRE(!oldRead.poll(wait), "managed output bypassed the accepting owner");

  // A duplicate command cannot claim the next write, even when the same
  // invocation still has a live socket.
  auto old = slot->put(kj::str("discarded"));
  slot->discard(old);
  auto current = slot->put(kj::str("retained"));
  auto stale = owner.writeRequest();
  stale.setTicket(old);
  auto rejected = stale.send();
  KJ_REQUIRE(rejected.poll(wait), "stale ticket must fail without waiting for a socket write");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { rejected.wait(wait); }) != kj::none);
  KJ_REQUIRE(slot->take(current).get<kj::String>() == "retained");

  // Detachment cancels an in-flight write and releases its memory. A late
  // command cannot redirect itself to the socket installed by handoff.
  auto blocked = kj::newWebSocketPipe();
  auto target = std::make_shared<ManagedSocketWriteOwner::Endpoint>();
  target->socket = kj::mv(blocked.ends[0]);
  rpc::ManagedSocketOutput::Client remote(kj::heap<ManagedSocketWriteOwner>(slot, target));
  ManagedSocketOutput pendingOutput(slot, kj::cp(remote));
  auto bytes = kj::heapArray<kj::byte>(300);
  command.setBinary(bytes);
  auto frame = copyManagedSocketOutput(command.asReader(), memory);
  auto pending = pendingOutput.write(kj::mv(KJ_ASSERT_NONNULL(frame)));
  KJ_REQUIRE(!pending.poll(wait) && memory->snapshot() != idle);
  target->detach();
  KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(wait); }) != kj::none);
  KJ_REQUIRE(memory->snapshot() == idle, "detached managed write retained credit");
  target.reset();
  auto late = pendingOutput.write(kj::str("late"));
  KJ_REQUIRE(kj::runCatchingExceptions([&] { late.wait(wait); }) != kj::none);

  WebSocketWriter adopted;
  adopted.setOutput(kj::heap<ManagedSocketOutput>(slot, kj::mv(remote)));
  adopted.clearOutput();
  auto sent = adopted.send(*previous.ends[0], kj::str("new leg"));
  KJ_REQUIRE(oldRead.wait(wait).get<kj::String>() == "new leg");
  sent.wait(wait);
}

void socketInput() {
  auto io = kj::setupAsyncIo();
  socketOutput(io.waitScope);
  using Action = ManagedSocketInput::Action;
  ParkedWebSocket::Owner authority{2, 3};
  ParkedWebSocket::Home home{"upgrade", 4};
  ParkedWebSocket socket(authority, home);
  auto* live = &socket;
  unsigned progressed = 0, sentReplies = 0;
  uint64_t now = 17;
  auto makePolicy = [&] {
    return kj::heap<ManagedSocketInputPolicy>(authority, [&] { return live; },
        [&] { return now; }, [&](bool written) {
          ++progressed;
          if (written) ++sentReplies;
        });
  };
  capnp::TwoPartyServer control(makePolicy());
  auto pipe = io.provider->newTwoWayPipe();
  control.accept(kj::mv(pipe.ends[0]));
  capnp::TwoPartyClient connection(*pipe.ends[1]);
  ManagedSocketInput input(connection.bootstrap().castAs<rpc::ManagedSocketInput>());
  const std::string zero("a\0b", 3);
  kj::WebSocket::Message text = kj::str(kj::arrayPtr(zero.data(), zero.size()));
  KJ_REQUIRE(socket.configure(authority, home, std::pair{zero, std::string("first")}));
  auto first = input.select(text).wait(io.waitScope);
  KJ_REQUIRE(first.action == Action::ANSWER && first.position == 1 && first.answer == "first",
      "a rule refresh must not consume a position");
  KJ_REQUIRE(!socket.handoffPosition(authority, home.generation));
  KJ_REQUIRE(input.select(text).wait(io.waitScope).action == Action::BUSY);
  KJ_REQUIRE(!input.answered(2).wait(io.waitScope) && progressed == 0);
  KJ_REQUIRE(input.answered(1).wait(io.waitScope) && progressed == 1);
  KJ_REQUIRE(!input.answered(1).wait(io.waitScope) && socket.autoResponseTime() == 17);
  KJ_REQUIRE(socket.configure(authority, home, std::pair{std::string("a"), std::string("replacement")}));
  auto next = input.select(text).wait(io.waitScope);
  KJ_REQUIRE(next.action == Action::FORWARD && next.position == 2, "a stale match cannot answer");
  KJ_REQUIRE(socket.beginDelivery(authority, 2) && socket.complete(authority, 2));
  KJ_REQUIRE(socket.configure(authority, home, std::pair{zero, zero}));
  KJ_REQUIRE(socket.park(authority, home, 2, {}));
  auto client = kj::newWebSocketPipe();
  WebSocketWriter writer;
  DurableSocketFrameBudget budget(6);
  auto writing = input.process(kj::str(kj::arrayPtr(zero.data(), zero.size())), writer,
      *client.ends[0], budget).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!writing.poll(io.waitScope) && progressed == 1 && budget.usedBytes() == 0,
      "a queued reply must not advance the automatic response watermark");
  KJ_REQUIRE(input.select(text).wait(io.waitScope).action == Action::BUSY && progressed == 1);
  auto response = client.ends[1]->receive().wait(io.waitScope);
  auto& answer = response.get<kj::String>();
  KJ_REQUIRE(answer.size() == zero.size() && memcmp(answer.begin(), zero.data(), zero.size()) == 0);
  auto reply = writing.wait(io.waitScope);
  KJ_REQUIRE(reply.action == Action::ANSWER && !reply.delivery && reply.position == 3 && progressed == 2,
      "an automatic reply must settle after the write");
  auto bytes = kj::heapArray<kj::byte>(3);
  memcpy(bytes.begin(), zero.data(), 3);
  {
    auto wake = input.process(kj::mv(bytes), writer, *client.ends[0], budget).wait(io.waitScope);
    KJ_REQUIRE(wake.action == Action::WAKE && wake.position == 4 && wake.delivery.has_value());
    auto& frame = *wake.delivery;
    KJ_REQUIRE(!frame.refusal && frame.upload->metadata().kind == ManagedWebSocketFrame::Kind::BINARY &&
        budget.usedBytes() == 6, "the decoder must retain both copies until upload release");
    auto rejected = prepareSocketUpload(budget, kj::str("x"), false, false);
    KJ_REQUIRE(rejected.refusal.has_value() && rejected.upload->metadata().closeCode == 1013 &&
        !rejected.upload->metadata().wasClean && budget.refusals() == 1);
  }
  KJ_REQUIRE(budget.usedBytes() == 0);
  auto badClose = prepareSocketUpload(budget, kj::WebSocket::Close{1000, kj::str(std::string(124, 'x').c_str())},
      false, false);
  KJ_REQUIRE(badClose.refusal.has_value() && badClose.upload->metadata().closeCode == 1002 &&
      !badClose.upload->metadata().wasClean);
  auto error = prepareSocketUpload(budget, kj::WebSocket::Close{1006, kj::str("lost")}, true, true);
  KJ_REQUIRE(error.upload->metadata().kind == ManagedWebSocketFrame::Kind::ERROR && error.upload->body().size() == 0);
  KJ_REQUIRE(socket.beginDelivery(authority, 4) && socket.complete(authority, 4));
  socket.adopt(authority, home);
  KJ_REQUIRE(socket.configure(authority, home, std::nullopt));
  auto cleared = input.select(text).wait(io.waitScope);
  KJ_REQUIRE(cleared.action == Action::FORWARD && cleared.position == 5);
  KJ_REQUIRE(socket.beginDelivery(authority, 5) && socket.complete(authority, 5));
  KJ_REQUIRE(socket.configure(authority, home, std::pair{std::string(), std::string()}));
  kj::WebSocket::Message empty = kj::str("");
  now = 23;
  {
    auto closing = kj::newWebSocketPipe();
    WebSocketWriter closed;
    auto sent = closed.close(*closing.ends[0], 1000, "done").eagerlyEvaluate(nullptr);
    auto canceled = input.process(kj::str(""), closed, *closing.ends[0], budget).wait(io.waitScope);
    KJ_REQUIRE(canceled.position == 6 && progressed == 3 && sentReplies == 2);
    KJ_REQUIRE(socket.autoResponseTime() == 17 && socket.handoffPosition(authority, 4) == 6,
        "a canceled answer must release its position without recording a successful write");
    KJ_REQUIRE(closing.ends[1]->receive().wait(io.waitScope).is<kj::WebSocket::Close>());
    sent.wait(io.waitScope);
  }
  {
    ManagedSocketInput local(makePolicy());
    ManagedWebSocketReader reader;
    auto link = kj::newWebSocketPipe();
    WebSocketWriter replyWriter;
    auto pending = local.process(kj::str(""), replyWriter, *link.ends[0], budget,
        false, false, std::nullopt, &reader).eagerlyEvaluate(nullptr);
    KJ_REQUIRE(!pending.poll(io.waitScope) && !socket.handoffPosition(authority, 4));
    reader.stop();
    link.ends[1]->abort();
    auto canceled = pending.wait(io.waitScope);
    KJ_REQUIRE(canceled.position == 7 && progressed == 4 && sentReplies == 2 &&
        socket.autoResponseTime() == 17 && !input.answered(7).wait(io.waitScope));
    auto terminal = local.process(kj::WebSocket::Close{1006, kj::str("lost")}, replyWriter,
        *link.ends[0], budget, true, false, std::nullopt, &reader).wait(io.waitScope);
    KJ_REQUIRE(terminal.action == Action::FORWARD && terminal.position == 8 &&
        terminal.delivery->upload->metadata().closeCode == 1006 && !terminal.delivery->upload->metadata().wasClean,
        "a detached writer must still admit the terminal disconnect");
    KJ_REQUIRE(socket.beginDelivery(authority, 8) && socket.complete(authority, 8));
  }
  auto blank = input.select(empty).wait(io.waitScope);
  KJ_REQUIRE(blank.action == Action::ANSWER && blank.position == 9 && blank.answer.empty());
  socket.fence(authority);
  KJ_REQUIRE(!input.answered(9).wait(io.waitScope) && progressed == 4);
  KJ_REQUIRE(input.select(text).wait(io.waitScope).action == Action::REFUSE);
  live = nullptr;
  KJ_REQUIRE(input.select(text).wait(io.waitScope).action == Action::REFUSE);
}

// Use the real private gateway, reverse opener, native session and HTTP bridge.
// Binding exhausts metadata after open. Socket delivery refuses one frame
// before opening, then sends a binary message to the chosen durable child.
void forwardNativeHttp(bool socketEvent, bool cancelUpload = false) {
  auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
  auto memory = std::make_shared<NativeExecutionByteBudget>(64ull << 20);
  auto sockets = std::make_shared<InvocationSocketBudget>(64);
  NativeStartReports reports(memory); ExecutionBudgetReturns budgets(memory);
  Errors errors; kj::TaskSet background(errors);
  capnp::ByteStreamFactory bytes; kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headers = builder.build();
  auto listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
  ChildState child; child.factory = &factory; child.headers = headers.get();
  auto parent = socketEvent ? std::make_shared<DurableParentControl>() : nullptr;
  child.durable = socketEvent;
  auto serving = serve(*listener, child, 1).eagerlyEvaluate(nullptr);
  auto destination = std::make_shared<ExecutionDestination>("ordinary", 9,
      "127.0.0.1:" + std::to_string(listener->getPort()), parent);
  auto epoch = std::make_shared<ExecutionIncarnationPublication>(); epoch->publish("epoch");
  auto frames = std::make_shared<DurableSocketFrameBudget>(8);
  NativeExecutionOwner native(io.provider->getNetwork(), timer, background, 1, sockets, memory, 2, frames);
  auto produce = [&] {
    auto start = reports.reserve(7, 80, 9); KJ_REQUIRE(start.has_value());
    auto client = ExecutionClientState::reserve(memory, start->identity()); KJ_REQUIRE(client != nullptr);
    auto descriptor = "{\"invocationId\":\"grant-test\",\"rootSelection\":{},"
        "\"rootPlan\":{\"versionFingerprint\":\"revision\"},\"lease\":{\"expiresAtMonotonicMs\":" +
        std::to_string(monotonicTimeMs() + 30000) + "}}";
    if (socketEvent) descriptor.insert(1, R"("durableSocket":{},"durableTestRoute":{"namespaceId":"ns","objectId":"object","dataEpoch":1,"shardEpoch":1,"openId":1,"definition":"hash"},)");
    ExecutionGrant grant("grant-test", 7, 80, "ordinary", 9, "hash", descriptor, false);
    grant.ordinaryCpuHeadroom = !socketEvent; grant.reportRequestLease = false;
    grant.destination = destination; grant.nodeIncarnation = epoch;
    grant.nativeStart = std::move(start); grant.clientState = std::move(client);
    grant.budgetReturn = budgets.reserve("grant-test", 7, 80, 9);
    KJ_REQUIRE(grant.budgetReturn.has_value());
    return grant;
  };
  class Owner final: public SelectedIngressOwner, public BindingPreparationOwner {
  public:
    explicit Owner(std::function<ExecutionGrant()> produce): produce(std::move(produce)) {}
    kj::Promise<rpc::EventDispatcher::Client> prepareBinding(
        std::shared_ptr<const SelectedIngressRequest>, std::shared_ptr<IngressAttemptOpener> opener, FallbackProps) override {
      class Policy final: public IngressExecutionPolicy {
      public:
        kj::Promise<void> watchExit() override { return kj::NEVER_DONE; }
        kj::Promise<IngressFailureResolution> failure(IngressExecutionFailure) override {
          KJ_FAIL_REQUIRE("metadata refusal must not classify a native execution failure");
        }
        void responseDone(int64_t, uint64_t) override { KJ_FAIL_REQUIRE("metadata refusal has no native response"); }
        void lateFailure(IngressExecutionFailure, uint64_t) override { KJ_FAIL_REQUIRE("unexpected late failure"); }
      };
      ++prepared;
      co_await opener->open({produce(), kj::heap<Policy>()});
      co_return rpc::EventDispatcher::Client(nullptr);
    }
    kj::Promise<SocketAdmission> prepareSocket(ManagedWebSocketDelivery frame, IngressAttemptOpener& opener) override {
      KJ_REQUIRE(frame.id == "upgrade" && frame.owner.nodeEpoch == 2 && frame.owner.shardEpoch == 3);
      if (frame.metadata.kind == ManagedWebSocketFrame::Kind::CLOSE) {
        KJ_REQUIRE(frame.metadata.wasClean && frame.metadata.closeCode == 1000 && frame.position == 1);
        ++closes;
        co_await kj::mv(closeGate.promise);
        co_return SocketAdmission{false, "DO_CODE_UPDATED"};
      }
      KJ_REQUIRE(frame.metadata.kind == ManagedWebSocketFrame::Kind::BINARY && frame.metadata.bytes == 4);
      ++prepared;
      KJ_REQUIRE(socket.beginDelivery(frame.owner, frame.position));
      if (frame.position == 1) {
        KJ_REQUIRE(socket.complete(frame.owner, frame.position));
        co_return SocketAdmission{false, "DO_CODE_UPDATED"};
      }
      KJ_REQUIRE(frame.position == 2);
      class SocketPolicy final: public IngressExecutionPolicy {
      public:
        kj::Promise<void> watchExit() override { return kj::NEVER_DONE; }
        kj::Promise<IngressFailureResolution> failure(IngressExecutionFailure error) override {
          KJ_FAIL_REQUIRE("failed to deliver managed frame", error.detail.c_str());
        }
        void responseDone(int64_t, uint64_t) override {}
        void lateFailure(IngressExecutionFailure, uint64_t) override { KJ_FAIL_REQUIRE("unexpected late failure"); }
      };
      co_await opener.open({produce(), kj::heap<SocketPolicy>()});
      co_return SocketAdmission{true, {}, kj::heap<SocketDelivery>([this](DurableSocketResult result) {
        KJ_REQUIRE(socket.complete({2, 3}, 2));
        ++completed;
        delivered = result.delivered;
        if (settled.get()) settled->fulfill();
      })};
    }
    void observeRpcFailure(const std::string&) override { KJ_FAIL_REQUIRE("unexpected RPC failure"); }
    void observeForwardingRefusals(uint64_t) override { KJ_FAIL_REQUIRE("unexpected ingress refusal"); }
    kj::Promise<void> requestSelected(std::shared_ptr<const SelectedIngressRequest>, kj::HttpMethod,
        kj::StringPtr, const kj::HttpHeaders&, kj::AsyncInputStream&, Response&) override {
      KJ_FAIL_REQUIRE("unexpected compatibility route");
    }
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response&) override { KJ_FAIL_REQUIRE("unexpected root request"); }
    kj::Own<kj::PromiseFulfiller<void>> settled;
    ParkedWebSocket socket{{2, 3}, {"upgrade", 4}};
    unsigned prepared = 0, completed = 0, closes = 0;
    kj::PromiseFulfillerPair<void> closeGate = kj::newPromiseAndFulfiller<void>();
    bool delivered = false;
  private:
    std::function<ExecutionGrant()> produce;
  } owner(produce);
  auto mailbox = std::make_shared<SelectedIngressMailbox>();
  capnp::TwoPartyServer control(newSelectedIngressGateway(owner, factory, mailbox, memory, &owner));
  auto pipe = io.provider->newTwoWayPipe(); control.accept(kj::mv(pipe.ends[0]));
  capnp::TwoPartyClient connection(*pipe.ends[1]);
  auto gateway = connection.bootstrap().castAs<rpc::SelectedIngress>();
  if (socketEvent) {
    auto& budget = native.socketFrameBudget();
    {
      // Keep the reservation after the other decoder and its loop retire.
      auto held = std::async(std::launch::async, [sockets, memory, frames] {
        auto io = kj::setupAsyncIo();
        Errors errors;
        kj::TaskSet deletes(errors);
        NativeExecutionOwner other(io.provider->getNetwork(), io.provider->getTimer(), deletes,
            2, sockets, memory, 2, frames);
        return other.socketFrameBudget().tryReserve(4);
      }).get();
      KJ_REQUIRE(held.has_value() && frames->usedBytes() == 8 && !budget.tryReserve(1).has_value() &&
          frames->refusals() == 1, "two decoder owners must share the registry frame limit");
      KJ_REQUIRE(budget.tryReserve(0).has_value(), "terminal delivery must fit a full budget");
    }
    KJ_REQUIRE(budget.usedBytes() == 0 && frames->usedBytes() == 0);
    {
      // The accepting owner already committed with one decoded frame.
      // CONTROL begins draining before it can install the new object owner.
      auto slot = std::make_shared<ManagedSocketWriteSlot>();
      auto live = std::make_shared<ManagedSocketWriteOwner::Endpoint>();
      auto channel = kj::newWebSocketPipe();
      live->socket = kj::mv(channel.ends[0]);
      auto worker = kj::newWebSocketPipe();
      OrdinaryWebSocketTransport bridge(timer, *live->socket, *worker.ends[0], true, false,
          {.preserveHandoffReads = true});
      auto pumping = bridge.run();
      KJ_REQUIRE(!pumping.poll(io.waitScope));
      auto paused = bridge.prepareHandoff(8);
      KJ_REQUIRE(paused.has_value() && paused->wait(io.waitScope) == WebSocketHandoffWatermark{});
      channel.ends[1]->send(kj::StringPtr("retained")).wait(io.waitScope);
      auto reads = bridge.commitHandoff(8, {}, coworkerd::OrdinaryWebSocketTransport::Retire::WORKER);
      KJ_REQUIRE(reads.has_value());
      live->pendingClient = std::move(reads->fromClient);
      pumping.wait(io.waitScope);
      bridge.goAway("drain");
      capnp::TwoPartyServer accepting(newBindingSocketOwner(slot, live, {kj::cp(gateway), mailbox, *headers},
          memory, native, factory, timer, background));
      auto link = io.provider->newTwoWayPipe();
      accepting.accept(kj::mv(link.ends[0]));
      capnp::TwoPartyClient commands(*link.ends[1]);
      auto output = kj::heap<ManagedSocketOutput>(slot, commands.bootstrap().castAs<rpc::ManagedSocketOutput>());
      auto closing = closeUnadoptedSocket(timer, kj::mv(output), true);
      auto reply = timer.timeoutAfter(3 * kj::SECONDS, channel.ends[1]->receive()).wait(io.waitScope);
      auto& close = reply.get<kj::WebSocket::Close>();
      KJ_REQUIRE(close.code == 1001 && close.reason == "the node is draining");
      closing.wait(io.waitScope);
      KJ_REQUIRE(!slot->active() && live->pendingClient->messagePending() && !live->started);
      live->detach();
    }
    {
      // Exercise the actual reverse pump command. Once a Binding retires,
      // neither a replay nor a late policy answer may consume another frame.
      auto slot = std::make_shared<ManagedSocketWriteSlot>();
      auto live = std::make_shared<ManagedSocketWriteOwner::Endpoint>();
      auto channel = kj::newWebSocketPipe();
      live->socket = kj::mv(channel.ends[0]);
      auto worker = kj::newWebSocketPipe();
      {
        OrdinaryWebSocketTransport bridge(timer, *live->socket, *worker.ends[0], true, false,
            {.preserveHandoffReads = true});
        auto pumping = bridge.run();
        KJ_REQUIRE(!pumping.poll(io.waitScope));
        auto paused = bridge.prepareHandoff(7);
        KJ_REQUIRE(paused.has_value() && paused->wait(io.waitScope) == WebSocketHandoffWatermark{});
        // This frame was already decoded before registry approval. The new
        // pump must consume it before starting a fresh receive.
        timer.timeoutAfter(3 * kj::SECONDS, channel.ends[1]->send(kj::StringPtr("tick"))).wait(io.waitScope);
        auto transferred = bridge.commitHandoff(7, {}, coworkerd::OrdinaryWebSocketTransport::Retire::WORKER);
        KJ_REQUIRE(transferred.has_value() && !bridge.commitHandoff(7, {}, coworkerd::OrdinaryWebSocketTransport::Retire::WORKER).has_value());
        live->pendingClient = std::move(transferred->fromClient);
        pumping.wait(io.waitScope);
      }
      capnp::TwoPartyServer accepting(newBindingSocketOwner(slot, live, {kj::cp(gateway), mailbox, *headers},
          memory, native, factory, timer, background));
      auto link = io.provider->newTwoWayPipe();
      accepting.accept(kj::mv(link.ends[0]));
      capnp::TwoPartyClient commands(*link.ends[1]);
      ManagedSocketOutput output(slot, commands.bootstrap().castAs<rpc::ManagedSocketOutput>());
      KJ_REQUIRE(!slot->active());
      auto remote = output.activate();
      KJ_REQUIRE(slot->active());
      ParkedWebSocket socket({2, 3}, {"upgrade", 4});
      KJ_REQUIRE(socket.configure({2, 3}, {"upgrade", 4}, std::pair{std::string("tick"), std::string("tock")}));
      auto start = [&] {
        auto request = remote.pumpRequest();
        request.setId("upgrade");
        request.setNodeEpoch(2);
        request.setShardEpoch(3);
        request.setPolicy(kj::heap<ManagedSocketInputPolicy>(ParkedWebSocket::Owner{2, 3},
            [&] { return &socket; }, [] { return uint64_t{31}; }, [](bool) {}));
        return request.send();
      };
      auto running = start();
      auto first = channel.ends[1]->receive();
      KJ_REQUIRE(first.poll(io.waitScope), "managed pump did not consume the retained client frame");
      auto answer = first.wait(io.waitScope);
      KJ_REQUIRE(answer.get<kj::String>() == "tock");
      auto duplicate = channel.ends[1]->receive();
      KJ_REQUIRE(!duplicate.poll(io.waitScope), "the retained client frame was delivered twice");
      auto replay = start();
      KJ_REQUIRE(replay.poll(io.waitScope), "a second input pump must fail before reading");
      KJ_REQUIRE(kj::runCatchingExceptions([&] { replay.wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(!running.poll(io.waitScope) && socket.autoResponseTime() == 31);
      live->detach();
      KJ_REQUIRE(kj::runCatchingExceptions([&] { running.wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { start().wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(owner.prepared == 0 && socket.handoffPosition({2, 3}, 4) == 1 && budget.usedBytes() == 0);
    }
    {
      // CONTROL can drop the public owner before committing the second leg.
      // No pump will arrive, so both the retirement and lifetime waits end.
      auto slot = std::make_shared<ManagedSocketWriteSlot>();
      auto live = std::make_shared<ManagedSocketWriteOwner::Endpoint>();
      auto retire = kj::newPromiseAndFulfiller<void>();
      auto released = kj::newPromiseAndFulfiller<void>();
      live->peerPump = kj::mv(retire.fulfiller);
      live->released = kj::mv(released.fulfiller);
      {
        auto owner = newBindingSocketOwner(slot, live,
            {kj::cp(gateway), mailbox, *headers}, memory, native, factory, timer, background);
        KJ_REQUIRE(!retire.promise.poll(io.waitScope) && !released.promise.poll(io.waitScope));
      }
      KJ_REQUIRE(retire.promise.poll(io.waitScope) && released.promise.poll(io.waitScope));
      retire.promise.wait(io.waitScope);
      released.promise.wait(io.waitScope);
    }
    for (bool detach: {false, true}) {
      // The accepting endpoint has already read one message. A remote home
      // has its own read slot and never selects a local managed delivery.
      auto slot = std::make_shared<ManagedSocketWriteSlot>();
      auto live = std::make_shared<ManagedSocketWriteOwner::Endpoint>();
      auto client = kj::newWebSocketPipe(), home = kj::newWebSocketPipe();
      live->socket = kj::mv(client.ends[0]);
      live->pendingClient = std::make_unique<WebSocketReadSlot>();
      auto pending = live->pendingClient->wait(*live->socket);
      client.ends[1]->send(kj::StringPtr("first")).wait(io.waitScope);
      pending.wait(io.waitScope);
      auto retire = kj::newPromiseAndFulfiller<void>();
      live->peerPump = kj::mv(retire.fulfiller);
      auto splice = std::make_shared<WebSocketPeerSplice>();
      ManagedSocketOutput output(slot, newBindingSocketOwner(slot, live,
          {kj::cp(gateway), mailbox, *headers}, memory, native, factory, timer, background));
      // Drive all pending work at each boundary. Publishing the slot alone
      // cannot let the old Worker close a Binding still awaiting its pump.
      KJ_REQUIRE(!retire.promise.poll(io.waitScope));
      auto remote = output.activate(splice);
      KJ_REQUIRE(!retire.promise.poll(io.waitScope));
      auto pumping = remote.pumpRequest().send();
      KJ_REQUIRE(retire.promise.poll(io.waitScope), "peer pump must release ordinary Worker retirement");
      retire.promise.wait(io.waitScope);
      KJ_REQUIRE(!pumping.poll(io.waitScope));
      WebSocketReadSlot read;
      WebSocketWriter write;
      auto reverse = splice->run(WebSocketPeerSplice::End::HOME, timer, 2 * kj::SECONDS,
          *home.ends[0], read, write).eagerlyEvaluate(nullptr);
      auto receive = [&](kj::WebSocket& socket) {
        return timer.timeoutAfter(3 * kj::SECONDS, socket.receive()).wait(io.waitScope);
      };
      KJ_REQUIRE(receive(*home.ends[1]).get<kj::String>() == "first");
      KJ_REQUIRE(kj::runCatchingExceptions([&] { remote.pumpRequest().send().wait(io.waitScope); }) != kj::none);
      if (detach) {
        live->detach();
        KJ_REQUIRE(kj::runCatchingExceptions([&] { pumping.wait(io.waitScope); }) != kj::none);
        KJ_REQUIRE(reverse.poll(io.waitScope), "losing the accepting owner must wake the idle home");
        KJ_REQUIRE(kj::runCatchingExceptions([&] { reverse.wait(io.waitScope); }) != kj::none);
      } else {
        home.ends[1]->send(kj::StringPtr("reply")).wait(io.waitScope);
        KJ_REQUIRE(receive(*client.ends[1]).get<kj::String>() == "reply");
        client.ends[1]->close(1000, "end").wait(io.waitScope);
        KJ_REQUIRE(receive(*home.ends[1]).get<kj::WebSocket::Close>().code == 1000);
        home.ends[1]->close(1000, "ack").wait(io.waitScope);
        KJ_REQUIRE(receive(*client.ends[1]).get<kj::WebSocket::Close>().reason == "ack");
        reverse.wait(io.waitScope);
        auto result = pumping.wait(io.waitScope);
        KJ_REQUIRE(result.getEnd() == rpc::ManagedSocketOutput::End::CLOSED && result.getCode() == 1000 &&
            result.getReason().asChars() == kj::StringPtr("ack").asArray());
        live->detach();
      }
      KJ_REQUIRE(owner.prepared == 0 && budget.usedBytes() == 0);
    }
    {
      // Hold the actual admission reply after a clean close has crossed the
      // mailbox. Retiring the HTTP leg must not cancel this final delivery.
      auto slot = std::make_shared<ManagedSocketWriteSlot>();
      auto live = std::make_shared<ManagedSocketWriteOwner::Endpoint>();
      auto channel = kj::newWebSocketPipe();
      live->socket = kj::mv(channel.ends[0]);
      slot->activate();
      rpc::ManagedSocketOutput::Client remote(newBindingSocketOwner(slot, live,
          {kj::cp(gateway), mailbox, *headers}, memory, native, factory, timer, background));
      ParkedWebSocket socket({2, 3}, {"upgrade", 4});
      auto request = remote.pumpRequest();
      request.setId("upgrade");
      request.setNodeEpoch(2);
      request.setShardEpoch(3);
      request.setPolicy(kj::heap<ManagedSocketInputPolicy>(ParkedWebSocket::Owner{2, 3},
          [&] { return &socket; }, [] { return uint64_t{31}; }, [](bool) {}));
      auto running = request.send();
      channel.ends[1]->close(1000, "end").wait(io.waitScope);
      KJ_REQUIRE(!running.poll(io.waitScope) && owner.closes == 1 && live->terminalDecoded);
      live->detach();
      KJ_REQUIRE(!live->socket.get() && !live->writer);
      live.reset();
      KJ_REQUIRE(!running.poll(io.waitScope), "detach canceled a decoded close before admission settled");
      owner.closeGate.fulfiller->fulfill();
      KJ_REQUIRE(running.wait(io.waitScope).getEnd() == rpc::ManagedSocketOutput::End::REFUSED);
      KJ_REQUIRE(owner.closes == 1 && mailbox->size() == 0 && budget.usedBytes() == 0);
    }
    auto client = kj::newWebSocketPipe();
    WebSocketWriter writer;
    capnp::TwoPartyServer registry(kj::heap<ManagedSocketInputPolicy>(ParkedWebSocket::Owner{2, 3},
        [&] { return &owner.socket; }, [] { return uint64_t{17}; }, [](bool) {}));
    auto pair = io.provider->newTwoWayPipe();
    registry.accept(kj::mv(pair.ends[0]));
    capnp::TwoPartyClient policy(*pair.ends[1]);
    ManagedSocketInput input(policy.bootstrap().castAs<rpc::ManagedSocketInput>());
    ManagedWebSocketReader reader;
    bool broken = false;
    auto endpoint = kj::mv(client.ends[0]);
    auto deliver = [&](uint64_t position) -> kj::Promise<DurableSocketResult> {
      DurableSocketResult outcome;
      auto running = input.pump(reader, writer, endpoint, budget, broken,
          [] { return ManagedSocketInput::ReadMode::OPEN; },
          [&](ManagedSocketInput::Frame frame, bool disconnected) -> kj::Promise<bool> {
            KJ_REQUIRE(!disconnected && frame.position == position &&
                frame.action == ManagedSocketInput::Action::FORWARD);
            KJ_REQUIRE(budget.usedBytes() == 8 && frame.delivery->upload->body().size() == 4,
                "the selected frame must hold its upload credit before native submission");
            outcome = co_await openManagedWebSocketFrame(kj::cp(gateway), mailbox, memory, native,
                factory, *headers, timer, background, "upgrade", {2, 3}, kj::mv(frame));
            co_return false;
          }).eagerlyEvaluate(nullptr);
      auto data = kj::heapArray<kj::byte>(4);
      memcpy(data.begin(), "a\0bc", 4);
      if (position == 2) {
        // A frame is already decoded when ownership passes to this reader.
        // The abandoned read must not consume a position or close the home.
        auto replacement = kj::newWebSocketPipe();
        auto retained = std::make_unique<WebSocketReadSlot>();
        auto ready = retained->wait(*replacement.ends[0]);
        co_await replacement.ends[1]->send(data);
        co_await ready;
        reader.adopt(std::move(retained));
        endpoint = kj::mv(replacement.ends[0]);
        client.ends[1] = kj::mv(replacement.ends[1]);
      } else {
        co_await client.ends[1]->send(data);
      }
      co_await running;
      co_return outcome;
    };
    auto refused = deliver(1).wait(io.waitScope);
    KJ_REQUIRE(!refused.delivered && refused.terminalCode == "DO_CODE_UPDATED");
    KJ_REQUIRE(child.opens == 0 && budget.usedBytes() == 0 && mailbox->size() == 0);
    auto arrived = kj::newPromiseAndFulfiller<void>();
    child.socketArrived = kj::mv(arrived.fulfiller);
    auto settled = kj::newPromiseAndFulfiller<void>();
    owner.settled = kj::mv(settled.fulfiller);
    {
      auto pending = deliver(2).eagerlyEvaluate(nullptr);
      timer.timeoutAfter(3 * kj::SECONDS, kj::mv(arrived.promise)).wait(io.waitScope);
      KJ_REQUIRE(reader.committed() && !broken,
          "canceling the original read must not disconnect the adopted client");
      KJ_REQUIRE(owner.completed == 0 && !owner.socket.handoffPosition({2, 3}, 4),
          "a frame awaiting its native response still blocks handoff");
      auto later = client.ends[1]->send(kj::StringPtr("later")).eagerlyEvaluate(nullptr);
      // The HTTP upload can release its bytes before the Worker responds.
      // The delivery position still gates the next read and any handoff.
      KJ_REQUIRE(!later.poll(io.waitScope) && owner.prepared == 2 && owner.completed == 0 &&
          !owner.socket.handoffPosition({2, 3}, 4),
          "the next frame must wait for native delivery settlement");
      if (!cancelUpload) {
        child.httpFinished->fulfill();
        auto result = kj::mv(pending).wait(io.waitScope);
        KJ_REQUIRE(result.delivered && owner.completed == 1 && owner.delivered,
            "registry must settle before the next frame");
      }
    }
    timer.timeoutAfter(3 * kj::SECONDS, kj::mv(settled.promise)).wait(io.waitScope);
    if (cancelUpload && child.httpFinished->isWaiting()) child.httpFinished->fulfill();
    KJ_REQUIRE(owner.completed == 1 && owner.delivered == !cancelUpload, "settle exactly once on release");
    KJ_REQUIRE(owner.socket.handoffPosition({2, 3}, 4) == 2);
    KJ_REQUIRE(owner.prepared == 2 && child.opens == 1 && child.httpCalls == 1);
    KJ_REQUIRE(child.upload == std::string("a\0bc", 4), "native socket upload must retain the binary frame");
    KJ_REQUIRE(budget.usedBytes() == 0 && mailbox->size() == 0);
    KJ_REQUIRE(child.budgetTicket != 0 && !budgets.take());
    parent->finish(child.budgetTicket);
    KJ_REQUIRE(budgets.take().has_value() && !budgets.take());
  } else {
    auto bootstrap = newLoopBindingBootstrap(kj::mv(gateway), mailbox, memory, native, factory, timer, background);
    auto event = bootstrap.startEventRequest(); event.setCfBlobJson("fixture");
    auto dispatcher = event.send().wait(io.waitScope).getDispatcher();
    KJ_REQUIRE(owner.prepared == 1 && child.opens == 1 && child.calls == 0);
    auto request = dispatcher.getHttpServiceRequest().send();
    auto service = factory.capnpToKj(request.getHttp()).attach(kj::mv(request));
    uint64_t used = 0;
    for (auto value: memory->snapshot()) used += value;
    NativeExecutionByteCredit fill(memory, NativeExecutionBytes::BINDING, memory->limit - used);
    KJ_REQUIRE(fill.isAcquired());
    class Response final: public kj::HttpService::Response {
    public:
      explicit Response(HttpBytes& body): body(body) {}
      kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr, const kj::HttpHeaders&,
          kj::Maybe<uint64_t>) override {
        KJ_REQUIRE(status == 503 && ++responses == 1); return kj::heap<HttpOutput>(body);
      }
      kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_FAIL_REQUIRE("unexpected upgrade"); }
      unsigned responses = 0;
    private:
      HttpBytes& body;
    };
    HttpBytes received; Response response(received); kj::NullStream input;
    timer.timeoutAfter(3 * kj::SECONDS, service->request(kj::HttpMethod::GET,
        "https://fixture/metadata", kj::HttpHeaders(*headers), input, response)).wait(io.waitScope);
    KJ_REQUIRE(response.responses == 1 && received.value.find("\"code\":\"OVERLOADED\"") != std::string::npos);
    KJ_REQUIRE(child.calls == 0 && child.httpCalls == 0, "refused metadata must not request the child's HTTP service");
    bool outcome = false, finished = false;
    while (auto report = reports.take()) {
      KJ_REQUIRE(report->report.submitted && report->report.admitted);
      const auto& http = report->report.httpEvents;
      if (http.status != 0) {
        KJ_REQUIRE(http.status == 503 && http.platformCode() == "OVERLOADED"); outcome = true;
      }
      finished |= http.requestFinished;
    }
    KJ_REQUIRE(outcome && finished,
        "forward() must publish the refusal and finish the execution while its HTTP service is retained");
  }
  child.budget = nullptr; child.lease = nullptr;
  destination->retire();
  const auto end = timer.now() + 3 * kj::SECONDS;
  while (native.size() != 0 && timer.now() < end) {
    native.collectRetired(); timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
  }
  KJ_REQUIRE(native.size() == 0);
  timer.timeoutAfter(3 * kj::SECONDS, background.onEmpty()).wait(io.waitScope);
}

}  // namespace
int main(int argc, char** argv) {
  if (argc == 2 && kj::StringPtr(argv[1]) == "binding-memory") { forwardNativeHttp(false); return 0; }
  if (argc == 2 && kj::StringPtr(argv[1]) == "socket-input") { socketInput(); return 0; }
  if (argc == 2 && kj::StringPtr(argv[1]) == "socket-frame") {
    forwardNativeHttp(true); forwardNativeHttp(true, true); return 0;
  }
  if (argc == 2 && kj::StringPtr(argv[1]) == "binding-drain") { bindingDrainDuringOpen(); return 0; }
  if (argc == 2 && kj::StringPtr(argv[1]) == "durable-registration-deadline") { durableRegistrationDeadline(); return 0; }
  if (argc == 2 && kj::StringPtr(argv[1]) == "durable-sql") {
    durableSqlGrant(0); durableSqlGrant(1); durableSqlGrant(2); durableSqlGrant(3); durableSqlGrant(4); durableSqlGrant(5); return 0;
  }
  if (argc == 2 && kj::StringPtr(argv[1]) == "durable") {
    durableResidentGrant();
    runGrant(1, false, false, false, true, true);
    runGrant(2, false, true, false, true, true);
    runGrant(3, true, false, false, true, true); return 0;
  }
  KJ_REQUIRE(argc == 1);
  controlProbeReuse();
  evictedRegistration(false); evictedRegistration(true);
  evictedRegistration(false, RegistrationUse::LOAD_ONLY);
  evictedRegistration(true, RegistrationUse::LOAD_ONLY);
  evictedRegistration(false, RegistrationUse::ALSO_APPLICATION);
  ownerCaches(1); ownerCaches(2); ownerCaches(4); ownerCacheBudget();
  for (auto receipt: {SocketReceipt::FINISH, SocketReceipt::DROP, SocketReceipt::REFUSE})
    runGrant(1, false, false, false, false, false, receipt);
  runGrant(1, false); runGrant(2, false, true); runGrant(3, true);
  runGrant(1, false, false, false, true); runGrant(2, false, true, false, true);
  runGrant(1, false, false, true, true);
  runGrant(1, false, false, true); runGrant(2, false, false, true); runGrant(4, false, false, true);
}
