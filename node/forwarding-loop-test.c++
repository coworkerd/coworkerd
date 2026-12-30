#include "forwarding-loop.h"
#include "asset-layer.h"
#include "catalog/gateway-ingress.h"
#include "log-cleaning.h"
#include "ingress-execution-http.h"
#include "native-web-socket.h"

#include <capnp/compat/http-over-capnp.h>
#include <capnp/compat/json.h>
#include <capnp/serialize-async.h>
#include <kj/compat/http.h>
#include <openssl/rand.h>

#include <set>
#include <barrier>
#include <cctype>
#include <future>
#include <poll.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>
#include <string>
#include <thread>

namespace {
class TestEntropy final: public kj::EntropySource {
public:
  void generate(kj::ArrayPtr<kj::byte> buffer) override {
    KJ_REQUIRE(RAND_bytes(buffer.begin(), buffer.size()) == 1);
  }
};

class OwnerService final: public coworkerd::SelectedIngressOwner {
public:
  explicit OwnerService(const kj::HttpHeaderTable& table): table(table) {}
  bool usesNativeIngressPreparation() const override { return true; }
  bool selectsIngressOnControl() const override { return controlRoutes; }
  bool controlRoutes = false;
  kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareSelected(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected) override {
    KJ_REQUIRE(std::this_thread::get_id() == owner);
    if (prepareNative) return prepareNative(std::move(selected));
    return std::optional<coworkerd::PreparedIngressResult>{};
  }
  kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareSelectedWithTransport(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected, coworkerd::IngressAttemptOpener& opener) override {
    if (prepareAttempts) return prepareAttempts(std::move(selected), opener);
    return prepareSelected(std::move(selected));
  }
  std::function<kj::Promise<std::optional<coworkerd::PreparedIngressResult>>(
      std::shared_ptr<const coworkerd::SelectedIngressRequest>, coworkerd::IngressAttemptOpener&)> prepareAttempts;
  std::function<kj::Promise<std::optional<coworkerd::PreparedIngressResult>>(
      std::shared_ptr<const coworkerd::SelectedIngressRequest>)> prepareNative;
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
      kj::AsyncInputStream& input, Response& response) override {
    KJ_REQUIRE(std::this_thread::get_id() == owner);
    kj::HttpHeaders headers(table);
    if (url == "/socket") {
      auto socket = response.acceptWebSocket(headers);
      auto message = co_await socket->receive();
      co_await socket->send(message.get<kj::String>().asArray());
      co_await socket->close(1000, "owner close");
      auto close = co_await socket->receive();
      KJ_REQUIRE(close.get<kj::WebSocket::Close>().code == 1000);
      ++settledSockets;
      co_return;
    }
    if (url == "/stream") {
      auto output = response.send(200, "OK", headers);
      KJ_DEFER(++cancelled);
      co_await output->write(kj::StringPtr("first").asBytes());
      co_return co_await kj::Promise<void>(kj::NEVER_DONE);
    }
    if (url == "/late-failure") {
      auto release = kj::newPromiseAndFulfiller<void>();
      lateFailure = kj::mv(release.fulfiller);
      auto output = response.send(200, "OK", headers, 10);
      co_await output->write(kj::StringPtr("first").asBytes());
      co_await release.promise;
      KJ_FAIL_REQUIRE("synthetic forwarding failure first line\nsynthetic forwarding failure second line");
    }
    auto body = method == kj::HttpMethod::POST ? co_await input.readAllText(1024) : kj::str("ready");
    auto output = response.send(200, "OK", headers, body.size());
    if (method != kj::HttpMethod::HEAD) co_await output->write(body.asBytes());
  }

  void observeForwardingRefusals(uint64_t count) override {
    KJ_REQUIRE(std::this_thread::get_id() == owner);
    forwardingRefusals += count;
  }
  uint64_t forwardingRefusals = 0;

  kj::Promise<void> requestSelected(std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(selected != nullptr && std::this_thread::get_id() == owner);
    KJ_REQUIRE(selected->http.has_value() && selected->http->method == method &&
        selected->http->url == url.cStr(), "real listener carries owned request metadata");
    if (beforeConsume) beforeConsume(*selected);
    selected->http->wait.finish();
    if (controlHandler) co_return co_await controlHandler->request(method, url, headers, body, response);
    if (deployment != nullptr) {
      const auto refusal = coworkerd::selectedIngressRefusal(*deployment, tenants, selected->selection);
      if (!refusal.first.empty()) {
        kj::HttpHeaders out(table);
        auto stream = response.send(503, "Service Unavailable", out, refusal.first.size());
        co_await stream->write(kj::StringPtr(refusal.first.c_str()).asBytes());
        co_return;
      }
    }
    co_await request(method, url, headers, body, response);
  }
  std::function<void(const coworkerd::SelectedIngressRequest&)> beforeConsume;
  kj::HttpService* controlHandler = nullptr;
  const coworkerd::DeploymentState* deployment = nullptr;
  const coworkerd::TenantView* tenants = nullptr;
  unsigned cancelled = 0;
  unsigned settledSockets = 0;
  kj::Own<kj::PromiseFulfiller<void>> lateFailure;

private:
  const kj::HttpHeaderTable& table;
  const std::thread::id owner = std::this_thread::get_id();
};

void checkLateFailure(kj::NetworkAddress& address, const kj::HttpHeaderTable& table,
    const kj::HttpHeaders& headers, kj::WaitScope& waitScope, OwnerService& owner) {
  auto socket = address.connect().wait(waitScope);
  auto client = kj::newHttpClient(table, *socket);
  auto response = client->request(kj::HttpMethod::GET, "/late-failure", headers).response.wait(waitScope);
  char first[6] = {};
  KJ_REQUIRE(response.statusCode == 200 && response.body->tryRead(first, 5, 5).wait(waitScope) == 5);
  KJ_REQUIRE(kj::StringPtr(first, 5) == "first" && owner.lateFailure.get() != nullptr);
  owner.lateFailure->fulfill();
  // The listener handles and logs the late error before closing the incomplete response.
  KJ_REQUIRE(kj::runCatchingExceptions([&] { response.body->readAllText(64).wait(waitScope); }) != kj::none);
}

void metadataOwnership() {
  using namespace coworkerd;
  IngressRoutingPublication publication;
  publication.publish(IngressRoutingView(DeploymentState::fromInput({}, 1, 1), nullptr));
  IngressRoutingPublication::Reader reader(publication);
  auto memory = std::make_shared<NativeExecutionByteBudget>(64 * 1024);
  std::shared_ptr<const SelectedIngressRequest> selected;
  {
    kj::HttpHeaderTable::Builder builder;
    auto fixture = builder.add("X-Fixture"); auto table = builder.build();
    kj::HttpHeaders headers(*table);
    auto host = kj::str("[::1]:8080"); auto value = kj::str("metadata-value");
    auto url = kj::str("/ready?query=value");
    headers.setPtr(kj::HttpHeaderId::HOST, host);
    headers.setPtr(fixture, value);
    SelectedIngressMailbox mailbox;
    {
      // Fill the node-wide control allowance with a handful of large headers.
      // Ordinary ingress credits must remain available throughout.
      const auto large = kj::str(kj::repeat('a', 120 * 1024));
      kj::HttpHeaders management(*table);
      management.setPtr(fixture, large);
      std::vector<std::unique_ptr<NativeExecutionByteCredit>> held;
      for (unsigned i = 0; i < 8; ++i) {
        held.emplace_back(new NativeExecutionByteCredit(mailbox.reserveControlHeaders("/__coworkerd/state", management)));
        KJ_REQUIRE(held.back()->isAcquired());
      }
      KJ_REQUIRE(!mailbox.reserveControlHeaders("/__coworkerd/state", management).isAcquired());
      KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{});
    }
    KJ_REQUIRE(mailbox.reserveControlHeaders("/__coworkerd/drain", headers).isAcquired());
    auto tiny = std::make_shared<NativeExecutionByteBudget>(sizeof(SelectedIngressRequest));
    KJ_REQUIRE(!captureIngressRequest(&reader, tiny, kj::HttpMethod::POST, url, headers));
    KJ_REQUIRE(!captureIngressRequest(nullptr, tiny, kj::HttpMethod::POST, url, headers));
    KJ_REQUIRE(tiny->snapshot() == NativeExecutionByteBudget::Totals{});
    {
      auto large = kj::str(kj::repeat('b', 8192));
      kj::HttpHeaders upgrade(*table);
      upgrade.setPtr(fixture, large);
      upgrade.setPtr(kj::HttpHeaderId::UPGRADE, "websocket");
      upgrade.setPtr(kj::HttpHeaderId::CONNECTION, "Upgrade");
      auto file = captureIngressRequest(&reader, memory, kj::HttpMethod::GET, url, upgrade);
      KJ_REQUIRE(file != nullptr && file->http->webSocket && file->http->headers.empty());
      KJ_REQUIRE(upgrade.get(fixture).orDefault("").size() == large.size());
      auto small = std::make_shared<NativeExecutionByteBudget>(4096);
      KJ_REQUIRE(!captureIngressRequest(&reader, small, kj::HttpMethod::GET, url, upgrade));
    }
    selected = captureIngressRequest(nullptr, memory, kj::HttpMethod::POST, url, headers);
    KJ_REQUIRE(selected != nullptr);
    host[0] = 'x'; value[0] = 'x'; url[0] = 'x';
  }
  std::thread consumer([selected] {
    KJ_REQUIRE(selected->host == "[::1]" && selected->path == "/ready");
    KJ_REQUIRE(selected->http.has_value() && selected->http->method == kj::HttpMethod::POST &&
        selected->http->url == "/ready?query=value");
    bool host = false, fixture = false;
    for (const auto& [name, value]: selected->http->headers) {
      if (name == "Host") host = value == "[::1]:8080";
      if (name == "X-Fixture") fixture = value == "metadata-value";
    }
    KJ_REQUIRE(host && fixture, "metadata cannot borrow the producer's destroyed header table/strings");
  });
  consumer.join(); selected.reset();
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{});
}

void preparationRpc() {
  using namespace coworkerd;
  using Result = v1::rpc::SelectedIngress::Preparation;
  auto memory = std::make_shared<NativeExecutionByteBudget>(8 * 1024 * 1024);
  NativeStartReports starts(memory); ExecutionBudgetReturns budgets(memory);
  uint64_t sequence = 0;
  const auto produce = [&] {
    const auto id = ++sequence;
    ExecutionGrant grant("prepared", id, 3, "process", 7, "hash", "{}", false);
    grant.nativeStart = starts.reserve(id, 3, 7);
    grant.budgetReturn = budgets.reserve("prepared", id, 3, 7);
    KJ_REQUIRE(grant.nativeStart.has_value() && grant.budgetReturn.has_value());
    return grant;
  };
  const auto returned = [&] {
    auto start = starts.take(); auto budget = budgets.take();
    KJ_REQUIRE(start.has_value() && start->terminal && !start->report.submitted && budget.has_value());
    KJ_REQUIRE(!starts.take() && !budgets.take() && starts.size() == 0 && budgets.size() == 0);
  };
  {
    auto io = kj::setupAsyncIo();
    auto& timer = io.provider->getTimer();
    capnp::ByteStreamFactory bytes;
    kj::HttpHeaderTable::Builder builder;
    capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
    auto table = builder.build();
    class PreparationOwner final: public SelectedIngressOwner {
    public:
      PreparationOwner(std::function<ExecutionGrant()> produce, const kj::HttpHeaderTable& table)
          : produce(std::move(produce)), table(table) {}
      kj::Promise<std::optional<PreparedIngressResult>> prepareSelected(
          std::shared_ptr<const SelectedIngressRequest> selected) override {
        KJ_REQUIRE(std::this_thread::get_id() == control && selected->http.has_value());
        KJ_REQUIRE(selected->http->method == kj::HttpMethod::POST && selected->http->url == "/prepared?one=1");
        ++prepared;
        KJ_DEFER(++finished);
        if (preparedHttp) {
          class Http final: public kj::HttpService {
          public:
            explicit Http(PreparationOwner& owner): owner(owner) { ++owner.httpCreated; }
            ~Http() noexcept(false) { KJ_REQUIRE(std::this_thread::get_id() == owner.control); ++owner.httpDestroyed; }
            kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
                kj::AsyncInputStream&, Response& response) override {
              KJ_REQUIRE(std::this_thread::get_id() == owner.control); ++owner.httpRequests;
              auto out = response.send(202, "Accepted", kj::HttpHeaders(owner.table), uint64_t(0));
              return kj::READY_NOW;
            }
          private:
            PreparationOwner& owner;
          };
          auto http = kj::heap<Http>(*this);
          if (hold) {
            auto signal = kj::newPromiseAndFulfiller<void>(); gate = kj::mv(signal.fulfiller);
            co_await signal.promise;
          }
          co_return PreparedIngressResult(PreparedIngressHttp{kj::mv(http)});
        }
        if (!native) co_return std::nullopt;
        auto grant = produce();
        KJ_REQUIRE(!failAfterReservation, "fixture preparation failed after reserving returns");
        class Policy final: public IngressExecutionPolicy {
        public:
          Policy(PreparationOwner& owner, uint64_t sequence): owner(owner), sequence(sequence) { ++owner.policyCreated; }
          ~Policy() noexcept(false) { KJ_REQUIRE(std::this_thread::get_id() == owner.control); ++owner.policyDestroyed; }
          kj::Promise<void> watchExit() override { return kj::NEVER_DONE; }
          kj::Promise<IngressFailureResolution> failure(IngressExecutionFailure) override {
            KJ_FAIL_REQUIRE("unexpected fixture classification");
          }
          void responseDone(int64_t, uint64_t) override {
            KJ_REQUIRE(std::this_thread::get_id() == owner.control);
            ++owner.policyCompletions; owner.completedSequence = sequence;
          }
          void lateFailure(IngressExecutionFailure, uint64_t) override { KJ_FAIL_REQUIRE("unexpected late report"); }
        private:
          PreparationOwner& owner;
          uint64_t sequence;
        };
        kj::Own<IngressExecutionPolicy> policy;
        if (!missingPolicy) policy = kj::heap<Policy>(*this, grant.invocationSequence);
        if (hold) {
          auto signal = kj::newPromiseAndFulfiller<void>(); gate = kj::mv(signal.fulfiller);
          co_await signal.promise;
        }
        co_return std::optional<PreparedIngressResult>(PreparedIngressExecution{std::move(grant), kj::mv(policy)});
      }
      kj::Promise<std::optional<PreparedIngressResult>> prepareSelectedWithTransport(
          std::shared_ptr<const SelectedIngressRequest> selected, IngressAttemptOpener& opener) override {
        ++transportPreparations;
        for (unsigned i = 0; i < 2; ++i) {
          auto prepared = co_await prepareSelected(selected);
          KJ_REQUIRE(prepared.has_value());
          bool failed = false;
          try { co_await opener.open(std::move(std::get<PreparedIngressExecution>(*prepared))); }
          catch (const kj::Exception&) { failed = true; }
          if (!failed) co_return PreparedIngressResult(PreparedIngressOpened{});
          KJ_REQUIRE(i == 0, "second fixture attempt failed");
          ++retried;
        }
        KJ_FAIL_REQUIRE("unreachable placement result");
      }
      unsigned transportPreparations = 0, retried = 0;
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
          kj::AsyncInputStream&, Response&) override { KJ_FAIL_REQUIRE("unexpected control route"); }
      kj::Promise<void> requestSelected(std::shared_ptr<const SelectedIngressRequest> selected,
          kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
          kj::AsyncInputStream&, Response& response) override {
        KJ_REQUIRE(std::this_thread::get_id() == control && selected->http.has_value() &&
            selected->http->method == method && selected->http->url == url.cStr());
        ++requests;
        auto output = response.send(204, "No Content", kj::HttpHeaders(table), uint64_t(0));
        return kj::READY_NOW;
      }
      void observeForwardingRefusals(uint64_t) override {}
      bool native = false, hold = false, failAfterReservation = false, missingPolicy = false;
      bool preparedHttp = false;
      unsigned httpCreated = 0, httpDestroyed = 0, httpRequests = 0;
      unsigned policyCreated = 0, policyDestroyed = 0, policyCompletions = 0;
      uint64_t completedSequence = 0;
      unsigned prepared = 0, finished = 0, requests = 0;
      kj::Own<kj::PromiseFulfiller<void>> gate;
    private:
      std::function<ExecutionGrant()> produce;
      const kj::HttpHeaderTable& table;
      const std::thread::id control = std::this_thread::get_id();
    } owner(produce, *table);
    auto mailbox = std::make_shared<SelectedIngressMailbox>();
    // A reverse RPC can retain a handoff and its grant as well as a control.
    auto policyMemory = std::make_shared<NativeExecutionByteBudget>(8 *
        (INGRESS_CONTROL_BYTES + ExecutionGrantHandoff::RECORD_BYTES + sizeof(ExecutionGrantHandoff::Delivery)));
    capnp::TwoPartyServer server(newSelectedIngressGateway(owner, factory, mailbox, policyMemory));
    auto pipe = io.provider->newTwoWayPipe();
    server.accept(kj::mv(pipe.ends[0]));
    capnp::TwoPartyClient client(*pipe.ends[1]);
    auto gateway = client.bootstrap().castAs<v1::rpc::SelectedIngress>();
    IngressRoutingPublication publication;
    publication.publish(IngressRoutingView(DeploymentState::fromInput({}, 1, 1), nullptr));
    IngressRoutingPublication::Reader reader(publication);
    kj::HttpHeaders headers(*table); headers.setPtr(kj::HttpHeaderId::HOST, "localhost");
    auto select = [&](ExecutionGrantHandoff::Receiver& receiver) {
      return captureIngressRequest(&reader, memory, kj::HttpMethod::POST, "/prepared?one=1", headers, receiver.sender());
    };
    auto prepare = [&](uint64_t ticket) {
      auto request = gateway.prepareRequest(); request.setTicket(ticket); return request.send();
    };
    auto pumpUntil = [&](auto condition) {
      const auto end = timer.now() + 3 * kj::SECONDS;
      while (!condition() && timer.now() < end) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(condition(), "preparation RPC condition timed out");
    };
    {
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver); const auto ticket = mailbox->put(selected);
      auto reply = prepare(ticket).wait(io.waitScope);
      KJ_REQUIRE(reply.getResult() == Result::COMPATIBILITY && !reply.hasControl() && owner.prepared == 1 && owner.requests == 0);
      KJ_REQUIRE(!receiver->take() && budgets.size() == 0, "fallback cannot reserve an execution grant");
      auto http = factory.capnpToKj(reply.getHttp());
      class Response final: public kj::HttpService::Response {
      public:
        kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr, const kj::HttpHeaders&,
            kj::Maybe<uint64_t>) override { KJ_REQUIRE(status == 204); return kj::heap<kj::NullStream>(); }
        kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
          KJ_FAIL_REQUIRE("unexpected upgrade");
        }
      } response;
      kj::NullStream body;
      http->request(kj::HttpMethod::POST, "/prepared?one=1", headers, body, response).wait(io.waitScope);
      KJ_REQUIRE(owner.requests == 1);
      KJ_REQUIRE(kj::runCatchingExceptions([&] {
        http->request(kj::HttpMethod::POST, "/prepared?one=1", headers, body, response).wait(io.waitScope);
      }) != kj::none && owner.requests == 1, "fallback service is single-use");
      KJ_REQUIRE(kj::runCatchingExceptions([&] { prepare(ticket).wait(io.waitScope); }) != kj::none);
    }
    owner.native = true;
    {
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver); const auto ticket = mailbox->put(selected);
      auto reply = prepare(ticket).wait(io.waitScope);
      KJ_REQUIRE(reply.getResult() == Result::NATIVE && !reply.hasHttp() && reply.hasControl());
      auto delivery = receiver->take(); KJ_REQUIRE(delivery.has_value() && !receiver->take());
      KJ_REQUIRE(delivery->grant.matches("prepared", sequence, "process", 7));
      auto control = reply.getControl();
      auto done = control.responseDoneRequest(); done.setObservedAtNanos(123); done.setCompletedAtUnixMs(456);
      KJ_REQUIRE(done.send().wait(io.waitScope).getAccepted());
      KJ_REQUIRE(!control.responseDoneRequest().send().wait(io.waitScope).getAccepted());
      KJ_REQUIRE(owner.policyCompletions == 1 && owner.completedSequence == delivery->grant.invocationSequence,
          "the exported policy must belong to the delivered grant");
      receiver.reset(); KJ_REQUIRE(!budgets.take()); delivery.reset(); returned();
    }
    pumpUntil([&] { return owner.policyCreated == owner.policyDestroyed; });
    {
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver);
      auto reply = prepare(mailbox->put(selected)).wait(io.waitScope);
      KJ_REQUIRE(reply.getResult() == Result::NATIVE);
      // The RPC response only notifies; losing the receiver before consuming
      // that result must still return the unsubmitted grant exactly once.
      receiver.reset(); returned();
    }
    pumpUntil([&] { return owner.policyCreated == owner.policyDestroyed; });
    {
      auto a = ExecutionGrantHandoff::reserve(memory), b = ExecutionGrantHandoff::reserve(memory);
      KJ_REQUIRE(a.has_value() && b.has_value());
      auto selectedA = select(*a), selectedB = select(*b);
      auto pendingA = prepare(mailbox->put(selectedA));
      auto pendingB = prepare(mailbox->put(selectedB));
      auto replyA = pendingA.wait(io.waitScope), replyB = pendingB.wait(io.waitScope);
      KJ_REQUIRE(replyA.getResult() == Result::NATIVE && replyB.getResult() == Result::NATIVE);
      KJ_REQUIRE(replyA.hasControl() && replyB.hasControl());
      auto deliveryA = a->take(), deliveryB = b->take();
      KJ_REQUIRE(deliveryA.has_value() && deliveryB.has_value() &&
          deliveryA->grant.invocationSequence != deliveryB->grant.invocationSequence);
      auto finish = [&](auto& reply, uint64_t sequence) {
        auto request = reply.getControl().responseDoneRequest();
        request.setObservedAtNanos(123); request.setCompletedAtUnixMs(456);
        KJ_REQUIRE(request.send().wait(io.waitScope).getAccepted());
        KJ_REQUIRE(owner.completedSequence == sequence, "concurrent preparation paired another grant's policy");
      };
      finish(replyB, deliveryB->grant.invocationSequence);
      finish(replyA, deliveryA->grant.invocationSequence);
      KJ_REQUIRE(owner.policyCompletions == 3);
      deliveryB.reset();
      auto startB = starts.take(); auto budgetB = budgets.take();
      KJ_REQUIRE(startB.has_value() && startB->terminal && !startB->report.submitted && budgetB.has_value());
      deliveryA.reset(); returned();
    }
    pumpUntil([&] { return owner.policyCreated == owner.policyDestroyed; });
    {
      owner.failAfterReservation = true;
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver);
      const auto prior = owner.requests;
      KJ_REQUIRE(kj::runCatchingExceptions([&] {
        prepare(mailbox->put(selected)).wait(io.waitScope);
      }) != kj::none);
      KJ_REQUIRE(!receiver->take() && owner.requests == prior,
          "a failed preparation must not silently retry through compatibility");
      returned(); owner.failAfterReservation = false;
    }
    {
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver); const auto ticket = mailbox->put(selected);
      receiver.reset(); const auto prior = owner.prepared;
      KJ_REQUIRE(prepare(ticket).wait(io.waitScope).getResult() == Result::CANCELLED);
      KJ_REQUIRE(owner.prepared == prior && budgets.size() == 0, "cancelled receiver cannot start preparation");
    }
    {
      auto tiny = std::make_shared<NativeExecutionByteBudget>(ExecutionGrantHandoff::RECORD_BYTES);
      auto receiver = ExecutionGrantHandoff::reserve(tiny); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver);
      KJ_REQUIRE(prepare(mailbox->put(selected)).wait(io.waitScope).getResult() == Result::CAPACITY);
      KJ_REQUIRE(!receiver->take()); returned(); receiver.reset(); selected.reset();
      KJ_REQUIRE(tiny->snapshot() == NativeExecutionByteBudget::Totals{});
    }
    {
      NativeExecutionByteCredit occupy(policyMemory, NativeExecutionBytes::INGRESS, policyMemory->limit);
      KJ_REQUIRE(occupy.isAcquired());
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver);
      auto reply = prepare(mailbox->put(selected)).wait(io.waitScope);
      KJ_REQUIRE(reply.getResult() == Result::CAPACITY && !reply.hasControl() && !reply.hasHttp());
      KJ_REQUIRE(!receiver->take(), "policy capacity must be checked before grant publication");
      returned();
    }
    {
      owner.missingPolicy = true;
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { prepare(mailbox->put(selected)).wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(!receiver->take(), "a grant without its policy must not be published");
      returned(); owner.missingPolicy = false;
    }
    owner.hold = true;
    for (bool cancelRpc: {false, true}) {
      owner.gate = nullptr;
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver);
      const auto prior = owner.finished;
      {
        auto pending = prepare(mailbox->put(selected));
        pumpUntil([&] { return owner.gate.get() != nullptr; });
        KJ_REQUIRE(budgets.size() == 1 && owner.policyCreated == owner.policyDestroyed + 1);
        receiver.reset();
        if (!cancelRpc) {
          owner.gate->fulfill();
          KJ_REQUIRE(pending.wait(io.waitScope).getResult() == Result::CANCELLED);
        }
      }
      pumpUntil([&] { return owner.finished == prior + 1; });
      returned();
    }
    pumpUntil([&] { return owner.policyCreated == owner.policyDestroyed; });
    owner.preparedHttp = true;
    owner.hold = false;
    const auto compatibilityRequests = owner.requests;
    // A preparation that already reserved/selected a response never reruns
    // compatibility admission. Its retained state is also released on loss.
    for (unsigned mode: {0u, 1u, 2u}) {
      const auto priorDestroyed = owner.httpDestroyed;
      {
        auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
        auto selected = select(*receiver);
        auto reply = prepare(mailbox->put(selected)).wait(io.waitScope);
        KJ_REQUIRE(reply.getResult() == Result::PREPARED_HTTP && reply.hasHttp() && !reply.hasControl());
        KJ_REQUIRE(!receiver->take() && budgets.size() == 0 && starts.size() == 0);
        auto http = factory.capnpToKj(reply.getHttp());
        class Response final: public kj::HttpService::Response {
        public:
          kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr, const kj::HttpHeaders&,
              kj::Maybe<uint64_t>) override { KJ_REQUIRE(status == 202); return kj::heap<kj::NullStream>(); }
          kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_FAIL_REQUIRE("unexpected upgrade"); }
        } response;
        kj::NullStream body;
        const auto priorRequests = owner.httpRequests;
        if (mode == 0) {
          http->request(kj::HttpMethod::POST, "/prepared?one=1", headers, body, response).wait(io.waitScope);
          KJ_REQUIRE(owner.httpRequests == priorRequests + 1);
          KJ_REQUIRE(kj::runCatchingExceptions([&] {
            http->request(kj::HttpMethod::POST, "/prepared?one=1", headers, body, response).wait(io.waitScope);
          }) != kj::none && owner.httpRequests == priorRequests + 1);
        } else if (mode == 1) {
          KJ_REQUIRE(kj::runCatchingExceptions([&] {
            http->request(kj::HttpMethod::POST, "/different", headers, body, response).wait(io.waitScope);
          }) != kj::none && owner.httpRequests == priorRequests);
        } // mode2 drops the reply without invoking its HTTP capability.
        KJ_REQUIRE(owner.requests == compatibilityRequests);
      }
      pumpUntil([&] { return owner.httpDestroyed == priorDestroyed + 1; });
    }
    owner.hold = true;
    for (bool cancelRpc: {false, true}) {
      owner.gate = nullptr;
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver);
      const auto priorFinished = owner.finished, priorDestroyed = owner.httpDestroyed;
      {
        auto pending = prepare(mailbox->put(selected));
        pumpUntil([&] { return owner.gate.get() != nullptr; });
        receiver.reset();
        if (!cancelRpc) {
          owner.gate->fulfill();
          KJ_REQUIRE(pending.wait(io.waitScope).getResult() == Result::CANCELLED);
        }
      }
      pumpUntil([&] { return owner.finished == priorFinished + 1 && owner.httpDestroyed == priorDestroyed + 1; });
      KJ_REQUIRE(owner.requests == compatibilityRequests && budgets.size() == 0 && starts.size() == 0);
    }
    KJ_REQUIRE(owner.httpCreated == owner.httpDestroyed);
    KJ_REQUIRE(policyMemory->snapshot() == NativeExecutionByteBudget::Totals{});
    owner.native = true; owner.preparedHttp = false; owner.hold = false;
    // Exercise the real reverse RPC: sequential rejection/acceptance, stale
    // ticket isolation, and cancellation before/after taking the grant.
    for (unsigned mode: {0u, 1u, 2u}) {
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = select(*receiver);
      struct Attempts { unsigned calls = 0; uint64_t previous = 0; bool consumed = false; } attempts;
      class Transport final: public v1::rpc::IngressExecutionTransport::Server {
      public:
        Transport(std::shared_ptr<const SelectedIngressRequest> selected, Attempts& state, unsigned mode,
            std::function<void()> returned): selected(std::move(selected)), state(state), mode(mode), returned(std::move(returned)) {}
        kj::Promise<void> openAttempt(OpenAttemptContext context) override {
          ++state.calls;
          const auto ticket = context.getParams().getTicket();
          KJ_REQUIRE(ticket > state.previous && context.getParams().hasControl());
          if (state.previous) {
            KJ_REQUIRE(!selected->attempts->take(state.previous));
            selected->attempts->cancel(state.previous);
          }
          state.previous = ticket;
          if (mode == 1) co_await kj::Promise<void>(kj::NEVER_DONE);
          auto delivery = selected->attempts->take(ticket);
          KJ_REQUIRE(delivery.has_value() && !selected->attempts->take(ticket));
          state.consumed = true;
          if (mode == 2) co_await kj::Promise<void>(kj::NEVER_DONE);
          delivery.reset(); returned();
          KJ_REQUIRE(state.calls != 1, "fixture explicit not-executed refusal");
        }
      private:
        std::shared_ptr<const SelectedIngressRequest> selected;
        Attempts& state;
        unsigned mode;
        std::function<void()> returned;
      };
      const auto priorDestroyed = owner.policyDestroyed, priorCreated = owner.policyCreated;
      const auto retries = owner.retried;
      {
        auto request = gateway.prepareRequest(); request.setTicket(mailbox->put(selected));
        request.setTransport(kj::heap<Transport>(selected, attempts, mode, returned));
        auto pending = request.send();
        if (mode == 0) {
          auto reply = pending.wait(io.waitScope);
          KJ_REQUIRE(reply.getResult() == Result::OPENED_NATIVE && !reply.hasControl() && !reply.hasHttp());
          KJ_REQUIRE(attempts.calls == 2 && owner.retried == retries + 1 && !receiver->take());
        } else {
          pumpUntil([&] { return attempts.calls == 1 && (mode == 1 || attempts.consumed); });
        }
      }
      pumpUntil([&] { return owner.policyDestroyed - priorDestroyed == owner.policyCreated - priorCreated; });
      if (mode != 0) {
        pumpUntil([&] { return budgets.size() != 0 && starts.size() != 0; });
        returned();
        KJ_REQUIRE(owner.retried == retries, "RPC cancellation must not retry a candidate");
      }
      KJ_REQUIRE(!selected->attempts->take(attempts.previous));
    }
    pumpUntil([&] { return policyMemory->snapshot() == NativeExecutionByteBudget::Totals{}; });
    KJ_REQUIRE(mailbox->size() == 0);
  }
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{},
      "channel teardown must release metadata, handoff and execution returns");
}

// Use the production Binding gateway and reverse opener. The peer holds the
// actual ticket on either side of take, so cancellation must settle the owned
// grant and CONTROL policy without a second preparation or a stale delivery.
void bindingPreparationRpc() {
  using namespace coworkerd;
  namespace rpc = v1::rpc;
  auto memory = std::make_shared<NativeExecutionByteBudget>(1024 * 1024);
  NativeStartReports starts(memory); ExecutionBudgetReturns budgets(memory);
  {
    auto io = kj::setupAsyncIo();
    capnp::ByteStreamFactory bytes;
    kj::HttpHeaderTable::Builder builder;
    capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
    auto table = builder.build();
    OwnerService ingress(*table);
    struct State { unsigned prepared = 0, created = 0, destroyed = 0, transport = 0, props = 0; } state;
    class Owner final: public BindingPreparationOwner {
    public:
      Owner(State& state, NativeStartReports& starts, ExecutionBudgetReturns& budgets)
          : state(state), starts(starts), budgets(budgets) {}
      kj::Promise<rpc::EventDispatcher::Client> prepareBinding(
          std::shared_ptr<const SelectedIngressRequest> selected, std::shared_ptr<IngressAttemptOpener> opener,
          FallbackProps) override {
        KJ_REQUIRE(std::this_thread::get_id() == thread && selected->binding == "owned-envelope");
        const auto sequence = ++state.prepared;
        ExecutionGrant grant("binding", sequence, 11, "child", 17, "definition", "{}", false);
        grant.reportRequestLease = false;
        grant.nativeStart = starts.reserve(sequence, 11, 17);
        grant.budgetReturn = budgets.reserve("binding", sequence, 11, 17);
        KJ_REQUIRE(grant.nativeStart.has_value() && grant.budgetReturn.has_value());
        class Policy final: public IngressExecutionPolicy {
        public:
          explicit Policy(State& state): state(state) { ++state.created; }
          ~Policy() noexcept(false) { KJ_REQUIRE(std::this_thread::get_id() == thread); ++state.destroyed; }
          kj::Promise<void> watchExit() override { return kj::NEVER_DONE; }
          kj::Promise<IngressFailureResolution> failure(IngressExecutionFailure) override {
            KJ_FAIL_REQUIRE("unused Binding grant cannot report execution failure");
          }
          void responseDone(int64_t, uint64_t) override { KJ_FAIL_REQUIRE("unused Binding grant cannot finish HTTP"); }
          void lateFailure(IngressExecutionFailure, uint64_t) override { KJ_FAIL_REQUIRE("unused Binding grant"); }
        private:
          State& state;
          const std::thread::id thread = std::this_thread::get_id();
        };
        co_await opener->open({std::move(grant), kj::heap<Policy>(state)});
        co_return rpc::EventDispatcher::Client(nullptr);
      }
      void observeRpcFailure(const std::string&) override { KJ_FAIL_REQUIRE("unexpected Binding failure"); }
    private:
      State& state; NativeStartReports& starts; ExecutionBudgetReturns& budgets;
      const std::thread::id thread = std::this_thread::get_id();
    } owner(state, starts, budgets);
    auto mailbox = std::make_shared<SelectedIngressMailbox>();
    capnp::TwoPartyServer server(newSelectedIngressGateway(ingress, factory, mailbox, memory, &owner));
    auto pipe = io.provider->newTwoWayPipe(); server.accept(kj::mv(pipe.ends[0]));
    capnp::TwoPartyClient client(*pipe.ends[1]);
    auto gateway = client.bootstrap().castAs<rpc::SelectedIngress>();
    auto pumpUntil = [&](auto predicate) {
      auto& timer = io.provider->getTimer(); const auto end = timer.now() + 3 * kj::SECONDS;
      while (!predicate() && timer.now() < end) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(predicate(), "Binding handoff barrier timed out");
    };
    // mode0 completes an unused grant; mode1 cancels before take; mode2 after
    // take; mode3 cancels the caller before CONTROL can start preparation.
    for (unsigned mode: {0u, 1u, 2u, 3u}) {
      const auto priorPrepared = state.prepared, priorTransport = state.transport;
      auto receiver = ExecutionGrantHandoff::reserve(memory); KJ_REQUIRE(receiver.has_value());
      auto selected = std::make_shared<SelectedIngressRequest>();
      selected->binding = "owned-envelope"; selected->bindingRpc = true;
      selected->grantReturn = receiver->sender();
      uint64_t attemptTicket = 0;
      class Transport final: public rpc::IngressExecutionTransport::Server {
      public:
        Transport(std::shared_ptr<const SelectedIngressRequest> selected, State& state,
            unsigned mode, uint64_t& ticket): selected(std::move(selected)), state(state), mode(mode), ticket(ticket) {}
        kj::Promise<void> openAttempt(OpenAttemptContext context) override {
          ++state.transport;
          ticket = context.getParams().getTicket();
          KJ_REQUIRE(context.getParams().hasControl());
          if (mode == 1) co_await kj::Promise<void>(kj::NEVER_DONE);
          auto grant = selected->attempts->take(ticket);
          KJ_REQUIRE(grant.has_value() && !selected->attempts->take(ticket));
          KJ_REQUIRE(grant->grant.matches("binding", state.prepared, "child", 17) &&
              grant->grant.leaseGeneration == 11 && !grant->grant.reportRequestLease);
          if (mode == 2) co_await kj::Promise<void>(kj::NEVER_DONE);
        }
        kj::Promise<void> fallbackProps(FallbackPropsContext) override {
          ++state.props; KJ_FAIL_REQUIRE("local Binding props must not pass through CONTROL");
        }
      private:
        std::shared_ptr<const SelectedIngressRequest> selected;
        State& state; unsigned mode; uint64_t& ticket;
      };
      const auto outerTicket = mailbox->put(selected);
      if (mode == 3) receiver.reset();
      {
        auto request = gateway.bindingRequest(); request.setTicket(outerTicket);
        request.setTransport(kj::heap<Transport>(selected, state, mode, attemptTicket));
        auto pending = request.send();
        if (mode == 0) pending.wait(io.waitScope);
        else if (mode == 3) {
          KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(io.waitScope); }) != kj::none);
        } else {
          pumpUntil([&] { return state.transport == priorTransport + 1; });
          KJ_REQUIRE(state.created == state.destroyed + 1 && starts.size() == 1 && budgets.size() == 1);
        }
      }
      pumpUntil([&] { return state.created == state.destroyed; });
      if (mode != 3) {
        auto start = starts.take(); auto budget = budgets.take();
        KJ_REQUIRE(start.has_value() && start->terminal && !start->report.submitted && budget.has_value());
        KJ_REQUIRE(state.prepared == priorPrepared + 1 && state.transport == priorTransport + 1);
        KJ_REQUIRE(!selected->attempts->take(attemptTicket), "cancellation must retire the attempt ticket");
      } else KJ_REQUIRE(state.prepared == priorPrepared && state.transport == priorTransport);
      KJ_REQUIRE(!starts.take() && !budgets.take() && state.props == 0);
      auto stale = gateway.bindingRequest(); stale.setTicket(outerTicket);
      stale.setTransport(kj::heap<Transport>(selected, state, mode, attemptTicket));
      KJ_REQUIRE(kj::runCatchingExceptions([&] { stale.send().wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(state.prepared == priorPrepared + (mode != 3), "stale caller ticket cannot prepare twice");
    }
    KJ_REQUIRE(mailbox->size() == 0);
  }
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{},
      "Binding cancellation returns all handoff, policy and grant reservations");
}

void mailboxLifetime() {
  using namespace coworkerd;
  DeploymentInput input;
  auto deployment = DeploymentState::fromInput(input, 1, 1);
  IngressRoutingPublication publication;
  publication.publish(IngressRoutingView(deployment, nullptr));
  auto budget = std::make_shared<NativeExecutionByteBudget>(4096);
  SelectedIngressMailbox mailbox;
  std::barrier start(8), held(8);
  std::atomic<unsigned> accepted{0};
  std::vector<std::thread> threads;
  for (unsigned i = 0; i < 8; ++i) threads.emplace_back([&] {
    IngressRoutingPublication::Reader reader(publication);
    start.arrive_and_wait();
    auto request = selectIngressRequest(reader, budget, "localhost", "/", 4096);
    uint64_t id = 0;
    if (request) { ++accepted; id = mailbox.put(request); }
    held.arrive_and_wait();
    if (request) {
      KJ_REQUIRE(mailbox.take(id) == request);
      KJ_REQUIRE(mailbox.take(id) == nullptr, "a ticket cannot dispatch twice");
      mailbox.cancel(id);
    }
  });
  for (auto& thread : threads) thread.join();
  KJ_REQUIRE(accepted == 1 && mailbox.size() == 0);
  KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
  IngressRoutingPublication::Reader reader(publication);
  auto request = selectIngressRequest(reader, budget, "localhost", "/", 4096);
  auto cancelled = mailbox.put(request);
  request.reset();
  KJ_REQUIRE(mailbox.take(cancelled) == nullptr, "a cancelled sender retains no request");
  KJ_REQUIRE(budget->snapshot() == NativeExecutionByteBudget::Totals{});
}

enum class AssetExercise { NONE, ROUTE, REACQUIRE, DRAIN, CONTROL };

void stalledControl(unsigned count, bool descriptors = false, AssetExercise exercise = AssetExercise::NONE) {
  const bool assetRouting = exercise != AssetExercise::NONE;
  const bool reacquire = exercise == AssetExercise::REACQUIRE;
  const bool drainAsset = exercise == AssetExercise::DRAIN;
  constexpr size_t HELD_ASSET_BYTES = 8 * 1024 * 1024;
  using namespace coworkerd;
  auto io = kj::setupAsyncIo();
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto table = builder.build();
  OwnerService owner(*table);
  DeploymentInput input;
  auto version = std::make_shared<VersionDefinition>();
  version->workerId = "alpha/held"; version->versionId = "one";
  version->mainModule = "index.js"; version->compatibilityDate = "2026-01-01";
  if (assetRouting) {
    version->assets = true;
    version->format = "v2";
    version->assetsNotFoundHandling = "none";
  }
  version->contentHash = deploymentSha256(version->key());
  version->definitionHash = deploymentSha256(definitionEncoding(*version));
  input.versions.emplace(version->key(), version);
  input.active.emplace(version->workerId, versionPin(*version));
  input.routes.push_back({"localhost", "/", version->workerId});
  auto deployment = DeploymentState::fromInput(input, 1, 1);
  IngressRoutingPublication routing;
  routing.publish(IngressRoutingView(deployment, nullptr));
  IngressRoutingPublication::Reader reader(routing);
  KJ_REQUIRE(reader.get()->select("localhost", "/plain").kind == DeploymentState::Selection::Kind::SELECTED);
  auto sockets = std::make_shared<InvocationSocketBudget>(descriptors ? 0 : reacquire ? 1 : 64, 0);
  if (descriptors) {
    for (unsigned i = 0; i < INGRESS_REFUSAL_DESCRIPTORS; ++i) {
      KJ_REQUIRE(!sockets->pauseIngressAccept());
      KJ_REQUIRE(sockets->open(InvocationSocket::INGRESS));
    }
    KJ_REQUIRE(sockets->pauseIngressAccept(), "bound partial headers before CONTROL runs");
    for (unsigned i = 0; i < INGRESS_REFUSAL_DESCRIPTORS; ++i) sockets->close(InvocationSocket::INGRESS);
    KJ_REQUIRE(!sockets->pauseIngressAccept());
  }
  // A queued public request owns a snapshot and an HTTP client reservation.
  // There is no grant-return cell until an actual grant exists.
  const auto selectedBytes = sizeof(SelectedIngressRequest) + IngressExecutionHttp::CLIENT_BYTES;
  // Enough for one complete request including the test path and headers.
  auto memory = std::make_shared<NativeExecutionByteBudget>(selectedBytes + 512);
  class TestAssets final: public AssetReader {
  public:
    TestAssets(InvocationSocketBudget& sockets, bool reacquire, size_t bodySize)
        : sockets(sockets), reacquire(reacquire), bodySize(bodySize) {
      auto entries = std::make_shared<AssetIndex>();
      entries->byPath.emplace("/asset", CodeAsset{"/asset", deploymentSha256("asset"), "text/plain", bodySize});
      index = std::move(entries);
    }
    kj::Promise<AssetIndexRead> readAssetIndex(std::string, double) override {
      KJ_REQUIRE(sockets.waitingIngress() == 0, "asset routing must release the CONTROL wait");
      ++indexesRead;
      if (reacquire) {
        KJ_REQUIRE(sockets.open(InvocationSocket::EGRESS_CLIENT));
      }
      return AssetIndexRead{index, {}};
    }
    kj::Promise<AssetRead> readAssetBytes(std::string, double) override {
      KJ_REQUIRE(sockets.waitingIngress() == 0, "an asset hit must keep the CONTROL wait released");
      return AssetRead{bodySize == 5 ? "asset" : std::string(bodySize, 'a'), {}};
    }
    std::atomic<unsigned> indexesRead{0};
  private:
    InvocationSocketBudget& sockets;
    const bool reacquire;
    const size_t bodySize;
    SharedAssetIndex index;
  } assetReader(*sockets, reacquire, drainAsset ? HELD_ASSET_BYTES : 5);
  AssetStats assetStats;
  std::optional<ForwardingAssetConfig> assets;
  if (assetRouting) assets.emplace(ForwardingAssetConfig{assetReader, assetStats, 5000});
  owner.controlRoutes = exercise == AssetExercise::CONTROL;
  ForwardingLoops loops(*io.lowLevelProvider, owner, factory, routing,
      std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0"), count, {}, sockets, memory,
      nullptr, {}, std::nullopt, false, assets);
  auto& timer = io.provider->getTimer();
  auto running = loops.run(timer).eagerlyEvaluate(nullptr);
  if (owner.controlRoutes) {
    // The published view would serve /asset immediately. Until CONTROL
    // admits the tenant even an asset hit must remain unavailable.
    {
      auto mailbox = std::make_shared<SelectedIngressMailbox>();
      auto gateway = newSelectedIngressGateway(owner, factory, mailbox, memory);
      auto selected = captureIngressRequest(nullptr, memory, kj::HttpMethod::GET, "/asset", kj::HttpHeaders(*table));
      KJ_REQUIRE(selected != nullptr);
      auto take = gateway.takeRequest();
      take.setTicket(mailbox->put(selected));
      KJ_REQUIRE(kj::runCatchingExceptions([&] { take.send().wait(io.waitScope); }) != kj::none &&
          mailbox->size() == 0, "an unprepared request cannot be taken directly");
    }
    class Refusal final: public kj::HttpService {
    public:
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders& headers,
          kj::AsyncInputStream&, Response& response) override {
        auto out = headers.cloneShallow();
        out.clear();
        kj::StringPtr error = "STORAGE_UNAVAILABLE";
        auto body = response.send(503, "Service Unavailable", out, error.size());
        co_await body->write(error.asBytes());
      }
    };
    Refusal refusal;
    owner.controlHandler = &refusal;
    unsigned prepared = 0, dispatched = 0;
    owner.beforeConsume = [&](const auto& selected) {
      KJ_REQUIRE(sockets->waitingIngress() == 1 && selected.memory->isAcquired() &&
          !selected.selection.version, "lost reservation before gateway admission");
      ++dispatched;
    };
    owner.prepareNative = [&](auto request) -> kj::Promise<std::optional<PreparedIngressResult>> {
      KJ_REQUIRE(request->host == "localhost" && request->path == "/asset" &&
          request->http->url == "/asset?test" && request->memory->isAcquired() &&
          sockets->waitingIngress() == 1 && !request->mayServeAssets && !request->selection.version);
      if (++prepared == 2) co_return std::nullopt;
      co_return catalog::GatewayIngress::prepare(owner, std::move(request));
    };
    auto address = io.provider->getNetwork().parseAddress("127.0.0.1", loops.port()).wait(io.waitScope);
    auto get = [&](kj::StringPtr url, unsigned status, kj::StringPtr text) {
      auto connection = address->connect().wait(io.waitScope);
      auto http = kj::newHttpClient(*table, *connection);
      kj::HttpHeaders headers(*table);
      headers.setPtr(kj::HttpHeaderId::HOST, "localhost");
      auto response = timer.timeoutAfter(5 * kj::SECONDS,
          http->request(kj::HttpMethod::GET, url, headers).response).wait(io.waitScope);
      auto body = timer.timeoutAfter(5 * kj::SECONDS, response.body->readAllText(1024)).wait(io.waitScope);
      KJ_REQUIRE(response.statusCode == status && body == text, status, text, response.statusCode, body);
    };
    auto settled = [&] {
      // Reading the last response byte can precede cancellation of the
      // one-shot HTTP capability and return of its ingress memory.
      const auto deadline = timer.now() + 2 * kj::SECONDS;
      while (memory->snapshot() != NativeExecutionByteBudget::Totals{} && timer.now() < deadline)
        timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{} && !sockets->waitingIngress());
    };
    get("/__coworkerd/probe", 200, "ready");
    get("/asset?test", 503, "STORAGE_UNAVAILABLE");
    settled();
    get("/asset?test", 500, "Coworkerd execution failed");
    settled();
    KJ_REQUIRE(prepared == 2 && dispatched == 1 && !assetReader.indexesRead.load());
    owner.controlHandler = nullptr;
    // A caller can also leave while the catalog is still loading. The
    // accepting loop must cancel the preparation and return both credits.
    auto loading = kj::newPromiseAndFulfiller<void>();
    auto cancelled = kj::newPromiseAndFulfiller<void>();
    owner.prepareNative = [&](auto request) -> kj::Promise<std::optional<PreparedIngressResult>> {
      KJ_REQUIRE(request->memory->isAcquired() && sockets->waitingIngress() == 1);
      loading.fulfiller->fulfill();
      return kj::Promise<std::optional<PreparedIngressResult>>(kj::NEVER_DONE)
          .attach(kj::defer([done = kj::mv(cancelled.fulfiller)]() mutable { done->fulfill(); }));
    };
    {
      auto connection = address->connect().wait(io.waitScope);
      auto http = kj::newHttpClient(*table, *connection);
      kj::HttpHeaders headers(*table);
      headers.setPtr(kj::HttpHeaderId::HOST, "localhost");
      auto pending = http->request(kj::HttpMethod::GET, "/asset", headers).response;
      timer.timeoutAfter(5 * kj::SECONDS, kj::mv(loading.promise)).wait(io.waitScope);
    }
    timer.timeoutAfter(5 * kj::SECONDS, kj::mv(cancelled.promise)).wait(io.waitScope);
    settled();
    owner.prepareNative = {};
    owner.beforeConsume = {};
    KJ_REQUIRE(prepared == 2 && dispatched == 1 && !assetReader.indexesRead.load());
    return;
  }
  if (reacquire || drainAsset) {
    unsigned controlPosts = 0;
    owner.prepareNative = [&](auto) -> kj::Promise<std::optional<PreparedIngressResult>> {
      ++controlPosts;
      return std::optional<PreparedIngressResult>{};
    };
    auto address = io.provider->getNetwork().parseAddress("127.0.0.1", loops.port()).wait(io.waitScope);
    auto connection = address->connect().wait(io.waitScope);
    if (drainAsset) {
      const int receiveBuffer = 4096;
      connection->setsockopt(SOL_SOCKET, SO_RCVBUF, &receiveBuffer, sizeof(receiveBuffer));
    }
    auto http = kj::newHttpClient(*table, *connection);
    kj::HttpHeaders headers(*table);
    headers.setPtr(kj::HttpHeaderId::HOST, "localhost");
    auto response = timer.timeoutAfter(5 * kj::SECONDS,
        http->request(kj::HttpMethod::GET, drainAsset ? "/asset" : "/plain", headers).response).wait(io.waitScope);
    if (reacquire) {
      KJ_REQUIRE(response.statusCode == 503, "descriptor pressure raised during routing must refuse an asset miss");
      auto body = timer.timeoutAfter(5 * kj::SECONDS, response.body->readAllText(1024)).wait(io.waitScope);
      KJ_REQUIRE(body.contains("OVERLOADED") && body.contains("node descriptors"));
      KJ_REQUIRE(controlPosts == 0 && sockets->forwardingIngressInFlight() == 0,
          "refusal on reacquisition must never post to CONTROL or retain an ingress credit");
      sockets->close(InvocationSocket::EGRESS_CLIENT);
      return;
    }

    KJ_REQUIRE(response.statusCode == 200);
    KJ_IF_SOME(length, response.body->tryGetLength()) { KJ_REQUIRE(length == HELD_ASSET_BYTES); }
    sockets->beginIngressDrain();
    loops.beginDrain();
    loops.stopAccepting();
    auto closing = loops.drain();
    KJ_REQUIRE(!closing.poll(io.waitScope), "the asset response is held by the client");
    KJ_REQUIRE(sockets->waitingIngress() == 0 && sockets->forwardingIngressInFlight() == 1,
        "drain must count a held asset response with no CONTROL wait");
    // Signal the same cutoff the node sends at its drain deadline. The client
    // still does not consume its body, so only a cutoff can finish the drain.
    loops.cutIngressAssets();
    timer.timeoutAfter(2 * kj::SECONDS, kj::mv(closing)).wait(io.waitScope);
    KJ_REQUIRE(controlPosts == 0 && sockets->ingressAssetsCut() == 1 && sockets->forwardingIngressInFlight() == 0,
        "the deadline must cut the held response and release its ingress credit");
    return;
  }
  if (assetRouting) {
    owner.prepareNative = [](auto) -> kj::Promise<std::optional<PreparedIngressResult>> {
      KJ_FAIL_REQUIRE("an asset hit must not call CONTROL");
    };
    {
      auto address = io.provider->getNetwork().parseAddress("127.0.0.1", loops.port()).wait(io.waitScope);
      auto connection = address->connect().wait(io.waitScope);
      auto http = kj::newHttpClient(*table, *connection);
      kj::HttpHeaders headers(*table);
      headers.setPtr(kj::HttpHeaderId::HOST, "localhost");
      auto response = timer.timeoutAfter(5 * kj::SECONDS,
          http->request(kj::HttpMethod::GET, "/asset", headers).response).wait(io.waitScope);
      KJ_REQUIRE(response.statusCode == 200, "the asset hit must answer locally");
      auto body = timer.timeoutAfter(5 * kj::SECONDS, response.body->readAllText(64)).wait(io.waitScope);
      KJ_REQUIRE(body == "asset");
    }
    const auto deadline = timer.now() + 5 * kj::SECONDS;
    while (memory->snapshot() != NativeExecutionByteBudget::Totals{} && timer.now() < deadline)
      timer.afterDelay(1 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{});
    owner.prepareNative = {};
  }
  std::promise<unsigned> refused;
  auto seen = refused.get_future();
  std::promise<void> snapshot;
  auto release = snapshot.get_future();
  std::thread client([&] {
    std::vector<kj::OwnFd> connections;
    std::vector<pollfd> waiting;
    try {
      for (unsigned i = 0; i < 8; ++i) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        KJ_REQUIRE(fd >= 0);
        kj::OwnFd owned(fd);
        sockaddr_in target{}; target.sin_family = AF_INET;
        target.sin_port = htons(loops.port()); target.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        KJ_REQUIRE(connect(fd, reinterpret_cast<sockaddr*>(&target), sizeof(target)) == 0);
        const std::string text = "GET /plain HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        KJ_REQUIRE(send(fd, text.data(), text.size(), 0) == text.size());
        connections.push_back(kj::mv(owned)); waiting.push_back({fd, POLLIN, 0});
        if (i == 0 && !descriptors) {
          // Establish one fully selected pending request before the burst.
          // Otherwise simultaneous prepaid reservations can all be refused
          // before any metadata fits, which is also bounded but a different case.
          const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
          const auto selectionWaiting = [&] {
            if (assetRouting && (assetReader.indexesRead.load() != 2 || sockets->waitingIngress() != 1)) return false;
            return memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::INGRESS)] >= selectedBytes;
          };
          while (!selectionWaiting() && std::chrono::steady_clock::now() < until)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
          KJ_REQUIRE(selectionWaiting(), "a miss that reaches CONTROL must acquire one wait credit");
        }
      }
      const unsigned expected = descriptors ? 8 : 7;  // One selection and its prepaid policy client fit.
      std::vector<std::string> replies(waiting.size());
      unsigned count = 0;
      const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (count < expected) {
        KJ_REQUIRE(std::chrono::steady_clock::now() < until);
        KJ_REQUIRE(poll(waiting.data(), waiting.size(), 1000) >= 0);
        for (size_t i = 0; i < waiting.size(); ++i) {
          auto& fd = waiting[i];
          if (!(fd.revents & (POLLIN | POLLHUP))) continue;
          char buffer[2048]; const auto size = recv(fd.fd, buffer, sizeof(buffer), 0);
          KJ_REQUIRE(size >= 0);
          KJ_REQUIRE(size != 0, "refusal response closed before its complete body");
          replies[i].append(buffer, size);
          const auto& reply = replies[i];
          const auto bodyAt = reply.find("\r\n\r\n");
          if (bodyAt == std::string::npos) continue;
          KJ_REQUIRE(reply.starts_with("HTTP/1.1 503"));
          auto header = reply.substr(0, bodyAt);
          for (auto& c : header) c = std::tolower(static_cast<unsigned char>(c));
          KJ_REQUIRE(header.find("x-coworkerd-forwarding-loop:") == std::string::npos,
              "ordinary listeners must not add the affinity test header");
          const auto lengthAt = header.find("content-length:");
          KJ_REQUIRE(lengthAt != std::string::npos);
          const auto length = std::stoul(header.substr(lengthAt + 15));
          if (reply.size() < bodyAt + 4 + length) continue;
          const auto body = reply.substr(bodyAt + 4, length);
          InvocationRejection rejection{503, "OVERLOADED",
              descriptors ? "node descriptors" : "node ingress memory"};
          rejection.notExecuted = rejection.retryable = true;
          auto prefix = rejection.jsonWithReason(rejection.reason); prefix.pop_back();
          KJ_REQUIRE(body.starts_with(prefix + ",\"error\":\"execution rejected before start\""));
          for (const auto* field : {"observedAtUnixMs", "expiresAtMonotonicMs"}) {
            const auto key = std::string("\"") + field + "\":";
            const auto at = body.find(key);
            KJ_REQUIRE(at != std::string::npos && std::stod(body.substr(at + key.size())) > 0);
          }
          fd.fd = -1; ++count;
        }
      }
      // Keep the selected client open until CONTROL has taken its snapshot.
      refused.set_value(count);
      release.wait();
    } catch (...) { refused.set_exception(std::current_exception()); }
  });
  // No KJ wait here: the control owner cannot consume any selected request.
  const bool ready = seen.wait_for(std::chrono::seconds(8)) == std::future_status::ready;
  sockets->beginIngressDrain();
  const auto waiting = sockets->waitingIngress();
  snapshot.set_value();
  client.join();
  KJ_REQUIRE(ready, "a stalled owner must not prevent bounded ingress refusal");
  const auto refusedCount = seen.get();
  KJ_REQUIRE(waiting == (descriptors ? 0 : 1), "drain must see the request waiting for CONTROL", waiting);
  IngressWait late(sockets);
  KJ_REQUIRE(sockets->waitingIngress() <= waiting, "a new arrival cannot extend drain");
  KJ_REQUIRE(refusedCount == (descriptors ? 8 : 7));
  KJ_REQUIRE(owner.forwardingRefusals == 0, "only the control owner folds the counters");
  const auto peak = memory->peak()[static_cast<size_t>(NativeExecutionBytes::INGRESS)];
  KJ_REQUIRE((descriptors ? peak == 0 : (peak >= sizeof(SelectedIngressRequest) && peak <= memory->limit)));
  // Check both periodic collection without a later request and the final drain flush.
  if (descriptors) {
    io.provider->getTimer().afterDelay(150 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(owner.forwardingRefusals == refusedCount);
  }
  loops.beginDrain(); loops.stopAccepting(); loops.drain().wait(io.waitScope);
  KJ_REQUIRE(owner.forwardingRefusals == refusedCount);
  io.provider->getTimer().afterDelay(150 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(owner.forwardingRefusals == refusedCount, "an exchanged count must not be observed twice");
  KJ_REQUIRE(sockets->waitingIngress() == 0, "cancellation returns the wait credit");
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{},
      "cancellation and drain must return all pending selection credits");
}

// Deliberately keep placement accounting and the backend open after the
// native receipt. A 204 must reach the client while both are still waiting.
struct LocalReceipt {
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& table;
  kj::PromiseFulfillerPair<void> placement = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> backend = kj::newPromiseAndFulfiller<void>();
  unsigned opens = 0, accepted = 0, calls = 0, completions = 0, failures = 0, retired = 0;
  uint64_t wall = 0;
  std::shared_ptr<coworkerd::IngressAttemptMailbox> revoke;

  using SocketOwner = coworkerd::v1::rpc::IngressExecutionControl::AcceptingWebSocket::Client;
  struct Upgrade {
    bool useRpc;
    std::function<void(std::string)> close;
    kj::Maybe<SocketOwner> owner;
    std::shared_ptr<coworkerd::WebSocketPolicyReports> reports;
    bool closed = false;
    bool holdResult = false;
  };
  std::optional<Upgrade> upgrade;
  std::shared_ptr<coworkerd::native::BulkTransport> bulk;

  struct Policy final: coworkerd::IngressExecutionPolicy {
    explicit Policy(LocalReceipt& state): state(state) {}
    ~Policy() noexcept(false) override { ++state.retired; }
    kj::Promise<void> watchExit() override { return kj::NEVER_DONE; }
    kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure) override {
      KJ_FAIL_REQUIRE("an accepted execution cannot be refused");
    }
    void responseDone(int64_t at, uint64_t wall) override {
      KJ_REQUIRE(at >= 0 && wall > 0 && !state.completions);
      ++state.completions;
      state.wall = wall;
    }
    void lateFailure(coworkerd::IngressExecutionFailure value, uint64_t wall) override {
      KJ_REQUIRE(state.completions == 1 && wall == state.wall && value.responseStatus == 204);
      ++state.failures;
    }
    std::optional<coworkerd::OpenedAcceptingWebSocket> tryOpenOrdinary(
        kj::StringPtr, std::function<void(std::string)> close) override {
      KJ_REQUIRE(state.upgrade.has_value() && !state.upgrade->close);
      if (state.upgrade->useRpc) return {};
      state.upgrade->close = std::move(close);
      return coworkerd::OpenedAcceptingWebSocket{"stop-fixture"};
    }
    coworkerd::OpenedAcceptingWebSocket openWebSocket(kj::StringPtr, SocketOwner owner, std::string_view) override {
      KJ_REQUIRE(state.upgrade.has_value() && state.upgrade->useRpc && !state.upgrade->close);
      state.upgrade->owner = kj::mv(owner);
      return {"stop-fixture"};
    }
    void webSocketProgress(coworkerd::WebSocketPolicyReports::Progress progress) override {
      if (progress.closed) state.upgrade->closed = true;
    }
    LocalReceipt& state;
  };
  struct Http final: kj::HttpService {
    explicit Http(LocalReceipt& state): state(state) {}
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
        kj::AsyncInputStream&, Response& response) override {
      ++state.calls;
      if (state.upgrade) {
        auto socket = response.acceptWebSocket(kj::HttpHeaders(state.table));
        auto message = co_await socket->receive();
        KJ_REQUIRE(message.is<kj::String>());
        co_await socket->send(message.get<kj::String>().asPtr());
        auto stop = co_await socket->receive();
        KJ_REQUIRE(stop.is<kj::WebSocket::Close>());
        auto& close = stop.get<kj::WebSocket::Close>();
        if (state.upgrade->holdResult) {
          KJ_REQUIRE(close.code == 1000 && close.reason == "client finished");
          // A half-open Worker can still send. Its reply and the final RPC result
          // are independently gated so an ingress-generated echo cannot pass.
          co_await socket->send(kj::StringPtr("last reply").asArray());
          co_await state.placement.promise;
          co_await socket->close(3001, "Worker accepted the final message");
          co_await state.backend.promise;
          co_return;
        }
        co_await socket->close(close.code, close.reason);
        co_return;
      }
      response.send(204, "No Content", kj::HttpHeaders(state.table), uint64_t(0));
      co_await state.backend.promise;
      KJ_FAIL_REQUIRE("fixture late backend failure");
    }
    LocalReceipt& state;
  };
  struct Session final: coworkerd::v1::rpc::NativeExecutionSession::Server {
    explicit Session(LocalReceipt& state): state(state) {}
    kj::Promise<void> open(OpenContext context) override {
      ++state.opens;
      if (state.revoke) {
        // CONTROL wins the cutoff just before this native receipt.
        KJ_REQUIRE(state.revoke->endPlacement());
      }
      auto result = context.getResults().initResult();
      result.setAttempt(context.getParams().getAttempt());
      auto http = state.factory.kjToCapnp(kj::heap<Http>(state));
      // A typed Upgrade uses the native message protocol on both socket legs.
      if (state.upgrade) http = kj::heap<coworkerd::native::HttpBridge>(
          kj::mv(http), state.bulk, coworkerd::native::HttpSide::EXECUTOR);
      result.initPrepared().setHttp(kj::mv(http));
      return kj::READY_NOW;
    }
    kj::Promise<void> observeDrain(ObserveDrainContext) override { return kj::NEVER_DONE; }
    LocalReceipt& state;
  };
  kj::Promise<void> serve(kj::ConnectionReceiver& listener) {
    namespace rpc = coworkerd::v1::rpc;
    auto stream = co_await listener.accept();
    kj::byte byte;
    co_await stream->read(kj::arrayPtr(&byte, 1));
    KJ_REQUIRE(byte == 'S');
    std::string json;
    for (;;) {
      co_await stream->read(kj::arrayPtr(&byte, 1));
      if (byte == '\n') break;
      KJ_REQUIRE(json.size() < 4096);
      json.push_back(byte);
    }
    capnp::MallocMessageBuilder preface, reply;
    auto offer = preface.initRoot<rpc::NativeExecutionRegistration>();
    capnp::JsonCodec().decode(kj::arrayPtr(json.data(), json.size()), offer);
    reply.setRoot(offer.getEndpoint().asReader());
    auto endpoint = reply.getRoot<rpc::NativeExecutionEndpoint>();
    endpoint.setExecutionOwner(1);
    endpoint.setExecutionIncarnation(2);
    endpoint.setSessionIncarnation(3);
    co_await stream->write(kj::StringPtr("A").asBytes());
    co_await capnp::writeMessage(*stream, reply);
    if (upgrade) bulk = std::make_shared<coworkerd::native::BulkTransport>(stream->getFd(),
        [](size_t bytes, bool) -> kj::Own<void> { return kj::heap<size_t>(bytes); });
    capnp::TwoPartyServer server(rpc::NativeExecutionSession::Client(kj::heap<Session>(*this)));
    co_await server.accept(*stream);
  }
};

void test(unsigned count) {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto& network = io.provider->getNetwork();

  kj::HttpHeaderTable::Builder builder;
  auto loopHeader = builder.add("X-Coworkerd-Forwarding-Loop");
  capnp::ByteStreamFactory bytes;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto table = builder.build();
  OwnerService owner(*table);
  auto sockets = std::make_shared<coworkerd::InvocationSocketBudget>(8, 2);
  coworkerd::DeploymentInput input;
  auto version = std::make_shared<coworkerd::VersionDefinition>();
  version->workerId = "alpha/root"; version->versionId = "one";
  version->mainModule = "index.js"; version->compatibilityDate = "2026-01-01";
  version->contentHash = coworkerd::deploymentSha256(version->key());
  version->definitionHash = coworkerd::deploymentSha256(coworkerd::definitionEncoding(*version));
  input.versions.emplace(version->key(), version);
  input.active.emplace(version->workerId, coworkerd::versionPin(*version));
  input.routes.push_back({"localhost", "/", version->workerId});
  auto deployment = coworkerd::DeploymentState::fromInput(input, 1, 1);
  coworkerd::TenantView tenants;
  coworkerd::TenantRecord tenant;
  tenant.name = "alpha";
  tenants.update({{"alpha", tenant}}, 1, true);
  coworkerd::IngressRoutingPublication routing;
  routing.publish(coworkerd::IngressRoutingView(deployment, &tenants));
  owner.deployment = &deployment; owner.tenants = &tenants;
  auto memory = std::make_shared<coworkerd::NativeExecutionByteBudget>(1024 * 1024);
  coworkerd::ForwardingLoops forwarding(*io.lowLevelProvider, owner, factory, routing,
      std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0"), count, {}, sockets, memory,
      nullptr, {}, std::nullopt, true);
  KJ_REQUIRE(forwarding.port() != 0);
  auto address = network.parseAddress("127.0.0.1", forwarding.port()).wait(io.waitScope);
  auto loopFailure = forwarding.run(timer).eagerlyEvaluate(nullptr);
  auto waitForSettlement = [&](const unsigned& completed) {
    const auto deadline = timer.now() + 5 * kj::SECONDS;
    while (completed == 0 && timer.now() < deadline) timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
  };
  kj::HttpHeaders headers(*table);
  headers.setPtr(kj::HttpHeaderId::HOST, "localhost");
  std::set<unsigned> seen;
  {
    owner.prepareNative = [](auto) -> kj::Promise<std::optional<coworkerd::PreparedIngressResult>> {
      return KJ_EXCEPTION(FAILED, "private fixture detail");
    };
    auto socket = address->connect().wait(io.waitScope);
    auto client = kj::newHttpClient(*table, *socket);
    auto result = client->request(kj::HttpMethod::GET, "/prepare-fails", headers).response.wait(io.waitScope);
    auto text = result.body->readAllText(1024).wait(io.waitScope);
    KJ_REQUIRE(result.statusCode == 500 && text == "Coworkerd execution failed",
        "escaping preparation errors must use the fixed public response");
    owner.prepareNative = {};
  }
  {
    // Exercise the real listener's native branch without launching a kernel:
    // invalid local port syntax fails before a native connection/submission.
    // CONTROL must see the unused grant returns before classifying that error.
    struct State { unsigned failures = 0, completions = 0, destroyed = 0, watched = 0, stopped = 0; } state;
    coworkerd::NativeStartReports starts(memory);
    coworkerd::ExecutionBudgetReturns budgets(memory);
    class Refusal final: public kj::HttpService {
    public:
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders& headers,
          kj::AsyncInputStream&, Response& response) override {
        auto out = response.send(503, "Service Unavailable", headers, uint64_t(19));
        co_await out->write(kj::StringPtr("native-open-refused").asBytes());
      }
    };
    class Policy final: public coworkerd::IngressExecutionPolicy {
    public:
      Policy(State& state, coworkerd::NativeStartReports& starts, coworkerd::ExecutionBudgetReturns& budgets)
          : state(state), starts(starts), budgets(budgets), thread(std::this_thread::get_id()) {}
      ~Policy() noexcept(false) {
        KJ_REQUIRE(thread == std::this_thread::get_id() && state.stopped > state.destroyed);
        ++state.destroyed;
      }
      kj::Promise<void> watchExit() override {
        KJ_REQUIRE(thread == std::this_thread::get_id());
        ++state.watched;
        return kj::Promise<void>(kj::NEVER_DONE).attach(kj::defer([this] {
          KJ_REQUIRE(thread == std::this_thread::get_id());
          ++state.stopped;
        }));
      }
      kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure failure) override {
        KJ_REQUIRE(thread == std::this_thread::get_id() && failure.opening && failure.responseStatus == 0);
        auto start = starts.take(); auto budget = budgets.take();
        KJ_REQUIRE(start.has_value() && start->terminal && !start->report.submitted && budget.has_value());
        KJ_REQUIRE(!starts.take() && !budgets.take()); ++state.failures;
        return coworkerd::IngressFailureResolution{kj::heap<Refusal>()};
      }
      void responseDone(int64_t at, uint64_t wall) override {
        KJ_REQUIRE(thread == std::this_thread::get_id() && at >= 0 && wall != 0); ++state.completions;
      }
      void lateFailure(coworkerd::IngressExecutionFailure, uint64_t) override { KJ_FAIL_REQUIRE("unexpected late failure"); }
    private:
      State& state;
      coworkerd::NativeStartReports& starts;
      coworkerd::ExecutionBudgetReturns& budgets;
      std::thread::id thread;
    };
    owner.prepareNative = [&](auto selected) -> kj::Promise<std::optional<coworkerd::PreparedIngressResult>> {
      KJ_REQUIRE(selected->http->url == "/native-refused" && !selected->grantReturn,
          "the public handoff must not allocate a second grant receiver");
      coworkerd::ExecutionGrant grant("fixture", 1, 2, "fixture", 3, "hash", "{}", false);
      grant.nativeStart = starts.reserve(1, 2, 3); grant.budgetReturn = budgets.reserve("fixture", 1, 2, 3);
      grant.destination = std::make_shared<coworkerd::ExecutionDestination>("fixture", 3, "127.0.0.1:invalid");
      auto epoch = std::make_shared<coworkerd::ExecutionIncarnationPublication>(); epoch->publish("fixture");
      grant.nodeIncarnation = std::move(epoch);
      return std::optional<coworkerd::PreparedIngressResult>(coworkerd::PreparedIngressExecution{
          std::move(grant), kj::heap<Policy>(state, starts, budgets)});
    };
    auto socket = address->connect().wait(io.waitScope);
    auto client = kj::newHttpClient(*table, *socket);
    auto response = client->request(kj::HttpMethod::GET, "/native-refused", headers).response.wait(io.waitScope);
    KJ_REQUIRE(response.statusCode == 503);
    KJ_REQUIRE(response.body->readAllText(64).wait(io.waitScope) == "native-open-refused");
    const auto end = timer.now() + 5 * kj::SECONDS;
    while (state.destroyed == 0 && timer.now() < end) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(state.failures == 1 && state.completions == 1 && state.destroyed == 1,
        "native preparation, refusal and cleanup must return to CONTROL exactly once");
    unsigned attempts = 0;
    owner.prepareAttempts = [&](auto selected, coworkerd::IngressAttemptOpener& opener)
        -> kj::Promise<std::optional<coworkerd::PreparedIngressResult>> {
      for (unsigned i = 0; i < 2; ++i) {
        auto prepared = co_await owner.prepareNative(selected);
        bool failed = false;
        try { co_await opener.open(std::move(std::get<coworkerd::PreparedIngressExecution>(*prepared))); }
        catch (const kj::Exception&) { failed = true; }
        KJ_REQUIRE(failed);
        auto start = starts.take(); auto budget = budgets.take();
        KJ_REQUIRE(start.has_value() && start->terminal && !start->report.submitted && budget.has_value());
        KJ_REQUIRE(!starts.take() && !budgets.take());
        ++attempts;
      }
      co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressHttp{kj::heap<Refusal>()});
    };
    auto retrySocket = address->connect().wait(io.waitScope);
    auto retryClient = kj::newHttpClient(*table, *retrySocket);
    auto retried = retryClient->request(kj::HttpMethod::GET, "/native-refused", headers).response.wait(io.waitScope);
    KJ_REQUIRE(retried.statusCode == 503 && retried.body->readAllText(64).wait(io.waitScope) == "native-open-refused");
    const auto retriesEnd = timer.now() + 5 * kj::SECONDS;
    while (state.destroyed < 3 && timer.now() < retriesEnd) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(attempts == 2 && state.destroyed == 3 && state.failures == 1 && state.completions == 1,
        "placement retries belong to CONTROL, not the per-attempt HTTP failure classifier");
    KJ_REQUIRE(state.watched == 3 && state.stopped == 3, "one independently cancelled watch per attempt");
    unsigned placing = 0, placementCancelled = 0;
    owner.prepareAttempts = [&](auto selected, coworkerd::IngressAttemptOpener&)
        -> kj::Promise<std::optional<coworkerd::PreparedIngressResult>> {
      ++placing;
      return kj::Promise<std::optional<coworkerd::PreparedIngressResult>>(kj::NEVER_DONE)
          .attach(kj::defer([selected, &placementCancelled] {
        KJ_REQUIRE(selected->releasedAtNanos->load(std::memory_order_acquire) >= 0,
            "CONTROL cancellation must observe the accepting owner's prior release timestamp");
        ++placementCancelled;
      }));
    };
    {
      auto pendingSocket = address->connect().wait(io.waitScope);
      auto pendingClient = kj::newHttpClient(*table, *pendingSocket);
      auto pending = pendingClient->request(kj::HttpMethod::GET, "/native-refused", headers).response;
      waitForSettlement(placing); KJ_REQUIRE(placing == 1);
    }
    waitForSettlement(placementCancelled); KJ_REQUIRE(placementCancelled == 1);
    owner.prepareAttempts = {}; owner.prepareNative = {};
  }
  // Bounded functional requests on fresh sockets. Each socket also proves
  // affinity through a HEAD and POST on its one HTTP connection.
  for (unsigned i = 0; i < 96 && seen.size() != count; ++i) {
    auto socket = address->connect().wait(io.waitScope);
    auto client = kj::newHttpClient(*table, *socket);
    auto head = client->request(kj::HttpMethod::HEAD, "/plain", headers).response.wait(io.waitScope);
    KJ_REQUIRE(head.statusCode == 200);
    const std::string first = KJ_ASSERT_NONNULL(head.headers->get(loopHeader)).cStr();
    const auto loop = kj::StringPtr(first.c_str()).parseAs<unsigned>();
    KJ_REQUIRE(loop < count);
    KJ_REQUIRE(head.body->readAllText(64).wait(io.waitScope).size() == 0);
    seen.insert(loop);
    const auto text = kj::str("upload ", i);
    auto request = client->request(kj::HttpMethod::POST, "/echo", headers, text.size());
    request.body->write(text.asBytes()).wait(io.waitScope);
    request.body = nullptr;
    auto response = request.response.wait(io.waitScope);
    KJ_REQUIRE(response.statusCode == 200);
    KJ_REQUIRE(KJ_ASSERT_NONNULL(response.headers->get(loopHeader)) == first.c_str());
    KJ_REQUIRE(response.body->readAllText(64).wait(io.waitScope) == text);
  }
#ifdef __linux__
  KJ_REQUIRE(seen.size() == count, "every reuse-port listener must serve traffic", count, seen.size());
#endif
  {
    auto socket = address->connect().wait(io.waitScope);
    auto client = kj::newHttpClient(*table, *socket);
    auto response = client->request(kj::HttpMethod::GET, "/stream", headers).response.wait(io.waitScope);
    char data[6] = {};
    KJ_REQUIRE(response.statusCode == 200 && response.body->tryRead(data, 5, 5).wait(io.waitScope) == 5);
    KJ_REQUIRE(kj::StringPtr(data, 5) == "first");
  }
  waitForSettlement(owner.cancelled);
  KJ_REQUIRE(owner.cancelled == 1, "the owner must observe cancellation of the streaming request");

  {
    auto socket = address->connect().wait(io.waitScope);
    TestEntropy entropy;
    auto client = kj::newHttpClient(*table, *socket, {.entropySource = entropy});
    auto response = client->openWebSocket("/socket", headers).wait(io.waitScope);
    KJ_REQUIRE(response.statusCode == 101 && response.headers->get(loopHeader) != kj::none);
    auto& webSocket = *response.webSocketOrBody.get<kj::Own<kj::WebSocket>>();
    webSocket.send(kj::StringPtr("echo").asArray()).wait(io.waitScope);
    auto echo = webSocket.receive().wait(io.waitScope);
    KJ_REQUIRE(echo.get<kj::String>() == "echo");
    auto close = webSocket.receive().wait(io.waitScope);
    const auto& details = close.get<kj::WebSocket::Close>();
    KJ_REQUIRE(details.code == 1000 && details.reason == "owner close");
    webSocket.close(details.code, details.reason).wait(io.waitScope);
    waitForSettlement(owner.settledSockets);
    KJ_REQUIRE(owner.settledSockets == 1, "the owner must receive the WebSocket close reply");
  }

  checkLateFailure(*address, *table, headers, io.waitScope, owner);

  // The callback is on the control owner, after the other loop selected and
  // retained its version. Change live authority before the owner consumes it.
  uint64_t revision = 1;
  auto refusedAfterSelection = [&](bool deleteWorker) {
    bool observed = false;
    owner.beforeConsume = [&](const coworkerd::SelectedIngressRequest& selected) {
      KJ_REQUIRE(selected.selection.version->key() == version->key());
      observed = true;
      if (deleteWorker) {
        deployment.apply({{coworkerd::deploymentActiveKey(version->workerId), std::nullopt}}, false, ++revision);
      } else {
        tenant.status = "deleting";
        tenants.update({{"alpha", tenant}}, ++revision, true);
      }
    };
    auto socket = address->connect().wait(io.waitScope);
    auto client = kj::newHttpClient(*table, *socket);
    auto response = client->request(kj::HttpMethod::GET, "/plain", headers).response.wait(io.waitScope);
    KJ_REQUIRE(observed && response.statusCode == 503, observed, response.statusCode, deleteWorker);
    KJ_REQUIRE(response.body->readAllText(128).wait(io.waitScope) ==
        (deleteWorker ? "WORKER_INVALID" : "TENANT_UNAVAILABLE"));
    owner.beforeConsume = {};
    deployment = coworkerd::DeploymentState::fromInput(input, ++revision, 1);
    tenant.status = "active";
    tenants.update({{"alpha", tenant}}, ++revision, true);
  };
  refusedAfterSelection(true);
  refusedAfterSelection(false);

  auto nextVersion = std::make_shared<coworkerd::VersionDefinition>(*version);
  nextVersion->versionId = "two";
  nextVersion->definitionHash = coworkerd::deploymentSha256(coworkerd::definitionEncoding(*nextVersion));
  unsigned publications = 0;
  owner.beforeConsume = [&](const coworkerd::SelectedIngressRequest& selected) {
    KJ_REQUIRE(sockets->waitingIngress() == 1, "compatibility keeps the wait through the second RPC");
    if (publications++ == 0) {
      input.versions.emplace(nextVersion->key(), nextVersion);
      input.active[version->workerId] = coworkerd::versionPin(*nextVersion);
      deployment = coworkerd::DeploymentState::fromInput(input, ++revision, 1);
      routing.publish(coworkerd::IngressRoutingView(deployment, &tenants));
      KJ_REQUIRE(selected.selection.version->key() == version->key());
      KJ_REQUIRE(selected.selection.pins->at(version->workerId).versionId == "one");
    } else {
      KJ_REQUIRE(selected.selection.version->key() == nextVersion->key());
      KJ_REQUIRE(selected.selection.pins->at(version->workerId).versionId == "two");
    }
  };
  for (unsigned i = 0; i < 2; ++i) {
    auto socket = address->connect().wait(io.waitScope);
    auto client = kj::newHttpClient(*table, *socket);
    auto response = client->request(kj::HttpMethod::GET, "/plain", headers).response.wait(io.waitScope);
    KJ_REQUIRE(response.statusCode == 200);
    KJ_REQUIRE(response.body->readAllText(64).wait(io.waitScope) == "ready");
  }
  KJ_REQUIRE(publications == 2 && sockets->waitingIngress() == 0);
  owner.beforeConsume = {};



  auto idle = address->connect().wait(io.waitScope);
  auto client = kj::newHttpClient(*table, *idle);
  auto response = client->request(kj::HttpMethod::GET, "/plain", headers).response.wait(io.waitScope);
  KJ_REQUIRE(response.body->readAllText(64).wait(io.waitScope) == "ready");
  using coworkerd::InvocationSocket;
  const auto live = sockets->snapshot();
  KJ_REQUIRE(live.owned(InvocationSocket::INGRESS) >= 1 && live.acceptedFromReserve >= 1,
      "a live client on the forwarding loop shares the control loop's budget");
  KJ_REQUIRE(sockets->open(InvocationSocket::NATIVE));
  KJ_REQUIRE(sockets->snapshot().owned(InvocationSocket::NATIVE) == 1,
      "the descriptor ledger includes native sockets created alongside forwarded clients");
  forwarding.beginDrain();
  forwarding.stopAccepting();
  forwarding.drain().wait(io.waitScope);
  char byte;
  KJ_REQUIRE(idle->tryRead(&byte, 1, 1).wait(io.waitScope) == 0, "drain closes the idle connection");
  const auto drained = sockets->snapshot();
  KJ_REQUIRE(drained.owned(InvocationSocket::INGRESS) == 0 && drained.acceptedFromReserve == 0,
      "drain retires all forwarded stream credits");
  KJ_REQUIRE(drained.owned(InvocationSocket::NATIVE) == 1);
  sockets->close(InvocationSocket::NATIVE);
  KJ_REQUIRE(sockets->snapshot().remaining == sockets->limit);
  KJ_REQUIRE(kj::runCatchingExceptions([&] { address->connect().wait(io.waitScope); }) != kj::none,
      "draining must close all public listeners");
  KJ_REQUIRE(!loopFailure.poll(io.waitScope), "the loops should stay available to drain until shutdown");
  {
    // A native registration is still waiting for its peer. Exercise exit
    // notification and loop teardown with the grant already in flight.
    coworkerd::NativeStartReports starts(memory);
    coworkerd::ExecutionBudgetReturns budgets(memory);
    auto nativeListener = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    auto exit = kj::newPromiseAndFulfiller<void>();
    unsigned stopped = 0;
    class PendingPolicy final: public coworkerd::IngressExecutionPolicy {
    public:
      PendingPolicy(kj::Promise<void> exit, unsigned& stopped): exit(kj::mv(exit)), stopped(stopped) {}
      kj::Promise<void> watchExit() override {
        return exit.attach(kj::defer([this] { ++stopped; }));
      }
      kj::Promise<void> exit;
      unsigned& stopped;
      kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure) override {
        return coworkerd::IngressFailureResolution{};
      }
      void responseDone(int64_t, uint64_t) override {}
      void lateFailure(coworkerd::IngressExecutionFailure, uint64_t) override {}
    };
    auto grantFor = [&](uint port) {
      const auto descriptor = kj::str("{\"workerId\":\"alpha/root\",\"versionId\":\"one\","
          "\"definitionHash\":\"hash\",\"invocationId\":\"stop-fixture\",\"rootSelection\":{},"
          "\"rootPlan\":{\"versionFingerprint\":\"revision\"},\"lease\":{\"expiresAtMonotonicMs\":",
          coworkerd::monotonicTimeMs() + 30000, "}}");
      coworkerd::ExecutionGrant grant("stop-fixture", 1, 2, "fixture", 3, "hash", descriptor.cStr(), false);
      grant.nativeStart = starts.reserve(1, 2, 3);
      grant.budgetReturn = budgets.reserve("stop-fixture", 1, 2, 3);
      grant.clientState = coworkerd::ExecutionClientState::reserve(memory, grant.nativeStart->identity());
      grant.destination = std::make_shared<coworkerd::ExecutionDestination>("fixture", 3,
          "127.0.0.1:" + std::to_string(port));
      auto epoch = std::make_shared<coworkerd::ExecutionIncarnationPublication>(); epoch->publish("fixture");
      grant.nodeIncarnation = epoch;
      return grant;
    };
    auto stopping = std::make_unique<coworkerd::ForwardingLoops>(*io.lowLevelProvider, owner, factory,
        routing, std::make_unique<coworkerd::NodeListenPlan>(io, "127.0.0.1:0"),
        count, coworkerd::ServerConfig::TcpKeepalive{}, sockets, memory);
    auto endpoint = network.parseAddress("127.0.0.1", stopping->port()).wait(io.waitScope);
    enum class Receipt { ACCEPT, REVOKE, THROW_AFTER_ACCEPT };
    for (auto outcome: {Receipt::ACCEPT, Receipt::REVOKE, Receipt::THROW_AFTER_ACCEPT}) {
      const bool revoke = outcome == Receipt::REVOKE;
      const bool throwAfterReceipt = outcome == Receipt::THROW_AFTER_ACCEPT;
      LocalReceipt state{factory, *table};
      auto listener = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
      auto serving = state.serve(*listener).eagerlyEvaluate(nullptr);
      owner.prepareAttempts = [&](auto request, coworkerd::IngressAttemptOpener& opener)
          -> kj::Promise<std::optional<coworkerd::PreparedIngressResult>> {
        if (revoke) state.revoke = request->attempts;
        try {
          co_await opener.open({grantFor(listener->getPort()), kj::heap<LocalReceipt::Policy>(state)});
        } catch (const kj::Exception& error) {
          KJ_REQUIRE(revoke && error.getDescription().contains("after withdrawal"));
          KJ_REQUIRE(!request->attempts->commitLocal(), "an expired offer cannot be revived");
          co_return std::nullopt;
        }
        KJ_REQUIRE(!revoke && !request->attempts->endPlacement(), "a native receipt owns the response");
        ++state.accepted;
        co_await state.placement.promise;
        if (throwAfterReceipt) { KJ_FAIL_REQUIRE("placement failed after delivery"); }
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressOpened{});
      };
      auto socket = endpoint->connect().wait(io.waitScope);
      auto client = kj::newHttpClient(*table, *socket);
      auto result = client->request(kj::HttpMethod::GET, "/confirmed", headers).response;
      auto response = timer.timeoutAfter(3 * kj::SECONDS, kj::mv(result)).wait(io.waitScope);
      if (revoke) {
        KJ_REQUIRE(response.statusCode == 200 && response.body->readAllText(64).wait(io.waitScope) == "ready");
        waitForSettlement(state.retired);
        KJ_REQUIRE(state.opens == 1 && !state.calls && !state.accepted && !state.completions && !state.failures);
      } else {
        KJ_REQUIRE(response.statusCode == 204);
        waitForSettlement(state.accepted);
        waitForSettlement(state.completions);
        KJ_REQUIRE(state.opens == 1 && state.calls == 1 && state.accepted == 1 && state.completions == 1);
        KJ_REQUIRE(state.placement.fulfiller->isWaiting() && state.backend.fulfiller->isWaiting() && !state.retired);
        state.placement.fulfiller->fulfill();
        state.backend.fulfiller->fulfill();
        waitForSettlement(state.retired);
        KJ_REQUIRE(state.failures == 1 && state.calls == 1);
      }
      KJ_REQUIRE(state.retired == 1);
      owner.prepareAttempts = {};
      while (starts.take()) {}
      while (budgets.take()) {}
    }
    // The accepting loop either keeps the local route or imports the
    // compatibility capability. Both must still honor an owner-initiated drain.
    enum class SocketCase { LOCAL_DRAIN, RPC_DRAIN, HELD_RESULT };
    for (auto scenario: {SocketCase::LOCAL_DRAIN, SocketCase::RPC_DRAIN, SocketCase::HELD_RESULT}) {
      const bool useRpc = scenario == SocketCase::RPC_DRAIN;
      LocalReceipt state{factory, *table};
      auto& upgrade = state.upgrade.emplace(LocalReceipt::Upgrade{useRpc});
      upgrade.holdResult = scenario == SocketCase::HELD_RESULT;
      auto listener = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
      auto serving = state.serve(*listener).eagerlyEvaluate(nullptr);
      owner.prepareAttempts = [&](auto request, coworkerd::IngressAttemptOpener& opener)
          -> kj::Promise<std::optional<coworkerd::PreparedIngressResult>> {
        upgrade.reports = request->socketReports;
        co_await opener.open({grantFor(listener->getPort()), kj::heap<LocalReceipt::Policy>(state)});
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressOpened{});
      };
      auto socket = endpoint->connect().wait(io.waitScope);
      TestEntropy entropy;
      auto client = kj::newHttpClient(*table, *socket, {.entropySource = entropy});
      const auto wait = [&](auto promise) { return timer.timeoutAfter(3 * kj::SECONDS, kj::mv(promise)).wait(io.waitScope); };
      auto response = wait(client->openWebSocket("/upgrade", headers));
      KJ_REQUIRE(response.statusCode == 101 && bool(upgrade.close) == !useRpc && (upgrade.owner != kj::none) == useRpc);
      auto& ws = *response.webSocketOrBody.get<kj::Own<kj::WebSocket>>();
      wait(ws.send(kj::StringPtr("echo").asArray()));
      auto echo = wait(ws.receive());
      KJ_REQUIRE(echo.is<kj::String>() && echo.get<kj::String>() == "echo");
      if (upgrade.holdResult) {
        using End = coworkerd::WebSocketPolicyReports::WorkerEnd;
        wait(ws.close(1000, "client finished"));
        auto last = wait(ws.receive());
        KJ_REQUIRE(last.is<kj::String>() && last.get<kj::String>() == "last reply");
        auto terminal = ws.receive();
        KJ_REQUIRE(!terminal.poll(io.waitScope) && !upgrade.reports->publishedEnd());
        state.placement.fulfiller->fulfill();
        auto reply = wait(kj::mv(terminal));
        KJ_REQUIRE(reply.is<kj::WebSocket::Close>());
        auto& close = reply.get<kj::WebSocket::Close>();
        KJ_REQUIRE(close.code == 3001 && close.reason == "Worker accepted the final message");
        // Read the actual socket after the complete reply. The HTTP result is
        // held until EOF, so waiting for settlement here would deadlock.
        char byte;
        KJ_REQUIRE(wait(socket->tryRead(&byte, 1, 1)) == 0);
        // Public FIN can precede receipt of the private close write.
        const auto deadline = timer.now() + 1 * kj::SECONDS;
        while (!upgrade.reports->publishedEnd() && timer.now() < deadline)
          timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
        KJ_REQUIRE(upgrade.reports->workerEnd() == End::PENDING && state.backend.fulfiller->isWaiting());
        auto end = upgrade.reports->publishedEnd();
        KJ_REQUIRE(end && !end->abandoned && end->code == 1000 && end->toWorker == 1 && end->toClient == 2);
        state.backend.fulfiller->fulfill();
      } else {
        if (useRpc) {
          auto stop = KJ_ASSERT_NONNULL(upgrade.owner).goAwayRequest();
          stop.setCause("drain");
          wait(stop.send());
        } else {
          upgrade.close("drain");
        }
        auto terminal = wait(ws.receive());
        KJ_REQUIRE(terminal.is<kj::WebSocket::Close>());
        auto& close = terminal.get<kj::WebSocket::Close>();
        KJ_REQUIRE(close.code == 1001 && close.reason == "the node is draining");
        wait(ws.close(close.code, close.reason));
      }
      waitForSettlement(state.retired);
      auto end = upgrade.reports->publishedEnd();
      KJ_REQUIRE(state.calls == 1 && !state.completions && state.retired == 1 && upgrade.closed);
      if (upgrade.holdResult) {
        KJ_REQUIRE(upgrade.reports->workerEnd() == coworkerd::WebSocketPolicyReports::WorkerEnd::COMPLETED);
      } else {
        KJ_REQUIRE(end && end->code == 1001 && end->toWorker == 1 && end->toClient == 1);
      }
      owner.prepareAttempts = {};
      while (starts.take()) {}
      while (budgets.take()) {}
    }
    owner.prepareAttempts = [&](auto, coworkerd::IngressAttemptOpener& opener)
        -> kj::Promise<std::optional<coworkerd::PreparedIngressResult>> {
      auto grant = grantFor(nativeListener->getPort());
      try {
        co_await opener.open({std::move(grant), kj::heap<PendingPolicy>(kj::mv(exit.promise), stopped)});
      } catch (const kj::Exception& e) {
        KJ_REQUIRE(e.getType() == kj::Exception::Type::DISCONNECTED &&
            e.getDescription().contains("fixture process exited"));
        co_return std::nullopt;
      }
      KJ_FAIL_REQUIRE("unresponsive process accepted a grant");
    };
    {
      auto socket = endpoint->connect().wait(io.waitScope);
      auto client = kj::newHttpClient(*table, *socket);
      auto waiting = client->request(kj::HttpMethod::GET, "/plain", headers).response;
      auto peer = timer.timeoutAfter(3 * kj::SECONDS, nativeListener->accept()).wait(io.waitScope);
      exit.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "fixture process exited"));
      auto response = timer.timeoutAfter(3 * kj::SECONDS, kj::mv(waiting)).wait(io.waitScope);
      KJ_REQUIRE(response.statusCode == 200 && stopped == 1);
      KJ_REQUIRE(response.body->readAllText(64).wait(io.waitScope) == "ready");
      auto report = starts.take();
      KJ_REQUIRE(report.has_value() && report->terminal && budgets.take().has_value());
    }
    exit = kj::newPromiseAndFulfiller<void>();
    auto socket = endpoint->connect().wait(io.waitScope);
    auto client = kj::newHttpClient(*table, *socket);
    auto pending = client->request(kj::HttpMethod::GET, "/stop-opening", headers).response;
    auto peer = timer.timeoutAfter(3 * kj::SECONDS, nativeListener->accept()).wait(io.waitScope);
    stopping.reset();
    KJ_REQUIRE(stopped == 2 && !exit.fulfiller->isWaiting());
    KJ_REQUIRE(kj::runCatchingExceptions([&] {
      timer.timeoutAfter(3 * kj::SECONDS, kj::mv(pending)).wait(io.waitScope);
    }) != kj::none);
    owner.prepareAttempts = {};
  }
}
}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
#ifdef __linux__
  if (kj::StringPtr(argv[1]) == "port-reservation") {
    auto io = kj::setupAsyncIo();
    auto address = io.provider->getNetwork().parseAddress("127.0.0.1:0").wait(io.waitScope);
    auto listener = address->listen();
    auto port = static_cast<uint16_t>(listener->getPort());
    {
      auto reservation = coworkerd::tryReserveListenerPort(port);
      KJ_REQUIRE(reservation != kj::none, "first reservation should succeed");
      KJ_REQUIRE(coworkerd::tryReserveListenerPort(port) == kj::none, "second reservation should fail");
    }
    KJ_REQUIRE(coworkerd::tryReserveListenerPort(port) != kj::none, "closing the reservation should release the port");
    return 0;
  }
#endif
  if (kj::StringPtr(argv[1]) == "binding") { bindingPreparationRpc(); return 0; }
  if (kj::StringPtr(argv[1]) == "prepare") {
    preparationRpc();
    stalledControl(2, false, AssetExercise::CONTROL);
    return 0;
  }
  if (kj::StringPtr(argv[1]) == "asset-reacquire") { stalledControl(2, false, AssetExercise::REACQUIRE); return 0; }
  if (kj::StringPtr(argv[1]) == "asset-drain") { stalledControl(2, false, AssetExercise::DRAIN); return 0; }
  const auto count = kj::StringPtr(argv[1]).parseAs<unsigned>();
  KJ_REQUIRE(count == 1 || count == 2 || count == 4);
  mailboxLifetime();
  metadataOwnership();
  auto& redactions = coworkerd::secretRedactions();
  redactions.stamp = [owner = std::this_thread::get_id()] {
    KJ_REQUIRE(std::this_thread::get_id() == owner, "redaction belongs to CONTROL");
    return std::pair<uint64_t, uint64_t>{1, 1};
  };
  redactions.values = [] { return std::vector<std::string>{"synthetic forwarding failure"}; };
  test(count);
  stalledControl(count);
  stalledControl(count, true);
  if (count == 2) stalledControl(count, false, AssetExercise::ROUTE);
  KJ_REQUIRE(coworkerd::ingressHost("[::1]:8080") == "[::1]");
  KJ_REQUIRE(coworkerd::ingressHost("example.test:8080") == "example.test");
  KJ_REQUIRE(coworkerd::ingressHost("example.test") == "example.test");
  KJ_REQUIRE(coworkerd::ingressPath("/ready?query=value") == "/ready");
}
