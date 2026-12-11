#include "ingress-execution-control.h"
#include <capnp/rpc-twoparty.h>
#include <kj/async-io.h>
#include <thread>

namespace {
using namespace coworkerd;
using Rpc = v1::rpc::IngressExecutionControl;
struct State {
  const std::thread::id owner = std::this_thread::get_id();
  unsigned watched = 0, watchEnded = 0, failures = 0, completed = 0, late = 0, destroyed = 0;
  int64_t at = 0;
  uint64_t wall = 0;
  bool holdFailure = false;
  std::shared_ptr<NativeExecutionByteBudget> chargedMemory;
  std::optional<IngressExecutionFailure> failure;
  kj::Own<kj::PromiseFulfiller<void>> watchGate, failureGate;
  void check() const { KJ_REQUIRE(owner == std::this_thread::get_id()); }
};
class Refusal final: public kj::HttpService {
public:
  explicit Refusal(const kj::HttpHeaderTable& headers): headers(headers) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    auto body = response.send(503, "Service Unavailable", kj::HttpHeaders(headers), uint64_t(7));
    co_await body->write(kj::StringPtr("refused").asBytes());
  }
private:
  const kj::HttpHeaderTable& headers;
};
class Policy final: public IngressExecutionPolicy {
public:
  Policy(State& state, const kj::HttpHeaderTable& headers): state(state), headers(headers) {}
  ~Policy() noexcept(false) {
    state.check();
    if (state.chargedMemory) {
      KJ_REQUIRE(state.chargedMemory->snapshot()[static_cast<size_t>(NativeExecutionBytes::INGRESS)] ==
          INGRESS_CONTROL_BYTES, "policy state must remain charged through destruction");
    }
    ++state.destroyed;
  }
  kj::Promise<void> watchExit() override {
    state.check(); ++state.watched;
    auto signal = kj::newPromiseAndFulfiller<void>(); state.watchGate = kj::mv(signal.fulfiller);
    co_await signal.promise.attach(kj::defer([this] { state.check(); ++state.watchEnded; }));
  }
  kj::Promise<IngressFailureResolution> failure(IngressExecutionFailure value) override {
    state.check(); ++state.failures; state.failure = std::move(value);
    if (state.holdFailure) {
      auto signal = kj::newPromiseAndFulfiller<void>(); state.failureGate = kj::mv(signal.fulfiller);
      co_await signal.promise;
    }
    if (state.failure->responseStatus != 0) co_return IngressFailureResolution{};
    co_return IngressFailureResolution{kj::heap<Refusal>(headers)};
  }
  void responseDone(int64_t observedAtNanos, uint64_t completedAtUnixMs) override {
    state.check(); ++state.completed; state.at = observedAtNanos; state.wall = completedAtUnixMs;
  }
  void lateFailure(IngressExecutionFailure value, uint64_t completedAtUnixMs) override {
    state.check(); ++state.late; state.failure = std::move(value);
    KJ_REQUIRE(completedAtUnixMs == state.wall);
  }
private:
  State& state;
  const kj::HttpHeaderTable& headers;
};

void run(unsigned mode) {
  auto memory = std::make_shared<NativeExecutionByteBudget>(INGRESS_CONTROL_BYTES);
  State state; state.chargedMemory = memory;
  {
    auto io = kj::setupAsyncIo(); auto& timer = io.provider->getTimer();
    capnp::ByteStreamFactory bytes;
    kj::HttpHeaderTable::Builder builder;
    capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
    auto headers = builder.build();
    auto control = newIngressExecutionControl(kj::heap<Policy>(state, *headers), factory, memory);
    KJ_REQUIRE(control.has_value() && memory->snapshot()[static_cast<size_t>(NativeExecutionBytes::INGRESS)] ==
        INGRESS_CONTROL_BYTES);
    capnp::TwoPartyServer server(kj::mv(*control)); control.reset();
    auto pipe = io.provider->newTwoWayPipe(); server.accept(kj::mv(pipe.ends[0]));
    capnp::TwoPartyClient client(*pipe.ends[1]); auto rpc = client.bootstrap().castAs<Rpc>();
    auto pumpUntil = [&](auto condition) {
      const auto end = timer.now() + 3 * kj::SECONDS;
      while (!condition() && timer.now() < end) timer.afterDelay(kj::MILLISECONDS).wait(io.waitScope);
      KJ_REQUIRE(condition(), "control policy RPC condition timed out");
    };
    auto failure = [&](bool opening, uint16_t status, kj::StringPtr detail) {
      auto request = rpc.failureRequest(); request.setOpening(opening); request.setResponseStatus(status);
      request.setType(Rpc::FailureType::DISCONNECTED); request.setDetail(detail); return request.send();
    };
    auto done = [&] {
      auto request = rpc.responseDoneRequest(); request.setObservedAtNanos(1234567); request.setCompletedAtUnixMs(8123);
      return request.send();
    };
    auto late = [&](uint64_t at) {
      auto request = rpc.lateFailureRequest(); request.setCompletedAtUnixMs(at);
      request.setType(Rpc::FailureType::FAILED); request.setDetail("late result"); return request.send();
    };
    if (mode == 0 || mode == 1) {
      auto watched = rpc.watchExitRequest().send(); pumpUntil([&] { return state.watched == 1; });
      KJ_REQUIRE(kj::runCatchingExceptions([&] { rpc.watchExitRequest().send().wait(io.waitScope); }) != kj::none);
      state.watchGate->reject(KJ_EXCEPTION(DISCONNECTED, "fixture generation exited"));
      KJ_REQUIRE(kj::runCatchingExceptions([&] { watched.wait(io.waitScope); }) != kj::none);
      auto result = failure(mode == 0, mode == 0 ? 0 : 200, "native transport ended").wait(io.waitScope);
      KJ_REQUIRE(state.watchEnded == 1 && state.failures == 1 && state.failure->opening == (mode == 0) &&
          state.failure->responseStatus == (mode == 0 ? 0 : 200) &&
          state.failure->type == kj::Exception::Type::DISCONNECTED && state.failure->detail == "native transport ended");
      KJ_REQUIRE(result.hasHttp() == (mode == 0), "started responses cannot receive a replacement body");
      if (mode == 0) {
        class Response final: public kj::HttpService::Response {
        public:
          kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr, const kj::HttpHeaders&,
              kj::Maybe<uint64_t> length) override {
            KJ_REQUIRE(status == 503 && length.orDefault(0) == 7); ++sent; return kj::heap<kj::NullStream>();
          }
          kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_FAIL_REQUIRE("unexpected upgrade"); }
          unsigned sent = 0;
        } response;
        auto http = factory.capnpToKj(result.getHttp()); kj::NullStream body;
        http->request(kj::HttpMethod::GET, "/", kj::HttpHeaders(*headers), body, response).wait(io.waitScope);
        KJ_REQUIRE(response.sent == 1);
      }
      KJ_REQUIRE(kj::runCatchingExceptions([&] { failure(false, 0, "duplicate").wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(state.failures == 1);
    } else if (mode == 2) {
      {
        auto watched = rpc.watchExitRequest().send(); pumpUntil([&] { return state.watched == 1; });
      }
      pumpUntil([&] { return state.watchEnded == 1; });
      KJ_REQUIRE(kj::runCatchingExceptions([&] { late(8123).wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(state.late == 0 && done().wait(io.waitScope).getAccepted());
      KJ_REQUIRE(!done().wait(io.waitScope).getAccepted() && state.completed == 1 && state.at == 1234567);
      KJ_REQUIRE(kj::runCatchingExceptions([&] { late(8124).wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(late(8123).wait(io.waitScope).getAccepted() && !late(8123).wait(io.waitScope).getAccepted());
      KJ_REQUIRE(state.late == 1 && state.failure->detail == "late result");
      KJ_REQUIRE(kj::runCatchingExceptions([&] { failure(false, 0, "after response").wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(state.failures == 0);
    } else if (mode == 3) {
      state.holdFailure = true;
      auto pending = failure(false, 0, "delayed classification");
      pumpUntil([&] { return state.failureGate.get() != nullptr; });
      KJ_REQUIRE(done().wait(io.waitScope).getAccepted()); state.failureGate->fulfill();
      KJ_REQUIRE(!pending.wait(io.waitScope).hasHttp() && state.failures == 1 && state.completed == 1,
          "a late policy result cannot reopen a completed response");
    } else if (mode == 4) {
      const std::string detail(INGRESS_FAILURE_BYTES + 1, 'x');
      failure(false, 0, detail.c_str()).wait(io.waitScope);
      KJ_REQUIRE(state.failure->detail == "execution failure detail exceeded metadata limit",
          "oversized unredacted text must be replaced, never partially copied");
    } else {
      auto request = rpc.failureRequest(); request.setType(static_cast<Rpc::FailureType>(65535));
      KJ_REQUIRE(kj::runCatchingExceptions([&] { request.send().wait(io.waitScope); }) != kj::none);
      KJ_REQUIRE(state.failures == 0);
    }
  }
  KJ_REQUIRE(state.destroyed == 1 && memory->snapshot() == NativeExecutionByteBudget::Totals{});
}
}  // namespace

int main() {
  for (unsigned mode = 0; mode < 6; ++mode) run(mode);
  State state;
  auto memory = std::make_shared<NativeExecutionByteBudget>(INGRESS_CONTROL_BYTES - 1);
  capnp::ByteStreamFactory bytes; kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto headers = builder.build();
  KJ_REQUIRE(!newIngressExecutionControl(kj::heap<Policy>(state, *headers), factory, memory));
  KJ_REQUIRE(state.destroyed == 1 && memory->snapshot() == NativeExecutionByteBudget::Totals{});
}
