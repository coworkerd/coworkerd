#pragma once

#include "execution-event.h"
#include "http-relay.h"
#include "ingress-execution-control.h"
#include "request-lease.h"
#include <capnp/compat/http-over-capnp.h>

#include <memory>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <optional>

namespace coworkerd {

inline std::optional<std::filesystem::path> durableHttpReleaseGateForTest() {
  if (const auto* directory = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
    auto gate = std::filesystem::path(directory) / "hold-durable-http-release";
    std::error_code error;
    if (std::filesystem::exists(gate, error)) return gate;
  }
  return {};
}

inline kj::Promise<void> waitForDurableHttpReleaseForTest(kj::Timer& timer, std::filesystem::path gate) {
  std::error_code error;
  while (std::filesystem::exists(gate, error)) co_await timer.afterDelay(20 * kj::MILLISECONDS);
}

// The same fixture holds the actual HTTP capability and its release callback
// on either transport owner, after response completion or caller cancellation.
template <typename Finish>
void holdDurableHttpReleaseForTest(kj::Timer& timer, std::filesystem::path gate,
    kj::Own<kj::HttpService> inner, Finish finish) {
  std::fputs("[durable-http-test] release held\n", stdout);
  std::fflush(stdout);
  timer.timeoutAfter(10 * kj::SECONDS, waitForDurableHttpReleaseForTest(timer, std::move(gate)))
      .attach(kj::mv(inner), kj::defer(std::move(finish)))
      .detach([](kj::Exception&&) {});
}

// One status and one socket handoff for native accounting and ingress policy.
// A refusal returned by policy is not another response from the worker.
class NativeExecutionResponse final: public capnp::HttpOverCapnpFactory::WebSocketReceiver {
public:
  NativeExecutionResponse(Response& downstream, bool requestedUpgrade,
      const std::function<void()>* responseStarted = nullptr)
      : downstream(downstream), receiver(requestedUpgrade ? socketReceiver(downstream) : nullptr),
        responseStarted(responseStarted) {}

  void stopReporting() { responseStarted = nullptr; }
  bool allowsUpgrade() const { return receiver != nullptr; }
  WebSocketCall* webSocketCall() override {
    return receiver ? receiver->webSocketCall() : nullptr;
  }
  kj::Own<kj::AsyncOutputStream> send(uint code, kj::StringPtr text, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> size) override {
    KJ_REQUIRE(code >= 100 && code <= 599, "invalid execution response status");
    start(code);
    return downstream.send(code, text, headers, size);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    KJ_REQUIRE(allowsUpgrade(), "execution response has no WebSocket owner");
    start(101);
    return receiver->acceptWebSocket(headers);
  }
  bool retainsWebSocket(const kj::HttpHeaders& headers) override {
    return allowsUpgrade() && status == 0 && receiver->retainsWebSocket(headers);
  }
  void takeWebSocket(const kj::HttpHeaders& headers, kj::Own<kj::WebSocket> socket) override {
    KJ_REQUIRE(allowsUpgrade(), "execution response has no WebSocket owner");
    start(101);
    receiver->takeWebSocket(headers, kj::mv(socket));
  }

  uint16_t status = 0;
private:
  static WebSocketReceiver* socketReceiver(Response& response) {
    KJ_IF_SOME(relay, kj::dynamicDowncastIfAvailable<HttpRelayExchange>(response)) {
      return relay.supportsWebSocket() ? &relay : nullptr;
    }
    KJ_IF_SOME(native, kj::dynamicDowncastIfAvailable<WebSocketReceiver>(response)) { return &native; }
    return nullptr;
  }
  void start(uint16_t code) {
    KJ_REQUIRE(status == 0, "execution sent another response");
    if (responseStarted && *responseStarted) (*responseStarted)();
    status = code;
  }
  Response& downstream;
  WebSocketReceiver* receiver;
  const std::function<void()>* responseStarted;
};

// Entirely local to the native transport owner. These publishers contain only
// the reserved return channel; they must never capture CONTROL admission state.
class ExecutionHttpService final: public kj::HttpService {
public:
  // Keep policy local to this request. Remote and native backends both use
  // the same response receiver and wait for the same process-exit signal.
  struct Policy {
    virtual kj::Promise<void> whenExited() = 0;
    virtual kj::Promise<IngressFailureResolution> resolveFailure(uint16_t status, const kj::Exception& error) = 0;
  };
  ExecutionHttpService(kj::Own<kj::HttpService> inner, ExecutionHttpCallbacks events, kj::Timer& timer,
      std::shared_ptr<RequestLease> lease, std::function<void()> sqlCanceled = {}, std::shared_ptr<Policy> policy = {})
      : inner(kj::mv(inner)), events(std::move(events)), timer(timer), lease(std::move(lease)),
        sqlCanceled(std::move(sqlCanceled)), policy(std::move(policy)) {}
  ~ExecutionHttpService() noexcept(false) { if (!used && sqlCanceled) sqlCanceled(); }
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(!used, "execution HTTP service already consumed");
    used = true;
    const auto upgrade = headers.isWebSocket();
    NativeExecutionResponse reported(response, method == kj::HttpMethod::GET && upgrade, &events.responseStarted);
    kj::Maybe<kj::Exception> failure;
    try {
      KJ_DEFER({
        if (events.durable) {
          if (auto gate = durableHttpReleaseGateForTest()) {
            holdDurableHttpReleaseForTest(timer, std::move(*gate), kj::mv(inner),
                [finish = events.requestFinished] { if (finish) finish(); });
            return;
          }
        }
        if (events.requestFinished) events.requestFinished();
      });
      bool answered = false;
      KJ_DEFER(if (!answered && sqlCanceled) sqlCanceled());
      KJ_REQUIRE(!events.requestFinished || !upgrade || reported.allowsUpgrade(), "execution HTTP requires a native WebSocket owner");
      SqlBody sqlBody(body);
      auto request = inner->request(method, url, headers, sqlCanceled ? sqlBody : body, reported);
      if (lease) request = kj::mv(request).exclusiveJoin(lease->whenClosed().then([&reported]() -> kj::Promise<void> {
        if (reported.status == 101) return kj::NEVER_DONE;
        return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during execution");
      }));
      if (policy) request = kj::mv(request).exclusiveJoin(policy->whenExited());
      co_await kj::mv(request);
      answered = true;
      if (reported.status == 101) {
        if (auto* handoff = reported.webSocketCall()) {
          KJ_IF_SOME(result, handoff->terminal) {
            KJ_REQUIRE(!events.durable && !sqlCanceled);
            // Publish the outcome on actual resolution only. Cancellation must
            // still release the request, even if the terminal task never ran.
            auto finish = kj::defer([done = std::exchange(events.requestFinished, {})] {
              if (done) done();
            });
            result = kj::mv(result).then([outcome = std::move(events.outcome)] {
              if (outcome) outcome(101, "");
            }).attach(kj::mv(finish));
            if (policy) result = kj::mv(result).exclusiveJoin(policy->whenExited());
            co_return;
          }
        }
      }
      if (reported.status != 0 && events.outcome) events.outcome(reported.status, "");
      co_return;
    } catch (const kj::Exception& error) {
      if (!policy || reported.status == 101) throw;
      failure = error.clone();
    }
    // The native request is now finished, including SQL cancellation. Only
    // CONTROL can classify this error. It cannot replace a started response.
    reported.stopReporting();
    auto& error = KJ_ASSERT_NONNULL(failure);
    auto result = co_await policy->resolveFailure(reported.status, error);
    if (result.refusal.get() && reported.status == 0)
      co_return co_await result.refusal->request(method, url, headers, body, reported);
    co_return co_await kj::Promise<void>(error.clone());
  }
private:
  // Avoid shortening the SQL upload pipe past the response classifier. A
  // queued native refusal must arrive as that response, not as an upload error.
  class SqlBody final: public kj::AsyncInputStream {
  public:
    explicit SqlBody(kj::AsyncInputStream& inner): inner(inner) {}
    kj::Promise<size_t> tryRead(void* out, size_t min, size_t max) override {
      return inner.tryRead(out, min, max);
    }
    kj::Maybe<uint64_t> tryGetLength() override { return inner.tryGetLength(); }
  private:
    kj::AsyncInputStream& inner;
  };
  kj::Own<kj::HttpService> inner;
  ExecutionHttpCallbacks events;
  kj::Timer& timer;
  std::shared_ptr<RequestLease> lease;
  std::function<void()> sqlCanceled;
  std::shared_ptr<Policy> policy;
  bool used = false;
};

inline kj::Own<kj::HttpService> takeExecutionHttp(capnp::HttpOverCapnpFactory& factory, OpenEvent& opened) {
  KJ_IF_SOME(http, opened.http) {
    // This single-use service terminates on the accepting loop. Peer and
    // binding services continue to use the normal streaming interface.
    return factory.capnpToKj(kj::cp(http), {}, kj::none, true);
  }
  auto service = opened.dispatcher.getHttpServiceRequest().send();
  return factory.capnpToKj(service.getHttp()).attach(kj::mv(service));
}

// Forward native HTTP with the accepting loop's factory/service, timer, tasks
// and lease. A completed response releases its client writer even when the
// backend retains work. Request release and response completion keep their
// original owner timestamps in the reserved return channel.
inline kj::Promise<void> relayExecutionHttp(kj::TaskSet& background,
    kj::Own<kj::HttpService> service, OpenEvent opened, std::shared_ptr<RequestLease> lease,
    kj::Timer& timer, kj::HttpMethod method, kj::String url, kj::HttpHeaders headers,
    kj::AsyncInputStream& input, kj::HttpService::Response& response, HttpRelayHooks hooks = {}) {
  auto release = kj::defer([&timer, released = std::move(opened.requestReleased)] {
    auto at = timer.now();
    if (released) released((at - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
    // Legacy adapters keep request release in their enclosing ingress scope.
  });
  auto completed = std::move(hooks.complete);
  hooks.complete = [lease, &timer, report = std::move(opened.responseCompleted),
      completed = std::move(completed)] {
    const auto at = timer.now();
    if (report) report((at - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
    else if (lease) lease->beginDrainAt(at);
    return completed ? completed() : 0;
  };
  // CONTROL's compatibility adapter already installed its own HTTP observer.
  // Only a directly consumed grant needs this transport-local observer.
  if (opened.httpEvents.requestFinished) {
    service = kj::heap<ExecutionHttpService>(kj::mv(service), std::move(opened.httpEvents), timer, lease,
        std::move(opened.sqlClientDisconnected));
  }
  // A declined upgrade releases its dispatcher at response completion,
  // even when waitUntil keeps the backend alive. A 101 releases it when
  // the original backend settles, independently of the adopted socket.
  kj::Own<void> upgradeDispatcher;
  if (hooks.webSocket) {
    KJ_IF_SOME(http, opened.http) {
      upgradeDispatcher = kj::heap(kj::mv(http));
    } else {
      upgradeDispatcher = kj::heap(kj::mv(opened.dispatcher));
    }
  }
  co_await relayHttp(background, kj::mv(service).attach(kj::mv(opened.ready)), method,
      kj::mv(url), kj::mv(headers), input, response, std::move(hooks), kj::mv(upgradeDispatcher));
}

}  // namespace coworkerd
