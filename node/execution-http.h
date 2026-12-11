#pragma once

#include "execution-event.h"
#include "http-relay.h"
#include "request-lease.h"

#include <memory>

namespace coworkerd {

// Entirely local to the native transport owner. These publishers contain only
// the reserved return channel; they must never capture CONTROL admission state.
class ExecutionHttpService final: public kj::HttpService {
public:
  ExecutionHttpService(kj::Own<kj::HttpService> inner, ExecutionHttpCallbacks events,
      std::shared_ptr<RequestLease> lease, std::function<void()> sqlCanceled = {})
      : inner(kj::mv(inner)), events(std::move(events)), lease(std::move(lease)),
        sqlCanceled(std::move(sqlCanceled)) {}
  ~ExecutionHttpService() noexcept(false) { if (!used && sqlCanceled) sqlCanceled(); }
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url,
      const kj::HttpHeaders& headers, kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(!used, "execution HTTP service already consumed");
    used = true;
    KJ_DEFER(if (events.requestFinished) events.requestFinished());
    bool answered = false;
    KJ_DEFER(if (!answered && sqlCanceled) sqlCanceled());
    KJ_REQUIRE(!headers.isWebSocket(), "ordinary execution HTTP does not accept upgrades");
    ReportedResponse reported(response, events);
    SqlBody sqlBody(body);
    auto request = inner->request(method, url, headers, sqlCanceled ? sqlBody : body, reported);
    if (lease) request = kj::mv(request).exclusiveJoin(lease->whenClosed().then([]() -> kj::Promise<void> {
      return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during execution");
    }));
    // Do not convert arbitrary failures into a platform result here. The caller
    // retains the CONTROL classification/response policy and observes failures.
    co_await kj::mv(request);
    answered = true;
    if (reported.status != 0 && events.outcome) events.outcome(reported.status, "");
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
  class ReportedResponse final: public Response {
  public:
    ReportedResponse(Response& downstream, ExecutionHttpCallbacks& events)
        : downstream(downstream), events(events) {}
    kj::Own<kj::AsyncOutputStream> send(uint code, kj::StringPtr text,
        const kj::HttpHeaders& headers, kj::Maybe<uint64_t> size) override {
      KJ_REQUIRE(status == 0, "execution sent another response");
      if (events.responseStarted) events.responseStarted();
      status = code;
      return downstream.send(code, text, headers, size);
    }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
      KJ_FAIL_REQUIRE("ordinary execution HTTP cannot upgrade");
    }
    uint status = 0;
  private:
    Response& downstream;
    ExecutionHttpCallbacks& events;
  };
  kj::Own<kj::HttpService> inner;
  ExecutionHttpCallbacks events;
  std::shared_ptr<RequestLease> lease;
  std::function<void()> sqlCanceled;
  bool used = false;
};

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
    service = kj::heap<ExecutionHttpService>(kj::mv(service), std::move(opened.httpEvents), lease,
        std::move(opened.sqlClientDisconnected));
  }
  co_await relayHttp(background, kj::mv(service).attach(kj::mv(opened.ready)), method,
      kj::mv(url), kj::mv(headers), input, response, std::move(hooks));
}

}  // namespace coworkerd
