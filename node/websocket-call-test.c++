#include "execution-http.h"
#include "ingress-worker-socket.h"
#include <capnp/compat/byte-stream.h>
#include <kj/timer.h>

namespace {
enum class End { SUCCESS, FAILURE, SOCKET_FIRST, CANCEL_OWNER, FLUSH_FAILURE, CANCEL_HTTP, REFUSE, RETRY };

struct State {
  kj::PromiseFulfillerPair<void> flush = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> worker = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> endpoint = kj::newPromiseAndFulfiller<void>();
  kj::WebSocket* socket = nullptr;
  unsigned started = 0, finished = 0, outcomes = 0, status = 0, released = 0, completed = 0;
  unsigned taken = 0, settled = 0, failed = 0, closed = 0, refused = 0;
  unsigned dispatcherGone = 0, serviceGone = 0, backendGone = 0, readyGone = 0;
  std::weak_ptr<int> relay;
  std::weak_ptr<coworkerd::RequestLease> lease;
  bool httpGone() const { return serviceGone == 1 && readyGone == 1 && relay.expired() && lease.expired(); }
};

class Dispatcher final: public coworkerd::v1::rpc::EventDispatcher::Server {
public:
  explicit Dispatcher(State& state): state(state) {}
  ~Dispatcher() { ++state.dispatcherGone; }
private:
  State& state;
};

class Body final: public kj::AsyncInputStream {
public:
  kj::Promise<size_t> tryRead(void*, size_t, size_t) override { return size_t(0); }
  kj::Maybe<uint64_t> tryGetLength() override { return uint64_t(0); }
};

class Client final: public kj::HttpService::Response {
public:
  explicit Client(State& state): state(state) {}
  kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr, const kj::HttpHeaders&,
      kj::Maybe<uint64_t> size) override {
    KJ_REQUIRE(status == 503 && KJ_REQUIRE_NONNULL(size) == 0);
    ++state.refused;
    return kj::heap<kj::NullStream>();
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
    KJ_FAIL_REQUIRE("the relay must take ownership of the native WebSocket");
  }
private:
  State& state;
};

class Backend final: public kj::HttpService {
public:
  Backend(State& state, const kj::HttpHeaderTable& table, bool refuse)
      : state(state), table(table), refuse(refuse) {}
  ~Backend() { ++state.backendGone; }
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr, const kj::HttpHeaders& headers,
      kj::AsyncInputStream&, Response& response) override {
    KJ_REQUIRE(method == kj::HttpMethod::GET && headers.isWebSocket());
    kj::HttpHeaders reply(table);
    if (refuse) {
      response.send(503, "Unavailable", reply, uint64_t(0));
      co_return co_await kj::mv(state.worker.promise);
    }
    auto socket = response.acceptWebSocket(reply);
    // Start a frame before the downstream 101 has been flushed.
    co_await socket->send("early"_kj);
    auto text = co_await socket->receive();
    co_await socket->send(text.get<kj::String>().asPtr());
    auto binary = co_await socket->receive();
    co_await socket->send(binary.get<kj::Array<kj::byte>>().asPtr());
    co_await kj::mv(state.worker.promise);
  }
private:
  State& state;
  const kj::HttpHeaderTable& table;
  bool refuse;
};

// A failed first attempt may already have claimed the commitment signal.
// The fallback must use the same receiver and request, without claiming it again.
class Retry final: public kj::HttpService {
public:
  Retry(capnp::HttpOverCapnpFactory& factory, kj::Own<kj::HttpService> fallback)
      : factory(factory), fallback(kj::mv(fallback)) {}
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    class Unavailable final: public kj::HttpService {
    public:
      kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
          kj::AsyncInputStream&, Response&) override {
        return KJ_EXCEPTION(DISCONNECTED, "failed before headers");
      }
    };
    auto first = factory.capnpToKj(factory.kjToCapnp(kj::heap<Unavailable>()));
    try {
      co_await first->request(method, url, headers, body, response);
      KJ_FAIL_REQUIRE("first attempt unexpectedly succeeded");
    } catch (const kj::Exception& error) {
      KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED);
    }
    co_await fallback->request(method, url, headers, body, response);
  }
private:
  capnp::HttpOverCapnpFactory& factory;
  kj::Own<kj::HttpService> fallback;
};

struct Errors final: kj::TaskSet::ErrorHandler {
  void taskFailed(kj::Exception&& error) override { KJ_FAIL_REQUIRE("unexpected task failure", error); }
};

void drain(kj::WaitScope& wait) {
  kj::Promise<void> idle = kj::NEVER_DONE;
  KJ_REQUIRE(!idle.poll(wait));
}

coworkerd::HttpRelayHooks makeHooks(State& state, kj::TaskSet& live, End end, bool native) {
  coworkerd::HttpRelayHooks hooks;
  auto pin = std::make_shared<int>(0);
  state.relay = pin;
  hooks.transferCall = true;
  hooks.nativeSocket = native;
  hooks.headers = [pin](uint status) { KJ_REQUIRE(status == 503); };
  hooks.complete = [pin] { return uint64_t(0); };
  hooks.lateFailure = [pin](const kj::Exception&, uint64_t) { KJ_FAIL_REQUIRE("late HTTP failure"); };
  hooks.webSocket = [&, pin](kj::HttpHeaders, kj::Own<kj::WebSocket> socket,
      coworkerd::HttpRelayUpgrade& upgrade) -> kj::Promise<void> {
    ++state.taken;
    co_await kj::mv(state.flush.promise);
    state.socket = socket.get();
    upgrade.owner = &live;
    upgrade.lifetime = state.endpoint.promise.attach(kj::mv(socket), kj::defer([&] {
      state.socket = nullptr;
      ++state.closed;
    }));
  };
  hooks.webSocketSettled = [&state, end](const kj::Exception* error) {
    KJ_REQUIRE(state.dispatcherGone == 1 && state.finished == 1);
    ++state.settled;
    if (error) {
      if (end == End::FAILURE) {
        KJ_REQUIRE(error->getDescription().contains("worker failed"));
      } else {
        KJ_REQUIRE(end == End::FLUSH_FAILURE && error->getType() == kj::Exception::Type::DISCONNECTED);
      }
      ++state.failed;
    }
  };
  return hooks;
}

void run(kj::WaitScope& wait, End end, bool native) {
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto table = builder.build();
  State state;
  Errors errors;
  kj::TaskSet background(errors), live(errors);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  {
    Body body;
    Client response(state);
    kj::HttpHeaders headers(*table);
    headers.setPtr(kj::HttpHeaderId::UPGRADE, "websocket");
    bool refuse = end == End::REFUSE || end == End::RETRY;
    auto service = factory.capnpToKj(factory.kjToCapnp(kj::heap<Backend>(state, *table, refuse)));
    if (end == End::RETRY) service = kj::heap<Retry>(factory, kj::mv(service));
    service = service.attach(kj::defer([&] { ++state.serviceGone; }));
    coworkerd::OpenEvent opened{kj::heap<Dispatcher>(state),
        kj::Promise<void>(kj::READY_NOW).attach(kj::defer([&] { ++state.readyGone; }))};
    opened.requestReleased = [&](int64_t) { ++state.released; };
    opened.responseCompleted = [&](int64_t) { ++state.completed; };
    opened.httpEvents.responseStarted = [&] { ++state.started; };
    opened.httpEvents.requestFinished = [&] { ++state.finished; };
    opened.httpEvents.outcome = [&](uint code, kj::StringPtr detail) {
      KJ_REQUIRE(state.finished == 0 && detail.size() == 0);
      ++state.outcomes;
      state.status = code;
    };
    auto lease = std::make_shared<coworkerd::RequestLease>(timer);
    state.lease = lease;
    auto pending = coworkerd::relayExecutionHttp(background, kj::mv(service), std::move(opened),
        std::move(lease), timer, kj::HttpMethod::GET, kj::str("http://test/"), kj::mv(headers),
        body, response, makeHooks(state, live, end, native));
    if (refuse) {
      pending.wait(wait);
      KJ_REQUIRE(state.refused == 1 && state.started == 1 && state.released == 1 && state.completed == 1);
      KJ_REQUIRE(state.taken == 0 && state.dispatcherGone == 1 && !background.isEmpty() && live.isEmpty());
      KJ_REQUIRE(state.finished == 0 && state.outcomes == 0 && state.backendGone == 0);
      state.worker.fulfiller->fulfill();
      background.onEmpty().wait(wait);
      KJ_REQUIRE(state.finished == 1 && state.outcomes == 1 && state.status == 503 && state.settled == 0);
      KJ_REQUIRE(state.backendGone == 1 && state.httpGone());
      return;
    }
    KJ_REQUIRE(!pending.poll(wait) && state.taken == 1 && state.started == 1);
    KJ_REQUIRE(state.released == 0 && state.completed == 0 && state.finished == 0 && state.settled == 0 && state.outcomes == 0);
    KJ_REQUIRE(state.serviceGone == 0 && state.readyGone == 0 && !state.relay.expired() && !state.lease.expired());
    KJ_REQUIRE(state.dispatcherGone == 0 && state.backendGone == 0 && live.isEmpty() && background.isEmpty());
    if (end == End::FLUSH_FAILURE || end == End::CANCEL_HTTP) {
      if (end == End::FLUSH_FAILURE) {
        state.flush.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "partial 101"));
        auto failure = kj::runCatchingExceptions([&] { pending.wait(wait); });
        KJ_REQUIRE(KJ_REQUIRE_NONNULL(failure).getDescription().contains("partial 101"));
      } else {
        pending = nullptr;
      }
      drain(wait);
      // The early frame can see the pipe disconnect before the RPC is canceled.
      KJ_REQUIRE(state.settled == state.failed && state.failed <= (end == End::FLUSH_FAILURE ? 1u : 0u));
      KJ_REQUIRE(state.released == 1 && state.finished == 1 && state.outcomes == 0 && state.completed == 0);
      KJ_REQUIRE(state.httpGone());
      KJ_REQUIRE(state.dispatcherGone == 1 && state.backendGone == 1 && live.isEmpty() && background.isEmpty());
      return;
    }
    state.flush.fulfiller->fulfill();
    pending.wait(wait);
  }
  // All borrowed HTTP objects have gone out of scope. The terminal RPC and
  // dispatcher must still be live, independently of the request decorators.
  drain(wait);
  KJ_REQUIRE(state.released == 1 && state.completed == 0 && !live.isEmpty() && background.isEmpty());
  KJ_REQUIRE(state.httpGone());
  KJ_REQUIRE(state.backendGone == 0 && state.dispatcherGone == 0 && state.socket != nullptr);
  KJ_REQUIRE(state.finished == 0 && state.outcomes == 0 && state.settled == 0);
  KJ_REQUIRE(state.socket->receive().wait(wait).get<kj::String>() == "early");
  state.socket->send("hello"_kj).wait(wait);
  KJ_REQUIRE(state.socket->receive().wait(wait).get<kj::String>() == "hello");
  state.socket->send("bytes"_kj.asBytes()).wait(wait);
  KJ_REQUIRE(state.socket->receive().wait(wait).get<kj::Array<kj::byte>>().asPtr() == "bytes"_kj.asBytes());
  drain(wait);
  KJ_REQUIRE(state.finished == 0 && state.settled == 0 && state.outcomes == 0 && state.backendGone == 0);
  if (end == End::SUCCESS || end == End::FAILURE) {
    if (end == End::SUCCESS) state.worker.fulfiller->fulfill();
    else state.worker.fulfiller->reject(KJ_EXCEPTION(FAILED, "worker failed"));
    drain(wait);
    KJ_REQUIRE(state.backendGone == 1 && state.dispatcherGone == 1 && state.finished == 1);
    KJ_REQUIRE(state.settled == 1 && state.failed == (end == End::FAILURE));
    KJ_REQUIRE(state.outcomes == (end == End::SUCCESS) && state.status == (end == End::SUCCESS ? 101 : 0));
    KJ_REQUIRE(!live.isEmpty() && state.socket != nullptr && state.closed == 0);
  }
  if (end == End::CANCEL_OWNER) live.clear();
  else state.endpoint.fulfiller->fulfill();
  live.onEmpty().wait(wait);
  drain(wait);
  KJ_REQUIRE(state.closed == 1 && state.socket == nullptr && state.dispatcherGone == 1 && state.backendGone == 1);
  KJ_REQUIRE(state.finished == 1 && state.released == 1 && !state.worker.fulfiller->isWaiting());
  KJ_REQUIRE(state.outcomes == (end == End::SUCCESS) && state.settled == (end == End::SUCCESS || end == End::FAILURE));
}

// Expose the actual returned capability, as the wire bridge would. A native endpoint resolves
// immediately. The generic adapter stays unresolved until it can shorten or report an abort.
class WireProbe final: public capnp::HttpService::Server {
public:
  explicit WireProbe(capnp::WebSocket::Client& down): down(down) {}
  kj::Promise<void> request(RequestContext context) override {
    class Up final: public capnp::WebSocket::Server {};
    auto start = context.getParams().getContext().startWebSocketRequest();
    start.setUpSocket(kj::heap<Up>());
    {
      auto result = co_await start.send();
      down = result.getDownSocket();
    }
    co_await kj::Promise<void>(kj::NEVER_DONE);
  }
private:
  capnp::WebSocket::Client& down;
};

enum class Path { GENERIC, NO_TRANSFER, RETRY, NATIVE, DROP_NATIVE, DIRECT };

void retainedPath(kj::WaitScope& wait, Path path) {
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto table = builder.build();
  State state;
  Client response(state);
  Body body;
  kj::HttpHeaders headers(*table);
  headers.setPtr(kj::HttpHeaderId::UPGRADE, "websocket");
  capnp::WebSocket::Client down = nullptr;
  auto service = factory.capnpToKj(kj::heap<WireProbe>(down));
  kj::Own<kj::WebSocket> endpoint;
  coworkerd::HttpRelayHooks hooks;
  hooks.transferCall = path != Path::NO_TRANSFER;
  hooks.nativeSocket = path != Path::GENERIC;
  if (path == Path::DIRECT || !hooks.nativeSocket || path == Path::RETRY) {
    hooks.bind = coworkerd::IngressWorkerSocket::bind;
  }
  hooks.webSocket = [&](kj::HttpHeaders, kj::Own<kj::WebSocket> socket, coworkerd::HttpRelayUpgrade&) {
    endpoint = kj::mv(socket);
    return kj::Promise<void>(kj::READY_NOW);
  };
  coworkerd::HttpRelayExchange exchange(response, kj::HttpMethod::GET, std::move(hooks));
  if (path == Path::RETRY) exchange.webSocketCall()->committed = kj::none;
  auto pending = service->request(kj::HttpMethod::GET, "http://test/", headers, body, exchange);
  KJ_REQUIRE(!pending.poll(wait) && endpoint.get() != nullptr);
  auto resolved = down.whenResolved();
  const bool direct = kj::dynamicDowncastIfAvailable<coworkerd::IngressWorkerSocket>(*endpoint) != kj::none;
  KJ_REQUIRE(direct == (path == Path::DIRECT));
  if (direct) {
    resolved.wait(wait);
    auto early = down.sendTextRequest();
    early.setText("hello");
    auto send = early.send();
    KJ_REQUIRE(!send.poll(wait));
    endpoint = nullptr;
    KJ_REQUIRE(kj::runCatchingExceptions([&] { send.wait(wait); }) != kj::none);
    return;
  }
  if (path == Path::NATIVE || path == Path::DROP_NATIVE) {
    KJ_REQUIRE(resolved.poll(wait), "the native bridge cannot shorten the socket path");
    resolved.wait(wait);
    if (path == Path::DROP_NATIVE) {
      // A wire capability release still ends the read even without a shortening observer.
      auto read = endpoint->receive();
      KJ_REQUIRE(!read.poll(wait));
      down = nullptr;
      auto error = KJ_REQUIRE_NONNULL(kj::runCatchingExceptions([&] { read.wait(wait); }));
      KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED);
      return;
    }
    size_t charged = 0;
    KJ_REQUIRE(endpoint->setReceiveAllocator([&](size_t size) -> kj::Maybe<kj::Array<kj::byte>> {
      charged += size;
      return kj::heapArray<kj::byte>(size);
    }));
    auto text = down.sendTextRequest();
    text.setText("hello");
    auto writing = text.send();
    auto first = endpoint->receive().wait(wait);
    writing.wait(wait);
    KJ_REQUIRE(first.get<kj::String>() == "hello" && charged >= 5);
    auto close = down.closeRequest();
    close.setCode(1000);
    close.setReason("finished");
    auto closing = close.send();
    auto last = endpoint->receive().wait(wait);
    closing.wait(wait);
    KJ_REQUIRE(last.get<kj::WebSocket::Close>().code == 1000 &&
        last.get<kj::WebSocket::Close>().reason == "finished");
  } else {
    KJ_REQUIRE(!resolved.poll(wait), "generic WebSockets must retain their abort notification");
    endpoint->abort();
    auto error = KJ_REQUIRE_NONNULL(kj::runCatchingExceptions([&] { resolved.wait(wait); }));
    KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED);
  }
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  for (auto end: {End::SUCCESS, End::FAILURE, End::SOCKET_FIRST, End::CANCEL_OWNER,
                 End::FLUSH_FAILURE, End::CANCEL_HTTP, End::REFUSE, End::RETRY}) {
    run(wait, end, false);
    run(wait, end, true);
  }
  for (auto path: {Path::GENERIC, Path::NO_TRANSFER, Path::RETRY, Path::NATIVE, Path::DROP_NATIVE, Path::DIRECT}) {
    retainedPath(wait, path);
  }
}
