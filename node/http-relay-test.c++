#include "http-relay.h"
#include "execution-http.h"
#include <kj/timer.h>

#include <algorithm>
#include <cstring>
#include <string>
#include <string_view>

namespace {
struct State {
  std::string bytes;
  uint status = 200;
  unsigned writersClosed = 0, backendDestroyed = 0, completed = 0, late = 0, headers = 0;
  bool aborted = false;
  kj::Own<kj::PromiseFulfiller<void>> release;
};
class Input final: public kj::AsyncInputStream {
public:
  explicit Input(std::string data = {}, bool knownLength = true): data(std::move(data)), knownLength(knownLength) {}
  kj::Promise<size_t> tryRead(void* buffer, size_t, size_t max) override {
    auto count = std::min(max, data.size() - position);
    memcpy(buffer, data.data() + position, count);
    position += count;
    return count;
  }
  kj::Maybe<uint64_t> tryGetLength() override {
    if (!knownLength) return kj::none;
    return data.size() - position;
  }
private:
  std::string data;
  bool knownLength;
  size_t position = 0;
};
class Output final: public kj::AsyncOutputStream {
public:
  explicit Output(State& state): state(state) {}
  ~Output() { ++state.writersClosed; }
  kj::Promise<void> write(kj::ArrayPtr<const kj::byte> data) override {
    state.bytes.append(reinterpret_cast<const char*>(data.begin()), data.size());
    return kj::READY_NOW;
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
    for (auto piece: pieces) state.bytes.append(reinterpret_cast<const char*>(piece.begin()), piece.size());
    return kj::READY_NOW;
  }
  kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
  void abortWrite(kj::Exception&&) override { state.aborted = true; }
private:
  State& state;
};
class DisconnectedInput final: public kj::AsyncInputStream {
public:
  kj::Promise<size_t> tryRead(void*, size_t, size_t) override {
    return KJ_EXCEPTION(DISCONNECTED, "client upload interrupted");
  }
};
class RefusingSink final: public kj::AsyncOutputStream {
public:
  kj::Promise<void> write(kj::ArrayPtr<const kj::byte>) override {
    return KJ_EXCEPTION(DISCONNECTED, "backend stopped reading");
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>>) override {
    return KJ_EXCEPTION(DISCONNECTED, "backend stopped reading");
  }
  kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
};
class Response final: public kj::HttpService::Response {
public:
  explicit Response(State& state): state(state) {}
  kj::Own<kj::AsyncOutputStream> send(unsigned int status, kj::StringPtr, const kj::HttpHeaders&,
      kj::Maybe<uint64_t>) override {
    KJ_REQUIRE(status == state.status);
    ++state.headers;
    return kj::heap<Output>(state);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_FAIL_REQUIRE("unexpected upgrade"); }
private:
  State& state;
};
class Backend final: public kj::HttpService {
public:
  enum Mode { KNOWN, EMPTY, UNKNOWN, MISSING, EARLY_FAILURE, EARLY_RESPONSE, DUPLEX, HOLD_AFTER_READ_FAILURE, REFUSING_SINK };
  Backend(State& state, Mode mode): state(state), mode(mode) {}
  ~Backend() { ++state.backendDestroyed; }
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& input, Response& response) override {
    if (mode == MISSING) co_return;
    if (mode == HOLD_AFTER_READ_FAILURE) {
      kj::byte value;
      co_await input.tryRead(&value, 1, 1).then([](size_t) {
        KJ_FAIL_REQUIRE("the fixture input did not fail");
      }, [](kj::Exception&& error) {
        KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED);
      });
      co_await kj::Promise<void>(kj::NEVER_DONE);
    }
    if (mode == REFUSING_SINK) {
      RefusingSink sink;
      co_await input.pumpTo(sink).then([](uint64_t) {
        KJ_FAIL_REQUIRE("the fixture sink accepted the upload");
      }, [](kj::Exception&& error) {
        KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED &&
            error.getDescription() == "backend stopped reading");
      });
      // Keep the pipe reader live until the test lets this response proceed.
      auto gate = kj::newPromiseAndFulfiller<void>();
      state.release = kj::mv(gate.fulfiller);
      co_await gate.promise;
    }
    kj::Maybe<uint64_t> length;
    if (mode == KNOWN || mode == EARLY_RESPONSE || mode == REFUSING_SINK) length = 3;
    if (mode == EMPTY) length = uint64_t(0);
    if (mode == EARLY_FAILURE) length = 10;
    auto output = response.send(state.status, "Fixture response", headers, length);
    if (mode == DUPLEX) { co_await input.pumpTo(*output); co_return; }
    if (mode != EMPTY && method != kj::HttpMethod::HEAD)
      co_await output->write(kj::StringPtr("abc").asBytes());
    if (mode == EARLY_RESPONSE || mode == REFUSING_SINK) co_return;
    if (mode == EARLY_FAILURE) KJ_FAIL_REQUIRE("backend failed during body");
    auto gate = kj::newPromiseAndFulfiller<void>();
    state.release = kj::mv(gate.fulfiller);
    co_await gate.promise;
  }
private:
  State& state;
  Mode mode;
};
struct Errors final: kj::TaskSet::ErrorHandler {
  void taskFailed(kj::Exception&&) override { KJ_FAIL_REQUIRE("unexpected background error"); }
};
coworkerd::HttpRelayHooks hooks(State& state) {
  return {
    .complete = [&state] { ++state.completed; return uint64_t(42); },
    .lateFailure = [&state](const kj::Exception&, uint64_t completedAt) {
      KJ_REQUIRE(completedAt == 42 && state.writersClosed == 1);
      ++state.late;
    },
  };
}
void bodylessPipeline(kj::WaitScope& wait) {
  // Keep the first backend alive across the next requests, server drain
  // and connection destruction. It must see only its own headers and EOF.
  struct Pipeline final: kj::HttpService {
    struct Worker final: kj::HttpService {
      explicit Worker(Pipeline& owner): owner(owner) {}
      kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
          kj::AsyncInputStream& input, Response& response) override {
        kj::HttpHeaders reply(owner.table);
        if (url == "/pending") {
          owner.started = true;
          KJ_DEFER(owner.canceled = true);
          co_await kj::Promise<void>(kj::NEVER_DONE);
        }
        if (url == "/held" || method == kj::HttpMethod::HEAD) {
          KJ_REQUIRE(input.tryGetLength().orDefault(1) == 0);
          KJ_REQUIRE(kj::dynamicDowncastIfAvailable<kj::NullStream>(input) != kj::none);
          response.send(200, "OK", reply, uint64_t(0));
          if (url == "/held") {
            auto gate = kj::newPromiseAndFulfiller<void>();
            owner.release = kj::mv(gate.fulfiller);
            co_await gate.promise;
            KJ_REQUIRE(url == "/held" && headers.get(kj::HttpHeaderId::HOST).orDefault(nullptr) == "one");
          }
          kj::byte byte;
          auto count = co_await input.tryRead(&byte, 1, 1);
          KJ_REQUIRE(count == 0);
          ++owner.eof;
        } else {
          auto data = co_await input.readAllText();
          owner.bytes.append(data.cStr(), data.size());
          response.send(200, "OK", reply, uint64_t(0));
        }
      }
      Pipeline& owner;
    };
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& input, Response& response) override {
      return coworkerd::relayHttp(tasks, kj::heap<Worker>(*this), method, kj::str(url), headers.clone(),
          input, response, {});
    }
    unsigned eof = 0;
    bool started = false, canceled = false;
    std::string bytes;
    kj::Own<kj::PromiseFulfiller<void>> release;
    kj::HttpHeaderTable table;
    Errors errors;
    kj::TaskSet tasks{errors};
  } service;
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  kj::HttpServer server(timer, service.table, service);
  {
    auto pipe = kj::newTwoWayPipe();
    auto serving = server.listenHttp(kj::mv(pipe.ends[0]));
    auto requests = kj::StringPtr(
        "GET /held HTTP/1.1\r\nHost: one\r\n\r\n"
        "HEAD /empty HTTP/1.1\r\nHost: two\r\nContent-Length: 0\r\n\r\n"
        "GET /fixed HTTP/1.1\r\nHost: two\r\nContent-Length: 3\r\n\r\nabc"
        "GET /chunked HTTP/1.1\r\nHost: two\r\nTransfer-Encoding: chunked\r\n\r\n3\r\ndef\r\n0\r\n\r\n");
    pipe.ends[1]->write(requests.asBytes()).wait(wait);
    pipe.ends[1]->shutdownWrite();
    auto replies = pipe.ends[1]->readAllText().wait(wait);
    serving.wait(wait);
    std::string_view lines(replies.cStr(), replies.size());
    for (unsigned i = 0; i < 4; ++i) {
      KJ_REQUIRE(lines.starts_with("HTTP/1.1 200 OK\r\n") && lines.contains("\r\n\r\n"));
      lines.remove_prefix(lines.find("\r\n\r\n") + 4);
    }
    KJ_REQUIRE(lines.empty() && service.bytes == "abcdef" && service.eof == 1);
  }
  {
    auto pipe = kj::newTwoWayPipe();
    auto serving = server.listenHttp(kj::mv(pipe.ends[0]));
    pipe.ends[1]->write(kj::StringPtr("GET /pending HTTP/1.1\r\nHost: one\r\n\r\n").asBytes()).wait(wait);
    KJ_REQUIRE(!serving.poll(wait) && service.started);
    pipe.ends[1] = nullptr;
    serving.wait(wait);
    KJ_REQUIRE(service.canceled);
  }
  server.drain().wait(wait);
  KJ_REQUIRE(service.release.get() != nullptr);
  service.release->fulfill();
  service.tasks.onEmpty().wait(wait);
  KJ_REQUIRE(service.eof == 2);
}
void known(kj::WaitScope& wait) {
  bodylessPipeline(wait);
  for (auto mode: {Backend::KNOWN, Backend::EMPTY}) for (auto method: {kj::HttpMethod::GET, kj::HttpMethod::HEAD}) {
    State state;
    Errors errors; kj::TaskSet tasks(errors);
    kj::HttpHeaderTable table;
    Input input;
    auto client = kj::heap<Response>(state);
    auto pending = coworkerd::relayHttp(tasks, kj::heap<Backend>(state, mode), method,
        kj::str("http://test/"), kj::HttpHeaders(table), input, *client, hooks(state));
    pending.wait(wait);
    KJ_REQUIRE(state.completed == 1 && state.writersClosed == 1 && state.backendDestroyed == 0);
    KJ_REQUIRE(state.bytes == (method == kj::HttpMethod::GET && mode == Backend::KNOWN ? "abc" : ""));
    // The caller and response can disappear while a late backend is retained.
    client = nullptr;
    KJ_REQUIRE(state.release.get() != nullptr);
    state.release->reject(KJ_EXCEPTION(FAILED, "late backend failure"));
    tasks.onEmpty().wait(wait);
    KJ_REQUIRE(state.late == 1 && state.backendDestroyed == 1 && state.completed == 1 && !state.aborted);
  }
}
void unknown(kj::WaitScope& wait) {
  for (bool fail: {false, true}) {
    State state;
    Errors errors; kj::TaskSet tasks(errors);
    kj::HttpHeaderTable table;
    Input input; Response client(state);
    auto pending = coworkerd::relayHttp(tasks, kj::heap<Backend>(state, Backend::UNKNOWN), kj::HttpMethod::GET,
        kj::str("http://test/"), kj::HttpHeaders(table), input, client, hooks(state));
    KJ_REQUIRE(!pending.poll(wait) && state.bytes == "abc" && state.completed == 0 && state.writersClosed == 0);
    if (fail) state.release->reject(KJ_EXCEPTION(FAILED, "unknown-length body failed"));
    else state.release->fulfill();
    const auto failure = kj::runCatchingExceptions([&] { pending.wait(wait); });
    KJ_REQUIRE((failure != kj::none) == fail && state.aborted == fail && state.late == 0);
    KJ_REQUIRE(state.completed == (fail ? 0 : 1) && state.writersClosed == 1 && state.backendDestroyed == 1);
  }
  for (auto mode: {Backend::MISSING, Backend::EARLY_FAILURE}) {
    State state;
    Errors errors; kj::TaskSet tasks(errors);
    kj::HttpHeaderTable table;
    Input input; Response client(state);
    auto pending = coworkerd::relayHttp(tasks, kj::heap<Backend>(state, mode), kj::HttpMethod::GET,
        kj::str("http://test/"), kj::HttpHeaders(table), input, client, hooks(state));
    KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(wait); }) != kj::none);
    KJ_REQUIRE(state.completed == 0 && state.late == 0 && state.backendDestroyed == 1);
    KJ_REQUIRE(state.aborted == (mode == Backend::EARLY_FAILURE));
  }
}
void duplexAndCancel(kj::WaitScope& wait) {
  State state;
  Errors errors; kj::TaskSet tasks(errors);
  kj::HttpHeaderTable table;
  Input input("duplex body"); Response client(state);
  coworkerd::relayHttp(tasks, kj::heap<Backend>(state, Backend::DUPLEX), kj::HttpMethod::POST,
      kj::str("http://test/"), kj::HttpHeaders(table), input, client, hooks(state)).wait(wait);
  KJ_REQUIRE(state.bytes == "duplex body" && state.completed == 1 && state.backendDestroyed == 1);
  State canceled;
  Input empty; Response other(canceled);
  auto pending = coworkerd::relayHttp(tasks, kj::heap<Backend>(canceled, Backend::UNKNOWN), kj::HttpMethod::GET,
      kj::str("http://test/"), kj::HttpHeaders(table), empty, other, hooks(canceled));
  KJ_REQUIRE(!pending.poll(wait) && canceled.bytes == "abc");
  pending = nullptr;
  KJ_REQUIRE(canceled.backendDestroyed == 1 && canceled.writersClosed == 1 && canceled.completed == 0);
}
void duplexUnknownLength(kj::WaitScope& wait) {
  State state;
  Errors errors; kj::TaskSet tasks(errors);
  kj::HttpHeaderTable table;
  Input input("unknown-length body", false);
  Response client(state);
  auto pending = coworkerd::relayHttp(tasks, kj::heap<Backend>(state, Backend::DUPLEX), kj::HttpMethod::POST,
      kj::str("http://test/"), kj::HttpHeaders(table), input, client, hooks(state));
  KJ_REQUIRE(pending.poll(wait), "the backend is still waiting for upload EOF");
  pending.wait(wait);
  KJ_REQUIRE(state.bytes == "unknown-length body" && state.completed == 1 && state.backendDestroyed == 1);
}
void earlyResponse(kj::WaitScope& wait) {
  Errors errors; kj::TaskSet tasks(errors);
  kj::HttpHeaderTable table;
  State refusal;
  refusal.status = 503;
  Input input("unread request body");
  Response client(refusal);
  coworkerd::relayHttp(tasks, kj::heap<Backend>(refusal, Backend::EARLY_RESPONSE),
      kj::HttpMethod::POST, kj::str("http://test/"), kj::HttpHeaders(table), input, client, hooks(refusal)).wait(wait);
  KJ_REQUIRE(refusal.headers == 1 && refusal.bytes == "abc" && refusal.completed == 1 && !refusal.aborted);

  DisconnectedInput disconnected;
  State canceled;
  Response other(canceled);
  const auto failure = kj::runCatchingExceptions([&] {
    coworkerd::relayHttp(tasks, kj::heap<Backend>(canceled, Backend::DUPLEX),
        kj::HttpMethod::POST, kj::str("http://test/"), kj::HttpHeaders(table), disconnected, other, hooks(canceled)).wait(wait);
  });
  const auto& error = KJ_REQUIRE_NONNULL(failure);
  KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED &&
      error.getDescription() == "client upload interrupted" && canceled.completed == 0);
}
void clientUploadDisconnect(kj::WaitScope& wait) {
  Errors errors; kj::TaskSet tasks(errors);
  kj::HttpHeaderTable table;
  State state;
  DisconnectedInput input;
  Response client(state);
  bool busyTaskFinished = false;
  auto keepRunnable = [&]() -> kj::Promise<void> {
    for (unsigned i = 0; i < 100; ++i) co_await kj::yield();
    busyTaskFinished = true;
  };
  tasks.add(keepRunnable());
  auto upload = coworkerd::relayHttp(tasks, kj::heap<Backend>(state, Backend::HOLD_AFTER_READ_FAILURE),
      kj::HttpMethod::POST, kj::str("http://test/"), kj::HttpHeaders(table), input, client, hooks(state));
  upload.then([] {
    KJ_FAIL_REQUIRE("the relay ignored the client read failure");
  }, [&](kj::Exception&& error) {
    KJ_REQUIRE(!busyTaskFinished, "reporting the upload error waited for the busy task");
    KJ_REQUIRE(error.getType() == kj::Exception::Type::DISCONNECTED &&
        error.getDescription() == "client upload interrupted");
  }).wait(wait);
}
void backendUploadDisconnect(kj::WaitScope& wait) {
  Errors errors; kj::TaskSet tasks(errors);
  kj::HttpHeaderTable table;
  State refusal;
  refusal.status = 503;
  Input input("request body refused by the sink");
  Response client(refusal);
  auto pending = coworkerd::relayHttp(tasks, kj::heap<Backend>(refusal, Backend::REFUSING_SINK),
      kj::HttpMethod::POST, kj::str("http://test/"), kj::HttpHeaders(table), input, client, hooks(refusal));
  KJ_REQUIRE(!pending.poll(wait) && refusal.release.get() != nullptr,
      "the backend could not finish its response after declining the upload");
  refusal.release->fulfill();
  pending.wait(wait);
  KJ_REQUIRE(refusal.headers == 1 && refusal.bytes == "abc" && refusal.completed == 1 && !refusal.aborted);
}
void retireUpgradeDispatcher(kj::WaitScope& wait) {
  class Dispatcher final: public coworkerd::v1::rpc::EventDispatcher::Server {
  public:
    explicit Dispatcher(bool& retired): retired(retired) {}
    ~Dispatcher() { retired = true; }
  private:
    bool& retired;
  };
  class Upgrade final: public kj::HttpService {
  public:
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders& headers,
        kj::AsyncInputStream&, Response& response) override {
      auto& receiver = KJ_ASSERT_NONNULL(kj::dynamicDowncastIfAvailable<
          capnp::HttpOverCapnpFactory::WebSocketReceiver>(response));
      auto pipe = kj::newWebSocketPipe();
      receiver.takeWebSocket(headers, kj::mv(pipe.ends[0]));
      return kj::READY_NOW;
    }
  };
  State state;
  Errors errors;
  kj::TaskSet tasks(errors);
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  kj::HttpHeaderTable table;
  Input input;
  Response client(state);
  {
    bool declined = false;
    coworkerd::OpenEvent rejected{kj::heap<Dispatcher>(declined), kj::READY_NOW};
    coworkerd::HttpRelayHooks upgrade;
    upgrade.webSocket = [](kj::HttpHeaders, kj::Own<kj::WebSocket>, coworkerd::HttpRelayUpgrade&) -> kj::Promise<void> {
      KJ_FAIL_REQUIRE("ordinary response unexpectedly upgraded");
    };
    coworkerd::relayExecutionHttp(tasks, kj::heap<Backend>(state, Backend::KNOWN), std::move(rejected), nullptr,
        timer, kj::HttpMethod::GET, kj::str("http://test/"), kj::HttpHeaders(table), input, client,
        std::move(upgrade)).wait(wait);
    KJ_REQUIRE(declined && state.backendDestroyed == 0 && state.bytes == "abc",
        "the ordinary response retained the dispatcher until backend settlement");
    state.release->fulfill();
    tasks.onEmpty().wait(wait);
  }
  bool retired = false, settled = false;
  auto adopted = kj::newPromiseAndFulfiller<void>();
  coworkerd::OpenEvent opened{kj::heap<Dispatcher>(retired), kj::READY_NOW};
  coworkerd::HttpRelayHooks hooks;
  hooks.webSocket = [&](kj::HttpHeaders, kj::Own<kj::WebSocket> socket, coworkerd::HttpRelayUpgrade&) {
    return adopted.promise.attach(kj::mv(socket));
  };
  hooks.webSocketSettled = [&](const kj::Exception* error) { KJ_REQUIRE(!error); settled = true; };
  auto exchange = coworkerd::relayExecutionHttp(tasks, kj::heap<Upgrade>(), std::move(opened), nullptr,
      timer, kj::HttpMethod::GET, kj::str("http://test/"), kj::HttpHeaders(table), input, client, std::move(hooks));
  KJ_REQUIRE(!exchange.poll(wait) && settled);
  KJ_REQUIRE(retired, "the adopted socket retained the ordinary dispatcher after backend settlement");
  adopted.fulfiller->fulfill();
  exchange.wait(wait);
}

void detachedUpgrade(kj::WaitScope& wait) {
  class PendingUpgrade final: public kj::HttpService {
  public:
    PendingUpgrade(bool& destroyed, kj::Promise<void> end): destroyed(destroyed), end(kj::mv(end)) {}
    ~PendingUpgrade() noexcept(false) { destroyed = true; }
    kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders& headers,
        kj::AsyncInputStream&, Response& response) override {
      auto& receiver = KJ_ASSERT_NONNULL(kj::dynamicDowncastIfAvailable<
          capnp::HttpOverCapnpFactory::WebSocketReceiver>(response));
      auto pipe = kj::newWebSocketPipe();
      receiver.takeWebSocket(headers, kj::mv(pipe.ends[0]));
      return end.attach(kj::mv(pipe.ends[1]));
    }
  private:
    bool& destroyed;
    kj::Promise<void> end;
  };
  for (int scenario = 0; scenario < 4; ++scenario) {
    State state;
    Errors errors;
    bool destroyed = false, socketEnded = false, workerEnded = false;
    kj::TaskSet background(errors), live(errors);
    kj::HttpHeaderTable table;
    auto flush = kj::newPromiseAndFulfiller<void>();
    auto worker = kj::newPromiseAndFulfiller<void>();
    auto endpoint = kj::newPromiseAndFulfiller<void>();
    {
      Input input;
      Response client(state);
      coworkerd::HttpRelayHooks hooks;
      hooks.webSocket = [&](kj::HttpHeaders, kj::Own<kj::WebSocket> socket,
                            coworkerd::HttpRelayUpgrade& transfer) -> kj::Promise<void> {
        co_await flush.promise;
        transfer.lifetime = endpoint.promise.attach(kj::mv(socket), kj::defer([&] { socketEnded = true; }));
        transfer.owner = &live;
      };
      hooks.webSocketSettled = [&](const kj::Exception* error) { KJ_REQUIRE(!error); workerEnded = true; };
      auto pending = coworkerd::relayHttp(background, kj::heap<PendingUpgrade>(destroyed, kj::mv(worker.promise)),
          kj::HttpMethod::GET, kj::str("http://test/"), kj::HttpHeaders(table), input, client, std::move(hooks));
      KJ_REQUIRE(!pending.poll(wait) && !destroyed && live.isEmpty());
      if (scenario == 3) {
        flush.fulfiller->reject(KJ_EXCEPTION(DISCONNECTED, "partial 101"));
        KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(wait); }) != kj::none);
        KJ_REQUIRE(live.isEmpty() && destroyed && !workerEnded);
        continue;
      }
      flush.fulfiller->fulfill();
      pending.wait(wait);
      KJ_REQUIRE(!live.isEmpty() && !destroyed && !socketEnded && !workerEnded);
    }
    // The Response and the request have gone away. Keep the caller alive only
    // until its own terminal receipt, or until the socket is canceled.
    if (scenario == 0) {
      worker.fulfiller->fulfill();
      KJ_REQUIRE(!live.onEmpty().poll(wait) && workerEnded && destroyed && !socketEnded);
    }
    if (scenario == 2) live.clear();
    else endpoint.fulfiller->fulfill();
    live.onEmpty().wait(wait);
    KJ_REQUIRE(socketEnded && destroyed && workerEnded == (scenario == 0));
  }
}

void executionLifecycle(kj::WaitScope& wait) {
  retireUpgradeDispatcher(wait);
  detachedUpgrade(wait);
  for (uint status: {200u, 503u}) for (int scenario = 0; scenario < 6; ++scenario) {
    State state;
    state.status = status;
    Errors errors; kj::TaskSet tasks(errors);
    kj::HttpHeaderTable table;
    kj::TimerImpl timer(kj::origin<kj::TimePoint>() + 100 * kj::SECONDS);
    auto lease = std::make_shared<coworkerd::RequestLease>(timer);
    unsigned starts = 0, finishes = 0, outcomes = 0, responses = 0, releases = 0;
    int64_t responseAt = 0, releaseAt = 0;
    coworkerd::OpenEvent opened{nullptr, kj::READY_NOW};
    opened.httpEvents = {
      [&] { ++starts; }, [&] { ++finishes; },
      [&](uint reported, kj::StringPtr code) { KJ_REQUIRE(reported == status && code.size() == 0); ++outcomes; }
    };
    opened.responseCompleted = [&](int64_t at) {
      ++responses; responseAt = at;
      lease->beginDrainAt(kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS);
    };
    opened.requestReleased = [&](int64_t at) {
      ++releases; releaseAt = at;
      lease->abandonAt(kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS);
    };
    Input input; auto client = kj::heap<Response>(state);
    const auto mode = scenario < 2 ? Backend::KNOWN : scenario == 5 ? Backend::MISSING : Backend::UNKNOWN;
    auto pending = coworkerd::relayExecutionHttp(tasks, kj::heap<Backend>(state, mode),
        std::move(opened), lease, timer, kj::HttpMethod::GET,
        kj::str("http://test/"), kj::HttpHeaders(table), input, *client, hooks(state));
    if (scenario < 2) {
      pending.wait(wait);
      KJ_REQUIRE(starts == 1 && finishes == 0 && outcomes == 0 && responses == 1 && releases == 1 &&
          responseAt == releaseAt && !lease->wasAbandoned() && lease->remainingMs() == 30000);
      client = nullptr; // Known-length response no longer owns the client.
      timer.advanceTo(timer.now() + 5 * kj::SECONDS);
      if (scenario == 0) state.release->fulfill();
      else state.release->reject(KJ_EXCEPTION(FAILED, "late native HTTP failure"));
      tasks.onEmpty().wait(wait);
      KJ_REQUIRE(finishes == 1 && outcomes == (scenario == 0 ? 1 : 0) &&
          responses == 1 && releases == 1 && lease->remainingMs() == 25000 &&
          state.late == (scenario == 1 ? 1 : 0));
    } else if (scenario < 5) {
      KJ_REQUIRE(!pending.poll(wait) && starts == 1 && finishes == 0);
      timer.advanceTo(timer.now() + 2 * kj::SECONDS);
      if (scenario == 2) pending = nullptr;
      else {
        if (scenario == 3) lease->close();
        else state.release->reject(KJ_EXCEPTION(FAILED, "backend body failed"));
        KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(wait); }) != kj::none);
      }
      KJ_REQUIRE(finishes == 1 && outcomes == 0 && responses == 0 && releases == 1 &&
          releaseAt == 102'000'000'000ll && state.backendDestroyed == 1 && state.writersClosed == 1,
          "CONTROL classification owns a failed response's status and limit code");
      KJ_REQUIRE(scenario == 3 ? lease->isClosed() : lease->wasAbandoned());
    } else {
      KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(wait); }) != kj::none);
      KJ_REQUIRE(starts == 0 && finishes == 1 && outcomes == 0 && responses == 0 && releases == 1);
    }
  }
  // SQL cancellation follows backend failure/cancel, not a completed response.
  kj::TimerImpl timer(kj::origin<kj::TimePoint>() + 100 * kj::SECONDS);
  for (bool cancel: {false, true}) {
    State state; kj::HttpHeaderTable table;
    unsigned canceled = 0;
    coworkerd::ExecutionHttpService service(kj::heap<Backend>(state, cancel ? Backend::UNKNOWN : Backend::DUPLEX),
        {}, timer, {}, [&] { ++canceled; });
    Input input("sql"); Response response(state);
    auto request = service.request(kj::HttpMethod::POST, "http://test/", kj::HttpHeaders(table), input, response);
    if (cancel) { KJ_REQUIRE(!request.poll(wait)); request = nullptr; }
    else request.wait(wait);
    KJ_REQUIRE(canceled == (cancel ? 1 : 0));
  }
  // One grant authorizes one HTTP operation, even when its first request has
  // completed and the caller still retains the service capability.
  State state;
  kj::HttpHeaderTable table;
  unsigned starts = 0, finishes = 0;
  coworkerd::ExecutionHttpService service(kj::heap<Backend>(state, Backend::DUPLEX),
      {[&] { ++starts; }, [&] { ++finishes; }, {}}, timer, {});
  Input input("once"); Response client(state);
  service.request(kj::HttpMethod::POST, "http://test/", kj::HttpHeaders(table), input, client).wait(wait);
  Input second("twice");
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    service.request(kj::HttpMethod::POST, "http://test/", kj::HttpHeaders(table), second, client).wait(wait);
  }) != kj::none);
  KJ_REQUIRE(starts == 1 && finishes == 1 && state.bytes == "once");
}
}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  const std::string test = argv[1];
  if (test == "known") known(wait);
  else if (test == "unknown") unknown(wait);
  else if (test == "duplex-cancel") duplexAndCancel(wait);
  else if (test == "duplex-unknown-length") duplexUnknownLength(wait);
  else if (test == "early-response") earlyResponse(wait);
  else if (test == "client-upload-disconnect") clientUploadDisconnect(wait);
  else if (test == "backend-upload-disconnect") backendUploadDisconnect(wait);
  else if (test == "execution-lifecycle") executionLifecycle(wait);
  else KJ_FAIL_REQUIRE("unknown test");
}
