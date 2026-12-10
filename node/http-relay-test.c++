#include "http-relay.h"

#include <algorithm>
#include <cstring>
#include <string>

namespace {
struct State {
  std::string bytes;
  unsigned writersClosed = 0, backendDestroyed = 0, completed = 0, late = 0, headers = 0;
  bool aborted = false;
  kj::Own<kj::PromiseFulfiller<void>> release;
};
class Input final: public kj::AsyncInputStream {
public:
  explicit Input(std::string data = {}): data(std::move(data)) {}
  kj::Promise<size_t> tryRead(void* buffer, size_t, size_t max) override {
    auto count = std::min(max, data.size() - position);
    memcpy(buffer, data.data() + position, count);
    position += count;
    return count;
  }
  kj::Maybe<uint64_t> tryGetLength() override { return data.size() - position; }
private:
  std::string data;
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
class Response final: public kj::HttpService::Response {
public:
  explicit Response(State& state): state(state) {}
  kj::Own<kj::AsyncOutputStream> send(unsigned int status, kj::StringPtr, const kj::HttpHeaders&,
      kj::Maybe<uint64_t>) override {
    KJ_REQUIRE(status == 200);
    ++state.headers;
    return kj::heap<Output>(state);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_FAIL_REQUIRE("unexpected upgrade"); }
private:
  State& state;
};
class Backend final: public kj::HttpService {
public:
  enum Mode { KNOWN, EMPTY, UNKNOWN, MISSING, EARLY_FAILURE, DUPLEX };
  Backend(State& state, Mode mode): state(state), mode(mode) {}
  ~Backend() { ++state.backendDestroyed; }
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& input, Response& response) override {
    if (mode == MISSING) co_return;
    kj::Maybe<uint64_t> length;
    if (mode == KNOWN) length = 3;
    if (mode == EMPTY) length = uint64_t(0);
    if (mode == EARLY_FAILURE) length = 10;
    auto output = response.send(200, "OK", headers, length);
    if (mode == DUPLEX) { co_await input.pumpTo(*output); co_return; }
    if (mode != EMPTY && method != kj::HttpMethod::HEAD)
      co_await output->write(kj::StringPtr("abc").asBytes());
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
void known(kj::WaitScope& wait) {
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
}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  const std::string test = argv[1];
  if (test == "known") known(wait);
  else if (test == "unknown") unknown(wait);
  else if (test == "duplex-cancel") duplexAndCancel(wait);
  else KJ_FAIL_REQUIRE("unknown test");
}
