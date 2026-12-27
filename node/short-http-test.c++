#include "short-http.h"
#include "rpc-clock.h"
#include <capnp/compat/byte-stream.h>
#include <string>

namespace {
namespace rpc = coworkerd::v1::rpc;
namespace http = coworkerd::short_http;

enum class Mode {
  SMALL, EMPTY, LIMIT, LARGE, UNKNOWN, LONG_HEADERS, MISSING, SHORT, LONG, ABORT, FAIL, BLOCK,
  BEFORE_HEADERS, BEFORE_CLAIM, BEFORE_BODY, SPLIT, AFTER_BODY, SPLIT_SHORT, SPLIT_LONG
};
struct State {
  Mode mode = Mode::SMALL;
  unsigned int calls = 0, writes = 0, destroyed = 0;
  kj::Own<kj::PromiseFulfiller<void>> release, cutoff;

  kj::Promise<void> pause() {
    auto gate = kj::newPromiseAndFulfiller<void>();
    release = kj::mv(gate.fulfiller);
    cutoff->fulfill();
    return kj::mv(gate.promise);
  }
};

class Backend final: public kj::HttpService {
public:
  explicit Backend(State& state): state(state) {}
  ~Backend() { ++state.destroyed; }
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    ++state.calls;
    co_await kj::evalLater([] {});
    KJ_REQUIRE(method == kj::HttpMethod::GET && url == "https://unit.test/a?b=c" &&
        body.tryGetLength().orDefault(1) == 0 && headers.get(kj::HttpHeaderId::HOST).orDefault("") == "unit.test");
    auto mode = state.mode;
    if (mode == Mode::MISSING) co_return;
    auto fields = headers.clone();
    fields.addPtrPtr("Set-Cookie", "a=1");
    fields.addPtrPtr("Set-Cookie", "b=2");
    if (mode == Mode::LONG_HEADERS) fields.addPtr("X-Long", kj::str(std::string(http::METADATA_LIMIT, 'H').c_str()));
    kj::Maybe<uint64_t> length = 3;
    if (mode == Mode::EMPTY) length = uint64_t(0);
    if (mode == Mode::UNKNOWN || mode == Mode::BLOCK) length = kj::none;
    if (mode == Mode::LARGE || mode == Mode::LIMIT) length = http::BODY_LIMIT + (mode == Mode::LARGE);
    if (mode == Mode::SHORT) length = 4;
    if (mode == Mode::LONG) length = 2;
    if (mode == Mode::BEFORE_HEADERS || mode == Mode::BEFORE_CLAIM) co_await state.pause();
    auto out = response.send(202, "A response", fields, length);
    if (mode == Mode::BEFORE_BODY) co_await state.pause();
    if (mode == Mode::EMPTY) co_return;
    if (mode == Mode::LARGE || mode == Mode::LIMIT) {
      std::string data(KJ_ASSERT_NONNULL(length), 'L');
      co_await out->write(kj::arrayPtr(data.data(), data.size()).asBytes());
    } else {
      auto first = kj::StringPtr("ab").asBytes();
      const kj::byte zero = 0;
      kj::ArrayPtr<const kj::byte> pieces[] = {first, kj::arrayPtr(&zero, 1)};
      if (mode == Mode::SPLIT || mode == Mode::SPLIT_SHORT || mode == Mode::SPLIT_LONG) {
        co_await out->write(first);
        co_await state.pause();
        if (mode == Mode::SPLIT_SHORT) co_return;
        co_await out->write(mode == Mode::SPLIT_LONG ? pieces[0] : pieces[1]);
      } else co_await out->write(pieces);
    }
    ++state.writes;
    if (mode == Mode::AFTER_BODY) co_await state.pause();
    if (mode == Mode::ABORT) out->abortWrite(KJ_EXCEPTION(FAILED, "aborted"));
    if (mode == Mode::FAIL) KJ_FAIL_REQUIRE("backend failed after writing");
    if (mode == Mode::BLOCK) {
      auto gate = kj::newPromiseAndFulfiller<void>();
      state.release = kj::mv(gate.fulfiller);
      co_await gate.promise;
    }
  }
private:
  State& state;
};

class Peer final: public rpc::PeerServer::Server {
public:
  Peer(State& state, const kj::HttpHeaderTable& table, capnp::HttpOverCapnpFactory& factory)
      : state(state), table(table), factory(factory) {}
  kj::Promise<void> keepAlive(KeepAliveContext) override { return kj::READY_NOW; }
  kj::Promise<void> shortObject(ShortObjectContext ctx) override {
    auto cutoff = kj::newPromiseAndFulfiller<void>();
    state.cutoff = kj::mv(cutoff.fulfiller);
    kj::Own<kj::HttpService> backend = kj::heap<Backend>(state);
    if (state.mode == Mode::SMALL) backend = factory.capnpToKj(factory.kjToCapnp(kj::mv(backend)));
    co_await http::serve(ctx.getParams().getHttp(), ctx.initResults().initResult().initHttp(),
        kj::mv(backend), table, factory, kj::mv(cutoff.promise));
  }
private:
  State& state;
  const kj::HttpHeaderTable& table;
  capnp::HttpOverCapnpFactory& factory;
};

class Consumer final: public kj::HttpService::Response {
public:
  std::string data;
  unsigned int responses = 0;
  kj::Own<kj::AsyncOutputStream> send(unsigned int status, kj::StringPtr text, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t>) override {
    KJ_REQUIRE(++responses == 1 && status == 202 && text == "A response");
    std::string cookies;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (name == "Set-Cookie") cookies.append(value.begin(), value.size());
    });
    KJ_REQUIRE(cookies == "a=1b=2");
    return kj::heap<Output>(data);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override { KJ_FAIL_REQUIRE("unexpected upgrade"); }
private:
  class Output final: public kj::AsyncOutputStream {
  public:
    explicit Output(std::string& data): data(data) {}
    kj::Promise<void> write(kj::ArrayPtr<const kj::byte> bytes) override {
      data.append(reinterpret_cast<const char*>(bytes.begin()), bytes.size());
      return kj::READY_NOW;
    }
    kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const kj::byte>> pieces) override {
      for (auto piece : pieces) co_await write(piece);
    }
    kj::Promise<void> whenWriteDisconnected() override { return kj::NEVER_DONE; }
  private:
    std::string& data;
  };
};

void checkEligibility(const kj::HttpHeaderTable& table) {
  kj::NullStream empty;
  kj::HttpHeaders headers(table);
  auto get = [&] { return http::eligible(kj::HttpMethod::GET, "/", headers, empty); };
  KJ_REQUIRE(get());
  KJ_REQUIRE(!http::eligible(kj::HttpMethod::GET, "/bad url", headers, empty));
  KJ_REQUIRE(!http::eligible(kj::HttpMethod::POST, "/", headers, empty));
  auto unknown = kj::newOneWayPipe();
  auto nonempty = kj::newOneWayPipe(1);
  KJ_REQUIRE(!http::eligible(kj::HttpMethod::GET, "/", headers, *unknown.in));
  KJ_REQUIRE(!http::eligible(kj::HttpMethod::GET, "/", headers, *nonempty.in));
  headers.setPtr(kj::HttpHeaderId::UPGRADE, "h2c");
  KJ_REQUIRE(!get());
  headers.clear();
  headers.setPtr(kj::HttpHeaderId::TRANSFER_ENCODING, "chunked");
  KJ_REQUIRE(!get());
  headers.clear();
  headers.setPtr(kj::HttpHeaderId::CONTENT_LENGTH, "3");
  KJ_REQUIRE(!get());
  headers.clear();
  headers.addPtr("X-Long", kj::str(std::string(http::METADATA_LIMIT, 'H').c_str()));
  KJ_REQUIRE(!get());
}

void run() {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  capnp::ByteStreamFactory bytes;
  kj::HttpHeaderTable::Builder builder;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto table = builder.build();
  checkEligibility(*table);
  State state;
  auto pipe = io.provider->newTwoWayPipe();
  coworkerd::RpcMessageCounts a, b;
  coworkerd::CoarseTwoPartyServer server(kj::heap<Peer>(state, *table, factory));
  auto serving = server.accept(*pipe.ends[0], &b).eagerlyEvaluate(nullptr);
  coworkerd::CoarseTwoPartyClient client(*pipe.ends[1], a);
  auto peer = client.bootstrap().castAs<rpc::PeerServer>();
  kj::HttpHeaders headers(*table);
  headers.setPtr(kj::HttpHeaderId::HOST, "unit.test");
  kj::NullStream empty;
  auto call = [&](Mode mode) {
    state.mode = mode;
    auto request = peer.shortObjectRequest();
    http::encode(request.initHttp(), "https://unit.test/a?b=c", headers);
    return request.send().wait(wait);
  };
  auto drain = [&] { peer.keepAliveRequest().send().wait(wait); };

  // Warm the connection and release the bootstrap question before counting.
  peer.whenResolved().wait(wait);
  for (auto mode : {Mode::SMALL, Mode::EMPTY, Mode::LIMIT, Mode::LARGE, Mode::UNKNOWN, Mode::LONG_HEADERS}) {
    const auto calls = state.calls, writes = state.writes;
    const bool stream = mode == Mode::LARGE || mode == Mode::UNKNOWN || mode == Mode::LONG_HEADERS;
    auto response = call(mode);
    auto reply = response.getResult().getHttp();
    KJ_REQUIRE(reply.isStream() == stream && state.calls == calls + 1);
    if (stream) KJ_REQUIRE(state.writes == writes, "backend wrote without a consumer");
    else KJ_REQUIRE(reply.totalSize().capCount == 0);
    auto service = http::replay(reply, factory, *table);
    Consumer out;
    service->request(kj::HttpMethod::GET, "/", headers, empty, out).wait(wait);
    KJ_REQUIRE(out.responses == 1 && state.calls == calls + 1);
    if (mode == Mode::LARGE || mode == Mode::LIMIT) {
      KJ_REQUIRE(out.data == std::string(http::BODY_LIMIT + (mode == Mode::LARGE), 'L'));
    } else if (mode == Mode::EMPTY) KJ_REQUIRE(out.data.empty());
    else KJ_REQUIRE(out.data == std::string("ab\0", 3));
    if (stream) {
      auto second = http::replay(reply, factory, *table);
      Consumer again;
      KJ_REQUIRE(kj::runCatchingExceptions([&] {
        second->request(kj::HttpMethod::GET, "/", headers, empty, again).wait(wait);
      }) != kj::none);
      KJ_REQUIRE(again.responses == 0 && state.calls == calls + 1);
    }
  }
  for (auto mode : {Mode::MISSING, Mode::SHORT, Mode::LONG, Mode::ABORT, Mode::FAIL}) {
    KJ_REQUIRE(kj::runCatchingExceptions([&] { call(mode); }) != kj::none);
  }
  {
    const auto writes = state.writes;
    { auto discarded = call(Mode::UNKNOWN); }
    drain();
    KJ_REQUIRE(state.writes == writes && state.destroyed == state.calls);
  }
  {
    auto response = call(Mode::BLOCK);
    auto service = http::replay(response.getResult().getHttp(), factory, *table);
    Consumer out;
    {
      auto pending = service->request(kj::HttpMethod::GET, "/", headers, empty, out);
      KJ_REQUIRE(!pending.poll(wait) && state.release.get() != nullptr && state.release->isWaiting());
    }
    drain();
    KJ_REQUIRE(!state.release->isWaiting() && state.destroyed == state.calls);
  }
  // Fire the cutoff from the producer and keep it blocked until the caller
  // has seen the headers and all bytes available at that point.
  for (auto mode : {Mode::BEFORE_HEADERS, Mode::BEFORE_CLAIM, Mode::BEFORE_BODY, Mode::SPLIT, Mode::AFTER_BODY}) {
    const auto calls = state.calls;
    auto response = call(mode);
    auto reply = response.getResult().getHttp();
    KJ_REQUIRE(reply.isStream() && state.release->isWaiting());
    auto service = http::replay(reply, factory, *table);
    Consumer out;
    if (mode == Mode::BEFORE_CLAIM) {
      state.release->fulfill();
      drain();
    }
    auto pending = service->request(kj::HttpMethod::GET, "/", headers, empty, out);
    if (mode != Mode::BEFORE_CLAIM) {
      KJ_REQUIRE(!pending.poll(wait));
      KJ_REQUIRE(out.responses == (mode == Mode::BEFORE_HEADERS ? 0 : 1));
      if (mode == Mode::SPLIT) KJ_REQUIRE(out.data == "ab");
      else if (mode == Mode::AFTER_BODY) KJ_REQUIRE(out.data == std::string("ab\0", 3));
      else KJ_REQUIRE(out.data.empty());
      state.release->fulfill();
    }
    pending.wait(wait);
    KJ_REQUIRE(state.calls == calls + 1 && out.responses == 1 && out.data == std::string("ab\0", 3));
  }
  for (auto mode : {Mode::SPLIT_SHORT, Mode::SPLIT_LONG}) {
    auto response = call(mode);
    auto service = http::replay(response.getResult().getHttp(), factory, *table);
    Consumer out;
    auto pending = service->request(kj::HttpMethod::GET, "/", headers, empty, out);
    KJ_REQUIRE(!pending.poll(wait) && out.data == "ab");
    state.release->fulfill();
    KJ_REQUIRE(kj::runCatchingExceptions([&] { pending.wait(wait); }) != kj::none);
  }
  {
    { auto discarded = call(Mode::SPLIT); }
    drain();
    KJ_REQUIRE(!state.release->isWaiting() && state.destroyed == state.calls);
  }
  {
    auto request = peer.shortObjectRequest();
    auto message = request.initHttp();
    message.setUrl("https://unit.test/");
    auto item = message.initHeaders(1)[0];
    item.setName("Upgrade");
    item.setValue("websocket");
    KJ_REQUIRE(!http::validRequest(message.asReader(), *table));
    const auto calls = state.calls;
    KJ_REQUIRE(kj::runCatchingExceptions([&] { request.send().wait(wait); }) != kj::none);
    KJ_REQUIRE(calls == state.calls);
  }
  {
    capnp::MallocMessageBuilder message;
    auto reply = message.initRoot<rpc::ShortHttpReply>();
    auto value = reply.initValue();
    value.setStatus(202);
    value.initBody(http::BODY_LIMIT + 1);
    Consumer out;
    KJ_REQUIRE(kj::runCatchingExceptions([&] {
      auto service = http::replay(reply.asReader(), factory, *table);
      service->request(kj::HttpMethod::GET, "/", headers, empty, out).wait(wait);
    }) != kj::none && out.responses == 0);
  }
  drain();
  const auto sent = a.sent + b.sent;
  for (int i = 0; i < 16; ++i) { auto reply = call(Mode::SMALL); }
  KJ_REQUIRE(a.sent + b.sent == sent + 32, "expected only a call and a return per inline response");
}
}  // namespace

int main() { run(); }
