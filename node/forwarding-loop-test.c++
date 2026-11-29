#include "forwarding-loop.h"

#include <capnp/compat/http-over-capnp.h>
#include <kj/compat/http.h>
#include <openssl/rand.h>

#include <set>
#include <string>
#include <thread>

namespace {
class TestEntropy final: public kj::EntropySource {
public:
  void generate(kj::ArrayPtr<kj::byte> buffer) override {
    KJ_REQUIRE(RAND_bytes(buffer.begin(), buffer.size()) == 1);
  }
};

class OwnerService final: public kj::HttpService {
public:
  explicit OwnerService(const kj::HttpHeaderTable& table): table(table) {}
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
    auto body = method == kj::HttpMethod::POST ? co_await input.readAllText(1024) : kj::str("ready");
    auto output = response.send(200, "OK", headers, body.size());
    if (method != kj::HttpMethod::HEAD) co_await output->write(body.asBytes());
  }

  unsigned cancelled = 0;
  unsigned settledSockets = 0;

private:
  const kj::HttpHeaderTable& table;
  const std::thread::id owner = std::this_thread::get_id();
};

void test(unsigned count) {
  auto io = kj::setupAsyncIo();
  auto& timer = io.provider->getTimer();
  auto& network = io.provider->getNetwork();
  auto address = network.parseAddress("127.0.0.1:0").wait(io.waitScope);
  auto reservation = address->listen();
  auto addressText = kj::str("127.0.0.1:", reservation->getPort());
  reservation = nullptr;
  address = network.parseAddress(addressText).wait(io.waitScope);

  kj::HttpHeaderTable::Builder builder;
  auto loopHeader = builder.add("X-Coworkerd-Forwarding-Loop");
  capnp::ByteStreamFactory bytes;
  capnp::HttpOverCapnpFactory factory(bytes, builder, capnp::HttpOverCapnpFactory::LEVEL_2);
  auto table = builder.build();
  OwnerService owner(*table);
  coworkerd::ForwardingLoops forwarding(*io.lowLevelProvider,
      factory.kjToCapnp(kj::Own<kj::HttpService>(&owner, kj::NullDisposer::instance)),
      addressText.cStr(), count, {});
  auto loopFailure = forwarding.run().eagerlyEvaluate(nullptr);
  kj::HttpHeaders headers(*table);
  headers.setPtr(kj::HttpHeaderId::HOST, "localhost");
  std::set<std::string> seen;
  // Bounded functional requests on fresh sockets. Each socket also proves
  // affinity through a HEAD and POST on its one HTTP connection.
  for (unsigned i = 0; i < 48 && seen.size() != count; ++i) {
    auto socket = address->connect().wait(io.waitScope);
    auto client = kj::newHttpClient(*table, *socket);
    auto head = client->request(kj::HttpMethod::HEAD, "/plain", headers).response.wait(io.waitScope);
    KJ_REQUIRE(head.statusCode == 200);
    const std::string first = KJ_ASSERT_NONNULL(head.headers->get(loopHeader)).cStr();
    KJ_REQUIRE(head.body->readAllText(64).wait(io.waitScope).size() == 0);
    seen.insert(first);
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
  KJ_REQUIRE(seen.size() == count, "both reuse-port listeners must serve traffic", count, seen.size());
#endif
  {
    auto socket = address->connect().wait(io.waitScope);
    auto client = kj::newHttpClient(*table, *socket);
    auto response = client->request(kj::HttpMethod::GET, "/stream", headers).response.wait(io.waitScope);
    char data[6] = {};
    KJ_REQUIRE(response.statusCode == 200 && response.body->tryRead(data, 5, 5).wait(io.waitScope) == 5);
    KJ_REQUIRE(kj::StringPtr(data, 5) == "first");
  }
  for (unsigned i = 0; owner.cancelled == 0 && i != 500; ++i) timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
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
    for (unsigned i = 0; owner.settledSockets == 0 && i != 500; ++i)
      timer.afterDelay(2 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(owner.settledSockets == 1, "the owner must receive the WebSocket close reply");
  }

  auto idle = address->connect().wait(io.waitScope);
  auto client = kj::newHttpClient(*table, *idle);
  auto response = client->request(kj::HttpMethod::GET, "/plain", headers).response.wait(io.waitScope);
  KJ_REQUIRE(response.body->readAllText(64).wait(io.waitScope) == "ready");
  forwarding.beginDrain();
  forwarding.stopAccepting();
  forwarding.drain().wait(io.waitScope);
  char byte;
  KJ_REQUIRE(idle->tryRead(&byte, 1, 1).wait(io.waitScope) == 0, "drain closes the idle connection");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { address->connect().wait(io.waitScope); }) != kj::none,
      "draining must close all public listeners");
  KJ_REQUIRE(!loopFailure.poll(io.waitScope), "the loops should stay available to drain until shutdown");
}
}  // namespace

int main(int argc, char** argv) {
  KJ_REQUIRE(argc == 2);
  const kj::StringPtr count(argv[1]);
  KJ_REQUIRE(count == "1" || count == "2");
  test(count == "1" ? 1 : 2);
}
