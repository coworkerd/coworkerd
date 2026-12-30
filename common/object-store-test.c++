// The object store client's kept-alive connections against a store of the test's own: a loopback HTTP/1.1 server that
// numbers its connections and answers, drops, holds, delays or closes each request as the case says.
#include "object-state.h"
#include "object-store.h"
#include "object-store-test-support.h"
#include "state/keys.h"
#include "state/deployment-status.h"

#include <kj/debug.h>

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <functional>
#include <iostream>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace coworkerd {
namespace {

struct Seen {
  uint32_t connection = 0;
  std::string method, target, body, ifMatch, range;
  kj::TimePoint time = kj::origin<kj::TimePoint>();
  bool conditional = false;
  // The key: the target's path after the bucket, without the query.
  std::string key() const {
    auto path = target.substr(0, target.find('?'));
    const std::string bucket = "/coworkerd/";
    return path.starts_with(bucket) ? path.substr(bucket.size()) : path;
  }
};

class FakeStore final: private kj::TaskSet::ErrorHandler {
public:
  enum class Act {
    NO_LENGTH,     // HEAD without a Content-Length
    SCRIPTED,      // Return reply, including its optional HTTP headers
    ANSWER,        // 200 (a GET: the key as its body)
    NOT_FOUND,     // 404
    CONFLICT,      // 412
    SLOW_DOWN,     // 503 SlowDown
    UNAVAILABLE,   // 503 ServiceUnavailable
    OTHER_503,     // 503 with an unrecognized code
    LATE_LISTING,  // A listing after lateMs
    LISTING,       // An empty ListObjectsV2 page
    LIST_MORE,     // An empty truncated ListObjectsV2 page, delayed by lateMs
    ANSWER_CLOSE,  // 200 with Connection: close, then the store closes the connection
    CLOSE_AFTER,   // 200, then the store closes the connection without saying so
    DROP,          // the whole request read, the connection closed without an answer
    HOLD,          // answered once release() is called
    HOLD_NOT_FOUND,  // answers 404 once release() is called
    HOLD_UNAVAILABLE,  // answers 503 once release() is called
    HOLD_DROP,     // closes without answering once release() is called
    LATE,          // answered after lateMs
    EXTRA,         // 200, then at once a whole second answer nobody asked for; the connection stays open
    EXTRA_LATE,    // the same, the second answer 20 ms later
    EXTRA_SPLIT,   // the same, the second answer in two pieces 20 ms apart ("HTTP/1.1 200 OK\r\nCont", then the rest)
    RATE_LIMIT = 429, INTERNAL_ERROR = 500, BAD_GATEWAY = 502, BARE_503 = 503, GATEWAY_TIMEOUT = 504,
  };

  explicit FakeStore(kj::AsyncIoContext& io): FakeStore(io, io.provider->getTimer()) {}

  FakeStore(kj::AsyncIoContext& io, kj::Timer& timer): io(io), timer(timer) {
    listener = io.provider->getNetwork().parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    accepting = acceptLoop().eagerlyEvaluate(nullptr);
  }

  ObjectStoreConfig config() {
    ObjectStoreConfig config;
    config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
    config.accessKey = "test-only";
    config.secretKey = "test-only";
    return config;
  }

  // Sends the store's FIN on a connection between two requests (a store's idle timeout), at once.
  void closeIdle(uint32_t connection) {
    auto found = open.find(connection);
    KJ_REQUIRE(found != open.end(), "no such open connection", connection);
    found->second->shutdownWrite();
  }
  void release() {
    auto waiting = kj::mv(held);
    held.clear();
    for (auto& fulfiller : waiting) fulfiller->fulfill();
  }

  struct Reply {
    uint status;
    std::string body, headers;
  } reply{200};
  std::function<Act(const Seen&)> decide;
  std::function<void(const Seen&)> onRelease;
  std::vector<Seen> seen;
  uint32_t connections = 0, closedByClient = 0;
  size_t holding() const { return held.size(); }
  uint32_t lateMs = 300;
  kj::TimerImpl* uploadClock = nullptr;

  size_t count(std::string_view method) const {
    return std::count_if(seen.begin(), seen.end(), [&](const Seen& s) { return s.method == method; });
  }
  std::set<uint32_t> connectionsOf(std::function<bool(const Seen&)> which) const {
    std::set<uint32_t> result;
    for (const auto& s : seen) if (which(s)) result.insert(s.connection);
    return result;
  }

private:
  kj::AsyncIoContext& io;
  kj::Timer& timer;
  kj::Own<kj::ConnectionReceiver> listener;
  // Before `tasks`: the connections' coroutines use them until they are destroyed.
  std::map<uint32_t, kj::AsyncIoStream*> open;
  std::vector<kj::Own<kj::PromiseFulfiller<void>>> held;
  kj::TaskSet tasks{*this};
  kj::Promise<void> accepting = nullptr;

  void taskFailed(kj::Exception&&) override {}

  kj::Promise<void> acceptLoop() {
    while (true) {
      auto connection = co_await listener->accept();
      tasks.add(serve(kj::mv(connection), ++connections));
    }
  }

  static kj::Promise<void> write(kj::AsyncIoStream& stream, std::string text) {
    co_await stream.write(kj::arrayPtr(text.data(), text.size()).asBytes());
  }

  kj::Promise<void> answer(kj::AsyncIoStream& stream, const Seen& request, uint status, bool close) {
    std::string body = status == 200 && request.method == "GET" ? request.key() : std::string();
    co_await respond(stream, request, status, std::move(body), close);
  }

  static kj::Promise<void> respond(kj::AsyncIoStream& stream, const Seen& request, uint status, std::string body,
      bool close = false, std::string headers = {}) {
    std::string text = "HTTP/1.1 " + std::to_string(status) + " Test\r\nContent-Length: " +
        std::to_string(body.size()) + "\r\n" + headers + (close ? "Connection: close\r\n" : "") + "\r\n";
    if (request.method != "HEAD") text += body;
    co_await write(stream, std::move(text));
  }

  kj::Promise<void> serve(kj::Own<kj::AsyncIoStream> stream, uint32_t id) {
    open[id] = stream.get();
    KJ_DEFER(open.erase(id));
    std::string buffer;
    char chunk[4096];
    while (true) {
      size_t end;
      while ((end = buffer.find("\r\n\r\n")) == std::string::npos) {
        size_t n = 0;
        try {
          n = co_await stream->tryRead(chunk, 1, sizeof chunk);
        } catch (...) {
          n = 0;
        }
        if (n == 0) {
          ++closedByClient;
          co_return;
        }
        buffer.append(chunk, n);
      }
      std::string head = buffer.substr(0, end);
      buffer.erase(0, end + 4);
      Seen request;
      request.connection = id;
      const auto line = head.substr(0, head.find("\r\n"));
      request.method = line.substr(0, line.find(' '));
      request.target = line.substr(request.method.size() + 1, line.rfind(' ') - request.method.size() - 1);
      std::string lower = head;
      std::transform(lower.begin(), lower.end(), lower.begin(), [](unsigned char c) { return std::tolower(c); });
      size_t length = 0;
      if (auto at = lower.find("\r\ncontent-length:"); at != std::string::npos) {
        length = std::stoul(lower.substr(at + 17));
      }
      constexpr size_t throttleChunk = 384 * 1024;
      size_t nextPause = throttleChunk;
      while (buffer.size() < length) {
        auto n = co_await stream->tryRead(chunk, 1, sizeof chunk);
        if (n == 0) co_return;
        buffer.append(chunk, n);
        if (uploadClock && buffer.size() >= nextPause) {
          nextPause += throttleChunk;
          // Charge only bytes received. Give the client an I/O turn
          // between steps without charging host scheduling delays.
          uploadClock->advanceTo(uploadClock->now() + 840 * kj::MILLISECONDS);
          co_await timer.afterDelay(kj::MILLISECONDS);
        }
      }
      request.body = buffer.substr(0, length);
      buffer.erase(0, length);
      request.conditional = lower.find("\r\nif-none-match: *") != std::string::npos;
      auto header = [&](std::string_view field) -> std::string {
        auto at = lower.find(field);
        if (at == std::string::npos) return {};
        at += field.size();
        return head.substr(at, head.find("\r\n", at) - at);
      };
      request.ifMatch = header("\r\nif-match: ");
      request.range = header("\r\nrange: ");
      request.time = timer.now();
      seen.push_back(request);
      const auto act = decide ? decide(request) : Act::ANSWER;
      switch (act) {
        case Act::NO_LENGTH:
          co_await write(*stream, "HTTP/1.1 200 OK\r\nETag: \"v\"\r\nConnection: close\r\n\r\n");
          co_return;
        case Act::SCRIPTED:
          co_await respond(*stream, request, reply.status, reply.body, false, reply.headers);
          break;
        case Act::ANSWER: co_await answer(*stream, request, 200, false); break;
        case Act::NOT_FOUND: co_await answer(*stream, request, 404, false); break;
        case Act::CONFLICT: co_await answer(*stream, request, 412, false); break;
        case Act::SLOW_DOWN:
          co_await respond(*stream, request, 503, "<Error><Code>SlowDown</Code></Error>"); break;
        case Act::UNAVAILABLE:
          co_await respond(*stream, request, 503, "<Error><Code>ServiceUnavailable</Code></Error>"); break;
        case Act::OTHER_503:
          co_await respond(*stream, request, 503, "<Error><Code>UnknownCode</Code></Error>"); break;
        case Act::RATE_LIMIT:
        case Act::INTERNAL_ERROR:
        case Act::BAD_GATEWAY:
        case Act::BARE_503:
        case Act::GATEWAY_TIMEOUT:
          co_await respond(*stream, request, static_cast<uint>(act),
              act == Act::INTERNAL_ERROR ? "<Error><Code>InternalError</Code></Error>" : ""); break;
        case Act::LATE_LISTING:
          co_await timer.afterDelay(lateMs * kj::MILLISECONDS);
          [[fallthrough]];
        case Act::LISTING:
          co_await respond(*stream, request, 200, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>");
          break;
        case Act::LIST_MORE:
          co_await timer.afterDelay(lateMs * kj::MILLISECONDS);
          co_await respond(*stream, request, 200, "<ListBucketResult><IsTruncated>true</IsTruncated>"
              "<NextContinuationToken>next</NextContinuationToken></ListBucketResult>");
          break;
        case Act::ANSWER_CLOSE: co_await answer(*stream, request, 200, true); co_return;
        case Act::CLOSE_AFTER: co_await answer(*stream, request, 200, false); co_return;
        case Act::DROP: co_return;
        case Act::HOLD:
        case Act::HOLD_NOT_FOUND:
        case Act::HOLD_UNAVAILABLE:
        case Act::HOLD_DROP: {
          auto pair = kj::newPromiseAndFulfiller<void>();
          held.push_back(kj::mv(pair.fulfiller));
          co_await pair.promise;
          if (onRelease) onRelease(request);
          if (act == Act::HOLD_DROP) co_return;
          if (act == Act::HOLD_UNAVAILABLE) {
            co_await respond(*stream, request, 503, "<Error><Code>ServiceUnavailable</Code></Error>");
          } else {
            co_await answer(*stream, request, act == Act::HOLD_NOT_FOUND ? 404 : 200, false);
          }
          break;
        }
        case Act::LATE:
          co_await timer.afterDelay(lateMs * kj::MILLISECONDS);
          co_await answer(*stream, request, 200, false);
          break;
        case Act::EXTRA:
        case Act::EXTRA_LATE:
          co_await answer(*stream, request, 200, false);
          if (act == Act::EXTRA_LATE) co_await timer.afterDelay(20 * kj::MILLISECONDS);
          co_await write(*stream, "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nextra");
          break;
        case Act::EXTRA_SPLIT:
          co_await answer(*stream, request, 200, false);
          co_await write(*stream, "HTTP/1.1 200 OK\r\nCont");
          co_await timer.afterDelay(20 * kj::MILLISECONDS);
          co_await write(*stream, "ent-Length: 5\r\n\r\nextra");
          break;
      }
    }
  }
};

template <typename T>
T within(kj::AsyncIoContext& io, kj::Promise<T> promise, uint32_t ms = 5000) {
  return io.provider->getTimer().timeoutAfter(ms * kj::MILLISECONDS, kj::mv(promise)).wait(io.waitScope);
}
void pause(kj::AsyncIoContext& io, uint32_t ms) {
  io.provider->getTimer().afterDelay(ms * kj::MILLISECONDS).wait(io.waitScope);
}
template <typename T>
bool fails(kj::AsyncIoContext& io, kj::Promise<T> promise) {
  try {
    within(io, kj::mv(promise));
  } catch (const kj::Exception& error) {
    KJ_REQUIRE(isStorageFailure(error), "a store failure carries its detail", error.getDescription());
    return true;
  }
  return false;
}

// Requests in a row go on one connection; the stats and the process's totals say so.
void reuse() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  const auto before = objectStoreProcessConnections();
  for (int i = 0; i < 20; ++i) {
    KJ_REQUIRE(within(io, store.get("do/a/" + std::to_string(i))).bytes == "do/a/" + std::to_string(i));
  }
  within(io, store.put("do/a/written", "bytes"));
  KJ_REQUIRE(within(io, store.exists("do/a/written")));
  within(io, store.remove("do/a/written"));
  KJ_REQUIRE(fake.connections == 1 && fake.seen.size() == 23, fake.connections, fake.seen.size());
  const auto& c = store.stats().connections;
  KJ_REQUIRE(c.created == 1 && c.reused == 22 && c.idle == 1 && c.inUse == 0 && c.discardedOnError == 0, c.json().c_str());
  // Several at once: one connection each, all kept (fewer than idleConnections).
  std::vector<kj::Promise<ObjectResponse>> many;
  for (int i = 0; i < 8; ++i) many.push_back(store.get("do/b/" + std::to_string(i)));
  for (auto& response : many) within(io, kj::mv(response));
  KJ_REQUIRE(c.created == 8 && c.reused == 23 && c.idle == 8 && c.inUse == 0, c.json().c_str());
  KJ_REQUIRE(fake.connections == 8);
  const auto json = store.stats().json();
  KJ_REQUIRE(json.find("\"connections\":{\"inUse\":0,\"idle\":8,\"created\":8,\"reused\":23,") != std::string::npos, json.c_str());
  // Another thread's instance: its own connections, counted in the process's totals. This loop serves the store
  // meanwhile.
  std::atomic<bool> done{false}, ok{false};
  std::thread worker([config = fake.config(), &done, &ok]() {
    try {
      auto io = kj::setupAsyncIo();
      ObjectStore threadStore(config, io.provider->getNetwork(), io.provider->getTimer());
      for (int i = 0; i < 3; ++i) threadStore.get("do/c/" + std::to_string(i)).wait(io.waitScope);
      ok = threadStore.stats().connections.created == 1 && threadStore.stats().connections.reused == 2;
    } catch (...) {}
    done = true;
  });
  for (int i = 0; i < 5000 && !done; ++i) pause(io, 1);
  worker.join();
  KJ_REQUIRE(ok, "the worker thread's instance kept its one connection");
  const auto after = objectStoreProcessConnections();
  KJ_REQUIRE(after.created - before.created == 9 && after.reused - before.reused == 25, after.json().c_str());
}

// An answer that says Connection: close, the store closing a kept connection (seen by the peek before anything is sent,
// or by KJ once the event loop got to it), unasked bytes: each ends the connection, and the next request -- an
// overwrite here, which is never sent twice -- goes on a new one and succeeds.
void broken() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  const auto& c = store.stats().connections;
  fake.decide = [](const Seen& s) { return s.key() == "do/close" ? FakeStore::Act::ANSWER_CLOSE : FakeStore::Act::ANSWER; };
  within(io, store.get("do/close"));
  KJ_REQUIRE(c.closedByAnswer == 1 && c.idle == 0, c.json().c_str());
  within(io, store.put("do/after-close", "x"));
  KJ_REQUIRE(fake.connections == 2 && c.created == 2 && c.reused == 0, c.json().c_str());

  // The store closes the kept connection; the overwrite goes out in the same turn of the event loop, before KJ could
  // see the close: the peek finds it.
  within(io, store.get("do/first"));
  fake.closeIdle(fake.seen.back().connection);
  ::usleep(20 * 1000);  // the FIN arrives; the event loop does not run
  within(io, store.put("do/peeked", "y"));
  KJ_REQUIRE(c.closedByPeer == 1 && c.reusedWriteFailures == 0 && fake.count("PUT") == 2, c.json().c_str());
  KJ_REQUIRE(fake.seen.back().connection == fake.connections, "the overwrite went on a new connection");

  // The same, after the event loop ran (KJ saw the close as well).
  within(io, store.get("do/second"));
  fake.closeIdle(fake.seen.back().connection);
  pause(io, 50);
  within(io, store.put("do/after-loop", "z"));
  KJ_REQUIRE(c.closedByPeer == 2 && c.reusedWriteFailures == 0 && fake.count("PUT") == 3, c.json().c_str());
  KJ_REQUIRE(fake.seen.back().connection == fake.connections);

  // A store that answers, then closes without saying so.
  fake.decide = [](const Seen& s) { return s.key() == "do/silent" ? FakeStore::Act::CLOSE_AFTER : FakeStore::Act::ANSWER; };
  within(io, store.get("do/silent"));
  pause(io, 20);
  within(io, store.put("do/after-silent", "w"));
  KJ_REQUIRE(c.closedByPeer == 3 && c.reusedWriteFailures == 0, c.json().c_str());
  KJ_REQUIRE(store.stats().failures == 0 && store.stats().retries == 0, store.stats().json().c_str());

  // An overwrite the store refused (404): the store may not have read its whole body, so its connection is not kept.
  fake.decide = [](const Seen& s) { return s.key() == "do/refused" ? FakeStore::Act::NOT_FOUND : FakeStore::Act::ANSWER; };
  KJ_REQUIRE(fails(io, store.put("do/refused", "body")));
  const auto refused = fake.seen.back().connection;
  within(io, store.get("do/after-refused"));
  KJ_REQUIRE(fake.seen.back().connection != refused && c.closedByAnswer == 2, "a refused body's connection is not kept",
      c.json().c_str());
}

// The store sends a whole answer nobody asked for and keeps the connection open, right after an answer, a moment later,
// or in two pieces a moment apart: the next overwrite and the read after it each read their own answer (no client
// reads an idle connection; the peek finds bytes still in the socket, and bytes a client read ahead go with it).
void extraAnswer() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  const auto& c = store.stats().connections;
  for (const auto act : {FakeStore::Act::EXTRA, FakeStore::Act::EXTRA_LATE, FakeStore::Act::EXTRA_SPLIT}) {
    bool once = true;
    fake.decide = [&](const Seen& s) {
      if (s.key() == "do/extra" && once) { once = false; return act; }
      return FakeStore::Act::ANSWER;
    };
    KJ_REQUIRE(within(io, store.get("do/extra")).bytes == "do/extra");
    pause(io, 50);
    const auto put = within(io, store.put("do/after-extra", "x"));
    KJ_REQUIRE(put.bytes.empty(), "the overwrite read its own answer", put.bytes.c_str());
    const auto next = within(io, store.get("do/next")).bytes;
    KJ_REQUIRE(next == "do/next", "the read after it read its own answer", next.c_str());
  }
  KJ_REQUIRE(c.reusedWriteFailures == 0 && c.reusedReadFailures == 0 && store.stats().failures == 0, c.json().c_str());
}

// The retry rules on kept connections, unchanged: a read that fails is sent once more, on a new connection (not on
// another kept one); an overwrite that fails is never sent again; a create whose answer was lost reads the key back
// and creates once more, on a new connection, only when it is absent.
void retryRules() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  const auto& c = store.stats().connections;
  // Two kept connections (1 and 2).
  {
    fake.decide = [](const Seen&) { return FakeStore::Act::HOLD; };
    auto one = store.get("do/one");
    auto two = store.get("do/two");
    while (fake.holding() < 2) pause(io, 1);
    fake.decide = nullptr;
    fake.release();
    within(io, kj::mv(one));
    within(io, kj::mv(two));
    KJ_REQUIRE(c.idle == 2 && fake.connections == 2, c.json().c_str());
  }
  // The store drops every request on those two: the read is sent once more on a new connection.
  fake.decide = [](const Seen& s) { return s.connection <= 2 ? FakeStore::Act::DROP : FakeStore::Act::ANSWER; };
  KJ_REQUIRE(within(io, store.get("do/read")).bytes == "do/read");
  KJ_REQUIRE(store.stats().retries == 1 && c.reusedReadFailures == 1 && fake.count("GET") == 4, store.stats().json().c_str());
  KJ_REQUIRE(fake.seen.back().connection == 3, "the second attempt went on a new connection", fake.seen.back().connection);

  // An overwrite on the kept connection 3, dropped: it fails, and the store saw it once.
  KJ_REQUIRE(c.idle == 2, c.json().c_str());  // 1 or 2, and 3
  fake.decide = [](const Seen& s) { return s.method == "PUT" ? FakeStore::Act::DROP : FakeStore::Act::ANSWER; };
  KJ_REQUIRE(fails(io, store.put("do/overwrite", "once")));
  KJ_REQUIRE(fake.count("PUT") == 1 && c.reusedWriteFailures == 1 && store.stats().retries == 1, store.stats().json().c_str());
  // Past writeIdleConnectionMs the overwrite goes on a new connection; dropped, the same: once.
  pause(io, 1100);
  const auto connectionsBefore = fake.connections;
  KJ_REQUIRE(fails(io, store.put("do/overwrite-fresh", "once")));
  KJ_REQUIRE(fake.count("PUT") == 2 && store.stats().retries == 1 && c.reusedWriteFailures == 1, store.stats().json().c_str());
  KJ_REQUIRE(fake.seen.back().connection == connectionsBefore + 1, "the overwrite went on a new connection");

  // A read dropped on every connection: two attempts, no third.
  fake.decide = [](const Seen& s) { return s.key() == "do/never" ? FakeStore::Act::DROP : FakeStore::Act::ANSWER; };
  const auto gets = fake.count("GET");
  KJ_REQUIRE(fails(io, store.get("do/never")));
  KJ_REQUIRE(fake.count("GET") == gets + 2, fake.count("GET") - gets);

  // A create on a kept connection whose answer is lost: read back (absent), created once more on a new connection.
  within(io, store.get("do/warm"));
  const auto warm = fake.seen.back().connection;
  bool firstCreate = true;
  fake.decide = [&](const Seen& s) {
    if (s.method == "PUT" && firstCreate) { firstCreate = false; return FakeStore::Act::DROP; }
    if (s.method == "GET" && s.key() == "do/created") return FakeStore::Act::NOT_FOUND;
    return FakeStore::Act::ANSWER;
  };
  const auto puts = fake.count("PUT");
  const auto connectionsBeforeCreate = fake.connections;
  auto created = within(io, store.create("do/created", "mine"));
  KJ_REQUIRE(created.created && created.readBack, created.created, created.readBack);
  KJ_REQUIRE(fake.count("PUT") == puts + 2 && store.stats().createsReadBack == 1, store.stats().json().c_str());
  const auto& last = fake.seen.back();
  KJ_REQUIRE(last.method == "PUT" && last.connection > connectionsBeforeCreate && last.connection != warm,
      "the second create went on a new connection", last.connection, connectionsBeforeCreate);
  KJ_REQUIRE(fake.seen[fake.seen.size() - 3].connection == warm, "the first create went on the kept connection");
}

// Exercise the operations with retries. The last 503 uses a different S3 error code.
void backoff() {
  using Act = FakeStore::Act;
  for (const auto& method : {"get", "list", "create"}) {
    for (uint32_t failures : {1, 3, 4}) {
      auto io = kj::setupAsyncIo();
      FakeStore fake(io);
      auto config = fake.config();
      config.retryInitialBackoffMs = 20;
      config.retryMaxBackoffMs = 60;
      ObjectStore store(config, io.provider->getNetwork(), io.provider->getTimer());
      const std::string_view operation(method);
      const std::string bytes = "test writer";
      const std::string key = "do/retry";
      uint32_t attempts = 0;
      fake.decide = [&](const Seen& request) {
        if (operation == "create" && request.method == "GET") return Act::NOT_FOUND;
        if (++attempts < failures) return Act::SLOW_DOWN;
        if (attempts == failures) return Act::UNAVAILABLE;
        return operation == "list" ? Act::LISTING : Act::ANSWER;
      };
      bool exhausted = false;
      try {
        if (operation == "get") {
          auto result = within(io, store.get(key));
          KJ_REQUIRE(result.status == (failures == 4 ? 503 : 200));
          if (failures == 4) {
            KJ_REQUIRE(objectErrorCode(result.bytes) == "ServiceUnavailable");
          }
        } else if (operation == "list") {
          KJ_REQUIRE(within(io, store.list("do/")).pages == 1);
        } else {
          const auto result = within(io, store.create(key, bytes));
          KJ_REQUIRE(result.created && result.readBack && result.retries == failures);
        }
      } catch (const kj::Exception& error) {
        KJ_REQUIRE(isStorageFailure(error) && error.getDescription().endsWith("HTTP 503 ServiceUnavailable"),
            method, error.getDescription());
        exhausted = true;
      }
      KJ_REQUIRE(exhausted == (failures == 4 && operation != "get"), method, failures);
      const auto retries = std::min(3u, failures);
      KJ_REQUIRE(attempts == retries + 1 && store.stats().retries503 == retries && store.stats().retries == retries,
          method, failures, store.stats().json().c_str());
      if (operation == "create") {
        KJ_REQUIRE(fake.seen.size() == attempts + failures);
        for (uint32_t i = 0; i < attempts; ++i) {
          KJ_REQUIRE(fake.seen[2 * i].conditional && fake.seen[2 * i].body == bytes);
          if (i < failures) {
            KJ_REQUIRE(fake.seen[2 * i + 1].method == "GET");
          }
        }
      }
      for (uint32_t i = 0; i < retries; ++i) {
        const auto stride = operation == "create" ? 2 : 1;
        const auto lowerMs = std::min(60u, 20u << i) / 2;
        KJ_REQUIRE(fake.seen[stride * (i + 1)].time - fake.seen[stride * i].time >= lowerMs * kj::MILLISECONDS,
            method, i);
      }
    }
  }
}

void backoffSafety() {
  using Act = FakeStore::Act;
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  auto config = fake.config();
  config.retryInitialBackoffMs = config.retryMaxBackoffMs = 4;
  ObjectStore store(config, io.provider->getNetwork(), io.provider->getTimer());
  for (const auto& key : {"members/a/heartbeat", "tenants/app/current", "alarm-wake/a/marker"}) {
    fake.decide = [](const Seen&) { return Act::UNAVAILABLE; };
    const auto before = fake.seen.size();
    KJ_REQUIRE(fails(io, store.put(key, "mutable")));
    KJ_REQUIRE(fake.seen.size() == before + 1, key);
  }
  const auto wrongHash = state::key(state::CodeKey{"app", state::CodeKey::MODULE, objectSha256("different bytes")});
  const auto writes = fake.count("PUT");
  KJ_REQUIRE(fails(io, store.put(wrongHash, "mutable")));
  KJ_REQUIRE(fake.count("PUT") == writes + 1);
  KJ_REQUIRE(within(io, store.request(kj::HttpMethod::POST, "do/actions")).status == 503 && fake.count("POST") == 1);
  KJ_REQUIRE(within(io, store.request(kj::HttpMethod::PUT, "")).status == 503 && fake.count("PUT") == writes + 2);
  KJ_REQUIRE(store.stats().retries == 0);

  const std::string content = "code bytes";
  const auto contentKey = state::key(state::CodeKey{"app", state::CodeKey::MODULE, objectSha256(content)});
  for (auto act : {Act::SLOW_DOWN, Act::UNAVAILABLE, Act::BARE_503, Act::OTHER_503, Act::BAD_GATEWAY}) {
    fake.decide = [act](const Seen&) { return act; };
    const auto before = fake.seen.size();
    KJ_REQUIRE(fails(io, store.put(contentKey, content)));
    KJ_REQUIRE(fake.seen.size() == before + 1);
  }

  fake.decide = [](const Seen&) { return Act::RATE_LIMIT; };
  const auto calls = fake.seen.size();
  KJ_REQUIRE(within(io, store.get("do/terminal")).status == 429 && fake.seen.size() == calls + 1);

  for (auto act : {Act::INTERNAL_ERROR, Act::BAD_GATEWAY, Act::BARE_503, Act::OTHER_503, Act::GATEWAY_TIMEOUT}) {
    ObjectStore reader(config, io.provider->getNetwork(), io.provider->getTimer());
    bool first = true;
    fake.decide = [&](const Seen&) { return std::exchange(first, false) ? act : Act::ANSWER; };
    const auto before = fake.seen.size();
    KJ_REQUIRE(within(io, reader.get("do/transient")).status == 200);
    KJ_REQUIRE(fake.seen.size() == before + 2 && reader.stats().retries == 1);
    const uint64_t expected503s = (act == Act::BARE_503 || act == Act::OTHER_503) ? 1 : 0;
    KJ_REQUIRE(reader.stats().retries503 == expected503s);
  }

  // HEAD carries a status only.
  bool firstHead = true;
  fake.decide = [&](const Seen&) { return std::exchange(firstHead, false) ? Act::UNAVAILABLE : Act::ANSWER; };
  KJ_REQUIRE(within(io, store.request(kj::HttpMethod::HEAD, "do/key")).status == 200);
  KJ_REQUIRE(fake.count("HEAD") == 2 && store.stats().retries503 == 1);
  // A bare 503 can follow an applied create. A read-back confirms it without another PUT.
  std::string committed;
  bool firstReadBack = true;
  fake.decide = [&](const Seen& request) {
    if (request.method == "PUT") {
      committed = request.body;
      return Act::BARE_503;
    }
    if (std::exchange(firstReadBack, false)) return Act::SLOW_DOWN;
    return committed == request.key() ? Act::ANSWER : Act::NOT_FOUND;
  };
  const auto before = fake.seen.size();
  auto result = within(io, store.create("do/committed", "do/committed"));
  KJ_REQUIRE(result.created && result.readBack && result.retries == 0 && result.confirmedAfter503);
  KJ_REQUIRE(fake.seen.size() == before + 3 && fake.seen[before + 1].method == "GET" &&
      fake.seen[before + 2].method == "GET");
  fake.decide = [](const Seen& request) { return request.method == "PUT" ? Act::BAD_GATEWAY : Act::ANSWER; };
  const auto putsAfter503 = fake.count("PUT");
  result = within(io, store.create("do/committed-after-502", "do/committed-after-502"));
  KJ_REQUIRE(result.created && result.readBack && result.retries == 0 && !result.confirmedAfter503);
  KJ_REQUIRE(fake.count("PUT") == putsAfter503 + 1);
  fake.decide = [](const Seen& request) { return request.method == "PUT" ? Act::UNAVAILABLE : Act::ANSWER; };
  result = within(io, store.create("do/other", "my bytes"));
  KJ_REQUIRE(!result.created && result.status == 412 && result.readBack && result.retries == 0 &&
      !result.confirmedAfter503 && fake.seen.size() == before + 7);
  // A retry can meet a concurrent winner. Only the bytes read after the conflict determine its outcome.
  bool first = true;
  unsigned gets = 0;
  fake.decide = [&](const Seen& request) {
    if (request.method == "GET") return ++gets == 1 ? Act::NOT_FOUND : Act::ANSWER;
    return std::exchange(first, false) ? Act::UNAVAILABLE : Act::CONFLICT;
  };
  result = within(io, store.create("do/conflict", "my bytes"));
  KJ_REQUIRE(!result.created && result.status == 412 && result.readBack && result.retries == 1 && gets == 2);

  // A read-back that fails cannot authorize another write.
  fake.decide = [](const Seen& request) { return request.method == "PUT" ? Act::UNAVAILABLE : Act::OTHER_503; };
  const auto creates = fake.count("PUT");
  KJ_REQUIRE(fails(io, store.create("do/unknown", "mine")) && fake.count("PUT") == creates + 1);

  config.max503Retries = 0;
  ObjectStore no503Retry(config, io.provider->getNetwork(), io.provider->getTimer());
  fake.decide = [](const Seen& request) { return request.method == "PUT" ? Act::UNAVAILABLE : Act::NOT_FOUND; };
  KJ_REQUIRE(fails(io, no503Retry.create("do/disabled", "mine")) && fake.count("PUT") == creates + 2);
  KJ_REQUIRE(no503Retry.stats().createsReadBack == 1 && no503Retry.stats().retries == 0);
}

void backoffDeadline() {
  using Act = FakeStore::Act;
  auto io = kj::setupAsyncIo();
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  FakeStore fake(io, timer);
  auto& network = io.provider->getNetwork();
  auto config = fake.config();
  config.connectTimeoutMs = 20;
  config.readTimeoutMs = config.createTimeoutMs = 100;
  config.operationTimeoutMs = 120;
  const auto recoveryBudget = config.operationTimeoutMs * kj::MILLISECONDS;
  const auto readBudget = config.readTimeoutMs * kj::MILLISECONDS;

  // Let loopback I/O arm the expected timer while the test clock stands still. The real timer is only a watchdog.
  auto awaitTimer = [&](size_t requests, kj::TimePoint earliest, kj::Maybe<kj::TimePoint> latest = kj::none) {
    const auto end = latest.orDefault(earliest);
    KJ_CONTEXT("waiting for the next timer after a store request", requests,
        (earliest - timer.now()) / kj::MILLISECONDS, (end - timer.now()) / kj::MILLISECONDS);
    const auto next = within(io, [&]() -> kj::Promise<kj::TimePoint> {
      for (;;) {
        KJ_IF_SOME(event, timer.nextEvent()) {
          if (fake.seen.size() >= requests && event >= earliest && event <= end) co_return event;
        }
        co_await io.provider->getTimer().afterDelay(kj::MILLISECONDS);
      }
    }());
    KJ_REQUIRE(fake.seen.size() == requests, fake.seen.size(), requests);
    return next;
  };

  config.retryInitialBackoffMs = config.retryMaxBackoffMs = 500;
  ObjectStore noTimeToRetry(config, network, timer);
  fake.decide = [](const Seen&) { return Act::BARE_503; };
  auto result = within(io, noTimeToRetry.get("do/no-time"));
  KJ_REQUIRE(result.status == 503 && objectErrorCode(result.bytes).empty());
  KJ_REQUIRE(fake.seen.size() == 1 && noTimeToRetry.stats().retries == 0);

  // Keep the jitter range (40–80 ms) distinct from the connect and answer timers.
  config.retryInitialBackoffMs = config.retryMaxBackoffMs = 80;
  ObjectStore store(config, network, timer);
  bool first = true;
  fake.decide = [&](const Seen&) { return std::exchange(first, false) ? Act::BAD_GATEWAY : Act::HOLD; };
  const auto getStarted = timer.now();
  auto get = store.get("do/retry-times-out");
  timer.advanceTo(awaitTimer(2, getStarted + 40 * kj::MILLISECONDS, getStarted + 80 * kj::MILLISECONDS));
  timer.advanceTo(awaitTimer(3, getStarted + recoveryBudget));
  result = within(io, kj::mv(get));
  KJ_REQUIRE(result.status == 502 && objectErrorCode(result.bytes).empty() && fake.seen.size() == 3);
  KJ_REQUIRE(store.stats().readTimeouts == 1 && store.stats().retries == 1 && store.stats().retries503 == 0);

  fake.decide = [](const Seen& request) { return request.method == "PUT" ? Act::UNAVAILABLE : Act::HOLD; };
  const auto createStarted = timer.now();
  auto create = store.create("do/read-back-times-out", "mine");
  // The first read-back uses its read timeout. A transport retry has only the rest of the recovery budget.
  timer.advanceTo(awaitTimer(5, createStarted + readBudget));
  timer.advanceTo(awaitTimer(6, createStarted + recoveryBudget));
  try {
    within(io, kj::mv(create));
    KJ_FAIL_REQUIRE("the read-back should have timed out");
  } catch (const kj::Exception& error) {
    KJ_REQUIRE(isStorageFailure(error) && error.getDescription().endsWith("HTTP 503 ServiceUnavailable"),
        error.getDescription());
  }
  KJ_REQUIRE(fake.count("PUT") == 1);
  fake.release();

  // Healthy pages retain their phase budgets even when their combined wait exceeds the 503 recovery budget.
  fake.lateMs = 75;
  fake.decide = [](const Seen& request) {
    return request.target.find("continuation-token=") == std::string::npos ? Act::LIST_MORE : Act::LATE_LISTING;
  };
  const auto before = fake.seen.size();
  const auto listStarted = timer.now();
  auto listing = store.list("do/");
  for (size_t page = 1; page <= 2; ++page) {
    timer.advanceTo(awaitTimer(before + page, timer.now() + fake.lateMs * kj::MILLISECONDS));
  }
  KJ_REQUIRE(within(io, kj::mv(listing)).pages == 2 && fake.seen.size() == before + 2);
  KJ_REQUIRE(timer.now() - listStarted > recoveryBudget);

  // A caller can cancel the operation during backoff, without any retry escaping its shorter budget.
  config.operationTimeoutMs = 1000;
  config.retryInitialBackoffMs = config.retryMaxBackoffMs = 300;
  ObjectStore callerBound(config, network, timer);
  fake.decide = [](const Seen&) { return Act::UNAVAILABLE; };
  const auto callerStarted = timer.now();
  auto call = callerBound.get("do/caller-deadline");
  const auto retryAt = awaitTimer(before + 3, callerStarted + 150 * kj::MILLISECONDS,
      callerStarted + 300 * kj::MILLISECONDS);
  // Arm the caller deadline while the clock is still at the start of the call.
  const auto callerDeadline = callerStarted + 30 * kj::MILLISECONDS;
  auto bounded = timer.timeoutAt(callerDeadline, kj::mv(call));
  timer.advanceTo(callerDeadline);
  bool canceled = false;
  try {
    within(io, kj::mv(bounded));
  } catch (const kj::Exception& error) {
    canceled = error.getType() == kj::Exception::Type::OVERLOADED && !isStorageFailure(error);
  }
  KJ_REQUIRE(canceled);
  timer.advanceTo(retryAt);
  io.waitScope.poll();
  KJ_REQUIRE(fake.seen.size() == before + 3 && callerBound.stats().retries == 0);
}

// A real 16 MiB upload makes 42 steps of 384 KiB. Each advances
// the client clock by 840 ms, below the 5 s write timeout. Together
// they exceed the sum of the connect and create answer timeouts (32 s).
void slowUpload() {
  auto io = kj::setupAsyncIo();
  const auto start = kj::origin<kj::TimePoint>();
  kj::TimerImpl timer(start);
  FakeStore fake(io);
  fake.uploadClock = &timer;
  ObjectStore store(fake.config(), io.provider->getNetwork(), timer);
  KJ_REQUIRE(within(io, store.create("do/slow-upload", std::string(16 * 1024 * 1024, 'x'))).created);
  const auto elapsed = (timer.now() - start) / kj::MILLISECONDS;
  KJ_REQUIRE(elapsed > 32000 && fake.count("PUT") == 1 && store.stats().readTimeouts == 0, elapsed);
  std::cout << "slow create passed after " << elapsed << " ms on the client clock\n";
}

void legacyBudgets() {
  using Act = FakeStore::Act;
  auto io = kj::setupAsyncIo();
  const auto started = kj::origin<kj::TimePoint>();
  kj::TimerImpl timer(started);
  FakeStore fake(io);
  auto config = fake.config();
  config.connectTimeoutMs = 20;
  config.readTimeoutMs = 100;
  config.createTimeoutMs = 150;
  config.operationTimeoutMs = 170;
  ObjectStore store(config, io.provider->getNetwork(), timer);
  fake.decide = [&](const Seen& request) {
    if (request.method == "GET") return Act::HOLD_NOT_FOUND;
    return fake.seen.size() == 1 ? Act::HOLD_DROP : Act::HOLD;
  };

  // Drive the client clock only after the loopback request arrives and its answer timer is armed.
  // Waiting on the real I/O loop here cannot consume the client's phase budget.
  auto awaitAnswer = [&](size_t requests, const char* method, uint32_t timeoutMs) {
    const auto expected = timer.now() + timeoutMs * kj::MILLISECONDS;
    auto next = [&]() { return timer.nextEvent().orDefault(timer.now()); };
    for (size_t i = 0; i < 1000 && (fake.seen.size() < requests || next() != expected); ++i) pause(io, 1);
    KJ_REQUIRE(fake.seen.size() == requests && fake.seen.back().method == method, requests, method);
    KJ_REQUIRE(next() == expected, "held reply must get the full phase timeout",
        method, timeoutMs, (next() - timer.now()) / kj::MILLISECONDS);
  };

  auto create = store.create("do/lost-create", "mine");
  awaitAnswer(1, "PUT", config.createTimeoutMs);
  timer.advanceTo(started + config.createTimeoutMs * kj::MILLISECONDS);
  awaitAnswer(2, "GET", config.readTimeoutMs);
  timer.advanceTo(timer.now() + 75 * kj::MILLISECONDS);
  fake.release();
  awaitAnswer(3, "PUT", config.createTimeoutMs);
  timer.advanceTo(timer.now() + 75 * kj::MILLISECONDS);
  fake.release();

  const auto result = within(io, kj::mv(create));
  KJ_REQUIRE(result.created && result.readBack && result.retries == 1 && !result.confirmedAfter503);
  KJ_REQUIRE(timer.now() - started > config.operationTimeoutMs * kj::MILLISECONDS);
  KJ_REQUIRE(store.stats().readTimeouts == 1 && store.stats().retries503 == 0, store.stats().json().c_str());
}

// The first deletion takes effect and a second writer republishes the marker before the first response fails.
void deleteReplacement() {
  using Act = FakeStore::Act;
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  auto config = fake.config();
  config.retryInitialBackoffMs = config.retryMaxBackoffMs = 4;
  auto& network = io.provider->getNetwork();
  auto& timer = io.provider->getTimer();
  ObjectStore remover(config, network, timer);
  ObjectStore publisher(config, network, timer);
  const std::string key = "alarm-wake/node-a/0000000001/" + std::string(64, 'a') +
      "/0/00000001-" + std::string(32, 'b');
  for (auto fault : {Act::HOLD_UNAVAILABLE, Act::HOLD_DROP}) {
    bool present = true;
    bool first = true;
    fake.decide = [&](const Seen& request) {
      KJ_REQUIRE(request.key() == key);
      if (request.method == "DELETE") {
        present = false;
        return std::exchange(first, false) ? fault : Act::ANSWER;
      }
      if (request.method == "PUT") { present = true; return Act::ANSWER; }
      return present ? Act::ANSWER : Act::NOT_FOUND;
    };
    const auto baseline = fake.count("DELETE");
    auto deletion = remover.remove(key);
    for (size_t i = 0; fake.holding() == 0 && i < 1000; ++i) pause(io, 1);
    KJ_REQUIRE(fake.holding() == 1 && !present);
    KJ_REQUIRE(within(io, publisher.put(key, "")).status == 200 && present);
    fake.release();
    bool failed = false;
    try {
      within(io, kj::mv(deletion));
    } catch (const kj::Exception& error) {
      failed = isStorageFailure(error);
      if (fault == Act::HOLD_UNAVAILABLE) {
        KJ_REQUIRE(error.getDescription().endsWith("HTTP 503 ServiceUnavailable"));
      }
    }
    const auto replacementStatus = within(io, publisher.get(key)).status;
    const auto deletes = fake.count("DELETE") - baseline;
    KJ_REQUIRE(deletes == 1 && replacementStatus == 200,
        "the replacement must survive the first writer's failed DELETE", deletes, replacementStatus);
    KJ_REQUIRE(failed && remover.stats().retries == 0);
  }
}

// A request that timed out leaves its connection with an answer still to come: the connection is closed, never kept,
// and the next request reads its own answer.
void timeoutDiscard() {
  auto io = kj::setupAsyncIo();
  kj::TimerImpl timer(kj::origin<kj::TimePoint>());
  FakeStore fake(io, timer);
  auto config = fake.config();
  config.readTimeoutMs = 100;
  ObjectStore store(config, io.provider->getNetwork(), timer);
  const auto& c = store.stats().connections;
  // Real loopback scheduling must not consume the 100ms budget used to inject
  // the timeout. Advance only after the request and its answer timer exist.
  auto expireAnswer = [&](size_t requests, std::string_view key) {
    const auto deadline = timer.now() + config.readTimeoutMs * kj::MILLISECONDS;
    within(io, [&]() -> kj::Promise<void> {
      for (;;) {
        if (fake.seen.size() == requests && fake.seen.back().key() == key &&
            timer.nextEvent().orDefault(timer.now()) == deadline) co_return;
        co_await io.provider->getTimer().afterDelay(kj::MILLISECONDS);
      }
    }());
    timer.advanceTo(deadline);
  };
  within(io, store.get("do/warm"));
  bool late = true;
  fake.decide = [&](const Seen& s) {
    if (s.key() == "do/late" && late) { late = false; return FakeStore::Act::LATE; }
    return FakeStore::Act::ANSWER;
  };
  // The read times out on the kept connection and is sent once more on a new one.
  auto read = store.get("do/late");
  expireAnswer(2, "do/late");
  KJ_REQUIRE(within(io, kj::mv(read)).bytes == "do/late");
  // Two overwrites at once: were the timed-out connection kept, one would go on it behind the late answer and fail
  // (an overwrite is not sent twice).
  {
    auto one = store.put("do/concurrent/1", "a");
    auto two = store.put("do/concurrent/2", "b");
    const bool failed = fails(io, kj::mv(one)) | fails(io, kj::mv(two));
    KJ_REQUIRE(!failed && fake.count("PUT") == 2, "every overwrite reads its own answer", fake.count("PUT"));
  }
  KJ_REQUIRE(store.stats().readTimeouts == 1 && store.stats().retries == 1 && c.discardedOnError == 1, store.stats().json().c_str());
  // An overwrite that times out: not sent again, its connection closed.
  fake.decide = [](const Seen& s) { return s.method == "PUT" ? FakeStore::Act::LATE : FakeStore::Act::ANSWER; };
  auto write = store.put("do/slow-write", "x");
  expireAnswer(6, "do/slow-write");
  KJ_REQUIRE(fails(io, kj::mv(write)));
  KJ_REQUIRE(fake.count("PUT") == 3 && c.discardedOnError == 2, c.json().c_str());
  fake.decide = nullptr;
  // The late answers arrive meanwhile on the closed connections; every next request reads its own.
  for (int i = 0; i < 10; ++i) {
    const auto key = "do/next/" + std::to_string(i);
    KJ_REQUIRE(within(io, store.get(key)).bytes == key);
    timer.advanceTo(timer.now() + 40 * kj::MILLISECONDS);
    pause(io, 1);
  }
  KJ_REQUIRE(c.discardedOnError == 2 && c.reusedReadFailures == 0, c.json().c_str());
}

// Use the actual HTTP client. In particular a 200 status does not settle
// completion, and a timed-out create must not be replayed by this client.
void individualOperations() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  const std::string name = "do/test/file", prefix = "do/test/";
  auto unknown = [&](auto operation) {
    auto before = fake.seen.size();
    auto error = kj::runCatchingExceptions(operation);
    KJ_REQUIRE(isWriteOutcomeUnknown(KJ_REQUIRE_NONNULL(error)));
    KJ_REQUIRE(fake.seen.size() == before + 1);
  };
  fake.decide = [](const Seen&) { return FakeStore::Act::DROP; };
  unknown([&] { within(io, store.createOnce(name, "lost")); });
  KJ_REQUIRE(fake.seen.front().conditional && fake.seen.front().key() == name && fake.seen.front().body == "lost");

  fake.decide = [](const Seen&) { return FakeStore::Act::SCRIPTED; };
  fake.reply = {200};
  KJ_REQUIRE(within(io, store.createOnce(name, "small")).created);
  KJ_REQUIRE(fake.seen.back().conditional && fake.seen.back().method == "PUT" && fake.seen.back().body == "small");
  for (unsigned status : {409, 412}) {
    fake.reply = {status};
    auto result = within(io, store.createOnce(name, "other"));
    KJ_REQUIRE(!result.created && result.status == status);
  }
  fake.reply = {503, "<Error><Code>SlowDown</Code></Error>"};
  unknown([&] { within(io, store.createOnce(name, "retry")); });
  KJ_REQUIRE(fake.seen.size() == 5);

  fake.decide = [](const Seen& s) {
    return s.method == "HEAD" ? FakeStore::Act::NOT_FOUND : FakeStore::Act::LISTING;
  };
  KJ_REQUIRE(!within(io, store.headObject(name)));
  fake.decide = [](const Seen&) { return FakeStore::Act::SCRIPTED; };
  fake.reply = {403};
  KJ_REQUIRE(fails(io, store.headObject(name)));
  fake.reply = {200, "abcde"};
  KJ_REQUIRE(fails(io, store.headObject(name)));
  fake.reply.headers = "ETag: \"version\"\r\n";
  auto head = within(io, store.headObject(name));
  KJ_REQUIRE(head.has_value() && head->size == 5 && head->etag == "\"version\"");
  fake.reply = {206, "ab", "Content-Range: bytes 0-1/5\r\nETag: \"version\"\r\n"};
  KJ_REQUIRE(within(io, store.getRange(name, 0, 2, head->etag)).bytes == "ab");
  KJ_REQUIRE(fake.seen.back().range == "bytes=0-1" && fake.seen.back().ifMatch == head->etag);
  auto read = [&] { return store.getRange(name, 2, 3, head->etag); };
  fake.reply = {412};
  KJ_REQUIRE(fails(io, read()));
  KJ_REQUIRE(fake.seen.back().range == "bytes=2-4" && fake.seen.back().ifMatch == head->etag);
  fake.reply = {206, "cde", "Content-Range: bytes 2-4/5\r\nETag: \"changed\"\r\n"};
  KJ_REQUIRE(fails(io, read()));
  fake.reply = {200, "cde", "ETag: \"version\"\r\n"};
  KJ_REQUIRE(fails(io, read()));
  for (auto range : {"bytes 1-3/5", "bytes 2-4/4", "bytes 2-4/*"}) {
    fake.reply = {206, "cde", std::string("Content-Range: ") + range + "\r\nETag: \"version\"\r\n"};
    KJ_REQUIRE(fails(io, read()));
  }
  fake.reply = {206, "cd", "Content-Range: bytes 2-4/5\r\nETag: \"version\"\r\n"};
  KJ_REQUIRE(fails(io, read()));

  fake.reply = {200, "<InitiateMultipartUploadResult><Key>do/test/file</Key>"
      "<UploadId>a/b+&amp;</UploadId></InitiateMultipartUploadResult>"};
  auto id = within(io, store.beginMultipart(name));
  KJ_REQUIRE(fake.seen.back().method == "POST" && fake.seen.back().target == "/coworkerd/do/test/file?uploads=");
  KJ_REQUIRE(id == "a/b+&");
  fake.reply = {200, "", "ETag: \"a&b\"\r\n"};
  auto tag = within(io, store.uploadPart(name, id, 1, "first"));
  KJ_REQUIRE(fake.seen.back().method == "PUT" && fake.seen.back().body == "first" && tag == "\"a&b\"");
  KJ_REQUIRE(fake.seen.back().target == "/coworkerd/do/test/file?partNumber=1&uploadId=a%2Fb%2B%26");
  fake.reply = {200, "<ListMultipartUploadsResult><Upload><Key>do/test/file</Key>"
      "<UploadId>a/b+&amp;</UploadId><Initiated>2026-03-01T12:34:00Z</Initiated></Upload>"
      "<IsTruncated>true</IsTruncated><NextKeyMarker>do/test/file</NextKeyMarker>"
      "<NextUploadIdMarker>a/b+&amp;</NextUploadIdMarker></ListMultipartUploadsResult>"};
  auto page = within(io, store.listMultipartPage(prefix));
  KJ_REQUIRE(page.uploads.size() == 1 && page.uploads.front().key == name && page.uploads.front().uploadId == id);
  KJ_REQUIRE(page.nextKey == name && page.nextUploadId == id);
  // Finish the upload at the cursor between discovery requests.
  fake.reply = {200, "<CompleteMultipartUploadResult><Key>do/test/file</Key>"
      "<ETag>final</ETag></CompleteMultipartUploadResult>"};
  within(io, store.completeMultipart(name, id, {tag, "\"second\""}));
  KJ_REQUIRE(fake.seen.back().method == "POST" && fake.seen.back().conditional &&
      fake.seen.back().target == "/coworkerd/do/test/file?uploadId=a%2Fb%2B%26");
  KJ_REQUIRE(fake.seen.back().body == "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>"
      "<ETag>\"a&amp;b\"</ETag></Part><Part><PartNumber>2</PartNumber><ETag>\"second\"</ETag>"
      "</Part></CompleteMultipartUpload>");
  fake.reply = {200, "<ListMultipartUploadsResult><Upload><Key>do/test/next</Key>"
      "<UploadId>late</UploadId><Initiated>2026-03-01T12:35:00Z</Initiated></Upload>"
      "<IsTruncated>false</IsTruncated></ListMultipartUploadsResult>"};
  auto last = within(io, store.listMultipartPage(prefix, page.nextKey, page.nextUploadId));
  KJ_REQUIRE(last.nextKey.empty() && last.uploads.size() == 1 && last.uploads.front().key == "do/test/next");
  const auto& query = fake.seen.back().target;
  KJ_REQUIRE(query.contains("upload-id-marker=a%2Fb%2B%26") && query.contains("key-marker=do%2Ftest%2Ffile") &&
      query.contains("prefix=do%2Ftest%2F"));
  fake.reply = {200, "<ListMultipartUploadsResult><Upload><Key>do/test-other/next</Key>"
      "<UploadId>late</UploadId><Initiated>2026-03-01T12:35:00Z</Initiated></Upload>"
      "<IsTruncated>false</IsTruncated></ListMultipartUploadsResult>"};
  KJ_REQUIRE(fails(io, store.listMultipartPage(prefix)));
  // An empty EncodingType names no encoding; any encoding would change the keys read.
  for (auto encoding : {"<EncodingType></EncodingType>", "<EncodingType/>", "<EncodingType>url</EncodingType>"}) {
    fake.reply = {200, std::string("<ListMultipartUploadsResult>") + encoding + "<Upload><Key>do/test/next</Key>"
        "<UploadId>late</UploadId><Initiated>2026-03-01T12:35:00Z</Initiated></Upload>"
        "<IsTruncated>false</IsTruncated></ListMultipartUploadsResult>"};
    if (std::string(encoding).contains("url")) KJ_REQUIRE(fails(io, store.listMultipartPage(prefix, {}, {}, 1)));
    else KJ_REQUIRE(within(io, store.listMultipartPage(prefix, {}, {}, 1)).uploads.size() == 1);
  }
  KJ_REQUIRE(fake.seen.back().target.contains("max-uploads=1"));
  fake.reply = {200, "<ListMultipartUploadsResult><Upload><Key>do/test/a</Key><UploadId>1</UploadId>"
      "<Initiated>2026-03-01T12:35:00Z</Initiated></Upload><Upload><Key>do/test/b</Key><UploadId>2</UploadId>"
      "<Initiated>2026-03-01T12:35:00Z</Initiated></Upload><IsTruncated>false</IsTruncated>"
      "</ListMultipartUploadsResult>"};
  KJ_REQUIRE(fails(io, store.listMultipartPage(prefix, {}, {}, 1)));  // more uploads than the page asked for
  KJ_REQUIRE(within(io, store.listMultipartPage(prefix)).uploads.size() == 2);
  KJ_REQUIRE(!fake.seen.back().target.contains("max-uploads"));
  // A page of no uploads, or of more than S3's 1,000, is the caller's error, refused before any request.
  const auto sent = fake.seen.size();
  for (uint32_t size : {0u, 1001u}) {
    bool refused = false;
    try {
      within(io, store.listMultipartPage(prefix, {}, {}, size));
    } catch (const kj::Exception& error) {
      refused = !isStorageFailure(error);
    }
    KJ_REQUIRE(refused, size);
  }
  KJ_REQUIRE(fake.seen.size() == sent);
  // An initiation's id read as the client reads its own: every XML reference decoded as such, the key echoed.
  const std::string initiated = "<InitiateMultipartUploadResult><Bucket>coworkerd</Bucket><Key>do/test/a</Key>"
      "<UploadId>a&#47;b&amp;c</UploadId></InitiateMultipartUploadResult>";
  KJ_REQUIRE(multipartInitiationId({200, initiated}, "coworkerd", "do/test/a") == "a/b&c");
  bool otherKey = false;
  try {
    multipartInitiationId({200, initiated}, "coworkerd", "do/test/b");
  } catch (const kj::Exception&) {
    otherKey = true;
  }
  KJ_REQUIRE(otherKey);
  // Keys in byte order; the ids of one key in the store's own order, never twice.
  auto two = [](const char* first, const char* second, const char* firstId, const char* secondId) {
    return std::string("<ListMultipartUploadsResult><Upload><Key>do/test/") + first + "</Key><UploadId>" + firstId +
        "</UploadId><Initiated>2026-03-01T12:35:00.200Z</Initiated></Upload><Upload><Key>do/test/" + second +
        "</Key><UploadId>" + secondId + "</UploadId><Initiated>2026-03-01T12:35:00.100Z</Initiated></Upload>"
        "<IsTruncated>false</IsTruncated></ListMultipartUploadsResult>";
  };
  fake.reply = {200, two("a", "a", "1", "2")};
  KJ_REQUIRE(within(io, store.listMultipartPage(prefix)).uploads.size() == 2);
  fake.reply = {200, two("a", "a", "1", "1")};
  KJ_REQUIRE(fails(io, store.listMultipartPage(prefix)));
  fake.reply = {200, two("b", "a", "1", "2")};
  KJ_REQUIRE(fails(io, store.listMultipartPage(prefix)));

  fake.reply = {200, "  <Error><Code>InternalError</Code></Error>"};
  unknown([&] { within(io, store.completeMultipart(name, id, {tag})); });
  for (unsigned status : {409, 412}) {
    fake.reply = {status};
    auto before = fake.seen.size();
    auto conflict = kj::runCatchingExceptions([&] { within(io, store.completeMultipart(name, id, {tag})); });
    auto& error = KJ_REQUIRE_NONNULL(conflict);
    KJ_REQUIRE(isWriteConflict(error) && !isWriteOutcomeUnknown(error));
    KJ_REQUIRE(describeObjectCreateFailure(error).status == status);
    KJ_REQUIRE(fake.seen.size() == before + 1 && fake.seen.back().conditional);
  }
  fake.reply = {404, "<Error><Code>NoSuchUpload</Code></Error>"};
  KJ_REQUIRE(!within(io, store.abortMultipart(name, id)));
  fake.reply = {404, "<Error><Code>NoSuchBucket</Code></Error>"};
  KJ_REQUIRE(fails(io, store.abortMultipart(name, id)));
  fake.reply = {204};
  KJ_REQUIRE(within(io, store.abortMultipart(name, id)));
  KJ_REQUIRE(fake.seen.back().method == "DELETE" &&
      fake.seen.back().target == "/coworkerd/do/test/file?uploadId=a%2Fb%2B%26");

  auto directory = state::dataPrefix(std::string(64, 'a')) + "objects/one/";
  within(io, store.removeListed(directory, directory + "future/a+b c%2F"));
  KJ_REQUIRE(fake.seen.back().method == "DELETE" &&
      fake.seen.back().target == "/coworkerd/" + directory + "future/a%2Bb%20c%252F");
  auto before = fake.seen.size();
  for (auto bad : {directory.substr(0, directory.size() - 1) + "2/file", prefix + "file",
           state::dataPrefix(std::string(64, 'b')) + "objects/one/file"}) {
    KJ_REQUIRE(kj::runCatchingExceptions([&] { within(io, store.removeListed(directory, bad)); }) != kj::none);
  }
  KJ_REQUIRE(fake.seen.size() == before);
  fake.reply = {503, "<Error><Code>SlowDown</Code></Error>"};
  KJ_REQUIRE(fails(io, store.removeListed(directory, directory + "file")));
  KJ_REQUIRE(fails(io, store.beginMultipart(name)));
  KJ_REQUIRE(fails(io, store.uploadPart(name, id, 1, "data")));
  KJ_REQUIRE(fails(io, store.completeMultipart(name, id, {tag})));
  KJ_REQUIRE(fails(io, store.abortMultipart(name, id)));
  KJ_REQUIRE(fake.seen.size() == before + 5);
}

void transferAnswers() {
  auto io = kj::setupAsyncIo();
  auto& network = io.provider->getNetwork();
  auto& timer = io.provider->getTimer();
  using Act = FakeStore::Act;
  FakeStore fake(io);
  ObjectStore store(fake.config(), network, timer);
  const std::string prefix = "do/test/", name = prefix + "file", id = "1", tag = "\"part\"";
  auto scripted = [](const Seen&) { return Act::SCRIPTED; };
  auto uncertain = [&](auto promise) {
    auto before = fake.seen.size();
    auto error = kj::runCatchingExceptions([&] { within(io, kj::mv(promise)); });
    KJ_REQUIRE(isWriteOutcomeUnknown(KJ_REQUIRE_NONNULL(error)) && fake.seen.size() == before + 1);
  };
  auto invalid = [&](auto promise) {
    auto before = fake.seen.size();
    KJ_REQUIRE(kj::runCatchingExceptions([&] { within(io, kj::mv(promise)); }) != kj::none);
    KJ_REQUIRE(fake.seen.size() == before);
  };
  fake.decide = scripted;
  const auto directory = state::dataPrefix(std::string(64, 'a'));
  fake.reply = {200, "<Error><Code>InternalError</Code></Error>", "ETag: \"part\"\r\n"};
  uncertain(store.createOnce(name, "x"));
  uncertain(store.uploadPart(name, id, 1, "x"));
  for (auto malformed : {"<Key>do/test/file</Key><ETag>x</ETag></CompleteMultipartUploadResult>",
           "<CompleteMultipartUploadResult><Bucket>other</Bucket><Key>do/test/file</Key>"
           "<ETag>x</ETag></CompleteMultipartUploadResult>",
           "<CompleteMultipartUploadResult><Key><Other>wrong</Other>do/test/file</Key><ETag>x</ETag></CompleteMultipartUploadResult>",
           "<CompleteMultipartUploadResult><Key>do/test/file</Key><ETag><Child/>x</ETag></CompleteMultipartUploadResult>",
           "<CompleteMultipartUploadResult><Key>do/test/file</Key><ETag>x</ETag>",
           "<CompleteMultipartUploadResult><Key>do/test/file</Key><ETag>x</ETag></CompleteMultipartUploadResult>x",
           "<CompleteMultipartUploadResult><Key>do/test/file</Key><ETag></ETag></CompleteMultipartUploadResult>"}) {
    fake.reply = {200, malformed};
    uncertain(store.completeMultipart(name, id, {tag}));
  }
  for (auto malformed : {"<Key>do/test/file</Key>", "<UploadId>1</UploadId>",
           "<Bucket>other</Bucket><Key>do/test/file</Key><UploadId>1</UploadId>",
           "<Key>do/test/file</Key><UploadId><Child/>1</UploadId>",
           "<Key>do/test/wrong</Key><UploadId>1</UploadId>"}) {
    fake.reply = {200, std::string("<InitiateMultipartUploadResult>") + malformed + "</InitiateMultipartUploadResult>"};
    uncertain(store.beginMultipart(name));
  }
  fake.reply = {200};
  uncertain(store.uploadPart(name, id, 1, "x"));
  invalid(store.uploadPart(name, id, 0, "x"));
  invalid(store.uploadPart(name, id, 10001, "x"));
  invalid(store.completeMultipart(name, id, {}));
  invalid(store.completeMultipart(name, id, std::vector<std::string>(10001, tag)));
  fake.reply = {200, "", "ETag: \"part\"\r\n"};
  KJ_REQUIRE(within(io, store.uploadPart(name, id, 10000, "x")) == tag);

  fake.decide = [](const Seen&) { return Act::DROP; };
  uncertain(store.beginMultipart(name));
  uncertain(store.uploadPart(name, id, 1, "x"));
  uncertain(store.completeMultipart(name, id, {tag}));
  uncertain(store.abortMultipart(name, id));
  uncertain(store.removeListed(directory, directory + "file"));

  auto refused = fake.config();
  {
    auto temporary = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
    refused.endpoint = "http://127.0.0.1:" + std::to_string(temporary->getPort());
  }
  ObjectStore offline(refused, network, timer);
  auto beforeDispatch = [&](auto promise) {
    auto error = kj::runCatchingExceptions([&] { within(io, kj::mv(promise)); });
    KJ_REQUIRE(!isWriteOutcomeUnknown(KJ_REQUIRE_NONNULL(error)));
  };
  beforeDispatch(offline.createOnce(name, "x"));
  beforeDispatch(offline.beginMultipart(name));
  beforeDispatch(offline.uploadPart(name, id, 1, "x"));
  beforeDispatch(offline.completeMultipart(name, id, {tag}));
  beforeDispatch(offline.abortMultipart(name, id));

  fake.decide = scripted;
  fake.reply = {404, "<Error><Code>NoSuchBucket</Code></Error>"};
  KJ_REQUIRE(fails(io, store.removeListed(directory, directory + "file")));
  KJ_REQUIRE(fails(io, store.headObject(name)));
  KJ_REQUIRE(fake.seen.back().method == "GET" && fake.seen.back().target.contains("max-keys=1&prefix=do%2Ftest%2Ffile"));
  fake.reply = {404, "<Error><Code>NoSuchKey</Code></Error>"};
  within(io, store.removeListed(directory, directory + "file"));
  fake.reply = {204};
  for (auto suffix : {"", "/", "/future//file/"}) {
    within(io, store.removeListed(directory, directory + suffix));
    KJ_REQUIRE(fake.seen.back().target == "/coworkerd/" + directory + suffix);
  }
  KJ_REQUIRE(within(io, store.abortMultipart(directory + "future/a+b c%2F", id)));
  KJ_REQUIRE(fake.seen.back().target == "/coworkerd/" + directory + "future/a%2Bb%20c%252F?uploadId=1");
  for (auto malformed : {prefix, std::string("do/") + std::string(64, 'G') + "/", std::string("members/node/")}) {
    invalid(store.abortMultipart(malformed + "bad key", id));
    invalid(store.removeListed(malformed, malformed + "bad key"));
  }

  fake.decide = [](const Seen&) { return Act::NO_LENGTH; };
  KJ_REQUIRE(fails(io, store.headObject(name)));
  fake.decide = scripted;
  fake.reply = {200, "abc", "ETag: W/\"weak\"\r\n"};
  KJ_REQUIRE(fails(io, store.headObject(name)));
  KJ_REQUIRE(fake.seen.back().method == "HEAD" && fake.seen.back().target.starts_with("/coworkerd/do/test/file?"));
  invalid(store.getRange(name, 0, 0, tag));
  invalid(store.getRange(name, UINT64_MAX, 1, tag));
  invalid(store.getRange(name, 0, 64 * 1024 * 1024 + 1, tag));
  invalid(store.getRange(name, 0, 1, "W/\"weak\""));
  fake.reply = {412};
  KJ_REQUIRE(fails(io, store.getRange(name, 0, 64 * 1024 * 1024, tag)));
  KJ_REQUIRE(fake.seen.back().range == "bytes=0-67108863");
  auto start = fake.seen.size();
  fake.decide = [&](const Seen&) { return fake.seen.size() == start + 1 ? Act::DROP : Act::SCRIPTED; };
  fake.reply = {206, "b", "Content-Range: bytes 1-1/3\r\nETag: \"part\"\r\n"};
  KJ_REQUIRE(within(io, store.getRange(name, 1, 1, tag)).bytes == "b");
  KJ_REQUIRE(fake.seen.size() == start + 2);
  for (size_t i = start; i < fake.seen.size(); ++i) {
    const auto& request = fake.seen[i];
    KJ_REQUIRE(request.method == "GET" && request.target.starts_with("/coworkerd/do/test/file?") &&
        request.range == "bytes=1-1" && request.ifMatch == tag);
  }
}

void errorAnswers() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  auto config = fake.config();
  config.retryInitialBackoffMs = 1;
  ObjectStore store(config, io.provider->getNetwork(), io.provider->getTimer());
  using Act = FakeStore::Act;
  fake.decide = [](const Seen&) { return Act::SCRIPTED; };
  const auto prefix = state::dataPrefix(std::string(64, 'a')), name = prefix + "file";
  fake.reply = {404, "<?xml version=\"1.0\"?><Error xmlns=\"urn:test?x=1&amp;y=2\"><Code>NoSuchUploa&#100;</Code>"
      "<Message>Gone &amp; forgotten</Message></Error>"};
  KJ_REQUIRE(!within(io, store.abortMultipart(name, "A")));
  fake.reply = {404, "<Error><Code>NoSuchKe&#x79;</Code></Error>"};
  within(io, store.removeListed(prefix, name));
  for (auto body : {"<Error><Code>NoSuchUploa&#100</Code></Error>",
           "<Error><Code>NoSuchUploa&#xD800;</Code></Error>",
           "<Error xmlns=\"&bad;\"><Code>NoSuchUploa&#100;</Code></Error>",
           "<Error xmlns='&#xD800;'><Code>NoSuchUpload</Code></Error>",
           "<Error><Code xmlns='&bad;'>NoSuchUpload</Code></Error>",
           "<Other><Code>NoSuchUpload</Code></Other>",
           "<Error><Message><Code>NoSuchUpload</Code></Message></Error>",
           "<Error><Code>NoSuchUpload</Code><Code>NoSuchKey</Code></Error>",
           "<Error><Code><Other/>NoSuchUpload</Code></Error>",
           "<Error><Code>NoSuchUpload</Code><Message>&bad;</Message></Error>",
           "<Error><Code>NoSuchUpload</Code>", "<Error><Code>NoSuchUpload</Code></Error>extra",
           "< Error><Code>NoSuchUpload</Code></Error>"}) {
    fake.reply = {404, body};
    KJ_REQUIRE(objectErrorCode(body).empty() && fails(io, store.abortMultipart(name, "A")));
  }
  const std::string bytes = "test writer", digest = objectSha256(bytes);
  const auto module = state::key(state::CodeKey{"app", state::CodeKey::MODULE, digest});
  KJ_REQUIRE(module == "tenants/app/modules/" + digest);
  for (auto prefix : {"bundles/", "modules/", "definitions/", "packages/"}) {
    KJ_REQUIRE(!ObjectStore::safeKey(prefix + digest), "shared code key accepted", prefix);
  }
  for (auto [encoded, decoded] : {std::pair{"SlowDo&#119;n", "SlowDown"},
           std::pair{"ServiceUnavaila&#x62;le", "ServiceUnavailable"}, std::pair{"SlowDown&#0;", ""}}) {
    fake.reply = {503, "<Error><Code>" + std::string(encoded) + "</Code></Error>"};
    auto before = fake.seen.size();
    auto error = kj::runCatchingExceptions([&] { within(io, store.put(module, bytes)); });
    auto failure = describeObjectCreateFailure(KJ_REQUIRE_NONNULL(error));
    KJ_REQUIRE(failure.status == 503 && failure.code == decoded && fake.seen.size() == before + 1);
    KJ_REQUIRE(fake.seen.back().method == "PUT" && fake.seen.back().target == "/coworkerd/" + module);
  }
}

void listingAnswers() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  const std::string prefix = "do/test/", name = prefix + "file";
  fake.decide = [](const Seen& s) {
    return s.method == "HEAD" ? FakeStore::Act::NOT_FOUND : FakeStore::Act::SCRIPTED;
  };
  const std::string open = "<ListBucketResult xmlns=\"s3\"><IsTruncated>false</IsTruncated>";
  const std::string close = "</ListBucketResult>";
  const std::string exact = "<Contents ><Key >do/test/fil&#000000000101;</Key>"
      "<LastModified>2026-03-01T12:34:00.123Z</LastModified><Size>5</Size>"
      "<ETag>&quot;v&quot;</ETag><Owner><ID>owner</ID></Owner></Contents >";
  fake.reply = {200, open + exact + close};
  // A completion raced an empty HEAD. Neither absence nor a usable
  // metadata answer follows from these two observations.
  KJ_REQUIRE(fails(io, store.headObject(name)));
  auto page = within(io, store.listPage(prefix, 1));
  KJ_REQUIRE(page.objects.size() == 1 && page.objects[0].key == name && page.objects[0].size == 5 &&
      page.objects[0].etag == "v" && page.objects[0].lastModifiedUnixMs % 1000 == 123);
  KJ_REQUIRE(within(io, store.hasAny(prefix)) && within(io, store.list(prefix)).objects.size() == 1);
  // The store lists by key bytes. Insertion order can put a revision
  // before the pointer that sorts ahead of it.
  const std::string earlier = "<Contents><Key>do/test/current</Key>"
      "<LastModified>2026-03-01T12:34:00.123Z</LastModified></Contents>";
  fake.reply = {200, open + exact + earlier + close};
  KJ_REQUIRE(fails(io, store.list(prefix)));
  fake.reply = {200, open + exact + exact + close};
  KJ_REQUIRE(fails(io, store.list(prefix)));
  fake.reply = {200, open + earlier + exact + close};
  auto ordered = within(io, store.list(prefix));
  KJ_REQUIRE(ordered.objects.size() == 2 && ordered.objects.front().key == prefix + "current" &&
      ordered.objects.back().key == name);
  for (auto body : {open, open + exact, open + "<KeyCount>1</KeyCount>" + close,
           open + "<Contents />" + close, open + "<Other>" + exact + "</Other>" + close,
           open + "<IsTruncated>true</IsTruncated>" + close,
           open + "<NextContinuationToken>next</NextContinuationToken>" + close,
           open + "<EncodingType>url</EncodingType>" + close,
           open + close + "<Other/>", open + "<Contents><Key><Other/>do/test/file</Key></Contents>" + close}) {
    fake.reply = {200, body};
    KJ_REQUIRE(fails(io, store.headObject(name)));
  }
  // A competing completion lands after the 404. A response whose range
  // excludes the key cannot establish absence, even with zero results.
  for (auto echo : {"<Prefix>do/test/file</Prefix><StartAfter>do/test/file</StartAfter>",
           "<Prefix>do/test/file</Prefix><Marker>do/test/file</Marker>",
           "<NextMarker>do/test/file</NextMarker>", "<Marker><Other/></Marker>",
           "<Prefix>do/test/other</Prefix>", "<Prefix/>",
           "<Prefix>do/test/file</Prefix><Prefix>do/test/file</Prefix>",
           "<StartAfter><Other/></StartAfter>", "<StartAfter/><StartAfter/>",
           "<ContinuationToken>elsewhere</ContinuationToken>", "<Delimiter>/</Delimiter>",
           "<MaxKeys>0</MaxKeys>"}) {
    fake.reply = {200, open + echo + "<KeyCount>0</KeyCount>" + close};
    KJ_REQUIRE(fails(io, store.headObject(name)), echo);
  }
  fake.reply = {200, open + "<Prefix>do/test/</Prefix><StartAfter>do/test/fil&#101;</StartAfter>"
      "<MaxKeys>1</MaxKeys>" + close};
  KJ_REQUIRE(within(io, store.listPage(prefix, 1, "", "", name)).objects.empty());
  KJ_REQUIRE(fails(io, store.listPage(prefix, 1, "", "", prefix + "before")));
  fake.reply = {200, open + "<Prefix>do/test/</Prefix><StartAfter>do/test/00000001/</StartAfter>" + close};
  KJ_REQUIRE(within(io, store.listPage(prefix, 1, "", "", prefix + "00000001/")).objects.empty());
  fake.reply = {200, open + "<Prefix>do/test/</Prefix><ContinuationToken>a&amp;b</ContinuationToken>" + close};
  KJ_REQUIRE(within(io, store.listPage(prefix, 1, "a&b")).objects.empty());
  KJ_REQUIRE(fails(io, store.listPage(prefix, 1, "a+b")));
  fake.reply = {200, open + "<Marker/><KeyCount>0</KeyCount>" + close};
  KJ_REQUIRE(!within(io, store.headObject(name)));
  fake.reply = {200, open + "<CommonPrefixes ><Prefix>do/test/sub/</Prefix></CommonPrefixes>" + close};
  page = within(io, store.listPage(prefix, 1, "", "/"));
  KJ_REQUIRE(page.commonPrefixes.size() == 1 && page.commonPrefixes[0] == "do/test/sub/");
}

// Every answer shows its Date to the node's lease clock before its caller has it: an answer dated 40 s after the one
// before, with this machine's clock almost still, puts the lease clock forward by about that much; an answer without
// a Date changes nothing.
void storeTime() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  auto config = fake.config();
  auto gauge = config.storeTime = std::make_shared<StoreTimeGauge>();
  ObjectStore store(config, io.provider->getNetwork(), io.provider->getTimer());
  fake.decide = [](const Seen&) { return FakeStore::Act::SCRIPTED; };
  fake.reply = {200, "", "Date: Sun, 01 Mar 2026 12:34:01 GMT\r\n"};
  within(io, store.put("do/test/a", "x"));
  fake.reply = {200, "", "Date: Sun, 01 Mar 2026 12:34:01 GMT\r\n"};
  within(io, store.get("do/test/a"));
  KJ_REQUIRE(gauge->summary().answers == 2 && gauge->aheadMs() == 0);
  fake.reply = {200, "", "Date: Sun, 01 Mar 2026 12:34:41 GMT\r\n"};
  within(io, store.put("do/test/b", "x"));
  const auto ahead = gauge->aheadMs();
  KJ_REQUIRE(ahead > 38000 && ahead <= 40000, ahead);
  fake.reply = {200};
  within(io, store.put("do/test/c", "x"));
  const auto after = gauge->summary();
  KJ_REQUIRE(after.answers == 4 && after.undated == 1 && after.steps == 1 && after.aheadMs == ahead);
}

void memberListingOrder() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  const auto first = memberHeartbeatKey("n1", 1), registration = memberRegistrationKey("n1", 1);
  const auto second = memberHeartbeatKey("n1-b", 1), dotted = memberHeartbeatKey("n1.b", 1);
  auto page = [](std::vector<std::string> keys, bool more = false) {
    std::string xml = "<ListBucketResult>";
    for (const auto& key : keys) {
      xml += "<Contents><Key>" + key + "</Key><LastModified>2026-03-01T12:34:00Z</LastModified></Contents>";
    }
    xml += more ? "<IsTruncated>true</IsTruncated><NextContinuationToken>next</NextContinuationToken>"
                : "<IsTruncated>false</IsTruncated>";
    return xml + "</ListBucketResult>";
  };
  std::string start, rest;
  fake.decide = [&](const Seen& request) {
    bool next = request.target.find("continuation-token=next") != std::string::npos;
    fake.reply = {200, next ? rest : start, next ? "Date: Sun, 01 Mar 2026 12:34:02 GMT\r\n"
                                                : "Date: Sun, 01 Mar 2026 12:34:01 GMT\r\n"};
    return FakeStore::Act::SCRIPTED;
  };

  // The bundled store walks directories. The inversion can also straddle a page.
  for (bool split : {false, true}) {
    start = split ? page({first, registration}, true) : page({first, registration, second, dotted});
    rest = page({second, dotted});
    auto listing = within(io, store.list(MEMBERS_PREFIX));
    auto nodes = readMemberListing(listing);
    KJ_REQUIRE(listing.pages == (split ? 2 : 1) && listing.objects.size() == 4 &&
        listing.objects[0].key == second && listing.objects[1].key == dotted &&
        listing.objects[2].key == first && listing.objects[3].key == registration);
    KJ_REQUIRE(nodes.size() == 3 && nodes.at("n1").epochs.at(1).registered &&
        nodes.at("n1").epochs.at(1).pageDateUnixMs == listing.dateUnixMs && listing.dateUnixMs > 0 &&
        nodes.at("n1-b").epochs.at(1).pageDateUnixMs == listing.dateUnixMs + (split ? 1000 : 0) &&
        liveMembers(nodes, 15, 10000).size() == 3);
  }
  start = page({second, dotted, first, registration});
  KJ_REQUIRE(within(io, store.list(MEMBERS_PREFIX)).objects.size() == 4);
  for (auto keys : {page({registration, first}), page({first, first}), page({first, second, first}),
           page({first, "nodes/foreign"})}) {
    start = keys;
    KJ_REQUIRE(fails(io, store.list(MEMBERS_PREFIX)));
  }
  start = page({first, registration}, true);
  rest = page({registration});
  KJ_REQUIRE(fails(io, store.list(MEMBERS_PREFIX)));
  start = page({first, second});
  KJ_REQUIRE(fails(io, store.listPage(MEMBERS_PREFIX)));
  start = page({"nodes/n1/file", "nodes/n1-b/file"});
  KJ_REQUIRE(fails(io, store.list("nodes/")));
}

// A HEAD answer has no error body. Distinguish the two 404s on the wire using LIST.
void missingBucket() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  using Act = FakeStore::Act;
  const std::string key = "do/test/file";
  const std::string noBucket = "<Error><Code>NoSuchBucket</Code></Error>";
  fake.decide = [](const Seen&) { return Act::SCRIPTED; };
  for (const auto& body : {noBucket, std::string()}) {
    fake.reply = {404, body};
    KJ_REQUIRE(fails(io, store.remove(key)));
    KJ_REQUIRE(fails(io, store.exists(key)));
    KJ_REQUIRE(fails(io, store.headSize(key)));
    KJ_REQUIRE(fails(io, store.headObject(key)));
  }
  fake.reply = {404, "<Error><Code>NoSuchKey</Code></Error>"};
  KJ_REQUIRE(within(io, store.remove(key)).status == 404);
  KJ_REQUIRE(fake.count("DELETE") == 3);
  fake.reply = {200, "body"};
  auto requests = fake.seen.size();
  KJ_REQUIRE(within(io, store.headSize(key)) == 4);
  KJ_REQUIRE(fake.seen.size() == requests + 1 && fake.seen.back().method == "HEAD");

  const std::string more = "<ListBucketResult><IsTruncated>true</IsTruncated>"
      "<NextContinuationToken>next</NextContinuationToken></ListBucketResult>";
  const std::string last = "<ListBucketResult><IsTruncated>false</IsTruncated>";
  auto entry = [&](const std::string& name) {
    return last + "<Contents><Key>" + name + "</Key><Size>1</Size>"
        "<ETag>&quot;v&quot;</ETag><LastModified>2026-03-01T12:34:00Z</LastModified></Contents>"
        "</ListBucketResult>";
  };
  std::string end;
  fake.decide = [&](const Seen& request) {
    if (request.method == "HEAD") return Act::NOT_FOUND;
    const bool next = request.target.contains("continuation-token=next");
    fake.reply = {200, next ? end : more};
    return Act::SCRIPTED;
  };
  end = last + "</ListBucketResult>";
  auto start = fake.seen.size();
  KJ_REQUIRE(!within(io, store.exists(key)));
  KJ_REQUIRE(!within(io, store.headSize(key)));
  KJ_REQUIRE(!within(io, store.headObject(key)));
  KJ_REQUIRE(fake.seen.size() == start + 9);
  for (auto i = start; i < fake.seen.size(); i += 3) {
    KJ_REQUIRE(fake.seen[i].method == "HEAD" && fake.seen[i].key() == key);
    for (auto j : {i + 1, i + 2}) {
      KJ_REQUIRE(fake.seen[j].method == "GET" &&
          fake.seen[j].target.contains("max-keys=1&prefix=do%2Ftest%2Ffile"));
    }
  }
  end = entry(key + ".next");
  KJ_REQUIRE(!within(io, store.exists(key)));
  end = entry(key);
  KJ_REQUIRE(fails(io, store.exists(key)));
  KJ_REQUIRE(fails(io, store.headSize(key)));
  KJ_REQUIRE(fails(io, store.headObject(key)));
  end = more;
  start = fake.seen.size();
  KJ_REQUIRE(fails(io, store.headObject(key)));
  KJ_REQUIRE(fake.seen.size() == start + 3);
}

void listingBucket() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  auto config = fake.config();
  config.bucket = "tenant-data";
  ObjectStore store(config, io.provider->getNetwork(), io.provider->getTimer());
  fake.decide = [](const Seen& request) {
    return request.method == "HEAD" ? FakeStore::Act::NOT_FOUND : FakeStore::Act::SCRIPTED;
  };
  const std::string prefix = "do/test/", key = prefix + "file";
  auto objects = [&](std::string name) {
    fake.reply = {200, "<ListBucketResult>" + name + "<Prefix>" + key +
        "</Prefix><IsTruncated>false</IsTruncated></ListBucketResult>"};
  };
  for (auto name : {"<Name>coworkerd</Name>", "<Name/>", "<Name>tenant-data</Name><Name>tenant-data</Name>"}) {
    objects(name);
    KJ_REQUIRE(fails(io, store.headObject(key)));
  }
  objects("<Name>tenant&#45;data</Name>");
  KJ_REQUIRE(!within(io, store.headObject(key)));
  KJ_REQUIRE(fake.seen.back().target.starts_with("/tenant-data?"));
  auto uploads = [&](std::string name) {
    fake.reply = {200, "<ListMultipartUploadsResult>" + name + "<Prefix>" + prefix +
        "</Prefix><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>"};
  };
  for (auto name : {"<Bucket>coworkerd</Bucket>", "<Bucket/>",
           "<Bucket>tenant-data</Bucket><Bucket>tenant-data</Bucket>"}) {
    uploads(name);
    KJ_REQUIRE(fails(io, store.listMultipartPage(prefix)));
  }
  uploads("<Bucket>tenant&#x2d;data</Bucket>");
  KJ_REQUIRE(within(io, store.listMultipartPage(prefix)).uploads.empty());
  KJ_REQUIRE(fake.seen.back().target.starts_with("/tenant-data?"));
}

void transferTimeout() {
  auto io = kj::setupAsyncIo();
  const auto start = kj::origin<kj::TimePoint>();
  kj::TimerImpl timer(start);
  FakeStore fake(io);
  auto config = fake.config();
  config.createTimeoutMs = 150;
  ObjectStore store(config, io.provider->getNetwork(), timer);
  const std::string name = "do/test/late";
  std::map<std::string, std::string> objects;
  fake.onRelease = [&](const Seen& request) {
    KJ_REQUIRE(request.method == "PUT" && request.conditional);
    objects.emplace(request.key(), request.body);
  };
  fake.decide = [&](const Seen& request) {
    if (request.method == "HEAD") {
      auto it = objects.find(request.key());
      if (it == objects.end()) return FakeStore::Act::NOT_FOUND;
      fake.reply = {200, it->second, "ETag: \"" + it->second + "\"\r\n"};
    }
    return fake.seen.size() == 1 ? FakeStore::Act::HOLD : FakeStore::Act::SCRIPTED;
  };
  auto first = store.createOnce(name, "first").eagerlyEvaluate(nullptr);
  for (unsigned i = 0; i < 1000 && !fake.holding(); ++i) pause(io, 1);
  KJ_REQUIRE(fake.holding() == 1 && !first.poll(io.waitScope));
  fake.reply = {409};
  KJ_REQUIRE(within(io, store.createOnce(name, "second")).status == 409);
  timer.advanceTo(start + config.createTimeoutMs * kj::MILLISECONDS);
  auto error = kj::runCatchingExceptions([&] { first.wait(io.waitScope); });
  KJ_REQUIRE(isWriteOutcomeUnknown(KJ_REQUIRE_NONNULL(error)));
  KJ_REQUIRE(objects.empty());
  fake.release();
  for (unsigned i = 0; i < 1000 && objects.empty(); ++i) pause(io, 1);
  KJ_REQUIRE(objects.size() == 1 && objects.at(name) == "first");
  auto head = within(io, store.headObject(name));
  KJ_REQUIRE(head.has_value() && head->size == 5 && head->etag == "\"first\"" && fake.count("PUT") == 2);
  KJ_REQUIRE(fake.seen[0].conditional && fake.seen[1].conditional && fake.seen[0].key() == fake.seen[1].key());
  // The configured single-request budget applies to the encoded log.
  fake.reply = {200};
  constexpr size_t bytes = 68 * 1024 * 1024;
  KJ_REQUIRE(within(io, store.createOnce("do/test/record", std::string(bytes, 'r')), 30000).created);
  KJ_REQUIRE(fake.count("PUT") == 3 && fake.seen.back().conditional && fake.seen.back().body.size() == bytes);

  // A conditional completion gets the create answer budget, including
  // when it differs from the timeout between body writes.
  fake.onRelease = {};
  fake.decide = [](const Seen&) { return FakeStore::Act::HOLD; };
  auto completion = store.completeMultipart(name, "attempt", {"\"part\""}).eagerlyEvaluate(nullptr);
  for (unsigned i = 0; i < 1000 && !fake.holding(); ++i) pause(io, 1);
  KJ_REQUIRE(fake.holding() == 1 && fake.seen.back().conditional && fake.seen.back().method == "POST");
  auto until = timer.now() + config.createTimeoutMs * kj::MILLISECONDS;
  timer.advanceTo(until - kj::MILLISECONDS);
  KJ_REQUIRE(!completion.poll(io.waitScope));
  timer.advanceTo(until);
  KJ_REQUIRE(completion.poll(io.waitScope));
  auto timedOut = kj::runCatchingExceptions([&] { completion.wait(io.waitScope); });
  KJ_REQUIRE(isWriteOutcomeUnknown(KJ_REQUIRE_NONNULL(timedOut)));
  fake.release();
}

void listingProgress() {
  auto failure = [](auto run) {
    auto error = kj::runCatchingExceptions(run);
    KJ_REQUIRE(isStorageFailure(KJ_REQUIRE_NONNULL(error)));
  };
  ListingProgress scan;
  scan.advance("B");
  scan.advance("A");
  failure([&] { scan.advance("B"); });
  failure([&] { scan.advance("later"); });
  ListingProgress parts;
  parts.advance("key", "z");
  parts.advance("key", "a");
  failure([&] { parts.advance("key", "z"); });
  failure([&] { parts.advance("", ""); });
  // Pairs are opaque: any order, only a repeat (P, Q, P) stops the scan.
  ListingProgress opaque;
  opaque.advance("a", "bc");
  opaque.advance("ab", "c");
  opaque.advance("b", "c");
  opaque.advance("a", "d");
  failure([&] { opaque.advance("b", "c"); });
  ListingProgress incomplete;
  failure([&] { incomplete.advance("a", ""); });
  ListingProgress ended;
  ended.advance("");
  failure([&] { ended.advance("a"); });

  ListingProgress limit;
  for (unsigned i = 1; i < 100000; ++i) limit.advance(std::to_string(i));
  failure([&] { limit.advance("100000"); });

  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  fake.decide = [&](const Seen&) {
    const auto cursor = fake.seen.size() == 2 ? "B" : "A";
    fake.reply = {200, std::string("<ListBucketResult><IsTruncated>true</IsTruncated>") +
        "<NextContinuationToken>" + cursor + "</NextContinuationToken></ListBucketResult>"};
    return FakeStore::Act::SCRIPTED;
  };
  KJ_REQUIRE(fails(io, store.list("do/test/")) && fake.seen.size() == 3);
}

void checkMultipartQuery(const Seen& request, const std::string& parameters) {
  const auto& target = request.target;
  auto at = target.find("&X-Amz-Date=");
  KJ_REQUIRE(at != target.npos && target.size() >= 64);
  auto timestamp = target.substr(at + 12, 16);
  auto signature = target.substr(target.size() - 64);
  KJ_REQUIRE(timestamp.size() == 16 && timestamp[8] == 'T' && timestamp[15] == 'Z');
  KJ_REQUIRE(signature.find_first_not_of("0123456789abcdef") == signature.npos);
  auto expected = "/coworkerd?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=test-only%2F" +
      timestamp.substr(0, 8) + "%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=" + timestamp +
      "&X-Amz-Expires=60&X-Amz-SignedHeaders=host&" + parameters + "&X-Amz-Signature=" + signature;
  KJ_REQUIRE(request.method == "GET" && target == expected);
}

void transferPages() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  const std::string ns(64, 'a');
  const auto prefix = state::dataPrefix(ns);
  fake.decide = [](const Seen&) { return FakeStore::Act::SCRIPTED; };
  auto page = [&](std::string body) {
    fake.reply = {200, "<?xml version=\"1.0\"?>\n<ListMultipartUploadsResult xmlns=\"s3\">" + body +
        "</ListMultipartUploadsResult>", "Date: Sun, 01 Mar 2026 12:35:00 GMT\r\n"};
  };
  auto entry = [&](std::string key, std::string id) {
    return "<Upload ><Key>" + prefix + key + "</Key><UploadId>" + id +
        "</UploadId><Initiated>2026-03-01T12:34:00.123Z</Initiated></Upload>";
  };
  auto more = [&](std::string key, std::string id) {
    return "<IsTruncated>true</IsTruncated><NextKeyMarker>" + prefix + key +
        "</NextKeyMarker><NextUploadIdMarker>" + id + "</NextUploadIdMarker>";
  };
  const std::string end = "<IsTruncated>false</IsTruncated>";
  page(entry("future/a+b c%2F", "x") + end);
  auto result = within(io, store.listMultipartPage(prefix));
  KJ_REQUIRE(result.uploads.size() == 1 && result.uploads.front().key == prefix + "future/a+b c%2F");
  KJ_REQUIRE(result.dateUnixMs == isoTimeUnixMs("2026-03-01T12:35:00Z"));
  KJ_REQUIRE(result.uploads[0].initiatedUnixMs == isoTimeUnixMs("2026-03-01T12:34:00.123Z"));
  checkMultipartQuery(fake.seen.back(), "prefix=do%2F" + ns + "%2F&uploads=");
  fake.reply = {204};
  KJ_REQUIRE(within(io, store.abortMultipart(result.uploads[0].key, result.uploads[0].uploadId)));
  for (auto [raw, wire] : std::vector<std::pair<std::string, std::string>>{
           {"./key", "%2E/key"}, {"../key", "%2E%2E/key"}, {"a//.././", "a//%2E%2E/%2E/"},
           {"%2E/%2E%2E", "%252E/%252E%252E"}, {"a/..", "a/%2E%2E"}, {".", "%2E"}}) {
    auto requested = "/coworkerd/" + prefix + wire;
    auto neighbor = "/coworkerd/" + prefix + "key";
    auto literal = "/coworkerd/" + prefix + "%252E/key";
    std::set<std::string> untouched{neighbor, literal, neighbor + "?uploadId=part",
        literal + "?uploadId=part", requested + "?uploadId=other"};
    auto stored = untouched;
    stored.insert(requested);
    stored.insert(requested + "?uploadId=part");
    fake.decide = [&](const Seen& request) {
      if (request.method == "DELETE") fake.reply = {stored.erase(request.target) ? 204u : 404u};
      return FakeStore::Act::SCRIPTED;
    };
    page(entry(raw, "part") + end);
    auto listed = within(io, store.listMultipartPage(prefix));
    KJ_REQUIRE(listed.uploads.size() == 1 && listed.uploads.front().key == prefix + raw);
    auto& upload = listed.uploads.front();
    KJ_REQUIRE(within(io, store.abortMultipart(upload.key, upload.uploadId)));
    KJ_REQUIRE(fake.seen.back().target == "/coworkerd/" + prefix + wire + "?uploadId=part");
    KJ_REQUIRE(stored.contains(requested));
    fake.reply = {200, "<ListBucketResult><Contents><Key>" + upload.key +
        "</Key><LastModified>2026-03-01T12:34:00Z</LastModified><Size>1</Size></Contents><IsTruncated>false</IsTruncated></ListBucketResult>"};
    auto objects = within(io, store.listPage(prefix));
    KJ_REQUIRE(objects.objects.size() == 1 && objects.objects.front().key == upload.key);
    within(io, store.removeListed(prefix, objects.objects.front().key));
    KJ_REQUIRE(fake.seen.back().target == requested && stored == untouched);
    fake.decide = [](const Seen&) { return FakeStore::Act::SCRIPTED; };
  }
  // The storage check sends listed names the same way in a directory of its own below check/, and nowhere else.
  fake.reply = {204};
  KJ_REQUIRE(within(io, store.probe(kj::HttpMethod::DELETE, "check/run/literal/", {{"uploadId", "u"}}, {},
      "check/run/literal/a//../%2E/x")).status == 204);
  KJ_REQUIRE(fake.seen.back().target == "/coworkerd/check/run/literal/a//%2E%2E/%252E/x?uploadId=u");
  {
    const auto sent = fake.seen.size();
    KJ_REQUIRE(kj::runCatchingExceptions([&] {
      within(io, store.probe(kj::HttpMethod::DELETE, "members/node/", {}, {}, "members/node/a/../x"));
    }) != kj::none);
    KJ_REQUIRE(fake.seen.size() == sent);
  }
  page(entry("outside/../x", "part") + end);
  KJ_REQUIRE(fails(io, store.listMultipartPage(prefix + "chosen/")));
  const auto calls = fake.seen.size();
  auto invalid = [&](auto promise) {
    KJ_REQUIRE(kj::runCatchingExceptions([&] { within(io, kj::mv(promise)); }) != kj::none);
  };
  for (auto part : {"./", "../"}) {
    auto path = prefix + part;
    invalid(store.removeListed(prefix + "chosen/", path + "key"));
    invalid(store.removeListed(path, path + "key"));
    invalid(store.remove(path + "key"));
    invalid(store.abortMultipart("members/" + std::string(part) + "key", "part"));
  }
  KJ_REQUIRE(fake.seen.size() == calls);
  for (auto body : {entry("b", "2") + more("b", "2"),
           entry("c", "3") + more("c", ""), entry("c", "3") + "<IsTruncated>true</IsTruncated>",
           entry("c", "3") + entry("b", "4") + end, entry("c", "3") + entry("c", "3") + end,
           "<Upload><Key>" + prefix + "c</Key></Upload>" + end, "<Upload/>" + end,
           "<Upload><Key>" + prefix + "file</Key>" + end, more("b", "2"),
           std::string("<IsTruncated>true</IsTruncated><NextKeyMarker>do/elsewhere/c</NextKeyMarker>"
           "<NextUploadIdMarker>4</NextUploadIdMarker>")}) {
    page(body);
    KJ_REQUIRE(fails(io, store.listMultipartPage(prefix, prefix + "b", "2")));
  }
  // The returned pair is an opaque cursor: it need not name the page's last upload, and it may end an empty page.
  page(entry("c", "3") + more("c", "4"));
  auto opaque = within(io, store.listMultipartPage(prefix, prefix + "b", "2"));
  KJ_REQUIRE(opaque.uploads.size() == 1 && opaque.uploads[0].uploadId == "3" && opaque.nextKey == prefix + "c" &&
      opaque.nextUploadId == "4");
  page(more("d", "synthetic"));
  auto empty = within(io, store.listMultipartPage(prefix, prefix + "c", "4"));
  KJ_REQUIRE(empty.uploads.empty() && empty.nextKey == prefix + "d" && empty.nextUploadId == "synthetic");
  checkMultipartQuery(fake.seen.back(), "key-marker=do%2F" + ns + "%2Fc&prefix=do%2F" + ns +
      "%2F&upload-id-marker=4&uploads=");
  // Nor need pairs follow each other in byte order: two empty pages, the second pair before the first, then the uploads,
  // in byte order within their page. The client and the scan's guard follow each pair as it came.
  {
    ListingProgress progress;
    std::vector<std::string> bodies = {more("b", "2"), more("a", "9"), entry("a", "1") + entry("c", "3") + end};
    std::string key, id;
    std::vector<std::string> listed;
    for (size_t i = 0; i < bodies.size(); ++i) {
      page(bodies[i]);
      auto next = within(io, store.listMultipartPage(prefix, key, id));
      progress.advance(next.nextKey, next.nextUploadId);
      for (auto& upload : next.uploads) listed.push_back(upload.key.substr(prefix.size()) + "@" + upload.uploadId);
      key = next.nextKey;
      id = next.nextUploadId;
      KJ_REQUIRE(key.empty() == (i + 1 == bodies.size()));
    }
    KJ_REQUIRE(listed == std::vector<std::string>({"a@1", "c@3"}));
    checkMultipartQuery(fake.seen.back(), "key-marker=do%2F" + ns + "%2Fa&prefix=do%2F" + ns +
        "%2F&upload-id-marker=9&uploads=");
    // An entry is judged by its page alone, never by its place relative to the pair sent.
    page(entry("a", "1") + entry("b", "2") + end);
    KJ_REQUIRE(within(io, store.listMultipartPage(prefix, prefix + "b", "2")).uploads.size() == 2);
  }
  for (auto body : {"<CommonPrefixes><Prefix>" + prefix + "a/</Prefix></CommonPrefixes>"
           "<CommonPrefixes><Prefix>" + prefix + "b/</Prefix></CommonPrefixes>" + end,
           entry("a", "1") + "<CommonPrefixes/>" + end, "<Delimiter>/</Delimiter>" + end,
           "<Prefix>do/elsewhere/</Prefix>" + end, "<KeyMarker>something</KeyMarker>" + end,
           "<UploadIdMarker>id</UploadIdMarker>" + end}) {
    page(body);
    KJ_REQUIRE(fails(io, store.listMultipartPage(prefix)));
  }
  page("<Prefix>" + prefix + "</Prefix><KeyMarker>" + prefix +
      "a</KeyMarker><UploadIdMarker>x&amp;y</UploadIdMarker>" + end);
  KJ_REQUIRE(within(io, store.listMultipartPage(prefix, prefix + "a", "x&y")).uploads.empty());
  KJ_REQUIRE(fails(io, store.listMultipartPage(prefix, prefix + "a", "x+y")));
  // A literal CRLF and a reference to LF identify the first upload.
  // References to CR and LF identify a different upload at the same key.
  fake.reply = {200, "<InitiateMultipartUploadResult><Key>" + prefix +
      "file</Key><UploadId>a&#10;b</UploadId></InitiateMultipartUploadResult>"};
  auto firstId = within(io, store.beginMultipart(prefix + "file"));
  page(entry("file", "a\r\nb") + entry("file", "a&#13;&#10;b") + entry("file", "a&#13;b") +
      more("file", "a&#13;b"));
  auto ids = within(io, store.listMultipartPage(prefix));
  KJ_REQUIRE(ids.uploads.size() == 3 && ids.uploads[0].uploadId == firstId && firstId == "a\nb");
  KJ_REQUIRE(ids.uploads[1].uploadId == "a\r\nb" && ids.uploads[2].uploadId == "a\rb" &&
      ids.nextUploadId == "a\rb");
  fake.reply = {204};
  KJ_REQUIRE(within(io, store.abortMultipart(ids.uploads[0].key, ids.uploads[0].uploadId)));
  KJ_REQUIRE(fake.seen.back().target == "/coworkerd/" + prefix + "file?uploadId=a%0Ab");
  page(entry("file", "a\rb") + more("file", "a&#10;b"));
  KJ_REQUIRE(within(io, store.listMultipartPage(prefix)).nextUploadId == firstId);
  page(entry("a.lt&#000000000120;", "&#x00000000078;") + end);
  auto escaped = within(io, store.listMultipartPage(prefix));
  KJ_REQUIRE(escaped.uploads.size() == 1 && escaped.uploads[0].key == prefix + "a.ltx" &&
      escaped.uploads[0].uploadId == "x");
  fake.reply = {204};
  KJ_REQUIRE(within(io, store.abortMultipart(escaped.uploads[0].key, escaped.uploads[0].uploadId)));
  KJ_REQUIRE(fake.seen.back().target == "/coworkerd/" + prefix + "a.ltx?uploadId=x");
  for (auto bad : {"&#xD800;", "&#0;", "&#1114112;", "&#123X;", "&#99999999999999999;", "&unknown;",
           "&amp", "<Nested/>x"}) {
    page(entry(bad, "x") + end);
    KJ_REQUIRE(fails(io, store.listMultipartPage(prefix)));
  }
  std::string entries;
  for (unsigned i = 1; i <= 1000; ++i) entries += entry("b", std::to_string(i));
  page(entries + end);
  KJ_REQUIRE(within(io, store.listMultipartPage(prefix)).uploads.size() == 1000);
  page(entries + entry("b", "1001") + end);
  KJ_REQUIRE(fails(io, store.listMultipartPage(prefix)));
}

void transferOrders() {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  test::TransferStore store;
  const std::string prefix = "do/db/", key = prefix + "a";
  std::string cursor;
  for (unsigned i = 1; i <= 10; ++i) {
    store.nowUnixMs = i;
    auto id = store.beginMultipart(key).wait(wait);
    auto page = store.listMultipartPage(prefix, cursor.empty() ? "" : key, cursor).wait(wait);
    KJ_REQUIRE(page.uploads.size() == 1 && page.uploads[0].uploadId == id && page.uploads[0].initiatedUnixMs == i);
    cursor = id;
  }
  store.pageSize = 10;
  auto page = store.listMultipartPage(prefix).wait(wait);
  KJ_REQUIRE(page.uploads.size() == 10);
  for (size_t i = 0; i < 10; ++i) { KJ_REQUIRE(page.uploads[i].initiatedUnixMs == i + 1); }
  for (bool discard : {true, false}) {
    auto id = store.beginMultipart(key).wait(wait);
    auto tag = store.uploadPart(key, id, 1, "data").wait(wait);
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.beforeComplete = [&](std::string, std::string) -> kj::Promise<void> { co_await kj::mv(gate.promise); };
    // The store continues its work independently after the client stops waiting.
    auto server = store.completeMultipart(key, id, {tag}).fork();
    {
      auto client = server.addBranch().eagerlyEvaluate(nullptr);
      KJ_REQUIRE(!client.poll(wait));
    }
    if (discard) { KJ_REQUIRE(store.abortMultipart(key, id).wait(wait)); }
    gate.fulfiller->fulfill();
    if (discard) {
      KJ_REQUIRE(fails(io, server.addBranch()) && !store.headObject(key).wait(wait));
    } else {
      server.addBranch().wait(wait);
      KJ_REQUIRE(store.headObject(key).wait(wait)->size == 4);
    }
  }
}

void transferDouble() {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  test::TransferStore store;
  const std::string key = "do/db/object", neighbor = "do/db2/object";
  const std::string ranged = "do/db/range";
  store.replace(ranged, "abcdef");
  auto first = store.headObject(ranged).wait(wait);
  KJ_REQUIRE(first.has_value() && first->size == 6);
  KJ_REQUIRE(store.getRange(ranged, 0, 3, first->etag).wait(wait).bytes == "abc");
  store.replace(ranged, "ABCDEF");
  KJ_REQUIRE(fails(io, store.getRange(ranged, 3, 3, first->etag)));
  auto current = store.headObject(ranged).wait(wait);
  store.failNextPrecondition = true;
  KJ_REQUIRE(fails(io, store.getRange(ranged, 3, 3, current->etag)));
  KJ_REQUIRE(store.getRange(ranged, 3, 3, current->etag).wait(wait).bytes == "DEF");

  auto a = store.beginMultipart(key).wait(wait);
  auto b = store.beginMultipart(key).wait(wait);
  store.beginMultipart(neighbor).wait(wait);
  auto one = store.uploadPart(key, a, 1, "first").wait(wait);
  auto two = store.uploadPart(key, a, 2, "second").wait(wait);
  auto discarded = store.uploadPart(key, b, 1, "other").wait(wait);
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.beforeComplete = [&](std::string, std::string id) -> kj::Promise<void> {
    if (id == a) co_await kj::mv(gate.promise);
  };
  store.loseCompletionReply.insert(a);
  auto pending = store.completeMultipart(key, a, {one, two}).eagerlyEvaluate(nullptr);
  KJ_REQUIRE(!pending.poll(wait));
  auto page = store.listMultipartPage("do/db/").wait(wait);
  KJ_REQUIRE(page.uploads.size() == 1 && page.nextKey == key && page.nextUploadId == a);
  auto last = store.listMultipartPage("do/db/", page.nextKey, page.nextUploadId).wait(wait);
  KJ_REQUIRE(last.uploads.size() == 1 && last.uploads.front().uploadId == b && last.nextKey.empty());
  KJ_REQUIRE(!store.abortMultipart(neighbor, b).wait(wait));
  KJ_REQUIRE(store.abortMultipart(key, b).wait(wait));
  KJ_REQUIRE(fails(io, store.completeMultipart(key, b, {discarded})));
  auto remaining = store.listMultipartPage("do/db/").wait(wait);
  KJ_REQUIRE(remaining.uploads.size() == 1 && remaining.uploads.front().uploadId == a);
  gate.fulfiller->fulfill();
  auto lost = kj::runCatchingExceptions([&] { pending.wait(wait); });
  KJ_REQUIRE(isWriteOutcomeUnknown(KJ_REQUIRE_NONNULL(lost)));
  auto done = store.headObject(key).wait(wait);
  KJ_REQUIRE(done->size == 11 && store.getRange(key, 0, done->size, done->etag).wait(wait).bytes == "firstsecond");
  KJ_REQUIRE(!store.abortMultipart(key, a).wait(wait));
  store.beforeComplete = {};  // The first completion consumed the one-shot gate.
  // An unanswered completion that already won cannot be replayed to
  // change the bytes, validator or timestamp. A second ID cannot either.
  ++store.nowUnixMs;
  KJ_REQUIRE(fails(io, store.completeMultipart(key, a, {one, two})));
  auto rival = store.beginMultipart(key).wait(wait);
  auto rivalTag = store.uploadPart(key, rival, 1, "different").wait(wait);
  auto conflict = kj::runCatchingExceptions([&] { store.completeMultipart(key, rival, {rivalTag}).wait(wait); });
  KJ_REQUIRE(isWriteConflict(KJ_REQUIRE_NONNULL(conflict)));
  auto kept = store.headObject(key).wait(wait);
  KJ_REQUIRE(kept.has_value() && kept->etag == done->etag && kept->lastModifiedUnixMs == done->lastModifiedUnixMs);
  KJ_REQUIRE(store.getRange(key, 0, kept->size, kept->etag).wait(wait).bytes == "firstsecond");
  // The client has not discarded anything on its own. Discard only
  // the losing ID after the exact probe, leaving a newer upload alone.
  auto c = store.beginMultipart(key).wait(wait);
  auto loser = store.listMultipartPage(key).wait(wait);
  KJ_REQUIRE(loser.uploads.size() == 1 && loser.uploads[0].key == key &&
      loser.uploads[0].uploadId == rival && loser.nextUploadId == rival);
  KJ_REQUIRE(store.abortMultipart(key, rival).wait(wait));
  auto survivor = store.listMultipartPage(key).wait(wait);
  KJ_REQUIRE(survivor.uploads.size() == 1 && survivor.uploads[0].uploadId == c &&
      survivor.nextKey.empty());
  auto after = store.headObject(key).wait(wait);
  KJ_REQUIRE(after.has_value() && after->etag == kept->etag &&
      after->lastModifiedUnixMs == kept->lastModifiedUnixMs && after->size == kept->size);
  KJ_REQUIRE(store.getRange(key, 0, after->size, after->etag).wait(wait).bytes == "firstsecond");
  store.loseAbortReply.insert(c);
  auto lostAbort = kj::runCatchingExceptions([&] { store.abortMultipart(key, c).wait(wait); });
  KJ_REQUIRE(isWriteOutcomeUnknown(KJ_REQUIRE_NONNULL(lostAbort)));
  KJ_REQUIRE(!store.abortMultipart(key, c).wait(wait));
  KJ_REQUIRE(store.listMultipartPage("do/db/").wait(wait).uploads.empty());
}

void createFailure() {
  auto io = kj::setupAsyncIo();
  auto& network = io.provider->getNetwork();
  auto& timer = io.provider->getTimer();
  FakeStore fake(io);
  auto config = fake.config();
  config.createTimeoutMs = 500;
  fake.decide = [](const Seen& request) {
    return request.method == "PUT" ? FakeStore::Act::HOLD : FakeStore::Act::NOT_FOUND;
  };
  auto failure = [&](ObjectStore& store, bool unknown) -> ObjectCreateFailure {
    try {
      within(io, store.create("do/create-failure", "bytes"));
    } catch (const kj::Exception& error) {
      KJ_REQUIRE(isStorageFailure(error));
      KJ_REQUIRE(isWriteOutcomeUnknown(error) == unknown, error.getDescription());
      return describeObjectCreateFailure(error);
    }
    KJ_FAIL_REQUIRE("the create unexpectedly succeeded");
  };
  ObjectStore slow(config, network, timer);
  const auto timeout = failure(slow, true);
  KJ_REQUIRE(timeout.category == "timed-out" && timeout.status == 0 && !timeout.readBack);
  KJ_REQUIRE(fake.count("PUT") == 2 && fake.count("GET") == 2);

  fake.release();
  config.readTimeoutMs = 500;
  config.max503Retries = 0;
  fake.decide = [](const Seen& request) {
    return request.method == "PUT" ? FakeStore::Act::DROP : FakeStore::Act::HOLD;
  };
  ObjectStore unreadable(config, network, timer);
  KJ_REQUIRE(failure(unreadable, true).readBack, "a lost write plus failed read-back remains unknown");
  fake.release();

  for (const auto status : {FakeStore::Act::BARE_503, FakeStore::Act::BAD_GATEWAY}) {
    fake.decide = [status](const Seen& request) {
      return request.method == "PUT" ? status : FakeStore::Act::NOT_FOUND;
    };
    ObjectStore absent(config, network, timer);
    KJ_REQUIRE(failure(absent, true).status != 0,
        "a 404 after a gateway failure cannot rule out a PUT that finishes later");
  }

  fake.decide = [](const Seen& request) {
    return request.method == "PUT" ? FakeStore::Act::DROP : FakeStore::Act::ANSWER;
  };
  ObjectStore confirmed(config, network, timer);
  const auto resolved = within(io, confirmed.create("do/confirmed", "do/confirmed"));
  KJ_REQUIRE(resolved.created && resolved.readBack, "matching read-back still resolves a lost write reply");

  auto loopback = network.parseAddress("127.0.0.1", 0).wait(io.waitScope)->listen();
  config.endpoint = "http://127.0.0.1:" + std::to_string(loopback->getPort());
  loopback = nullptr;
  ObjectStore unavailable(config, network, timer);
  const auto refused = failure(unavailable, false);
  KJ_REQUIRE(refused.category == "refused" && refused.status == 0 && refused.readBack);
}

// At most idleConnections kept; a read takes one kept for at most idleConnectionMs, an overwrite only one used within
// writeIdleConnectionMs; kept ones are closed as they pass idleConnectionMs.
void limits() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  auto config = fake.config();
  config.idleConnections = 4;
  config.idleConnectionMs = 300;
  config.writeIdleConnectionMs = 100;
  ObjectStore store(config, io.provider->getNetwork(), io.provider->getTimer());
  const auto& c = store.stats().connections;
  {
    fake.decide = [](const Seen&) { return FakeStore::Act::HOLD; };
    std::vector<kj::Promise<ObjectResponse>> many;
    for (int i = 0; i < 8; ++i) many.push_back(store.get("do/many/" + std::to_string(i)));
    while (fake.holding() < 8) pause(io, 1);
    KJ_REQUIRE(c.inUse == 8, c.json().c_str());
    fake.decide = nullptr;
    fake.release();
    for (auto& response : many) within(io, kj::mv(response));
  }
  KJ_REQUIRE(c.created == 8 && c.idle == 4 && c.closedOverCap == 4 && c.inUse == 0, c.json().c_str());
  pause(io, 400);
  KJ_REQUIRE(c.idle == 0 && c.closedIdle == 4, c.json().c_str());
  pause(io, 50);
  KJ_REQUIRE(fake.closedByClient == 8, fake.closedByClient);

  within(io, store.get("do/kept"));
  const auto kept = fake.seen.back().connection;
  pause(io, 150);
  // Past writeIdleConnectionMs: the overwrite opens a new connection; the read takes the newest kept one.
  within(io, store.put("do/written", "x"));
  KJ_REQUIRE(fake.seen.back().connection != kept && c.created == 10, c.json().c_str());
  const auto written = fake.seen.back().connection;
  within(io, store.get("do/read"));
  KJ_REQUIRE(fake.seen.back().connection == written, "a read takes the newest kept connection");
  within(io, store.put("do/written-again", "y"));
  KJ_REQUIRE(fake.seen.back().connection == written, "an overwrite takes one used just now");
}

// The heartbeat's own connections: however many requests the shared ones carry, a heartbeat goes out at once, never on
// a shared connection, and a held heartbeat does not hold up the next.
void heartbeat() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ObjectStore store(fake.config(), io.provider->getNetwork(), io.provider->getTimer());
  const auto& shared = store.stats().connections;
  const auto& own = store.stats().heartbeatConnections;
  auto isHeartbeat = [](const Seen& s) { return s.key().starts_with("members/"); };
  fake.decide = [&](const Seen& s) { return isHeartbeat(s) ? FakeStore::Act::ANSWER : FakeStore::Act::HOLD; };
  std::vector<kj::Promise<ObjectResponse>> recovery;
  for (int i = 0; i < 200; ++i) recovery.push_back(store.get("do/recovery/" + std::to_string(i)));
  while (fake.holding() < 200) pause(io, 1);
  for (int i = 0; i < 3; ++i) within(io, store.put("members/node-a/1", "beat", ObjectStoreLane::HEARTBEAT), 2000);
  KJ_REQUIRE(fake.holding() == 200, "the heartbeats went out while every other request waited");
  fake.decide = nullptr;
  fake.release();
  for (auto& response : recovery) within(io, kj::mv(response));
  // Every later heartbeat, and every later request, stays on its own lane's connections.
  for (int i = 0; i < 20; ++i) {
    within(io, store.put("members/node-a/1", "beat", ObjectStoreLane::HEARTBEAT));
    within(io, store.get("do/after/" + std::to_string(i)));
  }
  const auto heartbeatConnections = fake.connectionsOf(isHeartbeat);
  const auto sharedConnections = fake.connectionsOf([&](const Seen& s) { return !isHeartbeat(s); });
  for (auto id : heartbeatConnections) KJ_REQUIRE(!sharedConnections.count(id), "a heartbeat went on a shared connection", id);
  KJ_REQUIRE(heartbeatConnections.size() == 1 && own.created == 1 && own.reused == 22, own.json().c_str());
  KJ_REQUIRE(shared.idle == 64 && shared.created == 200 && shared.reused == 20, shared.json().c_str());

  // A heartbeat the store holds: the next goes out on another connection of the lane.
  fake.decide = [&](const Seen& s) {
    return isHeartbeat(s) && s.body == "held" ? FakeStore::Act::HOLD : FakeStore::Act::ANSWER;
  };
  auto first = store.put("members/node-a/1", "held", ObjectStoreLane::HEARTBEAT);
  while (fake.holding() < 1) pause(io, 1);
  within(io, store.put("members/node-a/1", "next", ObjectStoreLane::HEARTBEAT), 2000);
  KJ_REQUIRE(fake.holding() == 1 && own.created == 2, own.json().c_str());
  fake.release();
  within(io, kj::mv(first));
  KJ_REQUIRE(own.idle == 2 && own.inUse == 0, own.json().c_str());
  const auto json = store.stats().json();
  KJ_REQUIRE(json.find("\"heartbeatConnections\":{\"inUse\":0,\"idle\":2,\"created\":2,") != std::string::npos, json.c_str());
}

void controlPlaneAddresses() {
  auto io = kj::setupAsyncIo();
  auto run = [&](kj::Promise<uint64_t> p) { return p.wait(io.waitScope); };

  // Key parsing and member listing separation: control-plane keys are single-segment under members/ and do not count
  // as ignored member keys.
  KJ_REQUIRE(controlPlaneRegistrationKey("abc123") == "members/control-plane-abc123");
  KJ_REQUIRE(parseControlPlaneKey("members/control-plane-abc123") == std::optional<std::string>("abc123"));
  KJ_REQUIRE(!parseControlPlaneKey("members/control-plane-"));
  KJ_REQUIRE(!parseControlPlaneKey("members/control-plane-a/b"));
  KJ_REQUIRE(!parseControlPlaneKey("members/control-plane-.."));
  KJ_REQUIRE(!parseControlPlaneKey("members/node-1/0000000001"));
  {
    ObjectListing mixed;
    mixed.dateUnixMs = 1000000;
    mixed.objects.push_back({"members/control-plane-cp1", 1000000, "\"e1\"", 40, 1000000});
    mixed.objects.push_back({"members/node-1/0000000001", 1000000, "\"m1\"", 100, 1000000});
    mixed.objects.push_back({"members/unknown", 1000000, "\"u1\"", 10, 1000000});
    uint64_t ignored = 0;
    auto nodes = readMemberListing(mixed, &ignored);
    KJ_REQUIRE(nodes.size() == 1 && nodes.contains("node-1") && ignored == 1, ignored);
    auto cps = readControlPlaneListing(mixed);
    KJ_REQUIRE(cps.size() == 1 && cps[0].id == "cp1");
  }

  // Record encoding/parsing, IPv6 bracketing, and malformed-body rejection.
  {
    const auto encoded = controlPlaneRecordJson({"apiserver:1", {"10.0.0.5", "2001:db8::1", "[2001:db8::2]"}});
    KJ_REQUIRE(encoded == "{\"instance\":\"apiserver:1\",\"addresses\":[\"10.0.0.5\",\"2001:db8::1\",\"[2001:db8::2]\"]}",
        encoded.c_str());
    auto parsed = parseControlPlaneRecord(encoded);
    KJ_REQUIRE(parsed.has_value() && parsed->instance == "apiserver:1" && parsed->addresses.size() == 3);
    KJ_REQUIRE(parsed->addresses[0] == "10.0.0.5" && parsed->addresses[1] == "[2001:db8::1]" &&
        parsed->addresses[2] == "[2001:db8::2]");
    KJ_REQUIRE(!parseControlPlaneRecord("not-json"));
    KJ_REQUIRE(!parseControlPlaneRecord("{\"instance\":\"\",\"addresses\":[]}"));
    KJ_REQUIRE(!parseControlPlaneRecord("{\"instance\":\"ok\",\"addresses\":[\"bad host\"]}"));
    KJ_REQUIRE(!parseControlPlaneRecord("{\"instance\":\"ok\",\"addresses\":\"10.0.0.1\"}"));
    std::vector<std::string> tooMany(CONTROL_PLANE_MAX_ADDRESSES + 1, "10.0.0.1");
    KJ_REQUIRE(!parseControlPlaneRecord(controlPlaneRecordJson({"ok", tooMany})));
    KJ_REQUIRE(!parseControlPlaneRecord(std::string(16 * 1024 + 1, ' ')));
  }

  // Controlled-clock outage > 10-minute expiry: addresses are never missing from the set during the outage or on the
  // first listings back; expired entries are dropped only after listings succeed continuously for 30 s.
  {
    ControlPlaneDirectory dir;
    std::map<std::string, std::string> bodies = {
      {controlPlaneRegistrationKey("cp-live"), controlPlaneRecordJson({"cp-live:1", {"10.0.0.10"}})},
      {controlPlaneRegistrationKey("cp-dead"), controlPlaneRecordJson({"cp-dead:2", {"10.0.0.11"}})},
    };
    auto fetcher = [&](const std::string& key) -> kj::Promise<ControlPlaneFetchResult> {
      auto found = bodies.find(key);
      if (found == bodies.end()) return ControlPlaneFetchResult{false, true, {}, "404"};
      return ControlPlaneFetchResult{true, false, found->second, {}};
    };
    auto makeListing = [](uint64_t dateMs, std::vector<ListedObject> objs) {
      ObjectListing l;
      l.dateUnixMs = dateMs;
      for (auto& o : objs) { o.pageDateUnixMs = dateMs; l.objects.push_back(std::move(o)); }
      return l;
    };
    auto hasEndpoint = [](const std::vector<std::string>& eps, const std::string& target) {
      return std::find(eps.begin(), eps.end(), target) != eps.end();
    };

    const uint64_t t0 = 1'000'000;
    run(dir.apply(makeListing(t0, {
      {controlPlaneRegistrationKey("cp-live"), t0, "\"e-live\"", 40, 0},
      {controlPlaneRegistrationKey("cp-dead"), t0, "\"e-dead\"", 40, 0},
    }), 0.0, fetcher));
    KJ_REQUIRE(dir.readsCount() == 2 && dir.entries().size() == 2);
    KJ_REQUIRE(hasEndpoint(dir.endpoints(), "10.0.0.10") && hasEndpoint(dir.endpoints(), "10.0.0.11"));

    // Repeated listing with unchanged ETags performs 0 extra GETs.
    run(dir.apply(makeListing(t0 + 35'000, {
      {controlPlaneRegistrationKey("cp-live"), t0 + 30'000, "\"e-live\"", 40, 0},
      {controlPlaneRegistrationKey("cp-dead"), t0 + 30'000, "\"e-dead\"", 40, 0},
    }), 35'000.0, fetcher));
    KJ_REQUIRE(dir.readsCount() == 2 && dir.canDropExpired(35'000.0));

    // Store outage lasting 15 minutes (> 10 min expiry): listing failures keep the set intact and advance age in json().
    dir.noteListingFailure();
    KJ_REQUIRE(dir.entries().size() == 2 && !dir.canDropExpired(935'000.0));
    KJ_REQUIRE(hasEndpoint(dir.endpoints(), "10.0.0.10") && hasEndpoint(dir.endpoints(), "10.0.0.11"));
    const auto outageJson = dir.json(935'000.0);
    KJ_REQUIRE(outageJson.find("\"ageMs\":905000") != std::string::npos, outageJson.c_str());

    // Store returns after 15 minutes (age = 905 s > 600 s expiry): both registrations look expired, but neither is
    // dropped on the first listing back because continuous listing grace (30 s) has just restarted.
    const uint64_t tBack = t0 + 935'000;
    run(dir.apply(makeListing(tBack, {
      {controlPlaneRegistrationKey("cp-live"), t0 + 30'000, "\"e-live\"", 40, 0},
      {controlPlaneRegistrationKey("cp-dead"), t0 + 30'000, "\"e-dead\"", 40, 0},
    }), 935'000.0, fetcher));
    KJ_REQUIRE(dir.readsCount() == 2);
    KJ_REQUIRE(hasEndpoint(dir.endpoints(), "10.0.0.10") && hasEndpoint(dir.endpoints(), "10.0.0.11"));

    // 10 s after recovery: cp-live renews, cp-dead does not. Still within 30 s grace so both stay.
    run(dir.apply(makeListing(tBack + 10'000, {
      {controlPlaneRegistrationKey("cp-live"), tBack + 8'000, "\"e-live\"", 40, 0},
      {controlPlaneRegistrationKey("cp-dead"), t0 + 30'000, "\"e-dead\"", 40, 0},
    }), 945'000.0, fetcher));
    KJ_REQUIRE(hasEndpoint(dir.endpoints(), "10.0.0.10") && hasEndpoint(dir.endpoints(), "10.0.0.11"));

    // 29.9 s after recovery: still within grace.
    run(dir.apply(makeListing(tBack + 29'900, {
      {controlPlaneRegistrationKey("cp-live"), tBack + 28'000, "\"e-live\"", 40, 0},
      {controlPlaneRegistrationKey("cp-dead"), t0 + 30'000, "\"e-dead\"", 40, 0},
    }), 964'900.0, fetcher));
    KJ_REQUIRE(hasEndpoint(dir.endpoints(), "10.0.0.10") && hasEndpoint(dir.endpoints(), "10.0.0.11"));

    // 30 s after recovery: continuous grace elapsed -> cp-live stays (renewed), cp-dead is dropped (still expired).
    run(dir.apply(makeListing(tBack + 30'000, {
      {controlPlaneRegistrationKey("cp-live"), tBack + 28'000, "\"e-live\"", 40, 0},
      {controlPlaneRegistrationKey("cp-dead"), t0 + 30'000, "\"e-dead\"", 40, 0},
    }), 965'000.0, fetcher));
    KJ_REQUIRE(dir.entries().size() == 1);
    KJ_REQUIRE(hasEndpoint(dir.endpoints(), "10.0.0.10") && !hasEndpoint(dir.endpoints(), "10.0.0.11"));

    // Fresh node starting immediately after a >10 min outage also keeps expired entries for its first 30 s.
    ControlPlaneDirectory fresh;
    run(fresh.apply(makeListing(tBack, {
      {controlPlaneRegistrationKey("cp-live"), t0 + 30'000, "\"e-live\"", 40, 0},
      {controlPlaneRegistrationKey("cp-dead"), t0 + 30'000, "\"e-dead\"", 40, 0},
    }), 1'000.0, fetcher));
    KJ_REQUIRE(fresh.entries().size() == 2);
    run(fresh.apply(makeListing(tBack + 30'000, {
      {controlPlaneRegistrationKey("cp-live"), tBack + 28'000, "\"e-live\"", 40, 0},
      {controlPlaneRegistrationKey("cp-dead"), t0 + 30'000, "\"e-dead\"", 40, 0},
    }), 31'000.0, fetcher));
    KJ_REQUIRE(fresh.entries().size() == 1 && hasEndpoint(fresh.endpoints(), "10.0.0.10"));

    // Failed GET on a changed registration keeps the existing entry and retries on the next listing.
    bool failGet = true;
    bodies[controlPlaneRegistrationKey("cp-live")] = controlPlaneRecordJson({"cp-live:1", {"10.0.0.99"}});
    auto flakyFetch = [&](const std::string& key) -> kj::Promise<ControlPlaneFetchResult> {
      if (failGet) return ControlPlaneFetchResult{false, false, {}, "HTTP 503"};
      return fetcher(key);
    };
    KJ_REQUIRE(run(dir.apply(makeListing(tBack + 40'000, {
      {controlPlaneRegistrationKey("cp-live"), tBack + 39'000, "\"e-live-2\"", 40, 0},
    }), 975'000.0, flakyFetch)) == 1);
    KJ_REQUIRE(dir.readFailuresCount() == 1 && dir.entries().size() == 1);
    KJ_REQUIRE(hasEndpoint(dir.endpoints(), "10.0.0.10") && !hasEndpoint(dir.endpoints(), "10.0.0.99"));
    failGet = false;
    KJ_REQUIRE(run(dir.apply(makeListing(tBack + 50'000, {
      {controlPlaneRegistrationKey("cp-live"), tBack + 49'000, "\"e-live-2\"", 40, 0},
    }), 985'000.0, flakyFetch)) == 0);
    KJ_REQUIRE(hasEndpoint(dir.endpoints(), "10.0.0.99") && !hasEndpoint(dir.endpoints(), "10.0.0.10"));
  }

  // 16-entry bound (most recently renewed win) and malformed-body refusal without consuming a slot.
  {
    ControlPlaneDirectory bounded;
    std::map<std::string, std::string> bodies;
    ObjectListing listing;
    listing.dateUnixMs = 5'000'000;
    for (int i = 1; i <= 20; ++i) {
      const auto id = std::string("cp") + (i < 10 ? "0" : "") + std::to_string(i);
      const auto key = controlPlaneRegistrationKey(id);
      bodies[key] = controlPlaneRecordJson({id + ":1", {"10.1.0." + std::to_string(i)}});
      listing.objects.push_back({key, 5'000'000 - uint64_t(21 - i) * 1000, "\"e" + id + "\"", 40, 5'000'000});
    }
    const auto badKey = controlPlaneRegistrationKey("cp99-bad");
    bodies[badKey] = "{malformed";
    listing.objects.push_back({badKey, 5'000'000, "\"ebad\"", 10, 5'000'000});
    run(bounded.apply(listing, 0.0, [&](const std::string& key) -> kj::Promise<ControlPlaneFetchResult> {
      return ControlPlaneFetchResult{true, false, bodies.at(key), {}};
    }));
    KJ_REQUIRE(bounded.refusedCount() == 1, bounded.refusedCount());
    KJ_REQUIRE(bounded.entries().size() == CONTROL_PLANE_MAX_INSTANCES, bounded.entries().size());
    // cp05..cp20 are the 16 most recently renewed valid entries; cp01..cp04 are excluded.
    for (int i = 1; i <= 4; ++i) {
      const auto id = std::string("cp0") + std::to_string(i);
      KJ_REQUIRE(!bounded.entries().contains(id), id.c_str());
    }
    for (int i = 5; i <= 20; ++i) {
      const auto id = std::string("cp") + (i < 10 ? "0" : "") + std::to_string(i);
      KJ_REQUIRE(bounded.entries().contains(id), id.c_str());
    }
    KJ_REQUIRE(!bounded.changes(), "counted notices although some control planes were left out");
  }

  // What the control planes say of their change notices.
  {
    ControlPlaneDirectory planes;
    std::map<std::string, std::pair<std::string, uint64_t>> stored;  // body and age
    bool failing = false;
    unsigned fetched = 0;
    auto counts = [&] {
      ObjectListing listing;
      for (auto& [id, item] : stored)
        listing.objects.push_back({controlPlaneRegistrationKey(id), 9'000'000 - item.second,
            "\"" + std::to_string(std::hash<std::string>{}(item.first)) + "\"", 40, 9'000'000});
      run(planes.apply(listing, 0.0, [&](const std::string& key) -> kj::Promise<ControlPlaneFetchResult> {
        ++fetched;
        if (failing) return ControlPlaneFetchResult{false, false, {}, "HTTP 503"};
        return ControlPlaneFetchResult{true, false, stored.at(parseControlPlaneKey(key).value()).first, {}};
      }));
      return planes.changes();
    };
    auto body = [](std::optional<ChangeCount> count) { return controlPlaneRecordJson({"host:1", {"10.0.0.1"}, count}); };
    using Counts = std::optional<ChangeCounts>;
    KJ_REQUIRE(counts() == Counts(ChangeCounts{}));
    stored["a"] = {body(ChangeCount{7, 2}), 1000};
    stored["b"] = {body(ChangeCount{}), 0};
    KJ_REQUIRE(counts() == Counts(ChangeCounts{{"a", {7, 2}}, {"b", {}}}) && fetched == 2);
    KJ_REQUIRE(counts() == Counts(ChangeCounts{{"a", {7, 2}}, {"b", {}}}) && fetched == 2, "read an unchanged registration");
    // One that no longer renews has ended, whether it counted or not.
    stored["a"].second = CONTROL_PLANE_SILENT_MS;
    KJ_REQUIRE(counts()->size() == 2);
    stored["a"].second = CONTROL_PLANE_SILENT_MS + 1;
    KJ_REQUIRE(counts() == Counts(ChangeCounts{{"b", {}}}), "a control plane that ended still counted");
    stored["old"] = {body(std::nullopt), CONTROL_PLANE_SILENT_MS + 1};
    KJ_REQUIRE(counts() == Counts(ChangeCounts{{"b", {}}}), "one of an earlier version that ended kept the nodes polling");
    stored["old"].second = 0;
    KJ_REQUIRE(!counts(), "left out one that does not count");
    stored.erase("old");
    KJ_REQUIRE(counts().has_value());
    // Unknown for as long as the newest registration cannot be read or understood.
    stored["b"].first = body(ChangeCount{1});
    failing = true;
    KJ_REQUIRE(!counts(), "went by an earlier count");
    failing = false;
    KJ_REQUIRE(counts() == Counts(ChangeCounts{{"b", {1}}}));
    stored["b"].first = "{malformed";
    KJ_REQUIRE(!counts(), "went by an earlier count");
    for (std::string wrong : {R"("changes":7)", R"("changes":"x")", R"("changes":"-1")", R"("changes":"")", R"("changes":"1","abandoned":2)"})
      KJ_REQUIRE(!parseControlPlaneRecord(R"({"instance":"h:1","addresses":[],)" + wrong + "}"), wrong.c_str());
    auto lone = parseControlPlaneRecord(R"({"instance":"h:1","addresses":[],"changes":"18446744073709551615"})");
    KJ_REQUIRE(lone.has_value() && lone->changes == ChangeCount{UINT64_MAX});
  }
}

void deploymentEvidence(kj::WaitScope& wait) {
  const std::string a(16, 'a'), b(16, 'b');
  const state::ChangeKey at{a, 9999999998ull};
  auto make = [&](const std::string& id) {
    catalog::ProgressSummary progress{{{a, at.sequence}, {b, 100}}, {"waiting"}, false, false, 2,
        catalog::LoadedStats{3, std::string(64, 'c')}};
    return "{\"nodeId\":\"" + id + "\",\"instance\":\"boot\",\"epoch\":7,\"version\":{},"
        "\"storage\":{\"appliedTenantsRevision\":null},\"server\":{},\"drain\":{\"draining\":false},"
        "\"processes\":[],\"deployment\":{\"watchConnected\":true,\"progress\":" + progress.json() + "}}";
  };
  const auto original = make("east");
  auto change = [&](const std::string& from, const std::string& to) {
    auto result = original;
    const auto offset = result.find(from);
    KJ_REQUIRE(offset != result.npos);
    return result.replace(offset, from.size(), to);
  };
  const auto heartbeat = memberRecordJson(MemberRecord{"east", "east:80", "active", "boot", 7});
  KJ_REQUIRE(!parseMemberRecord(R"({"nodeId":"east","epoch":"7","instance":"boot"})"));
  KJ_REQUIRE(!parseMemberRecord(R"({"nodeId":"east","epoch":10000000000,"instance":"boot"})"));
  KJ_REQUIRE(!parseMemberRecord(heartbeat.substr(0, heartbeat.size() - 1) + R"(,"instance":"boot"})"));
  auto damaged = heartbeat;
  damaged.replace(damaged.find("boot"), 4, R"(boot\u0000x)");
  KJ_REQUIRE(!parseMemberRecord(damaged));
  KJ_REQUIRE(validateNodeSummaryJson(original, "east", 7));
  auto reject = [&](std::string from, std::string to) {
    KJ_REQUIRE(!validateNodeSummaryJson(change(from, to), "east", 7), from.c_str(), to.c_str());
  };
  reject("\"boot\"", "\"boot\",\"instance\":\"other\"");
  reject("boot", "boot\\u0000x");
  reject("\"draining\":false", "\"draining\":false,\"draining\":true");
  reject("\"draining\":false", "\"draining\":0");
  reject("\"loaded\"", "\"global\"");
  reject("null", "\"400\"");
  reject("pendingCut", "missing");
  reject("writersCut", "missing");
  reject("\"pendingCut\":false", "\"pendingCut\":\"false\"");
  reject("\"pendingCut\":false", "\"pendingCut\":false,\"pendingCut\":true");
  reject("\"waiting\"", "\"waiting\",\"waiting\"");
  reject("waiting", "bad-id-");
  reject("waiting", "waiting\\u0000x");
  reject("\"tenants\":2", "\"tenants\":0");
  reject("\"workers\":3", "\"workers\":-1");
  reject("digest", "other");
  reject(std::string(64, 'c'), "xyz");
  reject(a, "123");
  reject(a, b);
  reject("9999999998", "\"9999999998\"");
  reject("9999999998", "10000000000");
  reject("\"epoch\":7", "\"epoch\":\"7\"");
  reject("9999999998", "09999999998");
  reject("9999999998", "18446744073709551616");
  reject("through", "missing");
  reject("pending\"", "missing\"");

  MemberStateDirectory directory(1, 500);
  ObjectListing listing;
  listing.objects = {{memberHeartbeatKey("east", 7), 9900, "h", 100, 10000},
                     {memberSummaryKey("east", 7), 9900, "s", 400, 10400}};
  auto summary = change("\"coverage\":", "\"private\":\"hidden\",\"coverage\":");
  bool unavailable = false;
  uint64_t reads = 0;
  auto fetch = [&](std::string key) -> kj::Promise<ObjectFetchResult> {
    if (key == memberHeartbeatKey("east", 7)) return ObjectFetchResult{true, false,
        memberRecordJson(MemberRecord{"east", "east:80", "active", "boot", 7}), {}};
    if (key == memberSummaryKey("east", 7)) {
      ++reads;
      if (unavailable) return ObjectFetchResult{false, false, {}, "unavailable"};
      return ObjectFetchResult{true, false, summary, {}};
    }
    return ObjectFetchResult{false, true, {}, "gone"};
  };
  auto result = [&](std::string id, double now, bool admin = false) {
    return directory.deploymentStatus(at, id, now, admin);
  };
  const std::string empty = R"({"confirmed":0,"unconfirmed":0,"complete":false})";
  const std::string yes = R"({"confirmed":1,"unconfirmed":0,"complete":true})";
  const std::string no = R"({"confirmed":0,"unconfirmed":1,"complete":false})";
  KJ_REQUIRE(result("cold", 20) == empty);
  directory.apply({}, 30, 10000, fetch).wait(wait);
  KJ_REQUIRE(result("cold", 30) == empty);
  auto first = directory.apply(listing, 100, 10000, fetch).wait(wait);
  KJ_REQUIRE(first.size() == 1 && first.front().reachable && reads == 1);
  auto tenant = renderNodeSummaryJson(first.front(), false, true);
  auto admin = renderNodeSummaryJson(first.front(), true, false);
  KJ_REQUIRE(!tenant.contains("waiting") && !tenant.contains("progress") && !tenant.contains(a));
  KJ_REQUIRE(admin.contains("\"pending\":[\"waiting\"]") && admin.contains("\"9999999998\"") &&
      admin.contains("\"appliedTenantsRevision\":null") && !admin.contains("hidden"));
  KJ_REQUIRE(result("cold", 1100) == yes && result("waiting", 100) == no &&
      result("cold", 1101) == no && result("cold", 99) == no);
  KJ_REQUIRE(directory.deploymentStatus({a, at.sequence + 1}, "cold", 100, false) == no &&
      directory.deploymentStatus({b, 100}, "cold", 100, false) == yes &&
      directory.deploymentStatus({std::string(16, 'c'), 1}, "cold", 100, false) == no);
  auto apply = [&] { return directory.apply(listing, 1200, 11000, fetch).wait(wait); };
  listing.objects[1].pageDateUnixMs = 11401;
  apply();
  KJ_REQUIRE(reads == 1 && result("cold", 1200) == no);
  listing.objects[1].pageDateUnixMs = 0;
  apply();
  KJ_REQUIRE(result("cold", 1200) == no);
  listing.objects[1].pageDateUnixMs = 10400;
  listing.objects[0].pageDateUnixMs = 0;
  apply();
  KJ_REQUIRE(result("cold", 1200) == no);
  listing.objects[0].pageDateUnixMs = 11400;
  apply();
  KJ_REQUIRE(result("cold", 1200) == yes && result("cold", 1201) == no);
  listing.objects[0].pageDateUnixMs = 10000;
  for (auto& object: listing.objects) {
    object.lastModifiedUnixMs = 10999;
    apply();
    KJ_REQUIRE(result("cold", 1200) == yes);
    object.lastModifiedUnixMs = 11000;
    apply();
    KJ_REQUIRE(result("cold", 1200) == no);
    object.lastModifiedUnixMs = 9900;
  }
  listing.objects.push_back({memberDrainKey("east", 7), 9900, "d", 100, 10000});
  apply();
  KJ_REQUIRE(result("cold", 1200) == no);
  listing.objects.pop_back();
  for (auto invalid: {change("boot", "other"), change("\"draining\":false", "\"draining\":true"),
                      change("\"pendingCut\":false", "\"pendingCut\":true")}) {
    listing.objects[1].etag += "x";
    summary = invalid;
    apply();
    KJ_REQUIRE(result("cold", 1200) == no);
  }
  summary = change("\"writersCut\":false", "\"writersCut\":true");
  listing.objects[1].etag += "x";
  apply();
  KJ_REQUIRE(result("cold", 1200) == yes);
  unavailable = true;
  listing.objects[1].etag += "x";
  auto cached = apply();
  KJ_REQUIRE(cached.front().summaryJson.has_value() && result("cold", 1200) == no);
  unavailable = false;
  apply();
  KJ_REQUIRE(result("cold", 1200) == yes);
  // An older GET can finish after a newer membership scan failed.
  listing.objects[1].etag += "x";
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto delay = [&](std::string key) -> kj::Promise<ObjectFetchResult> {
    co_await gate.promise;
    co_return co_await fetch(std::move(key));
  };
  auto previous = directory.apply(listing, 1200, 11000, delay);
  KJ_REQUIRE(!previous.poll(wait));
  directory.noteListingFailure(1200, 11000, "outage");
  gate.fulfiller->fulfill();
  previous.wait(wait);
  KJ_REQUIRE(result("cold", 1200) == no);
  listing.objects.push_back({memberHeartbeatKey("west", 7), 9900, "h", 100, 10000});
  auto visible = apply();
  KJ_REQUIRE(visible.size() == 1);
  KJ_REQUIRE(result("cold", 1200) == R"({"confirmed":1,"unconfirmed":1,"complete":false})");
  KJ_REQUIRE(result("cold", 1200, true) == R"({"confirmed":1,"unconfirmed":1,"complete":false,"confirmedNodes":["east"],"unconfirmedNodes":["west"]})");
  directory.apply(listing, 1200, 11000, fetch, [](auto id) { return id == "east"; }).wait(wait);
  KJ_REQUIRE(result("cold", 1200) == no);
  listing.objects.pop_back();
  apply();
  KJ_REQUIRE(result("cold", 1200) == yes);
}

void nodeSummary() {
  auto io = kj::setupAsyncIo();
  deploymentEvidence(io.waitScope);

  // Key parsing and listing separation: .summary is parsed on its epoch and never bumps ignoredKeys.
  {
    ObjectListing listing;
    listing.dateUnixMs = 1'700'000'010'000;
    listing.objects = {
      {memberHeartbeatKey("node-1", 1), 1'700'000'008'000, "\"hb1\"", 120, 1'700'000'010'000},
      {memberSummaryKey("node-1", 1), 1'700'000'006'000, "\"sum1\"", 420, 1'700'000'010'000},
      {memberSuspectsKey("node-1", 1), 1'700'000'005'000, "\"sus1\"", 200, 1'700'000'010'000},
      {controlPlaneRegistrationKey("cp-1"), 1'700'000'009'000, "\"cp1\"", 60, 1'700'000'010'000},
    };
    uint64_t ignored = 0;
    auto nodes = readMemberListing(listing, &ignored);
    KJ_REQUIRE(ignored == 0, ignored);
    KJ_REQUIRE(nodes.size() == 1 && nodes.contains("node-1"));
    const auto& ep = nodes.at("node-1").epochs.at(1);
    KJ_REQUIRE(ep.heartbeat && ep.summary && ep.suspects);
    KJ_REQUIRE(ep.summaryUnixMs == 1'700'000'006'000 && ep.summaryEtag == "\"sum1\"");
    KJ_REQUIRE(ep.suspectsEtag == "\"sus1\"");
  }

  auto makeSummary = [](const std::string& nodeId, uint64_t epoch, uint64_t rev, uint64_t rss) {
    return "{\"nodeId\":\"" + nodeId + "\",\"epoch\":" + std::to_string(epoch) + ",\"instance\":\"inst-" + nodeId +
        "\",\"version\":{\"server\":\"0.6.4\",\"source\":\"test\",\"workerdCommit\":\"0123456789abcdef0123456789abcdef01234567\","
        "\"workerdUpstream\":null,\"patchSeriesSha256\":null}"
        ",\"storage\":{\"appliedTenantsRevision\":\"" + std::to_string(rev) + "\"}"
        ",\"server\":{\"binarySha256\":\"abc\",\"pid\":100,\"startedAtUnixMs\":1700000000000}"
        ",\"drain\":{\"draining\":false,\"phase\":\"none\"}"
        ",\"deployment\":{\"revision\":\"" + std::to_string(rev) + "\",\"generation\":1,\"workerCount\":2,"
        "\"validWorkerCount\":2,\"invalidWorkerCount\":0,\"routeCount\":2,\"effectiveRouteCount\":2,\"watchConnected\":true}"
        ",\"processes\":[{\"processId\":\"p0\",\"processClass\":\"ordinary\",\"generation\":1,\"pid\":101,\"state\":\"ready\","
        "\"residentBytes\":" + std::to_string(rss) + ",\"inFlight\":0,\"restartCount\":0,\"rotationCount\":0,"
        "\"spawnedAtUnixMs\":1700000000100,\"binarySha256\":\"def\"}]"
        ",\"configuration\":{\"count\":1,\"quarantineProcesses\":1,\"cpuLimitMs\":30000,\"memoryLimitMiB\":256}"
        ",\"sandbox\":{\"mode\":\"off\",\"active\":false,\"reason\":\"disabled\"},\"rotation\":{}}";
  };

  // Validation rejects wrong nodeId, wrong epoch, missing fields, and oversized payloads,
  // and accepts the largest permitted process configuration (256 ordinary + 256 quarantine + 64 durable = 576)
  // while fitting inside NODE_SUMMARY_MAX_BYTES.
  {
    std::string err;
    KJ_REQUIRE(validateNodeSummaryJson(makeSummary("node-1", 1, 5, 1024), "node-1", 1, &err));
    KJ_REQUIRE(!validateNodeSummaryJson(makeSummary("node-2", 1, 5, 1024), "node-1", 1, &err));
    KJ_REQUIRE(!validateNodeSummaryJson(makeSummary("node-1", 2, 5, 1024), "node-1", 1, &err));
    KJ_REQUIRE(!validateNodeSummaryJson("{malformed", "node-1", 1, &err));
    KJ_REQUIRE(!validateNodeSummaryJson(std::string(NODE_SUMMARY_MAX_BYTES + 1, ' '), "node-1", 1, &err));

    auto buildLargeSummary = [](size_t ordinary, size_t quarantine, size_t durable) {
      const std::string sha(64, 'a');
      std::string out = "{\"nodeId\":\"node-1\",\"epoch\":1,\"instance\":\"inst-node-1\","
          "\"version\":{\"server\":\"0.6.4\",\"source\":\"test\",\"workerdCommit\":\"0123456789abcdef0123456789abcdef01234567\","
          "\"workerdUpstream\":null,\"patchSeriesSha256\":null}"
          ",\"storage\":{\"appliedTenantsRevision\":\"999999\"}"
          ",\"server\":{\"binarySha256\":\"" + sha + "\",\"pid\":4194304,\"startedAtUnixMs\":1700000000000}"
          ",\"drain\":{\"draining\":false,\"phase\":\"none\"}"
          ",\"deployment\":{\"revision\":\"999999\",\"generation\":1234,\"workerCount\":1000,"
          "\"validWorkerCount\":1000,\"invalidWorkerCount\":0,\"routeCount\":1000,\"effectiveRouteCount\":1000,\"watchConnected\":true}"
          ",\"processes\":[";
      size_t idx = 0;
      auto append = [&](const std::string& id, const char* cls) {
        if (idx++) out += ',';
        out += "{\"processId\":\"" + id + "\",\"processClass\":\"" + cls +
            "\",\"generation\":12345,\"pid\":4194304,\"state\":\"ready\",\"residentBytes\":1073741824,"
            "\"inFlight\":10000,\"restartCount\":999,\"rotationCount\":999,\"spawnedAtUnixMs\":1700000000100,"
            "\"binarySha256\":\"" + sha + "\"}";
      };
      for (size_t i = 0; i < ordinary; ++i) append("p" + std::to_string(i), "ordinary");
      for (size_t i = 0; i < quarantine; ++i) append("q" + std::to_string(i), "quarantine");
      for (size_t i = 0; i < durable; ++i) append("d" + std::to_string(i), "durable");
      out += "],\"configuration\":{\"count\":256,\"quarantineProcesses\":256,\"cpuLimitMs\":30000,\"memoryLimitMiB\":512}"
          ",\"sandbox\":{\"mode\":\"required\",\"active\":true,\"reason\":\"seccomp+landlock\"}"
          ",\"rotation\":{\"maxAgeMs\":3600000,\"maxRequests\":100000,\"residentBytes\":1073741824,\"pending\":[],\"completed\":[]}}";
      return out;
    };
    const auto maxSummary = buildLargeSummary(256, 256, 64);
    KJ_REQUIRE(maxSummary.size() <= NODE_SUMMARY_MAX_BYTES, maxSummary.size(), NODE_SUMMARY_MAX_BYTES);
    KJ_REQUIRE(validateNodeSummaryJson(maxSummary, "node-1", 1, &err), err.c_str());
    const auto overMaxSummary = buildLargeSummary(256, 256, 65);
    KJ_REQUIRE(!validateNodeSummaryJson(overMaxSummary, "node-1", 1, &err));
  }

  // Suspects parser validates sourceNodeId and preserves fields rendered by /v1/nodes.
  {
    const std::string body = "{\"acme\":{\"workerId\":\"acme/bad\",\"sourceNodeId\":\"node-1\",\"processId\":\"p0\","
        "\"generation\":1,\"invocationId\":\"inv-1\",\"count\":2,\"recognizedAtUnixMs\":1700000000000,"
        "\"expiresAtUnixMs\":1700000060000,\"durationMs\":60000}}";
    auto parsed = parseMemberSuspects(body, "node-1");
    KJ_REQUIRE(parsed.has_value() && parsed->size() == 1);
    KJ_REQUIRE((*parsed)[0].tenant == "acme" && (*parsed)[0].workerId == "acme/bad");
    const auto rendered = (*parsed)[0].json();
    KJ_REQUIRE(rendered.find("\"synced\":true") != std::string::npos);
    KJ_REQUIRE(rendered.find("\"state\":\"suspected\"") != std::string::npos);
    auto wrongSource = parseMemberSuspects(body, "node-2");
    KJ_REQUIRE(wrongSource.has_value() && wrongSource->empty());
  }

  // MemberStateDirectory controlled-clock test:
  //   - ETag caching (0 extra GETs when unchanged)
  //   - Un-upgraded member without .summary -> reachable: false, summaryAgeMs: null, problem names missing summary
  //   - Failed summary GET on changed ETag -> reachable: false while retaining last known fields + age
  //   - Store outage: reachable stays true within TTL + grace while ages grow, then flips to false past TTL + grace
  //     with problem naming since when the store could not be read and last known fields + summaryAgeMs retained
  //   - Recovery: reachable flips back to true
  MemberStateDirectory dir(/*ttlSeconds=*/15, /*graceMs=*/10000);  // liveness limit = 25,000 ms
  std::map<std::string, std::string> store;
  MemberRecord hb1{"node-1", "10.0.0.1:8934", "active", "inst-node-1", 1, 1'700'000'000'000, 1'700'000'008'000, 1, 0};
  MemberRecord hb2{"node-2", "10.0.0.2:8934", "active", "inst-node-2", 1, 1'700'000'000'000, 1'700'000'008'000, 1, 0};
  store[memberHeartbeatKey("node-1", 1)] = memberRecordJson(hb1);
  store[memberHeartbeatKey("node-2", 1)] = memberRecordJson(hb2);
  store[memberSummaryKey("node-1", 1)] = makeSummary("node-1", 1, 7, 4'000'000);
  store[memberSuspectsKey("node-1", 1)] =
      "{\"acme\":{\"workerId\":\"acme/bad\",\"sourceNodeId\":\"node-1\",\"processId\":\"p0\","
      "\"generation\":1,\"invocationId\":\"inv-1\",\"count\":1,\"recognizedAtUnixMs\":1700000000000,"
      "\"expiresAtUnixMs\":1700000120000,\"durationMs\":120000}}";

  std::map<std::string, uint32_t> getCounts;
  bool failSummaryGet = false;
  auto fetch = [&](std::string key) -> kj::Promise<ObjectFetchResult> {
    ++getCounts[key];
    if (failSummaryGet && key == memberSummaryKey("node-1", 1)) {
      return ObjectFetchResult{false, false, {}, "HTTP 503"};
    }
    auto found = store.find(key);
    if (found == store.end()) return ObjectFetchResult{false, true, {}, "HTTP 404"};
    return ObjectFetchResult{true, false, found->second, {}};
  };

  const uint64_t t0 = 1'700'000'010'000;  // 2023-11-14T22:13:30Z
  auto makeListing = [&](uint64_t nowStore, uint64_t hb1Mod, uint64_t sum1Mod, std::string sum1Etag) {
    ObjectListing listing;
    listing.dateUnixMs = nowStore;
    listing.objects = {
      {memberHeartbeatKey("node-1", 1), hb1Mod, "\"hb1\"", 100, nowStore},
      {memberSummaryKey("node-1", 1), sum1Mod, std::move(sum1Etag), 400, nowStore},
      {memberSuspectsKey("node-1", 1), t0 - 5000, "\"sus1\"", 200, nowStore},
      {memberHeartbeatKey("node-2", 1), hb1Mod, "\"hb2\"", 100, nowStore},  // no .summary (un-upgraded node)
    };
    return listing;
  };

  // Listing 1 at mono=10,000 ms: node-1 healthy, node-2 missing summary.
  auto eval1 = dir.apply(makeListing(t0, t0 - 2000, t0 - 4000, "\"s1\""), 10'000.0, t0, fetch).wait(io.waitScope);
  KJ_REQUIRE(eval1.size() == 2);
  KJ_REQUIRE(eval1[0].member.id == "node-1" && eval1[0].reachable);
  KJ_REQUIRE(eval1[0].heartbeatAgeMs == 2000 && eval1[0].summaryAgeMs == 4000);
  KJ_REQUIRE(eval1[0].suspects.has_value() && eval1[0].suspects->size() == 1);
  KJ_REQUIRE(eval1[1].member.id == "node-2" && !eval1[1].reachable);
  KJ_REQUIRE(!eval1[1].summaryAgeMs.has_value() && !eval1[1].summaryJson.has_value());
  KJ_REQUIRE(eval1[1].problem.find("missing") != std::string::npos, eval1[1].problem.c_str());

  // Render admin /v1/nodes and tenant /v1/status views for node-1 and node-2.
  {
    const auto adminDetail = renderNodeSummaryJson(eval1[0], true, false, t0);
    KJ_REQUIRE(adminDetail.find("\"reachable\":true") != std::string::npos);
    KJ_REQUIRE(adminDetail.find("\"summaryAgeMs\":4000") != std::string::npos);
    KJ_REQUIRE(adminDetail.find("\"usage\":null") != std::string::npos);
    KJ_REQUIRE(adminDetail.find("\"tenants\":null") != std::string::npos);
    KJ_REQUIRE(adminDetail.find("\"appliedTenantsRevision\":\"7\"") != std::string::npos);
    KJ_REQUIRE(adminDetail.find("\"acme/bad\"") != std::string::npos);
    const auto tenantView = renderNodeSummaryJson(eval1[0], false, true, t0);
    KJ_REQUIRE(tenantView.find("\"summaryAgeMs\":4000") != std::string::npos);
    KJ_REQUIRE(tenantView.find("\"version\":{\"server\":\"0.6.4\"}") != std::string::npos);
    KJ_REQUIRE(tenantView.find("\"address\"") == std::string::npos);
    const auto missingDetail = renderNodeSummaryJson(eval1[1], true, false, t0);
    KJ_REQUIRE(missingDetail.find("\"reachable\":false") != std::string::npos);
    KJ_REQUIRE(missingDetail.find("\"summaryAgeMs\":null") != std::string::npos);
    KJ_REQUIRE(missingDetail.find("missing") != std::string::npos);
  }

  // Listing 2 with unchanged ETag: 0 extra GETs for heartbeat, .summary, or .suspects.
  const auto sumGetsBefore = getCounts[memberSummaryKey("node-1", 1)];
  const auto susGetsBefore = getCounts[memberSuspectsKey("node-1", 1)];
  const auto hbGetsBefore = getCounts[memberHeartbeatKey("node-1", 1)];
  auto eval2 = dir.apply(makeListing(t0 + 5000, t0 + 3000, t0 - 4000, "\"s1\""), 15'000.0, t0 + 5000, fetch).wait(io.waitScope);
  KJ_REQUIRE(getCounts[memberSummaryKey("node-1", 1)] == sumGetsBefore);
  KJ_REQUIRE(getCounts[memberSuspectsKey("node-1", 1)] == susGetsBefore);
  KJ_REQUIRE(getCounts[memberHeartbeatKey("node-1", 1)] == hbGetsBefore);
  KJ_REQUIRE(eval2[0].reachable && eval2[0].heartbeatAgeMs == 2000 && eval2[0].summaryAgeMs == 9000);

  // Store outage starting at mono=20,000 ms (5 s after listing 2):
  // heartbeatAgeNow = 2,000 + 5,000 = 7,000 <= 25,000 -> reachable stays TRUE, ages grow!
  const uint64_t outageStartUnix = t0 + 10'000;  // 2023-11-14T22:13:40Z
  auto outageEarly = dir.noteListingFailure(20'000.0, outageStartUnix, "HTTP 503");
  KJ_REQUIRE(outageEarly.has_value() && outageEarly->size() == 2);
  KJ_REQUIRE((*outageEarly)[0].reachable);
  KJ_REQUIRE((*outageEarly)[0].heartbeatAgeMs == 7000);
  KJ_REQUIRE((*outageEarly)[0].summaryAgeMs == 14000);

  // Store still unavailable at mono=40,000 ms (25 s after listing 2 -> heartbeatAgeNow = 27,000 > 25,000):
  // reachable flips to FALSE, problem names since when the store could not be read, last known fields + age stay!
  auto outageLate = dir.noteListingFailure(40'000.0, t0 + 30'000, "HTTP 503");
  KJ_REQUIRE(outageLate.has_value() && outageLate->size() == 2);
  KJ_REQUIRE(!(*outageLate)[0].reachable);
  KJ_REQUIRE((*outageLate)[0].heartbeatAgeMs == 27000);
  KJ_REQUIRE((*outageLate)[0].summaryAgeMs == 34000);
  KJ_REQUIRE((*outageLate)[0].summaryJson.has_value());
  KJ_REQUIRE((*outageLate)[0].problem.find("2023-11-14T22:13:40Z") != std::string::npos,
      (*outageLate)[0].problem.c_str());
  {
    const auto rendered = renderNodeSummaryJson((*outageLate)[0], true, false, t0 + 30'000);
    KJ_REQUIRE(rendered.find("\"reachable\":false") != std::string::npos);
    KJ_REQUIRE(rendered.find("\"summaryAgeMs\":34000") != std::string::npos);
    KJ_REQUIRE(rendered.find("\"lastHeartbeatAgeMs\":27000") != std::string::npos);
    KJ_REQUIRE(rendered.find("2023-11-14T22:13:40Z") != std::string::npos);
    KJ_REQUIRE(rendered.find("\"appliedTenantsRevision\":\"7\"") != std::string::npos);
    KJ_REQUIRE(rendered.find("\"processes\":[") != std::string::npos);
    KJ_REQUIRE(rendered.find("\"usage\":null") != std::string::npos);
    const auto tenantRendered = renderNodeSummaryJson((*outageLate)[0], false, true, t0 + 30'000);
    KJ_REQUIRE(tenantRendered.find("\"reachable\":false") != std::string::npos);
    KJ_REQUIRE(tenantRendered.find("\"summaryAgeMs\":34000") != std::string::npos);
    KJ_REQUIRE(tenantRendered.find("\"appliedTenantsRevision\":\"7\"") != std::string::npos);
  }

  // Listing recovers, ETag changed, but GET fails -> reachable: false with read error, prior fields + advancing age kept.
  failSummaryGet = true;
  auto failedGet = dir.apply(makeListing(t0 + 40'000, t0 + 39'000, t0 + 39'000, "\"s2\""), 50'000.0, t0 + 40'000, fetch)
      .wait(io.waitScope);
  KJ_REQUIRE(!failedGet[0].reachable);
  KJ_REQUIRE(failedGet[0].summaryJson.has_value());
  KJ_REQUIRE(failedGet[0].summaryAgeMs == 44000);  // prior summary age keeps advancing
  KJ_REQUIRE(failedGet[0].problem.find("could not be read") != std::string::npos, failedGet[0].problem.c_str());

  // Next listing with GET working -> new revision 9 loaded, reachable flips back to true!
  failSummaryGet = false;
  store[memberSummaryKey("node-1", 1)] = makeSummary("node-1", 1, 9, 5'000'000);
  auto recovered = dir.apply(makeListing(t0 + 45'000, t0 + 44'000, t0 + 44'000, "\"s2\""), 55'000.0, t0 + 45'000, fetch)
      .wait(io.waitScope);
  KJ_REQUIRE(recovered[0].reachable && recovered[0].summaryAgeMs == 1000 && recovered[0].problem.empty());
  const auto recoveredJson = renderNodeSummaryJson(recovered[0], false, false, t0 + 45'000);
  KJ_REQUIRE(recoveredJson.find("\"appliedTenantsRevision\":\"9\"") != std::string::npos);

  // Item 1: Heartbeat GET failure or invalid heartbeat keeps the listed member with reachable: false and problem;
  // only a 404 skips a member. Three non-404 members (one failing GET, one invalid) + one 404 -> three answered.
  {
    MemberStateDirectory hbDir(/*ttlSeconds=*/15, /*graceMs=*/10000);
    ObjectListing listing;
    listing.dateUnixMs = t0;
    listing.objects = {
      {memberHeartbeatKey("node-1", 1), t0 - 1000, "\"hb1\"", 100, t0},
      {memberSummaryKey("node-1", 1), t0 - 1000, "\"s1\"", 400, t0},
      {memberHeartbeatKey("node-2", 1), t0 - 1000, "\"hb2\"", 100, t0},
      {memberHeartbeatKey("node-3", 1), t0 - 1000, "\"hb3\"", 100, t0},
      {memberHeartbeatKey("node-4", 1), t0 - 1000, "\"hb4\"", 100, t0},
    };
    auto hbFetch = [&](std::string key) -> kj::Promise<ObjectFetchResult> {
      if (key == memberHeartbeatKey("node-1", 1)) return ObjectFetchResult{true, false, memberRecordJson(hb1), {}};
      if (key == memberSummaryKey("node-1", 1)) return ObjectFetchResult{true, false, makeSummary("node-1", 1, 3, 1000), {}};
      if (key == memberHeartbeatKey("node-2", 1)) return ObjectFetchResult{false, false, {}, "HTTP 503"};
      if (key == memberHeartbeatKey("node-3", 1)) return ObjectFetchResult{true, false, "{not-valid-heartbeat", {}};
      if (key == memberHeartbeatKey("node-4", 1)) return ObjectFetchResult{false, true, {}, "HTTP 404"};
      return ObjectFetchResult{false, true, {}, "HTTP 404"};
    };
    auto out = hbDir.apply(listing, 1000.0, t0, hbFetch).wait(io.waitScope);
    KJ_REQUIRE(out.size() == 3, out.size());
    KJ_REQUIRE(out[0].member.id == "node-1" && out[0].reachable);
    KJ_REQUIRE(out[1].member.id == "node-2" && !out[1].reachable);
    KJ_REQUIRE(out[1].problem.find("could not be read") != std::string::npos, out[1].problem.c_str());
    KJ_REQUIRE(out[2].member.id == "node-3" && !out[2].reachable);
    KJ_REQUIRE(out[2].problem.find("invalid") != std::string::npos, out[2].problem.c_str());
    const auto rendered2 = renderNodeSummaryJson(out[1], false, false, t0);
    KJ_REQUIRE(rendered2.find("\"nodeId\":\"node-2\"") != std::string::npos);
    KJ_REQUIRE(rendered2.find("\"reachable\":false") != std::string::npos);
    KJ_REQUIRE(rendered2.find("HTTP 503") != std::string::npos);
  }

  // Item 6: A listed .suspects object that cannot be read or parsed with nothing cached answers null (not []).
  {
    MemberStateDirectory susDir(/*ttlSeconds=*/15, /*graceMs=*/10000);
    ObjectListing listing;
    listing.dateUnixMs = t0;
    listing.objects = {
      {memberHeartbeatKey("node-1", 1), t0 - 1000, "\"hb1\"", 100, t0},
      {memberSummaryKey("node-1", 1), t0 - 1000, "\"s1\"", 400, t0},
      {memberSuspectsKey("node-1", 1), t0 - 1000, "\"sus-bad\"", 100, t0},
    };
    ObjectFetchResult susResp{false, false, {}, "HTTP 503"};
    auto susFetch = [&](std::string key) -> kj::Promise<ObjectFetchResult> {
      if (key == memberHeartbeatKey("node-1", 1)) return ObjectFetchResult{true, false, memberRecordJson(hb1), {}};
      if (key == memberSummaryKey("node-1", 1)) return ObjectFetchResult{true, false, makeSummary("node-1", 1, 3, 1000), {}};
      if (key == memberSuspectsKey("node-1", 1)) return susResp;
      return ObjectFetchResult{false, true, {}, "HTTP 404"};
    };
    auto outErr = susDir.apply(listing, 1000.0, t0, susFetch).wait(io.waitScope);
    KJ_REQUIRE(outErr.size() == 1 && !outErr[0].suspects.has_value());
    KJ_REQUIRE(renderNodeSummaryJson(outErr[0], true, false, t0).find("\"suspects\":null") != std::string::npos);

    susResp = ObjectFetchResult{true, false, "{not-valid-json", {}};
    auto outBad = susDir.apply(listing, 2000.0, t0 + 1000, susFetch).wait(io.waitScope);
    KJ_REQUIRE(outBad.size() == 1 && !outBad[0].suspects.has_value());
    KJ_REQUIRE(renderNodeSummaryJson(outBad[0], true, false, t0 + 1000).find("\"suspects\":null") != std::string::npos);

    // Once a valid suspects object is cached, a later unreadable ETag keeps the cached entry.
    susResp = ObjectFetchResult{true, false, store[memberSuspectsKey("node-1", 1)], {}};
    auto outOk = susDir.apply(listing, 3000.0, t0 + 2000, susFetch).wait(io.waitScope);
    KJ_REQUIRE(outOk[0].suspects.has_value() && outOk[0].suspects->size() == 1);
    listing.objects[2].etag = "\"sus-bad-2\"";
    susResp = ObjectFetchResult{false, false, {}, "HTTP 503"};
    auto outFallback = susDir.apply(listing, 4000.0, t0 + 3000, susFetch).wait(io.waitScope);
    KJ_REQUIRE(outFallback[0].suspects.has_value() && outFallback[0].suspects->size() == 1);
  }

  // Item 2: Overlapping apply() calls finishing in reverse order (and with cache erasure in between)
  // neither throw nor let the older listing overwrite newer caches or lastMembers.
  {
    MemberStateDirectory concDir(/*ttlSeconds=*/15, /*graceMs=*/10000);
    MemberRecord hb3{"node-3", "10.0.0.3:8934", "active", "inst-node-3", 1, 1'700'000'000'000, 1'700'000'008'000, 1, 0};
    auto makeConcListing = [&](bool includeNode1, std::string sum2Etag, bool includeNode3 = false, std::string sum3Etag = "\"s3\"") {
      ObjectListing listing;
      listing.dateUnixMs = t0;
      if (includeNode1) {
        listing.objects.push_back({memberHeartbeatKey("node-1", 1), t0 - 1000, "\"hb1\"", 100, t0});
        listing.objects.push_back({memberSummaryKey("node-1", 1), t0 - 1000, "\"s1\"", 400, t0});
        listing.objects.push_back({memberSuspectsKey("node-1", 1), t0 - 1000, "\"sus1\"", 200, t0});
      }
      listing.objects.push_back({memberHeartbeatKey("node-2", 1), t0 - 1000, "\"hb2\"", 100, t0});
      listing.objects.push_back({memberSummaryKey("node-2", 1), t0 - 1000, std::move(sum2Etag), 400, t0});
      if (includeNode3) {
        listing.objects.push_back({memberHeartbeatKey("node-3", 1), t0 - 1000, "\"hb3\"", 100, t0});
        listing.objects.push_back({memberSummaryKey("node-3", 1), t0 - 1000, std::move(sum3Etag), 400, t0});
      }
      return listing;
    };

    // Seed both node-1 (with summary + suspects) and node-2.
    auto seedFetch = [&](std::string key) -> kj::Promise<ObjectFetchResult> {
      if (key == memberHeartbeatKey("node-1", 1)) return ObjectFetchResult{true, false, memberRecordJson(hb1), {}};
      if (key == memberSummaryKey("node-1", 1)) return ObjectFetchResult{true, false, makeSummary("node-1", 1, 1, 1000), {}};
      if (key == memberSuspectsKey("node-1", 1)) return ObjectFetchResult{true, false, store[memberSuspectsKey("node-1", 1)], {}};
      if (key == memberHeartbeatKey("node-2", 1)) return ObjectFetchResult{true, false, memberRecordJson(hb2), {}};
      if (key == memberSummaryKey("node-2", 1)) return ObjectFetchResult{true, false, makeSummary("node-2", 1, 10, 1000), {}};
      return ObjectFetchResult{false, true, {}, "HTTP 404"};
    };
    auto seeded = concDir.apply(makeConcListing(true, "\"s2-v10\""), 1000.0, t0, seedFetch).wait(io.waitScope);
    KJ_REQUIRE(seeded.size() == 2);

    // Reverse order: older apply1 keeps node-1 as a cache hit and suspends fetching node-2's summary;
    // newer apply2 removes node-1 (erasing its cache entries) and finishes first with node-2 rev 20.
    auto holdOlder = kj::newPromiseAndFulfiller<ObjectFetchResult>();
    auto fetchOlder = [&](std::string key) -> kj::Promise<ObjectFetchResult> {
      if (key == memberSummaryKey("node-2", 1)) return kj::mv(holdOlder.promise);
      KJ_FAIL_REQUIRE("older apply should hit cache for node-1 and node-2 heartbeat", key.c_str());
    };
    auto fetchNewer = [&](std::string key) -> kj::Promise<ObjectFetchResult> {
      if (key == memberSummaryKey("node-2", 1)) return ObjectFetchResult{true, false, makeSummary("node-2", 1, 20, 2000), {}};
      return ObjectFetchResult{false, true, {}, "HTTP 404"};
    };
    auto olderPromise = concDir.apply(makeConcListing(true, "\"s2-v15\""), 2000.0, t0 + 1000, fetchOlder);
    auto newerOut = concDir.apply(makeConcListing(false, "\"s2-v20\""), 3000.0, t0 + 2000, fetchNewer).wait(io.waitScope);
    KJ_REQUIRE(newerOut.size() == 1 && newerOut[0].member.id == "node-2");
    KJ_REQUIRE(newerOut[0].summaryJson->find("\"appliedTenantsRevision\":\"20\"") != std::string::npos);

    // Now finish older apply1 after apply2 already committed and erased node-1 from caches!
    holdOlder.fulfiller->fulfill(ObjectFetchResult{true, false, makeSummary("node-2", 1, 15, 1500), {}});
    auto olderOut = olderPromise.wait(io.waitScope);
    KJ_REQUIRE(olderOut.size() == 1 && olderOut[0].member.id == "node-2");
    auto current = concDir.evaluate(3500.0, t0 + 2500);
    KJ_REQUIRE(current.size() == 1 && current[0].member.id == "node-2");
    KJ_REQUIRE(current[0].summaryJson->find("\"appliedTenantsRevision\":\"20\"") != std::string::npos);

    // Forward order with cache erasure in between: applyA erases node-2 while applyB already snapshotted node-2's
    // cached summary, then applyB commits after applyA without throwing and restores node-2 cleanly.
    auto holdA = kj::newPromiseAndFulfiller<ObjectFetchResult>();
    auto holdB = kj::newPromiseAndFulfiller<ObjectFetchResult>();
    auto fetchA = [&](std::string key) -> kj::Promise<ObjectFetchResult> {
      if (key == memberHeartbeatKey("node-3", 1)) return ObjectFetchResult{true, false, memberRecordJson(hb3), {}};
      if (key == memberSummaryKey("node-3", 1)) return kj::mv(holdA.promise);
      return ObjectFetchResult{false, true, {}, "HTTP 404"};
    };
    auto fetchB = [&](std::string key) -> kj::Promise<ObjectFetchResult> {
      if (key == memberHeartbeatKey("node-3", 1)) return ObjectFetchResult{true, false, memberRecordJson(hb3), {}};
      if (key == memberSummaryKey("node-3", 1)) return kj::mv(holdB.promise);
      KJ_FAIL_REQUIRE("newer applyB should hit snapshotted cache for node-2", key.c_str());
    };
    ObjectListing onlyNode3;
    onlyNode3.dateUnixMs = t0;
    onlyNode3.objects = {
      {memberHeartbeatKey("node-3", 1), t0 - 1000, "\"hb3\"", 100, t0},
      {memberSummaryKey("node-3", 1), t0 - 1000, "\"s3-a\"", 400, t0},
    };
    auto promA = concDir.apply(onlyNode3, 4000.0, t0 + 3000, fetchA);
    auto promB = concDir.apply(makeConcListing(false, "\"s2-v20\"", true, "\"s3-b\""), 5000.0, t0 + 4000, fetchB);
    holdA.fulfiller->fulfill(ObjectFetchResult{true, false, makeSummary("node-3", 1, 30, 1000), {}});
    auto outA = promA.wait(io.waitScope);
    KJ_REQUIRE(outA.size() == 1 && outA[0].member.id == "node-3");  // node-2 was erased from caches here
    holdB.fulfiller->fulfill(ObjectFetchResult{true, false, makeSummary("node-3", 1, 31, 1000), {}});
    auto outB = promB.wait(io.waitScope);
    KJ_REQUIRE(outB.size() == 2 && outB[0].member.id == "node-2" && outB[1].member.id == "node-3");
    KJ_REQUIRE(outB[0].reachable && outB[0].summaryJson->find("\"appliedTenantsRevision\":\"20\"") != std::string::npos);
  }
}

void summaryPublisher() {
  auto io = kj::setupAsyncIo();
  double monoNow = 1000.0;
  uint64_t unixNow = 1'700'000'000'000;
  bool live = true;
  std::string epoch = "1";
  uint64_t appliedRev = 1;
  uint64_t rssBytes = 1000;
  bool draining = false;
  std::string procState = "starting";

  std::string storedBody;
  std::vector<std::string> writeLog;
  uint32_t inFlightCount = 0, maxConcurrent = 0;
  bool failNextWrite = false;
  bool holdNextWrite = false;
  kj::Own<kj::PromiseFulfiller<void>> releaseWrite;

  auto fingerprint = [&]() {
    return std::to_string(appliedRev) + "|" + (draining ? "1" : "0") + "|" + procState;
  };
  NodeSummaryPublisherConfig cfg;
  cfg.refreshIntervalMs = 30'000;
  cfg.checkIntervalMs = 50;
  cfg.retryBaseMs = 250;
  cfg.retryMaxMs = 2000;
  cfg.unknownOutcomeRewriteMs = 1500;

  NodeSummaryPublisher publisher(io.provider->getTimer(), {
      [&]() { return monoNow; },
      [&]() { return unixNow; },
      [&]() { return live; },
      [&]() { return epoch; },
      fingerprint,
      [&]() -> kj::Promise<BuiltNodeSummary> {
        const auto fp = fingerprint();
        const auto body = "{\"rev\":" + std::to_string(appliedRev) + ",\"rss\":" + std::to_string(rssBytes) +
            ",\"state\":\"" + procState + "\",\"epoch\":" + epoch + "}";
        return BuiltNodeSummary{fp, body};
      },
      [&](std::string body) -> kj::Promise<void> {
        ++inFlightCount;
        maxConcurrent = std::max(maxConcurrent, inFlightCount);
        KJ_DEFER(--inFlightCount);
        if (holdNextWrite) {
          holdNextWrite = false;
          auto paf = kj::newPromiseAndFulfiller<void>();
          releaseWrite = kj::mv(paf.fulfiller);
          co_await kj::mv(paf.promise);
        }
        if (failNextWrite) {
          failNextWrite = false;
          KJ_FAIL_REQUIRE("simulated unknown write outcome (timeout)");
        }
        storedBody = body;
        writeLog.push_back(std::move(body));
      },
  }, cfg);

  // 1. Very first write of epoch 1 fails with unknown outcome -> must retry and schedule confirmation rewrite.
  failNextWrite = true;
  KJ_REQUIRE(!publisher.pollOnce().wait(io.waitScope));
  KJ_REQUIRE(publisher.writesCount() == 0 && publisher.writeFailuresCount() == 1);
  KJ_REQUIRE(publisher.hasUnknownOutcomePending());
  // Within retry backoff (250 ms) with unchanged fingerprint -> no spin write.
  monoNow += 100.0;
  KJ_REQUIRE(!publisher.pollOnce().wait(io.waitScope));
  // Past retry backoff -> succeeds!
  monoNow += 200.0;
  KJ_REQUIRE(publisher.pollOnce().wait(io.waitScope));
  KJ_REQUIRE(publisher.writesCount() == 1 && publisher.hasUnknownOutcomePending());
  // Simulate the first timed-out write arriving late and overwriting storedBody with stale data.
  storedBody = "{\"rev\":0,\"stale\":true}";
  monoNow += 1000.0;  // before 1500 ms confirmation delay
  KJ_REQUIRE(!publisher.pollOnce().wait(io.waitScope));
  monoNow += 600.0;  // past 1500 ms confirmation delay -> automatic confirmation rewrite puts fresh body back!
  KJ_REQUIRE(publisher.pollOnce().wait(io.waitScope));
  KJ_REQUIRE(publisher.writesCount() == 2 && publisher.unknownOutcomeConfirmationsCount() == 1);
  KJ_REQUIRE(!publisher.hasUnknownOutcomePending());
  KJ_REQUIRE(storedBody.find("\"rev\":1") != std::string::npos);

  // 2. Idle cluster: moving residentBytes alone does NOT trigger writes for < 30 s.
  rssBytes = 2000;
  for (int i = 0; i < 5; ++i) {
    monoNow += 5000.0;  // +25 s total
    KJ_REQUIRE(!publisher.pollOnce().wait(io.waitScope));
  }
  KJ_REQUIRE(publisher.writesCount() == 2);
  // At 30 s -> periodic refresh writes once with the updated rssBytes.
  monoNow += 5000.0;
  KJ_REQUIRE(publisher.pollOnce().wait(io.waitScope));
  KJ_REQUIRE(publisher.writesCount() == 3);
  KJ_REQUIRE(storedBody.find("\"rss\":2000") != std::string::npos);
  // Nothing moved: nothing is written, for however long. The next change is seen within 30 s again.
  for (int i = 0; i < 100; ++i) {
    monoNow += 10'000.0;
    KJ_REQUIRE(!publisher.pollOnce().wait(io.waitScope));
  }
  KJ_REQUIRE(publisher.writesCount() == 3 && publisher.writeFailuresCount() == 1);
  rssBytes = 3000;
  for (int i = 0; i < 3 && publisher.writesCount() == 3; ++i) {
    monoNow += 10'000.0;
    publisher.pollOnce().wait(io.waitScope);
  }
  KJ_REQUIRE(publisher.writesCount() == 4 && storedBody.find("\"rss\":3000") != std::string::npos);

  // 3. Structural change (applied revision) writes immediately, and rapid changes during an in-flight write
  //    coalesce into one subsequent write with strictly one write in flight at a time.
  monoNow += 100.0;
  appliedRev = 5;
  holdNextWrite = true;
  auto loop = publisher.run();
  // Pump event loop until the held write is in flight.
  auto& timer = io.provider->getTimer();
  while (!releaseWrite) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(inFlightCount == 1);
  // While rev 5 write is in flight, rev 6, rev 7, and process state "ready" all arrive and call notify().
  appliedRev = 6;
  publisher.notify();
  appliedRev = 7;
  procState = "ready";
  publisher.notify();
  timer.afterDelay(20 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(maxConcurrent == 1, maxConcurrent);  // never two writes in flight!
  // Release held rev 5 write -> coalesced single follow-up write sends rev 7 + "ready" (never writes rev 6!).
  releaseWrite->fulfill();
  releaseWrite = nullptr;
  while (publisher.writesCount() < 6) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(maxConcurrent == 1, maxConcurrent);
  KJ_REQUIRE(publisher.writesCount() == 6, publisher.writesCount());
  KJ_REQUIRE(storedBody.find("\"rev\":7") != std::string::npos && storedBody.find("\"state\":\"ready\"") != std::string::npos);
  for (const auto& entry : writeLog) KJ_REQUIRE(entry.find("\"rev\":6") == std::string::npos, entry.c_str());

  // 4. Unknown outcome on rev 8 followed by rev 9 arriving immediately -> rev 9 bypasses backoff, succeeds,
  //    and triggers confirmation rewrite after 1500 ms so a late rev 8 cannot leave rev 8 stuck for 30 s.
  monoNow += 100.0;
  failNextWrite = true;
  appliedRev = 8;
  publisher.notify();
  while (publisher.writeFailuresCount() < 2) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(publisher.hasUnknownOutcomePending());
  // New revision 9 arrives right away (within backoff): writes immediately without waiting for backoff!
  appliedRev = 9;
  publisher.notify();
  while (publisher.writesCount() < 7) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(storedBody.find("\"rev\":9") != std::string::npos);
  KJ_REQUIRE(publisher.hasUnknownOutcomePending());
  // Late arrival of timed-out rev 8 overwrites store -> first confirmation write fails, must retry after backoff
  // (NOT wait 30 s) and then confirm rev 9 cleanly!
  storedBody = "{\"rev\":8}";
  failNextWrite = true;
  monoNow += 1600.0;
  publisher.notify();
  while (publisher.writeFailuresCount() < 3) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(publisher.hasUnknownOutcomePending());
  monoNow += 300.0;  // past 250 ms retry backoff (far below 30 s refresh)
  publisher.notify();
  while (publisher.writesCount() < 8) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(storedBody.find("\"rev\":9") != std::string::npos);
  KJ_REQUIRE(publisher.hasUnknownOutcomePending());
  monoNow += 1600.0;  // confirmation rewrite after the recovered write
  publisher.notify();
  while (publisher.writesCount() < 9) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(!publisher.hasUnknownOutcomePending());
  KJ_REQUIRE(publisher.unknownOutcomeConfirmationsCount() == 2);
  KJ_REQUIRE(storedBody.find("\"rev\":9") != std::string::npos);

  // 5. Epoch change writes immediately to the new epoch; non-live suppresses writes.
  live = false;
  appliedRev = 10;
  publisher.notify();
  timer.afterDelay(80 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(publisher.writesCount() == 9);
  live = true;
  epoch = "2";
  publisher.notify();
  while (publisher.writesCount() < 10) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
  KJ_REQUIRE(publisher.lastWrittenEpoch() == "2");
  KJ_REQUIRE(storedBody.find("\"epoch\":2") != std::string::npos && storedBody.find("\"rev\":10") != std::string::npos);

  // 6. Item 3: A persistent failure in buildSummary() uses the same exponential backoff as writeSummary()
  //    rather than spinning in run(), and does not flag an unknown PUT outcome.
  {
    double buildMono = 1000.0;
    uint32_t buildAttempts = 0;
    uint32_t writeAttempts = 0;
    bool failBuild = true;
    NodeSummaryPublisherConfig bcfg;
    bcfg.refreshIntervalMs = 30'000;
    bcfg.checkIntervalMs = 15;
    bcfg.retryBaseMs = 100;
    bcfg.retryMaxMs = 400;
    bcfg.unknownOutcomeRewriteMs = 1500;
    NodeSummaryPublisher buildPub(timer, {
        [&]() { return buildMono; },
        [&]() { return unixNow; },
        []() { return true; },
        []() { return std::string("1"); },
        []() { return std::string("fp-1"); },
        [&]() -> kj::Promise<BuiltNodeSummary> {
          return kj::evalLater([&]() -> BuiltNodeSummary {
            ++buildAttempts;
            if (failBuild) KJ_FAIL_REQUIRE("simulated buildSummary failure");
            return BuiltNodeSummary{"fp-1", "{\"ok\":true}"};
          });
        },
        [&](std::string) -> kj::Promise<void> {
          ++writeAttempts;
          return kj::READY_NOW;
        },
    }, bcfg);

    auto buildLoop = buildPub.run();
    while (buildAttempts < 1) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
    // Let run() tick multiple check intervals while within the first 100 ms backoff: must stay at 1 attempt.
    timer.afterDelay(60 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(buildAttempts == 1, buildAttempts);
    KJ_REQUIRE(buildPub.writeFailuresCount() == 1);
    KJ_REQUIRE(!buildPub.hasUnknownOutcomePending());

    // Advance past 100 ms first backoff -> second attempt runs, then backs off for 200 ms.
    buildMono += 105.0;
    buildPub.notify();
    while (buildAttempts < 2) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
    buildMono += 150.0;  // still below 200 ms second backoff
    buildPub.notify();
    timer.afterDelay(45 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(buildAttempts == 2, buildAttempts);

    // Advance past 200 ms second backoff -> third attempt runs, then backs off for 400 ms.
    buildMono += 60.0;
    buildPub.notify();
    while (buildAttempts < 3) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(buildPub.writeFailuresCount() == 3 && writeAttempts == 0);
    KJ_REQUIRE(!buildPub.hasUnknownOutcomePending());

    // Recover after the 400 ms backoff -> build succeeds and writes once.
    failBuild = false;
    buildMono += 405.0;
    buildPub.notify();
    while (writeAttempts < 1) timer.afterDelay(5 * kj::MILLISECONDS).wait(io.waitScope);
    KJ_REQUIRE(buildAttempts == 4 && writeAttempts == 1 && buildPub.writesCount() == 1);
  }
}

}  // namespace
}  // namespace coworkerd

int main(int argc, char** argv) {
  using namespace coworkerd;
  try {
    KJ_REQUIRE(argc == 2, "select an object store test case");
    const std::string_view label = argv[1];
    if (label == "reuse") reuse();
    else if (label == "broken") broken();
    else if (label == "retry-rules") retryRules();
    else if (label == "backoff") backoff();
    else if (label == "backoff-safety") backoffSafety();
    else if (label == "backoff-deadline") backoffDeadline();
    else if (label == "slow-upload") slowUpload();
    else if (label == "legacy-budgets") legacyBudgets();
    else if (label == "delete-replacement") deleteReplacement();
    else if (label == "timeout") timeoutDiscard();
    else if (label == "create-failure") {
      createFailure();
      individualOperations();
      transferAnswers();
      listingProgress();
      transferPages();
      transferOrders();
      listingAnswers();
      memberListingOrder();
      listingBucket();
      missingBucket();
      errorAnswers();
      transferTimeout();
      transferDouble();
    }
    else if (label == "limits") limits();
    else if (label == "heartbeat") heartbeat();
    else if (label == "store-time") storeTime();
    else if (label == "extra-answer") extraAnswer();
    else if (label == "control-plane-addresses") controlPlaneAddresses();
    else if (label == "node-summary") nodeSummary();
    else if (label == "summary-publisher") summaryPublisher();
    else KJ_FAIL_REQUIRE("unknown object store test case", argv[1]);
  } catch (const kj::Exception& error) {
    std::cerr << error.getDescription().cStr() << '\n';
    return 1;
  }
  std::cout << "object-store " << argv[1] << " passed\n";
  return 0;
}
