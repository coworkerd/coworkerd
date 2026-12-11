// The object store client's kept-alive connections against a store of the test's own: a loopback HTTP/1.1 server that
// numbers its connections and answers, drops, holds, delays or closes each request as the case says.
#include "object-state.h"
#include "object-store.h"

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
  std::string method, target, body;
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

  std::function<Act(const Seen&)> decide;
  std::vector<Seen> seen;
  uint32_t connections = 0, closedByClient = 0;
  size_t holding() const { return held.size(); }
  uint32_t lateMs = 300, bodyReadDelayMs = 0;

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
      bool close = false) {
    std::string text = "HTTP/1.1 " + std::to_string(status) + " Test\r\nContent-Length: " +
        std::to_string(body.size()) + (close ? "\r\nConnection: close" : "") + "\r\n\r\n";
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
        if (bodyReadDelayMs > 0 && buffer.size() >= nextPause) {
          nextPause += throttleChunk;
          co_await timer.afterDelay(bodyReadDelayMs * kj::MILLISECONDS);
        }
      }
      request.body = buffer.substr(0, length);
      buffer.erase(0, length);
      request.conditional = lower.find("\r\nif-none-match: *") != std::string::npos;
      request.time = timer.now();
      seen.push_back(request);
      const auto act = decide ? decide(request) : Act::ANSWER;
      switch (act) {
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

// Exercise each public operation against the same sequence, with the last 503 using a different S3 error code.
void backoff() {
  using Act = FakeStore::Act;
  for (const auto& method : {"get", "list", "put", "create"}) {
    for (uint32_t failures : {1, 3, 4}) {
      auto io = kj::setupAsyncIo();
      FakeStore fake(io);
      auto config = fake.config();
      config.retryInitialBackoffMs = 20;
      config.retryMaxBackoffMs = 60;
      ObjectStore store(config, io.provider->getNetwork(), io.provider->getTimer());
      const std::string_view operation(method);
      const std::string bytes = "test writer";
      const std::string key = operation == "put" ? "modules/" + objectSha256(bytes) : "do/retry";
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
        } else if (operation == "put") {
          KJ_REQUIRE(within(io, store.put(key, bytes)).status == 200);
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
  for (const auto& key : {"members/a/heartbeat", "cluster/tenants/current", "alarm-wake/by-owner/a/marker"}) {
    fake.decide = [](const Seen&) { return Act::UNAVAILABLE; };
    const auto before = fake.seen.size();
    KJ_REQUIRE(fails(io, store.put(key, "mutable")));
    KJ_REQUIRE(fake.seen.size() == before + 1, key);
  }
  const auto wrongHash = "modules/" + objectSha256("different bytes");
  const auto writes = fake.count("PUT");
  KJ_REQUIRE(fails(io, store.put(wrongHash, "mutable")));
  KJ_REQUIRE(fake.count("PUT") == writes + 1);
  KJ_REQUIRE(within(io, store.request(kj::HttpMethod::POST, "do/actions")).status == 503 && fake.count("POST") == 1);
  KJ_REQUIRE(within(io, store.request(kj::HttpMethod::PUT, "")).status == 503 && fake.count("PUT") == writes + 2);
  KJ_REQUIRE(store.stats().retries == 0);

  const std::string content = "code bytes";
  const auto contentKey = "modules/" + objectSha256(content);
  for (auto act : {Act::BARE_503, Act::OTHER_503, Act::BAD_GATEWAY}) {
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

// Model a slow link by scaling the client's clock. The store reads a real 16 MiB upload in steady steps.
class ScaledTimer final: public kj::Timer {
public:
  explicit ScaledTimer(kj::Timer& clock): clock(clock), start(clock.now()) {}
  kj::TimePoint now() const override { return start + SCALE * (clock.now() - start); }
  kj::Promise<void> atTime(kj::TimePoint time) override { return clock.atTime(start + (time - start) / SCALE); }
  kj::Promise<void> afterDelay(kj::Duration delay) override { return clock.afterDelay(delay / SCALE); }

private:
  static constexpr int SCALE = 20;
  kj::Timer& clock;
  kj::TimePoint start;
};

void slowUpload() {
  auto io = kj::setupAsyncIo();
  FakeStore fake(io);
  ScaledTimer scaled(io.provider->getTimer());
  ObjectStore store(fake.config(), io.provider->getNetwork(), scaled);
  fake.bodyReadDelayMs = 42;
  const auto start = scaled.now();
  KJ_REQUIRE(within(io, store.create("do/slow-upload", std::string(16 * 1024 * 1024, 'x'))).created);
  const auto elapsed = (scaled.now() - start) / kj::MILLISECONDS;
  KJ_REQUIRE(elapsed > 32000 && fake.count("PUT") == 1 && store.stats().readTimeouts == 0, elapsed);
  std::cout << "slow create passed after " << elapsed << " ms on the scaled client clock\n";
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
  const std::string key = "alarm-wake/by-owner/node-a/00000000000000000001/" + std::string(64, 'a') +
      "/0/00000000000000000001/" + std::string(32, 'b');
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
  KJ_REQUIRE(!parseControlPlaneKey("members/node-1/00000000000000000001"));
  {
    ObjectListing mixed;
    mixed.dateUnixMs = 1000000;
    mixed.objects.push_back({"members/control-plane-cp1", 1000000, "\"e1\"", 40, 1000000});
    mixed.objects.push_back({"members/node-1/00000000000000000001", 1000000, "\"m1\"", 100, 1000000});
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
    else if (label == "create-failure") createFailure();
    else if (label == "limits") limits();
    else if (label == "heartbeat") heartbeat();
    else if (label == "extra-answer") extraAnswer();
    else if (label == "control-plane-addresses") controlPlaneAddresses();
    else KJ_FAIL_REQUIRE("unknown object store test case", argv[1]);
  } catch (const kj::Exception& error) {
    std::cerr << error.getDescription().cStr() << '\n';
    return 1;
  }
  std::cout << "object-store " << argv[1] << " passed\n";
  return 0;
}
