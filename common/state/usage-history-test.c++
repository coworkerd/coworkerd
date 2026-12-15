#include "usage-history.h"
#include "usage-retention.h"

#include <kj/debug.h>
#include <kj/encoding.h>

#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

const HourlyUsageKey old{"online", "2026-01-01T05"};
const std::string next = "2026-01-01T06";

// A real ObjectStore reading a disposable HTTP fixture. The last row of
// "retired" has already been deleted. Only its retention marker remains.
struct Store final: kj::HttpService {
  kj::HttpHeaderTable headers;
  unsigned lists = 0, gets = 0;
  uint status = 200;
  std::string bytes;

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    std::string target(url.cStr()), body;
    auto path = target.substr(0, target.find('?'));
    uint code = 200;
    KJ_REQUIRE(method == kj::HttpMethod::GET);
    if (path == "/coworkerd") {
      ++lists;
      auto at = target.find("prefix=");
      KJ_REQUIRE(at != std::string::npos);
      auto encoded = target.substr(at + 7, target.find('&', at) - (at + 7));
      std::string prefix = kj::decodeUriComponent(kj::arrayPtr(encoded.data(), encoded.size())).cStr();
      body = "<ListBucketResult>";
      if (prefix == nodesPrefix()) {
        KJ_REQUIRE(target.find("delimiter=%2F") != std::string::npos);
        bool more = target.find("continuation-token=second") == std::string::npos;
        body += "<CommonPrefixes><Prefix>" + nodePrefix(more ? "online" : "retired") + "</Prefix></CommonPrefixes>";
        if (more) body += "<NextContinuationToken>second</NextContinuationToken>";
        body += more ? "<IsTruncated>true</IsTruncated>" : "<IsTruncated>false</IsTruncated>";
      } else {
        KJ_REQUIRE(prefix == usageRetentionPrefix("retired"));
        body += "<Contents><Key>" + key(UsageRetentionKey{"retired", next}) +
            "</Key><LastModified>2026-01-02T00:00:00Z</LastModified></Contents><IsTruncated>false</IsTruncated>";
      }
      body += "</ListBucketResult>";
    } else {
      ++gets;
      KJ_REQUIRE(path == "/coworkerd/" + key(old));
      code = status;
      body = bytes;
    }
    auto out = response.send(code, "fixture", kj::HttpHeaders(headers), body.size());
    co_await out->write(kj::arrayPtr(body.data(), body.size()).asBytes());
  }
};

void transport(kj::AsyncIoContext& io) {
  auto& wait = io.waitScope;
  auto& network = io.provider->getNetwork();
  auto& timer = io.provider->getTimer();
  auto listener = network.parseAddress("127.0.0.1", 0).wait(wait)->listen();
  Store store;
  kj::HttpServer server(timer, store.headers, store);
  auto serving = server.listenHttp(*listener).eagerlyEvaluate(nullptr);
  ObjectStoreConfig config;
  config.endpoint = "http://127.0.0.1:" + std::to_string(listener->getPort());
  config.accessKey = config.secretKey = config.bucket;
  ObjectStore objects(config, network, timer);
  auto nodes = usageNodes(objects).wait(wait);
  check(nodes && *nodes == std::vector<std::string>{"online", "retired"} && store.lists == 2,
      "missed the marker-only node");
  UsageRetention retention(objects);
  check(retention.read(nodes->back()).wait(wait) == next && store.lists == 3, "lost retired node's bound");

  NodeUsageHour hour{old.nodeId, old.hour, 7, {{"x", {5}}, {"y", {4}}}};
  store.bytes = nodeUsageHourJson(hour);
  auto exact = readLegacyHour(objects, old).wait(wait);
  check(exact && exact->tenants.at("x").requests == 5 && exact->tenants.at("y").requests == 4,
      "lost a tenant in the exact hour");
  store.bytes = nodeUsageHourJson({"other", old.hour, 7, hour.tenants});
  check(!readLegacyHour(objects, old).wait(wait), "accepted a different node");
  store.bytes = nodeUsageHourJson({old.nodeId, next, 7, hour.tenants});
  check(!readLegacyHour(objects, old).wait(wait), "accepted a different hour");
  store.bytes = "{";
  check(!readLegacyHour(objects, old).wait(wait), "accepted a broken hour");
  store.status = 404;
  store.bytes = "<Error><Code>NoSuchKey</Code></Error>";
  check(!readLegacyHour(objects, old).wait(wait), "missing key became an empty hour");
  store.status = 403;
  store.bytes = nodeUsageHourJson(hour);
  check(!readLegacyHour(objects, old).wait(wait) && store.gets == 6, "trusted a failed GET or reused a prior read");
}

struct Pages {
  std::vector<ObjectListingPage> pages;
  std::vector<std::string> requests;
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token,
      std::string delimiter) {
    check(prefix == nodesPrefix() && limit == 1000 && delimiter == "/", "wrong node discovery request");
    requests.push_back(token);
    if (requests.size() > pages.size()) failStorage("incomplete node listing");
    co_return pages[requests.size() - 1];
  }
  kj::Promise<ObjectResponse> get(std::string) {
    failStorage("read failed");
  }
};

void discovery(kj::WaitScope& wait) {
  Pages source;
  check(!readLegacyHour(source, old).wait(wait), "failed GET became an hour");
  source.pages = {{{}, {nodePrefix("a")}, "A"}, {{}, {}, "B"}, {{}, {nodePrefix("b")}, "A"}};
  const std::vector<std::string> expected{"", "A", "B"};
  check(!usageNodes(source).wait(wait) && source.requests == expected, "followed a repeated node cursor");
  source.requests.clear();
  source.pages.pop_back();
  check(!usageNodes(source).wait(wait) && source.requests == expected, "returned a partial node list");
  source.requests.clear();
  source.pages.push_back({{}, {nodePrefix("a"), nodePrefix("b")}});
  auto result = usageNodes(source).wait(wait);
  check(result && *result == std::vector<std::string>{"a", "b"} && source.requests == expected,
      "failed to resume across an empty page or counted a node twice");
  source.requests.clear();
  source.pages = {{{}, {usageRetentionPrefix("a")}}};
  check(!usageNodes(source).wait(wait), "accepted nested common prefix");
  source.requests.clear();
  source.pages = {{{{key(UsageRetentionKey{"retired", next})}}, {}}};
  check(!usageNodes(source).wait(wait), "ignored an ungrouped marker");
  source.requests.clear();
  source.pages = {{{{nodesPrefix() + "unknown"}}, {}}};
  result = usageNodes(source).wait(wait);
  check(result && result->empty(), "no node directories should give an empty list");
}

void capacity(kj::WaitScope& wait) {
  Pages source;
  for (unsigned i = 0; i < 65536; ++i) {
    if (i % 1000 == 0) {
      if (i) source.pages.back().nextToken = std::to_string(i);
      source.pages.emplace_back();
    }
    source.pages.back().commonPrefixes.push_back(nodePrefix(std::to_string(100000 + i)));
  }
  source.pages.back().commonPrefixes.push_back(nodePrefix("165535"));
  auto full = usageNodes(source).wait(wait);
  check(full && full->size() == 65536 && source.requests.size() == 66, "rejected the last permitted node");
  source.pages.back().commonPrefixes.push_back(nodePrefix("165536"));
  source.requests.clear();
  check(!usageNodes(source).wait(wait) && source.requests.size() == 66, "truncated node discovery");
}
}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  transport(io);
  discovery(io.waitScope);
  capacity(io.waitScope);
}
