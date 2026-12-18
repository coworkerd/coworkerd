#include "bucket-accounting.h"

#include <kj/debug.h>
#include <kj/encoding.h>

#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::catalog;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

const HourlyUsageKey old{"online", "2026-01-01T05"};
const std::string next = "2026-01-01T06";

template <typename Objects>
struct Source final: BucketAccounting<Objects> {
  using BucketAccounting<Objects>::BucketAccounting;
  UsagePage rows;
  kj::Promise<std::optional<UsagePage>> page(UsageQuery, std::string after) override {
    check(after.empty(), "unexpected row continuation");
    co_return rows;
  }
  bool confirmsLegacy(const UsageId&, const UsageCounts&) const override { return true; }
  kj::Promise<bool> replace(HourlyRow) override { failStorage("unexpected replace"); }
  std::string sealedBefore(const std::string&) const override { return {}; }
  kj::Promise<std::optional<std::string>> sealBefore(std::string, std::string) override {
    failStorage("unexpected seal");
  }
};

// A real ObjectStore reading a disposable HTTP fixture. The last row of
// "retired" has already been deleted. Only its retention marker remains.
struct Store final: kj::HttpService {
  kj::HttpHeaderTable headers;
  unsigned lists = 0, gets = 0;
  bool expired = false;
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
      } else if (prefix == usageRetentionPrefix("online") && !expired) {
        body += "<IsTruncated>false</IsTruncated>";
      } else {
        KJ_REQUIRE(prefix == usageRetentionPrefix("retired") || prefix == usageRetentionPrefix("online"));
        body += "<Contents><Key>" + prefix + next +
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
  Source<ObjectStore> source(objects);
  NodeUsageHour hour{old.nodeId, old.hour, 7, {{"x", {5}}, {"y", {4}}}};
  auto tied = hour;
  tied.tenants.at("x").requests = 6;
  source.rows.legacy = {tied, hour};
  source.rows.rows = {{{old.nodeId, next, "x"}, 1, {8}}};
  auto read = [&] { return historicalUsage(source, {"x", old.hour, next}).wait(wait); };
  store.bytes = nodeUsageHourJson(hour);
  auto history = read();
  check(history && history->size() == 2 && store.lists == 4 && store.gets == 1 &&
      history->front().counts && history->front().counts->requests == 5 && !history->front().complete &&
      history->back().counts && history->back().counts->requests == 8 && history->back().complete,
      "missed the marker-only node, resolved tie or cutoff hour");
  store.bytes = nodeUsageHourJson({"other", old.hour, 7, hour.tenants});
  check(!read(), "accepted a different node");
  store.bytes = nodeUsageHourJson({old.nodeId, next, 7, hour.tenants});
  check(!read(), "accepted a different hour");
  store.bytes = "{";
  check(!read(), "accepted a broken hour");
  store.status = 404;
  store.bytes = "<Error><Code>NoSuchBucket</Code></Error>";
  check(!read(), "missing bucket became an unproven hour");
  store.bytes.clear();
  check(!read(), "ambiguous 404 became an unproven hour");
  store.status = 403;
  store.bytes = "<Error><Code>NoSuchKey</Code></Error>";
  check(!read() && store.gets == 7 && store.lists == 4, "kept reading or reused a prior read after failure");
  store.status = 404;
  history = read();
  check(history && history->size() == 2 && !history->front().counts && !history->front().complete &&
      history->back().counts && history->back().counts->requests == 8, "a confirmed miss lost the proven hour");
  store.expired = true;
  history = read();
  check(history && history->size() == 1 && history->front().hour == next && history->front().complete,
      "returned an expired hour");
}

struct Pages {
  std::vector<ObjectListingPage> pages;
  std::vector<std::string> requests, bounds;
  bool failBound = false;
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token,
      std::string delimiter = {}) {
    if (delimiter.empty()) {
      bounds.push_back(prefix);
      if (failBound) failStorage("failed bound");
      co_return ObjectListingPage{};
    }
    check(prefix == nodesPrefix() && limit == 1000 && delimiter == "/", "wrong node discovery request");
    requests.push_back(token);
    if (requests.size() > pages.size()) failStorage("incomplete node listing");
    co_return pages[requests.size() - 1];
  }
  kj::Promise<ObjectResponse> get(std::string) { failStorage("read failed"); }
};

void discovery(kj::WaitScope& wait) {
  Pages store;
  Source<Pages> source(store);
  auto read = [&] {
    store.requests.clear();
    store.bounds.clear();
    return historicalUsage(source, {"x", old.hour, next}).wait(wait);
  };
  check(!source.rereadLegacy(old).wait(wait), "failed GET became a completed read");
  store.pages = {{{}, {nodePrefix("a")}, "A"}, {{}, {}, "B"}, {{}, {nodePrefix("b")}, "A"}};
  const std::vector<std::string> expected{"", "A", "B"};
  bool failed = false;
  try { read(); } catch (const kj::Exception& e) { failed = isStorageFailure(e); }
  check(failed && store.requests == expected && store.bounds == std::vector{usageRetentionPrefix("a")},
      "followed a repeated node cursor or applied its page");
  store.pages.pop_back();
  check(!read() && store.requests == expected, "returned a partial node list");
  store.pages.push_back({{}, {nodePrefix("b")}});
  check(read() && store.requests == expected &&
      store.bounds == std::vector{usageRetentionPrefix("a"), usageRetentionPrefix("b")},
      "failed to resume across an empty page");
  store.failBound = true;
  check(!read() && store.requests.size() == 1, "read ahead or ignored an uncertain bound");
  store.failBound = false;
  store.pages = {{{}, {usageRetentionPrefix("a")}}};
  check(!read(), "accepted nested common prefix");
  store.pages = {{{{key(UsageRetentionKey{"retired", next})}}, {}}};
  check(!read(), "ignored an ungrouped marker");
  store.pages = {{{{"other"}}, {}}};
  check(!read(), "ignored a key outside the root");
  store.pages = {{{{nodesPrefix() + "unknown"}}, {}}};
  check(read() && store.bounds.empty(), "a direct child became a node");
  store.pages.front().commonPrefixes.resize(1000, nodePrefix("a"));
  check(!read() && store.bounds.empty(), "accepted an oversized combined page");
}

void storageReads(kj::WaitScope& wait) {
  StorageUsageReader reader("x", "here");
  const auto& view = reader.contributions();
  const OwnerFact sample{"peer", false, OwnerSample{1, 1, 7}}, retired{"peer", true, {}};
  auto publish = [&](OwnerFact owner) {
    reader.refresh([&](std::string tenant, uint64_t ticket) -> kj::Promise<StorageFacts> {
      co_return StorageFacts{tenant, ticket, true, {owner}};
    }).wait(wait);
  };
  publish(sample);
  check(view.atCommit(3).bytes == 10 && view.atCommit(3).complete, "lost first storage observation");
  for (unsigned step = 0; step < 5; ++step) {
    auto failed = reader.refresh([&](std::string tenant, uint64_t ticket) -> kj::Promise<StorageFacts> {
      if (step == 0) failStorage("owner discovery failed");
      StorageFacts bad{tenant, ticket, true, {{"other", false, OwnerSample{1, 2, 90}}}};
      if (step == 1) bad.tenant = "y";
      if (step == 2) ++bad.discovery;
      if (step == 3) bad.owners.push_back({"bad/id", false, {}});
      if (step == 4) bad.owners.front().retired = true;
      co_return std::move(bad);
    });
    bool rejected = false;
    try { failed.wait(wait); } catch (const kj::Exception&) { rejected = true; }
    check(rejected && !view.atCommit(3).complete && view.atCommit(3).bytes == 10 &&
        view.peerCount() == 1, "failed storage read updated the estimate or left it complete");
    publish(sample);
  }

  auto gate = kj::newPromiseAndFulfiller<void>();
  uint64_t first = 0;
  auto held = reader.refresh([&](std::string tenant, uint64_t ticket) -> kj::Promise<StorageFacts> {
    first = ticket;
    co_await gate.promise;
    co_return StorageFacts{tenant, ticket, true, {sample}};
  });
  check(!held.poll(wait) && first, "read did not take a ticket before waiting");
  // An otherwise valid reply carrying a different in-flight ticket must
  // consume only the failing read's own ticket.
  auto crossed = reader.refresh([&](std::string tenant, uint64_t) -> kj::Promise<StorageFacts> {
    co_return StorageFacts{tenant, first, true, {sample}};
  });
  bool rejected = false;
  try { crossed.wait(wait); } catch (const kj::Exception&) { rejected = true; }
  check(rejected && !view.atCommit(3).complete, "consumed a sibling ticket");
  {
    auto abandoned = reader.refresh([](std::string, uint64_t) -> kj::Promise<StorageFacts> {
      return kj::NEVER_DONE;
    });
    check(!abandoned.poll(wait), "expected a suspended read");
    publish(retired);
    gate.fulfiller->fulfill();
    held.wait(wait);
    check(view.peerCount() == 1 && view.atCommit(3).bytes == 3 && view.atCommit(3).complete,
        "a late reply revived a retired contribution");
  }
  check(view.peerCount() == 0 && view.atCommit(3).complete,
      "cancelled or failed ticket prevented reclamation or overrode a later read");
  {
    auto abandoned = reader.refresh([](std::string, uint64_t) -> kj::Promise<StorageFacts> {
      return kj::NEVER_DONE;
    });
    check(!abandoned.poll(wait), "expected an outstanding final read");
  }
  check(!view.atCommit(3).complete, "cancellation left the latest observation complete");
}

void capacity(kj::WaitScope& wait) {
  Pages store;
  Source<Pages> source(store);
  for (unsigned i = 0; i <= USAGE_SCAN_LIMIT; ++i) {
    if (i % 1000 == 0) {
      if (i) store.pages.back().nextToken = std::to_string(i);
      store.pages.emplace_back();
    }
    store.pages.back().commonPrefixes.push_back(nodePrefix(std::to_string(100000 + i)));
  }
  auto history = historicalUsage(source, {"x", old.hour, next}).wait(wait);
  check(history && history->empty() && store.bounds.size() == USAGE_SCAN_LIMIT + 1 &&
      store.bounds.back() == usageRetentionPrefix(std::to_string(100000 + USAGE_SCAN_LIMIT)),
      "applied the selected-row limit to marker discovery");
}
}  // namespace

int main() {
  auto io = kj::setupAsyncIo();
  transport(io);
  discovery(io.waitScope);
  storageReads(io.waitScope);
  capacity(io.waitScope);
}
