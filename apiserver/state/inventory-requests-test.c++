#include "inventory-requests.h"
#include "bucket-test-support.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

struct Reports {
  void reportMissing(std::string, std::string, std::string, CodeKey) { KJ_UNREACHABLE; }
  void reportDeleted(std::string, std::string) { KJ_UNREACHABLE; }
  void reportUnreferenced(CodeKey, uint64_t) { KJ_UNREACHABLE; }
  void unprovenUsage(const HourlyUsageKey&, const std::string&) { KJ_UNREACHABLE; }
};
}  // namespace

template class coworkerd::control::InventoryRequests<coworkerd::ObjectStore, Reports>;

namespace {
using API = InventoryRequests<Objects, Reports>;
const Caller admin{true}, owner{false, "a", {}};
const auto markerName = key(Marker::BUCKET);
const std::string hour = "2026-01-02T05";
const uint64_t now = usageHourStartMs(hour);

struct Service {
  Objects objects{MemberFeatures::CONTROL_PLANE};
  BucketWriter<Objects> writer{objects, objects.marker, objects.local,
      {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes, [this] { return objects.writerAllowed; },
          [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
  Reports reports;
  API api{writer, reports, 60000};

  explicit Service(kj::WaitScope& wait, bool start = true) {
    objects.data[markerName] = encodeBucket(objects.marker);
    if (!start) return;
    writer.check().wait(wait);
    for (auto id: {"a", "aa"}) {
      TenantRegistrationRequest request;
      request.identity.id = id;
      request.identity.note = std::string("note-") + id;
      check(std::holds_alternative<PublishedTenant>(writer.create(request).wait(wait)), "missing tenant");
    }
    objects.events.clear();
  }

  bool touched(const std::string& name) {
    return std::find(objects.events.begin(), objects.events.end(), name) != objects.events.end();
  }

  void rows() {
    objects.listing = [](auto prefix, auto limit, auto token) -> std::optional<ObjectListingPage> {
      if (prefix != nodesPrefix()) return {};
      check(limit == 1000 && token.empty(), "wrong node page");
      return ObjectListingPage{{}, {nodePrefix("retired")}};
    };
    auto add = [&](std::string id, int hours, uint64_t count) {
      UsageRowKey row{"retired", id, usageHour(now + int64_t(hours) * 3600000), 1};
      objects.data[key(row)] = encodeUsageRecord(row, {count});
    };
    add("a", -25, 16);
    add("a", -24, 4);
    add("a", 0, 3);
    add("a", 1, 32);
    add("aa", 0, 8);
  }
};

void listing(kj::WaitScope& wait) {
  Service s(wait);
  auto& o = s.objects;
  check(s.api.list(owner, {}).wait(wait).status == 403, "listed tenants without admin");
  for (auto bad: {"", "1x", "+1", "-1", "0", "1001", "18446744073709551616"})
    check(s.api.list(admin, std::string("limit=") + bad).wait(wait).status == 400, "bad tenant limit");
  check(s.api.list(admin, "offset=2").wait(wait).status == 400 && o.events.empty(), "bad page accessed store");
  for (auto bad: {"limit=2&%6cimit=1", "cursor=&cursor=q", "cursor", "cursor=%", "cursor=bad%0x",
           "cursor=%00", "cursor=%FF", "limit=1%00", "cursor%00=x"})
    check(s.api.list(admin, bad).wait(wait).status == 400 && o.events.empty(), "malformed page query");
  auto parsed = listQuery("&%63ursor=a+%2B%26%3D%252F=%2F&&limit=7&");
  check(parsed && parsed->limit == 7 && parsed->cursor == "a +&=%2F=/", "changed opaque cursor");
  unsigned calls = 0;
  o.listing = [&](auto prefix, auto limit, auto token) -> std::optional<ObjectListingPage> {
    if (prefix != tenantIdsPrefix()) return {};
    ++calls;
    if (token == "again") return ObjectListingPage{{{key(TenantIdKey{"aa", false})}}, {}, "again"};
    if (token.empty()) {
      check(limit == 1, "lost listing limit");
      return ObjectListingPage{{}, {}, "a +/"};
    }
    check(limit == 1000 && token == "a +/", "wrong cursor or default limit");
    return ObjectListingPage{{{key(TenantIdKey{"a", false})}}};
  };
  for (int attempt = 0; attempt < 2; ++attempt) {
    auto first = s.api.list(admin, "limit=%31").wait(wait);
    check(first.status == 200 && first.body == R"({"tenants":[],"cursor":"a +/"})", "lost empty page");
    auto next = s.api.list(admin, "cursor=a%20%2B%2F").wait(wait);
    check(next.status == 200 && next.body.ends_with(R"(],"cursor":""})") &&
        next.body.find(R"("note":"note-a")") != next.body.npos, "incorrect tenant page");
    auto bad = s.api.list(admin, "cursor=again&limit=1000").wait(wait);
    check(bad.status == 503 && bad.body.empty() && !s.touched("get " + key(TenantIdKey{"aa", true})),
        "acted on repeated cursor");
  }
  check(calls == 6 && !s.touched("list " + nodesPrefix()), "listed beyond page");
}

void workerNames(kj::WaitScope& wait) {
  Service s(wait);
  s.rows();
  auto view = s.objects.revision(1);
  auto expect = [&](int workers, int secrets) {
    ++view.revision;
    s.objects.seed(view);
    auto reply = s.api.summary(owner, "a", now).wait(wait);
    auto counts = R"("counts":{"workers":)" + std::to_string(workers) +
        R"(,"versions":0,"secrets":)" + std::to_string(secrets) + "}";
    check(reply.status == 200 && reply.body.find(counts) != reply.body.npos, "wrong named Worker count");
  };
  auto& w = view.workers["w"];
  expect(1, 0);
  w.secrets["NAME"] = {std::string(12, 'a'),
      {json::base64(std::string(12, 'n')), json::base64(std::string(16, 't')), 1}};
  expect(1, 1);
  w.secrets.clear();
  expect(1, 0);
  view.workers.erase("w");
  expect(0, 0);
}

void counterRange(kj::WaitScope& wait) {
  for (bool sameHour: {true, false}) {
    Service s(wait);
    s.objects.listing = [](auto prefix, auto, auto) -> std::optional<ObjectListingPage> {
      if (prefix != nodesPrefix()) return {};
      return ObjectListingPage{{}, {nodePrefix("a"), nodePrefix("b")}};
    };
    auto previous = usageHour(now - 3600000);
    UsageRowKey first{"a", "a", sameHour ? hour : previous, 1}, second{sameHour ? "b" : "a", "a", hour, 1};
    // An unproven contribution marks the total incomplete. It cannot hide overflow.
    auto earlier = usageHour(now - 7200000);
    s.objects.data[key(HourlyUsageKey{"b", earlier})] = nodeUsageHourJson({"b", earlier, 1, {{"a", {7}}}});
    for (auto field: {&UsageCounts::requests, &UsageCounts::logLines, &UsageCounts::egressBytes}) {
      for (bool reverse: {false, true}) {
        for (uint64_t extra: {0, 1}) {
          UsageCounts large, small;
          large.*field = UINT64_MAX;
          small.*field = extra;
          auto& data = s.objects.data;
          data[key(first)] = encodeUsageRecord(first, reverse ? small : large);
          data[key(second)] = encodeUsageRecord(second, reverse ? large : small);
          auto range = s.api.usage(owner, "a", {}, now + 1, {}).wait(wait);
          auto detail = s.api.summary(owner, "a", now).wait(wait);
          if (extra) {
            check(range.status == 503 && range.body.empty(), "range returned an overflowing total");
            check(detail.status == 503 && detail.body.empty(), "tenant GET hid a proven overflow");
          } else {
            const std::string max = "18446744073709551615";
            auto total = R"({"requests":)" + (large.requests ? max : "0") +
                R"(,"cpuMs":0,"egressBytes":)" + (large.egressBytes ? max : "0") +
                R"(,"logLines":)" + (large.logLines ? max : "0") + R"(,"isolateMs":0,"complete":false,)";
            check(range.status == 200 && range.body.find(R"("total":)" + total) != range.body.npos,
                "range lost the exact maximum");
            check(detail.status == 200 && detail.body.find(R"("usageLast24h":)" + total) != detail.body.npos,
                "tenant GET lost the exact maximum");
          }
        }
      }
    }
  }
}

void counts(kj::WaitScope& wait) {
  Service s(wait);
  s.rows();
  auto& o = s.objects;
  auto day = s.api.summary(owner, "a", now).wait(wait);
  check(day.status == 200 && day.body.find(R"("usageLast24h":{"requests":7,)") != day.body.npos &&
      day.body.find(R"("outbound":{"attached":false})") != day.body.npos, "wrong scoped day total");
  auto full = s.api.summary(admin, "a", now).wait(wait);
  check(full.status == 200 && full.body.find(R"("outbound":null)") != full.body.npos &&
      full.body.find(R"("usageLast24h":{"requests":7,)") != full.body.npos, "wrong admin day total");
  auto shortRange = s.api.usage(owner, "a", {{"by", "hour"}, {"from", std::to_string(now)},
      {"to", std::to_string(now + 1)}}, 0, {"live"}).wait(wait);
  check(shortRange.status == 200 && shortRange.body.find(R"("nodes":["live","retired"])") != shortRange.body.npos &&
      shortRange.body.find(R"("total":{"requests":3,)") != shortRange.body.npos, "bad range or missing retired node");
  check(s.touched("list " + usageRowsPrefix("retired", "a")) &&
      !s.touched("list " + usageRowsPrefix("retired")) && !s.touched("list " + tenantIdsPrefix()) &&
      !s.touched("list " + manifestsPrefix("aa")), "queried unrelated tenant");
  auto all = s.api.usage(admin, {}, {}, now, {}).wait(wait);
  check(all.status == 200 && all.body.find(R"("total":{"requests":4,)") != all.body.npos,
      "incorrect default range");
  all = s.api.usage(admin, {}, {{"to", std::to_string(now + 1)}}, now - 3600000, {}).wait(wait);
  check(all.status == 200 && all.body.find(R"("total":{"requests":15,)") != all.body.npos,
      "wrong end for default window");
  auto empty = s.api.usage(admin, "a", {}, 1, {}).wait(wait);
  check(empty.status == 200 && empty.body.find(R"("from":0,"to":1,)") != empty.body.npos, "day underflow");
  auto previous = o.listing;
  o.listing = [previous](auto p, auto n, auto t) {
    // The same words in an I/O error cannot establish arithmetic overflow.
    if (p == usageRowsPrefix("retired", "a")) failStorage("usage total exceeds the counter range");
    return previous(p, n, t);
  };
  auto failed = s.api.usage(admin, "a", {}, now, {}).wait(wait);
  check(failed.status == 503 && failed.body.empty(), "reported incomplete walk");
  auto partial = s.api.summary(owner, "a", now).wait(wait);
  check(partial.status == 200 && partial.body.ends_with(R"(,"usageLast24h":null})"), "fabricated day");
}

void scope(kj::WaitScope& wait) {
  Service s(wait);
  auto status = [&](Caller who, std::optional<std::string> id, API::Query query = {}) {
    return s.api.usage(who, id, std::move(query), now, {}).wait(wait).status;
  };
  check(status(owner, {}) == 403 && status(owner, "aa") == 403 &&
      status({false, DEFAULT_TENANT, {}}, DEFAULT_TENANT) == 403, "wrong usage scope");
  check(s.api.summary(owner, "aa", now).wait(wait).status == 403 && status(admin, ":") == 400,
      "accepted foreign or invalid id");
  for (const auto& query: std::vector<API::Query>{{{"to", "0"}}, {{"by", "day"}}, {{"extra", "hour"}},
      {{"to", "00000000000000001"}}, {{"to", "9x"}}, {{"from", "0"}, {"to", "31622400001"}}})
    check(status(admin, {}, query) == 400, "invalid query accepted");
  check(s.objects.events.empty(), "scope or query validated after read");
  check(status(admin, "gone") == 404 && !s.touched("list " + nodesPrefix()), "looked up missing tenant usage");
  s.rows();
  check(status(admin, {}, {{"to", "0000000000000001"}}) == 200, "refused 16 digit timestamp");
  check(status(admin, {}, {{"from", "0"}, {"to", "31622400000"}}) == 200, "refused 366 days");
}

void fencing(kj::WaitScope& wait) {
  for (bool list: {true, false}) {
    auto request = [&](Service& s) {
      return (list ? s.api.list(admin, {}) : s.api.usage(admin, {}, {}, now, {})).wait(wait);
    };
    Service early(wait, false);
    check(request(early).status == 503 && early.objects.events.empty(), "read before admission");
    Service moved(wait);
    moved.rows();
    moved.objects.data[markerName] = encodeBucket(newBucket(integration::FORMAT));
    check(request(moved).status == 503 && moved.writer.isStopped(), "ignored changed marker");
    Service late(wait);
    late.rows();
    auto page = late.objects.listing;
    late.objects.listing = [&](auto p, auto n, auto t) {
      if (p == (list ? tenantIdsPrefix() : nodesPrefix())) late.writer.stop();
      return page(p, n, t);
    };
    auto reply = request(late);
    check(reply.status == 503 && reply.body.empty(), "returned inventory after shutdown");
  }
  Objects tool(MemberFeatures::TOOL);
  BucketWriter<Objects> writer(tool, tool.marker, tool.local,
      {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes, [] { return true; },
          [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }});
  Reports reports;
  try {
    API denied(writer, reports, 60000);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("tool opened inventory API");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  listing(wait);
  workerNames(wait);
  counterRange(wait);
  counts(wait);
  scope(wait);
  fencing(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
