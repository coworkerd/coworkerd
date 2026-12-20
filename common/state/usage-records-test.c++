#include "usage-writer.h"

#include <cmath>
#include <limits>
#include <map>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

template <typename F>
void fails(F f) {
  try { f(); }
  catch (const kj::Exception& e) {
    if (!isStorageFailure(e)) throw;
    return;
  }
  throw std::runtime_error("expected storage failure");
}

const UsageRowKey first{"n", "x", "2026-01-02T03", 1}, second{"n", "x", first.hour, 2};

void codec() {
  const UsageCounts counts{UINT64_MAX, 0, 9007199254740993ull, 0.125, 1.0000000000000002};
  auto row = first;
  row.revision = MAX_COUNTER;
  auto verify = [&](const auto& id, std::string bytes) {
    auto decoded = decodeUsageRecord(id, bytes);
    check(decoded.requests == counts.requests && decoded.logLines == counts.logLines &&
        decoded.egressBytes == counts.egressBytes && decoded.cpuMs == counts.cpuMs &&
        decoded.isolateMs == counts.isolateMs, "usage counts did not round trip");
  };
  auto body = encodeUsageRecord(row, counts);
  check(body.find(R"("revision":9999999999)") != body.npos, "wrong revision field");
  verify(row, body);
  verify(row, R"({"extra":{"format":1},"extra":null,)" + body.substr(1));
  fails([&] { decodeUsageRecord(first, body); });
  for (auto other: {UsageRowKey{"m", "x", row.hour, MAX_COUNTER}, UsageRowKey{"n", "y", row.hour, MAX_COUNTER},
           UsageRowKey{"n", "x", "2026-01-02T04", MAX_COUNTER}})
    fails([&] { decodeUsageRecord(other, body); });
  for (auto bad: {"", "[]", "{", "null"}) fails([&] { decodeUsageRecord(row, bad); });
  auto edit = [&](std::string field, std::string value) {
    auto start = body.find("\"" + field + "\":") + field.size() + 3;
    return std::string(body).replace(start, body.find_first_of(",}", start) - start, value);
  };
  verify(row, edit("format", "20e-1"));
  for (auto value: {R"("9999999999")", "9999999999.00000001", "10000000000"})
    fails([&] { decodeUsageRecord(row, edit("revision", value)); });
  verify(row, R"({"more":[1e400,{"format":1}],"more":"\n\"1.",)" + body.substr(1));
  fails([&] { decodeUsageRecord(row, R"({"extra":[0.],)" + body.substr(1)); });
  fails([&] { decodeUsageRecord(row, "{\"extra\":\"\n\"," + body.substr(1)); });
  fails([&] { decodeUsageRecord(row, body + '\0'); });
  fails([&] { decodeUsageRecord(row, R"({"extra":[1],)" + edit("format", "2.00000000000000001").substr(1)); });
  // Read the version first even when the time tokens precede it.
  auto reordered = [&](std::string cpu, std::string isolate) {
    return R"({"cpuMs":)" + cpu + R"(,"isolateMs":)" + isolate + "," +
        body.substr(1, body.find(R"(,"cpuMs")") - 1) + "}";
  };
  auto zero = decodeUsageRecord(row, reordered("-0.00e-400", "0"));
  check(zero.cpuMs == 0 && zero.isolateMs == 0, "rejected exact negative zero");
  fails([&] { decodeUsageRecord(row, reordered("-1e-400", "0")); });
  fails([&] { decodeUsageRecord(row, reordered("0", "-1e-400")); });
  for (auto name: {"cpuMs", "isolateMs"}) {
    fails([&] { decodeUsageRecord(row, edit(name, "-1e-400")); });
  }
  for (auto bad: {"1", "2.00000000000000001", "\"1\"", "1e1", "true"})
    fails([&] { decodeUsageRecord(row, edit("format", bad)); });
  for (auto name: {"format", "nodeId", "tenantId", "hour", "revision", "requests", "logLines", "egressBytes",
           "cpuMs", "isolateMs"}) {
    auto start = body.find("\"" + std::string(name) + "\":");
    auto part = body.substr(start, body.find_first_of(",}", start) - start);
    fails([&] { decodeUsageRecord(row, "{" + part + "," + body.substr(1)); });
    fails([&] { decodeUsageRecord(row, std::string(body).insert(start + 1, "missing-")); });
  }
  for (auto bad: {"0", "\"\"", "\"01\"", "\"-1\"", "\"18446744073709551616\"", "\"1x\""})
    fails([&] { decodeUsageRecord(row, edit("requests", bad)); });
  for (auto bad: {"-0.1", "1e9999", "\"0\""})
    fails([&] { decodeUsageRecord(row, edit("cpuMs", bad)); });
  for (auto bad: {-0.1, std::numeric_limits<double>::infinity(), std::numeric_limits<double>::quiet_NaN()}) {
    fails([&] { encodeUsageRecord(row, {0, 0, 0, bad, 1}); });
    fails([&] { encodeUsageRecord(row, {0, 0, 0, 1, bad}); });
  }
}

struct Store {
  std::map<std::string, std::string> data;
  std::vector<std::string> puts, gets, removes, pages;
  bool lose = false, drop = false, deny = false, failRemove = false, failGet = false;
  bool active = true, loseFence = false, cycle = false, reverse = false;
  bool held(const std::string& node) { return active && node == "n"; }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token) {
    check(limit == 1000, "wrong usage page size");
    ObjectListingPage page;
    if (cycle) {
      pages.push_back(token);
      check(pages.size() <= 3, "followed a repeated token");
      page.nextToken = token == "A" ? "B" : "A";
      co_return page;
    }
    for (const auto& [name, body]: data) {
      if (name.starts_with(prefix)) page.objects.push_back({name});
    }
    if (reverse) std::reverse(page.objects.begin(), page.objects.end());
    if (page.objects.size() == 2) {
      if (token.empty()) {
        page.objects.pop_back();
        page.nextToken = "next";
      } else {
        check(token == "next", "wrong usage continuation");
        page.objects.erase(page.objects.begin());
      }
    }
    co_return page;
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string body) {
    puts.push_back(name);
    if (deny) failStorage("not dispatched");
    bool created = !drop && data.emplace(name, body).second;
    if (loseFence) active = false;
    if (lose) {
      auto error = KJ_EXCEPTION(FAILED, "lost reply");
      markWriteOutcomeUnknown(error);
      throw kj::mv(error);
    }
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    gets.push_back(name);
    if (failGet) co_return ObjectResponse{503, {}};
    if (!data.contains(name)) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    co_return ObjectResponse{200, data.at(name)};
  }
  kj::Promise<ObjectResponse> remove(std::string name) {
    removes.push_back(name);
    check(name == key(first) && data.contains(key(second)), "deleted without a successor");
    if (failRemove) co_return ObjectResponse{503, {}};
    data.erase(name);
    co_return ObjectResponse{204, {}};
  }
};

void writes(kj::WaitScope& wait) {
  for (bool failedDelete: {false, true}) {
    Store s;
    UsageWriter writer(s);
    auto write = [&](UsageRowKey id, UsageCounts counts) { return writer.replace(id, counts, s).wait(wait); };
    check(!write(second, {7}) && s.puts.empty(), "skipped revision one");
    check(write(first, {5}) && s.data.contains(key(first)) && s.removes.empty(), "lost first revision");
    auto old = s.data.at(key(first));
    s.failRemove = failedDelete;
    check(write(second, {7}) && s.removes == std::vector{key(first)} &&
        s.data.contains(key(first)) == failedDelete, "did not prune exactly the prior revision");
    s.data.emplace(key(first), old);  // a delayed create can land after the delete
    s.failRemove = true;
    for (bool reverse: {false, true}) {
      s.reverse = reverse;
      check(!write(first, {5}) && write(second, {7}) && s.gets.back() == key(second),
          "did not select highest revision");
      for (UsageCounts changed: {UsageCounts{6}, {7, 1}, {7, 0, 1}, {7, 0, 0, 1}, {7, 0, 0, 0, 1}})
        check(!write(second, changed), "accepted conflicting retry");
    }
    check(s.puts.size() == 2, "replayed a put on retry");
  }
  for (int fault = 0; fault < 7; ++fault) {
    Store s;
    UsageWriter writer(s);
    s.data[key(first)] = encodeUsageRecord(first, {5});
    s.lose = fault < 3;
    s.drop = fault == 1;
    s.failGet = fault == 2;
    s.deny = fault == 3;
    s.loseFence = fault == 4;
    s.active = fault != 5;
    if (fault == 6) s.data[key(UsageRetentionKey{"n", "2026-01-02T04"})] = "{}";
    auto write = [&] { return writer.replace(second, {7}, s).wait(wait); };
    if (fault == 2 || fault == 3) fails(write);
    else check(write() == (fault == 0), "wrong successor confirmation");
    check(s.removes.size() == (fault == 0) && s.data.contains(key(first)) == (fault != 0),
        "unconfirmed successor allowed pruning");
    check(s.puts.size() == (fault < 5) && s.gets.size() == (fault < 3), "unexpected write or reconciliation");
  }
  Store s;
  UsageWriter writer(s);
  s.cycle = true;
  fails([&] { writer.replace(first, {}, s).wait(wait); });
  check(s.pages == std::vector<std::string>{"", "A", "B"} && s.puts.empty(), "incomplete scan allowed create");

}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  codec();
  writes(wait);
}
