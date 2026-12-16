#include "usage-sampler.h"
#include "../worker-history.h"

#include <kj/debug.h>
#include <kj/timer.h>

#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

const std::string first = "2026-01-01T12", next = "2026-01-01T13";
const auto boundary = usageHourStartMs(next);

struct Store final: AccountingSource {
  std::map<UsageId, HourlyRow> rows;
  std::vector<UsageId> expired;
  std::string bound;
  kj::Promise<std::optional<UsagePage>> page(UsageQuery q, std::string) override {
    UsagePage page;
    auto it = rows.find({*q.node, q.firstHour, q.tenant});
    if (it != rows.end()) page.rows.push_back(it->second);
    co_return page;
  }
  bool confirmsLegacy(const UsageId&, const UsageCounts&) const override { KJ_UNREACHABLE; }
  kj::Promise<bool> replace(HourlyRow row) override {
    rows[row.id] = row;
    co_return true;
  }
  std::string sealedBefore(const std::string&) const override { return bound; }
  kj::Promise<std::optional<std::string>> readBound(std::string) override { co_return bound; }
  kj::Promise<std::optional<std::string>> sealBefore(std::string, std::string hour) override {
    bound = hour;
    co_return bound;
  }
  void outsideRetention(const UsageId& id, const std::string&) noexcept override { expired.push_back(id); }
  kj::Promise<std::optional<NodeListing>> retentionNodes(std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<LegacyReread>> rereadLegacy(state::HourlyUsageKey) override { KJ_UNREACHABLE; }
};

using Counters = std::map<std::string, uint64_t>;
struct Node {
  Store store;
  uint64_t now = boundary - 1;
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  TenantAccounting ledger{store, "n", now, 1};
  Counters cpu, isolates;
  std::string answer = R"({"tenants":{}})";
  kj::Promise<void>* gate = nullptr;
  UsageSampler sampler{ledger, {
    [&] { return std::exchange(cpu, {}); },
    [&] { return isolates; },
    [&]() -> kj::Promise<std::string> {
      if (gate) co_await *std::exchange(gate, nullptr);
      co_return answer;
    }
  }, timer, [&] { return now; }};

  void flush(kj::WaitScope& wait) {
    for (auto& id: ledger.flushBatch(10)) check(ledger.flush(id).wait(wait), "usage flush failed");
    check(!ledger.dirtyCount(), "missing usage flush");
  }
};

void refused(kj::WaitScope& wait, UsageSampler& sampler) {
  check(kj::runCatchingExceptions([&] { sampler.sample().wait(wait); }) != kj::none, "invalid sample accepted");
}

void charges(kj::WaitScope& wait) {
  Node n;
  n.sampler.request("");
  n.sampler.egress("", 1);
  n.sampler.egress("idle", 0);
  n.sampler.sample().wait(wait);
  check(n.ledger.dirtyCount() == 0, "idle node charged");
  n.sampler.request("a");
  n.sampler.egress("b", 17);
  n.cpu = {{"a", 1250000}};
  n.isolates = {{"b", 3}};
  n.timer.advanceTo(n.timer.now() + 500 * kj::MICROSECONDS);
  n.answer = R"({"epoch":"99","tenants":{"a":{"keptLines":7,"droppedLines":2},"b":{"keptLines":4}}})";
  auto gate = kj::newPromiseAndFulfiller<void>();
  n.gate = &gate.promise;
  auto sample = n.sampler.sample();
  check(!sample.poll(wait) && !n.gate, "missing drainer query");
  n.now = boundary;
  n.sampler.request("b");
  refused(wait, n.sampler);
  gate.fulfiller->fulfill();
  sample.wait(wait);
  n.flush(wait);
  auto& rows = n.store.rows;
  auto a = rows.at({"n", first, "a"}).counts, b = rows.at({"n", first, "b"}).counts;
  check(rows.size() == 3 && a.requests == 1 && a.cpuMs == 1.25 && a.logLines == 7 && !a.egressBytes &&
      b.egressBytes == 17 && b.isolateMs == 1.5 && b.logLines == 4 && !b.requests &&
      rows.at({"n", next, "b"}).counts.requests == 1, "wrong sample hour, units or tenant");

  n.timer.advanceTo(n.timer.now() + kj::MILLISECONDS * 2);
  n.sampler.sample().wait(wait);
  n.isolates.clear();
  n.answer = R"({"epoch":"17","tenants":{"a":{"keptLines":1},"b":{}}})";
  refused(wait, n.sampler);
  n.answer = R"({"epoch":"99","tenants":{"a":{"keptLines":9}}})";
  n.sampler.sample().wait(wait);
  n.answer = R"({"epoch":"2","tenants":{"a":{"keptLines":3},"b":{"keptLines":1}}})";
  n.sampler.sample().wait(wait);
  n.sampler.sample().wait(wait);
  n.flush(wait);
  a = rows.at({"n", next, "a"}).counts;
  b = rows.at({"n", next, "b"}).counts;
  check(rows.size() == 4 && a.logLines == 5 && !a.cpuMs && b.isolateMs == 6 && b.logLines == 1 &&
      b.requests == 1 && !b.egressBytes, "lost drainer restart or replayed an earlier sample");
}

void history(kj::WaitScope& wait) {
  auto dir = (std::filesystem::temp_directory_path() / "usage-sampler-XXXXXX").string();
  check(mkdtemp(dir.data()) != nullptr, "temporary log directory");
  KJ_DEFER(std::filesystem::remove_all(dir));
  Node n;
  WorkerLogSettings settings;
  settings.linesPerSecond = 1;
  {
    WorkerLogCounters counters;
    TenantLogs history(counters, settings, dir);
    history.add("p", {"a/site", "v", "log", "accepted"}, n.now);
    history.add("p", {"a/site", "v", "log", "rate limited"}, n.now);
    history.backlogDrop("a", 5);
    n.now = boundary + 1;
    n.answer = history.query("!usage", n.now);
    n.sampler.sample().wait(wait);
    n.flush(wait);
    check(n.store.rows.size() == 1 && n.store.rows.at({"n", next, "a"}).counts.logLines == 1,
        "counted drops or charged at emission instead of sampling");
  }
  WorkerLogCounters counters;
  TenantLogs reopened(counters, settings, dir);
  check(reopened.query("a/site - 0 1", n.now).find("accepted") != std::string::npos, "missing recovered history");
  n.answer = reopened.query("!usage", n.now);
  n.sampler.sample().wait(wait);
  check(!n.ledger.dirtyCount(), "charged recovered history");
  reopened.add("p", {"a/site", "v", "log", "another"}, n.now);
  n.answer = reopened.query("!usage", n.now);
  n.sampler.sample().wait(wait);
  n.flush(wait);
  check(n.store.rows.at({"n", next, "a"}).counts.logLines == 2, "lost new drainer counts");
}

void failures(kj::WaitScope& wait) {
  Node n;
  auto gate = kj::newPromiseAndFulfiller<void>();
  n.gate = &gate.promise;
  n.cpu = {{"a", 3000000}};
  {
    auto sample = n.sampler.sample();
    check(!sample.poll(wait) && !n.gate, "sample did not reach drainer");
  }
  for (auto bad: {"bad", R"({"epoch":"x","tenants":{}})", R"({"tenants":{"a":{"keptLines":2}}})",
      R"({"epoch":"18446744073709551616","tenants":{}})", R"({"epoch":"7","tenants":[]})",
      R"({"epoch":"7","tenants":{"invalid/tenant":{"keptLines":2}}})",
      R"({"epoch":"7","tenants":{"a":{"keptLines":2,"keptLines":3}}})",
      R"({"epoch":"7","tenants":{"a":{"keptLines":2},"a":{"keptLines":3}}})",
      R"({"epoch":"7","tenants":{"a":{"keptLines":2},"b":{"keptLines":1.00000000000000001}}})"}) {
    n.answer = bad;
    refused(wait, n.sampler);
  }
  n.now = boundary;
  n.answer = R"({"epoch":"7","tenants":{"a":{"keptLines":9007199254740993}}})";
  n.sampler.sample().wait(wait);
  n.flush(wait);
  auto& rows = n.store.rows;
  auto old = rows.at({"n", first, "a"}).counts;
  check(old.cpuMs == 3 && !old.logLines && rows.at({"n", next, "a"}).counts.logLines == 9007199254740993ull,
      "cancelled CPU sample, partial log reply or rounded count");
}

void sealed(kj::WaitScope& wait) {
  Node n;
  auto gate = kj::newPromiseAndFulfiller<void>();
  n.gate = &gate.promise;
  n.answer = R"({"epoch":"0","tenants":{"a":{"keptLines":4}}})";
  auto sample = n.sampler.sample();
  check(!sample.poll(wait), "expected delayed drainer");
  n.now = boundary + 3600000;
  check(n.ledger.beginSweep(n.now).wait(wait).has_value() && n.store.bound == next, "hour not sealed");
  gate.fulfiller->fulfill();
  sample.wait(wait);
  n.sampler.sample().wait(wait);
  check(n.store.expired == std::vector<UsageId>{{"n", first, "a"}} && !n.ledger.dirtyCount(),
      "late sample was lost, written or moved");
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  charges(wait);
  history(wait);
  failures(wait);
  sealed(wait);
}
