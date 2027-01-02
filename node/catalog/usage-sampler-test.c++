#include "usage-driver.h"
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
  std::function<kj::Promise<bool>(const HourlyRow&)> send;
  kj::Promise<std::optional<UsagePage>> page(UsageQuery q, std::string) override {
    UsagePage page;
    auto it = rows.find({*q.node, q.firstHour, q.tenant});
    if (it != rows.end()) page.rows.push_back(it->second);
    co_return page;
  }
  kj::Promise<bool> replace(HourlyRow row) override {
    if (send && !(co_await send(row))) co_return false;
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
  UsageSources sources() {
    return {[&] { return std::exchange(cpu, {}); },
        [&] { return isolates; },
        [&]() -> kj::Promise<std::string> {
          if (gate) co_await *std::exchange(gate, nullptr);
          co_return answer;
        }};
  }
  UsageSampler sampler{ledger, sources(), timer, [&] { return now; }};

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

struct Writer {
  Node node;
  std::vector<uint64_t> sweeps;
  bool failSweep = false;
  TenantAccounting& ledger() { return node.ledger; }
  kj::Promise<void> sweep(uint64_t now) {
    sweeps.push_back(now);
    KJ_REQUIRE(!std::exchange(failSweep, false), "sweep unavailable");
    check((co_await node.ledger.beginSweep(now)).has_value(), "no seal");
  }
  UsageDriver driver{*this, {200, 1, 100}, node.sources(), node.timer, [&] { return node.now; }};
  void advance(kj::WaitScope& wait, kj::Promise<void>& loop, unsigned ms) {
    node.timer.advanceTo(node.timer.now() + ms * kj::MILLISECONDS);
    check(!loop.poll(wait), "usage ended the daemon join");
  }
};

void fileOnly(kj::WaitScope& wait) {
  kj::TimerImpl timer{kj::origin<kj::TimePoint>()};
  auto now = boundary - 1;
  Counters cpu{{"app", 1250000}};
  std::string answer = R"({"epoch":"8","tenants":{"app":{"keptLines":4}}})";
  unsigned queries = 0;
  MembershipConfig membership;
  for (auto backend: {"objectStore", ""}) {
    membership.backend = backend;
    check(kj::runCatchingExceptions([&] {
      UsageDriver invalid(membership, {200, 0, 100}, {}, timer, [&] { return now; });
    }) != kj::none, "accepted local counters without file membership");
  }
  membership.backend = "file";
  UsageDriver local(membership, {200, 0, 100}, {
      [&] { return std::exchange(cpu, {}); },
      [] { return Counters{{"app", 2}}; },
      [&]() -> kj::Promise<std::string> { ++queries; co_return answer; }
  }, timer, [&] { return now; });
  check(local.admitsLoad(), "file membership requires a row writer");
  auto loop = local.run();
  auto tick = [&] {
    timer.advanceTo(timer.now() + 100 * kj::MILLISECONDS);
    check(!loop.poll(wait), "file sampler ended daemon join");
  };
  check(!loop.poll(wait) && queries == 0, "unexpected startup query");
  local.request("app");
  local.egress("app", 17);
  tick();
  auto status = local.json();
  check(status.starts_with(R"({"backend":"none","retentionHours":0,)") &&
      status.find(R"("app":{"requests":1,"cpuMs":1.25,"egressBytes":17,"logLines":4,"isolateMs":200})") != status.npos,
      "wrong file counters");
  now = boundary;
  // An older counter in this generation cannot lower the cursor. Restart
  // with a smaller random epoch and take the final sample exactly once.
  answer = R"({"epoch":"8","tenants":{"app":{"keptLines":2}}})";
  tick();
  answer = R"({"epoch":"8","tenants":{"app":{"keptLines":5}}})";
  tick();
  answer = R"({"epoch":"3","tenants":{"app":{"keptLines":2}}})";
  cpu = {{"app", 2500000}};
  auto result = local.flushNow().wait(wait);
  check(!local.admitsLoad(), "file drain admitted another load");
  check(queries == 4 && result.starts_with(R"({"backend":"none","stopped":false,"sampled":true,"unwrittenRows":0,)") &&
      local.flushNow().wait(wait) == result, "file drain reported pending publication");
  local.request("app");
  local.egress("app", 20);
  tick();
  status = local.json();
  check(queries == 4 && status.find(first) != status.npos && status.find(next) != status.npos &&
      status.find(R"("app":{"requests":0,"cpuMs":2.5,"egressBytes":0,"logLines":3,"isolateMs":400})") != status.npos &&
      status.find(R"("flushes":0,"flushFailures":0,"prunes":0,"pruneFailures":0)") != status.npos &&
      local.memoryJson().find(R"("dirtyRows":{"entries":0})") != status.npos,
      "file mode attempted storage, lost a sample or restarted after drain");
}

void loadAdmission(kj::WaitScope& wait) {
  Node n;
  struct Limited {
    TenantAccounting rows;
    TenantAccounting& ledger() { return rows; }
    kj::Promise<void> sweep(uint64_t) { KJ_UNREACHABLE; }
  } writer{{n.store, "n", n.now, 1, 1}};
  UsageDriver driver(writer, {200, 1, 100}, n.sources(), n.timer, [&] { return n.now; });
  check(driver.admitsLoad(), "refused an empty ledger");
  driver.request("site");
  check(!driver.admitsLoad(), "ignored the dirty row limit");
  check(writer.rows.flush({"n", first, "site"}).wait(wait) && driver.admitsLoad(),
      "a confirmed flush did not reopen admission");
  driver.chargeResidentHttp("site", 3, 5000000);
  check(!driver.admitsLoad(), "resident usage did not reach the live ledger");
  check(writer.rows.flush({"n", first, "site"}).wait(wait), "live resident usage failed to flush");
  driver.stop();
  driver.chargeResidentHttp("site", 1, 2500000);
  check(!writer.rows.dirtyCount(), "a late delta dirtied the lost identity");
  check(!driver.admitsLoad(), "admitted a load after losing the writer");
}

void oneClock(kj::WaitScope& wait) {
  Writer w;
  auto& node = w.node;
  UsageDriver driver(w, {200, 1, 100}, node.sources(), node.timer,
      [now = boundary - 1]() mutable { return now++; });
  auto loop = driver.run();
  w.advance(wait, loop, 0);
  driver.request("site");
  driver.flushNow().wait(wait);
  check(w.sweeps == std::vector{boundary - 1} && node.store.rows.contains({"n", next, "site"}),
      "sampler and writer used different clocks");
}

void recoveryBackoff(kj::WaitScope& wait) {
  struct Capture final: kj::ExceptionCallback {
    std::vector<std::string> warnings;
    void logMessage(kj::LogSeverity level, const char*, int, int, kj::String&& message) override {
      if (level == kj::LogSeverity::WARNING) warnings.emplace_back(message.cStr());
    }
  } capture;
  Writer w;
  auto& n = w.node;
  unsigned attempts = 0;
  bool pending = true, succeed = false;
  UsageDriver driver(w, {60000, 1, 1000}, n.sources(), n.timer, [&] { return n.now; },
      {[&] { return pending; }, [&]() -> kj::Promise<void> {
        ++attempts;
        KJ_REQUIRE(succeed, "missing usage successor", attempts);
        pending = false;
        co_return;
      }});
  auto loop = driver.run();
  w.advance(wait, loop, 0);
  check(attempts == 1, "recovery did not start");
  for (unsigned seconds: {1, 2, 4, 8, 16, 32, 60, 60, 60, 60, 60, 60, 60, 60}) {
    auto before = attempts;
    w.advance(wait, loop, seconds * 1000 - 1);
    check(attempts == before, "early recovery retry");
    w.advance(wait, loop, 1);
    check(attempts == before + 1, "missed recovery retry");
  }
  // The last retry was at 543 s. Warn at 600 s without an extra store request.
  w.advance(wait, loop, 56999);
  check(capture.warnings.empty(), "early recovery warning");
  w.advance(wait, loop, 1);
  check(attempts == 15 && capture.warnings.size() == 1 &&
      capture.warnings[0].contains("missing usage successor") && capture.warnings[0].contains("attempts = 15"),
      "missing latest recovery failure");
  w.advance(wait, loop, 3000);
  check(attempts == 16, "warning changed recovery schedule");
  succeed = true;
  w.advance(wait, loop, 60000);
  check(!pending && attempts == 17 && w.sweeps.size() == 1, "writer did not resume");
  w.advance(wait, loop, 600000);
  check(capture.warnings.size() == 1, "repeated recovery warning");
  driver.flushNow().wait(wait);
}

void schedule(kj::WaitScope& wait) {
  Writer w;
  auto& n = w.node;
  auto& driver = w.driver;
  auto loop = driver.run();
  w.advance(wait, loop, 0);
  check(w.sweeps == std::vector{n.now} && !n.ledger.dirtyCount(), "startup sweep");
  driver.request("site");
  n.cpu = {{"site", 1500000}};
  w.advance(wait, loop, 99);
  check(!n.cpu.empty() && n.store.rows.empty(), "early sample or write");
  w.advance(wait, loop, 1);
  check(n.cpu.empty() && n.store.rows.empty(), "wrong sample interval");
  n.now = boundary;
  w.failSweep = true;
  w.advance(wait, loop, 100);
  auto row = n.store.rows.at({"n", first, "site"});
  check(row.counts.cpuMs == 1.5 && row.counts.requests == 1 && w.sweeps.size() == 2 &&
      driver.json().find(R"("pruneFailures":1)") != std::string::npos, "failed sweep blocked another row");
  driver.egress("site", 9);
  w.advance(wait, loop, 200);
  check(w.sweeps.size() == 3 && w.sweeps.back() == boundary &&
      n.store.rows.at({"n", next, "site"}).counts.egressBytes == 9, "sweep not retried");
  auto status = driver.json();
  check(status.starts_with(R"({"backend":"objectStore","retentionHours":1,)") && status.find(first) != status.npos &&
      status.find(next) != status.npos && status.find(R"("egressBytes":9)") != status.npos &&
      driver.memoryJson().find("site") == status.npos, "bad usage diagnostics");
  n.now = boundary - 1;
  w.advance(wait, loop, 200);
  check(w.sweeps.size() == 3, "rolled back sweep clock");
  n.now = boundary + 3600001;
  w.advance(wait, loop, 200);
  check(w.sweeps.size() == 4 && driver.json().find(first) == status.npos, "old diagnostic hour retained");
  driver.flushNow().wait(wait);
  w.advance(wait, loop, 300);
}

void drain(kj::WaitScope& wait) {
  Writer w;
  auto& n = w.node;
  auto& driver = w.driver;
  auto loop = driver.run();
  w.advance(wait, loop, 0);
  driver.request("site");
  auto put = kj::newPromiseAndFulfiller<void>();
  std::vector<HourlyRow> attempted;
  n.store.send = [&](const HourlyRow& row) -> kj::Promise<bool> {
    attempted.push_back(row);
    if (attempted.size() == 1) {
      co_await put.promise;
      co_return false;
    }
    co_return true;
  };
  w.advance(wait, loop, 200);
  check(attempted.size() == 1 && attempted.front().counts.requests == 1, "missing first attempt");
  // The log query and the PUT can both be outstanding at shutdown.
  auto log = kj::newPromiseAndFulfiller<void>();
  n.gate = &log.promise;
  n.answer = R"({"epoch":"10","tenants":{"site":{"keptLines":2}}})";
  driver.egress("site", 17);
  w.advance(wait, loop, 100);
  check(!n.gate, "slow writer blocked sampling");
  n.cpu = {{"site", 2000000}};
  auto closing = driver.flushNow();
  check(!closing.poll(wait) && !n.cpu.empty(), "last sample overlapped the periodic sample");
  driver.request("site");
  driver.egress("site", 1);
  log.fulfiller->fulfill();
  check(!closing.poll(wait) && attempted.size() == 1 && !n.cpu.empty(), "drain abandoned a live write");
  put.fulfiller->fulfill();
  auto result = closing.wait(wait);
  check(attempted.size() == 3 && attempted[1].revision == 1 && !attempted[1].counts.egressBytes &&
      attempted[2].revision == 2 && result.find(R"("unwrittenRows":0)") != result.npos,
      "drain lost the sample behind a frozen replacement");
  auto total = n.store.rows.at({"n", first, "site"}).counts;
  check(total.requests == 1 && total.egressBytes == 17 && total.cpuMs == 2 && total.logLines == 2,
      "wrong final counts");
  auto last = driver.json();
  w.advance(wait, loop, 500);
  check(driver.json() == last && attempted.size() == 3, "driver started again after drain");
}

void cancelledDrain(kj::WaitScope& wait) {
  Writer w;
  auto& n = w.node;
  auto gate = kj::newPromiseAndFulfiller<void>();
  n.gate = &gate.promise;
  n.cpu = {{"site", 1000000}};
  {
    auto first = w.driver.flushNow();
    check(!first.poll(wait) && !n.gate && n.cpu.empty(), "missing final sample");
  }
  n.cpu = {{"site", 9000000}};
  auto second = w.driver.flushNow();
  check(!second.poll(wait) && !n.cpu.empty(), "cancelled waiter replaced the final sample");
  gate.fulfiller->fulfill();
  auto result = second.wait(wait);
  check(w.driver.flushNow().wait(wait) == result && n.store.rows.at({"n", first, "site"}).counts.cpuMs == 1,
      "cancelled drain lost or repeated work");
}

void lost(kj::WaitScope& wait) {
  Writer w;
  auto loop = w.driver.run();
  w.advance(wait, loop, 0);
  for (auto name: {"one", "two"}) w.driver.request(name);
  auto gate = kj::newPromiseAndFulfiller<void>();
  int attempts = 0;
  w.node.store.send = [&](const HourlyRow&) -> kj::Promise<bool> {
    if (!attempts++) co_await gate.promise;
    co_return false;
  };
  w.advance(wait, loop, 200);
  check(attempts == 1, "missing in-flight write");
  w.driver.stop();
  w.node.cpu = {{"one", 1000000}};
  auto drain = w.driver.flushNow();
  check(!drain.poll(wait), "released writer with a pending request");
  gate.fulfiller->fulfill();
  auto result = drain.wait(wait);
  w.advance(wait, loop, 300);
  check(!w.node.cpu.empty() && attempts == 1 && w.node.ledger.dirtyCount() == 2 &&
      result.find(R"("stopped":true)") != result.npos,
      "continued after identity loss");
}

void diagnostics(kj::WaitScope& wait) {
  Writer w;
  auto& node = w.node;
  auto& driver = w.driver;
  driver.egress("site", UINT64_MAX);
  node.answer = R"({"epoch":"3","tenants":{"site":{"keptLines":9}}})";
  auto loop = driver.run();
  w.advance(wait, loop, 0);
  w.advance(wait, loop, 100);
  auto status = driver.json();
  check(status.find(R"("logLines":9)") != status.npos &&
      status.find(R"("egressBytes":18446744073709551615)") != status.npos, "rounded usage diagnostics");
  w.advance(wait, loop, 100);
  driver.egress("site", 1);
  check(driver.json().find(R"("site":null)") != status.npos &&
      node.store.rows.at({"n", first, "site"}).counts.egressBytes == UINT64_MAX && node.ledger.dirtyCount() == 1,
      "diagnostic overflow affected publication");
  node.answer = R"({"epoch":"2","tenants":{}})";
  w.advance(wait, loop, 100);
  check(driver.memoryJson().find(R"("lastKept":{"entries":0})") != status.npos, "old drainer cursors retained");
  node.now = boundary + 7200000;
  driver.request("another");
  check(driver.json().find(first) == status.npos, "old process counts survived a clock jump");
  driver.stop();
  driver.flushNow().wait(wait);
}

void batches(kj::WaitScope& wait) {
  Writer w;
  for (unsigned i = 0; i < 1001; ++i) w.driver.request("t" + std::to_string(i));
  w.node.answer = "invalid";
  unsigned failed = 0;
  w.node.store.send = [&](const HourlyRow& row) -> kj::Promise<bool> {
    if (row.id.tenant != "t0") co_return true;
    ++failed;
    KJ_FAIL_REQUIRE("no storage");
  };
  auto result = w.driver.flushNow().wait(wait);
  check(failed == 1 && w.node.store.rows.size() == 1000 && w.node.ledger.dirtyCount() == 1 &&
      result.find(R"("sampled":false)") != result.npos && result.find(R"("unwrittenRows":1)") != result.npos &&
      result.find(R"("flushFailures":1)") != result.npos, "failed row or sampler blocked the rest of the pass");
}

}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  charges(wait);
  history(wait);
  failures(wait);
  sealed(wait);
  fileOnly(wait);
  loadAdmission(wait);
  oneClock(wait);
  recoveryBackoff(wait);
  schedule(wait);
  drain(wait);
  cancelledDrain(wait);
  lost(wait);
  diagnostics(wait);
  batches(wait);
}
