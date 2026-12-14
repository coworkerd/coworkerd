#include "tenant-accounting.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <functional>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
const std::string hour = "2026-12-14T05", earlier = "2026-12-14T04";
const UsageId id{"own", hour, "routes"};
const UsageQuery query{"routes", hour, hour, std::nullopt};

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

bool same(const UsageCounts& a, const UsageCounts& b) {
  return a.requests == b.requests && a.egressBytes == b.egressBytes && a.logLines == b.logLines &&
      a.cpuMs == b.cpuMs && a.isolateMs == b.isolateMs;
}

struct Store final : AccountingSource {
  std::vector<UsagePage> pages;
  std::map<UsageId, HourlyRow> saved;
  std::optional<size_t> incomplete;
  std::function<void()> duringRead, duringWrite;
  std::optional<kj::Promise<void>> delay;
  bool cycle = false;
  bool loseReply = false, reject = false;
  size_t writes = 0, cycleReads = 0;

  kj::Promise<std::optional<UsagePage>> page(UsageQuery q, std::string after) override {
    auto index = after.empty() ? 0 : std::stoul(after);
    if (duringRead) std::exchange(duringRead, {})();
    if (incomplete == index) co_return std::nullopt;
    if (cycle) {
      if (++cycleReads > 10) co_return std::nullopt;
      UsagePage result;
      result.next = index == 1 ? "2" : "1";
      co_return result;
    }
    if (index < pages.size()) {
      auto result = pages.at(index);
      result.next = std::to_string(index + 1);
      co_return result;
    }
    UsagePage result;
    for (auto& [key, row] : saved) {
      if (key.tenant == q.tenant && (!q.node || *q.node == key.node)) result.rows.push_back(row);
    }
    co_return result;
  }

  kj::Promise<bool> replace(HourlyRow row) override {
    ++writes;
    if (duringWrite) std::exchange(duringWrite, {})();
    if (reject) co_return false;
    auto it = saved.find(row.id);
    auto version = it == saved.end() ? 0 : it->second.revision;
    if (row.revision == version + 1) saved.insert_or_assign(row.id, row);
    else if (row.revision != version || !same(it->second.counts, row.counts)) co_return false;
    if (delay) {
      auto gate = std::move(*delay);
      delay.reset();
      co_await gate;
    }
    co_return !std::exchange(loseReply, false);
  }
};

void mixed(kj::WaitScope& wait) {
  Store store;
  UsagePage old, recent;
  old.legacy = {{"own", hour, 11, {{"routes", {3}}, {"b", {13}}}},
      {"peer", hour, 12, {{"routes", {7}}}}, {"peer", hour, 10, {{"routes", {1}}}},
      {"own", earlier, 1, {{"routes", {77}}}}};
  recent.rows = {{id, 2, {5}}, {id, 2, {5}}, {id, 1, {4}},
      {{"own", earlier, "routes"}, 1, {90}}, {{"own", hour, "c"}, 1, {15}}};
  store.pages = {old, recent};
  for (int order = 0; order < 2; ++order) {
    check(historicalUsage(store, query).wait(wait).value().requests == 12, "mixed representations");
    check(historicalUsage(store, {"b", hour, hour, {}}).wait(wait).value().requests == 13, "legacy sibling");
    check(historicalUsage(store, {"routes", earlier, hour, {}}).wait(wait).value().requests == 102, "range");
    check(historicalUsage(store, {"routes", hour, hour, "peer"}).wait(wait).value().requests == 7, "node scope");
    std::reverse(store.pages.begin(), store.pages.end());
  }
  store.incomplete = 1;
  check(!historicalUsage(store, query).wait(wait), "partial query");
  TenantAccounting ledger(store, "own");
  ledger.charge("routes", hour, {2});
  check(!ledger.flush(id).wait(wait) && store.writes == 0 && ledger.dirty().size() == 1, "partial seed");
  store.incomplete.reset();
  store.pages = {old};
  store.duringRead = [&] { ledger.charge("routes", hour, {.cpuMs = 1.25}); };
  store.duringWrite = [&] { ledger.charge("routes", hour, {.isolateMs = 4}); };
  store.loseReply = true;
  check(!ledger.flush(id).wait(wait), "lost acknowledgement");
  check(same(store.saved.at(id).counts, {5, 0, 0, 1.25, 0}), "seed and concurrent CPU");
  check(ledger.flush(id).wait(wait) && ledger.dirty().size() == 1, "absolute retry");
  check(ledger.flush(id).wait(wait) && ledger.dirty().empty(), "drain");
  check(store.saved.at(id).revision == 2 && same(store.saved.at(id).counts, {5, 0, 0, 1.25, 4}), "late charge");
  check(historicalUsage(store, query).wait(wait).value().requests == 12, "restart aggregate");
  store.reject = true;
  ledger.charge("routes", hour, {1});
  check(!ledger.flush(id).wait(wait) && ledger.dirty().size() == 1, "failed publication");
  store.reject = false;
  check(ledger.flush(id).wait(wait) && store.saved.at(id).counts.requests == 6, "retry after failed put");
}

void delayed(kj::WaitScope& wait) {
  Store store;
  TenantAccounting ledger(store, "own");
  ledger.charge("routes", hour, {1});
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.delay.emplace(std::move(gate.promise));
  {
    auto first = ledger.flush(id);
    check(!first.poll(wait) && store.writes == 1, "delayed delivery");
    ledger.charge("routes", hour, {.egressBytes = 45});
    check(!ledger.flush(id).wait(wait) && store.writes == 1, "overlapping flush");
    // Cancel the first flush after the store applied its write.
  }
  check(ledger.flush(id).wait(wait) && !ledger.dirty().empty(), "cancelled delivery retry");
  check(ledger.flush(id).wait(wait) && ledger.dirty().empty(), "post-cancellation charge");
  check(same(store.saved.at(id).counts, {1, 0, 45}), "cancelled delivery totals");
  store.cycle = true;
  bool stalled = false;
  try { historicalUsage(store, query).wait(wait); } catch (const kj::Exception&) { stalled = true; }
  check(stalled, "cyclic pages");
}

void logsAndBounds(kj::WaitScope& wait) {
  Store store;
  TenantAccounting ledger(store, "own");
  LogCursor cursor;
  ledger.logs("routes", earlier, cursor, 1, 4);
  ledger.logs("routes", hour, cursor, 1, 7);
  ledger.logs("routes", hour, cursor, 1, 6);
  ledger.logs("routes", hour, cursor, 1, 7);
  ledger.logs("routes", hour, cursor, 2, 2);
  ledger.logs("routes", hour, cursor, 1, 90);
  ledger.charge("routes", hour, {});
  for (int i = 0; i < 100; ++i) ledger.charge("t" + std::to_string(i), hour, {1});
  ledger.charge(std::string(63, 'a'), hour, {1});
  bool invalid = false;
  try { ledger.charge(std::string(64, 'a'), hour, {1}); }
  catch (const std::invalid_argument&) { invalid = true; }
  check(invalid && ledger.dirty().size() == 103, "bounded identity");
  for (const auto& key : ledger.dirty()) check(ledger.flush(key).wait(wait), "independent flush");
  check(ledger.dirty().empty() && store.saved.size() == 103, "one object per identity");
  check(store.saved.at(id).counts.logLines == 5 &&
      store.saved.at({"own", earlier, "routes"}).counts.logLines == 4, "log epochs and rollover");
  ledger.charge("routes", hour, {UINT64_MAX});
  bool overflow = false;
  try { ledger.charge("routes", hour, {1}); } catch (const std::overflow_error&) { overflow = true; }
  check(overflow, "counter overflow");
}

void prune() {
  UsageListing list{{{"own", earlier}, {"own", hour}, {"peer", earlier}},
      {{"own", earlier, "routes"}, id, {"peer", earlier, "routes"}}};
  const auto now = usageHourStartMs(hour) + 31ull * 24 * 3600000 + 111;
  auto expired = expiredUsage("own", now, 744, list).value();
  check(expired.legacy == std::vector<state::HourlyUsageKey>{{"own", earlier}}, "legacy retention");
  check(expired.rows == std::vector<UsageId>{{"own", earlier, "routes"}}, "row retention");
  check(!expiredUsage("own", now, 744, {}), "partial listing");
  check(expiredUsage("own", now, 0, list)->rows.empty(), "disabled pruning");
  check(expiredUsage("own", 1, 744, list)->legacy.empty(), "underflow");
}

void storage() {
  StorageContributions view("routes", "own");
  check(!view.atCommit(7).complete, "unknown membership");
  view.refresh({"routes", 2, true, {{"own", false, OwnerSample{1, 1, 999}}, {"p", false, {}}}});
  check(!view.atCommit(7).complete && view.atCommit(7).bytes == 7, "missing contribution");
  view.refresh({"routes", 3, true, {{"p", false, OwnerSample{1, 2, 0}}}});
  check(view.atCommit(7).complete, "known zero");
  view.refresh({"routes", 4, true, {{"p", false, OwnerSample{2, 1, 5}}, {"q", false, OwnerSample{1, 1, 9}}}});
  view.refresh({"routes", 5, false, {{"p", false, {}}}});
  view.refresh({"routes", 4, true, {{"p", false, OwnerSample{1, 99, 20}}}});
  check(!view.atCommit(7).complete && view.atCommit(7).bytes == 21, "incomplete membership and stale epoch");
  view.refresh({"routes", 6, true, {{"p", false, {}}, {"q", false, {}}}});
  auto total = view.atCommit(11);
  check(total.complete && total.bytes == 25 && total.allows(2, 27) && !total.allows(3, 27) &&
      total.allows(0, 1) && total.allows(2, 0), "live local plus cached samples");
  view.refresh({"routes", 7, true, {{"p", false, OwnerSample{2, 2, 1}}}});
  view.refresh({"routes", 8, true, {{"p", false, OwnerSample{2, 2, 50}}}});
  check(view.atCommit(0).bytes == 10, "contribution may shrink, duplicate sequence ignored");
  check(view.atCommit(UINT64_MAX).overflow && !view.atCommit(UINT64_MAX).complete && !view.atCommit(UINT64_MAX).allows(1, 0), "sum overflow");
  check(!view.atCommit(UINT64_MAX - 10).allows(1, 0), "growth overflow");
  bool invalid = false;
  try { view.refresh({"other", 8, true, {}}); } catch (const std::invalid_argument&) { invalid = true; }
  check(invalid, "tenant isolation");
  view.refresh({"routes", 9, true, {{"q", true, {}}}});
  view.refresh({"routes", 10, true, {{"q", false, OwnerSample{4, 20, 100}}}});
  check(view.atCommit(1).complete && view.atCommit(1).bytes == 2, "permanent retirement");
  view.refresh({"routes", 11, true, {{"own", true, {}}}});
  bool stopped = false;
  try { view.atCommit(1); } catch (const std::logic_error&) { stopped = true; }
  check(stopped, "retired self");
}

void orderings(kj::WaitScope& wait) {
  enum Event { CHARGE, EVICT, STALE, RESTART, RETIRE, LATE };
  std::array events{CHARGE, EVICT, STALE, RESTART, RETIRE, LATE};
  size_t runs = 0;
  do {
    Store store;
    UsagePage old;
    old.legacy = {{"own", hour, 1, {{"routes", {2}}}}, {"peer", hour, 1, {{"routes", {7}}}}};
    store.pages = {old};
    auto ledger = std::make_unique<TenantAccounting>(store, "own");
    StorageContributions view("routes", "own");
    bool retired = false;
    auto restore = [&] {
      view.refresh({"routes", 3, true, {{"peer", retired, OwnerSample{2, 4, 11}}}});
    };
    restore();
    LogCursor cursor;
    std::optional<std::string> resident = "routes";
    auto request = [&] {
      if (!resident) resident.emplace("routes");
      ledger->charge(*resident, hour, {1, 0, 8});
    };
    auto drain = [&] {
      for (const auto& key : ledger->dirty()) check(ledger->flush(key).wait(wait), "flush pass");
      check(ledger->dirty().empty(), "dirty rows after drain");
    };
    request();
    ledger->logs(*resident, hour, cursor, 1, 3);
    UsageCounts expected{10, 3, 8};
    for (auto event : events) {
      switch (event) {
        case CHARGE:
          request();
          expected.add({1, 0, 8});
          break;
        case EVICT:
          resident.reset();
          ledger->logs("routes", hour, cursor, 1, 4);
          expected.logLines = std::max<uint64_t>(expected.logLines, 4);
          request();
          expected.add({1, 0, 8});
          break;
        case STALE:
          view.refresh({"routes", 1, true, {{"peer", false, OwnerSample{2, 3, 98}}}});
          break;
        case RESTART:
          drain();
          ledger = std::make_unique<TenantAccounting>(store, "own");
          resident.reset();
          view = StorageContributions("routes", "own");
          restore();
          break;
        case RETIRE:
          retired = true;
          view.refresh({"routes", 4, true, {{"peer", true, {}}}});
          break;
        case LATE:
          ledger->charge("routes", hour, {.cpuMs = 2.5, .isolateMs = 13});
          ledger->logs("routes", hour, cursor, 1, 6);
          expected.cpuMs = 2.5;
          expected.isolateMs = 13;
          expected.logLines = 6;
          view.refresh({"routes", 2, true, {{"peer", false, OwnerSample{2, 4, 11}}}});
          break;
      }
      auto total = view.atCommit(17);
      check(total.complete && total.bytes == (retired ? 17u : 28u), "retirement or stale publication");
      if (event == RESTART || event == RETIRE) {
        drain();
        check(same(historicalUsage(store, query).wait(wait).value(), expected), "history across retirement or restart");
      }
    }
    drain();
    check(same(historicalUsage(store, query).wait(wait).value(), {12, 6, 24, 2.5, 13}), "final history");
    ++runs;
  } while (std::next_permutation(events.begin(), events.end()));
  check(runs == 720, "order coverage");
}
}  // namespace

int main() {
  try {
    kj::EventLoop loop;
    kj::WaitScope wait(loop);
    mixed(wait);
    delayed(wait);
    logsAndBounds(wait);
    prune();
    storage();
    orderings(wait);
    std::cout << "tenant accounting passed, 720 orders\n";
  } catch (const std::exception& e) {
    std::cerr << "accounting failed: " << e.what() << '\n';
    return 1;
  }
}
