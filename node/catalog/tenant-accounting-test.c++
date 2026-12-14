#include "tenant-accounting.h"

#include <kj/debug.h>

#include <algorithm>
#include <array>
#include <functional>
#include <iostream>
#include <limits>
#include <memory>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
const std::string hour = "2026-12-14T05", earlier = "2026-12-14T04";
const UsageId id{"own", hour, "routes"};
const auto start = usageHourStartMs(hour);
const auto afterRetention = start + 40ull * 24 * 3600000;
const UsageQuery query{"routes", hour, hour, std::nullopt};

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

template <typename F>
void fails(F action, const char* why) {
  try {
    action();
  } catch (const kj::Exception&) {
    return;
  } catch (const std::invalid_argument&) {
    return;
  } catch (const std::overflow_error&) {
    return;
  }
  throw std::runtime_error(why);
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
  std::optional<kj::Promise<void>> delay, seed, beforeApply;
  bool applying = false;
  std::string sealed;
  std::vector<std::string> tokens;
  size_t reads = 0;
  bool sealBefore(const std::string& node, const std::string& cutoff) override {
    check(node == "own", "wrong writer fence");
    if (applying) return false;
    sealed = std::max(sealed, cutoff);
    return true;
  }
  bool cycle = false;
  bool loseReply = false, reject = false;
  size_t writes = 0, cycleReads = 0;

  kj::Promise<std::optional<UsagePage>> page(UsageQuery q, std::string after) override {
    ++reads;
    if (seed) {
      auto gate = std::move(*seed);
      seed.reset();
      co_await gate;
    }
    if (!tokens.empty()) {
      UsagePage result;
      result.next = tokens.at(reads - 1);
      co_return result;
    }
    auto index = after.empty() ? 0 : std::stoul(after);
    if (duringRead) std::exchange(duringRead, {})();
    if (applying || incomplete == index) co_return std::nullopt;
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
    if (beforeApply) {
      applying = true;
      KJ_DEFER(applying = false);
      auto gate = std::move(*beforeApply);
      beforeApply.reset();
      co_await gate;
    }
    if (reject || row.id.hour < sealed) co_return false;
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
  recent.rows.push_back({{"own", "2026-12-14T06", "routes"}, 1, {100}});
  store.pages = {old, recent};
  for (int order = 0; order < 2; ++order) {
    check(historicalUsage(store, query).wait(wait).value().requests == 12, "mixed representations");
    check(historicalUsage(store, {"b", hour, hour, {}}).wait(wait).value().requests == 13, "legacy sibling");
    check(historicalUsage(store, {"routes", earlier, hour, {}}).wait(wait).value().requests == 102, "range");
    check(historicalUsage(store, {"routes", hour, hour, "peer"}).wait(wait).value().requests == 7, "node scope");
    std::reverse(store.pages.begin(), store.pages.end());
    for (auto& page : store.pages) {
      std::reverse(page.rows.begin(), page.rows.end());
      std::reverse(page.legacy.begin(), page.legacy.end());
    }
  }
  store.incomplete = 1;
  check(!historicalUsage(store, query).wait(wait), "partial query");
  TenantAccounting ledger(store, "own", start, 744);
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
  TenantAccounting ledger(store, "own", start, 744);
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
  Store repeated;
  repeated.tokens = {"A", "B", "C", "B", ""};
  fails([&] { historicalUsage(repeated, query).wait(wait); }, "accepted repeated continuation");
  check(repeated.reads == 4, "did not stop at the repeat");
}

void interrupted(kj::WaitScope& wait) {
  Store store;
  TenantAccounting ledger(store, "own", start, 744);
  ledger.charge("routes", hour, {2});
  auto pause = kj::newPromiseAndFulfiller<void>();
  store.seed.emplace(kj::mv(pause.promise));
  {
    auto reading = ledger.flush(id);
    check(!reading.poll(wait) && !ledger.flush(id).wait(wait) && store.reads == 1,
        "overlapping seed read");
  }
  store.seed.emplace(KJ_EXCEPTION(FAILED, "seed read"));
  fails([&] { ledger.flush(id).wait(wait); }, "ignored failed read");
  check(store.writes == 0 && ledger.dirty().size() == 1, "lost cancelled seed");
  store.beforeApply.emplace(KJ_EXCEPTION(FAILED, "put"));
  fails([&] { ledger.flush(id).wait(wait); }, "ignored failed put");
  check(store.saved.empty() && ledger.dirty().size() == 1, "lost rejected write");
  ledger.charge("routes", hour, {1});
  check(ledger.flush(id).wait(wait) && ledger.flush(id).wait(wait) && ledger.dirty().empty(),
      "failed retry after rejection");
  check(historicalUsage(store, query).wait(wait)->requests == 3, "failed delivery total");
}

void restartDuringWrite(kj::WaitScope& wait) {
  Store store;
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.beforeApply.emplace(kj::mv(gate.promise));
  // Only the store still has the old writer's request.
  auto original = store.replace({id, 1, {4}});
  check(!original.poll(wait) && store.saved.empty(), "first request already applied");
  TenantAccounting restarted(store, "own", start, 744);
  restarted.charge("routes", hour, {3});
  check(!restarted.flush(id).wait(wait) && store.writes == 1, "seeded before writer settled");
  gate.fulfiller->fulfill();
  check(original.wait(wait) && restarted.flush(id).wait(wait), "restart retry");
  check(!store.replace({id, 1, {4}}).wait(wait), "late revision rolled back newer count");
  check(historicalUsage(store, query).wait(wait)->requests == 7, "restart lost pending write");

  Store legacy;
  legacy.pages.resize(1);
  legacy.pages[0].legacy = {{"own", hour, 1, {{"routes", {5}}}}};
  legacy.applying = true;
  TenantAccounting upgrade(legacy, "own", start, 744);
  upgrade.charge("routes", hour, {1});
  check(!upgrade.flush(id).wait(wait) && legacy.writes == 0, "seeded unfenced legacy count");
  legacy.pages[0].legacy = {{"own", hour, 2, {{"routes", {7}}}}};
  legacy.applying = false;
  check(upgrade.flush(id).wait(wait) && historicalUsage(legacy, query).wait(wait)->requests == 8,
      "missed delayed legacy upload");
}

void limits(kj::WaitScope& wait) {
  Store store;
  TenantAccounting ledger(store, "own", start, 744);
  fails([&] { TenantAccounting bad(store, "bad/id", start, 744); }, "invalid node");
  fails([&] { ledger.charge("routes", "2026-02-30T05", {1}); }, "invalid hour");
  fails([&] { historicalUsage(store, {"routes", hour, hour, "bad/id"}).wait(wait); }, "bad filter");
  fails([&] { ledger.charge("routes", hour, {.cpuMs = std::numeric_limits<double>::infinity()}); },
      "infinite CPU");
  fails([&] { ledger.charge("routes", hour, {.isolateMs = std::numeric_limits<double>::quiet_NaN()}); },
      "NaN isolate time");
  check(ledger.dirty().empty(), "invalid charge left a row");
  ledger.charge("routes", hour, {1});
  store.saved[id] = {id, UINT64_MAX, {1}};
  fails([&] { ledger.flush(id).wait(wait); }, "revision wrapped");
  store.saved[id] = {id, 1, {UINT64_MAX}};
  fails([&] { ledger.flush(id).wait(wait); }, "seed overflow");
  check(store.writes == 0 && ledger.dirty().size() == 1, "bad seed changed ledger");
  UsageId peer{"peer", hour, "routes"};
  store.saved[peer] = {peer, 1, {1}};
  fails([&] { historicalUsage(store, query).wait(wait); }, "history overflow");
}

void logOrder(kj::WaitScope& wait) {
  for (bool reverse : {false, true}) {
    Store store;
    TenantAccounting ledger(store, "own", start, 744);
    LogCursor cursor;
    if (reverse) {
      check(!ledger.logs("routes", hour, cursor, 2, 1, 7) &&
          ledger.dirty().empty() && cursor.sequence == 0, "accepted a gap");
    }
    check(ledger.logs("routes", earlier, cursor, 1, 1, 4), "first sample");
    check(ledger.logs("routes", hour, cursor, 2, 1, 7), "second sample");
    check(ledger.logs("routes", earlier, cursor, 1, 1, 4), "sample retry");
    for (auto& key : ledger.dirty()) check(ledger.flush(key).wait(wait), "log flush");
    check(historicalUsage(store, {"routes", earlier, earlier, {}}).wait(wait)->logLines == 4 &&
        historicalUsage(store, query).wait(wait)->logLines == 3, "cross-hour attribution");
  }
}

void logsAndBounds(kj::WaitScope& wait) {
  Store store;
  TenantAccounting ledger(store, "own", start, 744);
  LogCursor cursor;
  check(ledger.logs("routes", earlier, cursor, cursor.sequence + 1, 1, 4), "ordered log");
  check(ledger.logs("routes", hour, cursor, cursor.sequence + 1, 1, 7), "ordered log");
  check(ledger.logs("routes", hour, cursor, cursor.sequence + 1, 1, 6), "ordered log");
  check(ledger.logs("routes", hour, cursor, cursor.sequence + 1, 1, 7), "ordered log");
  check(ledger.logs("routes", hour, cursor, cursor.sequence + 1, 2, 2), "ordered log");
  check(ledger.logs("routes", hour, cursor, cursor.sequence + 1, 1, 90), "ordered log");
  ledger.charge("clean", hour, {});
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
  Store store;
  TenantAccounting ledger(store, "own", start, 744);
  auto expired = ledger.expiredUsage(now, list).value();
  check(expired.legacy == std::vector<state::HourlyUsageKey>{{"own", earlier}}, "legacy retention");
  check(expired.rows == std::vector<UsageId>{{"own", earlier, "routes"}}, "row retention");
  check(!ledger.expiredUsage(now, {}), "partial listing");
  for (auto hours : {0, 744, 1000}) {
    Store other;
    TenantAccounting bounded(other, "own", 1, hours);
    check(bounded.expiredUsage(1, list)->legacy.empty(), "underflow");
    check(bounded.expiredUsage(now, list)->rows == expired.rows, "31-day boundary");
    auto old = bounded.expiredUsage(afterRetention, list).value();
    check(old.rows.size() == 2 && old.legacy.size() == 2, "retention cap");
  }
  Store shorter;
  TenantAccounting brief(shorter, "own", start, 1);
  check(brief.expiredUsage(start + 3600000, list)->rows == expired.rows, "short retention");
}

void expirePending(kj::WaitScope& wait) {
  UsageListing list{{}, {id}};
  for (int revision : {1, 2}) {
    Store store;
    TenantAccounting ledger(store, "own", start, 744);
    if (revision == 2) {
      ledger.charge("routes", hour, {1});
      check(ledger.flush(id).wait(wait), "first revision");
    }
    ledger.charge("routes", hour, {2});
    store.loseReply = true;
    check(!ledger.flush(id).wait(wait) && store.saved.at(id).revision == uint64_t(revision),
        "missing uncertain delivery");
    ledger.charge("routes", hour, {5});
    auto expired = ledger.expiredUsage(afterRetention, list).value();
    for (auto& key : expired.rows) store.saved.erase(key);
    check(ledger.flush(id).wait(wait) && ledger.dirty().empty() && store.writes == size_t(revision),
        "retried expired delivery");
    check(historicalUsage(store, query).wait(wait)->requests == 0, "expired row reappeared");
    ledger.expiredUsage(start, list);
    ledger.charge("routes", hour, {1});
    TenantAccounting restart(store, "own", afterRetention, 744);
    restart.charge("routes", hour, {1});
    check(ledger.dirty().empty() && restart.dirty().empty(), "late expired charge");
  }
  for (int stage : {0, 1, 2}) {
    Store store;
    TenantAccounting ledger(store, "own", start, 744);
    ledger.charge("routes", hour, {1});
    auto gate = kj::newPromiseAndFulfiller<void>();
    auto& delay = stage == 0 ? store.seed : stage == 1 ? store.beforeApply : store.delay;
    delay.emplace(kj::mv(gate.promise));
    auto pending = ledger.flush(id);
    check(!pending.poll(wait), "flush did not suspend");
    auto remove = ledger.expiredUsage(afterRetention, list);
    check(remove.has_value() == (stage != 1), "sweep raced outstanding put");
    if (remove) store.saved.erase(id);
    gate.fulfiller->fulfill();
    check(pending.wait(wait) && ledger.dirty().empty(), "stuck expired row");
    if (!remove) {
      check(ledger.expiredUsage(afterRetention, list)->rows == list.rows, "fence retry");
      store.saved.erase(id);
    }
    check(store.saved.empty() && store.writes == (stage != 0), "late publication after sweep");
  }
}

void storage() {
  StorageContributions independent("routes", "own");
  independent.refresh({"routes", 3, true, {{"p", false, OwnerSample{1, 4, 40}}}});
  independent.refresh({"routes", 4, false, {{"p", false, OwnerSample{1, 3, 30}}}});
  check(independent.atCommit(0).bytes == 40 && !independent.atCommit(0).complete, "newer discovery");
  independent.refresh({"routes", 2, true, {{"p", false, OwnerSample{1, 5, 50}}}});
  check(independent.atCommit(0).bytes == 50 && !independent.atCommit(0).complete, "newer publication");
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
    auto ledger = std::make_unique<TenantAccounting>(store, "own", start, 744);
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
    check(ledger->logs(*resident, hour, cursor, cursor.sequence + 1, 1, 3), "ordered log");
    UsageCounts expected{10, 3, 8};
    for (auto event : events) {
      switch (event) {
        case CHARGE:
          request();
          expected.add({1, 0, 8});
          break;
        case EVICT:
          resident.reset();
          check(ledger->logs("routes", hour, cursor, cursor.sequence + 1, 1, 4), "ordered log");
          expected.logLines = std::max<uint64_t>(expected.logLines, 4);
          request();
          expected.add({1, 0, 8});
          break;
        case STALE:
          view.refresh({"routes", 1, true, {{"peer", false, OwnerSample{2, 3, 98}}}});
          break;
        case RESTART:
          drain();
          ledger = std::make_unique<TenantAccounting>(store, "own", start, 744);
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
          check(ledger->logs("routes", hour, cursor, cursor.sequence + 1, 1, 6), "ordered log");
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
    interrupted(wait);
    restartDuringWrite(wait);
    limits(wait);
    logOrder(wait);
    logsAndBounds(wait);
    expirePending(wait);
    prune();
    storage();
    orderings(wait);
    std::cout << "tenant accounting passed, 720 orders\n";
  } catch (const std::exception& e) {
    std::cerr << "accounting failed: " << e.what() << '\n';
    return 1;
  }
}
