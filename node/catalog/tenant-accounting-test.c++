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

using History = std::optional<std::vector<HourlyTotal>>;
// The plain sum of a history in which no hour carries the incomplete mark.
std::optional<UsageCounts> summed(const History& history) {
  if (!history) return std::nullopt;
  UsageCounts total;
  for (const auto& entry : *history) {
    check(entry.complete, "unexpected incomplete hour");
    total.add(entry.counts);
  }
  return total;
}

struct Store final : AccountingSource {
  std::vector<UsagePage> pages;
  std::map<UsageId, HourlyRow> saved;
  std::optional<size_t> incomplete;
  std::function<void()> duringRead, duringWrite;
  std::optional<kj::Promise<void>> delay, seed, beforeApply;
  bool applying = false;
  std::string sealed;
  std::optional<kj::Promise<std::optional<std::string>>> listing, confirmation;
  std::vector<std::string> requested;
  // Retention markers of other nodes, live or retired, with or without rows.
  std::map<std::string, std::string> others;
  std::function<void(const std::string&)> afterBound;
  std::vector<std::string> boundReads;
  size_t nodeListings = 0;
  kj::Promise<std::optional<std::string>> readBound(std::string node) override {
    boundReads.push_back(node);
    if (listing) return *std::exchange(listing, std::nullopt);
    auto found = others.find(node);
    std::optional bound = node == "own" ? sealed : found == others.end() ? std::string{} : found->second;
    if (afterBound) afterBound(node);
    return bound;
  }
  kj::Promise<std::optional<std::vector<std::string>>> retentionNodes() override {
    ++nodeListings;
    std::vector<std::string> nodes;
    if (!sealed.empty()) nodes.push_back("own");
    for (const auto& [node, bound] : others) {
      if (!bound.empty()) nodes.push_back(node);
    }
    return std::optional{nodes};
  }
  std::optional<NodeUsageHour> exact;
  std::optional<kj::Promise<void>> rereadGate;
  size_t rereads = 0;
  kj::Promise<std::optional<NodeUsageHour>> rereadLegacy(state::HourlyUsageKey key) override {
    ++rereads;
    check(key.nodeId == "own" || others.contains(key.nodeId), "reread of an unknown node");
    if (rereadGate) {
      auto gate = std::move(*rereadGate);
      rereadGate.reset();
      co_await gate;
    }
    co_return exact;
  }
  std::vector<std::pair<UsageId, std::string>> rejected;
  void outsideRetention(const UsageId& key, const std::string& firstRetainedHour) noexcept override {
    rejected.emplace_back(key, firstRetainedHour);
  }
  std::vector<std::string> tokens;
  size_t reads = 0;
  std::map<UsageId, UsageCounts> proven;
  // The fixture has two cumulative snapshots in producer order. A receipt
  // identifies the prefix of the charge log covered by that write. The
  // object can be overwritten independently of the order of receipts.
  uint64_t acknowledged = 0;
  void applyLegacy(uint64_t sequence, UsageCounts counts) {
    pages.resize(1);
    pages[0].legacy = {{"own", hour, sequence, {{"routes", counts}, {"b", {13}}}}};
  }
  void replyLegacy(uint64_t sequence, UsageCounts counts, bool hasEvidence) {
    if (!hasEvidence || sequence <= acknowledged) return;
    acknowledged = sequence;
    proven[id] = counts;
  }
  bool confirmsLegacy(const UsageId& key, const UsageCounts& counts) const override {
    auto it = proven.find(key);
    return it != proven.end() && same(it->second, counts);
  }
  std::string sealedBefore(const std::string& node) const override {
    return node == "own" ? sealed : std::string{};
  }
  UsageListing list() const {
    UsageListing page;
    for (const auto& [key, row] : saved) page.rows.push_back(key);
    return page;
  }
  void erase(const UsageListing& remove) {
    for (const auto& key : remove.rows) saved.erase(key);
  }
  kj::Promise<std::optional<std::string>> sealBefore(
      std::string node, std::string cutoff) override {
    check(node == "own", "wrong writer fence");
    requested.push_back(cutoff);
    if (confirmation) return *std::exchange(confirmation, std::nullopt);
    if (applying) return std::optional<std::string>{};
    sealed = std::max(sealed, cutoff);
    return std::optional{sealed};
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
  store.proven[{"peer", hour, "routes"}] = {7};
  store.proven[{"own", hour, "b"}] = {13};
  store.pages = {old, recent};
  for (int order = 0; order < 2; ++order) {
    check(summed(historicalUsage(store, query).wait(wait)).value().requests == 12, "mixed representations");
    check(summed(historicalUsage(store, {"b", hour, hour, {}}).wait(wait)).value().requests == 13, "legacy sibling");
    check(summed(historicalUsage(store, {"routes", earlier, hour, {}}).wait(wait)).value().requests == 102, "range");
    check(summed(historicalUsage(store, {"routes", hour, hour, "peer"}).wait(wait)).value().requests == 7, "node scope");
    std::reverse(store.pages.begin(), store.pages.end());
    for (auto& page : store.pages) {
      std::reverse(page.rows.begin(), page.rows.end());
      std::reverse(page.legacy.begin(), page.legacy.end());
    }
  }
  store.incomplete = 1;
  check(!summed(historicalUsage(store, query).wait(wait)), "partial query");
  TenantAccounting ledger(store, "own", start, 744);
  ledger.charge("routes", hour, {2});
  check(!ledger.flush(id).wait(wait) && store.writes == 0 && ledger.dirty().size() == 1, "partial seed");
  store.incomplete.reset();
  store.pages = {old};
  store.proven[id] = {3};
  store.duringRead = [&] { ledger.charge("routes", hour, {.cpuMs = 1.25}); };
  store.duringWrite = [&] { ledger.charge("routes", hour, {.isolateMs = 4}); };
  store.loseReply = true;
  check(!ledger.flush(id).wait(wait), "lost acknowledgement");
  check(same(store.saved.at(id).counts, {5, 0, 0, 1.25, 0}), "seed and concurrent CPU");
  check(ledger.flush(id).wait(wait) && ledger.dirty().size() == 1, "absolute retry");
  check(ledger.flush(id).wait(wait) && ledger.dirty().empty(), "drain");
  check(store.saved.at(id).revision == 2 && same(store.saved.at(id).counts, {5, 0, 0, 1.25, 4}), "late charge");
  check(summed(historicalUsage(store, query).wait(wait)).value().requests == 12, "restart aggregate");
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
  try { summed(historicalUsage(store, query).wait(wait)); } catch (const kj::Exception&) { stalled = true; }
  check(stalled, "cyclic pages");
  Store repeated;
  repeated.tokens = {"A", "B", "C", "B", ""};
  fails([&] { summed(historicalUsage(repeated, query).wait(wait)); }, "accepted repeated continuation");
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
  check(summed(historicalUsage(store, query).wait(wait))->requests == 3, "failed delivery total");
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
  check(summed(historicalUsage(store, query).wait(wait))->requests == 7, "restart lost pending write");

  Store legacy;
  legacy.pages.resize(1);
  legacy.pages[0].legacy = {{"own", hour, 1, {{"routes", {5}}}}};
  // Five already has proof. Only the outstanding upload blocks this seed.
  legacy.proven[id] = {5};
  legacy.applying = true;
  {
    TenantAccounting prior(legacy, "own", start, 744);
    prior.charge("routes", hour, {1});
    auto gate = kj::newPromiseAndFulfiller<void>();
    legacy.seed.emplace(kj::mv(gate.promise));
    auto cancelled = prior.flush(id);
    check(!cancelled.poll(wait), "legacy seed did not suspend");
  }
  TenantAccounting upgrade(legacy, "own", start, 744);
  upgrade.charge("routes", hour, {1});
  check(!upgrade.flush(id).wait(wait) && legacy.writes == 0, "seeded unfenced legacy count");
  legacy.pages[0].legacy = {{"own", hour, 2, {{"routes", {7}}}}};
  legacy.applying = false;
  legacy.proven[id] = {7};
  check(upgrade.flush(id).wait(wait) && summed(historicalUsage(legacy, query).wait(wait))->requests == 8,
      "missed delayed legacy upload");
}

void legacyOrders(kj::WaitScope& wait) {
  enum Event { APPLY5, APPLY7, REPLY5, REPLY7 };
  std::array events{APPLY5, APPLY7, REPLY5, REPLY7};
  const UsageId sibling{"own", hour, "b"};
  const UsageQuery other{"b", hour, hour, {}};
  size_t orders = 0;
  do {
    if (std::find(events.begin(), events.end(), REPLY5) < std::find(events.begin(), events.end(), APPLY5) ||
        std::find(events.begin(), events.end(), REPLY7) < std::find(events.begin(), events.end(), APPLY7))
      continue;
    ++orders;
    for (bool proof : {false, true}) {
      Store store;
      store.proven[sibling] = {13};
      uint64_t landed = 0;
      bool replied7 = false;
      for (auto event : events) {
        bool first = event == APPLY5 || event == REPLY5;
        uint64_t sequence = first ? 1 : 2;
        UsageCounts snapshot{first ? 5u : 7u};
        if (event == APPLY5 || event == APPLY7) {
          store.applyLegacy(sequence, snapshot);
          landed = snapshot.requests;
        } else {
          store.replyLegacy(sequence, snapshot, proof);
          if (event == REPLY7) replied7 = true;
          check(proof ? store.proven.at(id).requests == (replied7 ? 7u : 5u) :
                        !store.proven.contains(id), "reply changed the wrong acknowledged prefix");
        }
      }
      TenantAccounting restarted(store, "own", start, 744);
      restarted.charge("routes", hour, {1});
      bool ready = proof && landed == 7;
      check(restarted.flush(id).wait(wait) == ready && store.writes == size_t(ready) &&
          restarted.dirty().empty() == ready, "seed ignored acknowledged prefix");
      auto history = summed(historicalUsage(store, query).wait(wait));
      check(ready ? history && history->requests == 8 : !history, "unproven legacy history");
      check(summed(historicalUsage(store, other).wait(wait))->requests == 13, "lost sibling baseline");
    }
  } while (std::next_permutation(events.begin(), events.end()));
  check(orders == 6, "legacy order coverage");

  for (bool reverse : {false, true}) {
    Store store;
    store.pages.resize(2);
    store.pages[0].legacy = {{"own", hour, 0, {{"routes", {5}}, {"b", {13}}}}};
    store.pages[1].legacy = {{"own", hour, 0, {{"routes", {7}}, {"b", {13}}}}};
    if (reverse) std::reverse(store.pages.begin(), store.pages.end());
    // Keep evidence fixed while the first and last observations trade places.
    store.proven[id] = {7};
    store.proven[sibling] = {13};
    TenantAccounting ledger(store, "own", start, 744);
    ledger.charge("routes", hour, {1});
    check(!summed(historicalUsage(store, query).wait(wait)) && !ledger.flush(id).wait(wait) &&
        !store.writes, "page order resolved a conflicting tie");
    check(summed(historicalUsage(store, other).wait(wait))->requests == 13, "equal sibling tie");
    store.saved[id] = {id, 1, {7}};
    check(ledger.flush(id).wait(wait) && summed(historicalUsage(store, query).wait(wait))->requests == 8 &&
        summed(historicalUsage(store, other).wait(wait))->requests == 13, "authoritative replacement scope");
    store.saved.clear();
    store.pages.emplace_back().legacy = {{"own", hour, 1, {{"routes", {9}}}}};
    store.proven[id] = {9};
    check(summed(historicalUsage(store, query).wait(wait))->requests == 9, "older tie masked latest legacy row");
  }
}

void limits(kj::WaitScope& wait) {
  Store store;
  TenantAccounting ledger(store, "own", start, 744);
  fails([&] { TenantAccounting bad(store, "bad/id", start, 744); }, "invalid node");
  fails([&] { ledger.charge("routes", "2026-02-30T05", {1}); }, "invalid hour");
  fails([&] { summed(historicalUsage(store, {"routes", hour, hour, "bad/id"}).wait(wait)); }, "bad filter");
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
  fails([&] { summed(historicalUsage(store, query).wait(wait)); }, "history overflow");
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
    check(summed(historicalUsage(store, {"routes", earlier, earlier, {}}).wait(wait))->logLines == 4 &&
        summed(historicalUsage(store, query).wait(wait))->logLines == 3, "cross-hour attribution");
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

void prune(kj::WaitScope& wait) {
  UsageListing list{{{"own", earlier}, {"own", hour}, {"peer", earlier}},
      {{"own", earlier, "routes"}, id, {"peer", earlier, "routes"}}};
  const auto now = usageHourStartMs(hour) + 31ull * 24 * 3600000 + 1800000;
  Store store;
  TenantAccounting ledger(store, "own", start, 744);
  auto expired = ledger.beginSweep(now).wait(wait).value().expiredUsage(list).value();
  check(expired.legacy == std::vector<state::HourlyUsageKey>{{"own", earlier}}, "legacy retention");
  check(expired.rows == std::vector<UsageId>{{"own", earlier, "routes"}}, "row retention");
  check(!ledger.beginSweep(now).wait(wait).value().expiredUsage({}), "partial listing");
  for (auto hours : {0, 744, 1000}) {
    Store other;
    TenantAccounting bounded(other, "own", 1, hours);
    check(bounded.retentionHours() == 744, "effective retention");
    check(bounded.beginSweep(1).wait(wait).value().expiredUsage(list)->legacy.empty(), "underflow");
    auto boundary = bounded.beginSweep(now).wait(wait).value().expiredUsage(list).value();
    check(boundary.rows == expired.rows && boundary.legacy == expired.legacy, "31-day boundary");
    auto old = bounded.beginSweep(afterRetention).wait(wait).value().expiredUsage(list).value();
    check(old.rows.size() == 2 && old.legacy.size() == 2, "retention cap");
  }
  Store clock;
  TenantAccounting lateStart(clock, "own", afterRetention, 744);
  lateStart.charge("routes", hour, {1});
  check(lateStart.dirty().empty(), "startup ignored time");
  Store shorter;
  TenantAccounting brief(shorter, "own", start, 1);
  check(brief.retentionHours() == 1, "short effective retention");
  check(brief.beginSweep(start + 3600000).wait(wait).value().expiredUsage(list)->rows == expired.rows, "short retention");
}

void expirePending(kj::WaitScope& wait) {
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
    auto pass = ledger.beginSweep(afterRetention).wait(wait).value();
    store.erase(pass.expiredUsage(store.list()).value());
    check(ledger.flush(id).wait(wait) && ledger.dirty().empty() && store.writes == size_t(revision),
        "retried expired delivery");
    check(summed(historicalUsage(store, query).wait(wait))->requests == 0, "expired row reappeared");
    check(ledger.beginSweep(start).wait(wait).has_value(), "rollback sweep");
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
    auto pass = ledger.beginSweep(afterRetention).wait(wait);
    check(pass.has_value() == (stage != 1), "sweep raced outstanding put");
    if (pass) {
      auto remove = pass->expiredUsage(store.list()).value();
      check(remove.rows.size() == size_t(stage == 2), "wrong busy removal set");
      store.erase(remove);
    }
    gate.fulfiller->fulfill();
    check(pending.wait(wait) && ledger.dirty().empty(), "stuck expired row");
    if (!pass) {
      auto retry = ledger.beginSweep(afterRetention).wait(wait).value();
      auto remove = retry.expiredUsage(store.list()).value();
      check(remove.rows == std::vector<UsageId>{id}, "fresh listing missed settled put");
      store.erase(remove);
    }
    check(store.saved.empty() && store.writes == (stage != 0) &&
        summed(historicalUsage(store, query).wait(wait))->requests == 0, "late publication after sweep");
  }
}

void historyDuringExpiry(kj::WaitScope& wait) {
  for (bool replacementFirst : {false, true}) {
    Store store;
    store.pages.resize(1);
    store.pages[0].legacy = {{"own", hour, 1, {{"routes", {5}}}}};
    store.proven[id] = {5};
    store.saved[id] = {id, 1, {7}};
    TenantAccounting ledger(store, "own", start, 1);
    check(summed(historicalUsage(store, query).wait(wait)).value().requests == 7, "missing replacement before seal");
    auto pass = ledger.beginSweep(start + 7200000).wait(wait).value();
    UsageListing both{{{"own", hour}}, {id}};
    auto remove = pass.expiredUsage(both).value();
    check(remove.legacy == both.legacy && remove.rows == both.rows, "missing expired representation");
    if (replacementFirst) store.erase(remove);
    else store.pages.clear();
    check(summed(historicalUsage(store, query).wait(wait)).value().requests == 0, "partial deletion exposed expired usage");
    if (replacementFirst) store.pages.clear();
    else store.erase(remove);
    check(summed(historicalUsage(store, query).wait(wait)).value().requests == 0, "expired hour survived deletion");
  }

  Store store;
  store.pages.resize(1);
  store.pages[0].legacy = {{"own", hour, 1, {{"routes", {5}}}}};
  store.proven[id] = {5};
  store.saved[id] = {id, 1, {7}};
  TenantAccounting ledger(store, "own", start, 1);
  // The first page has returned the legacy five. The next page sees
  // neither object, even though the sweep deleted the legacy one first.
  auto gate = kj::newPromiseAndFulfiller<void>();
  store.duringRead = [&] { store.seed.emplace(kj::mv(gate.promise)); };
  auto reading = historicalUsage(store, query);
  check(!reading.poll(wait) && store.reads == 2, "second page did not suspend");
  auto pass = ledger.beginSweep(start + 7200000).wait(wait).value();
  auto remove = pass.expiredUsage(UsageListing{{{"own", hour}}, {id}}).value();
  check(remove.legacy.size() == 1 && remove.rows.size() == 1, "missing spanning removal");
  store.pages.clear();
  store.erase(remove);
  gate.fulfiller->fulfill();
  auto history = reading.wait(wait);
  check(store.reads == 2 && history && history->empty(), "scan spanned deletion and returned five");

  // The cutoff is per node. A departed peer and the cutoff hour remain.
  const auto next = usageHour(start + 3600000);
  UsageId peer{"peer", hour, "routes"}, boundary{"own", next, "routes"};
  store.saved[peer] = {peer, 1, {11}};
  store.saved[boundary] = {boundary, 1, {13}};
  store.pages.resize(1);
  store.pages[0].legacy = {{"own", hour, 1, {{"routes", {5}}}}};
  store.proven.clear();
  // Decision 62: the peer's 11 is delivered, marked incomplete.
  auto spanned = historicalUsage(store, {"routes", hour, next, {}}).wait(wait).value();
  check(spanned.size() == 2 && spanned[0].hour == hour && spanned[0].counts.requests == 11 &&
      !spanned[0].complete && spanned[1].hour == next && spanned[1].counts.requests == 13 &&
      spanned[1].complete, "expiry hid peer or cutoff hour, left a partial hour unmarked, "
      "or required proof for expired data");
}

void freshBounds(kj::WaitScope& wait) {
  using Bound = std::optional<std::string>;
  const auto six = usageHour(start + 3600000);
  const UsageId boundary{"own", six, "routes"};
  Store store;
  TenantAccounting ledger(store, "own", start, 1);
  store.pages.resize(1);
  store.pages[0].rows = {{id, 1, {6}}};
  auto listing = kj::newPromiseAndFulfiller<Bound>();
  store.listing.emplace(kj::mv(listing.promise));
  // Hold page two open. Starting the marker read early can capture a
  // pre-sweep bound even if the caller awaits its reply after paging.
  auto finalPage = kj::newPromiseAndFulfiller<void>();
  store.duringRead = [&] { store.seed.emplace(kj::mv(finalPage.promise)); };
  auto history = historicalUsage(store, query);
  check(!history.poll(wait) && store.reads == 2 && !store.seed, "final page did not suspend");
  check(store.listing.has_value() && !store.nodeListings, "marker read started before final page completed");
  finalPage.fulfiller->fulfill();
  check(!history.poll(wait) && !store.listing, "history did not await the final marker reply");
  listing.fulfiller->fulfill(Bound{six});
  check(history.wait(wait).value().empty(), "history used startup bound");
  store.listing.emplace(Bound{});
  check(!summed(historicalUsage(store, query).wait(wait)), "incomplete marker listing counted");
  store.listing.emplace(Bound{"invalid"});
  fails([&] { summed(historicalUsage(store, query).wait(wait)); }, "malformed marker accepted");

  // A complete listing may discover a newer marker than the requested five.
  auto seal = kj::newPromiseAndFulfiller<Bound>();
  store.confirmation.emplace(kj::mv(seal.promise));
  auto pending = ledger.beginSweep(start + 3600000);
  check(!pending.poll(wait) && store.requested == std::vector{hour}, "sweep before confirmation");
  store.sealed = six;
  seal.fulfiller->fulfill(Bound{six});
  auto pass = pending.wait(wait).value();
  auto remove = pass.expiredUsage(UsageListing{{{"own", hour}, {"own", six}}, {id, boundary}}).value();
  check(remove.rows == std::vector{id} &&
      remove.legacy == std::vector<state::HourlyUsageKey>{{"own", hour}}, "sweep ignored confirmed successor");
  ledger.charge("routes", hour, {1});
  ledger.charge("routes", six, {1});
  check(store.rejected.size() == 1 && store.rejected.front().second == six &&
      ledger.dirty() == std::vector{boundary}, "ledger missed confirmed successor");
  store.confirmation.emplace(Bound{});
  check(!ledger.beginSweep(start).wait(wait), "incomplete confirmation permitted sweep");
  ledger.charge("routes", hour, {1});
  check(store.requested.back() == six && store.rejected.size() == 2 &&
      ledger.dirty() == std::vector{boundary}, "clock rollback reopened hour on failed confirmation");
  store.confirmation.emplace(Bound{"invalid"});
  fails([&] { ledger.beginSweep(start).wait(wait); }, "malformed confirmation accepted");

  Store racing;
  TenantAccounting concurrent(racing, "own", 1, 1);
  auto old = kj::newPromiseAndFulfiller<Bound>();
  racing.confirmation.emplace(kj::mv(old.promise));
  auto slow = concurrent.beginSweep(1);
  check(!slow.poll(wait), "empty local cutoff skipped listing");
  check(concurrent.beginSweep(start + 7200000).wait(wait).has_value(), "new sweep failed");
  old.fulfiller->fulfill(Bound{hour});
  check(!slow.wait(wait), "older confirmation reopened hour");
  concurrent.charge("routes", hour, {1});
  check(concurrent.dirty().empty(), "late reply lowered cutoff");

  Store stale;
  TenantAccounting seeding(stale, "own", start, 1);
  seeding.charge("routes", hour, {1});
  auto delayed = kj::newPromiseAndFulfiller<Bound>();
  stale.listing.emplace(kj::mv(delayed.promise));
  auto flush = seeding.flush(id);
  check(!flush.poll(wait) && !stale.writes, "seed did not await listing");
  check(seeding.beginSweep(start + 7200000).wait(wait).has_value(), "concurrent sweep failed");
  delayed.fulfiller->fulfill(Bound{hour});
  check(flush.wait(wait) && !stale.writes && seeding.dirty().empty(), "stale seed lowered cutoff");

  Store empty;
  TenantAccounting writer(empty, "own", start, 744);
  writer.charge("routes", hour, {1});
  empty.listing.emplace(Bound{});
  check(!writer.flush(id).wait(wait) && !empty.writes, "seed after incomplete listing");
  empty.sealed = six;
  check(writer.flush(id).wait(wait) && writer.dirty().empty() && !empty.writes,
      "empty page reseeded an expired hour");
}

void sweepPages(kj::WaitScope& wait) {
  Store store;
  store.pages.resize(1);
  store.pages[0].legacy = {{"own", hour, 1, {{"routes", {5}}}}};
  store.proven[id] = {5};
  store.saved[id] = {id, 1, {7}};
  UsageListing legacy{{{"own", hour}}, {}};
  constexpr uint64_t hourMs = 3600000;
  auto atSeven = start + 2 * hourMs;
  UsageListing delayed;
  {
    TenantAccounting ledger(store, "own", start, 1);
    auto pass = ledger.beginSweep(atSeven - 1).wait(wait).value();
    check(pass.expiredUsage(legacy)->legacy.empty() &&
        summed(historicalUsage(store, query).wait(wait)).value().requests == 7, "lost cutoff hour");
    // Advance the ledger clock while the first pass waits for page two.
    auto later = ledger.beginSweep(atSeven).wait(wait).value();
    check(summed(historicalUsage(store, query).wait(wait)).value().requests == 0,
        "sealed history visible before physical deletion");
    auto retained = pass.expiredUsage(store.list()).value();
    check(retained.rows.empty(), "cutoff changed between pages");
    store.erase(retained);
    auto remove = later.expiredUsage(legacy).value();
    check(remove.legacy == legacy.legacy, "missed expired legacy hour");
    store.pages.clear();
    delayed = later.expiredUsage(store.list()).value();
    check(delayed.rows == std::vector<UsageId>{id}, "missed replacement");
  }
  // A longer retention or reversed clock must not reopen the hour while
  // a deletion issued by the previous writer can still arrive.
  TenantAccounting restart(store, "own", start, 24);
  restart.charge("routes", hour, {1});
  check(restart.dirty().empty() && restart.flush(id).wait(wait) && !store.writes,
      "restart reopened sealed hour");
  store.erase(delayed);
  check(summed(historicalUsage(store, query).wait(wait))->requests == 0, "delayed removal lost new usage");
  restart.charge("routes", usageHour(start + hourMs), {1});
  check(restart.dirty().size() == 1, "sealed cutoff hour excluded");
}

void rejectionNotices(kj::WaitScope& wait) {
  {
    struct Capture final : kj::ExceptionCallback {
      std::vector<std::string> warnings;
      void logMessage(kj::LogSeverity level, const char*, int, int, kj::String&& text) override {
        if (level == kj::LogSeverity::WARNING) warnings.emplace_back(text.cStr());
      }
    } capture;
    Store store;
    store.AccountingSource::outsideRetention({"own", earlier, "routes"}, hour);
    check(capture.warnings.size() == 1 && capture.warnings.front().contains("outside retention") &&
        capture.warnings.front().contains(earlier) && capture.warnings.front().contains(hour) &&
        capture.warnings.front().contains("routes"), "default retention diagnostic");
  }

  // Either a durable seal after rollback or the configured cutoff can win.
  for (bool restarted : {false, true}) {
    Store store;
    store.sealed = restarted ? hour : earlier;
    TenantAccounting ledger(store, "own", restarted ? start : start + 3600000, restarted ? 744 : 1);
    ledger.charge("routes", earlier, {});
    check(store.rejected.empty(), "zero delta notified");
    ledger.charge("routes", earlier, {.egressBytes = 1});
    const auto notice = std::pair{UsageId{"own", earlier, "routes"}, hour};
    check(store.rejected.size() == 1 && store.rejected[0] == notice && ledger.dirty().empty(),
        "missing direct rejection or wrong effective cutoff");
    LogCursor cursor;
    check(!ledger.logs("routes", earlier, cursor, 2, 1, 6) && store.rejected.size() == 1,
        "gap reported as expired usage");
    check(ledger.logs("routes", earlier, cursor, 1, 1, 4) &&
        store.rejected.size() == 2 && store.rejected[1] == notice && ledger.dirty().empty(),
        "missing cumulative rejection");
    check(ledger.logs("routes", earlier, cursor, 1, 1, 4) &&
        ledger.logs("routes", earlier, cursor, 2, 1, 4) &&
        ledger.logs("routes", hour, cursor, 3, 1, 6) &&
        store.rejected.size() == 2 && ledger.dirty() == std::vector<UsageId>{id} &&
        ledger.flush(id).wait(wait) && same(store.saved.at(id).counts, {.logLines = 2}),
        "duplicate notice or expired log lines moved to cutoff hour");
  }
}

// §12, decisions 62 and 63. Proven A=5 (legacy) and B=7 (replacement) for
// one tenant and hour H, in both page orders. Bounds are read in node order,
// so A is always observed before B.
void partialHours(kj::WaitScope& wait) {
  const auto six = usageHour(start + 3600000);
  enum Row { BOTH, A_ONLY, B_ONLY, NONE };
  struct Case {
    const char* name;
    Row rows;
    std::string a, b;  // bounds before the query
    bool sealDuringQuery;  // A and B seal H right after A's bound is read
    std::optional<uint64_t> requests;  // nullopt: H omitted
    bool complete;
  };
  const std::vector<Case> cases{
      {"read A, expire A and B, read B", BOTH, "", "", true, 5, false},
      {"B sealed before the query, row present", BOTH, "", six, false, 5, false},
      {"B sealed before the query, row removed", A_ONLY, "", six, false, 5, false},
      {"A retired with only its marker", B_ONLY, six, "", false, 7, false},
      {"both expired, B's row present", B_ONLY, six, six, false, std::nullopt, false},
      {"both expired, no rows", NONE, six, six, false, std::nullopt, false},
      {"no rows and no markers", NONE, "", "", false, std::nullopt, false},
      {"both bounds at H", BOTH, hour, hour, false, 12, true},
  };
  size_t runs = 0;
  for (const auto& c : cases) {
    for (bool reversed : {false, true}) {
      // A retired node with only a marker at or before H changes nothing.
      for (std::string retired : {std::string{}, earlier, hour}) {
        Store store;
        UsagePage pageA, pageB;
        if (c.rows == BOTH || c.rows == A_ONLY)
          pageA.legacy = {{"a", hour, 1, {{"routes", {5}}, {"other", {9}}}}};
        if (c.rows == BOTH || c.rows == B_ONLY)
          pageB.rows = {{{"b", hour, "routes"}, 2, {7}}};
        store.pages = reversed ? std::vector{pageB, pageA} : std::vector{pageA, pageB};
        store.proven[{"a", hour, "routes"}] = {5};
        store.others = {{"a", c.a}, {"b", c.b}};
        if (!retired.empty()) store.others["c"] = retired;
        if (c.sealDuringQuery) {
          store.afterBound = [&](const std::string& node) {
            if (node == "a") store.others["a"] = store.others["b"] = six;
          };
        }
        auto history = historicalUsage(store, query).wait(wait);
        check(history.has_value(), c.name);
        if (!c.requests) {
          check(history->empty(), c.name);
        } else {
          check(history->size() == 1 && history->front().hour == hour &&
              history->front().counts.requests == *c.requests &&
              history->front().complete == c.complete, c.name);
        }
        // Every node whose prefix is listed is read once, after paging.
        check(store.nodeListings == 1 && std::count(store.boundReads.begin(),
            store.boundReads.end(), "a") == (c.rows != B_ONLY && c.rows != NONE || !c.a.empty()),
            "node read twice or listed prefix skipped");
        ++runs;
      }
    }
  }
  check(runs == cases.size() * 6, "partial hour coverage");
}

// §12 steps 1 and 2. A tie at the latest legacy timestamp is read again
// before any retention marker is listed.
void rereadBeforeBounds(kj::WaitScope& wait) {
  for (bool seal : {false, true}) {
    Store store;
    store.pages.resize(2);
    store.pages[0].legacy = {{"own", hour, 3, {{"routes", {5}}}}};
    store.pages[1].legacy = {{"own", hour, 3, {{"routes", {6}}}}};
    store.proven[id] = {6};
    store.exact = NodeUsageHour{"own", hour, 3, {{"routes", {6}}}};
    auto gate = kj::newPromiseAndFulfiller<void>();
    store.rereadGate.emplace(kj::mv(gate.promise));
    TenantAccounting ledger(store, "own", start, 1);
    auto history = historicalUsage(store, query);
    check(!history.poll(wait) && store.reads == 3 && store.rereads == 1, "reread before the last page");
    check(!store.nodeListings && store.boundReads.empty(), "marker listing started during the reread");
    if (seal) check(ledger.beginSweep(start + 7200000).wait(wait).has_value(), "sweep failed");
    gate.fulfiller->fulfill();
    auto result = history.wait(wait).value();
    check(store.nodeListings == 1 && store.boundReads == std::vector<std::string>{"own"}, "missing marker read");
    if (seal) {
      check(result.empty(), "new cutoff did not suppress the expired contribution");
    } else {
      check(result.size() == 1 && result[0].counts.requests == 6 && result[0].complete,
          "reread did not resolve the tie");
    }
  }
  // An unresolved tie in a retained hour still gives no history.
  Store store;
  store.pages.resize(2);
  store.pages[0].legacy = {{"own", hour, 3, {{"routes", {5}}}}};
  store.pages[1].legacy = {{"own", hour, 3, {{"routes", {6}}}}};
  store.proven[id] = {6};
  check(!historicalUsage(store, query).wait(wait) && store.rereads == 1, "unresolved tie delivered");
  store.exact = NodeUsageHour{"own", hour, 3, {{"routes", {5}}}};
  check(!historicalUsage(store, query).wait(wait), "unproven reread delivered");
}

// Point 6. Writes fail while fresh tenants arrive across two hours.
void dirtyAdmission(kj::WaitScope& wait) {
  const auto next = usageHour(start + 3600000);
  Store store;
  store.reject = true;
  TenantAccounting ledger(store, "own", start, 744, 4);
  std::map<UsageId, uint64_t> accepted;
  auto request = [&](const std::string& tenant, const std::string& at) {
    if (!ledger.admits(tenant, at)) return false;
    ledger.charge(tenant, at, {1});
    ++accepted[{"own", at, tenant}];
    return true;
  };
  for (auto tenant : {"t0", "t1", "t2", "t3"}) check(request(tenant, hour), "admission below the limit");
  check(!request("t4", hour) && request("t0", hour) && !request("t0", next),
      "admission past the dirty limit");
  // Work admitted earlier still charges, also in the next hour.
  ledger.charge("t1", next, {1});
  ++accepted[{"own", next, "t1"}];
  check(ledger.dirty().size() == 5 && !ledger.admits("t2", next), "accepted charge dropped at the limit");
  // Bounded snapshots resume after the last identity and cover every row.
  auto pass = [&] {
    std::vector<UsageId> seen;
    std::optional<UsageId> after;
    for (int batch = 0; batch < 10; ++batch) {
      auto ids = ledger.dirty(2, after);
      check(ids.size() <= 2, "unbounded flush snapshot");
      if (ids.empty()) return seen;
      for (const auto& key : ids) {
        (void)ledger.flush(key).wait(wait);
        seen.push_back(key);
      }
      after = ids.back();
    }
    throw std::runtime_error("flush pass did not end");
  };
  check(pass().size() == 5 && ledger.dirty().size() == 5 && store.saved.empty(), "failed writes lost a charge");
  store.reject = false;
  check(pass().size() == 5 && ledger.dirty().empty(), "recovered writes left rows");
  check(store.saved.size() == accepted.size(), "wrong delivered rows");
  for (const auto& [key, count] : accepted) {
    check(store.saved.at(key).counts.requests == count, "accepted charge not delivered once");
  }
  check(ledger.admits("t4", next), "drained ledger refused admission");
}

// Point 7. Duplicates, mixed page orders and a selection bound.
void scanBounds(kj::WaitScope& wait) {
  const auto next = usageHour(start + 3600000);
  Store store;
  UsagePage first, second;
  first.rows = {{id, 1, {2}}, {{"peer", hour, "routes"}, 1, {3}}, {id, 2, {4}}};
  second.legacy = {{"peer", next, 1, {{"routes", {5}}, {"b", {1}}}}, {"peer", next, 1, {{"routes", {5}}}}};
  second.rows = {{id, 2, {4}}, {{"own", next, "routes"}, 1, {6}}};
  store.proven[{"peer", next, "routes"}] = {5};
  const UsageQuery both{"routes", hour, next, {}};
  for (bool reversed : {false, true}) {
    store.pages = reversed ? std::vector{second, first} : std::vector{first, second};
    check(summed(historicalUsage(store, both, 4).wait(wait)).value().requests == 18,
        "duplicates used slots or exact total lost");
    check(!historicalUsage(store, both, 3).wait(wait), "over-limit selection delivered");
  }
  // A repeat many empty pages later still fails the walk at that page.
  Store repeated;
  for (int i = 0; i < 1000; ++i) repeated.tokens.push_back("t" + std::to_string(i));
  repeated.tokens.push_back("t17");
  repeated.tokens.push_back("");
  fails([&] { historicalUsage(repeated, query).wait(wait); }, "accepted nonadjacent repeat");
  check(repeated.reads == 1001, "did not stop at the nonadjacent repeat");
  Store distinct;
  for (int i = 0; i < 1000; ++i) distinct.tokens.push_back("t" + std::to_string(i));
  distinct.tokens.push_back("");
  check(historicalUsage(distinct, query).wait(wait).value().empty(), "long walk failed");
}

// Point 8. A delayed publication across reclamation and restart.
void reclaimRetired() {
  StorageContributions view("routes", "own");
  view.refresh({"routes", 2, true, {{"p", false, OwnerSample{1, 1, 5}}, {"q", false, OwnerSample{1, 1, 9}}}});
  check(view.atCommit(1).bytes == 15 && view.peerCount() == 2, "initial peers");
  // Read before the retirement and delivered after its reclamation.
  const StorageFacts delayed{"routes", 3, true, {{"q", false, OwnerSample{1, 2, 40}}}};
  view.refresh({"routes", 4, true, {{"p", false, {}}, {"q", true, {}}}});
  check(view.atCommit(1).bytes == 6 && view.peerCount() == 2, "retirement kept a sample");
  view.refresh({"routes", 4, true, {{"p", false, {}}}});
  view.refresh({"routes", 5, false, {{"p", false, {}}}});
  check(view.peerCount() == 2, "reclaimed before a complete later read");
  view.refresh({"routes", 6, true, {{"p", false, {}}}});
  check(view.peerCount() == 1, "retired id not reclaimed");
  view.refresh(delayed);
  check(view.atCommit(1).bytes == 6 && view.peerCount() == 1, "delayed publication restored a retired contribution");
  view.refresh({"routes", 7, true, {{"p", false, {}}, {"r", false, OwnerSample{1, 1, 100}}}});
  check(view.atCommit(1).bytes == 106, "new node refused after reclamation");

  // After a restart the view starts from published facts, which report q
  // retired. The delayed publication arrives afterwards.
  StorageContributions restarted("routes", "own");
  restarted.refresh({"routes", 1, true, {{"p", false, OwnerSample{1, 1, 5}}, {"q", true, {}}}});
  restarted.refresh({"routes", 0, true, {{"q", false, OwnerSample{1, 2, 40}}}});
  check(restarted.atCommit(1).bytes == 6 && restarted.peerCount() == 1,
      "delayed publication restored a retired contribution after restart");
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
    store.proven[id] = {2};
    store.proven[{"peer", hour, "routes"}] = {7};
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
        check(same(summed(historicalUsage(store, query).wait(wait)).value(), expected), "history across retirement or restart");
      }
    }
    drain();
    check(same(summed(historicalUsage(store, query).wait(wait)).value(), {12, 6, 24, 2.5, 13}), "final history");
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
    legacyOrders(wait);
    limits(wait);
    logOrder(wait);
    logsAndBounds(wait);
    expirePending(wait);
    historyDuringExpiry(wait);
    freshBounds(wait);
    sweepPages(wait);
    rejectionNotices(wait);
    prune(wait);
    partialHours(wait);
    rereadBeforeBounds(wait);
    dirtyAdmission(wait);
    scanBounds(wait);
    storage();
    reclaimRetired();
    orderings(wait);
    std::cout << "tenant accounting passed, 720 orders\n";
  } catch (const std::exception& e) {
    std::cerr << "accounting failed: " << e.what() << '\n';
    return 1;
  }
}
