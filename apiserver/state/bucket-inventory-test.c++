#include "bucket-inventory.h"
#include "bucket-maintenance.h"
#include "bucket-test-support.h"
#include "bucket-usage.h"

#include <capnp/message.h>

#include <algorithm>
#include <array>
#include <functional>
#include <limits>
#include <map>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::state;

void check(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}

template <typename T>
void rejected(kj::WaitScope& wait, kj::Promise<T> action, bool storage = true) {
  try {
    action.wait(wait);
  } catch (const kj::Exception& error) {
    if (storage && !isStorageFailure(error)) throw;
    return;
  }
  throw std::runtime_error("expected inventory failure");
}

Manifest active(std::string id, uint64_t revision = 1) {
  Manifest m{};
  m.tenantId = std::move(id);
  m.status = "active";
  m.revision = revision;
  m.writer = std::string(16, 'b');
  m.computation[0] = 1;
  m.deletion = "null";
  return m;
}

struct RawUsage {
  struct Row {
    struct Id {
      std::string node, hour, tenant;
    } id;
    uint64_t revision;
    UsageCounts counts;
  };
  std::vector<NodeUsageHour> legacy;
  std::vector<Row> rows;
  std::string next;
};

struct Store {
  std::map<std::string, Manifest> views{{"a", active("a")}, {"aa", active("aa")}, {"default", active("default", 9)}};
  std::map<std::string, TenantPage> pages;
  std::map<std::string, RawUsage> hours;
  std::optional<std::string> expected;
  std::optional<NodeUsageHour> exact;
  kj::Promise<void>* pauseReread = nullptr;
  std::string absentHour;
  std::vector<HourlyUsageKey> rereads;
  std::string sealed, sealOnRead;
  std::function<void()> beforeNextPage, beforeBound;
  std::function<void(std::string)> pruning;
  std::string unproven;
  using Marks = std::vector<std::pair<HourlyUsageKey, std::string>>;
  Marks marks;
  void unprovenUsage(const HourlyUsageKey& key, const std::string& tenant) {
    marks.emplace_back(key, tenant);
  }
  std::optional<LegacyUsageProof> proof;
  std::vector<std::string> proofs, bounds;
  std::map<std::string, ObjectListingPage> directories{{"", {}}};
  std::vector<std::string> nodeTokens;
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token,
      std::string delimiter) {
    check(prefix == nodesPrefix() && limit == 1000 && delimiter == "/", "invalid node discovery");
    nodeTokens.push_back(token);
    if (!directories.contains(token) || nodeTokens.size() > 8) failStorage("cannot discover usage nodes");
    co_return directories.at(token);
  }
  std::string sealOnProof;
  std::function<kj::Promise<ObjectListingPage>(std::string, uint32_t, std::string)> lookup;
  std::map<std::string, CodeObject> objects;
  std::vector<std::string> reads, visits, work;
  std::vector<ManifestKey> hints;
  std::vector<Key> ages;
  std::vector<std::pair<CodeKey, uint64_t>> reports;
  std::map<std::string, unsigned> fetches;
  bool writable = true, closeAfterSweep = false;
  unsigned checks = 0;
  kj::Promise<void>* pause = nullptr;

  kj::Promise<std::optional<Manifest>> read(std::string id) {
    reads.push_back(id);
    if (!views.contains(id)) co_return std::nullopt;
    co_return views.at(id);
  }
  kj::Promise<TenantPage> list(std::string token, uint32_t limit) {
    check(limit == 2, "wrong inventory page size");
    visits.push_back(token);
    co_return pages.at(token);
  }
  kj::Promise<std::optional<RawUsage>> usage(std::optional<std::string> filter,
      std::string token, uint32_t limit) {
    check(filter == expected && limit == 2, "lost usage filter or page size");
    visits.push_back(token);
    check(visits.size() < 50, "unbounded usage pass");
    if (!hours.contains(token)) co_return std::nullopt;
    if (!token.empty() && beforeNextPage) beforeNextPage();
    co_return hours.at(token);
  }
  Store& usageObjects() { return *this; }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token) {
    bounds.push_back(prefix);
    if (beforeBound) beforeBound();
    if (lookup) co_return co_await lookup(std::move(prefix), limit, std::move(token));
    ObjectListingPage page;
    if (prefix == usageRetentionPrefix("departed") && !sealed.empty()) page.objects.push_back({prefix + sealed});
    co_return page;
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    auto parsed = parseKey(name);
    check(parsed && std::holds_alternative<HourlyUsageKey>(*parsed), "expected exact hour key");
    auto& id = std::get<HourlyUsageKey>(*parsed);
    if (id.hour == sealOnRead) sealed = sealOnRead;
    rereads.push_back(id);
    if (pauseReread) co_await *pauseReread;
    if (!exact || id.hour == absentHour) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    co_return ObjectResponse{200, nodeUsageHourJson(*exact)};
  }
  kj::Promise<std::optional<LegacyUsageProof>> legacyProof(HourlyUsageKey key, std::string id) {
    proofs.push_back(id);
    if (!sealOnProof.empty()) sealed = sealOnProof;
    if (id == unproven) co_return std::nullopt;
    if (id == "x" && proof) co_return proof;
    co_return LegacyUsageProof{std::move(key), std::move(id), LegacyUsageProof::OrderedPublication{}};
  }
  kj::Promise<void> checkWriter() {
    ++checks;
    if (!writable) failStorage("writer disabled");
    return kj::READY_NOW;
  }
  kj::Promise<void> publishCurrent(ManifestKey hint) {
    hints.push_back(std::move(hint));
    return kj::READY_NOW;
  }
  kj::Promise<std::string> repair(std::string id, std::string token, uint32_t limit) {
    if (id == DEFAULT_TENANT) {
      check(token.empty(), "continued a system repair");
      co_await checkWriter();
      co_await publishCurrent(ManifestKey{id, views.at(id).revision});
      co_return std::string();
    }
    check(limit == 2, "wrong repair page size");
    work.push_back("repair/" + id + "/" + token);
    co_return token.empty() ? "more" : "";
  }
  kj::Promise<void> prune(std::string id, uint64_t keep) {
    check(keep == 2, "wrong retained revision count");
    work.push_back("prune/" + id);
    if (pruning) pruning(id);
    return kj::READY_NOW;
  }
  kj::Promise<std::string> sweep(std::string id, std::string token, uint32_t limit) {
    check(limit == 2, "wrong sweep page size");
    work.push_back("sweep/" + id + "/" + token);
    if (id == "a" && closeAfterSweep) views.at(id).status = "deleting";
    co_return token.empty() ? "more" : "";
  }
  kj::Promise<std::optional<StoredCode>> fetch(CodeKey ref) {
    auto name = key(ref);
    check(ref.tenantId == "a" && ObjectStore::stateKey(name, false), "unrelated object lookup");
    ++fetches[name];
    if (!objects.contains(name)) co_return std::nullopt;
    co_return StoredCode{objects.at(name), 1};
  }
  kj::Promise<std::optional<uint64_t>> ageMs(Key name) {
    ages.push_back(std::move(name));
    if (pause) co_await *std::exchange(pause, nullptr);
    co_return 37;
  }
  void reportUnreferenced(CodeKey candidate, uint64_t age) {
    reports.emplace_back(std::move(candidate), age);
  }
};

struct Pass {
  BucketInventory<Store, Store, Store> source;
  TenantInventory inventory{source, 2};
  explicit Pass(Store& s, size_t slots = 65536): source(s, s, s, slots) {}
};

void pages(kj::WaitScope& wait) {
  Store s;
  s.views["a"].outbound = TenantOutbound{"aa/policy", "check"};
  Pass trial(s);
  auto result = trial.inventory.trial(TenantScope{"a"}, "a").wait(wait);
  check(result.provider && result.provider->tenantId == "aa" && s.visits.empty() &&
      s.reads == std::vector<std::string>{"a", "aa", "a"}, "trial read scope or final check");
  s.reads.clear();
  s.pages = {{"", {{}, "A"}}, {"A", {{}, "B"}}, {"B", {{"aa"}, "A"}}};
  s.expected = "a";
  s.hours = {{"", {{}, {}, "A"}}, {"A", {{}, {}, "B"}}, {"B", {{}, {}, "A"}}};
  // Exercise the adapter before the consumer's independent cursor check.
  Pass bad(s);
  for (auto token: {"", "A"}) bad.source.list(token, 2).wait(wait);
  rejected(wait, bad.source.list("B", 2));
  Pass repeated(s);
  rejected(wait, repeated.source.usage("a", "", 2));
  check(s.reads.empty() && s.visits.size() == 6, "processed an invalid inventory page");

  Pass resumed(s);
  resumed.source.list("A", 2).wait(wait);
  rejected(wait, resumed.source.list("B", 2));
  check(s.visits.size() == 8, "advanced a resumed listing past its starting token");

  NodeUsageHour hour{"departed", "2026-01-01T00", 1, {{"a", {7}}, {"aa", {8}}}};
  s.hours["B"] = {{hour}, {}, ""};
  s.views.erase("a");
  Pass history(s);
  history.source.list("", 2).wait(wait);
  unsigned rows = 0;
  history.inventory.history(TenantScope{"a"}, "a", [&](const NodeUsageHour& row) {
    check(row.tenants.size() == 1 && row.tenants.at("a").requests == 7, "mixed tenant usage");
    ++rows;
    return kj::READY_NOW;
  }).wait(wait);
  history.source.list("A", 2).wait(wait);
  check(rows == 1 && s.reads.empty(), "usage required a live tenant");
}

void usage(kj::WaitScope& wait) {
  const std::string h = "2026-01-01T05", next = "2026-01-01T06";
  NodeUsageHour old{"departed", h, 1, {{"x", {5}}, {"y", {4}}}};
  RawUsage::Row lower{{"departed", h, "x"}, 1, {6}}, higher{lower.id, 2, {7}};
  Store s;
  using Totals = std::map<std::string, uint64_t>;
  Totals sums;
  unsigned delivered = 0;
  auto sink = [&](const NodeUsageHour& hour) {
    ++delivered;
    for (auto& [name, counts]: hour.tenants) sums[name] += counts.requests;
    return kj::READY_NOW;
  };
  auto read = [&](std::optional<std::string> filter = {}, bool failed = false) {
    delivered = 0;
    sums.clear();
    s.marks.clear();
    s.visits.clear();
    s.rereads.clear();
    s.proofs.clear();
    s.bounds.clear();
    s.expected = filter;
    Pass pass(s);
    InventoryAccess who = filter ? InventoryAccess(TenantScope{*filter}) : InventoryAccess(InventoryAdmin{});
    auto scan = pass.inventory.history(who, filter, sink);
    if (failed) {
      rejected(wait, std::move(scan));
      check(!delivered && s.marks.empty(), "delivered part of a failed page");
    } else {
      scan.wait(wait);
    }
  };
  auto missing = [&](std::string tenant, Totals proven) {
    read();
    check(s.marks == Store::Marks{{{"departed", h}, tenant}} && sums == proven && delivered == 1,
        "lost a proven sibling or counted an unproven tenant");
    read(tenant);
    check(s.marks == Store::Marks{{{"departed", h}, tenant}} && sums.empty() && !delivered,
        "a scoped hour without proof became empty, zero or complete");
  };
  std::array<RawUsage, 3> raw{{{{old}, {}, {}}, {{}, {lower}, {}}, {{}, {higher}, {}}}};
  std::array order{0, 1, 2};
  s.sealed = h;
  do {
    for (bool gap: {false, true}) {
      s.hours.clear();
      std::string token;
      for (int n: order) {
        auto& page = s.hours[token] = raw[n];
        if (n == order.back()) break;
        token = page.next = "p" + std::to_string(n);
        if (gap) token = s.hours[token].next = "empty" + token;
      }
      read();
      check(delivered == 1 && sums == Totals{{"x", 7}, {"y", 4}}, "summed absolute replacements");
      check(s.proofs == std::vector<std::string>{"y"}, "wrong legacy proof scope");
      read("x");
      check(delivered == 1 && sums == Totals{{"x", 7}}, "filtered replacement");
    }
  } while (std::next_permutation(order.begin(), order.end()));

  // An old 5 landed after acknowledgement of 7. Retirement removed the
  // writer, not its independent record. Never infer proof from the GET.
  s.hours = {{"", {{old}, {}, ""}}};
  s.proof = LegacyUsageProof{{"departed", h}, "x", UsageCounts{7}};
  missing("x", {{"y", 4}});
  s.proof->evidence = UsageCounts{5};
  read();
  check(sums == Totals{{"x", 5}, {"y", 4}} && s.marks.empty(), "ignored matching acknowledged total");
  for (auto proof: {LegacyUsageProof{{"other", h}, "x", UsageCounts{5}},
      LegacyUsageProof{{"departed", next}, "x", UsageCounts{5}},
      LegacyUsageProof{{"departed", h}, "y", UsageCounts{5}},
      LegacyUsageProof{{"departed", h}, "x", UsageCounts{5, 1}},
      LegacyUsageProof{{"departed", h}, "x", {}}}) {
    s.proof = proof;
    missing("x", {{"y", 4}});
  }
  s.proof.reset();
  s.unproven = "x";
  missing("x", {{"y", 4}});
  s.sealOnProof = next;
  read();
  check(!delivered && s.proofs.size() == 2 && s.marks.empty(), "checked expiry before proof");
  s.sealOnProof.clear();
  s.sealed = h;
  s.hours[""].rows = {higher};
  s.unproven = "y";
  missing("y", {{"x", 7}});
  read("x");
  check(sums == Totals{{"x", 7}} && s.proofs.empty() && s.marks.empty(), "replacement required unrelated proof");
  s.unproven.clear();

  // The first page returned X=6. A sweep seals the hour and removes
  // X=7 before the second page. Neither X=6 nor legacy Y=4 may escape.
  s.hours = {{"", {{old}, {lower}, "A"}}, {"A", {{}, {higher}, ""}}};
  s.beforeNextPage = [&] {
    s.sealed = next;
    s.hours.at("A").rows.clear();
  };
  read();
  check(s.visits == std::vector<std::string>{"", "A"} && s.hours.at("A").rows.empty() &&
      !delivered, "published an expired partial hour");
  s.beforeNextPage = {};
  s.beforeBound = [&] {
    check(s.visits.size() == 2, "checked retention before the last page");
    failStorage("retention unavailable");
  };
  read({}, true);
  s.beforeBound = {};
  s.sealed = h;

  s.hours = {{"", {{old}, {}, "A"}}, {"A", {{old}, {}, ""}}};
  read();
  check(sums == Totals{{"x", 5}, {"y", 4}} && s.rereads.empty(), "identical legacy observations");
  s.hours["A"].legacy[0].tenants.at("x").logLines = 1;
  {
    auto gate = kj::newPromiseAndFulfiller<void>();
    s.exact = old;
    s.pauseReread = &gate.promise;
    s.visits.clear();
    s.bounds.clear();
    s.proofs.clear();
    delivered = 0;
    Pass pass(s);
    auto reading = pass.inventory.history(InventoryAdmin{}, {}, sink);
    check(!reading.poll(wait) && s.visits.size() == 2 && s.rereads.size() == 1 &&
        s.bounds.empty() && s.proofs.empty() && !delivered, "read retention before the tied GET finished");
    s.sealed = next;
    gate.fulfiller->fulfill();
    reading.wait(wait);
    check(!delivered && s.bounds == std::vector{usageRetentionPrefix(old.nodeId)}, "missed seal during tied GET");
    s.pauseReread = nullptr;
    s.sealed = h;
  }
  for (bool reverse: {false, true}) {
    if (reverse) std::swap(s.hours[""].legacy, s.hours["A"].legacy);
    s.exact = old;
    s.exact->tenants.at("x").requests = 9;
    read();
    check(s.rereads == std::vector<HourlyUsageKey>{{"departed", h}} &&
        sums == Totals{{"x", 9}, {"y", 4}}, "legacy conflict resolved by page order");
    s.unproven = "x";
    missing("x", {{"y", 4}});
    read("y");
    check(s.rereads.empty() && sums == Totals{{"y", 4}}, "sibling required another tenant's proof");
    s.unproven.clear();
    s.exact->nodeId = "other";
    read({}, true);
    s.exact->nodeId = old.nodeId;
    s.exact->hour = next;
    read({}, true);
    s.exact->hour = h;
    s.exact->tenants.erase("x");
    missing("x", {{"y", 4}});
    s.exact.reset();
    missing("x", {{"y", 4}});
    s.hours["A"].rows = {higher};
    s.unproven = "x";
    read();
    check(s.rereads.empty() && sums == Totals{{"x", 7}, {"y", 4}}, "replacement did not resolve tie");
    s.unproven.clear();
    s.hours["A"].rows.clear();
  }
  s.hours["A"].legacy[0].updatedAtUnixMs = 2;
  s.hours["A"].legacy[0].tenants.at("x").requests = 3;
  read();
  check(sums.at("x") == 3 && s.rereads.empty(), "latest legacy value lost");
  s.hours["A"].next = "missing";
  read({}, true);
  s.hours = {{"", {{old, old}, {}, ""}}};
  read({}, true);
  s.hours = {{"", {{old}, {lower, higher}, ""}}};
  read({}, true);
  s.hours = {{"", {{old}, {}, ""}}};
  s.hours[""].legacy[0].hour = "bad";
  read({}, true);
  s.hours = {{"", {{old}, {}, ""}}};
  s.sealed = "not-a-cutoff";
  read({}, true);
  s.sealed.clear();
  s.unproven = "x";
  missing("x", {{"y", 4}});
  s.unproven.clear();
  lower.counts.requests = 12;
  s.hours = {{"", {{}, {higher, lower}, ""}}};
  read();
  check(sums == Totals{{"x", 7}}, "selected maximum count or last row");
  s.hours[""].rows.back().revision = 2;
  read({}, true);
  s.hours[""].rows.back().revision = 0;
  read({}, true);

  // A sweep seals the first hour after its legacy value was read.
  auto kept = old;
  kept.hour = next;
  s.hours = {{"", {{old}, {}, "A"}}, {"A", {{kept}, {}, ""}}};
  s.beforeNextPage = [&] { s.sealed = next; };
  read();
  check(delivered == 1 && sums.at("x") == 5, "missed seal or dropped cutoff hour");
  s.sealed.clear();
  s.beforeNextPage = {};
  auto tied = kept;
  tied.tenants.at("x").requests = 13;
  s.hours["A"].next = "B";
  s.hours["B"] = {{tied}, {}, ""};
  s.sealOnRead = next;
  s.exact = tied;
  read();
  check(delivered == 1 && sums.at("x") == 13, "published earlier hour across seal during reread");

  // The first tie has no matching reread. Only the second reread moves
  // the bound past it. Until then we cannot judge the earlier conflict.
  auto stale = old;
  stale.tenants.at("x").requests = 8;
  s.sealed = h;
  s.hours[""].next = "stale";
  s.hours["stale"] = {{stale}, {}, "A"};
  // A reply for the wrong hour fails the query even if the hour has
  // expired. Only a confirmed miss can wait for the final bound.
  s.sealed = next;
  read({}, true);
  check(s.rereads.size() == 1 && s.bounds.empty(), "kept reading after a failed exact GET");
  s.sealed = h;
  s.absentHour = h;
  s.beforeBound = [&] {
    check(s.rereads.size() == 2, "checked retention before the final reread");
  };
  read();
  check(s.rereads == std::vector<HourlyUsageKey>{{"departed", h}, {"departed", next}} &&
      delivered == 1 && sums == Totals{{"x", 13}, {"y", 4}}, "rejected a tie in an expired hour");
  check(s.bounds == std::vector{usageRetentionPrefix("departed")}, "relisted retention per hour");
  s.absentHour.clear();

  auto neighbor = old;
  neighbor.nodeId = "neighbor";
  s.beforeBound = {};
  s.hours = {{"", {{old}, {}, "A"}}, {"A", {{neighbor}, {}, ""}}};
  read();
  check(s.bounds == std::vector{usageRetentionPrefix("departed"), usageRetentionPrefix("neighbor")} &&
      delivered == 1 && sums == Totals{{"x", 5}, {"y", 4}}, "shared retention across nodes");

  s.sealed.clear();
  auto peer = higher;
  peer.id.node = "neighbor";
  s.hours["A"] = {{}, {peer}, ""};
  for (bool reverse: {false, true}) {
    if (reverse) {
      std::swap(s.hours[""].legacy, s.hours["A"].legacy);
      std::swap(s.hours[""].rows, s.hours["A"].rows);
    }
    s.unproven = "x";
    read("x");
    check(s.marks == Store::Marks{{{"departed", h}, "x"}} && delivered == 1 && sums == Totals{{"x", 7}},
        "lost an independent node's proven 7");
    s.unproven.clear();
    read("x");
    check(s.marks.empty() && delivered == 2 && sums == Totals{{"x", 12}},
        "missed the second proof or retained a stale mark");
  }
  s.unproven = "x";
  s.beforeBound = [&] {
    if (s.bounds.size() == 2) failStorage("second bound unavailable");
  };
  read("x", true);
  s.beforeBound = {};
  old.tenants.erase("y");
  s.hours = {{"", {{old}, {}, ""}}};
  read();
  check(!delivered && s.marks == Store::Marks{{{"departed", h}, "x"}},
      "an unavailable hour reached the summing visitor");
}

struct UsageObjects {
  std::map<std::string, std::string> data;
  std::vector<std::string> reads, listings, repeated;
  std::map<std::string, unsigned> starts;
  std::function<void(const std::string&)> beforeGet;
  std::string broken, missing, cycle, wrong, sealAfter, ambiguous;
  // `directories` lists as the bundled store does: one directory at a
  // time, so `acme/` before `acme-staging/`, with the client's order check.
  bool reverse = false, directories = false;

  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token,
      std::string delimiter = {}) {
    listings.push_back(prefix);
    if (token.empty()) ++starts[prefix];
    if (prefix == cycle) {
      repeated.push_back(token);
      check(repeated.size() <= 3, "usage scan followed a cycle");
      co_return ObjectListingPage{{}, {}, token == "A" ? "B" : "A"};
    }
    if (prefix == nodesPrefix()) {
      check(delimiter == "/" && limit == 1000, "did not discover node prefixes");
      if (token.empty()) co_return ObjectListingPage{{}, {nodePrefix("a")}, "next"};
      check(token == "next", "wrong node continuation");
      co_return ObjectListingPage{{}, {nodePrefix("departed"), nodePrefix("sealed")}};
    }
    auto order = [&](std::string name) {
      if (directories) std::replace(name.begin(), name.end(), '/', '\x01');
      return name;
    };
    ObjectListingPage page;
    if (!delimiter.empty()) {
      check(delimiter == "/" && prefix.ends_with("/usage-rows/"), "unexpected usage grouping");
      for (const auto& [name, bytes]: data) {
        if (!name.starts_with(prefix)) continue;
        auto group = name.substr(0, name.find('/', prefix.size()) + 1);
        if (std::find(page.commonPrefixes.begin(), page.commonPrefixes.end(), group) == page.commonPrefixes.end())
          page.commonPrefixes.push_back(std::move(group));
      }
      auto& groups = page.commonPrefixes;
      std::sort(groups.begin(), groups.end(), [&](const auto& a, const auto& b) { return order(a) < order(b); });
      auto offset = token.empty() ? 0 : std::stoul(token);
      check(offset < groups.size() || groups.empty(), "wrong tenant continuation");
      groups.erase(groups.begin(), groups.begin() + std::min(offset, groups.size()));
      if (groups.size() > limit) {
        groups.resize(limit);
        page.nextToken = std::to_string(offset + limit);
      }
      co_return page;
    }
    if (prefix == wrong) page.objects.push_back({key(UsageRowKey{"a", "y", "2026-01-01T05", 1})});
    for (const auto& [name, bytes]: data) {
      if (name.starts_with(prefix)) page.objects.push_back({name});
    }
    if (reverse) std::reverse(page.objects.begin(), page.objects.end());
    if (directories) {
      std::sort(page.objects.begin(), page.objects.end(),
          [&](const auto& a, const auto& b) { return order(a.key) < order(b.key); });
      for (size_t i = 1; i < page.objects.size(); ++i)
        requireStorage(page.objects[i - 1].key < page.objects[i].key, "invalid or unordered object page entry");
    }
    if (page.objects.size() > limit) {
      auto offset = token.empty() ? 0 : std::stoul(token);
      check(offset < page.objects.size(), "wrong row continuation");
      auto count = std::min<size_t>(limit, page.objects.size() - offset);
      if (offset + count < page.objects.size()) page.nextToken = std::to_string(offset + count);
      page.objects.erase(page.objects.begin(), page.objects.begin() + offset);
      page.objects.resize(count);
    }
    co_return page;
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    reads.push_back(name);
    if (beforeGet) beforeGet(name);
    if (name == ambiguous) co_return ObjectResponse{404, {}};
    if (!sealAfter.empty() && name == missing) data[sealAfter] = "{}";
    if (name == broken) co_return ObjectResponse{503, {}};
    if (name == missing || !data.contains(name)) co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    co_return ObjectResponse{200, data.at(name)};
  }
};

void objectHistory(kj::WaitScope& wait) {
  const std::string hour = "2026-01-01T05", later = "2026-01-01T06";
  auto from = usageHourStartMs(hour);
  UsageObjects objects;
  fixture::Rig rig;
  Store reports;
  BucketInventoryStorage storage(objects, rig.storage, reports);
  auto read = [&](bool all = false, int limit = 1) {
    objects.reads.clear();
    objects.listings.clear();
    objects.starts.clear();
    objects.repeated.clear();
    BucketInventory source(storage, rig.names.tenants, reports);
    auto access = all ? InventoryAccess(InventoryAdmin{}) : InventoryAccess(TenantScope{"x"});
    auto tenant = all ? std::optional<std::string>() : std::optional<std::string>("x");
    return source.usageAnswer(access, tenant, from, from + 3600000, {}, limit, UsageView::TOTAL).wait(wait);
  };
  auto verify = [&](int requests, bool complete, bool all = false) {
    auto reply = read(all, all ? 10 : 1);
    check(reply.status == 200 && reply.body.find("\"requests\":" + std::to_string(requests) + ",") != reply.body.npos &&
        reply.body.find(complete ? "\"complete\":true" : "\"complete\":false") != reply.body.npos,
        "wrong object-backed usage total");
  };
  auto unavailable = [&] {
    auto reply = read(false, 10);
    check(reply.status == 503 && reply.code == "STORAGE_UNAVAILABLE" && reply.body.empty(),
        "incomplete object scan leaked a total");
  };
  UsageRowKey one{"a", "x", hour, 1}, two{"a", "x", hour, 2}, other{"a", "y", hour, 1};
  UsageRowKey retired{"departed", "x", hour, 1};
  auto outside = key(UsageRowKey{"departed", "x", later, 1});
  auto share = usageRevisionsPrefix("a", "x", hour);
  auto& data = objects.data;
  data[key(one)] = encodeUsageRecord(one, {5});
  data[key(two)] = encodeUsageRecord(two, {7});
  data[key(other)] = encodeUsageRecord(other, {11});
  data[key(retired)] = encodeUsageRecord(retired, {4});
  data[outside] = "outside requested range";
  for (bool reverse: {false, true}) {
    objects.reverse = reverse;
    verify(11, true);
    check(objects.reads == std::vector{key(two), key(retired)} &&
        std::count(objects.listings.begin(), objects.listings.end(), usageRowsPrefix("a", "x")) > 1,
        "read a superseded, out-of-scope or out-of-range row");
    verify(22, true, true);
  }
  data[key(UsageRetentionKey{"sealed", later})] = "{}";
  verify(11, false);
  data.erase(key(UsageRetentionKey{"sealed", later}));
  for (const auto& id: {two, retired}) {
    objects.broken = key(id);
    unavailable();
    check(!objects.starts[usageRevisionsPrefix(id.nodeId, id.tenantId, id.hour)],
        "retried a failed GET");
  }
  objects.broken.clear();
  objects.ambiguous = key(two);
  unavailable();
  check(!objects.starts[share], "retried an unconfirmed miss");
  objects.ambiguous.clear();
  for (const auto& name: {key(two), key(retired)}) {
    objects.missing = name;
    unavailable();
  }
  for (bool reverse: {false, true}) {
    objects.reverse = reverse;
    objects.missing = key(one);
    verify(11, true);
    objects.missing = key(two);
    objects.sealAfter = key(UsageRetentionKey{"a", later});
    verify(4, false);
    data.erase(objects.sealAfter);
    objects.sealAfter.clear();
    unavailable();
  }
  objects.missing.clear();
  for (const auto& prefix: {nodesPrefix(), usageRowsPrefix("departed", "x"), usageRowsPrefix("a", "x")}) {
    objects.cycle = prefix;
    unavailable();
    check(objects.repeated == std::vector<std::string>{"", "A", "B"}, "did not stop on first repeated page");
  }
  objects.cycle.clear();
  objects.wrong = usageRowsPrefix("a", "x");
  unavailable();
  objects.wrong.clear();
  data[key(two)] = data[key(one)];
  unavailable();
  check(!objects.starts[share], "retried a corrupt row");
  data[key(two)] = encodeUsageRecord(two, {7});
  data[key(UsageRowKey{"a", "x", later, 1})] = "outside requested range";
  auto reply = read(false, 10);
  check(reply.status == 200 && reply.body.find("\"requests\":11,") != reply.body.npos,
      "read a replacement outside the range");
  data.erase(key(UsageRowKey{"a", "x", later, 1}));
  verify(11, true);
}

// Force each prune between the listing and its GET. The earlier node's
// result has already reached the visitor when the second node races.
void prunedRows(kj::WaitScope& wait) {
  const std::string hour = "2026-01-01T05", next = "2026-01-01T06";
  const std::string earlier = "2026-01-01T04";
  const auto from = usageHourStartMs(earlier);
  const auto prefix = usageRevisionsPrefix("departed", "x", hour);
  const auto seal = key(UsageRetentionKey{"departed", next});
  UsageRowKey peer{"a", "x", earlier, 1};
  auto row = [&](uint64_t revision) { return UsageRowKey{"departed", "x", hour, revision}; };
  fixture::Rig rig;
  Store reports;
  UsageObjects objects;
  auto& data = objects.data;
  auto publish = [&](uint64_t revision) {
    data[key(row(revision))] = encodeUsageRecord(row(revision), {revision});
  };
  auto reset = [&] {
    objects = {};
    data[key(peer)] = encodeUsageRecord(peer, {4});
    publish(6);
  };
  auto read = [&] {
    BucketInventoryStorage storage(objects, rig.storage, reports);
    BucketInventory source(storage, rig.names.tenants, reports);
    return source.usageAnswer(TenantScope{"x"}, "x", from, usageHourStartMs(next), {}, 1).wait(wait);
  };
  auto failed = [](const ApiAnswer& answer) {
    check(answer.status == 503 && answer.code == "STORAGE_UNAVAILABLE" && answer.body.empty(),
        "returned an earlier hour or subtotal on unresolved usage");
  };
  auto delivered = [&](const ApiAnswer& answer, uint64_t first, uint64_t latest = 0) {
    check(answer.status == 200, "lost retained usage");
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(answer.body.data(), answer.body.size()), root);
    auto rows = json::field(root, "rows").getArray();
    check(rows.size() == (latest ? 2 : 1) && json::text(rows[0], "hour") == earlier &&
        json::field(rows[0], "requests").getNumber() == first, "lost the independent hour");
    if (latest) check(json::text(rows[1], "hour") == hour && json::field(rows[1], "requests").getNumber() == latest,
        "counted a stale revision");
    check(json::field(json::field(root, "total"), "requests").getNumber() == first + latest,
        "summed the wrong revisions");
  };
  for (bool expired: {false, true}) {
    for (unsigned misses: {1, 2, 3}) {
      reset();
      uint64_t revision = 6;
      objects.beforeGet = [&](const auto& name) {
        if (name == key(peer)) return;
        check(name == key(row(revision)), "read a lower revision");
        if (revision == 6 + misses) return;
        publish(++revision);
        data.erase(name);
        if (expired && revision == 6 + misses) data[seal] = "{}";
      };
      auto answer = read();
      check(objects.starts[prefix] == std::min(misses, 2u) && objects.reads.size() == 2 + std::min(misses, 2u) &&
          objects.starts[usageRetentionPrefix("departed")] == 1, "wrong retry budget or missing final seal");
      if (expired) delivered(answer, 4);
      else if (misses == 3) failed(answer);
      else delivered(answer, 4, 6 + misses);
    }
  }

  for (bool reverse: {false, true}) {
    reset();
    objects.reverse = reverse;
    publish(5);
    objects.beforeGet = [&](const auto& name) {
      if (name == key(row(6))) {
        publish(10);
        data.erase(name);
      }
    };
    delivered(read(), 4, 10);
    check(objects.starts[prefix] == 1 && std::count(objects.listings.begin(), objects.listings.end(), prefix) == 2 &&
        objects.reads == std::vector{key(peer), key(row(6)), key(row(10))}, "ignored a fresh revision page");
  }
  // Each share can race twice, even on the same request. In particular
  // the first batch must not spend any of the deferred share's budget.
  reset();
  objects.beforeGet = [&](const auto& name) {
    auto parsed = std::get<UsageRowKey>(*parseKey(name));
    if (parsed.nodeId == peer.nodeId && parsed.revision < 3) {
      ++parsed.revision;
      data[key(parsed)] = encodeUsageRecord(parsed, {3 + parsed.revision});
      data.erase(name);
    } else if (parsed.nodeId == "departed" && parsed.revision < 8) {
      publish(parsed.revision + 1);
      data.erase(name);
    }
  };
  delivered(read(), 6, 8);
  check(objects.starts[usageRevisionsPrefix("a", "x", earlier)] == 2 && objects.starts[prefix] == 2,
      "shared a retry budget across shares");

  for (bool lower: {false, true}) {
    reset();
    objects.beforeGet = [&](const auto& name) {
      if (name == key(row(6))) {
        data.erase(name);
        if (lower) publish(5);
      }
    };
    failed(read());
    check(objects.starts[prefix] == 1 && objects.reads == std::vector{key(peer), key(row(6))},
        "an empty or regressing listing allowed a fallback");
  }
  reset();
  objects.beforeGet = [&](const auto& name) {
    if (name == key(row(6))) {
      data.erase(name);
      data[seal] = "{}";
    }
  };
  delivered(read(), 4);
  check(objects.starts[prefix] == 1, "empty listing skipped the final seal");

  reset();
  objects.missing = key(row(6));
  objects.cycle = prefix;
  objects.sealAfter = seal;
  failed(read());
  check(objects.repeated == std::vector<std::string>{"", "A", "B"}, "continued a cyclic fresh listing");
}

// Batches limit the selection, not a node's retention or retry scope.
void usageReadOrder(kj::WaitScope& wait) {
  const std::string first = "2026-01-01T05", second = "2026-01-01T06";
  const auto from = usageHourStartMs(first);
  const auto marker = key(UsageRetentionKey{"a", second});
  const auto retention = usageRetentionPrefix("a");
  fixture::Rig rig;
  Store reports;
  UsageObjects objects;
  auto& data = objects.data;
  auto put = [&](UsageRowKey row, uint64_t count) {
    data[key(row)] = encodeUsageRecord(row, {count});
  };
  auto read = [&] {
    BucketInventoryStorage storage(objects, rig.storage, reports);
    BucketInventory source(storage, rig.names.tenants, reports);
    return source.usageAnswer(InventoryAdmin{}, {}, from, from + 7200000, {}, 1).wait(wait);
  };
  auto verify = [](const ApiAnswer& result, const std::string& hour, std::map<std::string, unsigned> expected) {
    check(result.status == 200, "usage read failed");
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(result.body.data(), result.body.size()), root);
    auto rows = json::field(root, "rows").getArray();
    check(rows.size() == expected.size(), "returned a sealed hour or lost a retained share");
    unsigned requests = 0;
    for (auto row: rows) {
      auto it = expected.find(json::text(row, "tenant"));
      check(it != expected.end() && json::text(row, "hour") == hour && json::boolean(row, "complete") &&
          json::field(row, "requests").getNumber() == it->second, "wrong retained share");
      requests += it->second;
      expected.erase(it);
    }
    auto sum = json::field(root, "total");
    check(json::field(sum, "requests").getNumber() == requests && json::boolean(sum, "complete"),
        "wrong retained total");
  };

  // Each tenant has its own two fresh listings even in the same hour.
  put({"a", "x", first, 1}, 5);
  put({"a", "y", first, 1}, 15);
  objects.beforeGet = [&](const auto& name) {
    auto row = std::get<UsageRowKey>(*parseKey(name));
    if (row.revision == 3) return;
    ++row.revision;
    put(row, (row.tenantId == "x" ? 4 : 14) + row.revision);
    data.erase(name);
  };
  verify(read(), first, {{"x", 7}, {"y", 17}});
  for (auto tenant: {"x", "y"}) check(objects.starts[usageRevisionsPrefix("a", tenant, first)] == 2,
      "shared the fresh listing budget between tenants");

  // The last exact read fails as the cleaner seals its hour. Even a
  // successful earlier batch must not escape as a partial result.
  objects = {};
  put({"a", "x", first, 1}, 4);
  put({"departed", "x", first, 6}, 6);
  objects.beforeGet = [&](const auto& name) {
    auto row = std::get<UsageRowKey>(*parseKey(name));
    if (row.nodeId == "a") return;
    if (row.revision == 8) {
      data[key(UsageRetentionKey{"departed", second})] = "{}";
      objects.broken = name;
      return;
    }
    ++row.revision;
    put(row, row.revision);
    data.erase(name);
  };
  auto failed = read();
  check(!objects.broken.empty() && objects.starts[usageRevisionsPrefix("departed", "x", first)] == 2 &&
      failed.status == 503 && failed.code == "STORAGE_UNAVAILABLE" && failed.body.empty(),
      "a later seal hid a failed read or exposed a subtotal");

  // One hour per batch. The seal advances during the final reread of
  // the second hour, after the first hour has already been selected.
  objects = {};
  UsageRowKey old{"a", "x", first, 5}, stale{"a", "x", second, 7}, fresh{"a", "x", second, 8};
  put(old, 5);
  put(stale, 7);
  objects.beforeGet = [&](const auto& name) {
    if (name == key(stale)) {
      put(fresh, 8);
      data.erase(name);
    }
    if (name == key(fresh)) data[marker] = "{}";
  };
  verify(read(), second, {{"x", 8}});
  check(objects.reads == std::vector{key(old), key(stale), key(fresh)} &&
      objects.starts[usageRowsPrefix("a")] == 2 && objects.starts[retention] == 1,
      "checked retention before finishing the node's rereads");

  // A complete node can fill several response pages. Deliver those
  // pages from the one checked selection, with the original scope.
  objects = {};
  put(old, 5);
  put(fresh, 8);
  UsageRowKey third{"a", "x", "2026-01-01T07", 1};
  put(third, 9);
  put({"departed", "x", first, 1}, 11);
  BucketInventoryStorage storage(objects, rig.storage, reports);
  BucketInventory source(storage, rig.names.tenants, reports);
  auto one = source.usage("x", {}, 1).wait(wait);
  check(one.hours.size() == 1 && one.hours[0].hour == first && !one.continuation.empty() &&
      objects.reads == std::vector{key(old), key(fresh), key(third)} && objects.starts[retention] == 1,
      "published a split node too early or exceeded the page limit");
  rejected(wait, source.usage("y", one.continuation, 1));
  rejected(wait, source.usage("x", "other", 1));
  data.erase(key(fresh));
  auto two = source.usage("x", one.continuation, 1).wait(wait);
  check(two.hours.size() == 1 && two.hours[0].tenants.at("x").requests == 8 &&
      objects.reads.size() == 3 && !two.continuation.empty(), "reread buffered output");
  auto three = source.usage("x", two.continuation, 1).wait(wait);
  check(three.hours.size() == 1 && three.hours[0].hour == third.hour && !three.continuation.empty(),
      "dropped an intermediate batch");
  // A later append cannot reopen the completed node on the next scan.
  put({"a", "x", "2026-01-01T08", 1}, 12);
  auto last = source.usage("x", three.continuation, 1).wait(wait);
  check(last.hours.size() == 1 && last.hours[0].nodeId == "departed" && last.continuation.empty() &&
      objects.starts[retention] == 1, "lost the next node after buffered output");
}

// Decision 174: tenants `acme` and `acme-staging` with rows on one node, on
// a store that lists directory by directory. The query of every tenant
// counts both.
void tenantPrefixes(kj::WaitScope& wait) {
  const std::string hour = "2026-01-01T05";
  const auto from = usageHourStartMs(hour);
  fixture::Rig rig;
  Store reports;
  UsageObjects objects;
  objects.directories = true;
  for (const auto& [tenant, count]: {std::pair<std::string, uint64_t>{"acme", 5}, {"acme-staging", 7}}) {
    UsageRowKey row{"a", tenant, hour, 1};
    objects.data[key(row)] = encodeUsageRecord(row, {count});
  }
  BucketInventoryStorage storage(objects, rig.storage, reports);
  BucketInventory source(storage, rig.names.tenants, reports);
  auto reply = source.usageAnswer(InventoryAdmin{}, {}, from, from + 3600000, {}, 10).wait(wait);
  check(reply.status == 200, "the query of every tenant failed");
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(reply.body.data(), reply.body.size()), root);
  std::map<std::string, double> rows;
  for (auto row: json::field(root, "rows").getArray()) rows[json::text(row, "tenant")] = json::field(row, "requests").getNumber();
  check(rows == std::map<std::string, double>{{"acme", 5}, {"acme-staging", 7}} &&
      json::field(json::field(root, "total"), "requests").getNumber() == 12, "lost a tenant of the node");
}

void exactUsage(kj::WaitScope& wait) {
  const std::string hour = "2026-01-01T05", next = "2026-01-01T06";
  const auto from = usageHourStartMs(hour), to = from + 86400000;
  Store s;
  s.expected = "x";
  s.unproven = "x";
  RawUsage::Row a{{"a", hour, "x"}, 1, {1ull << 53, 1ull << 53, UINT64_MAX - 1}};
  RawUsage::Row b{{"b", hour, "x"}, 1, {1, 3, 1}};
  NodeUsageHour missing{"b", next, 1, {{"x", {7}}}};
  s.hours = {{"", {{}, {a}, "more"}}, {"more", {{missing}, {b}, {}}}};
  auto read = [&](UsageView view) {
    s.visits.clear();
    s.nodeTokens.clear();
    Pass pass(s);
    return pass.source.usageAnswer(TenantScope{"x"}, "x", from, to, {}, 2, view).wait(wait);
  };
  auto compare = [&] {
    auto range = read(UsageView::RANGE);
    auto day = read(UsageView::TOTAL);
    const std::string key = "\"total\":";
    const auto pos = range.body.rfind(key);
    check(range.status == 200 && day.status == 200 && pos != std::string::npos &&
        range.body.substr(pos) == key + day.body + "}", "tenant and range totals differ");
    auto detail = tenantUsageField(day);
    check(detail == ",\"usageLast24h\":" + day.body, "tenant detail changed total bytes");
    return detail;
  };
  auto detail = compare();
  check(detail.find("\"requests\":9007199254740993,") != std::string::npos &&
      detail.find("\"logLines\":9007199254740995,") != std::string::npos &&
      detail.find("\"egressBytes\":18446744073709551615,") != std::string::npos &&
      detail.find("\"complete\":false") != std::string::npos, "inexact or unmarked subtotal");
  s.hours["more"].next = "lost";
  check(tenantUsageField(read(UsageView::TOTAL)) == ",\"usageLast24h\":null", "published a partial scan");
  s.hours["more"].next.clear();
  s.hours[""].rows.clear();
  s.hours["more"].rows.clear();
  detail = compare();
  check(detail.find("\"unavailable\":true") != std::string::npos && detail.find("\"requests\"") == std::string::npos,
      "unproven usage became zero in tenant detail");
  s.hours["more"].legacy.clear();
  s.hours[""].rows.push_back({a.id, 2, {}});
  detail = compare();
  check(detail.find("\"requests\":0,") != std::string::npos &&
      detail.find("\"complete\":true") != std::string::npos, "lost a proven zero in tenant detail");
}

void rangeResponse(kj::WaitScope& wait) {
  const std::string hour = "2026-01-01T05", next = "2026-01-01T06";
  const auto from = usageHourStartMs(hour), middle = usageHourStartMs(next), to = middle + 3600000;
  Store s;
  s.expected = "x";
  s.directories = {{"", {{}, {nodePrefix("a")}, "more"}}, {"more", {{}, {nodePrefix("departed")}}}};
  auto read = [&](uint64_t start, uint64_t end) {
    s.visits.clear();
    s.bounds.clear();
    s.nodeTokens.clear();
    Pass pass(s);
    return pass.source.usageAnswer(TenantScope{"x"}, "x", start, end, {"a"}, 2).wait(wait);
  };
  auto fields = [](json::Json::Reader value, int count, bool complete) {
    check(json::field(value, "complete").isBoolean() && json::boolean(value, "complete") == complete,
        "wrong completeness in usage response");
    auto requests = json::field(value, "requests");
    if (count < 0) {
      for (auto field: {"requests", "cpuMs", "egressBytes", "logLines", "isolateMs"})
        check(json::field(value, field).isNull(), "fabricated a usage count");
      check(json::boolean(value, "unavailable") == !complete, "incorrect unavailable mark");
    } else {
      check(requests.isNumber() && requests.getNumber() == count && json::field(value, "unavailable").isNull() &&
          json::field(value, "cpuMs").getNumber() == count * 0.5 &&
          json::field(value, "isolateMs").getNumber() == count * 0.25 &&
          json::field(value, "logLines").getNumber() == count * 2 &&
          json::field(value, "egressBytes").getNumber() == count * 3,
          "incorrect sum or unavailable mark on proven counts");
    }
  };
  auto verify = [&](uint64_t start, uint64_t end, int total, bool complete,
                    std::vector<std::tuple<std::string, int, bool>> expected) {
    auto reply = read(start, end);
    check(reply.status == 200, "failed to return a completed history");
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(reply.body.data(), reply.body.size()), root);
    auto rows = json::field(root, "rows").getArray();
    check(rows.size() == expected.size() && json::text(root, "tenant") == "x", "wrong scope or rows");
    for (size_t i = 0; i < expected.size(); ++i) {
      auto& [time, count, proven] = expected[i];
      check(json::text(rows[i], "hour") == time, "wrong UTC order");
      fields(rows[i], count, proven);
    }
    fields(json::field(root, "total"), total, complete);
  };
  auto failure = [&] {
    auto reply = read(from, to);
    check(reply.status == 503 && reply.code == "STORAGE_UNAVAILABLE" && reply.body.empty(),
        "a failed history exposed a range total");
  };
  check(read(from, from).status == 400 && s.visits.empty(), "empty interval reached storage");
  check(read(from, from + 366ull * 86400000 + 1).status == 400 && s.visits.empty(), "oversize interval");
  auto counts = [](uint64_t n) { return UsageCounts{n, 2 * n, 3 * n, n * 0.5, n * 0.25}; };
  for (bool reverse: {false, true}) {
    NodeUsageHour two{"b", hour, 1, {{"x", counts(2)}}}, eight{"b", next, 1, {{"x", counts(8)}}};
    RawUsage::Row five{{"a", hour, "x"}, 1, counts(5)};
    RawUsage first{{two}, {five}, {}}, second{{eight}, {}, {}};
    s.hours = {{"", reverse ? second : first}, {"more", reverse ? first : second}};
    s.hours[""].next = "more";
    auto& h = s.hours[reverse ? "more" : ""];
    auto& later = s.hours[reverse ? "" : "more"];
    s.unproven = "x";
    verify(from, to, 5, false, {{hour, 5, false}, {next, -1, false}});
    verify(middle, to, -1, false, {{next, -1, false}});
    verify(from, middle, 5, false, {{hour, 5, false}});
    h.legacy.clear();
    verify(from, to, 5, false, {{hour, 5, true}, {next, -1, false}});
    h.legacy.push_back(two);
    later.rows.push_back({{"b", next, "x"}, 1, counts(8)});
    verify(from, to, 13, false, {{hour, 5, false}, {next, 8, true}});
    s.unproven.clear();
    verify(from, to, 15, true, {{hour, 7, true}, {next, 8, true}});
    check(s.nodeTokens == std::vector<std::string>{"", "more"} &&
        std::count(s.bounds.begin(), s.bounds.end(), usageRetentionPrefix("a")) == 1,
        "did not complete discovery or rechecked a prior observation");
    s.sealed = next;
    verify(from, to, 15, false, {{hour, 7, false}, {next, 8, true}});
    s.sealed.clear();
    later.rows.front().counts.requests = std::numeric_limits<uint64_t>::max();
    failure();
    later.rows.front().counts = counts(8);
    later.rows.front().counts.cpuMs = -1;
    failure();
    later.rows.front().counts = {};
    verify(middle, to, 0, true, {{next, 0, true}});
    // Sealing the earlier contribution entirely removes its mark.
    h.legacy.clear();
    h.rows.front().id.node = "departed";
    s.sealed = next;
    verify(from, to, 0, true, {{next, 0, true}});
    verify(from, middle, -1, true, {});
    s.sealed.clear();
    s.hours[""].next = "lost";
    failure();
    s.hours[""].next = "more";
    s.directories["more"].nextToken = "lost";
    failure();
    s.directories["more"].nextToken.clear();
    verify(from, to, 5, true, {{hour, 5, true}, {next, 0, true}});
  }
  s.directories = {{"", {{}, {}, "A"}}, {"A", {{}, {}, "B"}}, {"B", {{}, {}, "A"}}};
  failure();
  check(s.nodeTokens == std::vector<std::string>{"", "A", "B"}, "followed a repeated node token");
}

// Shared storage outlives membership, the ledger and each inventory pass.
struct Markers {
  const std::string node = "departed", five = "2026-01-01T05", six = "2026-01-01T06", seven = "2026-01-01T07";
  std::set<std::string> names;
  std::vector<std::string> visits, excluded, creates, removed;
  bool heldNow = true, lose = false, hide = false, broken = false, loop = false;
  bool loseFence = false, loseDuringList = false, later = false;
  std::string extra, boundary;
  Bucket expected = newBucket(integration::FORMAT);

  const Bucket& bucket() const { return expected; }
  bool held(const std::string& owner) const { return owner == node && heldNow; }
  kj::Promise<void> excludeBefore(std::string owner, std::string hour) {
    check(held(owner), "unfenced exclusion");
    excluded.push_back(hour);
    if (loseFence) heldNow = false;
    return kj::READY_NOW;
  }
  std::string marker(std::string hour) const { return key(UsageRetentionKey{node, hour}); }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string token) {
    check(prefix == usageRetentionPrefix(node) && limit == 1000, "wrong retention scope");
    visits.push_back(token);
    check(visits.size() < 50, "unbounded marker listing");
    ObjectListingPage result;
    if (token.empty()) result.nextToken = "A";
    else if (token == "A") {
      boundary = names.empty() ? "" : *names.begin();
      if (!boundary.empty()) result.objects.push_back({boundary});
      result.nextToken = "B";
    } else {
      check(token == "B", "wrong marker cursor");
      if (broken) failStorage("incomplete retention listing");
      for (auto& name: names) if (name > boundary) result.objects.push_back({name});
      if (!extra.empty()) result.objects.push_back({extra});
      if (loop) result.nextToken = "A";
      if (loseDuringList && !creates.empty()) heldNow = false;
    }
    co_return result;
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    check(heldNow && !excluded.empty() && marker(excluded.back()) == name &&
        bytes == formatOnlyBody(expected.format), "misdirected retention create");
    creates.push_back(name);
    if (!hide) names.insert(name);
    if (later) names.insert(marker(seven));
    if (lose) {
      auto error = storageFailure(kj::Exception::Type::DISCONNECTED, kj::str("uncertain marker creation"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    }
    co_return CreateResult{!hide, hide ? 409u : 200u};
  }
  kj::Promise<ObjectResponse> remove(std::string name) {
    check(heldNow && !names.empty() && name < *names.rbegin(), "removed the greatest marker");
    removed.push_back(name);
    names.erase(name);
    co_return ObjectResponse{204, {}};
  }
};

void retention(kj::WaitScope& wait) {
  Markers m;
  UsageRetention markers(m);
  check(markers.read(m.node).wait(wait).empty() && m.visits.size() == 3, "unproven empty bound");
  m.broken = true;
  rejected(wait, markers.prepare(m.node, m.six, m));
  check(m.creates.empty(), "created from incomplete listing");
  m.broken = false;
  m.lose = true;
  auto cutoff = markers.prepare(m.node, m.six, m).wait(wait);
  check(cutoff == m.six && m.creates == std::vector{m.marker(m.six)} && m.visits.size() == 12,
      "authorized deletion before confirmation or retried lost create");

  // The old 05 marker lands after the node has retired. A restarted
  // cleaner with a longer retention period cannot lower the confirmed 06.
  m.names.insert(m.marker(m.five));
  UsageRetention restarted(m);
  check(restarted.prepare(m.node, m.five, m).wait(wait) == m.six && m.creates.size() == 1 &&
      m.excluded == std::vector{m.six, m.six}, "reopened 05 after retirement");

  Store s;
  s.hours[""] = {{{m.node, m.five, 1, {{"x", {5}}, {"y", {4}}}}}, {}, "last"};
  s.hours["last"] = {{{m.node, m.six, 2, {{"x", {7}}, {"y", {4}}}}}, {}, ""};
  s.lookup = [&](std::string prefix, uint32_t limit, std::string token) {
    check(s.visits.size() == 2 && s.proofs.size() == 4, "listed markers before evidence");
    return m.listPage(std::move(prefix), limit, std::move(token));
  };
  std::vector<NodeUsageHour> delivered;
  auto query = [&] {
    delivered.clear();
    s.visits.clear();
    s.proofs.clear();
    Pass pass(s);
    pass.inventory.history(InventoryAdmin{}, {}, [&](const NodeUsageHour& hour) {
      delivered.push_back(hour);
      return kj::READY_NOW;
    }).wait(wait);
  };
  query();
  check(delivered.size() == 1 && delivered[0].hour == m.six &&
      delivered[0].tenants.at("x").requests == 7, "late marker lowered history bound");
  m.broken = true;
  try {
    query();
    check(false, "accepted incomplete marker listing");
  } catch (const kj::Exception& error) {
    check(isStorageFailure(error) && delivered.empty(), "incomplete marker scan delivered counts");
  }
  rejected(wait, restarted.prune(m.node, m));
  check(m.removed.empty(), "pruned on partial evidence");
  m.broken = false;
  m.loop = true;
  m.visits.clear();
  rejected(wait, restarted.read(m.node));
  check(m.visits == std::vector<std::string>{"", "A", "B"}, "missed repeated marker token");
  m.loop = false;
  m.extra = key(UsageRetentionKey{"neighbor", m.seven});
  rejected(wait, restarted.read(m.node));
  m.extra = key(HourlyUsageKey{m.node, m.seven});
  rejected(wait, restarted.read(m.node));
  m.extra.clear();
  restarted.prune(m.node, m).wait(wait);
  check(m.removed == std::vector{m.marker(m.five)} && restarted.read(m.node).wait(wait) == m.six,
      "lost greatest marker during cleanup");

  for (bool loss: {false, true}) {
    Markers absent;
    absent.hide = true;
    absent.lose = loss;
    UsageRetention unconfirmed(absent);
    rejected(wait, unconfirmed.prepare(absent.node, absent.six, absent));
    check(absent.creates.size() == 1, "repeated unconfirmed creation");
  }
  Markers racing;
  racing.later = true;
  UsageRetention competing(racing);
  check(competing.prepare(racing.node, racing.six, racing).wait(wait) == racing.seven &&
      racing.excluded == std::vector{racing.six, racing.seven}, "ignored later confirmed bound");
  for (bool duringList: {false, true}) {
    Markers lost;
    lost.loseDuringList = duringList;
    lost.loseFence = !duringList;
    UsageRetention pending(lost);
    rejected(wait, pending.prepare(lost.node, lost.six, lost));
    check(lost.creates.size() == unsigned(duringList), "publication after loss of ownership");
  }
}

void usageBudget(kj::WaitScope& wait) {
  Store s;
  NodeUsageHour a{"a", "2026-01-01T05", 1, {{"x", {5}}, {"y", {4}}}};
  auto b = a, c = a;
  b.nodeId = "b";
  c.nodeId = "c";
  RawUsage::Row replacement{{"b", a.hour, "x"}, 1, {9}};
  s.hours = {{"", {{c}, {replacement}, "A"}}, {"A", {{a}, {}, "B"}}, {"B", {{b}, {}, ""}}};
  Pass tight(s, 3);
  std::vector<std::string> names;
  tight.inventory.history(InventoryAdmin{}, std::nullopt, [&](const NodeUsageHour& hour) {
    check(hour.tenants.size() == 2 && hour.tenants.at("x").requests == (hour.nodeId == "b" ? 9u : 5u),
        "split node-hour or lost deferred replacement");
    names.push_back(hour.nodeId);
    return kj::READY_NOW;
  }).wait(wait);
  check(names == std::vector<std::string>{"a", "b", "c"} && s.visits.size() == 9, "unbounded batch");
  Pass small(s, 1);
  auto error = fixture::failed(wait, small.source.usage({}, "", 2));
  check(!isStorageFailure(error) && error.getDetail(decltype(small.source)::TENANT_REQUIRED) != kj::none,
      "wide node-hour classified as a failed store read");
  // C filled two slots before we saw A. Evicting C has to make both
  // slots available for the remaining tenants of A and B.
  Pass exactFit(s, 4);
  auto prefix = exactFit.source.usage({}, "", 2).wait(wait);
  check(prefix.hours.size() == 2 && prefix.hours.back().nodeId == "b" &&
      prefix.hours.back().tenants.at("x").requests == 9, "deferred hour still consumed slots");
  Pass wide(s);
  auto page = wide.source.usage({}, "", 2).wait(wait);
  check(page.hours.size() == 2 && !page.continuation.empty(), "lost output page limit");
  Pass resumed(s);
  auto tail = resumed.source.usage({}, page.continuation, 2).wait(wait);
  check(tail.hours.size() == 1 && tail.hours[0].nodeId == "c" && tail.continuation.empty(),
      "repeated a completed node-hour");
  s.expected = "x";
  Pass scoped(s, 1);
  auto first = scoped.source.usage("x", "", 2).wait(wait);
  check(first.hours.size() == 1 && first.hours[0].tenants.size() == 1, "unscoped slot budget");
}

void usageScope(kj::WaitScope& wait) {
  Store s;
  const std::string first = "2026-01-01T05", second = "2026-01-01T06";
  auto from = usageHourStartMs(first), middle = usageHourStartMs(second), to = middle + 3600000;
  auto read = [&](std::optional<std::string> tenant = {}, bool earlierOnly = false) {
    s.visits.clear();
    s.nodeTokens.clear();
    s.expected = tenant;
    Pass pass(s, 2);
    return pass.source.usageAnswer(InventoryAdmin{}, tenant, from, earlierOnly ? middle : to, {}, 2).wait(wait);
  };
  auto total = [](const ApiAnswer& reply, unsigned rows, unsigned count, bool complete) {
    check(reply.status == 200, "refused a usage query that fits");
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(reply.body.data(), reply.body.size()), root);
    auto sum = json::field(root, "total");
    check(json::field(root, "rows").getArray().size() == rows &&
        json::field(sum, "requests").getNumber() == count && json::boolean(sum, "complete") == complete,
        "wrong counts or marks at the usage budget");
  };
  for (bool reverse: {false, true}) {
    RawUsage::Row earlier{{"a", first, "x"}, 1, {3}}, newer{{"b", second, "x"}, 1, {8}};
    NodeUsageHour legacy{"b", second, 1, {{"x", {1}}, {"y", {2}}}};
    RawUsage a{{legacy}, {earlier}, {}}, b{{}, {newer}, {}};
    s.hours = {{"", reverse ? b : a}, {"more", reverse ? a : b}};
    s.hours[""].next = "more";
    total(read(), 3, 13, true);  // Exactly two tenants on b. The replacement uses the same slot.
    s.unproven = "y";
    total(read(), 3, 11, false);
    s.unproven.clear();
    auto& extra = s.hours[reverse ? "" : "more"].rows;
    extra.push_back({{"b", second, "z"}, 1, {7}});
    auto wide = read();
    check(wide.status == 422 && wide.code == "USAGE_TENANT_REQUIRED" && wide.body.empty() &&
        wide.reason.find("2 tenants") != std::string::npos &&
        wide.reason.find("GET /v1/tenants/{t}/usage") != std::string::npos,
        "oversized node-hour suggested a retry or returned a partial result");
    total(read("x"), 2, 11, true);
    total(read("z"), 1, 7, true);
    total(read({}, true), 1, 3, true);
    extra.pop_back();
    s.hours[""].next = "lost";
    auto failed = read();
    check(failed.status == 503 && failed.code == "STORAGE_UNAVAILABLE" && failed.body.empty(),
        "actual failed read mistaken for a tenant limit");
  }
}

void maintenance(kj::WaitScope& wait) {
  Store s;
  s.pages = {{"", {{"default"}, "A"}}, {"A", {{"a"}, ""}}};
  Pass repair(s);
  repair.inventory.maintain(InventoryAdmin{}, InventoryJob::REPAIR).wait(wait);
  check(s.hints == std::vector<ManifestKey>{{"default", 9}} && s.checks == 1 &&
      s.work == std::vector<std::string>{"repair/a/", "repair/a/more"}, "system hint or ordinary repair");
  s.writable = false;
  Pass blocked(s);
  rejected(wait, blocked.inventory.maintain(InventoryAdmin{}, InventoryJob::REPAIR));
  check(s.hints.size() == 1 && s.work.size() == 2, "repaired without writer access");

  s.writable = true;
  s.work.clear();
  s.closeAfterSweep = true;
  Pass sweep(s);
  sweep.inventory.maintain(InventoryAdmin{}, InventoryJob::SWEEP).wait(wait);
  check(s.work == std::vector<std::string>{"prune/default", "sweep/default/", "sweep/default/more",
      "prune/a", "sweep/a/"} &&
      s.hints.size() == 1, "wrong maintenance job or continued after deletion");

  s.closeAfterSweep = false;
  s.pages = {{"", {{"a"}, ""}}};
  auto afterPrune = [&](std::optional<Manifest> next, bool invalid) {
    s.work.clear();
    s.views["a"] = active("a");
    s.pruning = [&, next](std::string id) {
      if (next) s.views[id] = *next;
      else s.views.erase(id);
    };
    Pass pass(s);
    auto action = pass.inventory.maintain(InventoryAdmin{}, InventoryJob::SWEEP);
    if (invalid) rejected(wait, std::move(action));
    else action.wait(wait);
    check(s.work == std::vector<std::string>{"prune/a"}, "swept without a valid live tenant");
  };
  auto closing = active("a");
  closing.status = "deleting";
  afterPrune(closing, false);
  afterPrune(std::nullopt, false);
  afterPrune(active("aa"), true);
  afterPrune(active("a", 0), true);
  auto unknown = active("a");
  unknown.status = "unknown";
  afterPrune(unknown, true);
}

void permanentMarks(kj::WaitScope& wait) {
  // Exercise the real §5 reader and registry. The same job instance
  // records the pages for both the live tenant and the bare mark.
  fixture::Rig r;
  r.seed();
  auto mark = key(TenantIdKey{"gone", true});
  r.o.data[mark] = encodeDeletion(TenantDeletion{"gone", 40});
  Store jobs;
  auto run = [&](InventoryAccess access, bool reject = false) {
    BucketInventory<Store, TenantStore, Store> source(jobs, r.names.tenants, jobs);
    auto pass = source.sweepAll(std::move(access), r.registry, 2);
    if (reject) rejected(wait, std::move(pass), false);
    else pass.wait(wait);
  };
  run(TenantScope{"a"}, true);
  run(DeploymentTool{}, true);
  check(jobs.work.empty() && r.o.events.empty(), "unauthorized maintenance reached storage");
  run(InventoryAdmin{});
  check(jobs.work == std::vector<std::string>{"prune/a", "sweep/a/", "sweep/a/more",
      "sweep/gone/", "sweep/gone/more"}, "incomplete or unscoped maintenance pass");

  // A surviving registration does not revive the deleted tenant. There
  // is no live visit to trigger the second half of the pass.
  r.o.data.erase(key(TenantIdKey{"a", false}));
  r.o.data[key(TenantIdKey{"gone", false})] = encodeRegistration(TenantRegistration{"gone", 1});
  jobs.work.clear();
  run(InventoryAdmin{});
  check(jobs.work == std::vector<std::string>{"sweep/gone/", "sweep/gone/more"},
      "pruned a permanently deleted tenant or skipped an all-deleted inventory");
}

void maintenanceBinding(kj::WaitScope& wait) {
  struct Sink: Store {
    void reportMissing(std::string, std::string, std::string, CodeKey) { check(false, "missing version"); }
    void reportDeleted(std::string, std::string) { check(false, "missing registration"); }
  } sink;
  fixture::Rig r;
  r.seed();
  r.o.date = 101000;
  auto m = r.o.revision(1);
  for (auto revision: {2, 3}) {
    m.revision = revision;
    r.o.seed(m);
  }
  r.o.data[key(TenantIdKey{"gone", true})] = encodeDeletion(TenantDeletion{"gone", 40});
  r.o.add({fixture::other, "gone", NamespaceRegistration::DATABASE, 1024, 7});
  BucketMaintenance io(r.names, sink, 500);
  BucketInventory<Sink> source(sink, r.names.tenants, io.jobs);
  source.sweepAll(InventoryAdmin{}, r.registry, 100).wait(wait);
  check(!r.o.data.contains(key(ManifestKey{"a", 1})) && r.o.data.contains(key(ManifestKey{"a", 2})) &&
      r.o.data.contains(key(ManifestKey{"a", 3})) && r.o.data.contains(key(NamespaceKey{fixture::other, true})) &&
      r.o.count("stop " + fixture::other) == 1, "lost prune or permanent-mark pass");

  fixture::Rig system;
  system.seed(DEFAULT_TENANT);
  auto current = key(ManifestKey{DEFAULT_TENANT, {}});
  system.o.afterPut = [&](const std::string& name) {
    if (name != current || decodeCurrentHint(CurrentHint::TENANT, system.o.data.at(name)) != 1) return;
    auto next = decodeManifest(system.o.data.at(key(ManifestKey{DEFAULT_TENANT, 1})), DEFAULT_TENANT, 1);
    next.revision = 2;
    system.o.seed(next);
  };
  BucketMaintenance repair(system.names, sink, 500);
  BucketInventory<Sink> service(sink, system.names.tenants, repair.jobs);
  TenantInventory inventory(service, 100);
  inventory.maintain(InventoryAdmin{}, InventoryJob::REPAIR).wait(wait);
  check(decodeCurrentHint(CurrentHint::TENANT, system.o.data.at(current)) == 2 && sink.hints.empty(),
      "system hint repair published a stale revision");
}

void reports(kj::WaitScope& wait) {
  Store s;
  auto& view = s.views.at("a");
  auto script = module("a", "export default {}");
  auto asset = module("a", "logo");
  auto directory = package("a", {{{"main.js", "esm", script.key.hash, script.bytes.size()}},
      {{"/logo", asset.key.hash, "text/plain", asset.bytes.size()}}, 0});
  VersionDefinition version;
  version.versionId = "one";
  version.compatibilityDate = "2025-01-01";
  version.mainModule = "main.js";
  version.contentHash = directory.key.hash;
  version.assets = true;
  version.assetsNotFoundHandling = "none";
  auto add = [&](std::string worker) {
    auto code = definition("a", worker, version);
    view.workers[worker].versions["one"] = {code.key.hash, 1};
    s.objects[key(code.key)] = code;
    return code;
  };
  auto root = add("site");
  add("other");
  for (auto& content: {script, asset, directory}) s.objects[key(content.key)] = content;
  auto unused = module("a", "staged").key;
  Pass pass(s);
  auto report = [&](CodeKey candidate) {
    return pass.inventory.report(InventoryAdmin{}, "a", std::move(candidate), 99, 10);
  };
  for (auto& live: {root, directory, script, asset}) report(live.key).wait(wait);
  check(s.ages.empty() && s.reports.empty(), "reported live content");
  s.fetches.clear();
  report(unused).wait(wait);
  check(s.ages == std::vector<Key>{unused} &&
      s.reports == std::vector<std::pair<CodeKey, uint64_t>>{{unused, 37}}, "lost exact key or refreshed age");
  check(s.fetches.size() == 5, "incomplete reference walk");
  for (auto& [name, count]: s.fetches) check(count == 1, "read shared content twice");

  auto hold = kj::newPromiseAndFulfiller<void>();
  s.pause = &hold.promise;
  auto late = report(unused);
  check(!late.poll(wait), "age check did not suspend");
  ++view.revision;
  hold.fulfiller->fulfill();
  late.wait(wait);
  check(s.reports.size() == 1, "reported across a new publication");

  s.objects.erase(key(asset.key));
  rejected(wait, report(unused));
  s.objects[key(asset.key)] = module("aa", asset.bytes);
  rejected(wait, report(unused));
  s.objects[key(asset.key)] = asset;
  s.objects.at(key(asset.key)).bytes += "bad";
  rejected(wait, report(unused));
  s.objects[key(asset.key)] = asset;
  auto other = definition("a", "foreign", version);
  s.objects[key(other.key)] = other;
  view.workers.at("site").versions.at("one").definitionHash = other.key.hash;
  rejected(wait, report(unused));
  check(s.ages.size() == 2 && s.reports.size() == 1, "incomplete graph allowed a report");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  pages(wait);
  usage(wait);
  exactUsage(wait);
  objectHistory(wait);
  prunedRows(wait);
  usageReadOrder(wait);
  tenantPrefixes(wait);
  rangeResponse(wait);
  retention(wait);
  usageBudget(wait);
  usageScope(wait);
  maintenance(wait);
  permanentMarks(wait);
  maintenanceBinding(wait);
  reports(wait);
}
