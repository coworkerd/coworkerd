#include "bucket-inventory.h"

#include <array>
#include <functional>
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
  std::vector<HourlyUsageKey> rereads;
  std::string sealed, sealOnRead;
  std::function<void()> beforeNextPage, beforeBound;
  std::string unproven;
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
  std::string sealedBefore(const std::string& node) {
    if (beforeBound) beforeBound();
    return node == "departed" ? sealed : std::string{};
  }
  kj::Promise<std::optional<NodeUsageHour>> exactUsage(HourlyUsageKey key) {
    if (key.hour == sealOnRead) sealed = sealOnRead;
    rereads.push_back(std::move(key));
    co_return exact;
  }
  bool confirmsLegacy(const HourlyUsageKey&, const std::string& id, const UsageCounts&) {
    return id != unproven;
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
    check(limit == 2, "wrong repair page size");
    work.push_back("repair/" + id + "/" + token);
    co_return token.empty() ? "more" : "";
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
  auto read = [&](std::optional<std::string> filter = {}, bool incomplete = false) {
    delivered = 0;
    sums.clear();
    s.visits.clear();
    s.rereads.clear();
    s.expected = filter;
    Pass pass(s);
    InventoryAccess who = filter ? InventoryAccess(TenantScope{*filter}) : InventoryAccess(InventoryAdmin{});
    auto scan = pass.inventory.history(who, filter, sink);
    if (incomplete) {
      rejected(wait, std::move(scan));
      check(!delivered, "delivered part of an incomplete hour");
    } else {
      scan.wait(wait);
    }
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
      read("x");
      check(delivered == 1 && sums == Totals{{"x", 7}}, "filtered replacement");
    }
  } while (std::next_permutation(order.begin(), order.end()));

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
  for (bool reverse: {false, true}) {
    if (reverse) std::swap(s.hours[""].legacy, s.hours["A"].legacy);
    s.exact = old;
    s.exact->tenants.at("x").requests = 9;
    read();
    check(s.rereads == std::vector<HourlyUsageKey>{{"departed", h}} &&
        sums == Totals{{"x", 9}, {"y", 4}}, "legacy conflict resolved by page order");
    s.unproven = "x";
    read({}, true);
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
    read({}, true);
    s.exact.reset();
    read({}, true);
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
  read({}, true);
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
  s.beforeBound = [&] {
    check(s.rereads.size() == 2, "checked retention before the final reread");
  };
  read();
  check(s.rereads == std::vector<HourlyUsageKey>{{"departed", h}, {"departed", next}} &&
      delivered == 1 && sums == Totals{{"x", 13}, {"y", 4}}, "rejected a tie in an expired hour");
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
  rejected(wait, small.source.usage({}, "", 2));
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
  check(s.work == std::vector<std::string>{"sweep/default/", "sweep/default/more", "sweep/a/"} &&
      s.hints.size() == 1, "wrong maintenance job or continued after deletion");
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
  usageBudget(wait);
  maintenance(wait);
  reports(wait);
}
