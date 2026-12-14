#include "bucket-inventory.h"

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

struct Store {
  std::map<std::string, Manifest> views{{"a", active("a")}, {"aa", active("aa")}, {"default", active("default", 9)}};
  std::map<std::string, TenantPage> pages;
  std::map<std::string, UsagePage> hours;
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
  kj::Promise<UsagePage> usage(std::optional<std::string> filter, std::string token, uint32_t limit) {
    check(filter == "a" && limit == 2, "lost usage filter or page size");
    visits.push_back(token);
    co_return hours.at(token);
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
  explicit Pass(Store& s): source(s, s, s) {}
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
  s.hours = {{"", {{}, "A"}}, {"A", {{}, "B"}}, {"B", {{}, "A"}}};
  // Exercise the adapter before the consumer's independent cursor check.
  Pass bad(s);
  for (auto token: {"", "A"}) {
    bad.source.list(token, 2).wait(wait);
    bad.source.usage("a", token, 2).wait(wait);
  }
  rejected(wait, bad.source.list("B", 2));
  rejected(wait, bad.source.usage("a", "B", 2));
  check(s.reads.empty() && s.visits.size() == 6, "processed an invalid inventory page");

  Pass resumed(s);
  resumed.source.list("A", 2).wait(wait);
  resumed.source.usage("a", "A", 2).wait(wait);
  rejected(wait, resumed.source.list("B", 2));
  rejected(wait, resumed.source.usage("a", "B", 2));
  check(s.visits.size() == 10, "advanced a resumed listing past its starting token");

  NodeUsageHour hour{"departed", "2026-01-01T00", 1, {{"a", {7}}, {"aa", {8}}}};
  s.hours["B"] = {{hour}, ""};
  s.views.erase("a");
  Pass history(s);
  unsigned rows = 0;
  history.inventory.history(TenantScope{"a"}, "a", [&](const NodeUsageHour& row) {
    check(row.tenants.size() == 1 && row.tenants.at("a").requests == 7, "mixed tenant usage");
    ++rows;
    return kj::READY_NOW;
  }).wait(wait);
  check(rows == 1 && s.reads.empty(), "usage required a live tenant");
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
  maintenance(wait);
  reports(wait);
}
