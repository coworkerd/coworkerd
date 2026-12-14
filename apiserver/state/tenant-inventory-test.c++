#include "tenant-inventory.h"

#include <kj/debug.h>

#include <algorithm>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::state;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

template <class T>
void fails(kj::Promise<T> p, kj::WaitScope& wait) {
  try {
    p.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("expected rejection");
}

Manifest manifest(std::string id, uint64_t revision = 1) {
  Manifest m{};
  m.tenantId = id;
  m.revision = revision;
  m.status = "active";
  return m;
}

struct Source final: InventorySource {
  std::map<std::string, Manifest> views;
  std::set<std::string> marks;
  std::map<std::string, TenantPage> pages;
  std::map<std::string, UsagePage> hours;
  std::vector<std::string> trace;
  std::vector<CodeKey> reports;
  std::optional<std::string> suspend, failRead;
  kj::Own<kj::PromiseFulfiller<void>> resume;
  std::function<void()> duringWalk, duringJob, duringProvider;
  bool referenced = false, failWalk = false, cycle = false;

  kj::Promise<std::optional<Manifest>> read(std::string id) override {
    trace.push_back("read " + id);
    KJ_REQUIRE(failRead != id, "incomplete read");
    if (id == "p" && duringProvider) duringProvider();
    if (marks.contains(id) || !views.contains(id)) co_return std::nullopt;
    co_return views.at(id);
  }
  kj::Promise<bool> deleted(std::string id) override { return marks.contains(id); }
  kj::Promise<TenantPage> list(std::string token, uint32_t limit) override {
    trace.push_back("list " + token + "/" + std::to_string(limit));
    KJ_REQUIRE(pages.contains(token), "interrupted listing");
    auto result = pages.at(token);
    if (suspend == token) {
      auto pair = kj::newPromiseAndFulfiller<void>();
      resume = kj::mv(pair.fulfiller);
      co_await pair.promise;
    }
    co_return result;
  }
  kj::Promise<UsagePage> usage(std::optional<std::string> filter, std::string token,
      uint32_t limit) override {
    trace.push_back("usage " + filter.value_or("*") + "/" + token + "/" + std::to_string(limit));
    KJ_REQUIRE(hours.contains(token), "incomplete usage");
    co_return hours.at(token);
  }
  kj::Promise<std::string> maintain(InventoryJob job, std::string id, std::string token,
      uint32_t limit) override {
    trace.push_back((job == InventoryJob::REPAIR ? "repair " : "sweep ") + id + "/" +
        token + "/" + std::to_string(limit));
    if (duringJob) duringJob();
    co_return token.empty() || cycle ? "more" : "";
  }
  kj::Promise<bool> references(const Manifest& view, const CodeKey& key) override {
    trace.push_back("walk " + view.tenantId + "/" + key.tenantId);
    KJ_REQUIRE(!failWalk, "incomplete graph");
    if (duringWalk) duringWalk();
    co_return referenced;
  }
  void reportUnreferenced(CodeKey key, uint64_t age) override {
    check(age == 11, "age changed");
    reports.push_back(std::move(key));
  }
};

using Rows = std::vector<std::pair<std::string, uint64_t>>;
TenantInventory::Visitor collect(Rows& rows) {
  return [&rows](const Manifest& m) {
    rows.emplace_back(m.tenantId, m.revision);
    return kj::READY_NOW;
  };
}

const InventoryAdmin admin;
const DeploymentTool tool;
const TenantScope a{"a"};

void filtered(kj::WaitScope& wait) {
  Source s;
  bool rejected = false;
  try {
    TenantInventory empty(s, 0);
  } catch (const kj::Exception&) {
    rejected = true;
  }
  check(rejected, "zero limit");
  TenantInventory inventory(s, 2);
  s.views["default"] = manifest("default");
  s.views["a"] = manifest("a");
  s.views["a"].outbound = TenantOutbound{"p/policy", "check"};
  s.views["p"] = manifest("p", 7);
  Rows rows;
  fails(inventory.visit(a, std::nullopt, collect(rows)), wait);
  fails(inventory.visit(a, "b", collect(rows)), wait);
  fails(inventory.edit(a, "b"), wait);
  fails(inventory.edit(admin, "default"), wait);
  fails(inventory.edit(admin, "bad/id"), wait);
  fails(inventory.history(admin, "bad/id", [](const NodeUsageHour&) {
    return kj::READY_NOW;
  }), wait);
  fails(inventory.visit(TenantScope{"default"}, "default", collect(rows)), wait);
  fails(inventory.maintain(a, InventoryJob::REPAIR), wait);
  fails(inventory.maintain(tool, InventoryJob::SWEEP), wait);
  check(s.trace.empty() && rows.empty(), "unauthorized read");
  inventory.visit(a, "a", collect(rows)).wait(wait);
  check(rows == Rows{{"a", 1}}, "filtered show");
  check(inventory.edit(tool, "default").wait(wait)->tenantId == "default", "file default");
  check(inventory.edit(a, "a").wait(wait)->revision == 1, "edit");
  check(s.trace == std::vector<std::string>{"read a", "read default", "read a"}, "unrelated read");
  s.trace.clear();
  auto pair = inventory.trial(a, "a").wait(wait);
  check(pair.tenant.tenantId == "a" && pair.provider && pair.provider->revision == 7 &&
      s.trace == std::vector<std::string>{"read a", "read p"}, "trial scope");
  s.views["p"].status = "deleting";
  fails(inventory.trial(a, "a"), wait);
  s.views.erase("p");
  fails(inventory.trial(a, "a"), wait);
  s.views["p"] = manifest("p");
  s.duringProvider = [&] { s.marks.insert("a"); };
  fails(inventory.trial(a, "a"), wait);
  fails(inventory.trial(a, "a"), wait);
  s.marks.clear();
  s.trace.clear();
  s.views["a"].outbound->worker = "a/self";
  check(!inventory.trial(a, "a").wait(wait).provider && s.trace.size() == 1, "same tenant trial");
  s.views["a"].outbound->worker = "malformed";
  fails(inventory.trial(a, "a"), wait);
  s.views["a"].outbound.reset();
  check(!inventory.trial(a, "a").wait(wait).provider, "invented outbound");
  s.views["a"].status = "deleting";
  fails(inventory.edit(tool, "a"), wait);
  s.views["a"] = manifest("b");
  fails(inventory.visit(a, "a", collect(rows)), wait);
  s.views["a"] = manifest("a", 0);
  fails(inventory.edit(a, "a"), wait);
  s.views["a"] = manifest("a");
  s.views["a"].status = "unknown";
  fails(inventory.visit(a, "a", collect(rows)), wait);
  check(rows.size() == 1, "foreign row");
}

void pages(kj::WaitScope& wait) {
  Source s;
  TenantInventory inventory(s, 1);
  s.views["a"] = manifest("a");
  s.views["b"] = manifest("b");
  s.pages[""] = {{"a"}, "p"};
  s.pages["p"] = {{}, "q"};
  Rows rows;
  fails(inventory.visit(admin, std::nullopt, collect(rows)), wait);
  check(rows == Rows{{"a", 1}}, "incomplete pass");
  rows.clear();
  s.pages["q"] = {{"b"}, "p"};
  fails(inventory.visit(admin, std::nullopt, collect(rows)), wait);
  check(rows == Rows{{"a", 1}}, "cycle delivered");
  s.pages["q"].continuation.clear();
  s.failRead = "b";
  fails(inventory.visit(admin, std::nullopt, collect(rows)), wait);
  s.failRead.reset();
  fails(inventory.visit(admin, std::nullopt, [](const Manifest&) -> kj::Promise<void> {
    KJ_FAIL_REQUIRE("sink failed");
  }), wait);
  s.trace.clear();
  rows.clear();
  inventory.visit(tool, std::nullopt, collect(rows)).wait(wait);
  check(rows == Rows{{"a", 1}, {"b", 1}} && s.trace == std::vector<std::string>{
      "list /1", "read a", "list p/1", "list q/1", "read b"}, "show continuation");
  s.trace.clear();
  auto gate = kj::newPromiseAndFulfiller<void>();
  auto scan = inventory.visit(admin, std::nullopt, [&](const Manifest&) -> kj::Promise<void> {
    co_await gate.promise;
  });
  check(!scan.poll(wait) && s.trace == std::vector<std::string>{"list /1", "read a"}, "read ahead");
  s.pages[""] = {{"a", "b"}, ""};
  fails(inventory.visit(admin, std::nullopt, collect(rows)), wait);
  s.trace.clear();
  s.pages[""] = {{"bad/id"}, ""};
  fails(inventory.visit(admin, std::nullopt, collect(rows)), wait);
  check(s.trace == std::vector<std::string>{"list /1"}, "invalid id read");
}

// Each mask places cuts after any subset of a,b,c. Delay every possible
// page in turn. Two writers, a permanent deletion and the late list reply
// can occur in any order. The list holds ids only, never cached views.
void schedules(kj::WaitScope& wait) {
  unsigned cases = 0;
  for (unsigned mask = 0; mask < 8; ++mask) {
    std::vector<TenantPage> pages(1);
    for (unsigned i = 0; i < 4; ++i) {
      pages.back().tenantIds.push_back(std::string(1, 'a' + i));
      if (mask & (1u << i)) {
        pages.back().continuation = std::to_string(pages.size());
        pages.emplace_back();
      }
    }
    for (size_t slow = 0; slow < pages.size(); ++slow) {
      std::string order = "12DR";
      do {
        Source s;
        for (size_t i = 0; i < pages.size(); ++i) s.pages[i ? std::to_string(i) : ""] = pages[i];
        s.suspend = slow ? std::to_string(slow) : "";
        for (auto id : {"a", "b", "c", "d"}) s.views[id] = manifest(id);
        TenantInventory inventory(s, 4);
        Rows rows, expected;
        auto scan = inventory.visit(admin, std::nullopt, collect(rows));
        check(!scan.poll(wait), "no delayed page");
        auto target = pages[slow].tenantIds.front();
        for (size_t i = 0; i < slow; ++i)
          for (auto& id : pages[i].tenantIds) expected.emplace_back(id, 1);
        check(rows == expected, "early delivery");
        for (char event : order) {
          if (event == 'R') {
            for (size_t i = slow; i < pages.size(); ++i) {
              for (auto& id : pages[i].tenantIds) {
                if (!s.marks.contains(id)) expected.emplace_back(id, s.views.at(id).revision);
              }
            }
            s.resume->fulfill();
            scan.wait(wait);
          } else if (event == 'D') {
            s.marks.insert(target);
          } else {
            auto& view = s.views.at(target);
            view.writer = std::string(16, event);
            ++view.revision;  // even a late publication cannot undo the mark
          }
          check(rows == expected, "late page changed visible revisions");
          Rows next;
          inventory.visit(admin, target, collect(next)).wait(wait);
          check(next == (s.marks.contains(target) ? Rows{} : Rows{{target, s.views.at(target).revision}}),
              "stale filtered read");
        }
        ++cases;
      } while (std::next_permutation(order.begin(), order.end()));
    }
  }
  check(cases == 480, "schedule count");
}

void history(kj::WaitScope& wait) {
  Source s;
  TenantInventory inventory(s, 1);
  s.marks.insert("a");
  NodeUsageHour both{"departed", "2026-12-14T01", 10, {{"a", {3}}, {"b", {8}}}};
  NodeUsageHour other{"live", "2026-12-14T02", 11, {{"b", {4}}}};
  s.hours[""] = {{other}, "2"};
  s.hours["2"] = {{}, "3"};
  s.hours["3"] = {{both}, ""};
  std::vector<NodeUsageHour> seen;
  auto sink = [&](const NodeUsageHour& h) {
    seen.push_back(h);
    return kj::READY_NOW;
  };
  fails(inventory.history(a, "b", sink), wait);
  fails(inventory.history(a, std::nullopt, sink), wait);
  fails(inventory.history(tool, "a", sink), wait);
  check(s.trace.empty() && seen.empty(), "unauthorized usage read");
  inventory.history(a, "a", sink).wait(wait);
  check(s.trace == std::vector<std::string>{"usage a//1", "usage a/2/1", "usage a/3/1"} &&
      seen.size() == 1 && seen[0].nodeId == "departed" && seen[0].tenants.size() == 1 &&
      seen[0].tenants.at("a").requests == 3, "usage leaked or lost");
  seen.clear();
  inventory.history(admin, std::nullopt, sink).wait(wait);
  check(seen.size() == 2 && seen[1].tenants.at("b").requests == 8, "missing historical rows");
  s.hours["3"].continuation = "2";
  fails(inventory.history(admin, "a", sink), wait);
  s.hours["3"] = {{both, other}, ""};
  fails(inventory.history(admin, "a", sink), wait);
  s.hours.erase("3");
  fails(inventory.history(admin, "a", sink), wait);
}

void maintenance(kj::WaitScope& wait) {
  Source s;
  TenantInventory inventory(s, 1);
  s.views["a"] = manifest("a");
  s.views["b"] = manifest("b");
  s.pages[""] = {{"a"}, "2"};
  s.pages["2"] = {{"b"}, ""};
  inventory.maintain(admin, InventoryJob::REPAIR).wait(wait);
  check(s.trace == std::vector<std::string>{"list /1", "read a", "repair a//1", "repair a/more/1",
      "list 2/1", "read b", "repair b//1", "repair b/more/1"}, "nested repair continuation");
  s.trace.clear();
  s.views["b"].status = "deleting";
  s.duringJob = [&] { s.marks.insert("a"); };
  inventory.maintain(admin, InventoryJob::SWEEP).wait(wait);
  check(s.trace == std::vector<std::string>{"list /1", "read a", "sweep a//1", "list 2/1", "read b"},
      "swept deleted or deleting tenant");
  s.duringJob = {};
  s.marks.clear();
  s.cycle = true;
  fails(inventory.maintain(admin, InventoryJob::SWEEP), wait);
}

const CodeKey moduleA{"a", CodeKey::MODULE, std::string(64, 'e')};
const CodeKey moduleB{"b", CodeKey::MODULE, moduleA.hash};

void deferred(kj::WaitScope& wait) {
  Source s;
  TenantInventory inventory(s, 1);
  s.views["a"] = manifest("a");
  auto report = [&] { return inventory.report(admin, "a", moduleA, 11, 10); };
  fails(inventory.report(a, "a", moduleA, 11, 10), wait);
  fails(inventory.report(admin, "a", moduleB, 11, 10), wait);
  inventory.report(admin, "a", moduleA, 10, 10).wait(wait);
  check(s.trace.empty(), "foreign or young candidate");
  s.failWalk = true;
  fails(report(), wait);
  s.failWalk = false;
  s.referenced = true;
  report().wait(wait);
  s.referenced = false;
  s.duringWalk = [&] { ++s.views["a"].revision; };
  report().wait(wait);
  s.duringWalk = [&] { ++s.views["a"].computation[0]; };
  report().wait(wait);
  s.duringWalk = [&] { s.views["a"].status = "deleting"; };
  report().wait(wait);
  s.trace.clear();
  report().wait(wait);
  check(s.trace.size() == 1, "walked a deleting tenant");
  s.views["a"].status = "active";
  s.duringWalk = [&] { s.marks.insert("a"); };
  report().wait(wait);
  check(s.reports.empty(), "reported live or stale content");
  s.duringWalk = {};
  s.marks.clear();
  s.trace.clear();
  report().wait(wait);
  check(s.trace == std::vector<std::string>{"read a", "walk a/a", "read a"} &&
      s.reports == std::vector<CodeKey>{moduleA}, "wrong deferred candidate");
}

// Use the production deletion and creation flows with the same facts seen
// by the inventory. Start with an already marked id and interrupt its purge.
struct Registry final: TenantRegistry {
  Source& source;
  std::map<std::string, std::string> bytes;
  bool interrupt = true;

  explicit Registry(Source& s): source(s) {}
  kj::Promise<bool> registerOnce(TenantRegistration) override { return false; }
  kj::Promise<std::optional<TenantRegistration>> registration(std::string id) override {
    co_return TenantRegistration{id, 1};
  }
  kj::Promise<std::optional<TenantDeletion>> deletion(std::string id) override {
    if (source.marks.contains(id)) co_return TenantDeletion{id, 2};
    co_return std::nullopt;
  }
  kj::Promise<void> removeCredentials(std::string) override { return kj::READY_NOW; }
  kj::Promise<void> removeDirectory(std::string id) override {
    KJ_REQUIRE(source.marks.contains(id));
    source.views.erase(id);
    KJ_REQUIRE(!interrupt, "purge interrupted");
    std::erase_if(bytes, [&](auto& entry) {
      return entry.first.starts_with(tenantPrefix(id));
    });
    co_return;
  }
  kj::Promise<unsigned> successors(std::string, uint64_t) override { KJ_FAIL_REQUIRE("marked"); }
  kj::Promise<bool> initialManifest(std::string, InitialState) override { KJ_FAIL_REQUIRE("marked"); }
  kj::Promise<std::optional<bool>> readInitialManifest(std::string) override { KJ_FAIL_REQUIRE("marked"); }
  kj::Promise<void> publish(ManifestKey) override { KJ_FAIL_REQUIRE("marked"); }
  kj::Promise<void> markDeleting(std::string) override { KJ_FAIL_REQUIRE("marked"); }
  kj::Promise<void> deleteNamespaces(std::string) override { KJ_FAIL_REQUIRE("marked"); }
  kj::Promise<void> markDeletedOnce(TenantDeletion) override { KJ_FAIL_REQUIRE("marked"); }
  kj::Promise<DeletedTenantPage> listDeleted(std::string, uint32_t) override { KJ_FAIL_REQUIRE("unused"); }
  kj::Promise<TenantNamespacePage> listNamespaces(std::string, uint32_t) override { KJ_FAIL_REQUIRE("unused"); }
  kj::Promise<void> revisitNamespace(NamespaceRegistration) override { KJ_FAIL_REQUIRE("unused"); }
};

void purge(kj::WaitScope& wait) {
  Source s;
  Registry r(s);
  TenantInventory inventory(s, 2);
  s.pages[""] = {{"a", "b"}, ""};
  s.views["a"] = manifest("a");
  s.views["b"] = manifest("b");
  r.bytes[key(moduleA)] = r.bytes[key(moduleB)] = "same bytes";
  s.marks.insert("a");
  fails(deleteTenant(r, "a", 3), wait);
  check(r.bytes.size() == 2 && !s.views.contains("a"), "wrong interruption");
  r.interrupt = false;
  for (int late = 0; late < 2; ++late) {
    r.bytes[key(moduleA)] = "late";
    s.views["a"] = manifest("a", 5);
    Rows rows;
    inventory.visit(admin, std::nullopt, collect(rows)).wait(wait);
    inventory.report(admin, "a", moduleA, 11, 10).wait(wait);
    inventory.maintain(admin, InventoryJob::SWEEP).wait(wait);
    check(rows == Rows{{"b", 1}} && s.reports.empty() && r.bytes.size() == 2, "resurrected or purged");
    check(createTenant(r, "a", 4).wait(wait).result == Creation::DELETED, "reused deleted id");
    deleteTenant(r, "a", 5).wait(wait);
    check(r.bytes.size() == 1 && r.bytes.at(key(moduleB)) == "same bytes", "cross-tenant purge");
  }
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  try {
    filtered(wait);
    pages(wait);
    schedules(wait);
    history(wait);
    maintenance(wait);
    deferred(wait);
    purge(wait);
  } catch (const kj::Exception& error) {
    std::cerr << "inventory failed: " << error.getDescription().cStr() << '\n';
    return 1;
  } catch (const std::exception& error) {
    std::cerr << "inventory failed: " << error.what() << '\n';
    return 1;
  }
}
