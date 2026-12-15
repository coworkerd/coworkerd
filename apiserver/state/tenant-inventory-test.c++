#include "tenant-inventory.h"
#include "tenant-identity.h"

#include <capnp/message.h>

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

Manifest deletingRevision(const Manifest& previous) {
  auto next = previous;
  ++next.revision;
  ++next.computation[0];
  next.status = "deleting";
  return next;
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
  std::optional<CodeKey> live;
  std::optional<std::string> holdRead;
  std::optional<uint64_t> age = 11;
  std::vector<CodeKey> walked, aged;
  bool failDeleted = false, failJob = false, failAge = false, failWalk = false, cycle = false;

  kj::Promise<std::optional<Manifest>> read(std::string id) override {
    trace.push_back("read " + id);
    KJ_REQUIRE(failRead != id, "incomplete read");
    if (holdRead == id) {
      holdRead.reset();
      auto pair = kj::newPromiseAndFulfiller<void>();
      resume = kj::mv(pair.fulfiller);
      co_await pair.promise;
    }
    KJ_REQUIRE(!failDeleted, "final deletion read unavailable");
    if (id == "p" && duringProvider) duringProvider();
    if (marks.contains(id) || !views.contains(id)) co_return std::nullopt;
    co_return views.at(id);
  }
  kj::Promise<void> repairSystemHint(uint64_t revision) override {
    trace.push_back("system hint " + std::to_string(revision));
    co_return;
  }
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
    KJ_REQUIRE(!failJob, "failed maintenance page");
    if (duringJob) duringJob();
    co_return token.empty() || cycle ? "more" : "";
  }
  kj::Promise<bool> references(const Manifest& view, const CodeKey& key) override {
    trace.push_back("walk " + view.tenantId + "/" + key.tenantId);
    KJ_REQUIRE(!failWalk, "incomplete graph");
    if (duringWalk) duringWalk();
    walked.push_back(key);
    co_return live == key;
  }
  kj::Promise<std::optional<uint64_t>> ageMs(CodeKey key) override {
    trace.push_back("age " + key.tenantId);
    aged.push_back(key);
    KJ_REQUIRE(!failAge, "age unavailable");
    co_return age;
  }
  void reportUnreferenced(CodeKey key, uint64_t age) override {
    check(age == this->age, "age changed");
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
  rejected = false;
  try {
    TenantInventory oversized(s, 1001);
  } catch (const kj::Exception&) {
    rejected = true;
  }
  check(rejected, "store page limit");
  TenantInventory full(s, 1000);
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
  fails(inventory.visit(a, "default", collect(rows)), wait);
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
  rows.clear();
  inventory.visit(admin, "default", collect(rows)).wait(wait);
  check(rows == Rows{{"default", 1}} && s.trace == std::vector<std::string>{"read default"} &&
      tenantApiJson(s.views.at("default"), admin).find(R"("id":"default")") != std::string::npos,
      "administrator cannot follow the listed system id");
  s.trace.clear();
  auto pair = inventory.trial(a, "a").wait(wait);
  check(pair.tenant.tenantId == "a" && pair.provider && pair.provider->revision == 7 &&
      s.trace == std::vector<std::string>{"read a", "read p", "read a"}, "trial scope");
  s.trace.clear();
  s.duringProvider = [&] { s.failDeleted = true; };
  fails(inventory.trial(a, "a"), wait);
  check(s.trace == std::vector<std::string>{"read a", "read p", "read a"},
      "failure must reach the final consumer read");
  s.failDeleted = false;
  s.duringProvider = {};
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

void recheckTrial(kj::WaitScope& wait) {
  Source s;
  TenantInventory inventory(s, 1);
  s.views["p"] = manifest("p");
  for (int change = 0; change < 5; ++change) {
    s.views["a"] = manifest("a");
    s.views["a"].outbound = TenantOutbound{"p/policy", "check"};
    s.holdRead = "p";
    s.trace.clear();
    auto trial = inventory.trial(a, "a");
    check(!trial.poll(wait) && s.trace == std::vector<std::string>{"read a", "read p"}, "provider delay");
    switch (change) {
      case 0: s.views["a"].status = "deleting"; break;
      case 1: ++s.views["a"].revision; break;
      case 2: ++s.views["a"].computation[0]; break;
      case 3: s.views.erase("a"); break;
      case 4: s.views["a"] = deletingRevision(s.views.at("a")); break;
    }
    s.resume->fulfill();
    fails(kj::mv(trial), wait);
    check(s.trace.back() == "read a", "missing consumer recheck");
  }
}

void providers(kj::WaitScope& wait) {
  Source s;
  TenantInventory inventory(s, 1);
  for (std::string id : {"routes", "generation"}) {
    s.views[id] = manifest(id);
    s.views[id].workers["policy"] = Worker{};
    s.views["a"] = manifest("a");
    for (auto caller : {std::string("a"), id}) {
      s.views[caller].outbound = TenantOutbound{id + "/policy", "check"};
      auto result = inventory.trial(TenantScope{caller}, caller).wait(wait);
      check(result.provider.has_value() == (caller != id), "provider identity");
      const auto& provider = result.provider ? *result.provider : result.tenant;
      check(provider.tenantId == id && provider.workers.contains("policy"), "wrong provider");
    }
  }
  for (std::string invalid : {"a-/policy", "a/..", "a/", "a/a/b"}) {
    s.views["a"].outbound->worker = invalid;
    s.trace.clear();
    fails(inventory.trial(a, "a"), wait);
    check(s.trace.size() == 1, "read invalid provider");
  }
  s.views["a"].outbound->worker = "a/" + std::string(256, 'x');
  fails(inventory.trial(a, "a"), wait);
  s.views["a"].outbound->worker.pop_back();
  inventory.trial(a, "a").wait(wait);
}

void pages(kj::WaitScope& wait) {
  Source s;
  TenantInventory inventory(s, 1);
  s.views["a"] = manifest("a");
  s.views["b"] = manifest("b");
  s.pages[""] = {{}, "A"};
  s.pages["A"] = {{}, "B"};
  s.pages["B"] = {{}, "A"};
  try {
    Rows empty;
    inventory.visit(admin, std::nullopt, collect(empty)).wait(wait);
    throw std::runtime_error("cycle accepted");
  } catch (const kj::Exception& e) {
    check(isStorageFailure(e), "unclassified cycle");
  }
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

void secondRead(kj::WaitScope& wait) {
  std::string order = "12DR";
  do {
    Source s;
    TenantInventory inventory(s, 2);
    s.pages[""] = {{"a", "b"}, ""};
    s.views["a"] = manifest("a");
    s.views["b"] = manifest("b");
    s.holdRead = "b";
    Rows rows, expected{{"a", 1}};
    auto scan = inventory.visit(admin, std::nullopt, collect(rows));
    check(!scan.poll(wait) && rows == expected, "did not pause at second read");
    for (char event : order) {
      if (event == 'D') {
        s.marks.insert("b");
      } else if (event == 'R') {
        if (!s.marks.contains("b")) expected.emplace_back("b", s.views.at("b").revision);
        s.resume->fulfill();
        scan.wait(wait);
      } else {
        s.views["b"].writer = std::string(16, event);
        ++s.views["b"].revision;
      }
      check(rows == expected, "second read used stale facts");
    }
  } while (std::next_permutation(order.begin(), order.end()));
}

void history(kj::WaitScope& wait) {
  Source s;
  TenantInventory inventory(s, 1);
  s.marks.insert("a");
  NodeUsageHour both{"departed", "2026-12-14T01", 10, {{"a", {3}}, {"b", {8}}}};
  NodeUsageHour other{"live", "2026-12-14T02", 11, {{"b", {4}}}};
  s.hours[""] = {{other}, "2"};
  s.hours["2"] = {{}, "3"};
  both.tenants["default"].requests = 5;
  s.hours["3"] = {{both}, ""};
  std::vector<NodeUsageHour> seen;
  auto sink = [&](const NodeUsageHour& h) {
    seen.push_back(h);
    return kj::READY_NOW;
  };
  fails(inventory.history(a, "default", sink), wait);
  fails(inventory.history(TenantScope{"default"}, "default", sink), wait);
  fails(inventory.history(a, "b", sink), wait);
  fails(inventory.history(a, std::nullopt, sink), wait);
  fails(inventory.history(tool, "a", sink), wait);
  check(s.trace.empty() && seen.empty(), "unauthorized usage read");
  inventory.history(a, "a", sink).wait(wait);
  check(s.trace == std::vector<std::string>{"usage a//1", "usage a/2/1", "usage a/3/1"} &&
      seen.size() == 1 && seen[0].nodeId == "departed" && seen[0].tenants.size() == 1 &&
      seen[0].tenants.at("a").requests == 3, "usage leaked or lost");
  seen.clear();
  inventory.history(admin, "default", sink).wait(wait);
  check(seen.size() == 1 && seen[0].tenants.size() == 1 && seen[0].tenants.at("default").requests == 5,
      "system hourly usage lost or mixed with other tenants");
  seen.clear();
  inventory.history(admin, std::nullopt, sink).wait(wait);
  check(seen.size() == 2 && seen[1].tenants.at("b").requests == 8, "missing historical rows");
  s.trace.clear();
  {
    auto gate = kj::newPromiseAndFulfiller<void>();
    size_t calls = 0;
    auto pending = inventory.history(admin, std::nullopt, [&](const NodeUsageHour&) -> kj::Promise<void> {
      if (++calls == 1) co_await gate.promise;
    });
    const std::vector<std::string> first{"usage *//1"};
    check(!pending.poll(wait) && calls == 1 && s.trace == first, "usage read ahead");
    gate.fulfiller->reject(KJ_EXCEPTION(FAILED, "delayed consumer failure"));
    fails(kj::mv(pending), wait);
    check(calls == 1 && s.trace == first, "continued usage after delayed rejection");
  }
  s.trace.clear();
  fails(inventory.history(admin, std::nullopt, [](const NodeUsageHour&) -> kj::Promise<void> {
    KJ_FAIL_REQUIRE("consumer stopped");
  }), wait);
  check(s.trace.size() == 1, "ignored usage failure");
  s.hours["3"].continuation = "2";
  fails(inventory.history(admin, "a", sink), wait);
  s.hours["3"] = {{both, other}, ""};
  fails(inventory.history(admin, "a", sink), wait);
  s.hours.erase("3");
  fails(inventory.history(admin, "a", sink), wait);
}

void recheckPages(kj::WaitScope& wait) {
  for (auto job : {InventoryJob::REPAIR, InventoryJob::SWEEP}) {
    Source s;
    TenantInventory inventory(s, 1);
    s.pages[""] = {{"a"}, ""};
    s.views["a"] = manifest("a");
    s.duringJob = [&] { s.views["a"] = deletingRevision(s.views.at("a")); };
    inventory.maintain(admin, job).wait(wait);
    check(s.trace == std::vector<std::string>{"list /1", "read a",
        job == InventoryJob::REPAIR ? "repair a//1" : "sweep a//1", "read a"},
        "ordinary work continued after deleting revision");
  }
  Source s;
  TenantInventory inventory(s, 1);
  s.views["default"] = manifest("default", 9);
  s.pages[""] = {{"default"}, ""};
  inventory.maintain(admin, InventoryJob::REPAIR).wait(wait);
  check(s.trace == std::vector<std::string>{"list /1", "read default", "system hint 9"},
      "system repair must only refresh the verified hint");
  s.trace.clear();
  s.views["default"] = deletingRevision(s.views.at("default"));
  inventory.maintain(admin, InventoryJob::REPAIR).wait(wait);
  check(s.trace == std::vector<std::string>{"list /1", "read default"}, "repaired deleting system tenant");
}

void maintenance(kj::WaitScope& wait) {
  Source s;
  TenantInventory inventory(s, 1);
  s.views["a"] = manifest("a");
  s.views["b"] = manifest("b");
  s.pages[""] = {{"a"}, "2"};
  s.pages["2"] = {{"b"}, ""};
  inventory.maintain(admin, InventoryJob::REPAIR).wait(wait);
  check(s.trace == std::vector<std::string>{"list /1", "read a", "repair a//1", "read a", "repair a/more/1",
      "list 2/1", "read b", "repair b//1", "read b", "repair b/more/1"}, "nested repair continuation");
  s.trace.clear();
  s.views["b"].status = "deleting";
  s.duringJob = [&] { s.marks.insert("a"); };
  inventory.maintain(admin, InventoryJob::SWEEP).wait(wait);
  check(s.trace == std::vector<std::string>{"list /1", "read a", "sweep a//1", "read a", "list 2/1", "read b"},
      "swept deleted or deleting tenant");
  s.duringJob = {};
  s.marks.clear();
  s.trace.clear();
  s.duringJob = [&] { s.failDeleted = true; };
  fails(inventory.maintain(admin, InventoryJob::SWEEP), wait);
  check(s.trace == std::vector<std::string>{"list /1", "read a", "sweep a//1", "read a"},
      "ignored final deletion read failure");
  s.duringJob = {};
  s.failDeleted = false;
  s.failJob = true;
  fails(inventory.maintain(admin, InventoryJob::SWEEP), wait);
  check(s.trace.back() == "sweep a//1", "ignored failed maintenance");
  s.failJob = false;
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
  inventory.report(admin, "a", moduleA, 9, 10).wait(wait);
  inventory.report(admin, "a", moduleA, 10, 10).wait(wait);
  inventory.report(admin, "a", CodeKey{"a", CodeKey::MODULE, "xyz"}, 11, 10).wait(wait);
  check(s.trace.empty(), "foreign or young candidate");
  s.failWalk = true;
  fails(report(), wait);
  s.failWalk = false;
  s.live = moduleA;
  report().wait(wait);
  check(s.walked == std::vector<CodeKey>{moduleA} && s.aged.empty(), "live key walked incorrectly");
  s.live.reset();
  s.failAge = true;
  fails(report(), wait);
  s.failAge = false;
  s.duringWalk = [&] { s.failRead = "a"; };
  fails(report(), wait);
  s.failRead.reset();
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
  check(s.trace == std::vector<std::string>{"read a", "walk a/a", "age a", "read a"} &&
      s.reports == std::vector<CodeKey>{moduleA}, "wrong deferred candidate");
}

void refreshed(kj::WaitScope& wait) {
  Source s;
  TenantInventory inventory(s, 1);
  s.views["a"] = manifest("a", 2);
  s.live = moduleA;
  s.age = 61000;
  s.holdRead = "a";
  auto report = inventory.report(admin, "a", moduleA, *s.age, 60000);
  check(!report.poll(wait) && s.trace == std::vector<std::string>{"read a"}, "first read not delayed");
  s.age = 1;
  s.views["a"] = manifest("a", 3);
  s.live.reset();
  s.resume->fulfill();
  report.wait(wait);
  check(s.reports.empty() && s.aged == std::vector<CodeKey>{moduleA}, "reported refreshed module");
  for (auto age : {9, 10, 11}) {
    s.age = age;
    inventory.report(admin, "a", moduleA, 12, 10).wait(wait);
    check(s.reports.size() == (age == 11 ? 1 : 0), "wrong store age boundary");
  }
  s.age.reset();
  inventory.report(admin, "a", moduleA, 12, 10).wait(wait);
  check(s.reports.size() == 1, "absent key reported");
  s.age = 15;
  s.views["a"] = manifest("a", 4);
  s.live = moduleA;
  const CodeKey packageA{"a", CodeKey::PACKAGE, std::string(64, 'f')};
  inventory.report(admin, "a", packageA, 12, 10).wait(wait);
  check(s.walked.back() == packageA && s.aged.back() == packageA &&
      s.reports == std::vector<CodeKey>{moduleA, packageA}, "wrong package identity");
}

// Use the production deletion and creation flows with the same facts seen
// by the inventory. Start with an already marked id and interrupt its purge.
struct Registry: TenantRegistry {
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


TenantCreation parseCreate(const std::string& body) {
  capnp::MallocMessageBuilder message;
  auto object = message.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(body.data(), body.size()), object);
  return tenantCreation(object.asReader());
}

struct Creator final: Registry {
  using Registry::Registry;
  TenantCreation request;
  std::set<std::string> registeredIds;
  unsigned next = 0;
  std::string randomId() override { return "generated-" + std::to_string(++next); }
  kj::Promise<bool> registerOnce(TenantRegistration r) override {
    co_return registeredIds.insert(r.tenantId).second;
  }
  kj::Promise<unsigned> successors(std::string id, uint64_t revision) override {
    co_return source.views.contains(id) && source.views.at(id).revision > revision ? 1u : 0u;
  }
  kj::Promise<bool> initialManifest(std::string id, InitialState) override {
    auto m = manifest(id);
    request.initialize(m);
    co_return source.views.emplace(id, std::move(m)).second;
  }
  kj::Promise<void> publish(ManifestKey) override { return kj::READY_NOW; }
  CreatedTenant create(std::string body, kj::WaitScope& wait) {
    request = parseCreate(body);
    return request.start(*this, 1).wait(wait);
  }
};

void identity(kj::WaitScope& wait) {
  Source s;
  Creator registry(s);
  for (auto body: {R"({"id":"a","name":"b"})", R"({"name":"default"})", R"({"id":"default"})",
      R"({"id":"a-"})", R"({"id":"-a"})", R"({"id":""})", R"({"id":"A"})",
      R"({"id":null})", R"({"note":1})", R"({"id":"a","id":"b"})"}) {
    try {
      parseCreate(body);
      throw std::runtime_error("accepted invalid creation");
    } catch (const kj::Exception&) {}
  }
  registry.registeredIds.insert("a");
  auto created = registry.create(R"({"name":"a","note":"b"})", wait);
  check(created.result == Creation::CREATED && created.tenantId == "a" &&
      s.views.at("a").revision == 1 && s.views.at("a").note == "b", "resume registered id");
  check(registry.create(R"({"id":"a","name":"a"})", wait).result == Creation::ALREADY_EXISTS,
      "overwrote revision one");
  for (auto expected: {"generated-1", "generated-2"}) {
    auto result = registry.create(R"({"note":"b"})", wait);
    check(result.result == Creation::CREATED && result.tenantId == expected &&
        s.views.at(expected).note == "b", "resolved note or reused generated id");
  }
  TenantInventory inventory(s, 1);
  check(!inventory.edit(admin, "b").wait(wait), "looked up a note");
  auto& m = s.views.at("a");
  applyManifestQuotas(m.quotas, R"({"secretBytes":456,"secrets":2})");
  const auto original = m.quotas;
  for (auto invalid: {R"({"secretBytes":29.999999999999999})", R"({"secrets":2.0000000000000001})",
      R"({"secretBytes":100,"secretBytes":0})", R"({"secretBytes":0,"secretBytes":100})",
      R"({"secretBytes":100,"secretBytes":"bad"})", R"({"secretBytes":100,"secret\u0042ytes":200})",
      R"({"workers":1,"workers":0})", R"({"workers":0,"workers":1})",
      R"({"secretBytes":1,"workers":-2})", R"({"secretBytes":1,"maxWorkerCpuMs":4294967296})",
      R"({"secretBytes":1,"unknown":2})", R"({"secretBytes\u0000x":4})",
      R"({"secretBytes":18446744073709551616})", R"({"secretBytes":1e-400})",
      R"({"secretBytes":1.5})", R"({"secretBytes":"4"})", R"({"secretBytes":null})"}) {
    try {
      applyManifestQuotas(m.quotas, invalid);
      throw std::runtime_error(std::string("accepted invalid quota ") + invalid);
    } catch (const kj::Exception&) {}
    check(m.quotas == original, "partial quota update");
  }
  // The legacy handler also gets an atomic update on decoded quota fields.
  for (std::string body: {R"({"workers":1,"workers":0})", R"({"workers":0,"workers":1})",
      R"({"workers":1,"secrets":"bad"})"}) {
    capnp::MallocMessageBuilder message;
    auto object = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(body.data(), body.size()), object);
    try {
      applyTenantQuotas(m.quotas, object.asReader());
      throw std::runtime_error("accepted duplicate or invalid decoded quota");
    } catch (const kj::Exception&) {}
    check(m.quotas == original, "partial decoded quota update");
  }
  auto large = original;
  applyManifestQuotas(large, R"({ "secret\u0042ytes" : 18446744073709551615, "workers":9007199254740993,
      "secrets": 0.03e+3, "hostnames": 100.00, "logLinesPerSecond": 900e-2 })");
  check(large.secretBytes == UINT64_MAX && large.workers == 9007199254740993ull &&
      large.secrets == 30 && large.hostnames == 100 && large.logLinesPerSecond == 9, "inexact quota");
  auto json = tenantApiJson(m, a);
  for (auto field: {R"("id":"a")", R"("name":"a")", R"("note":"b")", R"("secretBytes":456)", R"("secrets":2)"})
    check(json.find(field) != std::string::npos, "tenant reply");
  try {
    tenantApiJson(m, TenantScope{"b"});
    throw std::runtime_error("authorized by note");
  } catch (const kj::Exception&) {}
  s.pages[""] = {{"absent"}, "a +/"};
  s.pages["a +/"] = {{"a"}, ""};
  check(tenantListJson(inventory, admin).wait(wait) == R"({"tenants":[],"cursor":"a +/"})" &&
      s.trace[s.trace.size() - 2] == "list /1000", "lost cursor on empty page");
  auto page = tenantListJson(inventory, admin, "1", "a +/").wait(wait);
  check(page.find(R"("id":"a")") != std::string::npos && page.ends_with(R"(],"cursor":""})") &&
      s.trace[s.trace.size() - 2] == "list a +//1", "explicit page");
  auto calls = s.trace.size();
  for (auto limit: {"", "-1", "0", "2a", "1001"}) fails(tenantListJson(inventory, admin, limit), wait);
  check(s.trace.size() == calls, "listed before validating limit");
  s.pages["loop"] = {{"a"}, "loop"};
  fails(tenantListJson(inventory, admin, "1", "loop"), wait);
  s.pages["bad"] = {{"a", "generated-1"}, ""};
  fails(tenantListJson(inventory, admin, "1", "bad"), wait);
  s.failRead = "generated-1";
  s.trace.clear();
  fails(tenantListJson(inventory, admin, "2", "bad"), wait);
  check(s.trace == std::vector<std::string>{"list bad/2", "read a", "read generated-1"},
      "second tenant read was not exercised");
  s.failRead.reset();
  check(!tenantRefusal(KJ_EXCEPTION(FAILED, "unrelated storage failure")), "misclassified storage failure");
  try {
    tenantApiJson(manifest("default"), TenantScope{"default"});
    throw std::runtime_error("accepted default tenant scope");
  } catch (const kj::Exception&) {}

  auto east = registry.create(R"({"id":"east","note":"east\u0000west"})", wait);
  check(east.result == Creation::CREATED, "note creation failed");
  auto& view = s.views.at("east");
  view.writer = std::string(16, 'c');
  view.deletion = "null";
  view.quotas = large;
  view.outbound = TenantOutbound{"platform/policy", "Policy", "{}"};
  view = decodeManifest(encodeTenantWrite(view, {}), "east", 1);
  check(view.note == std::string("east\0west", 9) && view.quotas == large, "manifest round trip");
  auto get = tenantApiJson(view, TenantScope{"east"});
  check(get.find(R"("note":"east\u0000west")") != get.npos &&
      get.find(R"("secretBytes":18446744073709551615)") != get.npos &&
      get.find(R"("outbound":{"attached":true})") != get.npos &&
      get.find("platform/policy") == get.npos, "tenant projection");
  view.status = "deleting";
  s.pages["east"] = {{"east"}, std::string("a\0b", 3)};
  auto listing = tenantListJson(inventory, admin, "1", "east").wait(wait);
  check(listing.find(R"("note":"east\u0000west")") != listing.npos &&
      listing.find(R"("status":"deleting")") != listing.npos &&
      listing.find("platform/policy") != listing.npos &&
      listing.ends_with(R"(],"cursor":"a\u0000b"})"), "admin page projection");
  s.marks.insert("a");
  check(registry.create(R"({"id":"a"})", wait).result == Creation::DELETED, "reused a deleted tenant");
}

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

int main(int argc, char** argv) {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  try {
    // Exercise the same request and response adapters from the cowctl HTTP fixture.
    if (argc > 1) {
      Source source;
      Creator registry(source);
      std::string input;
      while (std::getline(std::cin, input)) {
        if (input.starts_with("POST ")) {
          auto result = registry.create(input.substr(5), wait);
          check(result.result == Creation::CREATED, "unexpected creation result");
          std::cout << R"({"tenant":)" << tenantApiJson(source.views.at(result.tenantId), admin)
                    << "}" << std::endl;
        } else {
          check(input.starts_with("GET "), "unexpected method");
          capnp::MallocMessageBuilder message;
          auto query = message.initRoot<json::Json>();
          capnp::JsonCodec().decodeRaw(kj::arrayPtr(input.data() + 4, input.size() - 4), query);
          std::optional<std::string> limit;
          std::string cursor;
          for (auto entry: query.asReader().getObject()) {
            auto value = entry.getValue().getString();
            if (entry.getName() == "limit") limit.emplace(value.begin(), value.size());
            else if (entry.getName() == "cursor") cursor.assign(value.begin(), value.size());
            else throw std::runtime_error("unexpected query field");
          }
          source.pages[""] = limit == "1" ? TenantPage{{"generated-1"}, "a +/"} :
              TenantPage{{"generated-1", "east-2"}, ""};
          source.pages["a +/"] = {{"east-2"}, ""};
          source.trace.clear();
          TenantInventory inventory(source, 1);
          auto page = tenantListJson(inventory, admin, limit, cursor).wait(wait);
          std::cout << source.trace.at(0) << '\n' << page << std::endl;
        }
      }
      return 0;
    }
    identity(wait);
    filtered(wait);
    recheckTrial(wait);
    providers(wait);
    refreshed(wait);
    pages(wait);
    schedules(wait);
    secondRead(wait);
    history(wait);
    recheckPages(wait);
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
