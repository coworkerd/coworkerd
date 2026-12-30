#include "deployment-progress.h"

#include "json.h"

#include <capnp/message.h>

#include <algorithm>
#include <array>
#include <iostream>
#include <set>
#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using state::Changes;
constexpr auto A = "aaaaaaaaaaaaaaaa";
constexpr auto B = "bbbbbbbbbbbbbbbb";

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

Changes change(std::string writer, uint64_t sequence, std::string id, uint64_t revision) {
  Changes page{};
  page.through[writer] = sequence;
  page.entries.emplace_back().revisions[id] = revision;
  return page;
}

ProgressSummary report(const DeploymentProgress& node) {
  return node.summary(10, 4096, {3, "digest"}).value();
}

struct FakeCatalog : DeploymentProgress {
  using DeploymentProgress::DeploymentProgress;

  static auto stage(const std::string& id, uint64_t revision) {
    auto value = std::make_shared<LoadedTenant>();
    value->manifest.tenantId = id;
    value->manifest.status = "active";
    value->manifest.revision = revision;
    return value;
  }

  bool deliver(const RefreshTicket& ticket, std::optional<uint64_t> revision) {
    return finish(ticket, revision ? stage(ticket.tenant, *revision) : nullptr);
  }
  bool install(const std::string& tenant, Tenant view) {
    auto read = begin(tenant);
    return track(read, view->manifest) && finish(read, view);
  }
  void drop(const std::string& tenant) { evict(tenant); }
  uint64_t serving(const std::string& tenant) const {
    auto view = current(tenant);
    return view ? view->manifest.revision : 0;
  }
};

void handoff() {
  // A1 triggers a first load of 8. Place B1 on either side of the
  // synchronous publication. Then time out B's replacement read.
  for (bool publishFirst : {false, true}) {
    FakeCatalog node;
    node.begin("a");
    auto first = node.apply(node.batchVersion(), change(A, 1, "a", 8)).value().at(0);
    auto eight = node.stage("a", 8);
    if (publishFirst) {
      check(node.finish(first, eight) && node.serving("a") == 8 &&
          node.trialReady("a", 8), "first installation split from progress");
    }
    auto next = node.apply(node.batchVersion(), change(B, 1, "a", 9)).value().at(0);
    auto plan = node.planVersion();
    check(!node.finish(first, eight), "stale first ticket");
    // Even returning the newly required revision on A's ticket cannot
    // publish or consume B's ticket.
    check(!node.deliver(first, 9) && node.serving("a") == (publishFirst ? 8u : 0u) &&
        node.planVersion() == plan && !report(node).took({B, 1}, "a"), "late publication");
    check(!node.deliver(next, std::nullopt), "timed out replacement");
    auto summary = report(node);
    check(node.serving("a") == (publishFirst ? 8u : 0u) && summary.loadedTenants == size_t(publishFirst) &&
        summary.took({B, 1}, "a") == !publishFirst && !node.trialReady("a", 9), "false B1 confirmation");
    check(node.deliver(node.begin("a"), 9) && node.serving("a") == 9 &&
        report(node).took({B, 1}, "a"), "retry did not publish");
    node.drop("a");
    check(!node.serving("a"), "evicted slot still serves");
  }

  FakeCatalog node;
  check(!node.deliver(node.begin("a"), 0) && !node.current("a") &&
      !report(node).loadedTenants, "zero revision published on first load");
  check(node.deliver(node.begin("a"), 7), "warm before overlap");
  auto old = node.apply(node.batchVersion(), change(A, 1, "a", 8)).value().at(0);
  auto live = node.apply(node.batchVersion(), change(B, 1, "a", 9)).value().at(0);
  check(!node.deliver(old, 9) && node.serving("a") == 7 && !report(node).took({B, 1}, "a"),
      "older writer installed sufficient revision");
  check(node.deliver(live, 9) && node.serving("a") == 9 && report(node).took({B, 1}, "a"),
      "late reply consumed current ticket");
  auto unknown = node.stage("a", 10);
  unknown->manifest.status = "unknown";
  for (auto candidate : {unknown, node.stage("b", 10), node.stage("a", 0), node.stage("a", 8)}) {
    check(!node.finish(node.begin("a"), candidate) && node.serving("a") == 9,
        "invalid candidate changed slot");
  }
}

void deletion() {
  FakeCatalog node;
  check(node.deliver(node.begin("a"), 9), "active before deletion");
  auto admitted = node.current("a");
  auto plan = node.planVersion();
  auto deleting = node.stage("a", 10);
  deleting->manifest.status = "deleting";
  for (bool timeoutFirst : {false, true}) {
    FakeCatalog overlap;
    check(overlap.deliver(overlap.begin("a"), 9), "active before overlap");
    auto held = overlap.current("a");
    auto before = overlap.planVersion();
    auto old = overlap.begin("a");
    auto next = overlap.apply(0, change(B, 1, "a", 10)).value().at(0);
    if (timeoutFirst) check(!overlap.deliver(next, std::nullopt) && overlap.serving("a") == 9,
        "unconfirmed deletion removed active tenant");
    check(!overlap.finish(old, deleting) && !overlap.serving("a") &&
        overlap.planVersion() != before && report(overlap).took({B, 1}, "a"),
        "superseded verified deletion ignored");
    check(!overlap.deliver(next, std::nullopt) && !overlap.deliver(next, 11) &&
        !overlap.serving("a") && held->manifest.revision == 9, "replacement resurrected tenant");
  }
  // Without a verified deletion a timed-out replacement retains the resident.
  auto ticket = node.apply(node.batchVersion(), change(B, 1, "a", 10)).value().at(0);
  check(!node.deliver(ticket, std::nullopt) && node.serving("a") == 9 &&
      node.planVersion() == plan && !report(node).took({B, 1}, "a"), "timeout lost resident");
  auto stale = node.stage("a", 8);
  stale->manifest.status = "deleting";
  check(!node.finish(node.begin("a"), stale) && node.serving("a") == 9,
      "older deletion cleared a newer slot");
  auto foreign = node.stage("b", 10);
  foreign->manifest.status = "deleting";
  check(!node.finish(node.begin("a"), foreign) && node.serving("a") == 9,
      "another tenant evicted this slot");
  check(node.planVersion() == plan, "rejected deletion invalidated plan");
  auto read = node.begin("a");
  check(!node.finish(read, deleting) && !node.serving("a") &&
      node.planVersion() != plan && !node.trialReady("a", 9), "deleting revision still serves");
  auto summary = report(node);
  check(!summary.loadedTenants && summary.pending.empty() && summary.took({B, 1}, "a") &&
      admitted->manifest.revision == 9, "deletion did not release only the catalog reference");
  plan = node.planVersion();
  check(!node.deliver(read, 11) && !node.finish(node.begin("a"), deleting) &&
      !node.serving("a") && node.planVersion() == plan && !report(node).loadedTenants,
      "retry resurrected tenant or invalidated a cold plan");
  for (uint64_t required : {10, 11}) {
    FakeCatalog resident;
    check(resident.deliver(resident.begin("a"), 9), "install before change");
    auto current = resident.apply(0, change(B, 1, "a", required)).value().at(0);
    check(!resident.finish(current, deleting) && !resident.serving("a"),
        "active revision threshold overrode confirmed deletion");
  }
}

void reverify() {
  FakeCatalog node({{A, 1}});
  const std::string host = "app.example.org", number(32, 'a');
  auto pending = node.stage("a", 9);
  pending->manifest.hostnames[host] = {number, 1};
  pending->manifest.hostnames["alt.example.org"] = {number, 2};
  check(node.install("a", pending), "pending claim");
  auto plan = node.planVersion();
  auto claimed = std::make_shared<LoadedTenant>(*pending);
  claimed->verified.push_back({host, "a", number, 1});
  check(node.install("a", claimed) && node.planVersion() != plan &&
      node.current("a")->verified.size() == 1 && node.through() == state::Cursor{{A, 1}},
      "verified hostname did not invalidate plan at the same revision");
  plan = node.planVersion();
  auto same = std::make_shared<LoadedTenant>(*claimed);
  check(node.install("a", same) && node.planVersion() == plan,
      "identical verified claims invalidated a plan");
  auto alternate = std::make_shared<LoadedTenant>(*pending);
  alternate->verified.push_back({"alt.example.org", "a", number, 2});
  check(node.install("a", alternate) && node.planVersion() != plan && !node.hostname(host, 0) &&
      node.hostname("alt.example.org", 0) == Lookup{node.current("a")},
      "changed hostname with unchanged claim count");
  plan = node.planVersion();
  check(node.install("a", pending) && node.planVersion() != plan &&
      node.current("a")->verified.empty(), "lost hostname did not invalidate plan");
}

// Gap tests without an external answer cache still fence tenant reads.
bool emptyCache(const Changes&) { return true; }

void noShards(const std::string&) {}

void invalidations() {
  for (bool hostname : {true, false}) {
    FakeCatalog node({{A, 1}});
    auto old = node.begin("loading");
    Changes page{};
    page.through[A] = 2;
    auto& entry = page.entries.emplace_back();
    const std::string hit = hostname ? "hit.example.org" : std::string(64, 'a');
    const std::string miss = hostname ? "miss.example.org" : std::string(64, 'b');
    (hostname ? entry.claimedHostnames : entry.deletedNamespaces) = {hit, miss};
    auto stale = node.stage("loading", 9);
    if (hostname) stale->manifest.hostnames[miss] = {std::string(32, 'a'), 1};
    else stale->manifest.workers["w"].namespaces["objects"].id = hit;
    check(node.track(old, stale->manifest), "register lookup before verification");
    std::map<std::string, bool> answers{{hit, true}, {miss, false}, {"other", true}};
    bool paused = true;
    auto invalidate = [&](const Changes& changes) {
      check(!report(node).took({A, 2}, "cold"), "reported during invalidation");
      if (paused) return false;
      for (const auto& change : changes.entries) {
        for (const auto& key : change.claimedHostnames) answers.erase(key);
        for (const auto& key : change.deletedNamespaces) answers.erase(key);
      }
      return true;
    };
    auto confirmed = [&](const std::string& writer, uint64_t sequence) {
      std::array members{MemberProgress{"east", false, 1, report(node)}};
      return deploymentWait({writer, sequence}, "cold", members, true, 10, false).confirmed;
    };
    auto captured = node.batchVersion();
    auto plan = node.planVersion();
    check(!node.apply(captured, page) && !node.apply(captured, page, {}, invalidate, noShards) &&
        node.batchVersion() == captured && node.planVersion() == plan &&
        !confirmed(A, 2) && confirmed(A, 1), "advanced before invalidation");
    check(node.apply(captured, change(B, 1, "cold", 7)).value().empty() &&
        confirmed(B, 1) && !confirmed(A, 2), "stalled an independent writer");
    paused = false;
    check(!node.apply(captured, page, {}, invalidate, noShards) && answers.at(hit) && !answers.at(miss),
        "stale batch changed the cache");
    auto reads = node.apply(node.batchVersion(), page, {}, invalidate, noShards).value();
    check(!answers.contains(hit) && !answers.contains(miss) && answers.at("other") &&
        confirmed(A, 2) && confirmed(B, 1) && node.planVersion() != plan, "stale cached answer");
    check(reads.empty() && !node.finish(old, stale) &&
        !node.serving("loading") && !report(node).loadedTenants, "stale first load accepted");
    auto retry = node.begin("loading");
    auto fresh = node.stage("loading", 9);
    if (hostname) fresh->manifest.hostnames = stale->manifest.hostnames;
    check(node.track(retry, fresh->manifest), "register fresh read");
    if (hostname) fresh->verified.push_back({miss, "loading", std::string(32, 'a'), 1});
    check(node.finish(retry, fresh) && node.serving("loading") == 9 &&
        (!hostname || node.current("loading")->verified.at(0).hostname == miss),
        "fresh read inherited invalidations");
  }
}

void contested() {
  const std::string host = "race.example.org", own = "stable.example.org", number(32, 'a');
  FakeCatalog node;
  auto a = node.stage("a", 1);
  a->manifest.hostnames[host] = {number, 1};
  a->manifest.hostnames[own] = {number, 1};
  a->verified.push_back({own, "a", number, 1});
  auto ticket = node.begin("a");
  check(node.track(ticket, a->manifest), "track contested pair");
  // A stops after writing its manifest. B wins the exact slot and keeps
  // reclaiming it while A verifies its unrelated route and loads content.
  std::array winners{state::Claim{host, "b", std::string(32, 'b'), 1}};
  for (uint64_t i = 1; i <= 100; ++i) {
    auto page = change(B, i, "b", i);
    page.entries.back().claimedHostnames.push_back(host);
    check(node.apply(node.batchVersion(), page, {}, emptyCache).value().empty(), "replaced loser");
  }
  check(node.finish(ticket, a, winners) && node.current("a") &&
      node.current("a")->verified.size() == 1 &&
      node.current("a")->verified.front().hostname == own && node.trialReady("a", 1),
      "losing pair blocked an independent route");

  // Winning a lower slot does not settle a still-pending later sequence.
  auto later = node.stage("a", 2);
  later->manifest.hostnames[host] = {number, 101};
  auto pending = node.begin("a");
  check(node.track(pending, later->manifest), "track pending pair");
  auto page = change(B, 101, "b", 101);
  page.entries.back().claimedHostnames.push_back(host);
  check(node.apply(node.batchVersion(), page, {}, emptyCache).value().empty() &&
      !node.finish(pending, later, winners) && node.serving("a") == 1,
      "earlier winner cleared a later invalidation");
}

void delayedOwners() {
  const std::string host = "race.example.org", other = "stable.example.org", number(32, 'a');
  enum Order { IDLE, DELAYED, EVICTED };
  for (auto order : {IDLE, DELAYED, EVICTED}) {
    FakeCatalog node;
    auto a = node.stage("a", 1);
    for (auto& name : {host, other}) {
      a->manifest.hostnames[name] = {number, 1};
      a->verified.push_back({name, "a", number, 1});
    }
    auto old = node.begin("a");
    check(node.track(old, a->manifest), "track older owner");
    if (order == IDLE) check(node.finish(old, a), "install idle owner");
    auto b = node.stage("b", 2);
    b->manifest.hostnames[host] = {std::string(32, 'b'), 2};
    b->verified.push_back({host, "b", std::string(32, 'b'), 2});
    check(node.install("b", b), "publish new owner before poll");
    if (order == EVICTED) {
      node.drop("b");
      check(!node.hostname(host, 0), "evicted owner stayed in the hostname index");
    }
    if (order != IDLE) {
      check(node.finish(old, a) && node.current("a")->verified.size() == 1,
          "delayed reply restored superseded ownership");
    }
    if (order == EVICTED) check(node.install("b", b), "reinstall winner");
    check(node.current("b")->verified.size() == 1 && node.current("a")->verified.size() == 1 &&
        node.current("a")->verified.front().hostname == other && a->verified.size() == 2,
        "two slots verify the same hostname before poll");
    check(node.install("a", a) && node.current("a")->verified.size() == 1 &&
        node.current("b")->verified.size() == 1, "older reply displaced newer resident");
    check(node.hostname(host, 0) == Lookup{node.current("b")} &&
        node.hostname(other, 0) == Lookup{node.current("a")}, "wrong indexed owner after transfer");
    node.withdraw("a");
    check(!node.hostname(other, 0) && node.hostname(host, 0) == Lookup{node.current("b")},
        "withdrawal removed another tenant's proof");
    auto released = node.stage("b", 3);
    node.observe(released->manifest);
    check(!node.hostname(host, 0), "removed hostname survived manifest observation");
  }
}

void namespaceDeletion() {
  const std::string id(64, 'a'), live(64, 'b');
  for (bool worker : {false, true}) {
    FakeCatalog node;
    auto a = node.stage("a", 3);
    if (worker) a->manifest.workers["w"].namespaces["objects"].id = id;
    else a->manifest.databases["db"].id = id;
    a->manifest.databases["keep"].id = live;
    auto status = [&](Tenant view) {
      return worker ? view->manifest.workers.at("w").namespaces.at("objects").status :
          view->manifest.databases.at("db").status;
    };
    check(node.install("a", a), "install namespace");
    auto held = node.current("a");
    Changes page{};
    page.through[B] = 1;
    page.entries.emplace_back().deletedNamespaces.push_back(id);
    check(!node.apply(0, page, {}, emptyCache) && node.current("a") == held &&
        node.through().empty(), "acknowledged deletion without release hook");
    std::set<std::string> releasing;
    auto release = [&](const std::string& ns) { releasing.insert(ns); };
    if (worker) {
      auto plan = node.planVersion();
      check(!node.apply(0, page, {}, [](const Changes&) { return false; }, release) &&
          status(node.current("a")) == "deleting" && node.planVersion() != plan &&
          releasing.contains(id) && node.through().empty() && node.batchVersion() == 0,
          "stalled cache delayed release or advanced the writer");
    }
    check(node.apply(0, page, {}, emptyCache, release).value().empty() &&
        releasing == std::set<std::string>{id} &&
        status(node.current("a")) == "deleting" && status(held) == "active" &&
        node.current("a")->manifest.databases.at("keep").status == "active" &&
        report(node).took({B, 1}, "a"), "deleted namespace still admits work");
  }
}

void independentLoads() {
  FakeCatalog node;
  auto first = node.begin("a");
  auto waiting = node.begin("waiting");
  auto candidate = node.stage("a", 9);
  candidate->manifest.hostnames["app.example.org"] = {std::string(32, 'a'), 1};
  candidate->manifest.databases["db"].id = std::string(64, 'a');
  auto db = node.begin("db");
  auto stale = node.stage("db", 1);
  stale->manifest.databases["old"].id = std::string(64, 'b');
  check(node.track(first, candidate->manifest) && node.track(db, stale->manifest),
      "register dependencies");
  for (uint64_t i = 1; i <= 100; ++i) {
    auto page = change(B, i, "b", i);
    auto& entry = page.entries.back();
    entry.claimedHostnames.push_back("new" + std::to_string(i) + ".example.org");
    entry.deletedNamespaces.push_back(i == 1 ? std::string(64, 'b') :
        std::string(64 - std::to_string(i).size(), 'c') + std::to_string(i));
    check(node.apply(node.batchVersion(), page, {}, emptyCache, noShards).value().empty(),
        "unrelated changes replaced an unfinished read");
  }
  auto late = node.stage("waiting", 1);
  late->manifest.hostnames["new1.example.org"] = {std::string(32, 'a'), 1};
  check(node.track(waiting, late->manifest) && node.finish(waiting, late),
      "change before registration invalidated a fresh check");
  auto replaced = node.begin("waiting");
  auto replacement = node.begin("waiting");
  check(!node.track(replaced, late->manifest) && !node.finish(replacement, late),
      "superseded ticket registered dependencies or unregistered claim accepted");
  check(!node.track(db, stale->manifest), "double registration cleared deletion");
  check(node.finish(first, candidate) && node.serving("a") == 9,
      "unrelated changes starved first load");
  check(!node.finish(db, stale) && !node.serving("db"),
      "forgot earlier database deletion");
}

void gapDuringOutage() {
  FakeCatalog node({{A, 1}});
  const std::string host = "app.example.org", other = "alt.example.org", number(32, 'a');
  auto a = node.stage("a", 7);
  for (const auto& name : {host, other}) {
    a->manifest.hostnames[name] = {number, 1};
    a->verified.push_back({name, "a", number, 1});
  }
  auto first = node.begin("a");
  check(node.track(first, a->manifest) && node.finish(first, a, {}, {{host, 10}, {other, 12}}),
      "install before gap");
  auto held = node.current("a");
  auto owns = [&](const std::string& name, uint64_t now) {
    auto answer = node.hostname(name, now);
    return answer && std::holds_alternative<Tenant>(*answer) &&
        std::get<Tenant>(*answer)->manifest.tenantId == "a";
  };
  auto unavailable = [&](const std::string& name, uint64_t now) {
    return node.hostname(name, now) == Lookup{LookupError::STORAGE_UNAVAILABLE};
  };
  auto old = node.begin("a");
  check(node.track(old, a->manifest), "pre-gap load");
  Changes gap{};
  gap.recheckLoaded = true;
  gap.through[A] = 3;
  bool cachedMiss = true;
  auto invalidate = [&](const Changes& page) {
    if (page.recheckLoaded) cachedMiss = false;
    return true;
  };
  auto read = node.apply(0, gap, {}, invalidate).value().at(0);
  check(!cachedMiss && owns(host, 8) && !node.finish(old, a) &&
      !report(node).took({A, 3}, "cold"), "gap detection or pre-gap reply");
  check(!node.deliver(read, std::nullopt) && owns(host, 9) &&
      node.current("a", 9)->verified.size() == 2, "early withdrawal on failure");
  check(node.apply(node.batchVersion(), change(B, 1, "cold", 1)).value().empty() &&
      report(node).took({B, 1}, "cold") && report(node).took({A, 1}, "cold") &&
      !report(node).took({A, 3}, "cold"), "gap blocked B or reported A early");
  check(node.apply(node.batchVersion(), change(A, 4, "cold", 5)).value().empty() &&
      node.through().at(A) == 4 && report(node).through.at(A) == 1, "same writer crossed a pending gap");
  auto retry = node.begin("a");
  check(!node.deliver(retry, std::nullopt) && unavailable(host, 10) && owns(other, 10) &&
      node.current("a", 10)->verified.size() == 1 && node.current("a", 10)->verified[0].hostname == other &&
      held->verified.size() == 2 && !node.trialReady("a", 7), "extended or shared deadline");
  // A second gap cannot reset the original deadline or expose A3.
  gap.through[A] = 5;
  auto second = node.apply(node.batchVersion(), gap, {}, invalidate).value().at(0);
  check(unavailable(host, 11) && unavailable(other, 12) && node.serving("a") == 7 &&
      report(node).through.at(A) == 1, "repeat gap reset deadlines or published progress");
  auto beforeRecovery = node.planVersion();
  check(node.track(second, a->manifest) && node.finish(second, a, {}, {{host, 15}, {other, 16}}) &&
      node.planVersion() != beforeRecovery && owns(host, 12) &&
      report(node).took({A, 5}, "a") && node.trialReady("a", 7),
      "successful check did not restore service and progress");
  check(owns(host, 15), "ordinary cache policy changed outside a gap");

  gap.through[A] = 6;
  gap.entries.emplace_back().claimedHostnames.push_back(host);
  auto pending = node.apply(node.batchVersion(), gap, {}, invalidate).value().at(0);
  check(!node.hostname(host, 15) && owns(other, 15), "explicit change ignored in gap");
  Changes explicitChange{};
  explicitChange.through[B] = 2;
  explicitChange.entries.emplace_back().claimedHostnames.push_back(other);
  check(!node.apply(node.batchVersion(), explicitChange, {}, [](const Changes&) { return false; }) &&
      !node.hostname(other, 15) && !report(node).took({B, 2}, "cold"),
      "stalled cache preserved a contradicted owner during recovery");
  check(node.apply(node.batchVersion(), explicitChange, {}, emptyCache).value().empty() &&
      !node.hostname(other, 15) && !node.deliver(pending, std::nullopt) &&
      held->verified.size() == 2, "contrary evidence did not end ownership");
}

// The periodic check has no evidence against a read that is running. That
// read keeps its ticket. An entry in the same delivery still replaces it.
void checkDuringRead() {
  for (bool named : {false, true}) {
    FakeCatalog node({{A, 1}});
    check(node.install("a", node.stage("a", 1)) && node.install("b", node.stage("b", 1)), "install before the check");
    auto running = node.apply(node.batchVersion(), change(A, 2, "a", 2)).value().at(0);
    auto next = node.stage("a", 2);
    check(node.track(running, next->manifest), "refresh did not start");
    auto periodic = named ? change(A, 3, "a", 3) : Changes{};
    periodic.recheckLoaded = periodic.routine = true;
    auto reads = node.apply(node.batchVersion(), periodic, {}, [](const Changes&) { return true; }).value();
    check(reads.size() == (named ? 2u : 1u) && node.pending(running) != named, "wrong reads after the check");
    check(node.finish(running, next) != named,
        named ? "installed a revision below the named one" : "the check discarded a running read");
    for (auto& read : reads) {
      auto view = node.stage(read.tenant, read.tenant == "a" ? 3 : 1);
      check(node.track(read, view->manifest) && node.finish(read, view), "the check's own read failed");
    }
    check(report(node).took({A, named ? 3u : 2u}, "a"), "the check left the deployment unconfirmed");
  }
}

void overlappingGaps() {
  FakeCatalog node;
  check(node.deliver(node.begin("a"), 1), "warm for first gap");
  Changes gap{};
  gap.recheckLoaded = true;
  gap.through[A] = 1;
  auto old = node.apply(0, gap, {}, emptyCache).value().at(0);
  check(node.deliver(node.begin("b"), 1), "load between gaps");
  gap.through = {{B, 1}};
  auto reads = node.apply(1, gap, {}, emptyCache).value();
  check(!node.deliver(old, 2) && report(node).through.empty(), "late recovery released a gap");
  check(node.deliver(reads.at(0), 2) && !node.deliver(reads.at(1), std::nullopt) &&
      report(node).through == state::Cursor{{A, 1}}, "unrelated later load held earlier gap");
  node.drop("b");
  check(report(node).took({B, 1}, "cold"), "eviction did not release gap");

  node.begin("loading");
  gap.through = {{A, 2}};
  auto next = node.apply(node.batchVersion(), gap, {}, emptyCache).value();
  check(node.deliver(next.at(0), 2) && !report(node).took({A, 2}, "cold") &&
      !node.deliver(next.at(1), std::nullopt) && report(node).took({A, 2}, "cold"),
      "abandoned first load held gap");
}

void stalledGap() {
  FakeCatalog node;
  const std::string host = "pending.example.org", number(32, 'a');
  auto a = node.stage("a", 7);
  a->manifest.hostnames[host] = {number, 1};
  a->verified.push_back({host, "a", number, 1});
  auto first = node.begin("a");
  check(node.track(first, a->manifest) && node.finish(first, a, {}, {{host, 10}}), "install owner");
  auto old = node.begin("a");
  check(node.track(old, a->manifest), "pre-gap track");
  Changes gap{};
  gap.recheckLoaded = true;
  gap.through[A] = 2;
  bool miss = true;
  check(!node.apply(0, gap, {}, [&](const Changes&) { miss = false; return false; }) &&
      !miss && !node.finish(old, a) && node.through().empty() &&
      node.hostname(host, 10) == Lookup{LookupError::STORAGE_UNAVAILABLE},
      "stalled gap let old check extend grace");
  check(node.apply(0, change(B, 1, "cold", 1)).value().empty() && report(node).took({B, 1}, "cold"),
      "stalled gap blocked independent writer");
  auto retry = node.apply(node.batchVersion(), gap, {}, emptyCache).value().at(0);
  check(node.track(retry, a->manifest) && node.finish(retry, a) && report(node).took({A, 2}, "a"),
      "retry after stalled invalidation");
}

void transfer() {
  FakeCatalog node;
  const std::string host = "app.example.org", other = "alt.example.org", number(32, 'a');
  auto a = node.stage("a", 9);
  for (auto& name : {host, other}) {
    a->manifest.hostnames[name] = {number, 1};
    a->verified.push_back({name, "a", number, 1});
  }
  check(node.install("a", a), "install first owner");
  auto admitted = node.current("a");
  auto plan = node.planVersion();
  node.begin("b");
  auto page = change(B, 1, "b", 10);
  page.entries.back().claimedHostnames.push_back(host);
  std::map<std::string, std::string> answers{{host, "a"}};
  bool paused = true;
  auto invalidate = [&](const Changes&) {
    check(!report(node).took({B, 1}, "a") && node.current("a") == admitted,
        "partial transfer visible to hook");
    if (paused) return false;
    answers.erase(host);
    return true;
  };
  check(!node.apply(0, page, {}, invalidate) && node.current("a") == admitted &&
      node.planVersion() == plan, "failed invalidation changed owner");
  paused = false;
  auto reads = node.apply(0, page, {}, invalidate).value();
  auto live = node.current("a");
  check(answers.empty() && live->verified.size() == 1 && live->verified.front().hostname == other &&
      live->manifest.hostnames.contains(host) && admitted->verified.size() == 2 &&
      node.planVersion() != plan && report(node).took({B, 1}, "a"), "idle owner retained checked claim");
  auto b = node.stage("b", 10);
  b->manifest.hostnames[host] = {std::string(32, 'b'), 2};
  b->verified.push_back({host, "b", std::string(32, 'b'), 2});
  check(reads.size() == 1 && reads.front().tenant == "b" &&
      node.track(reads.front(), b->manifest) && node.finish(reads.front(), b) && node.current("b")->verified.size() == 1 &&
      node.current("a") == live, "transfer failed to isolate new owner");
  auto old = node.begin("b");
  check(node.track(old, b->manifest), "register before delayed verification");
  page.entries.clear();
  page.entries.emplace_back().claimedHostnames.push_back(host);
  page.through[B] = 2;
  check(node.apply(1, page, {}, emptyCache).value().empty() &&
      !node.finish(old, b) && node.current("b")->verified.empty() &&
      !report(node).took({B, 2}, "b"), "refresh restored invalidated claim");
  auto retry = node.begin("b");
  auto fresh = std::make_shared<LoadedTenant>(*b);
  check(node.track(retry, fresh->manifest) && node.finish(retry, fresh) && node.current("b")->verified.size() == 1 &&
      report(node).took({B, 2}, "b"), "fresh read could not reverify claim");
  page.recheckLoaded = true;
  page.entries.clear();
  check(node.apply(2, page, {}, emptyCache).value().size() == 2 &&
      node.current("a")->verified.empty() && node.current("b")->verified.empty() &&
      node.hostname(host, 0) == Lookup{LookupError::STORAGE_UNAVAILABLE} &&
      live->verified.size() == 1, "missing deadline granted grace");
}

void deliveries() {
  FakeCatalog node({{A, 2}});
  auto before = node.batchVersion();
  check(!node.apply(before, std::nullopt) && node.batchVersion() == before &&
      node.through() == state::Cursor{{A, 2}} && !report(node).took({A, 3}, "cold"),
      "incomplete page cannot advance the writer");
  check(node.apply(before, change(B, 1, "cold", 8)).value().empty(), "cold read");
  check(node.planVersion() == 0 && !node.trialReady("cold", 8), "progress is not a plan");
  check(report(node).took({A, 2}, "cold") && report(node).took({B, 1}, "cold"), "independent writers");
  check(!report(node).took({B, 2}, "cold"), "position short");
  check(!node.apply(before, change(A, 4, "a", 9)), "late page");
  auto version = node.batchVersion();
  check(!node.apply(version, change(A, 1, "a", 9)), "cursor regression");
  check(node.through() == state::Cursor{{A, 2}, {B, 1}} && node.batchVersion() == version &&
      report(node).took({A, 2}, "a"), "regression changed progress");
  auto first = node.begin("a");
  auto initialPlan = node.planVersion();
  auto reads = node.apply(node.batchVersion(), change(A, 3, "a", 9)).value();
  check(node.planVersion() == initialPlan, "scheduling invalidated a plan");
  check(reads.size() == 1 && !node.deliver(first, 8), "first load overtaken");
  check(!node.deliver(reads.front(), std::nullopt) && node.planVersion() == initialPlan,
      "failed first load invalidated a plan");
  check(!node.deliver(reads.front(), 9), "duplicate completion");
  check(report(node).took({A, 3}, "a") && report(node).loadedTenants == 0, "abandoned first load");
  auto retry = node.begin("a");
  check(node.planVersion() == initialPlan && node.deliver(retry, 9) &&
      node.planVersion() != initialPlan, "first installation must invalidate");
  check(node.trialReady("a", 9) && !node.trialReady("a", 10), "tenant revision");
  auto plan = node.planVersion();
  check(plan != 0 && node.through() == state::Cursor{{A, 3}, {B, 1}},
      "installation invalidates without changing positions");
  check(node.deliver(node.begin("a"), 9) && node.planVersion() == plan, "unchanged recheck");
  auto positions = node.through();
  node.localChange();
  check(node.planVersion() != plan && node.through() == positions, "local invalidation");
  auto old = node.begin("a");
  plan = node.planVersion();
  node.drop("a");
  check(node.planVersion() != plan && !node.trialReady("a", 9), "eviction invalidates");
  auto next = node.begin("a");
  check(!node.deliver(old, 11) && node.deliver(next, 10), "eviction and reload");
  check(!node.deliver(node.begin("a"), 9), "no rollback");
  Changes gap{};
  gap.recheckLoaded = true;
  gap.through[B] = 4;
  auto recovery = node.apply(node.batchVersion(), gap, state::Cursor{{B, 15}}, emptyCache).value();
  check(recovery.size() == 1 && node.through() == state::Cursor{{B, 4}}, "discovery is not progress");
  check(!report(node).took({B, 4}, "a") && !node.trialReady("a", 9), "pending across gap");
  check(node.deliver(recovery.front(), 10) && report(node).took({B, 4}, "a"), "gap repaired");
}

void failedLoads() {
  FakeCatalog node({{A, 1}});
  check(node.deliver(node.begin("a"), 9), "warm a");
  for (auto id : {"b", "c"}) check(!node.deliver(node.begin(id), std::nullopt), "timeout");
  auto one = node.summary(1, 4096, {}).value();
  check(one.loadedTenants == 1 && one.pending.empty() && !one.pendingCut &&
      one.took({A, 1}, "a"), "abandoned loads blocked resident");
  Changes gap{};
  gap.recheckLoaded = true;
  auto reads = node.apply(node.batchVersion(), gap, {}, emptyCache).value();
  check(reads.size() == 1 && reads.front().tenant == "a", "gap retried abandoned loads");
  check(node.deliver(reads.front(), 9), "recheck");
  auto plan = node.planVersion();
  auto next = node.apply(node.batchVersion(), change(A, 2, "a", 10)).value().at(0);
  check(node.planVersion() == plan, "scheduled refresh invalidated");
  check(!node.deliver(next, std::nullopt) && node.planVersion() == plan, "failed refresh invalidated");
  check(!report(node).took({A, 2}, "a") && report(node).took({A, 2}, "b") &&
      !node.trialReady("a", 9), "resident not pending");
  check(!node.deliver(node.begin("a"), 9), "lost pending requirement");
  auto retry = node.begin("a");
  check(node.planVersion() == plan && node.deliver(retry, 10) && node.planVersion() != plan &&
      report(node).took({A, 2}, "a"), "refresh installation");
}

void discovery() {
  DeploymentProgress node({{A, 9}, {B, 2}});
  auto page = change(A, 10, "cold", 3);
  page.through[B] = 2;  // unchanged input cursor, no read of B
  check(node.apply(node.batchVersion(), page, state::Cursor{}).value().empty(), "late append");
  check(node.through() == state::Cursor{{A, 10}} && report(node).took({A, 10}, "cold"),
      "discovery erased newer evidence or retained retired writer");
  auto captured = node.batchVersion();
  check(node.apply(captured, Changes{}, state::Cursor{}).has_value() && node.through().empty(),
      "retire writer");
  check(!node.apply(captured, page) && node.through().empty(), "late reply after retirement");
}

void coalescing() {
  for (bool highFirst : {false, true}) {
    FakeCatalog node;
    check(node.deliver(node.begin("a"), 3), "initial");
    auto page = change(A, 1, "a", highFirst ? 9 : 5);
    page.through[B] = 1;
    page.entries.push_back(change(B, 1, "a", highFirst ? 5 : 9).entries.front());
    auto reads = node.apply(node.batchVersion(), page).value();
    check(reads.size() == 1 && !node.deliver(reads.front(), 8) && node.serving("a") == 3,
        "one read at highest revision");
    for (auto writer : {A, B}) check(!report(node).took({writer, 1}, "a"), "both writers pending");
    check(node.deliver(node.begin("a"), 9), "caught up");
    for (auto writer : {A, B}) check(report(node).took({writer, 1}, "a"), "both writers confirmed");
    check(!node.apply(node.batchVersion(), std::nullopt, state::Cursor{}) &&
        node.through().size() == 2, "incomplete discovery");
  }
}

void overlapping() {
  FakeCatalog node;
  auto first = node.begin("a");
  check(node.deliver(first, 9) && !node.deliver(first, 10), "successful ticket reused");
  check(node.deliver(node.begin("b"), 3) && node.trialReady("a", 8) &&
      !node.trialReady("b", 8), "trial isolation");
  for (int i = 0; i < 2; ++i) check(!node.deliver(node.begin("a"), 8), "rollback installed");
  check(node.deliver(node.begin("a"), 9), "restore a");
  auto old = node.begin("a");
  auto next = node.begin("a");
  check(!node.deliver(old, 10) && !node.deliver(next, std::nullopt) &&
      !node.trialReady("a", 9), "superseded ticket accepted");
  auto gap = change(A, 1, "a", 11);
  gap.recheckLoaded = true;
  auto reads = node.apply(node.batchVersion(), gap, {}, emptyCache).value();
  check(reads.size() == 2 && reads[0].tenant == "a" && reads[1].tenant == "b",
      "gap missed resident");
  check(!node.deliver(reads[0], std::nullopt) && node.deliver(reads[1], 3), "gap outcomes");
  auto low = node.apply(node.batchVersion(), change(B, 1, "a", 5)).value().at(0);
  check(!node.deliver(low, 10) && node.deliver(node.begin("a"), 11), "lower batch replaced requirement");
}

void membership() {
  DeploymentProgress node({{A, 7}});
  auto fresh = report(node);
  const state::ChangeKey key{A, 7};
  std::vector<MemberProgress> members{
    {"at-limit", false, 10, fresh}, {"draining", true, 1, fresh},
    {"stale", false, 11, fresh}, {"missing", false, 0, {}},
    {"unknown-age", false, {}, fresh}, {"behind", false, 0, report(DeploymentProgress{})}};
  auto decide = [&](bool complete, bool timeout) {
    return deploymentWait(key, "a", members, complete, 10, timeout);
  };
  auto waiting = decide(true, false);
  check(!waiting.confirmed && waiting.keepWaiting, "wait for members");
  auto end = decide(true, true);
  check(!end.confirmed && !end.keepWaiting && end.unconfirmed == std::vector<std::string>{
      "draining", "stale", "missing", "unknown-age", "behind"}, "timeout names");
  members.resize(1);
  check(!decide(false, false).confirmed, "partial membership");
  check(decide(true, false).confirmed && !decide(true, false).keepWaiting, "current membership only");
  node.begin("a");
  members.push_back({"joining", false, 0, report(node)});
  check(!decide(true, false).confirmed, "pending member joined");
  members.clear();
  check(!decide(true, true).confirmed, "missing membership");
}

void verifyJson(const ProgressSummary& summary, bool cut) {
  auto bytes = summary.json();
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<capnp::JsonValue>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), root);
  auto data = root.asReader();
  auto through = json::field(data, "through");
  auto pending = json::field(data, "pending").getArray();
  check(json::text(data, "coverage") == "loaded" && json::field(data, "tenants").getNumber() == 2 &&
      json::field(data, "writersCut").getBoolean() == cut &&
      !json::field(data, "pendingCut").getBoolean(), "serialized counts and flags");
  check(pending.size() == 2 && pending[0].getString() == "a" &&
      pending[1].getString() == "b", "serialized pending names");
  check(through.getObject().size() == (cut ? 1u : 2u) && json::field(through, A).getNumber() == state::MAX_COUNTER &&
      (cut || json::field(through, B).getNumber() == 1), "serialized writer positions");
  if (!cut) {
    check(json::field(data, "workers").getNumber() == 5 && json::text(data, "digest") == "a\"b",
        "serialized loaded stats");
  }
}

void ceiling() {
  constexpr size_t ceiling = 256 * 1024;
  // A 16-character writer and a one-digit position use 21 bytes with
  // the separator. Widen positions until the complete report fits exactly.
  state::Cursor writers;
  auto available = ceiling - ProgressSummary{}.json().size() + 1;
  for (size_t i = 0; i < available / 21; ++i) {
    auto id = std::to_string(i);
    writers.emplace(std::string(16 - id.size(), '0') + id, 1);
  }
  auto row = writers.begin();
  for (size_t extra = available % 21; extra; --extra) (row++)->second = 10;
  auto exact = DeploymentProgress(writers).summary(0, ceiling + 1, {}).value();
  check(!exact.writersCut && exact.json().size() == ceiling, "exact 256 KiB fit");
  row->second = 10;
  auto over = DeploymentProgress(writers).summary(0, ceiling + 1, {}).value();
  check(over.writersCut && over.through.size() + 1 == writers.size() &&
      over.json().size() <= ceiling, "one byte over 256 KiB");
}

void bounds() {
  DeploymentProgress node({{A, state::MAX_COUNTER}, {B, 1}});
  node.begin("a");
  auto none = node.summary(0, 4096, {}).value();
  check(none.pendingCut && none.pending.empty() && !none.took({B, 1}, "other"), "zero pending slots");
  node.begin("b");
  const LoadedStats stats{5, "a\"b"};
  auto full = node.summary(2, 4096, stats).value();
  verifyJson(full, false);
  check(full.json().find("\"coverage\":\"loaded\"") != std::string::npos &&
      full.json().find("\"workers\":5") != std::string::npos && full.loadedTenants == 2 &&
      full.json().find("a\\\"b") != std::string::npos, "local stats and escaped digest");
  check(!full.pendingCut && full.took({A, state::MAX_COUNTER}, "other"), "complete pending list");
  auto cut = node.summary(1, 4096, stats).value();
  check(cut.pendingCut && cut.pending.size() == 1 && !cut.took({B, 1}, "other"), "cut fails closed");
  check(cut.json().find("\"pendingCut\":true") != std::string::npos, "visible truncation");
  bool sawWriterCut = false, sawPendingCut = false, decodedCut = false;
  for (size_t bytes = 0; bytes <= full.json().size(); ++bytes) {
    auto item = node.summary(2, bytes, stats);
    if (!item) continue;
    check(item->json().size() <= bytes, "whole summary budget");
    if (item->pending.size() < 2) {
      sawPendingCut = true;
      check(item->pendingCut, "pending byte cut");
    }
    if (item->through.size() == 1 && !decodedCut) {
      verifyJson(*item, true);
      decodedCut = true;
    }
    if (!item->through.contains(B)) {
      sawWriterCut = true;
      check(item->writersCut && !item->took({B, 1}, "other"), "omitted writer");
    }
  }
  check(decodedCut && sawWriterCut && sawPendingCut && !node.summary(2, 0, stats), "envelope");
  check(!node.summary(2, 1000000, {1, std::string(300000, 'x')})->local, "node summary maximum");
  check(node.summary(2, full.json().size(), stats)->json() == full.json(), "exact fit");
}

// The first read of a was issued on the east node before the six events.
// West has only b. A new writer changes a. A gap on the old writer forces
// both nodes to recheck their own residents. Compare with an independent
// record of which changes and completions have happened after every step.
void orders() {
  enum Event { LOAD, EVICT, RESTART, GAP, FAILURE, LATE };
  std::array events{LOAD, EVICT, RESTART, GAP, FAILURE, LATE};
  size_t count = 0;
  do {
    ++count;
    FakeCatalog east({{A, 1}}), west({{A, 1}});
    auto old = east.begin("a");
    check(west.deliver(west.begin("b"), 1), "warm west");
    bool resident = true, pending = true, original = true, restarted = false, gap = false;
    bool installed = false, gapPending = false;
    for (auto event : events) {
      switch (event) {
        case LOAD:
          check(east.deliver(east.begin("a"), 7), "fresh load");
          gapPending = false;
          resident = installed = true;
          pending = false;
          original = false;
          break;
        case EVICT:
          gapPending = false;
          east.drop("a");
          resident = installed = pending = original = false;
          break;
        case RESTART: {
          auto page = change(B, 1, "a", 6);
          check(east.apply(east.batchVersion(), page).value().size() == size_t(resident), "east refresh");
          check(west.apply(west.batchVersion(), page).value().empty(), "west cold");
          restarted = true;
          pending = resident;
          original = false;
          break;
        }
        case GAP: {
          Changes page{};
          page.recheckLoaded = true;
          page.through[A] = 3;
          check(east.apply(east.batchVersion(), page, {}, emptyCache).value().size() == size_t(resident), "east gap");
          check(west.apply(west.batchVersion(), page, {}, emptyCache).value().size() == 1, "west gap");
          gapPending = resident;
          gap = true;
          pending = resident;
          original = false;
          break;
        }
        case FAILURE:
          if (resident) {
            check(!east.deliver(east.begin("a"), std::nullopt), "failure");
            if (!installed) gapPending = false;
            pending = resident = installed;
            original = false;
          }
          break;
        case LATE:
          check(east.deliver(old, 1) == original, "late completion");
          if (original) {
            pending = false;
            installed = true;
          }
          break;
      }
      check((east.serving("a") != 0) == installed && west.serving("b") == 1, "serving state");
      auto e = report(east), w = report(west);
      check(e.took({B, 1}, "a") == (restarted && !pending), "east new writer");
      check(w.took({B, 1}, "a") == restarted, "west new writer");
      check(e.took({A, 1}, "a") == !pending, "east old writer");
      check(w.took({A, 1}, "b") == !gap, "west old writer");
      check(e.took({A, 3}, "b") == (gap && !gapPending) && !w.took({A, 3}, "a"), "gap cursor");
    }
  } while (std::next_permutation(events.begin(), events.end()));
  check(count == 720, "complete schedules");
}
}  // namespace

int main() {
  try {
    handoff();
    contested();
    delayedOwners();
    namespaceDeletion();
    deletion();
    reverify();
    independentLoads();
    gapDuringOutage();
    checkDuringRead();
    overlappingGaps();
    stalledGap();
    transfer();
    invalidations();
    deliveries();
    failedLoads();
    discovery();
    overlapping();
    coalescing();
    membership();
    bounds();
    orders();
    ceiling();
  } catch (const std::exception& e) {
    std::cerr << "progress failed: " << e.what() << '\n';
    return 1;
  }
}
