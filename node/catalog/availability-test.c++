#include "availability.h"
#include "catalog-test-limits.h"
#include "../egress-lease.h"
#include "state/route-rule.h"

#include <kj/debug.h>

#include <algorithm>
#include <iostream>
#include <map>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;
using namespace coworkerd::state;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

Tenant tenant(std::string id, bool attached = false) {
  auto view = std::make_shared<LoadedTenant>();
  view->manifest.tenantId = std::move(id);
  view->manifest.revision = 1;
  view->manifest.status = "active";
  if (attached) view->manifest.outbound = TenantOutbound{"provider/guard", "Policy"};
  return view;
}

void refused(const PreparedTenants& result, unsigned status, std::string_view code, bool retryable,
    std::optional<uint64_t> seconds = {}) {
  auto error = std::get_if<Refusal>(&result);
  check(error && error->status == status && error->code == code && !error->dispatched &&
      error->retryable == retryable && error->retryAfterSeconds == seconds &&
      !error->reason.empty(), "wrong refusal or incomplete pair accepted");
  if (code == "WORKER_INVALID")
    check(error->reason.contains("provider/guard") && error->reason.contains("Policy"), "unnamed policy");
}

void matrix(kj::WaitScope& wait) {
  auto app = tenant("app", true), provider = tenant("provider");
  unsigned resolutions = 0, windows = 0;
  uint64_t remaining = 1001;
  ResolvedTenants reply;
  Availability node([&](Tenant) -> kj::Promise<ResolvedTenants> {
    ++resolutions;
    co_return reply;
  }, [&] { ++windows; return remaining; });
  auto prepare = [&](Lookup selected) { return node.prepare(std::move(selected)).wait(wait); };

  for (bool policy : {false, true}) {
    auto fail = [&](LookupError error) {
      reply = error;
      unsigned before = resolutions;
      auto result = prepare(policy ? Lookup{app} : Lookup{error});
      check(resolutions == before + policy, "resolved twice or after a failed selection");
      return result;
    };
    refused(fail(LookupError::STORAGE_UNAVAILABLE), 503, "STORAGE_UNAVAILABLE", true);
    refused(fail(LookupError::CACHE_FULL), 503, "CACHE_FULL", true);
    if (policy) refused(fail(LookupError::NOT_FOUND), 503, "WORKER_INVALID", false);
    else refused(fail(LookupError::NOT_FOUND), 404, "ROUTE_NOT_FOUND", false);
    for (auto [ms, seconds] : std::map<uint64_t, uint64_t>{{0, 1}, {1, 1}, {1000, 1}, {1001, 2},
             {UINT64_MAX, UINT64_MAX / 1000 + 1}}) {
      remaining = ms;
      refused(fail(LookupError::MISS_LIMIT), 503, "MISS_LIMIT", true, seconds);
    }
  }
  check(windows == 10, "queried the window outside throttling");

  for (auto bad : {RequestTenants{app, {}}, RequestTenants{app, Tenant{}},
                   RequestTenants{app, tenant("other")}, RequestTenants{tenant("app", true), provider}}) {
    reply = bad;
    refused(prepare(app), 503, "WORKER_INVALID", false);
  }
  auto local = tenant("provider", true);
  reply = RequestTenants{local, provider};
  refused(prepare(local), 503, "WORKER_INVALID", false);
  reply = RequestTenants{local, local};
  check(std::get<RequestTenants>(prepare(local)).outbound == local, "local policy changed snapshot");
  auto plain = tenant("plain");
  reply = LookupError::NOT_FOUND;
  refused(prepare(plain), 503, "STORAGE_UNAVAILABLE", true);
  reply = RequestTenants{plain, provider};
  refused(prepare(plain), 503, "STORAGE_UNAVAILABLE", true);
  reply = RequestTenants{plain, {}};
  check(!std::get<RequestTenants>(prepare(plain)).outbound, "attached policy to plain tenant");

  Availability lost([](Tenant) -> kj::Promise<ResolvedTenants> {
    return KJ_EXCEPTION(DISCONNECTED, "provider read lost");
  }, [] { return 0; });
  refused(lost.prepare(app).wait(wait), 503, "STORAGE_UNAVAILABLE", true);
}

void outcomes(kj::WaitScope& wait) {
  auto app = tenant("app", true), provider = tenant("provider");
  Availability node([&](Tenant selected) -> kj::Promise<ResolvedTenants> {
    check(selected == app, "reselected tenant");
    return ResolvedTenants{RequestTenants{app, provider}};
  }, [] { return 0; });
  node.refreshFinished({"app", 1}, RefreshOutcome::FAILED);
  node.refreshFinished({"other", 2}, RefreshOutcome::FAILED);
  node.pollFinished(PollOutcome::OK);
  node.refreshFinished({"other", 3}, RefreshOutcome::VERIFIED);
  check(node.status() == AvailabilityStatus::DEGRADED &&
      node.failedRefreshes() == std::set<std::string>{"app"}, "lost a sibling's failure");
  node.pollFinished(PollOutcome::FAILED);
  node.pollFinished(PollOutcome::OK);
  check(node.status() == AvailabilityStatus::DEGRADED &&
      node.failedRefreshes() == std::set<std::string>{"app"}, "poll recovery cleared tenant failure");
  node.pollFinished(PollOutcome::FAILED);
  node.refreshFinished({"app", 4}, RefreshOutcome::RETIRED);
  check(node.failedRefreshes().empty() && node.status() == AvailabilityStatus::DEGRADED, "lost poll failure");

  auto held = std::get<RequestTenants>(node.prepare(app).wait(wait));
  // Even a warm pair requires the original durable event lease. A retained
  // budget alone cannot authorize policy execution after the deadline.
  InvocationLeaseState lease{"tree", {3, 1}, 2, 100, {}, "fixture"};
  lease.executionSource = InvocationExecutionSource{"app/caller", "v1", "copy", 1};
  lease.budgetHeld = true;
  EgressInvocation event{*lease.executionSource, "event", true, false};
  check(debitEgressEvent(event, &lease, held.outbound.has_value(), false, 99) == EgressDebit::charged &&
      debitEgressEvent(event, &lease, held.outbound.has_value(), false, 100) == EgressDebit::expired &&
      lease.budget.remaining == 2, "warm pair bypassed lease");

  node.pollFinished(PollOutcome::OK);
  check(node.status() == AvailabilityStatus::HEALTHY, "poll did not recover");
}

void stopped(kj::WaitScope& wait, PollOutcome afterMarker) {
  auto app = tenant("app", true), provider = tenant("provider");
  unsigned calls = 0;
  auto delayed = kj::newPromiseAndFulfiller<ResolvedTenants>();
  Availability node([&](Tenant) -> kj::Promise<ResolvedTenants> {
    ++calls;
    return kj::mv(delayed.promise);
  }, [] { return 0; });
  auto pending = node.prepare(app);
  check(!pending.poll(wait), "provider did not stall");
  node.pollFinished(PollOutcome::INVALID_BUCKET);
  node.pollFinished(afterMarker);
  delayed.fulfiller->fulfill(ResolvedTenants{RequestTenants{app, provider}});
  refused(pending.wait(wait), 503, "STORAGE_UNAVAILABLE", true);
  refused(node.prepare(app).wait(wait), 503, "STORAGE_UNAVAILABLE", true);
  check(node.status() == AvailabilityStatus::STOPPED && calls == 1, "resumed after invalid marker");
}

constexpr auto writer = "0000000000000001";
struct Store final: CatalogSource, ContentGraph {
  uint64_t now = 0, revision = 1;
  bool down = false, failOld = false;
  unsigned reads = 0, coldReads = 0, claims = 0;
  std::map<std::string, kj::Promise<void>> stalls;

  uint64_t monotonicMs() const override { return now; }
  kj::Promise<std::optional<Manifest>> read(std::string id) override {
    ++reads;
    Manifest view{};
    view.tenantId = id;
    view.status = "active";
    view.revision = revision;
    if (id == "default") {
      view.workers["system"].routes.push_back({"*", "/"});
    } else if (id == "warm") {
      view.outbound = TenantOutbound{"provider/guard", "Policy"};
      view.hostnames["ready.test"] = {"owner", 1};
      view.workers["caller"].routes.push_back({"ready.test", "/app"});
    } else if (id == "cold") {
      view.workers["caller"].routes.push_back({"*", "/cold"});
      ++coldReads;
      if (auto gate = stalls.extract("cold")) co_await kj::mv(gate.mapped());
    }
    KJ_REQUIRE(!down, "read failed");
    co_return view;
  }
  kj::Promise<std::optional<Claim>> latest(std::string host) override {
    ++claims;
    KJ_REQUIRE(!down, "claim failed");
    if (host == "ready.test") co_return Claim{host, "warm", "owner", 1};
    co_return std::nullopt;
  }
  kj::Promise<std::vector<CodeObject>> content(const Manifest& view) override {
    if (view.tenantId == "warm" && view.revision == 2) {
      if (auto gate = stalls.extract("warm")) co_await kj::mv(gate.mapped());
      KJ_REQUIRE(!failOld, "late content failure");
    }
    co_return std::vector<CodeObject>{};
  }
  kj::Promise<std::optional<NamespaceRegistration>> registration(std::string) override {
    throw std::logic_error("unexpected namespace");
  }
  std::vector<CodeKey> references(const Manifest&) const override { return {}; }
  std::vector<CodeKey> references(const CodeObject&) const override { return {}; }
  bool matchesDefinition(const Manifest&, const CodeObject&) const override { return false; }
  Tenant selectRoute(std::string_view host, std::string_view path, std::span<const Tenant> views) const override {
    std::vector<RouteCandidate> candidates;
    for (auto& view : views) candidates.push_back({view->manifest, view->verified});
    auto match = state::selectRoute(host, path, candidates, "base.test");
    if (match) for (auto& view : views) if (view->manifest.tenantId == match->tenantId) return view;
    return {};
  }
};

struct Fixture {
  Store store;
  TenantCatalog catalog;
  Availability node;
  kj::WaitScope& wait;
  unsigned calls = 0;

  Fixture(kj::WaitScope& wait, CatalogLimits limits = fixtureLimits(4, 8, 100, 100, 1000, 200))
      : catalog(store, limits, "base.test", store),
        node([this](Tenant selected) -> kj::Promise<ResolvedTenants> {
          ++calls;
          if (!selected->manifest.outbound) co_return RequestTenants{selected, {}};
          // Dependencies keeps the caller resident until the provider lookup ends.
          catalog.pin(selected);
          KJ_DEFER(catalog.unpin(selected->manifest.tenantId));
          auto result = co_await catalog.byId("provider");
          if (auto error = std::get_if<LookupError>(&result)) co_return *error;
          co_return RequestTenants{selected, std::get<Tenant>(result)};
        }, [this] { return catalog.missRetryAfterMs(); }), wait(wait) {
    catalog.start({{writer, 1}}).wait(wait);
  }
  PreparedTenants request(std::string host, std::string path) {
    return node.prepare(catalog.route(std::move(host), std::move(path)).wait(wait)).wait(wait);
  }
  RequestTenants warm(uint64_t revision) {
    auto pair = std::get<RequestTenants>(request("ready.test", "/app"));
    check(pair.source->manifest.revision == revision && pair.outbound &&
        (*pair.outbound)->manifest.revision == (revision == 3 ? 3 : 1), "mixed warm pair");
    return pair;
  }
};

// A cold policy failure belongs to this request. A retry following a
// successful resident recheck must resolve the selected source afresh.
void policyRecovery(kj::WaitScope& wait) {
  Fixture f(wait);
  auto warm = f.catalog.route("ready.test", "/app").wait(wait);
  f.store.down = true;
  const auto before = f.store.reads;
  refused(f.node.prepare(warm).wait(wait), 503, "STORAGE_UNAVAILABLE", true);
  f.store.down = false;
  auto first = f.warm(1);
  check(first.source == std::get<Tenant>(warm) && f.store.reads == before + 2, "cached policy failure");
  f.store.down = true;
  try {
    f.catalog.refresh({{{writer, 2}}, {Change{{{"provider", 2}}, {}, {}}}, false}).wait(wait);
    throw std::runtime_error("failed policy refresh accepted");
  } catch (const kj::Exception&) {}
  f.node.refreshFinished({"provider", 1}, RefreshOutcome::FAILED);
  f.node.pollFinished(PollOutcome::OK);
  check(f.warm(1).outbound == first.outbound && f.node.status() == AvailabilityStatus::DEGRADED,
      "lost provider or failure after unrelated poll");
  f.store.down = false;
  f.store.revision = 2;
  f.catalog.refresh({{{writer, 2}}, {Change{{{"provider", 2}}, {}, {}}}, false}).wait(wait);
  f.node.refreshFinished({"provider", 2}, RefreshOutcome::VERIFIED);
  auto next = std::get<RequestTenants>(f.request("ready.test", "/app"));
  check(next.source == first.source && (*next.outbound)->manifest.revision == 2 &&
      (*first.outbound)->manifest.revision == 1 && f.node.status() == AvailabilityStatus::HEALTHY,
      "replaced in-flight provider or skipped recovery");
  f.catalog.evict();
  f.catalog.evict();
  check(f.catalog.loadedIds() == std::vector<std::string>{"default"} &&
      first.source->manifest.tenantId == "warm" && (*first.outbound)->manifest.revision == 1,
      "eviction changed held pair");
}

void window(kj::WaitScope& wait) {
  Fixture partial(wait, fixtureLimits(4, 8, 100, 2, 2500, 200));
  partial.store.now = 1;
  check(partial.catalog.missRetryAfterMs() == 0, "unused allowance");
  check(std::holds_alternative<Tenant>(partial.catalog.byId("warm").wait(wait)), "first reservation");
  check(partial.catalog.missRetryAfterMs() == 0, "one reservation left");
  check(std::holds_alternative<Tenant>(partial.catalog.byId("cold").wait(wait)), "second reservation");
  check(partial.catalog.missRetryAfterMs() == 2499, "spent allowance");

  Fixture f(wait, fixtureLimits(4, 8, 100, 1, 2500, 200));
  auto& s = f.store;
  s.now = 3100;
  refused(f.request("ready.test", "/app"), 503, "MISS_LIMIT", true, 3);
  check(f.calls == 1, "first miss did not reach policy");
  s.now += 1499;
  refused(f.request("base.test", "/cold"), 503, "MISS_LIMIT", true, 2);
  ++s.now;
  refused(f.request("base.test", "/cold"), 503, "MISS_LIMIT", true, 1);
  check(!s.coldReads && f.calls == 1, "throttled lookup read storage");
  s.now += 1000;
  check(f.catalog.missRetryAfterMs() == 0, "window did not expire");
  f.warm(1);
  check(f.catalog.missRetryAfterMs() == 2500, "new window");
  s.now += 1700;
  f.warm(1);
  check(f.catalog.missRetryAfterMs() == 800, "warm hit changed window");
  auto calls = f.calls;
  refused(f.request("ready.test", "/cold"), 404, "ROUTE_NOT_FOUND", false);
  check(calls == f.calls && !s.coldReads, "owned miss fell back");
}

void delayedRefusal(kj::WaitScope& wait, uint64_t allowance) {
  Fixture f(wait, fixtureLimits(4, 8, 100, allowance, 2500, 200));
  f.store.now = 1;
  if (allowance) f.catalog.byId("other").wait(wait);
  auto reads = f.store.reads;
  refused(f.request("base.test", "/cold"), 503, "MISS_LIMIT", true, 3);
  auto delayed = f.catalog.route("base.test", "/cold").wait(wait);
  f.store.now = 3000;
  check(f.catalog.missRetryAfterMs() == 0, "expired window retained a delay");
  refused(f.node.prepare(delayed).wait(wait), 503, "MISS_LIMIT", true, 1);
  check(f.store.reads == reads && !f.calls, "refusal caused a read or resolution");

  if (allowance) {
    auto pair = std::get<RequestTenants>(f.request("base.test", "/cold"));
    check(pair.source->manifest.tenantId == "cold" && f.store.coldReads == 1, "no retry after expiry");
    return;
  }
  // Retry once per second across another window. The resident system
  // route remains usable without spending a reservation.
  for (auto seconds : {3, 2, 1, 3}) {
    refused(f.request("base.test", "/cold"), 503, "MISS_LIMIT", true, seconds);
    auto pair = std::get<RequestTenants>(f.request("base.test", "/"));
    check(pair.source->manifest.tenantId == "default" && f.store.reads == reads && !f.store.claims,
        "zero allowance read storage or refused a warm hit");
    f.store.now += 1000;
  }
}

void capacity(kj::WaitScope& wait) {
  Fixture full(wait, fixtureLimits(2, 8, 100, 10, 1000, 200));
  full.catalog.pin(std::get<Tenant>(full.catalog.byId("warm").wait(wait)));
  refused(full.request("ready.test", "/app"), 503, "CACHE_FULL", true);
  full.catalog.unpin("warm");
  refused(full.request("ready.test", "/app"), 503, "CACHE_FULL", true);

  Fixture spare(wait, fixtureLimits(3, 8, 100, 10, 1000, 200));
  spare.catalog.pin(std::get<Tenant>(spare.catalog.byId("other").wait(wait)));
  refused(spare.request("ready.test", "/app"), 503, "CACHE_FULL", true);
  spare.catalog.unpin("other");
  spare.warm(1);
  check(spare.catalog.loadedIds() == std::vector<std::string>{"default", "provider", "warm"},
      "provider evicted caller");
}

// W/H admit and finish a warm request, C/F start and release a cold
// read, D/R lose and restore storage, L releases revision 2's old read.
// Catalog invalidation can cancel the old operation before L.
void schedule(kj::WaitScope& wait, const std::string& order, bool gap, bool failOld) {
  Fixture f(wait);
  auto& s = f.store;
  f.warm(1);
  auto oldGate = kj::newPromiseAndFulfiller<void>();
  s.stalls.emplace("warm", kj::mv(oldGate.promise));
  s.revision = 2;
  s.failOld = failOld;
  auto old = f.catalog.refresh({{{writer, 2}}, {Change{{{"warm", 2}}, {}, {}}}, false});
  check(!old.poll(wait), "old read did not stall");

  uint64_t revision = 1, pinned = 0;
  unsigned expectedReads = 0;
  bool cached = false, recovered = false;
  RequestTenants held;
  auto coldGate = kj::newPromiseAndFulfiller<void>();
  std::optional<kj::Promise<Lookup>> cold;
  auto checkCold = [&](const PreparedTenants& result) {
    const auto& pair = std::get<RequestTenants>(result);
    check(pair.source->manifest.tenantId == "cold" &&
        pair.source->manifest.revision == (recovered ? 3 : 2) && !pair.outbound, "wrong cold snapshot");
  };
  for (char event : order) {
    switch (event) {
      case 'W':
        pinned = revision;
        held = f.warm(revision);
        break;
      case 'H':
        check(held.source->manifest.revision == pinned && (*held.outbound)->manifest.revision ==
            (pinned == 3 ? 3 : 1), "changed admitted pair");
        held = {};
        break;
      case 'D':
        s.down = true;
        f.node.pollFinished(PollOutcome::FAILED);
        break;
      case 'C':
        ++expectedReads;
        s.stalls.emplace("cold", kj::mv(coldGate.promise));
        cold.emplace(f.catalog.route("base.test", "/cold"));
        check(!cold->poll(wait), "cold read did not stall");
        break;
      case 'F': {
        if (coldGate.fulfiller->isWaiting()) coldGate.fulfiller->fulfill();
        auto result = f.node.prepare(cold->wait(wait)).wait(wait);
        cold.reset();
        if (s.down) refused(result, 503, "STORAGE_UNAVAILABLE", true);
        else {
          checkCold(result);
          cached = true;
        }
        break;
      }
      case 'L': {
        if (oldGate.fulfiller->isWaiting()) oldGate.fulfiller->fulfill();
        bool failed = false;
        try {
          old.wait(wait);
        } catch (const kj::Exception&) {
          failed = true;
        }
        check(failed == (failOld && !recovered), "old read resolved incorrectly");
        if (!recovered) {
          if (!failed) revision = 2;
          f.node.refreshFinished({"warm", 1}, failed ? RefreshOutcome::FAILED : RefreshOutcome::VERIFIED);
        }
        break;
      }
      case 'R': {
        s.down = false;
        s.revision = revision = 3;
        recovered = true;
        if (cold || cached) {
          ++expectedReads;
          cached = true;
        }
        Changes changes{{{writer, 3}}, {}, gap};
        if (!gap) changes.entries.push_back(Change{{{"warm", 3}, {"cold", 3}, {"provider", 3}}, {}, {}});
        f.catalog.refresh(std::move(changes)).wait(wait);
        f.node.pollFinished(PollOutcome::OK);
        f.node.refreshFinished({"warm", 2}, RefreshOutcome::VERIFIED);
        break;
      }
    }
    auto reads = s.reads, claims = s.claims;
    f.warm(revision);
    if (cached) checkCold(f.request("base.test", "/cold"));
    check(s.reads == reads && s.claims == claims, "reread resident");
    check(s.coldReads == expectedReads &&
        std::ranges::count(f.catalog.loadedIds(), "cold") == cached, "wrong cold reads or residency");
    check(f.catalog.applied().at(writer) == revision, "stale progress");
    if (s.down) {
      refused(f.request("unknown.test", "/cold"), 503, "STORAGE_UNAVAILABLE", true);
      check(s.claims == claims + 1 && s.reads == reads, "cached claim failure or path fallback");
    }
  }
  checkCold(f.request("base.test", "/cold"));
  check(s.coldReads == expectedReads + !cached && f.node.status() == AvailabilityStatus::HEALTHY,
      "failed first retry or stale failure");
}

void orders(kj::WaitScope& wait) {
  std::string events = "CDFHLRW";
  unsigned count = 0;
  do {
    if (events.find('W') > events.find('H') || events.find('C') > events.find('F') ||
        events.find('D') > events.find('R')) continue;
    for (bool gap : {false, true}) for (bool failure : {false, true}) {
      try {
        schedule(wait, events, gap, failure);
      } catch (...) {
        std::cerr << events << " gap=" << gap << " late failure=" << failure << '\n';
        throw;
      }
      ++count;
    }
  } while (std::next_permutation(events.begin(), events.end()));
  check(count == 2520, "missing schedules");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  matrix(wait);
  outcomes(wait);
  stopped(wait, PollOutcome::OK);
  stopped(wait, PollOutcome::FAILED);
  policyRecovery(wait);
  window(wait);
  delayedRefusal(wait, 0);
  delayedRefusal(wait, 1);
  capacity(wait);
  orders(wait);
}
