#include "runtime-consumers.h"

#include "state/route-rule.h"

#include <kj/debug.h>

#include <iostream>
#include <memory>
#include <stdexcept>
#include <utility>

namespace {
using namespace coworkerd;
using namespace coworkerd::catalog;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

std::shared_ptr<LoadedTenant> view(std::string id, uint64_t revision = 1) {
  auto t = std::make_shared<LoadedTenant>();
  t->manifest.tenantId = std::move(id);
  t->manifest.status = "active";
  t->manifest.revision = revision;
  t->manifest.workers["app"].active = ManifestPointer{"v", "hash", {}};
  t->content = std::make_shared<const std::vector<state::CodeObject>>();
  return t;
}

void selection(kj::WaitScope& wait) {
  auto a = view("a");
  auto system = view("default");
  a->manifest.workers.at("app").routes = {{"*", "/a"}, {"owned.example", "/run"}};
  a->manifest.workers["longer"].routes = {{"*", "/a/sub"}};
  system->manifest.workers.at("app").routes = {{"*", "/a"}};
  a->manifest.hostnames["owned.example"] = {"second", 2};
  a->verified = {{"owned.example", "a", "second", 2}, {"owned.example", "a", "first", 1}};
  unsigned lookups = 0;
  bool reverse = false;
  auto lookup = [&](std::string host, std::string path) -> kj::Promise<Lookup> {
    ++lookups;
    const state::RouteCandidate first{a->manifest, a->verified}, other{system->manifest, {}};
    state::RouteCandidate candidates[] = {reverse ? other : first, reverse ? first : other};
    auto hit = state::selectRoute(runtimeHostname(host), path.substr(0, path.find('?')), candidates, "entry.example");
    if (!hit) return Lookup{LookupError::NOT_FOUND};
    return Lookup{hit->tenantId == "a" ? a : system};
  };
  auto select = [&](std::string path, std::optional<Lookup> proof = {}) {
    return selectRuntimeRoute("Owned.Example.:443", path, "entry.example", proof, lookup).wait(wait);
  };
  check(std::get<RuntimeRoute>(select("/run?x", Tenant(a))).source == a, "retained host");
  check(std::get<LookupError>(select("/runaway", Tenant(a))) == LookupError::NOT_FOUND, "owned miss");
  for (auto error : {LookupError::MISS_LIMIT, LookupError::CACHE_FULL, LookupError::STORAGE_UNAVAILABLE})
    check(std::get<LookupError>(select("/a", error)) == error, "lost check error");
  a->verified.push_back({"owned.example", "a", "third", 3});
  check(std::get<LookupError>(select("/a", Tenant(a))) == LookupError::NOT_FOUND, "stale proof used wildcard");
  a->manifest.hostnames.at("owned.example") = {"wrong", 3};
  check(std::get<LookupError>(select("/run", Tenant(a))) == LookupError::NOT_FOUND, "wrong claim number");
  a->manifest.hostnames.clear();
  check(std::get<LookupError>(select("/run", Tenant(a))) == LookupError::NOT_FOUND, "released host");
  a->manifest.hostnames["owned.example"] = {"third", 3};
  check(std::get<RuntimeRoute>(select("/run", Tenant(a))).worker == "app", "reacquired host");
  check(lookups == 0, "checked host consulted ordinary routes");
  for (bool order : {false, true}) {
    reverse = order;
    auto path = [&](std::string url) {
      return std::get<RuntimeRoute>(selectRuntimeRoute("entry.example", url, "entry.example", {}, lookup).wait(wait));
    };
    check(path("/a").source == system, "system tie");
    check(path("/a/sub?x").worker == "longer", "query or prefix");
    check(path("/a/subset").source == system, "partial segment");
  }
  check(lookups == 6, "repeated selection");
}

void lifetime(kj::WaitScope& wait) {
  auto a = view("a"), b = view("b");
  a->manifest.outbound = TenantOutbound{"b/app", "entry"};
  a->manifest.workers.at("app").routes = {{"*", "/a"}};
  auto pending = kj::newPromiseAndFulfiller<Lookup>();
  auto request = selectRuntimeRoute("entry.example", "/a", "entry.example", {},
      [&](auto, auto) { return kj::mv(pending.promise); });
  check(!request.poll(wait), "lookup was not awaited");
  pending.fulfiller->fulfill(Lookup{a});
  auto selected = std::get<RuntimeRoute>(request.wait(wait));
  for (auto invalid : {RequestTenants{view("a", 2), b}, RequestTenants{a, {}}, RequestTenants{a, view("c")}}) {
    try {
      RuntimeRequest bad(selected, invalid);
      throw std::runtime_error("accepted mixed or incomplete pair");
    } catch (const kj::Exception&) {}
  }
  std::weak_ptr<const LoadedTenant> oldA = a, oldB = b;
  {
    auto callback = [prepared = RuntimeRequest(std::move(selected), {a, b})] {
      return prepared.views().source->manifest.revision == 1 &&
          (*prepared.views().outbound)->manifest.revision == 1 &&
          prepared.definition().active->versionId == "v";
    };
    a = view("a", 2);
    b = view("b", 3);
    check(callback(), "delayed callback used a replacement");
  }
  check(oldA.expired() && oldB.expired(), "snapshots outlived last callback");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  selection(wait);
  lifetime(wait);
  std::cout << "runtime consumers passed\n";
}
