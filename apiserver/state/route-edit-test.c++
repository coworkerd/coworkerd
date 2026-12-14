#include "route-edit.h"

#include <kj/debug.h>

#include <stdexcept>

#ifdef COWORKERD_TEST_FAKE_CLAIM_OWNER
namespace coworkerd::state {
bool ownsHostname(const Claim& claim, const Manifest& base) {
  auto it = base.hostnames.find(claim.hostname);
  return claim.tenantId == base.tenantId && base.status == "active" && it != base.hostnames.end() &&
      it->second == HostnamePair{claim.number, claim.sequence};
}
}  // namespace coworkerd::state
#endif

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::state;

constexpr auto DEFAULT_HOST = "entry.example";
constexpr auto HOST = "own.example";

void check(bool ok, const char* reason) {
  if (!ok) throw std::runtime_error(reason);
}

template <typename F>
void refused(F f, bool storage = false) {
  try {
    f();
  } catch (const kj::Exception& e) {
    check(isStorageFailure(e) == storage, "wrong route error classification");
    return;
  }
  throw std::runtime_error("route edit accepted");
}

Manifest active(std::string id) {
  Manifest m{};
  m.tenantId = std::move(id);
  m.status = "active";
  m.revision = 1;
  return m;
}

struct Claims final: ClaimStore {
  std::optional<Manifest> tenant = active("a");
  std::optional<Claim> head = Claim{HOST, "a", "one", 1};
  std::vector<std::string> reads;
  bool offline = false;
  kj::Promise<void>* hold = nullptr;

  kj::Promise<std::optional<Manifest>> current(std::string id) override {
    reads.push_back(id);
    co_return tenant;
  }
  kj::Promise<std::optional<Claim>> largest(std::string host) override {
    reads.push_back(host);
    if (offline) failStorage("claim unavailable");
    auto result = head;
    if (hold) co_await *hold;
    co_return result;
  }
  bool isDefaultHostname(std::string_view host) const override { return host == DEFAULT_HOST; }
  std::string randomNumber() override { KJ_FAIL_REQUIRE("unexpected claim creation"); }
  kj::Promise<std::optional<Claim>> readClaim(std::string, uint64_t) override {
    KJ_FAIL_REQUIRE("a specific slot cannot prove ownership");
  }
  kj::Promise<bool> listPair(Claim) override { KJ_FAIL_REQUIRE("unexpected listPair"); }
  kj::Promise<bool> replacePair(Claim, Claim) override { KJ_FAIL_REQUIRE("unexpected replacePair"); }
  kj::Promise<bool> removePair(Claim) override { KJ_FAIL_REQUIRE("unexpected removePair"); }
  kj::Promise<bool> createOnce(Claim) override { KJ_FAIL_REQUIRE("unexpected createOnce"); }
  kj::Promise<void> publishHints(Claim) override { KJ_FAIL_REQUIRE("unexpected publishHints"); }
};

Edit setRoute(std::string host, std::string prefix) {
  return [=](const Manifest& base) {
    Revision result{base};
    result.manifest.workers["worker"].routes = {{host, prefix}};
    result.change.revisions[base.tenantId] = base.revision + 1;
    return result;
  };
}

void writers(kj::WaitScope& wait, RouteWriter writer) {
  Claims s;
  auto& base = *s.tenant;
  auto prepare = [&](Edit edit, bool enabled = true) {
    return prepareRouteEdit(s, writer, "a", DEFAULT_HOST, enabled, std::move(edit)).wait(wait);
  };
  refused([&] { prepareRouteEdit(s, writer, "../a", DEFAULT_HOST, true, {}).wait(wait); });
  auto path = prepare(setRoute(DEFAULT_HOST, "/a"));
  check(path(base).change.revisions.at("a") == 2, "lost revision metadata");
  check(s.reads == std::vector<std::string>{"a"}, "path route read another tenant or hostname");
  refused([&] { prepare(setRoute("*", "/ab"))(base); });
  refused([&] { prepare(setRoute("*", "a"))(base); });
  refused([&] { prepare(setRoute(DEFAULT_HOST, "/ab"))(base); });
  refused([&] { prepare(setRoute(DEFAULT_HOST, "/a"), false)(base); });
  unsigned edits = 0;
  auto counted = prepare([&](const Manifest& m) {
    ++edits;
    return Revision{m};
  });
  auto other = active("ab");
  refused([&] { counted(other); });
  auto deleting = base;
  deleting.status = "deleting";
  refused([&] { counted(deleting); });
  auto extended = base;
  extended.readOnly = true;
  refused([&] { counted(extended); });
  check(edits == 0, "ran the edit on a foreign, deleting or read-only base");
  auto foreign = prepare([&](const Manifest&) { return Revision{other}; });
  refused([&] { foreign(base); });
  base.workers["other"].routes = {{"*", "/a"}};
  refused([&] { prepare(setRoute("*", "/a"))(base); });

  base.hostnames[HOST] = {"one", 1};
  base.hostnames[DEFAULT_HOST] = {"invalid", 1};
  s.reads.clear();
  auto owned = prepare(setRoute(HOST, "/"));
  check(owned(base).manifest.workers.at("worker").routes[0].host == HOST, "lost verified route");
  check(s.reads == std::vector<std::string>{"a", HOST}, "wrong claim scope");
  base.revision++;
  check(owned(base).change.revisions.at("a") == 3, "conflict reused a stale revision");
  base.hostnames[HOST] = {"one", 2};
  refused([&] { owned(base); });
  base.hostnames[HOST] = {"two", 2};
  refused([&] { owned(base); });
  // A malicious proposal restoring the exact earlier pair still needs
  // that pair to be live in the current base.
  auto replay = prepare([](const Manifest& base) {
    auto next = setRoute(HOST, "/")(base);
    next.manifest.hostnames[HOST] = {"one", 1};
    return next;
  });
  refused([&] { replay(base); });
  base.hostnames[HOST] = {"one", 1};
  auto release = prepare([](const Manifest& base) {
    auto next = setRoute(HOST, "/")(base);
    next.manifest.hostnames.clear();
    return next;
  });
  refused([&] { release(base); });
  s.head.reset();
  refused([&] { prepare(setRoute(HOST, "/"))(base); });
  s.head = Claim{HOST, "ab", "one", 1};
  refused([&] { prepare(setRoute(HOST, "/"))(base); });
  s.head = Claim{"other.example", "a", "one", 1};
  refused([&] { prepare(setRoute(HOST, "/")); }, true);
  s.offline = true;
  refused([&] { prepare(setRoute(HOST, "/")); }, true);
}

void pathPolicy(kj::WaitScope& wait, RouteWriter writer) {
  Claims s;
  auto& base = *s.tenant;
  base.hostnames[HOST] = {"one", 1};
  auto submit = [&](Edit edit, bool enabled = false, std::string name = "worker") {
    return prepareRouteEdit(s, writer, "a", DEFAULT_HOST, enabled, std::move(edit), std::move(name)).wait(wait);
  };
  for (auto host: {"*", DEFAULT_HOST}) {
    auto write = setRoute(host, "/a");
    base = submit(write, true)(base).manifest;
    auto retained = base.workers.at("worker").routes;
    for (int reload = 0; reload < 2; ++reload) {
      auto current = base;
      refused([&] { submit(write)(current); });
      auto unchanged = [](const Manifest& m) { return Revision{m}; };
      refused([&] { submit(unchanged)(current); });
      refused([&] {
        submit([](const Manifest& m) {
          Revision r{m};
          r.manifest.workers.at("worker").active = ManifestPointer{"next", {}};
          return r;
        }, false, "other")(current);
      });
      refused([&] { submit(setRoute(host, "/a/new"), false, "other")(current); });
      auto unrelated = submit([](const Manifest& m) {
        Revision r{m};
        r.manifest.workers["other"].routes = {{HOST, "/"}};
        return r;
      }, false, "other")(current);
      check(unrelated.manifest.workers.at("worker").routes == retained, "lost untouched path");
      base = std::move(unrelated.manifest);
      refused([&] { submit(setRoute(HOST, "/"))(base); });
      refused([&] {
        submit([](const Manifest& m) {
          Revision r{m};
          r.manifest.workers["worker"].routes = {{HOST, "/x"}, {HOST, "/x"}};
          return r;
        })(base);
      });
    }
  }
}

void delayed(kj::WaitScope& wait) {
  Claims s;
  s.tenant->hostnames[HOST] = {"one", 1};
  auto pending = kj::newPromiseAndFulfiller<void>();
  s.hold = &pending.promise;
  auto prepare = prepareRouteEdit(s, RouteWriter::TOOL, "a", DEFAULT_HOST, true, setRoute(HOST, "/"));
  check(!prepare.poll(wait), "did not await claim");
  s.tenant->hostnames[HOST] = {"two", 2};
  s.head = Claim{HOST, "a", "two", 2};
  pending.fulfiller->fulfill();
  auto edit = prepare.wait(wait);
  refused([&] { edit(*s.tenant); });
  s.hold = nullptr;
  s.tenant->tenantId = "ab";
  refused([&] { prepareRouteEdit(s, RouteWriter::API, "a", DEFAULT_HOST, true, edit).wait(wait); }, true);
  s.tenant->tenantId = "a";
  s.tenant->status = "deleting";
  refused([&] { prepareRouteEdit(s, RouteWriter::API, "a", DEFAULT_HOST, true, edit).wait(wait); });
  s.tenant.reset();
  refused([&] { prepareRouteEdit(s, RouteWriter::API, "a", DEFAULT_HOST, true, edit).wait(wait); });
}

void systemTenant(kj::WaitScope& wait) {
  Claims s;
  auto system = active("default");
  refused([&] { prepareRouteEdit(s, RouteWriter::API, "default", DEFAULT_HOST, true, {}).wait(wait); });
  auto tool = [&](Edit edit) {
    return prepareRouteEdit(s, RouteWriter::TOOL, "default", DEFAULT_HOST, false, std::move(edit)).wait(wait);
  };
  check(tool(setRoute("*", "/"))(system).manifest.workers.contains("worker"), "lost system route");
  Manifest empty{};
  empty.tenantId = "default";
  auto first = tool([&](const Manifest&) { return Revision{system}; });
  check(first(empty).manifest.status == "active", "refused initial system revision");
  auto remove = tool([](const Manifest& base) {
    Revision result{base};
    markTenantDeleting(result.manifest);
    return result;
  });
  refused([&] { remove(system); });
  check(s.reads.empty(), "system routes triggered claim reads");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  writers(wait, RouteWriter::API);
  writers(wait, RouteWriter::TOOL);
  pathPolicy(wait, RouteWriter::API);
  pathPolicy(wait, RouteWriter::TOOL);
  delayed(wait);
  systemTenant(wait);
}
