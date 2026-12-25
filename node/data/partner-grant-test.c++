// The grant table of a partner (partner-grant.h) without a store or a journal
// behind it. One owner appends to one shard. Each case lets one thing happen,
// once to a grant that is held and once to a verification that is under way.
#include "partner-grant.h"
#include "object-store.h"

#include <kj/async-io.h>

namespace coworkerd::data {
namespace {
using G = PartnerGrants;
using R = ControlRounds;

struct Tenants final: catalog::TenantAccess {
  std::optional<Identity> loaded = Identity{4, {1}};
  kj::Promise<catalog::Lookup> byId(std::string) override { KJ_UNREACHABLE; }
  void pin(const catalog::Tenant&) override { KJ_UNREACHABLE; }
  void unpin(std::string) override { KJ_UNREACHABLE; }
  std::optional<Identity> identity(const std::string& id) const override {
    KJ_REQUIRE(id == "blue");
    return loaded;
  }
};

struct Partner {
  state::Bucket bucket{2, std::string(32, 'c')};
  const Shard shard{std::string(64, 'a'), 3};
  const std::string object = "0000000000000003" + std::string(48, 'b');
  const Member owner{"owner", 3}, local{"peer", 5};
  std::shared_ptr<const Member> epoch = std::make_shared<const Member>(local);
  std::shared_ptr<const uint8_t> socket = std::make_shared<const uint8_t>(1);
  double clock = 1000;
  bool draining = false, running = true, admitted = true;
  std::shared_ptr<R> rounds = std::make_shared<R>([this] { return clock; });
  std::shared_ptr<NamespaceRevocations> revoked = std::make_shared<NamespaceRevocations>();
  RetirementView retirements;
  Tenants tenants;
  PeerRegistrations members;
  PeerRegistrations::Pair pair;
  struct Failures final: kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&& error) override { KJ_FAIL_REQUIRE("a renewal threw", error); }
  } failures;
  G grants{{revoked, rounds, retirements, tenants, [this] { return running; }, [this] { return draining; },
      [this](kj::Promise<void> task) { tasks.add(kj::mv(task)); }}};
  // What a verification finds.
  G::Proof proof{{shard.namespaceId, "blue", state::NamespaceRegistration::CLASS, 1024, 1},
      {shard, 7, owner, "instance", std::string(32, 'd'), {"other", "peer"}, 1}, Tenants().loaded};
  bool refuse = false, silent = false;
  std::function<kj::Promise<void>()> pause = [] { return kj::Promise<void>(kj::READY_NOW); };
  unsigned verified = 0;
  kj::TaskSet tasks{failures};

  Partner() {
    refresh();
    pair = registered();
  }
  void refresh() { for (auto kind: R::KINDS) rounds->applied(rounds->begin(kind)); }
  PeerRegistrations::Pair registered() {
    MemberTable table;
    for (const auto& node: {owner, local}) {
      coworkerd::Member row{};
      row.id = node.nodeId;
      row.address = "127.0.0.1:1";
      row.epoch = std::to_string(node.nodeEpoch);
      row.instance = "instance";
      row.interNodeGeneration = 3;
      table.members[row.id] = row;
    }
    members.update({});
    members.update(table);
    return members.pair(local.nodeId, owner.nodeId);
  }

  G::Subject subject() const {
    return {{bucket, local, epoch}, {{owner.nodeId, bucket.clusterId, {}, state::MemberFeatures::NODE}, owner.nodeEpoch},
        "instance", pair, socket, shard, 7};
  }
  kj::Promise<state::NamespaceRegistration> append(G::Subject who, std::string id) {
    return grants.admit(std::move(who), std::move(id), [this] { return admitted; }, [this]() -> kj::Promise<G::Proof> {
      ++verified;
      auto found = proof;
      co_await pause();
      KJ_REQUIRE(!refuse, "refused by the store");
      if (silent) failStorage("no answer");
      co_return found;
    });
  }
  auto append() { return append(subject(), object); }

  // Why the next append asks the store. Nothing if it does not.
  std::optional<G::Reason> next(kj::WaitScope& wait) {
    auto before = grants.counters();
    KJ_REQUIRE(append().wait(wait) == proof.registration);
    return reason(before);
  }
  std::optional<G::Reason> reason(const G::Counters& before) const {
    const auto& now = grants.counters();
    KJ_REQUIRE(now.hits + now.verifications() == before.hits + before.verifications() + 1);
    for (size_t i = 0; i < now.full.size(); ++i) if (now.full[i] != before.full[i]) return G::Reason(i);
    return std::nullopt;
  }
  void hot(kj::WaitScope& wait) {
    KJ_REQUIRE(next(wait) == G::NO_GRANT && !next(wait) && !next(wait) && grants.held() == 1, "no grant");
  }
};

struct Case {
  const char* name;
  std::function<void(Partner&)> happen;
  G::Reason held;       // the reason of the append after it, where a grant was held
  G::Reason underWay;   // and of the verification that it met
};

const Case CASES[] = {
  {"drain", [](auto& p) { p.draining = true; }, G::DRAINING, G::DRAINING},
  {"catalog stopped", [](auto& p) { p.running = false; }, G::CATALOG_TOO_OLD, G::CATALOG_TOO_OLD},
  {"owner's retirement read", [](auto& p) { p.retirements.observe("owner", true); }, G::OWNER_RETIRED, G::OWNER_RETIRED},
  {"change notice lost", [](auto& p) { p.rounds->missedChange(); }, G::UNKNOWN_CHANGE, G::UNKNOWN_CHANGE},
  {"lost, then a complete poll", [](auto& p) { p.rounds->missedChange(); p.refresh(); },
      G::UNKNOWN_CHANGE, G::UNKNOWN_CHANGE},
  {"term revoked", [](auto& p) { p.revoked->revokeTerm(p.shard, 7); }, G::TERM_ENDED, G::TERM_ENDED},
  {"namespace deleted", [](auto& p) { p.revoked->revokeNamespaceDeleted(p.shard.namespaceId); },
      G::TERM_ENDED, G::TERM_ENDED},
  {"finish", [](auto& p) { p.grants.endThrough(p.shard, 7); }, G::NO_GRANT, G::NO_GRANT},
  {"finish of a later term", [](auto& p) { p.grants.endThrough(p.shard, 9); }, G::NO_GRANT, G::NO_GRANT},
  {"another registration of this node", [](auto& p) { p.grants.endNode(); }, G::NO_GRANT, G::NO_GRANT},
  {"notice of the tenant", [](auto& p) { p.grants.endTenant("blue"); }, G::NO_GRANT, G::TENANT_CHANGED},
  {"notice of a tenant that is not loaded", [](auto& p) { p.tenants.loaded.reset(); p.grants.endTenant("blue"); },
      G::NO_GRANT, G::TENANT_CHANGED},
  {"new revision of the tenant", [](auto& p) { ++p.tenants.loaded->revision; }, G::TENANT_CHANGED, G::TENANT_CHANGED},
  {"new computation of the tenant", [](auto& p) { p.tenants.loaded->computation = {2}; },
      G::TENANT_CHANGED, G::TENANT_CHANGED},
  {"tenant withdrawn", [](auto& p) { p.tenants.loaded = Tenants::Identity{}; }, G::TENANT_CHANGED, G::TENANT_CHANGED},
};

void ends(kj::WaitScope& wait) {
  for (const auto& test: CASES) {
    {
      Partner p;
      p.hot(wait);
      test.happen(p);
      KJ_REQUIRE(p.next(wait) == test.held, "a grant went on", test.name);
    }
    Partner p;
    auto gate = kj::newPromiseAndFulfiller<void>();
    p.pause = [&] { return kj::mv(gate.promise); };
    auto before = p.grants.counters();
    auto late = p.append();
    KJ_REQUIRE(!late.poll(wait));
    test.happen(p);
    gate.fulfiller->fulfill();
    late.wait(wait);
    KJ_REQUIRE(p.reason(before) == test.underWay && !p.grants.held(), "a late verification made a grant", test.name);
  }
  // What only the caller sees.
  Partner p;
  auto gate = kj::newPromiseAndFulfiller<void>();
  p.pause = [&] { return kj::mv(gate.promise); };
  auto late = p.append();
  KJ_REQUIRE(!late.poll(wait));
  p.admitted = false;
  gate.fulfiller->fulfill();
  late.wait(wait);
  KJ_REQUIRE(!p.grants.held(), "a grant for a caller that is not admitted any more");
}

// Each kind of round by itself: good for exactly 15 s from its start.
void ages(kj::WaitScope& wait) {
  const std::pair<R::Kind, G::Reason> kinds[] = {{R::MEMBERS, G::MEMBERS_TOO_OLD},
      {R::RETIREMENT, G::RETIREMENT_TOO_OLD}, {R::MARKER, G::CATALOG_TOO_OLD}, {R::CHANGES, G::CATALOG_TOO_OLD}};
  for (auto [old, reason]: kinds) {
    Partner p;
    p.hot(wait);
    p.clock += 10000;
    for (auto kind: R::KINDS) if (kind != old) p.rounds->applied(p.rounds->begin(kind));
    p.clock += 5000;
    KJ_REQUIRE(!p.next(wait), "too old at 15 s", int(old));
    ++p.clock;
    KJ_REQUIRE(p.next(wait) == reason && p.next(wait) == reason && !p.grants.held(), "old information", int(old));
    p.rounds->applied(p.rounds->begin(old));
    p.hot(wait);
    p.clock = -1;
    KJ_REQUIRE(p.next(wait) == G::MEMBERS_TOO_OLD, "a grant without a clock");
  }
}

// A partner that only keeps copies for the tenant does not load it for a grant.
void unloadedTenant(kj::WaitScope& wait) {
  Partner p;
  p.tenants.loaded.reset();
  p.hot(wait);
  auto at = [&](double seconds) {
    p.clock = 1000 + seconds * 1000;
    p.refresh();
  };
  // Without an append nothing is asked, however long it takes.
  auto asked = p.verified;
  for (int i = 0; i < 60; ++i) {
    at(i * 10);
    wait.poll();
  }
  KJ_REQUIRE(p.verified == asked, "a shard without writes asked the store");
  KJ_REQUIRE(p.next(wait) == G::TENANT_NOT_LOADED && !p.next(wait), "a grant of ten minutes");
  // The tenant was loaded for a while. It counts from the end of that.
  p.tenants.loaded = p.proof.tenant;
  at(700);
  KJ_REQUIRE(!p.next(wait), "a loaded tenant's grant ended by its age");
  p.tenants.loaded.reset();
  at(745);
  KJ_REQUIRE(!p.next(wait) && !p.grants.counters().renewals);
  // Its reads met two states of the tenant.
  Partner mixed;
  mixed.proof.tenant.reset();
  mixed.tenants.loaded.reset();
  KJ_REQUIRE(mixed.next(wait) == G::TENANT_CHANGED && !mixed.grants.held(), "a grant for two states of a tenant");
}

// From second 45 an append goes on and one verification runs beside it.
void renewal(kj::WaitScope& wait) {
  struct Aged: Partner {
    kj::Own<kj::PromiseFulfiller<void>> answer;
    explicit Aged(kj::WaitScope& wait) {
      tenants.loaded.reset();
      hot(wait);
      at(45);
      KJ_REQUIRE(!next(wait) && verified == 1, "renewed too early");
      pause = [this] {
        auto gate = kj::newPromiseAndFulfiller<void>();
        answer = kj::mv(gate.fulfiller);
        return kj::mv(gate.promise);
      };
      at(50);
      KJ_REQUIRE(!next(wait) && verified == 2, "no renewal, or the append waited for it");
      KJ_REQUIRE(!next(wait) && verified == 2, "a second renewal beside the first");
    }
    void at(double seconds) { clock = 1000 + seconds * 1000; refresh(); }
    void done(kj::WaitScope& wait) { answer->fulfill(); tasks.onEmpty().wait(wait); }
  };
  {
    Aged p(wait);
    p.at(52);
    p.done(wait);
    const auto& n = p.grants.counters();
    KJ_REQUIRE(n.renewals == 1 && !n.renewalsFailed && n.granted == 1 && !n.ended && p.grants.held() == 1);
    // It counts from the start of the renewal, second 50.
    p.at(95);
    KJ_REQUIRE(!p.next(wait) && p.verified == 2);
    p.at(96);
    KJ_REQUIRE(!p.next(wait) && p.verified == 3);
    // Nothing comes back by second 110, a minute after second 50. The next append is verified in full.
    p.at(110);
    KJ_REQUIRE(!p.next(wait));
    p.at(110.001);
    auto late = kj::mv(p.answer);
    p.pause = [] { return kj::Promise<void>(kj::READY_NOW); };
    KJ_REQUIRE(p.next(wait) == G::TENANT_NOT_LOADED, "a grant outlived its minute");
    // The old renewal returns now. It neither ends the new grant nor takes its place.
    late->fulfill();
    p.tasks.onEmpty().wait(wait);
    KJ_REQUIRE(!p.next(wait) && p.grants.held() == 1 && n.renewalsFailed == 1);
    p.at(155);
    KJ_REQUIRE(!p.next(wait) && n.renewals == 2, "the new grant took the age of the old renewal");
  }
  // It fails, or it passes and has read something else. The grant is over at once.
  for (int what = 0; what < 4; ++what) {
    Aged p(wait);
    p.refuse = what == 0;
    p.pause = [] { return kj::Promise<void>(kj::READY_NOW); };
    p.done(wait);
    KJ_REQUIRE(p.grants.held() == (what ? 1 : 0), "a renewal that failed left the grant");
    if (!what) continue;
    p.at(96);
    if (what == 1) ++p.proof.tenant->revision;
    else if (what == 2) p.proof.term.nonce = std::string(32, 'e');
    else p.proof.registration.createdUnixMs = 9;
    auto before = p.grants.counters();
    p.append().wait(wait);
    KJ_REQUIRE(!p.reason(before), "the append waited for the renewal");
    p.tasks.onEmpty().wait(wait);
    KJ_REQUIRE(!p.grants.held() && p.next(wait) == G::NO_GRANT, "renewed on another state", what);
  }
  // The store gave no answer. The grant serves out its minute, and each
  // append may start another try, one at a time.
  {
    Aged p(wait);
    p.silent = true;
    p.pause = [] { return kj::Promise<void>(kj::READY_NOW); };
    p.done(wait);
    KJ_REQUIRE(p.grants.held() == 1 && !p.next(wait) && p.verified == 3, "a silent store ended the grant");
    p.tasks.onEmpty().wait(wait);
    p.at(60);
    KJ_REQUIRE(!p.next(wait) && p.verified == 4);
    p.tasks.onEmpty().wait(wait);
    p.at(60.001);
    p.silent = false;
    KJ_REQUIRE(p.next(wait) == G::TENANT_NOT_LOADED, "a grant outlived its minute without a renewal");
    const auto& n = p.grants.counters();
    KJ_REQUIRE(n.renewals == 3 && n.renewalsFailed == 3 && n.verifications() == 2 && !n.refused,
        "renewals among the full verifications");
  }
  // The caller of the append that started it goes away.
  {
    Aged p(wait);
    p.done(wait);
    p.at(96);
    { auto dropped = p.append(); }
    KJ_REQUIRE(p.verified == 3);
    p.done(wait);
    p.at(140);
    KJ_REQUIRE(!p.next(wait) && p.grants.counters().renewals == 2 && !p.grants.counters().renewalsFailed);
  }
  // The caller is not admitted any more: its connection or registration is gone.
  {
    Aged p(wait);
    p.admitted = false;
    p.done(wait);
    KJ_REQUIRE(!p.grants.held(), "renewed for a connection that is gone");
  }
  // Whatever stops a first verification stops a renewal.
  for (const auto& test: CASES) {
    Aged p(wait);
    p.tenants.loaded = p.proof.tenant;  // loaded again meanwhile, for the cases that change it
    test.happen(p);
    p.done(wait);
    KJ_REQUIRE(!p.grants.held() && p.grants.counters().renewalsFailed == 1, "renewed in spite of it", test.name);
    p.pause = [] { return kj::Promise<void>(kj::READY_NOW); };
    KJ_REQUIRE(p.next(wait).has_value(), test.name);
  }
}

// A grant serves the very request it was made for and no other.
void foreign(kj::WaitScope& wait) {
  const std::pair<const char*, std::function<void(G::Subject&)>> others[] = {
    {"epoch", [](auto& s) { ++s.sender.epoch; }},
    {"sender", [](auto& s) { s.sender.registration.memberId = "third"; }},
    {"instance", [](auto& s) { s.instance = "restarted"; }},
    {"earlier term", [](auto& s) { --s.term; }},
  };
  for (const auto& [name, change]: others) {
    Partner p;
    p.hot(wait);
    auto who = p.subject();
    change(who);
    auto before = p.grants.counters();
    p.append(std::move(who), p.object).wait(wait);
    KJ_REQUIRE(p.reason(before) == G::NO_GRANT, "a foreign append met the grant", name);
    KJ_REQUIRE(!p.next(wait), "a foreign append ended the grant", name);
  }
  {
    Partner p;
    p.hot(wait);
    auto before = p.grants.counters();
    p.append(p.subject(), "0000000000000004" + std::string(48, 'b')).wait(wait);
    KJ_REQUIRE(p.reason(before) == G::NO_GRANT, "an object of another shard met the grant");
  }
  // The same words over another connection or registration.
  for (int kind = 0; kind < 4; ++kind) {
    Partner p;
    p.hot(wait);
    if (kind == 0) p.socket = std::make_shared<const uint8_t>(1);
    else if (kind == 1) p.pair = p.registered();
    else if (kind == 2) p.bucket.clusterId = std::string(32, 'e');
    else p.epoch = std::make_shared<const Member>(p.local);
    KJ_REQUIRE(p.next(wait) == G::NO_GRANT, "another lifetime met the grant", kind);
  }
  // Whoever asks for a later term ends the earlier ones, even if refused.
  Partner p;
  p.hot(wait);
  auto who = p.subject();
  ++who.term;
  p.refuse = true;
  KJ_REQUIRE(kj::runCatchingExceptions([&] { p.append(who, p.object).wait(wait); }) != kj::none);
  p.refuse = false;
  KJ_REQUIRE(!p.grants.held() && p.grants.counters().refused == 1 && p.next(wait) == G::NO_GRANT,
      "a grant outlived a later term");
}

// Grants nobody uses any more do not pile up.
void unused(kj::WaitScope& wait) {
  Partner p;
  p.hot(wait);
  auto shard = p.shard;
  auto fill = [&](uint32_t first, uint32_t count) {
    for (uint32_t n = first; n < first + count; ++n) {
      char id[17];
      std::snprintf(id, sizeof(id), "%016x", n % 1024);
      auto who = p.subject();
      who.shard = {std::string(63, 'a') + char('b' + n / 1024), n % 1024};
      p.proof.term.shard = who.shard;
      p.proof.registration.namespaceId = who.shard.namespaceId;
      p.append(who, id + std::string(48, 'b')).wait(wait);
    }
    p.proof.term.shard = shard;
    p.proof.registration.namespaceId = shard.namespaceId;
  };
  fill(0, 1000);
  KJ_REQUIRE(p.grants.held() == 1001);
  p.clock += 60001;
  p.refresh();
  KJ_REQUIRE(!p.next(wait), "a grant in use ended");
  fill(1000, 23);
  KJ_REQUIRE(p.grants.held() == 24 && !p.next(wait), "unused grants stayed", p.grants.held());
}
}  // namespace

void partnerGrantTest() {
  auto io = kj::setupAsyncIo();
  ends(io.waitScope);
  ages(io.waitScope);
  unloadedTenant(io.waitScope);
  renewal(io.waitScope);
  foreign(io.waitScope);
  unused(io.waitScope);
}
}  // namespace coworkerd::data
