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
  double clock = 1000;
  bool running = true, admitted = true;
  std::shared_ptr<R> rounds = std::make_shared<R>([this] { return clock; });
  std::shared_ptr<NamespaceRevocations> revoked = std::make_shared<NamespaceRevocations>();
  RetirementView retirements;
  Tenants tenants;
  struct Failures final: kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&& error) override { KJ_FAIL_REQUIRE("a renewal threw", error); }
  } failures;
  G grants{{revoked, rounds, retirements, tenants, [this] { return running; },
      [this](kj::Promise<void> task) { tasks.add(kj::mv(task)); }}};
  // What a verification finds.
  G::Proof proof{{shard.namespaceId, "blue", state::NamespaceRegistration::CLASS, 1024, 1},
      {shard, 7, owner, "instance", std::string(32, 'd'), {"other", "peer"}, 1}, Tenants().loaded};
  bool refuse = false, silent = false;
  std::function<kj::Promise<void>()> pause = [] { return kj::Promise<void>(kj::READY_NOW); };
  unsigned verified = 0;
  kj::TaskSet tasks{failures};

  Partner() { refresh(); }
  void refresh() { for (auto kind: R::KINDS) rounds->applied(rounds->begin(kind)); }
  // This round by itself began more than 15 s ago, and so did the last verification.
  void old(R::Kind kind) {
    clock += 15001;
    // The answer about the own retirement has no age. It ends with the registration.
    if (kind == R::RETIREMENT) rounds->newGeneration();
    for (auto other: R::KINDS) if (other != kind) rounds->applied(rounds->begin(other));
  }

  G::Subject subject() const {
    return {{bucket, local, epoch}, {{owner.nodeId, bucket.clusterId, {}, state::MemberFeatures::NODE}, owner.nodeEpoch},
        "instance", shard, 7};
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
};

// The term is over for this node, or it takes no append any more. Nothing goes
// on after these.
const Case OVER[] = {
  {"catalog stopped", [](auto& p) { p.running = false; }},
  {"owner's retirement read", [](auto& p) { p.retirements.observe("owner", true); }},
  {"term revoked", [](auto& p) { p.revoked->revokeTerm(p.shard, 7); }},
  {"namespace deleted", [](auto& p) { p.revoked->revokeNamespaceDeleted(p.shard.namespaceId); }},
  {"finish", [](auto& p) { p.grants.endThrough(p.shard, 7); }},
  {"finish of a later term", [](auto& p) { p.grants.endThrough(p.shard, 9); }},
  {"another registration of this node", [](auto& p) { p.grants.endNode(); }},
};

void ends(kj::WaitScope& wait) {
  for (const auto& test: OVER) {
    {
      Partner p;
      p.hot(wait);
      test.happen(p);
      KJ_REQUIRE(p.next(wait).has_value(), "a grant went on", test.name);
      KJ_REQUIRE(p.tasks.isEmpty(), "checked beside the append", test.name);
    }
    // Once to a first verification under way, once to one beside an append.
    for (bool beside: {false, true}) {
      Partner p;
      if (beside) {
        p.hot(wait);
        p.grants.tenantChanged("blue");
      }
      auto gate = kj::newPromiseAndFulfiller<void>();
      p.pause = [&] { return kj::mv(gate.promise); };
      auto late = p.append();
      KJ_REQUIRE(late.poll(wait) == beside, test.name);
      test.happen(p);
      gate.fulfiller->fulfill();
      late.wait(wait);
      wait.poll();
      KJ_REQUIRE(!p.grants.held(), "a late verification made or kept a grant", test.name, beside);
    }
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

// What is old, changed or missing. The append goes on, and one verification
// beside it settles the doubt.
const Case DOUBTS[] = {
  {"old members", [](auto& p) { p.old(R::MEMBERS); }},
  {"old change poll", [](auto& p) { p.old(R::CHANGES); }},
  {"change notice lost", [](auto& p) { p.rounds->missedChange(); }},
  {"lost, then a complete poll", [](auto& p) { p.rounds->missedChange(); p.refresh(); }},
  {"notice of the tenant", [](auto& p) { p.grants.tenantChanged("blue"); }},
  {"new revision of the tenant", [](auto& p) { p.proof.tenant->revision = ++p.tenants.loaded->revision; }},
  {"new computation of the tenant", [](auto& p) { p.proof.tenant->computation = p.tenants.loaded->computation = {2}; }},
  {"tenant withdrawn", [](auto& p) { p.tenants.loaded = Tenants::Identity{}; }},
  {"tenant not loaded for 45 s", [](auto& p) { p.tenants.loaded.reset(); p.clock += 45001; p.refresh(); }},
};

void doubts(kj::WaitScope& wait) {
  for (const auto& test: DOUBTS) {
    // The store does not answer. No append waits, and only one asks.
    Partner p;
    p.hot(wait);
    kj::Own<kj::PromiseFulfiller<void>> answer;
    p.pause = [&] {
      auto gate = kj::newPromiseAndFulfiller<void>();
      answer = kj::mv(gate.fulfiller);
      return kj::mv(gate.promise);
    };
    test.happen(p);
    const auto asked = p.verified;
    for (int i = 0; i < 3; ++i) {
      auto next = p.append();
      KJ_REQUIRE(next.poll(wait), "an append waited", test.name);
      next.wait(wait);
    }
    KJ_REQUIRE(p.verified == asked + 1, "no verification beside the append, or more than one", test.name, p.verified);
    answer->fulfill();
    p.tasks.onEmpty().wait(wait);
    KJ_REQUIRE(p.grants.held() == 1 && p.grants.counters().renewals == 1 && !p.grants.counters().renewalsFailed, test.name);
    if (test.name != std::string("tenant withdrawn")) {
      KJ_REQUIRE(!p.next(wait) && p.verified == asked + 1, "the verification settled nothing", test.name);
    }
    // It is refused. The next append asks the store itself.
    Partner q;
    q.hot(wait);
    test.happen(q);
    q.refuse = true;
    q.append().wait(wait);
    q.tasks.onEmpty().wait(wait);
    KJ_REQUIRE(!q.grants.held() && q.grants.counters().renewalsFailed == 1, "a refusal left the grant", test.name);
    KJ_REQUIRE(kj::runCatchingExceptions([&] { q.append().wait(wait); }) != kj::none, test.name);
  }
  // Another term record or registration than before is a refusal as well.
  for (bool term: {true, false}) {
    Partner p;
    p.hot(wait);
    p.grants.tenantChanged("blue");
    if (term) p.proof.term.nonce = std::string(32, 'e');
    else p.proof.registration.createdUnixMs = 9;
    p.append().wait(wait);
    p.tasks.onEmpty().wait(wait);
    KJ_REQUIRE(!p.grants.held(), "went on with another record", term);
  }
  // A notice while the verification runs. It has read the state before or
  // after the change, so one more follows.
  Partner p;
  p.hot(wait);
  p.grants.tenantChanged("blue");
  auto gate = kj::newPromiseAndFulfiller<void>();
  p.pause = [&] { return kj::mv(gate.promise); };
  p.append().wait(wait);
  wait.poll();
  p.grants.tenantChanged("blue");
  p.pause = [] { return kj::Promise<void>(kj::READY_NOW); };
  gate.fulfiller->fulfill();
  p.tasks.onEmpty().wait(wait);
  const auto asked = p.verified;
  p.append().wait(wait);
  p.tasks.onEmpty().wait(wait);
  KJ_REQUIRE(p.verified == asked + 1, "a notice was lost under a verification");
  // The first verification of a term serves as well, whatever it met.
  Partner mixed;
  mixed.proof.tenant.reset();
  mixed.grants.tenantChanged("blue");
  KJ_REQUIRE(mixed.next(wait) == G::NO_GRANT && mixed.grants.held() == 1 && !mixed.next(wait), "no grant for two states");
}

// A store without an answer settles nothing. A minute after the first append
// that went on in doubt the next one asks and waits.
void unanswered(kj::WaitScope& wait) {
  Partner p;
  p.hot(wait);
  p.silent = true;
  p.clock += 3600000;  // an hour without an append does not count
  p.refresh();
  p.grants.tenantChanged("blue");
  const auto start = p.clock;
  for (int second = 0; second <= 60; second += 10) {
    p.clock = start + second * 1000;
    p.refresh();
    KJ_REQUIRE(!p.next(wait), "a silent store stopped the appends", second);
    p.tasks.onEmpty().wait(wait);
  }
  ++p.clock;
  KJ_REQUIRE(kj::runCatchingExceptions([&] { p.append().wait(wait); }) != kj::none && !p.grants.held(),
      "wrote for ever in doubt");
  p.silent = false;
  KJ_REQUIRE(p.next(wait) == G::NO_GRANT && !p.next(wait));
  // The connection goes away under it: no answer either.
  Partner q;
  q.hot(wait);
  q.grants.tenantChanged("blue");
  auto gate = kj::newPromiseAndFulfiller<void>();
  q.pause = [&] { return kj::mv(gate.promise); };
  q.append().wait(wait);
  wait.poll();
  q.admitted = false;
  q.refuse = true;
  q.pause = [] { return kj::Promise<void>(kj::READY_NOW); };
  gate.fulfiller->fulfill();
  q.tasks.onEmpty().wait(wait);
  q.admitted = true;
  KJ_REQUIRE(q.grants.held() == 1 && !q.next(wait), "a lost connection ended the grant");
}

// This node cannot tell whether it was retired. It refuses at once, without a
// look at the store, however fresh everything else is.
void ownRetirement(kj::WaitScope& wait) {
  Partner p;
  p.hot(wait);
  p.clock += 15000;
  KJ_REQUIRE(!p.next(wait), "too old at 15 s");
  auto refused = [&](const char* what) {
    auto next = p.append();
    KJ_REQUIRE(next.poll(wait), "a refusal waited for the store", what);
    KJ_REQUIRE(kj::runCatchingExceptions([&] { next.wait(wait); }) != kj::none, "took an append", what);
  };
  p.pause = [] { return kj::Promise<void>(kj::NEVER_DONE); };
  p.old(R::RETIREMENT);
  refused("unknown");
  refused("still unknown");
  KJ_REQUIRE(p.grants.counters().retirementTooOld == 2 && p.grants.held() == 1);
  p.rounds->applied(p.rounds->begin(R::RETIREMENT));
  KJ_REQUIRE(!p.next(wait), "a read of the record did not help");
  // Without a clock nothing can be judged. Then the store decides.
  Partner q;
  q.hot(wait);
  q.clock = -1;
  KJ_REQUIRE(q.next(wait).has_value(), "a grant without a clock");
}

// Right after its start a node has completed no round. Its first verification
// has read all of it.
void firstSeconds(kj::WaitScope& wait) {
  Partner p;
  p.rounds->newGeneration();
  p.rounds = std::make_shared<R>([&p] { return p.clock; });
  G grants{{p.revoked, p.rounds, p.retirements, p.tenants, [] { return true; },
      [&p](kj::Promise<void> task) { p.tasks.add(kj::mv(task)); }}};
  unsigned verified = 0;
  auto append = [&] {
    grants.admit(p.subject(), p.object, [] { return true; }, [&]() -> kj::Promise<G::Proof> {
      ++verified;
      co_return p.proof;
    }).wait(wait);
  };
  for (int i = 0; i < 5; ++i) append();
  wait.poll();
  KJ_REQUIRE(verified == 1 && grants.held() == 1, "asked the store before the first rounds were complete", verified);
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
  // The same words under another registration of this node, or for another bucket.
  for (bool bucket: {true, false}) {
    Partner p;
    p.hot(wait);
    if (bucket) p.bucket.clusterId = std::string(32, 'e');
    else p.epoch = std::make_shared<const Member>(p.local);
    KJ_REQUIRE(p.next(wait) == G::NO_GRANT, "another lifetime met the grant", bucket);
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
  p.clock += 3600001;
  p.refresh();
  KJ_REQUIRE(!p.next(wait), "a grant in use ended");
  fill(1000, 23);
  KJ_REQUIRE(p.grants.held() == 24 && !p.next(wait), "unused grants stayed", p.grants.held());
}
}  // namespace

void partnerGrantTest() {
  auto io = kj::setupAsyncIo();
  ends(io.waitScope);
  doubts(io.waitScope);
  unanswered(io.waitScope);
  ownRetirement(io.waitScope);
  firstSeconds(io.waitScope);
  foreign(io.waitScope);
  unused(io.waitScope);
}
}  // namespace coworkerd::data
